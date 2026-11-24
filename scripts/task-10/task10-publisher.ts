import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";
import { prisma } from "../../src/db/prisma.ts";
import { createKafka, createProducer, messageSentTopic } from "../../src/kafka/client.ts";
import { publishOutboxBatch } from "../../src/kafka/outbox-publisher.ts";

const schema = `outbox_check_${randomUUID().replaceAll("-", "")}`;
const createTestClient = () =>
  new PrismaClient({
    adapter: new PrismaPg(
      { connectionString: process.env.DATABASE_URL, options: `-c search_path=${schema}` },
      { schema },
    ),
  });

const db = createTestClient();
const contender = createTestClient();
const producer = createProducer();
const restartedProducer = createProducer();
const admin = createKafka().admin();
const compose = (...args: string[]) =>
  execFileSync("docker", ["compose", ...args], { stdio: "inherit", timeout: 120_000 });

async function topicSize() {
  const offsets = await admin.fetchTopicOffsets(messageSentTopic);
  return offsets.reduce((sum, { offset }) => sum + BigInt(offset), 0n);
}

let schemaCreated = false;
let restoreKafka = false;

try {
  await admin.connect();
  await admin.createTopics({
    topics: [{ topic: messageSentTopic, numPartitions: 3, replicationFactor: 1 }],
  });
  const before = await topicSize();
  await producer.connect();

  await prisma.$executeRawUnsafe(`CREATE SCHEMA "${schema}"`);
  schemaCreated = true;
  const migration = await readFile(
    new URL(
      "../../prisma/migrations/20261108000000_add_outbox_event/migration.sql",
      import.meta.url,
    ),
    "utf8",
  );
  const orderMigration = await readFile(
    new URL(
      "../../prisma/migrations/20261108010000_chat_event_order/migration.sql",
      import.meta.url,
    ),
    "utf8",
  );
  for (const statement of (
    migration +
    'CREATE TABLE "Chat" ("id" TEXT PRIMARY KEY);' +
    orderMigration
  )
    .split(";")
    .filter((part) => part.trim())) {
    await db.$executeRawUnsafe(statement);
  }
  const messageId = randomUUID();
  const event = await db.outboxEvent.create({
    data: {
      type: messageSentTopic,
      aggregateId: messageId,
      payload: {
        messageId,
        chatId: randomUUID(),
        senderId: randomUUID(),
        createdAt: new Date().toISOString(),
      },
    },
  });
  const readEvent = () => db.outboxEvent.findUniqueOrThrow({ where: { id: event.id } });

  restoreKafka = true;
  compose("stop", "kafka");
  let kafkaRejected = false;
  await assert.rejects(
    publishOutboxBatch(db, {
      async send(record) {
        try {
          return await producer.send(record);
        } catch (error) {
          kafkaRejected = true;
          throw error;
        }
      },
    }),
  );
  assert.ok(kafkaRejected);
  assert.deepEqual(await readEvent(), event);
  console.log("Kafka offline: send failed and the event stayed PENDING");

  compose("up", "-d", "--wait", "kafka");
  restoreKafka = false;
  await restartedProducer.connect();

  assert.equal(
    await publishOutboxBatch(db, {
      async send(record) {
        assert.equal(record.acks, -1);
        assert.deepEqual(record.messages, [
          {
            key: messageId,
            value: JSON.stringify({
              id: event.id,
              type: event.type,
              aggregateId: messageId,
              payload: event.payload,
              createdAt: event.createdAt,
            }),
          },
        ]);
        assert.deepEqual(await readEvent(), event);
        assert.equal(await publishOutboxBatch(contender, restartedProducer), 0);
        const ack = await producer.send(record);
        assert.equal(ack.length, 1);
        assert.equal(ack[0].errorCode, 0);
        assert.deepEqual(await readEvent(), event);
        return ack;
      },
    }),
    1,
  );
  const published = await readEvent();
  assert.equal(published.status, "PUBLISHED");
  assert.ok(published.publishedAt);
  console.log("Kafka restored: ACK received, concurrent worker skipped the locked row, DB updated");

  assert.equal(await publishOutboxBatch(contender, restartedProducer), 0);
  assert.deepEqual(await readEvent(), published);
  assert.equal(await topicSize(), before + 1n);
  console.log("Restart: published row skipped and Kafka offsets show exactly one new record");
} finally {
  try {
    if (restoreKafka) compose("up", "-d", "--wait", "kafka");
  } finally {
    try {
      if (schemaCreated) await prisma.$executeRawUnsafe(`DROP SCHEMA "${schema}" CASCADE`);
    } finally {
      await Promise.all([
        admin.disconnect(),
        producer.disconnect(),
        restartedProducer.disconnect(),
        db.$disconnect(),
        contender.$disconnect(),
        prisma.$disconnect(),
      ]);
    }
  }
}
