import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { setTimeout } from "node:timers/promises";
import { prisma } from "../../src/db/prisma.ts";
import { createKafka, messageSentTopic } from "../../src/kafka/client.ts";

const execute = promisify(execFile);
process.env.MONGODB_DB = `analytics_replay_check_${randomUUID().replaceAll("-", "")}`;
const { connectMongo, closeMongo } = await import("../../src/mongo/client.ts");
const db = await connectMongo();
const events = db.collection("events");
const notifications = db.collection("notifications");
const jobs = db.collection("notification_jobs");
const admin = createKafka().admin();
const consumer = createKafka().consumer({
  groupId: `analytics-replay-check-${randomUUID()}`,
  allowAutoTopicCreation: false,
});
const now = Date.now();
const day = 86_400_000;
const range = { from: new Date(now - 10 * day), to: new Date(now - 10 * day + 1000) };
const fixtures: string[] = [];
const chatId = randomUUID();
const senderId = randomUUID();

async function source(createdAt: Date, status: "PENDING" | "PUBLISHED" = "PUBLISHED") {
  const id = randomUUID();
  const messageId = randomUUID();
  fixtures.push(id);
  const chatSequence = BigInt(fixtures.length);
  const payload = {
    messageId,
    chatId,
    chatSequence: chatSequence.toString(),
    senderId,
    createdAt: createdAt.toISOString(),
    recipientIds: [],
    simulatePushFailure: false,
    textLength: 12,
    attachmentCount: 0,
  };
  await prisma.outboxEvent.create({
    data: {
      id,
      type: messageSentTopic,
      aggregateId: messageId,
      chatId,
      chatSequence,
      payload,
      // Deliberately crosses both adjacent window boundaries; only payload time counts.
      createdAt: new Date(createdAt.getTime() + 2000),
      status,
      publishedAt: status === "PUBLISHED" ? new Date() : null,
    },
  });
  return { id, messageId, createdAt, payload };
}

async function replay(
  apply = false,
  limit?: string,
  failure?: RegExp,
  selectedRange = range,
  expectedRecords = 2,
) {
  const args = [
    "run",
    "task10:replay",
    "--",
    selectedRange.from.toISOString(),
    selectedRange.to.toISOString(),
    ...(apply ? ["--apply"] : []),
  ];
  console.log(
    `$ KAFKA_BROKERS=127.0.0.1:1${limit ? ` ANALYTICS_REPLAY_MAX_RECORDS=${limit}` : ""} npm ${args.join(" ")}`,
  );
  const result = await execute("npm", args, {
    env: {
      ...process.env,
      KAFKA_BROKERS: "127.0.0.1:1",
      ...(limit ? { ANALYTICS_REPLAY_MAX_RECORDS: limit } : {}),
    },
    timeout: 30_000,
  }).then(
    (r) => ({ ...r, code: 0 }),
    (e: { stdout: string; stderr: string; code: number }) => e,
  );
  console.log(result.stdout.trim());
  if (result.stderr) console.log(result.stderr.trim());
  if (failure) {
    assert.notEqual(result.code, 0);
    assert.match(result.stderr, failure);
  } else {
    assert.equal(result.code, 0);
    assert.match(result.stdout, /source: 'outbox'/);
    assert.match(result.stdout, new RegExp(`verified: ${expectedRecords}\\b`));
  }
  assert.equal((await db.listCollections({ name: /^analytics_replay_/ }).toArray()).length, 0);
}

async function assertAbsentFromKafka(ids: string[]) {
  await admin.connect();
  const offsets = await admin.fetchTopicOffsets(messageSentTopic);
  const pending = new Map(
    offsets.map((p) => [p.partition, { next: BigInt(p.low), end: BigInt(p.high) }]),
  );
  if ([...pending.values()].every((p) => p.next === p.end)) return;
  let failure: unknown;
  consumer.on(consumer.events.CRASH, ({ payload }) => {
    failure = payload.error;
  });
  await consumer.connect();
  await consumer.subscribe({ topic: messageSentTopic, fromBeginning: true });
  await consumer.run({
    autoCommit: false,
    eachBatch: async ({ batch, heartbeat, pause }) => {
      const p = pending.get(batch.partition);
      if (!p || p.next >= p.end) {
        pause();
        return;
      }
      try {
        for (const message of batch.messages) {
          if (BigInt(message.offset) >= p.end) break;
          for (const id of ids)
            assert.ok(!message.value?.toString().includes(id), `Fixture found in Kafka: ${id}`);
          p.next = BigInt(message.offset) + 1n;
        }
        await heartbeat();
        if (p.next >= p.end) pause();
      } catch (e) {
        failure = e;
        pause();
      }
    },
  });
  const deadline = Date.now() + 60_000;
  while (!failure && [...pending.values()].some((p) => p.next < p.end)) {
    assert.ok(Date.now() < deadline, "Kafka absence check timed out");
    await setTimeout(100);
  }
  if (failure) throw failure;
  await consumer.disconnect();
  console.log(
    "PASS: fixture messageIds absent from retained main Kafka snapshot; no records published by test",
  );
}

try {
  const first = await source(range.from);
  const second = await source(new Date(range.from.getTime() + 1));
  const outside = await source(range.to);
  await assertAbsentFromKafka([first.messageId, second.messageId, outside.messageId]);
  for (const fixture of [first, second, outside]) {
    const row = await prisma.outboxEvent.findUniqueOrThrow({ where: { id: fixture.id } });
    assert.equal(typeof row.chatSequence, "bigint");
    assert.ok(row.chatSequence! > 0n);
    assert.equal(row.sourceCreatedAt?.getTime(), fixture.createdAt.getTime());
    assert.notEqual(row.createdAt.getTime(), fixture.createdAt.getTime());
  }
  console.log(
    "PASS: sendMessage-shaped Outbox rows have nonzero BigInt sequences and derived payload timestamps",
  );
  const wrong = {
    type: messageSentTopic,
    messageId: first.messageId,
    chatId,
    userId: senderId,
    createdAt: first.createdAt,
    meta: { textLength: 999, attachmentCount: 9 },
  };
  const firstInsert = await events.insertOne({ ...wrong });
  await events.insertOne({ ...wrong, messageId: outside.messageId, createdAt: outside.createdAt });
  await notifications.insertOne({ chatId, userId: senderId, sentinel: true });
  await jobs.insertOne({ chatId, sentinel: true });
  const snapshot = () => events.find().sort({ messageId: 1 }).toArray();
  const initial = await snapshot();
  const untouchedNotifications = await notifications.find().toArray();
  const untouchedJobs = await jobs.find().toArray();
  await replay();
  assert.deepEqual(await snapshot(), initial);
  await replay(true);
  assert.deepEqual((await events.findOne({ _id: firstInsert.insertedId }))?.meta, {
    textLength: 12,
    attachmentCount: 0,
  });
  assert.equal(await events.countDocuments(), 3);
  assert.equal(await events.countDocuments({ messageId: second.messageId }), 1);
  const firstWindow = await snapshot();
  await replay(true);
  assert.deepEqual(await snapshot(), firstWindow);
  const adjacent = { from: range.to, to: new Date(range.to.getTime() + 1000) };
  await replay(false, undefined, undefined, adjacent, 1);
  assert.deepEqual(await snapshot(), firstWindow);
  await replay(true, undefined, undefined, adjacent, 1);
  assert.deepEqual((await events.findOne({ messageId: outside.messageId }))?.meta, {
    textLength: 12,
    attachmentCount: 0,
  });
  const repaired = await snapshot();
  await replay(true, undefined, undefined, adjacent, 1);
  assert.deepEqual(await snapshot(), repaired);
  const firstIds = await events.distinct("messageId", {
    createdAt: { $gte: range.from, $lt: range.to },
  });
  const nextIds = await events.distinct("messageId", {
    createdAt: { $gte: adjacent.from, $lt: adjacent.to },
  });
  assert.deepEqual(firstIds.sort(), [first.messageId, second.messageId].sort());
  assert.deepEqual(nextIds, [outside.messageId]);
  assert.equal(new Set([...firstIds, ...nextIds]).size, 3);
  assert.equal(await events.countDocuments(), 3);
  console.log(
    "PASS: adjacent [from,to) windows select exactly 2 and 1 events by payload time; no gaps/overlap despite 2000ms Outbox delay",
  );
  console.log("PASS: 10-day-old Outbox, dry-run, correction, restore, repeat apply, outside range");

  await replay(true, "1", /staging limit of 1/);
  assert.deepEqual(await snapshot(), repaired);
  await prisma.outboxEvent.update({
    where: { id: second.id },
    data: { payload: { broken: true } },
  });
  await replay(true, undefined, /Invalid Outbox payload/);
  assert.deepEqual(await snapshot(), repaired);
  await prisma.outboxEvent.update({ where: { id: second.id }, data: { payload: second.payload } });
  const conflict = await source(new Date(range.from.getTime() + 2));
  await prisma.outboxEvent.update({
    where: { id: conflict.id },
    data: {
      aggregateId: first.messageId,
      payload: { ...first.payload, textLength: 13 },
    },
  });
  await replay(true, undefined, /Conflicting or repeated Outbox messageId/);
  assert.deepEqual(await snapshot(), repaired);
  await prisma.outboxEvent.delete({ where: { id: conflict.id } });
  const unexpected = await events.insertOne({ ...wrong, messageId: randomUUID() });
  await replay(true, undefined, /without a verified source/);
  await events.deleteOne({ _id: unexpected.insertedId });
  await events.updateOne({ _id: firstInsert.insertedId }, { $set: { createdAt: range.to } });
  await replay(true, undefined, /outside the selected range/);
  await events.updateOne({ _id: firstInsert.insertedId }, { $set: { createdAt: first.createdAt } });
  assert.deepEqual(await snapshot(), repaired);
  assert.deepEqual(await notifications.find().toArray(), untouchedNotifications);
  assert.deepEqual(await jobs.find().toArray(), untouchedJobs);
  console.log(
    "PASS: malformed payload, staging overflow, source/target conflicts fail before apply; staging removed; notifications and jobs unchanged",
  );
} finally {
  try {
    await prisma.outboxEvent.deleteMany({ where: { id: { in: fixtures } } });
    // Only this run's isolated Mongo database is removed; Docker volumes are untouched.
    await db.dropDatabase();
  } finally {
    await Promise.all([
      consumer.disconnect(),
      admin.disconnect(),
      prisma.$disconnect(),
      closeMongo(),
    ]);
  }
}
