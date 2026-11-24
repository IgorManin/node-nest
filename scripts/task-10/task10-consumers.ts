import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { setTimeout } from "node:timers/promises";
import { AssignerProtocol } from "kafkajs";
import { MongoClient } from "mongodb";
import { prisma } from "../../src/db/prisma.ts";
import { createKafka, createProducer, messageSentTopic } from "../../src/kafka/client.ts";
import {
  messageConsumerRebalanceTimeoutMs,
  messageConsumerSessionTimeoutMs,
} from "../../src/kafka/consume-message-sent.ts";
import { verifyOrderedCutover } from "../../src/kafka/ordered-cutover.ts";
import { publishOutboxBatch } from "../../src/kafka/outbox-publisher.ts";
import type { MessageEvent } from "../../src/mongo/events.ts";
import { redis, redisPublisher, redisSubscriber } from "../../src/redis/client.ts";
import { messageVersionKey } from "../../src/redis/message-cache.ts";
import { heartbeat, presenceKey } from "../../src/redis/presence.ts";
import { recentChatsKey } from "../../src/redis/recent-chats.ts";
import { unreadKey } from "../../src/redis/unread.ts";
import { sendMessage } from "../../src/services/message.ts";

const runId = randomUUID();
const topic = `message.sent.check.${runId}`;
const groupPrefix = `messenger-check-${runId}`;
const mongoName = `messenger_check_${runId}`;
const mongoUrl = process.env.MONGODB_URL ?? "mongodb://localhost:27017";
assert.match(mongoUrl, /^mongodb:\/\/(?:localhost|127\.0\.0\.1)(?::[0-9]+)?(?:[/?]|$)/);
const mongo = new MongoClient(mongoUrl, {
  serverSelectionTimeoutMS: 2_000,
});
const db = mongo.db(mongoName);
const events = db.collection<Extract<MessageEvent, { type: "message.sent" }> & { _id: string }>(
  "events",
);
const notifications = db.collection("notifications");
const jobs = db.collection("notification_jobs");
const deadLetters = db.collection("consumer_dead_letters");
const producer = createProducer();
const secondProducer = createProducer();
const admin = createKafka().admin({ retry: { retries: 5 } });
const chatId = randomUUID();
const otherChatId = randomUUID();
const [senderId, onlineId, offlineId, lateId] = Array.from({ length: 4 }, randomUUID);
const userIds = [senderId, onlineId, offlineId, lateId];
const roles = ["analytics", "notifications"] as const;
type Role = (typeof roles)[number];

type Worker = { processHandle: ChildProcess; logs: string; closed: Promise<unknown[]> };

function start(role: Role, sourceTopic = topic, prefix = groupPrefix): Worker {
  const processHandle = spawn(
    process.execPath,
    ["--import", "tsx", "src/kafka/run-consumer.ts", role],
    {
      env: {
        ...process.env,
        MONGODB_DB: mongoName,
        NOTIFICATION_RETRY_INITIAL_MS: "2200",
        NOTIFICATION_RETRY_MAX_MS: "5000",
        NOTIFICATION_RETRY_MAX_ATTEMPTS: "3",
        NOTIFICATION_RETRY_WINDOW_MS: "35000",
        NOTIFICATION_LEASE_MS: "1000",
        KAFKA_CONSUMER_TOPIC: sourceTopic,
        KAFKA_CONSUMER_GROUP_PREFIX: prefix,
      },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  const worker = {
    processHandle,
    logs: "",
    closed: once(processHandle, "close"),
  };
  for (const stream of [processHandle.stdout, processHandle.stderr]) {
    stream.on("data", (chunk: Buffer) => {
      worker.logs = (worker.logs + chunk.toString()).slice(-12_000);
    });
  }
  workers.push(worker);
  return worker;
}

const workers: Worker[] = [];

async function stop(worker: Worker) {
  if (worker.processHandle.exitCode === null && worker.processHandle.signalCode === null) {
    worker.processHandle.kill("SIGTERM");
  }
  const [code] = await worker.closed;
  assert.equal(code, 0, worker.logs);
}

async function until(label: string, condition: () => Promise<boolean>, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  do {
    try {
      if (await condition()) return;
    } catch (error) {
      if (!(error instanceof Error) || error.name !== "KafkaJSGroupCoordinatorNotFound")
        throw error;
    }
    await setTimeout(250);
  } while (Date.now() < deadline);
  throw new Error(`Timed out: ${label}`);
}

async function offset(role: Role, partition: number, sourceTopic = topic, prefix = groupPrefix) {
  const [result] = await admin.fetchOffsets({
    groupId: `${prefix}-${role}`,
    topics: [sourceTopic],
  });
  return BigInt(result.partitions.find((item) => item.partition === partition)?.offset ?? "-1");
}

async function publish(key: string, value: string) {
  const [ack] = await producer.send({ topic, acks: -1, messages: [{ key, value }] });
  assert.ok(ack.baseOffset);
  return { partition: ack.partition, next: BigInt(ack.baseOffset) + 1n };
}

async function committed(record: Awaited<ReturnType<typeof publish>>) {
  const offsets = await Promise.all(roles.map((role) => offset(role, record.partition)));
  return offsets.every((value) => value >= record.next);
}

async function envelope(text: string, targetChat = chatId) {
  const message = await sendMessage(targetChat, senderId, text);
  const event = await prisma.outboxEvent.findFirstOrThrow({ where: { aggregateId: message.id } });
  const { id, type, aggregateId, payload, createdAt } = event;
  return {
    id,
    messageId: message.id,
    key: message.chatId,
    value: JSON.stringify({ id, type, aggregateId, payload, createdAt }),
  };
}

const compose = (...args: string[]) =>
  execFileSync("docker", ["compose", ...args], { stdio: "inherit", timeout: 120_000 });

let fixturesCreated = false;
let restoreMongo = false;
let checksPassed = false;
try {
  await admin.connect();
  await producer.connect();
  await secondProducer.connect();
  assert.equal(
    await prisma.outboxEvent.count({ where: { status: "PENDING" } }),
    0,
    "Use an isolated PostgreSQL with no pending events",
  );
  await mongo.connect();
  await admin.createTopics({
    topics: [topic, messageSentTopic].map((topic) => ({
      topic,
      numPartitions: 3,
      replicationFactor: 1,
    })),
  });
  await prisma.$transaction([
    prisma.user.createMany({
      data: userIds.map((id) => ({
        id,
        username: `consumer-${id}`,
        email: `${id}@example.invalid`,
      })),
    }),
    ...[chatId, otherChatId].map((id) =>
      prisma.chat.create({
        data: {
          id,
          type: "GROUP",
          members: { create: [senderId, onlineId, offlineId].map((userId) => ({ userId })) },
        },
      }),
    ),
  ]);
  fixturesCreated = true;

  const analytics = start("analytics");
  start("analytics");
  const notification = start("notifications");
  const secondaryNotification = start("notifications");
  await until("two group members per role", async () => {
    const { groups } = await admin.describeGroups(roles.map((role) => `${groupPrefix}-${role}`));
    return groups.every((group) => group.state === "Stable" && group.members.length === 2);
  });

  const first = await envelope("Consumer integration");
  await prisma.chatMember.create({ data: { chatId, userId: lateId } });
  await heartbeat(onlineId);
  let initial: Awaited<ReturnType<typeof publish>> | undefined;
  assert.equal(
    await publishOutboxBatch(
      prisma,
      {
        async send(record) {
          assert.equal(record.messages[0].key, chatId);
          const ack = await producer.send(record);
          assert.ok(ack[0].baseOffset);
          initial = { partition: ack[0].partition, next: BigInt(ack[0].baseOffset) + 1n };
          return ack;
        },
      },
      true,
      topic,
    ),
    1,
  );
  assert.ok(initial);
  const firstOffset = initial;
  await until("both groups commit initial event", () => committed(firstOffset));
  await until(
    "initial notification delivered",
    async () => (await notifications.countDocuments({ eventId: first.id })) === 1,
  );
  const saved = await events.findOne({ _id: first.id });
  assert.ok(saved);
  assert.equal(saved.userId, senderId);
  assert.equal(saved.messageId, first.messageId);
  assert.ok(saved.createdAt instanceof Date);
  assert.deepEqual(saved.meta, { textLength: "Consumer integration".length, attachmentCount: 0 });
  assert.deepEqual(await notifications.distinct("userId", { eventId: first.id }), [offlineId]);

  await redis.del(presenceKey(onlineId));
  const duplicate = await publish(first.key, first.value);
  await until("both groups commit duplicate", () => committed(duplicate));
  assert.equal(await events.countDocuments({ _id: first.id }), 1);
  assert.equal(await notifications.countDocuments({ eventId: first.id }), 1);
  assert.deepEqual(await notifications.distinct("userId", { eventId: first.id }), [offlineId]);
  console.log(
    "Both groups processed independently; duplicate, late join and presence change verified",
  );

  const second = await envelope("Second message");
  const third = await envelope("Third message");
  let other: Awaited<ReturnType<typeof envelope>> | undefined;
  const failedAfterAck = new Error("Simulated publisher crash after Kafka ACK");
  await assert.rejects(
    publishOutboxBatch(
      prisma,
      {
        async send(record) {
          assert.deepEqual(
            record.messages.map(({ key }) => key),
            [chatId],
          );
          assert.equal(JSON.parse(String(record.messages[0].value)).id, second.id);
          other = await envelope("Independent chat", otherChatId);
          const otherEvent = other;
          assert.equal(
            await publishOutboxBatch(
              prisma,
              {
                async send(independent) {
                  assert.deepEqual(
                    independent.messages.map(({ key }) => key),
                    [otherChatId],
                  );
                  assert.equal(JSON.parse(String(independent.messages[0].value)).id, otherEvent.id);
                  return secondProducer.send(independent);
                },
              },
              true,
              topic,
            ),
            1,
          );
          await producer.send(record);
          throw failedAfterAck;
        },
      },
      true,
      topic,
    ),
    failedAfterAck,
  );

  assert.equal(
    (await prisma.outboxEvent.findUniqueOrThrow({ where: { id: second.id } })).status,
    "PENDING",
  );
  assert.equal(
    (await prisma.outboxEvent.findUniqueOrThrow({ where: { id: third.id } })).status,
    "PENDING",
  );
  assert.equal(await publishOutboxBatch(prisma, secondProducer, true, topic), 1);
  assert.equal(await publishOutboxBatch(prisma, secondProducer, true, topic), 1);
  const marker = await publish(third.key, third.value);
  await until("ordered notifications", () => committed(marker));

  const ordered = await notifications
    .find({ chatId, userId: offlineId })
    .sort({ $natural: 1 })
    .toArray();
  assert.deepEqual(
    ordered.map(({ messageId, chatSequence }) => [messageId, String(chatSequence)]),
    [
      [first.messageId, "1"],
      [second.messageId, "2"],
      [third.messageId, "3"],
    ],
  );
  assert.ok(other);
  assert.equal(
    (await prisma.outboxEvent.findUniqueOrThrow({ where: { id: other.id } })).status,
    "PUBLISHED",
  );
  assert.equal(
    await events.countDocuments({ type: "message.sent", messageId: second.messageId }),
    1,
  );

  // Remove only one synthetic fixture to reproduce a partial fan-out.
  await until(
    "third fan-out fully completed",
    async () => (await jobs.countDocuments({ messageId: third.messageId, status: "sent" })) === 3,
  );
  await notifications.deleteOne({ messageId: third.messageId, userId: offlineId });
  await jobs.updateOne(
    { messageId: third.messageId, userId: offlineId },
    { $set: { status: "pending" } },
  );
  await heartbeat(offlineId);
  const alternate = await publish(
    third.key,
    JSON.stringify({ ...JSON.parse(third.value), id: randomUUID() }),
  );
  await until(
    "different event ID and partial fan-out",
    async () =>
      (await committed(alternate)) &&
      (await notifications.countDocuments({ messageId: third.messageId })) === 3,
  );
  assert.equal(await jobs.countDocuments({ messageId: third.messageId }), 3);
  assert.equal(
    await events.countDocuments({ type: "message.sent", messageId: third.messageId }),
    1,
  );
  assert.equal(
    await db.collection("notification_plans").countDocuments({ messageId: third.messageId }),
    1,
  );
  assert.deepEqual(
    (await notifications.distinct("userId", { messageId: third.messageId })).sort(),
    [offlineId, onlineId, lateId].sort(),
  );
  await redis.del(presenceKey(offlineId));
  console.log(
    "Ordered outbox, two publishers and consumers, ACK retry and business-key fan-out verified",
  );

  const pending = await envelope("Mongo outage");
  restoreMongo = true;
  compose("stop", "mongo");
  const duringOutage = await publish(pending.key, pending.value);
  await until("consumer retries while MongoDB is stopped", async () =>
    workers.some(({ logs }) => logs.includes("Consumer will retry") && logs.includes(pending.id)),
  );
  for (const role of roles) {
    assert.ok((await offset(role, duringOutage.partition)) < duringOutage.next);
  }
  await stop(notification);
  compose("up", "-d", "--wait", "mongo");
  restoreMongo = false;
  const resumedNotification = start("notifications");
  await until("both groups commit after MongoDB recovery", () => committed(duringOutage));
  assert.equal(await events.countDocuments({ _id: pending.id }), 1);
  await until(
    "outage notification jobs delivered",
    async () => (await notifications.countDocuments({ eventId: pending.id })) === 3,
  );
  assert.equal(analytics.processHandle.exitCode, null);
  console.log("MongoDB outage: offsets stayed uncommitted; live and restarted workers recovered");

  const notificationGroupId = `${groupPrefix}-notifications`;
  const partitionCount = (await admin.fetchTopicOffsets(topic)).length;
  let previousMembers: string[] = [];
  await until("both Notification Consumers joined before SIGKILL", async () => {
    const {
      groups: [group],
    } = await admin.describeGroups([notificationGroupId]);
    if (group.state !== "Stable" || group.members.length !== 2) return false;
    previousMembers = group.members.map(({ memberId }) => memberId);
    return true;
  });

  await heartbeat(onlineId);
  await heartbeat(lateId);
  const failed = await envelope("!fail permanent test");
  await prisma.message.update({
    where: { id: failed.messageId },
    data: { text: "Edited after send" },
  });
  const failOffset = await publish(failed.key, failed.value);
  const failedKey = { messageId: failed.messageId, userId: offlineId };
  await until(
    "first failed attempt and Kafka commit",
    async () => (await committed(failOffset)) && (await jobs.findOne(failedKey))?.attempts === 1,
  );
  assert.ok(await events.findOne({ type: "message.sent", messageId: failed.messageId }));
  assert.equal(await jobs.countDocuments({ messageId: failed.messageId }), 1);

  await redis.del(presenceKey(onlineId));
  const following = await envelope("Same chat after !fail");
  const independent = await envelope("Other chat after !fail", otherChatId);
  await publish(following.key, following.value);
  await publish(independent.key, independent.value);
  await until(
    "other recipient and chat progressed",
    async () =>
      !!(await notifications.findOne({ messageId: following.messageId, userId: onlineId })) &&
      !!(await notifications.findOne({ messageId: independent.messageId, userId: offlineId })),
  );
  assert.equal(
    await notifications.countDocuments({ messageId: following.messageId, userId: offlineId }),
    0,
  );

  const leasedUntil = new Date(Date.now() + 7_000);
  const leased = await jobs.updateOne(
    { ...failedKey, attempts: 1, status: "pending" },
    {
      $set: { leaseUntil: leasedUntil, leaseToken: "integration-held-lease" },
    },
  );
  assert.equal(leased.modifiedCount, 1);
  await setTimeout(2_300);
  assert.equal((await jobs.findOne(failedKey))?.attempts, 1);
  const killedAt = performance.now();
  for (const worker of [secondaryNotification, resumedNotification]) {
    worker.processHandle.kill("SIGKILL");
  }
  for (const worker of [secondaryNotification, resumedNotification]) {
    assert.deepEqual(await worker.closed, [null, "SIGKILL"]);
    workers.splice(workers.indexOf(worker), 1);
  }
  assert.equal((await jobs.findOne(failedKey))?.attempts, 1);
  start("notifications");
  const duplicateAfterKill = await publish(following.key, following.value);
  const malformed = await publish(randomUUID(), "not JSON");
  await until(
    "lease recovery and terminal failure",
    async () =>
      (await jobs.findOne(failedKey))?.status === "failed" &&
      !!(await notifications.findOne({ messageId: following.messageId, userId: offlineId })),
  );
  console.log(`MongoDB job recovered ${Math.round(performance.now() - killedAt)} ms after SIGKILL`);
  const terminal = await jobs.findOne(failedKey);
  assert.equal(terminal?.attempts, 3);
  assert.equal(terminal?.history.length, 3);
  assert.equal(
    terminal?.history[0].nextAttemptAt.getTime() - terminal?.history[0].at.getTime(),
    2_200,
  );
  assert.equal(
    terminal?.history[1].nextAttemptAt.getTime() - terminal?.history[1].at.getTime(),
    4_400,
  );
  assert.ok(terminal?.history[1].at >= leasedUntil);
  assert.equal(await notifications.countDocuments({ messageId: failed.messageId }), 0);
  assert.equal(
    await notifications.countDocuments({ messageId: following.messageId, userId: offlineId }),
    1,
  );
  const inspection = JSON.parse(
    execFileSync(
      process.execPath,
      [
        "--import",
        "tsx",
        "scripts/task-10/task10-notification-failures.ts",
        failed.messageId,
        offlineId,
      ],
      { encoding: "utf8", env: { ...process.env, MONGODB_DB: mongoName } },
    ),
  );
  assert.equal(inspection.count, 1);
  assert.equal(inspection.entries[0].history.length, 3);
  console.log(
    "D-12: !fail analytics, backoff, independent pairs, lease, SIGKILL recovery and terminal release verified",
  );

  // SIGKILL does not send LeaveGroup. The coordinator can retain old members
  // for one session, then still need another rebalance round before assignment.
  await until(
    "replacement Notification Consumer owns every partition",
    async () => {
      const {
        groups: [group],
      } = await admin.describeGroups([notificationGroupId]);
      if (group.state !== "Stable" || group.members.length !== 1) return false;
      const [member] = group.members;
      if (previousMembers.includes(member.memberId)) return false;
      const assignment = AssignerProtocol.MemberAssignment.decode(member.memberAssignment);
      return assignment?.assignment[topic]?.length === partitionCount;
    },
    messageConsumerSessionTimeoutMs + messageConsumerRebalanceTimeoutMs + 10_000,
  );
  const assignedAt = performance.now();
  console.log(
    `Kafka reassigned all partitions ${Math.round(assignedAt - killedAt)} ms after SIGKILL`,
  );
  await until(
    "both groups commit quarantined record and replayed event",
    async () => (await committed(malformed)) && (await committed(duplicateAfterKill)),
    10_000,
  );
  console.log(
    `Both groups committed backlog ${Math.round(performance.now() - assignedAt)} ms after assignment`,
  );
  assert.equal(await jobs.countDocuments({ messageId: following.messageId, userId: offlineId }), 1);
  assert.equal(
    await notifications.countDocuments({ messageId: following.messageId, userId: offlineId }),
    1,
  );
  assert.equal(
    await deadLetters.countDocuments({
      topic,
      partition: malformed.partition,
      offset: (malformed.next - 1n).toString(),
    }),
    2,
  );
  console.log("Malformed record durably quarantined once per group");

  const historical = await admin.fetchTopicOffsets(messageSentTopic);
  const probePrefix = `${groupPrefix}-history`;
  process.env.KAFKA_CONSUMER_GROUP_PREFIX = probePrefix;
  process.env.KAFKA_LEGACY_END_OFFSETS = JSON.stringify(
    Object.fromEntries(historical.map(({ partition, offset }) => [partition, offset])),
  );
  if (historical.some(({ offset }) => offset !== "0")) {
    await assert.rejects(verifyOrderedCutover(), /has not drained legacy partition/);
  }
  for (const role of roles) start(role, messageSentTopic, probePrefix);
  await until("both groups consume existing message.sent history", async () => {
    const { groups } = await admin.describeGroups(roles.map((role) => `${probePrefix}-${role}`));
    if (!groups.every((group) => group.state === "Stable" && group.members.length === 1))
      return false;
    for (const role of roles) {
      for (const { partition, offset: end, low } of historical) {
        if (
          end !== low &&
          (await offset(role, partition, messageSentTopic, probePrefix)) < BigInt(end)
        )
          return false;
      }
    }
    return true;
  });
  await verifyOrderedCutover();
  const legacy = await deadLetters.countDocuments({
    topic: messageSentTopic,
    reason: "Legacy event has no matching PostgreSQL message",
  });
  checksPassed = true;
  console.log(
    `Historical topic processed; ${legacy} quarantined legacy record(s) across both groups`,
  );
} catch (error) {
  for (const { logs } of workers) if (logs) console.error(logs);
  throw error;
} finally {
  try {
    if (restoreMongo) compose("up", "-d", "--wait", "mongo");
  } finally {
    try {
      if (checksPassed) await Promise.all(workers.map(stop));
      else await Promise.allSettled(workers.map(stop));
    } finally {
      try {
        if (fixturesCreated) {
          await prisma.$transaction([
            prisma.outboxEvent.deleteMany({
              where: { chatId: { in: [chatId, otherChatId] } },
            }),
            prisma.message.deleteMany({ where: { chatId: { in: [chatId, otherChatId] } } }),
            prisma.chatMember.deleteMany({ where: { chatId: { in: [chatId, otherChatId] } } }),
            prisma.chat.deleteMany({ where: { id: { in: [chatId, otherChatId] } } }),
            prisma.user.deleteMany({ where: { id: { in: userIds } } }),
          ]);
          await redis.del(
            messageVersionKey(chatId),
            messageVersionKey(otherChatId),
            ...userIds.flatMap((id) => [presenceKey(id), unreadKey(id), recentChatsKey(id)]),
          );
        }
        for (const { name } of await db.listCollections({}, { nameOnly: true }).toArray()) {
          await db.collection(name).deleteMany({});
        }
      } finally {
        redis.disconnect();
        redisPublisher.disconnect();
        redisSubscriber.disconnect();
        await Promise.all([
          producer.disconnect(),
          secondProducer.disconnect(),
          admin.disconnect(),
          prisma.$disconnect(),
          mongo.close(),
        ]);
      }
    }
  }
}
