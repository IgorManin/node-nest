import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { setTimeout } from "node:timers/promises";
import { Kafka, type Consumer, type ConsumerConfig } from "kafkajs";
import { MongoClient } from "mongodb";
import type { PrepareMessageBatch } from "../../src/kafka/consume-message-sent.ts";

assert.ok(process.env.COMPOSE_PROJECT_NAME?.startsWith("task10-batch-check-"));
assert.match(process.env.MONGODB_URL ?? "", /^mongodb:\/\/(localhost|127\.0\.0\.1):/);
process.env.MONGODB_DB = `messenger_batch_check_${randomUUID().replaceAll("-", "")}`;
const { consumeMessageSent, notificationBatchSize } =
  await import("../../src/kafka/consume-message-sent.ts");
const { prepareNotificationBatch, consumeNotifications, takeNotificationTimings } =
  await import("../../src/kafka/notification-consumer.ts");
const { createKafka, createProducer } = await import("../../src/kafka/client.ts");
const { redis, redisPublisher, redisSubscriber } = await import("../../src/redis/client.ts");
const { presenceKey, heartbeat: presenceHeartbeat } = await import("../../src/redis/presence.ts");
const { closeMongo } = await import("../../src/mongo/client.ts");
const { prisma } = await import("../../src/db/prisma.ts");
const mongoUrl = process.env.MONGODB_URL;
assert.ok(mongoUrl);
const mongo = new MongoClient(mongoUrl);
const db = mongo.db(process.env.MONGODB_DB);
const admin = createKafka().admin({ retry: { retries: 5 } });
const producer = createProducer();
const recipient = randomUUID(),
  sender = randomUUID(),
  chat = randomUUID();
const releaseGates: (() => void)[] = [];
function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>((done) => {
    resolve = done;
  });
  releaseGates.push(() => resolve(undefined as T));
  return { promise, resolve };
}
async function until(label: string, fn: () => Promise<boolean>, ms = 90_000) {
  const deadline = Date.now() + ms;
  do {
    try {
      if (await fn()) return;
    } catch (error) {
      const coordinatorStarting =
        error instanceof Error &&
        (error.name === "KafkaJSGroupCoordinatorNotFound" ||
          ("code" in error && [14, 15, 16].includes(Number(error.code))));
      if (!coordinatorStarting) throw error;
    }
    await setTimeout(100);
  } while (Date.now() < deadline);
  throw new Error(`Timed out: ${label}`);
}
async function bounded<T>(promise: Promise<T>, label: string, ms = 100_000): Promise<T> {
  let timer: ReturnType<typeof globalThis.setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = globalThis.setTimeout(() => reject(new Error(`Timed out: ${label}`)), ms);
      }),
    ]);
  } finally {
    globalThis.clearTimeout(timer);
  }
}
function envelope(sequence: number, messageId = randomUUID()) {
  const id = randomUUID();
  return {
    key: chat,
    value: JSON.stringify({
      id,
      type: "message.sent",
      aggregateId: messageId,
      createdAt: new Date().toISOString(),
      payload: {
        messageId,
        chatId: chat,
        senderId: sender,
        recipientIds: [recipient],
        createdAt: new Date().toISOString(),
        chatSequence: String(sequence),
      },
    }),
    messageId,
    id,
  };
}
type Observed = {
  consumer: Consumer;
  groupId: string;
  commits: string[];
  failure: ReturnType<typeof deferred<unknown>>;
  onCommit?: (offset: string) => Promise<void>;
  failCommit?: () => void;
};
const observed: Observed[] = [];
const originalConsumer = Kafka.prototype.consumer;
// Test instrumentation only: real broker commits and real eachBatch failures.
Kafka.prototype.consumer = function (config: ConsumerConfig) {
  const consumer = originalConsumer.call(this, config);
  const record: Observed = {
    consumer,
    groupId: config.groupId,
    commits: [],
    failure: deferred<unknown>(),
  };
  observed.push(record);
  const commit = consumer.commitOffsets.bind(consumer);
  consumer.commitOffsets = async (offsets) => {
    record.failCommit?.();
    await commit(offsets);
    for (const { offset } of offsets) {
      record.commits.push(offset);
      await record.onCommit?.(offset);
    }
  };
  const run = consumer.run.bind(consumer);
  consumer.run = async (options) => {
    const eachBatch = options?.eachBatch;
    return run({
      ...options,
      ...(eachBatch
        ? {
            eachBatch: async (payload) => {
              try {
                await eachBatch(payload);
              } catch (error) {
                record.failure.resolve(error);
                throw error;
              }
            },
          }
        : {}),
    });
  };
  return consumer;
};
const running: { abort: AbortController; done: Promise<void> }[] = [];
async function start(topic: string, group: string, prepare: PrepareMessageBatch) {
  process.env.KAFKA_CONSUMER_TOPIC = topic;
  const abort = new AbortController();
  const done = consumeMessageSent(group, consumeNotifications, abort.signal, undefined, prepare);
  const entry = { abort, done };
  running.push(entry);
  const record = observed.at(-1);
  assert.ok(record);
  assert.equal(record.groupId, group);
  return { ...entry, record };
}
async function stop(entry: Awaited<ReturnType<typeof start>>) {
  entry.abort.abort();
  await bounded(entry.done, "consumer stop");
  const i = running.findIndex((x) => x.abort === entry.abort);
  if (i >= 0) running.splice(i, 1);
}
async function createCase(name: string, messages: { key: string; value: string }[]) {
  const topic = `message.sent.batchcheck.${randomUUID()}.${name}`;
  const group = `batchcheck-${randomUUID()}`;
  await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 1 }] });
  await producer.send({ topic, acks: -1, messages: messages.map((m) => ({ ...m, partition: 0 })) });
  await until("group coordinator ready", async () => {
    await committed(topic, group);
    return true;
  });
  return { topic, group };
}
async function committed(topic: string, group: string) {
  const [offsets] = await admin.fetchOffsets({ groupId: group, topics: [topic] });
  return BigInt(offsets.partitions[0].offset);
}
async function finished(topic: string, group: string, next: number) {
  await until("committed prefix", async () => (await committed(topic, group)) === BigInt(next));
}
const plans = db.collection("notification_plans"),
  jobs = db.collection("notification_jobs");
const letters = db.collection("consumer_dead_letters");
const compose = (...args: string[]) =>
  execFileSync("docker", ["compose", ...args], { stdio: "inherit", timeout: 120_000 });
let mongoStopped = false;
try {
  await Promise.all([mongo.connect(), admin.connect(), producer.connect()]);
  await redis.del(presenceKey(recipient));

  // Both duplicates are in the same fetched batch; presence changes between them.
  const first = envelope(1),
    duplicate = envelope(1, first.messageId);
  const duplicateCase = await createCase("duplicate", [first, duplicate]);
  takeNotificationTimings();
  const lengths: number[] = [];
  const duplicateWorker = await start(duplicateCase.topic, duplicateCase.group, async (events) => {
    lengths.push(events.length);
    const handle = await prepareNotificationBatch(events);
    return async (event) => {
      await handle(event);
      if (event.id === first.id) await presenceHeartbeat(recipient);
    };
  });
  await finished(duplicateCase.topic, duplicateCase.group, 2);
  await stop(duplicateWorker);
  assert.deepEqual(lengths, [2]);
  assert.deepEqual(duplicateWorker.record.commits, ["1", "2"]);
  assert.deepEqual((await plans.findOne({ messageId: first.messageId }))?.offlineIds, [recipient]);
  assert.equal(await jobs.countDocuments({ messageId: first.messageId }), 1);
  assert.equal((await jobs.findOne({ messageId: first.messageId }))?.eventId, first.id);
  const duplicateMetrics = takeNotificationTimings();
  assert.equal(duplicateMetrics.notificationOps.presence.calls, 1);
  assert.equal(duplicateMetrics.notificationOps.planUpsert.calls, 1);
  console.log(
    "RESULT",
    JSON.stringify({
      case: "duplicate-presence",
      committed: "2",
      jobs: 1,
      lengths,
      duplicateMetrics,
    }),
  );
  await redis.del(presenceKey(recipient));

  const boundedEvents = Array.from({ length: 65 }, (_, i) => envelope(i + 1));
  const boundedCase = await createCase("bounded", boundedEvents);
  const sizes: number[] = [];
  const boundedWorker = await start(boundedCase.topic, boundedCase.group, async (events) => {
    sizes.push(events.length);
    return prepareNotificationBatch(events);
  });
  await finished(boundedCase.topic, boundedCase.group, 65);
  await stop(boundedWorker);
  assert.deepEqual(sizes, [32, 32, 1]);
  assert.ok(sizes.every((x) => x <= notificationBatchSize));
  assert.equal(
    await jobs.countDocuments({ messageId: { $in: boundedEvents.map((e) => e.messageId) } }),
    65,
  );
  console.log("RESULT", JSON.stringify({ case: "bounded", committed: "65", jobs: 65, sizes }));

  // Stop real Mongo after prefix commit and after prefetch, before the next write.
  const outageEvents = [envelope(1), envelope(2), envelope(3)];
  const outage = await createCase("mongo", outageEvents);
  const secondEntered = deferred(),
    failNow = deferred(),
    reloadEntered = deferred(),
    resumeReload = deferred();
  let preparations = 0,
    failed = false;
  const outageWorker = await start(outage.topic, outage.group, async (events) => {
    if (++preparations > 1) {
      reloadEntered.resolve();
      await resumeReload.promise;
    }
    const handle = await prepareNotificationBatch(events);
    return async (event) => {
      if (event.messageId === outageEvents[1].messageId && !failed) {
        secondEntered.resolve();
        await failNow.promise;
        try {
          await handle(event);
        } catch (error) {
          failed = true;
          throw error;
        }
      } else await handle(event);
    };
  });
  await bounded(secondEntered.promise, "second message gate");
  await finished(outage.topic, outage.group, 1);
  mongoStopped = true;
  compose("stop", "mongo");
  failNow.resolve();
  await bounded(reloadEntered.promise, "Mongo write failed and batch retry started");
  assert.ok(failed);
  assert.equal(await committed(outage.topic, outage.group), 1n);
  compose("up", "-d", "--wait", "mongo");
  mongoStopped = false;
  assert.equal(
    await jobs.countDocuments({ messageId: { $in: outageEvents.map((e) => e.messageId) } }),
    1,
  );
  resumeReload.resolve();
  await finished(outage.topic, outage.group, 3);
  await stop(outageWorker);
  assert.deepEqual(outageWorker.record.commits, ["1", "2", "3"]);
  assert.equal(
    await jobs.countDocuments({ messageId: { $in: outageEvents.map((e) => e.messageId) } }),
    3,
  );
  console.log(
    "RESULT",
    JSON.stringify({
      case: "mongo-mid-batch",
      committedDuringFailure: "1",
      finalCommitted: "3",
      jobs: 3,
      preparations,
    }),
  );

  const valid = envelope(1),
    afterMalformed = envelope(2);
  const malformed = await createCase("malformed", [
    valid,
    { key: chat, value: "not JSON" },
    afterMalformed,
  ]);
  const malformedWorker = await start(malformed.topic, malformed.group, prepareNotificationBatch);
  malformedWorker.record.onCommit = async (offset) => {
    assert.equal(await committed(malformed.topic, malformed.group), BigInt(offset));
    assert.equal(await letters.countDocuments({ topic: malformed.topic }), offset === "1" ? 0 : 1);
    assert.equal(await jobs.countDocuments({ messageId: valid.messageId }), 1);
  };
  await finished(malformed.topic, malformed.group, 3);
  await stop(malformedWorker);
  assert.deepEqual(malformedWorker.record.commits, ["1", "2", "3"]);
  assert.equal(
    await jobs.countDocuments({ messageId: { $in: [valid.messageId, afterMalformed.messageId] } }),
    2,
  );
  assert.equal((await letters.findOne({ topic: malformed.topic }))?.offset, "1");
  console.log(
    "RESULT",
    JSON.stringify({
      case: "malformed-after-valid",
      commits: ["1", "2", "3"],
      jobs: 2,
      quarantine: 1,
    }),
  );

  // Real assignment loss: hold old handler beyond its session while a new member joins.
  const lostEvents = [envelope(1), envelope(2), envelope(3)];
  const lost = await createCase("assignment", lostEvents);
  const held = deferred(),
    release = deferred();
  const oldCalls: string[] = [];
  const old = await start(lost.topic, lost.group, async (events) => {
    const handle = await prepareNotificationBatch(events);
    return async (event) => {
      oldCalls.push(event.messageId);
      await handle(event);
      if (event.messageId === lostEvents[1].messageId) {
        held.resolve();
        await release.promise;
      }
    };
  });
  await bounded(held.promise, "old consumer held");
  await finished(lost.topic, lost.group, 1);
  const description = await admin.describeGroups([lost.group]);
  const previous = description.groups[0].members[0].memberId;
  const replacement = await start(lost.topic, lost.group, prepareNotificationBatch);
  await until(
    "new member owns partition after old session expires",
    async () => {
      const {
        groups: [group],
      } = await admin.describeGroups([lost.group]);
      return (
        group.state === "Stable" &&
        group.members.length === 1 &&
        group.members[0].memberId !== previous
      );
    },
    150_000,
  );
  await finished(lost.topic, lost.group, 3);
  release.resolve();
  const heartbeatFailure = await bounded(
    old.record.failure.promise,
    "old heartbeat rejects revoked generation",
  );
  await stop(old);
  await stop(replacement);
  assert.deepEqual(old.record.commits, ["1"]);
  assert.deepEqual(
    oldCalls,
    lostEvents.slice(0, 2).map((e) => e.messageId),
  );
  assert.equal(
    await jobs.countDocuments({ messageId: { $in: lostEvents.map((e) => e.messageId) } }),
    3,
  );
  console.log(
    "RESULT",
    JSON.stringify({
      case: "assignment-loss",
      oldCommits: old.record.commits,
      finalCommitted: String(await committed(lost.topic, lost.group)),
      jobs: 3,
      heartbeatFailure: String(heartbeatFailure),
    }),
  );

  // A commit transport failure must also stop the current batch before its tail.
  const commitEvents = [envelope(1), envelope(2)];
  const commitCase = await createCase("commit", commitEvents);
  const commitWorker = await start(commitCase.topic, commitCase.group, prepareNotificationBatch);
  commitWorker.record.failCommit = () => {
    commitWorker.abort.abort();
    throw new Error("Injected commit transport failure");
  };
  await bounded(commitWorker.record.failure.promise, "commit error");
  await stop(commitWorker);
  assert.equal(await committed(commitCase.topic, commitCase.group), -1n);
  assert.equal(
    await jobs.countDocuments({ messageId: { $in: commitEvents.map((e) => e.messageId) } }),
    1,
  );
  const retried = await start(commitCase.topic, commitCase.group, prepareNotificationBatch);
  await finished(commitCase.topic, commitCase.group, 2);
  await stop(retried);
  assert.equal(
    await jobs.countDocuments({ messageId: { $in: commitEvents.map((e) => e.messageId) } }),
    2,
  );
  console.log(
    "RESULT",
    JSON.stringify({
      case: "commit-error",
      committedAtFailure: "-1",
      jobsAtFailure: 1,
      finalCommitted: "2",
      finalJobs: 2,
    }),
  );
  console.log("PASS notification batch checks");
} finally {
  if (mongoStopped) compose("up", "-d", "--wait", "mongo");
  for (const entry of running) entry.abort.abort();
  for (const release of releaseGates) release();
  await bounded(Promise.allSettled(running.map((x) => x.done)), "cleanup consumers");
  Kafka.prototype.consumer = originalConsumer;
  await redis.del(presenceKey(recipient));
  await db.dropDatabase();
  redis.disconnect();
  redisPublisher.disconnect();
  redisSubscriber.disconnect();
  await Promise.all([
    admin.disconnect(),
    producer.disconnect(),
    mongo.close(),
    closeMongo(),
    prisma.$disconnect(),
  ]);
}
