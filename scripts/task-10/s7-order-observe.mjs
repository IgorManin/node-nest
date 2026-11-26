// Diagnostic only: current production modules, isolated data and accelerated retries.
import "dotenv/config";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { spawn, execFileSync } from "node:child_process";
import { once } from "node:events";
import { setTimeout } from "node:timers/promises";
import pg from "pg";

const start = performance.now();
const log = (kind, data) =>
  console.log(
    JSON.stringify(
      {
        at: new Date().toISOString(),
        elapsedMs: Math.round(performance.now() - start),
        kind,
        ...data,
      },
      (_, value) => (typeof value === "bigint" ? value.toString() : value),
    ),
  );
const run = randomUUID().replaceAll("-", "");
const database = `s7_order_${run}`;
const topic = `s7-order-${run}`;
const prefix = `s7-order-${run}`;
assert.equal(
  execFileSync("git", ["branch", "--show-current"], { encoding: "utf8" }).trim(),
  "task-10",
);
log("setup", {
  commit: execFileSync("git", ["rev-parse", "HEAD"], { encoding: "utf8" }).trim(),
  database,
  mongoDatabase: database,
  topic,
  prefix,
  note: "Fresh PostgreSQL/Mongo databases and topic; current source HTTP/API/consumers; harness invokes actual ordered publishOutboxBatch; 4 attempts with 1s/2s/4s delays, 20s window. Existing Docker services and volumes unchanged.",
});
const setup = new pg.Client({ connectionString: process.env.DATABASE_URL });
await setup.connect();
await setup.query(`CREATE DATABASE "${database}"`);
await setup.end();
const url = new URL(process.env.DATABASE_URL);
url.pathname = `/${database}`;
process.env.DATABASE_URL = url.toString();
process.env.MONGODB_DB = database;
process.env.KAFKA_CONSUMER_TOPIC = topic;
process.env.KAFKA_CONSUMER_GROUP_PREFIX = prefix;
process.env.NOTIFICATION_RETRY_INITIAL_MS = "1000";
process.env.NOTIFICATION_RETRY_MAX_MS = "4000";
process.env.NOTIFICATION_RETRY_MAX_ATTEMPTS = "4";
process.env.NOTIFICATION_RETRY_WINDOW_MS = "20000";
process.env.NOTIFICATION_LEASE_MS = "5000";
log("command", {
  command: "npx prisma migrate deploy (isolated database, connection secret omitted)",
});
log("migrate", {
  output: execFileSync("npx", ["prisma", "migrate", "deploy"], {
    encoding: "utf8",
    env: process.env,
  }),
});
const { prisma } = await import("../../src/db/prisma.ts");
const { connectMongo, closeMongo } = await import("../../src/mongo/client.ts");
const { redis, redisPublisher, redisSubscriber } = await import("../../src/redis/client.ts");
const { createKafka, createProducer } = await import("../../src/kafka/client.ts");
const { publishOutboxBatch } = await import("../../src/kafka/outbox-publisher.ts");
const db = await connectMongo();
const admin = createKafka().admin();
const producer = createProducer();
const observer = createKafka().consumer({
  groupId: `${prefix}-observer`,
  allowAutoTopicCreation: false,
});
const children = [];
let stopped = false;
let publishLoop;
let observeLoop;
let address;
let loopFailure;
const records = [];
const snapshots = [];
const responses = [];
const sender = randomUUID();
const recipients = [randomUUID(), randomUUID()];
const users = [sender, ...recipients];
const chatA = randomUUID(),
  chatB = randomUUID();
const labels = new Map();
let lastSnapshot;
const groups = [`${prefix}-analytics`, `${prefix}-notifications`];

function launch(role, args, extra = {}) {
  const child = spawn(process.execPath, ["--import", "tsx", ...args], {
    env: { ...process.env, ...extra },
    stdio: ["ignore", "pipe", "pipe"],
  });
  children.push({ role, child });
  for (const [channel, stream] of [
    ["stdout", child.stdout],
    ["stderr", child.stderr],
  ]) {
    let pending = "";
    stream.on("data", (chunk) => {
      pending += chunk.toString();
      let newline;
      while ((newline = pending.indexOf("\n")) >= 0) {
        const line = pending.slice(0, newline);
        pending = pending.slice(newline + 1);
        if (role === "api") address = /HTTP listening on port (\d+)/.exec(line)?.[1] ?? address;
        log("process", { role, channel, line });
      }
    });
  }
  child.on("exit", (code, signal) => log("exit", { role, code, signal }));
  return child;
}

async function snapshot() {
  const beganAt = new Date().toISOString();
  const [events, jobs, notifications, outbox, high, committed] = await Promise.all([
    db.collection("events").find({}).sort({ messageId: 1 }).toArray(),
    db.collection("notification_jobs").find({}).sort({ messageId: 1, userId: 1 }).toArray(),
    db.collection("notifications").find({}).sort({ messageId: 1, userId: 1 }).toArray(),
    prisma.outboxEvent.findMany({
      select: {
        id: true,
        aggregateId: true,
        status: true,
        chatSequence: true,
        createdAt: true,
        publishedAt: true,
      },
      orderBy: { createdAt: "asc" },
    }),
    admin.fetchTopicOffsets(topic),
    Promise.all(
      groups.map(async (groupId) => ({
        groupId,
        offsets: await admin.fetchOffsets({ groupId, topics: [topic] }),
      })),
    ),
  ]);
  const result = {
    beganAt,
    observedAt: new Date().toISOString(),
    events,
    jobs,
    notifications,
    outbox,
    high,
    committed,
  };
  // Sampling is not an atomic cross-store snapshot; record the entire sample on each change.
  const signature = JSON.stringify(
    { events, jobs, notifications, outbox, high, committed },
    (_, v) => (typeof v === "bigint" ? v.toString() : v),
  );
  if (signature !== lastSnapshot) {
    lastSnapshot = signature;
    snapshots.push(result);
    log("snapshot", result);
  }
  return result;
}

async function post(label, chatId, text) {
  const sentAt = new Date().toISOString();
  const began = performance.now();
  const r = await fetch(`http://127.0.0.1:${address}/messages`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ chatId, senderId: sender, text }),
  });
  const body = await r.json();
  const entry = {
    label,
    chatId,
    text,
    sentAt,
    receivedAt: new Date().toISOString(),
    latencyMs: +(performance.now() - began).toFixed(2),
    status: r.status,
    ...body,
  };
  responses.push(entry);
  labels.set(body.id, label);
  log("http", entry);
  assert.equal(r.status, 201);
  return body.id;
}

try {
  await admin.connect();
  await admin.createTopics({
    topics: [
      {
        topic,
        numPartitions: 3,
        replicationFactor: 1,
        configEntries: [{ name: "retention.ms", value: "604800000" }],
      },
    ],
  });
  await producer.connect();
  await observer.connect();
  await observer.subscribe({ topic, fromBeginning: true });
  await observer.run({
    autoCommit: false,
    eachMessage: async ({ partition, message }) => {
      const envelope = JSON.parse(message.value.toString());
      const record = {
        observedAt: new Date().toISOString(),
        topic,
        partition,
        offset: message.offset,
        key: message.key?.toString(),
        eventId: envelope.id,
        messageId: envelope.aggregateId,
      };
      records.push(record);
      log("kafka-record", record);
    },
  });
  await prisma.$transaction([
    prisma.user.createMany({
      data: users.map((id) => ({ id, username: id, email: `${id}@example.invalid` })),
    }),
    ...[chatA, chatB].map((id) =>
      prisma.chat.create({
        data: { id, type: "GROUP", members: { create: users.map((userId) => ({ userId })) } },
      }),
    ),
  ]);
  const presence = await redis.exists(...recipients.map((id) => `presence:${id}`));
  assert.equal(presence, 0);
  log("fixture", {
    sender,
    recipients,
    chatA,
    chatB,
    presence,
    note: "Same two offline recipients in both chats; A sequence ordinary -> !fail -> ordinary",
  });
  launch("api", ["src/http/server.ts"], { PORT: "0" });
  launch("analytics", ["src/kafka/run-consumer.ts", "analytics"]);
  launch("notifications", ["src/kafka/run-consumer.ts", "notifications"]);
  const startupDeadline = Date.now() + 30_000;
  for (;;) {
    assert.ok(Date.now() < startupDeadline, "Roles not ready in 30 seconds");
    if (address) {
      const health = await fetch(`http://127.0.0.1:${address}/health`);
      const membership = await admin.describeGroups(groups);
      if (
        health.ok &&
        membership.groups.every((g) => g.state === "Stable" && g.members.length === 1)
      )
        break;
    }
    await setTimeout(100);
  }
  publishLoop = (async () => {
    while (!stopped) {
      const count = await publishOutboxBatch(prisma, producer, true, topic);
      if (count) log("publisher", { count });
      await setTimeout(50);
    }
  })().catch((e) => {
    loopFailure = e;
  });
  observeLoop = (async () => {
    while (!stopped) {
      await snapshot();
      await setTimeout(75);
    }
  })().catch((e) => {
    loopFailure = e;
  });
  const first = await post("A1", chatA, "ordinary before poison");
  // A3 and B1 are sent concurrently immediately after A2's HTTP response.
  const poison = await post("A2", chatA, "!fail poison in ordered pair");
  const [third, independent] = await Promise.all([
    post("A3", chatA, "ordinary after poison"),
    post("B1", chatB, "independent ordinary"),
  ]);
  const deadline = Date.now() + 30_000;
  let final;
  while (Date.now() < deadline) {
    if (loopFailure) throw loopFailure;
    final = await snapshot();
    if (
      final.jobs.length === 8 &&
      final.jobs.every((j) =>
        j.messageId === poison ? j.status === "failed" : j.status === "sent",
      )
    )
      break;
    await setTimeout(100);
  }
  assert.ok(
    final &&
      final.jobs.length === 8 &&
      final.jobs.every((j) =>
        j.messageId === poison ? j.status === "failed" : j.status === "sent",
      ),
    "Expected terminal states not reached",
  );
  assert.equal(final.events.length, 4);
  assert.equal(final.notifications.length, 6);
  assert.equal(records.length, 4);
  const blocked = snapshots.find(
    (s) =>
      s.jobs.filter((j) => j.messageId === poison && j.status === "pending" && j.attempts > 0)
        .length === 2 &&
      s.jobs.filter((j) => j.messageId === third && j.status === "pending" && j.attempts === 0)
        .length === 2 &&
      s.jobs.filter((j) => j.messageId === independent && j.status === "sent").length === 2 &&
      s.events.length === 4,
  );
  assert.ok(
    blocked,
    "No snapshot captured showing A3 blocked while B1 sent and all analytics complete",
  );
  assert.equal(blocked.notifications.filter((n) => n.messageId === third).length, 0);
  const pairs = recipients.map((userId) => {
    const own = final.jobs.filter((j) => j.userId === userId);
    const a1 = own.find((j) => j.messageId === first),
      a2 = own.find((j) => j.messageId === poison);
    const a3 = own.find((j) => j.messageId === third),
      b1 = own.find((j) => j.messageId === independent);
    assert.ok(a1.completedAt <= a2.history[0].at);
    assert.ok(a3.completedAt >= a2.completedAt);
    assert.ok(b1.completedAt < a2.completedAt);
    return {
      userId,
      A1sentAt: a1.completedAt,
      A2history: a2.history,
      A2failedAt: a2.completedAt,
      A3sentAt: a3.completedAt,
      B1sentAt: b1.completedAt,
      A3afterA2terminalMs: a3.completedAt - a2.completedAt,
    };
  });
  log("result", {
    responses,
    records: records.map((r) => ({ ...r, label: labels.get(r.messageId) })),
    blockedSampleAt: blocked.observedAt,
    blockedOffsets: blocked.committed,
    blockedHigh: blocked.high,
    pairs,
    conclusion:
      "A3 HTTP/events/offsets proceed, but notifications for the same chat/recipient wait until A2 failed. B1 notifications proceed before that. Not an unrestricted S7 ordinary-messages pass.",
    sampling:
      "75ms polling plus read latency; observedAt is detection time, not insertion time. notification.createdAt is original Message time, not document insertion time. completedAt/history and first-seen snapshots establish execution order.",
  });
} finally {
  stopped = true;
  await Promise.allSettled([publishLoop, observeLoop].filter(Boolean));
  for (const { child } of children) if (child.exitCode === null) child.kill("SIGTERM");
  await Promise.all(
    children.map(async ({ child }) => {
      if (child.exitCode === null) await Promise.race([once(child, "exit"), setTimeout(10_000)]);
      if (child.exitCode === null) child.kill("SIGKILL");
    }),
  );
  await Promise.allSettled([
    observer.disconnect(),
    producer.disconnect(),
    admin.disconnect(),
    prisma.$disconnect(),
    closeMongo(),
  ]);
  redis.disconnect();
  redisPublisher.disconnect();
  redisSubscriber.disconnect();
  log("retained", {
    database,
    mongoDatabase: database,
    topic,
    note: "Test records retained for inspection; child roles stopped; no Docker cleanup, no volume deletion",
  });
}
