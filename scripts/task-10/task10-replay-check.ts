import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import kafkajs from "kafkajs";
import { prisma } from "../../src/db/prisma.ts";
import { createKafka, createProducer, messageSentTopic } from "../../src/kafka/client.ts";

process.env.MONGODB_DB = `analytics_replay_check_${randomUUID().replaceAll("-", "")}`;
const { connectMongo, closeMongo } = await import("../../src/mongo/client.ts");
const { replayAnalytics } = await import("../../src/kafka/replay-analytics.ts");
const db = await connectMongo();
const events = db.collection("events");
const notifications = db.collection("notifications");
const admin = createKafka().admin();
const producer = createProducer();
const run = randomUUID();
const topic = `message.sent.replay-check.${run}`;
const missingTopic = `${topic}.missing`;
const now = Date.now();
const range = { from: new Date(now - 120_000), to: new Date(now - 60_000) };
const fixtures: string[] = [];
const chatId = randomUUID();
const senderId = randomUUID();

async function source(createdAt: Date, target = topic, publish = true) {
  const id = randomUUID();
  const messageId = randomUUID();
  fixtures.push(id);
  const payload = {
    messageId,
    chatId,
    senderId,
    createdAt: createdAt.toISOString(),
    recipientIds: [],
    textLength: 12,
    attachmentCount: 0,
  };
  await prisma.outboxEvent.create({
    data: {
      id,
      type: messageSentTopic,
      aggregateId: messageId,
      payload,
      createdAt,
      status: "PUBLISHED",
      publishedAt: new Date(),
    },
  });
  const record = {
    key: messageId,
    value: JSON.stringify({
      id,
      type: messageSentTopic,
      aggregateId: messageId,
      payload,
      createdAt,
    }),
  };
  if (publish) await producer.send({ topic: target, messages: [record], acks: -1 });
  return { id, messageId, createdAt, record };
}

async function workingOffsets(groupIds: string[]) {
  return Promise.all(
    groupIds.map(async (groupId) => ({
      groupId,
      offsets: await admin.fetchOffsets({ groupId, topics: [messageSentTopic] }),
    })),
  );
}

try {
  await admin.connect();
  await producer.connect();
  const { groups } = await admin.listGroups();
  const groupIds = groups
    .map(({ groupId }) => groupId)
    .filter((groupId) => !groupId.startsWith("analytics-replay-"))
    .sort();
  const before = await workingOffsets(groupIds);
  await admin.createTopics({
    topics: [topic, missingTopic].map((name) => ({
      topic: name,
      numPartitions: 3,
      replicationFactor: 1,
      configEntries: [{ name: "retention.ms", value: "1382400000" }],
    })),
  });
  const { resources } = await admin.describeConfigs({
    resources: [topic, missingTopic].map((name) => ({
      name,
      type: kafkajs.ConfigResourceTypes.TOPIC,
      configNames: ["retention.ms"],
    })),
    includeSynonyms: false,
  });
  assert.equal(resources.length, 2);
  for (const resource of resources) {
    assert.equal(
      resource.configEntries.find(({ configName }) => configName === "retention.ms")?.configValue,
      "1382400000",
    );
  }
  const first = await source(range.from);
  const second = await source(new Date(range.from.getTime() + 1));
  const outside = await source(range.to);
  await producer.send({ topic, acks: -1, messages: [first.record] });

  const wrong = {
    type: "message.sent",
    messageId: first.messageId,
    chatId,
    userId: senderId,
    createdAt: first.createdAt,
    meta: { textLength: 999, attachmentCount: 9 },
  };
  const firstInsert = await events.insertOne({ ...wrong });
  const outsideInsert = await events.insertOne({
    ...wrong,
    messageId: outside.messageId,
    createdAt: outside.createdAt,
  });
  const outsideBefore = await events.findOne({ _id: outsideInsert.insertedId });
  const sentinel = await notifications.insertOne({ chatId, userId: senderId });
  const notificationBefore = await notifications.findOne({ _id: sentinel.insertedId });

  assert.deepEqual(await replayAnalytics(range, false, topic), {
    records: 3,
    skipped: 0,
    verified: 2,
    applied: false,
  });
  assert.equal((await events.findOne({ _id: firstInsert.insertedId }))?.meta.textLength, 999);
  for (let run = 0; run < 2; run++) {
    assert.deepEqual(await replayAnalytics(range, true, topic), {
      records: 3,
      skipped: 0,
      verified: 2,
      applied: true,
    });
  }
  assert.deepEqual((await events.findOne({ _id: firstInsert.insertedId }))?.meta, {
    textLength: 12,
    attachmentCount: 0,
  });
  assert.deepEqual(
    (await events.distinct("messageId", { createdAt: { $gte: range.from, $lt: range.to } })).sort(),
    [first.messageId, second.messageId].sort(),
  );
  assert.equal(await events.countDocuments(), 3);
  assert.deepEqual(await events.findOne({ _id: outsideInsert.insertedId }), outsideBefore);
  assert.deepEqual(await notifications.find().toArray(), [notificationBefore]);

  const snapshot = await events.find().sort({ messageId: 1 }).toArray();
  const previousLimit = process.env.ANALYTICS_REPLAY_MAX_RECORDS;
  try {
    process.env.ANALYTICS_REPLAY_MAX_RECORDS = "2";
    await assert.rejects(replayAnalytics(range, true, topic), /staging limit of 2/);
    assert.deepEqual(await events.find().sort({ messageId: 1 }).toArray(), snapshot);
    assert.equal((await db.listCollections({ name: /^analytics_replay_/ }).toArray()).length, 0);
  } finally {
    if (previousLimit === undefined) delete process.env.ANALYTICS_REPLAY_MAX_RECORDS;
    else process.env.ANALYTICS_REPLAY_MAX_RECORDS = previousLimit;
  }
  await producer.send({ topic, acks: -1, messages: [{ key: "invalid", value: "broken JSON" }] });
  await assert.rejects(replayAnalytics(range, true, topic), /Invalid Kafka record in partition/);
  await assert.rejects(
    replayAnalytics(range, true, missingTopic),
    /Incomplete Kafka history: Outbox message/,
  );
  assert.deepEqual(await events.find().sort({ messageId: 1 }).toArray(), snapshot);
  assert.deepEqual(await notifications.find().toArray(), [notificationBefore]);
  assert.deepEqual(await workingOffsets(groupIds), before);
  console.log(`Checked canonical topic offsets for ${groupIds.length} existing groups`);
  console.log(
    "Replay: 16-day retention, staging limit, corrected data, duplicate delivery, repeat apply, outside range, malformed and incomplete history verified",
  );
} finally {
  try {
    await prisma.outboxEvent.deleteMany({ where: { id: { in: fixtures } } });
    await events.deleteMany({ chatId });
    await notifications.deleteMany({ chatId });
  } finally {
    await Promise.all([
      producer.disconnect(),
      admin.disconnect(),
      prisma.$disconnect(),
      closeMongo(),
    ]);
  }
}
