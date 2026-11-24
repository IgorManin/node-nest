import { createHash, randomUUID } from "node:crypto";
import { setTimeout } from "node:timers/promises";
import type { AnyBulkWriteOperation, Collection, ObjectId } from "mongodb";
import { prisma } from "../db/prisma.ts";
import { connectMongo } from "../mongo/client.ts";
import { consumerWrites } from "../mongo/consumer-writes.ts";
import { ensureAnalyticsUniqueness } from "../mongo/message-indexes.ts";
import { projectMessageSent } from "./analytics-consumer.ts";
import { createKafka, messageSentTopic } from "./client.ts";
import { parseMessageSent } from "./message-sent.ts";

const day = 86_400_000;
const pageSize = 1_000;
const maxReplayRecords = 250_000;
type Projection = ReturnType<typeof projectMessageSent>;
type Staged = {
  _id: string;
  digest: string;
  eventId: string;
  projection: Projection;
  outboxVerified?: boolean;
};
type Target = Projection & { _id: ObjectId | string; eventId?: string };
type Range = { from: Date; to: Date };
type Partition = { next: bigint; end: bigint; low: bigint };

async function readSnapshot(
  topic: string,
  range: Range,
  stage: Collection<Staged>,
  recordLimit: number,
) {
  const kafka = createKafka();
  const admin = kafka.admin();
  const consumer = kafka.consumer({
    groupId: `analytics-replay-${randomUUID()}`,
    allowAutoTopicCreation: false,
  });
  const partitions = new Map<number, Partition>();
  let lastProgress = Date.now();
  let failure: unknown;
  let records = 0;
  let skipped = 0;
  try {
    await admin.connect();
    const offsets = await admin.fetchTopicOffsets(topic);
    if (!offsets.length) throw new Error("Kafka topic has no partitions");
    for (const { partition, low, high } of offsets) {
      partitions.set(partition, { next: BigInt(low), low: BigInt(low), end: BigInt(high) });
    }
    if ([...partitions.values()].some(({ low, end }) => low > 0n && low === end)) {
      throw new Error(
        "Incomplete Kafka history: a partition has already discarded its entire retained prefix",
      );
    }
    if ([...partitions.values()].every(({ next, end }) => next === end))
      return { records, skipped };

    consumer.on(consumer.events.CRASH, ({ payload }) => {
      failure = payload.error;
    });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
    await consumer.run({
      autoCommit: false,
      eachBatch: async ({ batch, heartbeat, pause }) => {
        const partition = partitions.get(batch.partition);
        if (!partition || partition.next === partition.end) {
          pause();
          return;
        }
        try {
          let next = partition.next;
          const writes: AnyBulkWriteOperation<Staged>[] = [];
          for (const message of batch.messages) {
            const offset = BigInt(message.offset);
            if (offset < next) continue;
            if (offset >= partition.end) break;
            if (offset !== next) {
              throw new Error(
                `Incomplete Kafka history: gap in partition ${batch.partition} at offset ${next}`,
              );
            }
            const timestamp = Number(message.timestamp);
            if (
              offset === partition.low &&
              partition.low > 0n &&
              (!Number.isFinite(timestamp) || timestamp >= range.from.getTime())
            ) {
              throw new Error(
                `Incomplete Kafka history: retained prefix of partition ${batch.partition} does not cover the requested start`,
              );
            }
            let event;
            try {
              event = parseMessageSent(message);
            } catch (error) {
              if (!Number.isFinite(timestamp) || timestamp >= range.from.getTime()) {
                throw new Error(
                  `Invalid Kafka record in partition ${batch.partition} at offset ${offset}`,
                  { cause: error },
                );
              }
              skipped++;
            }
            if (event && event.createdAt >= range.from && event.createdAt < range.to) {
              if (records >= recordLimit) {
                throw new Error(
                  `Replay staging limit of ${recordLimit} source records exceeded; retry with a shorter interval`,
                );
              }
              if (!event.meta)
                throw new Error(
                  `Incomplete Kafka history: message ${event.messageId} lacks original analytics metadata`,
                );
              const projection = projectMessageSent(event, event.meta);
              const digest = createHash("sha256").update(JSON.stringify(projection)).digest("hex");
              writes.push({
                updateOne: {
                  filter: { _id: event.messageId, digest },
                  update: { $setOnInsert: { projection, eventId: event.id } },
                  upsert: true,
                },
              });
              records++;
            }
            next++;
          }
          if (writes.length) await stage.bulkWrite(writes, { ordered: true });
          await heartbeat();
          partition.next = next;
          if (partition.next === partition.end) pause();
          lastProgress = Date.now();
        } catch (error) {
          failure = error;
          pause();
        }
      },
    });
    while (!failure && [...partitions.values()].some(({ next, end }) => next < end)) {
      if (Date.now() - lastProgress > 60_000) {
        const pending = [...partitions.entries()]
          .filter(([, p]) => p.next < p.end)
          .map(([id, p]) => `${id}:${p.next}/${p.end}`)
          .join(", ");
        throw new Error(`Incomplete or unavailable Kafka snapshot: ${pending}`);
      }
      await setTimeout(100);
    }
    if (failure) throw failure;
  } finally {
    try {
      await consumer.disconnect();
    } finally {
      await admin.disconnect();
    }
  }
  return { records, skipped };
}

async function reconcileOutbox(range: Range, stage: Collection<Staged>) {
  const pending = await prisma.outboxEvent.findFirst({
    where: {
      type: messageSentTopic,
      status: "PENDING",
      createdAt: { gte: range.from, lt: range.to },
    },
    select: { aggregateId: true },
  });
  if (pending)
    throw new Error(`Incomplete Kafka history: Outbox message ${pending.aggregateId} is PENDING`);

  let checked = 0;
  let after = { createdAt: range.from, id: "" };
  for (;;) {
    const rows: { id: string; createdAt: Date; aggregateId: string }[] = await prisma.$queryRaw`
      SELECT id, "createdAt", "aggregateId"
      FROM "OutboxEvent"
      WHERE
        status = 'PUBLISHED'
        AND type = ${messageSentTopic}
        AND "createdAt" >= ${range.from}
        AND "createdAt" < ${range.to}
        AND ("createdAt", id) > (${after.createdAt}, ${after.id})
      ORDER BY "createdAt", id
      LIMIT ${pageSize};
    `;
    if (!rows.length) break;
    const keys = rows.map(({ aggregateId }) => aggregateId);
    const result = await stage.updateMany(
      { _id: { $in: keys }, outboxVerified: { $ne: true } },
      { $set: { outboxVerified: true } },
    );
    if (result.modifiedCount !== rows.length) {
      const found = await stage
        .find({ _id: { $in: keys } })
        .project<{ _id: string }>({ _id: 1 })
        .toArray();
      const foundKeys = new Set(found.map(({ _id }) => _id));
      const missing = keys.find((key) => !foundKeys.has(key));
      throw new Error(
        missing
          ? `Incomplete Kafka history: Outbox message ${missing} is missing from the snapshot`
          : "Canonical Outbox contains repeated messageId values in this range",
      );
    }
    checked += rows.length;
    after = rows[rows.length - 1];
  }
  if (checked !== (await stage.countDocuments())) {
    throw new Error("Kafka messageId count differs from the canonical Outbox range");
  }
  return checked;
}

async function validateTarget(events: Collection<Target>, stage: Collection<Staged>, range: Range) {
  const unexpected = await events
    .aggregate([
      { $match: { type: messageSentTopic, createdAt: { $gte: range.from, $lt: range.to } } },
      {
        $lookup: {
          from: stage.collectionName,
          localField: "messageId",
          foreignField: "_id",
          as: "source",
        },
      },
      { $match: { "source.0": { $exists: false } } },
      { $limit: 1 },
      { $project: { messageId: 1 } },
    ])
    .next();
  if (unexpected)
    throw new Error(
      `Working projection contains message ${unexpected.messageId} without a verified source in this range`,
    );
  const outside = await stage
    .aggregate([
      {
        $lookup: {
          from: events.collectionName,
          localField: "_id",
          foreignField: "messageId",
          pipeline: [
            {
              $match: {
                type: messageSentTopic,
                $nor: [{ createdAt: { $gte: range.from, $lt: range.to } }],
              },
            },
          ],
          as: "outside",
        },
      },
      { $match: { "outside.0": { $exists: true } } },
      { $limit: 1 },
    ])
    .next();
  if (outside)
    throw new Error(`Working projection has message ${outside._id} outside the selected range`);
}

export async function replayAnalytics(range: Range, apply = false, topic = messageSentTopic) {
  const { from, to } = range;
  const now = Date.now();
  if (
    !Number.isFinite(from.getTime()) ||
    !Number.isFinite(to.getTime()) ||
    from >= to ||
    to.getTime() > now ||
    from.getTime() < now - 14 * day
  ) {
    throw new Error("Expected a non-empty [from, to) range within the last 14 days");
  }
  const recordLimit = Number(process.env.ANALYTICS_REPLAY_MAX_RECORDS ?? maxReplayRecords);
  if (!Number.isSafeInteger(recordLimit) || recordLimit < 1 || recordLimit > maxReplayRecords) {
    throw new Error(
      `ANALYTICS_REPLAY_MAX_RECORDS must be an integer from 1 to ${maxReplayRecords}`,
    );
  }
  const db = await connectMongo();
  const stage = await db.createCollection<Staged>(
    `analytics_replay_${randomUUID().replaceAll("-", "")}`,
    consumerWrites,
  );
  try {
    const stats = await readSnapshot(topic, range, stage, recordLimit);
    const verified = await reconcileOutbox(range, stage);
    const events = db.collection<Target>("events", consumerWrites);
    await validateTarget(events, stage, range);
    if (apply && verified) {
      await ensureAnalyticsUniqueness();
      let writes: AnyBulkWriteOperation<Target>[] = [];
      for await (const { projection, eventId } of stage.find({}).batchSize(pageSize)) {
        writes.push({
          updateOne: {
            filter: {
              type: projection.type,
              messageId: projection.messageId,
              createdAt: { $gte: from, $lt: to },
            },
            update: { $set: projection, $setOnInsert: { eventId } },
            upsert: true,
          },
        });
        if (writes.length >= pageSize) {
          await events.bulkWrite(writes);
          writes = [];
        }
      }
      if (writes.length) await events.bulkWrite(writes);
      const count = await events.countDocuments({
        type: messageSentTopic,
        createdAt: { $gte: from, $lt: to },
      });
      if (count !== verified)
        throw new Error(
          "Analytics count changed during apply; rerun after checking concurrent writes",
        );
      await validateTarget(events, stage, range);
    }
    return { ...stats, verified, applied: apply };
  } finally {
    await stage.drop();
  }
}
