import { randomUUID } from "node:crypto";
import type { AnyBulkWriteOperation, Collection, ObjectId } from "mongodb";
import { prisma } from "../db/prisma.ts";
import { connectMongo } from "../mongo/client.ts";
import { consumerWrites } from "../mongo/consumer-writes.ts";
import { ensureAnalyticsUniqueness } from "../mongo/message-indexes.ts";
import { projectMessageSent } from "./analytics-consumer.ts";
import { messageSentTopic } from "./client.ts";
import { parseMessageSent } from "./message-sent.ts";

const day = 86_400_000;
const pageSize = 1_000;
const maxReplayRecords = 250_000;
// Replay validates whole windows and scans staging cursors; the online consumer's
// 5-second operation/cursor deadline is too short for up to 250,000 records.
const replayWrites = { ...consumerWrites, timeoutMS: 120_000 };
type Projection = ReturnType<typeof projectMessageSent>;
type Staged = {
  _id: string;
  eventId: string;
  projection: Projection;
};
type Target = Projection & { _id: ObjectId | string; eventId?: string };
type Range = { from: Date; to: Date; asOf?: Date };
// A bounded REPEATABLE READ snapshot prevents changing pages during staging.
// No Kafka client is created: retained Outbox payloads are the source of truth.
async function readOutbox(range: Range, stage: Collection<Staged>, recordLimit: number) {
  return prisma.$transaction(
    async (tx) => {
      let records = 0;
      const invalid = await tx.outboxEvent.findFirst({
        where: { type: messageSentTopic, sourceCreatedAt: null },
        select: { id: true },
      });
      if (invalid)
        throw new Error(
          `Invalid Outbox payload: ${invalid.id}: missing or invalid source timestamp`,
        );
      let after: { sourceCreatedAt: Date; id: string } | undefined;
      for (;;) {
        const rows = await tx.outboxEvent.findMany({
          where: {
            type: messageSentTopic,
            sourceCreatedAt: { gte: range.from, lt: range.to },
            ...(after
              ? {
                  OR: [
                    { sourceCreatedAt: { gt: after.sourceCreatedAt } },
                    { sourceCreatedAt: after.sourceCreatedAt, id: { gt: after.id } },
                  ],
                }
              : {}),
          },
          orderBy: [{ sourceCreatedAt: "asc" }, { id: "asc" }],
          take: Math.min(pageSize, recordLimit - records + 1),
        });
        if (!rows.length) break;
        const batch: Staged[] = [];
        const seen = new Set<string>();
        for (const row of rows) {
          if (records >= recordLimit) {
            throw new Error(
              `Replay staging limit of ${recordLimit} source records exceeded; retry with a shorter interval`,
            );
          }
          let event;
          try {
            const payload = row.payload;
            const sequence =
              payload && typeof payload === "object" && !Array.isArray(payload)
                ? payload.chatSequence
                : undefined;
            event = parseMessageSent({
              key: Buffer.from(sequence === undefined ? row.aggregateId : (row.chatId ?? "")),
              value: Buffer.from(
                JSON.stringify({
                  id: row.id,
                  type: row.type,
                  aggregateId: row.aggregateId,
                  payload: row.payload,
                  createdAt: row.createdAt,
                }),
              ),
            });
            if (!event.meta) throw new Error("Missing original analytics metadata");
            if (event.createdAt.getTime() !== row.sourceCreatedAt?.getTime()) {
              throw new Error("Payload timestamp differs from the indexed source timestamp");
            }
          } catch (error) {
            throw new Error(`Invalid Outbox payload: ${row.id}`, { cause: error });
          }
          const projection = projectMessageSent(event, event.meta);
          if (seen.has(event.messageId)) {
            throw new Error(`Conflicting or repeated Outbox messageId: ${event.messageId}`);
          }
          seen.add(event.messageId);
          batch.push({ _id: event.messageId, eventId: event.id, projection });
          records++;
        }
        const previous = await stage.findOne({ _id: { $in: [...seen] } });
        if (previous) throw new Error(`Conflicting or repeated Outbox messageId: ${previous._id}`);
        await stage.insertMany(batch, { ordered: true });
        const last = rows[rows.length - 1];
        after = { sourceCreatedAt: last.sourceCreatedAt!, id: last.id };
      }
      return { records, skipped: 0 };
    },
    { isolationLevel: "RepeatableRead", maxWait: 5_000, timeout: 120_000 },
  );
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

export async function replayAnalytics(range: Range, apply = false) {
  const { from, to } = range;
  const now = Date.now();
  const anchor = range.asOf?.getTime() ?? now;
  if (
    !Number.isFinite(from.getTime()) ||
    !Number.isFinite(to.getTime()) ||
    from >= to ||
    !Number.isFinite(anchor) ||
    anchor > now ||
    to.getTime() > anchor ||
    from.getTime() < anchor - 14 * day
  ) {
    throw new Error("Expected a non-empty [from, to) range within 14 days of asOf (default: now)");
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
    replayWrites,
  );
  try {
    const stats = await readOutbox(range, stage, recordLimit);
    const verified = stats.records;
    const events = db.collection<Target>("events", replayWrites);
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
    return {
      source: "outbox" as const,
      asOf: new Date(anchor).toISOString(),
      from: from.toISOString(),
      to: to.toISOString(),
      ...stats,
      verified,
      applied: apply,
    };
  } finally {
    await stage.drop();
  }
}
