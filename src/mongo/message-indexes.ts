import type { Collection, Document } from "mongodb";
import { prisma } from "../db/prisma.ts";
import { connectMongo } from "./client.ts";
import { consumerWrites } from "./consumer-writes.ts";

async function assertUnique(collection: Collection, filter: Document, key: Document | string) {
  const conflicts = await collection
    .aggregate([
      { $match: filter },
      { $group: { _id: key, count: { $sum: 1 } } },
      { $match: { count: { $gt: 1 } } },
      { $limit: 1 },
    ])
    .toArray();
  if (conflicts.length)
    throw new Error(`Conflicting business keys in ${collection.collectionName}`);
}

function onceReady(initialize: () => Promise<void>) {
  let ready: Promise<void> | undefined;
  return () =>
    (ready ??= initialize().catch((error: unknown) => {
      ready = undefined;
      throw error;
    }));
}

export const ensureAnalyticsUniqueness = onceReady(async () => {
  const events = (await connectMongo()).collection("events");
  const sent = { type: "message.sent" };
  await assertUnique(events, sent, "$messageId");
  await events.createIndex(
    { messageId: 1 },
    {
      name: "message_sent_unique",
      unique: true,
      partialFilterExpression: sent,
    },
  );
});

export const ensureNotificationUniqueness = onceReady(async () => {
  const db = await connectMongo();
  const notifications = db.collection("notifications");
  const plans = db.collection<{ _id: string; messageId?: string }>(
    "notification_plans",
    consumerWrites,
  );
  await assertUnique(notifications, {}, { messageId: "$messageId", userId: "$userId" });

  await assertUnique(
    db.collection("notification_plans"),
    { messageId: { $exists: true } },
    "$messageId",
  );
  const messageIds = new Set<string>();
  const backfill: { id: string; messageId: string }[] = [];
  for await (const plan of plans.find({ messageId: { $exists: false } })) {
    const outbox = await prisma.outboxEvent.findUnique({
      where: { id: plan._id },
      select: { aggregateId: true },
    });
    let messageId = outbox?.aggregateId;
    if (!messageId) {
      const notification = await notifications.findOne(
        { eventId: plan._id },
        { projection: { messageId: 1 } },
      );
      messageId = notification?.messageId;
    }
    if (!messageId) {
      const event = await db.collection<{ _id: string; messageId: string }>("events").findOne({
        _id: plan._id,
        type: "message.sent",
      });
      messageId = event?.messageId;
    }
    if (!messageId) throw new Error(`Cannot resolve legacy notification plan ${plan._id}`);
    const mapped = await plans.findOne({ messageId }, { projection: { _id: 1 } });
    if (messageIds.has(messageId) || (mapped && mapped._id !== plan._id)) {
      throw new Error("Conflicting business keys in notification_plans");
    }
    messageIds.add(messageId);
    backfill.push({ id: plan._id, messageId });
  }

  await notifications.createIndex({ messageId: 1, userId: 1 }, { unique: true });
  await plans.createIndex(
    { messageId: 1 },
    {
      unique: true,
      partialFilterExpression: { messageId: { $exists: true } },
    },
  );
  for (const { id, messageId } of backfill) {
    await plans.updateOne({ _id: id, messageId: { $exists: false } }, { $set: { messageId } });
  }
});
