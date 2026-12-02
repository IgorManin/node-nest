import { performance } from "node:perf_hooks";
import { prisma } from "../db/prisma.ts";
import { connectMongo } from "../mongo/client.ts";
import { consumerWrites } from "../mongo/consumer-writes.ts";
import { enqueueNotificationJobs } from "../mongo/notification-jobs.ts";
import { ensureNotificationUniqueness } from "../mongo/message-indexes.ts";
import { isOnline } from "../redis/presence.ts";
import { findLegacyMessage, type MessageSent } from "./message-sent.ts";

const diagnostics = process.env.TASK10_DIAGNOSTICS === "true";
const freshTimings = () => ({
  planFind: { calls: 0, ms: 0 },
  planBatchFind: { calls: 0, ms: 0 },
  presence: { calls: 0, ms: 0 },
  planUpsert: { calls: 0, ms: 0 },
  enqueue: { calls: 0, ms: 0 },
});
let timings = freshTimings();
const freshBatchTimings = () => ({
  reads: 0,
  events: 0,
  uniqueIds: 0,
  prepareCalls: 0,
  prepareMs: 0,
  failures: 0,
});
let batchTimings = freshBatchTimings();
type Plan = { _id: string; messageId: string; offlineIds: string[] };

export function takeNotificationTimings() {
  const snapshot = timings;
  const batchSnapshot = batchTimings;
  timings = freshTimings();
  batchTimings = freshBatchTimings();
  return { notificationOps: snapshot, notificationBatch: batchSnapshot };
}

async function measured<T>(
  operation: keyof ReturnType<typeof freshTimings>,
  run: () => Promise<T>,
): Promise<T> {
  if (!diagnostics) return run();
  const began = performance.now();
  try {
    return await run();
  } finally {
    const metric = timings[operation];
    metric.calls++;
    metric.ms += performance.now() - began;
  }
}

async function legacyRecipients(event: MessageSent) {
  await findLegacyMessage(event);
  const members = await prisma.chatMember.findMany({
    where: {
      chatId: event.chatId,
      userId: { not: event.senderId },
      joinedAt: { lte: event.createdAt },
    },
    select: { userId: true },
  });
  return members.map(({ userId }) => userId);
}

export async function prepareNotificationBatch(events: MessageSent[]) {
  const began = performance.now();
  try {
    await ensureNotificationUniqueness();
    const db = await connectMongo();
    const ids = [...new Set(events.map((event) => event.messageId))];
    const rows = await measured("planBatchFind", () =>
      db
        .collection<Plan>("notification_plans", consumerWrites)
        .find({ messageId: { $in: ids } })
        .toArray(),
    );
    if (diagnostics) {
      batchTimings.reads++;
      batchTimings.events += events.length;
      batchTimings.uniqueIds += ids.length;
    }
    const cached = new Map(rows.map((plan) => [plan.messageId, plan]));
    return (event: MessageSent) => consumeNotifications(event, cached);
  } catch (error) {
    if (diagnostics) batchTimings.failures++;
    throw error;
  } finally {
    if (diagnostics) {
      batchTimings.prepareCalls++;
      batchTimings.prepareMs += performance.now() - began;
    }
  }
}

export async function consumeNotifications(event: MessageSent, cached?: Map<string, Plan>) {
  await ensureNotificationUniqueness();
  const db = await connectMongo();
  const plans = db.collection<Plan>("notification_plans", consumerWrites);
  let plan = cached
    ? cached.get(event.messageId)
    : await measured("planFind", () => plans.findOne({ messageId: event.messageId }));
  if (!plan) {
    const recipients = event.recipientIds ?? (await legacyRecipients(event));
    const online = await measured("presence", () => Promise.all(recipients.map(isOnline)));
    const offlineIds = recipients.filter((_, index) => !online[index]);
    plan = await measured("planUpsert", () =>
      plans.findOneAndUpdate(
        { messageId: event.messageId },
        { $setOnInsert: { _id: `message:${event.messageId}`, offlineIds } },
        { upsert: true, returnDocument: "after" },
      ),
    );
    if (!plan) throw new Error("Notification plan was not returned");
    cached?.set(event.messageId, plan);
  }
  await measured("enqueue", () => enqueueNotificationJobs(event, plan.offlineIds));
}
