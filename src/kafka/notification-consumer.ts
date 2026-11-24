import { prisma } from "../db/prisma.ts";
import { connectMongo } from "../mongo/client.ts";
import { consumerWrites } from "../mongo/consumer-writes.ts";
import { enqueueNotificationJobs } from "../mongo/notification-jobs.ts";
import { ensureNotificationUniqueness } from "../mongo/message-indexes.ts";
import { isOnline } from "../redis/presence.ts";
import { findLegacyMessage, type MessageSent } from "./message-sent.ts";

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

export async function consumeNotifications(event: MessageSent) {
  await ensureNotificationUniqueness();
  const db = await connectMongo();
  const plans = db.collection<{ _id: string; messageId: string; offlineIds: string[] }>(
    "notification_plans",
    consumerWrites,
  );
  let plan = await plans.findOne({ messageId: event.messageId });
  if (!plan) {
    const recipients = event.recipientIds ?? (await legacyRecipients(event));
    const online = await Promise.all(recipients.map(isOnline));
    const offlineIds = recipients.filter((_, index) => !online[index]);
    plan = await plans.findOneAndUpdate(
      { messageId: event.messageId },
      { $setOnInsert: { _id: `message:${event.messageId}`, offlineIds } },
      { upsert: true, returnDocument: "after" },
    );
    if (!plan) throw new Error("Notification plan was not returned");
  }
  await enqueueNotificationJobs(event, plan.offlineIds);
}
