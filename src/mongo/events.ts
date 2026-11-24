import { Collection } from "mongodb";
import { connectMongo } from "./client.ts";
import { ensureAnalyticsUniqueness } from "./message-indexes.ts";
import { consumerWrites } from "./consumer-writes.ts";

type Base = { userId: string; chatId: string; messageId: string; createdAt: Date };
export type MessageEvent =
  | (Base & { type: "message.sent"; meta: { textLength: number; attachmentCount: number } })
  | (Base & {
      type: "message.delivered";
      meta: { deliveredToUserId: string; deliveryMethod: "online" | "sync" };
    })
  | (Base & {
      type: "message.read";
      meta: { readByUserId: string; source: "open-chat" | "mark-read" };
    })
  | (Base & {
      type: "reaction";
      meta: { emoji: string; action: "added" | "removed"; reactionId?: string };
    });

export async function eventsCollection(): Promise<Collection<MessageEvent>> {
  return (await connectMongo()).collection<MessageEvent>("events");
}
export async function ensureEventIndexes(): Promise<void> {
  const collection = await eventsCollection();
  await collection.createIndex({ type: 1, createdAt: 1 });
  await collection.createIndex({ type: 1, messageId: 1, createdAt: 1 });
}
export async function recordEvent(event: MessageEvent) {
  return (await eventsCollection()).insertOne(event);
}
export const recordMessageSent = (event: Extract<MessageEvent, { type: "message.sent" }>) =>
  recordEvent(event);
export const recordMessageDelivered = (
  event: Extract<MessageEvent, { type: "message.delivered" }>,
) => recordEvent(event);
export const recordMessageRead = (event: Extract<MessageEvent, { type: "message.read" }>) =>
  recordEvent(event);
export const recordReaction = (event: Extract<MessageEvent, { type: "reaction" }>) =>
  recordEvent(event);

export async function upsertConsumedMessageSent(
  eventId: string,
  event: Extract<MessageEvent, { type: "message.sent" }>,
) {
  await ensureAnalyticsUniqueness();
  const collection = (await connectMongo()).collection<
    MessageEvent & { _id: string; eventId: string }
  >("events", consumerWrites);
  await collection.updateOne(
    { type: event.type, messageId: event.messageId },
    { $setOnInsert: { _id: eventId, eventId, ...event } },
    { upsert: true },
  );
}
