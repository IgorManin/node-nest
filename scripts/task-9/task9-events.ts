import "dotenv/config";
import { closeMongo, connectMongo } from "../../src/mongo/client.ts";
import type { MessageEvent } from "../../src/mongo/events.ts";
import {
  recordMessageDelivered,
  recordMessageRead,
  recordMessageSent,
  recordReaction,
} from "../../src/mongo/events.ts";
const common = {
  userId: "task9-event-user",
  chatId: "task9-event-chat",
  messageId: "task9-event-message",
};
const base = new Date("2026-01-22T12:00:00.000Z");
try {
  const db = await connectMongo();
  await db.collection<MessageEvent>("events").deleteMany({
    messageId: common.messageId,
    chatId: common.chatId,
    userId: common.userId,
  });
  const sent = {
    ...common,
    type: "message.sent" as const,
    createdAt: base,
    meta: { textLength: 42, attachmentCount: 1 },
  };
  const delivered = {
    ...common,
    type: "message.delivered" as const,
    createdAt: new Date(base.getTime() + 2_000),
    meta: { deliveredToUserId: "task9-user-bob", deliveryMethod: "online" as const },
  };
  const read = {
    ...common,
    type: "message.read" as const,
    createdAt: new Date(base.getTime() + 15_000),
    meta: { readByUserId: "task9-user-bob", source: "open-chat" as const },
  };
  const reaction = {
    ...common,
    type: "reaction" as const,
    createdAt: new Date(base.getTime() + 20_000),
    meta: { emoji: "🚀", action: "added" as const, reactionId: "task9-event-reaction" },
  };
  await Promise.all([
    recordMessageSent(sent),
    recordMessageDelivered(delivered),
    recordMessageRead(read),
    recordReaction(reaction),
  ]);
  console.dir([sent, delivered, read, reaction], { depth: null });
} finally {
  await closeMongo();
}
