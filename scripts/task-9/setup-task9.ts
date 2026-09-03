import "dotenv/config";
import { closeMongo, connectMongo } from "../../src/mongo/client.ts";
import { ensureEventIndexes, type MessageEvent } from "../../src/mongo/events.ts";

const marker = "task9-demo";
const base = new Date("2026-01-10T00:00:00.000Z");
const users = ["task9-user-alice", "task9-user-bob", "task9-user-carol"];
const chats = [
  "task9-chat-1",
  "task9-chat-2",
  "task9-chat-3",
  "task9-chat-4",
  "task9-chat-5",
  "task9-chat-6",
];
const event = (
  type: MessageEvent["type"],
  i: number,
  chatId: string,
  messageId: string,
  meta: MessageEvent["meta"],
): MessageEvent =>
  ({
    type,
    userId: users[i % users.length],
    chatId,
    messageId,
    meta,
    createdAt: new Date(base.getTime() + i * 86400000),
  }) as MessageEvent;

try {
  const db = await connectMongo();
  const collection = db.collection<MessageEvent>("events");
  await collection.deleteMany({ "meta.dataset": marker });
  const events: MessageEvent[] = [];
  for (let i = 0; i < 12; i++) {
    const chatId = chats[i % chats.length];
    const messageId = `task9-message-${i}`;
    events.push(
      event("message.sent", i, chatId, messageId, {
        textLength: 20 + i,
        attachmentCount: i % 2,
        dataset: marker,
      } as never),
    );
    if (i < 10)
      events.push(
        event("message.read", i + 1, chatId, messageId, {
          readByUserId: users[(i + 1) % 3],
          source: i % 2 ? "mark-read" : "open-chat",
          dataset: marker,
        } as never),
      );
    if (i === 2)
      events.push(
        event("message.read", 3, chatId, messageId, {
          readByUserId: users[2],
          source: "open-chat",
          dataset: marker,
        } as never),
      );
    events.push(
      event("message.delivered", i, chatId, messageId, {
        deliveredToUserId: users[(i + 1) % 3],
        deliveryMethod: i % 2 ? "sync" : "online",
        dataset: marker,
      } as never),
    );
    events.push(
      event("reaction", i, chatId, messageId, {
        emoji: i % 2 ? "👍" : "❤️",
        action: "added",
        reactionId: `task9-reaction-${i}`,
        dataset: marker,
      } as never),
    );
  }
  await collection.insertMany(events);
  await ensureEventIndexes();
  console.log(
    `Task 9 setup complete: ${events.length} events, ${chats.length} chats; marker=${marker}`,
  );
} finally {
  await closeMongo();
}
