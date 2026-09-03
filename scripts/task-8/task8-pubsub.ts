import { prisma } from "../../src/db/prisma.ts";
import { redis, redisPublisher, redisSubscriber } from "../../src/redis/client.ts";
import { chatChannel, subscribeToChat, unsubscribeFromChat } from "../../src/redis/pubsub.ts";
import { sendMessage } from "../../src/services/message.ts";

let chatId: string | undefined;
let received: { type: string; message: Record<string, string> } | undefined;
let resolveEvent: (() => void) | undefined;
const eventReceived = new Promise<void>((resolve) => {
  resolveEvent = resolve;
});

try {
  const chat = await prisma.chat.findFirst({
    where: { members: { some: {} } },
    include: { members: { select: { userId: true }, orderBy: { userId: "asc" }, take: 2 } },
  });
  if (!chat || chat.members.length < 2)
    throw new Error("A chat with at least two members is required");

  chatId = chat.id;
  const senderId = chat.members[0].userId;
  await subscribeToChat(chatId, (event) => {
    received = event as typeof received;
    console.log("Received event", event);
    resolveEvent?.();
  });
  console.log("Connections", {
    subscriber: "dedicated",
    publisher: "dedicated",
    channel: chatChannel(chatId),
  });

  const message = await sendMessage(chatId, senderId, "Task 8 Pub/Sub test");
  const timeout = new Promise<void>((_, reject) =>
    setTimeout(() => reject(new Error("Pub/Sub event was not received")), 2_000),
  );
  await Promise.race([eventReceived, timeout]);
  if (!received) throw new Error("Subscriber event payload is missing");
  console.log("Delivery check", {
    messageIdMatches: received.message.id === message.id,
    chatIdMatches: received.message.chatId === message.chatId,
    senderIdMatches: received.message.senderId === message.senderId,
    textMatches: received.message.text === message.text,
    createdAt: received.message.createdAt,
  });
  console.log(
    "Offline subscriber limitation",
    "PUBLISH is not durable and has no replay for disconnected subscribers",
  );
} finally {
  if (chatId) await unsubscribeFromChat(chatId);
  await prisma.$disconnect();
  await redisSubscriber.quit();
  await redisPublisher.quit();
  await redis.quit();
}
