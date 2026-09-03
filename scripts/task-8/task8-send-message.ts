import { prisma } from "../../src/db/prisma.ts";
import { redis } from "../../src/redis/client.ts";
import { getUnread, unreadKey } from "../../src/redis/unread.ts";
import { sendMessage } from "../../src/services/message.ts";

let recipientIds: string[] = [];
let chatId: string | undefined;

async function showState(label: string, senderId: string) {
  const rows = await prisma.chatMember.findMany({
    where: { chatId },
    select: { userId: true, unreadCount: true },
    orderBy: { userId: "asc" },
  });
  console.log(label, {
    redis: Object.fromEntries(
      await Promise.all(rows.map(async ({ userId }) => [userId, await getUnread(userId, chatId!)])),
    ),
    postgres: Object.fromEntries(rows.map(({ userId, unreadCount }) => [userId, unreadCount])),
    senderId,
  });
}

try {
  const chat = await prisma.chat.findFirst({
    where: { members: { some: {} } },
    include: { members: { select: { userId: true }, orderBy: { userId: "asc" } } },
  });
  if (!chat || chat.members.length < 2)
    throw new Error("A chat with at least two members is required");

  chatId = chat.id;
  const senderId = chat.members[0].userId;
  recipientIds = chat.members.slice(1).map(({ userId }) => userId);
  await Promise.all(
    [senderId, ...recipientIds].map((userId) => redis.hdel(unreadKey(userId), chatId!)),
  );

  await showState("Before first message", senderId);
  const first = await sendMessage(chatId, senderId, "Task 8 Redis unread test #1");
  console.log("First message created", { messageId: first.id, chatId: first.chatId });
  await showState("After first message", senderId);

  const second = await sendMessage(chatId, senderId, "Task 8 Redis unread test #2");
  console.log("Second message created", { messageId: second.id, chatId: second.chatId });
  await showState("After second message", senderId);

  console.log(
    "PostgreSQL message check",
    await prisma.message.findMany({
      where: { id: { in: [first.id, second.id] } },
      select: { id: true, text: true, chatId: true },
      orderBy: { createdAt: "asc" },
    }),
  );
} finally {
  if (chatId) {
    await Promise.all([...recipientIds].map((userId) => redis.hdel(unreadKey(userId), chatId!)));
  }
  await prisma.$disconnect();
  await redis.quit();
}
