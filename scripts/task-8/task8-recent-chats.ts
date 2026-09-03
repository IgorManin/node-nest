import { prisma } from "../../src/db/prisma.ts";
import { redis } from "../../src/redis/client.ts";
import { getUnread, unreadKey } from "../../src/redis/unread.ts";
import {
  getRecentChatIds,
  recentChatsKey,
  updateRecentChat,
} from "../../src/redis/recent-chats.ts";
import { sendMessage } from "../../src/services/message.ts";

let userIds: string[] = [];
let chatIds: string[] = [];

try {
  const user = await prisma.user.findFirst({ orderBy: { id: "asc" }, select: { id: true } });
  const chats = await prisma.chat.findMany({
    orderBy: { id: "asc" },
    select: { id: true },
    take: 2,
  });
  const groupChat = await prisma.chat.findFirst({
    where: { members: { some: {} } },
    include: { members: { select: { userId: true }, orderBy: { userId: "asc" } } },
  });

  if (!user || chats.length < 2) throw new Error("A user and at least two chats are required");
  if (!groupChat || groupChat.members.length < 2) {
    throw new Error("A chat with at least two members is required");
  }

  const [chatA, chatB] = chats.map(({ id }) => id);
  await redis.del(recentChatsKey(user.id));
  await updateRecentChat(user.id, chatA, 1000);
  await updateRecentChat(user.id, chatB, 2000);
  console.log("Sorted Set order", await getRecentChatIds(user.id));

  await updateRecentChat(user.id, chatA, 3000);
  console.log("Order after updating chatA", await getRecentChatIds(user.id));
  console.log(
    "Raw ZSET WITHSCORES",
    await redis.zrevrange(recentChatsKey(user.id), 0, -1, "WITHSCORES"),
  );

  const senderId = groupChat.members[0].userId;
  userIds = groupChat.members.map(({ userId }) => userId);
  chatIds = [groupChat.id];
  await Promise.all(userIds.map((id) => redis.del(recentChatsKey(id))));
  await Promise.all(userIds.map((id) => redis.hdel(unreadKey(id), groupChat.id)));

  const message = await sendMessage(groupChat.id, senderId, "Task 8 recent chats test");
  const expectedScore = message.createdAt.getTime();
  console.log("Integration", {
    messageId: message.id,
    expectedScore,
    members: Object.fromEntries(
      await Promise.all(userIds.map(async (id) => [id, await getRecentChatIds(id)])),
    ),
    unread: Object.fromEntries(
      await Promise.all(userIds.map(async (id) => [id, await getUnread(id, groupChat.id)])),
    ),
  });
  console.log(
    "Integration raw sender ZSET",
    await redis.zrevrange(recentChatsKey(senderId), 0, -1, "WITHSCORES"),
  );
} finally {
  await Promise.all(
    userIds.flatMap((id) => [
      redis.del(recentChatsKey(id)),
      ...chatIds.map((chatId) => redis.hdel(unreadKey(id), chatId)),
    ]),
  );
  await prisma.$disconnect();
  await redis.quit();
}
