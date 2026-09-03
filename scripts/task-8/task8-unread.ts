import { prisma } from "../../src/db/prisma.ts";
import { redis } from "../../src/redis/client.ts";
import {
  getAllUnread,
  getUnread,
  incrementUnread,
  markAsRead,
  unreadKey,
} from "../../src/redis/unread.ts";

let userId: string | undefined;

try {
  const membership = await prisma.chatMember.findFirst({
    orderBy: { userId: "asc" },
    select: { userId: true },
  });
  const chats = await prisma.chat.findMany({
    orderBy: { id: "asc" },
    select: { id: true },
    take: 2,
  });

  if (!membership) throw new Error("No chat memberships found");
  if (chats.length < 2) throw new Error("At least two chats are required");
  userId = membership.userId;

  if (chats.length < 2) throw new Error("The selected user must belong to at least two chats");

  const [chatA, chatB] = chats.map(({ id }) => id);
  await redis.del(unreadKey(userId));

  console.log("Initial", {
    chatA: await getUnread(userId, chatA),
    chatB: await getUnread(userId, chatB),
    all: await getAllUnread(userId),
  });

  await incrementUnread(userId, chatA);
  await incrementUnread(userId, chatA);
  await incrementUnread(userId, chatA);
  await incrementUnread(userId, chatB);

  console.log("After increments", {
    chatA: await getUnread(userId, chatA),
    chatB: await getUnread(userId, chatB),
    all: await getAllUnread(userId),
  });

  const count = await incrementUnread(userId, chatA);
  console.log("HINCRBY returned count", count);

  await markAsRead(userId, chatA);
  console.log("After markAsRead", {
    chatA: await getUnread(userId, chatA),
    chatB: await getUnread(userId, chatB),
    all: await getAllUnread(userId),
  });

  console.log("Raw HGETALL", await redis.hgetall(unreadKey(userId)));
} finally {
  if (userId) await redis.del(unreadKey(userId));
  await prisma.$disconnect();
  await redis.quit();
}
