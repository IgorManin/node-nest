import { prisma } from "../../src/db/prisma.ts";
import { redis } from "../../src/redis/client.ts";
import {
  getTypingTtl,
  getTypingUsers,
  startTyping,
  stopTyping,
  typingKey,
} from "../../src/redis/typing.ts";

const sleep = (milliseconds: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, milliseconds));
let chatId: string | undefined;

try {
  const chat = await prisma.chat.findFirst({
    where: { members: { some: {} } },
    include: { members: { select: { userId: true }, orderBy: { userId: "asc" }, take: 2 } },
  });
  if (!chat || chat.members.length < 2)
    throw new Error("A chat with at least two members is required");

  chatId = chat.id;
  const [userA, userB] = chat.members.map(({ userId }) => userId);
  const key = typingKey(chatId);
  await redis.del(key);

  console.log("Initial", {
    users: await getTypingUsers(chatId),
    rawSmembers: await redis.smembers(key),
    rawTtl: await redis.ttl(key),
  });
  await startTyping(chatId, userA);
  console.log("After userA startTyping", {
    users: await getTypingUsers(chatId),
    ttl: await getTypingTtl(chatId),
    rawExists: await redis.exists(key),
  });

  await startTyping(chatId, userB);
  const both = await getTypingUsers(chatId);
  console.log("After userB startTyping", {
    users: both,
    containsBoth: [userA, userB].every((id) => both.includes(id)),
    ttl: await getTypingTtl(chatId),
    note: "userB refreshed the TTL of the whole Set",
  });
  await stopTyping(chatId, userA);
  console.log("After userA stopTyping", {
    users: await getTypingUsers(chatId),
    rawSmembers: await redis.smembers(key),
  });
  await stopTyping(chatId, userB);
  console.log("After userB stopTyping", {
    users: await getTypingUsers(chatId),
    rawExists: await redis.exists(key),
  });

  await startTyping(chatId, userA);
  console.log("Before TTL expiration", {
    users: await getTypingUsers(chatId),
    ttl: await redis.ttl(key),
  });
  await sleep(5_000);
  console.log("After TTL expiration", {
    users: await getTypingUsers(chatId),
    rawSmembers: await redis.smembers(key),
    rawTtl: await redis.ttl(key),
    rawExists: await redis.exists(key),
  });
} finally {
  if (chatId) await redis.del(typingKey(chatId));
  await prisma.$disconnect();
  await redis.quit();
}
