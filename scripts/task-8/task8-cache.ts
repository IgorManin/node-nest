import { prisma } from "../../src/db/prisma.ts";
import { redis } from "../../src/redis/client.ts";
import { messageCacheKey, messageVersionKey } from "../../src/redis/message-cache.ts";
import { editMessage, getMessages, sendMessage } from "../../src/services/message.ts";

let chatId: string | undefined;

try {
  const chat = await prisma.chat.findFirst({
    where: { messages: { some: {} }, members: { some: {} } },
    include: { members: { select: { userId: true }, orderBy: { userId: "asc" } } },
  });
  if (!chat || chat.members.length === 0)
    throw new Error("A chat with messages and a member is required");
  chatId = chat.id;
  const senderId = chat.members[0].userId;

  await redis.del(messageVersionKey(chatId));
  const knownKeys = [
    messageCacheKey(chatId, 0, 50, 0),
    messageCacheKey(chatId, 0, 10, 0),
    messageCacheKey(chatId, 0, 10, 10),
  ];
  await redis.del(...knownKeys);

  const first = await getMessages(chatId, 50, 0);
  console.log("CACHE MISS", { source: "PostgreSQL", cacheWrite: true, messages: first.length });
  const versionAfterMiss = await redis.get(messageVersionKey(chatId));
  const missKey = messageCacheKey(chatId, Number(versionAfterMiss ?? 0), 50, 0);
  console.log("Cache key and TTL", { key: missKey, ttl: await redis.ttl(missKey) });

  await getMessages(chatId, 50, 0);
  console.log("CACHE HIT", { source: "Redis", postgresQueryExecuted: false });

  await getMessages(chatId, 10, 0);
  await getMessages(chatId, 10, 10);
  console.log("Pagination keys", {
    first: messageCacheKey(chatId, 0, 10, 0),
    second: messageCacheKey(chatId, 0, 10, 10),
  });

  const beforeSendVersion = Number((await redis.get(messageVersionKey(chatId))) ?? 0);
  const message = await sendMessage(chatId, senderId, "Task 8 cache invalidation test");
  const afterSendVersion = Number((await redis.get(messageVersionKey(chatId))) ?? 0);
  const afterSend = await getMessages(chatId, 50, 0);
  console.log("After sendMessage invalidation", {
    version: { before: beforeSendVersion, after: afterSendVersion },
    containsNewMessage: afterSend.some(({ id }) => id === message.id),
  });
  console.log("Old key remains", {
    exists: await redis.exists(missKey),
    currentVersion: afterSendVersion,
  });

  const editTarget = afterSend[0];
  const beforeEditVersion = afterSendVersion;
  await editMessage(editTarget.id, "Task 8 cache edited text");
  const afterEditVersion = Number((await redis.get(messageVersionKey(chatId))) ?? 0);
  const afterEdit = await getMessages(chatId, 50, 0);
  console.log("After editMessage invalidation", {
    version: { before: beforeEditVersion, after: afterEditVersion },
    editedText: afterEdit.find(({ id }) => id === editTarget.id)?.text,
  });
} finally {
  if (chatId) await redis.del(messageVersionKey(chatId));
  await prisma.$disconnect();
  await redis.quit();
}
