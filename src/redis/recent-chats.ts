import { redis } from "./client.ts";

const DEFAULT_LIMIT = 20;
const recentChatsKey = (userId: string) => `recent_chats:${userId}`;

export async function updateRecentChat(
  userId: string,
  chatId: string,
  timestamp: number,
): Promise<void> {
  await redis.zadd(recentChatsKey(userId), timestamp, chatId);
}

export async function updateRecentChatForUsers(
  userIds: string[],
  chatId: string,
  timestamp: number,
): Promise<void> {
  if (userIds.length === 0) return;

  const pipeline = redis.pipeline();
  for (const userId of userIds) {
    pipeline.zadd(recentChatsKey(userId), timestamp, chatId);
  }

  const results = await pipeline.exec();
  const failed = results?.find(([error]) => error !== null);
  if (failed?.[0]) throw failed[0];
}

export async function getRecentChatIds(userId: string, limit = DEFAULT_LIMIT): Promise<string[]> {
  if (limit <= 0) return [];
  return redis.zrevrange(recentChatsKey(userId), 0, limit - 1);
}

export { recentChatsKey };
