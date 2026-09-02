import { redis } from "./client.ts";

const unreadKey = (userId: string) => `unread:${userId}`;

export async function incrementUnread(userId: string, chatId: string, amount = 1): Promise<number> {
  return redis.hincrby(unreadKey(userId), chatId, amount);
}

export async function incrementUnreadForUsers(userIds: string[], chatId: string): Promise<void> {
  if (userIds.length === 0) return;

  const pipeline = redis.pipeline();
  for (const userId of userIds) {
    pipeline.hincrby(unreadKey(userId), chatId, 1);
  }

  const results = await pipeline.exec();
  const failed = results?.find(([error]) => error !== null);
  if (failed?.[0]) throw failed[0];
}

export async function getUnread(userId: string, chatId: string): Promise<number> {
  const value = await redis.hget(unreadKey(userId), chatId);
  return value === null ? 0 : Number(value);
}

export async function getAllUnread(userId: string): Promise<Record<string, number>> {
  const values = await redis.hgetall(unreadKey(userId));
  return Object.fromEntries(
    Object.entries(values).map(([chatId, count]) => [chatId, Number(count)]),
  );
}

export async function markAsRead(userId: string, chatId: string): Promise<void> {
  await redis.hdel(unreadKey(userId), chatId);
}

export { unreadKey };
