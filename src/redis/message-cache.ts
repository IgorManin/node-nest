import { redis } from "./client.ts";

const CACHE_TTL_SECONDS = 60;

export const messageVersionKey = (chatId: string) => `messages:version:${chatId}`;
export const messageCacheKey = (chatId: string, version: number, limit: number, offset: number) =>
  `messages:${chatId}:v${version}:limit:${limit}:offset:${offset}`;

export async function getMessageCacheVersion(chatId: string): Promise<number> {
  try {
    const value = await redis.get(messageVersionKey(chatId));
    return value === null ? 0 : Number(value);
  } catch (error) {
    console.warn("Redis cache version read failed; using version 0", error);
    return 0;
  }
}

export async function getCachedMessages<T>(key: string): Promise<T | null> {
  try {
    const value = await redis.get(key);
    return value === null ? null : (JSON.parse(value) as T);
  } catch (error) {
    console.warn("Redis cache read failed; falling back to PostgreSQL", error);
    return null;
  }
}

export async function setCachedMessages(key: string, messages: unknown): Promise<void> {
  try {
    await redis.set(key, JSON.stringify(messages), "EX", CACHE_TTL_SECONDS);
  } catch (error) {
    console.warn("Redis cache write failed", error);
  }
}

export async function invalidateMessageCache(chatId: string): Promise<void> {
  try {
    await redis.incr(messageVersionKey(chatId));
  } catch (error) {
    console.warn("Redis cache invalidation failed", error);
  }
}
