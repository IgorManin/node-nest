import { redis } from "./client.ts";

const TYPING_TTL_SECONDS = 4;

export const typingKey = (chatId: string) => `typing:${chatId}`;

export async function startTyping(chatId: string, userId: string): Promise<void> {
  const key = typingKey(chatId);
  await redis.sadd(key, userId);
  // TTL belongs to the whole chat Set, so any typist refreshes it for all members.
  await redis.expire(key, TYPING_TTL_SECONDS);
}

export async function stopTyping(chatId: string, userId: string): Promise<void> {
  await redis.srem(typingKey(chatId), userId);
}

export async function getTypingUsers(chatId: string): Promise<string[]> {
  return redis.smembers(typingKey(chatId));
}

export async function getTypingTtl(chatId: string): Promise<number> {
  return redis.ttl(typingKey(chatId));
}
