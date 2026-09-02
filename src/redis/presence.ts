import { redis } from "./client.ts";
import { prisma } from "../db/prisma.ts";

const PRESENCE_TTL_SECONDS = 30;

export const presenceKey = (userId: string) => `presence:${userId}`;

export async function heartbeat(userId: string): Promise<void> {
  await redis.set(presenceKey(userId), "1", "EX", PRESENCE_TTL_SECONDS);
}

export async function isOnline(userId: string): Promise<boolean> {
  return (await redis.exists(presenceKey(userId))) === 1;
}

export async function getOnlineMembers(chatId: string): Promise<string[]> {
  const members = await prisma.chatMember.findMany({
    where: { chatId },
    select: { userId: true },
  });

  if (members.length === 0) return [];

  const pipeline = redis.pipeline();
  for (const { userId } of members) {
    pipeline.exists(presenceKey(userId));
  }
  const results = await pipeline.exec();

  return members.filter((_, index) => results?.[index]?.[1] === 1).map(({ userId }) => userId);
}
