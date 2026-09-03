import { prisma } from "../../src/db/prisma.ts";
import { heartbeat, getOnlineMembers, isOnline, presenceKey } from "../../src/redis/presence.ts";
import { redis } from "../../src/redis/client.ts";

let testUserIds: string[] = [];

try {
  const chat = await prisma.chat.findFirst({
    where: { members: { some: {} } },
    include: { members: { select: { userId: true }, take: 2 } },
  });

  if (!chat || chat.members.length < 2) {
    throw new Error("A chat with at least two members is required");
  }

  const [userA, userB] = chat.members.map(({ userId }) => userId);
  testUserIds = [userA, userB];
  await redis.del(presenceKey(userA), presenceKey(userB));

  console.log("Before heartbeat", {
    userA: await isOnline(userA),
    userB: await isOnline(userB),
  });

  await heartbeat(userA);
  console.log("After userA heartbeat", {
    userA: await isOnline(userA),
    userB: await isOnline(userB),
  });
  console.log("Online members after userA heartbeat", await getOnlineMembers(chat.id));

  await heartbeat(userB);
  console.log("Online members after userB heartbeat", await getOnlineMembers(chat.id));
  console.log("TTL userA", await redis.ttl(presenceKey(userA)));
} finally {
  if (testUserIds.length > 0) {
    await redis.del(...testUserIds.map(presenceKey));
  }
  await prisma.$disconnect();
  await redis.quit();
}
