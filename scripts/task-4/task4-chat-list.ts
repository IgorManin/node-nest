import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";

type ChatListRow = {
  chatId: string;
  type: string;
  name: string | null;
  lastMessageId: string | null;
  lastMessageText: string | null;
  lastMessageCreatedAt: Date | null;
  unreadCount: number;
};

const adapter = new PrismaPg({ connectionString: process.env.DATABASE_URL });
const prisma = new PrismaClient({ adapter, log: [{ level: "query", emit: "event" }] });
let queryCount = 0;
prisma.$on("query", (event) => {
  queryCount++;
  console.log(`[SQL ${queryCount}] ${event.query}`);
});

async function getUserId() {
  const user = await prisma.user.findUniqueOrThrow({
    where: { username: "task4-alice" },
    select: { id: true },
  });
  return user.id;
}

export async function getChatsNaive(userId: string): Promise<ChatListRow[]> {
  const memberships = await prisma.chatMember.findMany({
    where: { userId },
    select: { chatId: true, lastReadAt: true, chat: { select: { type: true, name: true } } },
  });
  const rows: ChatListRow[] = [];
  for (const membership of memberships) {
    const lastMessage = await prisma.message.findFirst({
      where: { chatId: membership.chatId },
      orderBy: [{ createdAt: "desc" }, { id: "desc" }],
    });
    const unreadCount = await prisma.message.count({
      where: {
        chatId: membership.chatId,
        senderId: { not: userId },
        ...(membership.lastReadAt ? { createdAt: { gt: membership.lastReadAt } } : {}),
      },
    });
    rows.push({
      chatId: membership.chatId,
      type: membership.chat.type,
      name: membership.chat.name,
      lastMessageId: lastMessage?.id ?? null,
      lastMessageText: lastMessage?.text ?? null,
      lastMessageCreatedAt: lastMessage?.createdAt ?? null,
      unreadCount,
    });
  }
  return rows.sort(
    (a, b) =>
      (b.lastMessageCreatedAt?.getTime() ?? -Infinity) -
        (a.lastMessageCreatedAt?.getTime() ?? -Infinity) || a.chatId.localeCompare(b.chatId),
  );
}

export async function getChatsOptimized(userId: string): Promise<ChatListRow[]> {
  return prisma.$queryRaw<ChatListRow[]>`
    SELECT
      cm."chatId",
      c."type",
      c."name",
      last_message."id" AS "lastMessageId",
      last_message."text" AS "lastMessageText",
      last_message."createdAt" AS "lastMessageCreatedAt",
      COALESCE(unread."unreadCount", 0)::INT AS "unreadCount"
    FROM
      "ChatMember" AS cm
      JOIN "Chat" AS c ON c."id" = cm."chatId"
      LEFT JOIN LATERAL (
        SELECT m."id", m."text", m."createdAt"
        FROM "Message" AS m
        WHERE m."chatId" = cm."chatId"
        ORDER BY m."createdAt" DESC, m."id" DESC
        LIMIT 1
      ) AS last_message
        ON TRUE
      LEFT JOIN LATERAL (
        SELECT COUNT(*)::INT AS "unreadCount"
        FROM "Message" AS m
        WHERE
          m."chatId" = cm."chatId"
          AND m."senderId" != ${userId}
          AND (cm."lastReadAt" IS NULL OR m."createdAt" > cm."lastReadAt")
      ) AS unread
        ON TRUE
    WHERE cm."userId" = ${userId}
    ORDER BY last_message."createdAt" DESC NULLS LAST, cm."chatId" ASC;
  `;
}

async function includeExperiment(userId: string) {
  return prisma.chatMember.findMany({
    where: { userId },
    include: { chat: { include: { messages: { orderBy: { createdAt: "desc" }, take: 1 } } } },
  });
}

function comparable(rows: ChatListRow[]) {
  return rows.map(
    ({ chatId, lastMessageId, lastMessageText, lastMessageCreatedAt, unreadCount }) => ({
      chatId,
      lastMessageId,
      lastMessageText,
      lastMessageCreatedAt: lastMessageCreatedAt?.toISOString() ?? null,
      unreadCount,
    }),
  );
}

async function main() {
  const userId = await getUserId();
  queryCount = 0;
  const naive = await getChatsNaive(userId);
  console.log(`\n=== NAIVE ===\nChats: ${naive.length}\nQueries: ${queryCount}`);
  queryCount = 0;
  const optimized = await getChatsOptimized(userId);
  console.log(`\n=== OPTIMIZED ===\nChats: ${optimized.length}\nQueries: ${queryCount}`);
  console.log(
    `Results match: ${JSON.stringify(comparable(naive)) === JSON.stringify(comparable(optimized))}`,
  );
  const empty = optimized.find((row) => row.lastMessageId === null);
  console.log("Empty chat:", empty);
  queryCount = 0;
  await includeExperiment(userId);
  console.log(`\n=== INCLUDE EXPERIMENT ===\nQueries: ${queryCount}`);
}

main()
  .catch((error) => {
    console.error(error);
    process.exitCode = 1;
  })
  .finally(() => prisma.$disconnect());
