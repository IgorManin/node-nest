import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";

const prisma = new PrismaClient({
  adapter: new PrismaPg({ connectionString: process.env.DATABASE_URL }),
});
type LastMessage = {
  chatId: string;
  chatName: string | null;
  messageId: string | null;
  text: string | null;
  createdAt: Date | null;
  senderUsername: string | null;
};
type Activity = {
  chatId: string;
  messageCount: number;
  lastSenderUsername: string | null;
  averagePerDay: number;
};
type ChatId = { chatId: string };
type UserRow = { id: string; username: string; email: string };

export const lastMessagesLateral = () => prisma.$queryRaw<LastMessage[]>`
  SELECT
    c."id" AS "chatId",
    c."name" AS "chatName",
    m."id" AS "messageId",
    m."text",
    m."createdAt",
    u."username" AS "senderUsername"
  FROM
    "Chat" AS c
    LEFT JOIN LATERAL (
      SELECT m.*
      FROM "Message" AS m
      WHERE m."chatId" = c."id"
      ORDER BY m."createdAt" DESC, m."id" DESC
      LIMIT 1
    ) AS m
      ON TRUE
    LEFT JOIN "User" AS u ON u."id" = m."senderId"
  ORDER BY c."id";
`;

export const lastMessagesRowNumber = () => prisma.$queryRaw<LastMessage[]>`
  SELECT "chatId", "chatName", "messageId", "text", "createdAt", "senderUsername"
  FROM
    (
      SELECT
        c."id" AS "chatId",
        c."name" AS "chatName",
        m."id" AS "messageId",
        m."text",
        m."createdAt",
        u."username" AS "senderUsername",
        ROW_NUMBER() OVER (
          PARTITION BY c."id"
          ORDER BY m."createdAt" DESC NULLS LAST, m."id" DESC NULLS LAST
        ) AS rn
      FROM
        "Chat" AS c
        LEFT JOIN "Message" AS m ON m."chatId" = c."id"
        LEFT JOIN "User" AS u ON u."id" = m."senderId"
    ) AS ranked
  WHERE rn = 1
  ORDER BY "chatId";
`;

export const chatActivity = () => prisma.$queryRaw<Activity[]>`
  WITH
    recent_messages AS (SELECT * FROM "Message" WHERE "createdAt" >= NOW() - INTERVAL '7 days'),
    chat_stats AS (
      SELECT "chatId", COUNT(*)::INT AS "messageCount", COUNT(*)::NUMERIC / 7.0 AS "averagePerDay"
      FROM recent_messages
      GROUP BY "chatId"
    ),
    latest AS (
      SELECT DISTINCT ON (rm."chatId")
        rm."chatId",
        u."username" AS "lastSenderUsername"
      FROM
        recent_messages AS rm
        JOIN "User" AS u ON u."id" = rm."senderId"
      ORDER BY rm."chatId", rm."createdAt" DESC, rm."id" DESC
    )
  SELECT s."chatId", s."messageCount", l."lastSenderUsername", s."averagePerDay"::float8
  FROM
    chat_stats AS s
    LEFT JOIN latest AS l USING ("chatId")
  ORDER BY s."chatId";
`;

export const dominantChats = (userId: string) => prisma.$queryRaw<ChatId[]>`
  WITH
    counts AS (
      SELECT cm."chatId", cm."userId", COUNT(m."id")::INT AS n
      FROM
        "ChatMember" AS cm
        LEFT JOIN "Message" AS m ON m."chatId" = cm."chatId" AND m."senderId" = cm."userId"
      GROUP BY cm."chatId", cm."userId"
    )
  SELECT "chatId"
  FROM counts
  WHERE
    "userId" = ${userId}
    AND n > ALL (
      SELECT n
      FROM counts AS other
      WHERE other."chatId" = counts."chatId" AND other."userId" != ${userId}
    )
  ORDER BY "chatId";
`;
export const usersWithoutMessagesExists = () => prisma.$queryRaw<UserRow[]>`
  SELECT u."id", u."username", u."email"
  FROM "User" AS u
  WHERE NOT EXISTS (SELECT 1 FROM "Message" AS m WHERE m."senderId" = u."id")
  ORDER BY u."username";
`;
export const usersWithoutMessagesJoin = () => prisma.$queryRaw<UserRow[]>`
  SELECT u."id", u."username", u."email"
  FROM
    "User" AS u
    LEFT JOIN "Message" AS m ON m."senderId" = u."id"
  WHERE m."id" IS NULL
  ORDER BY u."username";
`;
// prettier-ignore
export const explainLateral = () =>
  prisma.$queryRaw`
    EXPLAIN (ANALYZE, BUFFERS)
    SELECT
      c."id"
    FROM "Chat" c
    LEFT JOIN LATERAL (
      SELECT 1
      FROM "Message" m
      WHERE m."chatId" = c."id"
      ORDER BY
        m."createdAt" DESC,
        m."id" DESC
      LIMIT 1
    ) x ON true
  `;

// prettier-ignore
export const explainRowNumber = () =>
  prisma.$queryRaw`
    EXPLAIN (ANALYZE, BUFFERS)
    SELECT *
    FROM (
      SELECT
        c."id",
        ROW_NUMBER() OVER (
          PARTITION BY c."id"
          ORDER BY
            m."createdAt" DESC NULLS LAST,
            m."id" DESC NULLS LAST
        ) AS rn
      FROM "Chat" c
      LEFT JOIN "Message" m
        ON m."chatId" = c."id"
    ) x
    WHERE rn = 1
  `;

async function main() {
  const x = (await prisma.user.findUniqueOrThrow({ where: { username: "task5-x" } })).id;
  console.table(await lastMessagesLateral());
  console.table(await lastMessagesRowNumber());
  console.table(await chatActivity());
  console.table(await dominantChats(x));
  console.table(await usersWithoutMessagesExists());
  console.table(await usersWithoutMessagesJoin());
  if (process.argv.includes("--explain")) {
    console.table(await explainLateral());
    console.table(await explainRowNumber());
  }
}

main()
  .catch(console.error)
  .finally(() => prisma.$disconnect());
