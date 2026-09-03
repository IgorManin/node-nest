import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";

const prisma = new PrismaClient({
  adapter: new PrismaPg({ connectionString: process.env.DATABASE_URL }),
});
const chatId = process.env.TASK6_CHAT_ID;
const username = process.env.TASK6_USERNAME ?? "task6-user-05000";
type ExplainRow = {
  "QUERY PLAN": string;
};

async function main() {
  const chat = chatId ?? (await prisma.chat.findFirstOrThrow({ orderBy: { createdAt: "asc" } })).id;
  const user = await prisma.user.findUniqueOrThrow({ where: { username } });
  const rows = await prisma.$queryRawUnsafe<ExplainRow[]>(`EXPLAIN (ANALYZE, BUFFERS)
    SELECT "id", "chatId", "senderId", "text", "createdAt" FROM "Message"
    WHERE "chatId" = '${chat}' AND "isRead" = false ORDER BY "createdAt" DESC`);
  console.log("PARTIAL\n" + rows.map((r) => r["QUERY PLAN"]).join("\n"));
  const covering = await prisma.$queryRawUnsafe<ExplainRow[]>(`EXPLAIN (ANALYZE, BUFFERS)
    SELECT "id", "createdAt", "senderId" FROM "Message" WHERE "chatId" = '${chat}'
    ORDER BY "createdAt" DESC, "id" DESC LIMIT 50`);
  console.log("COVERING\n" + covering.map((r) => r["QUERY PLAN"]).join("\n"));
  const expression = await prisma.$queryRawUnsafe<ExplainRow[]>(`EXPLAIN (ANALYZE, BUFFERS)
    SELECT "id", "username", "email" FROM "User" WHERE lower("username") = lower('${user.username}')`);
  console.log("EXPRESSION\n" + expression.map((r) => r["QUERY PLAN"]).join("\n"));
}
main()
  .catch(console.error)
  .finally(() => prisma.$disconnect());
