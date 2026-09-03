import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";

const adapter = new PrismaPg({ connectionString: process.env.DATABASE_URL });
const prisma = new PrismaClient({ adapter });

async function main() {
  const chat = await prisma.chat.findFirstOrThrow({
    select: { id: true },
    where: { messages: { some: {} } },
  });

  const tsQuery = "задачу";

  console.log(`chatId = ${chat.id}`);
  console.log(`to_tsquery('russian', '${tsQuery}')`);
  console.log("");

  const plan = await prisma.$queryRaw<{ "QUERY PLAN": string }[]>`
    EXPLAIN ANALYZE
      SELECT id, "chatId", "senderId", text, "createdAt"
      FROM "Message"
      WHERE
        "chatId" = ${chat.id}
        AND to_tsvector('russian', text) @@ to_tsquery('russian', ${tsQuery});
  `;

  for (const row of plan) {
    console.log(row["QUERY PLAN"]);
  }
}

main()
  .catch((e) => {
    console.error(e);
    process.exitCode = 1;
  })
  .finally(async () => {
    await prisma.$disconnect();
  });
