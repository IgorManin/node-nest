import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";

const prisma = new PrismaClient({
  adapter: new PrismaPg({ connectionString: process.env.DATABASE_URL }),
});

async function main() {
  await prisma.message.updateMany({ data: { isRead: true } });

  const total = 5_000;
  const existing = await prisma.user.count({ where: { username: { startsWith: "task6-user-" } } });
  const data = Array.from({ length: Math.max(0, total - existing) }, (_, i) => {
    const n = existing + i + 1;
    return {
      username: `task6-user-${String(n).padStart(5, "0")}`,
      email: `task6-user-${n}@example.com`,
    };
  });
  if (data.length) await prisma.user.createMany({ data, skipDuplicates: true });
  console.log(`Task 6 users ready: ${await prisma.user.count()}`);
}

main()
  .catch(console.error)
  .finally(() => prisma.$disconnect());
