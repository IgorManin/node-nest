import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";

const adapter = new PrismaPg({ connectionString: process.env.DATABASE_URL });
const prisma = new PrismaClient({ adapter });

async function main() {
  const alice = await prisma.user.upsert({
    where: { username: "task4-alice" },
    update: {},
    create: { username: "task4-alice", email: "task4-alice@example.com" },
  });
  const bob = await prisma.user.upsert({
    where: { username: "task4-bob" },
    update: {},
    create: { username: "task4-bob", email: "task4-bob@example.com" },
  });

  const existing = await prisma.chatMember.findMany({
    where: { userId: alice.id, chat: { name: { startsWith: "Task 4 Chat " } } },
    select: { chatId: true },
  });
  const existingIds = new Set(existing.map((row) => row.chatId));

  for (let i = 1; i <= 10; i++) {
    if (existingIds.size >= i) continue;
    const chat = await prisma.chat.create({
      data: {
        type: "GROUP",
        name: `Task 4 Chat ${i}`,
        members: { create: [{ userId: alice.id }, { userId: bob.id }] },
      },
    });

    if (i <= 9) {
      const base = new Date(`2026-08-${String(10 + i).padStart(2, "0")}T10:00:00.000Z`);
      await prisma.message.create({
        data: {
          chatId: chat.id,
          senderId: bob.id,
          text: `Bob message in chat ${i}`,
          createdAt: base,
        },
      });
      await prisma.message.create({
        data: {
          chatId: chat.id,
          senderId: alice.id,
          text: `Alice message in chat ${i}`,
          createdAt: new Date(base.getTime() + 60_000),
        },
      });
      await prisma.message.create({
        data: {
          chatId: chat.id,
          senderId: bob.id,
          text: `Latest Bob message in chat ${i}`,
          createdAt: new Date(base.getTime() + 120_000),
        },
      });
      await prisma.chatMember.update({
        where: { userId_chatId: { userId: alice.id, chatId: chat.id } },
        data: { lastReadAt: i % 2 === 0 ? new Date(base.getTime() + 30_000) : null },
      });
    }
  }

  console.log(`Task 4 setup complete. userId=${alice.id}`);
}

main()
  .catch((error) => {
    console.error(error);
    process.exitCode = 1;
  })
  .finally(() => prisma.$disconnect());
