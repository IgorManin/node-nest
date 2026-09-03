import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";

const prisma = new PrismaClient({
  adapter: new PrismaPg({ connectionString: process.env.DATABASE_URL }),
});

async function user(username: string) {
  return prisma.user.upsert({
    where: { username },
    update: {},
    create: { username, email: `${username}@example.com` },
  });
}

async function main() {
  const x = await user("task5-x");
  const y = await user("task5-y");
  const z = await user("task5-z");
  await user("task5-no-messages");
  const now = Date.now();
  const definitions = [
    { name: "Task 5 Dominant", counts: [4, 2, 0] },
    { name: "Task 5 Tie", counts: [3, 3, 0] },
    { name: "Task 5 Empty", counts: [0, 0, 0] },
  ];
  for (const definition of definitions) {
    let chat = await prisma.chat.findFirst({ where: { name: definition.name } });
    if (!chat)
      chat = await prisma.chat.create({
        data: {
          type: "GROUP",
          name: definition.name,
          members: { create: [{ userId: x.id }, { userId: y.id }, { userId: z.id }] },
        },
      });
    if ((await prisma.message.count({ where: { chatId: chat.id } })) === 0) {
      const senders = [x, y, z];
      let n = 0;
      for (let i = 0; i < definition.counts.length; i++)
        for (let j = 0; j < definition.counts[i]; j++)
          await prisma.message.create({
            data: {
              chatId: chat.id,
              senderId: senders[i].id,
              text: `Task 5 message ${++n}`,
              createdAt: new Date(now - (n + 1) * 60_000),
            },
          });
    }
  }
  console.log(`Task 5 setup complete. userId=${x.id}`);
}
main()
  .catch(console.error)
  .finally(() => prisma.$disconnect());
