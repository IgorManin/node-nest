import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";

const prisma = new PrismaClient({
  adapter: new PrismaPg({ connectionString: process.env.DATABASE_URL }),
});

async function main() {
  const users = await Promise.all(
    ["alice", "bob", "carol"].map((name) =>
      prisma.user.upsert({
        where: { username: `task7-${name}` },
        update: {},
        create: { username: `task7-${name}`, email: `task7-${name}@example.com` },
      }),
    ),
  );
  const [alice, bob, carol] = users;
  let chat = await prisma.chat.findFirst({ where: { name: "Task 7 Transactions" } });
  if (!chat) {
    chat = await prisma.chat.create({
      data: {
        type: "GROUP",
        name: "Task 7 Transactions",
        members: {
          create: users.map((user, i) => ({ userId: user.id, role: i === 0 ? "ADMIN" : "MEMBER" })),
        },
      },
    });
  } else {
    await Promise.all(
      users.map((user) =>
        prisma.chatMember.upsert({
          where: { userId_chatId: { userId: user.id, chatId: chat!.id } },
          update: {},
          create: { userId: user.id, chatId: chat!.id },
        }),
      ),
    );
  }
  await prisma.chatMember.updateMany({ where: { chatId: chat.id }, data: { unreadCount: 0 } });
  console.log(
    JSON.stringify(
      { chatId: chat.id, senderId: alice.id, otherMemberIds: [bob.id, carol.id] },
      null,
      2,
    ),
  );
}

main()
  .catch(console.error)
  .finally(() => prisma.$disconnect());
