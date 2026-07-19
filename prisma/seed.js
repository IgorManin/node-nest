import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../generated/prisma/client.ts";

const adapter = new PrismaPg({ connectionString: process.env.DATABASE_URL });
const prisma = new PrismaClient({ adapter });

async function main() {
  const users = await Promise.all(
    [
      { username: "alice", email: "alice@example.com" },
      { username: "bob", email: "bob@example.com" },
      { username: "carol", email: "carol@example.com" },
      { username: "dave", email: "dave@example.com" },
      { username: "eve", email: "eve@example.com" },
    ].map((data) => prisma.user.create({ data })),
  );
  const [alice, bob, carol, dave, eve] = users;

  const directChat1 = await prisma.chat.create({
    data: {
      type: "DIRECT",
      members: {
        create: [
          { userId: alice.id, role: "MEMBER" },
          { userId: bob.id, role: "MEMBER" },
        ],
      },
    },
  });

  const directChat2 = await prisma.chat.create({
    data: {
      type: "DIRECT",
      members: {
        create: [
          { userId: carol.id, role: "MEMBER" },
          { userId: dave.id, role: "MEMBER" },
        ],
      },
    },
  });

  const groupChat = await prisma.chat.create({
    data: {
      type: "GROUP",
      name: "Project Team",
      members: {
        create: [
          { userId: alice.id, role: "ADMIN" },
          { userId: eve.id, role: "MEMBER" },
          { userId: carol.id, role: "MEMBER" },
        ],
      },
    },
  });

  const chatsWithSenders = [
    { chat: directChat1, senders: [alice, bob] },
    { chat: directChat2, senders: [carol, dave] },
    { chat: groupChat, senders: [alice, eve, carol] },
  ];

  for (const { chat, senders } of chatsWithSenders) {
    for (let i = 0; i < 5; i++) {
      const sender = senders[i % senders.length];
      await prisma.message.create({
        data: {
          chatId: chat.id,
          senderId: sender.id,
          text: `Message ${i + 1} in chat ${chat.id} from ${sender.username}`,
        },
      });
    }
  }

  console.log("Seed complete.");
}

main()
  .catch((e) => {
    console.error(e);
    process.exitCode = 1;
  })
  .finally(async () => {
    await prisma.$disconnect();
  });
