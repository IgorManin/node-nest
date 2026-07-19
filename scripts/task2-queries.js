import "dotenv/config";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient, Prisma } from "../generated/prisma/client.ts";

const adapter = new PrismaPg({ connectionString: process.env.DATABASE_URL });
const prisma = new PrismaClient({ adapter });

function section(title) {
  console.log(`\n=== ${title} ===`);
}

async function prepareTestData() {
  const groupChat = await prisma.chat.findFirstOrThrow({
    where: { type: "GROUP" },
    include: { messages: { orderBy: { createdAt: "asc" } } },
  });
  const [msg1, msg2, msg3, msg4] = groupChat.messages;

  const alice = await prisma.user.findUniqueOrThrow({ where: { username: "alice" } });
  const bob = await prisma.user.findUniqueOrThrow({ where: { username: "bob" } });
  const carol = await prisma.user.findUniqueOrThrow({ where: { username: "carol" } });

  // Отредактировать пару сообщений (editedAt) — идемпотентно, чтобы повторный
  // запуск скрипта не дописывал "(edited)" повторно
  if (!msg1.editedAt) {
    await prisma.message.update({
      where: { id: msg1.id },
      data: { text: `${msg1.text} (edited)`, editedAt: new Date() },
    });
  }
  if (!msg2.editedAt) {
    await prisma.message.update({
      where: { id: msg2.id },
      data: { text: `${msg2.text} (edited)`, editedAt: new Date() },
    });
  }

  // Добавить вложения к паре других сообщений
  await prisma.message.update({
    where: { id: msg3.id },
    data: {
      attachments: [
        { type: "image", url: "https://example.com/photo1.jpg", size: 102400 },
      ],
    },
  });
  await prisma.message.update({
    where: { id: msg4.id },
    data: {
      attachments: [
        { type: "image", url: "https://example.com/photo2.jpg", size: 204800 },
        { type: "file", url: "https://example.com/doc.pdf", size: 51200 },
      ],
    },
  });

  // Поставить несколько реакций на msg1
  await prisma.reaction.upsert({
    where: { messageId_userId_emoji: { messageId: msg1.id, userId: alice.id, emoji: "👍" } },
    update: {},
    create: { messageId: msg1.id, userId: alice.id, emoji: "👍" },
  });
  await prisma.reaction.upsert({
    where: { messageId_userId_emoji: { messageId: msg1.id, userId: bob.id, emoji: "👍" } },
    update: {},
    create: { messageId: msg1.id, userId: bob.id, emoji: "👍" },
  });
  await prisma.reaction.upsert({
    where: { messageId_userId_emoji: { messageId: msg1.id, userId: carol.id, emoji: "❤️" } },
    update: {},
    create: { messageId: msg1.id, userId: carol.id, emoji: "❤️" },
  });

  return { groupChat, msg1, alice, bob };
}

async function main() {
  const { groupChat, msg1, alice, bob } = await prepareTestData();

  // a) Все сообщения одного конкретного чата вместе с реакциями и именем отправителя
  section("a) Сообщения чата с реакциями и отправителем");
  const chatMessages = await prisma.message.findMany({
    where: { chatId: groupChat.id },
    orderBy: { createdAt: "asc" },
    include: {
      sender: { select: { username: true } },
      reactions: { select: { emoji: true, userId: true } },
    },
  });
  console.log(JSON.stringify(chatMessages, null, 2));

  // b) Все отредактированные сообщения
  section("b) Отредактированные сообщения (editedAt не null)");
  const editedMessages = await prisma.message.findMany({
    where: { editedAt: { not: null } },
    select: { id: true, text: true, editedAt: true },
  });
  console.log(JSON.stringify(editedMessages, null, 2));

  // c) Все сообщения без вложений
  section("c) Сообщения без вложений (attachments: null)");
  const messagesWithoutAttachments = await prisma.message.findMany({
    where: { attachments: { equals: Prisma.DbNull } },
    select: { id: true, text: true, attachments: true },
  });
  console.log(`Найдено: ${messagesWithoutAttachments.length}`);
  console.log(JSON.stringify(messagesWithoutAttachments.slice(0, 5), null, 2));

  // d) Добавление реакции с обработкой "реакция уже стоит" через upsert
  section("d) Upsert реакции (повторный вызов не создаёт дубликат)");
  const reactionBefore = await prisma.reaction.count({ where: { messageId: msg1.id } });
  const upsertedReaction = await prisma.reaction.upsert({
    where: {
      messageId_userId_emoji: { messageId: msg1.id, userId: alice.id, emoji: "👍" },
    },
    update: {},
    create: { messageId: msg1.id, userId: alice.id, emoji: "👍" },
  });
  const reactionAfter = await prisma.reaction.count({ where: { messageId: msg1.id } });
  console.log("Реакция:", JSON.stringify(upsertedReaction, null, 2));
  console.log(`Количество реакций на сообщении до: ${reactionBefore}, после: ${reactionAfter}`);

  // e) Подсчёт количества каждой реакции на конкретное сообщение
  section("e) Подсчёт реакций по emoji для сообщения");
  const reactionCounts = await prisma.reaction.groupBy({
    by: ["emoji"],
    where: { messageId: msg1.id },
    _count: { emoji: true },
  });
  console.log(JSON.stringify(reactionCounts, null, 2));
}

main()
  .catch((e) => {
    console.error(e);
    process.exitCode = 1;
  })
  .finally(async () => {
    await prisma.$disconnect();
  });
