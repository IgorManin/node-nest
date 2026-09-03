import "dotenv/config";
import { randomUUID } from "node:crypto";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";

const adapter = new PrismaPg({ connectionString: process.env.DATABASE_URL });
const prisma = new PrismaClient({ adapter });

const TARGET_CHATS = 15;
const TARGET_MESSAGES = 50_000;
const BATCH_SIZE = 5_000;
const YEAR_MS = 365 * 24 * 60 * 60 * 1000;

const OPENERS = [
  "Привет",
  "Слушай",
  "Кстати",
  "Короче",
  "Народ",
  "Ребята",
  "Слушайте",
  "Ну что",
  "Так",
  "Итак",
];
const VERBS = [
  "думаю",
  "предлагаю",
  "хочу обсудить",
  "напоминаю про",
  "нашёл",
  "проверил",
  "отправил",
  "залил",
  "запушил",
  "откатил",
  "пофиксил",
  "сломал",
  "протестировал",
  "задеплоил",
  "посмотрел",
  "переписал",
  "удалил",
];
const OBJECTS = [
  "отчёт",
  "задачу",
  "баг",
  "релиз",
  "презентацию",
  "договор",
  "митинг",
  "дедлайн",
  "код-ревью",
  "тесты",
  "документацию",
  "макет",
  "бюджет",
  "письмо",
  "звонок",
  "конфигурацию",
  "миграцию",
  "индекс",
  "запрос",
];
const TAILS = [
  "до вечера",
  "на завтра",
  "срочно",
  "как обсуждали",
  "ещё раз",
  "по плану",
  "без проблем",
  "с ошибками",
  "на удалёнке",
  "в чате",
  "в личку",
  "в понедельник",
  "перед дедлайном",
  "на встрече",
  "после обеда",
];

function rand<T>(arr: T[]): T {
  return arr[Math.floor(Math.random() * arr.length)];
}

function randomSentence(): string {
  return `${rand(OPENERS)}, ${rand(VERBS)} ${rand(OBJECTS)} ${rand(TAILS)}.`;
}

function randomCreatedAt(): Date {
  return new Date(Date.now() - Math.random() * YEAR_MS);
}

async function ensureChats(userIds: string[]): Promise<string[]> {
  const existingChats = await prisma.chat.findMany({ select: { id: true } });
  const chatIds = existingChats.map((c) => c.id);

  const missing = TARGET_CHATS - chatIds.length;
  for (let i = 0; i < missing; i++) {
    const memberCount = 2 + Math.floor(Math.random() * 3); // 2..4 участника
    const members = [...userIds].sort(() => Math.random() - 0.5).slice(0, memberCount);
    const chat = await prisma.chat.create({
      data: {
        type: "GROUP",
        name: `Seed Group ${chatIds.length + i + 1}`,
        members: {
          create: members.map((userId, idx) => ({
            userId,
            role: idx === 0 ? "ADMIN" : "MEMBER",
          })),
        },
      },
    });
    chatIds.push(chat.id);
  }

  return chatIds;
}

async function main() {
  const users = await prisma.user.findMany({ select: { id: true } });
  if (users.length === 0) {
    throw new Error("Нет пользователей — сначала запусти prisma db seed.");
  }
  const userIds = users.map((u) => u.id);

  const chatIds = await ensureChats(userIds);
  console.log(`Чатов доступно для сидирования: ${chatIds.length}`);

  let inserted = 0;
  while (inserted < TARGET_MESSAGES) {
    const batchSize = Math.min(BATCH_SIZE, TARGET_MESSAGES - inserted);
    const batchStart = inserted;
    const batch = Array.from({ length: batchSize }, (_, offset) => ({
      id: randomUUID(),
      chatId: rand(chatIds),
      senderId: rand(userIds),
      text: randomSentence(),
      isRead: (batchStart + offset + 1) % 10 !== 0,
      createdAt: randomCreatedAt(),
    }));

    await prisma.message.createMany({ data: batch });
    inserted += batchSize;
    console.log(`Вставлено ${inserted} / ${TARGET_MESSAGES}`);
  }

  console.log("Готово.");
  const unread = await prisma.message.count({ where: { isRead: false } });
  const total = await prisma.message.count();
  console.log(`isRead=false: ${unread}/${total} (${((unread / total) * 100).toFixed(1)}%)`);
}

main()
  .catch((e) => {
    console.error(e);
    process.exitCode = 1;
  })
  .finally(async () => {
    await prisma.$disconnect();
  });
