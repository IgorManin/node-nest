import "dotenv/config";
import crypto from "node:crypto";
import { PrismaPg } from "@prisma/adapter-pg";
import { Prisma } from "../../generated/prisma/client.ts";
import { PrismaClient } from "../../generated/prisma/client.ts";

const prisma = new PrismaClient({
  adapter: new PrismaPg({ connectionString: process.env.DATABASE_URL }),
});
const CHAT_NAME = "Task 7 Transactions";
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

class Barrier {
  private waiting = 0;
  private resolvers: (() => void)[] = [];
  constructor(private readonly parties: number) {}
  async wait() {
    this.waiting++;
    if (this.waiting === this.parties) this.resolvers.splice(0).forEach((resolve) => resolve());
    else await new Promise<void>((resolve) => this.resolvers.push(resolve));
  }
}

async function ids() {
  const chat = await prisma.chat.findFirstOrThrow({ where: { name: CHAT_NAME } });
  const members = await prisma.chatMember.findMany({
    where: { chatId: chat.id },
    orderBy: { userId: "asc" },
  });
  if (members.length < 3) throw new Error("Task 7 chat must have three members");
  return {
    chatId: chat.id,
    senderId: members[0].userId,
    memberA: members[1].userId,
    memberB: members[2].userId,
  };
}

async function sendMessage(chatId: string, senderId: string, text: string, id?: string) {
  return prisma.$transaction(async (tx) => {
    const message = await tx.message.create({ data: { id, chatId, senderId, text } });
    await tx.chat.update({ where: { id: chatId }, data: { lastMessageAt: message.createdAt } });
    await tx.chatMember.updateMany({
      where: { chatId, userId: { not: senderId } },
      data: { unreadCount: { increment: 1 } },
    });
    return message;
  });
}

async function reset(chatId: string) {
  await prisma.chatMember.updateMany({ where: { chatId }, data: { unreadCount: 0 } });
}
async function count(chatId: string, userId: string) {
  return (
    await prisma.chatMember.findUniqueOrThrow({
      where: { userId_chatId: { userId, chatId } },
      select: { unreadCount: true },
    })
  ).unreadCount;
}

async function rollback(chatId: string, senderId: string, memberId: string) {
  const messageId = crypto.randomUUID();
  const before = {
    chat: (
      await prisma.chat.findUniqueOrThrow({
        where: { id: chatId },
        select: { lastMessageAt: true },
      })
    ).lastMessageAt,
    unread: await count(chatId, memberId),
  };
  try {
    await prisma.$transaction(async (tx) => {
      const message = await tx.message.create({
        data: { id: messageId, chatId, senderId, text: "TASK7_ROLLBACK_TEST" },
      });
      await tx.chat.update({ where: { id: chatId }, data: { lastMessageAt: message.createdAt } });
      throw new Error("Intentional rollback");
    });
  } catch {
    /* expected */
  }
  const after = {
    message: await prisma.message.findUnique({ where: { id: messageId } }),
    chat: (
      await prisma.chat.findUniqueOrThrow({
        where: { id: chatId },
        select: { lastMessageAt: true },
      })
    ).lastMessageAt,
    unread: await count(chatId, memberId),
  };
  console.log("Atomicity", {
    messageExists: after.message !== null,
    chatUnchanged: before.chat?.getTime() === after.chat?.getTime(),
    unreadUnchanged: before.unread === after.unread,
  });
}

async function naive(
  tx: Prisma.TransactionClient,
  chatId: string,
  userId: string,
  barrier: Barrier,
  label: string,
) {
  const member = await tx.chatMember.findUniqueOrThrow({
    where: { userId_chatId: { userId, chatId } },
  });
  console.log(`${label} read ${member.unreadCount}`);
  await barrier.wait();
  await tx.chatMember.update({
    where: { userId_chatId: { userId, chatId } },
    data: { unreadCount: member.unreadCount + 1 },
  });
}
async function runNaive(
  chatId: string,
  userId: string,
  isolationLevel?: Prisma.TransactionIsolationLevel,
) {
  const barrier = new Barrier(2);
  await Promise.all(
    ["A", "B"].map((label) =>
      prisma.$transaction(
        (tx) => naive(tx, chatId, userId, barrier, label),
        isolationLevel ? { isolationLevel } : undefined,
      ),
    ),
  );
}

async function locked(tx: Prisma.TransactionClient, chatId: string, userId: string, label: string) {
  const started = Date.now();
  const rows = await tx.$queryRaw<
    Array<{ unreadCount: number }>
  >`SELECT "unreadCount" FROM "ChatMember" WHERE "userId" = ${userId} AND "chatId" = ${chatId} FOR UPDATE`;
  console.log(`${label} acquired lock after ${Date.now() - started}ms`);
  await tx.chatMember.update({
    where: { userId_chatId: { userId, chatId } },
    data: { unreadCount: rows[0].unreadCount + 1 },
  });
}

async function runForUpdate(chatId: string, userId: string) {
  await Promise.all(
    ["A", "B"].map((label) => prisma.$transaction((tx) => locked(tx, chatId, userId, label))),
  );
}
async function runSerializable(chatId: string, userId: string) {
  let conflicts = 0;
  const operation = async (label: string) => {
    for (let attempt = 1; attempt <= 5; attempt++) {
      try {
        return await prisma.$transaction(
          async (tx) => {
            const member = await tx.chatMember.findUniqueOrThrow({
              where: { userId_chatId: { userId, chatId } },
            });
            console.log(`${label} attempt ${attempt} read ${member.unreadCount}`);
            await sleep(30);
            await tx.chatMember.update({
              where: { userId_chatId: { userId, chatId } },
              data: { unreadCount: member.unreadCount + 1 },
            });
          },
          { isolationLevel: Prisma.TransactionIsolationLevel.Serializable },
        );
      } catch (error) {
        if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === "P2034") {
          conflicts++;
          console.log(`${label} P2034, retry ${attempt}`);
          await sleep(20 * attempt);
          continue;
        }
        throw error;
      }
    }
    throw new Error("Serializable retries exhausted");
  };
  await Promise.all([operation("Serializable A"), operation("Serializable B")]);
  return conflicts;
}

async function lock(tx: Prisma.TransactionClient, chatId: string, userId: string) {
  await tx.$queryRaw`SELECT "unreadCount" FROM "ChatMember" WHERE "userId" = ${userId} AND "chatId" = ${chatId} FOR UPDATE`;
}
async function deadlock(chatId: string, a: string, b: string) {
  const barrier = new Barrier(2);
  const tx = (first: string, second: string) =>
    prisma.$transaction(async (inner) => {
      await lock(inner, chatId, first);
      await barrier.wait();
      await lock(inner, chatId, second);
    });
  try {
    await Promise.all([tx(a, b), tx(b, a)]);
    console.log("Deadlock: not reproduced");
  } catch (error) {
    console.log("Deadlock", {
      code: error instanceof Prisma.PrismaClientKnownRequestError ? error.code : "unknown",
      message: error instanceof Error ? error.message : String(error),
      expected: "P2034 / PostgreSQL 40P01",
    });
  }
}
async function ordered(chatId: string, a: string, b: string) {
  const orderedIds = [a, b].sort();
  await Promise.all(
    [1, 2].map((n) =>
      prisma.$transaction(async (tx) => {
        await lock(tx, chatId, orderedIds[0]);
        await sleep(30);
        await lock(tx, chatId, orderedIds[1]);
        console.log(`Ordered transaction ${n} committed`);
      }),
    ),
  );
}

async function main() {
  const { chatId, senderId, memberA, memberB } = await ids();
  await reset(chatId);
  await rollback(chatId, senderId, memberA);
  await reset(chatId);
  await sendMessage(chatId, senderId, "TASK7 sendMessage atomicity");
  console.log("sendMessage unread", await count(chatId, memberA));
  await reset(chatId);
  await runNaive(chatId, memberA);
  console.log("Lost update", { expected: 2, actual: await count(chatId, memberA) });
  await reset(chatId);
  await Promise.all(
    [1, 2].map(() =>
      prisma.$transaction((tx) =>
        tx.chatMember.update({
          where: { userId_chatId: { userId: memberA, chatId } },
          data: { unreadCount: { increment: 1 } },
        }),
      ),
    ),
  );
  console.log("Atomic increment result", await count(chatId, memberA));
  await reset(chatId);
  await runForUpdate(chatId, memberA);
  console.log("FOR UPDATE result", await count(chatId, memberA));
  await reset(chatId);
  const conflicts = await runSerializable(chatId, memberA);
  console.log("Serializable result", { conflicts, actual: await count(chatId, memberA) });
  await deadlock(chatId, memberA, memberB);
  await ordered(chatId, memberA, memberB);
  console.log("Ordered locks: success");
}
main()
  .catch(console.error)
  .finally(() => prisma.$disconnect());
