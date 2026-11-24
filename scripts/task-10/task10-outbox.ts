import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import type { Prisma } from "../../generated/prisma/client.ts";
import { prisma } from "../../src/db/prisma.ts";
import { redis, redisPublisher, redisSubscriber } from "../../src/redis/client.ts";
import { messageVersionKey } from "../../src/redis/message-cache.ts";
import { recentChatsKey } from "../../src/redis/recent-chats.ts";
import { unreadKey } from "../../src/redis/unread.ts";
import { sendMessage } from "../../src/services/message.ts";

const chatId = randomUUID();
const senderId = randomUUID();
const recipientId = randomUUID();
const userIds = [senderId, recipientId];
const chatWhere = { id: chatId };
const memberWhere = { userId_chatId: { userId: recipientId, chatId } };
const eventWhere = { payload: { path: ["chatId"], equals: chatId } };
let fixturesCreated = false;

try {
  await prisma.$transaction(async (tx) => {
    await tx.user.createMany({
      data: userIds.map((id) => ({
        id,
        username: `outbox-${id}`,
        email: `outbox-${id}@example.invalid`,
      })),
    });
    await tx.chat.create({
      data: {
        id: chatId,
        type: "DIRECT",
        members: { create: userIds.map((userId) => ({ userId })) },
      },
    });
  });
  fixturesCreated = true;

  const message = await sendMessage(chatId, senderId, "Outbox commit check");
  assert.deepEqual(await prisma.message.findUnique({ where: { id: message.id } }), message);
  const [event, ...duplicates] = await prisma.outboxEvent.findMany({
    where: { aggregateId: message.id },
  });
  assert.ok(event);
  assert.equal(duplicates.length, 0);
  assert.equal(event.type, "message.sent");
  assert.equal(event.status, "PENDING");
  assert.equal(event.publishedAt, null);
  assert.deepEqual(event.payload, {
    messageId: message.id,
    chatId,
    senderId,
    createdAt: message.createdAt.toISOString(),
    chatSequence: "1",
    simulatePushFailure: false,
    recipientIds: [recipientId],
    textLength: message.text.length,
    attachmentCount: 0,
  });
  const chatBefore = await prisma.chat.findUniqueOrThrow({ where: chatWhere });
  const memberBefore = await prisma.chatMember.findUniqueOrThrow({ where: memberWhere });
  assert.deepEqual(chatBefore.lastMessageAt, message.createdAt);
  assert.equal(memberBefore.unreadCount, 1);
  console.log("Commit: message, chat, unread count and pending outbox event verified");

  const forceRollback = new Error("Force rollback after sendMessage writes");
  const transaction = prisma.$transaction;
  const runTransaction = prisma.$transaction.bind(prisma);
  // Wrap only this call and throw inside the real PostgreSQL transaction before COMMIT.
  const rollbackTransaction = (write: (tx: Prisma.TransactionClient) => Promise<{ id: string }>) =>
    runTransaction(async (tx) => {
      const attempted = await write(tx);
      assert.ok(await tx.message.findUnique({ where: { id: attempted.id } }));
      assert.equal(await tx.outboxEvent.count({ where: { aggregateId: attempted.id } }), 1);
      throw forceRollback;
    });
  assert.ok(Reflect.set(prisma, "$transaction", rollbackTransaction));
  try {
    await assert.rejects(sendMessage(chatId, senderId, "Outbox rollback check"), forceRollback);
  } finally {
    Reflect.set(prisma, "$transaction", transaction);
  }

  assert.deepEqual(await prisma.message.findMany({ where: { chatId } }), [message]);
  assert.deepEqual(await prisma.outboxEvent.findMany({ where: eventWhere }), [event]);
  assert.deepEqual(await prisma.chat.findUnique({ where: chatWhere }), chatBefore);
  assert.deepEqual(await prisma.chatMember.findUnique({ where: memberWhere }), memberBefore);
  console.log("Rollback: all four PostgreSQL writes reverted");
} finally {
  try {
    if (fixturesCreated) {
      await prisma.$transaction([
        prisma.outboxEvent.deleteMany({ where: eventWhere }),
        prisma.message.deleteMany({ where: { chatId } }),
        prisma.chatMember.deleteMany({ where: { chatId } }),
        prisma.chat.delete({ where: chatWhere }),
        prisma.user.deleteMany({ where: { id: { in: userIds } } }),
      ]);
      await redis.del(
        messageVersionKey(chatId),
        ...userIds.map(unreadKey),
        ...userIds.map(recentChatsKey),
      );
    }
  } finally {
    redis.disconnect();
    redisPublisher.disconnect();
    redisSubscriber.disconnect();
    await prisma.$disconnect();
  }
}
