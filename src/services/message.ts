import { randomUUID } from "node:crypto";
import type { Message } from "../../generated/prisma/client.ts";
import { messagePhase, type MessageTrace } from "./message-trace.ts";
import { prisma } from "../db/prisma.ts";
import { incrementUnreadForUsers } from "../redis/unread.ts";
import { updateRecentChatForUsers } from "../redis/recent-chats.ts";
import {
  getCachedMessages,
  getMessageCacheVersion,
  invalidateMessageCache,
  messageCacheKey,
  setCachedMessages,
} from "../redis/message-cache.ts";
import { publishChatMessage } from "../redis/pubsub.ts";

const DEFAULT_MESSAGE_LIMIT = 50;

export type MessageHistoryItem = {
  id: string;
  chatId: string;
  senderId: string;
  text: string;
  isRead: boolean;
  attachments: unknown;
  editedAt: string | null;
  createdAt: string;
};

export async function sendMessage(
  chatId: string,
  senderId: string,
  text: string,
  trace?: MessageTrace,
) {
  messagePhase(trace, "postgres.write");
  const [createdMessage] = await prisma.$queryRaw<(Message & { recipientIds: string[] })[]>`
    SELECT *
    FROM
      public.send_message_with_outbox(
        ${randomUUID()}::text,
        ${chatId}::text,
        ${senderId}::text,
        ${text}::text,
        ${randomUUID()}::text,
        ${text.startsWith("!fail")}::BOOLEAN,
        ${text.length}::INTEGER
      );
  `;
  if (trace) {
    trace.commitConfirmed = true;
    trace.commitConfirmedAt = new Date().toISOString();
    trace.messageId = createdMessage.id;
  }
  const { recipientIds, ...message } = createdMessage;
  messagePhase(trace, "postgres.members-after-commit");
  const members = await prisma.chatMember.findMany({
    where: { chatId },
    select: { userId: true },
  });
  const allMemberIds = members.map(({ userId }) => userId);

  messagePhase(trace, "redis.unread");
  await incrementUnreadForUsers(recipientIds, chatId);
  messagePhase(trace, "redis.recent");
  await updateRecentChatForUsers(allMemberIds, chatId, message.createdAt.getTime());
  messagePhase(trace, "redis.invalidate");
  await invalidateMessageCache(chatId);
  messagePhase(trace, "redis.publish");
  await publishChatMessage(message);
  messagePhase(trace, "http.respond");

  return message;
}

export async function getMessages(
  chatId: string,
  limit = DEFAULT_MESSAGE_LIMIT,
  offset = 0,
): Promise<MessageHistoryItem[]> {
  const version = await getMessageCacheVersion(chatId);
  const key = messageCacheKey(chatId, version, limit, offset);
  const cached = await getCachedMessages<MessageHistoryItem[]>(key);
  if (cached !== null) return cached;

  const messages = await prisma.message.findMany({
    where: { chatId },
    orderBy: [{ createdAt: "desc" }, { id: "desc" }],
    skip: offset,
    take: limit,
    select: {
      id: true,
      chatId: true,
      senderId: true,
      text: true,
      isRead: true,
      attachments: true,
      editedAt: true,
      createdAt: true,
    },
  });
  const result = messages.map((message) => ({
    ...message,
    editedAt: message.editedAt?.toISOString() ?? null,
    createdAt: message.createdAt.toISOString(),
  }));

  await setCachedMessages(key, result);
  return result;
}

export async function editMessage(messageId: string, text: string) {
  const message = await prisma.message.update({
    where: { id: messageId },
    data: { text, editedAt: new Date() },
    select: { id: true, chatId: true, text: true, editedAt: true },
  });
  await invalidateMessageCache(message.chatId);
  return message;
}
