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

export async function sendMessage(chatId: string, senderId: string, text: string) {
  const message = await prisma.$transaction(async (tx) => {
    const createdMessage = await tx.message.create({
      data: { chatId, senderId, text },
    });

    const chat = await tx.chat.update({
      where: { id: chatId },
      data: { lastMessageAt: createdMessage.createdAt, messageSequence: { increment: 1 } },
      select: { messageSequence: true },
    });

    const recipients = await tx.chatMember.updateManyAndReturn({
      where: { chatId, userId: { not: senderId } },
      data: { unreadCount: { increment: 1 } },
      select: { userId: true },
    });

    await tx.outboxEvent.create({
      data: {
        type: "message.sent",
        aggregateId: createdMessage.id,
        chatId,
        chatSequence: chat.messageSequence,
        payload: {
          messageId: createdMessage.id,
          chatId: createdMessage.chatId,
          chatSequence: chat.messageSequence.toString(),
          senderId: createdMessage.senderId,
          createdAt: createdMessage.createdAt.toISOString(),
          recipientIds: recipients.map(({ userId }) => userId),
          simulatePushFailure: createdMessage.text.startsWith("!fail"),
          textLength: createdMessage.text.length,
          attachmentCount: Array.isArray(createdMessage.attachments)
            ? createdMessage.attachments.length
            : 0,
        },
      },
    });

    return createdMessage;
  });

  const members = await prisma.chatMember.findMany({
    where: { chatId },
    select: { userId: true },
  });
  const allMemberIds = members.map(({ userId }) => userId);
  const recipientIds = allMemberIds.filter((userId) => userId !== senderId);

  await incrementUnreadForUsers(recipientIds, chatId);
  await updateRecentChatForUsers(allMemberIds, chatId, message.createdAt.getTime());
  await invalidateMessageCache(chatId);
  await publishChatMessage(message);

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
