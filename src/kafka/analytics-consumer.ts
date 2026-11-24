import { upsertConsumedMessageSent } from "../mongo/events.ts";
import { findLegacyMessage, type MessageSent } from "./message-sent.ts";

export function projectMessageSent(event: MessageSent, meta: NonNullable<MessageSent["meta"]>) {
  return {
    type: "message.sent" as const,
    userId: event.senderId,
    chatId: event.chatId,
    messageId: event.messageId,
    createdAt: event.createdAt,
    meta,
  };
}

export async function consumeAnalytics(event: MessageSent) {
  let meta = event.meta;
  if (!meta) {
    const { text, attachments } = await findLegacyMessage(event);
    meta = {
      textLength: text.length,
      attachmentCount: Array.isArray(attachments) ? attachments.length : 0,
    };
  }
  await upsertConsumedMessageSent(event.id, projectMessageSent(event, meta));
}
