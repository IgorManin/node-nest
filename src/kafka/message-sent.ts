import type { KafkaMessage } from "kafkajs";
import { prisma } from "../db/prisma.ts";
import { messageSentTopic } from "./client.ts";

export class InvalidEvent extends Error {}

export type MessageSent = {
  id: string;
  messageId: string;
  chatId: string;
  senderId: string;
  createdAt: Date;
  chatSequence?: string;
  simulatePushFailure?: boolean;
  recipientIds?: string[];
  meta?: { textLength: number; attachmentCount: number };
};

const object = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);
const id = (value: unknown): value is string => typeof value === "string" && value.trim() !== "";
const count = (value: unknown): value is number =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
const timestamp = (value: unknown): value is string =>
  typeof value === "string" && Number.isFinite(Date.parse(value));

export function parseMessageSent(message: Pick<KafkaMessage, "key" | "value">): MessageSent {
  let envelope: unknown;
  try {
    envelope = JSON.parse(message.value?.toString("utf8") ?? "");
  } catch {
    throw new InvalidEvent("Invalid JSON");
  }

  if (!object(envelope) || !id(envelope.id)) throw new InvalidEvent("Missing event ID");
  const invalid = (reason: string) => new InvalidEvent(`${envelope.id}: ${reason}`);
  if (envelope.type !== messageSentTopic || !timestamp(envelope.createdAt)) {
    throw invalid("Invalid event envelope");
  }

  const payload = envelope.payload;
  if (
    !object(payload) ||
    !id(payload.messageId) ||
    !id(payload.chatId) ||
    !id(payload.senderId) ||
    !timestamp(payload.createdAt) ||
    payload.messageId !== envelope.aggregateId
  ) {
    throw invalid("Invalid message payload or Kafka key");
  }

  const { chatSequence } = payload;
  if (
    chatSequence !== undefined &&
    (typeof chatSequence !== "string" ||
      !/^[1-9]\d{0,18}$/.test(chatSequence) ||
      BigInt(chatSequence) > 9_223_372_036_854_775_807n)
  ) {
    throw invalid("Invalid chat sequence");
  }
  if (
    message.key?.toString("utf8") !==
    (chatSequence === undefined ? payload.messageId : payload.chatId)
  ) {
    throw invalid("Invalid Kafka key");
  }

  const { recipientIds, textLength, attachmentCount, simulatePushFailure } = payload;
  if (simulatePushFailure !== undefined && typeof simulatePushFailure !== "boolean") {
    throw invalid("Invalid push failure marker");
  }
  if (
    recipientIds !== undefined &&
    (!Array.isArray(recipientIds) ||
      !recipientIds.every(id) ||
      recipientIds.includes(payload.senderId) ||
      new Set(recipientIds).size !== recipientIds.length)
  ) {
    throw invalid("Invalid recipient snapshot");
  }
  let meta: MessageSent["meta"];
  if (textLength !== undefined || attachmentCount !== undefined) {
    if (!count(textLength) || !count(attachmentCount)) throw invalid("Invalid analytics metadata");
    meta = { textLength, attachmentCount };
  }

  return {
    id: envelope.id,
    messageId: payload.messageId,
    chatId: payload.chatId,
    senderId: payload.senderId,
    createdAt: new Date(payload.createdAt),
    chatSequence,
    simulatePushFailure,
    recipientIds,
    meta,
  };
}

export async function findLegacyMessage(event: MessageSent) {
  const message = await prisma.message.findUnique({
    where: { id: event.messageId, chatId: event.chatId, senderId: event.senderId },
    select: { text: true, attachments: true },
  });
  if (!message) throw new InvalidEvent("Legacy event has no matching PostgreSQL message");
  return message;
}
