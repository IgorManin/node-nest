import { randomUUID } from "node:crypto";
import { setTimeout } from "node:timers/promises";
import { Long } from "mongodb";
import type { MessageSent } from "../kafka/message-sent.ts";
import { connectMongo } from "./client.ts";
import { consumerWrites } from "./consumer-writes.ts";

type Notification = {
  _id: string;
  eventId: string;
  userId: string;
  chatId: string;
  messageId: string;
  senderId: string;
  createdAt: Date;
  chatSequence?: Long;
};

type Attempt = { at: Date; reason: string; nextAttemptAt?: Date };
type Job = Notification & {
  status: "pending" | "sent" | "failed";
  sequence: Long;
  simulatePushFailure: boolean;
  attempts: number;
  history: Attempt[];
  deadlineAt: Date;
  nextAttemptAt: Date;
  leaseUntil: Date;
  leaseToken?: string;
  completedAt?: Date;
  failureReason?: string;
};

function positiveEnv(name: string, fallback: number) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isSafeInteger(value) || value < 1 || value > 2_147_483_647) {
    throw new Error(`${name} must be a positive integer up to 2147483647`);
  }
  return value;
}

export function notificationRetrySettings() {
  const settings = {
    initialDelay: positiveEnv("NOTIFICATION_RETRY_INITIAL_MS", 1_000),
    maxDelay: positiveEnv("NOTIFICATION_RETRY_MAX_MS", 60_000),
    maxAttempts: positiveEnv("NOTIFICATION_RETRY_MAX_ATTEMPTS", 36),
    window: positiveEnv("NOTIFICATION_RETRY_WINDOW_MS", 1_800_000),
    lease: positiveEnv("NOTIFICATION_LEASE_MS", 15_000),
  };
  if (settings.maxDelay < settings.initialDelay) {
    throw new Error("NOTIFICATION_RETRY_MAX_MS must be at least NOTIFICATION_RETRY_INITIAL_MS");
  }
  if (settings.maxAttempts > 1_000) {
    throw new Error("NOTIFICATION_RETRY_MAX_ATTEMPTS must be at most 1000");
  }
  return settings;
}

let indexes: Promise<void> | undefined;

export async function notificationJobs() {
  const jobs = (await connectMongo()).collection<Job>("notification_jobs", {
    ...consumerWrites,
    promoteLongs: false,
  });
  indexes ??= Promise.all([
    jobs.createIndex({ messageId: 1, userId: 1 }, { unique: true }),
    jobs.createIndex({ status: 1, nextAttemptAt: 1, _id: 1, leaseUntil: 1 }),
    jobs.createIndex({ chatId: 1, userId: 1, status: 1, sequence: 1, _id: 1 }),
  ])
    .then(() => undefined)
    .catch((error: unknown) => {
      indexes = undefined;
      throw error;
    });
  await indexes;
  return jobs;
}

export async function enqueueNotificationJobs(event: MessageSent, userIds: string[]) {
  if (!userIds.length) return;
  const jobs = await notificationJobs();
  const now = new Date();
  const deadlineAt = new Date(now.getTime() + notificationRetrySettings().window);
  const sequence = Long.fromString(event.chatSequence ?? "0");
  await jobs.bulkWrite(
    userIds.map((userId) => ({
      updateOne: {
        filter: { messageId: event.messageId, userId },
        update: {
          $setOnInsert: {
            _id: JSON.stringify([event.messageId, userId]),
            eventId: event.id,
            chatId: event.chatId,
            senderId: event.senderId,
            createdAt: event.createdAt,
            ...(event.chatSequence ? { chatSequence: sequence } : {}),
            sequence,
            simulatePushFailure: event.simulatePushFailure ?? false,
            status: "pending",
            attempts: 0,
            history: [],
            deadlineAt,
            nextAttemptAt: now,
            leaseUntil: new Date(0),
          },
        },
        upsert: true,
      },
    })),
    { ordered: false },
  );
}

export async function processNotificationJob(
  settings: ReturnType<typeof notificationRetrySettings>,
) {
  const jobs = await notificationJobs();
  const now = new Date();
  const available = {
    status: "pending" as const,
    nextAttemptAt: { $lte: now },
    leaseUntil: { $lte: now },
  };
  const candidate = await jobs
    .aggregate<{ _id: string }>([
      { $match: available },
      { $sort: { nextAttemptAt: 1, _id: 1 } },
      {
        $lookup: {
          from: jobs.collectionName,
          let: { chat: "$chatId", user: "$userId", sequence: "$sequence", id: "$_id" },
          pipeline: [
            {
              $match: {
                status: "pending",
                $expr: {
                  $and: [
                    { $eq: ["$chatId", "$$chat"] },
                    { $eq: ["$userId", "$$user"] },
                    {
                      $or: [
                        { $lt: ["$sequence", "$$sequence"] },
                        { $and: [{ $eq: ["$sequence", "$$sequence"] }, { $lt: ["$_id", "$$id"] }] },
                      ],
                    },
                  ],
                },
              },
            },
            { $limit: 1 },
          ],
          as: "predecessor",
        },
      },
      { $match: { "predecessor.0": { $exists: false } } },
      { $limit: 1 },
      { $project: { _id: 1 } },
    ])
    .next();
  if (!candidate) return false;

  const leaseToken = randomUUID();
  const job = await jobs.findOneAndUpdate(
    { _id: candidate._id, ...available },
    { $set: { leaseToken, leaseUntil: new Date(Date.now() + settings.lease) } },
    { returnDocument: "after" },
  );
  if (!job) return false;
  const owned = {
    _id: job._id,
    status: "pending" as const,
    leaseToken,
    leaseUntil: { $gt: new Date() },
  };

  if (job.simulatePushFailure) {
    const at = new Date();
    const expired = at >= job.deadlineAt;
    const attempts = job.attempts + Number(!expired);
    const reason = expired
      ? "Notification retry window expired"
      : "Simulated push provider failure";
    const delay = Math.min(
      settings.maxDelay,
      settings.initialDelay * 2 ** Math.min(30, attempts - 1),
    );
    const nextAttemptAt = new Date(Math.min(at.getTime() + delay, job.deadlineAt.getTime()));
    const terminal = expired || attempts >= settings.maxAttempts;
    await jobs.updateOne(owned, {
      $set: {
        attempts,
        leaseUntil: new Date(0),
        ...(terminal
          ? { status: "failed", failureReason: reason, completedAt: at }
          : { nextAttemptAt }),
      },
      $unset: { leaseToken: "" },
      ...(!expired
        ? { $push: { history: { at, reason, ...(!terminal ? { nextAttemptAt } : {}) } } }
        : {}),
    });
    return true;
  }

  const notifications = (await connectMongo()).collection<Notification>(
    "notifications",
    consumerWrites,
  );
  const { _id, eventId, userId, chatId, messageId, senderId, createdAt, chatSequence } = job;
  await notifications.updateOne(
    { messageId, userId },
    {
      $setOnInsert: {
        _id,
        eventId,
        userId,
        chatId,
        messageId,
        senderId,
        createdAt,
        ...(chatSequence ? { chatSequence } : {}),
      },
    },
    { upsert: true },
  );
  await jobs.updateOne(
    { ...owned, leaseUntil: { $gt: new Date() } },
    {
      $set: { status: "sent", completedAt: new Date(), leaseUntil: new Date(0) },
      $inc: { attempts: 1 },
      $unset: { leaseToken: "" },
    },
  );
  return true;
}

export async function runNotificationJobs(
  signal: AbortSignal,
  settings: ReturnType<typeof notificationRetrySettings>,
) {
  while (!signal.aborted) {
    try {
      if (await processNotificationJob(settings)) continue;
    } catch (error) {
      console.error("Notification worker will retry", error);
    }
    await setTimeout(200);
  }
}
