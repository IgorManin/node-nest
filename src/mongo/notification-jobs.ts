import { performance } from "node:perf_hooks";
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

const jobPerf = {
  selects: 0,
  selectionMs: 0,
  claimMs: 0,
  noticeMs: 0,
  completeMs: 0,
  collisions: 0,
};
let lastJobReport = Date.now();
function jobTiming(key: "selectionMs" | "claimMs" | "noticeMs" | "completeMs", began: number) {
  if (process.env.TASK10_DIAGNOSTICS !== "true") return;
  jobPerf[key] += performance.now() - began;
  if (Date.now() - lastJobReport >= 5000) {
    console.log(JSON.stringify({ kind: "job-metrics", at: new Date(), ...jobPerf }));
    for (const k of Object.keys(jobPerf)) jobPerf[k as keyof typeof jobPerf] = 0;
    lastJobReport = Date.now();
  }
}
async function selectNotificationCandidates(
  jobs: Awaited<ReturnType<typeof notificationJobs>>,
  limit: number,
) {
  const now = new Date();
  const available = {
    status: "pending" as const,
    nextAttemptAt: { $lte: now },
    leaseUntil: { $lte: now },
  };
  const selectionBegan = performance.now();
  jobPerf.selects++;
  const candidates = await jobs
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
      { $limit: limit },
      { $project: { _id: 1 } },
    ])
    .toArray();
  jobTiming("selectionMs", selectionBegan);
  return candidates;
}

async function processNotificationCandidate(
  jobs: Awaited<ReturnType<typeof notificationJobs>>,
  candidateId: string,
  settings: ReturnType<typeof notificationRetrySettings>,
) {
  const now = new Date();
  const available = {
    status: "pending" as const,
    nextAttemptAt: { $lte: now },
    leaseUntil: { $lte: now },
  };
  const leaseToken = randomUUID();
  const claimBegan = performance.now();
  const job = await jobs.findOneAndUpdate(
    { _id: candidateId, ...available },
    { $set: { leaseToken, leaseUntil: new Date(Date.now() + settings.lease) } },
    { returnDocument: "after" },
  );
  jobTiming("claimMs", claimBegan);
  if (!job) {
    jobPerf.collisions++;
    return false;
  }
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
  const noticeBegan = performance.now();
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
  jobTiming("noticeMs", noticeBegan);
  const completeBegan = performance.now();
  await jobs.updateOne(
    { ...owned, leaseUntil: { $gt: new Date() } },
    {
      $set: { status: "sent", completedAt: new Date(), leaseUntil: new Date(0) },
      $inc: { attempts: 1 },
      $unset: { leaseToken: "" },
    },
  );
  jobTiming("completeMs", completeBegan);
  return true;
}

export async function processNotificationJob(
  settings: ReturnType<typeof notificationRetrySettings>,
) {
  const jobs = await notificationJobs();
  const [candidate] = await selectNotificationCandidates(jobs, 1);
  if (!candidate) return false;
  return processNotificationCandidate(jobs, candidate._id, settings);
}

// Each returned candidate is the earliest pending job for its (chatId, userId).
// Completing the batch before selecting again prevents a later job for the same
// pair from overtaking a leased predecessor, including a retrying predecessor.
export async function processNotificationJobsBatch(
  settings: ReturnType<typeof notificationRetrySettings>,
) {
  const jobs = await notificationJobs();
  const candidates = await selectNotificationCandidates(jobs, 8);
  const results = await Promise.allSettled(
    candidates.map(({ _id }) => processNotificationCandidate(jobs, _id, settings)),
  );
  let worked = 0;
  for (const result of results) {
    if (result.status === "rejected")
      console.error("Notification worker will retry", result.reason);
    else if (result.value) worked++;
  }
  return worked;
}

export async function runNotificationJobs(
  signal: AbortSignal,
  settings: ReturnType<typeof notificationRetrySettings>,
) {
  let loops = 0,
    workedCount = 0,
    loopMs = 0,
    reported = Date.now();
  while (!signal.aborted) {
    try {
      const began = performance.now(),
        worked = await processNotificationJobsBatch(settings);
      loops++;
      loopMs += performance.now() - began;
      workedCount += worked;
      if (process.env.TASK10_DIAGNOSTICS === "true" && Date.now() - reported >= 5000) {
        console.log(
          JSON.stringify({
            kind: "job-loop-metrics",
            at: new Date(),
            loops,
            worked: workedCount,
            loopMs,
          }),
        );
        loops = 0;
        workedCount = 0;
        loopMs = 0;
        reported = Date.now();
      }
      if (worked) continue;
    } catch (error) {
      console.error("Notification worker will retry", error);
    }
    await setTimeout(200);
  }
}
