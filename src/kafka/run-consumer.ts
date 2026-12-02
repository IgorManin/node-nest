import { onShutdown } from "../shutdown.ts";
import { prisma } from "../db/prisma.ts";
import { closeMongo } from "../mongo/client.ts";
import { consumeAnalytics } from "./analytics-consumer.ts";
import { consumeMessageSent } from "./consume-message-sent.ts";

const role = process.argv[2];
if (role !== "analytics" && role !== "notifications") {
  throw new Error("Expected consumer role analytics or notifications");
}

const shutdown = new AbortController();
const stop = () => shutdown.abort();
onShutdown(stop);

const groupPrefix = process.env.KAFKA_CONSUMER_GROUP_PREFIX ?? "messenger";
const notification = role === "notifications" ? await import("./notification-consumer.ts") : null;

const jobs = notification ? await import("../mongo/notification-jobs.ts") : null;
const worker = jobs?.runNotificationJobs(shutdown.signal, jobs.notificationRetrySettings());

try {
  await consumeMessageSent(
    `${groupPrefix}-${role}`,
    notification?.consumeNotifications ?? consumeAnalytics,
    shutdown.signal,
    notification?.takeNotificationTimings,
    notification?.prepareNotificationBatch,
  );
} finally {
  stop();
  await worker;
  if (notification) {
    const { redis, redisPublisher, redisSubscriber } = await import("../redis/client.ts");
    redis.disconnect();
    redisPublisher.disconnect();
    redisSubscriber.disconnect();
  }
  await Promise.all([closeMongo(), prisma.$disconnect()]);
}
