import "dotenv/config";
import Redis from "ioredis";
import { MongoClient } from "mongodb";
import { prisma } from "../../src/db/prisma.ts";
import { createKafka, messageSentTopic } from "../../src/kafka/client.ts";

async function postgres(role: "publisher" | "analytics" | "notifications" | "all") {
  if (!process.env.DATABASE_URL) throw new Error("DATABASE_URL is missing");
  try {
    await prisma.$transaction(
      async (tx) => {
        await tx.$executeRaw`SET LOCAL statement_timeout = '4s'`;
        if (role === "publisher" || role === "all") {
          await tx.outboxEvent.findFirst({ select: { id: true } });
        }
        if (role !== "publisher") await tx.message.findFirst({ select: { id: true } });
        if (role === "notifications" || role === "all") {
          await tx.chatMember.findFirst({ select: { userId: true } });
        }
      },
      { maxWait: 5_000, timeout: 5_000 },
    );
  } finally {
    await prisma.$disconnect();
  }
}

async function kafka(topic: string) {
  const admin = createKafka().admin();
  try {
    await admin.connect();
    const metadata = await admin.fetchTopicMetadata({ topics: [topic] });
    const partitions = metadata.topics.find((item) => item.name === topic)?.partitions;
    if (!partitions?.length || partitions.some(({ leader }) => leader < 0)) {
      throw new Error("Kafka topic has a partition without a leader");
    }
  } finally {
    await admin.disconnect();
  }
}

async function mongo() {
  const client = new MongoClient(process.env.MONGODB_URL ?? "mongodb://localhost:27017", {
    serverSelectionTimeoutMS: 4_000,
    timeoutMS: 5_000,
  });
  try {
    await client.db(process.env.MONGODB_DB ?? "messenger").command({ ping: 1 });
  } finally {
    await client.close();
  }
}

async function redis() {
  const client = new Redis(process.env.REDIS_URL ?? "redis://localhost:6379", {
    lazyConnect: true,
    connectTimeout: 4_000,
    commandTimeout: 4_000,
    retryStrategy: () => null,
  });
  try {
    await client.connect();
    if ((await client.ping()) !== "PONG") throw new Error("Unexpected Redis PING response");
  } finally {
    client.disconnect();
  }
}

const [mode, target] = process.argv.slice(2);
if (mode === "live" && /^[1-9]\d*$/.test(target ?? "") && Number(target) <= 2_147_483_647) {
  try {
    process.kill(Number(target), 0);
    console.log(`PID ${target}: alive`);
  } catch {
    console.error(`PID ${target}: liveness could not be confirmed`);
    process.exitCode = 1;
  }
} else if (mode === "ready") {
  const consumerTopic = process.env.KAFKA_CONSUMER_TOPIC ?? messageSentTopic;
  const publisherChecks = {
    postgres: () => postgres("publisher"),
    kafka: () => kafka(messageSentTopic),
  };
  const analyticsChecks = {
    kafka: () => kafka(consumerTopic),
    mongo,
    postgres: () => postgres("analytics"),
  };
  const notificationChecks = {
    ...analyticsChecks,
    redis,
    postgres: () => postgres("notifications"),
  };
  const checksByRole = {
    publisher: publisherChecks,
    analytics: analyticsChecks,
    notifications: notificationChecks,
    all: {
      ...notificationChecks,
      postgres: () => postgres("all"),
      kafka: async () => {
        await kafka(messageSentTopic);
        if (consumerTopic !== messageSentTopic) await kafka(consumerTopic);
      },
    },
  };
  const role = target ?? "all";
  if (Object.hasOwn(checksByRole, role)) {
    const checks = Object.entries(checksByRole[role as keyof typeof checksByRole]);
    const results = await Promise.allSettled(checks.map(([, check]) => check()));
    for (const [index, result] of results.entries()) {
      const [name] = checks[index];
      if (result.status === "fulfilled") console.log(`${role} / ${name}: ready`);
      else {
        console.error(`${role} / ${name}: unavailable (${result.reason?.name ?? "error"})`);
        process.exitCode = 1;
      }
    }
  } else {
    console.error("Expected readiness role: publisher, analytics, notifications or all");
    process.exitCode = 2;
  }
} else {
  console.error("Usage: npm run task10:health -- live <pid> | ready [role]");
  process.exitCode = 2;
}
