import { prisma } from "../db/prisma.ts";
import { createKafka, messageSentTopic } from "../kafka/client.ts";
import { closeMongo, connectMongo } from "../mongo/client.ts";

function unavailable(error: unknown) {
  process.exitCode = 1;
  return {
    status: "unavailable",
    error: error instanceof Error ? error.name : "UnknownError",
    ...(typeof error === "object" && error !== null && "code" in error ? { code: error.code } : {}),
  };
}

async function probe<T>(read: () => Promise<T>) {
  try {
    return { status: "ok", ...(await read()) };
  } catch (error) {
    return unavailable(error);
  }
}

async function readKafka() {
  const topic = process.env.KAFKA_CONSUMER_TOPIC ?? messageSentTopic;
  const prefix = process.env.KAFKA_CONSUMER_GROUP_PREFIX ?? "messenger";
  const admin = createKafka().admin();
  try {
    await admin.connect();
    const ends = await admin.fetchTopicOffsets(topic);
    const groups = await Promise.all(
      ["analytics", "notifications"].map(async (role) => {
        const groupId = `${prefix}-${role}`;
        const [membership, offsets] = await Promise.all([
          probe(async () => {
            const { groups } = await admin.describeGroups([groupId]);
            const group = groups.find((entry) => entry.groupId === groupId);
            if (!group || ("errorCode" in group && group.errorCode !== 0))
              throw new Error("Group description unavailable");
            return { state: group.state, activeMembers: group.members.length };
          }),
          probe(async () => {
            const result = await admin.fetchOffsets({
              groupId,
              topics: [topic],
              resolveOffsets: false,
            });
            const commits = new Map(
              result
                .find((entry) => entry.topic === topic)
                ?.partitions.map((p) => [p.partition, p.offset]),
            );
            let total = 0n;
            const partitions = ends.map(({ partition, low, high }) => {
              const offset = commits.get(partition);
              const committed = offset === undefined || offset === "-1" ? null : offset;
              const valid =
                committed !== null &&
                BigInt(committed) >= BigInt(low) &&
                BigInt(committed) <= BigInt(high);
              const lag = valid ? BigInt(high) - BigInt(committed) : null;
              total += lag ?? 0n;
              return { partition, low, high, committed, lag: lag?.toString() ?? null };
            });
            return {
              partitions,
              totalLag: partitions.every(({ lag }) => lag !== null) ? total.toString() : null,
            };
          }),
        ]);
        return { groupId, membership, offsets };
      }),
    );
    return { topic, groups };
  } finally {
    await admin.disconnect();
  }
}

async function readOutbox() {
  try {
    const { _count, _min } = await prisma.outboxEvent.aggregate({
      where: { status: "PENDING" },
      _count: { _all: true },
      _min: { createdAt: true },
    });
    const oldestPendingAt = _min.createdAt;
    return {
      pending: _count._all,
      oldestPendingAt,
      oldestPendingAgeMs: oldestPendingAt
        ? Math.max(0, Date.now() - oldestPendingAt.getTime())
        : null,
    };
  } finally {
    await prisma.$disconnect();
  }
}

async function readMongo() {
  const db = await connectMongo();
  const jobs = db.collection("notification_jobs");
  const [pending, retry, failed, deadLetters] = await Promise.all([
    jobs.countDocuments({ status: "pending" }, { maxTimeMS: 5_000 }),
    jobs.countDocuments({ status: "pending", attempts: { $gt: 0 } }, { maxTimeMS: 5_000 }),
    jobs.countDocuments({ status: "failed" }, { maxTimeMS: 5_000 }),
    db.collection("consumer_dead_letters").countDocuments({}, { maxTimeMS: 5_000 }),
  ]);
  return { notificationJobs: { pending, retry, failed }, deadLetters };
}

async function readQuarantine(args: string[]) {
  const [groupId, partition, offset] = args;
  if (
    args.length !== 3 ||
    !groupId ||
    !/^\d+$/.test(partition) ||
    !Number.isSafeInteger(Number(partition)) ||
    !/^(0|[1-9]\d*)$/.test(offset)
  ) {
    throw new Error("Usage: task10 -- quarantine <groupId> <partition> <offset>");
  }
  const topic = process.env.KAFKA_CONSUMER_TOPIC ?? messageSentTopic;
  const db = await connectMongo();
  const entry = await db
    .collection<{ _id: string }>("consumer_dead_letters")
    .findOne(
      { _id: JSON.stringify([groupId, topic, Number(partition), offset]) },
      { maxTimeMS: 5_000 },
    );
  return { entry };
}

const args = process.argv.slice(2);
const deadline = setTimeout(() => {
  console.error("Task 10 diagnostics timed out after 45 seconds");
  process.exit(1);
}, 45_000);

try {
  if (args[0] === "quarantine") {
    console.log(JSON.stringify(await probe(() => readQuarantine(args.slice(1))), null, 2));
  } else if (args.length === 0) {
    const [kafka, postgres, mongo] = await Promise.all([
      probe(readKafka),
      probe(readOutbox),
      probe(readMongo),
    ]);
    console.log(JSON.stringify({ kafka, postgres, mongo }, null, 2));
  } else {
    console.error("Usage: task10 [quarantine <groupId> <partition> <offset>]");
    process.exitCode = 1;
  }
} finally {
  await closeMongo();
  clearTimeout(deadline);
}
