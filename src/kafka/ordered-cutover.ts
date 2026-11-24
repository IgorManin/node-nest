import { readFile, writeFile } from "node:fs/promises";
import { createKafka, messageSentTopic } from "./client.ts";

async function storedWatermark(path: string | undefined) {
  if (!path) return undefined;
  try {
    return await readFile(path, "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    return undefined;
  }
}

export async function verifyOrderedCutover() {
  const configured = process.env.KAFKA_LEGACY_END_OFFSETS || undefined;
  const path = process.env.KAFKA_WATERMARK_FILE;

  const admin = createKafka().admin();
  try {
    await admin.connect();
    if (!(await admin.listTopics()).includes(messageSentTopic)) {
      await admin.createTopics({
        topics: [{ topic: messageSentTopic, numPartitions: 3, replicationFactor: 1 }],
      });
    }
    const partitions = await admin.fetchTopicOffsets(messageSentTopic);
    const stored = await storedWatermark(path);
    const empty = partitions.length > 0 && partitions.every(({ offset }) => offset === "0");
    const raw =
      configured ??
      stored ??
      (empty && path
        ? JSON.stringify(Object.fromEntries(partitions.map(({ partition }) => [partition, "0"])))
        : undefined);
    if (!raw) throw new Error("Set KAFKA_LEGACY_END_OFFSETS for existing Kafka history");
    const watermark: unknown = JSON.parse(raw);
    if (
      !watermark ||
      typeof watermark !== "object" ||
      Array.isArray(watermark) ||
      Object.keys(watermark).length !== partitions.length
    ) {
      throw new Error("Cutover watermark must cover every Kafka partition");
    }
    const byPartition = watermark as Record<string, unknown>;
    const groupId = `${process.env.KAFKA_CONSUMER_GROUP_PREFIX ?? "messenger"}-notifications`;
    const saved = stored ? (JSON.parse(stored) as Record<string, unknown>) : undefined;
    const committed = Object.values(byPartition).some((value) => value !== "0")
      ? (await admin.fetchOffsets({ groupId, topics: [messageSentTopic] }))[0]
      : undefined;
    for (const { partition, offset } of partitions) {
      const end = byPartition[partition];
      if (typeof end !== "string" || !/^\d+$/.test(end) || BigInt(end) > BigInt(offset)) {
        throw new Error(`Invalid cutover offset for partition ${partition}`);
      }
      if (saved && saved[partition] !== end)
        throw new Error("Configured and stored cutover watermarks differ");
      const next = committed?.partitions.find((entry) => entry.partition === partition)?.offset;
      if (BigInt(end) > 0n && BigInt(next ?? "-1") < BigInt(end)) {
        throw new Error(
          `Notification group has not drained legacy partition ${partition} to ${end}`,
        );
      }
    }
    if (path && !stored) {
      try {
        await writeFile(path, raw, { flag: "wx", mode: 0o600 });
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "EEXIST") throw error;
        const winner = JSON.parse(await readFile(path, "utf8")) as Record<string, unknown>;
        if (partitions.some(({ partition }) => winner[partition] !== byPartition[partition])) {
          throw new Error("Concurrent Publisher chose a different cutover watermark", {
            cause: error,
          });
        }
      }
    }
  } finally {
    await admin.disconnect();
  }
}
