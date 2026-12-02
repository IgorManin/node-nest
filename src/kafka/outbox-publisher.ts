import { performance } from "node:perf_hooks";
import type { Producer } from "kafkajs";
import { Prisma, type OutboxEvent, type PrismaClient } from "../../generated/prisma/client.ts";
import { messageSentTopic } from "./client.ts";

const batchSize = 25;

export async function publishOutboxBatch(
  db: PrismaClient,
  producer: Pick<Producer, "send">,
  ordered = false,
  topic = messageSentTopic,
) {
  const began = performance.now();
  const metrics = { selectMs: 0, kafkaAckMs: 0, markMs: 0, count: 0 };
  let phase = "postgres.begin",
    failure: string | undefined;
  try {
    return await db.$transaction(
      async (tx) => {
        // Server-side limits also release locks if the client stalls while waiting for Kafka.
        await tx.$executeRaw`SET LOCAL idle_in_transaction_session_timeout = '15s'`;
        await tx.$executeRaw`SET LOCAL statement_timeout = '5s'`;

        // Reduce ordered candidates before correlated predecessor checks. Keep the
        // locked head as the candidate: SKIP LOCKED must never select its successor.
        // The schema check requires chatId and chatSequence to be NULL together.
        const headScan = ordered
          ? Prisma.sql`WITH RECURSIVE heads AS (
            (SELECT id, "chatId" FROM "OutboxEvent"
             WHERE status = 'PENDING' AND "chatId" IS NOT NULL AND "chatSequence" IS NOT NULL
             ORDER BY "chatId", "chatSequence" LIMIT 1)
            UNION ALL
            SELECT next.* FROM heads previous CROSS JOIN LATERAL (
              SELECT id, "chatId" FROM "OutboxEvent"
              WHERE status = 'PENDING' AND "chatId" > previous."chatId" AND "chatSequence" IS NOT NULL
              ORDER BY "chatId", "chatSequence" LIMIT 1
            ) next
          )`
          : Prisma.empty;
        const heads = ordered ? Prisma.sql`JOIN heads ON heads.id = e.id` : Prisma.empty;
        phase = "postgres.select";
        const selectBegan = performance.now();
        const events = await tx.$queryRaw<OutboxEvent[]>`
        ${headScan}
        SELECT e.*
        FROM "OutboxEvent" e
        ${heads}
        WHERE e.status = 'PENDING' AND e.type = ${messageSentTopic}
          AND (
            (e."chatSequence" IS NULL AND NOT ${ordered}) OR (
              e."chatSequence" IS NOT NULL AND
              ${ordered}
              AND NOT EXISTS (
                SELECT 1 FROM "OutboxEvent" legacy
                WHERE legacy.status = 'PENDING' AND legacy.type = e.type
                  AND legacy."chatSequence" IS NULL
              )
            )
          )
        ORDER BY e."createdAt", e.id
        LIMIT ${batchSize}
        FOR UPDATE OF e SKIP LOCKED
      `;
        metrics.selectMs = performance.now() - selectBegan;
        metrics.count = events.length;
        if (events.length === 0) return 0;

        phase = "kafka.ack";
        const kafkaBegan = performance.now();
        await producer.send({
          topic,
          acks: -1,
          timeout: 4_000,
          messages: events.map(({ id, type, aggregateId, chatId, payload, createdAt }) => ({
            key: chatId ?? aggregateId,
            value: JSON.stringify({ id, type, aggregateId, payload, createdAt }),
          })),
        });

        metrics.kafkaAckMs = performance.now() - kafkaBegan;
        phase = "postgres.mark";
        const markBegan = performance.now();
        const result = await tx.outboxEvent.updateMany({
          where: { id: { in: events.map(({ id }) => id) } },
          data: { status: "PUBLISHED", publishedAt: new Date() },
        });
        metrics.markMs = performance.now() - markBegan;
        phase = "postgres.commit-result";
        return result.count;
      },
      { maxWait: 5_000, timeout: 12_000 },
    );
  } catch (error) {
    failure = error instanceof Error ? error.message : String(error);
    throw error;
  } finally {
    if (process.env.TASK10_DIAGNOSTICS === "true")
      console.log(
        JSON.stringify({
          kind: "publisher-trace",
          at: new Date(),
          ...metrics,
          phase,
          error: failure,
          totalMs: performance.now() - began,
        }),
      );
  }
}
