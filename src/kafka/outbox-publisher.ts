import type { Producer } from "kafkajs";
import type { OutboxEvent, PrismaClient } from "../../generated/prisma/client.ts";
import { messageSentTopic } from "./client.ts";

const batchSize = 25;

export function publishOutboxBatch(
  db: PrismaClient,
  producer: Pick<Producer, "send">,
  ordered = false,
  topic = messageSentTopic,
) {
  return db.$transaction(
    async (tx) => {
      // Server-side limits also release locks if the client stalls while waiting for Kafka.
      await tx.$executeRaw`SET LOCAL idle_in_transaction_session_timeout = '15s'`;
      await tx.$executeRaw`SET LOCAL statement_timeout = '5s'`;

      const events = await tx.$queryRaw<OutboxEvent[]>`
        SELECT e.*
        FROM "OutboxEvent" e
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
              AND NOT EXISTS (
                SELECT 1 FROM "OutboxEvent" earlier
                WHERE earlier."chatId" = e."chatId" AND earlier.status = 'PENDING'
                  AND earlier."chatSequence" < e."chatSequence"
              )
            )
          )
        ORDER BY e."createdAt", e.id
        LIMIT ${batchSize}
        FOR UPDATE SKIP LOCKED
      `;
      if (events.length === 0) return 0;

      await producer.send({
        topic,
        acks: -1,
        timeout: 4_000,
        messages: events.map(({ id, type, aggregateId, chatId, payload, createdAt }) => ({
          key: chatId ?? aggregateId,
          value: JSON.stringify({ id, type, aggregateId, payload, createdAt }),
        })),
      });

      const result = await tx.outboxEvent.updateMany({
        where: { id: { in: events.map(({ id }) => id) } },
        data: { status: "PUBLISHED", publishedAt: new Date() },
      });
      return result.count;
    },
    { maxWait: 5_000, timeout: 12_000 },
  );
}
