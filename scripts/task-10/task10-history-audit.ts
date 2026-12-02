/** Read-only operational audit. Set DATABASE_URL; no claim about deleted Message+Outbox. */
import { prisma } from "../../src/db/prisma.ts";
try {
  const result = await prisma.$transaction(
    async (tx) => {
      await tx.$executeRaw`SET TRANSACTION READ ONLY`;
      await tx.$executeRaw`SET LOCAL statement_timeout = '60s'`;
      const integrity = await tx.$queryRaw`
      WITH bounds AS (SELECT now() AT TIME ZONE 'UTC' AS anchor),
      history AS (
        SELECT m.id, count(o.id) AS sources,
          count(o.id) FILTER (WHERE o.payload->>'messageId' = m.id
            AND o.payload->>'chatId' = m."chatId"
            AND o.payload->>'senderId' = m."senderId"
            AND o."sourceCreatedAt" = m."createdAt"
            AND o.payload ? 'textLength' AND o.payload ? 'attachmentCount') AS valid
        FROM "Message" m CROSS JOIN bounds b
        LEFT JOIN "OutboxEvent" o ON o."aggregateId" = m.id AND o.type = 'message.sent'
        WHERE m."createdAt" >= b.anchor - interval '14 days' AND m."createdAt" < b.anchor
        GROUP BY m.id
      ) SELECT
        (SELECT anchor FROM bounds) AS "asOf",
        (SELECT min("createdAt") FROM "Message") AS "oldestMessage",
        (SELECT min("sourceCreatedAt") FROM "OutboxEvent" WHERE type='message.sent') AS "oldestSource",
        count(*)::text AS "messages14d",
        count(*) FILTER (WHERE sources=0)::text AS "missingSource",
        count(*) FILTER (WHERE sources>1)::text AS "duplicateSource",
        count(*) FILTER (WHERE valid<>1)::text AS "invalidEnvelopeOrMissingMetadata",
        (SELECT count(*)::text FROM "OutboxEvent" WHERE type='message.sent' AND "sourceCreatedAt" IS NULL) AS "unselectableSource",
        pg_total_relation_size('"OutboxEvent"')::text AS "outboxBytesWithIndexes",
        pg_database_size(current_database())::text AS "databaseBytes"
      FROM history`;
      const days = await tx.$queryRaw`
      SELECT date_trunc('day', "createdAt") AS day, count(*)::text AS messages
      FROM "Message" WHERE "createdAt" >= (now() AT TIME ZONE 'UTC') - interval '14 days'
      GROUP BY 1 ORDER BY 1`;
      const sizing = await tx.$queryRaw`
      SELECT count(*)::text AS "sampleRows", avg(pg_column_size(payload))::text AS "meanPayloadBytes"
      FROM (SELECT payload FROM "OutboxEvent" WHERE type='message.sent'
            ORDER BY "sourceCreatedAt" DESC, id DESC LIMIT 10000) sample`;
      return { integrity, days, sizing };
    },
    { isolationLevel: "RepeatableRead", timeout: 65_000 },
  );
  console.log(
    JSON.stringify(
      {
        result,
        limitation:
          "Checks retained Messages against retained Outbox only. Does not detect joint deletion, historical payload edits, pre-Outbox traffic or prove 14 days of real traffic/backups/disk capacity.",
      },
      null,
      2,
    ),
  );
} finally {
  await prisma.$disconnect();
}
