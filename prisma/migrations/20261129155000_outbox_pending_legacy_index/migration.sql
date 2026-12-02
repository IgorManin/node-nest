-- Ordered publication checks this global legacy barrier on every batch.
-- Keep the lookup bounded by pending legacy rows rather than the retained archive.
-- No transaction wrapper: PostgreSQL builds this index without blocking writes.
CREATE INDEX CONCURRENTLY "OutboxEvent_pending_legacy_type_idx"
ON "OutboxEvent" ("type")
WHERE status = 'PENDING' AND "chatSequence" IS NULL;
