-- The recursive next-chat lookup must skip the retained PUBLISHED archive.
CREATE INDEX CONCURRENTLY "OutboxEvent_pending_chat_sequence_idx"
ON "OutboxEvent" ("chatId", "chatSequence")
WHERE status = 'PENDING' AND "chatSequence" IS NOT NULL;
