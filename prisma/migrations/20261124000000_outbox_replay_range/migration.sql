-- Range pagination for analytics Replay, independent of publication status.
CREATE INDEX "OutboxEvent_type_createdAt_id_idx" ON "OutboxEvent"("type", "createdAt", "id");
