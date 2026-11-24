ALTER TABLE "Chat" ADD COLUMN "messageSequence" BIGINT NOT NULL DEFAULT 0;

ALTER TABLE "OutboxEvent"
ADD COLUMN "chatId" TEXT,
ADD COLUMN "chatSequence" BIGINT,
ADD CONSTRAINT "OutboxEvent_chat_order_pair_check" CHECK (
  ("chatId" IS NULL AND "chatSequence" IS NULL) OR
  ("chatId" IS NOT NULL AND "chatSequence" IS NOT NULL AND "chatSequence" > 0)
);

CREATE UNIQUE INDEX "OutboxEvent_chatId_chatSequence_key" ON "OutboxEvent"("chatId", "chatSequence");
CREATE INDEX "OutboxEvent_chatId_status_chatSequence_idx" ON "OutboxEvent"("chatId", "status", "chatSequence");
