-- CreateIndex
CREATE INDEX "Message_chatId_idx" ON "Message"("chatId");

-- CreateIndex
CREATE INDEX "Message_createdAt_idx" ON "Message"("createdAt");

-- CreateIndex (full-text search)
-- Prisma schema/migrate не умеет описывать функциональные GIN-индексы по
-- to_tsvector(...), поэтому он добавлен вручную в эту же миграцию.
CREATE INDEX message_text_gin_idx ON "Message" USING GIN (to_tsvector('russian', text));
