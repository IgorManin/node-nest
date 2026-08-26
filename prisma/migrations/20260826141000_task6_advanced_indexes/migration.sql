CREATE INDEX "Message_unread_by_chat_idx"
ON "Message" ("chatId", "createdAt" DESC)
WHERE "isRead" = false;

CREATE INDEX "Message_chat_created_covering_idx"
ON "Message" ("chatId", "createdAt" DESC, "id" DESC)
INCLUDE ("senderId");

CREATE INDEX "User_username_lower_idx"
ON "User" (lower("username"));
