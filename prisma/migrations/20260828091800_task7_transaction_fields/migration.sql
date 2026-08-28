-- AlterTable
ALTER TABLE "Chat" ADD COLUMN     "lastMessageAt" TIMESTAMP(3);

-- AlterTable
ALTER TABLE "ChatMember" ADD COLUMN     "unreadCount" INTEGER NOT NULL DEFAULT 0;
