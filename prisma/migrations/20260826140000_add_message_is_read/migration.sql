-- Add the deliberately simplified, message-wide read flag used by task 6.
ALTER TABLE "Message" ADD COLUMN "isRead" BOOLEAN NOT NULL DEFAULT false;
