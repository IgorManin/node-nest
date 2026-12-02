/** Fault fixture: use the real API and adapter, delay only its post-commit SELECT. */
import assert from "node:assert/strict";
import { prisma, databasePool } from "../../src/db/prisma.ts";

assert.match(process.env.DATABASE_URL ?? "", /\/task10_function_transfer(?:\?|$)/);
const faultChat = process.env.TASK10_POST_COMMIT_FAIL_CHAT;
assert.ok(faultChat);
const findMany = prisma.chatMember.findMany.bind(prisma.chatMember);
prisma.chatMember.findMany = ((args) => {
  if (args?.where?.chatId === faultChat)
    return prisma.$queryRaw<{ userId: string }[]>`
      SELECT cm."userId"
      FROM
        "ChatMember" AS cm
        CROSS JOIN (SELECT pg_sleep(10)) AS delayed
      WHERE cm."chatId" = ${faultChat};
    `;
  return findMany(args);
}) as typeof prisma.chatMember.findMany;

await import("../../src/http/server.ts");
console.log(
  JSON.stringify({
    kind: "api-db-configuration",
    max: databasePool.options.max,
    connectionTimeoutMillis: databasePool.options.connectionTimeoutMillis,
    statement_timeout: databasePool.options.statement_timeout,
    show: await prisma.$queryRaw`SHOW statement_timeout;`,
  }),
);
