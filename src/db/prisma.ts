import "dotenv/config";
import pg from "pg";
import { safePgAdapter } from "./safe-pg-adapter.ts";
import { PrismaClient } from "../../generated/prisma/client.ts";

// Explicitly preserve pg's previous default max=10; expose counters, not a larger pool.
export const databasePool = new pg.Pool({
  connectionString: process.env.DATABASE_URL,
  connectionTimeoutMillis: 5_000,
  max: 10,
  application_name: process.env.TASK10_DB_ROLE ?? "messenger",
});
export const prisma = new PrismaClient({
  adapter: safePgAdapter(databasePool),
});

/** Called only by the HTTP entry point, before any database connection is opened. */
export function configureApiDatabasePool() {
  if (databasePool.totalCount !== 0 || databasePool.waitingCount !== 0)
    throw new Error("API database pool must be configured before first use");
  Object.assign(databasePool.options, {
    max: 10,
    connectionTimeoutMillis: 2_000,
    statement_timeout: 5_000,
  });
}
