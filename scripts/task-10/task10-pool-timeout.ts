import assert from "node:assert/strict";
import pg from "pg";
import { randomUUID } from "node:crypto";
import { setTimeout } from "node:timers/promises";
import { PrismaPg } from "@prisma/adapter-pg";
import { PrismaClient } from "../../generated/prisma/client.ts";
import { safePgAdapter } from "../../src/db/safe-pg-adapter.ts";
assert.match(process.env.DATABASE_URL ?? "", /task10_replay_boundary/);
async function check(safe: boolean) {
  const pool = new pg.Pool({
    connectionString: process.env.DATABASE_URL,
    max: 1,
    connectionTimeoutMillis: 5000,
  });
  const observer = new pg.Client({ connectionString: process.env.DATABASE_URL });
  await observer.connect();
  const table = "task10_pool_" + randomUUID().replaceAll("-", "");
  await observer.query(`CREATE TABLE "${table}"(id integer primary key)`);
  const client = new PrismaClient({
    adapter: safe ? safePgAdapter(pool) : new PrismaPg(pool, { disposeExternalPool: true }),
  });
  let callbackCalled = false;
  try {
    await client.$queryRawUnsafe("SELECT 1");
    const held = await pool.connect();
    const pid = Number((await held.query("SELECT pg_backend_pid() AS pid")).rows[0].pid);
    await assert.rejects(
      client.$transaction(
        async (tx) => {
          callbackCalled = true;
          await tx.$queryRawUnsafe("SELECT 1");
        },
        { maxWait: 50, timeout: 1000 },
      ),
      { code: "P2028" },
    );
    held.release();
    for (let n = 0; pool.idleCount !== 1 && n < 100; n++) await setTimeout(20);
    await setTimeout(100);
    const state = (await observer.query("SELECT state FROM pg_stat_activity WHERE pid=$1", [pid]))
      .rows[0].state;
    await client.$executeRawUnsafe(`INSERT INTO "${table}" VALUES(1)`);
    const visible = Number((await observer.query(`SELECT count(*) FROM "${table}"`)).rows[0].count);
    assert.equal(callbackCalled, false);
    assert.equal(state, safe ? "idle" : "idle in transaction");
    assert.equal(visible, safe ? 1 : 0);
    const cleanup = await pool.connect();
    await cleanup.query("ROLLBACK");
    cleanup.release();
    // Normal explicit rollback must still undo, not commit or release a live transaction.
    await assert.rejects(
      client.$transaction(async (tx) => {
        await tx.$executeRawUnsafe(`INSERT INTO "${table}" VALUES(2)`);
        throw new Error("rollback test");
      }),
      /rollback test/,
    );
    const rows = Number(
      (await observer.query(`SELECT count(*) FROM "${table}" WHERE id=2`)).rows[0].count,
    );
    assert.equal(rows, 0);
    console.log(
      JSON.stringify({
        safe,
        callbackCalled,
        stateAfterDiscardedStart: state,
        autocommitInsertVisible: visible,
        explicitRollbackVisible: rows,
        poolMax: 1,
        maxWait: 50,
        connectionTimeoutMillis: 5000,
      }),
    );
  } finally {
    await client.$disconnect();
    await observer.query(`DROP TABLE "${table}"`);
    await observer.end();
  }
}
await check(false);
await check(true);
console.log(
  "PASS reproduced dirty pooled transaction with original7.8 adapter; missing SQL rollback fixed; no pool/timeouts increase.",
);
