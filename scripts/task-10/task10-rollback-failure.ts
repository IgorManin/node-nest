import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import pg from "pg";
import { PrismaPg } from "@prisma/adapter-pg";
import { safePgAdapter } from "../../src/db/safe-pg-adapter.ts";

assert.match(process.env.DATABASE_URL ?? "", /task10_replay_boundary/);
const sql = (text: string) => ({ sql: text, args: [], argTypes: [] });
async function check(safe: boolean) {
  const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, max: 2 });
  const observer = new pg.Client({ connectionString: process.env.DATABASE_URL });
  await observer.connect();
  const table = "task10_rollback_" + randomUUID().replaceAll("-", "");
  await observer.query(`CREATE TABLE "${table}"(id int primary key)`);
  const clients: pg.PoolClient[] = [];
  const faults = new WeakSet<pg.PoolClient>();
  const attempts: string[] = [];
  let destroyed = 0;
  pool.on("remove", () => destroyed++);
  pool.on("connect", (client) => {
    clients.push(client);
    client.query = new Proxy(client.query, {
      apply(target, receiver, args) {
        const text = typeof args[0] === "string" ? args[0] : args[0].text;
        if (/^(COMMIT|ROLLBACK)$/.test(text)) attempts.push(text);
        if (text === "ROLLBACK" && faults.has(client)) {
          faults.delete(client);
          // Connection remains alive/in-transaction: unlike terminating the
          // backend, pg cannot detect and discard this connection on its own.
          return Promise.reject(new Error("Injected rollback transport failure before send"));
        }
        return Reflect.apply(target, receiver, args);
      },
    });
  });
  const adapter = await (safe ? safePgAdapter(pool) : new PrismaPg(pool)).connect();
  const pid = async (tx: Awaited<ReturnType<typeof adapter.startTransaction>>) =>
    Number((await tx.queryRaw(sql("SELECT pg_backend_pid()"))).rows[0][0]);
  try {
    const tx = await adapter.startTransaction();
    const before = await pid(tx);
    await tx.executeRaw(sql(`INSERT INTO "${table}" VALUES(1)`));
    faults.add(clients[0]);
    const firstRemoved = safe ? once(pool, "remove") : undefined;
    if (safe) await assert.rejects(tx.rollback());
    else {
      // Exact previous-wrapper failure branch: SQL fails, finally releases.
      await assert.rejects(async () => {
        try {
          await tx.executeRaw(sql("ROLLBACK"));
        } finally {
          await tx.rollback();
        }
      });
    }
    assert.deepEqual(attempts, ["ROLLBACK"]);
    assert.equal(pool.idleCount, safe ? 0 : 1);
    assert.equal(pool.totalCount, safe ? 0 : 1);
    if (firstRemoved) await firstRemoved;
    const next = await pool.connect();
    const after = Number((await next.query("SELECT pg_backend_pid() AS pid")).rows[0].pid);
    assert.equal(before === after, !safe);
    await next.query(`INSERT INTO "${table}" VALUES(2)`);
    const visible = Number((await observer.query(`SELECT count(*) FROM "${table}"`)).rows[0].count);
    assert.equal(visible, safe ? 1 : 0);
    if (!safe) await next.query("ROLLBACK");
    next.release();
    if (safe) {
      assert.equal(destroyed, 1);
      // Engine terminal SQL succeeds: cleanup must not add another ROLLBACK.
      attempts.length = 0;
      const committed = await adapter.startTransaction();
      await committed.executeRaw(sql(`INSERT INTO "${table}" VALUES(3)`));
      await committed.executeRaw(sql("COMMIT"));
      await committed.commit();
      const rolled = await adapter.startTransaction();
      await rolled.executeRaw(sql(`INSERT INTO "${table}" VALUES(4)`));
      await rolled.executeRaw(sql("ROLLBACK"));
      await rolled.rollback();
      assert.deepEqual(attempts, ["COMMIT", "ROLLBACK"]);
      assert.equal(destroyed, 1);
      // Parallel checkouts: only the failed transaction's connection is removed.
      const [a, b] = await Promise.all([adapter.startTransaction(), adapter.startTransaction()]);
      const [pidA, pidB] = await Promise.all([pid(a), pid(b)]);
      assert.notEqual(pidA, pidB);
      for (const client of clients.slice(1)) {
        const value = Number((await client.query("SELECT pg_backend_pid() AS pid")).rows[0].pid);
        if (value === pidA) faults.add(client);
      }
      await a.executeRaw(sql(`INSERT INTO "${table}" VALUES(5)`));
      await b.executeRaw(sql(`INSERT INTO "${table}" VALUES(6)`));
      const secondRemoved = once(pool, "remove");
      await assert.rejects(a.rollback());
      await secondRemoved;
      await b.executeRaw(sql("COMMIT"));
      await b.commit();
      assert.equal(destroyed, 2);
      assert.equal(pool.idleCount, 1);
      const surviving = await pool.connect();
      assert.equal(
        Number((await surviving.query("SELECT pg_backend_pid() AS pid")).rows[0].pid),
        pidB,
      );
      surviving.release();
      const rows = (await observer.query(`SELECT id FROM "${table}" ORDER BY id`)).rows.map(
        (r) => r.id,
      );
      assert.deepEqual(rows, [2, 3, 6]);
    }
    console.log(
      JSON.stringify({
        safe,
        beforePid: before,
        nextPid: after,
        visibleAfterAutocommit: visible,
        destroyed,
        terminalSql: attempts,
        passed: true,
      }),
    );
  } finally {
    await adapter.dispose();
    if (!safe) await pool.end();
    await observer.query(`DROP TABLE "${table}"`);
    await observer.end();
  }
}
await check(false);
await check(true);
console.log(
  "PASS failed SQL rollback destroys exact checkout; next request gets new PID; normal COMMIT/ROLLBACK and concurrent healthy transaction preserved.",
);
