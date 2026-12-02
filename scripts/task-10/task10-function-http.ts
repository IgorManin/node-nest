import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { setTimeout } from "node:timers/promises";
import pg from "pg";
import { prisma, databasePool } from "../../src/db/prisma.ts";

assert.match(process.env.DATABASE_URL ?? "", /\/task10_function_transfer(?:\?|$)/);
const observer = new pg.Client({ connectionString: process.env.DATABASE_URL });
const sender = randomUUID(),
  recipient = randomUUID();
const cancelChat = randomUUID(),
  postCommitChat = randomUUID();
let child: ReturnType<typeof spawn> | undefined;
let closed: ReturnType<typeof once> | undefined;
let output = "";
const records: Record<string, unknown>[] = [];

async function waitFor<T>(read: () => T | undefined): Promise<T> {
  for (let n = 0; n < 200; n++) {
    const value = read();
    if (value !== undefined) return value;
    await setTimeout(50);
  }
  throw new Error(`API observation deadline: ${output}`);
}

async function state(chat: string) {
  return (
    await observer.query(
      `SELECT
    (SELECT count(*)::int FROM "Message" WHERE "chatId"=$1) messages,
    (SELECT count(*)::int FROM "OutboxEvent" WHERE "chatId"=$1) outbox,
    (SELECT "messageSequence"::text FROM "Chat" WHERE id=$1) sequence,
    (SELECT "unreadCount" FROM "ChatMember" WHERE "chatId"=$1 AND "userId"=$2) unread`,
      [chat, recipient],
    )
  ).rows[0];
}

try {
  await observer.connect();
  // This process is not the API: its pool and SQL settings must retain their defaults.
  assert.equal(databasePool.options.max, 10);
  assert.equal(databasePool.options.connectionTimeoutMillis, 5_000);
  assert.equal(databasePool.options.statement_timeout, undefined);
  assert.deepEqual(await prisma.$queryRaw`SHOW statement_timeout;`, [{ statement_timeout: "0" }]);
  console.log(
    JSON.stringify({
      kind: "non-api-db-configuration",
      max: 10,
      connectionTimeoutMillis: 5000,
      statement_timeout: "0",
    }),
  );
  await prisma.user.createMany({
    data: [sender, recipient].map((id) => ({ id, username: id, email: `${id}@example.invalid` })),
  });
  for (const id of [cancelChat, postCommitChat])
    await prisma.chat.create({
      data: {
        id,
        type: "GROUP",
        members: { create: [sender, recipient].map((userId) => ({ userId })) },
      },
    });

  child = spawn(
    process.execPath,
    ["--import", "tsx", "scripts/task-10/task10-function-http-server.ts"],
    {
      env: {
        ...process.env,
        PORT: "0",
        TASK10_DIAGNOSTICS: "true",
        TASK10_POST_COMMIT_FAIL_CHAT: postCommitChat,
      },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  closed = once(child, "close");
  let remainder = "";
  child.stdout!.on("data", (chunk) => {
    output += chunk.toString();
    remainder += chunk.toString();
    const lines = remainder.split("\n");
    remainder = lines.pop()!;
    for (const line of lines) if (line.startsWith("{")) records.push(JSON.parse(line));
  });
  child.stderr!.on("data", (chunk) => {
    output += chunk.toString();
  });
  const port = await waitFor(() => /HTTP listening on port (\d+)/.exec(output)?.[1]);
  const url = `http://127.0.0.1:${port}`;
  const config = await waitFor(() => records.find((r) => r.kind === "api-db-configuration"));
  assert.equal(config.max, 10);
  assert.equal(config.connectionTimeoutMillis, 2000);
  assert.equal(config.statement_timeout, 5000);
  assert.deepEqual(config.show, [{ statement_timeout: "5s" }]);
  const health = await fetch(`${url}/health`);
  assert.equal(health.status, 200);
  assert.deepEqual(await health.json(), { status: "ready" });
  assert.equal((await fetch(`${url}/unknown`)).status, 404);

  const post = (chatId: string, requestId: string) =>
    fetch(`${url}/messages`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Request-Id": requestId },
      body: JSON.stringify({ chatId, senderId: sender, text: "Function HTTP boundary 😀" }),
    });
  await observer.query("BEGIN");
  await observer.query('SELECT id FROM "Chat" WHERE id=$1 FOR NO KEY UPDATE', [cancelChat]);
  const blocker = (await observer.query("SELECT pg_backend_pid() pid")).rows[0].pid;
  const began = performance.now();
  const pending = post(cancelChat, "function-cancel-before-commit");
  let waiting: { pid: number } | undefined;
  const deadline = performance.now() + 4000;
  while (performance.now() < deadline) {
    await observer.query("SELECT pg_stat_clear_snapshot()");
    const r = await observer.query(
      `SELECT pid FROM pg_stat_activity
      WHERE $1::int=ANY(pg_blocking_pids(pid)) AND wait_event_type='Lock'
      AND query LIKE '%send_message_with_outbox%'`,
      [blocker],
    );
    if (r.rows.length) {
      waiting = r.rows[0];
      break;
    }
  }
  assert.ok(waiting, "Observe real API function blocked in PostgreSQL");
  const cancelled = await pending; // Keep lock until the server cancellation reaches HTTP.
  const cancelMs = performance.now() - began;
  const cancelBody = await cancelled.json();
  assert.equal(cancelled.status, 500);
  assert.deepEqual(cancelBody, { error: "Internal server error" });
  const cancelledTrace = await waitFor(() =>
    records.find((r) => r.requestId === "function-cancel-before-commit"),
  );
  assert.equal(cancelledTrace.commitConfirmed, false);
  assert.equal(cancelledTrace.phase, "postgres.write");
  assert.match((cancelledTrace.error as { message: string }).message, /57014/);
  await observer.query("COMMIT");
  const cancelState = await state(cancelChat);
  assert.deepEqual(cancelState, { messages: 0, outbox: 0, sequence: "0", unread: 0 });

  const started = performance.now();
  const failed = await post(postCommitChat, "function-post-commit-select");
  const postCommitMs = performance.now() - started;
  const failedBody = (await failed.json()) as {
    error: string;
    id: string;
    commitConfirmed: boolean;
  };
  assert.equal(failed.status, 500);
  assert.equal(failedBody.error, "Post-commit processing failed");
  assert.equal(failedBody.commitConfirmed, true);
  const committedTrace = await waitFor(() =>
    records.find((r) => r.requestId === "function-post-commit-select"),
  );
  assert.equal(committedTrace.commitConfirmed, true);
  assert.equal(committedTrace.messageId, failedBody.id);
  assert.equal(committedTrace.phase, "postgres.members-after-commit");
  assert.match((committedTrace.error as { message: string }).message, /57014/);
  const committedState = await state(postCommitChat);
  assert.deepEqual(committedState, { messages: 1, outbox: 1, sequence: "1", unread: 1 });
  assert.equal(
    (
      await observer.query(
        'SELECT count(*)::int n FROM "Message" m JOIN "OutboxEvent" o ON o."aggregateId"=m.id WHERE m.id=$1',
        [failedBody.id],
      )
    ).rows[0].n,
    1,
  );
  console.log(
    JSON.stringify({
      result: "PASS",
      apiConfiguration: config,
      cancellation: {
        elapsedMs: cancelMs,
        status: cancelled.status,
        body: cancelBody,
        trace: cancelledTrace,
        state: cancelState,
      },
      postCommitSelectFailure: {
        elapsedMs: postCommitMs,
        status: failed.status,
        body: failedBody,
        trace: committedTrace,
        state: committedState,
      },
      health: 200,
      unknownRoute: 404,
    }),
  );
} finally {
  await observer.query("ROLLBACK").catch(() => undefined);
  if (child) {
    child.kill("SIGTERM");
    const [code] = await closed!;
    assert.equal(code, 0, output);
  }
  for (const chat of [cancelChat, postCommitChat]) {
    await observer.query('DELETE FROM "OutboxEvent" WHERE "chatId"=$1', [chat]);
    await observer.query('DELETE FROM "Message" WHERE "chatId"=$1', [chat]);
    await observer.query('DELETE FROM "ChatMember" WHERE "chatId"=$1', [chat]);
    await observer.query('DELETE FROM "Chat" WHERE id=$1', [chat]);
  }
  await observer.query('DELETE FROM "User" WHERE id=ANY($1::text[])', [[sender, recipient]]);
  await observer.end();
  await prisma.$disconnect();
}
