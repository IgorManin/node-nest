import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { setTimeout } from "node:timers/promises";
import { prisma } from "../../src/db/prisma.ts";
assert.match(process.env.DATABASE_URL ?? "", /task10_replay_boundary/);
const users = [randomUUID(), randomUUID(), randomUUID()],
  chatId = randomUUID();
let output = "";
const child = spawn(
  process.execPath,
  ["--import", "tsx", "scripts/task-10/task10-http-boundary-server.ts"],
  {
    env: {
      ...process.env,
      REDIS_URL: "redis://127.0.0.1:1",
      PORT: "14301",
      TASK10_DIAGNOSTICS: "true",
    },
    stdio: ["ignore", "pipe", "pipe"],
  },
);
child.stdout.on("data", (chunk) => {
  output += chunk.toString();
});
child.stderr.on("data", (chunk) => {
  output += chunk.toString();
});
async function post(text: string, requestId: string, signal?: AbortSignal) {
  return fetch("http://127.0.0.1:14301/messages", {
    method: "POST",
    headers: { "Content-Type": "application/json", "X-Request-Id": requestId },
    body: JSON.stringify({ chatId, senderId: users[0], text }),
    signal,
  });
}
try {
  await prisma.user.createMany({
    data: users.map((id) => ({ id, username: id, email: id + "@example.invalid" })),
  });
  await prisma.chat.create({
    data: { id: chatId, type: "GROUP", members: { create: users.map((userId) => ({ userId })) } },
  });
  for (let n = 0; !output.includes("HTTP listening") && n < 100; n++) await setTimeout(50);
  assert.match(output, /HTTP listening/);
  const text = "boundary-duplicate-intent-" + randomUUID();
  const failed = await post(text, "boundary500");
  assert.equal(failed.status, 500);
  const failedBody = (await failed.json()) as {
    error: string;
    id: string;
    commitConfirmed: boolean;
  };
  assert.equal(failedBody.error, "Post-commit processing failed");
  assert.equal(failedBody.commitConfirmed, true);
  const committed = await prisma.message.findFirstOrThrow({ where: { chatId, text } });
  assert.equal(failedBody.id, committed.id);
  assert.equal(await prisma.outboxEvent.count({ where: { aggregateId: committed.id } }), 1);
  const repeated = await post(text, "boundaryretry");
  assert.equal(repeated.status, 201);
  const second = (await repeated.json()) as { id: string };
  assert.notEqual(second.id, committed.id);
  assert.equal(await prisma.message.count({ where: { chatId, text } }), 2);
  const timeoutText = "boundary-timeout-" + randomUUID();
  await assert.rejects(post(timeoutText, "boundarytimeout", AbortSignal.timeout(250)), {
    name: "TimeoutError",
  });
  await setTimeout(1200);
  const timed = await prisma.message.findFirstOrThrow({ where: { chatId, text: timeoutText } });
  assert.equal(await prisma.outboxEvent.count({ where: { aggregateId: timed.id } }), 1);
  const holdPrefix = "boundary-timeout-admission-" + randomUUID();
  const holds = Array.from({ length: 10 }, (_, i) => post(holdPrefix + i, "hold-" + i));
  for (
    let n = 0;
    (await prisma.message.count({ where: { chatId, text: { startsWith: holdPrefix } } })) < 10 &&
    n < 100;
    n++
  )
    await setTimeout(10);
  const queued = "boundary-queued-" + randomUUID();
  await assert.rejects(post(queued, "queuedabort", AbortSignal.timeout(100)), {
    name: "TimeoutError",
  });
  for (const response of await Promise.all(holds)) assert.equal(response.status, 201);
  assert.equal(await prisma.message.count({ where: { chatId, text: queued } }), 0);
  const longPrefix = "boundary-timeout-long-" + randomUUID();
  const longHolds = Array.from({ length: 10 }, (_, i) => post(longPrefix + i, "long-" + i));
  for (
    let n = 0;
    (await prisma.message.count({ where: { chatId, text: { startsWith: longPrefix } } })) < 10 &&
    n < 100;
    n++
  )
    await setTimeout(10);
  const busyText = "boundary-rejected-" + randomUUID(),
    busy = await post(busyText, "admission503");
  assert.equal(busy.status, 503);
  assert.equal(await prisma.message.count({ where: { chatId, text: busyText } }), 0);
  for (const response of await Promise.all(longHolds)) assert.equal(response.status, 201);
  console.log(
    "PASS real HTTP admission: queued abort and503 have no Message; active requests still201.",
  );
  const traces = output
    .split("\n")
    .filter((x) => x.startsWith("{"))
    .map((x) => JSON.parse(x))
    .filter((x) => x.kind === "http-trace");
  const error = traces.find((x) => x.requestId === "boundary500"),
    timeout = traces.find((x) => x.requestId === "boundarytimeout");
  assert.equal(error.phase, "redis.unread");
  assert.equal(error.commitConfirmed, true);
  assert.equal(error.messageId, committed.id);
  assert.equal(timeout.commitConfirmed, true);
  assert.equal(timeout.responseDestroyed, true);
  // Node can set writableFinished even after peer abort; only client records prove receipt.
  console.log(output);
  console.log(
    JSON.stringify({
      result: "PASS",
      postCommit500: {
        phase: error.phase,
        id: committed.id,
        clientStatus: 500,
        clientIdAbsent: false,
        commitConfirmed: true,
      },
      repeatCreatesDifferentMessage: second.id,
      timeout: { id: timed.id, client: "TimeoutError", serverTrace: timeout },
      scope:
        "Controlled fault reproduction; does NOT identify the unknown old337 error boundaries.",
    }),
  );
} finally {
  console.log(output);
  child.kill("SIGTERM");
  await new Promise((resolve) => child.once("exit", resolve));
  await prisma.$disconnect();
}
