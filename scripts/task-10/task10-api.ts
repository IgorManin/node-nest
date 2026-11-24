import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { setTimeout } from "node:timers/promises";
import { prisma } from "../../src/db/prisma.ts";
import { redis, redisPublisher, redisSubscriber } from "../../src/redis/client.ts";
import { messageVersionKey } from "../../src/redis/message-cache.ts";
import { recentChatsKey } from "../../src/redis/recent-chats.ts";
import { unreadKey } from "../../src/redis/unread.ts";

const chatId = randomUUID();
const senderId = randomUUID();
const recipientId = randomUUID();
const userIds = [senderId, recipientId];
const servers: ReturnType<typeof startServer>[] = [];

function startServer(overrides: NodeJS.ProcessEnv = {}) {
  const child = spawn(process.execPath, ["--import", "tsx", "src/http/server.ts"], {
    env: { ...process.env, KAFKA_BROKERS: "127.0.0.1:1", PORT: "0", ...overrides },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const closed = once(child, "close");
  let logs = "";
  child.stderr.on("data", (data: Buffer) => {
    logs = (logs + data.toString()).slice(-8_000);
  });
  const listening = new Promise<string>((resolve, reject) => {
    let output = "";
    child.stdout.on("data", (data: Buffer) => {
      output += data.toString();
      const port = /HTTP listening on port (\d+)/.exec(output)?.[1];
      if (port) resolve(`http://127.0.0.1:${port}`);
    });
    void closed.then(
      () => reject(new Error(`HTTP server closed before listening: ${logs}`)),
      reject,
    );
  });
  return {
    url: Promise.race([
      listening,
      setTimeout(10_000, undefined, { ref: false }).then(() => {
        throw new Error(`HTTP server did not start: ${logs}`);
      }),
    ]),
    async stop(signal: NodeJS.Signals) {
      child.kill(signal);
      const [code] = await closed;
      assert.equal(code, 0, logs);
    },
  };
}

let fixturesCreated = false;
try {
  await prisma.$transaction([
    prisma.user.createMany({
      data: userIds.map((id) => ({
        id,
        username: `http-${id}`,
        email: `http-${id}@example.invalid`,
      })),
    }),
    prisma.chat.create({
      data: {
        id: chatId,
        type: "DIRECT",
        members: { create: userIds.map((userId) => ({ userId })) },
      },
    }),
  ]);
  fixturesCreated = true;

  const server = startServer();
  servers.push(server);
  const url = await server.url;
  let health: Response | undefined;
  for (let attempt = 0; attempt < 20; attempt++) {
    health = await fetch(`${url}/health`);
    if (health.status === 200) break;
    await health.arrayBuffer();
    await setTimeout(100);
  }
  assert.equal(health?.status, 200);
  assert.deepEqual(await health?.json(), { status: "ready" });

  const post = (body: string) =>
    fetch(`${url}/messages`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body,
    });
  for (const body of [
    '{"chatId":',
    "null",
    JSON.stringify({ chatId, senderId }),
    JSON.stringify({ chatId: [], senderId, text: "hello" }),
    JSON.stringify({ chatId, senderId: " ", text: "hello" }),
    JSON.stringify({ chatId, senderId, text: "я".repeat(2_049) }),
    JSON.stringify({ chatId, senderId, text: "x".repeat(33_000) }),
  ]) {
    const invalid = await post(body);
    assert.equal(invalid.status, 400);
    assert.deepEqual(await invalid.json(), { error: "Invalid message body" });
  }
  assert.equal(await prisma.message.count({ where: { chatId } }), 0);

  const text = "я".repeat(2_048);
  const response = await post(JSON.stringify({ chatId, senderId, text }));
  assert.equal(response.status, 201);
  const { id } = (await response.json()) as { id: unknown };
  assert.ok(typeof id === "string" && id.length > 0);
  const message = await prisma.message.findUniqueOrThrow({ where: { id } });
  assert.equal(message.chatId, chatId);
  assert.equal(message.senderId, senderId);
  assert.equal(message.text, text);

  const events = await prisma.outboxEvent.findMany({ where: { aggregateId: id } });
  assert.equal(events.length, 1);
  assert.equal(events[0].type, "message.sent");
  assert.deepEqual(events[0].payload, {
    messageId: id,
    chatId,
    senderId,
    createdAt: message.createdAt.toISOString(),
    chatSequence: "1",
    simulatePushFailure: false,
    recipientIds: [recipientId],
    textLength: text.length,
    attachmentCount: 0,
  });

  const error = await post(
    JSON.stringify({ chatId: randomUUID(), senderId, text: "Unknown chat" }),
  );
  assert.equal(error.status, 500);
  assert.deepEqual(await error.json(), { error: "Internal server error" });

  await server.stop("SIGTERM");
  servers.pop();

  for (const overrides of [
    { REDIS_URL: "redis://127.0.0.1:1" },
    { DATABASE_URL: "postgresql://test:test@127.0.0.1:1/test" },
  ]) {
    const offline = startServer(overrides);
    servers.push(offline);
    const unhealthy = await fetch(`${await offline.url}/health`);
    assert.equal(unhealthy.status, 503);
    assert.deepEqual(await unhealthy.json(), { status: "unavailable" });
    await offline.stop("SIGINT");
    servers.pop();
  }

  console.log(
    "HTTP API: validation, readiness, Message and Outbox, Kafka independence and signals verified",
  );
} finally {
  try {
    await Promise.all(servers.map((server) => server.stop("SIGTERM")));
  } finally {
    try {
      if (fixturesCreated) {
        await prisma.$transaction([
          prisma.outboxEvent.deleteMany({
            where: { payload: { path: ["chatId"], equals: chatId } },
          }),
          prisma.message.deleteMany({ where: { chatId } }),
          prisma.chatMember.deleteMany({ where: { chatId } }),
          prisma.chat.delete({ where: { id: chatId } }),
          prisma.user.deleteMany({ where: { id: { in: userIds } } }),
        ]);
        await redis.del(
          messageVersionKey(chatId),
          ...userIds.map(unreadKey),
          ...userIds.map(recentChatsKey),
        );
      }
    } finally {
      redis.disconnect();
      redisPublisher.disconnect();
      redisSubscriber.disconnect();
      await prisma.$disconnect();
    }
  }
}
