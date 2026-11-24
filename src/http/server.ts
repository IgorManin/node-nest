import { onShutdown } from "../shutdown.ts";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { prisma } from "../db/prisma.ts";
import { redis, redisPublisher, redisSubscriber } from "../redis/client.ts";
import { sendMessage } from "../services/message.ts";

const maxTextBytes = 4 * 1024;
// Leave room for JSON escapes and identifiers while bounding request memory.
const maxBodyBytes = 32 * 1024;
const decoder = new TextDecoder("utf-8", { fatal: true });

function respond(response: ServerResponse, status: number, body: object) {
  response.writeHead(status, { "Content-Type": "application/json; charset=utf-8" });
  response.end(JSON.stringify(body));
}

async function readMessage(request: IncomingMessage) {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    const bytes = Buffer.from(chunk);
    size += bytes.length;
    if (size > maxBodyBytes) {
      request.resume();
      return null;
    }
    chunks.push(bytes);
  }

  let body: unknown;
  try {
    body = JSON.parse(decoder.decode(Buffer.concat(chunks, size)));
  } catch {
    return null;
  }
  if (!body || typeof body !== "object" || Array.isArray(body)) return null;

  const { chatId, senderId, text } = body as Record<string, unknown>;
  if (
    typeof chatId !== "string" ||
    !chatId.trim() ||
    typeof senderId !== "string" ||
    !senderId.trim() ||
    typeof text !== "string" ||
    Buffer.byteLength(text, "utf8") > maxTextBytes
  ) {
    return null;
  }
  return { chatId, senderId, text };
}

async function checkRedis() {
  if (redis.status !== "ready" || redisPublisher.status !== "ready") return false;
  let timeout: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      Promise.all([redis.ping(), redisPublisher.ping()]).then((results) =>
        results.every((result) => result === "PONG"),
      ),
      new Promise<false>((resolve) => {
        timeout = setTimeout(() => resolve(false), 2_000);
      }),
    ]);
  } finally {
    clearTimeout(timeout);
  }
}

async function ready() {
  if (!process.env.DATABASE_URL) return false;
  const results = await Promise.allSettled([
    prisma.$transaction(
      async (tx) => {
        await tx.$executeRaw`SET LOCAL statement_timeout = '2s'`;
        await tx.$queryRaw`
          SELECT m.id, c."lastMessageAt", cm."unreadCount", o.status
          FROM "Message" m, "Chat" c, "ChatMember" cm, "OutboxEvent" o
          LIMIT 0
        `;
      },
      { maxWait: 2_000, timeout: 3_000 },
    ),
    checkRedis(),
  ]);
  const [database, cache] = results;
  return database.status === "fulfilled" && cache.status === "fulfilled" && cache.value;
}

let shuttingDown = false;

async function handle(request: IncomingMessage, response: ServerResponse) {
  if (request.method === "GET" && request.url === "/health") {
    const healthy = !shuttingDown && (await ready()) && !shuttingDown;
    respond(response, healthy ? 200 : 503, { status: healthy ? "ready" : "unavailable" });
    return;
  }
  if (request.method === "POST" && request.url === "/messages") {
    if (shuttingDown) {
      request.resume();
      respond(response, 503, { error: "Service unavailable" });
      return;
    }
    const input = await readMessage(request);
    if (!input) {
      respond(response, 400, { error: "Invalid message body" });
      return;
    }
    if (shuttingDown) {
      respond(response, 503, { error: "Service unavailable" });
      return;
    }
    const message = await sendMessage(input.chatId, input.senderId, input.text);
    respond(response, 201, { id: message.id });
    return;
  }
  request.resume();
  respond(response, 404, { error: "Not found" });
}

const pending = new Set<Promise<void>>();
const server = createServer((request, response) => {
  const task = handle(request, response)
    .catch((error: unknown) => {
      console.error("HTTP request failed", error);
      if (!response.headersSent && !response.destroyed) {
        respond(response, 500, { error: "Internal server error" });
      }
    })
    .finally(() => pending.delete(task));
  pending.add(task);
});

function disconnectRedis() {
  redis.disconnect();
  redisPublisher.disconnect();
  redisSubscriber.disconnect();
}

async function shutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  const deadline = setTimeout(() => {
    server.closeAllConnections();
    disconnectRedis();
  }, 8_000);
  try {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await Promise.allSettled(pending);
  } finally {
    clearTimeout(deadline);
    disconnectRedis();
    await prisma.$disconnect();
  }
}

function stop() {
  void shutdown().catch((error: unknown) => {
    console.error("HTTP shutdown failed", error);
    process.exitCode = 1;
  });
}

onShutdown(stop);
server.once("error", (error) => {
  console.error("HTTP server failed", error);
  process.exitCode = 1;
  stop();
});

const port = Number(process.env.PORT ?? "3000");
server.listen(port, () => {
  const address = server.address();
  if (address && typeof address !== "string") console.log(`HTTP listening on port ${address.port}`);
});
