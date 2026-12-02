/** Run only against a dedicated migrated PostgreSQL database and MongoDB database.
 * Leaves source fixtures for inspection; never publish them to the main topic.
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { prisma } from "../../src/db/prisma.ts";
import { connectMongo, closeMongo } from "../../src/mongo/client.ts";
import { replayAnalytics } from "../../src/kafka/replay-analytics.ts";

assert.match(process.env.DATABASE_URL ?? "", /task10_replay_boundary/);
assert.match(process.env.MONGODB_DB ?? "", /^task10_replay_boundary/);
const asOf = new Date(Date.now() - 1000);
const edge = asOf.getTime() - 14 * 86_400_000;
const chatId = randomUUID();
const senderId = randomUUID();
const rows: { id: string; aggregateId: string }[] = [];
try {
  const db = await connectMongo();
  await prisma.user.create({
    data: { id: senderId, username: senderId, email: `${senderId}@example.invalid` },
  });
  await prisma.chat.create({ data: { id: chatId, type: "GROUP" } });
  for (const [index, delta] of [-1, 0, 1, 1000].entries()) {
    const createdAt = new Date(edge + delta);
    const aggregateId = randomUUID();
    await prisma.message.create({
      data: { id: aggregateId, chatId, senderId, text: "originaltext", createdAt },
    });
    const row = await prisma.outboxEvent.create({
      data: {
        type: "message.sent",
        aggregateId,
        chatId,
        chatSequence: BigInt(index + 1),
        status: index === 2 ? "PENDING" : "PUBLISHED",
        payload: {
          messageId: aggregateId,
          chatId,
          chatSequence: String(index + 1),
          senderId,
          createdAt: createdAt.toISOString(),
          recipientIds: [],
          simulatePushFailure: false,
          textLength: 12,
          attachmentCount: 0,
        },
      },
    });
    rows.push(row);
  }
  const before = await prisma.outboxEvent.findMany({ where: { chatId }, orderBy: { id: "asc" } });
  await prisma.message.update({
    where: { id: rows[1].aggregateId },
    data: { text: "edited after send", editedAt: new Date() },
  });
  const first = { from: new Date(edge), to: new Date(edge + 1), asOf };
  const second = { from: first.to, to: new Date(edge + 1000), asOf };
  console.log({ asOf, first, second, source: before });
  const dry = await replayAnalytics(first);
  assert.equal(dry.verified, 1);
  assert.equal(await db.collection("events").countDocuments(), 0);
  assert.equal((await replayAnalytics(first, true)).verified, 1);
  assert.equal((await replayAnalytics(second, true)).verified, 1);
  await replayAnalytics(first, true);
  await replayAnalytics(second, true);
  assert.equal(
    (await db.collection("events").findOne({ messageId: rows[1].aggregateId }))?.meta.textLength,
    12,
  );
  const ids = await db.collection("events").distinct("messageId");
  assert.deepEqual(ids.sort(), [rows[1].aggregateId, rows[2].aggregateId].sort());
  await assert.rejects(replayAnalytics({ ...first, from: new Date(edge - 1) }), /within 14 days/);
  await assert.rejects(
    replayAnalytics({ ...first, asOf: new Date(Date.now() + 60_000) }),
    /within 14 days/,
  );
  await assert.rejects(
    replayAnalytics({ ...first, to: new Date(asOf.getTime() + 1) }),
    /within 14 days/,
  );
  await assert.rejects(replayAnalytics({ from: first.from, to: first.to }), /within 14 days/);
  const cli = await promisify(execFile)(
    "npm",
    [
      "run",
      "task10:replay",
      "--",
      first.from.toISOString(),
      first.to.toISOString(),
      "--apply",
      `--as-of=${asOf.toISOString()}`,
    ],
    { env: process.env, timeout: 30_000 },
  );
  console.log(cli.stdout);
  assert.match(cli.stdout, /verified: 1/);
  process.env.ANALYTICS_REPLAY_MAX_RECORDS = "1";
  await assert.rejects(
    replayAnalytics({ from: first.from, to: second.to, asOf }, true),
    /staging limit of 1/,
  );
  assert.equal(await db.collection("events").countDocuments(), 2);
  assert.equal((await db.listCollections({ name: /^analytics_replay_/ }).toArray()).length, 0);
  assert.deepEqual(
    await prisma.outboxEvent.findMany({ where: { chatId }, orderBy: { id: "asc" } }),
    before,
  );
  assert.equal(await db.collection("notifications").countDocuments(), 0);
  assert.equal(await db.collection("notification_jobs").countDocuments(), 0);
  console.log(
    "PASS: fixed asOf: edge-1ms rejected, edge included, edge+1ms next window, upper bound excluded; PENDING included; repeat idempotent; default moving edge rejects stale start; limit fails before apply; all source columns unchanged after Message edit; staging removed; notifications/jobs untouched.",
  );
} finally {
  await Promise.all([prisma.$disconnect(), closeMongo()]);
}
