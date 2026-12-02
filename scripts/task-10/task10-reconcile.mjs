/** Copy this script + accepted IDs JSON into the isolated API container.
 * node /tmp/task10-reconcile.mjs /tmp/load-accepted-ids.json '<recipient IDs JSON>'
 * Run from /app (runtime image). Streams collections, does not load full documents.
 */
import { readFileSync } from "node:fs";
const { prisma } = await import(`${process.cwd()}/dist/src/db/prisma.js`);
const { connectMongo, closeMongo } = await import(`${process.cwd()}/dist/src/mongo/client.js`);
const accepted = new Set(JSON.parse(readFileSync(process.argv[2], "utf8")));
let wanted = accepted;
const recipients = JSON.parse(process.argv[3]);
const db = await connectMongo();
const results = {};
const unconfirmed = [];
async function check(name, iterable, getKey, expected) {
  let count = 0,
    duplicates = 0,
    extra = 0;
  const found = new Set();
  const examples = [];
  for await (const row of iterable) {
    const key = getKey(row);
    count++;
    const duplicate = found.has(key);
    if (duplicate) duplicates++;
    found.add(key);
    if (!duplicate && !expected(key)) {
      extra++;
      if (name === "messages")
        unconfirmed.push({
          id: row.id,
          requestIndex: Number(/^load-\d+-(\d+)/.exec(row.text)?.[1]),
        });
      if (examples.length < 10) examples.push(key);
    }
  }
  const expectedCount = name === "notifications" ? wanted.size * recipients.length : wanted.size;
  if (name === "messages") wanted = found;
  results[name] = {
    count,
    unique: found.size,
    duplicates,
    extra,
    missing: expectedCount - (found.size - extra),
    examples,
  };
}
async function* pages(model, select) {
  let after;
  for (;;) {
    const rows = await model.findMany({
      select: { id: true, ...select },
      orderBy: { id: "asc" },
      take: 1000,
      ...(after ? { cursor: { id: after }, skip: 1 } : {}),
    });
    if (!rows.length) return;
    yield* rows;
    after = rows.at(-1).id;
  }
}
try {
  await check(
    "messages",
    pages(prisma.message, { text: true }),
    (x) => x.id,
    (k) => wanted.has(k),
  );
  await check(
    "outbox",
    pages(prisma.outboxEvent, { aggregateId: true }),
    (x) => x.aggregateId,
    (k) => wanted.has(k),
  );
  await check(
    "events",
    db
      .collection("events")
      .find({ type: "message.sent" })
      .project({ messageId: 1 })
      .batchSize(1000),
    (x) => x.messageId,
    (k) => wanted.has(k),
  );
  await check(
    "notifications",
    db.collection("notifications").find().project({ messageId: 1, userId: 1 }).batchSize(1000),
    (x) => `${x.messageId}:${x.userId}`,
    (k) => wanted.has(k.slice(0, 36)) && recipients.includes(k.slice(37)),
  );
  results.pendingOutbox = await prisma.outboxEvent.count({ where: { status: "PENDING" } });
  results.jobs = await db
    .collection("notification_jobs")
    .aggregate([{ $group: { _id: "$status", count: { $sum: 1 } } }])
    .toArray();
  results.acceptedMessagesPresent = results.messages.missing === 0;
  results.unconfirmedCommittedMessages = results.messages.extra;
  results.unconfirmed = unconfirmed;
  results.ok =
    ["outbox", "events", "notifications"].every(
      (k) => results[k].missing === 0 && results[k].extra === 0 && results[k].duplicates === 0,
    ) &&
    results.acceptedMessagesPresent &&
    results.pendingOutbox === 0 &&
    results.jobs.every((j) => j._id === "sent") &&
    results.jobs.reduce((a, j) => a + j.count, 0) === wanted.size * recipients.length;
  console.log(JSON.stringify(results));
  if (!results.ok) process.exitCode = 1;
} finally {
  await Promise.all([prisma.$disconnect(), closeMongo()]);
}
