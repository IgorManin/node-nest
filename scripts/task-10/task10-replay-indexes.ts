/** Explicit, additive preparation for replay; default is read-only inspection. */
import { prisma } from "../../src/db/prisma.ts";
import { connectMongo, closeMongo } from "../../src/mongo/client.ts";
import { ensureEventIndexes } from "../../src/mongo/events.ts";
const options = process.argv.slice(2);
if (options.some((x) => x !== "--apply") || options.length > 1) {
  throw new Error("Usage: node --import tsx scripts/task-10/task10-replay-indexes.ts [--apply]");
}
try {
  const db = await connectMongo();
  const events = db.collection("events");
  const indexes = () =>
    events
      .listIndexes()
      .toArray()
      .catch((error) => {
        if (error.code === 26) return []; // A fresh/recovered database has no events yet.
        throw error;
      });
  const before = await indexes();
  if (options.includes("--apply")) await ensureEventIndexes();
  const after = await indexes();
  const required = [
    { type: 1, createdAt: 1 },
    { type: 1, messageId: 1, createdAt: 1 },
  ];
  const missing = required.filter(
    (key) => !after.some((i) => JSON.stringify(i.key) === JSON.stringify(key)),
  );
  console.log(
    JSON.stringify(
      { database: db.databaseName, applied: options.includes("--apply"), before, after, missing },
      null,
      2,
    ),
  );
  if (missing.length) process.exitCode = 1;
} finally {
  await Promise.all([prisma.$disconnect(), closeMongo()]);
}
