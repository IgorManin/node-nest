import "dotenv/config";
import { closeMongo } from "../../src/mongo/client.ts";
import {
  messagesPerUserPerDay,
  topChats,
  averageSentReadLatency,
} from "../../src/mongo/analytics.ts";
const from = new Date("2026-01-10T00:00:00.000Z");
const now = new Date("2026-01-22T00:00:00.000Z");
try {
  console.log("=== Messages per user per day ===");
  console.dir(await messagesPerUserPerDay(from, now), { depth: null });
  console.log("=== Top 5 chats ===");
  console.dir(await topChats(now), { depth: null });
  console.log("=== Average sent -> read latency ===");
  console.dir(await averageSentReadLatency(), { depth: null });
} finally {
  await closeMongo();
}
