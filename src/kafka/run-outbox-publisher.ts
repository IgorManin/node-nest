import { onShutdown } from "../shutdown.ts";
import { setTimeout } from "node:timers/promises";
import { prisma } from "../db/prisma.ts";
import { createProducer } from "./client.ts";
import { verifyOrderedCutover } from "./ordered-cutover.ts";
import { publishOutboxBatch } from "./outbox-publisher.ts";

const producer = createProducer();
const shutdown = new AbortController();
const stop = () => shutdown.abort();
onShutdown(stop);

const ordered = process.env.KAFKA_ORDERED_PUBLISHING !== "false";
let connected = false;
let cutoverVerified = !ordered;

try {
  while (!shutdown.signal.aborted) {
    let delay = 1_000;
    try {
      if (!connected) {
        await producer.connect();
        connected = true;
      }
      if (!cutoverVerified) {
        await verifyOrderedCutover();
        cutoverVerified = true;
      }
      if (shutdown.signal.aborted) break;
      const published = await publishOutboxBatch(prisma, producer, ordered);
      if (published > 0) {
        console.log(`Published ${published} outbox event(s)`);
        continue;
      }
    } catch (error) {
      console.error("Outbox publish attempt failed; will retry", error);
      delay = 3_000;
    }
    await setTimeout(delay, undefined, { signal: shutdown.signal });
  }
} catch (error) {
  if (!(error instanceof Error && error.name === "AbortError" && shutdown.signal.aborted)) {
    throw error;
  }
} finally {
  try {
    await producer.disconnect();
  } finally {
    await prisma.$disconnect();
  }
}
