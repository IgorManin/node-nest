import { performance } from "node:perf_hooks";
import { once } from "node:events";
import { setTimeout } from "node:timers/promises";
import type { EachBatchPayload, EachMessagePayload } from "kafkajs";
import { connectMongo } from "../mongo/client.ts";
import { consumerWrites } from "../mongo/consumer-writes.ts";
import { createKafka, messageSentTopic } from "./client.ts";
import { InvalidEvent, parseMessageSent, type MessageSent } from "./message-sent.ts";

export const messageConsumerSessionTimeoutMs = 60_000;
export const messageConsumerRebalanceTimeoutMs = 60_000;
export const notificationBatchSize = 32;
export type PrepareMessageBatch = (
  events: MessageSent[],
) => Promise<(event: MessageSent) => Promise<void>>;

async function quarantine(
  groupId: string,
  source: Pick<EachMessagePayload, "topic" | "partition" | "message">,
  reason: string,
) {
  const { topic, partition, message } = source;
  const db = await connectMongo();
  const deadLetters = db.collection<{ _id: string }>("consumer_dead_letters", consumerWrites);
  await deadLetters.updateOne(
    { _id: JSON.stringify([groupId, topic, partition, message.offset]) },
    {
      $setOnInsert: {
        groupId,
        topic,
        partition,
        offset: message.offset,
        key: message.key?.toString("base64") ?? null,
        value: message.value?.toString("base64") ?? null,
        reason,
        createdAt: new Date(),
      },
    },
    { upsert: true },
  );
}

export async function consumeMessageSent(
  groupId: string,
  handle: (event: MessageSent) => Promise<void>,
  signal: AbortSignal,
  extraMetrics?: () => Record<string, unknown>,
  prepareBatch?: PrepareMessageBatch,
) {
  let stats = {
    received: 0,
    handled: 0,
    commits: 0,
    retries: 0,
    handleMs: 0,
    commitMs: 0,
    handleMaxMs: 0,
    commitMaxMs: 0,
    lags: [] as number[],
  };
  const flush = () => {
    const lags = stats.lags.sort((a, b) => a - b);
    const p = (q: number) =>
      lags[Math.min(lags.length - 1, Math.ceil(q * lags.length) - 1)] ?? null;
    console.log(
      JSON.stringify({
        kind: "consumer-metrics",
        at: new Date(),
        groupId,
        ...stats,
        ...(extraMetrics?.() ?? {}),
        lags: undefined,
        effectLagP95Ms: p(0.95),
        effectLagP99Ms: p(0.99),
        effectLagMaxMs: lags.at(-1) ?? null,
      }),
    );
    stats = {
      received: 0,
      handled: 0,
      commits: 0,
      retries: 0,
      handleMs: 0,
      commitMs: 0,
      handleMaxMs: 0,
      commitMaxMs: 0,
      lags: [],
    };
  };
  const timer =
    process.env.TASK10_DIAGNOSTICS === "true" ? setInterval(flush, 5000).unref() : undefined;
  signal.addEventListener(
    "abort",
    () => {
      clearInterval(timer);
      if (timer) flush();
    },
    { once: true },
  );
  const kafka = createKafka();
  const topic = process.env.KAFKA_CONSUMER_TOPIC ?? messageSentTopic;

  while (!signal.aborted) {
    const consumer = kafka.consumer({
      groupId,
      allowAutoTopicCreation: false,
      sessionTimeout: messageConsumerSessionTimeoutMs,
      rebalanceTimeout: messageConsumerRebalanceTimeoutMs,
      retry: { retries: 3, restartOnFailure: async () => false },
    });
    const session = new AbortController();
    const stop = () => session.abort();
    const stopped = once(session.signal, "abort");
    signal.addEventListener("abort", stop, { once: true });
    const removeCrashListener = consumer.on(consumer.events.CRASH, ({ payload }) => {
      console.error("Kafka consumer crashed", groupId, payload.error);
      stop();
    });

    try {
      await consumer.connect();
      await consumer.subscribe({ topic, fromBeginning: true });
      if (signal.aborted) break;

      const eachBatch = async ({
        batch,
        heartbeat,
        isRunning,
        isStale,
        resolveOffset,
      }: EachBatchPayload) => {
        const prepare = prepareBatch;
        if (!prepare) throw new Error("Batch preparation is not configured");
        const current = () => !session.signal.aborted && isRunning() && !isStale();
        for (let begin = 0; begin < batch.messages.length; begin += notificationBatchSize) {
          const items = batch.messages
            .slice(begin, begin + notificationBatchSize)
            .map((message) => {
              try {
                return { message, event: parseMessageSent(message), invalid: undefined };
              } catch (error) {
                if (!(error instanceof InvalidEvent)) throw error;
                return { message, event: undefined, invalid: error };
              }
            });
          let prepared: Awaited<ReturnType<PrepareMessageBatch>> | undefined;
          for (let index = 0; index < items.length; index++) {
            if (!current()) return;
            const { message, event, invalid } = items[index];
            const source = { topic: batch.topic, partition: batch.partition, message };
            stats.received++;
            while (current()) {
              // Kafka errors must escape the business retry loop, including after an await.
              await heartbeat();
              if (!current()) return;
              try {
                try {
                  if (invalid) throw invalid;
                  if (!prepared) {
                    const remaining = items
                      .slice(index)
                      .flatMap((item) => (item.event ? [item.event] : []));
                    prepared = await prepare(remaining);
                  }
                  if (!current()) return;
                  const handling = performance.now();
                  try {
                    await prepared(event);
                  } finally {
                    const ms = performance.now() - handling;
                    stats.handleMs += ms;
                    stats.handleMaxMs = Math.max(stats.handleMaxMs, ms);
                  }
                  stats.handled++;
                  if (timer) stats.lags.push(Date.now() - event.createdAt.getTime());
                } catch (error) {
                  if (!(error instanceof InvalidEvent)) throw error;
                  console.warn("Quarantining event", {
                    groupId,
                    topic: batch.topic,
                    partition: batch.partition,
                    offset: message.offset,
                    eventId: event?.id,
                    error: error.message,
                  });
                  await quarantine(groupId, source, error.message);
                }
                break;
              } catch (error) {
                stats.retries++;
                // Discard negative/stale cache entries, including an uncertain Mongo write.
                prepared = undefined;
                console.error("Consumer will retry", {
                  groupId,
                  topic: batch.topic,
                  partition: batch.partition,
                  offset: message.offset,
                  eventId: event?.id,
                  error,
                });
                await setTimeout(1_000);
              }
            }
            if (!current()) return;
            await heartbeat();
            if (!current()) return;
            const committing = performance.now();
            await consumer.commitOffsets([
              {
                topic: batch.topic,
                partition: batch.partition,
                offset: (BigInt(message.offset) + 1n).toString(),
              },
            ]);
            const ms = performance.now() - committing;
            stats.commits++;
            stats.commitMs += ms;
            stats.commitMaxMs = Math.max(stats.commitMaxMs, ms);
            resolveOffset(message.offset);
          }
        }
      };

      await consumer.run({
        autoCommit: false,
        ...(prepareBatch
          ? {
              eachBatchAutoResolve: false,
              partitionsConsumedConcurrently: 1,
              eachBatch,
            }
          : {
              eachMessage: async (source: EachMessagePayload) => {
                stats.received++;
                const { topic, partition, message, heartbeat } = source;
                let eventId: string | undefined;

                while (!session.signal.aborted) {
                  await heartbeat();
                  try {
                    try {
                      const event = parseMessageSent(message);
                      eventId = event.id;
                      const handling = performance.now();
                      try {
                        await handle(event);
                      } finally {
                        const ms = performance.now() - handling;
                        stats.handleMs += ms;
                        stats.handleMaxMs = Math.max(stats.handleMaxMs, ms);
                      }
                      stats.handled++;
                      if (timer) stats.lags.push(Date.now() - event.createdAt.getTime());
                    } catch (error) {
                      if (!(error instanceof InvalidEvent)) throw error;
                      console.warn("Quarantining event", {
                        groupId,
                        topic,
                        partition,
                        offset: message.offset,
                        eventId,
                        error: error.message,
                      });
                      await quarantine(groupId, source, error.message);
                    }
                    break;
                  } catch (error) {
                    stats.retries++;
                    console.error("Consumer will retry", {
                      groupId,
                      topic,
                      partition,
                      offset: message.offset,
                      eventId,
                      error,
                    });
                    await setTimeout(1_000);
                  }
                }

                if (session.signal.aborted) return;
                await heartbeat();
                const committing = performance.now();
                await consumer.commitOffsets([
                  { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
                ]);
                const ms = performance.now() - committing;
                stats.commits++;
                stats.commitMs += ms;
                stats.commitMaxMs = Math.max(stats.commitMaxMs, ms);
              },
            }),
      });
      await stopped;
    } catch (error) {
      console.error("Consumer session failed", groupId, error);
    } finally {
      signal.removeEventListener("abort", stop);
      stop();
      removeCrashListener();
      try {
        await consumer.disconnect();
      } catch (error) {
        console.error("Consumer disconnect failed", groupId, error);
      }
    }
    if (!signal.aborted) await setTimeout(1_000);
  }
}
