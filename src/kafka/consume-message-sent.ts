import { once } from "node:events";
import { setTimeout } from "node:timers/promises";
import type { EachMessagePayload } from "kafkajs";
import { connectMongo } from "../mongo/client.ts";
import { consumerWrites } from "../mongo/consumer-writes.ts";
import { createKafka, messageSentTopic } from "./client.ts";
import { InvalidEvent, parseMessageSent, type MessageSent } from "./message-sent.ts";

export const messageConsumerSessionTimeoutMs = 60_000;
export const messageConsumerRebalanceTimeoutMs = 60_000;

async function quarantine(groupId: string, source: EachMessagePayload, reason: string) {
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
) {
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

      await consumer.run({
        autoCommit: false,
        eachMessage: async (source) => {
          const { topic, partition, message, heartbeat } = source;
          let eventId: string | undefined;

          while (!session.signal.aborted) {
            await heartbeat();
            try {
              try {
                const event = parseMessageSent(message);
                eventId = event.id;
                await handle(event);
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
          await consumer.commitOffsets([
            { topic, partition, offset: (BigInt(message.offset) + 1n).toString() },
          ]);
        },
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
