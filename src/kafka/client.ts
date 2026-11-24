import "dotenv/config";
import { Kafka, Partitioners } from "kafkajs";

export const messageSentTopic = "message.sent";

export function createKafka() {
  const brokers = (process.env.KAFKA_BROKERS ?? "127.0.0.1:9092")
    .split(",")
    .map((broker) => broker.trim())
    .filter(Boolean);
  if (brokers.length === 0) throw new Error("KAFKA_BROKERS must contain at least one broker");

  return new Kafka({
    brokers,
    clientId: process.env.KAFKA_CLIENT_ID ?? "messenger-outbox",
    connectionTimeout: 2_000,
    requestTimeout: 4_000,
    retry: { retries: 0 },
  });
}

export function createProducer() {
  return createKafka().producer({ createPartitioner: Partitioners.DefaultPartitioner });
}
