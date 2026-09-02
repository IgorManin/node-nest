import "dotenv/config";
import Redis from "ioredis";

const redisUrl = process.env.REDIS_URL ?? "redis://localhost:6379";

export const redis = new Redis(redisUrl);
export const redisPublisher = new Redis(redisUrl);
export const redisSubscriber = new Redis(redisUrl);
