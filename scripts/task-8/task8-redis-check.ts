import { redis } from "../../src/redis/client.ts";

try {
  const response = await redis.ping();
  console.log(`Redis PING: ${response}`);
} finally {
  await redis.quit();
}
