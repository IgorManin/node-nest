/** Fault fixture only; cannot target an ordinary database/Redis. */
import assert from "node:assert/strict";
import { setTimeout } from "node:timers/promises";
import { redis, redisPublisher, redisSubscriber } from "../../src/redis/client.ts";
assert.match(process.env.DATABASE_URL ?? "", /task10_replay_boundary/);
assert.equal(process.env.REDIS_URL, "redis://127.0.0.1:1");
redis.disconnect();
redisPublisher.disconnect();
redisSubscriber.disconnect();
let calls = 0;
redis.pipeline = (() => ({
  hincrby() {
    return this;
  },
  zadd() {
    return this;
  },
  async exec() {
    if (++calls === 1) throw new Error("injected after-commit unread failure");
    return [];
  },
})) as unknown as typeof redis.pipeline;
redis.incr = (async () => 1) as typeof redis.incr;
redisPublisher.publish = (async (_channel: string, value: string) => {
  if (JSON.parse(value.toString()).message.text.includes("boundary-timeout"))
    await setTimeout(JSON.parse(value.toString()).message.text.includes("long") ? 3000 : 1000);
  return 1;
}) as typeof redisPublisher.publish;
await import("../../src/http/server.ts");
