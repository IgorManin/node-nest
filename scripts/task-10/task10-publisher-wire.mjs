/** Read-only wire check inside the unique test API container, before main feed. */
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
const { createKafka, messageSentTopic } = await import(`${process.cwd()}/dist/src/kafka/client.js`);
const expected = new Set(JSON.parse(readFileSync("/tmp/load-accepted-ids.json", "utf8")));
const run = process.argv[2];
assert.match(run, /^task10-15min-/);
const admin = createKafka().admin(),
  consumer = createKafka().consumer({
    groupId: run + "-wire-check",
    allowAutoTopicCreation: false,
  });
const records = [];
let failure;
try {
  await admin.connect();
  const high = await admin.fetchTopicOffsets(messageSentTopic);
  const ends = new Map(high.map((p) => [p.partition, BigInt(p.high)]));
  consumer.on(consumer.events.CRASH, ({ payload }) => {
    failure = payload.error;
  });
  await consumer.connect();
  await consumer.subscribe({ topic: messageSentTopic, fromBeginning: true });
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ partition, message }) => {
      if (BigInt(message.offset) >= ends.get(partition)) return;
      const e = JSON.parse(message.value.toString());
      assert.equal(message.key.toString(), e.payload.chatId);
      assert.ok(expected.has(e.aggregateId));
      records.push({
        partition,
        offset: message.offset,
        eventId: e.id,
        messageId: e.aggregateId,
        chatId: e.payload.chatId,
        sequence: e.payload.chatSequence,
      });
    },
  });
  const count = high.reduce((n, p) => n + Number(BigInt(p.high) - BigInt(p.low)), 0),
    deadline = Date.now() + 60000;
  while (records.length < count && !failure) {
    assert.ok(Date.now() < deadline, "wire snapshot deadline");
    await new Promise((r) => setTimeout(r, 100));
  }
  if (failure) throw failure;
  const sequences = new Map();
  for (const r of records) {
    const before = sequences.get(r.chatId) ?? 0n;
    assert.ok(BigInt(r.sequence) >= before, "chat wire order decreased");
    sequences.set(r.chatId, BigInt(r.sequence));
  }
  assert.equal(new Set(records.map((r) => r.messageId)).size, expected.size);
  const duplicates = records.length - expected.size;
  assert.ok(duplicates > 0, "forced ACK/DB gap did not produce repeats");
  console.log(
    "WIRE " +
      JSON.stringify({
        passed: true,
        expected: expected.size,
        wireRecords: records.length,
        duplicates,
        chatCount: sequences.size,
        nondecreasing: true,
        records,
      }),
  );
} finally {
  await Promise.all([consumer.disconnect(), admin.disconnect()]);
}
