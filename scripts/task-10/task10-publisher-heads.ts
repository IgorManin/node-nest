import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { prisma } from "../../src/db/prisma.ts";
import { publishOutboxBatch } from "../../src/kafka/outbox-publisher.ts";

assert.match(process.env.DATABASE_URL ?? "", /task10_replay_boundary/);
const chats = Array.from({ length: 20 }, () => randomUUID());
const fixtureIds: string[] = [];
const delivered = new Map<string, number[]>();
try {
  for (let sequence = 1; sequence <= 3; sequence++) {
    for (const chatId of chats) {
      const id = randomUUID();
      fixtureIds.push(id);
      await prisma.outboxEvent.create({
        data: {
          id,
          type: "message.sent",
          aggregateId: randomUUID(),
          chatId,
          chatSequence: BigInt(sequence),
          payload: { chatId, chatSequence: String(sequence), createdAt: new Date().toISOString() },
        },
      });
    }
  }
  // Existing boundary fixtures include a PENDING row: exclude only those fixtures
  // from publication for this isolated test, restoring them in finally.
  const other = await prisma.outboxEvent.findMany({
    where: { status: "PENDING", id: { notIn: fixtureIds } },
    select: { id: true },
  });
  await prisma.outboxEvent.updateMany({
    where: { id: { in: other.map((x) => x.id) } },
    data: { status: "PUBLISHED" },
  });
  try {
    const failed = {
      send: async () => {
        throw new Error("ACK failure");
      },
    };
    await assert.rejects(publishOutboxBatch(prisma, failed, true), /ACK failure/);
    assert.equal(
      await prisma.outboxEvent.count({ where: { id: { in: fixtureIds }, status: "PENDING" } }),
      60,
    );
    let release!: () => void;
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    let entered!: () => void;
    const ready = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const record = (messages: { value?: string | Buffer | null }[]) => {
      for (const m of messages) {
        const e = JSON.parse(m.value!.toString());
        const list = delivered.get(e.payload.chatId) ?? [];
        list.push(Number(e.payload.chatSequence));
        delivered.set(e.payload.chatId, list);
      }
    };
    const first = publishOutboxBatch(
      prisma,
      {
        send: async ({ messages }) => {
          record(messages);
          entered();
          await held;
          return [];
        },
      },
      true,
    );
    await ready;
    try {
      assert.equal(
        await publishOutboxBatch(
          prisma,
          {
            send: async () => {
              throw new Error("Successor escaped locked head");
            },
          },
          true,
        ),
        0,
      );
    } finally {
      release();
    }
    assert.equal(await first, 20);
    const producer = {
      send: async ({ messages }: { messages: { value?: string | Buffer | null }[] }) => {
        record(messages);
        return [];
      },
    };
    assert.equal(await publishOutboxBatch(prisma, producer, true), 20);
    assert.equal(await publishOutboxBatch(prisma, producer, true), 20);
    assert.equal(await publishOutboxBatch(prisma, producer, true), 0);
    for (const chatId of chats) assert.deepEqual(delivered.get(chatId), [1, 2, 3]);
    const legacyId = randomUUID();
    fixtureIds.push(legacyId);
    await prisma.outboxEvent.create({
      data: { id: legacyId, type: "message.sent", aggregateId: randomUUID(), payload: {} },
    });
    const nextId = randomUUID();
    fixtureIds.push(nextId);
    await prisma.outboxEvent.create({
      data: {
        id: nextId,
        type: "message.sent",
        aggregateId: randomUUID(),
        chatId: chats[0],
        chatSequence: 4n,
        payload: {},
      },
    });
    assert.equal(
      await publishOutboxBatch(
        prisma,
        {
          send: async () => {
            throw new Error("Legacy barrier bypassed");
          },
        },
        true,
      ),
      0,
    );
    assert.equal(await publishOutboxBatch(prisma, { send: async () => [] }, false), 1);
    assert.equal(await publishOutboxBatch(prisma, { send: async () => [] }, true), 1);
    // More candidate chats than the batch size: another publisher may take
    // different unlocked heads, while neither can overtake within a chat.
    {
      const more = Array.from({ length: 40 }, () => ({ id: randomUUID(), chatId: randomUUID() }));
      fixtureIds.push(...more.map((x) => x.id));
      await prisma.outboxEvent.createMany({
        data: more.map((x) => ({
          id: x.id,
          chatId: x.chatId,
          aggregateId: randomUUID(),
          type: "message.sent",
          chatSequence: 1n,
          payload: {},
        })),
      });
      let unlock!: () => void;
      let started!: () => void;
      const gate = new Promise<void>((resolve) => {
        unlock = resolve;
      });
      const ready = new Promise<void>((resolve) => {
        started = resolve;
      });
      const batches: string[][] = [];
      const a = publishOutboxBatch(
        prisma,
        {
          send: async ({ messages }) => {
            batches.push(messages.map((m) => JSON.parse(m.value!.toString()).id));
            started();
            await gate;
            return [];
          },
        },
        true,
      );
      await ready;
      let b;
      try {
        b = await publishOutboxBatch(
          prisma,
          {
            send: async ({ messages }) => {
              batches.push(messages.map((m) => JSON.parse(m.value!.toString()).id));
              return [];
            },
          },
          true,
        );
      } finally {
        unlock();
      }
      assert.equal(await a, 25);
      assert.equal(b, 15);
      assert.equal(new Set(batches.flat()).size, 40);
    }
    const malformed = randomUUID();
    fixtureIds.push(malformed);
    await assert.rejects(
      prisma.outboxEvent.create({
        data: {
          id: malformed,
          type: "message.sent",
          aggregateId: randomUUID(),
          chatSequence: 1n,
          payload: {},
        },
      }),
      /chat_order_pair_check/,
    );
    const otherChat = randomUUID(),
      barrier = randomUUID(),
      later = randomUUID();
    fixtureIds.push(barrier, later);
    await prisma.outboxEvent.createMany({
      data: [
        {
          id: barrier,
          type: "other.event",
          aggregateId: randomUUID(),
          chatId: otherChat,
          chatSequence: 1n,
          payload: {},
        },
        {
          id: later,
          type: "message.sent",
          aggregateId: randomUUID(),
          chatId: otherChat,
          chatSequence: 2n,
          payload: {},
        },
      ],
    });
    assert.equal(await publishOutboxBatch(prisma, { send: async () => [] }, true), 0);
    await prisma.outboxEvent.update({ where: { id: barrier }, data: { status: "PUBLISHED" } });
    assert.equal(await publishOutboxBatch(prisma, { send: async () => [] }, true), 1);
    console.log(
      "PASS: 40 candidate chats split 25+15 between concurrent Publishers without overlap; schema rejects NULL-chat sequenced row; earlier other-type row still blocks successor.",
    );
    console.log(
      "PASS: 20 chats x 3 sequences; ACK error rolls back all 60; concurrent Publisher cannot skip locked heads; each chat publishes 1,2,3; empty batch; legacy barrier and unordered path preserved.",
    );
  } finally {
    await prisma.outboxEvent.updateMany({
      where: { id: { in: other.map((x) => x.id) } },
      data: { status: "PENDING" },
    });
  }
} finally {
  await prisma.outboxEvent.deleteMany({ where: { id: { in: fixtureIds } } });
  await prisma.$disconnect();
}
