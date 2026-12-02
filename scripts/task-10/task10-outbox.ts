import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { prisma } from "../../src/db/prisma.ts";
import { redis, redisPublisher, redisSubscriber } from "../../src/redis/client.ts";
import { messageVersionKey } from "../../src/redis/message-cache.ts";
import { recentChatsKey } from "../../src/redis/recent-chats.ts";
import { unreadKey } from "../../src/redis/unread.ts";
import { sendMessage } from "../../src/services/message.ts";
import type { MessageTrace } from "../../src/services/message-trace.ts";

async function concurrentChatCreationRollbackCheck(sender: string) {
  const { default: pg } = await import("pg");
  const owner = new pg.Client({ connectionString: process.env.DATABASE_URL });
  const chat = randomUUID();
  const gate = `task10_creation_gate_${chat.replaceAll("-", "")}`;
  const key = BigInt(`0x${chat.replaceAll("-", "").slice(0, 12)}`).toString();
  let installed = false;
  let pending:
    Promise<{ error?: unknown; message?: Awaited<ReturnType<typeof sendMessage>> }> | undefined;
  try {
    await owner.connect();
    const database = (await owner.query("SELECT current_database() AS name")).rows[0].name;
    assert.match(
      database,
      /^task10_/,
      "Chat creation race requires an isolated task10 test database",
    );
    // Gate only this fixture INSERT after the statement snapshot; never alter/suppress NEW.
    await owner.query(`CREATE FUNCTION "${gate}"() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW."chatId" = TG_ARGV[0] THEN
          PERFORM pg_advisory_xact_lock(TG_ARGV[1]::bigint);
        END IF;
        RETURN NEW;
      END $$`);
    installed = true;
    await owner.query(`CREATE TRIGGER "${gate}" BEFORE INSERT ON "Message"
      FOR EACH ROW EXECUTE FUNCTION "${gate}"('${chat}', '${key}')`);
    await owner.query("BEGIN");
    await owner.query(`INSERT INTO "Chat" (id,type) VALUES ($1,'GROUP')`, [chat]);
    await owner.query("SELECT pg_advisory_xact_lock($1::bigint)", [key]);
    const blockerPid = (await owner.query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
    pending = sendMessage(chat, sender, "Concurrent Chat creation rollback").then(
      (message) => ({ message }),
      (error) => ({ error }),
    );
    const deadline = performance.now() + 4000;
    let waiting: { pid: number; wait_event: string } | undefined;
    while (performance.now() < deadline) {
      await owner.query("SELECT pg_stat_clear_snapshot()");
      const result = await owner.query(
        `SELECT pid,wait_event FROM pg_stat_activity
        WHERE $1::int = ANY(pg_blocking_pids(pid)) AND wait_event_type='Lock'
          AND wait_event='advisory' AND query LIKE '%send_message_with_outbox%'`,
        [blockerPid],
      );
      if (result.rows.length) {
        waiting = result.rows[0];
        break;
      }
    }
    assert.ok(waiting, "Observe real sendMessage SQL waiting after snapshot acquisition");
    await owner.query("COMMIT");
    const outcome = await pending;
    assert.ok(outcome.error instanceof Error);
    assert.equal(
      (outcome.error as { meta?: { driverAdapterError?: { cause?: { originalCode?: string } } } })
        .meta?.driverAdapterError?.cause?.originalCode,
      "P0002",
    );
    // Independent committed view: a callback-only check would miss an autocommit regression.
    const state = (
      await owner.query(
        `SELECT
      (SELECT count(*)::int FROM "Message" WHERE "chatId"=$1) AS messages,
      (SELECT count(*)::int FROM "OutboxEvent" WHERE "chatId"=$1) AS outbox,
      (SELECT count(*)::int FROM "Chat" WHERE id=$1) AS chats`,
        [chat],
      )
    ).rows[0];
    assert.deepEqual(state, { messages: 0, outbox: 0, chats: 1 });
    assert.equal(await redis.zscore(recentChatsKey(sender), chat), null);
    assert.equal(await redis.get(messageVersionKey(chat)), null);
    console.log(
      JSON.stringify({
        kind: "chat-creation-race-check",
        blockerPid,
        senderPid: waiting.pid,
        waitEvent: waiting.wait_event,
        error: outcome.error.message,
        committedView: state,
        ok: true,
      }),
    );
  } finally {
    await owner.query("ROLLBACK").catch(() => undefined);
    await pending;
    if (installed) {
      await owner.query(`DROP TRIGGER IF EXISTS "${gate}" ON "Message"`);
      await owner.query(`DROP FUNCTION "${gate}"()`);
    }
    await owner.query('DELETE FROM "OutboxEvent" WHERE "chatId"=$1', [chat]);
    await owner.query('DELETE FROM "Message" WHERE "chatId"=$1', [chat]);
    await owner.query('DELETE FROM "Chat" WHERE id=$1', [chat]);
    await owner.end();
  }
}

async function concurrentJoinCheck() {
  const { default: pg } = await import("pg");
  const blocker = new pg.Client({ connectionString: process.env.DATABASE_URL });
  const joiningId = randomUUID(),
    sender = randomUUID(),
    existingId = randomUUID(),
    chat = randomUUID();
  const variant = process.env.TASK10_JOIN_VARIANT;
  const send =
    variant === "baseline"
      ? (await import(process.env.TASK10_JOIN_BASELINE_MODULE!)).sendMessage
      : sendMessage;
  let pending: ReturnType<typeof sendMessage> | undefined;
  try {
    await blocker.connect();
    await prisma.user.createMany({
      data: [sender, joiningId, existingId].map((id) => ({
        id,
        username: id,
        email: id + "@example.invalid",
      })),
    });
    await prisma.chat.create({
      data: {
        id: chat,
        type: "GROUP",
        members: { create: [sender, existingId].map((userId) => ({ userId })) },
      },
    });
    await blocker.query("BEGIN");
    await blocker.query('SELECT id FROM "Chat" WHERE id=$1 FOR NO KEY UPDATE', [chat]);
    const pid = (await blocker.query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
    pending = send(chat, sender, "Concurrent join");
    // Observe the actual lock wait using the blocker connection; no sleep/delay.
    const deadline = performance.now() + 4000;
    let waiting: { pid: number; query: string } | undefined;
    while (performance.now() < deadline) {
      await blocker.query("SELECT pg_stat_clear_snapshot()");
      const result = await blocker.query(
        `SELECT pid, query FROM pg_stat_activity
        WHERE $1::int = ANY(pg_blocking_pids(pid)) AND wait_event_type = 'Lock'
          AND (query LIKE '%"Chat"%' OR query LIKE '%send_message_with_outbox%')`,
        [pid],
      );
      if (result.rows.length) {
        waiting = result.rows[0];
        break;
      }
    }
    assert.ok(waiting, "sendMessage must be observed waiting on Chat row lock");
    console.log(
      JSON.stringify({
        kind: "confirmed-lock-wait",
        variant,
        blockerPid: pid,
        senderPid: waiting.pid,
        query: waiting.query,
      }),
    );
    await blocker.query('INSERT INTO "ChatMember" ("chatId", "userId") VALUES ($1,$2)', [
      chat,
      joiningId,
    ]);
    await blocker.query("COMMIT");
    const message = await pending;
    assert.ok(message);
    const member = await prisma.chatMember.findUniqueOrThrow({
      where: { userId_chatId: { userId: joiningId, chatId: chat } },
    });
    const event = await prisma.outboxEvent.findFirstOrThrow({ where: { aggregateId: message.id } });
    const inPayload = (event.payload as { recipientIds: string[] }).recipientIds.includes(
      joiningId,
    );
    const unread = Number((await redis.hget(unreadKey(joiningId), chat)) ?? 0);
    assert.equal(member.unreadCount, variant === "baseline" ? 1 : 0);
    assert.equal(inPayload, variant === "baseline");
    assert.equal(unread, variant === "baseline" ? 1 : 0);
    const existing = await prisma.chatMember.findUniqueOrThrow({
      where: { userId_chatId: { userId: existingId, chatId: chat } },
    });
    assert.equal(existing.unreadCount, 1);
    assert.ok((event.payload as { recipientIds: string[] }).recipientIds.includes(existingId));
    assert.equal(Number((await redis.hget(unreadKey(existingId), chat)) ?? 0), 1);
    assert.equal(
      await redis.zscore(recentChatsKey(joiningId), chat),
      String(message.createdAt.getTime()),
    );
    assert.equal(
      await redis.zscore(recentChatsKey(sender), chat),
      String(message.createdAt.getTime()),
    );
    assert.deepEqual(
      message,
      await prisma.message.findUniqueOrThrow({ where: { id: message.id } }),
    );
    console.log(
      JSON.stringify({
        kind: "concurrent-join-result",
        variant,
        postgresUnreadDelta: member.unreadCount,
        inPayload,
        redisUnreadDelta: unread,
        existingRecipient: { postgresUnreadDelta: 1, inPayload: true, redisUnreadDelta: 1 },
      }),
    );
  } finally {
    await blocker.query("ROLLBACK").catch(() => undefined);
    await pending?.catch(() => undefined);
    await prisma.outboxEvent.deleteMany({ where: { chatId: chat } });
    await prisma.message.deleteMany({ where: { chatId: chat } });
    await prisma.chatMember.deleteMany({ where: { chatId: chat } });
    await prisma.chat.deleteMany({ where: { id: chat } });
    await prisma.user.deleteMany({ where: { id: { in: [sender, joiningId, existingId] } } });
    await redis.del(
      messageVersionKey(chat),
      unreadKey(existingId),
      recentChatsKey(existingId),
      unreadKey(sender),
      unreadKey(joiningId),
      recentChatsKey(sender),
      recentChatsKey(joiningId),
    );
    await blocker.end();
    redis.disconnect();
    redisPublisher.disconnect();
    redisSubscriber.disconnect();
    await prisma.$disconnect();
  }
}

if (process.env.TASK10_JOIN_VARIANT) {
  await concurrentJoinCheck();
  process.exit(0);
}

const chatId = randomUUID();
const senderId = randomUUID();
const recipientId = randomUUID();
const userIds = [senderId, recipientId];
const chatWhere = { id: chatId };
const memberWhere = { userId_chatId: { userId: recipientId, chatId } };
const eventWhere = { payload: { path: ["chatId"], equals: chatId } };
let fixturesCreated = false;

try {
  await prisma.$transaction(async (tx) => {
    await tx.user.createMany({
      data: userIds.map((id) => ({
        id,
        username: `outbox-${id}`,
        email: `outbox-${id}@example.invalid`,
      })),
    });
    await tx.chat.create({
      data: {
        id: chatId,
        type: "DIRECT",
        members: { create: userIds.map((userId) => ({ userId })) },
      },
    });
  });
  fixturesCreated = true;

  const now = performance.now();
  const trace: MessageTrace = {
    requestId: "outbox-phase-check",
    phase: "test.setup",
    started: now,
    phaseStarted: now,
    timings: {},
  };
  const boundaries = new Map<string, number>();
  let phaseStarted = now;
  Object.defineProperty(trace, "phaseStarted", {
    get: () => phaseStarted,
    set: (value: number) => {
      phaseStarted = value;
      boundaries.set(trace.phase, value);
    },
  });
  const message = await sendMessage(chatId, senderId, "Outbox commit check", trace);
  const phases = ["postgres.write"];
  for (const phase of phases)
    assert.ok(Number.isFinite(trace.timings[phase]) && trace.timings[phase] >= 0);
  const sum = phases.reduce((total, phase) => total + trace.timings[phase], 0);
  const formerWriteBoundary =
    boundaries.get("postgres.members-after-commit")! - boundaries.get(phases[0])!;
  assert.ok(Math.abs(sum - formerWriteBoundary) < 1e-6);
  console.log(
    JSON.stringify({
      kind: "postgres-write-check",
      timings: Object.fromEntries(phases.map((p) => [p, trace.timings[p]])),
      sumMs: sum,
      formerWriteBoundaryMs: formerWriteBoundary,
      ok: true,
    }),
  );
  assert.deepEqual(await prisma.message.findUnique({ where: { id: message.id } }), message);
  const [event, ...duplicates] = await prisma.outboxEvent.findMany({
    where: { aggregateId: message.id },
  });
  assert.ok(event);
  assert.equal(duplicates.length, 0);
  assert.equal(event.type, "message.sent");
  assert.equal(event.status, "PENDING");
  assert.equal(event.publishedAt, null);
  assert.deepEqual(event.payload, {
    messageId: message.id,
    chatId,
    senderId,
    createdAt: message.createdAt.toISOString(),
    chatSequence: "1",
    simulatePushFailure: false,
    recipientIds: [recipientId],
    textLength: message.text.length,
    attachmentCount: 0,
  });
  const chatBefore = await prisma.chat.findUniqueOrThrow({ where: chatWhere });
  const memberBefore = await prisma.chatMember.findUniqueOrThrow({ where: memberWhere });
  assert.deepEqual(chatBefore.lastMessageAt, message.createdAt);
  assert.equal(memberBefore.unreadCount, 1);
  console.log("Commit: message, chat, unread count and pending outbox event verified");

  await concurrentChatCreationRollbackCheck(senderId);

  // Fail at implicit COMMIT after the function has written Message + Outbox.
  await prisma.$executeRawUnsafe(`CREATE FUNCTION task10_force_rollback() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF NEW."chatId" = TG_ARGV[0] THEN
        IF NOT EXISTS (SELECT 1 FROM "Message" WHERE id=NEW."aggregateId") THEN
          RAISE EXCEPTION 'Rollback fixture did not observe Message';
        END IF;
        RAISE EXCEPTION 'Force rollback after sendMessage writes';
      END IF;
      RETURN NEW;
    END $$`);
  await prisma.$executeRawUnsafe(`CREATE CONSTRAINT TRIGGER task10_force_rollback
    AFTER INSERT ON "OutboxEvent" DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION task10_force_rollback('${chatId}')`);
  try {
    await assert.rejects(
      sendMessage(chatId, senderId, "Outbox rollback check"),
      /Force rollback after sendMessage writes/,
    );
  } finally {
    await prisma.$executeRawUnsafe('DROP TRIGGER task10_force_rollback ON "OutboxEvent"');
    await prisma.$executeRawUnsafe("DROP FUNCTION task10_force_rollback()");
  }

  assert.deepEqual(await prisma.message.findMany({ where: { chatId } }), [message]);
  assert.deepEqual(await prisma.outboxEvent.findMany({ where: eventWhere }), [event]);
  assert.deepEqual(await prisma.chat.findUnique({ where: chatWhere }), chatBefore);
  assert.deepEqual(await prisma.chatMember.findUnique({ where: memberWhere }), memberBefore);
  console.log("Rollback: all four PostgreSQL writes reverted");

  assert.deepEqual(event.sourceCreatedAt, message.createdAt);
  assert.match(event.id, /^[0-9a-f-]{36}$/);
  assert.ok(event.createdAt instanceof Date);

  await prisma.chatMember.delete({ where: memberWhere });
  const empty = await sendMessage(chatId, senderId, "No recipients");
  const emptyEvents = await prisma.outboxEvent.findMany({ where: { aggregateId: empty.id } });
  assert.equal(emptyEvents.length, 1);
  assert.deepEqual((emptyEvents[0].payload as { recipientIds: string[] }).recipientIds, []);
  await prisma.chatMember.create({ data: { chatId, userId: recipientId } });
  console.log("Empty recipients: exactly one Outbox event with recipientIds []");

  const beforeConcurrent = await prisma.chat.findUniqueOrThrow({ where: chatWhere });
  const concurrent = await Promise.all([
    sendMessage(chatId, senderId, "Concurrent A"),
    sendMessage(chatId, senderId, "Concurrent B"),
  ]);
  const concurrentEvents = await prisma.outboxEvent.findMany({
    where: { aggregateId: { in: concurrent.map(({ id }) => id) } },
    orderBy: { chatSequence: "asc" },
  });
  assert.deepEqual(
    concurrentEvents.map(({ chatSequence }) => chatSequence),
    [beforeConcurrent.messageSequence + 1n, beforeConcurrent.messageSequence + 2n],
  );
  for (const row of concurrentEvents) {
    const source = concurrent.find(({ id }) => id === row.aggregateId)!;
    assert.deepEqual(row.payload, {
      messageId: source.id,
      chatId,
      senderId,
      createdAt: source.createdAt.toISOString(),
      chatSequence: row.chatSequence!.toString(),
      recipientIds: [recipientId],
      simulatePushFailure: false,
      textLength: source.text.length,
      attachmentCount: 0,
    });
    assert.deepEqual(row.sourceCreatedAt, source.createdAt);
    assert.equal(row.status, "PENDING");
    assert.equal(row.publishedAt, null);
  }
  assert.equal((await prisma.chatMember.findUniqueOrThrow({ where: memberWhere })).unreadCount, 2);
  assert.equal(
    (
      await prisma.chatMember.findUniqueOrThrow({
        where: { userId_chatId: { userId: senderId, chatId } },
      })
    ).unreadCount,
    0,
  );
  console.log(
    "Concurrent sends: consecutive bigint sequences, two atomic Message/Outbox pairs, unread +2",
  );

  const beforeFailure = {
    chat: await prisma.chat.findUniqueOrThrow({ where: chatWhere }),
    members: await prisma.chatMember.findMany({ where: { chatId }, orderBy: { userId: "asc" } }),
    messages: await prisma.message.count({ where: { chatId } }),
    outbox: await prisma.outboxEvent.count({ where: { chatId } }),
  };
  // chatId is generated locally by randomUUID; only the isolated test DB is used.
  await prisma.$executeRawUnsafe(`ALTER TABLE "OutboxEvent" ADD CONSTRAINT task10_outbox_insert_failure
    CHECK ("chatId" IS DISTINCT FROM '${chatId}') NOT VALID`);
  try {
    await assert.rejects(
      sendMessage(chatId, senderId, "Insert must fail"),
      /task10_outbox_insert_failure/,
    );
  } finally {
    await prisma.$executeRawUnsafe(
      'ALTER TABLE "OutboxEvent" DROP CONSTRAINT task10_outbox_insert_failure',
    );
  }
  assert.deepEqual(await prisma.chat.findUniqueOrThrow({ where: chatWhere }), beforeFailure.chat);
  assert.deepEqual(
    await prisma.chatMember.findMany({ where: { chatId }, orderBy: { userId: "asc" } }),
    beforeFailure.members,
  );
  assert.equal(await prisma.message.count({ where: { chatId } }), beforeFailure.messages);
  assert.equal(await prisma.outboxEvent.count({ where: { chatId } }), beforeFailure.outbox);
  console.log(
    "Outbox INSERT constraint failure: Message, sequence, lastMessageAt and unread all rolled back",
  );
  await prisma.$executeRawUnsafe(`CREATE FUNCTION task10_attachment_fixture() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN NEW.attachments := '[{"name":"example.txt","size":3}]'::jsonb; RETURN NEW; END $$`);
  await prisma.$executeRawUnsafe(`CREATE TRIGGER task10_attachment_fixture BEFORE INSERT ON "Message"
    FOR EACH ROW EXECUTE FUNCTION task10_attachment_fixture()`);
  try {
    const text = "!fail attachment 😀";
    const previousShape = await prisma.message.create({ data: { chatId, senderId, text } });
    const raw = await sendMessage(chatId, senderId, text);
    assert.deepEqual(raw, await prisma.message.findUniqueOrThrow({ where: { id: raw.id } }));
    assert.deepEqual(raw, { ...previousShape, id: raw.id, createdAt: raw.createdAt });
    assert.ok(raw.createdAt instanceof Date);
    assert.match(raw.id, /^[0-9a-f-]{36}$/);
    const outbox = await prisma.outboxEvent.findFirstOrThrow({ where: { aggregateId: raw.id } });
    assert.equal((outbox.payload as { attachmentCount: number }).attachmentCount, 1);
    assert.equal((outbox.payload as { textLength: number }).textLength, text.length);
    assert.equal((outbox.payload as { simulatePushFailure: boolean }).simulatePushFailure, true);
    assert.deepEqual(outbox.sourceCreatedAt, raw.createdAt);
    console.log(
      "Raw return equals Prisma Message shape and persisted row: attachment JSON, Dates, nulls, boolean, UUID; UTF16 length and !fail payload preserved",
    );
  } finally {
    await prisma.$executeRawUnsafe('DROP TRIGGER task10_attachment_fixture ON "Message"');
    await prisma.$executeRawUnsafe("DROP FUNCTION task10_attachment_fixture()");
  }
} finally {
  try {
    if (fixturesCreated) {
      await prisma.$transaction([
        prisma.outboxEvent.deleteMany({ where: eventWhere }),
        prisma.message.deleteMany({ where: { chatId } }),
        prisma.chatMember.deleteMany({ where: { chatId } }),
        prisma.chat.delete({ where: chatWhere }),
        prisma.user.deleteMany({ where: { id: { in: userIds } } }),
      ]);
      await redis.del(
        messageVersionKey(chatId),
        ...userIds.map(unreadKey),
        ...userIds.map(recentChatsKey),
      );
    }
  } finally {
    redis.disconnect();
    redisPublisher.disconnect();
    redisSubscriber.disconnect();
    await prisma.$disconnect();
  }
}
