CREATE FUNCTION public.send_message_with_outbox(p_message_id text,p_chat_id text,p_sender_id text,p_text text,p_outbox_id text,p_simulate boolean,p_text_length integer)
 RETURNS TABLE ("id" text,"chatId" text,"senderId" text,"text" text,"createdAt" timestamp(3) without time zone,"attachments" jsonb,"editedAt" timestamp(3) without time zone,"isRead" boolean,"recipientIds" jsonb) LANGUAGE plpgsql VOLATILE AS $fn$
 DECLARE v_result record;
 BEGIN

      WITH inserted AS (
        INSERT INTO "Message" ("id", "chatId", "senderId", "text")
        VALUES (p_message_id, p_chat_id, p_sender_id, p_text)
        RETURNING *
      ), sequenced AS (
        UPDATE "Chat" c
        SET "lastMessageAt" = m."createdAt", "messageSequence" = c."messageSequence" + 1
        FROM inserted m WHERE c.id = m."chatId"
        RETURNING c.id, c."messageSequence"
      ), recipients AS (
        UPDATE "ChatMember" cm SET "unreadCount" = cm."unreadCount" + 1
        FROM sequenced c, inserted m
        WHERE cm."chatId" = c.id AND cm."userId" <> m."senderId"
        RETURNING cm."userId"
      ), outboxed AS (
        INSERT INTO "OutboxEvent" ("id", "type", "aggregateId", "chatId", "chatSequence", "payload")
        SELECT p_outbox_id, 'message.sent', m.id, m."chatId", c."messageSequence",
          jsonb_build_object(
            'messageId', m.id, 'chatId', m."chatId",
            'chatSequence', c."messageSequence"::text, 'senderId', m."senderId",
            'createdAt', to_char(m."createdAt", 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
            'recipientIds', (SELECT COALESCE(jsonb_agg("userId"), '[]'::jsonb) FROM recipients),
            'simulatePushFailure', p_simulate::boolean,
            'textLength', p_text_length::integer,
            'attachmentCount', CASE WHEN jsonb_typeof(m.attachments) = 'array'
              THEN jsonb_array_length(m.attachments) ELSE 0 END
          )
        FROM inserted m JOIN sequenced c ON c.id = m."chatId"
        RETURNING "aggregateId", "payload"
      )
      SELECT m.*, o.payload -> 'recipientIds' AS "recipientIds" INTO STRICT v_result
      FROM inserted m JOIN outboxed o ON o."aggregateId" = m.id
    ;
 RETURN QUERY SELECT v_result."id",v_result."chatId",v_result."senderId",v_result."text",v_result."createdAt",v_result."attachments",v_result."editedAt",v_result."isRead",v_result."recipientIds";
 END $fn$;
