-- sendMessage writes UTC ISO timestamps with millisecond precision.
-- Invalid/missing source timestamps stay NULL and make Replay fail closed.
CREATE FUNCTION outbox_source_created_at(payload JSONB)
RETURNS TIMESTAMP(3)
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
  value TEXT := payload ->> 'createdAt';
BEGIN
  IF jsonb_typeof(payload -> 'createdAt') <> 'string'
     OR value IS NULL
     OR value !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z$' THEN
    RETURN NULL;
  END IF;
  RETURN substring(value FROM 1 FOR 23)::TIMESTAMP(3);
EXCEPTION WHEN invalid_datetime_format OR datetime_field_overflow THEN
  RETURN NULL;
END;
$$;

ALTER TABLE "OutboxEvent"
ADD COLUMN "sourceCreatedAt" TIMESTAMP(3)
GENERATED ALWAYS AS (outbox_source_created_at(payload)) STORED;

CREATE INDEX "OutboxEvent_type_sourceCreatedAt_id_idx"
ON "OutboxEvent" (type, "sourceCreatedAt", id);
DROP INDEX "OutboxEvent_type_createdAt_id_idx";
