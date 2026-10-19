-- Converts a version 1 PgBus schema (the old setup.sql) to version 2, in place, keeping every row.
-- Run it through pgbus.schema.migrate() (or `python -m pgbus.schema migrate DSN`), which wraps it in one
-- transaction. Stop every host and producer first: the ALTERs take exclusive locks on the pgbus tables.
--
-- Version 1 stored naive TIMESTAMP values. They are read as times in the TimeZone setting of the session
-- that runs the migration, which must therefore match the TimeZone the producers and hosts used (by default
-- the server's). See docs/MIGRATION.md.

CREATE TABLE pgbus.schema_version(
     version INT PRIMARY KEY
    ,applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- registration: routing metadata only, plus the retry policy columns. handler_function survives, informational
-- only, as handler_name (see Registry.from_database()); migrate_v2_to_v3.sql widens it to VARCHAR(255).
ALTER TABLE pgbus.registration RENAME COLUMN handler_function TO handler_name;
ALTER TABLE pgbus.registration ALTER COLUMN handler_name DROP NOT NULL;
ALTER TABLE pgbus.registration ALTER COLUMN keep_log SET DEFAULT FALSE;
ALTER TABLE pgbus.registration ADD COLUMN IF NOT EXISTS max_attempts INT;
ALTER TABLE pgbus.registration ADD COLUMN IF NOT EXISTS backoff_base_seconds DOUBLE PRECISION;
ALTER TABLE pgbus.registration ADD COLUMN IF NOT EXISTS backoff_factor DOUBLE PRECISION;
ALTER TABLE pgbus.registration ADD COLUMN IF NOT EXISTS max_backoff_seconds DOUBLE PRECISION;
ALTER TABLE pgbus.registration ALTER COLUMN inserted_at SET DEFAULT now();
ALTER TABLE pgbus.registration ALTER COLUMN updated_at SET DEFAULT now();
CREATE INDEX IF NOT EXISTS registration_topic_name_idx ON pgbus.registration(topic_name) WHERE topic_name IS NOT NULL;

-- message
DROP INDEX IF EXISTS pgbus.message_queue_name_idx;
ALTER TABLE pgbus.message
     ALTER COLUMN key TYPE UUID USING key::uuid
    ,ALTER COLUMN scheduled_at TYPE TIMESTAMPTZ USING scheduled_at::timestamptz
    ,ALTER COLUMN scheduled_at SET DEFAULT now()
    ,ADD COLUMN payload_hash BYTEA
    ,ADD COLUMN deduplicate BOOLEAN NOT NULL DEFAULT FALSE
    ,ADD COLUMN enqueued_at TIMESTAMPTZ
    ,ADD COLUMN attempts INT NOT NULL DEFAULT 0
    ,ADD COLUMN locked_until TIMESTAMPTZ
    ,ADD COLUMN first_failed_at TIMESTAMPTZ
    ,DROP COLUMN dequeued_at;

-- enqueued_at comes from the UUIDv7 key (its first 48 bits are Unix milliseconds); any other key version
-- falls back to scheduled_at.
UPDATE pgbus.message
SET payload_hash = sha256(convert_to(payload, 'UTF8'))
   ,enqueued_at = CASE WHEN substr(key::text, 15, 1) = '7'
                       THEN to_timestamp(('x' || substr(replace(key::text, '-', ''), 1, 12))::bit(48)::bigint
                                         / 1000.0)
                       ELSE scheduled_at END;

-- Duplicate prevention for the queued rows of registrations that prevent duplicates. Version 1 checked for
-- duplicates without a lock, so identical rows may exist; only the oldest of each group takes part.
UPDATE pgbus.message m
SET deduplicate = TRUE
FROM (SELECT key, row_number() OVER (PARTITION BY queue_name, message_type, payload_hash ORDER BY key) AS rn
      FROM pgbus.message) ranked,
     pgbus.registration r
WHERE m.key = ranked.key
  AND ranked.rn = 1
  AND r.queue_name = m.queue_name
  AND r.message_type = m.message_type
  AND r.prevent_duplication;

ALTER TABLE pgbus.message
     ALTER COLUMN payload_hash SET NOT NULL
    ,ALTER COLUMN enqueued_at SET NOT NULL
    ,ALTER COLUMN enqueued_at SET DEFAULT now();

ALTER TABLE pgbus.message SET (fillfactor = 70,
                               autovacuum_vacuum_scale_factor = 0,
                               autovacuum_vacuum_threshold = 500,
                               autovacuum_analyze_scale_factor = 0,
                               autovacuum_analyze_threshold = 500,
                               autovacuum_vacuum_cost_delay = 2);

CREATE INDEX message_queue_priority_key_idx ON pgbus.message(queue_name, priority DESC, key);
CREATE INDEX message_queue_scheduled_at_idx ON pgbus.message(queue_name, scheduled_at);
CREATE UNIQUE INDEX message_dedup_idx ON pgbus.message(queue_name, message_type, payload_hash) WHERE deduplicate;

-- dead_letter: version 1 gave every dead letter a fresh key, so the keys are unique and become the primary key.
ALTER TABLE pgbus.dead_letter
     ALTER COLUMN key TYPE UUID USING key::uuid
    ,ALTER COLUMN scheduled_at TYPE TIMESTAMPTZ USING scheduled_at::timestamptz
    ,ALTER COLUMN dequeued_at TYPE TIMESTAMPTZ USING dequeued_at::timestamptz
    ,ALTER COLUMN dequeued_at DROP NOT NULL
    ,ALTER COLUMN captured_at TYPE TIMESTAMPTZ USING captured_at::timestamptz
    ,ALTER COLUMN captured_at SET DEFAULT now()
    ,ADD COLUMN enqueued_at TIMESTAMPTZ
    ,ADD COLUMN attempts INT NOT NULL DEFAULT 0
    ,ADD COLUMN first_failed_at TIMESTAMPTZ
    ,ADD PRIMARY KEY (key);
ALTER TABLE pgbus.dead_letter RENAME COLUMN error TO last_error;
CREATE INDEX dead_letter_queue_name_captured_at_idx ON pgbus.dead_letter(queue_name, captured_at);

-- message_log
ALTER TABLE pgbus.message_log
     ALTER COLUMN key TYPE UUID USING key::uuid
    ,ALTER COLUMN scheduled_at TYPE TIMESTAMPTZ USING scheduled_at::timestamptz
    ,ALTER COLUMN scheduled_at DROP NOT NULL
    ,ALTER COLUMN dequeued_at TYPE TIMESTAMPTZ USING dequeued_at::timestamptz
    ,ALTER COLUMN dequeued_at DROP NOT NULL
    ,ALTER COLUMN processed_at TYPE TIMESTAMPTZ USING processed_at::timestamptz
    ,ALTER COLUMN processed_at SET DEFAULT now()
    ,ADD COLUMN attempts INT
    ,ADD COLUMN enqueued_at TIMESTAMPTZ
    ,ADD COLUMN id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY;
CREATE INDEX IF NOT EXISTS message_log_correlation_key_idx ON pgbus.message_log(correlation_key);
CREATE INDEX message_log_processed_at_idx ON pgbus.message_log(processed_at);
CREATE INDEX message_log_key_idx ON pgbus.message_log(key);

INSERT INTO pgbus.schema_version(version) VALUES (2);
