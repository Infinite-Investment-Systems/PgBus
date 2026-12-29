-- Converts a version 2 PgBus schema to version 3, in place. Additive only: a nullable column on pgbus.registration
-- and the SQL producer functions. Run it through pgbus.schema.migrate() (or `python -m pgbus.schema migrate DSN`),
-- which wraps it in one transaction. It is safe to run while hosts and producers are running: the ALTER holds an
-- exclusive lock on pgbus.registration for a moment and touches no other table.

-- A database migrated from version 1 by an older migrate_v1_to_v2.sql has no handler_name; one migrated by the
-- current one has the renamed handler_function column, VARCHAR(128).
ALTER TABLE pgbus.registration ADD COLUMN IF NOT EXISTS handler_name VARCHAR(255);
ALTER TABLE pgbus.registration ALTER COLUMN handler_name TYPE VARCHAR(255);

-- The SQL producer API: pgbus.uuid7(), pgbus.send() and pgbus.notify(), for pg_cron jobs, triggers and producers
-- in other languages. See "Sending from SQL" in docs/OPERATIONS.md.

-- A UUIDv7 (RFC 9562): 48 bits of Unix milliseconds from the server clock, then random bits. The random bits come
-- from pgcrypto's gen_random_bytes() when pgcrypto is installed when this function is created, else from
-- gen_random_uuid() (core since PostgreSQL 13). Either way keys are ordered by millisecond only: keys made in the
-- same millisecond are in random order among themselves, and keys made here and by Python producers interleave by
-- their own clocks.
DO $install$
DECLARE
    pgcrypto_schema text;
    random_bytes text;
BEGIN
    SELECT n.nspname INTO pgcrypto_schema
    FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pgcrypto';
    IF pgcrypto_schema IS NOT NULL THEN
        -- 16 random bytes: set the version (0111) and variant (10) bits.
        random_bytes := format('set_bit(set_bit(set_bit(set_bit(%I.gen_random_bytes(16), 55, 0), 54, 1), 71, 1), 70, 0)',
                               pgcrypto_schema);
    ELSE
        -- A version 4 UUID already has variant 10 and version 0100; uuid7() turns the version into 0111.
        random_bytes := 'uuid_send(gen_random_uuid())';
    END IF;
    EXECUTE format($create$
        CREATE OR REPLACE FUNCTION pgbus.uuid7() RETURNS uuid
        LANGUAGE sql VOLATILE PARALLEL SAFE
        AS $body$
            SELECT encode(set_bit(set_bit(overlay(%s
                                                  PLACING substring(int8send(floor(EXTRACT(EPOCH FROM clock_timestamp())
                                                                                   * 1000)::bigint) FROM 3)
                                                  FROM 1 FOR 6),
                                          52, 1), 53, 1),
                          'hex')::uuid
        $body$$create$, random_bytes);
END
$install$;

-- Wake the hosts consuming `queue_name` (for callers that batch sends, or that sent a delayed message).
CREATE FUNCTION pgbus.notify(queue_name text) RETURNS void
LANGUAGE sql VOLATILE
AS $$ SELECT pg_notify(queue_name, '') $$;

-- Send a message as Bus.send() does: the registration must exist, duplicate prevention follows its
-- prevent_duplication flag, and the queue is notified when the message is due now. Returns the new key, or NULL
-- when duplicate prevention dropped the message. The NOTIFY is queued in the caller's transaction and sent when it
-- commits; with notify_mode "off" on the hosts nothing listens for it, and hosts find messages by polling.
CREATE FUNCTION pgbus.send(queue_name text,
                           message_type text,
                           payload text,
                           priority int DEFAULT 0,
                           correlation_key text DEFAULT NULL,
                           delay interval DEFAULT '0') RETURNS uuid
LANGUAGE plpgsql VOLATILE
AS $$
#variable_conflict use_column
DECLARE
    dedup boolean;
    new_key uuid;
BEGIN
    IF send.payload IS NULL THEN
        RAISE EXCEPTION 'pgbus.send: payload must not be NULL' USING ERRCODE = 'null_value_not_allowed';
    END IF;
    IF send.delay IS NULL OR send.delay < interval '0' THEN
        RAISE EXCEPTION 'pgbus.send: delay must not be NULL or negative' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT r.prevent_duplication INTO dedup
    FROM pgbus.registration r
    WHERE r.queue_name = send.queue_name AND r.message_type = send.message_type;
    IF NOT FOUND THEN
        RAISE EXCEPTION '%@% is not registered in pgbus.registration', send.message_type, send.queue_name
            USING ERRCODE = 'no_data_found',
                  HINT = 'Start a host that registers the handler, or insert the registration row.';
    END IF;
    INSERT INTO pgbus.message AS m(key, queue_name, message_type, payload, payload_hash, deduplicate, priority,
                                   correlation_key, scheduled_at)
    VALUES (pgbus.uuid7(), send.queue_name, send.message_type, send.payload,
            sha256(convert_to(send.payload, 'UTF8')), dedup, COALESCE(send.priority, 0), send.correlation_key,
            STATEMENT_TIMESTAMP() + send.delay)
    ON CONFLICT (queue_name, message_type, payload_hash) WHERE deduplicate DO NOTHING
    RETURNING m.key INTO new_key;
    IF new_key IS NOT NULL AND send.delay <= interval '0' THEN
        PERFORM pg_notify(send.queue_name, '');
    END IF;
    RETURN new_key;
END
$$;

INSERT INTO pgbus.schema_version(version) VALUES (3);
