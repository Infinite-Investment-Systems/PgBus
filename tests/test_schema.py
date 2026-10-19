"""Schema v3, the version check, the v1-to-v3 and v2-to-v3 migrations and the SQL producer API."""

import asyncio
import datetime
import hashlib
import pathlib
import subprocess
import sys
import urllib.parse
import uuid

import asyncpg
import pytest
import uuid6

from pgbus import Bus, HostSettings, SchemaVersionMismatch, schema
from tests import handlers
from tests.conftest import POSTGRES_URL, count, new_host, register, registration, running_host, wait_until

V1_SQL = (pathlib.Path(__file__).parent / "fixtures" / "setup_v1.sql").read_text()
# The historical version 2 schema, as 1.0.0a1 created it.
V2_SQL = schema.sql("v2.sql")


@pytest.fixture
async def make_database():
    """Factory for new, empty databases; every one is dropped after the test."""
    admin = await asyncpg.connect(POSTGRES_URL)
    names = []

    async def make() -> str:
        name = f"pgbus_test_{uuid.uuid4().hex[:12]}"
        try:
            await admin.execute(f'CREATE DATABASE "{name}"')
        except asyncpg.InsufficientPrivilegeError:
            pytest.skip("the test role cannot create databases")
        names.append(name)
        parts = urllib.parse.urlsplit(POSTGRES_URL)
        return urllib.parse.urlunsplit(parts._replace(path="/" + name))

    try:
        yield make
    finally:
        for name in names:
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await admin.close()


@pytest.fixture
async def scratch_dsn(make_database):
    return await make_database()


async def test_schema_is_version_3(db):
    assert await schema.current_version(db) == schema.SCHEMA_VERSION == 3


async def test_message_table_shape(db):
    types = {
        r["column_name"]: r["data_type"]
        for r in await db.fetch(
            """SELECT column_name, data_type FROM information_schema.columns
           WHERE table_schema = 'pgbus' AND table_name = 'message'"""
        )
    }
    assert types["key"] == "uuid"
    assert types["payload_hash"] == "bytea"
    assert types["attempts"] == "integer"
    for column in ("enqueued_at", "scheduled_at", "locked_until", "first_failed_at"):
        assert types[column] == "timestamp with time zone"
    assert "dequeued_at" not in types and "headers" not in types

    options = await db.fetchval("SELECT reloptions FROM pg_class WHERE oid = 'pgbus.message'::regclass")
    assert set(options) >= {
        "fillfactor=70",
        "autovacuum_vacuum_scale_factor=0",
        "autovacuum_vacuum_threshold=500",
        "autovacuum_analyze_scale_factor=0",
        "autovacuum_analyze_threshold=500",
        "autovacuum_vacuum_cost_delay=2",
    }

    indexes = {
        r["indexname"]: r["indexdef"]
        for r in await db.fetch(
            "SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = 'pgbus' AND tablename = 'message'"
        )
    }
    assert "(queue_name, priority DESC, key)" in indexes["message_queue_priority_key_idx"]
    assert "(queue_name, scheduled_at)" in indexes["message_queue_scheduled_at_idx"]
    assert "UNIQUE" in indexes["message_dedup_idx"]
    # Lease updates stay heap-only: neither lease column is indexed or part of an index predicate.
    for definition in indexes.values():
        assert "attempts" not in definition and "locked_until" not in definition


async def test_timestamps_are_timestamptz_everywhere(db):
    naive = await db.fetch(
        """SELECT table_name, column_name FROM information_schema.columns
           WHERE table_schema = 'pgbus' AND data_type = 'timestamp without time zone'"""
    )
    assert naive == []


async def test_dead_letter_keeps_the_message_key(bus, db, prefix, settings):
    queue = prefix + "dlkey"
    await register(bus, registration(queue, "no_retry_handler"))
    await bus.send(queue, "msg", payload="x", correlation_key="c-1")
    key = await db.fetchval("SELECT key FROM pgbus.message WHERE queue_name = $1", queue)

    async with running_host(bus, db, [queue], settings):
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    row = await db.fetchrow(
        """SELECT d.key, d.attempts, d.last_error, d.first_failed_at, d.enqueued_at, l.id
           FROM pgbus.dead_letter d JOIN pgbus.message_log l ON l.key = d.key
           WHERE d.queue_name = $1""",
        queue,
    )
    assert row["key"] == key
    assert row["attempts"] == 1 and "NoRetry" in row["last_error"]
    assert row["first_failed_at"] is not None and row["enqueued_at"] is not None


async def test_requeue_dead_letters(bus, db, prefix, settings):
    queue = prefix + "requeue"
    await register(bus, registration(queue, "no_retry_handler"))
    for payload in ("a", "b"):
        await bus.send(queue, "msg", payload=payload)
    async with running_host(bus, db, [queue], settings):
        assert await wait_until(lambda: count(db, "dead_letter", queue, expected=2))

    with pytest.raises(ValueError):
        await bus.requeue_dead_letters()
    keys = [
        r["key"] for r in await db.fetch("SELECT key FROM pgbus.dead_letter WHERE queue_name = $1 ORDER BY key", queue)
    ]

    assert await bus.requeue_dead_letters(keys=[keys[0]]) == 1
    assert await bus.requeue_dead_letters(queue_name=queue, limit=5) == 1
    rows = await db.fetch(
        "SELECT key, attempts, scheduled_at <= now() AS due FROM pgbus.message WHERE queue_name = $1 ORDER BY key",
        queue,
    )
    assert [r["key"] for r in rows] == keys  # the original keys come back
    assert all(r["attempts"] == 0 and r["due"] for r in rows)
    assert await count(db, "dead_letter", queue) == 0


async def test_parallel_sends_of_one_payload_insert_one_row(bus, db, prefix):
    """P1-5: duplicate prevention is atomic, so concurrent senders cannot both pass the check."""
    queue = prefix + "dupconc"
    await register(bus, registration(queue, "ok_handler", prevent_duplication=True))
    await bus.send(queue, "msg", payload="warm-up")  # loads the registration cache before the race

    results = await asyncio.gather(*(bus.send(queue, "msg", payload="same") for _ in range(20)))

    assert sorted(results) == [False] * 19 + [True]
    assert (
        await db.fetchval("SELECT count(*) FROM pgbus.message WHERE queue_name = $1 AND payload = 'same'", queue) == 1
    )


async def test_ensure_creates_the_schema_on_an_empty_database(scratch_dsn):
    conn = await asyncpg.connect(scratch_dsn)
    try:
        assert await schema.current_version(conn) is None
        with pytest.raises(SchemaVersionMismatch, match="no pgbus schema"):
            await schema.check(conn)
        await schema.ensure(conn)
        await schema.ensure(conn)  # idempotent
        assert await schema.current_version(conn) == 3
    finally:
        await conn.close()


async def test_bus_and_host_refuse_a_version_1_schema(scratch_dsn):
    conn = await asyncpg.connect(scratch_dsn)
    try:
        await conn.execute(V1_SQL)
        with pytest.raises(SchemaVersionMismatch, match="version 1"):
            await schema.ensure(conn)
    finally:
        await conn.close()

    with pytest.raises(SchemaVersionMismatch, match="pgbus.schema migrate"):
        await Bus.from_connection_string(scratch_dsn)

    bus = await Bus.from_connection_string(scratch_dsn, check_schema=False)
    try:
        host = new_host(bus)
        host.register("q", "t", handlers.ok_handler)
        with pytest.raises(SchemaVersionMismatch):
            await host.start()
    finally:
        await bus.close()


async def test_migration_converts_a_populated_version_1_database(scratch_dsn, make_database, db, settings):
    """The old setup.sql plus rows written the way version 1 wrote them, migrated by the command-line entry."""
    conn = await asyncpg.connect(scratch_dsn)
    try:
        await conn.execute(V1_SQL)
        await conn.execute(
            """INSERT INTO pgbus.registration(queue_name, message_type, handler_function, prevent_duplication,
                                              keep_log)
               VALUES ('orders', 'created', 'old.module.handler', TRUE, TRUE),
                      ('orders', 'loose', 'old.module.handler', FALSE, FALSE)"""
        )
        k1, k2, k3, k4 = (str(uuid6.uuid7()) for _ in range(4))
        # Two identical pending rows (the old racy duplicate check let that happen) and one without dedup.
        await conn.execute(
            """INSERT INTO pgbus.message(key, queue_name, message_type, payload, priority, scheduled_at)
               VALUES ($1, 'orders', 'created', 'p1', 0, LOCALTIMESTAMP),
                      ($2, 'orders', 'created', 'p1', 0, LOCALTIMESTAMP),
                      ($3, 'orders', 'loose', 'p1', 5, LOCALTIMESTAMP + interval '1 hour')""",
            k1,
            k2,
            k3,
        )
        await conn.execute(
            """INSERT INTO pgbus.dead_letter(key, queue_name, message_type, payload, error, dequeued_at)
               VALUES ($1, 'orders', 'created', 'dead', 'Traceback: boom', LOCALTIMESTAMP)""",
            k4,
        )
        await conn.execute(
            """INSERT INTO pgbus.message_log(key, queue_name, message_type, payload, scheduled_at, dequeued_at,
                                             correlation_key)
               VALUES ($1, 'orders', 'created', 'done', LOCALTIMESTAMP, LOCALTIMESTAMP, 'corr')""",
            k1,
        )
        local_now = await conn.fetchval("SELECT LOCALTIMESTAMP")
    finally:
        await conn.close()

    result = await asyncio.to_thread(
        subprocess.run,
        [sys.executable, "-m", "pgbus.schema", "migrate", scratch_dsn],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert "migrated from version 1 to 3" in result.stdout

    conn = await asyncpg.connect(scratch_dsn)
    try:
        assert await schema.current_version(conn) == 3
        rows = {str(r["key"]): r for r in await conn.fetch("SELECT * FROM pgbus.message")}
        assert set(rows) == {k1, k2, k3}
        assert rows[k1]["payload_hash"] == hashlib.sha256(b"p1").digest()
        assert [rows[k]["deduplicate"] for k in (k1, k2, k3)] == [True, False, False]
        assert rows[k3]["priority"] == 5 and rows[k3]["attempts"] == 0 and rows[k3]["locked_until"] is None
        # Naive timestamps were read in the session time zone, so the instant is preserved.
        session_now = await conn.fetchval("SELECT $1::timestamp::timestamptz", local_now)
        assert abs(rows[k1]["scheduled_at"] - session_now) < datetime.timedelta(seconds=5)
        # enqueued_at comes from the UUIDv7 key.
        assert abs(rows[k1]["enqueued_at"] - datetime.datetime.now(datetime.timezone.utc)) < datetime.timedelta(
            minutes=5
        )

        dead = await conn.fetchrow("SELECT * FROM pgbus.dead_letter")
        assert (str(dead["key"]), dead["last_error"], dead["attempts"]) == (k4, "Traceback: boom", 0)
        log = await conn.fetchrow("SELECT * FROM pgbus.message_log")
        assert str(log["key"]) == k1 and log["id"] == 1 and log["correlation_key"] == "corr"
        columns = {
            r["column_name"]
            for r in await conn.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'pgbus' AND table_name = 'registration'"
            )
        }
        assert "handler_function" not in columns and "max_attempts" in columns
        # handler_function survives as handler_name, informational, and no longer required.
        names = await conn.fetch("SELECT message_type, handler_name FROM pgbus.registration ORDER BY 1")
        assert [tuple(r) for r in names] == [("created", "old.module.handler"), ("loose", "old.module.handler")]

        # The migrated database has the same shape as a freshly created one.
        assert await _shape(conn) == await _fresh_shape(await make_database())

        # Migrating again is a no-op.
        assert await schema.migrate(conn) == 3
    finally:
        await conn.close()

    # And it works: the migrated duplicate-prevention index rejects a third "p1", and a host consumes the
    # migrated rows that are due.
    bus = await Bus.from_connection_string(scratch_dsn)
    try:
        assert await bus.send("orders", "created", payload="p1") is False
        assert await bus.send("orders", "created", payload="p2") is True
        await register(
            bus,
            registration("orders", "ok_handler", message_type="created"),
            registration("orders", "ok_handler", message_type="loose"),
        )
        async with running_host(bus, db, ["orders"], settings):
            assert await wait_until(lambda: _remaining(bus, 1))
        assert sorted(handlers.CALLS["orders"]) == ["p1", "p1", "p2"]
    finally:
        handlers.CALLS.pop("orders", None)
        await bus.close()


async def _remaining(bus, expected) -> bool:
    return await bus.pool.fetchval("SELECT count(*) FROM pgbus.message") == expected


async def _shape(conn) -> tuple:
    columns = await conn.fetch(
        """SELECT table_name, column_name, data_type, is_nullable, column_default IS NOT NULL AS has_default
           FROM information_schema.columns WHERE table_schema = 'pgbus'
           ORDER BY table_name, column_name"""
    )
    indexes = await conn.fetch(
        """SELECT tablename, regexp_replace(indexdef, 'INDEX \\S+ ON', 'INDEX ON') AS definition
           FROM pg_indexes WHERE schemaname = 'pgbus' ORDER BY 1, 2"""
    )
    options = await conn.fetch(
        """SELECT relname, reloptions FROM pg_class
           WHERE relnamespace = 'pgbus'::regnamespace AND relkind = 'r' ORDER BY relname"""
    )
    functions = await conn.fetch(
        """SELECT p.oid::regprocedure::text, pg_get_function_result(p.oid), pg_get_function_arguments(p.oid),
                  regexp_replace(p.prosrc, '\\s+', ' ', 'g')
           FROM pg_proc p WHERE p.pronamespace = 'pgbus'::regnamespace ORDER BY 1"""
    )
    assert len(columns) > 40 and len(indexes) > 10 and len(functions) == 3
    return (
        [tuple(r) for r in columns],
        [tuple(r) for r in indexes],
        [tuple(r) for r in options],
        [tuple(r) for r in functions],
    )


async def _fresh_shape(dsn: str) -> tuple:
    """The shape of the schema that v3.sql creates on an empty database."""
    conn = await asyncpg.connect(dsn)
    try:
        await schema.ensure(conn)
        return await _shape(conn)
    finally:
        await conn.close()


async def test_migration_converts_a_populated_version_2_database(scratch_dsn, make_database):
    """v2 (as 1.0.0a1 created it) to v3 is additive: every row stays, the new column is NULL."""
    conn = await asyncpg.connect(scratch_dsn)
    try:
        await conn.execute(V2_SQL)
        await conn.execute(
            """INSERT INTO pgbus.registration(queue_name, message_type, prevent_duplication)
               VALUES ('orders', 'created', TRUE)"""
        )
        key = uuid6.uuid7()
        await conn.execute(
            """INSERT INTO pgbus.message(key, queue_name, message_type, payload, payload_hash, deduplicate)
               VALUES ($1, 'orders', 'created', 'p1', sha256('p1'::bytea), TRUE)""",
            key,
        )
        with pytest.raises(SchemaVersionMismatch, match="safe while hosts run"):
            await schema.check(conn)

        assert await schema.migrate(conn) == 2

        assert await schema.current_version(conn) == 3
        assert await conn.fetchval("SELECT key FROM pgbus.message") == key
        assert await conn.fetchval("SELECT handler_name FROM pgbus.registration") is None
        assert await _shape(conn) == await _fresh_shape(await make_database())
        # The migrated duplicate-prevention index and the new function agree.
        assert await conn.fetchval("SELECT pgbus.send('orders', 'created', 'p1')") is None
    finally:
        await conn.close()


async def test_uuid7_is_a_time_ordered_version_7_uuid(db):
    keys = [await db.fetchval("SELECT pgbus.uuid7()") for _ in range(3)]
    for key in keys:
        assert key.version == 7 and key.variant == uuid.RFC_4122
        seconds = int(key.hex[:12], 16) / 1000
        assert abs(seconds - datetime.datetime.now(datetime.timezone.utc).timestamp()) < 60
    later = await db.fetchval("SELECT pgbus.uuid7() FROM pg_sleep(0.01)")
    assert all(later > key for key in keys)
    # Keys made by Python producers sort after it too (same clock here).
    await asyncio.sleep(0.01)
    assert uuid6.uuid7() > later


async def test_uuid7_uses_pgcrypto_when_installed(scratch_dsn):
    conn = await asyncpg.connect(scratch_dsn)
    try:
        if not await conn.fetchval("SELECT TRUE FROM pg_available_extensions WHERE name = 'pgcrypto'"):
            pytest.skip("pgcrypto is not available on this server")
        await conn.execute("CREATE SCHEMA crypto; CREATE EXTENSION pgcrypto SCHEMA crypto")
        await schema.ensure(conn)
        assert "crypto.gen_random_bytes" in await conn.fetchval("SELECT prosrc FROM pg_proc WHERE proname = 'uuid7'")
        keys = await conn.fetch("SELECT pgbus.uuid7() AS k FROM generate_series(1, 200)")
        assert all(r["k"].version == 7 and r["k"].variant == uuid.RFC_4122 for r in keys)
        assert len({r["k"] for r in keys}) == 200
    finally:
        await conn.close()


async def test_sql_send_is_consumed_by_a_host(bus, db, prefix, settings):
    queue = prefix + "sqlsend"
    await register(bus, registration(queue, "ok_handler"))
    async with running_host(bus, db, [queue], settings, polling=False):
        # Committed by the statement's own transaction; its NOTIFY wakes the host (polling is off).
        key = await db.fetchval("SELECT pgbus.send($1, 'msg', 'from sql', 5, 'corr-1')", queue)
        assert key.version == 7
        assert await wait_until(lambda: count(db, "message_log", queue, expected=1))
    row = await db.fetchrow(
        "SELECT key, payload, priority, correlation_key FROM pgbus.message_log WHERE queue_name = $1", queue
    )
    assert tuple(row) == (key, "from sql", 5, "corr-1")
    assert handlers.CALLS[queue] == ["from sql"]


async def test_sql_send_deduplicates_like_bus_send(bus, db, prefix):
    queue = prefix + "sqldedup"
    await register(bus, registration(queue, "ok_handler", prevent_duplication=True))

    assert await db.fetchval("SELECT pgbus.send($1, 'msg', 'same')", queue) is not None
    assert await db.fetchval("SELECT pgbus.send($1, 'msg', 'same')", queue) is None
    assert await bus.send(queue, "msg", payload="same") is False  # the hash matches the Python producer's
    assert await bus.send(queue, "msg", payload="other") is True
    assert await db.fetchval("SELECT pgbus.send($1, 'msg', 'other')", queue) is None
    assert await count(db, "message", queue) == 2


async def test_sql_send_without_dedup_inserts_every_copy(bus, db, prefix):
    queue = prefix + "sqlnodedup"
    await register(bus, registration(queue, "ok_handler", prevent_duplication=False))
    for _ in range(2):
        assert await db.fetchval("SELECT pgbus.send($1, 'msg', 'same')", queue) is not None
    assert await count(db, "message", queue) == 2


async def test_sql_send_rejects_an_unknown_registration_and_bad_arguments(db, prefix):
    with pytest.raises(asyncpg.NoDataFoundError, match="nope@" + prefix):
        await db.fetchval("SELECT pgbus.send($1, 'nope', 'x')", prefix + "missing")
    with pytest.raises(asyncpg.InvalidParameterValueError):
        await db.fetchval("SELECT pgbus.send($1, 'nope', 'x', delay => interval '-1 second')", prefix + "missing")


async def test_sql_delayed_send_is_picked_up_when_due(bus, db, prefix):
    queue = prefix + "sqldelay"
    await register(bus, registration(queue, "ok_handler"))
    settings = HostSettings(max_attempts=1, poll_interval_seconds=1)
    async with running_host(bus, db, [queue], settings):
        sent = await db.fetchval("SELECT clock_timestamp()")
        await db.fetchval("SELECT pgbus.send($1, 'msg', 'later', delay => interval '2 seconds')", queue)
        await asyncio.sleep(1)
        assert handlers.CALLS[queue] == []  # not due yet
        assert await wait_until(lambda: count(db, "message_log", queue, expected=1), timeout=15)
    processed = await db.fetchval("SELECT processed_at FROM pgbus.message_log WHERE queue_name = $1", queue)
    assert processed - sent >= datetime.timedelta(seconds=2)


async def test_sql_notify_wakes_the_host(bus, db, prefix, settings):
    queue = prefix + "sqlnotify"
    await register(bus, registration(queue, "ok_handler"))
    async with running_host(bus, db, [queue], settings, polling=False):
        # A message inserted without any notification waits until pgbus.notify() announces it.
        await db.execute(
            """INSERT INTO pgbus.message(key, queue_name, message_type, payload, payload_hash)
               VALUES (pgbus.uuid7(), $1, 'msg', 'quiet', sha256('quiet'::bytea))""",
            queue,
        )
        await asyncio.sleep(1)
        assert handlers.CALLS[queue] == []
        await db.execute("SELECT pgbus.notify($1)", queue)
        assert await wait_until(lambda: count(db, "message_log", queue, expected=1))
