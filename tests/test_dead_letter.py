"""Dead letters keep their key, and move_from_dead_letter wakes the hosts."""
import asyncpg
import pytest

from infsystems.pgbus.PgBusHost import PgBusHost
from infsystems.pgbus.bus_model import PgBusHostSettings
from tests import handlers
from tests.conftest import POSTGRES_URL, count, register, registration, running_host, wait_until


async def add_dead_letter(db, queue, key, message_type="msg", scheduled_at=None):
    await db.execute(
        """INSERT INTO pgbus.dead_letter(key, queue_name, message_type, payload, error, scheduled_at, dequeued_at)
            VALUES($1, $2, $3, 'x', 'failed', $4, LOCALTIMESTAMP)""", key, queue, message_type, scheduled_at)


def new_host(bus):
    return PgBusHost(bus, connection_string_bypassed_pgbouncer=POSTGRES_URL)


async def test_dead_letter_keeps_the_message_key_through_requeues(bus, db, prefix, settings):
    queue = prefix + "key"
    await register(bus, registration(queue, "no_retry_handler"))
    await bus.send(queue, "msg", payload="x")
    key = await db.fetchval("SELECT key FROM pgbus.message WHERE queue_name = $1", queue)

    async with running_host(bus, db, [queue], settings) as host:
        assert await wait_until(lambda: count(db, "dead_letter", queue))
        assert await db.fetchval("SELECT key FROM pgbus.dead_letter WHERE queue_name = $1", queue) == key
        await host.move_from_dead_letter(queue, "msg")
        assert await wait_until(lambda: count(db, "message_log", queue, expected=2))

    assert handlers.CALLS[queue] == ["x", "x"]
    assert [r["key"] for r in await db.fetch("SELECT key FROM pgbus.dead_letter WHERE queue_name = $1", queue)] == [key]
    logged = await db.fetch("SELECT key FROM pgbus.message_log WHERE queue_name = $1", queue)
    assert [r["key"] for r in logged] == [key, key]


async def test_requeued_dead_letters_wake_the_host(bus, db, prefix):
    """Without a notification the host would only find them on its next poll, here after ten minutes."""
    q1, q2 = prefix + "wake1", prefix + "wake2"
    await register(bus, registration(q1, "ok_handler"), registration(q2, "ok_handler"))
    slow_poll = PgBusHostSettings(retry_count=0, timeout_in_minutes=10)

    async with running_host(bus, db, [q1, q2], slow_poll) as host:
        assert await wait_until(lambda: _idle(host))  # the drain at start is over
        for queue in (q1, q2):
            await add_dead_letter(db, queue, queue + "a")
            await add_dead_letter(db, queue, queue + "b")
            await host.move_from_dead_letter(queue, None)
        assert await wait_until(lambda: count(db, "message_log", q1, expected=2), timeout=10)
        assert await wait_until(lambda: count(db, "message_log", q2, expected=2), timeout=10)


async def test_requeue_accepts_a_null_scheduled_at_and_keeps_the_others(bus, db, prefix):
    queue = prefix + "nulls"
    past = await db.fetchval("SELECT LOCALTIMESTAMP - interval '1 day'")
    await add_dead_letter(db, queue, prefix + "null")
    await add_dead_letter(db, queue, prefix + "past", scheduled_at=past)

    await new_host(bus).move_from_dead_letter(queue, "msg")

    rows = await db.fetch("SELECT key, scheduled_at, scheduled_at <= LOCALTIMESTAMP AS due FROM pgbus.message "
                          "WHERE queue_name = $1 ORDER BY key", queue)
    assert [r["key"] for r in rows] == [prefix + "null", prefix + "past"]
    assert all(r["due"] for r in rows)
    assert rows[1]["scheduled_at"] == past
    assert await count(db, "dead_letter", queue) == 0


async def test_requeue_moves_only_what_matches(bus, db, prefix):
    queue, other = prefix + "match", prefix + "other"
    await add_dead_letter(db, queue, prefix + "1", message_type="a")
    await add_dead_letter(db, queue, prefix + "2", message_type="b")
    await add_dead_letter(db, other, prefix + "3", message_type="a")

    await new_host(bus).move_from_dead_letter(queue, "a")

    assert await db.fetchval("SELECT array_agg(key) FROM pgbus.message WHERE queue_name = $1", queue) == [prefix + "1"]
    assert await count(db, "dead_letter", queue) == 1
    assert await count(db, "dead_letter", other) == 1


async def test_a_failed_requeue_changes_and_announces_nothing(bus, db, prefix):
    """The move and its notifications are one transaction."""
    queue = prefix + "rollback"
    await register(bus, registration(queue, "ok_handler"))
    await add_dead_letter(db, queue, prefix + "clash")
    await db.execute("INSERT INTO pgbus.message(key, queue_name, message_type, payload) VALUES($1, $2, 'msg', 'x')",
                     prefix + "clash", queue)

    with pytest.raises(asyncpg.UniqueViolationError):
        await new_host(bus).move_from_dead_letter(queue, "msg")

    assert await count(db, "dead_letter", queue) == 1
    assert await count(db, "message", queue) == 1


async def _idle(host):
    return not host._puller_tasks
