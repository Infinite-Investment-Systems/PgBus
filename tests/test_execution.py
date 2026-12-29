"""Execution modes and retry by rescheduling (P0-6, P1-1, P1-3)."""

import asyncio
import time

import pytest

from pgbus import HostSettings
from pgbus.registry import RetryPolicy
from tests import handlers
from tests.conftest import count, register, registration, running_host, wait_until

POOL_APP = "PgBus-Pool"


async def _pool_connections_in_transaction(db) -> int:
    return await db.fetchval(
        """SELECT count(*) FROM pg_stat_activity
           WHERE application_name = $1 AND state LIKE 'idle in transaction%'""",
        POOL_APP,
    )


async def _row_is_unlocked(db, queue) -> bool:
    """True when no other session holds a row lock on the queue's message."""
    async with db.transaction():
        return (
            await db.fetchval(
                "SELECT count(*) FROM (SELECT 1 FROM pgbus.message WHERE queue_name = $1 FOR UPDATE NOWAIT) m", queue
            )
            == 1
        )


async def _started(queue) -> bool:
    return handlers.CALLS[queue][:1] == ["start"]


# --- transactional mode -----------------------------------------------------------------------------------------


async def test_handler_writes_commit_in_the_same_transaction_as_the_delete(bus, db, prefix, settings):
    """The defining property: the handler's write, the log row and the delete become visible together."""
    queue = prefix + "atomic"
    await register(bus, registration(queue, "slow_handler"))
    seen_before_commit = []

    async with running_host(bus, db, [queue], settings) as host:
        original_delete = host._delete_message

        async def delete_then_look(message, conn):
            await original_delete(message, conn)
            # Everything is done but the COMMIT: another session sees none of it yet.
            seen_before_commit.append(
                (
                    await count(db, "public.pgbus_test_side_effect", queue),
                    await count(db, "message", queue),
                    await count(db, "message_log", queue),
                )
            )

        host._delete_message = delete_then_look
        await bus.send(queue, "msg", payload="0")
        assert await wait_until(lambda: count(db, "message_log", queue))

    assert seen_before_commit == [(0, 1, 0)]
    assert await count(db, "public.pgbus_test_side_effect", queue) == 1
    assert await count(db, "message", queue) == 0


async def test_handler_writes_roll_back_when_the_delete_fails(bus, db, prefix, settings):
    """A failure after the handler succeeded (here in the delete) rolls the handler's write back too."""
    queue = prefix + "atomicdel"
    await register(bus, registration(queue, "slow_handler"))

    async with running_host(bus, db, [queue], settings) as host:

        async def failing_delete(message, conn):
            await conn.execute("DELETE FROM pgbus.message WHERE key = $1", message.key)
            raise RuntimeError("the delete failed")

        host._delete_message = failing_delete
        await bus.send(queue, "msg", payload="0")
        assert await wait_until(lambda: _done(queue))
        await asyncio.sleep(0.5)

    assert await count(db, "public.pgbus_test_side_effect", queue) == 0
    assert await count(db, "message", queue) == 1
    assert await count(db, "message_log", queue) == 0


async def _done(queue) -> bool:
    return handlers.CALLS[queue][-1:] == ["done"]


async def test_handler_writes_roll_back_with_the_message_when_the_worker_dies(bus, db, prefix, settings):
    """Kill the worker's backend mid-handler: the handler's write and the dequeue both roll back."""
    queue = prefix + "atomicrb"
    await register(bus, registration(queue, "slow_handler"))

    async with running_host(bus, db, [queue], settings) as host:
        await bus.send(queue, "msg", payload="30")
        assert await wait_until(lambda: _started(queue))
        assert await wait_until(lambda: _in_transaction_pid(db))  # the handler's write has been sent
        pid = await _in_transaction_pid(db)
        assert await db.fetchval("SELECT pg_terminate_backend($1)", pid)

        assert await wait_until(lambda: _gone(db, pid))
        assert await count(db, "public.pgbus_test_side_effect", queue) == 0
        row = await db.fetchrow("SELECT attempts, locked_until FROM pgbus.message WHERE queue_name = $1", queue)
        assert (row["attempts"], row["locked_until"]) == (0, None)
        assert await count(db, "message_log", queue) == 0
        await host.stop(graceful_timeout=0.5)  # the handler is still sleeping on a dead connection


async def _in_transaction_pid(db):
    return await db.fetchval(
        """SELECT pid FROM pg_stat_activity
           WHERE application_name = $1 AND state LIKE 'idle in transaction%' LIMIT 1""",
        POOL_APP,
    )


async def _gone(db, pid) -> bool:
    return not await db.fetchval("SELECT count(*) FROM pg_stat_activity WHERE pid = $1", pid)


async def test_retry_is_rescheduled_without_holding_a_lock(bus, db, prefix, settings):
    """P1-1/P1-3: between attempts the message is rescheduled and nothing holds it, not even a transaction."""
    queue = prefix + "resched"
    await register(
        bus, registration(queue, "failing_handler", retry_policy=RetryPolicy(max_attempts=2, backoff_base_seconds=3))
    )

    async with running_host(bus, db, [queue], settings):
        sent_at = time.monotonic()
        await bus.send(queue, "msg", payload="x")
        assert await wait_until(lambda: _attempts(db, queue, 1))

        row = await db.fetchrow(
            """SELECT scheduled_at > now() + interval '1 second' AS later, first_failed_at, locked_until
               FROM pgbus.message WHERE queue_name = $1""",
            queue,
        )
        assert row["later"] and row["first_failed_at"] is not None and row["locked_until"] is None
        assert await _row_is_unlocked(db, queue)
        assert await _pool_connections_in_transaction(db) == 0
        assert handlers.CALLS[queue] == ["x"]

        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=15)
        assert time.monotonic() - sent_at >= 3  # the second attempt waited for its back-off

    assert handlers.CALLS[queue] == ["x", "x"]
    assert await db.fetchval("SELECT attempts FROM pgbus.dead_letter WHERE queue_name = $1", queue) == 2


async def _attempts(db, queue, expected) -> bool:
    return await db.fetchval("SELECT attempts FROM pgbus.message WHERE queue_name = $1", queue) == expected


@pytest.mark.no_database
async def test_back_off_grows_with_the_factor_up_to_the_cap():
    policy = RetryPolicy(max_attempts=10, backoff_base_seconds=2, backoff_factor=3, max_backoff_seconds=20)
    assert [policy.backoff_seconds(n) for n in (1, 2, 3, 4)] == [2, 6, 18, 20]
    resolved = RetryPolicy(max_attempts=5).resolve(HostSettings(backoff_base_seconds=1.5))
    assert (resolved.max_attempts, resolved.backoff_base_seconds, resolved.backoff_factor) == (5, 1.5, 2)


# --- leased mode -------------------------------------------------------------------------------------------------


async def test_leased_handler_runs_with_no_transaction_open(bus, db, prefix, settings):
    queue = prefix + "leased"
    await register(bus, registration(queue, "leased_sleep_handler", execution_mode="leased"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="1.5")
        assert await wait_until(lambda: _started(queue))

        row = await db.fetchrow(
            "SELECT attempts, locked_until > now() AS leased FROM pgbus.message WHERE queue_name = $1", queue
        )
        assert (row["attempts"], row["leased"]) == (1, True)
        assert await _row_is_unlocked(db, queue)
        assert await _pool_connections_in_transaction(db) == 0
        assert await wait_until(lambda: count(db, "message_log", queue))

    assert handlers.CALLS[queue] == ["start", "done"]
    assert handlers.CONNECTIONS[queue] == [None]
    assert await count(db, "message", queue) == 0
    assert await db.fetchval("SELECT attempts FROM pgbus.message_log WHERE queue_name = $1", queue) == 1


async def test_expired_lease_makes_the_message_visible_again(bus, db, prefix, settings):
    """The visibility timeout: a message claimed by a host that died is pulled again once its lease expires."""
    queue = prefix + "expired"
    await register(bus, registration(queue, "ok_handler", execution_mode="leased"))
    await bus.send(queue, "msg", payload="orphaned")
    # A claim by a host that died a moment ago: one attempt started, lease valid for two more seconds.
    await db.execute(
        "UPDATE pgbus.message SET attempts = 1, locked_until = now() + interval '2 seconds' WHERE queue_name = $1",
        queue,
    )

    async with running_host(bus, db, [queue], settings):
        await asyncio.sleep(1)
        assert handlers.CALLS[queue] == []  # still leased: not visible
        await asyncio.sleep(1.5)
        await bus.send(queue, "msg", payload="wake-up")  # any wake-up now finds the expired claim
        assert await wait_until(lambda: count(db, "message_log", queue, expected=2))

    assert sorted(handlers.CALLS[queue]) == ["orphaned", "wake-up"]
    assert (
        await db.fetchval(
            "SELECT attempts FROM pgbus.message_log WHERE queue_name = $1 AND payload = 'orphaned'", queue
        )
        == 2
    )


async def test_message_whose_leases_keep_expiring_is_dead_lettered_without_running(bus, db, prefix, settings):
    """P0-6: a handler that kills its host on every attempt ends in the dead letter after max_attempts."""
    queue = prefix + "crashloop"
    await register(bus, registration(queue, "ok_handler", execution_mode="leased"))
    await bus.send(queue, "msg", payload="poison")
    await db.execute(
        "UPDATE pgbus.message SET attempts = $2, locked_until = now() - interval '1 second' WHERE queue_name = $1",
        queue,
        settings.max_attempts,
    )

    async with running_host(bus, db, [queue], settings):
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    assert handlers.CALLS[queue] == []
    row = await db.fetchrow("SELECT attempts, last_error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert row["attempts"] == settings.max_attempts and "lease expired 3 time(s)" in row["last_error"]


async def test_lease_is_renewed_while_the_handler_runs(bus, db, prefix):
    queue = prefix + "renew"
    await register(bus, registration(queue, "leased_sleep_handler", execution_mode="leased", lease_seconds=0.6))
    two_workers = HostSettings(max_attempts=3, backoff_base_seconds=0.01, max_workers_per_queue=2)

    async with running_host(bus, db, [queue], two_workers) as host:
        await bus.send(queue, "msg", payload="2.5")
        assert await wait_until(lambda: _started(queue))
        await asyncio.sleep(1.5)  # more than two lease lengths
        assert await db.fetchval("SELECT locked_until > now() FROM pgbus.message WHERE queue_name = $1", queue)
        await host._wake(queue)  # a second worker must not take the message while the lease is renewed
        assert await wait_until(lambda: count(db, "message_log", queue))

    assert handlers.CALLS[queue] == ["start", "done"]


async def test_leased_failures_are_rescheduled_then_dead_lettered(bus, db, prefix, settings):
    queue = prefix + "leasedfail"
    await register(bus, registration(queue, "failing_handler", execution_mode="leased"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="bad")
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    assert handlers.CALLS[queue] == ["bad"] * settings.max_attempts
    row = await db.fetchrow("SELECT attempts, last_error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert row["attempts"] == settings.max_attempts and "failing_handler always fails" in row["last_error"]


async def test_stop_releases_a_leased_claim(bus, db, prefix, settings):
    queue = prefix + "release"
    await register(bus, registration(queue, "leased_sleep_handler", execution_mode="leased"))

    async with running_host(bus, db, [queue], settings) as host:
        await bus.send(queue, "msg", payload="60")
        assert await wait_until(lambda: _started(queue))
        await host.stop(graceful_timeout=0.5)

    row = await db.fetchrow("SELECT attempts, locked_until FROM pgbus.message WHERE queue_name = $1", queue)
    assert (row["attempts"], row["locked_until"]) == (0, None)
