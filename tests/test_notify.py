"""Section 7.1: NOTIFY after commit, in its own transaction, with an empty payload; notify_mode."""

import asyncio
import contextlib
import time

import asyncpg
import pytest

from pgbus import Bus, HostSettings
from tests import handlers
from tests.conftest import POSTGRES_URL, count, register, registration, running_host, wait_until


@contextlib.asynccontextmanager
async def listening(*channels: str):
    """LISTEN on `channels` from a separate connection; yields the list of (time, channel, payload) received."""
    conn = await asyncpg.connect(POSTGRES_URL)
    received = []

    def on_notify(_conn, _pid, channel, payload):
        received.append((time.monotonic(), channel, payload))

    for channel in channels:
        await conn.add_listener(channel, on_notify)
    try:
        yield received
    finally:
        await conn.close()


async def _received(received, n) -> bool:
    return len(received) >= n


async def test_send_notifies_once_with_an_empty_payload(bus, db, prefix):
    queue = prefix + "notify"
    await register(bus, registration(queue, "ok_handler"))

    async with listening(queue) as received:
        await bus.send(queue, "msg", payload="hello")
        assert await wait_until(lambda: _received(received, 1), timeout=5, interval=0.05)
        await asyncio.sleep(0.3)

    assert [(c, p) for _, c, p in received] == [(queue, "")]


async def test_caller_owned_transaction_is_announced_by_flush_notifications(bus, db, prefix):
    q1, q2 = prefix + "own1", prefix + "own2"
    await register(bus, registration(q1, "ok_handler"), registration(q2, "ok_handler"))

    async with listening(q1, q2) as received:
        async with bus.connection() as conn:
            async with conn.transaction():
                for i in range(3):
                    await bus.send(q1, "msg", payload=f"m{i}", conn=conn)
                await bus.send(q2, "msg", payload="other", conn=conn)
                with pytest.raises(RuntimeError, match="after the transaction"):
                    await bus.flush_notifications(conn)
            await asyncio.sleep(0.5)
            assert received == []  # committed, but PgBus cannot see the caller's commit

            await bus.flush_notifications(conn)
            assert await wait_until(lambda: _received(received, 2), timeout=5, interval=0.05)
            await asyncio.sleep(0.3)
            await bus.flush_notifications(conn)  # nothing left to send

    assert sorted(c for _, c, _ in received) == [q1, q2]  # one per queue, not one per message


async def test_handler_sends_are_announced_after_the_worker_commits(bus, db, prefix, settings):
    """context.send runs in the worker's transaction; its NOTIFY follows the commit, so the message is visible."""
    forwarder, sink = prefix + "fwd", prefix + "sink"
    await register(bus, registration(forwarder, "forward_handler"), registration(sink, "slow_handler"))
    visible_at_notify = []

    async with listening(sink) as received:
        async with running_host(bus, db, [forwarder], settings):
            await bus.send(forwarder, "msg", payload=sink)
            assert await wait_until(lambda: _received(received, 1), timeout=10, interval=0.02)
            visible_at_notify.append(await count(db, "message", sink))

    assert visible_at_notify == [1]
    assert await count(db, "message_log", forwarder) == 1


async def test_notify_mode_off_still_delivers_within_the_poll_interval(bus, db, prefix):
    queue = prefix + "quiet"
    await register(bus, registration(queue, "ok_handler"))
    quiet_bus = Bus(bus.pool, notify_mode="off")  # shares the fixture's pool
    settings = HostSettings(max_attempts=1, poll_interval_seconds=2)

    async with listening(queue) as received:
        async with running_host(bus, db, [queue], settings):
            await asyncio.sleep(3.5)  # let the adaptive poll reach its 2 s interval
            sent = time.monotonic()
            await quiet_bus.send(queue, "msg", payload="polled")
            assert await wait_until(lambda: count(db, "message_log", queue), timeout=10, interval=0.05)
            latency = time.monotonic() - sent

    assert received == []
    assert handlers.CALLS[queue] == ["polled"]
    assert latency < 2 + 1  # the poll interval plus slack


async def test_debounced_mode_coalesces_a_burst_and_announces_its_end(bus, db, prefix):
    queue = prefix + "burst"
    await register(bus, registration(queue, "ok_handler"))
    debounced = Bus(bus.pool, notify_mode="debounced", notify_debounce_ms=300)

    async with listening(queue) as received:
        for i in range(20):
            await debounced.send(queue, "msg", payload=f"m{i}")
        last_send = time.monotonic()
        await asyncio.sleep(1)

    assert 2 <= len(received) <= 4, received  # one at the start, trailing ones at the end of each window
    assert received[-1][0] >= last_send - 0.05  # the end of the burst was announced
    assert all(p == "" for _, _, p in received)


async def test_a_failed_attempt_sends_no_notification_for_its_rolled_back_sends(bus, db, prefix):
    """The handler's send rolls back with the attempt's savepoint, and so does its pending NOTIFY."""
    forwarder, sink = prefix + "fwdfail", prefix + "fwdsink"
    await register(bus, registration(forwarder, "forward_then_fail_handler"), registration(sink, "ok_handler"))
    settings = HostSettings(max_attempts=2, backoff_base_seconds=0.01)

    async with listening(sink, forwarder) as received:
        async with running_host(bus, db, [forwarder], settings):
            await bus.send(forwarder, "msg", payload=sink)
            assert await wait_until(lambda: count(db, "dead_letter", forwarder), timeout=10)
            await asyncio.sleep(0.5)

    assert handlers.CALLS[forwarder] == [sink, sink]
    assert await count(db, "message", sink) == 0
    assert [c for _, c, _ in received] == [forwarder]  # the producer's own send only


async def test_restore_keeps_what_was_pending_before_the_savepoint(bus, db, prefix):
    q1, q2 = prefix + "keep1", prefix + "keep2"
    await register(bus, registration(q1, "ok_handler"), registration(q2, "ok_handler"))

    async with listening(q1, q2) as received:
        async with bus.connection() as conn:
            async with conn.transaction():
                await bus.send(q1, "msg", payload="kept", conn=conn)
                before = bus.pending_notifications(conn)
                await bus.send(q2, "msg", payload="rolled back", conn=conn)
                assert bus.pending_notifications(conn) == {q1, q2}
                bus.restore_notifications(conn, before)
            await bus.flush_notifications(conn)
        assert await wait_until(lambda: _received(received, 1), timeout=5, interval=0.05)
        await asyncio.sleep(0.3)

    assert [c for _, c, _ in received] == [q1]
