"""P0-10: context helpers on the shared connection, pool sizing warning, opt-in acquire timeout."""
import asyncio
import logging

import pytest

from infsystems.pgbus.PgBus import PgBus
from infsystems.pgbus.bus_model import PgBusHostSettings, PoolAcquireTimeoutError
from tests import handlers
from tests.conftest import POSTGRES_URL, count, register, registration, running_host, wait_until


async def test_context_send_needs_no_second_pool_connection(db, prefix, settings):
    """Two queues x one worker on a pool of three, with the third connection held by the test.

    While both workers are busy every free slot is gone, so a handler that acquired a second connection
    would time out; context.send uses the worker's own connection instead.
    """
    forwarder, sink = prefix + "fwd", prefix + "sink"
    bus = await PgBus.from_connection_string(POSTGRES_URL, max_pool_size=3, acquire_timeout=2)
    try:
        await register(bus, registration(forwarder, "forward_handler"), registration(sink, "slow_handler"))

        async with running_host(bus, db, [forwarder, sink], settings):
            held = await bus.pool.acquire()
            try:
                await bus.send(sink, "msg", payload="4", conn=held)  # keeps the sink worker busy for 4 s
                assert await wait_until(lambda: _started(sink))
                bus.registration_map.clear()  # the handler's lookup must also stay on its own connection
                await bus.send(forwarder, "msg", payload=sink, conn=held)
                # Well inside the 2 s acquire timeout: a handler waiting for a second connection could not finish.
                assert await wait_until(lambda: count(db, "message_log", forwarder), timeout=1.5, interval=0.05)
                assert await wait_until(lambda: count(db, "message_log", sink, expected=2), timeout=15)
            finally:
                await bus.pool.release(held)
    finally:
        await bus.pool.close()

    assert handlers.CALLS[forwarder] == [sink]
    assert handlers.CALLS[sink] == ["start", "done", "start", "done"]
    assert await count(db, "dead_letter", forwarder) == 0


async def test_start_warns_about_a_pool_that_cannot_cover_the_workers(db, prefix, settings, caplog):
    """0.1.0 started with any pool size, so an undersized pool is a warning and the host still works."""
    q1, q2 = prefix + "size1", prefix + "size2"
    bus = await PgBus.from_connection_string(POSTGRES_URL, max_pool_size=2)
    try:
        await register(bus, registration(q1, "ok_handler"), registration(q2, "ok_handler"))
        caplog.set_level(logging.WARNING, logger="infsystems.pgbus.PgBusHost")
        async with running_host(bus, db, [q1, q2], settings):
            await bus.send(q1, "msg", payload="x")
            await bus.send(q2, "msg", payload="y")
            assert await wait_until(lambda: count(db, "message_log", q1))
            assert await wait_until(lambda: count(db, "message_log", q2))
    finally:
        await bus.pool.close()

    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("pool max_size is 2" in w and "max_size of at least 3" in w for w in warnings)


async def test_pool_acquire_waits_forever_by_default(db, prefix):
    queue = prefix + "patient"
    bus = await PgBus.from_connection_string(POSTGRES_URL, max_pool_size=1)
    try:
        assert bus.acquire_timeout is None
        assert PgBus(bus.pool).acquire_timeout is None
        assert PgBusHostSettings().pool_acquire_timeout_seconds is None
        await register(bus, registration(queue, "ok_handler"))
        held = await bus.pool.acquire()
        send = asyncio.create_task(bus.send(queue, "msg", payload="x"))
        await asyncio.sleep(1)
        assert not send.done()
        await bus.pool.release(held)
        assert await asyncio.wait_for(send, timeout=5) is True
    finally:
        await bus.pool.close()


async def test_exhausted_pool_raises_instead_of_hanging(db, prefix):
    queue = prefix + "exhausted"
    bus = await PgBus.from_connection_string(POSTGRES_URL, max_pool_size=1, acquire_timeout=0.5)
    try:
        await register(bus, registration(queue, "ok_handler"))
        await bus.build_registration_map()
        held = await bus.pool.acquire()
        try:
            with pytest.raises(PoolAcquireTimeoutError, match="max_size=1"):
                await bus.send(queue, "msg", payload="x")
        finally:
            await bus.pool.release(held)
    finally:
        await bus.pool.close()


async def _started(queue):
    return handlers.CALLS[queue][:1] == ["start"]
