"""P0-10: context helpers on the shared connection, pool sizing check, acquire timeout."""
import pytest

from infsystems.pgbus.PgBus import PgBus
from infsystems.pgbus.PgBusHost import PgBusHost
from infsystems.pgbus.bus_model import PoolAcquireTimeoutError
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


async def test_start_rejects_a_pool_that_cannot_cover_the_workers(db, prefix, settings):
    q1, q2 = prefix + "size1", prefix + "size2"
    bus = await PgBus.from_connection_string(POSTGRES_URL, max_pool_size=2)
    try:
        await register(bus, registration(q1, "ok_handler"), registration(q2, "ok_handler"))
        host = PgBusHost(bus, connection_string_bypassed_pgbouncer=POSTGRES_URL, setting=settings)
        with pytest.raises(ValueError, match="pool max_size is 2"):
            await host.start([q1, q2])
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
