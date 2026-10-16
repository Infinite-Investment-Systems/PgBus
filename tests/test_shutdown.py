"""P0-11: stop(), graceful drain, the async context manager and run_until_signal."""
import asyncio
import time

import pytest

from infsystems.pgbus.PgBusHost import PgBusHost
from tests import handlers
from tests.conftest import POSTGRES_URL, count, listener_pid, register, registration, start_host, wait_until


def new_host(bus, settings):
    return PgBusHost(bus, connection_string_bypassed_pgbouncer=POSTGRES_URL, setting=settings)


async def handler_started(queue):
    return handlers.CALLS[queue] == ["start"]


async def test_stop_waits_for_the_in_flight_handler(bus, db, prefix, settings):
    queue = prefix + "drain"
    await register(bus, registration(queue, "slow_handler"))
    host = new_host(bus, settings)
    start_task = await start_host(host, db, [queue])

    await bus.send(queue, "msg", payload="2")
    assert await wait_until(lambda: handler_started(queue))
    await asyncio.wait_for(host.stop(graceful_timeout=30), timeout=30)

    await asyncio.wait_for(start_task, timeout=5)  # start() returns normally
    assert handlers.CALLS[queue] == ["start", "done"]
    assert await count(db, "message_log", queue) == 1
    assert await count(db, "message", queue) == 0
    assert await count(db, "public.pgbus_test_side_effect", queue) == 1
    assert await wait_until(lambda: _no_listener(db, queue), timeout=5)


async def test_stop_cancels_a_handler_that_outlives_the_graceful_timeout(bus, db, prefix, settings):
    queue = prefix + "cancel"
    await register(bus, registration(queue, "slow_handler"))
    host = new_host(bus, settings)
    start_task = await start_host(host, db, [queue])

    await bus.send(queue, "msg", payload="60")
    assert await wait_until(lambda: handler_started(queue))
    began = time.monotonic()
    await asyncio.wait_for(host.stop(graceful_timeout=0.5), timeout=15)

    assert time.monotonic() - began < 10
    await asyncio.wait_for(start_task, timeout=5)  # start() returns normally
    assert handlers.CALLS[queue] == ["start"]
    # Rolled back, not lost: the message is still queued and the handler's write did not commit.
    assert await count(db, "message", queue) == 1
    assert await count(db, "message_log", queue) == 0
    assert await count(db, "public.pgbus_test_side_effect", queue) == 0


async def test_async_with_stops_the_host_on_exit(bus, db, prefix, settings):
    queue = prefix + "ctx"
    await register(bus, registration(queue, "ok_handler"))

    async with new_host(bus, settings) as host:
        start_task = await start_host(host, db, [queue])
        await bus.send(queue, "msg", payload="x")
        assert await wait_until(lambda: count(db, "message_log", queue))

    await asyncio.wait_for(start_task, timeout=5)  # start() returns normally
    assert await wait_until(lambda: _no_listener(db, queue), timeout=5)


async def test_run_until_signal_drains_when_interrupted(bus, db, prefix, settings):
    """Cancelling the task is what Ctrl+C does where signal handlers are unavailable (Windows, Python 3.11+)."""
    queue = prefix + "signal"
    await register(bus, registration(queue, "slow_handler"))
    host = new_host(bus, settings)
    run_task = asyncio.create_task(host.run_until_signal([queue], graceful_timeout=30))
    assert await wait_until(lambda: _has_listener(db, queue))

    await bus.send(queue, "msg", payload="1")
    assert await wait_until(lambda: handler_started(queue))
    run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run_task, timeout=30)

    assert handlers.CALLS[queue] == ["start", "done"]
    assert await count(db, "message_log", queue) == 1
    assert await wait_until(lambda: _no_listener(db, queue), timeout=5)


async def _has_listener(db, queue):
    return await listener_pid(db, [queue]) is not None


async def _no_listener(db, queue):
    return await listener_pid(db, [queue]) is None
