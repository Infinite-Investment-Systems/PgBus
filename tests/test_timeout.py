"""P1-1: handler_timeout_seconds for in-process and sub-process handlers."""
import asyncio

from infsystems.pgbus.bus_model import PgBusHostSettings
from tests import handlers
from tests.conftest import count, register, registration, running_host, wait_until


def timeout_settings(seconds: float, retry_count: int = 1) -> PgBusHostSettings:
    return PgBusHostSettings(retry_count=retry_count, retry_wait_time=0.01, timeout_in_minutes=1,
                             max_workers_per_queue=1, handler_timeout_seconds=seconds)


async def test_in_process_handler_timeout_is_retried_then_dead_lettered(bus, db, prefix):
    queue = prefix + "timeout"
    await register(bus, registration(queue, "slow_handler"))

    async with running_host(bus, db, [queue], timeout_settings(0.5)):
        await bus.send(queue, "msg", payload="60")
        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=10)

    assert handlers.CALLS[queue] == ["start", "start"]  # two attempts, neither finished
    error = await db.fetchval("SELECT error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert "HandlerTimeoutError" in error and "did not finish within 0.5 s" in error
    assert await count(db, "public.pgbus_test_side_effect", queue) == 0


async def test_timeout_during_a_query_on_the_shared_connection(bus, db, prefix):
    """The cancelled query is rolled back to the attempt's savepoint and the connection stays usable."""
    queue = prefix + "dbtimeout"
    await register(bus, registration(queue, "db_hang_handler"))

    async with running_host(bus, db, [queue], timeout_settings(1)):
        await bus.send(queue, "msg", payload="a")
        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=15)
        await bus.send(queue, "msg", payload="b")
        assert await wait_until(lambda: count(db, "dead_letter", queue, expected=2), timeout=15)

    assert handlers.CALLS[queue] == ["a", "a", "b", "b"]
    assert await count(db, "public.pgbus_test_side_effect", queue) == 0
    assert await count(db, "message", queue) == 0


async def test_sub_process_handler_timeout_kills_the_child(bus, db, prefix, tmp_path):
    queue = prefix + "subtimeout"
    marker = tmp_path / "ticks.txt"
    await register(bus, registration(queue, "sub_tick_handler", run_as_subprocess=True))

    # Generous enough to cover spawning the child and its Manager on Windows.
    async with running_host(bus, db, [queue], timeout_settings(8, retry_count=0)):
        await bus.send(queue, "msg", payload=str(marker))
        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=60)

    error = await db.fetchval("SELECT error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert "HandlerTimeoutError" in error
    ticks = len(marker.read_text().splitlines())
    assert ticks > 0
    await asyncio.sleep(2)
    assert len(marker.read_text().splitlines()) == ticks  # the child no longer runs
