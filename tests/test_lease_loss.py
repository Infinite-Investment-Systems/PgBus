"""A leased attempt whose lease cannot be renewed in time is aborted by its own host (lease_lost)."""

import asyncio

from pgbus import Host, HostSettings, InMemoryMetrics
from tests import conftest, handlers
from tests.conftest import POSTGRES_URL, count, register, registration, running_host, start_host, wait_until

LEASE = 1.5


def events(queue: str) -> list[str]:
    return [name for name, _ in handlers.LEASE_EVENTS[queue]]


def at(queue: str, name: str, nth: int = 0) -> float:
    return [t for event, t in handlers.LEASE_EVENTS[queue] if event == name][nth]


async def test_lost_lease_cancels_the_handler_before_the_next_claim(bus, db, prefix, settings):
    queue = prefix + "leaselost"
    await register(
        bus, registration(queue, "lease_victim_handler", execution_mode="leased", lease_seconds=LEASE, keep_log=True)
    )
    first_metrics, second_metrics = InMemoryMetrics(), InMemoryMetrics()
    first = Host(bus, POSTGRES_URL, settings, registry=conftest.REGISTRY, metrics=first_metrics)
    second = Host(
        bus,
        POSTGRES_URL,
        HostSettings(max_attempts=3, poll_interval_seconds=1),
        registry=conftest.REGISTRY,
        metrics=second_metrics,
    )
    tasks = [await start_host(first, db, [queue])]
    try:
        await bus.send(queue, "msg", payload="long")
        assert await wait_until(lambda: _has(queue, "start"))
        # The first host's worker connection dies: its renewals fail from now on.
        assert await db.fetchval("SELECT pg_terminate_backend($1)", handlers.BACKEND_PIDS[queue])
        tasks.append(asyncio.create_task(second.start([queue])))

        assert await wait_until(lambda: count(db, "message_log", queue, expected=1), timeout=30)
    finally:
        for host in (first, second):
            await host.stop()
        await asyncio.wait_for(asyncio.gather(*tasks), 30)

    try:
        assert events(queue) == ["start", "cancelled", "start", "done"]
        # Aborted by its own host before the second claim could begin.
        assert at(queue, "cancelled") < at(queue, "start", 1)
        assert first_metrics.count("handler_finished", outcome="lease_lost") == 1
        assert first_metrics.count("handler_finished") == 1
        assert second_metrics.count("handler_finished", outcome="ok") == 1
        # Processed exactly once, by the second claim.
        log = await db.fetch("SELECT attempts, error FROM pgbus.message_log WHERE queue_name = $1", queue)
        assert [tuple(r) for r in log] == [(2, None)]
        assert await count(db, "message", queue) == 0 and await count(db, "dead_letter", queue) == 0
    finally:
        handlers.LEASE_EVENTS.pop(queue, None)
        handlers.BACKEND_PIDS.pop(queue, None)


async def test_lost_lease_kills_the_subprocess(bus, db, prefix, tmp_path, caplog):
    queue = prefix + "leaselostsub"
    ticks = tmp_path / "ticks.txt"
    await register(
        bus, registration(queue, "sub_tick_first_attempt_handler", run_as_subprocess=True, lease_seconds=LEASE)
    )
    metrics = InMemoryMetrics()
    settings = HostSettings(subprocess_pool_size=1, max_attempts=3)

    async with running_host(bus, db, [queue], settings, polling=False) as host:
        renew = host._renew_lease

        async def first_claim_cannot_renew(message, token, *args):
            if token == 1:
                raise OSError("the database is unreachable")
            return await renew(message, token, *args)

        host._metrics = metrics  # the process pool is created later, on the first message, with these too
        host._renew_lease = first_claim_cannot_renew
        await bus.send(queue, "msg", payload=str(ticks))
        assert await wait_until(lambda: _exists(ticks), timeout=30)
        # The first claim's renewals fail, so its attempt is aborted once its lease runs out. The message then
        # becomes available again and its second attempt finishes.
        assert await wait_until(lambda: count(db, "message_log", queue, expected=1), timeout=30)
        await asyncio.sleep(0.5)

    lines = ticks.read_text().splitlines()
    assert lines[-1] == "retry" and set(lines[:-1]) == {"tick"}  # the first child ticked no more: it was killed
    assert len(lines) < 30  # about LEASE / 0.2 ticks, far from the minute it would have run
    assert metrics.count("handler_finished", outcome="lease_lost") == 1
    assert metrics.count("handler_finished", outcome="ok") == 1
    assert metrics.count("process_pool_worker_recycled", reason="killed") == 1
    assert await db.fetchval("SELECT attempts FROM pgbus.message_log WHERE queue_name = $1", queue) == 2
    assert any("could not be renewed before it ran out" in r.getMessage() for r in caplog.records)


async def _has(queue: str, name: str) -> bool:
    return name in events(queue)


async def _exists(path) -> bool:
    return path.exists()
