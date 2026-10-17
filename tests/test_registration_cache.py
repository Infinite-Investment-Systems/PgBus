"""P1-4: the registration cache has a TTL and is dropped on pgbus_registration_changed."""
import asyncio
import time

import pytest

from pgbus import Bus, HostSettings, RegistrationNotFound
from pgbus.bus import REGISTRATION_CHANNEL
from tests import handlers
from tests.conftest import POSTGRES_URL, count, new_host, register, registration, running_host, wait_until
from tests.test_notify import listening


async def test_cache_is_reloaded_after_its_ttl(bus, db, prefix):
    queue = prefix + "ttl"
    await register(bus, registration(queue, "ok_handler", prevent_duplication=False))
    producer = Bus(bus.pool, registration_ttl_seconds=0.5)  # no dsn: no change notifications, TTL only

    assert await producer.send(queue, "msg", payload="same")
    # Changed behind the cache's back, without a notification.
    await db.execute("UPDATE pgbus.registration SET prevent_duplication = TRUE WHERE queue_name = $1", queue)
    assert await producer.send(queue, "msg", payload="dup")  # cached: duplicates allowed
    assert await producer.send(queue, "msg", payload="dup")
    await asyncio.sleep(0.6)
    assert await producer.send(queue, "msg", payload="once") is True
    assert await producer.send(queue, "msg", payload="once") is False  # reloaded: duplicates prevented


async def test_producer_drops_its_cache_when_a_registration_changes(bus, db, prefix):
    queue = prefix + "watch"
    await register(bus, registration(queue, "ok_handler"))
    producer = await Bus.from_connection_string(POSTGRES_URL, max_pool_size=2, registration_ttl_seconds=3600,
                                                watch_registrations=True)
    try:
        assert await producer.send(queue, "msg", payload="a")  # loads the cache and starts watching
        assert await wait_until(lambda: _watching(db), timeout=5)

        assert await bus.set_registration_active(queue, "msg", False)
        assert await wait_until(lambda: _cache_says_inactive(producer, queue), timeout=5, interval=0.05)

        assert await bus.unregister(queue, "msg")
        assert await wait_until(lambda: _send_fails(producer, queue), timeout=5, interval=0.05)
    finally:
        await producer.close()
    assert not await bus.unregister(queue, "msg")  # already gone


async def _watching(db) -> bool:
    return await db.fetchval("SELECT count(*) FROM pg_stat_activity "
                             "WHERE application_name = 'pgbus-registration-watch'") > 0


async def _cache_says_inactive(producer, queue) -> bool:
    reg = await producer._get_registration(queue, "msg")
    return reg.is_active is False


async def _send_fails(producer, queue) -> bool:
    try:
        await producer.send(queue, "msg", payload="after unregister")
    except RegistrationNotFound:
        return True
    return False


async def test_registration_changes_are_announced(bus, db, prefix):
    queue = prefix + "announce"
    async with listening(REGISTRATION_CHANNEL) as received:
        await register(bus, registration(queue, "ok_handler"))
        await bus.set_registration_active(queue, "msg", False)
        await bus.set_registration_active(prefix + "nothing", "msg", False)  # no such registration: no notice
        assert await wait_until(lambda: _count(received, 2), timeout=5, interval=0.05)
        await asyncio.sleep(0.3)
    assert len(received) == 2


async def _count(received, n) -> bool:
    return len(received) >= n


async def test_host_pauses_and_resumes_with_the_registration(bus, db, prefix):
    queue = prefix + "pause"
    await register(bus, registration(queue, "ok_handler"))
    slow_ttl = HostSettings(max_attempts=1, registration_ttl_seconds=3600)

    async with running_host(bus, db, [queue], slow_ttl):
        await bus.set_registration_active(queue, "msg", False)
        await asyncio.sleep(0.5)  # the host hears about it
        await bus.send(queue, "msg", payload="held")
        await asyncio.sleep(2.5)  # several polls
        assert handlers.CALLS[queue] == []

        resumed = time.monotonic()
        await bus.set_registration_active(queue, "msg", True)
        assert await wait_until(lambda: count(db, "message_log", queue), timeout=5, interval=0.05)
        latency = time.monotonic() - resumed

    assert handlers.CALLS[queue] == ["held"]
    assert latency < 1  # woken by the change notification, not by a poll


async def test_sync_keeps_a_paused_registration_paused(bus, db, prefix):
    queue = prefix + "stays"
    await register(bus, registration(queue, "ok_handler"))
    await bus.set_registration_active(queue, "msg", False)
    await new_host(bus).sync_registrations()
    assert await db.fetchval("SELECT is_active FROM pgbus.registration WHERE queue_name = $1", queue) is False


def test_negative_ttl_is_rejected():
    with pytest.raises(ValueError):
        Bus(None, registration_ttl_seconds=-1)


async def test_from_connection_string_does_not_watch_by_default(bus, db, prefix):
    queue = prefix + "nowatch"
    await register(bus, registration(queue, "ok_handler"))
    assert await bus.send(queue, "msg", payload="a")  # loads the cache
    assert bus._watch_task is None
