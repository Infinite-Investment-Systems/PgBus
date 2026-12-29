"""P1-11: seconds-based adaptive polling and timedelta / datetime deferral."""

import asyncio
import datetime
import time

from pgbus import HostSettings, Message
from tests import handlers
from tests.conftest import count, register, registration, running_host, wait_until


async def test_deferred_message_is_delivered_soon_after_it_is_due(bus, db, prefix, settings):
    """No notification announces a deferred message; the adaptive poll finds it within seconds."""
    queue = prefix + "deferpoll"
    await register(bus, registration(queue, "ok_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.defer(Message(queue_name=queue, message_type="msg", payload="later"), datetime.timedelta(seconds=2))
        due = time.monotonic() + 2
        await asyncio.sleep(1)
        assert handlers.CALLS[queue] == []
        assert await wait_until(lambda: count(db, "message_log", queue), timeout=10)
        latency = time.monotonic() - due

    assert handlers.CALLS[queue] == ["later"]
    assert latency < 4  # polls at 1, 3 and 7 s after start; far below the 60 s poll interval


async def test_poll_backs_off_from_one_second_and_resets_when_work_is_found(bus, db, prefix):
    queue = prefix + "backoff"
    await register(bus, registration(queue, "ok_handler"))
    settings = HostSettings(max_attempts=1, poll_interval_seconds=4)

    async with running_host(bus, db, [queue], settings) as host:
        polls = []
        original_wake = host._wake

        async def recording_wake(queue_name):
            polls.append(time.monotonic())
            await original_wake(queue_name)

        await asyncio.sleep(0.3)  # past the start-up drain
        host._wake = recording_wake  # only the poll loop wakes the queue: nothing is sent yet
        await asyncio.sleep(7.3)
        gaps = [round(b - a, 1) for a, b in zip(polls, polls[1:], strict=False)]
        # The first poll comes 1 s after start, then the waits double up to the 4 s interval.
        assert len(polls) == 3, gaps
        assert abs(polls[1] - polls[0] - 2) < 0.4 and abs(polls[2] - polls[1] - 4) < 0.4, gaps

        polls.clear()
        await bus.send(queue, "msg", payload="work")
        sent = time.monotonic()
        assert await wait_until(lambda: count(db, "message_log", queue), timeout=5, interval=0.05)
        assert await wait_until(lambda: _polled_after(polls, sent), timeout=5, interval=0.05)
        # The notification wakes the queue at once; the worker finding work resets the poll to 1 s, so the
        # next poll follows about a second later instead of up to 4 s.
        assert polls[-1] - sent < 2.5


async def _polled_after(polls, moment) -> bool:
    return len([p for p in polls if p > moment + 0.5]) >= 1


async def test_deferred_message_on_an_idle_queue_is_pulled_when_due(bus, db, prefix):
    """The defer notifies the queue; the host's empty pull arms its timer for the due time (no polling here)."""
    queue = prefix + "defertimer"
    await register(bus, registration(queue, "ok_handler"))
    idle = HostSettings(max_attempts=1, poll_interval_seconds=60)

    async with running_host(bus, db, [queue], idle, polling=False):
        await asyncio.sleep(0.5)
        await bus.defer(Message(queue_name=queue, message_type="msg", payload="later"), 3)
        due = time.monotonic() + 3
        assert await wait_until(lambda: count(db, "message_log", queue), timeout=10, interval=0.05)
        latency = time.monotonic() - due

    assert handlers.CALLS[queue] == ["later"]
    assert -0.2 < latency < 1


async def test_deferred_message_queued_before_start_is_pulled_when_due(bus, db, prefix):
    """The start-up drain finds nothing due and arms the timer for the deferred message."""
    queue = prefix + "deferstart"
    await register(bus, registration(queue, "ok_handler"))
    await bus.defer(Message(queue_name=queue, message_type="msg", payload="later"), 3)
    due = time.monotonic() + 3
    idle = HostSettings(max_attempts=1, poll_interval_seconds=60)

    async with running_host(bus, db, [queue], idle, polling=False):
        assert await wait_until(lambda: count(db, "message_log", queue), timeout=10, interval=0.05)
        latency = time.monotonic() - due

    assert -0.2 < latency < 1


async def test_paused_deferred_messages_arm_no_timer(bus, db, prefix):
    queue = prefix + "deferpaused"
    await register(bus, registration(queue, "ok_handler"))
    await bus.set_registration_active(queue, "msg", False)
    await bus.defer(Message(queue_name=queue, message_type="msg", payload="later"), 30)

    async with running_host(bus, db, [queue], HostSettings(max_attempts=1), polling=False) as host:
        await asyncio.sleep(0.5)
        assert queue not in host._retry_timers
