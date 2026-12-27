"""NotificationListener details that need no running host."""
import asyncio

import pytest

from infsystems.pgbus.pgbus_listener import NotificationListener

pytestmark = pytest.mark.no_database


async def test_push_collapses_pending_notifications_per_channel():
    """P1-15: under ListenPolicy.LAST the per-channel queue never holds more than one pending notification."""
    queue = asyncio.Queue()
    push = NotificationListener._get_push_callback(queue, collapse=True)
    for i in range(1000):
        push(None, None, "q", str(i))

    assert queue.qsize() == 1
    assert queue.get_nowait().payload == "999"


async def test_push_keeps_every_notification_without_collapse():
    queue = asyncio.Queue()
    push = NotificationListener._get_push_callback(queue)
    for i in range(3):
        push(None, None, "q", str(i))

    assert queue.qsize() == 3
