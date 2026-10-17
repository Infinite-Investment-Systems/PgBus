"""Producer side: send, publish, defer, duplicate prevention, pool usage."""
import datetime

import pytest

from pgbus import Bus, Message
from tests.conftest import POSTGRES_URL, register, registration


async def test_send_inserts_a_message(bus, db, prefix):
    queue = prefix + "send"
    await register(bus, registration(queue, "ok_handler"))

    assert await bus.send(queue, "msg", payload="hello", priority=5, correlation_key="corr-1") is True

    row = await db.fetchrow("SELECT * FROM pgbus.message WHERE queue_name = $1", queue)
    assert (row["payload"], row["priority"], row["correlation_key"]) == ("hello", 5, "corr-1")
    assert (row["attempts"], row["locked_until"]) == (0, None)


async def test_publish_fans_out_to_every_queue_on_the_topic(bus, db, prefix):
    topic = prefix + "topic"
    q1, q2 = prefix + "pub1", prefix + "pub2"
    await register(bus,
                   registration(q1, "ok_handler", topic_name=topic),
                   registration(q2, "ok_handler", topic_name=topic))

    await bus.publish(topic, payload="event")

    rows = await db.fetch(
        "SELECT queue_name FROM pgbus.message WHERE queue_name LIKE $1 ORDER BY queue_name", prefix + "%")
    assert [r["queue_name"] for r in rows] == [q1, q2]


async def test_defer_schedules_in_the_future(bus, db, prefix):
    queue = prefix + "defer"
    await register(bus, registration(queue, "ok_handler"))

    assert await bus.defer(Message(queue_name=queue, message_type="msg", payload="later"),
                           datetime.timedelta(minutes=5))
    assert await bus.defer(Message(queue_name=queue, message_type="msg", payload="sooner"), 90.5)

    delays = dict(await db.fetch(
        "SELECT payload, scheduled_at - now() FROM pgbus.message WHERE queue_name = $1", queue))
    assert datetime.timedelta(minutes=4) < delays["later"] <= datetime.timedelta(minutes=5)
    assert datetime.timedelta(seconds=85) < delays["sooner"] <= datetime.timedelta(seconds=90.5)


async def test_schedule_at_an_aware_datetime(bus, db, prefix):
    queue = prefix + "schedule"
    await register(bus, registration(queue, "ok_handler"))
    at = datetime.datetime(2030, 1, 2, 3, 4, 5, tzinfo=datetime.timezone(datetime.timedelta(hours=-5)))

    assert await bus.schedule(Message(queue_name=queue, message_type="msg", payload="x"), at)
    assert await db.fetchval("SELECT scheduled_at FROM pgbus.message WHERE queue_name = $1", queue) == at
    with pytest.raises(ValueError, match="timezone-aware"):
        await bus.schedule(Message(queue_name=queue, message_type="msg", payload="y"), datetime.datetime(2030, 1, 1))
    with pytest.raises(ValueError, match="negative"):
        await bus.defer(Message(queue_name=queue, message_type="msg", payload="z"), -1)


async def test_duplicate_payload_is_rejected_when_prevent_duplication(bus, db, prefix):
    queue = prefix + "dup"
    await register(bus, registration(queue, "ok_handler", prevent_duplication=True))

    assert await bus.send(queue, "msg", payload="same") is True
    assert await bus.send(queue, "msg", payload="same") is False
    assert await bus.send(queue, "msg", payload="different") is True
    assert await db.fetchval("SELECT count(*) FROM pgbus.message WHERE queue_name = $1", queue) == 2


async def test_send_publish_defer_reuse_the_pooled_connection(db, prefix):
    """P0-9: the connection goes back to the pool instead of being closed and re-opened."""
    bus = await Bus.from_connection_string(POSTGRES_URL, min_pool_size=1, max_pool_size=1)
    try:
        queue, topic = prefix + "pool", prefix + "pooltopic"
        await register(bus, registration(queue, "ok_handler", topic_name=topic))
        pid_before = await bus.pool.fetchval("SELECT pg_backend_pid()")

        await bus.send(queue, "msg", payload="a")
        await bus.publish(topic, payload="b")
        await bus.defer(Message(queue_name=queue, message_type="msg", payload="c"), delay=60)

        assert await bus.pool.fetchval("SELECT pg_backend_pid()") == pid_before
    finally:
        await bus.close()
