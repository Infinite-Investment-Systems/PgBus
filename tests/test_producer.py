"""Producer side: send, publish, defer, duplicate prevention, pool usage."""
import asyncio
import datetime

import pytest

from infsystems.pgbus.PgBus import PgBus
from infsystems.pgbus.bus_model import PgBusMessage
from tests.conftest import POSTGRES_URL, register, registration


async def test_send_inserts_a_message(bus, db, prefix):
    queue = prefix + "send"
    await register(bus, registration(queue, "ok_handler"))

    assert await bus.send(queue, "msg", payload="hello", priority=5, correlation_key="corr-1") is True

    row = await db.fetchrow("SELECT * FROM pgbus.message WHERE queue_name = $1", queue)
    assert (row["payload"], row["priority"], row["correlation_key"]) == ("hello", 5, "corr-1")
    assert row["dequeued_at"] is None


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

    assert await bus.defer(PgBusMessage(queue_name=queue, message_type="msg", payload="later"), minutes_in_future=5)

    delay = await db.fetchval(
        "SELECT scheduled_at - LOCALTIMESTAMP FROM pgbus.message WHERE queue_name = $1", queue)
    assert datetime.timedelta(minutes=4) < delay <= datetime.timedelta(minutes=5)


async def test_duplicate_payload_is_rejected_when_prevent_duplication(bus, db, prefix):
    queue = prefix + "dup"
    await register(bus, registration(queue, "ok_handler", prevent_duplication=True))

    assert await bus.send(queue, "msg", payload="same") is True
    assert await bus.send(queue, "msg", payload="same") is False
    assert await bus.send(queue, "msg", payload="different") is True
    assert await db.fetchval("SELECT count(*) FROM pgbus.message WHERE queue_name = $1", queue) == 2


async def test_send_publish_defer_reuse_the_pooled_connection(db, prefix):
    """P0-9: the connection goes back to the pool instead of being closed and re-opened."""
    bus = await PgBus.from_connection_string(POSTGRES_URL, min_pool_size=1, max_pool_size=1)
    try:
        queue, topic = prefix + "pool", prefix + "pooltopic"
        await register(bus, registration(queue, "ok_handler", topic_name=topic))
        pid_before = await bus.pool.fetchval("SELECT pg_backend_pid()")

        await bus.send(queue, "msg", payload="a")
        await bus.publish(topic, payload="b")
        await bus.defer(PgBusMessage(queue_name=queue, message_type="msg", payload="c"), minutes_in_future=1)

        assert await bus.pool.fetchval("SELECT pg_backend_pid()") == pid_before
    finally:
        await bus.pool.close()


@pytest.mark.parametrize("operation", ["send", "defer", "publish"])
async def test_concurrent_duplicates_insert_exactly_one_row(db, prefix, operation):
    """The duplicate check and the insert are atomic with respect to other senders of the same payload."""
    queue, topic = prefix + "race", prefix + "racetopic"
    bus = await PgBus.from_connection_string(POSTGRES_URL, min_pool_size=20, max_pool_size=20)
    try:
        await register(bus, registration(queue, "ok_handler", topic_name=topic, prevent_duplication=True))
        await bus.build_registration_map()

        def produce(payload):
            if operation == "send":
                return bus.send(queue, "msg", payload=payload)
            if operation == "publish":
                return bus.publish(topic, payload=payload)
            return bus.defer(PgBusMessage(queue_name=queue, message_type="msg", payload=payload), minutes_in_future=5)

        for n in range(5):
            results = await asyncio.gather(*(produce(f"same {n}") for _ in range(20)))
            assert await db.fetchval(
                "SELECT count(*) FROM pgbus.message WHERE queue_name = $1 AND payload = $2", queue, f"same {n}") == 1
            if operation != "publish":  # publish returns None
                assert sorted(results) == [False] * 19 + [True]
    finally:
        await bus.pool.close()


async def test_concurrent_sends_without_prevent_duplication_all_insert(bus, db, prefix):
    queue = prefix + "norace"
    await register(bus, registration(queue, "ok_handler"))

    assert all(await asyncio.gather(*(bus.send(queue, "msg", payload="same") for _ in range(20))))
    assert await db.fetchval("SELECT count(*) FROM pgbus.message WHERE queue_name = $1", queue) == 20


async def test_a_due_message_does_not_block_a_deferral(bus, db, prefix):
    """As in 0.1.0: defer only counts messages scheduled in the future as duplicates, send counts every message."""
    queue = prefix + "defdup"
    await register(bus, registration(queue, "ok_handler", prevent_duplication=True))
    message = PgBusMessage(queue_name=queue, message_type="msg", payload="same")

    assert await bus.send(queue, "msg", payload="same") is True
    assert await bus.defer(message, minutes_in_future=5) is True
    assert await bus.defer(message, minutes_in_future=5) is False
    assert await bus.send(queue, "msg", payload="same") is False
