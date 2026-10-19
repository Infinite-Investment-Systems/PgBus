"""pgbus.inspect: the admin queries behind the CLI and the service."""

import datetime
import uuid

import pytest

from pgbus import Message, inspect
from tests.conftest import register, registration

UTC = datetime.timezone.utc


async def add_dead_letter(db, queue, message_type="msg", captured_ago="0 seconds", error="boom") -> uuid.UUID:
    key = uuid.uuid4()
    await db.execute(
        """INSERT INTO pgbus.dead_letter(key, queue_name, message_type, payload, attempts, last_error, captured_at)
           VALUES ($1, $2, $3, 'dead', 2, $4, now() - $5::text::interval)""",
        key,
        queue,
        message_type,
        error,
        captured_ago,
    )
    return key


async def add_log(db, queue, *, processed_at, wait, run, message_type="msg", error=None) -> None:
    """A message_log row due `wait` before it was dequeued and dequeued `run` before processed_at."""
    dequeued = processed_at - run
    await db.execute(
        """INSERT INTO pgbus.message_log(key, queue_name, message_type, payload, error, attempts, enqueued_at,
                                         scheduled_at, dequeued_at, processed_at)
           VALUES (gen_random_uuid(), $1, $2, 'p', $3, 1, $4, $4, $5, $6)""",
        queue,
        message_type,
        error,
        dequeued - wait,
        dequeued,
        processed_at,
    )


async def test_registrations_with_counts(bus, db, prefix):
    queue = prefix + "insreg"
    await register(
        bus,
        registration(queue, "ok_handler", topic_name=prefix + "t"),
        registration(queue, "ok_handler", message_type="other", keep_log=False),
    )
    await bus.send(queue, "msg", payload="a")
    await bus.send(queue, "msg", payload="b")
    await bus.defer(Message(queue_name=queue, message_type="msg", payload="later"), 600)
    await db.execute(
        "UPDATE pgbus.message SET scheduled_at = now() - interval '2 minutes' WHERE queue_name = $1 AND payload = 'a'",
        queue,
    )
    now = datetime.datetime.now(UTC)
    for ago in (1, 3 * 3600):
        await add_log(
            db,
            queue,
            processed_at=now - datetime.timedelta(seconds=ago),
            wait=datetime.timedelta(0),
            run=datetime.timedelta(0),
        )
    await add_log(db, queue, processed_at=now, wait=datetime.timedelta(0), run=datetime.timedelta(0), error="dead")
    await add_dead_letter(db, queue)
    await add_dead_letter(db, queue, captured_ago="2 days")

    rows = {r.message_type: r for r in await inspect.registrations(db) if r.queue_name == queue}

    msg = rows["msg"]
    assert (msg.queued, msg.processed, msg.dead_letters) == (3, 2, 2)
    assert msg.topic_name == prefix + "t" and msg.handler_name == "tests.handlers.ok_handler" and msg.is_active
    assert msg.keep_log and not msg.run_as_subprocess and msg.max_attempts is None
    assert datetime.timedelta(seconds=110) < msg.oldest_age < datetime.timedelta(seconds=180)
    other = rows["other"]
    assert (other.queued, other.processed, other.dead_letters, other.oldest_age) == (0, 0, 0, None)

    recent = {r.message_type: r for r in await inspect.registrations(db, since=datetime.timedelta(hours=1))}
    assert (recent["msg"].processed, recent["msg"].dead_letters) == (1, 1)


async def test_queue_stats(bus, db, prefix):
    queue, empty = prefix + "insq", prefix + "insempty"
    await register(bus, registration(queue, "ok_handler"))
    for payload in ("a", "b", "c"):
        await bus.send(queue, "msg", payload=payload)
    await bus.defer(Message(queue_name=queue, message_type="msg", payload="later"), 600)
    await db.execute(
        "UPDATE pgbus.message SET attempts = 1, locked_until = now() + interval '1 minute' "
        "WHERE queue_name = $1 AND payload = 'a'",
        queue,
    )
    await add_dead_letter(db, queue)

    nothing, stats = await inspect.queue_stats(db, [queue, empty])  # sorted by name

    assert (stats.queue_name, stats.pending, stats.scheduled, stats.leased, stats.retrying, stats.dead_letters) == (
        queue,
        2,
        1,
        1,
        1,
        1,
    )
    assert datetime.timedelta(0) <= stats.oldest_pending < datetime.timedelta(minutes=1)
    assert (nothing.queue_name, nothing.pending, nothing.dead_letters, nothing.oldest_pending) == (empty, 0, 0, None)
    assert queue in {s.queue_name for s in await inspect.queue_stats(db)}


async def test_dead_letters_by_type(db, prefix):
    queue = prefix + "insdead"
    await add_dead_letter(db, queue, "a", captured_ago="1 hour")
    await add_dead_letter(db, queue, "a")
    await add_dead_letter(db, queue, "b")
    await add_dead_letter(db, prefix + "elsewhere", "a")

    rows = await inspect.dead_letters_by_type(db, [queue])

    assert [(r.queue_name, r.message_type, r.count) for r in rows] == [(queue, "a", 2), (queue, "b", 1)]
    assert rows[0].last_captured_at - rows[0].first_captured_at > datetime.timedelta(minutes=59)
    assert {r.queue_name for r in await inspect.dead_letters_by_type(db)} >= {queue, prefix + "elsewhere"}


async def test_messages_browses_queued_and_dead_letters(bus, db, prefix):
    queue = prefix + "insmsg"
    await register(bus, registration(queue, "ok_handler"), registration(queue, "ok_handler", message_type="other"))
    await bus.send(queue, "msg", payload="low")
    await bus.send(queue, "msg", payload="high", priority=5)
    await bus.send(queue, "msg", payload="low2")
    await bus.send(queue, "other", payload="x")
    old = await add_dead_letter(db, queue, captured_ago="1 hour", error="first")
    new = await add_dead_letter(db, queue, error="second")

    queued = await inspect.messages(db, queue, "msg", "queued")
    assert [m.payload for m in queued] == ["high", "low", "low2"]  # pull order
    assert all(m.state == "queued" and m.last_error is None and m.attempts == 0 for m in queued)
    page = await inspect.messages(db, queue, "msg", "queued", limit=1, offset=1)
    assert [m.payload for m in page] == ["low"]
    assert len(await inspect.messages(db, queue, None, "queued")) == 4

    dead = await inspect.messages(db, queue, "msg", "dead_letter")
    assert [(m.key, m.last_error, m.state) for m in dead] == [
        (new, "second", "dead_letter"),
        (old, "first", "dead_letter"),
    ]
    assert dead[0].captured_at is not None
    with pytest.raises(ValueError):
        await inspect.messages(db, queue, "msg", "elsewhere")


async def test_processed_lists_the_log_in_a_window(db, prefix):
    queue = prefix + "insproc"
    base = datetime.datetime(2026, 1, 1, 12, tzinfo=UTC)
    zero = datetime.timedelta(0)
    for minutes in (0, 10, 20, 30):
        await add_log(db, queue, processed_at=base + datetime.timedelta(minutes=minutes), wait=zero, run=zero)
    await add_log(db, queue, processed_at=base, wait=zero, run=zero, message_type="other")

    rows = await inspect.processed(
        db, queue, "msg", base + datetime.timedelta(minutes=5), base + datetime.timedelta(minutes=30), limit=10
    )
    assert [r.processed_at for r in rows] == [base + datetime.timedelta(minutes=m) for m in (20, 10)]
    assert len(await inspect.processed(db, queue, None, limit=2)) == 2
    assert len(await inspect.processed(db, queue, None, limit=10)) == 5


async def test_elapsed_time_series(db, prefix):
    queue = prefix + "insseries"
    base = datetime.datetime(2026, 1, 1, 12, tzinfo=UTC)
    s = datetime.timedelta(seconds=1)
    await add_log(db, queue, processed_at=base + 10 * s, wait=2 * s, run=4 * s)
    await add_log(db, queue, processed_at=base + 20 * s, wait=4 * s, run=8 * s)
    await add_log(db, queue, processed_at=base + 70 * s, wait=1 * s, run=1 * s, error="dead-lettered rows count")
    await add_log(db, queue, processed_at=base + 3600 * s, wait=s, run=s)  # outside the window

    window = (base, base + 120 * s, datetime.timedelta(minutes=1))
    avg = await inspect.elapsed_time_series(db, queue, "msg", *window, aggregation="avg")
    assert [(b.bucket_start, b.count, b.time_to_dequeue_seconds, b.time_to_process_seconds) for b in avg] == [
        (base, 2, 3.0, 6.0),
        (base + 60 * s, 1, 1.0, 1.0),
    ]
    top = await inspect.elapsed_time_series(db, queue, "msg", *window, aggregation="max")
    assert (top[0].time_to_dequeue_seconds, top[0].time_to_process_seconds) == (4.0, 8.0)
    total = await inspect.elapsed_time_series(db, queue, None, *window, aggregation="sum")
    assert (total[0].time_to_dequeue_seconds, total[0].time_to_process_seconds) == (6.0, 12.0)
    with pytest.raises(ValueError):
        await inspect.elapsed_time_series(db, queue, "msg", *window, aggregation="median")
    with pytest.raises(ValueError):
        await inspect.elapsed_time_series(db, queue, "msg", base, base, datetime.timedelta(0))


async def test_delete_messages(bus, db, prefix):
    queue = prefix + "insdel"
    await register(bus, registration(queue, "ok_handler"))
    for payload in ("a", "b", "c"):
        await bus.send(queue, "msg", payload=payload)
    keys = [m.key for m in await inspect.messages(db, queue, "msg")]
    dead = await add_dead_letter(db, queue)

    assert await inspect.delete_messages(db, [keys[0], str(keys[1]), uuid.uuid4()]) == 2
    assert [m.key for m in await inspect.messages(db, queue, "msg")] == [keys[2]]
    assert await inspect.delete_messages(db, []) == 0
    assert await inspect.delete_messages(db, [dead]) == 0  # not a queued message
    assert await inspect.delete_messages(db, [dead], state="dead_letter") == 1
    assert await inspect.messages(db, queue, None, "dead_letter") == []
