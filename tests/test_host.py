"""Consumer side: PgBusHost processing, retries, dead-lettering, subprocess handlers, stop, reconnect."""
import asyncio
import contextlib
import logging

from infsystems.pgbus.bus_model import PgBusHostSettings, PgBusMessage
from tests import handlers
from tests.conftest import count, listener_pid, register, registration, running_host, wait_until


def lines(path):
    return path.read_text().splitlines() if path.exists() else []


async def test_message_is_processed_logged_and_deleted(bus, db, prefix, settings):
    queue = prefix + "ok"
    await register(bus, registration(queue, "ok_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="hello")
        assert await wait_until(lambda: count(db, "message_log", queue))

    assert handlers.CALLS[queue] == ["hello"]
    assert await count(db, "message", queue) == 0
    assert await db.fetchval("SELECT error FROM pgbus.message_log WHERE queue_name = $1", queue) is None


async def test_backlog_is_drained_on_start_in_priority_order(bus, db, prefix, settings):
    queue = prefix + "prio"
    await register(bus, registration(queue, "ok_handler"))
    for payload, priority in (("low", 0), ("high", 9), ("mid", 5)):
        await bus.send(queue, "msg", payload=payload, priority=priority)

    async with running_host(bus, db, [queue], settings):
        assert await wait_until(lambda: count(db, "message_log", queue, expected=3))

    assert handlers.CALLS[queue] == ["high", "mid", "low"]


async def test_failing_handler_is_retried_then_dead_lettered(bus, db, prefix, settings):
    queue = prefix + "fail"
    await register(bus, registration(queue, "failing_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="bad")
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    assert len(handlers.CALLS[queue]) == settings.retry_count + 1
    error = await db.fetchval("SELECT error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert "failing_handler always fails" in error
    assert await count(db, "message", queue) == 0
    assert await db.fetchval("SELECT error FROM pgbus.message_log WHERE queue_name = $1", queue) == error


async def test_no_retry_exception_dead_letters_after_one_attempt(bus, db, prefix, settings):
    queue = prefix + "noretry"
    await register(bus, registration(queue, "no_retry_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="once")
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    assert handlers.CALLS[queue] == ["once"]


async def test_not_implemented_error_is_dead_lettered_without_retry(bus, db, prefix, settings):
    queue = prefix + "notimpl"
    await register(bus, registration(queue, "not_implemented_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="once")
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    assert handlers.CALLS[queue] == ["once"]
    error = await db.fetchval("SELECT error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert "NotImplementedError: nothing handles this" in error


async def test_deferred_message_is_not_processed_early(bus, db, prefix, settings):
    queue = prefix + "deferhost"
    await register(bus, registration(queue, "ok_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.defer(PgBusMessage(queue_name=queue, message_type="msg", payload="later"), minutes_in_future=1)
        await bus.send(queue, "msg", payload="now")
        assert await wait_until(lambda: count(db, "message_log", queue))
        await asyncio.sleep(2)

    assert handlers.CALLS[queue] == ["now"]
    assert await count(db, "message", queue) == 1


async def test_subprocess_handler_success(bus, db, prefix, settings, tmp_path):
    queue = prefix + "subok"
    marker = tmp_path / "calls.txt"
    await register(bus, registration(queue, "sub_ok_handler", run_as_subprocess=True))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload=str(marker))
        assert await wait_until(lambda: count(db, "message_log", queue), timeout=60)

    assert lines(marker) == ["ok"]
    assert await count(db, "dead_letter", queue) == 0


async def test_subprocess_exception_reaches_the_dead_letter(bus, db, prefix, settings, tmp_path):
    queue = prefix + "subraise"
    marker = tmp_path / "calls.txt"
    await register(bus, registration(queue, "sub_raise_handler", run_as_subprocess=True))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload=str(marker))
        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=90)

    assert lines(marker) == ["raise"] * (settings.retry_count + 1)
    error = await db.fetchval("SELECT error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert "boom from the sub-process" in error
    assert "exited with code" not in error  # the child's own exception, not the exit-code wrapper


async def test_subprocess_that_exits_without_raising_is_not_a_success(bus, db, prefix, settings, tmp_path):
    """P0-5: a child that dies (here os._exit(3)) must not have its message logged as processed and deleted."""
    queue = prefix + "subexit"
    marker = tmp_path / "calls.txt"
    await register(bus, registration(queue, "sub_exit_handler", run_as_subprocess=True))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload=str(marker))
        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=90)

    assert lines(marker) == ["exit"] * (settings.retry_count + 1)
    error = await db.fetchval("SELECT error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert "exited with code 3" in error


async def test_subprocess_no_retry_exception_is_not_retried(bus, db, prefix, settings, tmp_path):
    """P0-2: NoRetryException raised in a sub-process reaches the parent as the same class."""
    queue = prefix + "subnoretry"
    marker = tmp_path / "calls.txt"
    await register(bus, registration(queue, "sub_no_retry_handler", run_as_subprocess=True))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload=str(marker))
        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=90)

    assert lines(marker) == ["no-retry"]
    error = await db.fetchval("SELECT error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert "NoRetryException" in error and "do not retry this one" in error


async def test_db_error_in_handler_ends_in_dead_letter(bus, db, prefix, settings):
    """P0-1: a DB error on the shared connection is retried and dead-lettered instead of poisoning the transaction."""
    queue = prefix + "dberr"
    await register(bus, registration(queue, "db_error_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="x")
        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=10)
        await bus.send(queue, "msg", payload="y")  # the queue is not blocked
        assert await wait_until(lambda: count(db, "dead_letter", queue, expected=2), timeout=10)

    attempts = settings.retry_count + 1
    assert handlers.CALLS[queue] == ["x"] * attempts + ["y"] * attempts
    error = await db.fetchval("SELECT error FROM pgbus.dead_letter WHERE queue_name = $1 LIMIT 1", queue)
    assert "DivisionByZeroError" in error
    assert await count(db, "message", queue) == 0
    assert await count(db, "message_log", queue) == 2


async def test_failed_attempt_writes_never_commit(bus, db, prefix, settings):
    """P0-1: rows written through the shared connection by failing attempts are rolled back."""
    queue = prefix + "partial"
    await register(bus, registration(queue, "write_then_fail_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="x")
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    assert len(handlers.CALLS[queue]) == settings.retry_count + 1
    assert await count(db, "public.pgbus_test_side_effect", queue) == 0
    assert await count(db, "message", queue) == 0


async def test_only_the_successful_attempt_commits(bus, db, prefix, settings):
    """P0-1: when a retry succeeds, the earlier failed attempt's writes do not commit with it."""
    queue = prefix + "retryok"
    await register(bus, registration(queue, "write_then_fail_once_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="x")
        assert await wait_until(lambda: count(db, "message_log", queue))

    assert handlers.CALLS[queue] == ["x", "x"]
    assert await count(db, "public.pgbus_test_side_effect", queue) == 1
    assert await count(db, "dead_letter", queue) == 0


async def test_swallowed_db_error_is_a_failed_attempt(bus, db, prefix, settings):
    """P0-1: a handler that hides a DB error cannot leave the worker transaction aborted."""
    queue = prefix + "swallow"
    await register(bus, registration(queue, "swallowed_db_error_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="x")
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    assert len(handlers.CALLS[queue]) == settings.retry_count + 1
    assert await count(db, "message", queue) == 0


async def test_worker_failure_is_logged_with_the_queue_name(bus, db, prefix, settings, caplog):
    """P0-11: an exception escaping the worker loop is logged by the done-callback."""
    queue = prefix + "workerfail"
    await register(bus, registration(queue, "ok_handler"))
    caplog.set_level(logging.ERROR, logger="infsystems.pgbus.PgBusHost")

    async with running_host(bus, db, [queue], settings) as host:
        async def broken_pull(*args, **kwargs):
            raise RuntimeError("pull failed")

        host._pull_and_lock = broken_pull
        await bus.send(queue, "msg", payload="x")

        async def logged():
            return any(r.getMessage() == f"Worker for queue {queue} failed" for r in caplog.records)

        assert await wait_until(logged)


async def test_no_new_workers_after_stop(bus, db, prefix, settings):
    """P0-11: once stop() is called, notifications no longer launch workers."""
    queue = prefix + "stop"
    await register(bus, registration(queue, "ok_handler"))

    async with running_host(bus, db, [queue], settings) as host:
        await host.stop()
        await bus.send(queue, "msg", payload="after stop")
        await asyncio.sleep(3)
        assert handlers.CALLS[queue] == []
        assert await count(db, "message", queue) == 1


async def test_listener_reconnects_after_its_backend_is_terminated(bus, db, prefix, settings):
    """P0-8 / P0-12: the keepalive notices the dead connection and the listener reconnects."""
    queue = prefix + "reconnect"
    await register(bus, registration(queue, "ok_handler"))

    async with running_host(bus, db, [queue], settings):
        old_pid = await listener_pid(db, [queue])
        assert await db.fetchval("SELECT pg_terminate_backend($1)", old_pid)

        async def reconnected():
            pid = await listener_pid(db, [queue])
            return pid is not None and pid != old_pid

        # keepalive interval (20 s for a 1-minute timeout) plus at most 7.5 s of back-off
        assert await wait_until(reconnected, timeout=45)
        await bus.send(queue, "msg", payload="after reconnect")
        assert await wait_until(lambda: count(db, "message_log", queue), timeout=10)

    assert handlers.CALLS[queue] == ["after reconnect"]


async def test_message_sent_while_worker_sees_empty_queue_is_not_lost(bus, db, prefix):
    """P1-2: a NOTIFY that arrives while the only worker is exiting after an empty pull still gets processed."""
    queue = prefix + "wakeup"
    await register(bus, registration(queue, "ok_handler"))
    # A poll timeout far beyond the test's patience, so only the wake-up path can deliver the second message.
    slow_poll = PgBusHostSettings(retry_count=0, retry_wait_time=0.01, timeout_in_minutes=10, max_workers_per_queue=1)

    async with running_host(bus, db, [queue], slow_poll) as host:
        original_pull = host._pull_and_lock
        raced = False

        async def pull_then_send(queue_name, conn):
            nonlocal raced
            message = await original_pull(queue_name, conn)
            if message is None and handlers.CALLS[queue] == ["first"] and not raced:
                raced = True
                # The worker has seen an empty queue but still holds its permit: send now and give the
                # notification time to reach the listener before the worker exits.
                await bus.send(queue, "msg", payload="second")
                await asyncio.sleep(1)
            return message

        host._pull_and_lock = pull_then_send
        await bus.send(queue, "msg", payload="first")
        assert await wait_until(lambda: count(db, "message_log", queue, expected=2), timeout=10)

    assert raced
    assert handlers.CALLS[queue] == ["first", "second"]


async def test_workers_grow_with_the_backlog_up_to_the_limit(bus, db, prefix):
    """P1-16: one worker per wake-up, and each worker that finds a message starts a sibling while permits remain."""
    queue = prefix + "siblings"
    await register(bus, registration(queue, "concurrency_handler"))
    for _ in range(6):
        await bus.send(queue, "msg", payload="1")
    three_workers = PgBusHostSettings(retry_count=0, retry_wait_time=0.01, timeout_in_minutes=1,
                                      max_workers_per_queue=3)

    async with running_host(bus, db, [queue], three_workers) as host:
        assert await wait_until(lambda: count(db, "message_log", queue, expected=6), timeout=15)
        # The backlog is gone, so every worker has exited.
        assert await wait_until(lambda: _no_workers(host), timeout=5)
        await bus.send(queue, "msg", payload="0")
        assert await wait_until(lambda: count(db, "message_log", queue, expected=7))

    assert handlers.PEAK[queue] == 3
    assert len(handlers.CALLS[queue]) == 7


async def _no_workers(host):
    return not host._puller_tasks


async def test_notification_while_exiting_worker_releases_its_connection_is_not_lost(bus, db, prefix):
    """P1-2: a NOTIFY arriving after the worker's final wake check, while it still holds its permit, is not lost."""
    queue = prefix + "lateexit"
    await register(bus, registration(queue, "ok_handler"))
    slow_poll = PgBusHostSettings(retry_count=0, retry_wait_time=0.01, timeout_in_minutes=10, max_workers_per_queue=1)
    original_connection = bus.connection
    raced = False

    @contextlib.asynccontextmanager
    async def connection_that_pauses_on_exit(*args, **kwargs):
        nonlocal raced
        async with original_connection(*args, **kwargs) as conn:
            yield conn
            if handlers.CALLS[queue] == ["first"] and not raced:
                raced = True
                # The worker has passed its wake check and is returning its connection, permit still held.
                await bus.send(queue, "msg", payload="second", conn=db)
                await asyncio.sleep(1)

    bus.connection = connection_that_pauses_on_exit
    async with running_host(bus, db, [queue], slow_poll):
        await bus.send(queue, "msg", payload="first")
        assert await wait_until(lambda: count(db, "message_log", queue, expected=2), timeout=10)

    assert raced
    assert handlers.CALLS[queue] == ["first", "second"]


async def test_message_whose_registration_disappears_is_dead_lettered(bus, db, prefix, settings):
    """A registration deleted while its message is in flight must not strand the message."""
    queue = prefix + "vanish"
    await register(bus, registration(queue, "ok_handler"))

    async with running_host(bus, db, [queue], settings) as host:
        original_pull = host._pull_and_lock

        async def pull_then_unregister(queue_name, conn):
            message = await original_pull(queue_name, conn)
            if message is not None:
                await db.execute("DELETE FROM pgbus.registration WHERE queue_name = $1", queue)
                bus.registration_map.clear()
            return message

        host._pull_and_lock = pull_then_unregister
        await bus.send(queue, "msg", payload="x")
        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=5)

    error = await db.fetchval("SELECT error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert "is not registered" in error
    assert await count(db, "message", queue) == 0
    assert await count(db, "message_log", queue) == 0


async def test_queue_name_with_quotes_works(bus, db, prefix, settings):
    queue = prefix + "client's \"files\""
    await register(bus, registration(queue, "ok_handler"))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="x")
        assert await wait_until(lambda: count(db, "message_log", queue))
