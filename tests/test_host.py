"""Consumer side: PgBusHost processing, retries, dead-lettering, subprocess handlers, stop, reconnect."""
import asyncio
import logging

from infsystems.pgbus.bus_model import PgBusMessage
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


async def test_worker_failure_is_logged_with_the_queue_name(bus, db, prefix, settings, caplog):
    """P0-11: an exception escaping the worker loop is logged by the done-callback.

    The trigger is P0-1: a DB error on the shared connection aborts the transaction, so dead-lettering fails too.
    """
    queue = prefix + "dberr"
    await register(bus, registration(queue, "db_error_handler"))
    caplog.set_level(logging.ERROR, logger="infsystems.pgbus.PgBusHost")

    async with running_host(bus, db, [queue], settings):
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
