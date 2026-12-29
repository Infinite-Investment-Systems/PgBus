"""P0-3: handlers are registered in code; pgbus.registration keeps routing metadata only."""

import asyncio
import logging

import pytest

from pgbus import RegistrationNotFound
from pgbus.registry import Registry, RetryPolicy
from tests import handlers
from tests.conftest import count, listener_pid, new_host, register, registration, running_host, wait_until


async def test_registration_table_has_no_handler_function_column(db):
    columns = {
        r["column_name"]
        for r in await db.fetch(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_schema = 'pgbus' AND table_name = 'registration'"
        )
    }
    assert "handler_function" not in columns and "handler_name" in columns
    assert {"max_attempts", "backoff_base_seconds", "backoff_factor", "max_backoff_seconds"} <= columns


async def test_decorator_registers_and_the_host_runs_the_handler(bus, db, prefix, settings):
    queue = prefix + "deco"
    registry = Registry()

    @registry.handler(queue, "msg", keep_log=True, prevent_duplication=False)
    async def decorated(context, message):
        handlers.CALLS[message.queue_name].append(message.payload)

    host = new_host(bus, settings)
    host.registry = registry
    await host.sync_registrations()
    await bus.send(queue, "msg", payload="hi")
    task = asyncio.create_task(host.start())
    try:
        assert await wait_until(lambda: count(db, "message_log", queue))
    finally:
        await host.stop()
        await asyncio.wait_for(task, 30)
    assert handlers.CALLS[queue] == ["hi"]


async def test_sync_stores_routing_metadata_and_bumps_updated_at(bus, db, prefix):
    queue = prefix + "meta"
    await register(
        bus,
        registration(
            queue,
            "ok_handler",
            topic_name=prefix + "topic",
            keep_log=False,
            retry_policy=RetryPolicy(max_attempts=7, backoff_base_seconds=0.5),
        ),
    )
    row = await db.fetchrow("SELECT * FROM pgbus.registration WHERE queue_name = $1", queue)
    assert (
        row["topic_name"],
        row["keep_log"],
        row["max_attempts"],
        row["backoff_base_seconds"],
        row["backoff_factor"],
    ) == (prefix + "topic", False, 7, 0.5, None)

    await asyncio.sleep(0.05)
    await new_host(bus).sync_registrations()
    updated = await db.fetchval("SELECT updated_at FROM pgbus.registration WHERE queue_name = $1", queue)
    assert updated > row["updated_at"]
    assert (
        await db.fetchval("SELECT inserted_at FROM pgbus.registration WHERE queue_name = $1", queue)
        == row["inserted_at"]
    )


async def test_sync_writes_the_handler_name(bus, db, prefix):
    queue = prefix + "hname"
    registry = Registry()

    @registry.handler(queue, "nested")
    async def local_handler(context, message):
        pass

    registry.register(queue, "msg", handlers.ok_handler)
    assert registry.get(queue, "msg").registration.handler_name == "tests.handlers.ok_handler"

    host = new_host(bus)
    host.registry = registry
    # An operator's value is overwritten by the next sync: the column reflects the running code.
    await db.execute(
        "INSERT INTO pgbus.registration(queue_name, message_type, handler_name) VALUES ($1, 'msg', 'old.value')",
        queue,
    )
    await host.sync_registrations()

    rows = await db.fetch(
        "SELECT message_type, handler_name FROM pgbus.registration WHERE queue_name = $1 ORDER BY 1", queue
    )
    assert [tuple(r) for r in rows] == [
        ("msg", "tests.handlers.ok_handler"),
        ("nested", f"{__name__}.test_sync_writes_the_handler_name.<locals>.local_handler"),
    ]
    await bus.load_registrations()
    assert bus._registrations[(queue, "msg")].handler_name == "tests.handlers.ok_handler"


async def test_send_to_an_unregistered_pair_raises(bus, prefix):
    with pytest.raises(RegistrationNotFound) as info:
        await bus.send(prefix + "nowhere", "msg", payload="x")
    assert isinstance(info.value, LookupError)


async def test_message_type_without_a_handler_is_dead_lettered(bus, db, prefix, settings, caplog):
    """A registered type this host cannot handle: a warning at start, then NoRetry dead-lettering."""
    queue = prefix + "partial"
    await register(bus, registration(queue, "ok_handler"))
    # Registered by some other process: a row in the table, but no handler in this host.
    await db.execute(
        "INSERT INTO pgbus.registration(queue_name, message_type, prevent_duplication) VALUES($1, 'orphan', FALSE)",
        queue,
    )
    caplog.set_level(logging.WARNING, logger="pgbus.host")

    async with running_host(bus, db, [queue], settings):
        assert any("without a handler in this host (orphan)" in r.getMessage() for r in caplog.records)
        await bus.send(queue, "orphan", payload="lost")
        await bus.send(queue, "msg", payload="fine")
        assert await wait_until(lambda: count(db, "dead_letter", queue))
        assert await wait_until(lambda: count(db, "message_log", queue))

    error = await db.fetchval("SELECT last_error FROM pgbus.dead_letter WHERE queue_name = $1", queue)
    assert "NoRetry" in error and "no handler for orphan@" in error
    assert handlers.CALLS[queue] == ["fine"]


async def test_queue_without_handlers_is_skipped(bus, db, prefix, settings, caplog):
    queue, other = prefix + "mine", prefix + "notmine"
    await register(bus, registration(queue, "ok_handler"))
    caplog.set_level(logging.WARNING, logger="pgbus.host")

    host = new_host(bus, settings)
    task = asyncio.create_task(host.start([queue, other]))
    try:
        assert await wait_until(lambda: _listening(db, [queue]))
    finally:
        await host.stop()
        await asyncio.wait_for(task, 30)

    assert any(f"no handler for queue {other}" in r.getMessage() for r in caplog.records)


@pytest.mark.no_database
def test_register_validates_its_arguments():
    registry = Registry()

    def not_async(context, message):
        pass

    with pytest.raises(TypeError):
        registry.register("q", "t", not_async)
    with pytest.raises(ValueError, match="leased"):
        registry.register("q", "t", handlers.sub_ok_handler, run_as_subprocess=True, execution_mode="transactional")
    with pytest.raises(ValueError, match="isolation"):
        registry.register("q", "t", handlers.ok_handler, isolation="thread")

    entry = registry.register("q", "t", handlers.sub_ok_handler, run_as_subprocess=True)
    assert (entry.isolation, entry.execution_mode) == ("pool", "leased")
    assert registry.register("q", "u", handlers.ok_handler).execution_mode == "transactional"
    with pytest.raises(ValueError, match="already"):
        registry.register("q", "t", handlers.ok_handler)

    async def local_handler(context, message):
        pass

    registry.register("q", "local", local_handler, isolation="fresh")
    with pytest.raises(TypeError, match="module-level"):
        registry.validate()


async def _listening(db, queues):
    return await listener_pid(db, queues) is not None
