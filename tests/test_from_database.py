"""Registry.from_database(): the opt-in loader for deployments migrating from table-driven dispatch."""

import asyncio
import logging

import pytest

from pgbus import HandlerLoadError
from pgbus.registry import Registry
from tests import handlers
from tests.conftest import POSTGRES_URL, count, wait_until


async def add_row(db, queue: str, handler_name: str | None, message_type: str = "msg", **columns) -> None:
    names = ["queue_name", "message_type", "handler_name", *columns]
    values = [queue, message_type, handler_name, *columns.values()]
    placeholders = ", ".join(f"${i}" for i in range(1, len(values) + 1))
    await db.execute(f"INSERT INTO pgbus.registration({', '.join(names)}) VALUES ({placeholders})", *values)


async def load(db, queue: str, **kwargs) -> Registry:
    kwargs.setdefault("allowed_modules", ["tests.handlers"])
    return await Registry.from_database(db, queues=[queue], **kwargs)


async def test_rows_become_registrations(db, prefix):
    queue = prefix + "fromdb"
    await add_row(
        db,
        queue,
        "tests.handlers.ok_handler",
        topic_name=prefix + "topic",
        keep_log=True,
        prevent_duplication=False,
        max_attempts=7,
        backoff_factor=3.0,
        description="from the table",
    )
    await add_row(db, queue, "tests.handlers.sub_ok_handler", message_type="sub", run_as_subprocess=True)

    registry = await load(db, queue)

    assert registry.loaded_from_database and registry.allowed_modules == ("tests.handlers",)
    entry = registry.get(queue, "msg")
    assert entry.handler is handlers.ok_handler and entry.isolation == "inproc"
    assert entry.execution_mode == "transactional"
    r = entry.registration
    assert (r.topic_name, r.keep_log, r.prevent_duplication, r.description) == (
        prefix + "topic",
        True,
        False,
        "from the table",
    )
    assert (r.max_attempts, r.backoff_base_seconds, r.backoff_factor) == (7, None, 3.0)
    assert r.handler_name == "tests.handlers.ok_handler"
    sub = registry.get(queue, "sub")
    assert sub.handler is handlers.sub_ok_handler and sub.isolation == "fresh" and sub.execution_mode == "leased"
    assert not Registry().loaded_from_database


async def test_defaults_override_the_isolation_of_subprocess_rows_only(db, prefix):
    queue = prefix + "fromdbdef"
    await add_row(db, queue, "tests.handlers.ok_handler")
    await add_row(db, queue, "tests.handlers.sub_ok_handler", message_type="sub", run_as_subprocess=True)

    registry = await load(db, queue, isolation="pool", lease_seconds=5)

    assert registry.get(queue, "sub").isolation == "pool"
    assert registry.get(queue, "msg").isolation == "inproc"
    assert registry.get(queue, "msg").lease_seconds == 5
    with pytest.raises(TypeError, match="keep_log"):
        await load(db, queue, keep_log=True)
    with pytest.raises(ValueError, match="allowed_modules"):
        await load(db, queue, allowed_modules=[])


async def test_handler_attr_names_the_function_inside_the_named_module(db, prefix):
    queue = prefix + "fromdbattr"
    await add_row(db, queue, "tests.handlers")

    registry = await load(db, queue, handler_attr="ok_handler")

    assert registry.get(queue, "msg").handler is handlers.ok_handler


@pytest.mark.parametrize(
    ("handler_name", "allowed", "reason"),
    [
        (None, ["tests.handlers"], "NULL"),
        ("  ", ["tests.handlers"], "NULL"),
        ("tests.handlers.ok_handler", ["tests.other"], "outside the allowed modules"),
        # A prefix only counts at a dot: "tests.hand" does not allow "tests.handlers".
        ("tests.handlers.ok_handler", ["tests.hand"], "outside the allowed modules"),
        ("tests.handlers.no_such_handler", ["tests.handlers"], "no attribute no_such_handler"),
        ("tests.no_such_module.handler", ["tests"], "tests has no attribute no_such_module"),
        ("tests.handlers._touch", ["tests.handlers"], "not an async function"),
        # Reachable through the allowed module, but defined elsewhere.
        ("tests.handlers.asyncio.sleep", ["tests.handlers"], "defined in asyncio"),
    ],
)
async def test_rows_the_loader_refuses(db, prefix, handler_name, allowed, reason):
    queue = prefix + "fromdbbad"
    await add_row(db, queue, "tests.handlers.ok_handler", message_type="good")
    await add_row(db, queue, handler_name, message_type="bad")

    with pytest.raises(HandlerLoadError, match=reason) as info:
        await load(db, queue, allowed_modules=allowed)

    assert (info.value.queue_name, info.value.message_type) == (queue, "bad")
    assert f"bad@{queue}" in str(info.value)


async def test_a_host_built_from_the_table_processes_messages_and_warns(bus, db, prefix, settings, caplog):
    from pgbus import Host

    queue = prefix + "fromdbhost"
    await add_row(db, queue, "tests.handlers.ok_handler", keep_log=True, prevent_duplication=False)
    registry = await load(db, queue)
    host = Host(bus, POSTGRES_URL, settings, registry=registry)

    caplog.set_level(logging.WARNING, logger="pgbus.host")
    await bus.send(queue, "msg", payload="hello")
    task = asyncio.create_task(host.start())
    try:
        assert await wait_until(lambda: count(db, "message_log", queue, expected=1))
    finally:
        await host.stop()
        await asyncio.wait_for(task, 30)

    assert handlers.CALLS[queue] == ["hello"]
    warnings = [r for r in caplog.records if "Registry.from_database" in r.getMessage()]
    assert len(warnings) == 1 and "tests.handlers" in warnings[0].getMessage()
    # The host keeps the handler name it loaded.
    assert await db.fetchval("SELECT handler_name FROM pgbus.registration WHERE queue_name = $1", queue) == (
        "tests.handlers.ok_handler"
    )
