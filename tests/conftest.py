"""Integration-test fixtures. Requires POSTGRES_URL (environment or a .env file); without it only the tests
marked no_database run."""

import asyncio
import contextlib
import os
import time
import uuid
from collections.abc import Awaitable, Callable

import asyncpg
import pytest
from dotenv import find_dotenv, load_dotenv

from pgbus import Bus, Host, HostSettings, schema
from pgbus.registry import Registry
from tests import handlers

load_dotenv(find_dotenv())
POSTGRES_URL = os.getenv("POSTGRES_URL")
# Test-only table that handlers write to through the shared connection, to observe what commits.
SIDE_EFFECT_SQL = "CREATE TABLE IF NOT EXISTS public.pgbus_test_side_effect (queue_name TEXT NOT NULL, payload TEXT)"


def pytest_collection_modifyitems(config, items):
    if POSTGRES_URL:
        return
    skip = pytest.mark.skip(reason="POSTGRES_URL is not set")
    for item in items:
        if item.get_closest_marker("no_database") is None:
            item.add_marker(skip)


@pytest.fixture(scope="session", autouse=True)
def database_schema():
    """Bring the test database to the current schema once."""
    if not POSTGRES_URL:
        return

    async def _apply():
        conn = await asyncpg.connect(POSTGRES_URL)
        try:
            await schema.migrate(conn)  # creates the schema, or converts a version 1 test database
            await conn.execute(SIDE_EFFECT_SQL)
        finally:
            await conn.close()

    asyncio.run(_apply())


@pytest.fixture
def prefix():
    """Unique queue-name prefix for one test; every row it creates is removed afterwards."""
    return f"t{uuid.uuid4().hex[:10]}_"


@pytest.fixture
async def db(prefix):
    conn = await asyncpg.connect(POSTGRES_URL)
    try:
        yield conn
    finally:
        for table in (
            "pgbus.message",
            "pgbus.dead_letter",
            "pgbus.message_log",
            "pgbus.registration",
            "public.pgbus_test_side_effect",
        ):
            await conn.execute(f"DELETE FROM {table} WHERE queue_name LIKE $1", prefix + "%")
        for record in (handlers.CALLS, handlers.CONNECTIONS):
            for queue in [q for q in record if q.startswith(prefix)]:
                del record[queue]
        await conn.close()


@pytest.fixture
async def bus():
    pg_bus = await Bus.from_connection_string(POSTGRES_URL, max_pool_size=10)
    try:
        yield pg_bus
    finally:
        await pg_bus.close()


@pytest.fixture
def settings():
    return HostSettings(max_attempts=3, backoff_base_seconds=0.01, max_workers_per_queue=1)


# The handlers of the running test; every host the test creates uses this registry.
REGISTRY = Registry()


@pytest.fixture(autouse=True)
def _fresh_registry():
    global REGISTRY
    REGISTRY = Registry()
    yield


def registration(queue: str, handler: str, message_type: str = "msg", **kwargs) -> dict:
    """Arguments for Registry.register(): `handler` names a function in tests.handlers."""
    kwargs.setdefault("keep_log", True)
    kwargs.setdefault("prevent_duplication", False)
    return dict(queue_name=queue, message_type=message_type, handler=getattr(handlers, handler), **kwargs)


async def register(bus: Bus, *regs: dict) -> None:
    """Register the handlers in the test's registry and write their routing metadata to the database."""
    for reg in regs:
        REGISTRY.register(**reg)
    await new_host(bus).sync_registrations()


def new_host(bus: Bus, settings: HostSettings | None = None) -> Host:
    return Host(bus, POSTGRES_URL, settings, registry=REGISTRY)


async def count(db: asyncpg.Connection, table: str, queue: str, expected: int | None = None) -> int | bool:
    """Row count for one queue; with `expected`, whether the count equals it (handy inside wait_until).

    `table` is a pgbus table name, or a schema-qualified one such as public.pgbus_test_side_effect.
    """
    table = table if "." in table else f"pgbus.{table}"
    n = await db.fetchval(f"SELECT count(*) FROM {table} WHERE queue_name = $1", queue)
    return n if expected is None else n == expected


async def wait_until(predicate: Callable[[], Awaitable[bool]], timeout: float = 15, interval: float = 0.2) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await predicate():
            return True
        await asyncio.sleep(interval)
    return await predicate()


async def listener_pid(db: asyncpg.Connection, queues: list[str]) -> int | None:
    return await db.fetchval(
        "SELECT pid FROM pg_stat_activity WHERE application_name = left($1, 63) LIMIT 1",
        "pgbus-host-" + "-".join(queues),
    )


@contextlib.asynccontextmanager
async def running_host(
    bus: Bus, db: asyncpg.Connection, queues: list[str], settings: HostSettings, polling: bool = True
):
    """Run Host.start() in the background until its listener connection is up.

    polling=False turns the adaptive poll off, so only notifications (and retry timers) wake the queues.
    """
    host = new_host(bus, settings)
    if not polling:
        host._poll_loop = _no_polling
    task = await start_host(host, db, queues)
    try:
        yield host
    finally:
        await host.stop()
        await asyncio.wait_for(task, timeout=30)  # stop() makes start() return


async def start_host(host: Host, db: asyncpg.Connection, queues: list[str]) -> asyncio.Task:
    """Run host.start(queues) as a task and return it once the listener connection is up."""
    task = asyncio.create_task(host.start(list(queues)))
    assert await wait_until(lambda: _has_listener(db, queues, task)), "listener did not connect"
    return task


async def _has_listener(db, queues, task) -> bool:
    if task.done():
        task.result()  # surface start() failures
    return await listener_pid(db, queues) is not None


async def _no_polling(queue_name: str) -> None:
    await asyncio.Event().wait()
