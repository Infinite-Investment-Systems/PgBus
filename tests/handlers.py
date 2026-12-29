"""Handlers used by the integration tests. They are registered by dotted path (tests.handlers.<name>)."""
import asyncio
import collections
import os

from infsystems.pgbus.PgBusHandlerContext import PgBusHandlerContext
from infsystems.pgbus.bus_model import NoRetryException, PgBusMessage

# In-process calls, keyed by queue name: list of payloads in the order they were handled.
CALLS: "collections.defaultdict[str, list[str]]" = collections.defaultdict(list)


async def ok_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    CALLS[message.queue_name].append(message.payload)


async def failing_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    CALLS[message.queue_name].append(message.payload)
    raise ValueError(f"failing_handler always fails: {message.payload}")


async def no_retry_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    CALLS[message.queue_name].append(message.payload)
    raise NoRetryException("do not retry this one")


async def not_implemented_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    CALLS[message.queue_name].append(message.payload)
    raise NotImplementedError("nothing handles this")


async def db_error_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    CALLS[message.queue_name].append(message.payload)
    await context.shared_pg_connection.execute("SELECT 1/0")


async def write_then_fail_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    """Writes a row through the shared connection, then raises; the row must never commit."""
    CALLS[message.queue_name].append(message.payload)
    await _write_side_effect(context, message)
    raise ValueError("write_then_fail_handler fails after writing")


async def write_then_fail_once_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    """Writes a row on every attempt but fails only the first; exactly one row must commit."""
    CALLS[message.queue_name].append(message.payload)
    await _write_side_effect(context, message)
    if len(CALLS[message.queue_name]) == 1:
        raise ValueError("first attempt fails after writing")


async def swallowed_db_error_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    """Catches a database error and returns normally, leaving the transaction aborted."""
    CALLS[message.queue_name].append(message.payload)
    try:
        await context.shared_pg_connection.execute("SELECT 1/0")
    except Exception:
        pass


async def slow_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    """Writes a row through the shared connection, then sleeps for `payload` seconds."""
    CALLS[message.queue_name].append("start")
    await _write_side_effect(context, message)
    await asyncio.sleep(float(message.payload))
    CALLS[message.queue_name].append("done")


async def db_hang_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    """Writes a row, then blocks in a long query on the shared connection."""
    CALLS[message.queue_name].append(message.payload)
    await _write_side_effect(context, message)
    await context.shared_pg_connection.execute("SELECT pg_sleep(60)")


async def forward_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    """Sends a 0.1 s slow_handler message to the queue named by the payload, without passing conn=."""
    CALLS[message.queue_name].append(message.payload)
    await context.send(queue_name=message.payload, message_type="msg", payload="0.1")


async def concurrency_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    """Sleeps for `payload` seconds and records the peak number of concurrent calls per queue."""
    queue = message.queue_name
    ACTIVE[queue] += 1
    PEAK[queue] = max(PEAK[queue], ACTIVE[queue])
    try:
        await asyncio.sleep(float(message.payload))
    finally:
        ACTIVE[queue] -= 1
    CALLS[queue].append(message.payload)


ACTIVE: "collections.Counter[str]" = collections.Counter()
PEAK: "collections.Counter[str]" = collections.Counter()


async def _write_side_effect(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    await context.shared_pg_connection.execute(
        "INSERT INTO public.pgbus_test_side_effect(queue_name, payload) VALUES($1, $2)",
        message.queue_name, message.payload)


# Subprocess handlers cannot share memory with the test, so they append a line to the file named by the payload.

def _touch(path: str, line: str) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(line + "\n")


async def sub_ok_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    _touch(message.payload, "ok")


async def sub_raise_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    _touch(message.payload, "raise")
    raise ValueError("boom from the sub-process")


async def sub_exit_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    _touch(message.payload, "exit")
    os._exit(3)


async def sub_tick_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    """Appends a line every 0.2 s for a minute, so the test can tell whether the child is still alive."""
    for _ in range(300):
        _touch(message.payload, "tick")
        await asyncio.sleep(0.2)


async def sub_no_retry_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    _touch(message.payload, "no-retry")
    raise NoRetryException("do not retry this one")


async def sub_unpicklable_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    class UnpicklableError(Exception):
        """A local class, so pickle cannot find it by name."""

    raise UnpicklableError("cannot cross the process boundary")
