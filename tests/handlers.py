"""Handlers used by the integration tests. They are registered by dotted path (tests.handlers.<name>)."""

import asyncio
import collections
import logging
import os
import time

from pgbus import HandlerContext, Message, NoRetry

# In-process calls, keyed by queue name: list of payloads in the order they were handled.
CALLS: "collections.defaultdict[str, list[str]]" = collections.defaultdict(list)


async def ok_handler(context: HandlerContext, message: Message) -> None:
    CALLS[message.queue_name].append(message.payload)


async def failing_handler(context: HandlerContext, message: Message) -> None:
    CALLS[message.queue_name].append(message.payload)
    raise ValueError(f"failing_handler always fails: {message.payload}")


async def no_retry_handler(context: HandlerContext, message: Message) -> None:
    CALLS[message.queue_name].append(message.payload)
    raise NoRetry("do not retry this one")


async def db_error_handler(context: HandlerContext, message: Message) -> None:
    CALLS[message.queue_name].append(message.payload)
    await context.connection.execute("SELECT 1/0")


async def write_then_fail_handler(context: HandlerContext, message: Message) -> None:
    """Writes a row through the shared connection, then raises; the row must never commit."""
    CALLS[message.queue_name].append(message.payload)
    await _write_side_effect(context, message)
    raise ValueError("write_then_fail_handler fails after writing")


async def write_then_fail_once_handler(context: HandlerContext, message: Message) -> None:
    """Writes a row on every attempt but fails only the first; exactly one row must commit."""
    CALLS[message.queue_name].append(message.payload)
    await _write_side_effect(context, message)
    if len(CALLS[message.queue_name]) == 1:
        raise ValueError("first attempt fails after writing")


async def swallowed_db_error_handler(context: HandlerContext, message: Message) -> None:
    """Catches a database error and returns normally, leaving the transaction aborted."""
    CALLS[message.queue_name].append(message.payload)
    try:
        await context.connection.execute("SELECT 1/0")
    except Exception:
        pass


async def slow_handler(context: HandlerContext, message: Message) -> None:
    """Writes a row through the shared connection, then sleeps for `payload` seconds."""
    CALLS[message.queue_name].append("start")
    await _write_side_effect(context, message)
    await asyncio.sleep(float(message.payload))
    CALLS[message.queue_name].append("done")


async def db_hang_handler(context: HandlerContext, message: Message) -> None:
    """Writes a row, then blocks in a long query on the shared connection."""
    CALLS[message.queue_name].append(message.payload)
    await _write_side_effect(context, message)
    await context.connection.execute("SELECT pg_sleep(60)")


async def forward_handler(context: HandlerContext, message: Message) -> None:
    """Sends a 0.1 s slow_handler message to the queue named by the payload, without passing conn=."""
    CALLS[message.queue_name].append(message.payload)
    await context.send(queue_name=message.payload, message_type="msg", payload="0.1")


async def concurrency_handler(context: HandlerContext, message: Message) -> None:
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


async def _write_side_effect(context: HandlerContext, message: Message) -> None:
    await context.connection.execute(
        "INSERT INTO public.pgbus_test_side_effect(queue_name, payload) VALUES($1, $2)",
        message.queue_name,
        message.payload,
    )


# Subprocess handlers cannot share memory with the test, so they append a line to the file named by the payload.


def _touch(path: str, line: str) -> None:
    with open(path, "a", encoding="utf-8") as f:
        f.write(line + "\n")


async def sub_ok_handler(context: HandlerContext, message: Message) -> None:
    _touch(message.payload, "ok")


async def sub_raise_handler(context: HandlerContext, message: Message) -> None:
    _touch(message.payload, "raise")
    raise ValueError("boom from the sub-process")


async def sub_exit_handler(context: HandlerContext, message: Message) -> None:
    _touch(message.payload, "exit")
    os._exit(3)


async def sub_tick_handler(context: HandlerContext, message: Message) -> None:
    """Appends a line every 0.2 s for a minute, so the test can tell whether the child is still alive."""
    for _ in range(300):
        _touch(message.payload, "tick")
        await asyncio.sleep(0.2)


async def sub_no_retry_handler(context: HandlerContext, message: Message) -> None:
    _touch(message.payload, "no-retry")
    raise NoRetry("do not retry this one")


async def leased_sleep_handler(context: HandlerContext, message: Message) -> None:
    """For leased mode: records whether it got a connection, then sleeps for `payload` seconds."""
    CALLS[message.queue_name].append("start")
    CONNECTIONS[message.queue_name].append(context.connection)
    await asyncio.sleep(float(message.payload))
    CALLS[message.queue_name].append("done")


CONNECTIONS: "collections.defaultdict[str, list]" = collections.defaultdict(list)


async def sub_pid_handler(context: HandlerContext, message: Message) -> None:
    """Appends the worker's process id to the file named by the payload."""
    _touch(message.payload, str(os.getpid()))


# Logging tests: a handler that logs through its own logger, in-process and in a sub-process.
handler_logger = logging.getLogger("tests.handlers")


async def logging_handler(context: HandlerContext, message: Message) -> None:
    CALLS[message.queue_name].append(message.payload)
    handler_logger.warning("handling in-process")


async def sub_logging_handler(context: HandlerContext, message: Message) -> None:
    handler_logger.warning("handling in a sub-process")


async def forward_then_fail_handler(context: HandlerContext, message: Message) -> None:
    """Sends a message to the queue named by the payload, then fails: the send rolls back with the attempt."""
    CALLS[message.queue_name].append(message.payload)
    await context.send(queue_name=message.payload, message_type="msg", payload="0.1")
    raise ValueError("forward_then_fail_handler fails after sending")


# Process pool lifecycle hooks. The child inherits the environment, so the tests pass a file path through it.
HOOK_FILE_ENV = "PGBUS_TEST_HOOK_FILE"


def hook_initializer() -> dict:
    _touch(os.environ[HOOK_FILE_ENV], f"init {os.getpid()}")
    return {"pid": os.getpid(), "token": "from-initializer"}


async def async_hook_initializer() -> dict:
    await asyncio.sleep(0)
    return {"pid": os.getpid(), "token": "from-async-initializer"}


def hook_finalizer(state) -> None:
    _touch(os.environ[HOOK_FILE_ENV], f"final {state['pid'] if state else None}")


def failing_initializer() -> None:
    raise RuntimeError("the container could not be built")


async def sub_state_handler(context: HandlerContext, message: Message) -> None:
    """Appends the worker's pid and context.state's token to the file named by the payload."""
    state = context.state or {}
    _touch(message.payload, f"{os.getpid()} {state.get('token')}")


# Lease loss: what happened to each queue's attempts, with event-loop-independent timestamps.
LEASE_EVENTS: "collections.defaultdict[str, list[tuple[str, float]]]" = collections.defaultdict(list)
BACKEND_PIDS: "dict[str, int]" = {}


async def lease_victim_handler(context: HandlerContext, message: Message) -> None:
    """Leased: the first attempt records its worker's backend pid and sleeps for a minute; later ones finish."""
    events = LEASE_EVENTS[message.queue_name]
    first = not events
    events.append(("start", time.monotonic()))
    if first:
        BACKEND_PIDS[message.queue_name] = context._idle_connection.get_server_pid()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            events.append(("cancelled", time.monotonic()))
            raise
    events.append(("done", time.monotonic()))


async def sub_tick_first_attempt_handler(context: HandlerContext, message: Message) -> None:
    """The first attempt ticks for a minute (see sub_tick_handler); later attempts write "retry" and finish."""
    if message.attempts > 1:
        _touch(message.payload, "retry")
        return
    await sub_tick_handler(context, message)
