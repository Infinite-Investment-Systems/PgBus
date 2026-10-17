"""Phase 3: structured logging. Records emitted while a message is handled carry its context as attributes."""

import logging

import pytest

import pgbus.logging as log_context
from pgbus.host import error_summary
from tests import handlers
from tests.conftest import count, register, registration, running_host, wait_until

FIELDS = log_context.FIELDS


class Collect(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append(record)


def _context(record) -> tuple:
    return tuple(getattr(record, f, "missing") for f in FIELDS)


async def test_host_records_carry_the_message_context(bus, db, prefix, settings, caplog):
    queue = prefix + "logctx"
    await register(bus, registration(queue, "failing_handler"))
    caplog.set_level(logging.DEBUG, logger="pgbus")

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="x", correlation_key="corr-7")
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    key = str(await db.fetchval("SELECT key FROM pgbus.dead_letter WHERE queue_name = $1", queue))
    (dead,) = [r for r in caplog.records if "dead-letter queue" in r.getMessage() and queue in r.getMessage()]
    assert _context(dead) == (key, queue, "msg", "corr-7", settings.max_attempts)
    assert dead.levelno == logging.WARNING
    assert dead.getMessage().endswith("ValueError: failing_handler always fails: x")

    retries = [r for r in caplog.records if r.getMessage().startswith("Attempt ") and queue in r.getMessage()]
    assert [r.attempt for r in retries] == list(range(1, settings.max_attempts))
    assert all(r.levelno == logging.DEBUG and r.message_key == key for r in retries)

    # Lifecycle records are outside any message, with the fields present but None.
    (started,) = [
        r for r in caplog.records if r.getMessage().startswith("Starting the host") and queue in r.getMessage()
    ]
    assert _context(started) == (None,) * len(FIELDS)


async def test_handler_log_lines_get_the_context_through_a_handler_filter(bus, db, prefix, settings):
    queue = prefix + "loghandler"
    await register(bus, registration(queue, "logging_handler"))
    collect = Collect()
    log_context.install_context_filter(collect)
    handlers.handler_logger.addHandler(collect)
    try:
        async with running_host(bus, db, [queue], settings):
            await bus.send(queue, "msg", payload="x", correlation_key="corr-8")
            assert await wait_until(lambda: count(db, "message_log", queue))
    finally:
        handlers.handler_logger.removeHandler(collect)

    (record,) = [r for r in collect.records if r.getMessage() == "handling in-process"]
    assert (record.queue_name, record.message_type, record.correlation_key, record.attempt) == (
        queue,
        "msg",
        "corr-8",
        1,
    )
    assert record.message_key == str(
        await db.fetchval("SELECT key FROM pgbus.message_log WHERE queue_name = $1", queue)
    )
    formatted = logging.Formatter("[%(queue_name)s #%(attempt)s] %(message)s").format(record)
    assert formatted == f"[{queue} #1] handling in-process"


async def test_sub_process_records_carry_the_context(bus, db, prefix, settings, caplog):
    queue = prefix + "logsub"
    await register(bus, registration(queue, "sub_logging_handler", run_as_subprocess=True))
    caplog.set_level(logging.INFO)

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload="x", correlation_key="corr-9")
        assert await wait_until(lambda: count(db, "message_log", queue), timeout=60)

    (record,) = [r for r in caplog.records if r.getMessage() == "handling in a sub-process"]
    assert (record.queue_name, record.message_type, record.correlation_key, record.attempt) == (
        queue,
        "msg",
        "corr-9",
        1,
    )


async def test_info_is_quiet_and_payloads_are_never_logged(bus, db, prefix, settings, caplog):
    ok, bad = prefix + "quietok", prefix + "quietbad"
    await register(bus, registration(ok, "ok_handler"), registration(bad, "no_retry_handler"))
    caplog.set_level(logging.DEBUG)
    secret = "SECRET-payload-4711"

    async with running_host(bus, db, [ok, bad], settings):
        for _ in range(3):
            await bus.send(ok, "msg", payload=secret)
        await bus.send(bad, "msg", payload=secret)
        assert await wait_until(lambda: count(db, "message_log", ok, expected=3))
        assert await wait_until(lambda: count(db, "dead_letter", bad))

    ours = [r for r in caplog.records if r.name.startswith("pgbus")]
    assert ours and not [r for r in ours if secret in r.getMessage()]
    per_message = [r for r in ours if r.levelno >= logging.INFO and r.message_key is not None]
    assert [r.queue_name for r in per_message] == [bad]  # only the dead letter
    lifecycle = [r for r in ours if r.levelno >= logging.INFO and r.message_key is None]
    assert lifecycle and all(r.levelno == logging.INFO for r in lifecycle)  # start, stop


@pytest.mark.no_database
def test_filter_defaults_and_keeps_extra():
    logger = logging.getLogger("tests.logging.filter")
    collect = Collect()
    logger.addHandler(collect)
    logger.propagate = False
    first = log_context.install_context_filter(logger)
    assert log_context.install_context_filter(logger) is first and len(logger.filters) == 1
    try:
        logger.warning("outside")
        token = log_context.bind_message(
            handlers.Message(key=None, queue_name="q", message_type="t", payload="p", correlation_key="c", attempts=2)
        )
        try:
            logger.warning("inside")
            logger.warning("explicit", extra={"queue_name": "other"})
        finally:
            log_context.unbind(token)
    finally:
        logger.removeHandler(collect)
    outside, inside, explicit = collect.records
    assert _context(outside) == (None, None, None, None, None)
    assert _context(inside) == (None, "q", "t", "c", 2)
    assert explicit.queue_name == "other" and explicit.message_type == "t"
    assert log_context.current() is None


@pytest.mark.no_database
def test_error_summary():
    traceback_text = (
        "Traceback (most recent call last):\n  File \"x.py\", line 1, in f\n    raise ValueError('a')\nValueError: a\n"
    )
    assert error_summary(traceback_text) == "ValueError: a"
    assert error_summary("The lease expired 3 time(s)\nmore") == "The lease expired 3 time(s)"
    assert error_summary(None) == "" and error_summary("") == ""
