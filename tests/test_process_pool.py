"""P1-8: sub-process handlers run in a persistent, recycled pool of worker processes."""

import pytest

from pgbus import HostSettings, NoRetry
from pgbus.process_pool import ProcessPool
from tests import handlers
from tests.conftest import count, register, registration, running_host, wait_until


def pids(path):
    return path.read_text().split() if path.exists() else []


def pool_settings(**kwargs) -> HostSettings:
    kwargs.setdefault("max_attempts", 1)
    return HostSettings(subprocess_pool_size=1, **kwargs)


async def _process_in_order(bus, db, queue, marker, n):
    for i in range(n):
        await bus.send(queue, "msg", payload=str(marker))
        assert await wait_until(lambda expected=i + 1: count(db, "message_log", queue, expected=expected), timeout=60)


async def test_worker_is_reused_until_max_tasks_per_child_then_recycled(bus, db, prefix, tmp_path):
    queue = prefix + "recycle"
    marker = tmp_path / "pids.txt"
    await register(bus, registration(queue, "sub_pid_handler", run_as_subprocess=True))

    async with running_host(bus, db, [queue], pool_settings(max_tasks_per_child=2)):
        await _process_in_order(bus, db, queue, marker, 5)

    a, b, c, d, e = pids(marker)
    assert a == b and c == d and len({a, c, e}) == 3


async def test_pool_keeps_one_process_for_many_messages(bus, db, prefix, tmp_path):
    queue = prefix + "reuse"
    marker = tmp_path / "pids.txt"
    await register(bus, registration(queue, "sub_pid_handler", run_as_subprocess=True))

    async with running_host(bus, db, [queue], pool_settings()):
        await _process_in_order(bus, db, queue, marker, 4)

    assert len(set(pids(marker))) == 1


async def test_fresh_isolation_uses_a_new_process_per_message(bus, db, prefix, tmp_path):
    queue = prefix + "fresh"
    marker = tmp_path / "pids.txt"
    await register(bus, registration(queue, "sub_pid_handler", isolation="fresh"))

    async with running_host(bus, db, [queue], pool_settings()):
        await _process_in_order(bus, db, queue, marker, 3)

    assert len(set(pids(marker))) == 3


async def test_worker_above_the_rss_limit_is_recycled_after_its_task(bus, db, prefix, tmp_path):
    pytest.importorskip("psutil")
    queue = prefix + "rss"
    marker = tmp_path / "pids.txt"
    await register(bus, registration(queue, "sub_pid_handler", run_as_subprocess=True))

    # Every Python process is above 1 MB, so each worker is replaced after one task.
    async with running_host(bus, db, [queue], pool_settings(subprocess_max_rss_mb=1)):
        await _process_in_order(bus, db, queue, marker, 3)

    assert len(set(pids(marker))) == 3


async def test_timed_out_worker_is_killed_and_replaced(bus, db, prefix, tmp_path):
    slow, fast = prefix + "slowsub", prefix + "fastsub"
    ticks, marker = tmp_path / "ticks.txt", tmp_path / "pids.txt"
    await register(
        bus,
        registration(slow, "sub_tick_handler", run_as_subprocess=True),
        registration(fast, "sub_pid_handler", run_as_subprocess=True),
    )
    settings = pool_settings(handler_timeout_seconds=5)

    async with running_host(bus, db, [slow, fast], settings):
        await _process_in_order(bus, db, fast, marker, 1)
        await bus.send(slow, "msg", payload=str(ticks))
        assert await wait_until(lambda: count(db, "dead_letter", slow), timeout=30)
        await bus.send(fast, "msg", payload=str(marker))
        assert await wait_until(lambda: count(db, "message_log", fast, expected=2), timeout=60)

    before, after = pids(marker)
    assert before != after  # the pool's only worker was killed with the slow task and replaced
    error = await db.fetchval("SELECT last_error FROM pgbus.dead_letter WHERE queue_name = $1", slow)
    assert "HandlerTimeout" in error


@pytest.mark.no_database
async def test_pool_reports_results_and_failures_directly(tmp_path):
    """The pool on its own: success, a raised exception, NoRetry and a dying worker."""
    pool = ProcessPool(1, max_tasks_per_child=10)
    marker = tmp_path / "calls.txt"
    message = handlers.Message(queue_name="q", message_type="t", payload=str(marker))
    try:
        await pool.run(handlers.sub_ok_handler, None, message)
        with pytest.raises(Exception, match="boom from the sub-process") as info:
            await pool.run(handlers.sub_raise_handler, None, message)
        assert info.value.exception_type == "ValueError"
        with pytest.raises(NoRetry):
            await pool.run(handlers.sub_no_retry_handler, None, message)
        with pytest.raises(Exception, match="exited with code 3") as info:
            await pool.run(handlers.sub_exit_handler, None, message)
        assert info.value.exit_code == 3
        await pool.run(handlers.sub_ok_handler, None, message)  # replaced after the crash
    finally:
        await pool.close()
    assert marker.read_text().split() == ["ok", "raise", "no-retry", "exit", "ok"]
