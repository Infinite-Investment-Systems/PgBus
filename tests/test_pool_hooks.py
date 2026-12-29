"""Process pool lifecycle hooks: the initializer's value is context.state in the child, the finalizer runs on exit."""

import asyncio

import pytest

from pgbus import HandlerContext, Host, HostSettings, Message, SubProcessHandlerError
from pgbus.process_pool import ProcessPool
from tests import conftest, handlers
from tests.conftest import POSTGRES_URL, count, register, registration, start_host, wait_until


@pytest.fixture
def hook_file(tmp_path, monkeypatch):
    path = tmp_path / "hooks.txt"
    monkeypatch.setenv(handlers.HOOK_FILE_ENV, str(path))
    return path


def lines(path) -> list[str]:
    return path.read_text().splitlines() if path.exists() else []


def message(path) -> Message:
    return Message(queue_name="q", message_type="t", payload=str(path))


@pytest.mark.no_database
async def test_initializer_state_is_visible_and_finalizer_runs_on_recycle_and_close(tmp_path, hook_file):
    calls = tmp_path / "calls.txt"
    pool = ProcessPool(
        1, max_tasks_per_child=2, initializer=handlers.hook_initializer, finalizer=handlers.hook_finalizer
    )
    try:
        for _ in range(3):
            await asyncio.wait_for(pool.run(handlers.sub_state_handler, HandlerContext(), message(calls)), 60)
    finally:
        await pool.close()

    (pid1, token1), (pid2, token2), (pid3, token3) = (line.split() for line in lines(calls))
    assert token1 == token2 == token3 == "from-initializer"
    assert pid1 == pid2 != pid3  # recycled after two tasks
    # One initializer per worker; the first worker finalized when recycled, the second when the pool closed.
    assert lines(hook_file) == [f"init {pid1}", f"final {pid1}", f"init {pid3}", f"final {pid3}"]


@pytest.mark.no_database
async def test_fresh_workers_run_both_hooks_per_message(tmp_path, hook_file):
    calls = tmp_path / "calls.txt"
    pool = ProcessPool(1, initializer=handlers.hook_initializer, finalizer=handlers.hook_finalizer)
    try:
        for _ in range(2):
            await asyncio.wait_for(
                pool.run(handlers.sub_state_handler, HandlerContext(), message(calls), fresh=True), 60
            )
    finally:
        await pool.close()
    (pid1, _), (pid2, _) = (line.split() for line in lines(calls))
    assert pid1 != pid2
    assert lines(hook_file) == [f"init {pid1}", f"final {pid1}", f"init {pid2}", f"final {pid2}"]


@pytest.mark.no_database
async def test_an_async_initializer_is_awaited(tmp_path):
    calls = tmp_path / "calls.txt"
    pool = ProcessPool(1, initializer=handlers.async_hook_initializer)
    try:
        await asyncio.wait_for(pool.run(handlers.sub_state_handler, HandlerContext(), message(calls)), 60)
    finally:
        await pool.close()
    assert lines(calls)[0].split()[1] == "from-async-initializer"


@pytest.mark.no_database
async def test_a_failing_initializer_fails_the_task_and_does_not_hang_the_pool(tmp_path):
    calls = tmp_path / "calls.txt"
    pool = ProcessPool(1, initializer=handlers.failing_initializer, finalizer=handlers.hook_finalizer)
    try:
        for _ in range(2):  # every task gets a new worker that tries again
            with pytest.raises(SubProcessHandlerError) as info:
                await asyncio.wait_for(pool.run(handlers.sub_state_handler, HandlerContext(), message(calls)), 60)
            assert "initializer tests.handlers.failing_initializer failed" in str(info.value)
            assert "the container could not be built" in str(info.value)
            assert info.value.exception_type == "RuntimeError"
    finally:
        await asyncio.wait_for(pool.close(), 60)
    assert not calls.exists()  # the handler never ran


async def test_host_uses_the_hooks_from_settings_and_host_arguments(bus, db, prefix, tmp_path, hook_file):
    queue = prefix + "hooks"
    calls = tmp_path / "calls.txt"
    await register(bus, registration(queue, "sub_state_handler", run_as_subprocess=True))
    settings = HostSettings(
        subprocess_pool_size=1,
        max_attempts=1,
        subprocess_initializer="tests.handlers.failing_initializer",
        subprocess_finalizer="tests.handlers.hook_finalizer",
    )
    # The callable passed to Host wins over the dotted path in the settings.
    host = Host(bus, POSTGRES_URL, settings, registry=_registry(), subprocess_initializer=handlers.hook_initializer)
    task = await start_host(host, db, [queue])
    try:
        await bus.send(queue, "msg", payload=str(calls))
        assert await wait_until(lambda: count(db, "message_log", queue, expected=1), timeout=60)
    finally:
        await host.stop()
        await asyncio.wait_for(task, 30)
    assert lines(calls)[0].split()[1] == "from-initializer"
    assert [line.split()[0] for line in lines(hook_file)] == ["init", "final"]  # finalized when the host stopped


async def test_host_rejects_a_hook_it_cannot_import(bus, db, prefix):
    queue = prefix + "badhook"
    await register(bus, registration(queue, "sub_state_handler", run_as_subprocess=True))
    host = Host(
        bus, POSTGRES_URL, HostSettings(subprocess_initializer="tests.handlers.no_such_hook"), registry=_registry()
    )
    with pytest.raises(ValueError, match="no_such_hook"):
        await host.start()

    async def local_hook():
        return None

    host = Host(bus, POSTGRES_URL, HostSettings(), registry=_registry(), subprocess_finalizer=local_hook)
    with pytest.raises(TypeError, match="module-level function"):
        await host.start()


def _registry():
    return conftest.REGISTRY  # the test's registry, as filled by register()
