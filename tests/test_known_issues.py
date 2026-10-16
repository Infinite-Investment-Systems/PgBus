"""Known defects from docs/DESIGN_REVIEW.md that Phase 1 will fix. Strict xfail, so they fail loudly once fixed."""
import pytest

from tests.conftest import count, register, registration, running_host, wait_until


@pytest.mark.xfail(strict=True, reason="P0-2: NoRetryException is defined twice, so subprocess handlers are retried")
async def test_subprocess_no_retry_exception_is_not_retried(bus, db, prefix, settings, tmp_path):
    queue = prefix + "p02"
    marker = tmp_path / "calls.txt"
    await register(bus, registration(queue, "sub_no_retry_handler", run_as_subprocess=True))

    async with running_host(bus, db, [queue], settings):
        await bus.send(queue, "msg", payload=str(marker))
        assert await wait_until(lambda: count(db, "dead_letter", queue), timeout=90)

    assert marker.read_text().splitlines() == ["no-retry"]
