"""pgbus.service: the consumer process with health, status and admin endpoints."""

import asyncio
import contextlib

import pytest

pytest.importorskip("starlette")
pytest.importorskip("uvicorn")
httpx = pytest.importorskip("httpx")

from pgbus.service import ConsumerService, ServiceSettings  # noqa: E402
from tests import conftest, handlers  # noqa: E402
from tests.conftest import POSTGRES_URL, count, register, registration, wait_until  # noqa: E402


def service_settings(queue: str, **kwargs) -> ServiceSettings:
    kwargs.setdefault("max_attempts", 2)
    kwargs.setdefault("backoff_base_seconds", 0.01)
    return ServiceSettings(dsn=POSTGRES_URL, queues=[queue], api_port=0, service_name="test", **kwargs)


@contextlib.asynccontextmanager
async def serving(settings: ServiceSettings, **kwargs):
    """Run service.serve() in a task until its API answers; yield (service, client, task)."""
    service = ConsumerService(settings, conftest.REGISTRY, **kwargs)
    task = asyncio.create_task(service.serve(install_signal_handlers=False))

    async def api_up() -> bool:
        if task.done():
            task.result()
        return service.api_port is not None

    assert await wait_until(api_up), "the API did not start"
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{service.api_port}", timeout=10) as client:
        try:
            yield service, client, task
        finally:
            service.request_shutdown()
            await asyncio.wait_for(task, 30)


async def status_code(client, path: str) -> int:
    return (await client.get(path)).status_code


async def test_health_status_and_pause_resume(bus, db, prefix):
    queue = prefix + "svc"
    await register(bus, registration(queue, "ok_handler"))

    async with serving(service_settings(queue)) as (service, client, task):
        assert await wait_until(lambda: _is(client, "/health/ready", 200))
        assert (await client.get("/health/live")).json() == {"status": "ok"}
        assert (await client.get("/metrics")).status_code == 404  # metrics are off

        response = await client.post(f"/registrations/{queue}/msg/pause")
        assert response.status_code == 200 and response.json() == {"queue": queue, "type": "msg", "active": False}
        assert await wait_until(lambda: _paused(service, queue))
        await bus.send(queue, "msg", payload="waits")

        status = (await client.get("/status")).json()
        assert status["service"] == "test" and status["state"] == "running" and status["listening"] is True
        assert status["in_flight"] == 0
        (queue_status,) = status["queues"]
        assert (queue_status["queue"], queue_status["pending"], queue_status["dead_letters"]) == (queue, 1, 0)
        assert queue_status["oldest_pending_seconds"] >= 0

        assert (await client.post(f"/registrations/{queue}/msg/resume")).json()["active"] is True
        assert await wait_until(lambda: count(db, "message_log", queue, expected=1))
        assert (await client.get("/status")).json()["queues"][0]["pending"] == 0
        assert (await client.post(f"/registrations/{queue}/nothing/pause")).status_code == 404
        assert (await client.post(f"/registrations/{queue}/msg/explode")).status_code == 404

        response = await client.post("/shutdown")  # from the loopback interface: allowed without a token
        assert response.status_code == 202
        await asyncio.wait_for(task, 30)
    assert service.state == "stopped"
    assert handlers.CALLS[queue] == ["waits"]


async def test_readiness_flips_while_draining(bus, db, prefix):
    queue = prefix + "svcdrain"
    await register(bus, registration(queue, "slow_handler"))

    async with serving(service_settings(queue, graceful_timeout_seconds=20)) as (service, client, task):
        assert await wait_until(lambda: _is(client, "/health/ready", 200))
        await bus.send(queue, "msg", payload="2")
        assert await wait_until(lambda: _calls(queue, ["start"]))

        service.request_shutdown()  # what SIGTERM does

        ready = await client.get("/health/ready")
        assert ready.status_code == 503 and "the service is draining" in ready.json()["problems"]
        assert await status_code(client, "/health/live") == 200  # still alive while it drains
        status = (await client.get("/status")).json()
        assert (status["state"], status["in_flight"]) == ("draining", 1)
        assert not task.done()

        await asyncio.wait_for(task, 30)
    assert handlers.CALLS[queue] == ["start", "done"]  # the in-flight handler finished
    assert await count(db, "message_log", queue) == 1


async def test_cancelling_serve_drains_too(bus, db, prefix):
    """Ctrl+C under asyncio.run() arrives as a cancellation of serve(): it drains before it ends."""
    queue = prefix + "svccancel"
    await register(bus, registration(queue, "slow_handler"))
    service = ConsumerService(
        service_settings(queue, graceful_timeout_seconds=20, api_enabled=False), conftest.REGISTRY
    )
    task = asyncio.create_task(service.serve(install_signal_handlers=False))
    assert await wait_until(lambda: _running(service, task))
    await bus.send(queue, "msg", payload="1")
    assert await wait_until(lambda: _calls(queue, ["start"]))

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 30)
    assert handlers.CALLS[queue] == ["start", "done"] and service.state == "stopped"
    assert await count(db, "message_log", queue) == 1


async def test_shutdown_token_protects_the_admin_endpoints(bus, db, prefix):
    queue = prefix + "svctoken"
    await register(bus, registration(queue, "ok_handler"))

    async with serving(service_settings(queue, shutdown_token="s3cret"), bus=bus) as (service, client, task):
        assert (await client.post("/shutdown")).status_code == 403
        assert (await client.post("/shutdown", headers={"Authorization": "Bearer wrong"})).status_code == 403
        assert (await client.post(f"/registrations/{queue}/msg/pause")).status_code == 403
        assert service.state == "running"

        response = await client.post("/shutdown", headers={"Authorization": "Bearer s3cret"})
        assert response.status_code == 202
        await asyncio.wait_for(task, 30)
        assert service.state == "stopped"
    assert not bus.pool._closed  # a bus passed in is not closed by the service


async def test_readiness_fails_when_the_oldest_message_is_too_old(bus, db, prefix):
    queue = prefix + "svcage"
    await register(bus, registration(queue, "ok_handler"))
    await bus.set_registration_active(queue, "msg", False)
    await bus.send(queue, "msg", payload="old")
    await db.execute(
        "UPDATE pgbus.message SET scheduled_at = now() - interval '5 minutes' WHERE queue_name = $1", queue
    )

    async with serving(service_settings(queue, readiness_max_oldest_age_seconds=60)) as (service, client, task):
        assert await wait_until(lambda: _is(client, "/health/ready", 503))
        assert await wait_until(lambda: _listening(service))
        (problem,) = (await client.get("/health/ready")).json()["problems"]
        assert problem.startswith(f"queue {queue}: the oldest pending message has waited 30")
        assert problem.endswith(" s (limit 60 s)")
        await db.execute("DELETE FROM pgbus.message WHERE queue_name = $1", queue)
        assert await status_code(client, "/health/ready") == 200


async def test_prometheus_metrics_endpoint(bus, db, prefix):
    pytest.importorskip("prometheus_client")
    queue = prefix + "svcprom"
    await register(bus, registration(queue, "ok_handler"))

    async with serving(service_settings(queue, metrics="prometheus")) as (service, client, task):
        await bus.send(queue, "msg", payload="counted")
        assert await wait_until(lambda: count(db, "message_log", queue, expected=1))
        response = await client.get("/metrics")
    assert response.status_code == 200 and response.headers["content-type"].startswith("text/plain")
    assert f'pgbus_handlers_total{{outcome="ok",queue="{queue}",type="msg"}} 1.0' in response.text


async def test_state_factory_and_lifecycle_hooks(bus, db, prefix):
    queue = prefix + "svchooks"
    await register(bus, registration(queue, "ok_handler"))
    calls = []

    async def build_state():
        calls.append("state")
        return {"container": True}

    def on_startup(service):
        calls.append("startup")

    async def on_shutdown(service):
        calls.append(f"shutdown {service.state}")

    async with serving(
        service_settings(queue), state_factory=build_state, on_startup=on_startup, on_shutdown=on_shutdown
    ) as (service, client, task):
        assert service.host._state == {"container": True}
    assert calls == ["state", "startup", "shutdown draining"]


@pytest.mark.no_database
def test_settings_load_yaml_then_environment_then_overrides(tmp_path, monkeypatch):
    path = tmp_path / "service.yaml"
    path.write_text(
        "service_name: etl\nqueues: [x]\napi_port: 9000\nmax_attempts: 7\ndsn: postgresql://yaml/db\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("PGBUS_API_PORT", "9001")
    monkeypatch.setenv("PGBUS_QUEUES", "a, b")

    settings = ServiceSettings.load(str(path), service_name="override")

    assert (settings.service_name, settings.queues, settings.api_port, settings.max_attempts) == (
        "override",
        ["a", "b"],
        9001,
        7,
    )
    assert settings.dsn == "postgresql://yaml/db" and settings.effective_listen_dsn == "postgresql://yaml/db"
    assert settings.api_host == "127.0.0.1" and settings.graceful_timeout_seconds == 30
    assert settings.metrics == "off" and settings.shutdown_token is None and settings.api_enabled

    monkeypatch.setenv("PGBUS_LISTEN_DSN", "postgresql://direct/db")
    assert ServiceSettings.load(str(path)).effective_listen_dsn == "postgresql://direct/db"
    assert ServiceSettings.load().dsn is None  # no file: environment and defaults only

    path.write_text("not_a_setting: 1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="not_a_setting"):
        ServiceSettings.load(str(path))


@pytest.mark.no_database
def test_a_service_needs_a_dsn_or_a_bus():
    with pytest.raises(ValueError, match="PGBUS_DSN"):
        ConsumerService(ServiceSettings(), conftest.REGISTRY)


async def _is(client, path: str, code: int) -> bool:
    return await status_code(client, path) == code


async def _paused(service, queue: str) -> bool:
    return service.host._paused_types(queue) == ["msg"]


async def _listening(service) -> bool:
    return service.host.is_listening


async def _calls(queue: str, expected: list[str]) -> bool:
    return handlers.CALLS[queue] == expected


async def _running(service, task) -> bool:
    if task.done():
        task.result()
    return service.state == "running" and service.host.is_listening
