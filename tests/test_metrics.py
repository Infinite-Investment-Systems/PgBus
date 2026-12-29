"""Phase 3: metrics hooks, the in-memory, Prometheus and OpenTelemetry adapters, and the depth helpers."""

import asyncio
import sys

import pytest

from pgbus import Bus, Host, HostSettings, Message
from pgbus.metrics import InMemoryMetrics, Metrics, OpenTelemetryMetrics, PrometheusMetrics
from pgbus.process_pool import ProcessPool
from tests import handlers
from tests.conftest import count, register, registration, running_host, wait_until


@pytest.fixture
def metrics():
    return InMemoryMetrics()


@pytest.fixture
def mbus(bus, metrics):
    """A bus on the fixture's pool that reports to `metrics`; hosts built on it report there too."""
    return Bus(bus.pool, metrics=metrics)


async def _workers_idle(metrics, queue) -> bool:
    return metrics.count("worker_started", queue=queue) == metrics.count("worker_stopped", queue=queue) > 0


async def test_processed_message_is_counted(mbus, metrics, db, prefix, settings):
    queue = prefix + "mok"
    await register(mbus, registration(queue, "ok_handler"))

    async with running_host(mbus, db, [queue], settings):
        await mbus.send(queue, "msg", payload="hello")
        assert await wait_until(lambda: count(db, "message_log", queue))
        assert await wait_until(lambda: _workers_idle(metrics, queue), timeout=5)

    assert metrics.count("message_sent", queue=queue, deduplicated=False) == 1
    assert metrics.count("notification_sent", queue=queue) >= 1
    assert metrics.count("message_pulled", queue=queue, type="msg") == 1
    assert metrics.count("handler_started", queue=queue) == 1
    assert metrics.count("handler_finished", queue=queue, outcome="ok") == 1
    assert metrics.count("handler_finished", queue=queue) == 1
    (duration,) = metrics.histogram("handler_finished", queue=queue)
    assert 0 <= duration < 5
    assert metrics.count("message_dead_lettered", queue=queue) == 0


async def test_failed_attempts_then_dead_letter_are_counted(mbus, metrics, db, prefix, settings):
    queue = prefix + "mfail"
    await register(mbus, registration(queue, "failing_handler"))

    async with running_host(mbus, db, [queue], settings):
        await mbus.send(queue, "msg", payload="bad")
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    assert metrics.count("handler_started", queue=queue) == settings.max_attempts
    assert metrics.count("handler_finished", queue=queue, outcome="failed") == settings.max_attempts - 1
    assert metrics.count("handler_finished", queue=queue, outcome="dead_lettered") == 1
    assert metrics.count("message_dead_lettered", queue=queue, type="msg") == 1
    assert metrics.count("message_pulled", queue=queue) == settings.max_attempts


async def test_timed_out_attempts_are_counted(mbus, metrics, db, prefix):
    queue = prefix + "mtimeout"
    await register(mbus, registration(queue, "slow_handler"))
    settings = HostSettings(max_attempts=2, backoff_base_seconds=0.01, handler_timeout_seconds=0.3)

    async with running_host(mbus, db, [queue], settings):
        await mbus.send(queue, "msg", payload="5")
        assert await wait_until(lambda: count(db, "dead_letter", queue))

    assert metrics.count("handler_finished", queue=queue, outcome="timed_out") == 1
    assert metrics.count("handler_finished", queue=queue, outcome="dead_lettered") == 1


async def test_discarded_leased_outcome_is_reported_as_stale(mbus, metrics, db, prefix, settings):
    """A leased attempt that finds its claim taken over (its lease expired) has its result discarded: "stale"."""
    queue = prefix + "mstale"
    await register(mbus, registration(queue, "leased_sleep_handler", execution_mode="leased"))

    async with running_host(mbus, db, [queue], settings):
        await mbus.send(queue, "msg", payload="1")
        assert await wait_until(lambda: _started(queue))
        # Another host claims the message, as it would after this attempt's lease expired.
        await db.execute(
            "UPDATE pgbus.message SET attempts = attempts + 1, locked_until = now() + interval '1 hour'"
            " WHERE queue_name = $1",
            queue,
        )
        assert await wait_until(lambda: _finished(metrics, queue))

    assert metrics.count("handler_finished", queue=queue, outcome="stale") == 1
    assert metrics.count("handler_finished", queue=queue) == 1
    assert await count(db, "message", queue) == 1  # still owned by the other claim
    assert await count(db, "message_log", queue) == 0


@pytest.mark.parametrize("execution_mode", ["transactional", "leased"])
async def test_handler_finished_is_reported_when_failure_bookkeeping_raises(
    mbus, metrics, db, prefix, settings, execution_mode, monkeypatch
):
    """If recording a failed attempt raises, the attempt is still reported, so in-progress gauges balance."""
    queue = prefix + "mbook" + execution_mode[0]
    await register(mbus, registration(queue, "failing_handler", execution_mode=execution_mode))

    async def broken_bookkeeping(*args, **kwargs):
        raise RuntimeError("the database went away while recording the failure")

    monkeypatch.setattr(Host, "_record_failure", broken_bookkeeping)

    async with running_host(mbus, db, [queue], settings):
        await mbus.send(queue, "msg", payload="x")
        assert await wait_until(lambda: _finished(metrics, queue))

    started = metrics.count("handler_started", queue=queue)
    assert started >= 1
    assert metrics.count("handler_finished", queue=queue) == started
    assert metrics.count("handler_finished", queue=queue, outcome="failed") == started
    assert await count(db, "message", queue) == 1  # the failure was not recorded: the message is still queued
    assert await count(db, "dead_letter", queue) == 0


async def _started(queue) -> bool:
    return "start" in handlers.CALLS[queue]


async def _finished(metrics, queue) -> bool:
    return metrics.count("handler_finished", queue=queue) > 0


async def test_deduplicated_send_is_counted(mbus, metrics, db, prefix):
    queue = prefix + "mdup"
    await register(mbus, registration(queue, "ok_handler", prevent_duplication=True))

    assert await mbus.send(queue, "msg", payload="same")
    assert not await mbus.send(queue, "msg", payload="same")

    assert metrics.count("message_sent", queue=queue, deduplicated=False) == 1
    assert metrics.count("message_sent", queue=queue, deduplicated=True) == 1


async def test_publish_fan_out_is_counted(mbus, metrics, db, prefix):
    topic = prefix + "mtopic"
    q1, q2 = prefix + "mpub1", prefix + "mpub2"
    await register(
        mbus, registration(q1, "ok_handler", topic_name=topic), registration(q2, "ok_handler", topic_name=topic)
    )

    assert await mbus.publish(topic, payload="event") == 2

    assert metrics.count("message_published", topic=topic) == 1
    assert metrics.histogram("message_published", topic=topic) == [2]
    assert metrics.count("message_sent", queue=q1) == metrics.count("message_sent", queue=q2) == 1


async def test_lease_renewal_and_expiry_are_counted(mbus, metrics, db, prefix, settings):
    renewed, expired = prefix + "mrenew", prefix + "mexpired"
    await register(
        mbus,
        registration(renewed, "leased_sleep_handler", execution_mode="leased", lease_seconds=0.6),
        registration(expired, "ok_handler", execution_mode="leased"),
    )
    await mbus.send(expired, "msg", payload="orphaned")
    await db.execute(
        "UPDATE pgbus.message SET attempts = 1, locked_until = now() - interval '1 second' WHERE queue_name = $1",
        expired,
    )

    async with running_host(mbus, db, [renewed, expired], settings):
        await mbus.send(renewed, "msg", payload="1.2")
        assert await wait_until(lambda: count(db, "message_log", renewed))
        assert await wait_until(lambda: count(db, "message_log", expired))

    assert metrics.count("lease_renewed", queue=renewed) >= 2
    assert metrics.count("lease_expired", queue=expired) == 1
    assert metrics.count("lease_expired", queue=renewed) == 0


async def test_sampler_reports_depth_and_oldest_age(mbus, metrics, db, prefix):
    queue = prefix + "msample"
    await register(mbus, registration(queue, "ok_handler"))
    await mbus.set_registration_active(queue, "msg", False)  # the messages stay queued
    for payload in ("a", "b"):
        await mbus.send(queue, "msg", payload=payload)
    await mbus.defer(Message(queue_name=queue, message_type="msg", payload="later"), 600)  # not due: not counted
    settings = HostSettings(max_attempts=1, metrics_sample_interval_seconds=0.2)

    async with running_host(mbus, db, [queue], settings):
        await asyncio.sleep(1)
        assert await wait_until(lambda: _gauge_is(metrics, "queue_depth", queue, 2), timeout=5)
        assert metrics.gauge("oldest_message_age", queue=queue) > 0.5

    assert handlers.CALLS[queue] == []


async def _gauge_is(metrics, name, queue, value) -> bool:
    return metrics.gauge(name, queue=queue) == value


async def test_no_sampling_by_default(mbus, metrics, db, prefix, settings):
    queue = prefix + "mnosample"
    await register(mbus, registration(queue, "ok_handler"))
    async with running_host(mbus, db, [queue], settings):
        await asyncio.sleep(0.5)
    assert metrics.gauge("queue_depth", queue=queue) is None


async def test_queue_depth_and_dead_letter_count_helpers(mbus, db, prefix, settings):
    queue, other = prefix + "mdepth", prefix + "mdepth2"
    await register(mbus, registration(queue, "no_retry_handler"), registration(other, "ok_handler"))
    for payload in ("a", "b", "c"):
        await mbus.send(queue, "msg", payload=payload)
    await mbus.send(other, "msg", payload="x")
    await mbus.defer(Message(queue_name=queue, message_type="msg", payload="later"), 600)

    assert await mbus.queue_depth(queue_name=queue) == 3
    depths = await mbus.queue_depth()
    assert depths[queue] == 3 and depths[other] == 1
    assert await mbus.queue_depth(queue_name=prefix + "nothing") == 0
    async with mbus.connection() as conn:
        assert await mbus.queue_depth(conn, queue_name=other) == 1

    async with running_host(mbus, db, [queue], settings):
        assert await wait_until(lambda: count(db, "dead_letter", queue, expected=3))

    assert await mbus.dead_letter_count(queue_name=queue) == 3
    assert (await mbus.dead_letter_count())[queue] == 3
    assert await mbus.dead_letter_count(queue_name=other) == 0
    assert await mbus.queue_depth(queue_name=queue) == 0


async def test_a_failing_hook_does_not_stop_processing(bus, db, prefix, settings):
    class Broken(Metrics):
        def handler_started(self, queue, message_type, attempt):
            raise RuntimeError("broken metrics")

    queue = prefix + "mbroken"
    broken_bus = Bus(bus.pool, metrics=Broken())
    await register(broken_bus, registration(queue, "ok_handler"))
    async with running_host(broken_bus, db, [queue], settings):
        await broken_bus.send(queue, "msg", payload="still processed")
        assert await wait_until(lambda: count(db, "message_log", queue))


@pytest.mark.no_database
async def test_process_pool_reports_recycled_workers(tmp_path):
    metrics = InMemoryMetrics()
    pool = ProcessPool(1, max_tasks_per_child=1, metrics=metrics)
    marker = tmp_path / "calls.txt"
    message = handlers.Message(queue_name="q", message_type="t", payload=str(marker))
    try:
        await pool.run(handlers.sub_ok_handler, None, message)
        await pool.run(handlers.sub_ok_handler, None, message)
        with pytest.raises(Exception, match="exited with code 3"):
            await pool.run(handlers.sub_exit_handler, None, message)
    finally:
        await pool.close()
    assert metrics.count("process_pool_worker_recycled", reason="max_tasks") == 2
    assert metrics.count("process_pool_worker_recycled", reason="crashed") == 1


# --- adapters ------------------------------------------------------------------------------------------------------


def _drive(metrics: Metrics) -> None:
    metrics.message_pulled("q", "t")
    metrics.handler_started("q", "t", 1)
    metrics.handler_finished("q", "t", "ok", 0.25, 1)
    metrics.handler_started("q", "t", 1)
    metrics.handler_finished("q", "t", "dead_lettered", 0.5, 1)
    metrics.message_dead_lettered("q", "t")
    metrics.message_sent("q", "t", False)
    metrics.message_sent("q", "t", True)
    metrics.message_published("topic", 3)
    metrics.notification_sent("q")
    metrics.lease_renewed("q")
    metrics.lease_expired("q")
    metrics.worker_started("q")
    metrics.worker_stopped("q")
    metrics.process_pool_worker_recycled("rss")
    metrics.queue_depth("q", 7)
    metrics.oldest_message_age("q", 1.5)


@pytest.mark.no_database
def test_prometheus_adapter():
    prometheus_client = pytest.importorskip("prometheus_client")
    registry = prometheus_client.CollectorRegistry()
    _drive(PrometheusMetrics(registry=registry))

    def value(name, **labels):
        return registry.get_sample_value(name, labels)

    assert value("pgbus_messages_pulled_total", queue="q", type="t") == 1
    assert value("pgbus_handlers_total", queue="q", type="t", outcome="ok") == 1
    assert value("pgbus_handlers_total", queue="q", type="t", outcome="dead_lettered") == 1
    assert value("pgbus_handlers_in_progress", queue="q", type="t") == 0
    assert value("pgbus_handler_duration_seconds_count", queue="q", type="t") == 2
    assert value("pgbus_handler_duration_seconds_sum", queue="q", type="t") == 0.75
    assert value("pgbus_dead_letters_total", queue="q", type="t") == 1
    assert value("pgbus_messages_sent_total", queue="q", type="t", deduplicated="true") == 1
    assert value("pgbus_published_copies_total", topic="topic") == 3
    assert value("pgbus_process_pool_recycled_total", reason="rss") == 1
    assert value("pgbus_workers_active", queue="q") == 0
    assert value("pgbus_queue_depth", queue="q") == 7
    assert value("pgbus_oldest_message_age_seconds", queue="q") == 1.5


@pytest.mark.no_database
def test_opentelemetry_adapter():
    pytest.importorskip("opentelemetry.sdk.metrics")
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader

    reader = InMemoryMetricReader()
    _drive(OpenTelemetryMetrics(meter_provider=MeterProvider(metric_readers=[reader])))

    points = {}
    for resource in reader.get_metrics_data().resource_metrics:
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                for point in metric.data.data_points:
                    key = (metric.name, tuple(sorted(point.attributes.items())))
                    points[key] = getattr(point, "value", None) if hasattr(point, "value") else point.count

    assert points[("pgbus.messages.pulled", (("queue", "q"), ("type", "t")))] == 1
    assert points[("pgbus.handlers", (("outcome", "ok"), ("queue", "q"), ("type", "t")))] == 1
    assert points[("pgbus.handler.duration", (("queue", "q"), ("type", "t")))] == 2
    assert points[("pgbus.handlers.in_progress", (("queue", "q"), ("type", "t")))] == 0
    assert points[("pgbus.published.copies", (("topic", "topic"),))] == 3
    assert points[("pgbus.queue.depth", (("queue", "q"),))] == 7
    assert points[("pgbus.queue.oldest_age", (("queue", "q"),))] == 1.5


@pytest.mark.no_database
def test_missing_library_gives_a_clear_error(monkeypatch):
    monkeypatch.setitem(sys.modules, "prometheus_client", None)
    with pytest.raises(ImportError, match=r"pgbus\[prometheus\]"):
        PrometheusMetrics()
    monkeypatch.setitem(sys.modules, "opentelemetry.metrics", None)
    with pytest.raises(ImportError, match=r"pgbus\[opentelemetry\]"):
        OpenTelemetryMetrics()
