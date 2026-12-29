"""Instrumentation hooks: what the host and the bus report, and adapters for common metrics libraries.

Pass a Metrics object to Bus(metrics=...) and Host(metrics=...) (a host without one uses its bus's). Every hook
is a plain method that does nothing by default, so a subclass overrides only what it needs and new hooks never
break it. Hooks are called on the event loop thread and must return quickly; an exception raised by a hook is
logged at DEBUG and otherwise ignored, so instrumentation can never stop message processing.

    metrics = InMemoryMetrics()                # counters and histograms in a dict, for tests and debugging
    metrics = PrometheusMetrics()              # pip install pgbus[prometheus]
    metrics = OpenTelemetryMetrics()           # pip install pgbus[opentelemetry]
"""

from __future__ import annotations

import collections
import importlib
import logging
import threading
from collections.abc import Callable
from typing import Any, Literal

logger = logging.getLogger(__name__)

Outcome = Literal["ok", "failed", "dead_lettered", "timed_out", "cancelled", "stale", "lease_lost"]
OUTCOMES = ("ok", "failed", "dead_lettered", "timed_out", "cancelled", "stale", "lease_lost")


class Metrics:
    """The instrumentation interface. Override the hooks you need; the others do nothing.

    Handler outcomes (handler_finished): "ok" (the message was processed), "failed" (the attempt raised and the
    message was rescheduled for another attempt, or its outcome could not be recorded and the message stays
    queued for another attempt), "timed_out" (the attempt exceeded handler_timeout_seconds and was rescheduled),
    "dead_lettered" (the attempt failed and the message went to the dead letters, whatever the reason),
    "cancelled" (the host stopped mid-attempt; the message stays queued), "stale" (leased mode: the attempt
    finished, but its lease had expired and the message had been claimed again before the result could be
    recorded, so the result was discarded) and "lease_lost" (leased mode: the lease could not be renewed before
    it ran out, so the host aborted the attempt, cancelling the handler or killing its process, and left the
    message to its next claim). Every handler_started is followed by exactly one handler_finished. An attempt is
    reported when it ends, before the worker's transaction commits.
    """

    def message_pulled(self, queue: str, message_type: str) -> None:
        """A worker took a message off `queue` (locked it, or claimed it with a lease)."""

    def handler_started(self, queue: str, message_type: str, attempt: int) -> None:
        """A handler attempt began; `attempt` is 1 for the first."""

    def handler_finished(
        self, queue: str, message_type: str, outcome: Outcome, duration_seconds: float, attempt: int
    ) -> None:
        """A handler attempt ended with `outcome` after `duration_seconds`."""

    def message_dead_lettered(self, queue: str, message_type: str) -> None:
        """A message was moved to the dead letters (failed attempts, NoRetry, no handler, expired leases)."""

    def message_sent(self, queue: str, message_type: str, deduplicated: bool) -> None:
        """send/defer/schedule (or one copy of a publish) inserted a message, or dropped it as a duplicate
        (`deduplicated=True`). Reported when the insert ran; a caller's transaction may still roll it back."""

    def message_published(self, topic: str, fan_out: int) -> None:
        """publish() sent `fan_out` copies of an event to the queues subscribed to `topic`."""

    def notification_sent(self, queue: str) -> None:
        """A NOTIFY for `queue` was sent."""

    def lease_renewed(self, queue: str) -> None:
        """A leased handler's claim was extended."""

    def lease_expired(self, queue: str) -> None:
        """A message whose lease had expired (its host died or hung) was pulled again."""

    def worker_started(self, queue: str) -> None:
        """A worker task for `queue` began (it holds a pool connection until worker_stopped)."""

    def worker_stopped(self, queue: str) -> None:
        """A worker task for `queue` ended."""

    def process_pool_worker_recycled(self, reason: str) -> None:
        """A sub-process worker was replaced: "max_tasks", "rss", "crashed" (died without reporting),
        "killed" (timed out or cancelled) or "initializer_failed" (its process pool initializer raised)."""

    def queue_depth(self, queue: str, depth: int) -> None:
        """Gauge from the host's sampler: messages due in `queue` (see Bus.queue_depth)."""

    def oldest_message_age(self, queue: str, age_seconds: float) -> None:
        """Gauge from the host's sampler: how long the oldest due message of `queue` has been due (0 if none)."""


class NullMetrics(Metrics):
    """Reports nothing: the default."""


def emit(metrics: Metrics, hook: str, *args: Any) -> None:
    """Call `metrics.<hook>(*args)`, never letting the hook's own failure escape."""
    try:
        getattr(metrics, hook)(*args)
    except Exception:
        logger.debug("Metrics hook %s failed", hook, exc_info=True)


# --------------------------------------------------------------------------------------------------------------
# In memory


class InMemoryMetrics(Metrics):
    """Keeps every report in memory: counters, histograms (lists of observed values) and gauges (last value).

    Each hook counts under its own name, labelled with its arguments:

        metrics.count("handler_finished", queue="q", outcome="ok")    # sum over the unnamed labels
        metrics.histogram("handler_finished", queue="q")             # durations
        metrics.gauge("queue_depth", queue="q")                      # last sampled value
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.counters: collections.Counter[tuple[str, tuple[tuple[str, Any], ...]]] = collections.Counter()
        self.histograms: dict[tuple[str, tuple[tuple[str, Any], ...]], list[float]] = collections.defaultdict(list)
        self.gauges: dict[tuple[str, tuple[tuple[str, Any], ...]], float] = {}

    @staticmethod
    def _key(name: str, labels: dict[str, Any]) -> tuple[str, tuple[tuple[str, Any], ...]]:
        return name, tuple(sorted(labels.items()))

    def _inc(self, name: str, amount: int = 1, **labels: Any) -> None:
        with self._lock:
            self.counters[self._key(name, labels)] += amount

    def _observe(self, name: str, value: float, **labels: Any) -> None:
        with self._lock:
            self.histograms[self._key(name, labels)].append(value)

    def _set(self, name: str, value: float, **labels: Any) -> None:
        with self._lock:
            self.gauges[self._key(name, labels)] = value

    @staticmethod
    def _matches(stored: tuple[tuple[str, Any], ...], wanted: dict[str, Any]) -> bool:
        items = dict(stored)
        return all(k in items and items[k] == v for k, v in wanted.items())

    def count(self, name: str, **labels: Any) -> int:
        """The sum of counter `name` over every label set that matches `labels`."""
        with self._lock:
            return sum(n for (k, stored), n in self.counters.items() if k == name and self._matches(stored, labels))

    def histogram(self, name: str, **labels: Any) -> list[float]:
        """Every value observed for `name` under matching labels."""
        with self._lock:
            return [
                v
                for (k, stored), values in self.histograms.items()
                if k == name and self._matches(stored, labels)
                for v in values
            ]

    def gauge(self, name: str, **labels: Any) -> float | None:
        """The last value set for `name` with exactly these labels, or None."""
        with self._lock:
            return self.gauges.get(self._key(name, labels))

    def reset(self) -> None:
        with self._lock:
            self.counters.clear()
            self.histograms.clear()
            self.gauges.clear()

    def message_pulled(self, queue: str, message_type: str) -> None:
        self._inc("message_pulled", queue=queue, type=message_type)

    def handler_started(self, queue: str, message_type: str, attempt: int) -> None:
        self._inc("handler_started", queue=queue, type=message_type)

    def handler_finished(
        self, queue: str, message_type: str, outcome: Outcome, duration_seconds: float, attempt: int
    ) -> None:
        self._inc("handler_finished", queue=queue, type=message_type, outcome=outcome)
        self._observe("handler_finished", duration_seconds, queue=queue, type=message_type, outcome=outcome)

    def message_dead_lettered(self, queue: str, message_type: str) -> None:
        self._inc("message_dead_lettered", queue=queue, type=message_type)

    def message_sent(self, queue: str, message_type: str, deduplicated: bool) -> None:
        self._inc("message_sent", queue=queue, type=message_type, deduplicated=deduplicated)

    def message_published(self, topic: str, fan_out: int) -> None:
        self._inc("message_published", topic=topic)
        self._observe("message_published", fan_out, topic=topic)

    def notification_sent(self, queue: str) -> None:
        self._inc("notification_sent", queue=queue)

    def lease_renewed(self, queue: str) -> None:
        self._inc("lease_renewed", queue=queue)

    def lease_expired(self, queue: str) -> None:
        self._inc("lease_expired", queue=queue)

    def worker_started(self, queue: str) -> None:
        self._inc("worker_started", queue=queue)

    def worker_stopped(self, queue: str) -> None:
        self._inc("worker_stopped", queue=queue)

    def process_pool_worker_recycled(self, reason: str) -> None:
        self._inc("process_pool_worker_recycled", reason=reason)

    def queue_depth(self, queue: str, depth: int) -> None:
        self._set("queue_depth", depth, queue=queue)

    def oldest_message_age(self, queue: str, age_seconds: float) -> None:
        self._set("oldest_message_age", age_seconds, queue=queue)


# --------------------------------------------------------------------------------------------------------------
# Adapters


def _require(module: str, extra: str) -> Any:
    try:
        return importlib.import_module(module)
    except ImportError as ex:
        raise ImportError(
            f"{module} is not installed; install it with `pip install pgbus[{extra}]` "
            f"(or `pip install {module.split('.')[0].replace('_', '-')}`)"
        ) from ex


class PrometheusMetrics(Metrics):
    """Reports to prometheus_client (`pip install pgbus[prometheus]`).

    Metrics, all prefixed with `namespace` (default "pgbus"):
    messages_pulled_total, handlers_in_progress, handlers_total{outcome}, handler_duration_seconds (histogram),
    dead_letters_total, messages_sent_total{deduplicated}, messages_published_total, published_copies_total,
    notifications_sent_total, leases_renewed_total, leases_expired_total, workers_active,
    process_pool_recycled_total{reason}, queue_depth and oldest_message_age_seconds. Labels: queue and type
    where they apply, topic for publishes. The outcome label takes the values of Metrics.handler_finished: ok,
    failed, timed_out, dead_lettered, cancelled, stale and lease_lost.
    """

    def __init__(
        self, registry: Any = None, namespace: str = "pgbus", duration_buckets: tuple[float, ...] | None = None
    ):
        prom = _require("prometheus_client", "prometheus")
        # The collector registry these metrics live in (None: prometheus_client's default REGISTRY).
        self.registry = registry
        kw: dict[str, Any] = {"namespace": namespace}
        if registry is not None:
            kw["registry"] = registry
        qt = ("queue", "type")
        self._pulled = prom.Counter("messages_pulled", "Messages taken off a queue by a worker", qt, **kw)
        self._in_progress = prom.Gauge("handlers_in_progress", "Handler attempts running now", qt, **kw)
        self._handled = prom.Counter("handlers", "Handler attempts by outcome", qt + ("outcome",), **kw)
        hist_kw = dict(kw)
        if duration_buckets is not None:
            hist_kw["buckets"] = duration_buckets
        self._duration = prom.Histogram("handler_duration_seconds", "Handler attempt duration", qt, **hist_kw)
        self._dead = prom.Counter("dead_letters", "Messages moved to the dead letters", qt, **kw)
        self._sent = prom.Counter(
            "messages_sent", "Messages inserted or dropped as duplicates", qt + ("deduplicated",), **kw
        )
        self._published = prom.Counter("messages_published", "publish() calls", ("topic",), **kw)
        self._copies = prom.Counter("published_copies", "Copies sent by publish()", ("topic",), **kw)
        self._notified = prom.Counter("notifications_sent", "NOTIFYs sent", ("queue",), **kw)
        self._renewed = prom.Counter("leases_renewed", "Lease renewals", ("queue",), **kw)
        self._expired = prom.Counter(
            "leases_expired", "Messages pulled again after their lease expired", ("queue",), **kw
        )
        self._workers = prom.Gauge("workers_active", "Worker tasks running", ("queue",), **kw)
        self._recycled = prom.Counter("process_pool_recycled", "Sub-process workers replaced", ("reason",), **kw)
        self._depth = prom.Gauge("queue_depth", "Messages due in the queue", ("queue",), **kw)
        self._age = prom.Gauge(
            "oldest_message_age_seconds", "Seconds the oldest due message has waited", ("queue",), **kw
        )

    def message_pulled(self, queue: str, message_type: str) -> None:
        self._pulled.labels(queue, message_type).inc()

    def handler_started(self, queue: str, message_type: str, attempt: int) -> None:
        self._in_progress.labels(queue, message_type).inc()

    def handler_finished(
        self, queue: str, message_type: str, outcome: Outcome, duration_seconds: float, attempt: int
    ) -> None:
        self._in_progress.labels(queue, message_type).dec()
        self._handled.labels(queue, message_type, outcome).inc()
        self._duration.labels(queue, message_type).observe(duration_seconds)

    def message_dead_lettered(self, queue: str, message_type: str) -> None:
        self._dead.labels(queue, message_type).inc()

    def message_sent(self, queue: str, message_type: str, deduplicated: bool) -> None:
        self._sent.labels(queue, message_type, "true" if deduplicated else "false").inc()

    def message_published(self, topic: str, fan_out: int) -> None:
        self._published.labels(topic).inc()
        self._copies.labels(topic).inc(fan_out)

    def notification_sent(self, queue: str) -> None:
        self._notified.labels(queue).inc()

    def lease_renewed(self, queue: str) -> None:
        self._renewed.labels(queue).inc()

    def lease_expired(self, queue: str) -> None:
        self._expired.labels(queue).inc()

    def worker_started(self, queue: str) -> None:
        self._workers.labels(queue).inc()

    def worker_stopped(self, queue: str) -> None:
        self._workers.labels(queue).dec()

    def process_pool_worker_recycled(self, reason: str) -> None:
        self._recycled.labels(reason).inc()

    def queue_depth(self, queue: str, depth: int) -> None:
        self._depth.labels(queue).set(depth)

    def oldest_message_age(self, queue: str, age_seconds: float) -> None:
        self._age.labels(queue).set(age_seconds)


class OpenTelemetryMetrics(Metrics):
    """Reports through the OpenTelemetry metrics API (`pip install pgbus[opentelemetry]`).

    Uses `meter`, or a meter named "pgbus" from `meter_provider` (default: the global provider; configure the
    SDK and an exporter in your application). Instruments: pgbus.messages.pulled, pgbus.handlers.in_progress,
    pgbus.handlers (attribute outcome), pgbus.handler.duration (histogram, s), pgbus.dead_letters,
    pgbus.messages.sent (attribute deduplicated), pgbus.messages.published, pgbus.published.copies,
    pgbus.notifications.sent, pgbus.leases.renewed, pgbus.leases.expired, pgbus.workers.active,
    pgbus.process_pool.recycled (attribute reason), and the observable gauges pgbus.queue.depth and
    pgbus.queue.oldest_age (s). Attributes: queue and type where they apply, topic for publishes. The outcome
    attribute takes the values of Metrics.handler_finished: ok, failed, timed_out, dead_lettered, cancelled,
    stale and lease_lost.
    """

    def __init__(self, meter: Any = None, meter_provider: Any = None):
        otel = _require("opentelemetry.metrics", "opentelemetry")
        if meter is None:
            from pgbus import __version__

            meter = otel.get_meter("pgbus", __version__, meter_provider=meter_provider)
        self._pulled = meter.create_counter("pgbus.messages.pulled", unit="{message}")
        self._in_progress = meter.create_up_down_counter("pgbus.handlers.in_progress", unit="{attempt}")
        self._handled = meter.create_counter("pgbus.handlers", unit="{attempt}")
        self._duration = meter.create_histogram("pgbus.handler.duration", unit="s")
        self._dead = meter.create_counter("pgbus.dead_letters", unit="{message}")
        self._sent = meter.create_counter("pgbus.messages.sent", unit="{message}")
        self._published = meter.create_counter("pgbus.messages.published", unit="{event}")
        self._copies = meter.create_counter("pgbus.published.copies", unit="{message}")
        self._notified = meter.create_counter("pgbus.notifications.sent", unit="{notification}")
        self._renewed = meter.create_counter("pgbus.leases.renewed", unit="{lease}")
        self._expired = meter.create_counter("pgbus.leases.expired", unit="{lease}")
        self._workers = meter.create_up_down_counter("pgbus.workers.active", unit="{worker}")
        self._recycled = meter.create_counter("pgbus.process_pool.recycled", unit="{process}")
        # Gauges are observed: the sampler stores the last values and the SDK reads them when it collects.
        self._depths: dict[str, float] = {}
        self._ages: dict[str, float] = {}
        meter.create_observable_gauge(
            "pgbus.queue.depth", callbacks=[self._observer(otel, self._depths)], unit="{message}"
        )
        meter.create_observable_gauge("pgbus.queue.oldest_age", callbacks=[self._observer(otel, self._ages)], unit="s")

    @staticmethod
    def _observer(otel: Any, values: dict[str, float]) -> Callable[[Any], list[Any]]:
        def observe(_options: Any) -> list[Any]:
            return [otel.Observation(v, {"queue": q}) for q, v in list(values.items())]

        return observe

    def message_pulled(self, queue: str, message_type: str) -> None:
        self._pulled.add(1, {"queue": queue, "type": message_type})

    def handler_started(self, queue: str, message_type: str, attempt: int) -> None:
        self._in_progress.add(1, {"queue": queue, "type": message_type})

    def handler_finished(
        self, queue: str, message_type: str, outcome: Outcome, duration_seconds: float, attempt: int
    ) -> None:
        attributes = {"queue": queue, "type": message_type}
        self._in_progress.add(-1, attributes)
        self._handled.add(1, {**attributes, "outcome": outcome})
        self._duration.record(duration_seconds, attributes)

    def message_dead_lettered(self, queue: str, message_type: str) -> None:
        self._dead.add(1, {"queue": queue, "type": message_type})

    def message_sent(self, queue: str, message_type: str, deduplicated: bool) -> None:
        self._sent.add(1, {"queue": queue, "type": message_type, "deduplicated": deduplicated})

    def message_published(self, topic: str, fan_out: int) -> None:
        self._published.add(1, {"topic": topic})
        self._copies.add(fan_out, {"topic": topic})

    def notification_sent(self, queue: str) -> None:
        self._notified.add(1, {"queue": queue})

    def lease_renewed(self, queue: str) -> None:
        self._renewed.add(1, {"queue": queue})

    def lease_expired(self, queue: str) -> None:
        self._expired.add(1, {"queue": queue})

    def worker_started(self, queue: str) -> None:
        self._workers.add(1, {"queue": queue})

    def worker_stopped(self, queue: str) -> None:
        self._workers.add(-1, {"queue": queue})

    def process_pool_worker_recycled(self, reason: str) -> None:
        self._recycled.add(1, {"reason": reason})

    def queue_depth(self, queue: str, depth: int) -> None:
        self._depths[queue] = depth

    def oldest_message_age(self, queue: str, age_seconds: float) -> None:
        self._ages[queue] = age_seconds
