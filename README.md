# PgBus

[![CI](https://github.com/Infinite-Investment-Systems/PgBus/actions/workflows/ci.yml/badge.svg)](https://github.com/Infinite-Investment-Systems/PgBus/actions/workflows/ci.yml)
<!-- The PyPI badges show "not found" until the first release is published. -->
[![PyPI](https://img.shields.io/pypi/v/pgbus)](https://pypi.org/project/pgbus/)
[![Python](https://img.shields.io/pypi/pyversions/pgbus)](https://pypi.org/project/pgbus/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/LICENSE)

A message bus for Python on PostgreSQL: `LISTEN/NOTIFY` for wake-ups, `FOR UPDATE SKIP LOCKED` for exclusive dequeue, and nothing else to run.

Producers send commands, publish events and defer work; hosts consume queues and run handlers in-process or in recycled worker processes. By default an in-process handler runs inside the transaction that dequeues its message, so the handler's database writes, the log entry and the removal of the message commit together, or not at all.

<img width="512" height="512" alt="PGBUS_IMAGE" src="https://github.com/user-attachments/assets/620bdf23-c611-42fb-8019-6c773fec76f8" />

> **Status: alpha.** The current release is 1.0.0a2, the second alpha of 1.0. The API and the schema are what 1.0 is meant to be, but they may still change before 1.0.0 on the strength of feedback; pin the exact version and read the [changelog](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/CHANGELOG.md) before upgrading.

## Why PgBus
If your application already keeps its state in PostgreSQL, PgBus gives you queues, events and retries without another broker to run, back up and keep consistent with the database. Its handlers can run inside the transaction that dequeues the message, so the handler's writes, any messages it sends and the removal of the message commit atomically: a crash or an exception never leaves a half-processed message behind, only a message that is attempted again (or, after its last attempt, dead-lettered).

## Features
- Commands (`send`), events (`publish`, fan-out to every queue subscribed to a topic), delayed and scheduled messages (`defer`, `schedule`).
- Transactional handlers: effectively-once processing with respect to database state.
- Leased handlers for long work: no transaction held while the handler runs, a visibility timeout when a host dies.
- Retries with exponential back-off by rescheduling (no lock held between attempts), dead letters that keep the message key, `NoRetry`.
- Atomic duplicate prevention, priorities, correlation keys, an optional processing log.
- Sub-process handlers in a recycled process pool, for handlers whose memory must be returned to the operating system.
- Handlers registered in code; the database holds routing metadata only.
- Notifications sent after commit, or not at all (adaptive polling).
- Metrics hooks with Prometheus and OpenTelemetry adapters, structured log records, and a `pgbus` command for inspection and dead-letter handling.
- A SQL producer API (`pgbus.send(...)`) for pg_cron jobs, triggers and other languages.
- A ready-made consumer process (`pgbus.service`) with health, readiness, status and metrics endpoints and a graceful SIGTERM drain, and framework-agnostic admin queries (`pgbus.inspect`).
- Fully typed (`py.typed`, checked with `mypy --strict`).

## Requirements
- Python 3.10+
- PostgreSQL 13+ (CI runs the test suite against PostgreSQL 16)

## Install
```bash
python -m pip install --pre pgbus
```
`--pre` is needed while only alpha releases exist. Extras: `pgbus[service]` (the consumer process: starlette, uvicorn, pyyaml), `pgbus[prometheus]`, `pgbus[opentelemetry]`. The distribution and the import package are both `pgbus`. Until the first release reaches PyPI, install from a clone with `python -m pip install .`.

## Database setup
```bash
pgbus schema ensure "$POSTGRES_URL"
```
or `python -m pgbus.schema ensure "$POSTGRES_URL"`, or `await pgbus.schema.ensure(conn)`. This creates the `pgbus` schema: `registration`, `message`, `dead_letter`, `message_log` and `schema_version`. A database set up by PgBus 0.x needs `pgbus schema migrate "$POSTGRES_URL"` instead; see [docs/MIGRATION.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/MIGRATION.md). Producers and hosts check the schema version and raise `SchemaVersionMismatch` when it is wrong.

## Quick start

### 1) Write handlers
A handler is an async function that takes a `HandlerContext` and a `Message`.
```python
# my_handlers.py
import logging
from pgbus import HandlerContext, Message

logger = logging.getLogger(__name__)

async def print_handler(context: HandlerContext, message: Message) -> None:
    logger.info("Got %s on %s", message.payload, message.queue_name)

async def place_order(context: HandlerContext, message: Message) -> None:
    # Same transaction as the dequeue: this row, the follow-up message and the removal of
    # `message` commit together.
    await context.connection.execute("INSERT INTO orders(body) VALUES($1)", message.payload)
    await context.send("emails", "order_placed", payload=message.payload)
```

### 2) Register them and run a host
```python
# consumer.py
import asyncio
from pgbus import Bus, Host, HostSettings, RetryPolicy
from my_handlers import place_order, print_handler

POSTGRES_URL = "postgresql://user:pass@host:5432/db"

async def main():
    async with await Bus.from_connection_string(POSTGRES_URL) as bus:
        host = Host(bus, POSTGRES_URL, HostSettings(max_workers_per_queue=2))
        host.register("demo", "print", print_handler, keep_log=True)
        host.register("orders", "place", place_order, retry_policy=RetryPolicy(max_attempts=5))
        # Writes the registrations, then runs until SIGINT/SIGTERM (Ctrl+C on Windows) and stops gracefully.
        await host.run_until_signal()

if __name__ == "__main__":
    asyncio.run(main())
```
The decorator form works too:
```python
from pgbus import Registry

registry = Registry()

@registry.handler("demo", "print", keep_log=True)
async def print_handler(context, message): ...

host = Host(bus, POSTGRES_URL, registry=registry)
```
The host's `dsn` (second argument) is used for `LISTEN` and must reach Postgres directly or through a session-mode pooler.

### 3) Produce messages
```python
from datetime import datetime, timedelta, timezone
from pgbus import Bus, Message

async with await Bus.from_connection_string(POSTGRES_URL) as bus:
    await bus.send("demo", "print", payload="hello world", priority=5, correlation_key="req-42")
    await bus.publish("order_events", payload='{"id": 7}')    # every queue registered with topic_name="order_events"

    later = Message(queue_name="demo", message_type="print", payload="later")
    await bus.defer(later, timedelta(minutes=5))              # or seconds: bus.defer(later, 300)
    await bus.schedule(later, datetime(2030, 1, 1, tzinfo=timezone.utc))
```
Payloads are strings; serialise JSON yourself. A producer can only send to a `(queue_name, message_type)` that a host has registered (`RegistrationNotFound` otherwise).

From SQL (a pg_cron job, a trigger, another language), with the same duplicate prevention and notification:
```sql
SELECT pgbus.send('demo', 'print', 'hello from SQL');                     -- the new key, or NULL if deduplicated
SELECT pgbus.send('demo', 'print', 'later', delay => interval '5 minutes');
```
See "Sending from SQL" in [docs/OPERATIONS.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/OPERATIONS.md#sending-from-sql).

To make a message part of your own transaction, pass your connection and announce it after the commit:
```python
async with conn.transaction():
    await conn.execute("UPDATE accounts SET ...")
    await bus.send("ledger", "entry", payload=body, conn=conn)
await bus.flush_notifications(conn)   # forgetting it costs latency only: hosts poll
```

## Registering handlers
`host.register(queue_name, message_type, handler, **options)`, or `@registry.handler(queue_name, message_type, **options)`:

| Option | Default | Meaning |
|---|---|---|
| `topic_name` | `None` | Subscribe the queue to a topic for `publish`. |
| `keep_log` | `False` | Write a `pgbus.message_log` row per processed or dead-lettered message. |
| `prevent_duplication` | `True` | `send` returns `False` (or raises `DuplicateMessage` with `raise_on_duplicate=True`) when the same payload is already in the queue for this queue and type, being handled included. Atomic. |
| `retry_policy` | host defaults | `RetryPolicy(max_attempts, backoff_base_seconds, backoff_factor, max_backoff_seconds)`. |
| `execution_mode` | `"transactional"` in-process, `"leased"` in a sub-process | See below. |
| `lease_seconds` | `HostSettings.lease_seconds` | Lease length in leased mode. |
| `isolation` | `"inproc"` | `"pool"` (same as `run_as_subprocess=True`): a recycled worker process; `"fresh"`: a new process per message. |
| `description` | `None` | Free text stored in the table. |

The routing metadata is written to `pgbus.registration` when the host starts (`await host.sync_registrations()` does it earlier). The table records each handler's dotted name in `handler_name`, for operators, but never decides which code runs: nobody with write access to it can make a host run anything.

### Migrating from table-driven dispatch
PgBus 0.x read the handler's dotted name from `pgbus.registration.handler_function` and imported it. The migration renames that column `handler_name` and keeps its values, and `Registry.from_database()` can build a registry from them, so an existing deployment can move to 1.0 before it writes its registry in code:

```python
async with bus.connection() as conn:
    registry = await Registry.from_database(
        conn,
        allowed_modules=["myapp.handlers"],   # import only from these modules (prefix match at a dot)
        handler_attr="run",                   # handler_name names a module; its `run` coroutine is the handler
        queues=["etl", "reports"],            # only these queues' rows (the table may be shared)
        isolation="fresh",                    # for run_as_subprocess rows; the default; or "pool"
    )
host = Host(bus, dsn, settings, registry=registry)
```

A row whose `handler_name` is NULL, outside `allowed_modules`, not importable or not an async function raises `HandlerLoadError` naming the row. **Trust:** with this loader, anyone who can write `pgbus.registration.handler_name` can make your hosts run any coroutine function defined in the allowed modules. Keep `allowed_modules` as narrow as your handler packages, restrict write access to `pgbus.registration`, and treat the loader as a migration step: once the registry is in code, drop it. Every `Host.start()` with such a registry logs a warning that says so.

## Execution modes
- **Transactional** (default in-process): the handler runs inside the worker's transaction, in a savepoint. Use `context.connection` for writes that must commit with the message, and `context.send/publish/defer/schedule` for follow-up messages. A failed attempt's writes are rolled back, and the message is rescheduled in the same short transaction. Never `COMMIT` or `ROLLBACK` on `context.connection`.
- **Leased**: the message is claimed with a lease (`locked_until`), the handler runs with no transaction open while the lease is renewed, and a second short transaction deletes, reschedules or dead-letters it. If the host dies the lease expires and the message becomes visible again; a message whose leases keep expiring is dead-lettered after `max_attempts`. A host that cannot renew a lease before it runs out aborts the attempt itself (outcome `lease_lost`), so a short lease is safe for a long handler. Use it for long handlers. `context.connection` is `None`.
- **Sub-process** handlers (`isolation="pool"` or `"fresh"`) always run leased, get no bus or connection, and must be module-level functions. Their `context.state` is what the pool's initializer returned in that worker process (`HostSettings.subprocess_initializer`), so a worker builds its application objects once rather than per message. Workers are started with `spawn`, so the application's main module must be import-safe (`if __name__ == "__main__":`).

What each mode guarantees is spelled out in [docs/GUARANTEES.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/GUARANTEES.md).

Raise `NoRetry` to dead-letter a message without further attempts (also from a sub-process).

## Host settings
`HostSettings` (every field can also come from a `PGBUS_`-prefixed environment variable, e.g. `PGBUS_MAX_ATTEMPTS=5`):

| Setting | Default | Meaning |
|---|---|---|
| `max_attempts`, `backoff_base_seconds`, `backoff_factor`, `max_backoff_seconds` | 4, 2, 2, 300 | Default retry policy: the wait after failed attempt *n* is `min(base * factor ** (n - 1), max)`. |
| `max_workers_per_queue` | 1 | Most concurrent workers per queue; workers are added as backlog is found. |
| `handler_timeout_seconds` | `None` | Limit per attempt; a timed-out attempt counts as failed, and a sub-process worker is killed. |
| `lease_seconds` | 60 | Leased mode claim length; renewed every third of it. |
| `poll_interval_seconds` | 60 | Longest gap between polls of a queue. Polling is adaptive: 1 s after finding work, doubling to this. |
| `notify_mode` | the bus's | How messages sent in a handler's transaction are announced. |
| `registration_ttl_seconds` | 60 | How long the host trusts its copy of its registrations' flags without a change notification. |
| `subprocess_pool_size` | one per queue | Worker processes for sub-process handlers. |
| `max_tasks_per_child`, `subprocess_max_rss_mb` | 100, `None` | Recycle a worker after this many messages, or when its resident memory passes the limit. |
| `subprocess_start_method` | `"spawn"` | `multiprocessing` start method of the workers. |
| `subprocess_initializer`, `subprocess_finalizer` | `None` | Dotted paths of the worker processes' lifecycle hooks: the initializer runs once per worker and its return value is `context.state` for the handlers in it; the finalizer gets that value before the worker exits. `Host(subprocess_initializer=..., subprocess_finalizer=...)` takes functions instead. |
| `pool_acquire_timeout_seconds` | 30 | Wait for a pool connection before raising `PoolAcquireTimeout`. |
| `metrics_sample_interval_seconds` | `None` | Report queue depth and oldest-message age to the metrics hooks this often; off by default. |

`Bus(...)` / `Bus.from_connection_string(...)` take `acquire_timeout`, `notify_mode` (`"after_commit"`, `"off"`), `registration_ttl_seconds` and (`from_connection_string` only) `watch_registrations`.

Producers cache `pgbus.registration` for `registration_ttl_seconds` (default 60), so a registration change reaches them within that time. `watch_registrations=True` makes the bus also `LISTEN` on `pgbus_registration_changed`, on one more connection, and drop its cache as soon as a change is announced. Turn it on when a producer must stop sending to an unregistered type, or honour a changed `prevent_duplication`, at once rather than within the TTL; leave it off for short-lived producers, behind PgBouncer's transaction mode, or when a lower TTL is good enough. Hosts always listen for registration changes on their own LISTEN connection.

## Running and stopping
- `await host.start(queue_list=None)` consumes the given queues (default: every queue in the registry) until `await host.stop()`; `run_until_signal()` adds SIGINT/SIGTERM handling.
- `stop(graceful_timeout=30)` stops pulling, lets running handlers finish for up to `graceful_timeout` seconds, then cancels them; their messages stay queued.
- `async with Host(...) as host:` stops on exit.

## Running as a service
`pip install pgbus[service]` adds a ready-made consumer process: a host plus an HTTP API on the same event loop, settings from YAML and `PGBUS_` environment variables, and a graceful drain on SIGTERM.

```python
from pgbus.service import ConsumerService, ServiceSettings

settings = ServiceSettings.load("service.yaml")   # queues, dsn (or PGBUS_DSN), api_port, graceful_timeout_seconds, ...
ConsumerService(settings, registry, state_factory=build_container).run()
```

| Endpoint | |
|---|---|
| `GET /health/live` | the host has not failed and its listener is alive |
| `GET /health/ready` | schema checked, LISTEN established, not draining, optionally no queue's oldest message older than `readiness_max_oldest_age_seconds` |
| `GET /status` | state, per-queue counts and oldest age, handlers in flight, dead letters |
| `GET /metrics` | Prometheus, with `metrics: prometheus` |
| `POST /shutdown`, `POST /registrations/{queue}/{type}/pause\|resume` | loopback only, or with `Authorization: Bearer <shutdown_token>` |

SIGTERM (or `POST /shutdown`) turns readiness off, stops pulling, gives running handlers `graceful_timeout_seconds`, then exits. `await service.serve()` embeds it in an application that owns the event loop. Kubernetes and docker-compose examples: [docs/DEPLOYMENT.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/DEPLOYMENT.md); a runnable one: `examples/service.py`.

## Metrics
Pass a `pgbus.metrics.Metrics` implementation to `Bus(metrics=...)` (or `Bus.from_connection_string(..., metrics=...)`); a host uses its bus's unless given `Host(metrics=...)`.
```python
from pgbus.metrics import PrometheusMetrics, OpenTelemetryMetrics, InMemoryMetrics

bus = await Bus.from_connection_string(POSTGRES_URL, metrics=PrometheusMetrics())   # pip install pgbus[prometheus]
# or OpenTelemetryMetrics() (pip install pgbus[opentelemetry]), or InMemoryMetrics() for tests and debugging
host = Host(bus, POSTGRES_URL, HostSettings(metrics_sample_interval_seconds=15))
```
Hooks: `message_pulled`, `handler_started`, `handler_finished` (outcome `ok`, `failed`, `timed_out`, `dead_lettered`, `cancelled`, `stale` or `lease_lost`, with duration and attempt), `message_dead_lettered`, `message_sent` (with `deduplicated`), `message_published` (with the fan-out), `notification_sent`, `lease_renewed`, `lease_expired`, `worker_started`, `worker_stopped`, `process_pool_worker_recycled`, and the sampled gauges `queue_depth` and `oldest_message_age`. Every hook does nothing by default, so a subclass overrides only what it needs; an exception in a hook is ignored. `await bus.queue_depth()` and `await bus.dead_letter_count()` query the counts directly. What to alert on: [docs/OPERATIONS.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/OPERATIONS.md#monitoring).

## Logging
PgBus logs under `pgbus.*` and never configures logging itself. At INFO it logs lifecycle events and one WARNING per dead letter; per-message detail (including retried failures) is DEBUG; payloads are never logged.

While a message is handled, log records carry `message_key`, `queue_name`, `message_type`, `correlation_key` and `attempt` as attributes, so JSON formatters pick them up. Install the context filter on your handler to get them on every record, your handlers' own log lines included (records from sub-process handlers carry them too):
```python
import logging
import pgbus.logging

handler = logging.StreamHandler()
pgbus.logging.install_context_filter(handler)   # the fields are None outside message handling
handler.setFormatter(logging.Formatter(
    "%(asctime)s %(levelname)s %(name)s [%(queue_name)s/%(message_type)s %(message_key)s "
    "corr=%(correlation_key)s try=%(attempt)s] %(message)s"))
logging.basicConfig(level=logging.INFO, handlers=[handler])
```
The host installs the filter on its own loggers, so records from `pgbus.host`, `pgbus.bus` and `pgbus.process_pool` have the attributes even without this.

## Command line
The `pgbus` command (also `python -m pgbus`) takes the DSN as its first argument or from `POSTGRES_URL`:
```bash
pgbus queues                                   # pending, scheduled, leased, oldest pending age, retrying, dead
pgbus dead-letters --queue orders --limit 20
pgbus requeue --queue orders --type place      # or --key K ..., or --all; --limit N
pgbus registrations
pgbus pause orders place                       # and: pgbus resume orders place
pgbus purge-log --older-than 30 --batch 10000  # message_log retention
pgbus schema version
```

## Administration
- Dead letters keep the message key. `await bus.requeue_dead_letters(queue_name=...)` (or `keys=[...]`, `message_type=`, `limit=`, `all=True`) moves them back.
- `await bus.set_registration_active(queue, type, False)` pauses a registration (messages are accepted and wait), `True` resumes it; `await bus.unregister(queue, type)` removes it. Hosts hear about changes at once through `pgbus_registration_changed`; producers within `registration_ttl_seconds`, or at once with `watch_registrations=True`.
- The same from a shell: `pgbus requeue`, `pgbus pause`/`resume` (see [Command line](#command-line)).
- `pgbus.inspect` has the admin queries as plain async functions over a connection, for an admin page or a health check in any framework: `registrations(conn, since=...)` (each registration with queued, processed and dead-letter counts and its oldest due message's age), `queue_stats(conn, queues)`, `dead_letters_by_type`, `messages(conn, queue, type, "queued" | "dead_letter", limit, offset)`, `processed(conn, queue, type, since, until, limit)`, `elapsed_time_series(...)` (time to dequeue and to process per time bucket, from `message_log`) and `delete_messages(conn, keys)`. They return frozen dataclasses; the `pgbus` command is built on them.
- Operations (pool sizing, PgBouncer, notification modes, autovacuum, log retention, monitoring): [docs/OPERATIONS.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/OPERATIONS.md).

## Errors
Everything PgBus raises on purpose derives from `PgBusError`: `RegistrationNotFound`, `DuplicateMessage`, `HandlerTimeout`, `PoolAcquireTimeout`, `SchemaVersionMismatch`, `SubProcessHandlerError`, and `NoRetry`. Database and other errors reach you unwrapped.

## Developing
- `python -m pip install -e .[dev]`
- `python -m examples.consumer` and `python -m examples.producer` run a small demo against `POSTGRES_URL`.
- `python -m pytest` runs the integration tests. They need `POSTGRES_URL` (environment or `.env`) pointing at a disposable database: the suite creates or migrates the `pgbus` schema there, uses uniquely named queues and deletes its rows afterwards, creates a test-only table `public.pgbus_test_side_effect`, and creates and drops scratch databases (`pgbus_test_*`) for the schema tests, which are skipped if the role cannot create databases. Without `POSTGRES_URL` only the tests marked `no_database` run.
- `ruff check .`, `ruff format --check .` and `mypy` must pass too. [CONTRIBUTING.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/CONTRIBUTING.md) has the details, including a one-line Docker command for a test database.

## Documentation
The guides live in the [docs folder](https://github.com/Infinite-Investment-Systems/PgBus/tree/main/docs):
- [docs/GUARANTEES.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/GUARANTEES.md): delivery, ordering and duplicate semantics.
- [docs/OPERATIONS.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/OPERATIONS.md): running PgBus in production.
- [docs/MIGRATION.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/MIGRATION.md): upgrading from 0.x and between schema versions.
- [docs/DEPLOYMENT.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/DEPLOYMENT.md): running consumers with `pgbus.service` in Kubernetes, docker-compose or systemd.
- [docs/RELEASING.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/RELEASING.md): how releases are made.
- [docs/DESIGN_REVIEW.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/docs/DESIGN_REVIEW.md): the review and roadmap behind 1.0.

Also: [CHANGELOG.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/CHANGELOG.md), [CONTRIBUTING.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/CONTRIBUTING.md), [SECURITY.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/SECURITY.md) (report vulnerabilities privately) and the [Code of Conduct](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/CODE_OF_CONDUCT.md).

## License
MIT. See [LICENSE](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/LICENSE). `pgbus/listener.py` is derived from [asyncpg-listen](https://github.com/anna-money/asyncpg-listen) (MIT, Copyright (c) 2021 Yury Pliner); see [THIRD_PARTY_NOTICES.md](https://github.com/Infinite-Investment-Systems/PgBus/blob/main/THIRD_PARTY_NOTICES.md).
