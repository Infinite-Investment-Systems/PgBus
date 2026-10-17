# PgBus

A message bus for Python on PostgreSQL: `LISTEN/NOTIFY` for wake-ups, `FOR UPDATE SKIP LOCKED` for exclusive dequeue, and nothing else to run.

Producers send commands, publish events and defer work; hosts consume queues and run handlers in-process or in recycled worker processes. By default an in-process handler runs inside the transaction that dequeues its message, so the handler's database writes, the log entry and the removal of the message commit together, or not at all.

<img width="512" height="512" alt="PGBUS_IMAGE" src="https://github.com/user-attachments/assets/620bdf23-c611-42fb-8019-6c773fec76f8" />

## Features
- Commands (`send`), events (`publish`, fan-out to every queue subscribed to a topic), delayed and scheduled messages (`defer`, `schedule`).
- Transactional handlers: effectively-once processing with respect to database state.
- Leased handlers for long work: no transaction held while the handler runs, a visibility timeout when a host dies.
- Retries with exponential back-off by rescheduling (no lock held between attempts), dead letters that keep the message key, `NoRetry`.
- Atomic duplicate prevention, priorities, correlation keys, an optional processing log.
- Sub-process handlers in a recycled process pool, for handlers whose memory must be returned to the operating system.
- Handlers registered in code; the database holds routing metadata only.
- Notifications sent after commit, debounced, or not at all (adaptive polling).

## Requirements
- Python 3.10+
- PostgreSQL 13+ (the test suite runs against 18)

## Install
```bash
python -m pip install .
```
PgBus is not on PyPI yet. The distribution and the import package are both `pgbus`.

## Database setup
```bash
python -m pgbus.schema ensure "$POSTGRES_URL"
```
or `await pgbus.schema.ensure(conn)`. This creates the `pgbus` schema: `registration`, `message`, `dead_letter`, `message_log` and `schema_version`. A database set up by PgBus 0.x needs `python -m pgbus.schema migrate "$POSTGRES_URL"` instead; see [docs/MIGRATION.md](docs/MIGRATION.md). Producers and hosts check the schema version and raise `SchemaVersionMismatch` when it is wrong.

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

The routing metadata is written to `pgbus.registration` when the host starts (`await host.sync_registrations()` does it earlier). The table never names code: nobody with write access to it can make a host run anything.

## Execution modes
- **Transactional** (default in-process): the handler runs inside the worker's transaction, in a savepoint. Use `context.connection` for writes that must commit with the message, and `context.send/publish/defer/schedule` for follow-up messages. A failed attempt's writes are rolled back, and the message is rescheduled in the same short transaction. Never `COMMIT` or `ROLLBACK` on `context.connection`.
- **Leased**: the message is claimed with a lease (`locked_until`), the handler runs with no transaction open while the lease is renewed, and a second short transaction deletes, reschedules or dead-letters it. If the host dies the lease expires and the message becomes visible again; a message whose leases keep expiring is dead-lettered after `max_attempts`. Use it for long handlers. `context.connection` is `None`.
- **Sub-process** handlers (`isolation="pool"` or `"fresh"`) always run leased, get no bus, connection or state, and must be module-level functions. Workers are started with `spawn`, so the application's main module must be import-safe (`if __name__ == "__main__":`).

What each mode guarantees is spelled out in [docs/GUARANTEES.md](docs/GUARANTEES.md).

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
| `notify_mode`, `notify_debounce_ms` | the bus's | How messages sent in a handler's transaction are announced. |
| `registration_ttl_seconds` | 60 | How long the host trusts its copy of its registrations' flags without a change notification. |
| `subprocess_pool_size` | one per queue | Worker processes for sub-process handlers. |
| `max_tasks_per_child`, `subprocess_max_rss_mb` | 100, `None` | Recycle a worker after this many messages, or when its resident memory passes the limit. |
| `subprocess_start_method` | `"spawn"` | `multiprocessing` start method of the workers. |
| `pool_acquire_timeout_seconds` | 30 | Wait for a pool connection before raising `PoolAcquireTimeout`. |

`Bus(...)` / `Bus.from_connection_string(...)` take `acquire_timeout`, `notify_mode` (`"after_commit"`, `"debounced"`, `"off"`), `notify_debounce_ms`, `registration_ttl_seconds` and (`from_connection_string` only) `watch_registrations`.

Producers cache `pgbus.registration` for `registration_ttl_seconds` (default 60), so a registration change reaches them within that time. `watch_registrations=True` makes the bus also `LISTEN` on `pgbus_registration_changed`, on one more connection, and drop its cache as soon as a change is announced. Turn it on when a producer must stop sending to an unregistered type, or honour a changed `prevent_duplication`, at once rather than within the TTL; leave it off for short-lived producers, behind PgBouncer's transaction mode, or when a lower TTL is good enough. Hosts always listen for registration changes on their own LISTEN connection.

## Running and stopping
- `await host.start(queue_list=None)` consumes the given queues (default: every queue in the registry) until `await host.stop()`; `run_until_signal()` adds SIGINT/SIGTERM handling.
- `stop(graceful_timeout=30)` stops pulling, lets running handlers finish for up to `graceful_timeout` seconds, then cancels them; their messages stay queued.
- `async with Host(...) as host:` stops on exit.

## Administration
- Dead letters keep the message key. `await bus.requeue_dead_letters(queue_name=...)` (or `keys=[...]`, `message_type=`, `limit=`, `all=True`) moves them back.
- `await bus.set_registration_active(queue, type, False)` pauses a registration (messages are accepted and wait), `True` resumes it; `await bus.unregister(queue, type)` removes it. Hosts hear about changes at once through `pgbus_registration_changed`; producers within `registration_ttl_seconds`, or at once with `watch_registrations=True`.
- Operations (pool sizing, PgBouncer, notification modes, autovacuum, log retention, monitoring queries): [docs/OPERATIONS.md](docs/OPERATIONS.md).

## Errors
Everything PgBus raises on purpose derives from `PgBusError`: `RegistrationNotFound`, `DuplicateMessage`, `HandlerTimeout`, `PoolAcquireTimeout`, `SchemaVersionMismatch`, `SubProcessHandlerError`, and `NoRetry`. Database and other errors reach you unwrapped.

## Developing
- `python -m pip install -e .[dev]`
- `python -m examples.consumer` and `python -m examples.producer` run a small demo against `POSTGRES_URL`.
- `python -m pytest` runs the integration tests. They need `POSTGRES_URL` (environment or `.env`) pointing at a disposable database: the suite creates or migrates the `pgbus` schema there, uses uniquely named queues and deletes its rows afterwards, creates a test-only table `public.pgbus_test_side_effect`, and creates and drops scratch databases (`pgbus_test_*`) for the schema tests, which are skipped if the role cannot create databases. Without `POSTGRES_URL` every test is skipped.

## Documentation
- [docs/GUARANTEES.md](docs/GUARANTEES.md): delivery, ordering and duplicate semantics.
- [docs/OPERATIONS.md](docs/OPERATIONS.md): running PgBus in production.
- [docs/MIGRATION.md](docs/MIGRATION.md): upgrading from 0.x.
- [docs/DESIGN_REVIEW.md](docs/DESIGN_REVIEW.md): the review and roadmap behind 1.0.

## License
MIT. See `LICENSE`. `pgbus/listener.py` is derived from [asyncpg-listen](https://github.com/anna-money/asyncpg-listen) (MIT, Copyright (c) 2021 Yury Pliner); see `THIRD_PARTY_NOTICES.md`.
