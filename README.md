# PgBus

Python based lightweight Service Bus built on PostgreSQL LISTEN-NOTIFY. 

Producers enqueue messages; a host process listens on channels and dispatches handlers either in-process or in a subprocess.

<img width="512" height="512" alt="PGBUS_IMAGE" src="https://github.com/user-attachments/assets/620bdf23-c611-42fb-8019-6c773fec76f8" />

## Features
- PostgreSQL-backed queues using `LISTEN/NOTIFY` for near real-time delivery.
- Commands (`send`), events (`publish` fan-out to multiple queues), and `defer` for scheduled work.
- Duplicate prevention per queue, priorities, correlation keys, dead-letter queue, and optional message logging.
- Pluggable handlers: run in-process or in a separate Python process for isolation.
- Configurable worker concurrency per queue.

## Requirements
- Python 3.10+
- PostgreSQL with `LISTEN/NOTIFY` enabled; a connection that supports session pooling (PgBouncer must be in session mode or bypassed for listeners).

## Install
PgBus is not on PyPI yet; install it from a clone of this repository:
```bash
python -m pip install .
```
The distribution and the import path are both `pgbus`.

## Database setup
Create the schema once:
```bash
python -m pgbus.schema ensure "$POSTGRES_URL"
```
or call `await pgbus.schema.ensure(conn)`. This creates the `pgbus` schema and its tables (`registration`, `message`, `dead_letter`, `message_log`, `schema_version`). A database set up by PgBus 0.x needs `python -m pgbus.schema migrate "$POSTGRES_URL"` instead; see [docs/MIGRATION.md](docs/MIGRATION.md).

## Core concepts
- **Registration**: handlers are registered in code on the host (`host.register(...)` or `@registry.handler(...)`); `pgbus.registration` stores only the routing metadata (queue, message type, topic, flags, retry policy), which the host writes when it starts and producers validate against.
- **Send**: Enqueue a command to a queue (`send`), optionally with priority and correlation key.
- **Publish**: Fan-out to all queues registered to a topic (`publish`).
- **Defer**: Schedule a message for later (`defer`); the host polls due messages.
- **Host**: `Host` listens to channels and runs handlers with bounded concurrency.

## Quick start

### 1) Create a handler
Create an async function that takes a `HandlerContext` and a `Message`. See `examples/handlers.py` for more patterns.

```python
# my_handlers.py
import logging
from pgbus import HandlerContext, Message

logger = logging.getLogger(__name__)

async def print_handler(context: HandlerContext, message: Message) -> None:
	logger.info("Got %s on %s", message.payload, message.queue_name)
```

### 2) Register the handler and run a host
```python
import asyncio
from pgbus import Bus, Host
from my_handlers import print_handler

POSTGRES_URL = "postgres://user:pass@host:5432/db"

async def main():
	async with await Bus.from_connection_string(POSTGRES_URL) as bus:
		host = Host(bus, POSTGRES_URL)
		host.register("demo_queue", "print", print_handler, keep_log=True)
		# Writes the registration, then runs until SIGINT/SIGTERM (Ctrl+C on Windows) and stops gracefully.
		await host.run_until_signal()

if __name__ == "__main__":
	asyncio.run(main())
```

Notes:
- The host's `dsn` must reach Postgres directly or through a session-mode pooler: LISTEN does not work through PgBouncer's transaction mode.
- Concurrency per queue is controlled by `HostSettings.max_workers_per_queue` (default 1). The bus pool must be larger than the total number of workers; see [Pool sizing](#pool-sizing).

### 3) Produce messages
From any producer with the same DB:
```python
import asyncio
from pgbus import Bus

POSTGRES_URL = "postgres://user:pass@host:5432/db"

async def main():
	bus = await Bus.from_connection_string(POSTGRES_URL)
	await bus.send("demo_queue", "print", payload="hello world", priority=0)

asyncio.run(main())
```

### 4) Publish to a topic (fan-out)
If multiple queues are registered with the same `topic_name`, you can broadcast:
```python
await bus.publish("orders", payload="created", priority=0)
```

### 5) Defer a message
```python
from datetime import datetime, timedelta, timezone
from pgbus import Message

msg = Message(queue_name="demo_queue", message_type="print", payload="later")
await bus.defer(msg, timedelta(minutes=5))      # or seconds: bus.defer(msg, 300)
await bus.schedule(msg, datetime(2030, 1, 1, tzinfo=timezone.utc))
```

## Handler options
- `run_as_subprocess=True` (or `isolation="pool"`) runs the handler in a persistent pool of worker processes, `HostSettings.subprocess_pool_size` large (default: one per queue), each replaced after `max_tasks_per_child` messages (default 100) or when its resident memory passes `subprocess_max_rss_mb`; `isolation="fresh"` starts a new process for every message. This is for handlers whose memory must be given back to the operating system (large dataframes). A worker that exceeds `handler_timeout_seconds` is killed and replaced, and one that dies without reporting counts as a failed attempt. Sub-process handlers always run in leased mode and get no bus, connection or state. Workers are started with the "spawn" method by default, so the handler must be a module-level function and the application's main module must be import-safe, with its entry point guarded by `if __name__ == "__main__":`. Otherwise the handler runs in-process and can share the DB connection, and its transaction, via `context.connection`.
- `prevent_duplication=True` rejects enqueues with identical payload/queue/message_type already pending.
- `keep_log=True` writes to `pgbus.message_log` after processing.
- `execution_mode="transactional"` (the default in-process) runs the handler inside the transaction that dequeues the message; `execution_mode="leased"` (always used for sub-process handlers) claims the message with a lease (`locked_until`, renewed while the handler runs), runs the handler with no transaction open and settles the message in a second short transaction. A leased message whose host dies becomes visible again when its lease expires.

## Writing in-process handlers
- Each attempt runs inside a savepoint of the worker's transaction. If the attempt raises (including a database error on `context.connection`), its writes are rolled back before the retry or the dead letter, so only the successful attempt's writes commit, together with the message log entry and the removal of the message. A handler that catches a database error and returns normally still counts as failed, because the transaction is left aborted.
- Send follow-up messages with `context.send(...)`, `context.publish(...)` and `context.defer(...)`. They run on the shared connection, so the new messages commit atomically with the handler's message and the handler never needs a second pool connection. `context.bus` is still available; calling it without `conn=` takes another connection from the pool.
- Do not `COMMIT` or `ROLLBACK` on the shared connection.
- Raise `NoRetry` (from `pgbus`) to dead-letter a message without further attempts. This works for sub-process handlers too.

## Running and stopping the host
- `await host.start(queues)` runs until `await host.stop()` is called (or the task running it is cancelled), then returns.
- `stop(graceful_timeout=30)` stops launching workers, closes the listener, and waits up to `graceful_timeout` seconds for handlers that are running. Handlers still running after that are cancelled: their transaction rolls back and the message stays in the queue for the next run. A sub-process handler's child is killed.
- `async with Host(...) as host:` calls `stop()` on exit; `aclose()` is an alias for `stop()`.
- `await host.run_until_signal(queues, graceful_timeout=30)` runs the host until SIGINT or SIGTERM and then stops it gracefully. On Windows, where the event loop cannot install signal handlers, Ctrl+C reaches the program as a cancellation or `KeyboardInterrupt`; the host is stopped gracefully as well and the interruption is re-raised.

## Pool sizing
Every worker holds one connection from the bus pool for as long as it runs. `start()` therefore raises `ValueError` unless the pool's `max_size` is larger than `len(queues) * max_workers_per_queue`; leave more headroom when the same pool also serves sends outside handlers. The listener uses its own connection outside the pool.

Workers are started on demand: a notification or poll starts one worker, and a worker that finds a message starts a sibling while the queue's limit allows, so idle queues hold no connections.

Every pool acquire is bounded: `Bus(..., acquire_timeout=30)` / `Bus.from_connection_string(..., acquire_timeout=30)` for the bus and `HostSettings.pool_acquire_timeout_seconds` for the host. When no connection becomes free in time, `PoolAcquireTimeout` is raised instead of waiting forever.

## Registration changes
Producers cache `pgbus.registration` for `registration_ttl_seconds` (default 60) and, when created with `Bus.from_connection_string()`, also LISTEN on `pgbus_registration_changed` on a dedicated connection, so a change is seen at once. `host.sync_registrations()` (run by `start()`), `bus.set_registration_active(queue, type, active)` and `bus.unregister(queue, type)` announce their changes on that channel after they commit. Hosts reload `is_active`, `keep_log` and the retry columns when notified (and at least every `HostSettings.registration_ttl_seconds`). A paused registration (`is_active = false`) still accepts messages; hosts leave them queued until it is resumed. No queue may be named `pgbus_registration_changed`.

## Notifications
Hosts are woken by one `NOTIFY` per queue with an empty payload, sent after the inserting transaction commits, in a separate tiny transaction with `synchronous_commit` off. When you pass your own connection inside your own transaction (`conn=`), PgBus cannot see your `COMMIT`; call `await bus.flush_notifications(conn)` after it. Forgetting it only costs latency, because hosts poll.

`Bus(..., notify_mode=...)` chooses how: `"after_commit"` (default), `"debounced"` (at most one notification per queue every `notify_debounce_ms`, default 50, plus a trailing one), or `"off"` (no notifications; hosts find messages by polling, within `poll_interval_seconds`). `HostSettings.notify_mode` and `notify_debounce_ms` do the same for messages handlers send in their transaction.

## Settings
`HostSettings` (can be passed to `Host`):
- `max_attempts` (default 4), `backoff_base_seconds` (default 2), `backoff_factor` (default 2), `max_backoff_seconds` (default 300): the default retry policy. A message is attempted at most `max_attempts` times; after failed attempt *n* it is rescheduled `min(backoff_base_seconds * backoff_factor ** (n - 1), max_backoff_seconds)` seconds later, without holding a lock or a transaction in between. A registration can override any of them with `retry_policy=RetryPolicy(...)`.
- `lease_seconds` (default 60): how long a leased-mode claim lasts. The host renews it while the handler runs, so this is how long a message stays invisible after its host died.
- `poll_interval_seconds` (default 60, minimum 1): the longest a queue goes without being polled. Polling is adaptive: after a poll that finds nothing the next one comes 1 s later, then 2, 4, ... up to this interval, and finding work resets it to 1 s. It bounds the latency of deferred messages and of anything sent without a notification.
- `max_workers_per_queue` (default 1): the most workers a queue runs at once. Workers are added as backlog is found, up to this limit.
- `handler_timeout_seconds` (default `None`, no limit): limit for one handler attempt. An attempt that runs longer is cancelled (its writes roll back; a sub-process handler's child is killed) and counts as a failed attempt, so it is rescheduled and eventually dead-lettered with a `HandlerTimeout`.
- `pool_acquire_timeout_seconds` (default 30): how long the host waits for a pool connection before raising `PoolAcquireTimeout`.

Settings can also come from environment variables with the `PGBUS_` prefix, for example `PGBUS_MAX_ATTEMPTS=5`.

## Operational notes
- The host uses `LISTEN/NOTIFY` per queue channel and `FOR UPDATE SKIP LOCKED` to avoid duplicate processing across workers.
- On start the host begins listening before it drains the existing backlog, and after the listener reconnects it polls every queue once, so messages sent in those windows do not wait for the poll interval.
- Dead letters are stored in `pgbus.dead_letter` under their original key; `await bus.requeue_dead_letters(queue_name=...)` (or `keys=[...]`, or `all=True`) moves them back and notifies the queues.
- The schema must exist before running producers and hosts; both check its version and raise `SchemaVersionMismatch` when it is wrong.

## Developing locally
- Install the package in editable mode with dev extras: `python -m pip install -e .[dev]`.
- Run a local Postgres, set `POSTGRES_URL`, and run `python -m examples.consumer` and `python -m examples.producer`.
- Run the integration tests with `python -m pytest`. They need `POSTGRES_URL` (environment or `.env`) pointing at a disposable database: the suite creates or migrates the schema, creates and drops scratch databases for the schema tests, uses uniquely named queues and deletes its own rows afterwards. Without `POSTGRES_URL` every test is skipped. Besides the `pgbus` schema, the suite creates a test-only table `public.pgbus_test_side_effect`, which test handlers write to through the shared connection.

## License
MIT. See `LICENSE`.

## Third-party notices
`pgbus/listener.py` is derived from [asyncpg-listen](https://github.com/anna-money/asyncpg-listen) (MIT, Copyright (c) 2021 Yury Pliner). See `THIRD_PARTY_NOTICES.md`.
