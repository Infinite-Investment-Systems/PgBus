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
The distribution is named `pgbus`, but the import path is `infsystems.pgbus`.

## Database setup
Run the included SQL once on your database. From a source checkout:
```bash
psql "$POSTGRES_URL" -f infsystems/pgbus/database/setup.sql
```
The script is also installed with the package; print its location with:
```bash
python -c "import importlib.resources as r; print(r.files('infsystems.pgbus') / 'database' / 'setup.sql')"
```
This creates the `pgbus` schema and tables (`registration`, `message`, `dead_letter`, `message_log`).

### Optional indexes
`database/indexes.sql`, next to `setup.sql`, adds two indexes: `pgbus.message(queue_name, priority DESC, key)`, which lets a worker find the next message without sorting the whole queue, and `pgbus.dead_letter(queue_name, captured_at)`. Consider them when queues grow to many thousands of messages. They are optional: nothing applies them automatically and PgBus works without them. The script only adds indexes and is safe to apply on a live database, because it uses `CREATE INDEX CONCURRENTLY IF NOT EXISTS`, which does not block reads or writes:
```bash
psql "$POSTGRES_URL" -f infsystems/pgbus/database/indexes.sql
```
`CONCURRENTLY` cannot run inside a transaction, so do not pass `--single-transaction`.

## Core concepts
- **Registration**: Each queue/message_type pair is stored in `pgbus.registration` and points to a handler function path.
- **Send**: Enqueue a command to a queue (`send`), optionally with priority and correlation key.
- **Publish**: Fan-out to all queues registered to a topic (`publish`).
- **Defer**: Schedule a message for later (`defer`); the host polls due messages.
- **Host**: `PgBusHost` listens to channels and runs handlers with bounded concurrency.

## Quick start

### 1) Create a handler
Create an importable module with an async function that takes `context: PgBusHandlerContext` and `message: PgBusMessage`. The annotations are required: `PgBusHost.register()` rejects handlers whose `context` and `message` parameters are not annotated with these types. See `TestHandler.py` for more patterns.

```python
# my_handlers.py
import logging
from infsystems.pgbus.PgBusHandlerContext import PgBusHandlerContext
from infsystems.pgbus.bus_model import PgBusMessage

logger = logging.getLogger(__name__)

async def print_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
	logger.info("Got %s on %s", message.payload, message.queue_name)
```

### 2) Register the queue
```python
import asyncio
from infsystems.pgbus.PgBus import PgBus
from infsystems.pgbus.PgBusHost import PgBusHost
from infsystems.pgbus.bus_model import PgBusRegistration

POSTGRES_URL = "postgres://user:pass@host:5432/db"

async def main():
	bus = await PgBus.from_connection_string(POSTGRES_URL)
	host = PgBusHost(bus, connection_string_bypassed_pgbouncer=POSTGRES_URL)

	await host.register(PgBusRegistration(
		queue_name="demo_queue",
		message_type="print",
		topic_name=None,
		handler_function="my_handlers.print_handler",
		run_as_subprocess=False,
		keep_log=True,
	))

	# Runs until SIGINT/SIGTERM (Ctrl+C on Windows), then stops gracefully.
	await host.run_until_signal(["demo_queue"])
	await bus.pool.close()

if __name__ == "__main__":
	asyncio.run(main())
```

Notes:
- `connection_string_bypassed_pgbouncer` should point to a session-capable connection for LISTEN/NOTIFY.
- Concurrency per queue is controlled by `PgBusHostSettings.max_workers_per_queue` (default 1). The bus pool must be larger than the total number of workers; see [Pool sizing](#pool-sizing).

### 3) Produce messages
From any producer with the same DB:
```python
import asyncio
from infsystems.pgbus.PgBus import PgBus

POSTGRES_URL = "postgres://user:pass@host:5432/db"

async def main():
	bus = await PgBus.from_connection_string(POSTGRES_URL)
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
from infsystems.pgbus.bus_model import PgBusMessage

msg = PgBusMessage(queue_name="demo_queue", message_type="print", payload="later")
await bus.defer(msg, minutes_in_future=5)
```

## Handler options
- `run_as_subprocess=True` runs the handler in a new Python process (`multiprocessing.Process`, spawned rather than forked on Windows and macOS) for isolation. The handler then gets no bus and no shared connection, so its work is not part of the dequeue transaction; on spawn platforms the host script's entry point must be guarded with `if __name__ == "__main__":`. Otherwise the handler runs in-process and can share the DB connection, and its transaction, via `context.shared_pg_connection`.
- `prevent_duplication=True` rejects enqueues with identical payload/queue/message_type already pending.
- `keep_log=True` writes to `pgbus.message_log` after processing.

## Writing in-process handlers
- Each attempt runs inside a savepoint of the worker's transaction. If the attempt raises (including a database error on `context.shared_pg_connection`), its writes are rolled back before the retry or the dead letter, so only the successful attempt's writes commit, together with the message log entry and the removal of the message. A handler that catches a database error and returns normally still counts as failed, because the transaction is left aborted.
- Send follow-up messages with `context.send(...)`, `context.publish(...)` and `context.defer(...)`. They run on the shared connection, so the new messages commit atomically with the handler's message and the handler never needs a second pool connection. `context.bus` is still available; calling it without `conn=` takes another connection from the pool.
- Do not `COMMIT` or `ROLLBACK` on the shared connection.
- Raise `NoRetryException` (from `infsystems.pgbus.bus_model`) to dead-letter a message without further attempts. This works for sub-process handlers too.

## Running and stopping the host
- `await host.start(queues)` runs until `await host.stop()` is called (or the task running it is cancelled), then returns.
- `stop(graceful_timeout=30)` stops launching workers, closes the listener, and waits up to `graceful_timeout` seconds for handlers that are running. Handlers still running after that are cancelled: their transaction rolls back and the message stays in the queue for the next run. A sub-process handler's child is killed.
- `async with PgBusHost(...) as host:` calls `stop()` on exit; `aclose()` is an alias for `stop()`.
- `await host.run_until_signal(queues, graceful_timeout=30)` runs the host until SIGINT or SIGTERM and then stops it gracefully. On Windows, where the event loop cannot install signal handlers, Ctrl+C reaches the program as a cancellation or `KeyboardInterrupt`; the host is stopped gracefully as well and the interruption is re-raised.

## Pool sizing
Every worker holds one connection from the bus pool for as long as it runs. `start()` therefore raises `ValueError` unless the pool's `max_size` is larger than `len(queues) * max_workers_per_queue`; leave more headroom when the same pool also serves sends outside handlers. The listener uses its own connection outside the pool.

Workers are started on demand: a notification or poll starts one worker, and a worker that finds a message starts a sibling while the queue's limit allows, so idle queues hold no connections.

Every pool acquire is bounded: `PgBus(..., acquire_timeout=30)` / `PgBus.from_connection_string(..., acquire_timeout=30)` for the bus and `PgBusHostSettings.pool_acquire_timeout_seconds` for the host. When no connection becomes free in time, `PoolAcquireTimeoutError` is raised instead of waiting forever.

## Settings
`PgBusHostSettings` (can be passed to `PgBusHost`):
- `retry_count` (default 3): number of retries after the first failed attempt, so a message is tried `retry_count + 1` times before it moves to the dead-letter queue.
- `retry_wait_time` (default 2): base of the exponential back-off between attempts, in seconds. The wait before retry *n* is `retry_wait_time ** n`, so the default waits 2, 4 and 8 seconds. The message stays locked, inside its transaction, while the host waits.
- `timeout_in_minutes` (default 1, minimum 1): how long a queue may go without a notification before the host polls it anyway. This is also the worst-case latency for deferred messages and for messages requeued from the dead-letter queue, because neither sends a notification when it becomes due.
- `max_workers_per_queue` (default 1): the most workers a queue runs at once. Workers are added as backlog is found, up to this limit.
- `handler_timeout_seconds` (default `None`, no limit): limit for one handler attempt. An attempt that runs longer is cancelled (its writes roll back; a sub-process handler's child is killed) and counts as a failed attempt, so it is retried and eventually dead-lettered with a `HandlerTimeoutError`.
- `pool_acquire_timeout_seconds` (default 30): how long the host waits for a pool connection before raising `PoolAcquireTimeoutError`.

Settings can also come from environment variables with the `PGBUS_` prefix, for example `PGBUS_RETRY_COUNT=5`.

## Operational notes
- The host uses `LISTEN/NOTIFY` per queue channel and `FOR UPDATE SKIP LOCKED` to avoid duplicate processing across workers.
- On start the host begins listening before it drains the existing backlog, and after the listener reconnects it polls every queue once, so messages sent in those windows do not wait for the poll interval.
- Dead letters are stored in `pgbus.dead_letter`; `PgBusHost.move_from_dead_letter(queue_name, message_type)` requeues them (passing `None` for both moves every dead letter). Requeued messages are picked up on the next poll, within `timeout_in_minutes`.
- The included `setup.sql` must be applied before running producers/consumers.

## Developing locally
- Install the package in editable mode with dev extras: `python -m pip install -e .[dev]`.
- Run a local Postgres, apply `setup.sql`, set `POSTGRES_URL`, and run the host script.
- Run the integration tests with `python -m pytest`. They need `POSTGRES_URL` (environment or `.env`) pointing at a disposable database: the suite applies `setup.sql`, uses uniquely named queues and deletes its own rows afterwards. Without `POSTGRES_URL` every test is skipped. Besides the `pgbus` schema, the suite creates a test-only table `public.pgbus_test_side_effect`, which test handlers write to through the shared connection.

## License
MIT. See `LICENSE`.

## Third-party notices
`infsystems/pgbus/pgbus_listener.py` is derived from [asyncpg-listen](https://github.com/anna-money/asyncpg-listen) (MIT, Copyright (c) 2021 Yury Pliner). See `THIRD_PARTY_NOTICES.md`.
