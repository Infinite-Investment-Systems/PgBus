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

	await host.start(["demo_queue"])

asyncio.run(main())
```

Notes:
- `connection_string_bypassed_pgbouncer` should point to a session-capable connection for LISTEN/NOTIFY.
- Concurrency per queue is controlled by `PgBusHostSettings.max_workers_per_queue` (default 1).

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

## Settings
`PgBusHostSettings` (can be passed to `PgBusHost`):
- `retry_count` (default 3): number of retries after the first failed attempt, so a message is tried `retry_count + 1` times before it moves to the dead-letter queue.
- `retry_wait_time` (default 2): base of the exponential back-off between attempts, in seconds. The wait before retry *n* is `retry_wait_time ** n`, so the default waits 2, 4 and 8 seconds. The message stays locked, inside its transaction, while the host waits.
- `timeout_in_minutes` (default 1, minimum 1): how long a queue may go without a notification before the host polls it anyway. This is also the worst-case latency for deferred messages and for messages requeued from the dead-letter queue, because neither sends a notification when it becomes due.
- `max_workers_per_queue` (default 1): concurrent workers per queue.

Settings can also come from environment variables with the `PGBUS_` prefix, for example `PGBUS_RETRY_COUNT=5`.

## Operational notes
- The host uses `LISTEN/NOTIFY` per queue channel and `FOR UPDATE SKIP LOCKED` to avoid duplicate processing across workers.
- Dead letters are stored in `pgbus.dead_letter`; `PgBusHost.move_from_dead_letter(queue_name, message_type)` requeues them (passing `None` for both moves every dead letter). Requeued messages are picked up on the next poll, within `timeout_in_minutes`.
- The included `setup.sql` must be applied before running producers/consumers.

## Developing locally
- Install the package in editable mode with dev extras: `python -m pip install -e .[dev]`.
- Run a local Postgres, apply `setup.sql`, set `POSTGRES_URL`, and run the host script.
- Run the integration tests with `python -m pytest`. They need `POSTGRES_URL` (environment or `.env`) pointing at a disposable database: the suite applies `setup.sql`, uses uniquely named queues and deletes its own rows afterwards. Without `POSTGRES_URL` every test is skipped. Tests in `tests/test_known_issues.py` are strict `xfail`s for defects listed in `docs/DESIGN_REVIEW.md`; they fail once the defect is fixed, so remove the marker then.

## License
MIT. See `LICENSE`.

## Third-party notices
`infsystems/pgbus/pgbus_listener.py` is derived from [asyncpg-listen](https://github.com/anna-money/asyncpg-listen) (MIT, Copyright (c) 2021 Yury Pliner). See `THIRD_PARTY_NOTICES.md`.
