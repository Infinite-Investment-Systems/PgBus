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
- A handler that writes through the shared connection commits its writes together with the removal of its message.

## Requirements
- Python 3.10+
- PostgreSQL 13+. The host's listener needs a session-level connection: with PgBouncer, use session mode or bypass it.

## Install
Install a released wheel, or a clone of this repository:
```bash
python -m pip install .
```
The distribution is named `pgbus`; the import path is `infsystems.pgbus`. Version 0.1.1 holds bug fixes only and is a drop-in replacement for 0.1.0; see [CHANGELOG.md](CHANGELOG.md).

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
Apply `setup.sql` first (see above) and set `POSTGRES_URL`, for example `postgresql://user:pass@localhost:5432/db`.

### 1) Create a handler
A handler is an async function in an importable module that takes `context: PgBusHandlerContext` and `message: PgBusMessage`. The parameter names and the annotations are required: `PgBusHost.register()` rejects a handler without them.

```python
# my_handlers.py
from infsystems.pgbus.PgBusHandlerContext import PgBusHandlerContext
from infsystems.pgbus.bus_model import PgBusMessage


async def print_handler(context: PgBusHandlerContext, message: PgBusMessage) -> None:
    print(f"Got {message.payload!r} on {message.queue_name}")
```

### 2) Register the queue and run a host
```python
# run_host.py
import asyncio
import os

from infsystems.pgbus.PgBus import PgBus, PgBusRegistration
from infsystems.pgbus.PgBusHost import PgBusHost

POSTGRES_URL = os.environ["POSTGRES_URL"]


async def main():
    bus = await PgBus.from_connection_string(POSTGRES_URL)
    host = PgBusHost(bus, connection_string_bypassed_pgbouncer=POSTGRES_URL)

    await host.register(PgBusRegistration(
        queue_name="demo_queue",
        message_type="print",
        handler_function="my_handlers.print_handler",
        keep_log=True,
    ))

    # Runs until SIGINT/SIGTERM (Ctrl+C on Windows), then stops gracefully.
    await host.run_until_signal(["demo_queue"])
    await bus.pool.close()


if __name__ == "__main__":
    asyncio.run(main())
```

- `connection_string_bypassed_pgbouncer` is used for `LISTEN` and must be a session-level connection.
- Pass `setting=PgBusHostSettings(...)` to change retries, concurrency and timeouts; see [Settings](#settings).

### 3) Produce messages
From any program that uses the same database:
```python
# send.py
import asyncio
import os

from infsystems.pgbus.PgBus import PgBus


async def main():
    bus = await PgBus.from_connection_string(os.environ["POSTGRES_URL"])
    await bus.send("demo_queue", "print", payload="hello world")
    await bus.pool.close()


if __name__ == "__main__":
    asyncio.run(main())
```
`send()` returns `False` when it rejects a duplicate. A producer loads registrations once and again only for an unknown queue, so restart producers and hosts after changing a registration.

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
- `prevent_duplication=True` (the default) rejects a message when one with the same queue, message type and payload is still in `pgbus.message`, including one that is being handled right now. `defer()` only counts messages scheduled in the future. Concurrent senders of the same payload take turns: a send inside a longer transaction (`conn=` or `context.send`) makes other senders of that payload wait until it ends.
- `keep_log=True` writes to `pgbus.message_log` after processing. Nothing removes old rows; delete them on your own schedule.

## Writing in-process handlers
- Each attempt runs inside a savepoint of the worker's transaction. If the attempt raises (including a database error on `context.shared_pg_connection`), its writes are rolled back before the retry or the dead letter, so only the successful attempt's writes commit, together with the message log entry and the removal of the message. A handler that catches a database error and returns normally still counts as failed, because the transaction is left aborted.
- Send follow-up messages with `context.send(...)`, `context.publish(...)` and `context.defer(...)`. They run on the shared connection, so the new messages commit atomically with the handler's message and the handler never needs a second pool connection. `context.bus` is still available; calling it without `conn=` takes another connection from the pool. Sub-process handlers have no bus: these helpers raise `RuntimeError` there, so create a `PgBus` inside the handler instead.
- Do not `COMMIT` or `ROLLBACK` on the shared connection.
- Raise `NoRetryException` (from `infsystems.pgbus.bus_exceptions`) to dead-letter a message without further attempts. This works for sub-process handlers too. An in-process handler that raises `NotImplementedError` is treated the same way.

## Running and stopping the host
- `await host.start(queues)` runs until `await host.stop()` is called (or the task running it is cancelled), then returns.
- `stop(graceful_timeout=30)` stops launching workers, closes the listener, and waits up to `graceful_timeout` seconds for handlers that are running. Handlers still running after that are cancelled: their transaction rolls back and the message stays in the queue for the next run. A sub-process handler's child is killed.
- `async with PgBusHost(...) as host:` calls `stop()` on exit; `aclose()` is an alias for `stop()`.
- `await host.run_until_signal(queues, graceful_timeout=30)` runs the host until SIGINT or SIGTERM and then stops it gracefully. On Windows, where the event loop cannot install signal handlers, Ctrl+C reaches the program as a cancellation or `KeyboardInterrupt`; the host is stopped gracefully as well and the interruption is re-raised.

## Pool sizing
Every worker holds one connection from the bus pool for as long as it runs, so the pool's `max_size` should be larger than `len(queues) * max_workers_per_queue`, with more headroom when the same pool also serves sends outside handlers. `start()` logs a warning when it is not: with every worker busy, a handler that calls `context.bus` without `conn=` would wait for a connection that is never released. The listener uses its own connection outside the pool.

`PgBus.from_connection_string()` turns on TCP keepalive for its connections, so a worker does not hang on a server that vanished without closing the connection. If you create the pool yourself, pass `init=enable_tcp_keepalive` (from `infsystems.pgbus.tcp_keepalive`) to `asyncpg.create_pool()`.

Workers start on demand: a notification or poll starts one worker, and a worker that finds a message starts another while the queue's limit allows, so idle queues hold no connections.

By default a call waits for a free connection forever. To get a `PoolAcquireTimeoutError` instead, set `acquire_timeout` (seconds) on `PgBus(...)` or `PgBus.from_connection_string(...)`, and `pool_acquire_timeout_seconds` for the host.

## Settings
Pass a `PgBusHostSettings` to `PgBusHost(setting=...)`:

| Setting | Default | Meaning |
|---|---|---|
| `retry_count` | 3 | Retries after the first failed attempt, so a message is tried `retry_count + 1` times before it is dead-lettered. |
| `retry_wait_time` | 2 | Base of the back-off in seconds: the wait before retry *n* is `retry_wait_time ** n`, so 2, 4 and 8 seconds by default. |
| `timeout_in_minutes` | 1 | How long a queue may go without a notification before the host polls it anyway (minimum 1). This is the worst-case delay of a deferred message once it is due. |
| `max_workers_per_queue` | 1 | The most messages one host handles at once per queue. |
| `handler_timeout_seconds` | none | Opt-in. Limit for one handler attempt. A longer attempt is cancelled (a sub-process is killed), rolled back and counted as failed. |
| `pool_acquire_timeout_seconds` | none | Opt-in. How long the host waits for a pool connection before raising `PoolAcquireTimeoutError`. |
| `handler_object_cached_duration` | 0 | Unused; accepted for compatibility. |

Each setting can also come from an environment variable of the same name, without a prefix and in any case, for example `RETRY_COUNT=5`. Values passed in code win. An explicit `None` means the default, except that `retry_count=None` means no retries.

## Operational notes
- The host uses `LISTEN/NOTIFY` per queue channel and `FOR UPDATE SKIP LOCKED` to avoid duplicate processing across workers.
- On start the host begins listening before it drains the existing backlog, and after the listener reconnects it polls every queue once, so messages sent in those windows do not wait for the poll interval.
- Dead letters are stored in `pgbus.dead_letter`; `PgBusHost.move_from_dead_letter(queue_name, message_type)` requeues them (passing `None` for both moves every dead letter). It notifies the hosts, so requeued messages are handled at once. A dead letter keeps the key of its message, which is also its key in `pgbus.message_log`.
- Delivery is at least once: a message whose handler was interrupted by a crash or a lost connection is handled again. With more than one worker, messages are not handled in strict order.
- PgBus logs to `infsystems.pgbus.*` loggers. Payloads appear only at `DEBUG`.

## Known limitations
0.1.x keeps the schema and behaviour of 0.1.0, so these are deliberately unchanged:
- **Timestamps have no time zone.** `scheduled_at` and the other message timestamps use the time zone of the database session that writes or reads them. Use the same `TimeZone` setting for every producer and host, or deferred messages run early or late.
- **The attempt counter is not persisted.** It lives in the host process, so a message that crashes the whole host is tried again, from the first attempt, after every restart. Run such handlers with `run_as_subprocess=True`: a crash of the sub-process is a normal failed attempt.
- **Retry waits hold the row lock.** Between attempts the message stays locked in an open transaction, and the worker does not take other messages. Keep `retry_count` and `retry_wait_time` small.
- **`handler_function` is trusted.** Hosts import and call whatever path `pgbus.registration` holds, so anyone who can write to that table can run code in every host. Restrict write access to it; see [SECURITY.md](SECURITY.md).
- **Polling has one-minute granularity.** Nothing announces that a deferred message has become due, so it can run up to `timeout_in_minutes` late.

## Developing locally
See [CONTRIBUTING.md](CONTRIBUTING.md). In short: `python -m pip install -e ".[dev]"`, point `POSTGRES_URL` at a disposable database, and run `python -m pytest tests -q` and `ruff check .`. Without `POSTGRES_URL` only the tests that need no database run.

## License
MIT. See `LICENSE`.

## Third-party notices
`infsystems/pgbus/pgbus_listener.py` is derived from [asyncpg-listen](https://github.com/anna-money/asyncpg-listen) (MIT, Copyright (c) 2021 Yury Pliner). See `THIRD_PARTY_NOTICES.md`.
