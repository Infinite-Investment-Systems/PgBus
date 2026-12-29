# Changelog

All notable changes to PgBus are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html) with [PEP 440](https://peps.python.org/pep-0440/) version strings.

## [Unreleased]

## [0.1.1] - Unreleased

Bug fixes. **There are no breaking changes**: the public API, import paths, settings, database schema and handler dispatch of 0.1.0 are unchanged, and `setup.sql` does not need to be applied again. New parameters, settings and methods are optional.

### Fixed

Message handling:

- A handler that fails with a database error on the shared connection no longer aborts the worker's transaction, which used to send the message back to the queue forever. Each attempt runs in a savepoint: a failed attempt rolls back its own writes only, so they no longer commit with a later successful attempt either.
- A sub-process handler that dies without raising (killed, crashed, non-zero exit) is a failed attempt. Its message used to be logged as processed and deleted.
- `NoRetryException` raised in a sub-process handler is no longer retried. There were two unrelated classes of that name; now there is one, importable from every former location and from `infsystems.pgbus.bus_exceptions`.
- A message sent while a worker was about to exit, or while the host was starting or reconnecting, no longer waits for the next poll.
- Concurrent sends or deferrals of one payload to a queue with `prevent_duplication` insert exactly one message. The duplicate check and the insert were not atomic.
- A message whose registration is deleted while it is being handled is dead-lettered. It used to stay in `pgbus.message` for good.
- Dead letters keep the key of the original message instead of getting a new one.
- `move_from_dead_letter()` notifies the hosts, so requeued messages are handled at once; it accepts dead letters whose `scheduled_at` is NULL; and it no longer deletes a dead letter that was captured while the move was running.

Host and connections:

- `stop()` stops the host: the listener closes, `start()` returns, and no worker starts afterwards. Running handlers get `graceful_timeout` seconds (default 30) to finish before they are cancelled; 0.1.0 cancelled them at once, which `stop(graceful_timeout=0)` still does.
- The listener reconnects for as long as it takes. It gave up after ten attempts and took the host down.
- The listener notices a silently dropped connection, by sending a query periodically. It keeps backing off when it can connect but not listen.
- Pool connections made by `PgBus.from_connection_string()` use TCP keepalive, so a worker no longer hangs on a server that vanished. Pass `init=enable_tcp_keepalive` from `infsystems.pgbus.tcp_keepalive` for a pool of your own.
- An error while returning a connection to the pool no longer hides the error that came before it.
- `send()`, `publish()` and `defer()` return their connection to the pool instead of closing it.
- A worker uses a single pool connection, including for registration lookups, and workers start on demand, one per wake-up, up to `max_workers_per_queue`.
- A queue name that contains a quote no longer breaks the listener.
- An exception that ends a worker is logged with the name of its queue.
- Notifications no longer pile up in memory while all workers are busy.

Packaging and logging:

- `pip install` brings the dependencies the code imports (`uuid6`, and `async-timeout` on Python 3.10) and no longer pins the obsolete `asyncio` package. `psutil` is not needed.
- `setup.sql` is installed with the package.
- The license notice of asyncpg-listen, from which the listener is derived, is included.
- Message payloads are no longer logged at INFO or WARNING, only at DEBUG. Per-message lines moved from INFO to DEBUG, and the per-message garbage collection and memory report are gone.
- PgBus logs to `infsystems.pgbus.*` loggers. It used to log to the root logger when that had handlers, and to `infinite.PgBus` otherwise. Logging configuration that names `infinite.PgBus`, or that attaches handlers to `infinite` but not to the root logger, needs `infsystems.pgbus` added to keep these lines.
- A sub-process handler's log records are forwarded at the level of the parent's root logger instead of always at INFO.

### Added

- Settings and the flags of `PgBusRegistration` accept `None`, for configuration with explicit nulls: the default, or no retries for `retry_count`.
- `context.send()`, `context.publish()` and `context.defer()` run on the handler's shared connection.
- `PgBusHost.run_until_signal()`, `aclose()` and `async with PgBusHost(...)`.
- Opt-in settings: `handler_timeout_seconds` limits one handler attempt, and `pool_acquire_timeout_seconds` (`acquire_timeout` on `PgBus`) limits the wait for a pool connection. Both are off by default.
- `start()` logs a warning when the pool is too small for the configured workers.
- `infsystems.pgbus` exports the models, settings and exceptions, and `__version__`.
- `database/indexes.sql`: optional indexes, never applied automatically.
- A test suite, continuous integration and release automation.

## [0.1.0]

First public extract.

[Unreleased]: https://github.com/Infinite-Investment-Systems/PgBus/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/Infinite-Investment-Systems/PgBus/compare/adba3ab...v0.1.1
[0.1.0]: https://github.com/Infinite-Investment-Systems/PgBus/commit/adba3ab
