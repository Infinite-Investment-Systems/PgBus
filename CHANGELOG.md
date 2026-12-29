# Changelog

All notable changes to PgBus are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html) with [PEP 440](https://peps.python.org/pep-0440/) version strings.

## [Unreleased]

## [1.0.0a2] - Unreleased

The second alpha of 1.0, shaped by a review of a large existing deployment (pg_cron producers, about 110 registrations, nearly all handlers in sub-process mode): what such a deployment needs to adopt 1.0 without a fork. Upgrading from 1.0.0a1 needs `pgbus schema migrate` (additive, safe while hosts run; see [docs/MIGRATION.md](docs/MIGRATION.md#2-database-schema-version-2-to-version-3)).

### Breaking changes

- **Schema version 3.** 1.0.0a2 refuses a version 2 database and 1.0.0a1 refuses version 3: run `pgbus schema migrate` (it takes version 1 or 2 to 3, in one transaction), then deploy. The migration from version 1 now renames `registration.handler_function` to `handler_name` instead of dropping it, so its values survive.
- **A lost lease aborts the attempt.** In leased mode, when the host cannot renew a claim before its lease runs out, it cancels the handler (or kills its sub-process) instead of letting it run on beside the next claim. The new handler outcome is `lease_lost`; custom `Metrics` implementations that switch on outcomes should handle it.
- **Sub-process workers keep one event loop for their lifetime** instead of `asyncio.run()` per message, so objects bound to the loop (made by the new initializer) work in every handler of that worker. Tasks a handler leaves running continue into the worker's next message; they are cancelled when the worker exits.
- `pgbus registrations` prints a `HANDLER` column.

### Added

- **SQL producer API** (schema version 3): `pgbus.send(queue_name, message_type, payload, priority, correlation_key, delay)` with the payload hash, duplicate prevention from the registration and a NOTIFY for messages due now (returns the key, or `NULL` when deduplicated), `pgbus.notify(queue_name)` and `pgbus.uuid7()`, for pg_cron jobs, triggers and other languages. See "Sending from SQL" in [docs/OPERATIONS.md](docs/OPERATIONS.md#sending-from-sql).
- **`registration.handler_name`**: the handler's dotted name, written by `Host.sync_registrations()` and shown by `pgbus registrations`; informational, never used for dispatch.
- **`Registry.from_database(conn, allowed_modules=..., handler_attr=..., queues=...)`**: an opt-in, allowlist-gated loader that builds a registry from `handler_name`, for deployments migrating from table-driven dispatch (`HandlerLoadError` names a row it cannot load; `Host.start()` warns when it is used). Read the trust statement in the README before using it.
- **Process-pool lifecycle hooks**: `ProcessPool(initializer=, finalizer=)`, `HostSettings.subprocess_initializer` / `subprocess_finalizer` (dotted paths) and `Host(subprocess_initializer=, subprocess_finalizer=)`. The initializer's return value is `context.state` in every sub-process handler of that worker; the finalizer runs before the worker exits normally.
- **`pgbus.inspect`**: admin queries as async functions returning dataclasses: `registrations` (with queued, processed and dead-letter counts and oldest age), `queue_stats`, `dead_letters_by_type`, `messages`, `processed`, `elapsed_time_series`, `delete_messages`. The `pgbus` command uses them.
- **`pgbus.service`** (`pip install pgbus[service]`: starlette, uvicorn, pyyaml): `ServiceSettings` (YAML plus `PGBUS_` environment) and `ConsumerService`, a consumer process with `/health/live`, `/health/ready`, `/status`, `/metrics`, `POST /shutdown` and pause/resume endpoints on the host's event loop, and a graceful SIGTERM drain. [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) has Kubernetes, docker-compose and systemd examples; `examples/service.py` runs one.
- **`HostSettings.from_legacy(retry_count=, retry_wait_time=, timeout_in_minutes=, **fields)`** maps 0.x settings to the 1.0 fields with a `DeprecationWarning`.
- `Host.is_listening`, `listener_alive`, `stopping`, `in_flight` and `queues`; the process-pool recycle reason `initializer_failed`.

## [1.0.0a1] - Unreleased

The first public release, and the first alpha of 1.0. It is a rewrite of the consumer loop and the API against the internal 0.1.0 release, and almost every public name changed. [docs/MIGRATION.md](docs/MIGRATION.md) maps the old API to the new one and explains the database migration; [docs/DESIGN_REVIEW.md](docs/DESIGN_REVIEW.md) records why each change was made.

### Breaking changes

- **Package renamed** from `infsystems.pgbus` to `pgbus`, with snake_case modules and a public API in `pgbus/__init__.py`: `Bus`, `Host`, `HostSettings`, `Message`, `Registration`, `HandlerContext`, `Registry`, `RetryPolicy` and the exceptions. `PgBus`, `PgBusHost`, `PgBusHostSettings`, `PgBusMessage`, `PgBusRegistration` and `PgBusHandlerContext` are gone, without a compatibility shim.
- **Handlers are registered in code** (`host.register(...)` or `@registry.handler(...)`), not by a dotted path stored in the database. `pgbus.registration` keeps routing metadata and retry settings only; the host writes it when it starts. A message whose type has no handler in the host is dead-lettered with `NoRetry`.
- **Schema version 2**: `uuid` keys, `timestamptz` columns, new columns for attempts, leases, payload hashes and enqueue times, new indexes and autovacuum settings, and a `pgbus.schema_version` table. Existing databases are converted in place with `pgbus schema migrate` (`pgbus/schema/migrate_v1_to_v2.sql`); `Bus` and `Host` refuse to run against any other version (`SchemaVersionMismatch`). `dead_letter.error` is now `last_error`, and dead letters keep the message key.
- **Execution modes**: in-process handlers run in **transactional** mode by default, inside the transaction that dequeues the message and in a savepoint per attempt, so the handler's writes commit with the dequeue or not at all. **Leased** mode holds no transaction while the handler runs and uses a lease as a visibility timeout. Retries reschedule the message with exponential back-off (`max_attempts`, `backoff_base_seconds`, `backoff_factor`, `max_backoff_seconds`, per registration through `RetryPolicy`) instead of sleeping with the message locked; `retry_count` and `retry_wait_time` are gone.
- **NOTIFY after commit**: notifications are sent after the sending transaction commits, in a separate notify-only statement with an empty payload. When you pass `conn=` inside your own transaction, call `await bus.flush_notifications(conn)` after committing. `notify_mode` (`after_commit`, `off`) selects the behaviour; hosts also poll adaptively (`poll_interval_seconds` replaces `timeout_in_minutes`).
- **Sub-process handlers run in a recycled process pool** (`subprocess_pool_size`, `max_tasks_per_child`, `subprocess_max_rss_mb`) with an `isolation` setting (`inproc`, `pool`, `fresh`), always in leased mode, instead of a new process and a `multiprocessing.Manager` per message.
- **Exceptions**: everything PgBus raises on purpose derives from `PgBusError` (`RegistrationNotFound`, `DuplicateMessage`, `HandlerTimeout`, `PoolAcquireTimeout`, `SchemaVersionMismatch`, `SubProcessHandlerError`, `NoRetry`); producer errors are no longer wrapped in `RuntimeError`. `NoRetryException` is now `NoRetry`.
- **Producer API**: `defer(message, timedelta | seconds)` and `schedule(message, datetime)` replace `defer(message, minutes_in_future=...)`; duplicate prevention is atomic, applies to every queued message, and makes `send` return `False` (or raise `DuplicateMessage` with `raise_on_duplicate=True`); `publish` returns the number of queues reached.
- **Settings**: environment variables are prefixed `PGBUS_`; `keep_log` defaults to `False`.
- **Python 3.10** is the minimum version.

### Added

- **Metrics hooks** (`pgbus.metrics`): `Metrics` with no-op hooks for pulls, handler attempts and their outcome, dead letters, sends, publishes, notifications, leases, workers, process-pool recycling, queue depth and oldest-message age; `NullMetrics`, `InMemoryMetrics`, and adapters for Prometheus (`pgbus[prometheus]`) and OpenTelemetry (`pgbus[opentelemetry]`). The outcome `stale` reports a leased attempt whose result was discarded because its lease had expired, and every `handler_started` is matched by a `handler_finished`, even when recording a failure raises.
- **Structured logging** (`pgbus.logging`): the handled message's key, queue, type, correlation key and attempt on every log record, also from sub-process workers.
- **The `pgbus` command** (also `python -m pgbus`): `schema ensure|migrate|version`, `queues`, `dead-letters`, `requeue`, `registrations`, `pause`, `resume`, `purge-log`.
- Graceful shutdown: `stop(graceful_timeout)`, `run_until_signal()`, and `Host` as an async context manager.
- Per-attempt handler timeouts (`handler_timeout_seconds`), pool-size validation and a pool acquire timeout.
- `requeue_dead_letters`, `set_registration_active`, `unregister`, `queue_depth`, `dead_letter_count`, and a registration cache with a TTL and change notifications.
- `py.typed`: the package is checked with `mypy --strict`.
- Documentation: [GUARANTEES](docs/GUARANTEES.md), [OPERATIONS](docs/OPERATIONS.md), [MIGRATION](docs/MIGRATION.md), [RELEASING](docs/RELEASING.md), contributing guide, security policy and code of conduct.

### Fixed

- A handler's failed attempt no longer commits its partial writes, and a database error inside a handler no longer leaves the worker's transaction unusable.
- Lost wake-ups between a worker finding the queue empty and a new notification.
- A sub-process that crashes or exits with a non-zero code is treated as a failed attempt.
- A crash-looping message is dead-lettered after `max_attempts` expired leases instead of being retried forever.
- The listener reconnects indefinitely with capped back-off and keeps the connection alive.
- Pooled connections are released instead of closed; workers no longer deadlock a fully used pool.

## 0.1.0

Internal release as `infsystems.pgbus`; not published to PyPI.

[Unreleased]: https://github.com/Infinite-Investment-Systems/PgBus/compare/v1.0.0a2...HEAD
[1.0.0a2]: https://github.com/Infinite-Investment-Systems/PgBus/compare/v1.0.0a1...v1.0.0a2
[1.0.0a1]: https://github.com/Infinite-Investment-Systems/PgBus/releases/tag/v1.0.0a1
