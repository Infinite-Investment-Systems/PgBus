# Migrating to PgBus 1.0

PgBus 1.0 changes the import path, the handler registration model and the database schema. This guide covers the database migrations (schema version 1 to version 3, and version 2, which 1.0.0a1 created, to version 3) and the code changes.

`pgbus schema migrate DSN` takes a database from whatever version it is at to the current one (3), through every intermediate version, in one transaction.

## 1. Database: schema version 1 to version 2 (and on to 3)

Schema version 1 is what the old `infsystems/pgbus/database/setup.sql` created. Version 2 is what `pgbus/schema/v2.sql` (PgBus 1.0.0a1) created; version 3 is created by `pgbus/schema/v3.sql`. A version 1 database is taken through version 2 to version 3 in the same transaction; this section describes the version 1 to 2 step, [section 2](#2-database-schema-version-2-to-version-3) the step to version 3. The database records its version in `pgbus.schema_version`; a database with the `pgbus` tables but no `schema_version` table is version 1.

PgBus 1.0 checks the version when a `Bus` is created with `Bus.from_connection_string()` (or on its first registration lookup) and when a `Host` starts. On any other version it raises `SchemaVersionMismatch` with instructions.

### What changes

| Table | Change |
|---|---|
| `message` | `key` becomes `uuid`; `scheduled_at` becomes `timestamptz`; `dequeued_at` is dropped; new columns `payload_hash` (sha256 of the payload), `deduplicate`, `enqueued_at`, `attempts`, `locked_until`, `first_failed_at`; the `(queue_name)` index is replaced by `(queue_name, priority DESC, key)`, `(queue_name, scheduled_at)` and the partial unique index used for duplicate prevention; `fillfactor = 70` and per-table autovacuum settings. |
| `dead_letter` | `key` becomes `uuid` and the primary key; `error` is renamed `last_error`; timestamps become `timestamptz`; `dequeued_at` becomes nullable; new columns `enqueued_at`, `attempts`, `first_failed_at`; index on `(queue_name, captured_at)`. |
| `message_log` | `key` becomes `uuid`; timestamps become `timestamptz` (`scheduled_at`, `dequeued_at` nullable); new `id bigint` identity primary key, `attempts`, `enqueued_at`; indexes on `(processed_at)` and `(key)` next to `(correlation_key)`. |
| `registration` | `handler_function` is renamed `handler_name` and becomes nullable; it is informational only, since handlers are registered in code (but see [Migrating from table-driven dispatch](#migrating-from-table-driven-dispatch)); new nullable retry policy columns `max_attempts`, `backoff_base_seconds`, `backoff_factor`, `max_backoff_seconds`; `keep_log` defaults to `false`; index on `topic_name`. |
| `schema_version` | New: one row per applied version. |

Every existing row is kept and converted in place:

- `message.payload_hash` is computed with `sha256(convert_to(payload, 'UTF8'))`, which equals the hash PgBus computes client-side.
- `message.enqueued_at` is decoded from the UUIDv7 key (its first 48 bits are Unix milliseconds); keys of any other version fall back to `scheduled_at`.
- `message.deduplicate` is set for queued rows whose registration has `prevent_duplication`. Version 1 checked for duplicates without a lock, so identical rows may exist; only the oldest row of each identical group takes part in duplicate prevention, the others are still delivered.
- Dead letters keep their keys. Version 1 gave each dead letter a fresh key, so dead letters created before the migration do not join with `message_log`; those created afterwards do.

### Time zones

Version 1 stored naive `timestamp` values, written by `STATEMENT_TIMESTAMP()` and so expressed in the `TimeZone` setting of the producer's or host's session. The migration reads them in the `TimeZone` of the session that runs it. Run the migration with the same `TimeZone` the applications used, which is the server default unless they changed it. To force one, set it on the connection, for example with `?options=-c%20TimeZone%3DUTC` in the connection string, or `ALTER ROLE ... SET timezone` beforehand.

### How to run it

1. Stop every host and producer. The migration takes exclusive locks on the `pgbus` tables, and 0.x code cannot work with the new schema.
2. Take a backup (`pg_dump --schema=pgbus`).
3. Run the migration, from a shell:

   ```bash
   python -m pgbus.schema migrate "postgresql://user:pass@host:5432/db"
   ```

   or from Python:

   ```python
   import asyncpg, pgbus.schema

   conn = await asyncpg.connect(dsn)
   await pgbus.schema.migrate(conn)
   ```

   The whole migration runs in one transaction: it either completes or leaves the database untouched. It takes an advisory lock, so two concurrent runs do not collide, and running it on a database that is already at the current version does nothing. On a database without a `pgbus` schema it creates the current version.
4. Deploy the 1.0 code (see below) and start the hosts. Each host writes its registrations on start, filling the new retry policy columns.

`python -m pgbus.schema version DSN` prints the current version; `python -m pgbus.schema ensure DSN` creates the schema on an empty database (and refuses to touch an older one).

The SQL is in `pgbus/schema/migrate_v1_to_v2.sql` and `migrate_v2_to_v3.sql` inside the installed package if you prefer to review it or run it with your own tooling; run both, in that order, in one transaction and in the right `TimeZone`.

Scripts, runbooks or SQL that wrote `pgbus.registration.handler_function` must write `handler_name` instead.

## 2. Database: schema version 2 to version 3

Version 3 (PgBus 1.0.0a2) is additive:

| Object | Change |
|---|---|
| `registration.handler_name` | New `varchar(255)` column, nullable and informational: hosts write the dotted name of each registered handler (`module.qualname`) and never read it for dispatch. On a database that came from version 1 it already holds the old `handler_function` values. |
| `pgbus.uuid7()` | New function: a UUIDv7 key, made on the server. |
| `pgbus.send(queue_name, message_type, payload, priority, correlation_key, delay)` | New function: the SQL producer API (see [Sending from SQL](OPERATIONS.md#sending-from-sql)). |
| `pgbus.notify(queue_name)` | New function: wake the hosts of a queue. |

No existing row or column changes, so the migration is online-safe: it holds an exclusive lock on `pgbus.registration` for a moment (to add the column) and touches no other table. Run `pgbus schema migrate DSN` while 1.0.0a1 hosts and producers keep running, then roll out 1.0.0a2. A 1.0.0a1 process started after the migration refuses the newer schema (`SchemaVersionMismatch`), and a 1.0.0a2 process refuses a version 2 database, so migrate first, then restart onto the new release.

To have `pgbus.uuid7()` use pgcrypto's random generator, install the extension before migrating; otherwise the function uses the built-in `gen_random_uuid()`.

## 3. Code

| 0.x | 1.0 |
|---|---|
| `from infsystems.pgbus.PgBus import PgBus` | `from pgbus import Bus` |
| `from infsystems.pgbus.PgBusHost import PgBusHost` | `from pgbus import Host` |
| `PgBusHostSettings`, `PgBusMessage`, `PgBusRegistration` | `HostSettings`, `Message`, `Registration` |
| `PgBusHandlerContext` | `HandlerContext`; `shared_pg_connection` is `connection`, `setting` is `settings`, `context_object_in_proc` is `state` |
| `NoRetryException` | `NoRetry` |
| `HandlerTimeoutError`, `PoolAcquireTimeoutError` | `HandlerTimeout`, `PoolAcquireTimeout` (both still `TimeoutError`s) |
| `RuntimeError` wrapping every producer failure | the original exception; `RegistrationNotFound` for an unknown queue and type; everything PgBus raises on purpose derives from `PgBusError` |
| `PgBusHost(bus, connection_string_bypassed_pgbouncer=..., setting=..., context_object_in_proc=...)` | `Host(bus, dsn, settings, state=...)` |
| `await host.register(PgBusRegistration(..., handler_function="pkg.mod.fn"))` | `host.register("queue", "type", fn, ...)` or `@registry.handler("queue", "type", ...)`; the host writes the registration when it starts (`await host.sync_registrations()` to do it earlier) |
| `host.move_from_dead_letter(queue, type)` | `await bus.requeue_dead_letters(queue_name=..., message_type=...)`, `keys=[...]`, or `all=True` |
| `SELECT error FROM pgbus.dead_letter` | `SELECT last_error FROM pgbus.dead_letter` |
| `PgBusHostSettings(retry_count=3, retry_wait_time=2)`: waits of `retry_wait_time ** n`, slept with the message locked | `HostSettings(max_attempts=4, backoff_base_seconds=2, backoff_factor=2, max_backoff_seconds=300)`, or per registration `retry_policy=RetryPolicy(...)`; the message is rescheduled between attempts, nothing is held |
| `timeout_in_minutes=1` | `poll_interval_seconds=60`, with adaptive polling (1 s after finding work, doubling up to the interval) |
| `bus.defer(message, minutes_in_future=5)` | `bus.defer(message, timedelta(minutes=5))` or `bus.defer(message, 300)`; `bus.schedule(message, at)` for an aware datetime |
| `PGBUS_RETRY_COUNT`, `PGBUS_TIMEOUT_IN_MINUTES` environment variables | `PGBUS_MAX_ATTEMPTS`, `PGBUS_POLL_INTERVAL_SECONDS`, ... |
| Configuration files that still carry `retry_count`, `retry_wait_time`, `timeout_in_minutes` | `HostSettings.from_legacy(retry_count=3, retry_wait_time=2, timeout_in_minutes=1, **other_fields)` maps them (`max_attempts = retry_count + 1`, `backoff_base_seconds = backoff_factor = retry_wait_time`, `max_backoff_seconds = retry_wait_time ** retry_count`, `poll_interval_seconds = timeout_in_minutes * 60`) with a `DeprecationWarning`; the waits stay `retry_wait_time ** attempt`. Rename the keys at your pace. |
| `run_as_subprocess=True`: a new process and a `multiprocessing.Manager` per message | a recycled worker pool (`subprocess_pool_size`, `max_tasks_per_child`, `subprocess_max_rss_mb`), or `isolation="fresh"` for a process per message; always leased mode |

Behaviour changes to be aware of:

- **Notifications are sent after commit.** 0.x called `pg_notify` inside the sending transaction. 1.0 sends it after the commit, in a separate transaction. When PgBus owns the transaction this is automatic; when you pass `conn=` inside your own transaction, call `await bus.flush_notifications(conn)` after your `COMMIT`, or hosts only find the message on their next poll.
- **Duplicate prevention is stricter and atomic.** It is enforced by a unique index, and it now applies to `defer` as well and to any message still in the queue (waiting, scheduled, retrying or being handled), where 0.x only compared deferred messages with deferred ones. A handler re-deferring its own payload (as the old `TestHandler.py` did) is dropped as a duplicate of itself; see [GUARANTEES.md](GUARANTEES.md#duplicate-prevention).
- **`keep_log` defaults to `False`** in code and in the table.
- **Sub-process handlers run in leased mode**: the message is claimed with a lease and no transaction is open while the child runs.
- `send` returns `False` for a duplicate (or raises `DuplicateMessage` with `raise_on_duplicate=True`); `publish` returns the number of queues reached.

Handlers no longer need type annotations; they are called as `handler(context, message)`. Sub-process handlers must be module-level functions (they are pickled by reference).

### Migrating from table-driven dispatch

1.0 registers handlers in code and the table holds routing metadata only. A deployment with many registrations whose rows named the code to run (`handler_function`) can move in two steps:

1. Migrate the schema (the column becomes `handler_name`, values kept) and build each host's registry from the table with the allowlist-gated loader:

   ```python
   async with bus.connection() as conn:
       registry = await Registry.from_database(
           conn, allowed_modules=["src.consumer.handler"], handler_attr="run", queues=["etl"]
       )
   ```

   `handler_attr=None` (the default) reads `handler_name` as the handler's own dotted name (`module.qualname`); `handler_attr="run"` reads it as a module (or object) whose `run` attribute is the handler. Rows with `run_as_subprocess` get `isolation="fresh"`, a new process per message as 0.x did, unless you pass `isolation="pool"`; `execution_mode` and `lease_seconds` can be passed as well. The other options (topic, duplicate prevention, log, retry columns, description) come from the row. A row that cannot be loaded (NULL, outside the allowlist, not importable, not an async function, or defined outside the allowed modules) raises `HandlerLoadError` naming the row, so a bad row stops the host at startup rather than dead-lettering its messages later.

2. Write the registry in code (`@registry.handler(...)`) and drop the loader. From then on hosts write `handler_name` themselves, for operators only.

**Trust:** with this loader, anyone who can write `pgbus.registration.handler_name` can make your hosts run any coroutine function defined in the allowed modules. Keep `allowed_modules` as narrow as your handler packages, restrict write access to `pgbus.registration`, and treat the loader as a migration step: once the registry is in code, drop it. Every `Host.start()` with such a registry logs a warning that says so.
