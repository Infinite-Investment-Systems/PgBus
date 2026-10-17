# Migrating to PgBus 1.0

PgBus 1.0 changes the import path, the handler registration model and the database schema. This guide covers both the database migration (schema version 1 to version 2) and the code changes.

## 1. Database: schema version 1 to version 2

Schema version 1 is what the old `infsystems/pgbus/database/setup.sql` created. Version 2 is created by `pgbus/schema/v2.sql`. The database records its version in `pgbus.schema_version`; a database with the `pgbus` tables but no `schema_version` table is version 1.

PgBus 1.0 checks the version when a `Bus` is created with `Bus.from_connection_string()` (or on its first registration lookup) and when a `Host` starts. On any other version it raises `SchemaVersionMismatch` with instructions.

### What changes

| Table | Change |
|---|---|
| `message` | `key` becomes `uuid`; `scheduled_at` becomes `timestamptz`; `dequeued_at` is dropped; new columns `payload_hash` (sha256 of the payload), `deduplicate`, `enqueued_at`, `attempts`, `locked_until`, `first_failed_at`; the `(queue_name)` index is replaced by `(queue_name, priority DESC, key)`, `(queue_name, scheduled_at)` and the partial unique index used for duplicate prevention; `fillfactor = 70` and per-table autovacuum settings. |
| `dead_letter` | `key` becomes `uuid` and the primary key; `error` is renamed `last_error`; timestamps become `timestamptz`; `dequeued_at` becomes nullable; new columns `enqueued_at`, `attempts`, `first_failed_at`; index on `(queue_name, captured_at)`. |
| `message_log` | `key` becomes `uuid`; timestamps become `timestamptz` (`scheduled_at`, `dequeued_at` nullable); new `id bigint` identity primary key, `attempts`, `enqueued_at`; indexes on `(processed_at)` and `(key)` next to `(correlation_key)`. |
| `registration` | `handler_function` is dropped (handlers are registered in code); new nullable retry policy columns `max_attempts`, `backoff_base_seconds`, `backoff_factor`, `max_backoff_seconds`; `keep_log` defaults to `false`; index on `topic_name`. |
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

   The whole migration runs in one transaction: it either completes or leaves the database untouched. It takes an advisory lock, so two concurrent runs do not collide, and running it on a database that is already at version 2 does nothing. On a database without a `pgbus` schema it creates version 2.
4. Deploy the 1.0 code (see below) and start the hosts. Each host writes its registrations on start, filling the new retry policy columns.

`python -m pgbus.schema version DSN` prints the current version; `python -m pgbus.schema ensure DSN` creates the schema on an empty database (and refuses to touch an older one).

The SQL is in `pgbus/schema/migrate_v1_to_v2.sql` inside the installed package if you prefer to review it or run it with your own tooling; wrap it in a transaction and run it in the right `TimeZone`.

## 2. Code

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
| `run_as_subprocess=True`: a new process and a `multiprocessing.Manager` per message | a recycled worker pool (`subprocess_pool_size`, `max_tasks_per_child`, `subprocess_max_rss_mb`), or `isolation="fresh"` for a process per message; always leased mode |

Behaviour changes to be aware of:

- **Notifications are sent after commit.** 0.x called `pg_notify` inside the sending transaction. 1.0 sends it after the commit, in a separate transaction. When PgBus owns the transaction this is automatic; when you pass `conn=` inside your own transaction, call `await bus.flush_notifications(conn)` after your `COMMIT`, or hosts only find the message on their next poll.
- **Duplicate prevention is stricter and atomic.** It is enforced by a unique index, and it now applies to `defer` as well and to any message still in the queue (waiting, scheduled, retrying or being handled), where 0.x only compared deferred messages with deferred ones. A handler re-deferring its own payload (as the old `TestHandler.py` did) is dropped as a duplicate of itself; see [GUARANTEES.md](GUARANTEES.md#duplicate-prevention).
- **`keep_log` defaults to `False`** in code and in the table.
- **Sub-process handlers run in leased mode**: the message is claimed with a lease and no transaction is open while the child runs.
- `send` returns `False` for a duplicate (or raises `DuplicateMessage` with `raise_on_duplicate=True`); `publish` returns the number of queues reached.

Handlers no longer need type annotations; they are called as `handler(context, message)`. Sub-process handlers must be module-level functions (they are pickled by reference).
