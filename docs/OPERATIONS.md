# Operations guide

## Connections and pool sizing

A process that runs a `Host` uses:

- the `Bus` pool (`Bus.from_connection_string(..., max_pool_size=...)`). Every worker holds one pool connection for as long as it runs, so the pool needs more connections than `len(queues) * max_workers_per_queue`; `Host.start()` refuses to start otherwise. Add headroom for anything else that uses the same pool, such as sends outside handlers.
- one LISTEN connection, outside the pool, opened from the host's `dsn`;
- with `Bus.from_connection_string(..., watch_registrations=True)` (off by default), one more LISTEN connection, outside the pool, for the bus's registration watch, opened on the first registration lookup.

A producer-only process uses its pool, plus the registration watch connection when enabled.

Workers are started on demand: one per wake-up, and a worker that finds a message starts a sibling while the queue's limit allows, so an idle queue holds no connection. Handlers should send through `context.send/publish/defer/schedule`, which use the worker's own connection: a handler that calls `bus.send` without `conn=` needs a second pool connection and can deadlock a fully used pool. Every acquire is bounded (`Bus(acquire_timeout=...)`, `HostSettings.pool_acquire_timeout_seconds`) and raises `PoolAcquireTimeout` instead of waiting forever.

## PgBouncer

| Connection | Session mode | Transaction mode | Statement mode |
|---|---|---|---|
| Bus pool (producers, host workers) | Yes | Yes | No |
| Host `dsn` (LISTEN) | Yes | No | No |
| Registration watch (LISTEN) | Yes | No | No |

- The bus pool disables asyncpg's prepared statement cache (`statement_cache_size=0`), so it works through PgBouncer in transaction mode. Every PgBus transaction is self-contained; `synchronous_commit` is only changed with `SET LOCAL` semantics.
- `LISTEN` needs a session: point the host's `dsn` at Postgres directly (or at a session-mode pool).
- The registration watch is off by default (producers see registration changes within `registration_ttl_seconds`). If you turn it on, the connection string passed to `Bus.from_connection_string` must allow LISTEN; behind a transaction-mode pooler build the bus as `Bus(pool, dsn=direct_dsn)` instead.
- A LISTEN connection must never sit idle in a transaction, or the server's notification queue cannot advance past it. PgBus's listener connections run no transactions. Watch `SELECT pg_notification_queue_usage();`: it should stay near 0.

## Notification modes

Each committed send produces at most one `NOTIFY` per queue, with an empty payload, sent after the commit in a tiny separate transaction with `synchronous_commit` off. That keeps Postgres's database-wide NOTIFY commit lock (taken by every transaction that notified) short, but every notifying commit still serialises on it.

| `notify_mode` | When to use it |
|---|---|
| `"after_commit"` (default) | Most installations. Latency of a few milliseconds. |
| `"debounced"` | Producers that send hundreds or thousands of messages per second to the same queues. At most one notification per queue every `notify_debounce_ms` (default 50) per process, plus a trailing one at the end of a burst. Adds up to `notify_debounce_ms` of latency. |
| `"off"` | The hottest queues, or storage with slow fsync, where NOTIFY becomes the bottleneck. Hosts rely on their adaptive poll: about 1 s while a queue has work, up to `poll_interval_seconds` when it has been idle. |

Set it on `Bus(notify_mode=...)` for producers and on `HostSettings.notify_mode` for messages that handlers send in their transaction. Registration change notifications are always sent.

If you send with `conn=` inside your own transaction, call `await bus.flush_notifications(conn)` after `COMMIT`. Forgetting it only costs latency (up to the poll interval), never delivery.

## Polling

Each queue is polled adaptively: one second after a poll found work, then 2, 4, 8 ... seconds up to `HostSettings.poll_interval_seconds` (default 60). A poll is a single indexed query. The poll interval is the worst-case latency for deferred and scheduled messages on an idle queue, for requeued dead letters when notifications are off, and for anything whose notification was lost. Rescheduled retries do not wait for a poll: the host that rescheduled them wakes the queue when they are due.

## Autovacuum and bloat

`pgbus.message` is a churn table: every message is an insert and a delete, plus in leased mode heap-only updates of `attempts` and `locked_until`. Schema version 2 ships the settings this needs:

```sql
ALTER TABLE pgbus.message SET (fillfactor = 70,
    autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 500,
    autovacuum_analyze_scale_factor = 0, autovacuum_analyze_threshold = 500,
    autovacuum_vacuum_cost_delay = 2);
```

so vacuum runs every 500 dead rows instead of at a percentage of a table that is meant to stay small. What matters even more is that no transaction stays open for long, because vacuum cannot remove rows deleted after the oldest open transaction began:

- Keep transactional handlers short and set `handler_timeout_seconds`; move long handlers to leased mode.
- Watch long transactions: `SELECT pid, application_name, now() - xact_start AS age, state FROM pg_stat_activity WHERE xact_start < now() - interval '1 minute' ORDER BY xact_start;`
- Watch dead rows: `SELECT relname, n_live_tup, n_dead_tup, last_autovacuum FROM pg_stat_user_tables WHERE schemaname = 'pgbus';`

For an installation with one dominant queue, list-partitioning `pgbus.message` by `queue_name` lets that queue be vacuumed (or, in an emergency, truncated) on its own; this is not built in. `pg_repack` or `REINDEX CONCURRENTLY` can recover space after an incident; `pgstattuple` measures bloat.

## message_log retention

`pgbus.message_log` (written for registrations with `keep_log=True`) and `pgbus.dead_letter` are append-only and grow without bound. PgBus does not delete from them. Run a periodic job, for example daily:

```sql
-- In batches, so each transaction stays short.
DELETE FROM pgbus.message_log
WHERE id IN (SELECT id FROM pgbus.message_log
             WHERE processed_at < now() - interval '30 days'
             LIMIT 10000);
```

repeated until it deletes nothing (`processed_at` is indexed). For high volumes, partition `message_log` by range of `processed_at` and drop old partitions instead. Review and prune `pgbus.dead_letter` (indexed on `queue_name, captured_at`) on your own schedule; requeue what you want to retry first with `bus.requeue_dead_letters(...)`.

## Monitoring queries

Queue depth, by state:

```sql
SELECT queue_name,
       count(*) FILTER (WHERE scheduled_at <= now() AND (locked_until IS NULL OR locked_until <= now())) AS ready,
       count(*) FILTER (WHERE locked_until > now())                                                      AS leased,
       count(*) FILTER (WHERE scheduled_at > now() AND attempts = 0)                                     AS deferred,
       count(*) FILTER (WHERE scheduled_at > now() AND attempts > 0)                                     AS retrying,
       min(enqueued_at) FILTER (WHERE scheduled_at <= now())                                             AS oldest_ready
FROM pgbus.message
GROUP BY queue_name
ORDER BY queue_name;
```

Messages that are failing:

```sql
SELECT queue_name, message_type, key, attempts, first_failed_at, scheduled_at AS next_attempt
FROM pgbus.message
WHERE attempts > 0
ORDER BY first_failed_at;
```

Dead letters in the last day, and their latest error:

```sql
SELECT queue_name, message_type, count(*), max(captured_at),
       (array_agg(left(last_error, 200) ORDER BY captured_at DESC))[1] AS latest_error
FROM pgbus.dead_letter
WHERE captured_at > now() - interval '1 day'
GROUP BY queue_name, message_type;
```

Hosts and their connections:

```sql
SELECT application_name, state, count(*)
FROM pg_stat_activity
WHERE application_name LIKE 'pgbus-%' OR application_name = 'PgBus-Pool'
GROUP BY 1, 2;
```

Paused registrations: `SELECT queue_name, message_type FROM pgbus.registration WHERE NOT is_active;`

## Schema

`python -m pgbus.schema version DSN` prints the schema version, `ensure` creates it on an empty database, `migrate` converts an older one (see [MIGRATION.md](MIGRATION.md)). Producers and hosts refuse to run against a schema version they do not support (`SchemaVersionMismatch`).

## Sub-process handlers

Size the process pool with `HostSettings.subprocess_pool_size` (default: one worker per consumed queue), recycle workers with `max_tasks_per_child` (default 100) and, where memory growth is the problem, `subprocess_max_rss_mb`. Workers use the `spawn` start method by default (`subprocess_start_method`), which costs a new interpreter per worker start but behaves the same on every platform; the application's main module must be import-safe. Set `handler_timeout_seconds`: a worker that exceeds it is killed and replaced.

## Stopping hosts

`await host.run_until_signal()` handles SIGINT and SIGTERM (Ctrl+C on Windows) and stops gracefully: no new work, in-flight handlers get `graceful_timeout` seconds (default 30), then are cancelled and their messages stay queued. Give your process manager's stop timeout a margin over `graceful_timeout`.
