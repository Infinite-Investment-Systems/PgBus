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
| `"after_commit"` (default) | Most installations. Latency of a few milliseconds. A producer that sends many messages in one transaction still issues one notification per queue. |
| `"off"` | The hottest queues, or storage with slow fsync, where NOTIFY becomes the bottleneck. Hosts rely on their adaptive poll: about 1 s while a queue has work, up to `poll_interval_seconds` when it has been idle. |

Set it on `Bus(notify_mode=...)` for producers and on `HostSettings.notify_mode` for messages that handlers send in their transaction. Registration change notifications are always sent.

If you send with `conn=` inside your own transaction, call `await bus.flush_notifications(conn)` after `COMMIT`. Forgetting it only costs latency (up to the poll interval), never delivery.

## Sending from SQL

pg_cron jobs, triggers and producers written in other languages send with the SQL producer API (schema version 3):

```sql
SELECT pgbus.send('reports', 'nightly_etl', '{"day": "2026-10-19"}');   -- the new key, or NULL
SELECT pgbus.send('reports', 'reminder', 'payload', priority => 5, correlation_key => 'c-42',
                  delay => interval '10 minutes');
SELECT pgbus.notify('reports');                                          -- wake the hosts of a queue
SELECT pgbus.uuid7();                                                    -- a UUIDv7 key
```

`pgbus.send(queue_name, message_type, payload, priority = 0, correlation_key = NULL, delay = '0')` behaves like `Bus.send()`: it raises (SQLSTATE `P0002`, `no_data_found`) when the registration does not exist, stores the payload's sha256 (equal to the Python producer's hash), applies duplicate prevention when the registration has `prevent_duplication` (returning `NULL` instead of a key when it drops the message), and inserts with a server-made UUIDv7 key. A paused registration still accepts messages. Prefer it to inserting into `pgbus.message` directly: it keeps working when the table changes, and a direct insert must compute `payload_hash` and `deduplicate` exactly as it does.

Notification: a message due now is announced with `pg_notify(queue, '')`, which Postgres delivers when the caller's transaction commits (and not at all if it rolls back). Unlike the Python producer, whose NOTIFY is sent after the commit in a separate tiny transaction, a SQL sender's NOTIFY runs inside the caller's own transaction, which then takes the database-wide NOTIFY commit lock as it commits. That is harmless for pg_cron jobs and occasional triggers. For a hot SQL producer (a trigger on a busy table), run the hosts that consume its queues with `notify_mode` `"off"` and rely on adaptive polling, or send in batches and call `pgbus.notify(queue)` once per batch. A delayed message (`delay` above zero) is not announced: hosts find it with the timer they arm after an empty pull, or on their next poll, at most `poll_interval_seconds` after it is due; call `pgbus.notify(queue)` after sending it to make an idle host arm its timer at once.

Keys: `pgbus.uuid7()` puts the server's clock, in milliseconds, in the first 48 bits, so SQL-sent and Python-sent messages are ordered by time together. The random bits come from pgcrypto's `gen_random_bytes()` when the extension was installed when the schema was created or migrated, else from the built-in `gen_random_uuid()`; both give unique, valid version 7 keys. Ordering caveat: keys are ordered by millisecond only, so messages of equal priority sent in the same millisecond are pulled in random order among themselves, and keys made on the database server and on producer hosts interleave by their respective clocks.

## Polling

Each queue is polled adaptively: one second after a poll found work, then 2, 4, 8 ... seconds up to `HostSettings.poll_interval_seconds` (default 60). A poll is a single indexed query. The poll interval is the worst-case latency for requeued dead letters when notifications are off and for anything whose notification was lost. Rescheduled retries and deferred or scheduled messages do not wait for a poll: whenever a pull finds nothing due, the host arms a timer for the earliest message scheduled in the future (`defer` and `schedule` notify the queue, so an idle host does this at once), and the host that rescheduled a retry wakes the queue when it is due.

## Autovacuum and bloat

`pgbus.message` is a churn table: every message is an insert and a delete, plus in leased mode heap-only updates of `attempts` and `locked_until`. The schema ships the settings this needs:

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

repeated until it deletes nothing (`processed_at` is indexed). `pgbus purge-log --older-than 30 --batch 10000` does exactly this. For high volumes, partition `message_log` by range of `processed_at` and drop old partitions instead. Review and prune `pgbus.dead_letter` (indexed on `queue_name, captured_at`) on your own schedule; requeue what you want to retry first with `bus.requeue_dead_letters(...)`.

## Monitoring

### Metrics

Pass a metrics adapter to the bus (hosts built on it use the same one, or take `Host(metrics=...)`):

```python
from pgbus.metrics import PrometheusMetrics      # pip install pgbus[prometheus]
bus = await Bus.from_connection_string(dsn, metrics=PrometheusMetrics())
host = Host(bus, dsn, HostSettings(metrics_sample_interval_seconds=15))
```

`OpenTelemetryMetrics` (`pip install pgbus[opentelemetry]`) reports the same through the OpenTelemetry metrics API; `InMemoryMetrics` keeps everything in a dict; subclass `pgbus.Metrics` for anything else. `metrics_sample_interval_seconds` (default off) makes each host query the depth and oldest-message age of its queues periodically; one host per queue set is enough.

What to alert on (Prometheus names; OpenTelemetry uses the dotted equivalents):

| Signal | Metric | Alert when |
|---|---|---|
| Messages are not being processed | `pgbus_oldest_message_age_seconds` | above what the queue's consumers tolerate (minutes, usually) |
| Backlog grows | `pgbus_queue_depth` | rising for several samples, or above a fixed ceiling |
| Messages are failing | `rate(pgbus_dead_letters_total[15m])` | above 0 (or above a baseline) |
| Handlers keep retrying | `rate(pgbus_handlers_total{outcome=~"failed\|timed_out"}[5m])` | a large share of `rate(pgbus_handlers_total[5m])` |
| Hosts die mid-message | `rate(pgbus_leases_expired_total[15m])` | above 0 |
| Leased attempts aborted | `rate(pgbus_handlers_total{outcome="lease_lost"}[15m])` | above 0 |
| Handlers slow down | `histogram_quantile(0.99, rate(pgbus_handler_duration_seconds_bucket[5m]))` | approaching `handler_timeout_seconds` or `lease_seconds` |
| Sub-process workers crash | `rate(pgbus_process_pool_recycled_total{reason=~"crashed\|killed"}[15m])` | above 0 |
| Consumers are idle while work waits | `pgbus_workers_active == 0` and `pgbus_queue_depth > 0` | for longer than the poll interval |

Handler outcomes are `ok`, `failed` (rescheduled), `timed_out` (rescheduled after `handler_timeout_seconds`), `dead_lettered`, `cancelled` (the host stopped mid-attempt), `stale` (leased mode: the attempt finished after its lease expired and another worker had claimed the message, so its result was discarded) and `lease_lost` (leased mode: the lease could not be renewed before it ran out, so the host aborted the attempt, cancelling the handler or killing its process, and left the message to its next claim). Any `stale` or `lease_lost` is worth investigating: they follow database outages, broken worker connections or a host whose event loop is blocked for longer than a third of `lease_seconds`. `pgbus_notifications_sent_total` against `pgbus_messages_sent_total` shows how many sends share a notification.

### Logs

Records the host emits while handling a message carry `message_key`, `queue_name`, `message_type`, `correlation_key` and `attempt` as attributes (see the README's Logging section). At INFO, PgBus logs only lifecycle events (host start and stop, stop timeouts) and one WARNING line per dead letter; everything per message, including retried failures with their tracebacks, is DEBUG. Payloads are never logged.

### The `pgbus` command

| Command | Shows or does |
|---|---|
| `pgbus queues` | Per queue: pending (due, not leased), scheduled in the future, leased, oldest pending age, messages with attempts > 0, dead letters. |
| `pgbus dead-letters [--queue Q] [--type T] [--limit N]` | Newest dead letters with key, attempts, capture time and the exception line of the last error. |
| `pgbus requeue --key K ... \| --queue Q [--type T] \| --all [--limit N]` | Moves dead letters back (oldest first) and notifies their queues. |
| `pgbus registrations` | The routing table, with `is_active` and the handler's dotted name (`handler_name`). |
| `pgbus pause Q T` / `pgbus resume Q T` | Pauses or resumes a registration; hosts react at once. |
| `pgbus purge-log --older-than DAYS [--batch N]` | The `message_log` retention job above. |
| `pgbus schema ensure\|migrate\|version` | See [Schema](#schema). |

Every command takes the DSN as its first argument or from `POSTGRES_URL`.

### Queries

`pgbus.inspect` wraps the useful queries as async functions over a connection, returning dataclasses: `registrations` (per registration: queued, processed and dead-letter counts, oldest due age, `handler_name`, `is_active`; `since=` limits the processed and dead-letter counts), `queue_stats` (what `pgbus queues` prints), `dead_letters_by_type`, `messages` (browse queued messages in pull order, or dead letters newest first), `processed` (the message log in a time window), `elapsed_time_series` (average, maximum or total time to dequeue and to process per time bucket, from `message_log`, so only for `keep_log` registrations) and `delete_messages`.

From code: `await bus.queue_depth()` (messages due, per queue, including those being handled; deferred messages and retries waiting for their back-off are not counted) and `await bus.dead_letter_count()`; both take `queue_name=` for a single count. The host's sampler runs this query, which is also a good one for a SQL-based monitoring system:

```sql
SELECT q AS queue_name, count(m.key) AS depth,
       COALESCE(EXTRACT(EPOCH FROM now() - min(m.scheduled_at)), 0) AS oldest_age_seconds
FROM unnest(ARRAY['orders', 'emails']) q
LEFT JOIN pgbus.message m ON m.queue_name = q AND m.scheduled_at <= now()
GROUP BY q;
```

The oldest age is measured from when a message became due (`scheduled_at`), so a deferred message does not look old before its time.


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

`pgbus schema version DSN` (or `python -m pgbus.schema version DSN`) prints the schema version, `ensure` creates it on an empty database, `migrate` converts an older one (see [MIGRATION.md](MIGRATION.md); from version 2 the migration is additive and safe while hosts run). Producers and hosts refuse to run against a schema version they do not support (`SchemaVersionMismatch`).

## Sub-process handlers

Size the process pool with `HostSettings.subprocess_pool_size` (default: one worker per consumed queue), recycle workers with `max_tasks_per_child` (default 100) and, where memory growth is the problem, `subprocess_max_rss_mb`. Workers use the `spawn` start method by default (`subprocess_start_method`), which costs a new interpreter per worker start but behaves the same on every platform; the application's main module must be import-safe. Set `handler_timeout_seconds`: a worker that exceeds it is killed and replaced.

Lifecycle hooks: `HostSettings.subprocess_initializer` (a dotted path, or `Host(subprocess_initializer=fn)`) runs once in each worker process right after it starts, in pool and fresh workers alike, and its return value (awaited if it is a coroutine) is `context.state` for every handler that runs in that worker. Build the application's container, connection pools and clients there instead of in every handler. `subprocess_finalizer` gets that value before the worker exits normally (recycled by `max_tasks_per_child` or `subprocess_max_rss_mb`, after its message with `isolation="fresh"`, or when the host stops) and should close what the initializer opened; it does not run when the worker is killed (time limit, lost lease, host stopping while the worker is busy, crash). Each worker keeps one event loop for its lifetime, so asynchronous resources made by the initializer stay usable. If the initializer raises, the worker fails the message it was given (a `SubProcessHandlerError` whose text starts with "The sub-process initializer ... failed") and exits; the next message starts a new worker that tries again, and the message itself is retried by its policy. Keep the finalizer short: the worker gets 30 seconds to exit before it is killed, and a recycled worker's message is settled only after it has exited.

## Stopping hosts

`await host.run_until_signal()` handles SIGINT and SIGTERM (Ctrl+C on Windows) and stops gracefully: no new work, in-flight handlers get `graceful_timeout` seconds (default 30), then are cancelled and their messages stay queued. Give your process manager's stop timeout a margin over `graceful_timeout`.
