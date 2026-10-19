# Delivery guarantees

This page states what PgBus promises, and what it does not, so you can decide what your handlers must tolerate.

## Summary

| | Transactional mode (default in-process) | Leased mode (in-process opt-in, always for sub-process handlers) |
|---|---|---|
| Delivery | At least once | At least once |
| Effect on database state written through `context.connection` | Exactly once: the writes, the log row and the removal of the message commit together, or not at all | Not applicable: there is no shared transaction |
| Other side effects (HTTP calls, e-mail, files) | May repeat | May repeat |
| Transaction open while the handler runs | Yes, the worker's | No |
| Host dies mid-handler | Transaction rolls back, message is available at once, the attempt is not counted | Message reappears when its lease expires; the attempt is counted |
| A handler that crashes its process on every attempt | Retried on every restart, never dead-lettered | Dead-lettered after `max_attempts` expired leases, without running again |
| Ordering | Not guaranteed across workers | Not guaranteed across workers |

## At least once

A message leaves `pgbus.message` only in the same transaction that records its outcome: deleted (and logged, with `keep_log`) after success, or moved to `pgbus.dead_letter`. Until that commits, any failure (an exception, a timeout, a lost connection, a killed host) leaves the message in the queue for another attempt. A handler can therefore run more than once for one message, and handlers must be idempotent with respect to anything they do outside the shared transaction.

## Transactional mode: effectively once

In transactional mode the worker pulls the message with `SELECT ... FOR UPDATE SKIP LOCKED`, runs the handler inside a savepoint of that same transaction, and commits the handler's writes, the `message_log` row and the delete together. If the handler writes only through `context.connection` (and sends follow-up messages with `context.send`, `context.publish`, `context.defer` or `context.schedule`), its effect on the database happens exactly once: a failed attempt's writes are rolled back to the savepoint, and an interrupted attempt's writes roll back with the dequeue.

Rules for transactional handlers:

- Write through `context.connection`, never through another connection, if the write must be atomic with the message.
- Never `COMMIT`, `ROLLBACK` or `SAVEPOINT`-manage the shared connection yourself.
- Catching a database error and carrying on does not help: the transaction is aborted, so the attempt counts as failed.
- Keep handlers short. The message's row lock and the worker's transaction stay open for the whole handler, which holds back vacuum (see [OPERATIONS.md](OPERATIONS.md)). Set `HostSettings.handler_timeout_seconds`, and use leased mode for anything long.

A failed attempt is rolled back to its savepoint, and in the same short transaction the message gets `attempts + 1` and `scheduled_at = now() + back-off`, then the transaction commits. Nothing holds the message between attempts.

Limit: the attempt counter only moves when an attempt fails cleanly. If the handler kills the host process (out of memory, a segfault in a C extension), the transaction rolls back including any counter update, so the message is attempted again on the next start, forever. Run such handlers in leased mode or in a sub-process.

## Leased mode

The worker claims the message in a short transaction (`attempts + 1`, `locked_until = now() + lease_seconds`), commits, runs the handler with no transaction open, and then deletes, reschedules or dead-letters the message in a second short transaction. While the handler runs the host renews the lease every `lease_seconds / 3`.

What changes compared with transactional mode:

- The handler's database writes are not atomic with the delete. If the host dies after the handler finished but before the second transaction committed, the message runs again. Make the handler idempotent.
- If the host dies, or loses its connection, the message stays invisible until its lease expires (at most `lease_seconds`), then becomes available again. This is the visibility timeout.
- The attempt is counted when it starts, so a handler that kills its host is dead-lettered after `max_attempts` claims whose leases expired, without running again.
- A lost lease aborts the attempt. The host tracks the deadline its last confirmed renewal (or the claim) gave the lease, measured on its own clock from before the statement was sent, so it never falls after the database's `locked_until`. If that deadline passes without a newer confirmation (the database is unreachable, the worker's connection broke, or the renewal matched no row because the message was claimed again or deleted), the host cancels the in-process handler, or kills the sub-process running it, reports the outcome `lease_lost`, logs a warning, and leaves the message alone: it does not settle, reschedule, release or dead-letter a row it no longer owns. The message is attempted again by whoever claims it next, and the aborted attempt counts towards `max_attempts`. So two hosts run the same message at the same time only if the first one's process is already dead (or frozen, for example a paused VM), which is the case the lease exists for. This is what makes a short lease safe for a long handler: renewal, not the lease length, keeps the claim, and `lease_seconds` only bounds how long a message waits after its host died. A long database outage therefore aborts and later re-runs long leased handlers; make them idempotent or resumable.
- In the narrow window where an attempt finishes just as its lease runs out and another worker has claimed the message before the result is recorded, the result is discarded (its claim is identified by the attempt number) and the outcome is `stale`; the attempt's side effects have happened.
- `context.connection` is `None`. `context.send` and friends still work; they share the worker's idle connection and commit on their own.

Sub-process handlers always run in leased mode: they cannot share the worker's transaction anyway.

## Retries and dead letters

A message is attempted at most `max_attempts` times (registration `RetryPolicy`, else `HostSettings`). After failed attempt *n* it waits `min(backoff_base_seconds * backoff_factor ** (n - 1), max_backoff_seconds)`. It moves to `pgbus.dead_letter`, keeping its key, when:

- an attempt fails and `attempts` has reached `max_attempts`;
- the handler raises `NoRetry` (in-process or in a sub-process);
- the host that pulls it has no handler for its message type;
- in leased mode, its lease expired `max_attempts` times without a result.

`bus.requeue_dead_letters(...)` moves dead letters back, with their keys, at zero attempts.

## Ordering

A single worker on a single queue pulls by `priority DESC`, then by key. Keys are UUIDv7, so within one priority that is enqueue order, to the producer's clock resolution. Nothing more is promised:

- With `max_workers_per_queue > 1`, several hosts, or both, messages are handled concurrently and finish in any order.
- A retried message keeps its key and priority, so when its back-off has passed it is again ahead of younger messages of the same priority; while it waits, younger messages go first.
- A deferred or scheduled message is ordered by its key, not by its due time, once it is due.

## Duplicate prevention

When a registration has `prevent_duplication=True` (the default), `send` inserts nothing, and returns `False`, if a message with the same queue, type and payload (compared by SHA-256) is already in `pgbus.message`: waiting, scheduled for later, waiting for a retry, or being handled. The check is a unique index, so it holds under any concurrency. Once the message is deleted or dead-lettered, the same payload can be sent again.

Consequences:

- A handler cannot `context.defer` or `context.send` its own payload to its own queue and type while it handles it: that is a duplicate of itself. Raise an exception to have it retried later, or use a different payload.
- The flag is taken from the registration at send time; changing `prevent_duplication` later does not affect messages already queued.

## Notifications and latency

Notifications only make delivery faster; they are never needed for correctness. Hosts poll each queue adaptively (every 1 s after finding work, backing off to `poll_interval_seconds`), so a message whose notification was lost, turned off (`notify_mode="off"`) or never flushed (`flush_notifications` forgotten after your own transaction) is still delivered, within the poll interval. Deferred and scheduled messages are announced when they are enqueued; a host that hears it, or that finds nothing due on any pull, arms a timer for the earliest future message, and the same poll is the backstop.

## Shutdown

`host.stop(graceful_timeout)` stops pulling, waits for running handlers up to the timeout, then cancels them. A cancelled transactional handler rolls back; a cancelled leased handler's claim is released at once (the attempt does not count); a sub-process worker is killed. Nothing is lost; the message stays queued.
