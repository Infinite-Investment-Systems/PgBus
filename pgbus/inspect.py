"""Framework-agnostic admin queries: what is queued, processed and dead-lettered, per queue and message type.

Plain async functions over an asyncpg connection, returning frozen dataclasses, for the `pgbus`
command, pgbus.service and any admin UI:

    async with bus.connection() as conn:
        for row in await pgbus.inspect.queue_stats(conn, ["orders"]):
            print(row.queue_name, row.pending, row.oldest_pending)

Times are timezone-aware datetimes; ages and durations are timedeltas (or seconds where the name says so).
Counts of processed messages come from pgbus.message_log, which only registrations with keep_log write.
"""

from __future__ import annotations

import dataclasses
import datetime
import uuid
from collections.abc import Iterable, Sequence
from typing import Literal

import asyncpg

MessageState = Literal["queued", "dead_letter"]
Aggregation = Literal["avg", "max", "sum"]

_AGGREGATIONS = {"avg": "avg", "max": "max", "sum": "sum"}


@dataclasses.dataclass(frozen=True)
class RegistrationStats:
    """A pgbus.registration row with what is queued, processed and dead-lettered for it."""

    queue_name: str
    message_type: str
    topic_name: str | None
    description: str | None
    handler_name: str | None
    is_active: bool
    run_as_subprocess: bool
    prevent_duplication: bool
    keep_log: bool
    max_attempts: int | None
    queued: int  # every row in pgbus.message: due, scheduled for later, leased or waiting for a retry
    processed: int  # message_log rows without an error (keep_log registrations only), within `since`
    dead_letters: int  # dead letters, captured within `since`
    oldest_age: datetime.timedelta | None  # how long the oldest due, unleased message has been due


@dataclasses.dataclass(frozen=True)
class QueueStats:
    """One queue: what `pgbus queues` shows."""

    queue_name: str
    pending: int  # due and not leased
    scheduled: int  # due in the future (deferred, scheduled, or waiting for a retry)
    leased: int  # claimed by a leased worker right now
    retrying: int  # at least one attempt made
    oldest_pending: datetime.timedelta | None  # how long the oldest pending message has been due
    dead_letters: int


@dataclasses.dataclass(frozen=True)
class DeadLetterCount:
    queue_name: str
    message_type: str
    count: int
    first_captured_at: datetime.datetime
    last_captured_at: datetime.datetime


@dataclasses.dataclass(frozen=True)
class StoredMessage:
    """A message in pgbus.message (state "queued") or pgbus.dead_letter (state "dead_letter").

    locked_until is set for queued messages only; last_error, dequeued_at and captured_at for dead letters only.
    """

    key: uuid.UUID
    state: MessageState
    queue_name: str
    message_type: str
    payload: str
    priority: int
    correlation_key: str | None
    enqueued_at: datetime.datetime | None
    scheduled_at: datetime.datetime | None
    attempts: int
    first_failed_at: datetime.datetime | None
    locked_until: datetime.datetime | None = None
    last_error: str | None = None
    dequeued_at: datetime.datetime | None = None
    captured_at: datetime.datetime | None = None


@dataclasses.dataclass(frozen=True)
class ProcessedMessage:
    """A pgbus.message_log row: a processed message, or a dead-lettered one (error set)."""

    id: int
    key: uuid.UUID
    queue_name: str
    message_type: str
    payload: str
    priority: int
    correlation_key: str | None
    error: str | None
    attempts: int | None
    enqueued_at: datetime.datetime | None
    scheduled_at: datetime.datetime | None
    dequeued_at: datetime.datetime | None
    processed_at: datetime.datetime


@dataclasses.dataclass(frozen=True)
class ElapsedBucket:
    """Message-log statistics for one time bucket (by processed_at).

    time_to_dequeue_seconds: from scheduled_at (due) to dequeued_at (the last attempt began); time_to_process_seconds:
    from dequeued_at to processed_at; each aggregated over the bucket's messages as requested (None when no row of
    the bucket has the timestamps).
    """

    bucket_start: datetime.datetime
    count: int
    time_to_dequeue_seconds: float | None
    time_to_process_seconds: float | None


async def registrations(
    conn: asyncpg.connection.Connection, *, since: datetime.timedelta | None = None
) -> list[RegistrationStats]:
    """Every registration with its queued, processed and dead-letter counts and the age of its oldest due message.

    `since` limits processed and dead_letters to that much time back (default: all time).
    """
    rows = await conn.fetch(
        """SELECT r.queue_name, r.message_type, r.topic_name, r.description, r.handler_name, r.is_active,
                  r.run_as_subprocess, r.prevent_duplication, r.keep_log, r.max_attempts,
                  (SELECT count(*) FROM pgbus.message m
                   WHERE m.queue_name = r.queue_name AND m.message_type = r.message_type) AS queued,
                  (SELECT now() - min(m.scheduled_at) FROM pgbus.message m
                   WHERE m.queue_name = r.queue_name AND m.message_type = r.message_type
                     AND m.scheduled_at <= now() AND (m.locked_until IS NULL OR m.locked_until <= now()))
                      AS oldest_age,
                  (SELECT count(*) FROM pgbus.message_log l
                   WHERE l.queue_name = r.queue_name AND l.message_type = r.message_type AND l.error IS NULL
                     AND ($1::interval IS NULL OR l.processed_at >= now() - $1::interval)) AS processed,
                  (SELECT count(*) FROM pgbus.dead_letter d
                   WHERE d.queue_name = r.queue_name AND d.message_type = r.message_type
                     AND ($1::interval IS NULL OR d.captured_at >= now() - $1::interval)) AS dead_letters
           FROM pgbus.registration r
           ORDER BY r.queue_name, r.message_type""",
        since,
    )
    return [RegistrationStats(**dict(r)) for r in rows]


async def queue_stats(
    conn: asyncpg.connection.Connection, queue_names: Sequence[str] | None = None
) -> list[QueueStats]:
    """Per queue: pending, scheduled, leased and retrying messages, the oldest pending age and dead letters.

    With `queue_names`, exactly those queues (an unknown one has zeros); otherwise every queue that has a
    registration, a message or a dead letter. Sorted by queue name.
    """
    rows = await conn.fetch(
        """WITH queues AS (SELECT DISTINCT unnest($1::text[]) AS queue_name WHERE $1::text[] IS NOT NULL
                           UNION SELECT queue_name FROM pgbus.registration WHERE $1::text[] IS NULL
                           UNION SELECT queue_name FROM pgbus.message WHERE $1::text[] IS NULL
                           UNION SELECT queue_name FROM pgbus.dead_letter WHERE $1::text[] IS NULL),
                pending AS (SELECT * FROM pgbus.message
                            WHERE scheduled_at <= now() AND (locked_until IS NULL OR locked_until <= now()))
           SELECT q.queue_name,
                  (SELECT count(*) FROM pending p WHERE p.queue_name = q.queue_name) AS pending,
                  count(m.key) FILTER (WHERE m.scheduled_at > now()) AS scheduled,
                  count(m.key) FILTER (WHERE m.locked_until > now()) AS leased,
                  count(m.key) FILTER (WHERE m.attempts > 0) AS retrying,
                  (SELECT now() - min(p.scheduled_at) FROM pending p WHERE p.queue_name = q.queue_name)
                      AS oldest_pending,
                  (SELECT count(*) FROM pgbus.dead_letter d WHERE d.queue_name = q.queue_name) AS dead_letters
           FROM queues q
           LEFT JOIN pgbus.message m ON m.queue_name = q.queue_name
           GROUP BY q.queue_name
           ORDER BY q.queue_name""",
        list(queue_names) if queue_names is not None else None,
    )
    return [QueueStats(**dict(r)) for r in rows]


async def dead_letters_by_type(
    conn: asyncpg.connection.Connection, queue_names: Sequence[str] | None = None
) -> list[DeadLetterCount]:
    """Dead letters per (queue, message type), for `queue_names` or every queue; sorted by queue and type."""
    rows = await conn.fetch(
        """SELECT queue_name, message_type, count(*) AS count, min(captured_at) AS first_captured_at,
                  max(captured_at) AS last_captured_at
           FROM pgbus.dead_letter
           WHERE $1::text[] IS NULL OR queue_name = ANY($1::text[])
           GROUP BY queue_name, message_type
           ORDER BY queue_name, message_type""",
        list(queue_names) if queue_names is not None else None,
    )
    return [DeadLetterCount(**dict(r)) for r in rows]


async def messages(
    conn: asyncpg.connection.Connection,
    queue: str | None,
    message_type: str | None,
    state: MessageState = "queued",
    limit: int = 50,
    offset: int = 0,
) -> list[StoredMessage]:
    """Browse queued messages (in pull order: priority, then key) or dead letters (newest first).

    `queue` and `message_type` filter when given; None matches any.
    """
    if limit < 0 or offset < 0:
        raise ValueError("limit and offset must not be negative")
    if state == "queued":
        rows = await conn.fetch(
            """SELECT key, queue_name, message_type, payload, priority, correlation_key, enqueued_at, scheduled_at,
                      attempts, first_failed_at, locked_until
               FROM pgbus.message
               WHERE ($1::text IS NULL OR queue_name = $1) AND ($2::text IS NULL OR message_type = $2)
               ORDER BY priority DESC, key
               LIMIT $3 OFFSET $4""",
            queue,
            message_type,
            limit,
            offset,
        )
    elif state == "dead_letter":
        rows = await conn.fetch(
            """SELECT key, queue_name, message_type, payload, priority, correlation_key, enqueued_at, scheduled_at,
                      attempts, first_failed_at, last_error, dequeued_at, captured_at
               FROM pgbus.dead_letter
               WHERE ($1::text IS NULL OR queue_name = $1) AND ($2::text IS NULL OR message_type = $2)
               ORDER BY captured_at DESC, key
               LIMIT $3 OFFSET $4""",
            queue,
            message_type,
            limit,
            offset,
        )
    else:
        raise ValueError(f'state must be "queued" or "dead_letter", not {state!r}')
    return [StoredMessage(state=state, **dict(r)) for r in rows]


async def processed(
    conn: asyncpg.connection.Connection,
    queue: str | None,
    message_type: str | None,
    since: datetime.datetime | None = None,
    until: datetime.datetime | None = None,
    limit: int = 100,
) -> list[ProcessedMessage]:
    """Message-log rows processed in [since, until), newest first; None bounds and filters match anything."""
    rows = await conn.fetch(
        """SELECT id, key, queue_name, message_type, payload, priority, correlation_key, error, attempts,
                  enqueued_at, scheduled_at, dequeued_at, processed_at
           FROM pgbus.message_log
           WHERE ($1::text IS NULL OR queue_name = $1) AND ($2::text IS NULL OR message_type = $2)
             AND ($3::timestamptz IS NULL OR processed_at >= $3) AND ($4::timestamptz IS NULL OR processed_at < $4)
           ORDER BY processed_at DESC, id DESC
           LIMIT $5""",
        queue,
        message_type,
        since,
        until,
        limit,
    )
    return [ProcessedMessage(**dict(r)) for r in rows]


async def elapsed_time_series(
    conn: asyncpg.connection.Connection,
    queue: str | None,
    message_type: str | None,
    since: datetime.datetime,
    until: datetime.datetime,
    bucket: datetime.timedelta,
    aggregation: Aggregation = "avg",
) -> list[ElapsedBucket]:
    """Time to dequeue and time to process per `bucket` of processed_at in [since, until), from message_log.

    Buckets are aligned to the Unix epoch (an hour bucket starts on the hour, in UTC); only buckets with rows are
    returned, oldest first. Dead-lettered rows (error set) count too.
    """
    function = _AGGREGATIONS.get(aggregation)
    if function is None:
        raise ValueError(f"aggregation must be one of {sorted(_AGGREGATIONS)}, not {aggregation!r}")
    seconds = bucket.total_seconds()
    if seconds <= 0:
        raise ValueError("bucket must be positive")
    rows = await conn.fetch(
        f"""SELECT to_timestamp(floor(EXTRACT(EPOCH FROM processed_at) / $5) * $5) AS bucket_start,
                   count(*) AS count,
                   {function}(EXTRACT(EPOCH FROM dequeued_at - scheduled_at))::float8 AS time_to_dequeue_seconds,
                   {function}(EXTRACT(EPOCH FROM processed_at - dequeued_at))::float8 AS time_to_process_seconds
            FROM pgbus.message_log
            WHERE ($1::text IS NULL OR queue_name = $1) AND ($2::text IS NULL OR message_type = $2)
              AND processed_at >= $3 AND processed_at < $4
            GROUP BY 1
            ORDER BY 1""",
        queue,
        message_type,
        since,
        until,
        seconds,
    )
    return [ElapsedBucket(**dict(r)) for r in rows]


async def delete_messages(
    conn: asyncpg.connection.Connection, keys: Iterable[uuid.UUID | str], *, state: MessageState = "queued"
) -> int:
    """Delete queued messages (or, with state="dead_letter", dead letters) by key; returns how many were deleted.

    A queued message that a worker is handling right now is deleted as well; its handler's outcome is then
    discarded. Requeue dead letters with Bus.requeue_dead_letters(); pause a registration with
    Bus.set_registration_active().
    """
    table = {"queued": "pgbus.message", "dead_letter": "pgbus.dead_letter"}.get(state)
    if table is None:
        raise ValueError(f'state must be "queued" or "dead_letter", not {state!r}')
    key_list = [k if isinstance(k, uuid.UUID) else uuid.UUID(str(k)) for k in keys]
    if not key_list:
        return 0
    status = await conn.execute(f"DELETE FROM {table} WHERE key = ANY($1::uuid[])", key_list)
    return int(status.split()[-1])


__all__ = [
    "Aggregation",
    "DeadLetterCount",
    "ElapsedBucket",
    "MessageState",
    "ProcessedMessage",
    "QueueStats",
    "RegistrationStats",
    "StoredMessage",
    "dead_letters_by_type",
    "delete_messages",
    "elapsed_time_series",
    "messages",
    "processed",
    "queue_stats",
    "registrations",
]
