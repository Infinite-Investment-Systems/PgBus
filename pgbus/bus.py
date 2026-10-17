"""The producer side: send commands, publish events, defer messages."""
from __future__ import annotations

import asyncio
import contextlib
import datetime
import hashlib
import logging
import uuid
from typing import AsyncIterator, Iterable

import asyncpg
import uuid6

from pgbus import schema
from pgbus.exceptions import DuplicateMessage, PoolAcquireTimeout, RegistrationNotFound
from pgbus.models import Message, Registration

_DEFAULT = object()

logger = logging.getLogger(__name__)


def payload_hash(payload: str) -> bytes:
    """sha256 of the UTF-8 payload: what duplicate prevention compares."""
    return hashlib.sha256(payload.encode('utf-8')).digest()


class Bus:
    """Producer API on top of an asyncpg pool.

    Every method takes an optional `conn`. Without it the bus borrows a pool connection for the call. With
    it the work runs on that connection, so the new message commits or rolls back with the caller's
    transaction (and, inside a handler, with the handler's own message).
    """

    def __init__(self, pg_pool: asyncpg.Pool, acquire_timeout: float | None = 30):
        """
        Args:
            pg_pool: The asyncpg pool used whenever a call is made without conn=.
            acquire_timeout: Seconds to wait for a free pool connection before raising PoolAcquireTimeout;
                             None waits forever.
        """
        self.pool = pg_pool
        self.acquire_timeout = acquire_timeout
        self.registration_map: dict[str, Registration] = dict()
        self._schema_checked = False

    @classmethod
    async def from_connection_string(cls,
                                     connection_string: str,
                                     pool_name: str = 'PgBus-Pool',
                                     min_pool_size: int = 1,
                                     max_pool_size: int = 10,
                                     acquire_timeout: float | None = 30,
                                     check_schema: bool = True) -> Bus:
        """Create a Bus with its own pool.

        Args:
            connection_string: Postgres connection string, in any format asyncpg accepts.
            pool_name: application_name of the pool's connections.
            min_pool_size: Minimum number of connections in the pool.
            max_pool_size: Maximum number of connections in the pool.
            acquire_timeout: Seconds to wait for a free pool connection; None waits forever.
            check_schema: Raise SchemaVersionMismatch right away when the database schema is not the version
                          this release needs (otherwise the first registration lookup checks it).
        """
        pool = await asyncpg.create_pool(connection_string,
                                         statement_cache_size=0,
                                         server_settings={'application_name': pool_name},
                                         min_size=min_pool_size,
                                         max_size=max_pool_size)
        bus = cls(pg_pool=pool, acquire_timeout=acquire_timeout)
        if check_schema:
            try:
                await bus.check_schema()
            except BaseException:
                await pool.close()
                raise
        return bus

    async def close(self) -> None:
        """Close the pool."""
        await self.pool.close()

    async def __aenter__(self) -> Bus:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def check_schema(self, conn: asyncpg.connection.Connection | None = None) -> None:
        """Raise SchemaVersionMismatch unless the database schema is the version this release needs."""
        async with self._use(conn) as conn:
            await schema.check(conn)
        self._schema_checked = True

    async def acquire(self, timeout: float | None = _DEFAULT) -> asyncpg.connection.Connection:
        """Acquire a pool connection, raising PoolAcquireTimeout instead of waiting forever."""
        if timeout is _DEFAULT:
            timeout = self.acquire_timeout
        try:
            return await self.pool.acquire(timeout=timeout)
        except asyncio.TimeoutError as ex:
            raise PoolAcquireTimeout(
                f'No connection became free in the PgBus pool within {timeout} s '
                f'(max_size={self.pool.get_max_size()}). Every connection is probably held: each host worker '
                f'keeps one for as long as it runs, so a handler that calls the bus without conn= needs a '
                f'second one. Use context.send/publish/defer, or enlarge the pool.') from ex

    @contextlib.asynccontextmanager
    async def connection(self, timeout: float | None = _DEFAULT) -> AsyncIterator[asyncpg.connection.Connection]:
        """`async with bus.connection() as conn:` acquires with the acquire timeout and releases afterwards."""
        conn = await self.acquire(timeout)
        try:
            yield conn
        finally:
            await self.pool.release(conn)

    @contextlib.asynccontextmanager
    async def _use(self, conn: asyncpg.connection.Connection | None) -> AsyncIterator[asyncpg.connection.Connection]:
        if conn is not None:
            yield conn
        else:
            async with self.connection() as pooled:
                yield pooled

    async def publish(self,
                      topic_name: str,
                      payload: str,
                      priority: int = 0,
                      correlation_key: str | None = None,
                      conn: asyncpg.connection.Connection | None = None) -> int:
        """Publish an event: send a copy to every queue registered for `topic_name` (fan-out).

        Returns the number of queues that received a copy (a subscriber that prevents duplicates and already
        has the payload queued does not count). Without subscribers nothing is sent.
        """
        async with self._use(conn) as conn:
            rows = await conn.fetch(
                "SELECT queue_name, message_type FROM pgbus.registration WHERE topic_name=$1", topic_name)
            if not rows:
                logger.debug('There are no registered queues for topic %s', topic_name)
                return 0
            sent = 0
            async with conn.transaction():
                for row in rows:
                    sent += await self.send(queue_name=row['queue_name'], message_type=row['message_type'],
                                            payload=payload, priority=priority, correlation_key=correlation_key,
                                            conn=conn)
            return sent

    async def _insert_message(self,
                              message: Message,
                              registration: Registration,
                              conn: asyncpg.connection.Connection,
                              delay_seconds: float = 0,
                              at: datetime.datetime | None = None) -> bool:
        """Insert one message, due at `at` or `delay_seconds` from now; False when duplicate prevention dropped it."""
        key = await conn.fetchval(
            """INSERT INTO pgbus.message(key, queue_name, message_type, payload, payload_hash, deduplicate,
                                         priority, correlation_key, scheduled_at)
               VALUES($1, $2, $3, $4, $5, $6, $7, $8,
                      COALESCE($9::timestamptz, STATEMENT_TIMESTAMP() + $10 * interval '1 second'))
               ON CONFLICT (queue_name, message_type, payload_hash) WHERE deduplicate DO NOTHING
               RETURNING key""",
            message.key, message.queue_name, message.message_type, message.payload, payload_hash(message.payload),
            registration.prevent_duplication, message.priority, message.correlation_key, at, float(delay_seconds))
        if key is None:
            logger.debug('An identical message is already queued for %s@%s', message.message_type,
                         message.queue_name)
            return False
        logger.debug('Message %s has been pushed to %s@%s', message.key, message.message_type, message.queue_name)
        return True

    async def _get_registration(self, queue_name: str, message_type: str,
                                conn: asyncpg.connection.Connection | None = None) -> Registration:
        map_key = self.get_registration_map_key(queue_name, message_type)
        if map_key not in self.registration_map:
            # If the new queue has been registered on a different endpoint, we will requery to catch up.
            await self.build_registration_map(conn)
            if map_key not in self.registration_map:
                raise RegistrationNotFound(queue_name, message_type)
        return self.registration_map[map_key]

    async def send(self, queue_name: str, message_type: str, payload: str, priority: int = 0,
                   correlation_key: str | None = None,
                   conn: asyncpg.connection.Connection | None = None,
                   raise_on_duplicate: bool = False) -> bool:
        """Send a command to one queue.

        When the registration prevents duplicates and a message with the same payload is already queued for
        the same queue and type (waiting, scheduled or being handled), nothing is inserted and send returns
        False, or raises DuplicateMessage with raise_on_duplicate=True. The check is atomic (a unique index).
        """
        async with self._use(conn) as conn:
            # The registration lookup runs on the same connection, so a send never holds two pool connections.
            reg = await self._get_registration(queue_name, message_type, conn)
            if not reg.is_active:
                logger.warning('%s@%s is not active; the message waits until it is', message_type, queue_name)
            message = Message(key=uuid6.uuid7(), queue_name=queue_name, message_type=message_type,
                              payload=payload, priority=priority, correlation_key=correlation_key)
            async with conn.transaction():
                inserted = await self._insert_message(message, reg, conn)
                if inserted:
                    await conn.execute("SELECT pg_notify($1, '')", queue_name)
        if not inserted and raise_on_duplicate:
            raise DuplicateMessage(queue_name, message_type)
        return inserted

    async def defer(self,
                    message: Message,
                    delay: datetime.timedelta | float,
                    conn: asyncpg.connection.Connection | None = None) -> bool:
        """Enqueue a copy of `message` (new key) that becomes due `delay` from now (a timedelta or seconds).

        Only message.queue_name, message_type, payload, priority and correlation_key are used. Hosts pick a
        deferred message up on their adaptive poll, at most HostSettings.poll_interval_seconds after it is
        due. Returns False when duplicate prevention dropped it (see send()).
        """
        seconds = delay.total_seconds() if isinstance(delay, datetime.timedelta) else float(delay)
        if seconds < 0:
            raise ValueError('delay must not be negative')
        return await self._enqueue_copy(message, conn, delay_seconds=seconds)

    async def schedule(self,
                       message: Message,
                       at: datetime.datetime,
                       conn: asyncpg.connection.Connection | None = None) -> bool:
        """Enqueue a copy of `message` (new key) that becomes due at `at`, a timezone-aware datetime.

        A time in the past makes it due at once. Otherwise as defer().
        """
        if at.tzinfo is None or at.tzinfo.utcoffset(at) is None:
            raise ValueError('at must be timezone-aware, e.g. datetime.now(timezone.utc) + timedelta(hours=1)')
        return await self._enqueue_copy(message, conn, at=at)

    async def _enqueue_copy(self, message: Message, conn: asyncpg.connection.Connection | None, *,
                            delay_seconds: float = 0, at: datetime.datetime | None = None) -> bool:
        async with self._use(conn) as conn:
            reg = await self._get_registration(message.queue_name, message.message_type, conn)
            message_copy = message.model_copy(update={'key': uuid6.uuid7()})
            inserted = await self._insert_message(message_copy, reg, conn, delay_seconds=delay_seconds, at=at)
        if inserted:
            logger.debug('Message %s (%s@%s) is due %s', message_copy.key, message.message_type,
                         message.queue_name, at or f'in {delay_seconds} s')
        return inserted

    async def requeue_dead_letters(self,
                                   *,
                                   keys: Iterable[uuid.UUID | str] | None = None,
                                   queue_name: str | None = None,
                                   message_type: str | None = None,
                                   limit: int | None = None,
                                   all: bool = False,
                                   conn: asyncpg.connection.Connection | None = None) -> int:
        """Move dead letters back into their queues, keeping their keys; returns how many moved.

        Select them by `keys`, or by `queue_name` (and optionally `message_type`); moving every dead letter
        requires all=True. `limit` caps the number moved (oldest first). A dead letter whose payload is already
        queued under duplicate prevention stays where it is. Requeued messages are due immediately, start
        again at zero attempts, and each affected queue is notified.
        """
        key_list = [uuid.UUID(str(k)) for k in keys] if keys is not None else None
        if key_list is None and queue_name is None and not all:
            raise ValueError('Pass keys=, queue_name= or all=True to choose the dead letters to requeue')
        async with self._use(conn) as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """WITH chosen AS (
                           SELECT d.*
                           FROM pgbus.dead_letter d
                           WHERE ($1::uuid[] IS NULL OR d.key = ANY($1::uuid[]))
                             AND ($2::text IS NULL OR d.queue_name = $2)
                             AND ($3::text IS NULL OR d.message_type = $3)
                           ORDER BY d.captured_at, d.key
                           LIMIT $4
                           FOR UPDATE OF d SKIP LOCKED),
                       moved AS (
                           INSERT INTO pgbus.message(key, queue_name, message_type, payload, payload_hash,
                                                     deduplicate, priority, correlation_key, enqueued_at,
                                                     scheduled_at)
                           SELECT c.key, c.queue_name, c.message_type, c.payload,
                                  sha256(convert_to(c.payload, 'UTF8')), COALESCE(r.prevent_duplication, FALSE),
                                  c.priority, c.correlation_key, COALESCE(c.enqueued_at, STATEMENT_TIMESTAMP()),
                                  STATEMENT_TIMESTAMP()
                           FROM chosen c
                           LEFT JOIN pgbus.registration r
                                  ON r.queue_name = c.queue_name AND r.message_type = c.message_type
                           ON CONFLICT DO NOTHING
                           RETURNING key, queue_name)
                       DELETE FROM pgbus.dead_letter d
                       USING moved
                       WHERE d.key = moved.key
                       RETURNING moved.queue_name""",
                    key_list, queue_name, message_type, limit)
                for queue in sorted({r['queue_name'] for r in rows}):
                    await conn.execute("SELECT pg_notify($1, '')", queue)
        logger.debug('Requeued %d dead letter(s)', len(rows))
        return len(rows)

    @staticmethod
    def get_registration_map_key(queue_name, message_type):
        return f'{message_type}@{queue_name}'

    async def build_registration_map(self, conn: asyncpg.connection.Connection | None = None):
        """Reload the registration cache, on `conn` when given, otherwise on a pool connection."""
        async with self._use(conn) as conn:
            if not self._schema_checked:
                await self.check_schema(conn)
            rows = await conn.fetch("SELECT * FROM pgbus.registration")
        for row in rows:
            reg = Registration(**row)
            self.registration_map[self.get_registration_map_key(reg.queue_name, reg.message_type)] = reg
        logger.debug('Loaded %d registrations', len(rows))
