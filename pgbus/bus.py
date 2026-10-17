"""The producer side: send commands, publish events, defer messages."""
from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import AsyncIterator

import asyncpg
import uuid6

from pgbus.exceptions import PoolAcquireTimeout, RegistrationNotFound
from pgbus.models import Message, Registration

_DEFAULT = object()

logger = logging.getLogger(__name__)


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

    @classmethod
    async def from_connection_string(cls,
                                     connection_string: str,
                                     pool_name: str = 'PgBus-Pool',
                                     min_pool_size: int = 1,
                                     max_pool_size: int = 10,
                                     acquire_timeout: float | None = 30) -> Bus:
        """Create a Bus with its own pool.

        Args:
            connection_string: Postgres connection string, in any format asyncpg accepts.
            pool_name: application_name of the pool's connections.
            min_pool_size: Minimum number of connections in the pool.
            max_pool_size: Maximum number of connections in the pool.
            acquire_timeout: Seconds to wait for a free pool connection; None waits forever.
        """
        pool = await asyncpg.create_pool(connection_string,
                                         statement_cache_size=0,
                                         server_settings={'application_name': pool_name},
                                         min_size=min_pool_size,
                                         max_size=max_pool_size)
        return cls(pg_pool=pool, acquire_timeout=acquire_timeout)

    async def close(self) -> None:
        """Close the pool."""
        await self.pool.close()

    async def __aenter__(self) -> Bus:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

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
                      conn: asyncpg.connection.Connection | None = None) -> None:
        """Publish an event: send a copy to every queue registered for `topic_name` (fan-out).

        Without subscribers nothing is sent.
        """
        async with self._use(conn) as conn:
            rows = await conn.fetch(
                "SELECT queue_name, message_type FROM pgbus.registration WHERE topic_name=$1", topic_name)
            if not rows:
                logger.debug('There are no registered queues for topic %s', topic_name)
                return
            async with conn.transaction():
                for row in rows:
                    await self.send(queue_name=row['queue_name'], message_type=row['message_type'],
                                    payload=payload, priority=priority, correlation_key=correlation_key, conn=conn)

    async def _insert_message(self,
                              message: Message,
                              conn: asyncpg.connection.Connection,
                              minutes_in_future: int = 0):
        if len(message.queue_name) > 60:
            raise ValueError(f'queue_name {message.queue_name} is longer than 60 characters!')
        if len(message.message_type) > 128:
            raise ValueError(f'message_type {message.message_type} is longer than 128 characters!')

        await conn.execute(
            """INSERT INTO pgbus.message(key, queue_name, payload, message_type, priority, correlation_key,
                                         scheduled_at)
               VALUES($1, $2, $3, $4, $5, $6, STATEMENT_TIMESTAMP() + ($7 * interval '1 minute'))""",
            message.key, message.queue_name, message.payload, message.message_type, message.priority,
            message.correlation_key, minutes_in_future)
        logger.debug('Message %s has been pushed to %s@%s', message.key, message.message_type, message.queue_name)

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
                   conn: asyncpg.connection.Connection | None = None) -> bool:
        """Send a command to one queue.

        Returns False when the registration prevents duplicates and an identical payload is already queued.
        """
        async with self._use(conn) as conn:
            # The registration lookup runs on the same connection, so a send never holds two pool connections.
            reg = await self._get_registration(queue_name, message_type, conn)
            if not reg.is_active:
                logger.warning('%s@%s is not active; the message waits until it is', message_type, queue_name)

            if reg.prevent_duplication and await self._find_duplicates(
                    queue_name=queue_name, payload=payload, message_type=message_type, conn=conn,
                    for_deferral=False):
                logger.debug('An identical message is already queued for %s@%s', message_type, queue_name)
                return False

            message = Message(key=str(uuid6.uuid7()), queue_name=queue_name, message_type=message_type,
                              payload=payload, priority=priority, correlation_key=correlation_key)
            async with conn.transaction():
                await conn.execute("SELECT pg_notify($1, $2)", queue_name, message.key)
                await self._insert_message(message=message, conn=conn, minutes_in_future=0)
            return True

    async def defer(self,
                    message: Message,
                    minutes_in_future: int,
                    conn: asyncpg.connection.Connection | None = None) -> bool:
        """Enqueue a copy of `message` (new key) to become due `minutes_in_future` minutes from now."""
        async with self._use(conn) as conn:
            async with conn.transaction():
                reg = await self._get_registration(message.queue_name, message.message_type, conn)
                if reg.prevent_duplication and await self._find_duplicates(
                        queue_name=message.queue_name, payload=message.payload, message_type=message.message_type,
                        conn=conn, for_deferral=True):
                    logger.debug("Message %s@%s has already been deferred", message.message_type, message.queue_name)
                    return False

                message_copy = message.model_copy(deep=True)
                message_copy.key = str(uuid6.uuid7())
                await self._insert_message(message=message_copy, conn=conn, minutes_in_future=minutes_in_future)
                logger.debug("Message %s@%s has been deferred by %s minutes",
                             message.message_type, message_copy.queue_name, minutes_in_future)
        return True

    @staticmethod
    def get_registration_map_key(queue_name, message_type):
        return f'{message_type}@{queue_name}'

    async def build_registration_map(self, conn: asyncpg.connection.Connection | None = None):
        """Reload the registration cache, on `conn` when given, otherwise on a pool connection."""
        async with self._use(conn) as conn:
            rows = await conn.fetch("SELECT * FROM pgbus.registration")
        for row in rows:
            reg = Registration(**row)
            self.registration_map[self.get_registration_map_key(reg.queue_name, reg.message_type)] = reg
        logger.debug('Loaded %d registrations', len(rows))

    @staticmethod
    async def _find_duplicates(queue_name: str,
                               payload: str,
                               message_type: str,
                               conn: asyncpg.connection.Connection,
                               for_deferral: bool) -> bool:
        defer_time_check = ' AND scheduled_at > STATEMENT_TIMESTAMP()' if for_deferral else ''
        row = await conn.fetchrow(
            f"""SELECT 1 FROM pgbus.message
                WHERE queue_name = $1 AND payload = $2 AND message_type = $3 {defer_time_check}
                LIMIT 1""",
            queue_name, payload, message_type)
        return row is not None
