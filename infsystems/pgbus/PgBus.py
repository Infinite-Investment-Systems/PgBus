import asyncio
import contextlib
import uuid6
import logging
import logging.handlers
import asyncpg
from typing import AsyncIterator
from infsystems.pgbus.bus_model import PgBusHostSettings, PgBusMessage, PgBusRegistration, PoolAcquireTimeoutError
from infsystems.pgbus.BaseBus import BasePgBus
from infsystems.pgbus.tcp_keepalive import enable_tcp_keepalive

__all__ = [
    "BasePgBus", "PgBus", "PgBusHostSettings", "PgBusMessage", "PgBusRegistration", "PoolAcquireTimeoutError",
    # `import *` gave these too in 0.1.0, which had no __all__, and consumers rely on it.
    "asyncpg", "logging", "uuid6",
]

_DEFAULT = object()


class PgBus(BasePgBus):
    """
    Implementation of the BasePgBus
    """
    # Class-level default, so that a subclass whose __init__ does not call super() still works.
    acquire_timeout: float | None = None

    def __init__(self, pg_pool: asyncpg.Pool, acquire_timeout: float | None = None):
        """
        Args:
            pg_pool: The asyncpg pool used whenever a call is made without conn=.
            acquire_timeout: Seconds to wait for a free pool connection before raising PoolAcquireTimeoutError;
                             None (the default) waits forever.
        """
        self.pool = pg_pool
        self.acquire_timeout = acquire_timeout
        self._logger = logging.getLogger(__name__)

        self.registration_map: dict[str, PgBusRegistration] = dict()

    async def acquire(self, timeout: float | None = _DEFAULT) -> asyncpg.connection.Connection:
        """Acquire a pool connection, raising PoolAcquireTimeoutError when a timeout is set and expires."""
        if timeout is _DEFAULT:
            timeout = self.acquire_timeout
        if timeout is None:
            return await self.pool.acquire()
        try:
            return await self.pool.acquire(timeout=timeout)
        except asyncio.TimeoutError as ex:
            raise PoolAcquireTimeoutError(
                f'No connection became free in the PgBus pool within {timeout} s '
                f'(max_size={self.pool.get_max_size()}). Every connection is probably held: each host worker '
                f'keeps one for as long as it runs, so a handler that calls the bus without conn= needs a '
                f'second one. Use context.send/publish/defer, or enlarge the pool.') from ex

    @contextlib.asynccontextmanager
    async def connection(self, timeout: float | None = _DEFAULT) -> AsyncIterator[asyncpg.connection.Connection]:
        """`async with bus.connection() as conn:` acquires with the acquire timeout and releases afterwards."""
        async with self._pooled_connection(timeout) as conn:
            yield conn

    @contextlib.asynccontextmanager
    async def _pooled_connection(self, timeout: float | None = _DEFAULT
                                 ) -> AsyncIterator[asyncpg.connection.Connection]:
        conn = await self.acquire(timeout)
        try:
            yield conn
        except BaseException:
            # The block's error is the one the caller needs; a failing release must not replace it.
            try:
                await self.pool.release(conn)
            except Exception:
                self._logger.exception('Could not return a connection to the pool after an error')
            raise
        await self.pool.release(conn)

    @contextlib.asynccontextmanager
    async def _connection_or_pooled(self, conn: asyncpg.connection.Connection | None
                                    ) -> AsyncIterator[asyncpg.connection.Connection]:
        """The caller's connection, left open, or a pooled one for the block."""
        if conn:
            yield conn
        else:
            async with self._pooled_connection() as pooled:
                yield pooled

    @classmethod
    async def from_connection_string(cls,
                                     connection_string: str,
                                     pool_name: str = 'PgBus-Pool',
                                     min_pool_size: int  = 1,
                                     max_pool_size: int  = 10,
                                     acquire_timeout: float | None = None) -> "PgBus":
        """
        Factory method to create an instance of this class with connection string
        Alternative is to construct with an injected asyncpg.Pool instance.
        Args:
            connection_string: Postgres connection string. Please refer to asyncpg documentation for the format.
            pool_name: Name of the connection pool
            min_pool_size: Minimum number of connections in the pool
            max_pool_size: Maximum number of connections in the pool
            acquire_timeout: Seconds to wait for a free pool connection; None (the default) waits forever
        Returns:
            An instance of PgBus
        """
        pool = await asyncpg.create_pool(connection_string,
                                         statement_cache_size=0,
                                         server_settings={'application_name': f'{pool_name}'},
                                         min_size=min_pool_size,
                                         max_size=max_pool_size,
                                         init=enable_tcp_keepalive)
        # Set after construction: a subclass written for 0.1.0 may define __init__(self, pg_pool) only.
        self = cls(pg_pool=pool)
        self.acquire_timeout = acquire_timeout
        return self

    async def publish(self,
                      topic_name: str,
                      payload: str,
                      priority: int = 0,
                      correlation_key: str|None = None,
                      conn: asyncpg.connection.Connection|None = None
                      ) -> None:

        async with self._connection_or_pooled(conn) as conn:
            try:
                stmt = """SELECT queue_name, message_type
                            FROM pgbus.registration
                            WHERE topic_name=$1"""
                rows = await conn.fetch(stmt, topic_name)
                if not rows:
                    self._logger.debug(f'There are no registered queues for topic {topic_name} !')
                    return

                queues_and_types = sorted((row['queue_name'], row['message_type']) for row in rows)
                async with conn.transaction():
                    for pair in queues_and_types:
                        await self.send(
                            queue_name=pair[0],
                            message_type=pair[1],
                            payload=payload,
                            priority=priority,
                            correlation_key=correlation_key,
                            conn=conn)

            except Exception as ex:
                self._logger.exception(ex)
                raise RuntimeError(f"Failed to publish the message to topic {topic_name}!") from ex

    async def _insert_message(self,
                              message: PgBusMessage,
                              conn: asyncpg.connection.Connection,
                              minutes_in_future: int = 0):
        if len(message.queue_name) > 60:
            raise ValueError(f'queue_name {message.queue_name} is longer than 60 characters!')
        if len(message.message_type) > 128:
            raise ValueError(f'message_type {message.message_type} is longer than 128 characters!')
        if len(message.key) > 60:
            raise ValueError(f'key {message.key} is longer than 60 characters!')

        stmt = """INSERT INTO pgbus.message(
                   key
                  ,queue_name
                  ,payload
                  ,message_type
                  ,priority
                  ,correlation_key
                  ,scheduled_at)
                VALUES($1, $2, $3, $4, $5, $6
                  ,STATEMENT_TIMESTAMP() + ($7 * interval '1 minute') ) """
        await conn.fetchval(stmt,
                            message.key,
                            message.queue_name,
                            message.payload,
                            message.message_type,
                            message.priority,
                            message.correlation_key,
                            minutes_in_future)

        self._logger.debug(f"message has been pushed to {message.message_type}@{message.queue_name}"
                           f"with key {message.key}")

    async def _get_registration(self, queue_name: str, message_type: str,
                                conn: asyncpg.connection.Connection | None = None) -> PgBusRegistration:
        map_key = self.get_registration_map_key(queue_name, message_type)
        if map_key not in self.registration_map:
            # If the new queue has been registered on a different endpoint, we will requery to catch up.
            await self.build_registration_map(conn)
            if map_key not in self.registration_map:
                raise ValueError(f'message_type@queue_name of {map_key} has not been registered yet!')
        return self.registration_map[map_key]


    # @with_optional_connection()
    async def send(self, queue_name: str, message_type: str, payload: str, priority: int|None = 0,
                   correlation_key: str|None = None,
                   conn: asyncpg.connection.Connection|None = None) -> bool:
        async with self._connection_or_pooled(conn) as conn:
            # Look the registration up on the same connection, so a send never holds two pool connections.
            reg = await self._get_registration(queue_name, message_type, conn)

            if not reg.is_active:
                self._logger.warning(f'message_type of {reg.message_type} for {reg.queue_name} queue is not active!')

            try:
                async with conn.transaction():
                    if reg.prevent_duplication:
                        await self._lock_payload(queue_name, message_type, payload, conn)
                        if await self._find_duplicates(
                                queue_name=queue_name,
                                payload=payload,
                                message_type=message_type,
                                conn=conn,
                                for_deferral=False):
                            self._logger.warning(f'Found existing duplicated messages in queue '
                                                 f'{message_type}@{queue_name} with the same payload!')
                            return False

                    message = PgBusMessage(
                        key=str(uuid6.uuid7()),
                        queue_name=queue_name,
                        message_type=message_type,
                        payload=payload,
                        priority=priority,
                        correlation_key=correlation_key)

                    self._logger.debug(f'Sending {message.model_dump_json()}')

                    stmt = "SELECT pg_notify($1, $2);"
                    await conn.fetchval(stmt, queue_name, message.key)
                    await self._insert_message(message=message, conn=conn, minutes_in_future=0)

                    self._logger.debug("Inserted message %s into %s", message.key, queue_name)

                return True

            except Exception as ex:
                self._logger.exception(ex)
                raise RuntimeError("Failed to enqueue the message!") from ex

    # @with_optional_connection()
    async def defer(self,
                    message: PgBusMessage,
                    minutes_in_future: int,
                    conn: asyncpg.connection.Connection = None) -> bool:
        async with self._connection_or_pooled(conn) as conn:
            try:
                async with conn.transaction():

                    reg = await self._get_registration(message.queue_name, message.message_type, conn)

                    if reg.prevent_duplication:
                        await self._lock_payload(message.queue_name, message.message_type, message.payload, conn)
                        if await self._find_duplicates(
                                queue_name=message.queue_name,
                                payload=message.payload,
                                message_type=message.message_type,
                                conn=conn,
                                for_deferral=True):
                            self._logger.debug(
                                "Message %s@%s has already been deferred", message.message_type, message.queue_name)
                            return False

                    message_copy = message.model_copy(deep=True)
                    message_copy.key = str(uuid6.uuid7())
                    await self._insert_message(
                        message=message_copy,
                        conn=conn,
                        minutes_in_future=minutes_in_future)

                    self._logger.debug(
                        "Message %s@%s has been deferred by %s minutes",
                        message.message_type, message_copy.queue_name, minutes_in_future)
            except Exception as ex:
                self._logger.exception(ex)
                raise RuntimeError("Failed to defer the message!") from ex

        return True

    @staticmethod
    def get_registration_map_key(queue_name, message_type):
        return f'{message_type}@{queue_name}'

    async def build_registration_map(self, conn: asyncpg.connection.Connection | None = None):
        """Reload the registration cache, on `conn` when given, otherwise on a pool connection."""
        stmt = """SELECT *
                FROM pgbus.registration"""
        if conn is None:
            async with self.connection() as pooled:
                rows = await pooled.fetch(stmt)
        else:
            rows = await conn.fetch(stmt)
        for row in rows:
            reg = PgBusRegistration(**row)
            key = self.get_registration_map_key(reg.queue_name, reg.message_type)
            self.registration_map[key] = reg
        self._logger.debug(f'Loaded {len(rows)} registered queues.')

    @staticmethod
    async def _lock_payload(queue_name: str, message_type: str, payload: str,
                            conn: asyncpg.connection.Connection) -> None:
        """Make concurrent senders of one payload take turns until the surrounding transaction ends.

        The next sender's duplicate check then sees the row this one inserted. chr(1) separates the parts;
        Postgres rejects chr(0).
        """
        await conn.execute(
            """SELECT pg_advisory_xact_lock(
                hashtextextended($1::TEXT || chr(1) || $2::TEXT || chr(1) || $3::TEXT, 0))""",
            queue_name, message_type, payload)

    async def _find_duplicates(self,
                               queue_name: str,
                               payload: str,
                               message_type: str,
                               conn: asyncpg.connection.Connection,
                               for_deferral: bool) -> bool:
        self._logger.debug('Checking for active duplicated entries...')
        defer_time_check = ''
        if for_deferral:
            defer_time_check = ' AND scheduled_at > STATEMENT_TIMESTAMP()'

        stmt = f"""SELECT 1
                    FROM pgbus.message
                    WHERE queue_name = $1
                    AND payload = $2
                    AND message_type = $3 {defer_time_check}
                    LIMIT 1"""
        row = await conn.fetchrow(stmt, queue_name, payload, message_type)
        return row is not None
