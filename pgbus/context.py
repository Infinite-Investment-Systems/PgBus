"""The context object every handler receives."""

from __future__ import annotations

import asyncio
import contextlib
import datetime
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any

import asyncpg

from pgbus.models import HostSettings, Message

if TYPE_CHECKING:
    from pgbus.bus import Bus


class HandlerContext:
    """What a handler gets besides its message.

    Attributes:
        bus: The host's Bus (None in a sub-process).
        settings: The host's HostSettings.
        connection: In transactional mode, the worker's connection, whose open transaction also dequeues the
            message: writes made through it commit or roll back together with the message. None in leased
            mode and in a sub-process, where no transaction is held while the handler runs.
        state: The object passed to Host(state=...), for sharing application objects with in-process
            handlers. In a sub-process, the value the process pool's initializer returned in that worker
            (HostSettings.subprocess_initializer), or None without one.

    send(), publish() and defer() go through the worker's own connection whenever there is one, so a handler
    never needs a second pool connection (which can deadlock a fully used pool). In transactional mode the
    new messages then commit together with the handled one.
    """

    def __init__(
        self,
        bus: Bus | None = None,
        settings: HostSettings | None = None,
        connection: asyncpg.connection.Connection | None = None,
        state: Any | None = None,
        *,
        idle_connection: asyncpg.connection.Connection | None = None,
        idle_connection_lock: asyncio.Lock | None = None,
    ):
        self.bus: Bus | None = bus
        self.settings: HostSettings | None = settings
        self.connection = connection
        self.state = state
        # Leased mode: the worker's connection, outside any transaction and shared with the lease renewal.
        self._idle_connection = idle_connection
        self._idle_connection_lock = idle_connection_lock

    def __getstate__(self) -> dict[str, Any]:
        # A sub-process gets the settings only: connections, the bus and the state cannot cross the boundary.
        return {"settings": self.settings}

    def __setstate__(self, state: dict[str, Any]) -> None:
        HandlerContext.__init__(self, settings=state["settings"])

    def _require_bus(self) -> Bus:
        if self.bus is None:
            raise RuntimeError(
                "This context has no bus (sub-process handlers get none); create a Bus inside the handler instead."
            )
        return self.bus

    @contextlib.asynccontextmanager
    async def _connection_for(
        self, conn: asyncpg.connection.Connection | None
    ) -> AsyncIterator[asyncpg.connection.Connection | None]:
        if conn is not None:
            yield conn
        elif self.connection is not None:
            yield self.connection
        elif self._idle_connection is not None:
            assert self._idle_connection_lock is not None  # the host passes both or neither
            async with self._idle_connection_lock:
                yield self._idle_connection
        else:
            yield None  # the bus borrows a pool connection

    async def send(
        self,
        queue_name: str,
        message_type: str,
        payload: str,
        priority: int = 0,
        correlation_key: str | None = None,
        conn: asyncpg.connection.Connection | None = None,
    ) -> bool:
        """bus.send() on the worker's connection unless `conn` is given."""
        bus = self._require_bus()
        async with self._connection_for(conn) as c:
            return await bus.send(
                queue_name=queue_name,
                message_type=message_type,
                payload=payload,
                priority=priority,
                correlation_key=correlation_key,
                conn=c,
            )

    async def publish(
        self,
        topic_name: str,
        payload: str,
        priority: int = 0,
        correlation_key: str | None = None,
        conn: asyncpg.connection.Connection | None = None,
    ) -> int:
        """bus.publish() on the worker's connection unless `conn` is given."""
        bus = self._require_bus()
        async with self._connection_for(conn) as c:
            return await bus.publish(
                topic_name=topic_name, payload=payload, priority=priority, correlation_key=correlation_key, conn=c
            )

    async def defer(
        self, message: Message, delay: datetime.timedelta | float, conn: asyncpg.connection.Connection | None = None
    ) -> bool:
        """bus.defer() on the worker's connection unless `conn` is given."""
        bus = self._require_bus()
        async with self._connection_for(conn) as c:
            return await bus.defer(message=message, delay=delay, conn=c)

    async def schedule(
        self, message: Message, at: datetime.datetime, conn: asyncpg.connection.Connection | None = None
    ) -> bool:
        """bus.schedule() on the worker's connection unless `conn` is given."""
        bus = self._require_bus()
        async with self._connection_for(conn) as c:
            return await bus.schedule(message=message, at=at, conn=c)
