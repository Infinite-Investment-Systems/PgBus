"""The context object every handler receives."""
from __future__ import annotations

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
            handlers (None in a sub-process).
    """

    def __init__(self,
                 bus: Bus | None = None,
                 settings: HostSettings | None = None,
                 connection: asyncpg.connection.Connection | None = None,
                 state: Any | None = None):
        self.bus: Bus | None = bus
        self.settings: HostSettings | None = settings
        self.connection = connection
        self.state = state

    def _require_bus(self) -> Bus:
        if self.bus is None:
            raise RuntimeError('This context has no bus (sub-process handlers get none); '
                               'create a Bus inside the handler instead.')
        return self.bus

    async def send(self, queue_name: str, message_type: str, payload: str, priority: int = 0,
                   correlation_key: str | None = None,
                   conn: asyncpg.connection.Connection | None = None) -> bool:
        """bus.send() on the shared connection unless `conn` is given.

        In-process, the message then commits atomically with the handler's message, and the handler never
        needs a second pool connection (which can deadlock a fully used pool).
        """
        return await self._require_bus().send(queue_name=queue_name, message_type=message_type, payload=payload,
                                              priority=priority, correlation_key=correlation_key,
                                              conn=conn or self.connection)

    async def publish(self, topic_name: str, payload: str, priority: int = 0,
                      correlation_key: str | None = None,
                      conn: asyncpg.connection.Connection | None = None) -> None:
        """bus.publish() on the shared connection unless `conn` is given."""
        await self._require_bus().publish(topic_name=topic_name, payload=payload, priority=priority,
                                          correlation_key=correlation_key,
                                          conn=conn or self.connection)

    async def defer(self, message: Message, minutes_in_future: int,
                    conn: asyncpg.connection.Connection | None = None) -> bool:
        """bus.defer() on the shared connection unless `conn` is given."""
        return await self._require_bus().defer(message=message, minutes_in_future=minutes_in_future,
                                               conn=conn or self.connection)
