"""The context object every handler receives."""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

import asyncpg

from pgbus.models import HostSettings, Message

if TYPE_CHECKING:
    from pgbus.bus import Bus


class HandlerContext:
    """What a handler gets besides its message.

    In-process handlers get the host's bus and the worker's connection (`shared_pg_connection`), whose
    transaction also dequeues the message. Sub-process handlers get neither (they cannot be pickled), so their
    work is not part of that transaction.
    """

    def __init__(self,
                 bus: Bus | None = None,
                 setting: HostSettings | None = None,
                 shared_pg_connection: asyncpg.connection.Connection | None = None,
                 context_object_in_proc: Any | None = None):
        self.bus: Bus | None = bus
        self.setting: HostSettings | None = setting
        self.shared_pg_connection = shared_pg_connection
        self.context_object_in_proc = context_object_in_proc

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
                                              conn=conn or self.shared_pg_connection)

    async def publish(self, topic_name: str, payload: str, priority: int = 0,
                      correlation_key: str | None = None,
                      conn: asyncpg.connection.Connection | None = None) -> None:
        """bus.publish() on the shared connection unless `conn` is given."""
        await self._require_bus().publish(topic_name=topic_name, payload=payload, priority=priority,
                                          correlation_key=correlation_key,
                                          conn=conn or self.shared_pg_connection)

    async def defer(self, message: Message, minutes_in_future: int,
                    conn: asyncpg.connection.Connection | None = None) -> bool:
        """bus.defer() on the shared connection unless `conn` is given."""
        return await self._require_bus().defer(message=message, minutes_in_future=minutes_in_future,
                                               conn=conn or self.shared_pg_connection)
