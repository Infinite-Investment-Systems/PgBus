from typing import Any
from infsystems.pgbus.bus_model import PgBusHostSettings, PgBusMessage
from infsystems.pgbus.BaseBus import BasePgBus
import asyncpg

__all__ = [
    "BasePgBus", "PgBusHandlerContext", "PgBusHostSettings", "PgBusMessage",
    # `import *` gave these too in 0.1.0, which had no __all__, and consumers rely on it.
    "Any", "asyncpg",
]


class PgBusHandlerContext:
    """
    An instance of this class will be created and sent to messaging processing functions, so that they can
    access the same pg connection and same bus instance, in case of in-proc handlers.
    for processing functions that needs to be run in a new process (run_as_subprocess), since we can't
    serialize those objects, new instances will be created. In this case, you can't rely on transaction consistency.
    """

    def __init__(self,
                 bus: BasePgBus|None = None,
                 setting: PgBusHostSettings|None = None,
                 shared_pg_connection: asyncpg.connection.Connection|None = None,
                 context_object_in_proc: Any|None = None,
                 container: Any|None = None):
        self.bus: BasePgBus|None = bus
        self.setting: PgBusHostSettings|None = setting
        self.shared_pg_connection = shared_pg_connection
        self.context_object_in_proc = context_object_in_proc
        self.container: Any|None = container

    def _require_bus(self) -> BasePgBus:
        if self.bus is None:
            raise RuntimeError('This context has no bus (sub-process handlers get none); '
                               'create a PgBus inside the handler instead.')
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

    async def defer(self, message: PgBusMessage, minutes_in_future: int,
                    conn: asyncpg.connection.Connection | None = None) -> bool:
        """bus.defer() on the shared connection unless `conn` is given."""
        return await self._require_bus().defer(message=message, minutes_in_future=minutes_in_future,
                                               conn=conn or self.shared_pg_connection)
