"""PgBus: a lightweight message bus on PostgreSQL LISTEN/NOTIFY.

The classes PgBus, PgBusHost, PgBusHandlerContext and PgBusSubProcessFork live in modules of the same names and
are not re-exported here: that would replace the module behind `infsystems.pgbus.PgBus` with the class and break
`from infsystems.pgbus import PgBus` and `import infsystems.pgbus.PgBus as m`, which give the module since 0.1.0.
Import them with `from infsystems.pgbus.PgBus import PgBus` and so on.
"""
from infsystems.pgbus.BaseBus import BasePgBus
from infsystems.pgbus.bus_model import (HandlerTimeoutError, NoRetryException, PgBusHostSettings, PgBusMessage,
                                        PgBusRegistration, PoolAcquireTimeoutError)

__version__ = "0.1.1"

__all__ = [
    "BasePgBus", "HandlerTimeoutError", "NoRetryException", "PgBusHostSettings", "PgBusMessage",
    "PgBusRegistration", "PoolAcquireTimeoutError", "__version__",
]
