"""The PgBus exception hierarchy. Every exception the library raises on purpose derives from PgBusError."""

from __future__ import annotations


class PgBusError(Exception):
    """Base class of every PgBus exception."""


class NoRetry(PgBusError):
    """Raised by a handler to dead-letter its message right away, without further attempts.

    Works for in-process and sub-process handlers alike.
    """


class RegistrationNotFound(PgBusError, LookupError):
    """No row in pgbus.registration matches the (queue_name, message_type) pair."""

    def __init__(self, queue_name: str | None, message_type: str | None):
        self.queue_name = queue_name
        self.message_type = message_type
        super().__init__(f"{message_type}@{queue_name} is not registered in pgbus.registration")


class DuplicateMessage(PgBusError):
    """A message with the same payload is already queued for the registration (send(..., raise_on_duplicate=True))."""

    def __init__(self, queue_name: str, message_type: str):
        self.queue_name = queue_name
        self.message_type = message_type
        super().__init__(f"A message with the same payload is already queued for {message_type}@{queue_name}")


class HandlerLoadError(PgBusError):
    """Registry.from_database() could not use the handler_name of a pgbus.registration row."""

    def __init__(self, queue_name: str, message_type: str, handler_name: str | None, reason: str):
        self.queue_name = queue_name
        self.message_type = message_type
        self.handler_name = handler_name
        super().__init__(f"Registration {message_type}@{queue_name} (handler_name {handler_name!r}): {reason}")


class HandlerTimeout(PgBusError, TimeoutError):
    """A handler attempt exceeded its time limit (HostSettings.handler_timeout_seconds)."""


class PoolAcquireTimeout(PgBusError, TimeoutError):
    """No connection became free in the PgBus pool within the acquire timeout."""


class SchemaVersionMismatch(PgBusError):
    """The database schema is missing or at a version this release of PgBus does not support."""


class SubProcessHandlerError(PgBusError):
    """A sub-process handler failed: it raised, or its process died.

    `exception_type`, `child_message` and `child_traceback` describe what the child raised; `exit_code` is set
    when the process ended without reporting a result (killed, crashed, os._exit()).
    """

    def __init__(
        self,
        message: str,
        *,
        exception_type: str | None = None,
        child_message: str | None = None,
        child_traceback: str | None = None,
        exit_code: int | None = None,
    ):
        self.exception_type = exception_type
        self.child_message = child_message
        self.child_traceback = child_traceback
        self.exit_code = exit_code
        super().__init__(message)
