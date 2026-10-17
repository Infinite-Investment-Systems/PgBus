"""Structured logging: the message being handled, as attributes of every log record.

While a host handles a message, these LogRecord attributes are set on records that pass a context filter:

    message_key, queue_name, message_type, correlation_key, attempt

(None outside message handling), so JSON formatters pick them up without parsing text, and format strings can
use them:

    handler = logging.StreamHandler()
    pgbus.logging.install_context_filter(handler)
    handler.setFormatter(logging.Formatter(
        "%(asctime)s %(levelname)s %(name)s [%(queue_name)s %(message_key)s #%(attempt)s] %(message)s"))

The host installs the filter on its own logger and on the pgbus.bus and pgbus.process_pool loggers. A filter
on a logger only sees records logged on that very logger, so to give the same fields to your handlers' own log
lines (and to every other record), install it on your logging *handler* instead, as above.
"""

from __future__ import annotations

import contextvars
import logging
from typing import Any

FIELDS = ("message_key", "queue_name", "message_type", "correlation_key", "attempt")

_context: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar("pgbus_log_context", default=None)


class ContextFilter(logging.Filter):
    """Copies the context of the message being handled onto each record; never drops a record.

    Attributes a record already has (passed with `extra=`, or set in a sub-process) are kept.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        context = _context.get() or {}
        for field in FIELDS:
            if not hasattr(record, field):
                setattr(record, field, context.get(field))
        return True


def install_context_filter(target: logging.Logger | logging.Handler | str | None = None) -> ContextFilter:
    """Add a ContextFilter to a logger or handler (a logger name, or the "pgbus" logger when omitted).

    Installing twice is harmless: the existing filter is returned.
    """
    if target is None or isinstance(target, str):
        target = logging.getLogger(target or "pgbus")
    for existing in target.filters:
        if isinstance(existing, ContextFilter):
            return existing
    context_filter = ContextFilter()
    target.addFilter(context_filter)
    return context_filter


def bind_message(message: Any) -> contextvars.Token[dict[str, Any] | None]:
    """Make `message` (a pgbus.Message) the current context; undo with unbind(token)."""
    return _context.set(
        {
            "message_key": str(message.key) if message.key is not None else None,
            "queue_name": message.queue_name,
            "message_type": message.message_type,
            "correlation_key": message.correlation_key,
            "attempt": message.attempts,
        }
    )


def unbind(token: contextvars.Token[dict[str, Any] | None]) -> None:
    _context.reset(token)


def clear() -> None:
    """Forget the current message context (for a new task that inherited a copy of it)."""
    _context.set(None)


def current() -> dict[str, Any] | None:
    """The context of the message being handled, or None."""
    context = _context.get()
    return dict(context) if context is not None else None
