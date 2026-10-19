"""The code-side handler registry.

Handlers live in the host process, never in the database: pgbus.registration only stores routing metadata
(queue, message type, topic, flags, retry policy) and, for operators, each handler's dotted name, so nobody with
write access to that table can make a host run arbitrary code. Registry.from_database() is the one, opt-in,
exception, for deployments migrating from table-driven dispatch.
"""

from __future__ import annotations

import dataclasses
import importlib
import inspect
import sys
from collections.abc import Awaitable, Callable, Iterator, Sequence
from typing import Any, Literal

import asyncpg

from pgbus import schema
from pgbus.bus import REGISTRATION_CHANNEL
from pgbus.context import HandlerContext
from pgbus.exceptions import HandlerLoadError
from pgbus.models import HostSettings, Message, Registration

Handler = Callable[[HandlerContext, Message], Awaitable[None]]
Isolation = Literal["inproc", "pool", "fresh"]
ExecutionMode = Literal["transactional", "leased"]

ISOLATIONS = ("inproc", "pool", "fresh")
EXECUTION_MODES = ("transactional", "leased")


@dataclasses.dataclass(frozen=True)
class RetryPolicy:
    """How often a failing message is attempted and how long to wait in between.

    The wait after failed attempt n (1-based) is min(backoff_base_seconds * backoff_factor ** (n - 1),
    max_backoff_seconds). A field left at None takes the host's default (HostSettings).
    """

    max_attempts: int | None = None
    backoff_base_seconds: float | None = None
    backoff_factor: float | None = None
    max_backoff_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.max_attempts is not None and self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        for name in ("backoff_base_seconds", "max_backoff_seconds"):
            value = getattr(self, name)
            if value is not None and value < 0:
                raise ValueError(f"{name} must not be negative")
        if self.backoff_factor is not None and self.backoff_factor < 1:
            raise ValueError("backoff_factor must be at least 1")

    def resolve(self, defaults: HostSettings) -> RetryPolicy:
        """This policy with every unset field taken from the host's settings."""
        return RetryPolicy(
            max_attempts=self.max_attempts if self.max_attempts is not None else defaults.max_attempts,
            backoff_base_seconds=(
                self.backoff_base_seconds if self.backoff_base_seconds is not None else defaults.backoff_base_seconds
            ),
            backoff_factor=self.backoff_factor if self.backoff_factor is not None else defaults.backoff_factor,
            max_backoff_seconds=(
                self.max_backoff_seconds if self.max_backoff_seconds is not None else defaults.max_backoff_seconds
            ),
        )

    def backoff_seconds(self, failed_attempt: int) -> float:
        """The wait after failed attempt number `failed_attempt` (1-based) of a resolved policy."""
        if self.backoff_base_seconds is None or self.backoff_factor is None or self.max_backoff_seconds is None:
            raise ValueError("backoff_seconds() needs a resolved policy; call resolve() first")
        delay = self.backoff_base_seconds * self.backoff_factor ** (failed_attempt - 1)
        return min(delay, self.max_backoff_seconds)


@dataclasses.dataclass
class HandlerRegistration:
    """A handler bound to a (queue_name, message_type) pair, with the routing metadata stored in the database."""

    registration: Registration
    handler: Handler
    isolation: Isolation
    execution_mode: ExecutionMode
    lease_seconds: float | None = None

    @property
    def queue_name(self) -> str:
        return self.registration.queue_name

    @property
    def message_type(self) -> str:
        return self.registration.message_type

    @property
    def run_as_subprocess(self) -> bool:
        return self.isolation != "inproc"

    @property
    def retry_policy(self) -> RetryPolicy:
        r = self.registration
        return RetryPolicy(r.max_attempts, r.backoff_base_seconds, r.backoff_factor, r.max_backoff_seconds)


class Registry:
    """Maps (queue_name, message_type) to a handler.

    Register with `registry.register(...)` or the `@registry.handler(...)` decorator, then pass the registry
    to Host (or register on `host.register(...)` directly, which uses the host's own registry).
    """

    def __init__(self) -> None:
        self._entries: dict[tuple[str, str], HandlerRegistration] = {}
        # Set by from_database(): the handlers were chosen by pgbus.registration.handler_name, within these modules.
        self.loaded_from_database = False
        self.allowed_modules: tuple[str, ...] = ()

    @classmethod
    async def from_database(
        cls,
        conn: asyncpg.connection.Connection,
        *,
        allowed_modules: Sequence[str],
        handler_attr: str | None = None,
        queues: Sequence[str] | None = None,
        **defaults: Any,
    ) -> Registry:
        """Build a registry from the rows of pgbus.registration, importing each row's handler_name.

        For deployments migrating from table-driven dispatch, where the table named the code to run. Trust: with
        this loader, anyone who can write pgbus.registration.handler_name can make the host run any coroutine
        function inside `allowed_modules`. Prefer registering handlers in code; Host.start() logs a warning when
        its registry was built this way.

        Args:
            conn: A connection to the database, at the current schema version.
            allowed_modules: Module names. A handler_name is imported only from a module equal to one of them or
                inside one (prefix followed by a dot), and the function it names must be defined there.
            handler_attr: When set, handler_name names a module (or another object) and the handler is its
                attribute of this name, for example "run" for handler modules that each expose `async def run`.
                When None, handler_name is the handler's own dotted name (module.qualname).
            queues: Load only the rows of these queues (default: every row), e.g. when several services share
                one table.
            **defaults: isolation, execution_mode or lease_seconds for the registrations. Rows with
                run_as_subprocess get isolation "fresh" (a new process per message, as table-driven sub-process
                dispatch did) unless `isolation` says otherwise, e.g. isolation="pool"; rows without it run
                in-process whatever `isolation` says.

        Raises HandlerLoadError, naming the row, for a NULL handler_name, one outside `allowed_modules`, one that
        cannot be imported, or one that is not an async function.
        """
        unknown = set(defaults) - {"isolation", "execution_mode", "lease_seconds"}
        if unknown:
            raise TypeError(
                f"from_database() takes isolation, execution_mode and lease_seconds as defaults, not "
                f"{', '.join(sorted(unknown))}; the other options come from the table"
            )
        allowed = tuple(m.strip() for m in allowed_modules if m and m.strip())
        if not allowed:
            raise ValueError("allowed_modules must name at least one module")
        subprocess_isolation = defaults.pop("isolation", "fresh")
        if subprocess_isolation not in ("pool", "fresh"):
            raise ValueError(
                f'isolation for run_as_subprocess rows must be "pool" or "fresh", not {subprocess_isolation!r}'
            )

        await schema.check(conn)
        rows = await conn.fetch(
            """SELECT queue_name, message_type, topic_name, description, run_as_subprocess, prevent_duplication,
                      keep_log, max_attempts, backoff_base_seconds, backoff_factor, max_backoff_seconds, handler_name
               FROM pgbus.registration
               WHERE $1::text[] IS NULL OR queue_name = ANY($1::text[])
               ORDER BY queue_name, message_type""",
            list(queues) if queues is not None else None,
        )
        registry = cls()
        registry.loaded_from_database = True
        registry.allowed_modules = allowed
        for row in rows:
            handler = _load_handler(row, allowed, handler_attr)
            registry.register(
                row["queue_name"],
                row["message_type"],
                handler,
                topic_name=row["topic_name"],
                prevent_duplication=row["prevent_duplication"],
                keep_log=row["keep_log"],
                retry_policy=RetryPolicy(
                    row["max_attempts"], row["backoff_base_seconds"], row["backoff_factor"], row["max_backoff_seconds"]
                ),
                isolation=subprocess_isolation if row["run_as_subprocess"] else "inproc",
                description=row["description"],
                **defaults,
            )
        return registry

    def register(
        self,
        queue_name: str,
        message_type: str,
        handler: Handler,
        *,
        topic_name: str | None = None,
        run_as_subprocess: bool = False,
        prevent_duplication: bool = True,
        keep_log: bool = False,
        retry_policy: RetryPolicy | None = None,
        isolation: Isolation = "inproc",
        execution_mode: ExecutionMode | None = None,
        lease_seconds: float | None = None,
        description: str | None = None,
    ) -> HandlerRegistration:
        """Register `handler` for `message_type` messages on `queue_name`.

        Args:
            handler: `async def handler(context: HandlerContext, message: Message) -> None`.
            topic_name: Subscribe the queue to this topic, so Bus.publish(topic_name, ...) reaches it.
            run_as_subprocess: Shorthand for isolation="pool".
            prevent_duplication: Drop a send whose payload is already queued for the same queue and type.
            keep_log: Write a pgbus.message_log row for every processed or dead-lettered message.
            retry_policy: Attempts and back-off; unset fields take the host's defaults.
            isolation: "inproc" (default) runs the handler in the host process; "pool" in a recycled worker
                process; "fresh" in a new process per message.
            execution_mode: "transactional" (the default in-process) runs the handler inside the transaction
                that dequeues the message; "leased" (required, and the default, for sub-process handlers)
                claims the message with a lease and runs the handler with no transaction open.
            lease_seconds: Lease length for leased mode; None takes HostSettings.lease_seconds.
            description: Free text stored in pgbus.registration.
        """
        if not queue_name or len(queue_name) > 60:
            raise ValueError("queue_name must be 1 to 60 characters long")
        if queue_name == REGISTRATION_CHANNEL:
            raise ValueError(f"{REGISTRATION_CHANNEL} is reserved for registration change notifications")
        if not message_type or len(message_type) > 128:
            raise ValueError("message_type must be 1 to 128 characters long")
        if topic_name is not None and len(topic_name) > 60:
            raise ValueError("topic_name must be at most 60 characters long")
        if isolation not in ISOLATIONS:
            raise ValueError(f"isolation must be one of {ISOLATIONS}, not {isolation!r}")
        if run_as_subprocess and isolation == "inproc":
            isolation = "pool"
        in_subprocess = isolation != "inproc"
        if execution_mode is None:
            execution_mode = "leased" if in_subprocess else "transactional"
        if execution_mode not in EXECUTION_MODES:
            raise ValueError(f"execution_mode must be one of {EXECUTION_MODES}, not {execution_mode!r}")
        if in_subprocess and execution_mode != "leased":
            raise ValueError("Sub-process handlers always run in leased mode: they cannot share the transaction")
        if lease_seconds is not None and lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if not inspect.iscoroutinefunction(handler):
            raise TypeError(f"{handler!r} is not an async function; handlers are `async def handler(context, message)`")

        key = (queue_name, message_type)
        if key in self._entries:
            raise ValueError(f"{message_type}@{queue_name} already has a handler")
        policy = retry_policy or RetryPolicy()
        entry = HandlerRegistration(
            registration=Registration(
                queue_name=queue_name,
                message_type=message_type,
                topic_name=topic_name,
                description=description,
                handler_name=handler_name(handler),
                run_as_subprocess=in_subprocess,
                prevent_duplication=prevent_duplication,
                keep_log=keep_log,
                max_attempts=policy.max_attempts,
                backoff_base_seconds=policy.backoff_base_seconds,
                backoff_factor=policy.backoff_factor,
                max_backoff_seconds=policy.max_backoff_seconds,
            ),
            handler=handler,
            isolation=isolation,
            execution_mode=execution_mode,
            lease_seconds=lease_seconds,
        )
        self._entries[key] = entry
        return entry

    def handler(self, queue_name: str, message_type: str, **options: Any) -> Callable[[Handler], Handler]:
        """Decorator form of register(): `@registry.handler("queue", "type", keep_log=True)`."""

        def decorate(fn: Handler) -> Handler:
            self.register(queue_name, message_type, fn, **options)
            return fn

        return decorate

    def get(self, queue_name: str, message_type: str) -> HandlerRegistration | None:
        return self._entries.get((queue_name, message_type))

    def queues(self) -> list[str]:
        """Queue names in registration order, without duplicates."""
        return list(dict.fromkeys(q for q, _ in self._entries))

    def for_queue(self, queue_name: str) -> list[HandlerRegistration]:
        return [e for (q, _), e in self._entries.items() if q == queue_name]

    def __iter__(self) -> Iterator[HandlerRegistration]:
        return iter(list(self._entries.values()))

    def __len__(self) -> int:
        return len(self._entries)

    def validate(self) -> None:
        """Check what can only be checked once the handler modules are fully imported (Host.start calls it)."""
        for entry in self:
            if entry.run_as_subprocess:
                _check_importable(entry.handler)


def _in_modules(module: str, allowed: tuple[str, ...]) -> bool:
    return any(module == m or module.startswith(m + ".") for m in allowed)


def _load_handler(row: Any, allowed: tuple[str, ...], handler_attr: str | None) -> Handler:
    """Import the handler a pgbus.registration row names, within the allowed modules (see from_database)."""
    name: str | None = row["handler_name"]

    def fail(reason: str) -> HandlerLoadError:
        return HandlerLoadError(row["queue_name"], row["message_type"], name, reason)

    if not name or not name.strip():
        raise fail("handler_name is NULL or empty, so there is nothing to load")
    name = name.strip()
    if not _in_modules(name, allowed):
        raise fail(f"outside the allowed modules {list(allowed)}")
    # Find the longest importable module prefix inside the allowlist; the rest is an attribute path.
    parts = name.split(".")
    target: object = None
    for i in range(len(parts), 0, -1):
        module_name = ".".join(parts[:i])
        if not _in_modules(module_name, allowed):
            break  # never import a module outside the allowlist (its parent packages aside)
        try:
            target = importlib.import_module(module_name)
        except ModuleNotFoundError as ex:
            if ex.name is not None and (module_name == ex.name or module_name.startswith(ex.name + ".")):
                continue  # this prefix is not a module: try a shorter one
            raise fail(f"importing {module_name} failed: {ex!r}") from ex
        except Exception as ex:
            raise fail(f"importing {module_name} failed: {ex!r}") from ex
        for attr in parts[i:]:
            target = getattr(target, attr, None)
            if target is None:
                raise fail(f"{module_name} has no attribute {'.'.join(parts[i:])}")
        break
    else:
        raise fail("no module of that name can be imported")
    if target is None:
        raise fail("no module of that name inside the allowed modules can be imported")
    if handler_attr is not None:
        handler = getattr(target, handler_attr, None)
        if handler is None:
            raise fail(f"it has no attribute {handler_attr!r}")
        target = handler
    if not inspect.iscoroutinefunction(target):
        raise fail(f"{target!r} is not an async function")
    module = getattr(target, "__module__", None) or ""
    if not _in_modules(module, allowed):
        raise fail(f"the function is defined in {module}, outside the allowed modules {list(allowed)}")
    handler_fn: Handler = target
    return handler_fn


def handler_name(handler: Handler) -> str:
    """The dotted name stored in pgbus.registration.handler_name: module.qualname, truncated to the column's 255."""
    return f"{handler.__module__}.{handler.__qualname__}"[:255]


def _check_importable(handler: Callable[..., Any], what: str = "Sub-process handler") -> None:
    # The child process finds the handler by module and qualified name (pickle), so it must be reachable there.
    target: object = sys.modules.get(handler.__module__)
    for part in handler.__qualname__.split("."):
        target = getattr(target, part, None)
    if target is not handler:
        raise TypeError(
            f"{what} {handler.__qualname__} must be a module-level function, "
            f"importable as {handler.__module__}.{handler.__qualname__}"
        )


def resolve_subprocess_hook(hook: str | Callable[..., Any], what: str) -> Callable[..., Any]:
    """A process pool hook given as a callable or a dotted path (module.function), checked like sub-process
    handlers: a module-level function the worker process can import."""
    if isinstance(hook, str):
        parts = hook.strip().split(".")
        target: object = None
        for i in range(len(parts) - 1, 0, -1):
            module_name = ".".join(parts[:i])
            try:
                target = importlib.import_module(module_name)
            except ModuleNotFoundError as ex:
                if ex.name is not None and (module_name == ex.name or module_name.startswith(ex.name + ".")):
                    continue
                raise
            for attr in parts[i:]:
                target = getattr(target, attr, None)
            break
        if not callable(target):
            raise ValueError(f"{what} {hook!r} does not name a function (module.function)")
        hook = target
    if not callable(hook):
        raise TypeError(f"{what} must be a callable or a dotted path, not {hook!r}")
    _check_importable(hook, what)
    return hook
