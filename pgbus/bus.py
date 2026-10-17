"""The producer side: send commands, publish events, defer messages."""

from __future__ import annotations

import asyncio
import contextlib
import datetime
import enum
import hashlib
import logging
import uuid
import weakref
from collections.abc import AsyncIterator, Iterable
from types import TracebackType
from typing import Literal, overload

import asyncpg
import uuid6

from pgbus import schema
from pgbus.exceptions import DuplicateMessage, PoolAcquireTimeout, RegistrationNotFound
from pgbus.listener import ListenPolicy, NotificationListener, NotificationOrTimeout
from pgbus.metrics import Metrics, NullMetrics, emit
from pgbus.models import Message, Registration


class _Default(enum.Enum):
    """Sentinel for "use the bus's acquire_timeout" (None already means no timeout)."""

    TOKEN = 0


_DEFAULT = _Default.TOKEN

NotifyMode = Literal["after_commit", "debounced", "off"]
NOTIFY_MODES = ("after_commit", "debounced", "off")

# Registration changes (register, unregister, activate) are announced on this channel after they commit, so
# producers drop their registration cache and hosts reload their flags. No queue may have this name.
REGISTRATION_CHANNEL = "pgbus_registration_changed"

logger = logging.getLogger(__name__)


def payload_hash(payload: str) -> bytes:
    """sha256 of the UTF-8 payload: what duplicate prevention compares."""
    return hashlib.sha256(payload.encode("utf-8")).digest()


def _raw_connection(conn: asyncpg.connection.Connection) -> asyncpg.connection.Connection:
    """The asyncpg Connection behind a pool proxy (proxies cannot be weakly referenced)."""
    return getattr(conn, "_con", None) or conn


class Bus:
    """Producer API on top of an asyncpg pool.

    Every method takes an optional `conn`. Without it the bus borrows a pool connection for the call. With
    it the work runs on that connection, so the new message commits or rolls back with the caller's
    transaction (and, inside a handler, with the handler's own message).

    Notifications: hosts are woken by one NOTIFY per queue, sent with an empty payload after the inserting
    transaction has committed, in a separate tiny transaction with synchronous_commit off, so the database-wide
    NOTIFY commit lock is never held across a real commit. When PgBus owns the transaction (no conn=, or a
    conn= outside any transaction) it does this itself. When the caller's transaction is open on conn=, the
    queues are remembered on the connection and the caller sends them with `await
    bus.flush_notifications(conn)` after COMMIT; forgetting it only costs latency, because hosts poll.
    """

    def __init__(
        self,
        pg_pool: asyncpg.Pool,
        acquire_timeout: float | None = 30,
        *,
        notify_mode: NotifyMode = "after_commit",
        notify_debounce_ms: float = 50,
        registration_ttl_seconds: float = 60,
        dsn: str | None = None,
        metrics: Metrics | None = None,
    ):
        """
        Args:
            pg_pool: The asyncpg pool used whenever a call is made without conn=.
            acquire_timeout: Seconds to wait for a free pool connection before raising PoolAcquireTimeout;
                             None waits forever.
            notify_mode: "after_commit" (default): one NOTIFY per queue after each commit. "debounced": at
                         most one NOTIFY per queue every notify_debounce_ms in this process, with a trailing
                         one so the last message of a burst is announced. "off": never notify; hosts find
                         messages by polling.
            notify_debounce_ms: The window of "debounced" mode.
            registration_ttl_seconds: How long the registration cache is trusted before it is reloaded.
            dsn: When given, the bus also LISTENs on pgbus_registration_changed (on its own connection, opened
                 on the first registration lookup) and drops its cache as soon as a registration changes.
                 Without it, changes are seen within registration_ttl_seconds. from_connection_string()
                 passes its connection string.
            metrics: Instrumentation hooks (see pgbus.metrics); NullMetrics() when omitted. A Host without
                     metrics of its own uses these.
        """
        if notify_mode not in NOTIFY_MODES:
            raise ValueError(f"notify_mode must be one of {NOTIFY_MODES}, not {notify_mode!r}")
        if notify_debounce_ms < 0:
            raise ValueError("notify_debounce_ms must not be negative")
        self.pool = pg_pool
        self.metrics: Metrics = metrics if metrics is not None else NullMetrics()
        self.acquire_timeout = acquire_timeout
        self.notify_mode: NotifyMode = notify_mode
        self.notify_debounce_ms = notify_debounce_ms
        if registration_ttl_seconds < 0:
            raise ValueError("registration_ttl_seconds must not be negative")
        self.registration_ttl_seconds = registration_ttl_seconds
        self._dsn = dsn
        self._registrations: dict[tuple[str, str], Registration] = {}
        self._registrations_loaded_at: float | None = None
        self._watch_task: asyncio.Task[None] | None = None
        self._schema_checked = False
        # Queues touched by sends inside a transaction PgBus does not own, per connection.
        self._pending: weakref.WeakKeyDictionary[asyncpg.connection.Connection, set[str]] = weakref.WeakKeyDictionary()
        # Debounced mode: when each queue was last notified, and the trailing notifications still to send.
        self._last_notified: dict[str, float] = {}
        self._trailing: dict[str, float] = {}
        self._trailing_task: asyncio.Task[None] | None = None

    @classmethod
    async def from_connection_string(
        cls,
        connection_string: str,
        pool_name: str = "PgBus-Pool",
        min_pool_size: int = 1,
        max_pool_size: int = 10,
        acquire_timeout: float | None = 30,
        check_schema: bool = True,
        notify_mode: NotifyMode = "after_commit",
        notify_debounce_ms: float = 50,
        registration_ttl_seconds: float = 60,
        watch_registrations: bool = False,
        metrics: Metrics | None = None,
    ) -> Bus:
        """Create a Bus with its own pool.

        Args:
            connection_string: Postgres connection string, in any format asyncpg accepts.
            pool_name: application_name of the pool's connections.
            min_pool_size: Minimum number of connections in the pool.
            max_pool_size: Maximum number of connections in the pool.
            acquire_timeout: Seconds to wait for a free pool connection; None waits forever.
            check_schema: Raise SchemaVersionMismatch right away when the database schema is not the version
                          this release needs (otherwise the first registration lookup checks it).
            notify_mode, notify_debounce_ms, registration_ttl_seconds, metrics: See Bus().
            watch_registrations: Also LISTEN for registration changes, on one more dedicated connection to the
                                 same database (it must not go through PgBouncer's transaction mode), and drop
                                 the cache as soon as one is announced. Off by default: the cache then follows
                                 changes within registration_ttl_seconds. Turn it on when a producer must see
                                 an unregister or a duplicate-prevention change at once.
        """
        pool = await asyncpg.create_pool(
            connection_string,
            statement_cache_size=0,
            server_settings={"application_name": pool_name},
            min_size=min_pool_size,
            max_size=max_pool_size,
        )
        bus = cls(
            pg_pool=pool,
            acquire_timeout=acquire_timeout,
            notify_mode=notify_mode,
            notify_debounce_ms=notify_debounce_ms,
            registration_ttl_seconds=registration_ttl_seconds,
            dsn=connection_string if watch_registrations else None,
            metrics=metrics,
        )
        if check_schema:
            try:
                await bus.check_schema()
            except BaseException:
                await pool.close()
                raise
        return bus

    async def close(self) -> None:
        """Stop watching registrations, send any trailing debounced notifications, then close the pool."""
        watch = self._watch_task
        if watch is not None and not watch.done():
            watch.cancel()
            await asyncio.wait({watch})
        task = self._trailing_task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.wait({task})
        if self._trailing:
            queues, self._trailing = list(self._trailing), {}
            with contextlib.suppress(Exception):
                async with self.connection() as conn:
                    await self._notify_now(conn, queues)
        await self.pool.close()

    async def __aenter__(self) -> Bus:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.close()

    async def check_schema(self, conn: asyncpg.connection.Connection | None = None) -> None:
        """Raise SchemaVersionMismatch unless the database schema is the version this release needs."""
        async with self._use(conn) as conn:
            await schema.check(conn)
        self._schema_checked = True

    async def acquire(self, timeout: float | None | _Default = _DEFAULT) -> asyncpg.connection.Connection:
        """Acquire a pool connection, raising PoolAcquireTimeout instead of waiting forever."""
        if timeout is _DEFAULT:
            timeout = self.acquire_timeout
        try:
            return await self.pool.acquire(timeout=timeout)
        except asyncio.TimeoutError as ex:
            raise PoolAcquireTimeout(
                f"No connection became free in the PgBus pool within {timeout} s "
                f"(max_size={self.pool.get_max_size()}). Every connection is probably held: each host worker "
                f"keeps one for as long as it runs, so a handler that calls the bus without conn= needs a "
                f"second one. Use context.send/publish/defer, or enlarge the pool."
            ) from ex

    @contextlib.asynccontextmanager
    async def connection(
        self, timeout: float | None | _Default = _DEFAULT
    ) -> AsyncIterator[asyncpg.connection.Connection]:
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

    # ----------------------------------------------------------------------------------------------------------
    # Notifications

    @contextlib.asynccontextmanager
    async def _transaction(self, conn: asyncpg.connection.Connection) -> AsyncIterator[None]:
        """A transaction on `conn`; when PgBus starts it (conn is in no transaction yet), notify after COMMIT."""
        owned = not conn.is_in_transaction()
        try:
            async with conn.transaction():
                yield
        except BaseException:
            if owned:
                self.discard_notifications(conn)
            raise
        if owned:
            await self.flush_notifications(conn)

    def _touch(self, conn: asyncpg.connection.Connection, queue_name: str) -> None:
        """Remember that a message for `queue_name` was inserted in the transaction open on `conn`."""
        self._pending.setdefault(_raw_connection(conn), set()).add(queue_name)

    def pending_notifications(self, conn: asyncpg.connection.Connection) -> frozenset[str]:
        """The queues remembered on `conn` for notification after its transaction commits."""
        return frozenset(self._pending.get(_raw_connection(conn), ()))

    def restore_notifications(self, conn: asyncpg.connection.Connection, queues: frozenset[str]) -> None:
        """Remember exactly `queues` on `conn` again, e.g. after rolling back to a savepoint taken when
        pending_notifications() returned them, so the rolled-back sends cause no notification."""
        if queues:
            self._pending[_raw_connection(conn)] = set(queues)
        else:
            self._pending.pop(_raw_connection(conn), None)

    def discard_notifications(self, conn: asyncpg.connection.Connection) -> None:
        """Forget the notifications remembered on `conn`, after its transaction rolled back."""
        self._pending.pop(_raw_connection(conn), None)

    async def flush_notifications(
        self, conn: asyncpg.connection.Connection, *, mode: NotifyMode | None = None, debounce_ms: float | None = None
    ) -> None:
        """Notify every queue that got a message in the transaction just committed on `conn`.

        Call it after committing a transaction in which you passed conn= to send/publish/defer/schedule:

            async with conn.transaction():
                await bus.send("q", "t", payload, conn=conn)
            await bus.flush_notifications(conn)

        `mode` and `debounce_ms` override the bus's notify_mode and notify_debounce_ms for this call.
        """
        if conn.is_in_transaction():
            raise RuntimeError("flush_notifications() must be called after the transaction has committed")
        queues = self._pending.pop(_raw_connection(conn), None)
        if not queues:
            return
        mode = mode or self.notify_mode
        if REGISTRATION_CHANNEL in queues:
            # Rare, and the cache depends on it: always sent at once, whatever the mode.
            queues.discard(REGISTRATION_CHANNEL)
            await self._notify_now(conn, [REGISTRATION_CHANNEL])
        if not queues or mode == "off":
            return
        if mode == "debounced":
            due = self._debounce(queues, self.notify_debounce_ms if debounce_ms is None else debounce_ms)
            if due:
                await self._notify_now(conn, due)
            return
        await self._notify_now(conn, queues)

    async def _notify_now(self, conn: asyncpg.connection.Connection, queues: Iterable[str]) -> None:
        # One statement, so one implicit transaction that only notifies: it has no data to flush, and with
        # synchronous_commit off it does not even wait for its commit record, so the NOTIFY lock is held
        # for microseconds. The payload is empty: hosts never read it.
        await conn.execute(
            "SELECT set_config('synchronous_commit', 'off', true), pg_notify(q, '') FROM unnest($1::text[]) q",
            sorted(queues),
        )
        logger.debug("Notified %s", ", ".join(sorted(queues)))
        for queue in queues:
            if queue != REGISTRATION_CHANNEL:
                emit(self.metrics, "notification_sent", queue)

    def _debounce(self, queues: set[str], window_ms: float) -> list[str]:
        """The queues to notify now; the others get one trailing notification at the end of their window."""
        loop = asyncio.get_running_loop()
        now = loop.time()
        window = window_ms / 1000
        due_now = []
        for queue in queues:
            if queue in self._trailing:
                continue  # already announced at the end of the current window
            last = self._last_notified.get(queue)
            if last is None or now - last >= window:
                due_now.append(queue)
                self._last_notified[queue] = now
            else:
                self._trailing[queue] = last + window
        if self._trailing and (self._trailing_task is None or self._trailing_task.done()):
            self._trailing_task = loop.create_task(self._send_trailing(), name="pgbus.bus.debounce")
        return due_now

    async def _send_trailing(self) -> None:
        loop = asyncio.get_running_loop()
        while self._trailing:
            await asyncio.sleep(max(0.0, min(self._trailing.values()) - loop.time()))
            now = loop.time()
            due = [q for q, when in self._trailing.items() if when <= now]
            for queue in due:
                del self._trailing[queue]
                self._last_notified[queue] = now
            if not due:
                continue
            try:
                async with self.connection() as conn:
                    await self._notify_now(conn, due)
            except Exception:
                # Hosts poll, so a lost notification costs latency only.
                logger.warning("Could not send debounced notifications for %s", due, exc_info=True)

    # ----------------------------------------------------------------------------------------------------------
    # Producing

    async def publish(
        self,
        topic_name: str,
        payload: str,
        priority: int = 0,
        correlation_key: str | None = None,
        conn: asyncpg.connection.Connection | None = None,
    ) -> int:
        """Publish an event: send a copy to every queue registered for `topic_name` (fan-out).

        Returns the number of queues that received a copy (a subscriber that prevents duplicates and already
        has the payload queued does not count). Without subscribers nothing is sent.
        """
        async with self._use(conn) as conn:
            subscribers = await self._subscribers(topic_name, conn)
            if not subscribers:
                logger.debug("There are no registered queues for topic %s", topic_name)
                emit(self.metrics, "message_published", topic_name, 0)
                return 0
            sent = 0
            async with self._transaction(conn):
                for reg in subscribers:
                    sent += await self.send(
                        queue_name=reg.queue_name,
                        message_type=reg.message_type,
                        payload=payload,
                        priority=priority,
                        correlation_key=correlation_key,
                        conn=conn,
                    )
            emit(self.metrics, "message_published", topic_name, sent)
            return sent

    async def _insert_message(
        self,
        message: Message,
        registration: Registration,
        conn: asyncpg.connection.Connection,
        delay_seconds: float = 0,
        at: datetime.datetime | None = None,
    ) -> bool:
        """Insert one message, due at `at` or `delay_seconds` from now; False when duplicate prevention dropped it."""
        key = await conn.fetchval(
            """INSERT INTO pgbus.message(key, queue_name, message_type, payload, payload_hash, deduplicate,
                                         priority, correlation_key, scheduled_at)
               VALUES($1, $2, $3, $4, $5, $6, $7, $8,
                      COALESCE($9::timestamptz, STATEMENT_TIMESTAMP() + $10 * interval '1 second'))
               ON CONFLICT (queue_name, message_type, payload_hash) WHERE deduplicate DO NOTHING
               RETURNING key""",
            message.key,
            message.queue_name,
            message.message_type,
            message.payload,
            payload_hash(message.payload),
            registration.prevent_duplication,
            message.priority,
            message.correlation_key,
            at,
            float(delay_seconds),
        )
        if key is None:
            logger.debug("An identical message is already queued for %s@%s", message.message_type, message.queue_name)
            return False
        # Wake the hosts once this commits; for a message due later, they arm a timer for when it is due.
        self._touch(conn, registration.queue_name)
        logger.debug("Message %s has been pushed to %s@%s", message.key, message.message_type, message.queue_name)
        return True

    async def _get_registration(
        self, queue_name: str, message_type: str, conn: asyncpg.connection.Connection | None = None
    ) -> Registration:
        key = (queue_name, message_type)
        fresh = await self._ensure_registrations(conn)
        if key not in self._registrations and not fresh:
            # Registered elsewhere since the cache was loaded: catch up once before giving up.
            await self.load_registrations(conn)
        if key not in self._registrations:
            raise RegistrationNotFound(queue_name, message_type)
        return self._registrations[key]

    async def _subscribers(self, topic_name: str, conn: asyncpg.connection.Connection) -> list[Registration]:
        fresh = await self._ensure_registrations(conn)
        found = [r for r in self._registrations.values() if r.topic_name == topic_name]
        if not found and not fresh:
            await self.load_registrations(conn)
            found = [r for r in self._registrations.values() if r.topic_name == topic_name]
        return sorted(found, key=lambda r: (r.queue_name, r.message_type))

    async def _ensure_registrations(self, conn: asyncpg.connection.Connection | None) -> bool:
        """Reload the cache when it is empty or older than the TTL; True when it was (re)loaded just now."""
        loaded_at = self._registrations_loaded_at
        if loaded_at is not None and asyncio.get_running_loop().time() - loaded_at <= self.registration_ttl_seconds:
            return False
        await self.load_registrations(conn)
        return True

    def invalidate_registrations(self) -> None:
        """Drop the registration cache; the next lookup reloads it."""
        self._registrations_loaded_at = None

    async def load_registrations(self, conn: asyncpg.connection.Connection | None = None) -> None:
        """Reload the registration cache, on `conn` when given, otherwise on a pool connection."""
        self._start_watching()
        loaded_at = asyncio.get_running_loop().time()
        async with self._use(conn) as conn:
            if not self._schema_checked:
                await self.check_schema(conn)
            rows = await conn.fetch("SELECT * FROM pgbus.registration")
        self._registrations = {(r["queue_name"], r["message_type"]): Registration(**r) for r in rows}
        self._registrations_loaded_at = loaded_at
        logger.debug("Loaded %d registrations", len(rows))

    def _start_watching(self) -> None:
        if self._dsn is None or (self._watch_task is not None and not self._watch_task.done()):
            return
        dsn = self._dsn

        async def connect() -> asyncpg.Connection:
            return await asyncpg.connect(
                dsn,
                statement_cache_size=0,
                timeout=5,
                command_timeout=10,
                server_settings={"application_name": "pgbus-registration-watch"},
            )

        async def on_change(_: NotificationOrTimeout) -> None:
            logger.debug("Registrations changed; dropping the cache")
            self.invalidate_registrations()

        self._watch_task = asyncio.get_running_loop().create_task(
            NotificationListener(connect).run(
                {REGISTRATION_CHANNEL: on_change},
                policy=ListenPolicy.LAST,
                notification_timeout=-1,
                keepalive_interval=30,
            ),
            name="pgbus.bus.registration-watch",
        )

    async def set_registration_active(
        self, queue_name: str, message_type: str, active: bool, conn: asyncpg.connection.Connection | None = None
    ) -> bool:
        """Pause (False) or resume (True) a registration; False when it does not exist.

        A paused registration still accepts messages; hosts stop pulling them until it is resumed.
        """
        async with self._use(conn) as conn:
            async with self._transaction(conn):
                found = await conn.fetchval(
                    """UPDATE pgbus.registration SET is_active = $3, updated_at = STATEMENT_TIMESTAMP()
                       WHERE queue_name = $1 AND message_type = $2 RETURNING TRUE""",
                    queue_name,
                    message_type,
                    active,
                )
                if found:
                    self.registrations_changed(conn)
        return bool(found)

    async def unregister(
        self, queue_name: str, message_type: str, conn: asyncpg.connection.Connection | None = None
    ) -> bool:
        """Delete a registration, so producers can no longer send that type to that queue; False when absent.

        Messages already queued stay and are still handled by hosts that have the handler.
        """
        async with self._use(conn) as conn:
            async with self._transaction(conn):
                found = await conn.fetchval(
                    "DELETE FROM pgbus.registration WHERE queue_name = $1 AND message_type = $2 RETURNING TRUE",
                    queue_name,
                    message_type,
                )
                if found:
                    self.registrations_changed(conn)
        return bool(found)

    def registrations_changed(self, conn: asyncpg.connection.Connection) -> None:
        """Announce, once the transaction on `conn` commits, that pgbus.registration changed."""
        self.invalidate_registrations()
        self._pending.setdefault(_raw_connection(conn), set()).add(REGISTRATION_CHANNEL)

    async def send(
        self,
        queue_name: str,
        message_type: str,
        payload: str,
        priority: int = 0,
        correlation_key: str | None = None,
        conn: asyncpg.connection.Connection | None = None,
        raise_on_duplicate: bool = False,
    ) -> bool:
        """Send a command to one queue.

        When the registration prevents duplicates and a message with the same payload is already queued for
        the same queue and type (waiting, scheduled or being handled), nothing is inserted and send returns
        False, or raises DuplicateMessage with raise_on_duplicate=True. The check is atomic (a unique index).
        """
        async with self._use(conn) as conn:
            # The registration lookup runs on the same connection, so a send never holds two pool connections.
            reg = await self._get_registration(queue_name, message_type, conn)
            if not reg.is_active:
                logger.debug("%s@%s is paused; the message waits until it is resumed", message_type, queue_name)
            message = Message(
                key=uuid6.uuid7(),
                queue_name=queue_name,
                message_type=message_type,
                payload=payload,
                priority=priority,
                correlation_key=correlation_key,
            )
            async with self._transaction(conn):
                inserted = await self._insert_message(message, reg, conn)
        emit(self.metrics, "message_sent", queue_name, message_type, not inserted)
        if not inserted and raise_on_duplicate:
            raise DuplicateMessage(queue_name, message_type)
        return inserted

    async def defer(
        self, message: Message, delay: datetime.timedelta | float, conn: asyncpg.connection.Connection | None = None
    ) -> bool:
        """Enqueue a copy of `message` (new key) that becomes due `delay` from now (a timedelta or seconds).

        Only message.queue_name, message_type, payload, priority and correlation_key are used. The queue is
        notified as for send(), and a host that hears it arms a timer for when the message is due; a host that
        misses the notification finds it on its adaptive poll, at most HostSettings.poll_interval_seconds
        after it is due. Returns False when duplicate prevention dropped it (see send()).
        """
        seconds = delay.total_seconds() if isinstance(delay, datetime.timedelta) else float(delay)
        if seconds < 0:
            raise ValueError("delay must not be negative")
        return await self._enqueue_copy(message, conn, delay_seconds=seconds)

    async def schedule(
        self, message: Message, at: datetime.datetime, conn: asyncpg.connection.Connection | None = None
    ) -> bool:
        """Enqueue a copy of `message` (new key) that becomes due at `at`, a timezone-aware datetime.

        A time in the past makes it due at once. Otherwise as defer().
        """
        if at.tzinfo is None or at.tzinfo.utcoffset(at) is None:
            raise ValueError("at must be timezone-aware, e.g. datetime.now(timezone.utc) + timedelta(hours=1)")
        return await self._enqueue_copy(message, conn, at=at)

    async def _enqueue_copy(
        self,
        message: Message,
        conn: asyncpg.connection.Connection | None,
        *,
        delay_seconds: float = 0,
        at: datetime.datetime | None = None,
    ) -> bool:
        if message.queue_name is None or message.message_type is None:
            raise RegistrationNotFound(message.queue_name, message.message_type)
        async with self._use(conn) as conn:
            reg = await self._get_registration(message.queue_name, message.message_type, conn)
            message_copy = message.model_copy(update={"key": uuid6.uuid7()})
            async with self._transaction(conn):
                inserted = await self._insert_message(message_copy, reg, conn, delay_seconds=delay_seconds, at=at)
        emit(self.metrics, "message_sent", message.queue_name, message.message_type, not inserted)
        if inserted:
            logger.debug(
                "Message %s (%s@%s) is due %s",
                message_copy.key,
                message.message_type,
                message.queue_name,
                at or f"in {delay_seconds} s",
            )
        return inserted

    async def requeue_dead_letters(
        self,
        *,
        keys: Iterable[uuid.UUID | str] | None = None,
        queue_name: str | None = None,
        message_type: str | None = None,
        limit: int | None = None,
        all: bool = False,
        conn: asyncpg.connection.Connection | None = None,
    ) -> int:
        """Move dead letters back into their queues, keeping their keys; returns how many moved.

        Select them by `keys`, or by `queue_name` (and optionally `message_type`); moving every dead letter
        requires all=True. `limit` caps the number moved (oldest first). A dead letter whose payload is already
        queued under duplicate prevention stays where it is. Requeued messages are due immediately, start
        again at zero attempts, and each affected queue is notified.
        """
        key_list = [uuid.UUID(str(k)) for k in keys] if keys is not None else None
        if key_list is None and queue_name is None and not all:
            raise ValueError("Pass keys=, queue_name= or all=True to choose the dead letters to requeue")
        async with self._use(conn) as conn:
            async with self._transaction(conn):
                rows = await conn.fetch(
                    """WITH chosen AS (
                           SELECT d.*
                           FROM pgbus.dead_letter d
                           WHERE ($1::uuid[] IS NULL OR d.key = ANY($1::uuid[]))
                             AND ($2::text IS NULL OR d.queue_name = $2)
                             AND ($3::text IS NULL OR d.message_type = $3)
                           ORDER BY d.captured_at, d.key
                           LIMIT $4
                           FOR UPDATE OF d SKIP LOCKED),
                       moved AS (
                           INSERT INTO pgbus.message(key, queue_name, message_type, payload, payload_hash,
                                                     deduplicate, priority, correlation_key, enqueued_at,
                                                     scheduled_at)
                           SELECT c.key, c.queue_name, c.message_type, c.payload,
                                  sha256(convert_to(c.payload, 'UTF8')), COALESCE(r.prevent_duplication, FALSE),
                                  c.priority, c.correlation_key, COALESCE(c.enqueued_at, STATEMENT_TIMESTAMP()),
                                  STATEMENT_TIMESTAMP()
                           FROM chosen c
                           LEFT JOIN pgbus.registration r
                                  ON r.queue_name = c.queue_name AND r.message_type = c.message_type
                           ON CONFLICT DO NOTHING
                           RETURNING key, queue_name)
                       DELETE FROM pgbus.dead_letter d
                       USING moved
                       WHERE d.key = moved.key
                       RETURNING moved.queue_name""",
                    key_list,
                    queue_name,
                    message_type,
                    limit,
                )
                for row in rows:
                    self._touch(conn, row["queue_name"])
        logger.debug("Requeued %d dead letter(s)", len(rows))
        return len(rows)

    # ----------------------------------------------------------------------------------------------------------
    # Monitoring

    @overload
    async def queue_depth(
        self, conn: asyncpg.connection.Connection | None = None, queue_name: None = None
    ) -> dict[str, int]: ...

    @overload
    async def queue_depth(self, conn: asyncpg.connection.Connection | None = None, *, queue_name: str) -> int: ...

    async def queue_depth(
        self, conn: asyncpg.connection.Connection | None = None, queue_name: str | None = None
    ) -> dict[str, int] | int:
        """Messages due for processing (scheduled_at reached), including those a worker is handling now.

        Deferred messages and retries waiting for their back-off are not counted. With `queue_name`, the count
        for that queue; otherwise a dict of every queue that has due messages.
        """
        async with self._use(conn) as conn:
            rows = await conn.fetch(
                """SELECT queue_name, count(*) AS n FROM pgbus.message
                   WHERE scheduled_at <= STATEMENT_TIMESTAMP() AND ($1::text IS NULL OR queue_name = $1)
                   GROUP BY queue_name""",
                queue_name,
            )
        counts = {r["queue_name"]: r["n"] for r in rows}
        return counts.get(queue_name, 0) if queue_name is not None else counts

    @overload
    async def dead_letter_count(
        self, conn: asyncpg.connection.Connection | None = None, queue_name: None = None
    ) -> dict[str, int]: ...

    @overload
    async def dead_letter_count(self, conn: asyncpg.connection.Connection | None = None, *, queue_name: str) -> int: ...

    async def dead_letter_count(
        self, conn: asyncpg.connection.Connection | None = None, queue_name: str | None = None
    ) -> dict[str, int] | int:
        """Dead letters, for `queue_name` or (as a dict) for every queue that has any."""
        async with self._use(conn) as conn:
            rows = await conn.fetch(
                """SELECT queue_name, count(*) AS n FROM pgbus.dead_letter
                   WHERE $1::text IS NULL OR queue_name = $1
                   GROUP BY queue_name""",
                queue_name,
            )
        counts = {r["queue_name"]: r["n"] for r in rows}
        return counts.get(queue_name, 0) if queue_name is not None else counts

    async def due_stats(
        self, queue_names: Iterable[str], conn: asyncpg.connection.Connection | None = None
    ) -> dict[str, tuple[int, float]]:
        """(queue_depth, seconds the oldest due message has been due) for each of `queue_names`."""
        names = list(queue_names)
        async with self._use(conn) as conn:
            rows = await conn.fetch(
                """SELECT q AS queue_name, count(m.key) AS depth,
                          COALESCE(EXTRACT(EPOCH FROM STATEMENT_TIMESTAMP() - min(m.scheduled_at)), 0)::float8 AS age
                   FROM unnest($1::text[]) q
                   LEFT JOIN pgbus.message m ON m.queue_name = q AND m.scheduled_at <= STATEMENT_TIMESTAMP()
                   GROUP BY q""",
                names,
            )
        return {r["queue_name"]: (r["depth"], r["age"]) for r in rows}
