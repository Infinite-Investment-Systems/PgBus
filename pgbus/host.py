"""The consumer side: listen on queues and run handlers."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
import sys
import time
import traceback
from collections.abc import AsyncIterator, Callable
from types import TracebackType
from typing import Any

import asyncpg

import pgbus.listener as pgbus_listener
import pgbus.logging as log_context
from pgbus.bus import REGISTRATION_CHANNEL, Bus
from pgbus.context import HandlerContext
from pgbus.exceptions import HandlerTimeout, NoRetry
from pgbus.metrics import Metrics, emit
from pgbus.models import HostSettings, Message, Registration
from pgbus.process_pool import ProcessPool
from pgbus.registry import Handler, HandlerRegistration, Registry, RetryPolicy, resolve_subprocess_hook

if sys.version_info < (3, 11):
    from async_timeout import timeout as _timeout
else:
    from asyncio import timeout as _timeout

# A retry timer fires this much after the message is due, so a host clock slightly ahead of the database's
# does not pull it a moment too early.
_RETRY_WAKE_MARGIN_SECONDS = 0.05
# Adaptive polling starts here after a queue had work and doubles up to HostSettings.poll_interval_seconds.
_MIN_POLL_SECONDS = 1.0
# The listener checks its connection at most this far apart.
_MAX_KEEPALIVE_SECONDS = 20.0


def _route(message: Message) -> tuple[str, str]:
    """(queue_name, message_type) of a message read from pgbus.message, where both columns are NOT NULL."""
    assert message.queue_name is not None and message.message_type is not None
    return message.queue_name, message.message_type


def _max_attempts(policy: RetryPolicy) -> int:
    """max_attempts of a policy resolved against HostSettings, whose max_attempts is always set."""
    assert policy.max_attempts is not None
    return policy.max_attempts


class Host:
    """Consumes queues: listens for notifications, pulls messages and runs the registered handlers.

    Each registration runs in one of two execution modes:

    - transactional (the default in-process): the worker locks the message in a transaction and runs the
      handler inside it, in a savepoint. The handler's writes through context.connection, the message log
      and the delete commit together. A failed attempt is rolled back to the savepoint, and the message is
      rescheduled (attempts + 1, scheduled_at = now + back-off) in the same short transaction, so no lock is
      held while it waits for its next attempt.
    - leased (required for sub-process handlers): the worker claims the message in a short transaction
      (attempts + 1, locked_until = now + lease) and runs the handler with no transaction open, renewing the
      lease meanwhile. A second short transaction deletes, reschedules or dead-letters the message. If the
      host dies, the lease expires and the message becomes visible again; after max_attempts such expiries
      it is dead-lettered without running. If the host cannot renew the lease before it runs out, it aborts
      the attempt itself (cancels the handler, or kills its process), so it never runs alongside the attempt
      of the next claim.
    """

    def __init__(
        self,
        bus: Bus,
        dsn: str,
        settings: HostSettings | None = None,
        *,
        registry: Registry | None = None,
        state: Any | None = None,
        logger: logging.Logger | None = None,
        metrics: Metrics | None = None,
        subprocess_initializer: Callable[[], Any] | None = None,
        subprocess_finalizer: Callable[[Any], None] | None = None,
    ):
        """
        Args:
            bus: The Bus whose pool the workers use.
            dsn: Connection string for the host's LISTEN connection. It must reach Postgres directly or through
                 a session-mode pooler: LISTEN does not work through PgBouncer's transaction mode.
            settings: Host settings; HostSettings() when omitted.
            registry: The handlers; a new empty Registry when omitted (fill it with host.register()).
            state: Any object, handed to in-process handlers as context.state.
            logger: Logger for the host; the "pgbus.host" logger when omitted.
            metrics: Instrumentation hooks (see pgbus.metrics); the bus's metrics when omitted.
            subprocess_initializer, subprocess_finalizer: Lifecycle hooks of the sub-process worker pool (see
                pgbus.process_pool); module-level functions. They take precedence over the dotted paths in
                HostSettings.subprocess_initializer and subprocess_finalizer.
        """
        self._connection_string = dsn
        self._logger = logger or logging.getLogger(__name__)
        # Records logged while a message is handled carry its key, queue, type, correlation key and attempt.
        for target in (self._logger, logging.getLogger("pgbus.bus"), logging.getLogger("pgbus.process_pool")):
            log_context.install_context_filter(target)
        self._setting = settings or HostSettings()
        self.registry = registry if registry is not None else Registry()
        self._bus = bus
        self._metrics: Metrics = metrics if metrics is not None else bus.metrics
        self._state = state
        self._termination_requested = False
        self._puller_tasks: list[asyncio.Task[None]] = []
        self._queue_semaphores: dict[str, asyncio.Semaphore] = {}
        # Set by the notification handler, cleared by a worker right before it pulls. A worker that finds the
        # queue empty re-pulls instead of exiting when it is set, so a notification that arrived while every
        # permit was held is never lost.
        self._wake_pending: dict[str, bool] = {}
        # Per queue, the timer that wakes it when its earliest rescheduled retry is due.
        self._retry_timers: dict[str, asyncio.TimerHandle] = {}
        # Adaptive polling, per queue: the current delay, and an event that restarts the wait when work is found.
        self._poll_delay: dict[str, float] = {}
        self._poll_reset: dict[str, asyncio.Event] = {}
        self._poll_tasks: list[asyncio.Task[None]] = []
        # The database's view of this host's registrations (is_active, keep_log, retry columns), reloaded when
        # pgbus_registration_changed is notified and at least every registration_ttl_seconds.
        self._flags: dict[tuple[str, str], Registration] = {}
        self._flags_loaded_at: float | None = None
        self._queues: list[str] = []
        self._process_pool: ProcessPool | None = None  # started on the first sub-process message
        self._subprocess_initializer: Callable[[], Any] | None = subprocess_initializer
        self._subprocess_finalizer: Callable[[Any], None] | None = subprocess_finalizer
        self._listener_task: asyncio.Task[None] | None = None
        self._listening: asyncio.Event | None = None  # set while the LISTEN connection is up
        self._in_flight = 0  # handler attempts running now
        self._stopping = asyncio.Event()  # set when stop() begins
        self._stopped = asyncio.Event()  # set when stop() has finished draining

    @property
    def settings(self) -> HostSettings:
        return self._setting

    @property
    def listener_alive(self) -> bool:
        """Whether the listener task exists and has not ended (it reconnects by itself after connection losses)."""
        return self._listener_task is not None and not self._listener_task.done()

    @property
    def is_listening(self) -> bool:
        """Whether the LISTEN connection is established right now."""
        return self.listener_alive and self._listening is not None and self._listening.is_set()

    @property
    def stopping(self) -> bool:
        """Whether stop() has been called."""
        return self._stopping.is_set()

    @property
    def in_flight(self) -> int:
        """Handler attempts running now."""
        return self._in_flight

    @property
    def queues(self) -> list[str]:
        """The queues this host consumes (empty until start() has selected them)."""
        return list(self._queues)

    def register(self, queue_name: str, message_type: str, handler: Handler, **options: Any) -> HandlerRegistration:
        """Register a handler in this host's registry; see Registry.register for the options.

        The routing metadata reaches pgbus.registration when the host starts, or earlier with
        `await host.sync_registrations()` (producers validate sends against that table).
        """
        return self.registry.register(queue_name, message_type, handler, **options)

    def _m(self, hook: str, *args: Any) -> None:
        emit(self._metrics, hook, *args)

    def _pool_connection(self) -> contextlib.AbstractAsyncContextManager[asyncpg.connection.Connection]:
        return self._bus.connection(timeout=self._setting.pool_acquire_timeout_seconds)

    # ----------------------------------------------------------------------------------------------------------
    # Lifecycle

    async def stop(self, graceful_timeout: float = 30) -> None:
        """Stop the host and make start() return.

        No new workers are launched and the listener is cancelled. In-flight handlers get up to
        `graceful_timeout` seconds to finish; whatever is still running then is cancelled: a transactional
        handler's transaction rolls back, a leased handler's claim is released, and the message stays in the
        queue. Calling stop() more than once is harmless.
        """
        self._termination_requested = True
        self._stopping.set()
        for timer in self._retry_timers.values():
            timer.cancel()
        self._retry_timers.clear()

        listener_task = self._listener_task
        if listener_task is not None and not listener_task.done():
            listener_task.cancel()
            # asyncio.wait, not await: it never swallows a cancellation of stop() itself.
            await asyncio.wait({listener_task})
        await self._cancel_polling()

        # Done-callbacks remove tasks from _puller_tasks while we await, so work on a snapshot.
        tasks = [t for t in self._puller_tasks if not t.done()]
        if tasks:
            self._logger.info("Waiting up to %s s for %d in-flight worker(s)", graceful_timeout, len(tasks))
            _, pending = await asyncio.wait(tasks, timeout=graceful_timeout)
            if pending:
                self._logger.warning(
                    "Cancelling %d worker(s) still running after %s s; their messages stay queued",
                    len(pending),
                    graceful_timeout,
                )
                for t in pending:
                    t.cancel()
                await asyncio.wait(pending)
        await self._close_process_pool()
        if not self._stopped.is_set():
            self._logger.info("The host has stopped")
        self._stopped.set()

    async def aclose(self) -> None:
        await self.stop()

    async def __aenter__(self) -> Host:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.stop()

    async def run_until_signal(self, queue_list: list[str] | None = None, graceful_timeout: float = 30) -> None:
        """Run start(queue_list) until SIGINT or SIGTERM, then stop gracefully.

        Where the event loop cannot install signal handlers (Windows), Ctrl+C reaches the program as a
        cancellation of the running task or as KeyboardInterrupt; the host is then stopped gracefully as well
        and the interruption is re-raised.
        """
        loop = asyncio.get_running_loop()
        start_task = asyncio.create_task(self.start(queue_list), name="pgbus.host.start")
        stop_task: asyncio.Task[None] | None = None

        def _request_stop() -> None:
            nonlocal stop_task
            if stop_task is None:
                self._logger.info("Stop signal received; stopping the host")
                stop_task = asyncio.create_task(self.stop(graceful_timeout), name="pgbus.host.stop")

        installed = []
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _request_stop)
                installed.append(sig)
            except (NotImplementedError, RuntimeError, ValueError):
                pass  # not supported on this platform or outside the main thread
        try:
            # asyncio.wait, not await: an interruption must not cancel start() before stop() has drained.
            await asyncio.wait({start_task})
        except (asyncio.CancelledError, KeyboardInterrupt):
            await self.stop(graceful_timeout)
            await asyncio.wait({start_task})
            raise
        finally:
            for sig in installed:
                loop.remove_signal_handler(sig)
        if stop_task is not None:
            await stop_task
        start_task.result()

    async def sync_registrations(self) -> None:
        """Upsert the routing metadata of every registered handler into pgbus.registration.

        is_active is left as it is, so a registration paused with Bus.set_registration_active() stays paused
        across restarts. handler_name records each handler's dotted name, for operators; it is never read for
        dispatch. The change is announced on pgbus_registration_changed.
        """
        async with self._pool_connection() as conn:
            async with self._bus._transaction(conn):
                self._bus.registrations_changed(conn)
                for entry in self.registry:
                    r = entry.registration
                    await conn.execute(
                        """INSERT INTO pgbus.registration
                                (queue_name, message_type, topic_name, description, run_as_subprocess,
                                 prevent_duplication, keep_log, max_attempts, backoff_base_seconds, backoff_factor,
                                 max_backoff_seconds, handler_name)
                            VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                            ON CONFLICT (queue_name, message_type)
                            DO UPDATE SET topic_name=$3, description=$4, run_as_subprocess=$5,
                                          prevent_duplication=$6, keep_log=$7, max_attempts=$8,
                                          backoff_base_seconds=$9, backoff_factor=$10, max_backoff_seconds=$11,
                                          handler_name=$12, updated_at=STATEMENT_TIMESTAMP()""",
                        r.queue_name,
                        r.message_type,
                        r.topic_name,
                        r.description,
                        r.run_as_subprocess,
                        r.prevent_duplication,
                        r.keep_log,
                        r.max_attempts,
                        r.backoff_base_seconds,
                        r.backoff_factor,
                        r.max_backoff_seconds,
                        r.handler_name,
                    )
        self._logger.debug("Synchronised %d registrations", len(self.registry))

    async def _select_queues(self, queue_list: list[str]) -> list[str]:
        """The queues of `queue_list` this host has handlers for; warns about the rest."""
        async with self._pool_connection() as conn:
            rows = await conn.fetch(
                "SELECT queue_name, message_type FROM pgbus.registration WHERE queue_name = ANY($1::text[])", queue_list
            )
        selected = []
        for queue_name in dict.fromkeys(queue_list):
            if not self.registry.for_queue(queue_name):
                self._logger.warning("This host has no handler for queue %s; it is not consumed", queue_name)
                continue
            unhandled = sorted(
                r["message_type"]
                for r in rows
                if r["queue_name"] == queue_name and self.registry.get(queue_name, r["message_type"]) is None
            )
            if unhandled:
                self._logger.warning(
                    "Queue %s has registered message types without a handler in this host (%s); "
                    "such messages are dead-lettered when they arrive",
                    queue_name,
                    ", ".join(unhandled),
                )
            selected.append(queue_name)
        return selected

    def connect_func(self, queue_list: list[str]) -> pgbus_listener.ConnectFunc:
        # Postgres truncates application_name to 63 bytes.
        application_name = "pgbus-host-" + "-".join(queue_list)

        async def _connect() -> asyncpg.Connection:
            return await asyncpg.connect(
                self._connection_string,
                statement_cache_size=0,
                server_settings={"application_name": application_name},
                timeout=5,
                command_timeout=10,
            )

        return _connect

    async def start(self, queue_list: list[str] | None = None) -> None:
        """Process queues until stop() is called (or the task running start() is cancelled).

        `queue_list` defaults to every queue in the registry. The routing metadata of every registered handler
        is written to pgbus.registration first.
        """
        self.registry.validate()
        self._resolve_subprocess_hooks()
        if self.registry.loaded_from_database:
            self._logger.warning(
                "The handlers of this host were loaded from pgbus.registration.handler_name "
                "(Registry.from_database): anyone who can write that column can make this host run any coroutine "
                "in %s. Register handlers in code once the migration is done.",
                ", ".join(self.registry.allowed_modules),
            )
        async with self._pool_connection() as conn:
            await self._bus.check_schema(conn)
        await self.sync_registrations()
        queue_list = await self._select_queues(self.registry.queues() if queue_list is None else list(queue_list))

        if not queue_list:
            self._logger.warning("None of the requested queues has a handler in this host")
            return

        if self._termination_requested:
            return

        self._logger.info("Starting the host for queues %s", queue_list)

        workers_per_queue = max(1, self._setting.max_workers_per_queue)
        self._check_pool_size(len(queue_list), workers_per_queue)
        self._queue_semaphores = {q: asyncio.Semaphore(workers_per_queue) for q in queue_list}
        self._wake_pending = {q: False for q in queue_list}
        self._poll_delay = {q: _MIN_POLL_SECONDS for q in queue_list}
        self._poll_reset = {q: asyncio.Event() for q in queue_list}
        self._queues = list(queue_list)
        async with self._pool_connection() as conn:
            await self._load_flags(conn)

        listener = pgbus_listener.NotificationListener(self.connect_func(queue_list))
        self._listening = listening = asyncio.Event()
        self._listener_task = listener_task = asyncio.create_task(
            listener.run(
                {
                    **{q: self._create_notification_handler(q) for q in queue_list},
                    REGISTRATION_CHANNEL: self._on_registration_changed,
                },
                policy=pgbus_listener.ListenPolicy.LAST,
                notification_timeout=pgbus_listener.NO_TIMEOUT,  # polling is ours, see _poll_loop
                max_concurrency_per_channel=workers_per_queue,
                ready=listening,
                keepalive_interval=max(1.0, min(self._setting.poll_interval_seconds / 3, _MAX_KEEPALIVE_SECONDS)),
            ),
            name="pgbus.host.listener",
        )
        try:
            # LISTEN first, then drain what was posted while no listener existed: a message sent in between
            # is then either seen by the drain or announced by a notification.
            await self._wait_until_listening(listener_task, listening)
            if not listener_task.done():
                for queue_name in queue_list:
                    await self._wake(queue_name)
                self._poll_tasks = [
                    asyncio.create_task(self._poll_loop(q), name=f"pgbus.host.poll.{q}") for q in queue_list
                ]
                if self._setting.metrics_sample_interval_seconds:
                    self._poll_tasks.append(asyncio.create_task(self._sample_loop(), name="pgbus.host.sampler"))
            # stop() ends the listener by cancelling it; asyncio.wait does not turn that into our own exception.
            await asyncio.wait({listener_task})
            if not listener_task.cancelled():
                listener_task.result()  # the listener only ends on its own by failing; surface why
        finally:
            if not listener_task.done():
                listener_task.cancel()
                await asyncio.wait({listener_task})
            await self._cancel_polling()
            if self._termination_requested:
                # stop() is draining the workers; return once it is done.
                await self._stopped.wait()
            else:
                # start() failed or was cancelled: do not leave workers running behind the caller's back.
                await self._cancel_workers()
                await self._close_process_pool()

    def _check_pool_size(self, queue_count: int, workers_per_queue: int) -> None:
        total_workers = queue_count * workers_per_queue
        pool_max_size = self._bus.pool.get_max_size()
        if total_workers >= pool_max_size:
            raise ValueError(
                f"{queue_count} queue(s) x max_workers_per_queue={workers_per_queue} = {total_workers} workers, "
                f"but the pool max_size is {pool_max_size}. Each worker holds one pool connection for as long as "
                f"it runs, so the pool needs more connections than workers (max_size of at least "
                f"{total_workers + 1}, more if the same pool also serves sends outside handlers). "
                f"Enlarge the pool or lower max_workers_per_queue."
            )

    def _resolve_subprocess_hooks(self) -> None:
        """Check the pool hooks and turn the settings' dotted paths into functions (callables passed to Host win)."""
        initializer = self._subprocess_initializer or self._setting.subprocess_initializer
        finalizer = self._subprocess_finalizer or self._setting.subprocess_finalizer
        if initializer is not None:
            self._subprocess_initializer = resolve_subprocess_hook(initializer, "subprocess_initializer")
        if finalizer is not None:
            self._subprocess_finalizer = resolve_subprocess_hook(finalizer, "subprocess_finalizer")

    def _pool(self) -> ProcessPool:
        if self._process_pool is None:
            s = self._setting
            self._process_pool = ProcessPool(
                s.subprocess_pool_size or max(1, len(self._queues)),
                max_tasks_per_child=s.max_tasks_per_child,
                max_rss_mb=s.subprocess_max_rss_mb,
                start_method=s.subprocess_start_method,
                metrics=self._metrics,
                initializer=self._subprocess_initializer,
                finalizer=self._subprocess_finalizer,
            )
        return self._process_pool

    async def _close_process_pool(self) -> None:
        pool, self._process_pool = self._process_pool, None
        if pool is not None:
            await pool.close()

    async def _cancel_polling(self) -> None:
        tasks = [t for t in self._poll_tasks if not t.done()]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.wait(tasks)

    async def _cancel_workers(self) -> None:
        tasks = [t for t in self._puller_tasks if not t.done()]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.wait(tasks)

    @staticmethod
    async def _wait_until_listening(listener_task: asyncio.Task[None], listening: asyncio.Event) -> None:
        ready = asyncio.create_task(listening.wait())
        try:
            await asyncio.wait({ready, listener_task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            ready.cancel()

    # ----------------------------------------------------------------------------------------------------------
    # Wake-ups and workers

    def _create_notification_handler(self, queue_name: str) -> pgbus_listener.NotificationHandler:
        async def notification_handler(notification: pgbus_listener.NotificationOrTimeout) -> None:
            self._logger.debug("Wake-up for %s: %s", queue_name, notification)
            await self._wake(queue_name)

        return notification_handler

    async def _poll_loop(self, queue_name: str) -> None:
        """Wake the queue on an adaptive schedule, as the backstop for notifications and for deferred messages.

        After a poll the delay doubles, from 1 s up to poll_interval_seconds; a worker that finds work resets it
        to 1 s (and keeps pulling without waiting while there is work).
        """
        reset = self._poll_reset[queue_name]
        while not self._termination_requested:
            reset.clear()
            try:
                await asyncio.wait_for(reset.wait(), timeout=self._poll_delay[queue_name])
                continue  # work was found: wait again, with the reset delay
            except asyncio.TimeoutError:
                pass
            self._logger.debug("Polling %s", queue_name)
            await self._wake(queue_name)
            self._poll_delay[queue_name] = min(self._poll_delay[queue_name] * 2, self._setting.poll_interval_seconds)

    async def _sample_loop(self) -> None:
        """Report the depth and oldest-message age of every consumed queue every metrics_sample_interval_seconds."""
        interval = self._setting.metrics_sample_interval_seconds
        assert interval is not None  # start() runs this loop only when the interval is set
        while not self._termination_requested:
            try:
                async with self._pool_connection() as conn:
                    stats = await self._bus.due_stats(self._queues, conn)
                for queue_name, (depth, age) in stats.items():
                    self._m("queue_depth", queue_name, depth)
                    self._m("oldest_message_age", queue_name, age)
            except Exception:
                self._logger.warning("Could not sample queue depths", exc_info=True)
            await asyncio.sleep(interval)

    def _found_work(self, queue_name: str) -> None:
        if self._poll_delay.get(queue_name, _MIN_POLL_SECONDS) > _MIN_POLL_SECONDS:
            self._poll_delay[queue_name] = _MIN_POLL_SECONDS
            self._poll_reset[queue_name].set()

    async def _on_registration_changed(self, _: pgbus_listener.NotificationOrTimeout) -> None:
        """A registration changed somewhere: reload our flags before the next pull, and look at every queue,
        since a resumed registration may have messages waiting."""
        self._logger.debug("Registrations changed; reloading flags")
        self._flags_loaded_at = None
        self._bus.invalidate_registrations()
        for queue_name in self._queues:
            await self._wake(queue_name)

    async def _load_flags(self, conn: asyncpg.connection.Connection) -> None:
        loaded_at = asyncio.get_running_loop().time()
        rows = await conn.fetch("SELECT * FROM pgbus.registration WHERE queue_name = ANY($1::text[])", self._queues)
        self._flags = {(r["queue_name"], r["message_type"]): Registration(**r) for r in rows}
        self._flags_loaded_at = loaded_at

    async def _refresh_flags_if_stale(self, conn: asyncpg.connection.Connection) -> None:
        loaded_at = self._flags_loaded_at
        if loaded_at is None or (
            asyncio.get_running_loop().time() - loaded_at > self._setting.registration_ttl_seconds
        ):
            await self._load_flags(conn)

    def _paused_types(self, queue_name: str) -> list[str]:
        return [t for (q, t), r in self._flags.items() if q == queue_name and not r.is_active]

    def _registration_for(self, entry: HandlerRegistration) -> Registration:
        """The database row when known (an operator may have changed it), else the code-side registration."""
        return self._flags.get((entry.queue_name, entry.message_type), entry.registration)

    def _policy_for(self, entry: HandlerRegistration) -> RetryPolicy:
        r = self._registration_for(entry)
        return RetryPolicy(r.max_attempts, r.backoff_base_seconds, r.backoff_factor, r.max_backoff_seconds).resolve(
            self._setting
        )

    async def _wake(self, queue_name: str) -> None:
        self._wake_pending[queue_name] = True
        await self._start_worker_if_available(queue_name)

    def _wake_later(self, queue_name: str, delay: float) -> None:
        """Wake the queue in `delay` seconds, when a rescheduled retry or a deferred message becomes due
        (earliest timer wins)."""
        if self._termination_requested:
            return
        loop = asyncio.get_running_loop()
        when = loop.time() + delay + _RETRY_WAKE_MARGIN_SECONDS
        timer = self._retry_timers.get(queue_name)
        if timer is not None and not timer.cancelled() and timer.when() <= when:
            return
        if timer is not None:
            timer.cancel()

        def fire() -> None:
            self._retry_timers.pop(queue_name, None)
            if not self._termination_requested:
                task = asyncio.ensure_future(self._wake(queue_name))
                task.add_done_callback(lambda t: t.cancelled() or t.exception())

        self._retry_timers[queue_name] = loop.call_at(when, fire)

    async def _start_worker_if_available(self, queue_name: str) -> None:
        semaphore = self._queue_semaphores[queue_name]
        # One worker per wake-up; a worker that finds a message starts a sibling while permits remain, so the
        # number of workers (and pool connections) grows with the backlog, up to max_workers_per_queue.
        if not self._termination_requested and not semaphore.locked():
            await self._launch_worker(queue_name)

    async def _launch_worker(self, queue_name: str) -> None:
        if self._termination_requested:
            return
        semaphore = self._queue_semaphores[queue_name]
        await semaphore.acquire()
        if self._termination_requested:
            semaphore.release()
            return
        task = asyncio.create_task(self._process_messages(queue_name, semaphore), name=f"pgbus.host.{queue_name}")
        self._puller_tasks.append(task)
        task.add_done_callback(lambda t: self._on_worker_done(t, queue_name))

    def _on_worker_done(self, task: asyncio.Task[None], queue_name: str) -> None:
        if task in self._puller_tasks:
            self._puller_tasks.remove(task)
        if task.cancelled():
            return
        exception = task.exception()
        if exception is not None:
            self._logger.error("Worker for queue %s failed", queue_name, exc_info=exception)

    async def _process_messages(self, queue_name: str, semaphore: asyncio.Semaphore | None = None) -> None:
        exited_normally = False
        log_context.clear()  # a worker task inherits a copy of the context of whatever launched it
        self._m("worker_started", queue_name)
        try:
            async with self._pool_connection() as conn:
                # Loop until the queue has nothing due.
                while not self._termination_requested:
                    # Any notification from here on is either visible to the pull below or seen in the check
                    # after it.
                    self._wake_pending[queue_name] = False
                    await self._refresh_flags_if_stale(conn)
                    found = await self._process_next(queue_name, conn)
                    if conn.is_closed():
                        # The connection broke (e.g. while a lease could not be renewed): hand over to a new worker
                        # with a fresh connection instead of failing on this one.
                        self._wake_pending[queue_name] = True
                        exited_normally = True
                        return
                    if not found and not self._wake_pending.get(queue_name, False):
                        exited_normally = True
                        return
        finally:
            self._m("worker_stopped", queue_name)
            if semaphore:
                semaphore.release()
                # A notification during the awaits after the wake check above (returning the connection to the
                # pool) found the permit still held and launched nothing; use the freed permit for it now. Any
                # later notification finds the permit free and launches a worker itself.
                if exited_normally and self._wake_pending.get(queue_name, False) and not self._termination_requested:
                    await self._start_worker_if_available(queue_name)

    # ----------------------------------------------------------------------------------------------------------
    # One message

    async def _process_next(self, queue_name: str, conn: asyncpg.connection.Connection) -> bool:
        """Pull and handle one message; False when nothing was due."""
        try:
            try:
                async with conn.transaction():
                    outcome = await self._pull_and_handle(queue_name, conn)
            except BaseException:
                self._bus.discard_notifications(conn)
                raise
            if outcome is None:
                return False
            # Messages the handler sent through the worker's transaction are announced now that it has committed.
            await self._bus.flush_notifications(conn, mode=self._setting.notify_mode)
            if isinstance(outcome, tuple):
                await self._run_leased(*outcome, conn)
            return True
        finally:
            log_context.clear()

    async def _pull_and_handle(
        self, queue_name: str, conn: asyncpg.connection.Connection
    ) -> None | bool | tuple[HandlerRegistration, RetryPolicy, Message, float]:
        """Inside the worker's transaction: pull one message and handle it (transactional) or claim it (leased).

        Returns None when nothing was due, True when the message was settled, or what _run_leased needs.
        """
        message = await self._pull_and_lock(queue_name, conn)
        if message is None:
            return None
        self._found_work(queue_name)
        await self._start_worker_if_available(queue_name)  # before binding: the sibling copies our context
        log_context.bind_message(message)
        entry = self.registry.get(*_route(message))
        if entry is None:
            message.attempts += 1
            log_context.bind_message(message)
            error = _format_exception(
                NoRetry(f"This host has no handler for {message.message_type}@{message.queue_name}")
            )
            await self._move_to_dead_letter(message, error, conn)
            return True
        policy = self._policy_for(entry)
        if entry.execution_mode == "leased":
            if message.attempts >= _max_attempts(policy):
                # Every attempt so far ended with an expired lease: the handler (or its host) never
                # reported back, most likely because it crashed the process.
                await self._move_to_dead_letter(
                    message,
                    f"The lease expired {message.attempts} time(s) without a result; the handler "
                    f"probably crashed or hung its host. Not attempted again.",
                    conn,
                )
                return True
            message.attempts += 1
            log_context.bind_message(message)
            claimed_at = asyncio.get_running_loop().time()
            remaining = await conn.fetchval(
                """UPDATE pgbus.message
                   SET attempts = $2, locked_until = STATEMENT_TIMESTAMP() + $3 * interval '1 second'
                   WHERE key = $1
                   RETURNING EXTRACT(EPOCH FROM locked_until - STATEMENT_TIMESTAMP())::float8""",
                message.key,
                message.attempts,
                self._lease_seconds(entry),
            )
            # The lease's deadline on the event loop's clock: measured from before the statement was sent, so it
            # never falls after the database's locked_until, whatever the clock skew between the two.
            return entry, policy, message, claimed_at + remaining
        message.attempts += 1
        log_context.bind_message(message)
        await self._run_transactional(entry, policy, message, conn)
        return True

    async def _run_transactional(
        self, entry: HandlerRegistration, policy: RetryPolicy, message: Message, conn: asyncpg.connection.Connection
    ) -> None:
        """Run the handler inside the worker's transaction; the caller commits."""
        context = HandlerContext(settings=self._setting, bus=self._bus, connection=conn, state=self._state)
        started = self._handler_started(message)
        try:
            async with self._attempt_savepoint(conn):
                await self._call_handler(entry, context, message.model_copy(deep=True))
        except asyncio.CancelledError:
            self._handler_finished(message, "cancelled", time.perf_counter() - started)
            self._logger.warning(
                "Handling of message %s (%s@%s) was cancelled; it was rolled back",
                message.key,
                message.message_type,
                message.queue_name,
            )
            raise
        except Exception as ex:
            duration = time.perf_counter() - started
            # Reported even if recording the failure raises: the transaction then rolls back and the message is
            # attempted again, which "failed" describes.
            outcome = "failed"
            try:
                dead = await self._record_failure(message, policy, ex, _format_exception(ex), conn)
                outcome = _failure_outcome(ex, dead)
            finally:
                self._handler_finished(message, outcome, duration)
            return
        self._handler_finished(message, "ok", time.perf_counter() - started)
        await self._add_to_message_log(message, conn)
        await self._delete_message(message, conn)

    def _handler_started(self, message: Message) -> float:
        self._in_flight += 1
        self._m("handler_started", message.queue_name, message.message_type, message.attempts)
        return time.perf_counter()

    def _handler_finished(self, message: Message, outcome: str, duration: float) -> None:
        self._in_flight -= 1
        self._m("handler_finished", message.queue_name, message.message_type, outcome, duration, message.attempts)

    async def _run_leased(
        self,
        entry: HandlerRegistration,
        policy: RetryPolicy,
        message: Message,
        deadline: float,
        conn: asyncpg.connection.Connection,
    ) -> None:
        """Run the handler with no transaction open, then settle the claimed message in a short transaction.

        `deadline` is when the claim's lease runs out, on the event loop's clock. The renewal task extends it; if
        it passes without a confirmed renewal, the attempt is aborted (the handler cancelled, a sub-process
        killed) and the message is left alone, since another worker may already own it.
        """
        token = message.attempts  # identifies our claim: a new claim after expiry increments attempts
        lock = asyncio.Lock()
        lease = _Lease(deadline)
        renewal = asyncio.create_task(
            self._keep_lease(message, token, self._lease_seconds(entry), conn, lock, lease),
            name=f"pgbus.host.lease.{message.key}",
        )
        context = HandlerContext(
            settings=self._setting, bus=self._bus, state=self._state, idle_connection=conn, idle_connection_lock=lock
        )
        failure: tuple[Exception, str] | None = None
        started = self._handler_started(message)
        attempt = asyncio.create_task(
            self._call_handler(entry, context, message.model_copy(deep=True)), name=f"pgbus.host.attempt.{message.key}"
        )
        lease_lost = False
        try:
            try:
                await asyncio.wait({attempt, renewal}, return_when=asyncio.FIRST_COMPLETED)
                if not attempt.done():
                    # The renewal task only ends on its own when the lease ran out: abort the attempt.
                    lease_lost = True
                    attempt.cancel()
                    await asyncio.wait({attempt})
            finally:
                renewal.cancel()
                await asyncio.wait({renewal})
        except asyncio.CancelledError:
            # The worker is being cancelled (the host is stopping): stop the attempt and give the message back.
            attempt.cancel()
            await asyncio.wait({attempt})
            self._handler_finished(message, "cancelled", time.perf_counter() - started)
            self._logger.warning(
                "Handling of message %s (%s@%s) was cancelled; releasing its lease",
                message.key,
                message.message_type,
                message.queue_name,
            )
            await self._release_lease(message, token, conn)
            raise
        duration = time.perf_counter() - started
        if lease_lost:
            if not attempt.cancelled():
                attempt.exception()  # retrieved: whatever the attempt ended with, its outcome no longer counts
            self._handler_finished(message, "lease_lost", duration)
            self._logger.warning(
                "The lease of message %s (%s@%s) could not be renewed before it ran out; the attempt was aborted "
                "and the message is left to its next claim",
                message.key,
                message.message_type,
                message.queue_name,
            )
            return
        if attempt.cancelled():
            # The handler cancelled itself, or something cancelled it from inside: treat it as a host cancellation.
            self._handler_finished(message, "cancelled", duration)
            await self._release_lease(message, token, conn)
            raise asyncio.CancelledError()
        exception = attempt.exception()
        if isinstance(exception, Exception):
            failure = (exception, _format_exception(exception))
        elif exception is not None:
            self._handler_finished(message, "cancelled", duration)
            await self._release_lease(message, token, conn)
            raise exception

        # Reported even if settling raises: the claim then stays until its lease expires and the message is
        # attempted again, which "failed" describes.
        outcome = "failed"
        try:
            async with conn.transaction():
                owned = await conn.fetchval(
                    "SELECT TRUE FROM pgbus.message WHERE key = $1 AND attempts = $2 FOR UPDATE", message.key, token
                )
                if not owned:
                    self._logger.warning(
                        "Message %s (%s@%s) was claimed again after its lease expired; "
                        "this attempt's outcome is discarded",
                        message.key,
                        message.message_type,
                        message.queue_name,
                    )
                    settled = "stale"
                elif failure is None:
                    await self._add_to_message_log(message, conn)
                    await self._delete_message(message, conn)
                    settled = "ok"
                else:
                    dead = await self._record_failure(message, policy, *failure, conn)
                    settled = _failure_outcome(failure[0], dead)
            outcome = settled
        finally:
            self._handler_finished(message, outcome, duration)

    def _lease_seconds(self, entry: HandlerRegistration) -> float:
        return entry.lease_seconds or self._setting.lease_seconds

    async def _keep_lease(
        self,
        message: Message,
        token: int,
        lease_seconds: float,
        conn: asyncpg.connection.Connection,
        lock: asyncio.Lock,
        lease: _Lease,
    ) -> None:
        """Extend the claim every lease_seconds / 3 while the handler runs (HOT update of locked_until); return
        when the lease's confirmed deadline has passed, which means the attempt must be aborted.

        A renewal that fails, or matches no row (the message was claimed again or deleted), does not move the
        deadline; the next one is tried a third of a lease later, and every renewal gives up at the deadline.
        """
        loop = asyncio.get_running_loop()
        next_renewal = loop.time() + lease_seconds / 3
        while True:
            now = loop.time()
            if now >= lease.deadline:
                return
            await asyncio.sleep(max(0.0, min(next_renewal, lease.deadline) - now))
            now = loop.time()
            if now >= lease.deadline:
                return
            next_renewal = now + lease_seconds / 3
            try:
                async with _timeout(lease.deadline - now):
                    async with lock:
                        sent_at = loop.time()
                        remaining = await self._renew_lease(message, token, lease_seconds, conn)
            except asyncio.TimeoutError:
                self._logger.warning("Renewing the lease of message %s did not finish in time", message.key)
                continue
            except Exception:
                self._logger.warning("Could not renew the lease of message %s", message.key, exc_info=True)
                continue
            if remaining is None:
                self._logger.warning(
                    "The lease of message %s could not be renewed: it was claimed again or deleted", message.key
                )
                continue
            lease.deadline = max(lease.deadline, sent_at + remaining)
            self._m("lease_renewed", message.queue_name)

    async def _renew_lease(
        self, message: Message, token: int, lease_seconds: float, conn: asyncpg.connection.Connection
    ) -> float | None:
        """Extend our claim; the seconds it now has left by the database's clock, or None when it is not ours."""
        remaining: float | None = await conn.fetchval(
            """UPDATE pgbus.message SET locked_until = STATEMENT_TIMESTAMP() + $3 * interval '1 second'
               WHERE key = $1 AND attempts = $2
               RETURNING EXTRACT(EPOCH FROM locked_until - STATEMENT_TIMESTAMP())::float8""",
            message.key,
            token,
            lease_seconds,
        )
        return remaining

    async def _release_lease(self, message: Message, token: int, conn: asyncpg.connection.Connection) -> None:
        """Give a claimed message back at once (the attempt does not count), e.g. when the host stops."""
        try:
            async with _timeout(5):
                await conn.execute(
                    """UPDATE pgbus.message SET locked_until = NULL, attempts = attempts - 1
                       WHERE key = $1 AND attempts = $2""",
                    message.key,
                    token,
                )
        except (Exception, asyncio.CancelledError):
            self._logger.warning(
                "Could not release the lease of message %s; it becomes visible again when the lease expires",
                message.key,
                exc_info=True,
            )

    async def _record_failure(
        self, message: Message, policy: RetryPolicy, ex: Exception, error: str, conn: asyncpg.connection.Connection
    ) -> bool:
        """Dead-letter the message (True), or reschedule it after its back-off; inside the caller's transaction."""
        if isinstance(ex, NoRetry) or message.attempts >= _max_attempts(policy):
            await self._move_to_dead_letter(message, error, conn)
            return True
        delay = policy.backoff_seconds(message.attempts)
        await conn.execute(
            """UPDATE pgbus.message
               SET attempts = $2, scheduled_at = STATEMENT_TIMESTAMP() + $3 * interval '1 second',
                   locked_until = NULL, first_failed_at = COALESCE(first_failed_at, STATEMENT_TIMESTAMP())
               WHERE key = $1""",
            message.key,
            message.attempts,
            delay,
        )
        # DEBUG, like everything else per message: the dead letter, if it comes to that, is logged at WARNING.
        self._logger.debug(
            "Attempt %d of %d for message %s (%s@%s) failed; retrying in %.2f s: %s",
            message.attempts,
            policy.max_attempts,
            message.key,
            message.message_type,
            message.queue_name,
            delay,
            ex,
            exc_info=ex,
        )
        self._wake_later(_route(message)[0], delay)
        return False

    @contextlib.asynccontextmanager
    async def _attempt_savepoint(self, conn: asyncpg.connection.Connection) -> AsyncIterator[None]:
        """Run one handler attempt inside a savepoint of the worker's transaction.

        A failed attempt rolls back only its own writes, so the outer transaction stays usable for the
        message log, the reschedule or the dead letter, and a failed attempt's partial writes never commit.
        The queues its sends recorded for notification are forgotten with them, so a failed attempt wakes nobody.
        """
        before = self._bus.pending_notifications(conn)
        await conn.execute("SAVEPOINT pgbus_handler_attempt")
        try:
            yield
        except asyncio.CancelledError:
            # The worker is being torn down; the outer transaction rolls back everything.
            raise
        except BaseException:
            await conn.execute("ROLLBACK TO SAVEPOINT pgbus_handler_attempt")
            self._bus.restore_notifications(conn, before)
            raise
        try:
            await conn.execute("RELEASE SAVEPOINT pgbus_handler_attempt")
        except asyncpg.PostgresError:
            # The handler swallowed a database error, leaving the transaction aborted: treat it as a failure.
            await conn.execute("ROLLBACK TO SAVEPOINT pgbus_handler_attempt")
            self._bus.restore_notifications(conn, before)
            raise

    async def _call_handler(self, entry: HandlerRegistration, context: HandlerContext, message: Message) -> None:
        """Run one attempt, in-process or in a sub-process, within handler_timeout_seconds."""
        limit = self._setting.handler_timeout_seconds
        if not limit:
            await self._invoke(entry, context, message)
            return
        try:
            async with _timeout(limit) as cm:
                await self._invoke(entry, context, message)
        except asyncio.TimeoutError as ex:
            expired = cm.expired() if callable(cm.expired) else cm.expired
            if not expired:
                raise  # the handler's own TimeoutError, not ours
            raise HandlerTimeout(
                f"Handler for message {message.key} ({message.message_type}@{message.queue_name}) "
                f"did not finish within {limit} s"
            ) from ex

    async def _invoke(self, entry: HandlerRegistration, context: HandlerContext, message: Message) -> None:
        self._logger.debug(
            "Handling message %s (%s@%s, attempt %d)",
            message.key,
            message.message_type,
            message.queue_name,
            message.attempts,
        )
        if entry.run_as_subprocess:
            # A sub-process gets the settings only; see HandlerContext.__getstate__.
            await self._pool().run(
                entry.handler, HandlerContext(settings=self._setting), message, fresh=entry.isolation == "fresh"
            )
        else:
            await entry.handler(context, message)

    # ----------------------------------------------------------------------------------------------------------
    # SQL

    async def _pull_and_lock(self, queue_name: str, conn: asyncpg.connection.Connection) -> Message | None:
        # No UPDATE: the row lock alone claims the message, and the dequeue time is the statement time. A row
        # whose lease has expired is available again: that is the visibility timeout of leased mode.
        # Paused (is_active = false) types come from the host's flags, so the pull needs no join.
        row = await conn.fetchrow(
            """SELECT m.key, m.queue_name, m.message_type, m.payload, m.priority, m.correlation_key,
                      m.enqueued_at, m.scheduled_at, m.attempts, m.locked_until,
                      STATEMENT_TIMESTAMP() AS dequeued_at
               FROM pgbus.message m
               WHERE m.queue_name = $1
                 AND m.scheduled_at <= STATEMENT_TIMESTAMP()
                 AND (m.locked_until IS NULL OR m.locked_until <= STATEMENT_TIMESTAMP())
                 AND m.message_type <> ALL($2::text[])
               ORDER BY m.priority DESC, m.key
               FOR UPDATE SKIP LOCKED
               LIMIT 1""",
            queue_name,
            self._paused_types(queue_name),
        )
        if not row:
            self._logger.debug("No messages were found in %s", queue_name)
            await self._wake_when_next_due(queue_name, conn)
            return None
        self._logger.debug("Pulled message %s from %s", row["key"], queue_name)
        data = dict(row)
        self._m("message_pulled", queue_name, data["message_type"])
        if data.pop("locked_until") is not None:
            # Only an expired claim leaves locked_until set: settling, rescheduling and releasing clear it.
            self._m("lease_expired", queue_name)
        return Message.model_construct(**data)

    async def _wake_when_next_due(self, queue_name: str, conn: asyncpg.connection.Connection) -> None:
        """After an empty pull: arm the queue's timer for its earliest message scheduled in the future, so a
        deferred message is pulled when it is due rather than at the next adaptive poll."""
        delay = await conn.fetchval(
            """SELECT EXTRACT(EPOCH FROM min(m.scheduled_at) - STATEMENT_TIMESTAMP())::float8
               FROM pgbus.message m
               WHERE m.queue_name = $1
                 AND m.scheduled_at > STATEMENT_TIMESTAMP()
                 AND m.message_type <> ALL($2::text[])""",
            queue_name,
            self._paused_types(queue_name),
        )
        if delay is not None:
            self._wake_later(queue_name, delay)

    async def _add_to_message_log(
        self, message: Message, conn: asyncpg.connection.Connection, error_message: str | None = None
    ) -> None:
        entry = self.registry.get(*_route(message))
        if entry is None or not self._registration_for(entry).keep_log:
            return
        await conn.execute(
            """INSERT INTO pgbus.message_log(key, queue_name, message_type, payload, priority, correlation_key,
                                             error, attempts, enqueued_at, scheduled_at, dequeued_at, processed_at)
               VALUES($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, STATEMENT_TIMESTAMP())""",
            message.key,
            message.queue_name,
            message.message_type,
            message.payload,
            message.priority,
            message.correlation_key,
            error_message,
            message.attempts,
            message.enqueued_at,
            message.scheduled_at,
            message.dequeued_at,
        )

    async def _delete_message(self, message: Message, conn: asyncpg.connection.Connection) -> None:
        await conn.execute("DELETE FROM pgbus.message WHERE key=$1", message.key)
        self._logger.debug("Message %s has been deleted", message.key)

    async def _move_to_dead_letter(
        self, message: Message, error_message: str, conn: asyncpg.connection.Connection
    ) -> None:
        """Copy the message, with its own key, to pgbus.dead_letter, log it and delete it from the queue."""
        await conn.execute(
            """INSERT INTO pgbus.dead_letter(key, queue_name, message_type, payload, priority, correlation_key,
                                             enqueued_at, scheduled_at, dequeued_at, attempts, last_error,
                                             first_failed_at)
               SELECT key, queue_name, message_type, payload, priority, correlation_key, enqueued_at,
                      scheduled_at, $2, $3, $4, COALESCE(first_failed_at, STATEMENT_TIMESTAMP())
               FROM pgbus.message
               WHERE key = $1
               ON CONFLICT (key) DO UPDATE
               SET attempts = EXCLUDED.attempts, last_error = EXCLUDED.last_error,
                   dequeued_at = EXCLUDED.dequeued_at, captured_at = STATEMENT_TIMESTAMP()""",
            message.key,
            message.dequeued_at,
            message.attempts,
            error_message,
        )
        self._logger.warning(
            "Message %s (%s@%s) has been moved to the dead-letter queue after %d attempt(s): %s",
            message.key,
            message.message_type,
            message.queue_name,
            message.attempts,
            error_summary(error_message),
        )
        self._m("message_dead_lettered", message.queue_name, message.message_type)
        await self._add_to_message_log(message, conn, error_message)
        await self._delete_message(message, conn)


class _Lease:
    """The deadline of a leased claim on the event loop's clock, moved forward by each confirmed renewal."""

    __slots__ = ("deadline",)

    def __init__(self, deadline: float):
        self.deadline = deadline


def _failure_outcome(ex: BaseException, dead_lettered: bool) -> str:
    if dead_lettered:
        return "dead_lettered"
    return "timed_out" if isinstance(ex, HandlerTimeout) else "failed"


def error_summary(error: str | None) -> str:
    """One line for a stored error: the exception line of a traceback, else the first line."""
    lines = [line for line in (error or "").splitlines() if line.strip()]
    if not lines:
        return ""
    if lines[0].startswith("Traceback"):
        # The last line that starts at column 0 is "ExceptionType: message" (chained tracebacks end the same way).
        unindented = [line for line in lines if not line[0].isspace()]
        return unindented[-1]
    return lines[0]


def _format_exception(ex: BaseException) -> str:
    return "".join(traceback.format_exception(type(ex), ex, ex.__traceback__))
