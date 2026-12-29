from infsystems.pgbus.bus_model import (HandlerTimeoutError, NoRetryException, PgBusRegistration, PgBusHostSettings,
                                        PgBusMessage)
import infsystems.pgbus.pgbus_listener as pgbus_listener
from infsystems.pgbus.PgBusSubProcessFork import PgBusSubProcessFork
from infsystems.pgbus.PgBusHandlerContext import PgBusHandlerContext
from infsystems.pgbus.PgBus import PgBus
from typing import Any
import logging
import asyncio
from importlib import import_module
import datetime
import inspect
import contextlib
import asyncpg
import gc
import uuid6
import signal
import sys
import traceback

if sys.version_info < (3, 11, 0):
    from async_timeout import timeout as _timeout
else:
    from asyncio import timeout as _timeout

try:
    import psutil  # unused here, but importable from this module since 0.1.0
except ImportError:
    psutil = None

__all__ = [
    "HandlerTimeoutError", "NoRetryException", "PgBus", "PgBusHandlerContext", "PgBusHost", "PgBusHostSettings",
    "PgBusMessage", "PgBusRegistration", "PgBusSubProcessFork",
    # `import *` gave these too in 0.1.0, which had no __all__, and consumers rely on it.
    "Any", "asyncio", "asyncpg", "contextlib", "datetime", "gc", "import_module", "inspect", "logging",
    "pgbus_listener", "psutil", "traceback", "uuid6",
]


class PgBusHost:
    def __init__(self,
                 bus: PgBus,
                 connection_string_bypassed_pgbouncer: str,
                 setting: PgBusHostSettings | None = None,
                 context_object_in_proc: Any|None = None,
                 logger: logging.Logger | None = None):

        self._connection_string = connection_string_bypassed_pgbouncer

        self._logger = logger or logging.getLogger(__name__)

        if not setting:
            self._setting = PgBusHostSettings()
        else:
            self._setting = setting

        self._bus = bus
        self._termination_requested = False
        self._reconnect_delay = 5.0
        self._listener_map = dict()
        self._puller_tasks = list()
        self._context_object_in_proc = context_object_in_proc
        self._queue_semaphores: dict[str, asyncio.Semaphore] = {}
        # Set by the notification handler, cleared by a worker right before it pulls. A worker that finds the
        # queue empty re-pulls instead of exiting when it is set, so a notification that arrived while every
        # permit was held is never lost.
        self._wake_pending: dict[str, bool] = {}
        self._listener_task: asyncio.Task | None = None
        self._stopping = asyncio.Event()  # set when stop() begins
        self._stopped = asyncio.Event()  # set when stop() has finished draining
        self.status: str | None = None

    @staticmethod
    def import_from_string(path: str):
        if not path:
            raise ValueError("Path must not be empty!")

        # if the path is to a module
        try:
            module = import_module(path)
            return module

        # if the path is to a attribute of a module (func/class/etc)
        except ImportError as ex:
            filepath, attr_name = path.rsplit('.', 1)
            module = import_module(filepath)
            if not module or not hasattr(module, attr_name):
                raise ImportError(f'Cannot import "{attr_name}" from "{filepath}"!') from ex
            attr = getattr(module, attr_name)
            return attr

    def _pool_connection(self):
        return self._bus.connection(timeout=self._setting.pool_acquire_timeout_seconds)

    async def _get_registration_for_message(self, message: PgBusMessage,
                                            conn: asyncpg.connection.Connection | None = None) -> PgBusRegistration:
        map_key = PgBus.get_registration_map_key(message.queue_name, message.message_type)
        if map_key not in self._bus.registration_map:
            # On the worker's own connection: a worker never needs a second pool connection.
            await self._bus.build_registration_map(conn)
            if map_key not in self._bus.registration_map:
                raise NoRetryException(f'The message_type@queue_name "{map_key}" is not registered!')
        return self._bus.registration_map[map_key]

    async def _process_message(self, message: PgBusMessage, conn: asyncpg.connection.Connection) -> None:
        self._logger.debug('Processing message %s (%s@%s, correlation key %s)',
                           message.key, message.message_type, message.queue_name, message.correlation_key)

        registration = await self._get_registration_for_message(message, conn)

        if registration.run_as_subprocess:
            context = PgBusHandlerContext(setting=self._setting)
            sub_processor = PgBusSubProcessFork()
            await sub_processor.run(context=context,
                                    message=message,
                                    handler_function=registration.handler_function)
        else:
            processor = PgBusHost.import_from_string(registration.handler_function)
            context = PgBusHandlerContext(setting=self._setting,
                                          bus=self._bus,
                                          shared_pg_connection=conn,
                                          context_object_in_proc=self._context_object_in_proc)
            # noinspection PyCallingNonCallable
            await processor(context=context, message=message)
        self._logger.debug(f'Finished calling {registration.handler_function}.')

    async def stop(self, graceful_timeout: float = 30) -> None:
        """Stop the host and make start() return.

        No new workers are launched and the listener is cancelled. In-flight handlers get up to
        `graceful_timeout` seconds to finish; whatever is still running then is cancelled, which rolls its
        transaction back and leaves the message in the queue. Calling stop() more than once is harmless.
        """
        self._termination_requested = True
        self._stopping.set()

        listener_task = self._listener_task
        if listener_task is not None and not listener_task.done():
            listener_task.cancel()
            # asyncio.wait, not await: it never swallows a cancellation of stop() itself.
            await asyncio.wait({listener_task})

        # Done-callbacks remove tasks from _puller_tasks while we await, so work on a snapshot.
        tasks = [t for t in self._puller_tasks if not t.done()]
        if tasks:
            self._logger.info('Waiting up to %s s for %d in-flight worker(s)', graceful_timeout, len(tasks))
            _, pending = await asyncio.wait(tasks, timeout=graceful_timeout)
            if pending:
                self._logger.warning('Cancelling %d worker(s) still running after %s s; '
                                     'their messages are rolled back and stay queued', len(pending), graceful_timeout)
                for t in pending:
                    t.cancel()
                await asyncio.wait(pending)
        self._stopped.set()

    async def aclose(self) -> None:
        await self.stop()

    async def __aenter__(self) -> "PgBusHost":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.stop()

    async def run_until_signal(self, queue_list: list[str], graceful_timeout: float = 30) -> None:
        """Run start(queue_list) until SIGINT or SIGTERM, then stop gracefully.

        Where the event loop cannot install signal handlers (Windows), Ctrl+C reaches the program as a
        cancellation of the running task or as KeyboardInterrupt; the host is then stopped gracefully as well
        and the interruption is re-raised.
        """
        loop = asyncio.get_running_loop()
        start_task = asyncio.create_task(self.start(queue_list), name='PgBusHost.start')
        stop_task: asyncio.Task | None = None

        def _request_stop() -> None:
            nonlocal stop_task
            if stop_task is None:
                self._logger.info('Stop signal received; stopping the host')
                stop_task = asyncio.create_task(self.stop(graceful_timeout), name='PgBusHost.stop')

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

    async def _add_to_message_log(self,
                                  message: PgBusMessage,
                                  conn: asyncpg.connection.Connection,
                                  error_message: str|None = None):

        try:
            registration = await self._get_registration_for_message(message, conn)
        except NoRetryException:
            # Its registration was deleted while it was in flight. Nothing asks for a log then, and raising here
            # would undo the dead letter that is being written for that reason.
            return

        if not registration.keep_log:
            return

        await conn.execute(
            """INSERT INTO pgbus.message_log(key, queue_name, message_type, payload,
                                            priority, correlation_key, scheduled_at, dequeued_at, processed_at, error)
                VALUES($1, $2, $3, $4, $5, $6, $7, $8, STATEMENT_TIMESTAMP(), $9)""",
            message.key, message.queue_name, message.message_type,
            message.payload, message.priority, message.correlation_key, message.scheduled_at,
            message.dequeued_at, error_message)

    async def _delete_message(self,
                              message: PgBusMessage,
                              conn: asyncpg.connection.Connection):
        await conn.execute(
            """DELETE FROM pgbus.message WHERE key=$1""",
            message.key)
        self._logger.debug(f'Message with key of {message.key} has been deleted.')

    async def _move_to_dead_letter(self,
                                   message: PgBusMessage,
                                   error_message: str,
                                   conn: asyncpg.connection.Connection):
        await conn.execute(
            """INSERT INTO pgbus.dead_letter(key, queue_name, message_type, payload,
                                        priority, correlation_key, error, scheduled_at, captured_at, dequeued_at)
                VALUES($1, $2, $3, $4, $5, $6, $7, $8, STATEMENT_TIMESTAMP(), $9)""",
            message.key, message.queue_name, message.message_type,
            message.payload, message.priority, message.correlation_key,
            error_message, message.scheduled_at, message.dequeued_at)
        self._logger.warning(
            'Message %s (%s@%s) has been moved to the dead-letter queue',
            message.key, message.message_type, message.queue_name)
        await self._add_to_message_log(message, conn, error_message)
        await self._delete_message(message, conn)

    async def move_from_dead_letter(self,
                                    queue_name: str | None,
                                    message_type: str | None):
        """Requeue the dead letters of a queue and message type (None matches all) and wake the hosts."""

        async with self._pool_connection() as conn:
            async with conn.transaction():
                # One statement, so a dead letter captured meanwhile is not deleted without being moved.
                rows = await conn.fetch(
                    """WITH moved AS (
                        DELETE FROM pgbus.dead_letter
                        WHERE (queue_name=$1 OR $1 IS NULL) AND (message_type=$2 OR $2 IS NULL)
                        RETURNING key, queue_name, message_type, payload, priority, correlation_key, scheduled_at)
                    INSERT INTO pgbus.message(
                        key, queue_name, message_type, payload, priority, correlation_key, scheduled_at)
                    SELECT key, queue_name, message_type, payload, priority, correlation_key,
                           COALESCE(scheduled_at, CURRENT_TIMESTAMP::TIMESTAMP)
                    FROM moved
                    RETURNING queue_name""",
                    queue_name, message_type)

                for queue in sorted({row['queue_name'] for row in rows}):
                    await conn.execute("SELECT pg_notify($1, '')", queue)

    async def _pull_and_lock(self,
                             queue_name: str,
                             conn: asyncpg.connection.Connection) -> PgBusMessage | None:

        self.status = f'Last pull at: {datetime.datetime.now(datetime.timezone.utc)}'

        stmt = """WITH msg AS (
                SELECT
                     m.key
                    ,m.queue_name
                    ,m.message_type
                    ,m.payload
                    ,m.priority
                    ,m.correlation_key
                    ,m.scheduled_at
                FROM pgbus.message m
                INNER JOIN pgbus.registration r
                ON r.queue_name=m.queue_name AND
                    r.message_type=m.message_type
                WHERE
                m.queue_name = $1
                AND r.is_active = TRUE
                AND m.scheduled_at <= STATEMENT_TIMESTAMP()
                ORDER BY m.priority DESC, m.key
                FOR UPDATE OF m SKIP LOCKED
                LIMIT 1)
            UPDATE pgbus.message
            SET dequeued_at = STATEMENT_TIMESTAMP()
            FROM msg
            WHERE pgbus.message.key = msg.key
            RETURNING msg.*,STATEMENT_TIMESTAMP()::TIMESTAMP WITHOUT TIME ZONE AS dequeued_at"""

        row = await conn.fetchrow(stmt, queue_name)
        if not row:
            self._logger.debug(f'No messages were found in {queue_name}')
            return None
        self._logger.debug(f'Pulled the following message: {row}')
        return PgBusMessage.model_construct(**row)

    async def register(self, registration: PgBusRegistration) -> None:

        proc_func = PgBusHost.import_from_string(registration.handler_function)
        # noinspection PyTypeChecker
        func_signature = inspect.signature(proc_func)
        param_dict = dict(func_signature.parameters)
        if ('context' not in param_dict or
                'message' not in param_dict or
                'PgBusHandlerContext' not in str(param_dict['context']) or
                'PgBusMessage' not in str(param_dict['message'])):
            raise ValueError(('The handler_function should include an async method with the following parameters: '
                              'context: PgHandlerContext, message: PgBusMessage'))

        async with self._pool_connection() as conn:
            await conn.execute(
                """INSERT INTO pgbus.registration
                        (queue_name, message_type, topic_name, description, handler_function,
                        run_as_subprocess, prevent_duplication, keep_log)
                    VALUES($1, $2, $3, $4, $5, $6, $7, $8)
                    ON CONFLICT (queue_name, message_type)
                    DO UPDATE SET topic_name=$3, description=$4, handler_function=$5,
                                  run_as_subprocess=$6, prevent_duplication=$7, keep_log=$8""",
                registration.queue_name,
                registration.message_type,
                registration.topic_name,
                registration.description,
                registration.handler_function,
                registration.run_as_subprocess,
                registration.prevent_duplication,
                registration.keep_log)
            self._logger.debug(f'Registration for {registration.queue_name} completed!')

    async def _remove_unregistered_queue(self, queue_list: list[str]):
        async with self._pool_connection() as conn:
            await self._bus.build_registration_map(conn)

        for queue_name in queue_list[:]:
            found = False
            for reg in self._bus.registration_map.values():
                if reg.queue_name == queue_name:
                    found = True
                    break
            if not found:
                self._logger.warning(f'Queue {queue_name} has not been registered before!')
                queue_list.remove(queue_name)

    def connect_func(self) -> pgbus_listener.ConnectFunc:
        async def _connect() -> asyncpg.Connection:

            return await asyncpg.connect(
                self._connection_string,
                statement_cache_size=0,
                server_settings={'application_name': "PgBusHost"},
                timeout=5,
                command_timeout=10)

        return _connect

    async def start(self, queue_list: list[str]):
        """Process the given queues until stop() is called (or the task running start() is cancelled)."""

        if self._setting.timeout_in_minutes <= 0:
            raise ValueError('timeout_in_minutes should be at least one minute!')

        # Eliminating queue name in the list that is not registered.
        await self._remove_unregistered_queue(queue_list=queue_list)

        if not queue_list:
            self._logger.warning('There was no registered queues in the provided list !')
            return

        if self._termination_requested:
            return

        self._logger.info(f'Starting the listeners for {queue_list} queues.')

        workers_per_queue = max(1, self._setting.max_workers_per_queue)
        self._check_pool_size(len(queue_list), workers_per_queue)
        self._queue_semaphores = {q: asyncio.Semaphore(workers_per_queue) for q in queue_list}
        self._wake_pending = {q: False for q in queue_list}

        listener = pgbus_listener.NotificationListener(self.connect_func())

        self._logger.debug(f'Starting {len(queue_list)} listeners now...')

        listening = asyncio.Event()
        self._listener_task = listener_task = asyncio.create_task(
            listener.run(
                {q: self._create_notification_handler(q) for q in queue_list},
                policy=pgbus_listener.ListenPolicy.LAST,
                notification_timeout=self._setting.timeout_in_minutes * 60,
                max_concurrency_per_channel=workers_per_queue,
                ready=listening,
            ),
            name='PgBusHost.listener')
        try:
            # LISTEN first, then drain what was posted while no listener existed: a message sent in between
            # is then either seen by the drain or announced by a notification.
            await self._wait_until_listening(listener_task, listening)
            if not listener_task.done():
                for queue_name in queue_list:
                    await self._wake(queue_name)
            # stop() ends the listener by cancelling it; asyncio.wait does not turn that into our own exception.
            await asyncio.wait({listener_task})
            if not listener_task.cancelled():
                listener_task.result()  # the listener only ends on its own by failing; surface why
        finally:
            if not listener_task.done():
                listener_task.cancel()
                await asyncio.wait({listener_task})
            if self._termination_requested:
                # stop() is draining the workers; return once it is done.
                await self._stopped.wait()
            else:
                # start() failed or was cancelled: do not leave workers running behind the caller's back.
                await self._cancel_workers()

    def _check_pool_size(self, queue_count: int, workers_per_queue: int) -> None:
        total_workers = queue_count * workers_per_queue
        pool_max_size = self._bus.pool.get_max_size()
        if total_workers >= pool_max_size:
            self._logger.warning(
                '%d queue(s) x max_workers_per_queue=%d = %d workers, but the pool max_size is %d. Each worker '
                'holds one pool connection for as long as it runs, so with every worker busy a handler that calls '
                'the bus without conn= waits for a connection that may never be released. Use a max_size of at '
                'least %d (more if the same pool also serves sends outside handlers), or lower '
                'max_workers_per_queue.',
                queue_count, workers_per_queue, total_workers, pool_max_size, total_workers + 1)

    async def _cancel_workers(self) -> None:
        tasks = [t for t in self._puller_tasks if not t.done()]
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.wait(tasks)

    @staticmethod
    async def _wait_until_listening(listener_task: asyncio.Task, listening: asyncio.Event) -> None:
        ready = asyncio.create_task(listening.wait())
        try:
            await asyncio.wait({ready, listener_task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            ready.cancel()

    def _create_notification_handler(
            self,
            queue_name: str) -> pgbus_listener.NotificationHandler:
        _queue_name = queue_name

        async def notification_handler(notification: pgbus_listener.Notification) -> None:
            if notification.channel != _queue_name:
                raise Exception(f'notification for {notification.channel} is dispatched for {_queue_name} handler!')
            if isinstance(notification, pgbus_listener.Timeout):
                self._logger.debug(notification)

            await self._wake(_queue_name)
            self._logger.debug(f"Notification for {queue_name} has been received.")

        return notification_handler

    async def _wake(self, queue_name: str) -> None:
        self._wake_pending[queue_name] = True
        await self._start_worker_if_available(queue_name)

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
        task = asyncio.create_task(
            self._process_messages(queue_name, semaphore),
            name=f"PgBusHost.{queue_name}"
        )
        self._puller_tasks.append(task)
        task.add_done_callback(lambda t: self._on_worker_done(t, queue_name))

    def _on_worker_done(self, task: asyncio.Task, queue_name: str) -> None:
        if task in self._puller_tasks:
            self._puller_tasks.remove(task)
        if task.cancelled():
            return
        exception = task.exception()
        if exception is not None:
            self._logger.error('Worker for queue %s failed', queue_name, exc_info=exception)

    @contextlib.asynccontextmanager
    async def _attempt_savepoint(self, conn: asyncpg.connection.Connection):
        """Run one handler attempt inside a savepoint of the worker's transaction.

        A failed attempt rolls back only its own writes, so the outer transaction stays usable for the
        message log, the dead letter and the delete, and a failed attempt's partial writes never commit.
        """
        await conn.execute('SAVEPOINT pgbus_handler_attempt')
        try:
            yield
        except asyncio.CancelledError:
            # The worker is being torn down; the outer transaction rolls back everything.
            raise
        except BaseException:
            await conn.execute('ROLLBACK TO SAVEPOINT pgbus_handler_attempt')
            raise
        try:
            await conn.execute('RELEASE SAVEPOINT pgbus_handler_attempt')
        except asyncpg.PostgresError:
            # The handler swallowed a database error, leaving the transaction aborted: treat it as a failure.
            await conn.execute('ROLLBACK TO SAVEPOINT pgbus_handler_attempt')
            raise

    async def _process_message_with_timeout(self, message: PgBusMessage, conn: asyncpg.connection.Connection) -> None:
        limit = self._setting.handler_timeout_seconds
        if not limit:
            await self._process_message(message, conn)
            return
        try:
            async with _timeout(limit) as cm:
                await self._process_message(message, conn)
        except asyncio.TimeoutError as ex:
            expired = cm.expired() if callable(cm.expired) else cm.expired
            if not expired:
                raise  # the handler's own TimeoutError, not ours
            raise HandlerTimeoutError(
                f'Handler for message {message.key} ({message.message_type}@{message.queue_name}) '
                f'did not finish within {limit} s') from ex

    async def _handle_with_retries(self, message: PgBusMessage, conn: asyncpg.connection.Connection) -> None:
        max_num_attempts = 1 if not self._setting.retry_count else self._setting.retry_count + 1
        attempt = 0
        while True:
            attempt += 1
            try:
                async with self._attempt_savepoint(conn):
                    await self._process_message_with_timeout(message.model_copy(deep=True), conn)
            except (NoRetryException, NotImplementedError):
                await self._move_to_dead_letter(message, traceback.format_exc(), conn)
                return
            except asyncio.CancelledError:
                self._logger.warning('Handling of message %s (%s@%s) was cancelled; it was rolled back',
                                     message.key, message.message_type, message.queue_name)
                raise
            except Exception as ex:
                if attempt >= max_num_attempts:
                    await self._move_to_dead_letter(message, traceback.format_exc(), conn)
                    return
                self._logger.warning('Attempt #%d for message %s failed: %s', attempt, message.key, ex, exc_info=True)
                await self._sleep_unless_stopping(self._setting.retry_wait_time ** attempt)
                if self._termination_requested:
                    self._logger.warning('Termination has been requested; message %s stays queued.', message.key)
                    raise _RetryAbandoned() from ex
                continue

            await self._add_to_message_log(message, conn)
            await self._delete_message(message, conn)
            return

    async def _sleep_unless_stopping(self, delay: float) -> None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), timeout=delay)

    async def _process_messages(self, channel: str, semaphore: asyncio.Semaphore | None = None):
        exited_normally = False
        try:
            async with self._pool_connection() as conn:
                # looping to process all the existing messages in the queue
                while not self._termination_requested:
                    # Any notification from here on is either visible to the pull below or seen in the check
                    # after it.
                    self._wake_pending[channel] = False
                    try:
                        async with conn.transaction():
                            # fetch the top row and lock, skip it is locked by another session and go to the next
                            message = await self._pull_and_lock(channel, conn)
                            if message:
                                await self._start_worker_if_available(channel)
                                await self._handle_with_retries(message, conn)
                    except _RetryAbandoned:
                        # Rolled back: the message stays in the queue for the next host.
                        return
                    if not message and not self._wake_pending.get(channel, False):
                        exited_normally = True
                        return
        finally:
            if semaphore:
                semaphore.release()
                # A notification during the awaits after the wake check above (returning the connection to the
                # pool) found the permit still held and launched nothing; use the freed permit for it now. Any
                # later notification finds the permit free and launches a worker itself.
                if exited_normally and self._wake_pending.get(channel, False) and not self._termination_requested:
                    await self._start_worker_if_available(channel)


class _RetryAbandoned(Exception):
    """Raised inside the worker transaction to roll it back when a retry is abandoned because of stop()."""
