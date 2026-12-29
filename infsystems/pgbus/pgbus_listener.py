# This module is derived from asyncpg-listen (https://github.com/anna-money/asyncpg-listen),
# modified for PgBus (bounded per-channel concurrency, jittered reconnect backoff, notifications collapsed on
# arrival under ListenPolicy.LAST, a readiness event, and a synthetic notification after every reconnect).
#
# MIT License
#
# Copyright (c) 2021 Yury Pliner
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

import asyncio
import contextlib
import dataclasses
import enum
import logging
import sys
import asyncpg
import random
from typing import Any, Callable, Coroutine, Dict, List, Optional, Set, Union

if sys.version_info < (3, 11, 0):
    from async_timeout import timeout
else:
    from asyncio import timeout  # type: ignore

__all__ = [
    "ConnectFunc", "ListenPolicy", "NO_TIMEOUT", "Notification", "NotificationHandler", "NotificationListener",
    "NotificationOrTimeout", "Timeout",
    # `import *` gave these too in 0.1.0, which had no __all__, and consumers rely on it.
    "Any", "Callable", "Coroutine", "Dict", "List", "Optional", "Set", "Union", "asyncio", "asyncpg",
    "contextlib", "dataclasses", "enum", "logger", "logging", "random", "sys", "timeout",
]

logger = logging.getLogger(__name__)


class ListenPolicy(str, enum.Enum):
    ALL = "ALL"
    LAST = "LAST"

    def __str__(self) -> str:
        return self.value


@dataclasses.dataclass(frozen=True)
class Timeout:
    __slots__ = ("channel",)

    channel: str


@dataclasses.dataclass(frozen=True)
class Notification:
    __slots__ = ("channel", "payload")

    channel: str
    payload: Optional[str]


ConnectFunc = Callable[[], Coroutine[Any, Any, asyncpg.Connection]]
NotificationOrTimeout = Union[Notification, Timeout]
NotificationHandler = Callable[[NotificationOrTimeout], Coroutine]

NO_TIMEOUT: float = -1


class NotificationListener:
    __slots__ = ("_connect", "_reconnect_delay")

    def __init__(self, connect: ConnectFunc, reconnect_delay: float = 5) -> None:
        self._reconnect_delay = reconnect_delay
        self._connect = connect

    async def run(
        self,
        handler_per_channel: Dict[str, NotificationHandler],
        *,
        policy: ListenPolicy = ListenPolicy.ALL,
        notification_timeout: float = 30,
        max_concurrency_per_channel: int = 1,
        ready: Optional[asyncio.Event] = None,
    ) -> None:
        """Listen until cancelled.

        `ready` is set once LISTEN is active on every channel, so the caller can drain existing work knowing
        that anything sent from then on produces a notification.
        """
        queue_per_channel: Dict[str, "asyncio.Queue[Notification]"] = {
            channel: asyncio.Queue() for channel in handler_per_channel.keys()
        }

        read_notifications_task = asyncio.create_task(
            self._read_notifications(
                queue_per_channel=queue_per_channel,
                check_interval=max(1.0, notification_timeout / 3.0),
                collapse=policy == ListenPolicy.LAST,
                ready=ready,
            ),
            name=__package__,
        )
        process_notifications_tasks = [
            asyncio.create_task(
                self._process_notifications(
                    channel,
                    notifications=queue_per_channel[channel],
                    handler=handler,
                    policy=policy,
                    notification_timeout=notification_timeout,
                    max_concurrency_per_channel=max_concurrency_per_channel,
                ),
                name=f"{__package__}.{channel}",
            )
            for channel, handler in handler_per_channel.items()
        ]
        try:
            await asyncio.gather(read_notifications_task, *process_notifications_tasks)
        finally:
            await self._cancel_and_await_tasks([read_notifications_task, *process_notifications_tasks])

    @staticmethod
    async def _cancel_and_await_tasks(tasks: "List[asyncio.Task[None]]") -> None:
        for t in tasks:
            t.cancel()
        for t in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await t

    @staticmethod
    async def _process_notifications(
        channel: str,
        *,
        notifications: "asyncio.Queue[Notification]",
        handler: NotificationHandler,
        policy: ListenPolicy,
        notification_timeout: float,
        max_concurrency_per_channel: int,
    ) -> None:
        max_parallel = max(1, max_concurrency_per_channel)
        inflight: Set["asyncio.Task[None]"] = set()

        async def _invoke(notification: NotificationOrTimeout) -> None:
            try:
                await handler(notification)
            except Exception:
                logger.exception("Failed to handle %s", notification)

        async def _dispatch(notification: NotificationOrTimeout, semaphore: "asyncio.Semaphore") -> None:
            try:
                await _invoke(notification)
            finally:
                semaphore.release()

        semaphore = asyncio.Semaphore(max_parallel)

        try:
            while True:
                try:
                    if notification_timeout == NO_TIMEOUT:
                        notification: NotificationOrTimeout = await notifications.get()
                    else:
                        async with timeout(notification_timeout):
                            notification = await notifications.get()
                except asyncio.TimeoutError:
                    notification = Timeout(channel)

                if policy == ListenPolicy.LAST:
                    # Collapse backlog to the latest item when configured for LAST.
                    while True:
                        try:
                            notification = notifications.get_nowait()
                        except asyncio.QueueEmpty:
                            break

                await semaphore.acquire()
                task = asyncio.create_task(_dispatch(notification, semaphore), name=f"{__package__}.{channel}")
                inflight.add(task)
                task.add_done_callback(inflight.discard)
        finally:
            await NotificationListener._cancel_and_await_tasks(list(inflight))

    async def _read_notifications(
        self,
        queue_per_channel: Dict[str, "asyncio.Queue[Notification]"],
        check_interval: float,
        collapse: bool = False,
        ready: Optional[asyncio.Event] = None,
    ) -> None:
        failed_connect_attempts = 1
        connected_before = False
        while True:
            try:
                connection = await self._connect()
                try:

                    await connection.execute("SELECT set_config('application_name', $1, false)",
                                             f"PgBusHost-{'-'.join(queue_per_channel.keys())}")

                    for channel, queue in queue_per_channel.items():
                        push = self._get_push_callback(queue, collapse)
                        await connection.add_listener(channel, push)
                        if connected_before:
                            # Anything sent while the connection was down produced no notification here.
                            push(None, None, channel, None)
                    connected_before = True
                    # Only now: a connection that opens but cannot listen still counts as a failed attempt.
                    failed_connect_attempts = 1
                    if ready is not None:
                        ready.set()

                    # Periodic round trip so a silently dropped socket raises and triggers a reconnect;
                    # is_closed() alone never notices a dead TCP session.
                    while True:
                        await asyncio.sleep(check_interval)
                        await connection.execute("SELECT 1")
                finally:
                    await asyncio.shield(connection.close())
            except Exception:
                # Retry forever: giving up would take the whole host down during a failover or maintenance window.
                backoff = self._reconnect_delay * (2 ** min(failed_connect_attempts - 1, 10))
                backoff = min(backoff, 60)
                backoff *= random.uniform(0.5, 1.5)
                logger.error(
                    "Listener connection was lost or not established (attempt %d); retrying in %.1f s",
                    failed_connect_attempts,
                    backoff,
                    exc_info=True,
                )
                await asyncio.sleep(backoff)
                failed_connect_attempts += 1

    @staticmethod
    def _get_push_callback(
        queue: "asyncio.Queue[Notification]", collapse: bool = False
    ) -> Callable[[Any, Any, Any, Any], None]:
        def _push(_: Any, __: Any, channel: Any, payload: Any) -> None:
            if collapse:
                # Keep at most one pending notification: while dispatch is blocked a hot producer would
                # otherwise grow the queue without bound, and only the latest one is ever dispatched.
                while True:
                    try:
                        queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
            queue.put_nowait(Notification(channel, payload))

        return _push
