"""Sub-process handler execution: a persistent, recycled pool of worker processes.

Sub-process handlers exist for handlers whose memory the host must get back: CPython seldom returns freed
arena memory (large numpy or pandas allocations, a fragmented heap) to the operating system, so only the end
of a process reliably reclaims it. Workers are therefore recycled after max_tasks_per_child messages, or
sooner when their resident memory passes max_rss_mb, and "fresh" isolation runs a message in a process of its
own. A worker that exceeds its time limit, or whose handler crashes it, is killed and replaced.

Workers are started with the "spawn" method by default (the only one on Windows, the default on macOS): the
child imports the handler's module, and the application's main module must be import-safe, with its entry
point guarded by `if __name__ == "__main__":`.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import logging
import logging.handlers
import multiprocessing
import multiprocessing.connection
import os
import platform
import sys
import traceback
from collections.abc import Callable
from typing import Any, Protocol

import pgbus.logging as log_context
from pgbus.exceptions import NoRetry, SubProcessHandlerError
from pgbus.metrics import Metrics, NullMetrics, emit

logger = logging.getLogger(__name__)

_JOIN_SECONDS = 5


@dataclasses.dataclass(frozen=True)
class SubProcessResult:
    """What a worker reports back for one task. Plain data, so it pickles whatever the handler raised."""

    success: bool
    no_retry: bool = False
    exception_type: str | None = None
    message: str | None = None
    traceback: str | None = None
    pid: int = 0
    recycle: bool = False  # the worker exits after this task
    recycle_reason: str | None = None  # "max_tasks" or "rss" when recycle is set


class _PipeEnd(Protocol):
    """One end of a multiprocessing Pipe: a Connection, or a PipeConnection on Windows."""

    def send(self, obj: Any) -> None: ...

    def recv(self) -> Any: ...

    def close(self) -> None: ...


class _Worker:
    def __init__(self, process: multiprocessing.process.BaseProcess, conn: _PipeEnd):
        self.process = process
        self.conn = conn

    @property
    def name(self) -> str:
        return f"{self.process.name} (pid {self.process.pid})"


class ProcessPool:
    """Runs handlers in worker processes, at most `size` at a time (plus "fresh" ones, which have their own)."""

    def __init__(
        self,
        size: int,
        *,
        max_tasks_per_child: int = 100,
        max_rss_mb: float | None = None,
        start_method: str | None = "spawn",
        metrics: Metrics | None = None,
    ):
        if size < 1:
            raise ValueError("size must be at least 1")
        if max_tasks_per_child < 1:
            raise ValueError("max_tasks_per_child must be at least 1")
        self.size = size
        self.max_tasks_per_child = max_tasks_per_child
        self.max_rss_mb = max_rss_mb
        self.metrics: Metrics = metrics if metrics is not None else NullMetrics()
        self._mp = multiprocessing.get_context(start_method)
        self._slots = asyncio.Semaphore(size)
        self._idle: list[_Worker] = []
        self._busy: set[_Worker] = set()
        # Blocking pipe reads and process starts and joins run here, never on the event loop.
        self._threads = concurrent.futures.ThreadPoolExecutor(
            max_workers=2 * size + 4, thread_name_prefix="pgbus-process-pool"
        )
        # Child log records come back through this queue and are handled by the parent's loggers.
        self._log_queue = self._mp.Queue()
        self._log_listener = logging.handlers.QueueListener(self._log_queue, _ToParentLoggers())
        self._log_listener.start()
        self._closed = False
        self._spawned = 0

    async def run(self, handler: Callable[..., Any], context: Any, message: Any, *, fresh: bool = False) -> None:
        """Run `handler(context, message)` in a worker; raise NoRetry or SubProcessHandlerError on failure.

        Cancelling the call (handler timeout, host stop) kills the worker.
        """
        if self._closed:
            raise RuntimeError("The process pool is closed")
        if fresh:
            worker = await self._spawn(max_tasks=1)
            try:
                result = await self._exchange(worker, handler, context, message)
            finally:
                await self._retire(worker)
            _raise_for(result)
            return

        async with self._slots:
            worker = self._idle.pop() if self._idle else await self._spawn(self.max_tasks_per_child)
            self._busy.add(worker)
            keep = False
            reason = "killed"  # unless the exchange below returns
            try:
                result = await self._exchange(worker, handler, context, message)
                keep = not result.recycle and not self._closed
                reason = result.recycle_reason or "closed"
            except SubProcessHandlerError:
                reason = "crashed"
                raise
            finally:
                self._busy.discard(worker)
                if keep:
                    self._idle.append(worker)
                else:
                    if reason != "closed":
                        emit(self.metrics, "process_pool_worker_recycled", reason)
                    await self._retire(worker)
        _raise_for(result)

    async def _exchange(
        self, worker: _Worker, handler: Callable[..., Any], context: Any, message: Any
    ) -> SubProcessResult:
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(self._threads, worker.conn.send, (handler, context, message))
            result = await loop.run_in_executor(self._threads, _receive, worker.conn)
        except BaseException:
            # Cancelled (timeout, stop) or the pipe broke: the worker must not outlive the attempt.
            logger.warning("Killing worker %s", worker.name)
            worker.process.kill()
            raise
        if result is None:
            # The worker died without reporting (killed, crashed in C code, os._exit()): only the exit code tells.
            await loop.run_in_executor(self._threads, worker.process.join, _JOIN_SECONDS)
            exit_code = worker.process.exitcode
            raise SubProcessHandlerError(
                f"Sub-process {worker.name} exited with code {exit_code} without reporting a result",
                exit_code=exit_code,
            )
        return result

    async def _spawn(self, max_tasks: int) -> _Worker:
        parent_end, child_end = self._mp.Pipe()
        self._spawned += 1
        # BaseContext, what get_context() is typed to return, declares no Process; every concrete context has one.
        process = self._mp.Process(  # type: ignore[attr-defined]
            target=_worker_main,
            args=(child_end, self._log_queue, logging.getLogger().getEffectiveLevel(), max_tasks, self.max_rss_mb),
            name=f"pgbus-worker-{self._spawned}",
            daemon=True,
        )
        await asyncio.get_running_loop().run_in_executor(self._threads, process.start)
        child_end.close()
        logger.debug("Started worker process %s", process.pid)
        return _Worker(process, parent_end)

    async def _retire(self, worker: _Worker) -> None:
        """Let a worker exit (it does by itself after its last task), killing it if it does not."""
        loop = asyncio.get_running_loop()
        if worker.process.is_alive():
            try:
                worker.conn.send(None)
            except (OSError, ValueError):
                pass
            await loop.run_in_executor(self._threads, worker.process.join, _JOIN_SECONDS)
            if worker.process.is_alive():
                worker.process.kill()
                await loop.run_in_executor(self._threads, worker.process.join, _JOIN_SECONDS)
        else:
            await loop.run_in_executor(self._threads, worker.process.join, _JOIN_SECONDS)
        worker.conn.close()
        logger.debug("Worker %s exited with code %s", worker.name, worker.process.exitcode)

    async def close(self) -> None:
        """Stop the idle workers; busy ones are killed. The pool cannot be used afterwards."""
        if self._closed:
            return
        self._closed = True
        workers, self._idle = self._idle, []
        for worker in list(self._busy):
            worker.process.kill()
        await asyncio.gather(*(self._retire(w) for w in workers), return_exceptions=True)
        self._log_listener.stop()
        self._log_queue.close()
        self._threads.shutdown(wait=False)


def _raise_for(result: SubProcessResult) -> None:
    if result.success:
        return
    if result.no_retry:
        raise NoRetry(result.traceback or result.message)
    raise SubProcessHandlerError(
        result.traceback or f"{result.exception_type}: {result.message}",
        exception_type=result.exception_type,
        child_message=result.message,
        child_traceback=result.traceback,
    )


def _receive(conn: _PipeEnd) -> SubProcessResult | None:
    try:
        result: SubProcessResult = conn.recv()
        return result
    except (EOFError, OSError):
        return None


class _ToParentLoggers(logging.Handler):
    """Hands a record from a child to the parent's logger of the same name."""

    def emit(self, record: logging.LogRecord) -> None:
        logging.getLogger(record.name).handle(record)


# --------------------------------------------------------------------------------------------------------------
# The worker process


def _worker_main(
    conn: _PipeEnd,
    log_queue: multiprocessing.Queue[logging.LogRecord],
    log_level: int,
    max_tasks: int,
    max_rss_mb: float | None,
) -> None:
    root = logging.getLogger()
    to_parent = logging.handlers.QueueHandler(log_queue)
    # The message context travels with each record, so the parent's handlers see the same fields as in-process.
    log_context.install_context_filter(to_parent)
    root.handlers[:] = [to_parent]
    root.setLevel(log_level)
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    tasks = 0
    while True:
        try:
            task = conn.recv()
        except (EOFError, OSError):
            return  # the parent went away
        except Exception as ex:
            # The task did not unpickle, e.g. the handler's module cannot be imported here.
            conn.send(_failure(ex))
            continue
        if task is None:
            return
        handler, context, message = task
        token = log_context.bind_message(message)
        try:
            asyncio.run(handler(context, message))
            result = SubProcessResult(success=True)
        except Exception as ex:
            result = _failure(ex)
        finally:
            log_context.unbind(token)
        tasks += 1
        reason = "max_tasks" if tasks >= max_tasks else "rss" if _rss_exceeded(max_rss_mb) else None
        conn.send(dataclasses.replace(result, pid=os.getpid(), recycle=reason is not None, recycle_reason=reason))
        if reason is not None:
            return


def _failure(ex: Exception) -> SubProcessResult:
    return SubProcessResult(
        success=False,
        no_retry=isinstance(ex, NoRetry),
        exception_type=type(ex).__qualname__,
        message=str(ex),
        traceback=traceback.format_exc(),
        pid=os.getpid(),
    )


def _rss_exceeded(max_rss_mb: float | None) -> bool:
    """Whether this process's resident memory is above the limit; False when it cannot be measured."""
    if not max_rss_mb:
        return False
    try:
        import psutil

        rss = psutil.Process().memory_info().rss
    except ImportError:
        if sys.platform == "win32":
            return False  # neither psutil nor resource (Windows without psutil): not measured
        import resource

        # Peak, not current, resident size: kilobytes on Linux, bytes on macOS.
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        rss = peak if platform.system() == "Darwin" else peak * 1024
    if rss > max_rss_mb * 1024 * 1024:
        logging.getLogger(__name__).info(
            "Worker %s uses %.0f MB, above %s MB; recycling it", os.getpid(), rss / 1024 / 1024, max_rss_mb
        )
        return True
    return False
