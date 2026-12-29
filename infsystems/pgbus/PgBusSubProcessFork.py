import dataclasses
import multiprocessing
import logging.handlers
import platform
import traceback
# noinspection PyProtectedMember
from pydoc import locate
from infsystems.pgbus.PgBusHandlerContext import Any, BasePgBus, PgBusHandlerContext, PgBusHostSettings, asyncpg
import asyncio
from dotenv import load_dotenv
from infsystems.pgbus.bus_model import NoRetryException, PgBusMessage

__all__ = [
    "BasePgBus", "NoRetryException", "PgBusHandlerContext", "PgBusHostSettings", "PgBusMessage",
    "PgBusSubProcessFork", "SubProcessHandlerError", "SubProcessResult",
    # `import *` gave these too in 0.1.0, which had no __all__, and consumers rely on it.
    "Any", "asyncio", "asyncpg", "load_dotenv", "locate", "logging", "multiprocessing", "platform", "traceback",
]

logger = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class SubProcessResult:
    """What the child reports back to the parent. Plain data, so it pickles whatever the handler raised."""
    success: bool
    no_retry: bool = False
    exception_type: str | None = None
    message: str | None = None
    traceback: str | None = None


class SubProcessHandlerError(Exception):
    """A sub-process handler raised; carries the child's exception type and formatted traceback."""
    def __init__(self, result: SubProcessResult):
        self.exception_type = result.exception_type
        self.child_message = result.message
        self.child_traceback = result.traceback
        super().__init__(result.traceback or f'{result.exception_type}: {result.message}')


class PgBusSubProcessFork:
    """
    A utility class to help with forking a new process and running the processing functions as a separate
    python process. This is only used for queues that are registered with run_as_subprocess as True.
    The parent process will call the child process asynchronously as a coroutine.
    Log entries emitted by the child process are exchanged back to the parent process to log.
    Exceptions thrown by the child process are also exchanged back to the parent process to catch and handle.
    """
    async def run(self,
                  context: PgBusHandlerContext,
                  message: PgBusMessage,
                  handler_function: str
                  ):
        with multiprocessing.Manager() as mp_manager:
            logger_queue = mp_manager.Queue()
            result_queue = mp_manager.Queue()

            handlers = self._get_all_configured_handlers()
            listener = logging.handlers.QueueListener(
                logger_queue,
                *handlers,
                respect_handler_level=True)
            listener.start()

            process = multiprocessing.Process(target=self._process_message,
                                              args=(context,
                                                    message,
                                                    handler_function,
                                                    logger_queue,
                                                    result_queue,
                                                    logging.getLogger().getEffectiveLevel()))
            process.name = f'{message.queue_name}-{message.message_type}-{message.key}'
            process.start()

            # Wait for the process to complete using an executor to avoid blocking the asyncio event loop
            try:
                await asyncio.get_running_loop().run_in_executor(None, process.join)
            except BaseException:
                # Cancelled (host stop or handler timeout): the child must not outlive the attempt.
                logger.warning('Killing sub-process %s', process.name)
                process.kill()
                process.join(5)
                raise
            finally:
                listener.stop()

            exit_code = process.exitcode
            result: SubProcessResult | None = None
            try:
                result = result_queue.get(timeout=1)
            except Exception:
                pass
            finally:
                self._deplete_queue(result_queue)
                self._deplete_queue(logger_queue)
                try:
                    process.terminate()
                    if process.is_alive():
                        process.kill()
                except Exception:
                    logger.debug('Failed to terminate sub-process %s', process.name, exc_info=True)

            # A handler that raised reports it on the queue (and the child then exits non-zero);
            # surface the child's own exception rather than the exit code.
            if result is not None and not result.success:
                if result.no_retry:
                    raise NoRetryException(result.traceback)
                raise SubProcessHandlerError(result)

            # A child that was killed, crashed or called sys.exit() reports nothing on the exception queue,
            # so the exit code is the only reliable failure signal. Never treat a non-zero exit as success.
            if exit_code != 0:
                raise RuntimeError(
                    f'Sub-process {process.name} exited with code {exit_code} without reporting an exception. A '
                    f'negative code is the signal that killed it (-9 is SIGKILL, which the out-of-memory killer '
                    f'sends). With a positive code it ended on its own; a traceback, if any, is in the standard '
                    f'error of the host.')

    @staticmethod
    def _deplete_queue(queue: multiprocessing.Queue):
        while True:
            try:
                queue.get(True, 0.1)
            except Exception:
                return

    @staticmethod
    def _process_message(context: PgBusHandlerContext,
                         message: PgBusMessage,
                         handler_function: str,
                         logger_queue: multiprocessing.Queue,
                         result_queue: multiprocessing.Queue,
                         log_level: int = logging.WARNING):
        load_dotenv()
        try:
            # Forward the child's records to the parent's handlers, at the parent's level.
            h = logging.handlers.QueueHandler(logger_queue)
            root = logging.getLogger()
            root.addHandler(h)
            root.setLevel(log_level)
            logger.debug('Running %s in a sub-process', handler_function)
            processor = locate(handler_function)
            # noinspection PyCallingNonCallable
            if platform.system() == 'Windows':
                asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
            # noinspection PyCallingNonCallable
            asyncio.run(main=processor(context=context, message=message))
            logger.debug('%s finished successfully', handler_function)
            result_queue.put(SubProcessResult(success=True))

        except Exception as ex:
            result_queue.put(SubProcessResult(success=False,
                                              no_retry=isinstance(ex, NoRetryException),
                                              exception_type=type(ex).__qualname__,
                                              message=str(ex),
                                              traceback=traceback.format_exc()))
            raise

    @staticmethod
    def _get_all_configured_handlers():
        """Retrieve all handlers from the configured loggers, including the root logger."""
        all_handlers = []
        # Retrieve handlers from the root logger
        for handler in logging.getLogger().handlers:
            all_handlers.append(handler)

        # TODO: needs a bit more investigation
        # Retrieve handlers from all other configured loggers
        # for logger_name in logging.Logger.manager.loggerDict:
        #     logger = logging.getLogger(logger_name)
        #     if hasattr(logger, 'handlers'):
        #         all_handlers.extend(logger.handlers)
        return all_handlers
