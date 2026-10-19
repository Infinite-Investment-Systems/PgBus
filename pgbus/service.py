"""A ready-made consumer process: a Host plus health, status and admin endpoints (`pip install pgbus[service]`).

    from pgbus.service import ConsumerService, ServiceSettings

    settings = ServiceSettings.load("config/etl.yaml")   # YAML, then PGBUS_ environment variables on top
    service = ConsumerService(settings, registry, state_factory=build_container)
    service.run()                                        # blocks until SIGTERM/SIGINT, then drains

The HTTP API (Starlette, served by uvicorn on the host's own event loop, not in a thread):

    GET  /health/live                          200 while the process works: the host has not failed and its
                                               listener task is alive (it reconnects by itself)
    GET  /health/ready                         200 once the schema is checked and LISTEN is established, while
                                               not draining and, with readiness_max_oldest_age_seconds, while no
                                               consumed queue's oldest pending message is older; 503 otherwise
    GET  /status                               state, per-queue statistics, handlers in flight, dead letters
    GET  /metrics                              Prometheus text format, when settings.metrics == "prometheus"
    POST /shutdown                             drain and exit, as SIGTERM does
    POST /registrations/{queue}/{type}/pause   pause a registration (messages wait)
    POST /registrations/{queue}/{type}/resume  resume it

The POST endpoints need the shutdown token (`Authorization: Bearer <token>`) when settings.shutdown_token is
set, and otherwise accept requests from the loopback interface only.

SIGTERM and SIGINT flip readiness to false, stop pulling messages, give in-flight handlers up to
graceful_timeout_seconds, then stop the API and return. Run it under a process manager whose stop timeout
(Kubernetes: terminationGracePeriodSeconds) is longer than graceful_timeout_seconds.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import datetime
import hmac
import inspect
import logging
import signal
import sys
from collections.abc import Awaitable, Callable, Iterator, Sequence
from typing import Annotated, Any, Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, InitSettingsSource, NoDecode, PydanticBaseSettingsSource

import pgbus
import pgbus.logging as log_context
from pgbus import inspect as pgbus_inspect
from pgbus.bus import Bus
from pgbus.host import Host
from pgbus.metrics import Metrics
from pgbus.models import HostSettings
from pgbus.registry import Registry

try:
    import uvicorn
    import yaml
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import JSONResponse, PlainTextResponse, Response
    from starlette.routing import Route
except ImportError as _missing:  # pragma: no cover - exercised only without the extra
    raise ImportError(
        f"pgbus.service needs the service extra: pip install pgbus[service] ({_missing.name} is missing)"
    ) from _missing

logger = logging.getLogger(__name__)

ServiceState = Literal["starting", "running", "draining", "stopped", "failed"]
Hook = Callable[["ConsumerService"], Awaitable[None] | None]

_LOOPBACK = {"127.0.0.1", "::1", "localhost"}
# The YAML values of the ServiceSettings.load() call in progress (a source below the environment).
_yaml_values: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar("pgbus_yaml_values", default=None)


class ServiceSettings(HostSettings):
    """HostSettings plus what a consumer process needs. Every field can come from a PGBUS_ environment variable
    (PGBUS_DSN, PGBUS_QUEUES="a,b", PGBUS_API_PORT, ...); ServiceSettings.load() adds a YAML file below them."""

    service_name: str = "pgbus"
    # The queues to consume; empty means every queue of the registry.
    queues: Annotated[list[str], NoDecode] = Field(default_factory=list)
    # Connection string of the bus pool (PGBUS_DSN), and of the host's LISTEN connection (PGBUS_LISTEN_DSN),
    # which must reach Postgres directly or through a session-mode pooler; it defaults to dsn.
    dsn: str | None = None
    listen_dsn: str | None = None
    # The bus pool: at least one connection per worker plus headroom; None sizes it from the queues and
    # max_workers_per_queue.
    pool_min_size: int = Field(default=1, ge=0)
    pool_max_size: int | None = Field(default=None, ge=2)
    api_enabled: bool = True
    api_host: str = "127.0.0.1"
    api_port: int = Field(default=8080, ge=0, le=65535)  # 0 picks a free port (see ConsumerService.api_port)
    # How long in-flight handlers get after SIGTERM before they are cancelled.
    graceful_timeout_seconds: float = Field(default=30, ge=0)
    # Readiness fails while a consumed queue's oldest pending message has waited longer than this; None: no check.
    readiness_max_oldest_age_seconds: float | None = Field(default=None, gt=0)
    metrics: Literal["off", "prometheus"] = "off"
    # Required by POST /shutdown and the pause/resume endpoints when set; without it they accept loopback only.
    shutdown_token: str | None = None
    # Level of the root logger when the service sets up logging (only when the root logger has no handlers).
    log_level: str = "INFO"

    @field_validator("queues", mode="before")
    @classmethod
    def _split_queues(cls, value: Any) -> Any:
        if isinstance(value, str):
            return [q.strip() for q in value.split(",") if q.strip()]
        return value

    @property
    def effective_listen_dsn(self) -> str | None:
        return self.listen_dsn or self.dsn

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        yaml_values = _yaml_values.get()
        sources = [init_settings, env_settings, dotenv_settings]
        if yaml_values:
            sources.append(InitSettingsSource(settings_cls, init_kwargs=yaml_values))
        sources.append(file_secret_settings)
        return tuple(sources)

    @classmethod
    def load(cls, path: str | None = None, **overrides: Any) -> ServiceSettings:
        """Settings from the YAML file at `path` (a mapping of field names), overridden by PGBUS_ environment
        variables, overridden by `overrides`."""
        values: dict[str, Any] = {}
        if path is not None:
            with open(path, encoding="utf-8") as f:
                loaded = yaml.safe_load(f)
            if loaded is not None and not isinstance(loaded, dict):
                raise ValueError(f"{path} must contain a mapping of setting names to values")
            values = dict(loaded or {})
        token = _yaml_values.set(values)
        try:
            return cls(**overrides)
        finally:
            _yaml_values.reset(token)


class ConsumerService:
    """Runs a Host for the configured queues with health, status and admin endpoints; see the module docstring."""

    def __init__(
        self,
        settings: ServiceSettings,
        registry: Registry,
        *,
        state_factory: Callable[[], Any] | None = None,
        bus: Bus | None = None,
        metrics: Metrics | None = None,
        on_startup: Hook | None = None,
        on_shutdown: Hook | None = None,
    ):
        """
        Args:
            settings: The service and host settings.
            registry: The handlers.
            state_factory: Called (and awaited, if it returns an awaitable) once at startup; its value is
                context.state for in-process handlers.
            bus: A Bus to use instead of creating one from settings.dsn (it is not closed at the end).
            metrics: Instrumentation hooks; with settings.metrics "prometheus" and none given, a PrometheusMetrics
                on a registry of its own, served on /metrics.
            on_startup, on_shutdown: Called with the service (and awaited if needed) after the bus is ready and
                before the host starts, and after the host has drained.
        """
        if bus is None and not settings.dsn:
            raise ValueError("ServiceSettings.dsn (PGBUS_DSN) is required unless a Bus is passed")
        if bus is None and not settings.effective_listen_dsn:
            raise ValueError("ServiceSettings.listen_dsn or dsn is required")
        self.settings = settings
        self.registry = registry
        self._state_factory = state_factory
        self._bus = bus
        self._owns_bus = bus is None
        self._metrics = metrics
        self._prometheus_registry: Any = None
        self._on_startup = on_startup
        self._on_shutdown = on_shutdown
        self._host: Host | None = None
        self._state: ServiceState = "starting"
        self._schema_checked = False
        self._shutdown_requested: asyncio.Event | None = None
        self._server: uvicorn.Server | None = None
        self.app = self._build_app()

    # ----------------------------------------------------------------------------------------------------------
    # Properties

    @property
    def state(self) -> ServiceState:
        return self._state

    @property
    def host(self) -> Host:
        if self._host is None:
            raise RuntimeError("The host exists once serve() has started")
        return self._host

    @property
    def bus(self) -> Bus:
        if self._bus is None:
            raise RuntimeError("The bus exists once serve() has started")
        return self._bus

    @property
    def api_port(self) -> int | None:
        """The port the API listens on (the actual one when settings.api_port is 0), None before it is up."""
        server = self._server
        if server is None or not server.started:
            return None
        for listener in getattr(server, "servers", []):
            for sock in listener.sockets:
                port: int = sock.getsockname()[1]
                return port
        return None

    # ----------------------------------------------------------------------------------------------------------
    # Running

    def run(self) -> None:
        """Serve until SIGTERM, SIGINT (Ctrl+C) or POST /shutdown, then drain and return."""
        try:
            asyncio.run(self.serve())
        except KeyboardInterrupt:
            pass  # Python 3.10: Ctrl+C interrupts asyncio.run() itself; the host was cancelled with it

    def request_shutdown(self) -> None:
        """Begin the graceful shutdown (what SIGTERM and POST /shutdown do). Safe to call more than once."""
        if self._state in ("starting", "running"):
            logger.info("Shutdown requested; draining")
        if self._shutdown_requested is not None:
            self._shutdown_requested.set()

    async def serve(self, *, install_signal_handlers: bool = True) -> None:
        """Run the service on the current event loop until shutdown is requested, then drain and return.

        With install_signal_handlers (the default), SIGTERM and SIGINT request the shutdown; pass False when
        embedding the service in an application that handles signals itself and calls request_shutdown().
        """
        self._shutdown_requested = asyncio.Event()
        self._state = "starting"
        _setup_logging(self.settings.log_level)
        host_task: asyncio.Task[None] | None = None
        api_task: asyncio.Task[None] | None = None
        try:
            with self._signals(install_signal_handlers):
                await self._start_bus()
                state = await _maybe_await(self._state_factory()) if self._state_factory is not None else None
                self._host = Host(
                    self.bus,
                    self.settings.effective_listen_dsn or "",
                    self.settings,
                    registry=self.registry,
                    state=state,
                    metrics=self._metrics,
                )
                if self.settings.api_enabled:
                    api_task = asyncio.create_task(self._serve_api(), name="pgbus.service.api")
                if self._on_startup is not None:
                    await _maybe_await(self._on_startup(self))
                host_task = asyncio.create_task(
                    self.host.start(list(self.settings.queues) or None), name="pgbus.service.host"
                )
                self._state = "running"
                logger.info("Service %s started", self.settings.service_name)
                waiter = asyncio.create_task(self._shutdown_requested.wait())
                watched: set[asyncio.Task[Any]] = {waiter, host_task}
                if api_task is not None:
                    watched.add(api_task)
                try:
                    await asyncio.wait(watched, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    waiter.cancel()
                await self._drain(host_task)
                failed = self._failure(host_task) or (self._failure(api_task) if api_task is not None else None)
                if failed is not None:
                    self._state = "failed"
                    raise failed
        except asyncio.CancelledError:
            # Ctrl+C under asyncio.run(), or the embedding application cancelled us: drain all the same.
            if host_task is not None:
                await self._drain(host_task)
            raise
        finally:
            await self._stop_api(api_task)
            if self._on_shutdown is not None and self._host is not None:
                try:
                    await _maybe_await(self._on_shutdown(self))
                except Exception:
                    logger.exception("on_shutdown failed")
            if self._owns_bus and self._bus is not None:
                await self._bus.close()
            if self._state != "failed":
                self._state = "stopped"
            logger.info("Service %s stopped", self.settings.service_name)

    async def _start_bus(self) -> None:
        if self.settings.metrics == "prometheus" and self._metrics is None:
            self._metrics = self._new_prometheus_metrics()
        elif self.settings.metrics == "prometheus":
            self._prometheus_registry = getattr(self._metrics, "registry", None)
        if self._bus is None:
            s = self.settings
            assert s.dsn is not None  # checked in __init__
            queue_count = max(1, len(s.queues) or len(self.registry.queues()))
            max_size = s.pool_max_size or queue_count * s.max_workers_per_queue + 3
            self._bus = await Bus.from_connection_string(
                s.dsn,
                pool_name=f"pgbus-{s.service_name}"[:63],
                min_pool_size=min(s.pool_min_size, max_size),
                max_pool_size=max_size,
                notify_mode=s.notify_mode or "after_commit",
                registration_ttl_seconds=s.registration_ttl_seconds,
                metrics=self._metrics,
            )
        else:
            await self._bus.check_schema()
        if self._metrics is None:
            self._metrics = self._bus.metrics
        self._schema_checked = True

    def _new_prometheus_metrics(self) -> Metrics:
        try:
            import prometheus_client
        except ImportError as ex:
            raise ImportError('metrics "prometheus" needs prometheus-client: pip install pgbus[prometheus]') from ex
        from pgbus.metrics import PrometheusMetrics

        registry = prometheus_client.CollectorRegistry()
        for collector in (prometheus_client.ProcessCollector, prometheus_client.PlatformCollector):
            with contextlib.suppress(Exception):
                collector(registry=registry)
        self._prometheus_registry = registry
        return PrometheusMetrics(registry=registry)

    async def _drain(self, host_task: asyncio.Task[None]) -> None:
        if self._state in ("draining", "stopped", "failed"):
            return
        self._state = "draining"
        if self._host is not None:
            await self._host.stop(self.settings.graceful_timeout_seconds)
        await asyncio.wait({host_task})

    @staticmethod
    def _failure(task: asyncio.Task[Any] | None) -> BaseException | None:
        if task is None or not task.done() or task.cancelled():
            return None
        return task.exception()

    async def _serve_api(self) -> None:
        config = uvicorn.Config(
            self.app,
            host=self.settings.api_host,
            port=self.settings.api_port,
            log_config=None,
            access_log=False,
            lifespan="off",
        )
        self._server = server = _Server(config)
        await server.serve()

    async def _stop_api(self, api_task: asyncio.Task[None] | None) -> None:
        if api_task is None:
            return
        if self._server is not None:
            self._server.should_exit = True
        try:
            await asyncio.wait_for(asyncio.shield(api_task), 10)
        except (asyncio.TimeoutError, Exception):
            api_task.cancel()
            await asyncio.wait({api_task})

    @contextlib.contextmanager
    def _signals(self, install: bool) -> Iterator[None]:
        if not install:
            yield
            return
        loop = asyncio.get_running_loop()
        installed: list[signal.Signals] = []
        previous: dict[signal.Signals, Any] = {}
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self.request_shutdown)
                installed.append(sig)
            except (NotImplementedError, RuntimeError, ValueError):
                # Windows has no loop signal handlers. SIGINT is left to asyncio.run() (it cancels serve(), which
                # drains); SIGTERM gets a plain handler when we are in the main thread.
                if sig == signal.SIGTERM:
                    with contextlib.suppress(ValueError, OSError):
                        previous[sig] = signal.signal(sig, lambda *_: loop.call_soon_threadsafe(self.request_shutdown))
        try:
            yield
        finally:
            for sig in installed:
                loop.remove_signal_handler(sig)
            for sig, handler in previous.items():
                with contextlib.suppress(ValueError, OSError):
                    signal.signal(sig, handler)

    # ----------------------------------------------------------------------------------------------------------
    # The API

    def _build_app(self) -> Starlette:
        return Starlette(
            routes=[
                Route("/health/live", self._live, methods=["GET"]),
                Route("/health/ready", self._ready, methods=["GET"]),
                Route("/status", self._status, methods=["GET"]),
                Route("/metrics", self._metrics_endpoint, methods=["GET"]),
                Route("/shutdown", self._shutdown, methods=["POST"]),
                Route("/registrations/{queue}/{message_type}/{action}", self._set_active, methods=["POST"]),
            ]
        )

    async def _live(self, request: Request) -> Response:
        problems = []
        if self._state == "failed":
            problems.append("the service failed")
        elif self._state == "running" and self._host is not None and not self._host.stopping:
            if self._host.queues and not self._host.listener_alive:
                problems.append("the listener task has ended")
        return _health(problems)

    async def _ready(self, request: Request) -> Response:
        problems = []
        if not self._schema_checked:
            problems.append("the schema has not been checked yet")
        if self._state != "running":
            problems.append(f"the service is {self._state}")
        if self._host is None or not self._host.is_listening:
            problems.append("LISTEN is not established")
        limit = self.settings.readiness_max_oldest_age_seconds
        if limit is not None and not problems:
            try:
                async with self.bus.connection() as conn:
                    stats = await pgbus_inspect.queue_stats(conn, self.host.queues)
            except Exception as ex:
                problems.append(f"queue statistics are unavailable: {ex}")
            else:
                for s in stats:
                    if s.oldest_pending is not None and s.oldest_pending.total_seconds() > limit:
                        problems.append(
                            f"queue {s.queue_name}: the oldest pending message has waited "
                            f"{s.oldest_pending.total_seconds():.0f} s (limit {limit:g} s)"
                        )
        return _health(problems)

    async def _status(self, request: Request) -> Response:
        body: dict[str, Any] = {
            "service": self.settings.service_name,
            "version": pgbus.__version__,
            "state": self._state,
            "listening": self._host is not None and self._host.is_listening,
            "in_flight": self._host.in_flight if self._host is not None else 0,
            "queues": [],
            "dead_letters": [],
        }
        if self._host is not None and self._bus is not None:
            queues = self._host.queues or list(self.settings.queues) or self.registry.queues()
            async with self.bus.connection() as conn:
                stats = await pgbus_inspect.queue_stats(conn, queues)
                dead = await pgbus_inspect.dead_letters_by_type(conn, queues)
            body["queues"] = [
                {
                    "queue": s.queue_name,
                    "pending": s.pending,
                    "scheduled": s.scheduled,
                    "leased": s.leased,
                    "retrying": s.retrying,
                    "oldest_pending_seconds": _seconds(s.oldest_pending),
                    "dead_letters": s.dead_letters,
                }
                for s in stats
            ]
            body["dead_letters"] = [
                {
                    "queue": d.queue_name,
                    "type": d.message_type,
                    "count": d.count,
                    "last_captured_at": d.last_captured_at.isoformat(),
                }
                for d in dead
            ]
        return JSONResponse(body)

    async def _metrics_endpoint(self, request: Request) -> Response:
        if self.settings.metrics != "prometheus":
            return PlainTextResponse("metrics are off\n", status_code=404)
        import prometheus_client

        registry = self._prometheus_registry or prometheus_client.REGISTRY
        return Response(prometheus_client.generate_latest(registry), media_type=prometheus_client.CONTENT_TYPE_LATEST)

    async def _shutdown(self, request: Request) -> Response:
        denied = self._authorize(request)
        if denied is not None:
            return denied
        self.request_shutdown()
        return JSONResponse({"state": "draining"}, status_code=202)

    async def _set_active(self, request: Request) -> Response:
        denied = self._authorize(request)
        if denied is not None:
            return denied
        queue = request.path_params["queue"]
        message_type = request.path_params["message_type"]
        action = request.path_params["action"]
        if action not in ("pause", "resume"):
            return JSONResponse({"error": "use pause or resume"}, status_code=404)
        if self._bus is None:
            return JSONResponse({"error": "the service is not running"}, status_code=503)
        found = await self.bus.set_registration_active(queue, message_type, action == "resume")
        if not found:
            return JSONResponse({"error": f"no registration {message_type}@{queue}"}, status_code=404)
        return JSONResponse({"queue": queue, "type": message_type, "active": action == "resume"})

    def _authorize(self, request: Request) -> Response | None:
        token = self.settings.shutdown_token
        if token:
            supplied = request.headers.get("authorization", "")
            if supplied.lower().startswith("bearer ") and hmac.compare_digest(supplied[7:].strip(), token):
                return None
            return JSONResponse({"error": "a valid Authorization: Bearer token is required"}, status_code=403)
        client = request.client.host if request.client is not None else None
        if client in _LOOPBACK:
            return None
        return JSONResponse({"error": "allowed from the loopback interface only"}, status_code=403)


class _Server(uvicorn.Server):
    """uvicorn's server without its own signal handling: the service handles signals and drains first."""

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield

    def install_signal_handlers(self) -> None:  # older uvicorn releases
        pass


def _health(problems: Sequence[str]) -> Response:
    if problems:
        return JSONResponse({"status": "unavailable", "problems": list(problems)}, status_code=503)
    return JSONResponse({"status": "ok"})


def _seconds(value: datetime.timedelta | None) -> float | None:
    return round(value.total_seconds(), 3) if value is not None else None


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _setup_logging(level: str) -> None:
    """Basic logging with the message context when the application has set up none; the context filter on every
    root handler either way, so records logged while a message is handled carry its key, queue and type."""
    root = logging.getLogger()
    if not root.handlers:
        stream = logging.StreamHandler(sys.stderr)
        stream.setFormatter(
            logging.Formatter(
                "%(asctime)s %(levelname)s %(name)s [%(queue_name)s %(message_type)s %(message_key)s] %(message)s"
            )
        )
        root.addHandler(stream)
        root.setLevel(level.upper())
    for handler in root.handlers:
        log_context.install_context_filter(handler)


__all__ = ["ConsumerService", "ServiceSettings", "ServiceState"]
