"""The public surface of 0.1.0 (commit adba3ab), pinned so that no 0.1.x release removes or reorders any of it."""
import asyncio
import importlib
import inspect
import logging
import queue as queue_module

import pytest

import infsystems.pgbus.PgBusSubProcessFork as sub_process_module
from infsystems.pgbus.PgBus import PgBus
from infsystems.pgbus.PgBusHandlerContext import PgBusHandlerContext
from infsystems.pgbus.PgBusHost import PgBusHost
from infsystems.pgbus.PgBusSubProcessFork import PgBusSubProcessFork
from infsystems.pgbus.bus_model import PgBusHostSettings, PgBusMessage, PgBusRegistration
from tests import handlers

pytestmark = pytest.mark.no_database

# What `from <module> import *` gave in 0.1.0, imported helpers included, because consumers rely on it.
STAR_NAMES = {
    "BaseBus": "BasePgBus PgBusMessage abc asyncpg",
    "PgBus": "BasePgBus PgBus PgBusMessage PgBusRegistration asyncpg logging uuid6",
    "PgBusHost": "Any NoRetryException PgBus PgBusHandlerContext PgBusHost PgBusHostSettings PgBusMessage "
                 "PgBusRegistration PgBusSubProcessFork asyncio asyncpg contextlib datetime gc import_module inspect "
                 "logging pgbus_listener psutil traceback uuid6",
    "PgBusHandlerContext": "Any BasePgBus PgBusHandlerContext PgBusHostSettings asyncpg",
    "PgBusSubProcessFork": "Any BasePgBus NoRetryException PgBusHandlerContext PgBusHostSettings PgBusMessage "
                           "PgBusSubProcessFork asyncio asyncpg load_dotenv locate logging multiprocessing platform "
                           "traceback",
    "bus_model": "Annotated BaseModel BaseSettings ConfigDict Field NoRetryException PgBusHostSettings PgBusMessage "
                 "PgBusRegistration SettingsConfigDict StringConstraints datetime",
    "pgbus_listener": "Any Callable ConnectFunc Coroutine Dict List ListenPolicy NO_TIMEOUT Notification "
                      "NotificationHandler NotificationListener NotificationOrTimeout Optional Set Timeout Union "
                      "asyncio asyncpg contextlib dataclasses enum logger logging random sys timeout",
}

REQUIRED = inspect.Parameter.empty
# Parameters after self/cls, in positional order, with their defaults.
SIGNATURES = [
    (PgBus.__init__, [("pg_pool", REQUIRED)]),
    (PgBus.from_connection_string, [("connection_string", REQUIRED), ("pool_name", "PgBus-Pool"),
                                    ("min_pool_size", 1), ("max_pool_size", 10)]),
    (PgBus.publish, [("topic_name", REQUIRED), ("payload", REQUIRED), ("priority", 0), ("correlation_key", None),
                     ("conn", None)]),
    (PgBus.send, [("queue_name", REQUIRED), ("message_type", REQUIRED), ("payload", REQUIRED), ("priority", 0),
                  ("correlation_key", None), ("conn", None)]),
    (PgBus.defer, [("message", REQUIRED), ("minutes_in_future", REQUIRED), ("conn", None)]),
    (PgBus.get_registration_map_key, [("queue_name", REQUIRED), ("message_type", REQUIRED)]),
    (PgBus.build_registration_map, []),
    (PgBusHost.__init__, [("bus", REQUIRED), ("connection_string_bypassed_pgbouncer", REQUIRED), ("setting", None),
                          ("context_object_in_proc", None), ("logger", None)]),
    (PgBusHost.import_from_string, [("path", REQUIRED)]),
    (PgBusHost.move_from_dead_letter, [("queue_name", REQUIRED), ("message_type", REQUIRED)]),
    (PgBusHost.register, [("registration", REQUIRED)]),
    (PgBusHost.connect_func, []),
    (PgBusHost.start, [("queue_list", REQUIRED)]),
    (PgBusHost.stop, []),
    (PgBusHandlerContext.__init__, [("bus", None), ("setting", None), ("shared_pg_connection", None),
                                    ("context_object_in_proc", None), ("container", None)]),
    (PgBusSubProcessFork.run, [("context", REQUIRED), ("message", REQUIRED), ("handler_function", REQUIRED)]),
]

MODEL_FIELDS = [
    (PgBusMessage, {"key": None, "queue_name": None, "message_type": None, "payload": REQUIRED, "priority": 0,
                    "correlation_key": None, "scheduled_at": None, "dequeued_at": None}),
    (PgBusRegistration, {"id": None, "queue_name": REQUIRED, "message_type": REQUIRED, "topic_name": None,
                         "description": None, "handler_function": REQUIRED, "run_as_subprocess": False,
                         "is_active": True, "prevent_duplication": True, "inserted_at": None, "updated_at": None,
                         "keep_log": False}),
    (PgBusHostSettings, {"retry_count": 3, "retry_wait_time": 2, "timeout_in_minutes": 1,
                         "handler_object_cached_duration": 0, "max_workers_per_queue": 1}),
]


@pytest.mark.parametrize("module", STAR_NAMES)
def test_star_import_still_gives_every_0_1_0_name(module):
    namespace = {}
    exec(f"from infsystems.pgbus.{module} import *", namespace)
    assert set(STAR_NAMES[module].split()) - set(namespace) == set()


@pytest.mark.parametrize("function, expected", SIGNATURES, ids=lambda v: getattr(v, "__qualname__", ""))
def test_signatures_keep_their_0_1_0_parameters(function, expected):
    parameters = [p for p in inspect.signature(function).parameters.values() if p.name != "self"]
    assert [(p.name, p.default) for p in parameters[:len(expected)]] == expected
    # Anything added since comes last and is optional.
    assert all(p.default is not REQUIRED for p in parameters[len(expected):])


@pytest.mark.parametrize("model, expected", MODEL_FIELDS, ids=lambda v: getattr(v, "__name__", ""))
def test_models_keep_their_0_1_0_fields(model, expected):
    fields = {name: REQUIRED if f.is_required() else f.default for name, f in model.model_fields.items()}
    assert {name: fields.get(name, "missing") for name in expected} == expected
    assert all(default is not REQUIRED for name, default in fields.items() if name not in expected)


def test_settings_read_unprefixed_environment_variables(monkeypatch):
    monkeypatch.setenv("RETRY_COUNT", "7")
    monkeypatch.setenv("PGBUS_RETRY_COUNT", "9")
    monkeypatch.setenv("handler_object_cached_duration", "5")
    settings = PgBusHostSettings()
    assert settings.retry_count == 7
    assert settings.handler_object_cached_duration == 5


async def test_subclass_with_the_0_1_0_constructor_still_works(monkeypatch):
    class OldStyleBus(PgBus):
        def __init__(self, pg_pool):
            self.pool = pg_pool

    async def create_pool(*args, **kwargs):
        return "pool"

    monkeypatch.setattr(importlib.import_module("infsystems.pgbus.PgBus").asyncpg, "create_pool", create_pool)
    bus = await OldStyleBus.from_connection_string("postgres://unused")
    assert (bus.pool, bus.acquire_timeout) == ("pool", None)
    assert OldStyleBus("pool").acquire_timeout is None


def test_sub_process_child_loads_dotenv_before_the_handler(monkeypatch):
    """The child entry point, run in this process: load_dotenv() comes first, as in 0.1.0."""
    queue = "compat_dotenv"
    monkeypatch.setattr(sub_process_module, "load_dotenv", lambda: handlers.CALLS[queue].append("load_dotenv"))
    root = logging.getLogger()
    root_handlers, level, policy = root.handlers[:], root.level, asyncio.get_event_loop_policy()
    results = queue_module.Queue()
    try:
        PgBusSubProcessFork._process_message(
            PgBusHandlerContext(), PgBusMessage(queue_name=queue, message_type="msg", payload="handler"),
            "tests.handlers.ok_handler", queue_module.Queue(), results)
        assert handlers.CALLS[queue] == ["load_dotenv", "handler"]
    finally:
        handlers.CALLS.pop(queue, None)
        root.handlers[:] = root_handlers
        root.setLevel(level)
        asyncio.set_event_loop_policy(policy)
    assert results.get_nowait().success


async def test_any_sub_process_exception_surfaces_with_the_child_traceback():
    """Even one that cannot be pickled reaches the caller as an Exception whose text is the child's traceback."""
    message = PgBusMessage(queue_name="compat", message_type="msg", payload="x", key="k")
    with pytest.raises(Exception) as caught:
        await PgBusSubProcessFork().run(context=PgBusHandlerContext(), message=message,
                                        handler_function="tests.handlers.sub_unpicklable_handler")
    text = str(caught.value)
    assert "Traceback (most recent call last)" in text
    assert "in sub_unpicklable_handler" in text
    assert "UnpicklableError: cannot cross the process boundary" in text


def test_consumer_import_paths():
    from infsystems.pgbus import PgBusHostSettings as FromPackage
    from infsystems.pgbus.PgBus import PgBus as Bus, PgBusRegistration as R1
    from infsystems.pgbus.PgBus import PgBusHostSettings as S1, PgBusMessage as M1
    from infsystems.pgbus.PgBusHost import PgBusHost as Host, PgBusHostSettings as S2, PgBusMessage as M2
    from infsystems.pgbus.PgBusSubProcessFork import PgBusHandlerContext as Context

    assert (Bus, Host, Context, R1) == (PgBus, PgBusHost, PgBusHandlerContext, PgBusRegistration)
    assert S1 is S2 is FromPackage is PgBusHostSettings
    assert M1 is M2 is PgBusMessage


def test_there_is_one_no_retry_exception():
    from infsystems.pgbus import NoRetryException as from_package
    from infsystems.pgbus.PgBusHost import NoRetryException as from_host
    from infsystems.pgbus.PgBusSubProcessFork import NoRetryException as from_sub_process
    from infsystems.pgbus.bus_exceptions import NoRetryException as from_bus_exceptions
    from infsystems.pgbus.bus_model import NoRetryException as from_bus_model

    assert from_package is from_host is from_sub_process is from_bus_exceptions is from_bus_model


@pytest.mark.parametrize("module", ["", ".bus_exceptions", *(f".{m}" for m in STAR_NAMES)])
def test_every_name_in_all_exists(module):
    imported = importlib.import_module("infsystems.pgbus" + module)
    assert [name for name in imported.__all__ if not hasattr(imported, name)] == []
    assert len(set(imported.__all__)) == len(imported.__all__)


def test_package_attributes_that_are_modules_stay_modules():
    """In 0.1.0 `from infsystems.pgbus import PgBus` gave the module; exporting the class would shadow it."""
    from infsystems.pgbus import PgBus as bus_module, PgBusHandlerContext as context_module
    from infsystems.pgbus import PgBusHost as host_module, PgBusSubProcessFork as fork_module

    assert bus_module.PgBus is PgBus
    assert host_module.PgBusHost is PgBusHost
    assert context_module.PgBusHandlerContext is PgBusHandlerContext
    assert fork_module.PgBusSubProcessFork is PgBusSubProcessFork


def test_version():
    import infsystems.pgbus
    assert infsystems.pgbus.__version__ == "0.1.1"


def test_none_means_the_default():
    """Configuration may hold explicit nulls. A null retry_count has always meant no retries."""
    settings = PgBusHostSettings(retry_count=None, retry_wait_time=None, timeout_in_minutes=None,
                                 handler_object_cached_duration=None, max_workers_per_queue=None)
    assert settings.model_dump() == PgBusHostSettings().model_dump() | {"retry_count": 0}

    reg = PgBusRegistration(queue_name="q", message_type="m", handler_function="h", run_as_subprocess=None,
                            is_active=None, prevent_duplication=None, keep_log=None)
    assert reg == PgBusRegistration(queue_name="q", message_type="m", handler_function="h")


def test_none_is_accepted_by_settings_subclasses():
    class ConsumerSettings(PgBusHostSettings):
        queue_names: list[str]

    settings = ConsumerSettings(queue_names=["q"], timeout_in_minutes=None)
    assert (settings.timeout_in_minutes, settings.queue_names) == (1, ["q"])
