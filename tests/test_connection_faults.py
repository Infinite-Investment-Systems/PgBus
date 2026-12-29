"""Connections that die: TCP keepalive, failing releases and the listener's back-off."""
import asyncio
import socket

import asyncpg
import pytest

from infsystems.pgbus import pgbus_listener
from infsystems.pgbus.PgBus import PgBus
from infsystems.pgbus.bus_model import PgBusMessage
from tests.conftest import POSTGRES_URL, register, registration


async def test_pooled_connections_use_tcp_keepalive(bus):
    async with bus.pool.acquire() as conn:
        sock = conn._transport.get_extra_info("socket")
        if sock.family not in (socket.AF_INET, socket.AF_INET6):
            pytest.skip("not connected over TCP")
        assert sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE)
        assert sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE) == 60


@pytest.mark.parametrize("operation", ["send", "publish", "defer", "connection"])
async def test_a_failed_release_does_not_hide_the_original_error(db, prefix, monkeypatch, caplog, operation):
    queue, topic = prefix + "release", prefix + "releasetopic"
    bus = await PgBus.from_connection_string(POSTGRES_URL, max_pool_size=2)
    release = asyncpg.pool.Pool.release

    async def failing_release(pool, conn, **kwargs):
        await release(pool, conn, **kwargs)
        raise asyncpg.InterfaceError("release failed")

    async def failing_insert(*args, **kwargs):
        raise ValueError("the original error")

    try:
        await register(bus, registration(queue, "ok_handler", topic_name=topic))
        await bus.build_registration_map()
        monkeypatch.setattr(asyncpg.pool.Pool, "release", failing_release)
        monkeypatch.setattr(bus, "_insert_message", failing_insert)

        with pytest.raises((RuntimeError, ValueError)) as caught:
            if operation == "send":
                await bus.send(queue, "msg", payload="x")
            elif operation == "publish":
                await bus.publish(topic, payload="x")
            elif operation == "defer":
                await bus.defer(PgBusMessage(queue_name=queue, message_type="msg", payload="x"), minutes_in_future=1)
            else:
                async with bus.connection():
                    raise ValueError("the original error")
        error = caught.value
        while error.__cause__ is not None:
            error = error.__cause__
        assert str(error) == "the original error"
        assert "Could not return a connection to the pool" in caplog.text
    finally:
        monkeypatch.undo()
        await bus.pool.close()


async def test_a_failed_release_after_success_is_raised(bus, monkeypatch):
    release = asyncpg.pool.Pool.release

    async def failing_release(pool, conn, **kwargs):
        await release(pool, conn, **kwargs)
        raise asyncpg.InterfaceError("release failed")

    monkeypatch.setattr(asyncpg.pool.Pool, "release", failing_release)
    with pytest.raises(asyncpg.InterfaceError, match="release failed"):
        async with bus.connection():
            pass


@pytest.mark.no_database
async def test_listener_backs_off_while_it_connects_but_cannot_listen(monkeypatch):
    """Only a connection that listens on every channel ends a failure streak."""
    delays = []
    real_sleep = asyncio.sleep

    class CannotListen:
        async def execute(self, *args):
            pass

        async def add_listener(self, channel, callback):
            raise asyncpg.InterfaceError("cannot listen")

        async def close(self):
            pass

    async def connect():
        return CannotListen()

    async def sleep(delay):
        delays.append(delay)
        if len(delays) == 4:
            raise asyncio.CancelledError
        await real_sleep(0)

    monkeypatch.setattr(pgbus_listener.random, "uniform", lambda a, b: 1)
    monkeypatch.setattr(pgbus_listener.asyncio, "sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await pgbus_listener.NotificationListener(connect)._read_notifications({"q": asyncio.Queue()}, 1)
    assert delays == [5, 10, 20, 40]
