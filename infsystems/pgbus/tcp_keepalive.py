"""TCP keepalive, so that a connection to a server that vanished without closing it fails instead of hanging."""
import logging
import socket

import asyncpg

__all__ = ["enable_tcp_keepalive"]

logger = logging.getLogger(__name__)

IDLE_SECONDS = 60
INTERVAL_SECONDS = 10
PROBE_COUNT = 3
# As long as keepalive needs to notice a dead peer, so a request in flight fails as fast as an idle connection.
USER_TIMEOUT_MILLISECONDS = (IDLE_SECONDS + PROBE_COUNT * INTERVAL_SECONDS) * 1000


async def enable_tcp_keepalive(connection: asyncpg.Connection) -> None:
    """An asyncpg pool `init` hook: a dead peer is noticed after about 90 seconds instead of possibly never.

    PgBus.from_connection_string() uses it; pass `init=enable_tcp_keepalive` to asyncpg.create_pool() for a pool
    of your own. Long queries are not affected, because the server's TCP stack answers the probes.
    """
    # asyncpg has no public option for this, nor access to the socket.
    transport = getattr(connection, "_transport", None)
    sock = transport.get_extra_info("socket") if transport is not None else None
    if sock is None:
        logger.warning("Could not enable TCP keepalive: this asyncpg version does not give access to the socket")
        return
    if sock.family not in (socket.AF_INET, socket.AF_INET6):
        return  # a Unix socket
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    # A platform without one of the options keeps its default for it; macOS has its own name for the idle time.
    idle_option = getattr(socket, "TCP_KEEPIDLE", getattr(socket, "TCP_KEEPALIVE", None))
    for option, value in ((idle_option, IDLE_SECONDS),
                          (getattr(socket, "TCP_KEEPINTVL", None), INTERVAL_SECONDS),
                          (getattr(socket, "TCP_KEEPCNT", None), PROBE_COUNT),
                          (getattr(socket, "TCP_USER_TIMEOUT", None), USER_TIMEOUT_MILLISECONDS)):
        if option is not None:
            sock.setsockopt(socket.IPPROTO_TCP, option, value)
