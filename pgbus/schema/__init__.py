"""The PgBus database schema."""
from __future__ import annotations

import importlib.resources

import asyncpg


def sql(name: str = "setup.sql") -> str:
    """The text of one of the SQL files shipped in this package."""
    return importlib.resources.files(__name__).joinpath(name).read_text(encoding="utf-8")


async def ensure(conn: asyncpg.Connection) -> None:
    """Create the pgbus schema and its tables where they do not exist yet."""
    await conn.execute(sql())
