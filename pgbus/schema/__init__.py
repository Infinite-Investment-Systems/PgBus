"""The PgBus database schema: creation, version check and the v1-to-v2 migration.

    await pgbus.schema.ensure(conn)    # create the schema on a database without it; no-op when current
    await pgbus.schema.migrate(conn)   # convert a version 1 schema in place (also creates a missing one)

or from a shell: `python -m pgbus.schema {ensure,migrate,version} DSN`.
"""

from __future__ import annotations

import importlib.resources
import logging

import asyncpg

from pgbus.exceptions import SchemaVersionMismatch

SCHEMA_VERSION = 2

logger = logging.getLogger(__name__)

# Serialises ensure() and migrate() across processes (an arbitrary constant: "pgbus" in ASCII).
_ADVISORY_LOCK_KEY = 0x7067627573


def sql(name: str) -> str:
    """The text of one of the SQL files shipped in this package (v2.sql, migrate_v1_to_v2.sql)."""
    return importlib.resources.files(__name__).joinpath(name).read_text(encoding="utf-8")


async def current_version(conn: asyncpg.Connection) -> int | None:
    """The schema version of the database: None when there is no pgbus schema, 1 for the old setup.sql."""
    if await conn.fetchval("SELECT to_regclass('pgbus.schema_version')") is not None:
        version: int | None = await conn.fetchval("SELECT max(version) FROM pgbus.schema_version")
        return version
    if await conn.fetchval("SELECT to_regclass('pgbus.message')") is not None:
        return 1
    return None


async def check(conn: asyncpg.Connection) -> None:
    """Raise SchemaVersionMismatch unless the database has the schema version this release uses."""
    version = await current_version(conn)
    if version == SCHEMA_VERSION:
        return
    raise SchemaVersionMismatch(_mismatch_message(version))


def _mismatch_message(version: int | None) -> str:
    if version is None:
        return (
            "The database has no pgbus schema. Create it with `await pgbus.schema.ensure(conn)` or "
            "`python -m pgbus.schema ensure DSN`."
        )
    if version < SCHEMA_VERSION:
        return (
            f"The pgbus schema is at version {version}, this release of PgBus needs version {SCHEMA_VERSION}. "
            f"Stop every host and producer, then run `python -m pgbus.schema migrate DSN` "
            f"(or `await pgbus.schema.migrate(conn)`); see docs/MIGRATION.md."
        )
    return (
        f"The pgbus schema is at version {version}, newer than version {SCHEMA_VERSION} that this release "
        f"of PgBus supports. Upgrade the pgbus package."
    )


async def ensure(conn: asyncpg.Connection) -> None:
    """Create the version 2 schema on a database without one; do nothing when it is already current.

    Raises SchemaVersionMismatch for an older schema (run migrate()) or a newer one.
    """
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1)", _ADVISORY_LOCK_KEY)
        version = await current_version(conn)
        if version is None:
            await conn.execute(sql("v2.sql"))
            logger.info("Created the pgbus schema, version %d", SCHEMA_VERSION)
        elif version != SCHEMA_VERSION:
            raise SchemaVersionMismatch(_mismatch_message(version))


async def migrate(conn: asyncpg.Connection) -> int | None:
    """Bring the database to the current schema version, converting existing rows in place.

    A version 1 schema is migrated in one transaction (all or nothing); a missing schema is created; a
    current one is left alone. Returns the version found before migrating. Stop every host and producer first.
    """
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1)", _ADVISORY_LOCK_KEY)
        version = await current_version(conn)
        if version is None:
            await conn.execute(sql("v2.sql"))
            logger.info("Created the pgbus schema, version %d", SCHEMA_VERSION)
        elif version == 1:
            await conn.execute(sql("migrate_v1_to_v2.sql"))
            logger.info("Migrated the pgbus schema from version 1 to version %d", SCHEMA_VERSION)
        elif version != SCHEMA_VERSION:
            raise SchemaVersionMismatch(_mismatch_message(version))
    return version
