"""`python -m pgbus.schema {ensure,migrate,version} DSN`: manage the PgBus schema from a shell."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

import asyncpg

from pgbus.exceptions import SchemaVersionMismatch
from pgbus.schema import SCHEMA_VERSION, current_version, ensure, migrate


async def _run(command: str, dsn: str) -> int:
    conn = await asyncpg.connect(dsn)
    try:
        if command == "version":
            version = await current_version(conn)
            print("no pgbus schema" if version is None else f"pgbus schema version {version}")
        elif command == "ensure":
            await ensure(conn)
            print(f"pgbus schema version {SCHEMA_VERSION} is in place")
        else:
            before = await migrate(conn)
            print(
                f"pgbus schema migrated from version {before} to {SCHEMA_VERSION}"
                if before not in (None, SCHEMA_VERSION)
                else f"pgbus schema version {SCHEMA_VERSION} is in place"
            )
    finally:
        await conn.close()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m pgbus.schema", description="Manage the PgBus database schema.")
    parser.add_argument(
        "command",
        choices=["ensure", "migrate", "version"],
        help="ensure: create the schema if missing; migrate: convert an older schema in place; "
        "version: print the schema version",
    )
    parser.add_argument("dsn", help="Postgres connection string")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        return asyncio.run(_run(args.command, args.dsn))
    except SchemaVersionMismatch as ex:
        print(ex, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
