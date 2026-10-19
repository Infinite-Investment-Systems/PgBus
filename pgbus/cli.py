"""The `pgbus` command: schema management, queue inspection and dead-letter administration from a shell.

    pgbus schema {ensure,migrate,version} [DSN]
    pgbus queues [DSN]
    pgbus dead-letters [DSN] [--queue Q] [--type T] [--limit N]
    pgbus requeue [DSN] (--key K [K ...] | --queue Q [--type T] | --all) [--limit N]
    pgbus registrations [DSN]
    pgbus pause [DSN] QUEUE TYPE
    pgbus resume [DSN] QUEUE TYPE
    pgbus purge-log [DSN] --older-than DAYS [--batch N]

DSN defaults to the POSTGRES_URL environment variable. `python -m pgbus` runs the same command.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime
import os
import sys
from collections.abc import Sequence
from typing import Any, TextIO

import asyncpg

from pgbus import schema
from pgbus.bus import Bus
from pgbus.exceptions import SchemaVersionMismatch
from pgbus.host import error_summary


class _UsageError(Exception):
    pass


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pgbus",
        description="Administer a PgBus database.",
        epilog="DSN defaults to the POSTGRES_URL environment variable.",
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    def command(name: str, help: str, dsn: bool = True) -> argparse.ArgumentParser:
        sub = commands.add_parser(name, help=help, description=help)
        if dsn:
            sub.add_argument("dsn", nargs="?", help="Postgres connection string (default: $POSTGRES_URL)")
        return sub

    sub = commands.add_parser(
        "schema",
        help="create, migrate or show the schema version",
        description="ensure: create the schema if missing; migrate: convert an older "
        "schema in place; version: print the schema version.",
    )
    sub.add_argument("action", choices=["ensure", "migrate", "version"])
    sub.add_argument("dsn", nargs="?", help="Postgres connection string (default: $POSTGRES_URL)")

    command("queues", "per queue: pending, scheduled, leased and retrying messages, oldest pending age, dead letters")

    sub = command("dead-letters", "list dead letters, newest first")
    sub.add_argument("--queue", help="only this queue")
    sub.add_argument("--type", help="only this message type")
    sub.add_argument("--limit", type=int, default=50, help="at most this many rows (default 50)")

    sub = command("requeue", "move dead letters back into their queues (oldest first) and notify the hosts")
    which = sub.add_mutually_exclusive_group(required=True)
    which.add_argument("--key", nargs="+", action="extend", metavar="KEY", help="these dead letters")
    which.add_argument("--queue", help="the dead letters of this queue")
    which.add_argument("--all", action="store_true", help="every dead letter")
    sub.add_argument("--type", help="with --queue: only this message type")
    sub.add_argument("--limit", type=int, help="at most this many")

    command("registrations", "show the routing table")

    for name, help in (
        ("pause", "pause a registration: messages are accepted but not handled"),
        ("resume", "resume a paused registration"),
    ):
        sub = command(name, help, dsn=False)
        sub.add_argument("args", nargs="+", metavar="[DSN] QUEUE TYPE")

    sub = command("purge-log", "delete pgbus.message_log rows older than DAYS, in batches")
    sub.add_argument("--older-than", type=float, required=True, metavar="DAYS")
    sub.add_argument("--batch", type=int, default=10000, help="rows per DELETE (default 10000)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point of the `pgbus` console script; returns the exit code."""
    return asyncio.run(run(argv))


async def run(argv: Sequence[str] | None = None, out: TextIO | None = None) -> int:
    """Run one command (argv without the program name); output goes to `out` (default: stdout)."""
    out = out or sys.stdout
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        if args.command in ("pause", "resume"):
            if len(args.args) not in (2, 3):
                raise _UsageError(f"{args.command} takes [DSN] QUEUE TYPE")
            args.dsn = args.args[0] if len(args.args) == 3 else None
            args.queue, args.type = args.args[-2:]
        if args.command == "requeue" and args.type and not args.queue:
            raise _UsageError("--type needs --queue")
        dsn = args.dsn or os.environ.get("POSTGRES_URL")
        if not dsn:
            raise _UsageError("no DSN given and POSTGRES_URL is not set")
        return await _COMMANDS[args.command](dsn, args, out)
    except _UsageError as ex:
        parser.print_usage(sys.stderr)
        print(f"pgbus: error: {ex}", file=sys.stderr)
        return 2
    except SchemaVersionMismatch as ex:
        print(f"pgbus: {ex}", file=sys.stderr)
        return 1


async def _connect(dsn: str, check: bool = True) -> asyncpg.Connection:
    conn = await asyncpg.connect(dsn, statement_cache_size=0, server_settings={"application_name": "pgbus-cli"})
    if check:
        try:
            await schema.check(conn)
        except BaseException:
            await conn.close()
            raise
    return conn


async def _bus(dsn: str) -> Bus:
    return await Bus.from_connection_string(
        dsn, pool_name="pgbus-cli", min_pool_size=1, max_pool_size=1, watch_registrations=False
    )


# --------------------------------------------------------------------------------------------------------------
# Commands


async def _schema(dsn: str, args: argparse.Namespace, out: TextIO) -> int:
    conn = await _connect(dsn, check=False)
    try:
        if args.action == "version":
            version = await schema.current_version(conn)
            print("no pgbus schema" if version is None else f"pgbus schema version {version}", file=out)
        elif args.action == "ensure":
            await schema.ensure(conn)
            print(f"pgbus schema version {schema.SCHEMA_VERSION} is in place", file=out)
        else:
            before = await schema.migrate(conn)
            print(
                f"pgbus schema migrated from version {before} to {schema.SCHEMA_VERSION}"
                if before not in (None, schema.SCHEMA_VERSION)
                else f"pgbus schema version {schema.SCHEMA_VERSION} is in place",
                file=out,
            )
    finally:
        await conn.close()
    return 0


async def _queues(dsn: str, args: argparse.Namespace, out: TextIO) -> int:
    conn = await _connect(dsn)
    try:
        rows = await conn.fetch(
            """WITH queues AS (SELECT queue_name FROM pgbus.registration
                               UNION SELECT queue_name FROM pgbus.message
                               UNION SELECT queue_name FROM pgbus.dead_letter),
                    pending AS (SELECT * FROM pgbus.message
                                WHERE scheduled_at <= now() AND (locked_until IS NULL OR locked_until <= now()))
               SELECT q.queue_name,
                      (SELECT count(*) FROM pending p WHERE p.queue_name = q.queue_name) AS pending,
                      (SELECT EXTRACT(EPOCH FROM now() - min(p.scheduled_at))::float8
                       FROM pending p WHERE p.queue_name = q.queue_name) AS oldest_pending,
                      count(m.key) FILTER (WHERE m.scheduled_at > now()) AS scheduled,
                      count(m.key) FILTER (WHERE m.locked_until > now()) AS leased,
                      count(m.key) FILTER (WHERE m.attempts > 0) AS retrying,
                      (SELECT count(*) FROM pgbus.dead_letter d WHERE d.queue_name = q.queue_name) AS dead
               FROM queues q
               LEFT JOIN pgbus.message m ON m.queue_name = q.queue_name
               GROUP BY q.queue_name
               ORDER BY q.queue_name"""
        )
    finally:
        await conn.close()
    _table(
        out,
        ["QUEUE", "PENDING", "SCHEDULED", "LEASED", "OLDEST PENDING", "ATTEMPTS>0", "DEAD"],
        [
            [
                r["queue_name"],
                r["pending"],
                r["scheduled"],
                r["leased"],
                _age(r["oldest_pending"]),
                r["retrying"],
                r["dead"],
            ]
            for r in rows
        ],
        empty="no queues",
    )
    return 0


async def _dead_letters(dsn: str, args: argparse.Namespace, out: TextIO) -> int:
    conn = await _connect(dsn)
    try:
        rows = await conn.fetch(
            """SELECT key, queue_name, message_type, attempts, captured_at, last_error
               FROM pgbus.dead_letter
               WHERE ($1::text IS NULL OR queue_name = $1) AND ($2::text IS NULL OR message_type = $2)
               ORDER BY captured_at DESC, key
               LIMIT $3""",
            args.queue,
            args.type,
            args.limit,
        )
    finally:
        await conn.close()
    _table(
        out,
        ["KEY", "QUEUE", "TYPE", "ATTEMPTS", "CAPTURED AT", "LAST ERROR"],
        [
            [
                str(r["key"]),
                r["queue_name"],
                r["message_type"],
                r["attempts"],
                _time(r["captured_at"]),
                _truncate(error_summary(r["last_error"]), 100),
            ]
            for r in rows
        ],
        empty="no dead letters",
    )
    return 0


async def _requeue(dsn: str, args: argparse.Namespace, out: TextIO) -> int:
    bus = await _bus(dsn)
    try:
        moved = await bus.requeue_dead_letters(
            keys=args.key, queue_name=args.queue, message_type=args.type, limit=args.limit, all=args.all
        )
    finally:
        await bus.close()
    print(f"requeued {moved} dead letter(s)", file=out)
    return 0


async def _registrations(dsn: str, args: argparse.Namespace, out: TextIO) -> int:
    conn = await _connect(dsn)
    try:
        rows = await conn.fetch("SELECT * FROM pgbus.registration ORDER BY queue_name, message_type")
    finally:
        await conn.close()
    _table(
        out,
        ["QUEUE", "TYPE", "TOPIC", "ACTIVE", "SUBPROCESS", "DEDUP", "LOG", "MAX ATTEMPTS", "HANDLER"],
        [
            [
                r["queue_name"],
                r["message_type"],
                r["topic_name"] or "-",
                _yes(r["is_active"]),
                _yes(r["run_as_subprocess"]),
                _yes(r["prevent_duplication"]),
                _yes(r["keep_log"]),
                r["max_attempts"] if r["max_attempts"] is not None else "default",
                r["handler_name"] or "-",
            ]
            for r in rows
        ],
        empty="no registrations",
    )
    return 0


async def _set_active(dsn: str, args: argparse.Namespace, out: TextIO) -> int:
    active = args.command == "resume"
    bus = await _bus(dsn)
    try:
        found = await bus.set_registration_active(args.queue, args.type, active)
    finally:
        await bus.close()
    if not found:
        print(f"pgbus: no registration {args.type}@{args.queue}", file=sys.stderr)
        return 1
    print(f"{args.type}@{args.queue} {'resumed' if active else 'paused'}", file=out)
    return 0


async def _purge_log(dsn: str, args: argparse.Namespace, out: TextIO) -> int:
    if args.older_than < 0 or args.batch < 1:
        raise _UsageError("--older-than must not be negative and --batch must be positive")
    conn = await _connect(dsn)
    total = 0
    try:
        cutoff = await conn.fetchval("SELECT now() - $1 * interval '1 day'", args.older_than)
        while True:
            # One short transaction per batch (the statement's own), so vacuum and other sessions keep up.
            status = await conn.execute(
                """DELETE FROM pgbus.message_log
                   WHERE id IN (SELECT id FROM pgbus.message_log WHERE processed_at < $1 ORDER BY id LIMIT $2)""",
                cutoff,
                args.batch,
            )
            deleted = int(status.split()[-1])
            total += deleted
            if deleted < args.batch:
                break
    finally:
        await conn.close()
    print(f"deleted {total} message_log row(s) processed before {_time(cutoff)}", file=out)
    return 0


_COMMANDS = {
    "schema": _schema,
    "queues": _queues,
    "dead-letters": _dead_letters,
    "requeue": _requeue,
    "registrations": _registrations,
    "pause": _set_active,
    "resume": _set_active,
    "purge-log": _purge_log,
}


# --------------------------------------------------------------------------------------------------------------
# Formatting


def _table(out: TextIO, header: list[str], rows: list[list[Any]], empty: str) -> None:
    if not rows:
        print(empty, file=out)
        return
    cells = [header] + [[str(c) for c in row] for row in rows]
    numeric = [all(isinstance(row[i], int) for row in rows) for i in range(len(header))]
    widths = [max(len(row[i]) for row in cells) for i in range(len(header))]
    for row in cells:
        line = "  ".join(c.rjust(w) if n else c.ljust(w) for c, w, n in zip(row, widths, numeric, strict=True))
        print(line.rstrip(), file=out)


def _age(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    seconds = int(max(seconds, 0))
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    if seconds < 86400:
        return f"{seconds // 3600}h{seconds % 3600 // 60:02d}m"
    return f"{seconds // 86400}d{seconds % 86400 // 3600:02d}h"


def _time(value: datetime.datetime | None) -> str:
    return value.astimezone(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%SZ") if value else "-"


def _truncate(text: str, width: int) -> str:
    return text if len(text) <= width else text[: width - 3] + "..."


def _yes(value: bool) -> str:
    return "yes" if value else "no"


if __name__ == "__main__":
    sys.exit(main())
