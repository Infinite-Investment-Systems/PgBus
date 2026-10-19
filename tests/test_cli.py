"""Phase 3: the `pgbus` command line."""

import io
import subprocess
import sys
import uuid

import pytest

from pgbus import Message, cli
from tests.conftest import POSTGRES_URL, register, registration, wait_until
from tests.test_notify import listening


async def run(*argv: str) -> tuple[int, str]:
    out = io.StringIO()
    code = await cli.run(list(argv), out=out)
    return code, out.getvalue()


def row_for(output: str, first: str) -> list[str]:
    (line,) = [line for line in output.splitlines() if line.split()[:1] == [first]]
    return line.split()


async def insert_dead_letter(db, queue: str, error: str, message_type: str = "msg", attempts: int = 3) -> uuid.UUID:
    key = uuid.uuid4()
    await db.execute(
        """INSERT INTO pgbus.dead_letter(key, queue_name, message_type, payload, attempts, last_error)
           VALUES($1, $2, $3, 'p', $4, $5)""",
        key,
        queue,
        message_type,
        attempts,
        error,
    )
    return key


async def test_schema_version_and_ensure(db):
    assert await run("schema", "version", POSTGRES_URL) == (0, "pgbus schema version 3\n")
    assert await run("schema", "ensure", POSTGRES_URL) == (0, "pgbus schema version 3 is in place\n")
    assert await run("schema", "migrate", POSTGRES_URL) == (0, "pgbus schema version 3 is in place\n")


async def test_queues_shows_counts_per_queue(bus, db, prefix):
    queue = prefix + "cliq"
    await register(bus, registration(queue, "ok_handler"))
    for payload in ("a", "b", "c", "d"):
        await bus.send(queue, "msg", payload=payload)
    await bus.defer(Message(queue_name=queue, message_type="msg", payload="later"), 600)
    await db.execute(
        "UPDATE pgbus.message SET attempts = 1, locked_until = now() + interval '1 minute', "
        "enqueued_at = now() - interval '2 minutes' WHERE queue_name = $1 AND payload = 'a'",
        queue,
    )
    await db.execute(
        "UPDATE pgbus.message SET attempts = 2, scheduled_at = now() - interval '90 seconds' "
        "WHERE queue_name = $1 AND payload = 'b'",
        queue,
    )
    await insert_dead_letter(db, queue, "boom")

    code, output = await run("queues", POSTGRES_URL)

    assert code == 0
    assert output.splitlines()[0].split() == [
        "QUEUE",
        "PENDING",
        "SCHEDULED",
        "LEASED",
        "OLDEST",
        "PENDING",
        "ATTEMPTS>0",
        "DEAD",
    ]
    # pending b, c, d (a is leased); one deferred; oldest pending is b, due 90 s ago; a and b have attempts.
    name, pending, scheduled, leased, oldest, retrying, dead = row_for(output, queue)
    assert (pending, scheduled, leased, retrying, dead) == ("3", "1", "1", "2", "1")
    assert oldest.startswith("1m3")


async def test_dead_letters_lists_newest_first_with_the_error_line(db, prefix):
    queue = prefix + "clidl"
    old = await insert_dead_letter(
        db, queue, 'Traceback (most recent call last):\n  File "h.py", line 1\nValueError: first failure\n'
    )
    await db.execute("UPDATE pgbus.dead_letter SET captured_at = now() - interval '1 hour' WHERE key = $1", old)
    new = await insert_dead_letter(db, queue, "The lease expired 3 time(s)\nsecond line", message_type="other")

    code, output = await run("dead-letters", POSTGRES_URL, "--queue", queue)
    assert code == 0
    lines = output.splitlines()
    assert lines[0].split()[:4] == ["KEY", "QUEUE", "TYPE", "ATTEMPTS"]
    assert [line.split()[0] for line in lines[1:]] == [str(new), str(old)]
    assert lines[1].endswith("The lease expired 3 time(s)")
    assert lines[2].endswith("ValueError: first failure")

    code, output = await run("dead-letters", POSTGRES_URL, "--queue", queue, "--type", "msg", "--limit", "5")
    assert [line.split()[0] for line in output.splitlines()[1:]] == [str(old)]
    assert await run("dead-letters", POSTGRES_URL, "--queue", prefix + "none") == (0, "no dead letters\n")


async def test_requeue_by_key_and_by_queue_notifies(bus, db, prefix):
    queue = prefix + "clirq"
    await register(bus, registration(queue, "ok_handler"))
    keys = [await insert_dead_letter(db, queue, "boom") for _ in range(3)]

    async with listening(queue) as received:
        assert await run("requeue", POSTGRES_URL, "--key", str(keys[0])) == (0, "requeued 1 dead letter(s)\n")
        assert await wait_until(lambda: _received(received, 1), timeout=5, interval=0.05)
    assert await db.fetchval("SELECT count(*) FROM pgbus.message WHERE key = $1", keys[0]) == 1

    assert await run("requeue", POSTGRES_URL, "--queue", queue, "--limit", "1") == (0, "requeued 1 dead letter(s)\n")
    assert await run("requeue", POSTGRES_URL, "--queue", queue, "--type", "msg") == (0, "requeued 1 dead letter(s)\n")
    assert await db.fetchval("SELECT count(*) FROM pgbus.dead_letter WHERE queue_name = $1", queue) == 0


async def _received(received, n) -> bool:
    return len(received) >= n


async def test_requeue_arguments_are_validated():
    assert (await run("requeue", POSTGRES_URL, "--type", "t", "--all"))[0] == 2
    with pytest.raises(SystemExit):
        await run("requeue", POSTGRES_URL)  # one of --key, --queue, --all is required
    with pytest.raises(SystemExit):
        await run("requeue", POSTGRES_URL, "--queue", "q", "--all")


async def test_registrations_pause_and_resume(bus, db, prefix, monkeypatch):
    queue = prefix + "clireg"
    await register(bus, registration(queue, "ok_handler", topic_name=prefix + "topic"))

    code, output = await run("registrations", POSTGRES_URL)
    assert code == 0 and output.splitlines()[0].split()[:4] == ["QUEUE", "TYPE", "TOPIC", "ACTIVE"]
    assert row_for(output, queue)[:4] == [queue, "msg", prefix + "topic", "yes"]
    assert output.splitlines()[0].split()[-1] == "HANDLER"
    assert row_for(output, queue)[-1] == "tests.handlers.ok_handler"

    assert await run("pause", POSTGRES_URL, queue, "msg") == (0, f"msg@{queue} paused\n")
    assert await db.fetchval("SELECT is_active FROM pgbus.registration WHERE queue_name = $1", queue) is False
    assert row_for((await run("registrations", POSTGRES_URL))[1], queue)[3] == "no"

    monkeypatch.setenv("POSTGRES_URL", POSTGRES_URL)  # the DSN may be left out
    assert await run("resume", queue, "msg") == (0, f"msg@{queue} resumed\n")
    assert await db.fetchval("SELECT is_active FROM pgbus.registration WHERE queue_name = $1", queue) is True

    assert await run("pause", queue, "nothing") == (1, "")
    assert (await run("pause", queue))[0] == 2


async def test_purge_log_deletes_old_rows_in_batches(db, prefix):
    queue = prefix + "clipurge"
    for age in ("201 years", "202 years", "203 years", "204 years", "205 years", "1 day"):
        await db.execute(
            """INSERT INTO pgbus.message_log(key, queue_name, message_type, payload, processed_at)
               VALUES(gen_random_uuid(), $1, 'msg', 'p', now() - $2::text::interval)""",
            queue,
            age,
        )

    code, output = await run("purge-log", POSTGRES_URL, "--older-than", "73000", "--batch", "2")

    assert code == 0 and output.startswith("deleted 5 message_log row(s) processed before ")
    assert await db.fetchval("SELECT count(*) FROM pgbus.message_log WHERE queue_name = $1", queue) == 1
    assert (await run("purge-log", POSTGRES_URL, "--older-than", "1", "--batch", "0"))[0] == 2


@pytest.mark.no_database
async def test_missing_dsn_is_a_usage_error(monkeypatch):
    monkeypatch.delenv("POSTGRES_URL", raising=False)
    assert (await run("queues"))[0] == 2


@pytest.mark.no_database
def test_python_dash_m_pgbus_runs_the_cli():
    result = subprocess.run([sys.executable, "-m", "pgbus", "--help"], capture_output=True, text=True, timeout=60)
    assert result.returncode == 0 and "dead-letters" in result.stdout and "purge-log" in result.stdout
