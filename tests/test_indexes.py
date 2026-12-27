"""The optional database/indexes.sql. setup.sql must not depend on it."""
import importlib.resources
import re

import pytest


def statements():
    sql = (importlib.resources.files("infsystems.pgbus") / "database" / "indexes.sql").read_text(encoding="utf-8")
    return [s.strip() for s in re.sub(r"--.*", "", sql).split(";") if s.strip()]


async def test_optional_indexes_apply_twice_and_are_valid(db):
    names = ["message_queue_name_priority_key_idx", "dead_letter_queue_name_captured_at_idx"]
    try:
        for _ in range(2):
            for statement in statements():  # one by one: CONCURRENTLY refuses a multi-statement transaction
                await db.execute(statement)
        rows = await db.fetch(
            """SELECT c.relname, i.indisvalid, pg_get_indexdef(i.indexrelid) AS definition
                FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
                WHERE c.relnamespace = 'pgbus'::regnamespace AND c.relname = ANY($1::TEXT[])""", names)
        assert {r["relname"] for r in rows} == set(names)
        assert all(r["indisvalid"] for r in rows)
        definitions = " ".join(r["definition"] for r in rows)
        assert "pgbus.message USING btree (queue_name, priority DESC, key)" in definitions
        assert "pgbus.dead_letter USING btree (queue_name, captured_at)" in definitions
    finally:
        for name in names:
            await db.execute(f"DROP INDEX CONCURRENTLY IF EXISTS pgbus.{name}")


@pytest.mark.no_database
def test_setup_sql_does_not_create_the_optional_indexes():
    setup = (importlib.resources.files("infsystems.pgbus") / "database" / "setup.sql").read_text(encoding="utf-8")
    assert "priority_key_idx" not in setup and "captured_at_idx" not in setup
