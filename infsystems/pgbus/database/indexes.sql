-- Optional indexes for PgBus. Nothing applies this file automatically, and PgBus works without it.
--
-- It only adds indexes and is safe to run on a live database, more than once: CREATE INDEX CONCURRENTLY does not
-- block reads or writes. It cannot run inside a transaction block, so use psql without --single-transaction:
--     psql "$POSTGRES_URL" -f indexes.sql
-- If a build is interrupted it leaves an INVALID index behind, which IF NOT EXISTS then skips. Drop that index
-- (DROP INDEX CONCURRENTLY pgbus.<name>) and run the file again.

-- Pulling the next message (ORDER BY priority DESC, key within one queue) without sorting the whole queue.
CREATE INDEX CONCURRENTLY IF NOT EXISTS message_queue_name_priority_key_idx
    ON pgbus.message(queue_name, priority DESC, key);

-- Inspecting and requeueing the dead letters of one queue.
CREATE INDEX CONCURRENTLY IF NOT EXISTS dead_letter_queue_name_captured_at_idx
    ON pgbus.dead_letter(queue_name, captured_at);
