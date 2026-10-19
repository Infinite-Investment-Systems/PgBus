# PgBus Design Review and Improvement Plan

Date: 2026-10-16
Scope: everything under `infsystems/pgbus/`, `database/setup.sql`, packaging files, README, and the root test scripts, as of commit `adba3ab`.

## 1. Context

PgBus is a PostgreSQL-backed message bus (commands via `send`, events via `publish`, scheduled work via `defer`) that uses `LISTEN/NOTIFY` for wake-ups and `SELECT ... FOR UPDATE SKIP LOCKED` for exclusive dequeue. It was extracted from a private repo and is about to be open-sourced.

This review was done to find correctness bugs, design flaws, and open-source readiness gaps before the first public release, and to turn them into a phased plan.

Decisions already taken for the public release:

- A breaking 1.0 is acceptable (package rename, module renames, exception hierarchy, schema changes with a one-time migration).
- Handlers move to a code-side registry; the database keeps routing metadata only.
- Minimum Python is 3.10.
- This document lives in the repo and drives the roadmap.

## 2. How it works today (for orientation)

- `PgBus` (producer): looks up `(queue_name, message_type)` in `pgbus.registration` (cached in `registration_map`), optionally checks for duplicates, inserts into `pgbus.message` and calls `pg_notify(queue_name, key)` in the same transaction.
- `PgBusHost` (consumer): for each queue, a `NotificationListener` (a modified copy of `asyncpg-listen`) receives notifications or timeouts and launches up to `max_workers_per_queue` worker tasks. Each worker opens a transaction, locks one message with `FOR UPDATE SKIP LOCKED`, runs the handler inside that transaction, writes `message_log`, deletes the message, commits, and loops until the queue is empty.
- Failures are retried `retry_count` times with `retry_wait_time ** attempt` sleeps; the last failure moves the row to `pgbus.dead_letter`.
- `run_as_subprocess=True` handlers run in a fresh `multiprocessing.Process` with a `Manager` per message.

The strong property of this design, and the thing worth building the public story around, is that an in-process handler runs inside the same transaction as the dequeue. If the handler writes through `context.shared_pg_connection`, its writes, the message deletion, and the log entry commit atomically. That gives effectively-once processing with respect to database state, which most queue libraries cannot offer.

## 3. Findings

Severity: P0 = data loss, stuck processing, security, or broken install. P1 = design flaw that will bite real users. P2 = hygiene and polish.

### P0: correctness, security, and install blockers

**P0-1. A handler that fails on the shared connection poisons the transaction, and dead-lettering then fails too.**
`PgBusHost.py:350-394`. The dequeue, every retry attempt, the log insert, and the dead-letter insert all run in one `conn.transaction()`. If the handler raises because of a database error on `conn` (constraint violation, bad SQL, serialization failure), Postgres marks the transaction aborted. The next retry fails immediately with `InFailedSQLTransactionError`, and the final `_move_to_dead_letter` fails for the same reason. The exception escapes `_process_messages`, the transaction rolls back, and the message returns to the queue with no record of the attempts. On the next notification or timeout it is pulled again and the cycle repeats forever. A single poison message with a DB error blocks the queue head indefinitely (priority ordering keeps pulling it first).
A related consequence: a handler that writes rows through the shared connection and then raises a non-database exception keeps those writes in the open transaction. The retry re-runs the handler on top of them, and when an attempt finally succeeds every earlier attempt's partial writes commit too.
Fix: run each handler attempt inside a savepoint (`async with conn.transaction():` nested), so a failed attempt rolls back only the handler's work and the outer transaction stays usable for logging and dead-lettering. Keep the retry/dead-letter bookkeeping on a known-good connection.

**P0-2. `NoRetryException` is defined twice, so no-retry does not work for subprocess handlers.**
`bus_model.py:53` and `PgBusSubProcessFork.py:13` define two unrelated classes with the same name. The child process checks `isinstance(ex, NoRetryException)` against its local class and re-raises the parent-side one as its own local class; the parent catches `bus_model.NoRetryException` at `PgBusHost.py:374`. Neither direction matches, so a subprocess handler that signals "do not retry" is retried `retry_count` times anyway.
Fix: single definition in one exceptions module; subprocess marshals a serialisable marker (e.g. a dataclass with `no_retry: bool` and the traceback) rather than exception instances.

**P0-3. Arbitrary code execution from the registration table.**
`PgBusHost.py:98,223` import and call whatever dotted path is stored in `pgbus.registration.handler_function`. Anyone with `INSERT/UPDATE` on that table can run code inside every host process. For a public library this is a security boundary that must not exist by default.
Fix: code-side registry (decided). `host.register_handler(queue, message_type, fn)` or a `@bus.handler(...)` decorator; the DB row stores queue, type, topic, and flags only. This also removes the string-based signature check in `register()` (see P0-7).

**P0-4. The published package cannot be installed and run.**
`setup.cfg:28-32` declares `asyncpg`, `pydantic`, `pydantic-settings`, `python-dotenv`, but the code imports `uuid6` (`PgBus.py:1`, `PgBusHost.py:15`), `psutil` (`PgBusHost.py:14`), and `async_timeout` on Python < 3.11 (`pgbus_listener.py:12`). `requirements.txt` pins `asyncio==3.4.3`, which is an obsolete PyPI backport that can shadow the standard library. `python_requires = >=3.9` is wrong: `str | None` annotations are evaluated at import time and raise `TypeError` on 3.9. `setup.cfg` itself is untracked in git, so a fresh clone builds `UNKNOWN-0.0.0` with no dependencies; the wheel already in `dist/` was built from this metadata.
Fix: PEP 621 metadata in `pyproject.toml`, `requires-python = ">=3.10"`, correct dependency list, delete `setup.py`/`setup.cfg`/`requirements.txt` in favour of optional extras (`[dev]`, `[subprocess]`), commit the result, rebuild `dist/`.

**P0-5. A subprocess handler that dies without raising is recorded as a success and the message is deleted.**
`PgBusSubProcessFork.py:56-75`. After `process.join()` the parent only reads `exception_queue`. If the child is OOM-killed, segfaults in a C extension, calls `sys.exit()`, or the `Manager` process dies, nothing is enqueued, `run()` returns normally, and `_process_messages` logs the message as processed and deletes it. `process.exitcode` is never inspected. This is silent data loss.
Fix: raise when `process.exitcode != 0` before consulting the exception queue; covered structurally by the process-pool rewrite in P1-8.

**P0-6. No persisted attempt counter, so a message that crashes the host is reprocessed on every restart.**
`PgBusHost.py:358-361` keeps the attempt counter in a local variable; `pgbus.message` has no `attempts` column. A handler that crashes the process (not just raises) rolls back the transaction, the row is visible again, and after restart it is pulled first because of priority and key ordering. Retry and dead-letter guarantees only hold while the process survives.
Fix: `attempts INT NOT NULL DEFAULT 0` on `pgbus.message`, incremented when the row is claimed and committed before the handler runs (see the execution-mode design in P1-1); dead-letter when `attempts > max_attempts`.

**P0-7. The README quick start does not run.**
`README.md:48` shows `async def print_handler(context, message)` without annotations, but `PgBusHost.register()` (`PgBusHost.py:227-232`) rejects any handler whose parameter annotations do not contain the strings `PgBusHandlerContext` and `PgBusMessage`. Also `pip install pgbus` installs the import path `infsystems.pgbus`, and the README says Python 3.9+.
Fix: resolved by P0-3 (registry) and P0-4; README rewritten against a tested example.

**P0-8. Vendored `asyncpg-listen` code without attribution, and with a dropped keepalive.**
`pgbus_listener.py` is a modified copy of `asyncpg_listen/listener.py` (Yury Pliner, MIT). MIT requires the copyright notice to be retained. Separately, the original sends `SELECT 1` every `check_interval` to detect dead connections; the copy only polls `connection.is_closed()` (`pgbus_listener.py:169-170`), which never fires on a silently dropped TCP session (NAT timeout, firewall, failover). A host can sit forever listening on a dead socket and only fall back to the timeout-driven poll.
Fix: add the MIT notice to the file header and a `THIRD_PARTY_NOTICES` file; restore the periodic `SELECT 1` keepalive (or depend on `asyncpg-listen` directly and subclass).

**P0-9. Every plain `send`/`publish`/`defer` destroys a pooled connection.**
`PgBus.py:81-82,176-177,217-218` call `conn.close()` on a connection obtained from `pool.acquire()`. asyncpg releases the pool slot on close but discards the underlying connection, so each call pays a full TCP+auth reconnect on the next acquire. Under load this looks like a connection storm against Postgres or PgBouncer.
Fix: `async with self.pool.acquire() as conn:` or `await self.pool.release(conn)`.

**P0-10. Pool deadlock when workers call the bus without the shared connection.**
Each worker holds one pool connection for the life of its loop (`PgBusHost.py:347`). `context.bus.send(...)`/`defer(...)` without `conn=` acquires a second connection (`PgBus.py:138,186`), and `_get_registration` may acquire a third via `build_registration_map` (`PgBus.py:229`). With `queues × max_workers_per_queue ≥ max_pool_size` every pool slot is held by a worker, the in-handler `send` blocks forever, and the worker never releases. There is no acquire timeout. `TestHandler.py:24` demonstrates the risky pattern (`defer` without `conn`).
Fix: `context.send/publish/defer` helpers bound to the shared connection by default; validate at `start()` that the pool can cover workers plus headroom, or give the host its own pool; set `pool.acquire(timeout=...)`.

**P0-11. `stop()` does not actually stop the host, and worker failures are invisible.**
`PgBusHost.stop()` (`PgBusHost.py:107-115`) cancels worker tasks but never cancels the `NotificationListener` created inside `start()` (`PgBusHost.py:302`), so `start()` never returns and notifications keep launching new workers because `_start_worker_if_available` does not check `_termination_requested`. The second loop in `stop()` iterates `_puller_tasks` while done-callbacks remove from the same list, so some tasks are skipped. The done-callback (`PgBusHost.py:343`) never retrieves the task exception, so any error escaping `_process_messages` (the P0-1 path) surfaces only as "Task exception was never retrieved" at garbage-collection time. There is no signal handling and no drain period; cancelling a worker mid-handler rolls back the transaction (acceptable, at-least-once) but nothing logs what was interrupted.
Fix: hold the listener task on the instance; `stop(graceful_timeout)` stops accepting new messages, waits for in-flight handlers up to the timeout, then cancels; gate `_launch_worker` on the termination flag; log task exceptions in the done-callback; provide `async with PgBusHost(...)` and `run_until_signal()`.

**P0-12. The listener gives up after ten reconnect attempts and takes the whole host down.**
`pgbus_listener.py:180-181` raises after ten failures (roughly seven minutes with the capped, jittered backoff). The upstream `asyncpg-listen` retries forever. A database failover or maintenance window longer than that kills every consumer process, and nothing restarts it.
Fix: retry indefinitely with capped backoff and an ERROR log, or make the cap configurable with a documented default of unlimited.

### P1: design flaws

**P1-1. Lock held for the whole handler duration, including retry sleeps.**
`PgBusHost.py:350-389`. The row lock and the open transaction last for handler time plus up to `sum(retry_wait_time ** i)` seconds of sleeping. Long transactions block vacuum, inflate bloat on `pgbus.message` (every pull also does an `UPDATE dequeued_at` that is rolled back or deleted, creating a dead tuple per message), and tie up a pool connection. There is no per-message handler timeout, so a hung handler holds the lock forever.
Fix: introduce two explicit execution modes per registration.
- *Transactional* (default for in-process handlers): today's model, kept because the atomic commit of handler writes, log, and delete is the library's main advantage. Add (a) a configurable handler timeout (`asyncio.timeout`), (b) retry scheduling by writing `scheduled_at = now + backoff` and incrementing `attempts` in a short transaction, then committing, instead of sleeping inside the lock, (c) drop the `UPDATE dequeued_at` in `_pull_and_lock` and select `STATEMENT_TIMESTAMP()` instead, since the update is invisible to every other session and only creates a dead tuple.
- *Leased* (required for subprocess handlers, optional for long in-process ones): claim the row in a short transaction by setting `locked_until = now + lease` and `attempts = attempts + 1`, commit, run the handler with no open transaction, then delete or dead-letter in a second short transaction. Expired leases make the row visible again, which gives a real visibility timeout for hung hosts. Subprocess handlers cannot share the transaction anyway, so they lose nothing.

**P1-2. Lost wake-up between "queue empty" and worker exit.**
`PgBusHost.py:329-333` only launches a worker when the semaphore has a free permit. A worker that has just observed an empty queue but not yet released its permit causes an arriving NOTIFY to be dropped (`ListenPolicy.LAST` also collapses the backlog). The message waits for the next timeout, up to `timeout_in_minutes`. Also `start()` drains the backlog before `LISTEN` is active (`PgBusHost.py:296-306`), so messages sent in that window are missed the same way.
Fix: per-queue "wake pending" flag or `asyncio.Event` set by the notification handler and consumed by the worker before it exits; start `LISTEN` before the bootstrap drain.

**P1-3. Retry sleeps are inside the lock and `retry_wait_time ** attempt` is not what the name says.**
`PgBusHost.py:389`. With the default 2 the waits are 2, 4, 8 s; with 3 they are 3, 9, 27 s; with 1 it never backs off; with 0.5 it gets shorter. Retry policy is global, not per registration.
Fix: explicit `backoff_base`, `backoff_factor`, `max_backoff`, `max_attempts` per registration with host-level defaults; see P1-1(b).

**P1-4. Registration cache is never refreshed.**
`PgBus.registration_map` is loaded once and only re-read on a miss (`PgBus.py:117-124`). Changes to `is_active`, `prevent_duplication`, `keep_log`, or `handler_function` are invisible to running hosts and producers until restart. `handler_object_cached_duration` exists in settings but is unused.
Fix: with the code-side registry the host no longer needs DB handler lookup; producers should cache with a TTL and listen on a `pgbus_registration_changed` channel.

**P1-5. Duplicate detection is a race and a sequential scan.**
`PgBus.py:237-255` runs `SELECT 1 ... WHERE queue_name AND payload AND message_type` with no index on `payload`, then inserts. Two concurrent senders both pass the check. A message currently being processed (locked, `dequeued_at` set) also counts as a duplicate, so a legitimate re-trigger during processing is dropped.
Fix: store `payload_hash` (e.g. `sha256`), add a partial unique index `(queue_name, message_type, payload_hash) WHERE dequeued_at IS NULL`, use `INSERT ... ON CONFLICT DO NOTHING RETURNING key` for atomic dedup. Document the semantics.

**P1-6. Dead-letter rows lose the original key and requeue silently.**
`_move_to_dead_letter` inserts with a fresh uuid (`PgBusHost.py:154`), so `message_log` (written with the original key) and `dead_letter` cannot be joined. `move_from_dead_letter` (`PgBusHost.py:163-180`) reinserts without `pg_notify`, so requeued messages wait for the timeout poll; called with `(None, None)` it moves everything; and it copies the nullable `dead_letter.scheduled_at` into the `NOT NULL` `message.scheduled_at`, so one hand-inserted row aborts the whole move. `dead_letter` has no primary key or index.
Fix: keep the original key, add `attempts`, `last_error`, `first_failed_at`; `requeue_dead_letter(keys | queue, limit)` that notifies per distinct queue inside the same transaction and requires an explicit `all=True` to move everything; `COALESCE(scheduled_at, now())`; primary key on `key`, index on `(queue_name, captured_at)`.

**P1-7. Schema types and indexes.**
`setup.sql`: `message`, `dead_letter`, `message_log` use `TIMESTAMP` (naive) while `registration` uses `TIMESTAMPTZ`; `scheduled_at <= STATEMENT_TIMESTAMP()` compares naive to aware via the session `TimeZone`, so producers and hosts with different time zone settings disagree on when a deferred message is due. Keys are `VARCHAR(60)` UUID strings instead of `UUID`. The only index on `message` is `(queue_name)`, but every pull sorts by `priority DESC, key` and filters by `scheduled_at`, so each pull sorts the whole queue. `message_log` has no primary key and grows without bound.
Fix: `TIMESTAMPTZ` everywhere, `UUID` keys, composite index `(queue_name, priority DESC, key) WHERE dequeued_at IS NULL`, index on `(queue_name, scheduled_at)`, `BIGINT GENERATED ALWAYS AS IDENTITY` primary key plus `(correlation_key)` and `(processed_at)` indexes on `message_log`, a documented retention job, and a `pgbus.schema_version` table with numbered migration files.

**P1-8. Subprocess execution is heavyweight and fragile.**
`PgBusSubProcessFork.py`: a `multiprocessing.Manager()` (a separate server process) plus a worker process per message; `process.join` blocks a default-executor thread; no timeout, no kill on hang; `load_dotenv()` inside the library; `print(ex)` leftovers; exceptions crossing the boundary lose type (`Exception(traceback)`); child forces `root.setLevel(INFO)`; `pydoc.locate` in the child vs `import_module` in the parent; on spawn platforms (Windows, macOS) the caller's main module must be `__main__`-guarded, which is undocumented.
Fix: replace with a `concurrent.futures.ProcessPoolExecutor` (or `loky`) sized by the host, a per-message timeout, structured result objects, and a documented contract that subprocess handlers get no shared transaction.

**P1-9. Exceptions are flattened to `RuntimeError` and double-logged.**
`PgBus.py:77-79,172-174,213-215` log with `exception()` then re-raise a bare `RuntimeError`, losing the original type for callers (`ValueError` for unknown registration, asyncpg errors) and logging every failure twice.
Fix: `PgBusError` hierarchy (`RegistrationNotFound`, `DuplicateMessage`, `PublishError`, `HandlerError`, `NoRetry`); never log-and-raise in library code.

**P1-10. Settings read unprefixed environment variables.**
`bus_model.py:41-50`: `PgBusHostSettings` is a `BaseSettings` with `env_prefix=""`, so any `RETRY_COUNT`, `TIMEOUT_IN_MINUTES`, or `MAX_WORKERS_PER_QUEUE` in the environment silently overrides the host. `env_file_encoding` is set but `env_file` is not.
Fix: `env_prefix="PGBUS_"`, or make settings a plain dataclass and leave environment loading to the application.

**P1-11. Polling granularity is one minute and the settings are integers.**
`timeout_in_minutes: int` with a minimum of 1 (`PgBusHost.py:280`) means deferred messages, lost wake-ups, and requeued dead letters can wait up to 60 s. `defer()` takes `minutes_in_future: int`.
Fix: `poll_interval: float` seconds, `defer(delay: timedelta | float)` and `schedule_at(datetime)`.

**P1-12. `publish` and `send` disagree on registration lookup and inactive queues.**
`publish` queries `pgbus.registration` every call (`PgBus.py:58-61`) while `send` uses the cache; `publish` also fans out to inactive registrations (warning only, `PgBus.py:133-134`), after which the puller excludes them (`PgBusHost.py:203`) so messages pile up silently. `send` with `priority=None` passes `NULL` to a `NOT NULL` column.
Fix: single cached lookup with TTL; `is_active=False` either rejects at send time or is documented as "pause"; tighten types.

**P1-13. Logging practices.**
`PgBus.py:15-17`, `PgBusHost.py:30-32`: the library picks the root logger if it has handlers, else `infinite.PgBus`; `pgbus_listener.py:16` uses `infsystems.pgbus`. INFO-level log per message (`PgBus.py:168`), eager f-string formatting, `print(module)` in `import_from_string` (`PgBusHost.py:66`), and a per-message `gc.collect()` plus psutil RSS read at INFO (`PgBusHost.py:390-394`), which is both noisy and a measurable throughput cost.
Full payloads are logged at INFO and WARNING (`PgBusHost.py:87,158`, `PgBus.py:161` dumps the whole model). Message bodies routinely carry personal data or tokens, so this leaks them into log aggregators by default. The subprocess child also forces `root.setLevel(INFO)` (`PgBusSubProcessFork.py:104`), discarding the application's configuration.
Fix: `logging.getLogger("pgbus...")` everywhere, lazy `%s` formatting, DEBUG for per-message lines, log key/queue/type only and payload at DEBUG behind an opt-in flag, memory diagnostics opt-in, no `print`, never touch the root logger.

**P1-14. SQL built with string formatting.**
`pgbus_listener.py:164` interpolates queue names into `SET application_name TO '...'`. The names come from the host's own `start()` list, so exposure is low, but a quote in a queue name breaks the listener connection.
Fix: `SELECT set_config('application_name', $1, false)`, or drop the statement since `connect_func` already sets `application_name` through `server_settings` (`PgBusHost.py:272`) and this overrides it.

**P1-15. The notification queue is unbounded while dispatch is blocked.**
`pgbus_listener.py:147,186`. When all `max_concurrency_per_channel` permits are held, `_process_notifications` stops calling `notifications.get()`, but `_push` keeps `put_nowait`-ing every NOTIFY. A hot producer against a slow consumer grows the `asyncio.Queue` without limit; the `LAST` collapse only happens on dequeue.
Fix: collapse in `_push` (a per-channel "pending" flag or `asyncio.Event` is all the consumer needs), or a bounded queue with drop-oldest.

**P1-16. Worker launch policy is all-or-nothing.**
`PgBusHost.py:296-300,332-333`. `start()` launches `max_workers_per_queue` workers for every queue before any backlog is known, and every single NOTIFY launches as many workers as the semaphore allows, each needing a pool connection. Ten queues at three workers against the default pool of ten blocks twenty bootstrap workers in `pool.acquire()` immediately (ties into P0-10).
Fix: launch one worker per wake-up; a worker that finds work and sees permits available spawns a sibling.

### P2: hygiene, API shape, and open-source readiness

**P2-1. Package and module naming.** PyPI name `pgbus` vs import `infsystems.pgbus`; CamelCase module files (`PgBus.py`, `PgBusHost.py`, `BaseBus.py`) beside snake_case ones; no public API in `__init__.py`. Target: `import pgbus` exposing `Bus`, `Host`, `Message`, `Registration`, `HostSettings`, exceptions, and `HandlerContext`.

**P2-2. Dead and unused code.** `PgBusHost._listener_map`, `_reconnect_delay`, `PgBusHandlerContext.container`, `handler_object_cached_duration`, commented `@with_optional_connection()` decorators, `BasePgBus` abstract methods that `raise NotImplementedError` (and the host treats `NotImplementedError` as no-retry, an undocumented coupling), `PgBusHost.status` string.

**P2-3. `model_config = ConfigDict(slots=True)` is a no-op.** Pydantic ignores unknown config keys (`pydantic/_internal/_config.py:140-142`). The "making models slotted" commit changed nothing. Remove it or switch hot-path models to `dataclass(slots=True)`.

**P2-4. `start()` mutates the caller's list** (`PgBusHost.py:264`). Copy it.

**P2-5. Pull query details.** `ORDER BY priority DESC, key` relies on uuid7 string ordering (works, but should be documented or replaced with an explicit `enqueued_at`). The `is_active` join on every pull can be removed once the host knows its own registry.

**P2-6. NOTIFY payload is unused.** The consumer ignores the key payload; sending an empty payload lets Postgres collapse duplicate notifications within a transaction, reducing notify-queue pressure for batch publishes. Document the known Postgres NOTIFY commit serialisation ceiling and offer a notify-free polling mode for very high throughput.

**P2-7. Test scripts are not tests.** `pgbus_listener_test.py`, `pgbus_sender_test.py`, `TestHandler.py` live at the root, read `POSTGRES_URL` from `.env`, and are not runnable under pytest. `MANIFEST.in` references a `tests/` directory that does not exist. No CI, lint, type check, or coverage.

**P2-8. Documentation gaps.** No statement of delivery guarantees (at-least-once; effectively-once for transactional in-process handlers; no ordering with more than one worker), no handler contract (no `COMMIT`/`ROLLBACK` on the shared connection, idempotency expectations), no operational guide (PgBouncer modes, vacuum, retention, pool sizing), no schema migration story, no CHANGELOG, CONTRIBUTING, SECURITY, or CODE_OF_CONDUCT.

**P2-9. Repository hygiene.** `.env` present locally (ignored, good); `dist/`, `pgbus.egg-info`, `.idea`, `.jbeval` present; `MANIFEST.in` and `setup.py` uncommitted; no `py.typed`; no version single-source.

**P2-10. API ergonomics.** `payload: str` only (callers hand-serialise JSON); no headers/metadata column; `correlation_key` is `TEXT` unbounded; `handler_function VARCHAR(128)` is short for real dotted paths (moot after the registry); no `unregister`, no way to set `is_active` through the API, `updated_at` never updated on upsert.

**P2-11. Settings validation.** `retry_count=-1` gives `max_num_attempts = 0`, and `attempt == 0` is never true, so retries never stop (`PgBusHost.py:358,381`). `keep_log` defaults to `False` and allows `None` in the model (`bus_model.py:38`) while the column is `NOT NULL DEFAULT TRUE`; `None` fails at register time and the README implies logging is on by default. Add `Field(ge=0)` and align defaults.

**P2-12. README and docstring inaccuracies.** `retry_wait_time` is described as "retries per message" (`README.md:119`); the `psql -f infsystems/pgbus/database/setup.sql` path does not exist after `pip install` (expose the SQL via `importlib.resources` or a CLI); "forked process" is a `multiprocessing.Process`, spawned on Windows and macOS; `timeout_in_minutes` is not described as the worst-case latency for deferrals, requeues, and lost wake-ups; `BaseBus.py:23,40` docstrings reference a `pgbus_registration` table that does not exist; `TestHandler.py:15` creates an unclosed pool per message when `context.bus` is `None` and is what the README points new users at.

**P2-13. Namespace package confusion.** `setup.cfg:26` uses `find_namespace:` but `infsystems/__init__.py` exists, so two distributions shipping that file would overwrite each other. Moot after the rename to `pgbus`.

**P2-14. Small code defects.** Missing spaces in f-strings (`PgBus.py:114-115,149-150`); `_create_notification_handler` raises on a channel mismatch that can only be a programming error and logs the outer variable instead of the bound one (`PgBusHost.py:319-325`); `asyncio.get_event_loop()` inside a coroutine (`PgBusSubProcessFork.py:56`) is deprecated in favour of `get_running_loop()`; `import_from_string` swallows `ImportError` raised inside the handler module and misreports it (`PgBusHost.py:64-76`) while the child uses `pydoc.locate`, which returns `None` and produces a misleading `TypeError` traceback in the dead letter.

## 4. Improvement roadmap

Phases are ordered so that each one leaves the repo releasable. P0 items land in Phases 0 and 1.

### Phase 0: release blockers that need no design change

- Attribution header and `THIRD_PARTY_NOTICES.md` for the `asyncpg-listen` derivative (P0-8).
- Fix dependency metadata, `requires-python`, remove `asyncio` pin, move to PEP 621 `pyproject.toml` (P0-4).
- Replace `conn.close()` with pool release in `send`/`publish`/`defer` (P0-9).
- Restore the `SELECT 1` keepalive in the listener (P0-8).
- Remove `print`, per-message `gc.collect()`, and unprefixed env settings (P1-13, P1-10).
- Fix README to match the code (P0-7, P2-12) as an interim step.
- Listener retries forever with capped backoff (P0-12).
- Subprocess exit code check (P0-5).
- Worker task exceptions logged in the done-callback (P0-11).

### Phase 1: consumer-loop correctness

Status: done (2026-10-16). Each bullet names the commit that delivered it.

- Done (`5e03576`): savepoint per handler attempt; bookkeeping always on a usable transaction (P0-1). A handler that swallows a DB error counts as a failed attempt; a retry abandoned by `stop()` rolls back instead of committing the dequeue.
- Done (`045c93a`): single `NoRetryException`; structured subprocess result (`SubProcessResult`, re-raised as `NoRetryException` or `SubProcessHandlerError`) (P0-2).
- Done (`661b868`): wake-pending flag per queue, collapse in the listener push callback, `LISTEN`-before-drain (P1-2, P1-15). The listener also signals readiness and wakes every queue after a reconnect.
- Done (`0695cf5`): proper `stop(graceful_timeout)`, graceful drain, `run_until_signal()`, async context manager, termination gate on worker launch (P0-11). A cancelled sub-process attempt kills its child.
- Done (`7fcdf60`): handler timeout, `handler_timeout_seconds`, for in-process and sub-process handlers (P1-1, timeout part only; retry rescheduling and leased mode stay in Phase 2).
- Done (`c4bb3c5`): `context.send/publish/defer` bound to the shared connection; pool-size validation in `start()` and acquire timeout (`PoolAcquireTimeoutError`); the worker connection threaded through registration lookups (P0-10).
- Done (`855e867`): one worker per wake-up with sibling spawning (P1-16).
- Done: integration tests for each of the above against a real Postgres (see section 5), in `tests/test_host.py`, `tests/test_shutdown.py`, `tests/test_timeout.py`, `tests/test_pool.py` and `tests/test_listener.py`; `tests/test_known_issues.py` is gone because both of its xfails now pass.

### Phase 2: 1.0 API and schema

Status: done (2026-10-17). Each bullet names the commit that delivered it.

- Done (`738faff`): package rename to `pgbus`, snake_case modules, public `__init__`, `PgBusError` hierarchy (`RegistrationNotFound`, `DuplicateMessage`, `HandlerTimeout`, `PoolAcquireTimeout`, `SchemaVersionMismatch`, `SubProcessHandlerError`, `NoRetry`), no more log-and-raise `RuntimeError`, `infsystems/` deleted without a shim, root scripts moved to `examples/`, `pgbus.__version__` as the single version source (P2-1, P1-9, P1-14, P2-2, P2-3, P2-13).
- Done (`99d58cc`): code-side handler registry (`host.register(...)`, `@registry.handler(...)`); `registration` keeps routing metadata and retry policy columns only; unhandled registered types are warned about at start and dead-lettered with `NoRetry` (P0-3, P0-7, P2-10 `updated_at`).
- Done (`ce8caa5`): schema v2 (`TIMESTAMPTZ`, `uuid` keys, `payload_hash`, `attempts`, `locked_until`, `first_failed_at`, `enqueued_at`, new indexes, `fillfactor` and autovacuum settings, `schema_version`), atomic duplicate prevention with `INSERT ... ON CONFLICT DO NOTHING`, dead letters keyed by the message key with `attempts`, `last_error`, `first_failed_at`, `requeue_dead_letters`, `message_log` identity key and indexes, `pgbus.schema.ensure/migrate` with `python -m pgbus.schema`, `docs/MIGRATION.md`, version check in bus and host (P0-6 storage, P1-5, P1-6, P1-7, P1-12 nullable priority, P2-12 setup path, section 7.2). Deviation: the duplicate-prevention index predicate is a per-row `deduplicate` flag (set from `prevent_duplication` at send time) instead of `locked_until IS NULL`, because section 7.2 requires the lease columns to appear in no index predicate (so lease updates stay HOT) and because rescheduling a leased message back to `locked_until = NULL` could otherwise violate the index. A message being handled therefore still counts as a duplicate.
- Done (`df361da`): transactional and leased execution modes, retry by rescheduling (`attempts`, `scheduled_at`) with a per-queue wake timer, per-registration `RetryPolicy` with host defaults, lease renewal, expiry as visibility timeout, crash-loop dead-lettering after `max_attempts` expired leases, lease release on stop (P0-6, P1-1, P1-3, P2-11).
- Done (`0aae39d`): `poll_interval_seconds` with adaptive polling (1 s after work, doubling to the interval), `defer(message, timedelta | float)`, `schedule(message, datetime)` (P1-11).
- Done (`38a9e44`): NOTIFY after commit in a notify-only statement with `synchronous_commit` off, empty payload, one per queue, `flush_notifications(conn)` for caller-owned transactions, `notify_mode` (`after_commit`, `off`) on the bus and the host (section 7.1, P2-6). A producer-side debounced mode shipped in this commit and was removed on 2026-10-19 as unneeded complexity: after-commit notification already removes the commit-lock hold, and `off` with adaptive polling covers the extreme case.
- Done (`d81543a`): registration cache TTL, `pgbus_registration_changed` notifications from `sync_registrations`, `set_registration_active` and `unregister`, hosts reloading their flags and waking their queues, pull without the registration join (P1-4, P1-12, P2-5).
- Done (`c54c85f`): sub-process handlers in a persistent `ProcessPool` with `max_tasks_per_child`, `isolation` (`inproc`, `pool`, `fresh`), RSS-based recycling measured in the child, kill-and-replace on timeout, exit-code check, structured results, always leased (P1-8, P0-5, section 6).
- Done: README rewritten for 1.0; `docs/GUARANTEES.md`, `docs/OPERATIONS.md` and `docs/MIGRATION.md` added (P2-8 in part, P2-12).
- Tests: `tests/test_registry.py`, `test_schema.py` (including the v1-to-v2 migration of a database populated by the old `setup.sql`, and 20 parallel sends of one payload inserting one row), `test_execution.py` (handler writes commit and roll back with the delete, no lock or open transaction during a back-off, lease expiry, renewal and release), `test_polling.py`, `test_notify.py` (after-commit NOTIFY, `notify_mode="off"` delivering within the poll interval, debouncing), `test_registration_cache.py` and `test_process_pool.py` (recycling after `max_tasks_per_child`, RSS recycling, `fresh`, replacement after a timeout).
- Still open from the review: headers JSONB (deferred to 1.1 by decision), metrics hooks and structured logging (Phase 3, since done), CI, lint and type checking (Phase 4, since done).

### Phase 3: operability

Status: done (2026-10-17). Each bullet names the commit that delivered it.

- Done (`a692566`): metrics hooks in `pgbus.metrics` (`Metrics` with no-op hooks for pulls, handler start and finish with outcome `ok`/`failed`/`timed_out`/`dead_lettered`/`cancelled`, duration and attempt, dead letters, sends with deduplication, publish fan-out, notifications, lease renewal and expiry, workers, process-pool recycling, and the gauges queue depth and oldest-message age); `NullMetrics` (default), `InMemoryMetrics`, and lazily imported `PrometheusMetrics` and `OpenTelemetryMetrics` (extras `pgbus[prometheus]`, `pgbus[opentelemetry]`); `Bus(metrics=...)`, `Host(metrics=...)`; `Bus.queue_depth()` and `Bus.dead_letter_count()`; the host's optional gauge sampler (`HostSettings.metrics_sample_interval_seconds`). Addition: a `message_dead_lettered` hook, so dead letters that no handler attempt produced (no handler, expired leases) are counted too.
- Done (`abe5db5`): structured logging (`pgbus.logging`): `message_key`, `queue_name`, `message_type`, `correlation_key` and `attempt` on every record emitted while a message is handled, also from sub-process workers; `install_context_filter()`; INFO limited to lifecycle events and one WARNING per dead letter (retried failures moved to DEBUG); no payloads in logs (P1-13 completed).
- Done (`00e2868`): the `pgbus` console script and `python -m pgbus`: `schema ensure|migrate|version`, `queues`, `dead-letters`, `requeue`, `registrations`, `pause`, `resume`, `purge-log` (the documented `message_log` retention job, in batches). Deviation: `dead-letters` shows the exception line of a traceback (its last unindented line) rather than its first line, which is always `Traceback (most recent call last):`.
- Done (`3b58703`): after an empty pull the host arms its wake timer for the earliest future `scheduled_at` (paused types excluded), and `defer`/`schedule` notify the queue like `send`, so a deferred message is pulled when due instead of at the next adaptive poll.
- Done (`baa82aa`): the producer's registration watch is opt-in (`watch_registrations=False` by default); the TTL is the default mechanism.
- Done (`07cd40e`): a transactional attempt that rolls back to its savepoint also forgets the notifications its sends recorded.
- Done: monitoring section in `docs/OPERATIONS.md` (alerts, CLI, queries), README sections on metrics, logging and the command line; the retention procedure was documented in Phase 2 and now has `pgbus purge-log`.
- Tests: `tests/test_metrics.py` (counts for processing, failure then dead letter, timeouts, deduplicated sends, publish fan-out, leases, the sampler, the depth helpers, process-pool recycling, a failing hook, both adapters, the missing-library error), `tests/test_logging.py`, `tests/test_cli.py`, and new cases in `test_polling.py`, `test_notify.py` and `test_registration_cache.py`.

### Phase 4: open-source readiness

Status: done (2026-10-17). Each bullet names the commit that delivered it.

- Done (`958719c`): `ruff` (line length 120; rules E, F, W, I, UP, B, ASYNC; isort-style imports) and `ruff format` over `pgbus/`, `tests/` and `examples/`, configured in `pyproject.toml`.
- Done (`f0aa4b1`): `mypy --strict` on the package, targeting Python 3.10, and `py.typed`. asyncpg has no type information, so a per-module override types it as `Any`; one targeted `# type: ignore[attr-defined]` remains (`BaseContext.Process`). Two misuse paths now raise clearer errors (`defer`/`schedule` of a message without a queue or type raises `RegistrationNotFound`; `RetryPolicy.backoff_seconds()` on an unresolved policy raises `ValueError`).
- Done (`e55cf99`): `.github/workflows/ci.yml`: Python 3.10 to 3.13 on ubuntu-latest against a `postgres:16` service container (ruff, mypy, pytest with JUnit and coverage XML uploaded as artifacts); a Windows job on Python 3.12 without a database running the tests marked `no_database` (the process pool's spawn path among them); a packaging job (`python -m build`, `twine check --strict`, installing the wheel and running `pgbus --help`). Deviation: the database is a GitHub Actions service container rather than testcontainers or `pytest-pg`, so the suite keeps reading `POSTGRES_URL` and needs no Docker access from Python. Without `POSTGRES_URL` only `no_database` tests run instead of none.
- Done (`0d6f51c`): `.github/workflows/release.yml`: on a published GitHub release for a tag `v*`, check the tag against `pgbus.__version__`, build, `twine check`, and publish with trusted publishing (`pypa/gh-action-pypi-publish`, environment `pypi`, `id-token: write`); `docs/RELEASING.md`.
- Done (`cebc3a6`): `CONTRIBUTING.md`, `SECURITY.md` (with the trust model), `CODE_OF_CONDUCT.md` (Contributor Covenant 2.1), issue and pull request templates, `CHANGELOG.md` (Keep a Changelog, 1.0.0a1 against 0.1.0), `.editorconfig`, `.gitignore` additions. Guarantees, handler contract, operations and migration guides were written in Phase 2 and the examples directory replaced the root scripts in `738faff`.
- Done (`73c67d7`): the sdist carries the docs, the community files, the examples and the whole test package; `project.urls` (Documentation, Changelog, Issues, Source) and classifiers (Alpha, Framework :: AsyncIO, Typing :: Typed). `pip install .` in a fresh virtualenv and the installed `pgbus` console script were verified. The name `pgbus` was free on PyPI on 2026-10-17 (`https://pypi.org/pypi/pgbus/json` returned 404).
- Done (`fd53c1d`): metrics outcome `stale` for a leased attempt whose result was discarded after its lease expired, and `handler_finished` emitted even when the failure bookkeeping raises, so in-progress gauges cannot leak (both from the Phase 3 review).
- Done (this commit): README for a first-time reader (badges, "Why PgBus", install, status note, absolute links so the PyPI page works).
- Still open: an architecture diagram; mypy on the tests (they are linted but not type-checked); the throughput benchmark of section 5. The GitHub workflows have been validated by parsing and by reading the actions' documented inputs only: their first run on GitHub is their real test.

## 5. Verification plan

Each phase is verified by an integration test suite against a real PostgreSQL (16 or later) in Docker. Key scenarios:

- Send, publish fan-out, defer; ordering by priority within a single worker.
- Handler raises a DB error on the shared connection: message is retried the configured number of times and ends in `dead_letter` with the original key, the queue is not blocked (P0-1).
- Subprocess handler raises `NoRetryException`: exactly one attempt, dead-lettered (P0-2).
- Subprocess handler is killed with SIGKILL or calls `os._exit(1)`: the message is not deleted and is retried or dead-lettered (P0-5).
- Handler raises a non-database exception after writing a row through the shared connection: the row from the failed attempt is not committed (P0-1).
- Host restart mid-handler: message is reprocessed, no duplicate side effects when the handler used the shared connection.
- Handler crashes the process on every attempt: after `max_attempts` restarts the message is in `dead_letter`, not re-pulled (P0-6).
- Listener connection refused for longer than ten backoff cycles: host keeps retrying and resumes when the database returns (P0-12).
- Lost wake-up: send immediately after a worker observes an empty queue; message is processed within a bounded delay far below the poll interval (P1-2).
- Pool exhaustion: `queues × workers = max_pool_size`, handler calls `context.send`; no deadlock (P0-10).
- Dead listener socket (simulated with `pg_terminate_backend`): host reconnects and resumes within the keepalive interval (P0-8).
- Duplicate prevention under concurrency: N parallel sends of the same payload yield exactly one row (P1-5).
- `stop()` returns, drains in-flight handlers, and `start()` completes (P0-11).
- Packaging: `pip install .` in a clean virtualenv on Python 3.10 imports and runs the README example.
- Throughput benchmark (not a pass/fail test): N concurrent producers sending for 60 s with `notify_mode` set to `after_commit` and `off`; report messages per second and p99 enqueue latency, and confirm `pg_stat_user_tables.n_dead_tup` for `pgbus.message` stays bounded over the run (section 7).

## 6. Decisions on open questions (2026-10-16)

**Subprocess mode stays in 1.0.** It exists because some consumers load large dataframes and the host process was observed to grow without bound. That is the expected behaviour of CPython with large numpy and pandas allocations: freed arena memory is seldom returned to the OS and the heap fragments, so process exit is the only reliable way to reclaim it. The redesign in P1-8 therefore keeps process isolation but changes how processes are managed:

- A persistent worker pool per host (`multiprocessing.Pool` or `concurrent.futures.ProcessPoolExecutor`) with `max_tasks_per_child` recycling, so a worker is replaced after N messages. This bounds growth without paying a spawn plus `Manager` start for every message.
- A per-registration `isolation` setting: `inproc` (default), `pool` (recycled worker), `fresh` (new process per message, for the heaviest handlers).
- Optional RSS watchdog: recycle a worker early when its resident memory passes a configured threshold, measured in the child, not the parent (this replaces the per-message `psutil` sampling in the host).
- Per-message timeout with kill, exit-code check (P0-5), structured result objects, and the leased execution mode from P1-1 so no transaction is held open while a child runs.

**`headers JSONB` is deferred to 1.1.** The schema v2 migration in Phase 2 omits it.

**`message_log` retention is documentation only for now.** The operations guide will describe a `DELETE ... WHERE processed_at < now() - interval` job and time-based partitioning for high-volume installs; no retention code ships in 1.0.

## 7. Scaling considerations for schema v2

Two Postgres-level limits were raised after the review and are folded into the Phase 2 design because the schema is changing anyway.

### 7.1 The NOTIFY commit lock

Every transaction that executed `NOTIFY` takes a database-wide exclusive lock in `PreCommit_Notify` and holds it until its commit record is flushed. Notifying transactions therefore commit one at a time, and the ceiling is roughly one notifying commit per WAL fsync latency (a few hundred to low thousands per second on SSD, far less on networked storage), independent of CPU. As of October 2026 this is unfixed upstream: the 2025 patches were withdrawn, and the core developers consider the lock and the listener wake-up storm separate open problems. Today PgBus pays this cost on every `send`, inside the caller's transaction (`PgBus.py:164-166`), so a large producer transaction that also sends a message blocks every other notifying commit for the whole duration of its own commit.

The lever is not the number of `NOTIFY` statements but the number and duration of notifying commits. The design for 1.0:

- **Notify after commit, in its own tiny transaction.** `send`/`publish` record the channels they touched on the connection. When PgBus owns the transaction it issues one `SELECT pg_notify($1, '')` per distinct queue after `COMMIT`, with `SET LOCAL synchronous_commit = off`. A notify-only transaction has no data to flush, so the lock is held for microseconds instead of an fsync. The host does the same for handlers that sent through the shared connection: notifications are flushed after the worker's transaction commits. When the caller owns the transaction (`conn=` passed in), PgBus cannot see the commit; it exposes `await bus.flush_notifications(conn)` to call after commit and documents that forgetting it only costs latency, never delivery, because the poll loop is the backstop.
- **Empty payload, one per queue per transaction.** The consumer never reads the payload, so sending `''` lets Postgres collapse duplicates within a transaction and keeps the `pg_notify` SLRU queue small.
- **No producer-side debounce.** Per-process coalescing was considered and dropped: it adds a background task and a latency knob for a case the two modes below already cover.
- **Notify-free mode.** `notify_mode = "after_commit" | "off"` on the bus and per registration. With `off`, hosts rely on the poll loop, which in schema v2 is a cheap indexed query; an adaptive poll interval (short while work was found, backing off to the configured idle interval) keeps latency low without NOTIFY at all. This is the recommended mode for the hottest queues and for installations with slow fsync.
- **Listener hygiene.** LISTEN connections must never sit idle in transaction, because the notification queue cannot advance past them. The dedicated listener connection already satisfies this; the operations guide will say so and point at `pg_notification_queue_usage()` for monitoring.

### 7.2 Bloat in `pgbus.message`

`pgbus.message` is a pure churn table: every message is an insert, an update (`dequeued_at`), and a delete, and the open transaction around each handler holds back the xmin horizon so autovacuum cannot reclaim the dead tuples it creates. Index bloat follows because `key` is a 36-character text column. Design for schema v2:

- **No updates in transactional mode.** The `dequeued_at` update is removed (P1-1c); a transactional message is insert then delete, which is the cheapest possible pattern.
- **HOT-friendly updates in leased mode.** The claim update touches only `attempts` and `locked_until`. Neither column appears in any index or partial-index predicate, so the update is heap-only and creates no index entries. `fillfactor = 70` on the table leaves room on each page for those updates.
- **Native `uuid` key, time-ordered.** UUIDv7 as a 16-byte `uuid` primary key halves the index size and keeps inserts appending on the right while deletes empty pages on the left, which B-tree page deletion reclaims cleanly. No separate bigint surrogate.
- **Per-table autovacuum settings shipped in `setup.sql`:** `autovacuum_vacuum_scale_factor = 0`, `autovacuum_vacuum_threshold = 500`, `autovacuum_analyze_scale_factor = 0`, `autovacuum_analyze_threshold = 500`, `autovacuum_vacuum_cost_delay = 2`, so vacuum runs by row count rather than by percentage of a table that is supposed to stay small.
- **Short transactions everywhere.** Retry back-off by rescheduling rather than sleeping under lock, the handler timeout, and leased mode for long handlers together keep the xmin horizon moving, which matters more than any storage parameter.
- **Keep the hot table hot-only.** `message_log` and `dead_letter` are append-only and never updated; history never lives in `pgbus.message`.
- **Documented, not built:** list partitioning by `queue_name` for installs with one dominant queue (so a runaway queue can be vacuumed or truncated alone), `pg_repack` or `REINDEX CONCURRENTLY` as maintenance, and monitoring of `n_dead_tup` and `pgstattuple` for the three tables.

## 8. Findings from the first production adoption review (2026-10-19)

A review of an existing large deployment (four services, about 110 registrations, a shared database, pg_cron producers, nearly all handlers in sub-process mode) found that 1.0.0a1 is adoptable without a fork only with the following additions. They are scheduled as 1.0.0a2, before the first public release; all are done.

- Done (`f75ee4f` schema, `bc15384` written by the host and shown by the CLI). **`handler_name` column on `pgbus.registration`**, informational, written by `Host.sync_registrations()`, never read for dispatch. The v1 migration renames `handler_function` to it instead of dropping it, so existing values survive.
- Done (`cca7623`; `handler_attr` defaults to None, and a `queues=` filter was added for tables shared by several services). **`Registry.from_database(conn, *, allowed_modules, handler_attr="run")`**: an explicit, allowlist-gated loader for deployments migrating from table-driven dispatch. Off by default; the host warns once when a registry came from the table; the trust implications are documented.
- Done (`f75ee4f`, in schema version 3 rather than v2.sql, which stays the historical version 2). **SQL producer API in `v2.sql`**: `pgbus.send(queue, type, payload, priority, correlation_key, delay)` computing the payload hash and the dedup flag from the registration, `pgbus.notify(queue)`, and `pgbus.uuid7()`. Supports pg_cron jobs, triggers and non-Python producers officially.
- Done (`81dfaa7`). **Process-pool `initializer` and `finalizer` hooks**, with the initializer's return value exposed as `context.state` in the child, so a long-lived child builds its application container once.
- Done (`967f01d` inspect, `fc0168d` and `82e232c` service). **`pgbus.inspect`** (framework-agnostic admin queries: registrations with counts, queue stats, message browsing, elapsed-time series) and **`pgbus.service`** (optional extra: a runner with liveness, readiness, status and shutdown endpoints on the host's event loop, YAML plus environment settings, graceful SIGTERM drain). This is the open-source equivalent of the deployment's internal consumer host.
- Done (`c6cceb1`). **`HostSettings.from_legacy(...)`** mapping `retry_count`, `retry_wait_time` and `timeout_in_minutes` to the 1.0 fields with a deprecation warning.
- Done (`bf90a11`, test fix `bb8444a`). **A lost lease aborts the attempt.** In leased mode, when the renewal cannot be confirmed before `locked_until` passes (database unreachable, renewal update matched no row), the host cancels the in-process attempt or kills the child process instead of letting it run to a `stale` outcome. With that rule, two hosts can run the same message concurrently only if the first host's process is already dead, which is the case the lease exists for. `lease_seconds` then stays short (60 s) even for handlers that run for an hour, because renewal, not lease length, keeps the claim.

Deferred to 1.1: threshold-based alerting over `pgbus.inspect` (the deployment's `pgbus.monitor` table).
