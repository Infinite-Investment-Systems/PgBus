"""Data models: messages, registrations and host settings."""

from __future__ import annotations

import datetime
import uuid
import warnings
from typing import Annotated, Any, Literal, TypeVar

from pydantic import BaseModel, Field, StringConstraints
from pydantic_settings import BaseSettings, SettingsConfigDict

_Settings = TypeVar("_Settings", bound="HostSettings")


class Message(BaseModel):
    """A message as handlers receive it, and the input of Bus.defer().

    `attempts` is the number of this attempt (1 for the first) when a handler receives the message.
    """

    key: uuid.UUID | None = None
    queue_name: Annotated[str | None, StringConstraints(max_length=60, strip_whitespace=True)] = None
    message_type: Annotated[str | None, StringConstraints(max_length=128, strip_whitespace=True)] = None
    payload: str
    priority: int = Field(default=0)
    correlation_key: str | None = None
    enqueued_at: datetime.datetime | None = None
    scheduled_at: datetime.datetime | None = None
    dequeued_at: datetime.datetime | None = None
    attempts: int = 0


class Registration(BaseModel):
    """A row of pgbus.registration: routing metadata only (the handler itself lives in the host's Registry).

    The retry columns are None when the host's defaults apply. handler_name is informational: the dotted name
    (module.qualname) of the handler a host registered, written by Host.sync_registrations() and never used for
    dispatch (except by Registry.from_database()).
    """

    id: int | None = None
    queue_name: str
    message_type: str
    topic_name: str | None = None
    description: str | None = None
    handler_name: str | None = None
    run_as_subprocess: bool = False
    is_active: bool = True
    prevent_duplication: bool = True
    keep_log: bool = False
    max_attempts: int | None = None
    backoff_base_seconds: float | None = None
    backoff_factor: float | None = None
    max_backoff_seconds: float | None = None
    inserted_at: datetime.datetime | None = None
    updated_at: datetime.datetime | None = None


class HostSettings(BaseSettings):
    """Host configuration. Every field can also come from a PGBUS_-prefixed environment variable."""

    # Default retry policy, for registrations that do not set their own (see RetryPolicy). A message is
    # attempted at most max_attempts times; the wait after failed attempt n is
    # min(backoff_base_seconds * backoff_factor ** (n - 1), max_backoff_seconds).
    max_attempts: int = Field(default=4, ge=1)
    backoff_base_seconds: float = Field(default=2, ge=0)
    backoff_factor: float = Field(default=2, ge=1)
    max_backoff_seconds: float = Field(default=300, ge=0)
    # Leased mode: how long a claim lasts. The host renews it every lease_seconds / 3 while the handler runs,
    # so this is how long a message stays invisible after its host died.
    lease_seconds: float = Field(default=60, gt=0)
    # The longest a queue goes without being polled. Polling is adaptive: after a poll that finds nothing the
    # next one comes 1 s later, then 2, 4, ... up to this interval; finding work resets it to 1 s. It bounds
    # the latency of deferred messages and of anything sent without a notification (notify_mode "off",
    # forgotten flush_notifications()).
    poll_interval_seconds: float = Field(default=60, ge=1)
    max_workers_per_queue: int = Field(default=1, ge=1)
    # Per-attempt limit for a handler, in seconds. An attempt that runs longer is cancelled (a sub-process
    # handler's child is killed) and counts as a failed attempt. None means no limit.
    handler_timeout_seconds: float | None = Field(default=None, gt=0)
    # Seconds the host waits for a free pool connection before raising PoolAcquireTimeout; None waits forever.
    pool_acquire_timeout_seconds: float | None = Field(default=30, gt=0)
    # How the host announces messages that handlers send in their transaction (context.send/publish/defer):
    # "after_commit" or "off", as Bus(notify_mode=...). None uses the bus's mode.
    notify_mode: Literal["after_commit", "off"] | None = None
    # Sub-process handlers (isolation "pool") run in a persistent pool of worker processes: subprocess_pool_size
    # workers (default: one per consumed queue), each replaced after max_tasks_per_child messages, or after a
    # message that left its resident memory above subprocess_max_rss_mb (measured in the worker with psutil, or
    # resource where available; not measured otherwise). Workers are started with subprocess_start_method.
    subprocess_pool_size: int | None = Field(default=None, ge=1)
    max_tasks_per_child: int = Field(default=100, ge=1)
    subprocess_max_rss_mb: float | None = Field(default=None, gt=0)
    subprocess_start_method: Literal["spawn", "forkserver", "fork"] = "spawn"
    # Dotted paths (module.function) of the process pool's lifecycle hooks: the initializer runs once in each worker
    # process after it starts and its return value is context.state for the handlers in that worker; the finalizer
    # gets that value before the worker exits normally. See pgbus.process_pool. Host(subprocess_initializer=...,
    # subprocess_finalizer=...) callables take precedence.
    subprocess_initializer: str | None = None
    subprocess_finalizer: str | None = None
    # How long the host trusts its copy of its registrations' flags (is_active, keep_log, retry policy) when no
    # pgbus_registration_changed notification arrives.
    registration_ttl_seconds: float = Field(default=60, ge=0)
    # Report queue_depth and oldest_message_age (see pgbus.metrics) for every consumed queue this often, in
    # seconds; None (the default) samples nothing. Each sample is one query on a pool connection.
    metrics_sample_interval_seconds: float | None = Field(default=None, gt=0)

    # Only PGBUS_-prefixed environment variables (e.g. PGBUS_MAX_ATTEMPTS) override these defaults.
    model_config = SettingsConfigDict(env_prefix="PGBUS_", case_sensitive=False)

    @classmethod
    def from_legacy(
        cls: type[_Settings],
        retry_count: int | None = None,
        retry_wait_time: float | None = None,
        timeout_in_minutes: float | None = None,
        **fields: Any,
    ) -> _Settings:
        """Settings from the 0.x PgBusHostSettings fields, for configuration that still uses them (deprecated).

        retry_count n becomes max_attempts n + 1; retry_wait_time w, whose waits were w ** attempt, becomes
        backoff_base_seconds w and backoff_factor w (at least 1), and with retry_count also max_backoff_seconds
        w ** n; timeout_in_minutes m becomes poll_interval_seconds m * 60. Each is mapped only when given; any
        other field passes through, and a new-style field given explicitly wins over a mapped one. Emits a
        DeprecationWarning naming the new fields.
        """
        mapped: dict[str, Any] = {}
        if retry_count is not None:
            mapped["max_attempts"] = retry_count + 1
        if retry_wait_time is not None:
            mapped["backoff_base_seconds"] = retry_wait_time
            mapped["backoff_factor"] = max(1.0, retry_wait_time)
            if retry_count is not None:
                mapped["max_backoff_seconds"] = retry_wait_time**retry_count
        if timeout_in_minutes is not None:
            mapped["poll_interval_seconds"] = timeout_in_minutes * 60
        if mapped:
            legacy = [
                name
                for name, value in (
                    ("retry_count", retry_count),
                    ("retry_wait_time", retry_wait_time),
                    ("timeout_in_minutes", timeout_in_minutes),
                )
                if value is not None
            ]
            warnings.warn(
                f"{', '.join(legacy)} {'is' if len(legacy) == 1 else 'are'} deprecated; use "
                f"{', '.join(f'{k}={v!r}' for k, v in mapped.items())} instead",
                DeprecationWarning,
                stacklevel=2,
            )
        return cls(**{**mapped, **fields})
