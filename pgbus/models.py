"""Data models: messages, registrations and host settings."""
from __future__ import annotations

import datetime
import uuid

from pydantic import BaseModel, Field, StringConstraints
from pydantic_settings import BaseSettings, SettingsConfigDict
from typing_extensions import Annotated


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

    The retry columns are None when the host's defaults apply.
    """
    id: int | None = None
    queue_name: str
    message_type: str
    topic_name: str | None = None
    description: str | None = None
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
    retry_count: int = Field(default=3, ge=0)
    retry_wait_time: float = Field(default=2)
    timeout_in_minutes: int = Field(default=1)
    max_workers_per_queue: int = Field(default=1)
    # Per-attempt limit for a handler, in seconds. An attempt that runs longer is cancelled (a sub-process
    # handler's child is killed) and counts as a retryable failure. None means no limit.
    handler_timeout_seconds: float | None = Field(default=None, gt=0)
    # Seconds the host waits for a free pool connection before raising PoolAcquireTimeout; None waits forever.
    pool_acquire_timeout_seconds: float | None = Field(default=30, gt=0)

    # Only PGBUS_-prefixed environment variables (e.g. PGBUS_RETRY_COUNT) override these defaults.
    model_config = SettingsConfigDict(env_prefix="PGBUS_",
                                      case_sensitive=False)
