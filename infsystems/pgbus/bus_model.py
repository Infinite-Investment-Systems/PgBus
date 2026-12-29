from pydantic import BaseModel, Field, StringConstraints, ConfigDict, ValidationInfo, field_validator
from typing_extensions import Annotated
from pydantic_settings import BaseSettings, SettingsConfigDict
import datetime

__all__ = [
    "HandlerTimeoutError", "NoRetryException", "PgBusHostSettings", "PgBusMessage", "PgBusRegistration",
    "PoolAcquireTimeoutError",
    # `import *` gave these too in 0.1.0, which had no __all__, and consumers rely on it.
    "Annotated", "BaseModel", "BaseSettings", "ConfigDict", "Field", "SettingsConfigDict", "StringConstraints",
    "datetime",
]


class PgBusMessage(BaseModel):
    """
    The data structure for storing messages
    """
    model_config = ConfigDict(slots=True)
    key: Annotated[str|None, StringConstraints(max_length=60, strip_whitespace=True)] = None
    queue_name: Annotated[str|None, StringConstraints(max_length=60, strip_whitespace=True)] = None
    message_type: Annotated[str|None, StringConstraints(max_length=128, strip_whitespace=True)] = None
    payload: str
    priority: int = Field(default=0)
    correlation_key: str | None = None
    scheduled_at: datetime.datetime | None = None
    dequeued_at: datetime.datetime | None = None


class PgBusRegistration(BaseModel):
    """
    The data structure for registering queues, topics, and processing functions
    """
    model_config = ConfigDict(slots=True)
    id: int|None = None
    queue_name: str
    message_type: str
    topic_name: str|None = None
    description: str|None = None
    handler_function: str
    run_as_subprocess: bool = Field(default=False)
    is_active: bool = Field(default=True)
    prevent_duplication: bool = Field(default=True)
    inserted_at: datetime.datetime|None = None
    updated_at: datetime.datetime|None = None
    keep_log: bool|None = Field(default=False)

    @field_validator('run_as_subprocess', 'is_active', 'prevent_duplication', 'keep_log', mode='before')
    @classmethod
    def _none_means_default(cls, value, info: ValidationInfo):
        return cls.model_fields[info.field_name].default if value is None else value


class PgBusHostSettings(BaseSettings):
    retry_count: int = Field(default=3)
    retry_wait_time: float = Field(default=2)
    timeout_in_minutes: int = Field(default=1)
    # Unused; kept so that code and configuration written for 0.1.0 still load.
    handler_object_cached_duration: int = Field(default=0)
    max_workers_per_queue: int = Field(default=1)
    # Per-attempt limit for a handler, in seconds. An attempt that runs longer is cancelled (a sub-process
    # handler's child is killed) and counts as a retryable failure. None means no limit.
    handler_timeout_seconds: float | None = Field(default=None, gt=0)
    # Seconds the host waits for a free pool connection before raising PoolAcquireTimeoutError; None waits forever.
    pool_acquire_timeout_seconds: float | None = Field(default=None, gt=0)

    # Environment variables override these defaults without a prefix, e.g. RETRY_COUNT.
    model_config = SettingsConfigDict(env_file_encoding='utf-8',
                                      env_prefix="",
                                      case_sensitive=False)

    @field_validator('retry_count', mode='before')
    @classmethod
    def _no_retry_count_means_no_retries(cls, value):
        return 0 if value is None else value

    @field_validator('retry_wait_time', 'timeout_in_minutes', 'handler_object_cached_duration',
                     'max_workers_per_queue', mode='before')
    @classmethod
    def _none_means_default(cls, value, info: ValidationInfo):
        return cls.model_fields[info.field_name].default if value is None else value


class NoRetryException(Exception):
    """
    Custom exception class to signal the consumer not to attempt any retries
    """
    def __init__(self, message):
        self.message = message
        super().__init__(self.message)


class HandlerTimeoutError(TimeoutError):
    """A handler attempt exceeded PgBusHostSettings.handler_timeout_seconds."""


class PoolAcquireTimeoutError(TimeoutError):
    """No connection became free in the PgBus pool within the acquire timeout."""
