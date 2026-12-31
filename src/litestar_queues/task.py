"""Task registration, `@task` decorator, recurring schedules, retry backoff, and result handles."""

import asyncio
import contextvars
import copy
import inspect
import math
import os
import pkgutil
import random
import sys
import warnings
import zoneinfo
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, tzinfo
from functools import cached_property, partial
from importlib import import_module, reload
from typing import TYPE_CHECKING, Any, Generic, Literal, NoReturn, ParamSpec, Protocol, Self, TypeGuard, cast, overload

import msgspec
from typing_extensions import TypeVar

from litestar_queues.exceptions import QueueConfigurationError, QueueWarning
from litestar_queues.models import TERMINAL_STATUSES, _ensure_utc_datetime

if TYPE_CHECKING:
    from collections.abc import Sequence
    from concurrent.futures import Executor
    from types import ModuleType
    from uuid import UUID

    from litestar_queues.events import QueueEventActor, TaskExecutionContext
    from litestar_queues.models import QueuedTaskRecord, TaskStatus
    from litestar_queues.service import QueueService

__all__ = (
    "FinalFailureHandler",
    "RetryBackoff",
    "ScheduleConfig",
    "Task",
    "TaskResult",
    "TaskUniqueBy",
    "TaskUniqueUntil",
    "clear_task_registry",
    "discover_tasks",
    "get_default_service",
    "get_scheduled_tasks",
    "get_task_registry",
    "load_task_modules",
    "set_default_service",
    "task",
)

P = ParamSpec("P")
T = TypeVar("T")
T_co = TypeVar("T_co", covariant=True)
R = TypeVar("R")
_FirstT = TypeVar("_FirstT")
_SecondT = TypeVar("_SecondT")
T_Result_co = TypeVar("T_Result_co", covariant=True, default=Any)
TaskCallable = Callable[P, T | Awaitable[T]]
AnyTaskCallable = Callable[..., Any]
StaleFailureHandler = Callable[["QueuedTaskRecord"], object | Awaitable[object]]
FinalFailureHandler = Callable[["QueuedTaskRecord", BaseException], object | Awaitable[object]]

TaskUniqueBy = Literal["task", "arguments"]
"""Identity source for task uniqueness: the registered task name or the normalized call arguments."""

TaskUniqueUntil = Literal["terminal", "forever"]
"""Identity lifetime for task uniqueness: released at terminal (the default) or retained by a reservation."""

CRON_FIELD_COUNT = 5
CRON_SEARCH_YEARS = 8
SUNDAY_CRON_VALUE = 7
_MONTHS_PER_YEAR = 12
_CRON_DAY_OF_MONTH_INDEX = 2
_CRON_DAY_OF_WEEK_INDEX = 4

_CRON_ALIASES = {
    "@annually": "0 0 1 1 *",
    "@daily": "0 0 * * *",
    "@hourly": "0 * * * *",
    "@midnight": "0 0 * * *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@yearly": "0 0 1 1 *",
}
_CRON_MONTH_NAMES = {
    "APR": 4,
    "AUG": 8,
    "DEC": 12,
    "FEB": 2,
    "JAN": 1,
    "JUL": 7,
    "JUN": 6,
    "MAR": 3,
    "MAY": 5,
    "NOV": 11,
    "OCT": 10,
    "SEP": 9,
}
_CRON_WEEKDAY_NAMES = {"FRI": 5, "MON": 1, "SAT": 6, "SUN": 0, "THU": 4, "TUE": 2, "WED": 3}
_UTC_TIMEZONE_NAMES = frozenset({"UTC", "Etc/UTC"})
_MAX_PUSH_WAIT_SECONDS = 5.0
_UNSET = object()

_task_registry: 'dict[str, "Task[Any, Any]"]' = {}
_schedule_registry: 'dict[str, "ScheduleConfig"]' = {}
_loaded_modules: "set[str]" = set()
_RANDOM = random.SystemRandom()
_default_service_holder: 'list["QueueService | None"]' = [None]
_ENQUEUE_OPTION_NAMES = frozenset({
    "description",
    "execution_backend",
    "execution_profile",
    "expires_at",
    "expires_in",
    "key",
    "log_level",
    "log_success",
    "metadata",
    "priority",
    "queue",
    "requeue_on_stale",
    "retries",
    "retry_backoff",
    "run_after",
    "scheduled_at",
    "timeout",
})


class _TaskDecorator(Protocol):
    @overload
    def __call__(self, func: "Callable[..., Awaitable[T]]", /) -> "Task[Any, T]": ...

    @overload
    def __call__(self, func: "Callable[..., T]", /) -> "Task[Any, T]": ...

    def __call__(self, func: "AnyTaskCallable", /) -> "Task[Any, Any]": ...


@dataclass(frozen=True, slots=True)
class RetryBackoff:
    """Delay policy applied when a task consumes a retry."""

    initial_delay: "float"
    """Base retry delay in seconds for the first retry (`retry_count == 0`)."""

    multiplier: "float" = 1.0
    """Exponential growth multiplier (`>= 1.0`) applied per retry attempt."""

    max_delay: "float | None" = None
    """Optional upper bound in seconds for any computed retry delay."""

    jitter: "float" = 0.0
    """Optional maximum additive jitter in seconds, capped at `max_delay` when `max_delay` is set."""

    def __post_init__(self) -> "None":
        _validate_finite_number("RetryBackoff.initial_delay", self.initial_delay)
        _validate_finite_number("RetryBackoff.multiplier", self.multiplier)
        _validate_finite_number("RetryBackoff.jitter", self.jitter)
        if self.max_delay is not None:
            _validate_finite_number("RetryBackoff.max_delay", self.max_delay)
        if self.initial_delay < 0:
            msg = "RetryBackoff.initial_delay must be greater than or equal to 0."
            raise ValueError(msg)
        if self.multiplier < 1:
            msg = "RetryBackoff.multiplier must be greater than or equal to 1."
            raise ValueError(msg)
        if self.jitter < 0:
            msg = "RetryBackoff.jitter must be greater than or equal to 0."
            raise ValueError(msg)
        if self.max_delay is not None and self.max_delay < self.initial_delay:
            msg = "RetryBackoff.max_delay must be greater than or equal to initial_delay."
            raise ValueError(msg)

    def delay_for(self, retry_count: "int") -> "float":
        """Return the delay for a zero-based retry count."""
        if self.initial_delay == 0:
            delay = 0.0
        else:
            try:
                delay = float(self.initial_delay * self.multiplier**retry_count)
            except OverflowError:
                if self.max_delay is not None:
                    return self.max_delay
                raise
            if not math.isfinite(delay):
                if self.max_delay is not None:
                    return self.max_delay
                msg = "Retry delay overflowed to a non-finite value."
                raise OverflowError(msg)
        if self.jitter > 0:
            delay += _RANDOM.uniform(0, self.jitter)
        return min(delay, self.max_delay) if self.max_delay is not None else delay

    def as_metadata(self) -> "dict[str, float | None]":
        """Return the JSON-compatible persisted representation."""
        metadata: "dict[str, float | None]" = {
            "initial_delay": self.initial_delay,
            "multiplier": self.multiplier,
            "max_delay": self.max_delay,
        }
        if self.jitter > 0:
            metadata["jitter"] = self.jitter
        return metadata


@dataclass(frozen=True, slots=True)
class _ParsedCron:
    days: "frozenset[int]"
    months: "frozenset[int]"
    weekdays: "frozenset[int]"
    day_of_month_restricted: "bool"
    day_of_week_restricted: "bool"
    time_slots: "tuple[tuple[int, int], ...]"


@dataclass(frozen=True, slots=True)
class ScheduleConfig:
    """Configuration for a recurring task schedule."""

    task_name: "str"
    """Registered task name invoked by the schedule."""

    cron: "str | None" = None
    """Five-field cron expression; ``None`` uses ``interval`` scheduling."""

    interval: "timedelta | int | float | None" = None
    """Fixed interval as a duration or seconds; ``None`` uses ``cron`` scheduling."""

    timezone: "str" = "UTC"
    """IANA timezone used to evaluate the cron expression."""

    initial_delay: "timedelta | int | float" = 0
    """Delay before the first run when ``use_initial_delay=True`` (for both interval and cron schedules)."""

    jitter: "timedelta | int | float" = 0
    """Maximum random scheduling offset as a duration or seconds."""

    resident_only: "bool" = False
    """Whether this schedule runs only under resident workers and is skipped by non-resident maintenance or consumers."""

    _parsed_cron: "_ParsedCron | None" = field(default=None, init=False, repr=False, compare=False)

    def __post_init__(self) -> "None":
        resident_only: "object" = self.resident_only
        if not isinstance(resident_only, bool):
            msg = "Schedule resident_only must be a bool"
            raise TypeError(msg)
        if self.cron is not None and self.interval is not None:
            msg = "Cannot specify both cron and interval"
            raise ValueError(msg)
        interval = _coerce_interval(self.interval)
        initial_delay = _coerce_interval(self.initial_delay) or timedelta()
        jitter = _coerce_interval(self.jitter) or timedelta()
        if interval is not None and interval <= timedelta():
            msg = "Schedule interval must be positive"
            raise ValueError(msg)
        if initial_delay < timedelta():
            msg = "Schedule initial_delay cannot be negative"
            raise ValueError(msg)
        if jitter < timedelta():
            msg = "Schedule jitter cannot be negative"
            raise ValueError(msg)
        _get_timezone(self.timezone)
        parsed_cron = self._parse_cron() if self.cron is not None else None
        object.__setattr__(self, "interval", interval)
        object.__setattr__(self, "initial_delay", initial_delay)
        object.__setattr__(self, "jitter", jitter)
        object.__setattr__(self, "_parsed_cron", parsed_cron)

    def get_next_run(self, after: "datetime | None" = None, *, use_initial_delay: "bool" = False) -> "datetime":
        """Calculate the next scheduled run time.

        Returns:
            The next run time in UTC.

        Raises:
            ValueError: If no interval or cron expression is configured.
        """
        base = _ensure_utc_datetime(after or datetime.now(UTC))
        initial_delay = cast("timedelta", self.initial_delay)
        interval = cast("timedelta | None", self.interval)

        if use_initial_delay and initial_delay:
            return self._apply_jitter(base + initial_delay)
        if interval is not None:
            return self._apply_jitter(base + interval)
        if self.cron is None:
            msg = "Schedule must have either cron or interval"
            raise ValueError(msg)
        return self._apply_jitter(self._get_next_cron_run(base))

    def as_metadata(self) -> "dict[str, Any]":
        """Return a JSON-compatible metadata representation."""
        interval = cast("timedelta | None", self.interval)
        metadata: "dict[str, Any]" = {
            "cron": self.cron,
            "initial_delay": cast("timedelta", self.initial_delay).total_seconds(),
            "interval": interval.total_seconds() if interval is not None else None,
            "jitter": cast("timedelta", self.jitter).total_seconds(),
            "task_name": self.task_name,
            "timezone": self.timezone,
        }
        if self.resident_only:
            metadata["resident_only"] = True
        return metadata

    def copy_for_task(self, task_name: "str") -> "ScheduleConfig":
        """Return this normalized schedule for another task name."""
        if task_name == self.task_name:
            return self
        copied = copy.copy(self)
        object.__setattr__(copied, "task_name", task_name)
        return copied

    def _parse_cron(self) -> "_ParsedCron":
        if self.cron is None:
            msg = "Cron expression is not configured"
            raise ValueError(msg)

        expression = _CRON_ALIASES.get(self.cron, self.cron)
        _raise_for_unsupported_cron_syntax(self.cron, expression)
        parts = expression.split()
        if len(parts) != CRON_FIELD_COUNT:
            msg = f"Invalid cron expression: {self.cron}"
            raise ValueError(msg)
        day_field = parts[2]
        weekday_field = parts[4]
        if day_field == "?" and weekday_field == "?":
            msg = f"Invalid cron expression: {self.cron}"
            raise ValueError(msg)

        try:
            minutes = tuple(sorted(_expand_cron_field(parts[0], minimum=0, maximum=59)))
            hours = tuple(sorted(_expand_cron_field(parts[1], minimum=0, maximum=23)))
            days = frozenset(_expand_cron_field(day_field, minimum=1, maximum=31, allow_question=True))
            months = frozenset(_expand_cron_field(parts[3], minimum=1, maximum=12, names=_CRON_MONTH_NAMES))
            weekdays = frozenset(
                _expand_cron_field(
                    weekday_field,
                    minimum=0,
                    maximum=7,
                    names=_CRON_WEEKDAY_NAMES,
                    normalize_sunday=True,
                    allow_question=True,
                )
            )
        except (KeyError, TypeError, ValueError) as exc:
            msg = f"Invalid cron expression: {self.cron}"
            raise ValueError(msg) from exc
        return _ParsedCron(
            days=days,
            months=months,
            weekdays=weekdays,
            day_of_month_restricted=day_field not in {"*", "?"},
            day_of_week_restricted=weekday_field not in {"*", "?"},
            time_slots=tuple((hour, minute) for hour in hours for minute in minutes),
        )

    def _get_next_cron_run(self, after: "datetime") -> "datetime":
        parsed = self._parsed_cron if self._parsed_cron is not None else self._parse_cron()
        tz = _get_timezone(self.timezone)
        min_utc = after.astimezone(UTC).replace(second=0, microsecond=0) + timedelta(minutes=1)
        candidate = min_utc.astimezone(tz)
        search_end_date = (candidate + timedelta(days=CRON_SEARCH_YEARS * 366)).date()
        day = candidate.replace(hour=0, minute=0, second=0, microsecond=0)
        is_utc = tz is UTC

        while day.date() <= search_end_date:
            if day.month not in parsed.months:
                next_month = day.month + 1
                next_year = day.year
                if next_month > _MONTHS_PER_YEAR:
                    next_month = 1
                    next_year += 1
                day = datetime(next_year, next_month, 1, tzinfo=tz)
                continue
            cron_weekday = (day.weekday() + 1) % 7
            if _cron_day_matches(parsed, day=day.day, weekday=cron_weekday):
                matched = _first_matching_cron_instant(day, parsed.time_slots, min_utc=min_utc, tz=tz, is_utc=is_utc)
                if matched is not None:
                    return matched
            day = (day + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)

        msg = f"No matching run found for cron expression: {self.cron}"
        raise ValueError(msg)

    def _apply_jitter(self, value: "datetime") -> "datetime":
        jitter_seconds = cast("timedelta", self.jitter).total_seconds()
        if jitter_seconds <= 0:
            return value
        return value + timedelta(seconds=_RANDOM.uniform(0, jitter_seconds))


class TaskResult(Generic[T_Result_co]):
    """Handle to a queued task result."""

    __slots__ = ("_cached_record", "_service", "_task_id", "_task_name")

    def __init__(
        self,
        task_id: "UUID",
        task_name: "str",
        *,
        service: "QueueService | None" = None,
        record: "QueuedTaskRecord | None" = None,
    ) -> "None":
        self._task_id = task_id
        self._task_name = task_name
        self._service = service
        self._cached_record = record

    @property
    def id(self) -> "UUID":
        """Queue record ID."""
        return self._task_id

    @property
    def task_name(self) -> "str":
        """Registered task name."""
        return self._task_name

    @property
    def status(self) -> "TaskStatus | None":
        """Cached task status."""
        return self._cached_record.status if self._cached_record is not None else None

    @property
    def is_terminal(self) -> "bool":
        """Whether the cached task record is in a terminal status."""
        return self._cached_record.is_terminal if self._cached_record is not None else False

    @property
    def result(self) -> "T_Result_co | None":
        """Cached task result."""
        return cast("T_Result_co | None", self._cached_record.result) if self._cached_record is not None else None

    @property
    def error(self) -> "str | None":
        """Cached task error."""
        return self._cached_record.error if self._cached_record is not None else None

    @property
    def record(self) -> "QueuedTaskRecord | None":
        """Cached queue record."""
        return self._cached_record

    def result_as(self, type_: "type[R]") -> "R":
        """Convert the cached task result to ``type_`` using msgspec.

        Returns:
            The converted result value.
        """
        return msgspec.convert(self.result, type=type_, strict=False, str_keys=True)

    async def refresh(self) -> "Self":
        """Refresh this handle from its queue service.

        Returns:
            The refreshed result handle.

        Raises:
            RuntimeError: If the result has no associated service.
        """
        if self._service is None:
            msg = "TaskResult.refresh() requires an associated QueueService."
            raise RuntimeError(msg)
        self._cached_record = await self._service.get_task(self._task_id)
        return self

    async def cancel(self, *, include_running: "bool" = False) -> "bool":
        """Cancel this task through its associated or default queue service.

        Returns:
            ``True`` if the task was cancelled, ``False`` otherwise.

        Raises:
            RuntimeError: If no queue service is associated or configured as default.
        """
        service = self._service if self._service is not None else get_default_service()
        if service is None:
            msg = "TaskResult.cancel() requires an associated or default QueueService."
            raise RuntimeError(msg)
        cancelled = await service.cancel_task(self._task_id, include_running=include_running)
        if cancelled:
            self._cached_record = await service.get_task(self._task_id)
        return cancelled

    async def wait(self, *, timeout: "float | None" = None, poll_interval: "float" = 0.1) -> "Self":
        """Wait until the task reaches a terminal status.

        Returns:
            The completed result handle.

        Raises:
            ValueError: If ``poll_interval`` is not a positive finite number.
            TimeoutError: If the timeout elapses before a terminal status.
            RuntimeError: If the task no longer exists in the queue backend.
        """
        if not _is_finite_number(poll_interval) or poll_interval <= 0:
            msg = "TaskResult.wait() poll_interval must be a positive finite number."
            raise ValueError(msg)
        if timeout is not None and (not _is_finite_number(timeout) or timeout < 0):
            msg = "TaskResult.wait() timeout must be a non-negative finite number."
            raise ValueError(msg)
        loop = asyncio.get_running_loop()
        start = loop.time()
        backend = self._service.get_queue_backend() if self._service is not None else None
        capabilities = backend.capabilities if backend is not None else None
        push = capabilities is not None and capabilities.supports_completion_events
        durable_push = push and capabilities is not None and capabilities.wakeups_durable
        while self.status not in TERMINAL_STATUSES:
            await self.refresh()
            if self.record is None:
                msg = f"Task {self._task_id} no longer exists in the queue backend."
                raise RuntimeError(msg)
            if self.status in TERMINAL_STATUSES:
                break
            if timeout is not None and loop.time() - start >= timeout:
                msg = f"Task {self._task_id} did not complete within {timeout}s"
                raise TimeoutError(msg)
            max_wait = max(poll_interval, _MAX_PUSH_WAIT_SECONDS) if durable_push else poll_interval
            wait_for = max_wait if timeout is None else min(max_wait, max(0.0, timeout - (loop.time() - start)))
            if push and backend is not None:
                await backend.wait_for_completion(self._task_id, timeout=wait_for)
            else:
                await asyncio.sleep(wait_for)
        return self


class Task(Generic[P, T_co]):
    """Registered task wrapper with direct call and enqueue APIs."""

    _accepted_extra_kwargs: "frozenset[str] | object | None"
    _accepts_context: "bool | None"
    _decode_arguments: "bool | None"
    _expires_at: "datetime | None"
    _is_async: "bool"
    _metadata: "dict[str, Any] | None"
    _non_retryable: "tuple[type[Exception], ...]"
    _on_final_failure: "FinalFailureHandler | None"
    _scheduled_at: "datetime | None"
    _service: "QueueService | None"
    _unique_by: "TaskUniqueBy | None"
    _unique_until: "TaskUniqueUntil"

    __slots__ = (
        "__dict__",
        "_accepted_extra_kwargs",
        "_accepts_context",
        "_actor",
        "_decode_arguments",
        "_description",
        "_execution_backend",
        "_execution_profile",
        "_expires_at",
        "_expires_in",
        "_func",
        "_is_async",
        "_key",
        "_log_level",
        "_log_success",
        "_metadata",
        "_name",
        "_non_retryable",
        "_on_final_failure",
        "_on_stale_failure",
        "_priority",
        "_queue",
        "_requeue_on_shutdown",
        "_requeue_on_stale",
        "_retries",
        "_retry_backoff",
        "_run_after",
        "_scheduled_at",
        "_service",
        "_sync_to_thread",
        "_timeout",
        "_unique_by",
        "_unique_until",
    )

    def __init__(
        self,
        func: "TaskCallable[P, T_co]",
        *,
        name: "str",
        queue: "str" = "default",
        priority: "int" = 0,
        retries: "int" = 0,
        retry_backoff: "float | RetryBackoff | None" = None,
        timeout: "float | None" = None,
        execution_backend: "str | None" = None,
        execution_profile: "str | None" = None,
        key: "str | None" = None,
        unique_by: "TaskUniqueBy | None" = None,
        unique_until: "TaskUniqueUntil" = "terminal",
        run_after: "float | timedelta | None" = None,
        scheduled_at: "datetime | None" = None,
        expires_in: "float | timedelta | None" = None,
        expires_at: "datetime | None" = None,
        metadata: "Mapping[str, Any] | None" = None,
        service: "QueueService | None" = None,
        non_retryable: "tuple[type[Exception], ...]" = (),
        decode_arguments: "bool | None" = None,
        description: "str | None" = None,
        log_level: "str | None" = None,
        log_success: "bool | None" = None,
        requeue_on_stale: "bool | None" = None,
        requeue_on_shutdown: "bool | None" = None,
        on_stale_failure: "StaleFailureHandler | None" = None,
        on_final_failure: "FinalFailureHandler | None" = None,
        sync_to_thread: "bool | None" = None,
        actor: "QueueEventActor | Callable[[], QueueEventActor] | None" = None,
    ) -> "None":
        _validate_uniqueness(name=name, key=key, unique_by=unique_by, unique_until=unique_until)
        _validate_task_timeout(timeout)
        _validate_schedule_and_expiration_args(
            scheduled_at=scheduled_at, run_after=run_after, expires_at=expires_at, expires_in=expires_in
        )
        validated_non_retryable = _validate_non_retryable(name=name, non_retryable=non_retryable)
        self._sync_to_thread = sync_to_thread
        self._func = func
        self._name = name
        self._queue = queue
        self._priority = priority
        self._retries = retries
        self._retry_backoff = _coerce_retry_backoff(retry_backoff)
        self._timeout = timeout
        self._execution_backend = execution_backend
        self._execution_profile = execution_profile
        self._key = key
        self._unique_by = unique_by
        self._unique_until = unique_until
        self._run_after = _coerce_interval(run_after)
        self._scheduled_at = _ensure_utc_datetime(scheduled_at) if scheduled_at is not None else None
        self._expires_in = _coerce_interval(expires_in)
        self._expires_at = _ensure_utc_datetime(expires_at) if expires_at is not None else None
        self._metadata = dict(metadata) if metadata is not None else None
        self._service = service
        self._non_retryable = validated_non_retryable
        self._decode_arguments = decode_arguments
        self._description = description
        self._log_level = log_level
        self._log_success = log_success
        self._requeue_on_stale = requeue_on_stale
        self._requeue_on_shutdown = requeue_on_shutdown
        self._on_stale_failure = on_stale_failure
        self._on_final_failure = on_final_failure
        self._actor = actor
        self._is_async = _is_async_callable(func)
        self._accepted_extra_kwargs = _UNSET
        self._accepts_context = None
        self.__wrapped__ = func
        self.__name__ = getattr(func, "__name__", None) or _derive_task_name(func)
        self.__qualname__ = getattr(func, "__qualname__", None) or self.__name__
        self.__doc__ = getattr(func, "__doc__", None)
        self.__module__ = getattr(func, "__module__", None) or type(func).__module__

    @property
    def name(self) -> "str":
        """Registered task name."""
        return self._name

    @property
    def queue(self) -> "str":
        """Default queue name."""
        return self._queue

    @property
    def priority(self) -> "int":
        """Default priority."""
        return self._priority

    @property
    def retries(self) -> "int":
        """Maximum retry count."""
        return self._retries

    @property
    def retry_backoff(self) -> "RetryBackoff | None":
        """Retry delay policy, if configured."""
        return self._retry_backoff

    @property
    def timeout(self) -> "float | None":
        """Execution timeout."""
        return self._timeout

    @property
    def execution_backend(self) -> "str | None":
        """Task-specific execution backend override."""
        return self._execution_backend

    @property
    def execution_profile(self) -> "str | None":
        """Task-specific execution profile override."""
        return self._execution_profile

    @property
    def key(self) -> "str | None":
        """Default deduplication key."""
        return self._key

    @property
    def unique_by(self) -> "TaskUniqueBy | None":
        """Identity source when no explicit or configured key is supplied."""
        return self._unique_by

    @property
    def unique_until(self) -> "TaskUniqueUntil":
        """Identity lifetime: ``terminal`` (default) or ``forever``."""
        return self._unique_until

    @cached_property
    def signature(self) -> "inspect.Signature":
        """Cached call signature of the wrapped callable, computed once per task."""
        return inspect.signature(self._func)

    @property
    def run_after(self) -> "timedelta | None":
        """Relative delay for enqueue operations."""
        return self._run_after

    @property
    def scheduled_at(self) -> "datetime | None":
        """Absolute UTC timestamp for enqueue operations."""
        return self._scheduled_at

    @property
    def expires_in(self) -> "timedelta | None":
        """Relative not-started deadline for enqueue operations."""
        return self._expires_in

    @property
    def expires_at(self) -> "datetime | None":
        """Absolute UTC not-started deadline for enqueue operations."""
        return self._expires_at

    @property
    def service(self) -> "QueueService | None":
        """Bound queue service override used by ``enqueue()``."""
        return self._service

    @property
    def non_retryable(self) -> "tuple[type[Exception], ...]":
        """Exception subclasses that fail immediately without retrying."""
        return self._non_retryable

    @property
    def decode_arguments(self) -> "bool | None":
        """Task-specific override for decoding stored argument payloads."""
        return self._decode_arguments

    @property
    def description(self) -> "str | None":
        """Task description metadata."""
        return self._description

    @property
    def log_level(self) -> "str | None":
        """Task log level metadata."""
        return self._log_level

    @property
    def log_success(self) -> "bool | None":
        """Whether successful completion is logged."""
        return self._log_success

    @property
    def requeue_on_stale(self) -> "bool":
        """Whether stale running records should be requeued when retries remain."""
        return self._requeue_on_stale is not False

    @property
    def requeue_on_shutdown(self) -> "bool | None":
        """Task-specific shutdown requeue override."""
        return self._requeue_on_shutdown

    @property
    def on_stale_failure(self) -> "StaleFailureHandler | None":
        """Callback invoked after this task reaches terminal stale failure."""
        return self._on_stale_failure

    @property
    def on_final_failure(self) -> "FinalFailureHandler | None":
        """Callback invoked after this task reaches terminal failure."""
        return self._on_final_failure

    @property
    def function(self) -> "TaskCallable[P, T_co]":
        """Wrapped callable."""
        return self._func

    @property
    def sync_to_thread(self) -> "bool | None":
        """Whether a synchronous callable is offloaded to a worker thread.

        ``None`` keeps the safe default and offloads; ``False`` opts in to running
        inline on the event loop.
        """
        return self._sync_to_thread

    @property
    def actor(self) -> "QueueEventActor | Callable[[], QueueEventActor] | None":
        """Task-specific declared actor or actor resolver."""
        return self._actor

    async def __call__(self, *args: "P.args", **kwargs: "P.kwargs") -> "T_co":
        """Execute the wrapped callable directly.

        Unless ``sync_to_thread=False`` was set, a synchronous callable runs in a
        worker thread so a direct call cannot block the event loop, matching how the
        worker executes the same task.

        Returns:
            The wrapped callable result.
        """
        return await self._invoke(args, dict(kwargs), sync_executor=None)

    async def _invoke(
        self, args: "tuple[Any, ...]", kwargs: "dict[str, Any]", *, sync_executor: "Executor | None"
    ) -> "T_co":
        if self._is_async:
            coroutine_func = cast("Callable[..., Awaitable[T_co]]", self._func)
            return await coroutine_func(*args, **kwargs)
        sync_func = cast("Callable[..., T_co]", self._func)
        if self._sync_to_thread is False:
            result = sync_func(*args, **kwargs)
        else:
            result = await _run_sync_callable(sync_func, args, kwargs, sync_executor=sync_executor)
        if inspect.isawaitable(result):
            return await cast("Awaitable[T_co]", result)
        return result

    async def execute_record(
        self,
        record: "QueuedTaskRecord",
        *,
        task_context: "TaskExecutionContext | None" = None,
        extra_kwargs: "Mapping[str, object] | None" = None,
        sync_executor: "Executor | None" = None,
        payload_signature: "inspect.Signature | None" = None,
    ) -> "T_co":
        """Execute this task for a queued record in worker context.

        Returns:
            The wrapped callable result.
        """
        kwargs = dict(record.kwargs)
        injected = self._filter_extra_kwargs(extra_kwargs) if extra_kwargs else {}
        context_value = task_context if task_context is not None and self._accepts_task_context() else None
        if payload_signature is not None:
            call = self._bind_injected_call(payload_signature, record.args, kwargs, injected, context_value)
            return await self._invoke(call.args, call.kwargs, sync_executor=sync_executor)
        if record.args and (injected or context_value is not None):
            call = self._bind_injected_call(self.signature, record.args, kwargs, injected, context_value)
            return await self._invoke(call.args, call.kwargs, sync_executor=sync_executor)
        for name, value in injected.items():
            kwargs.setdefault(name, value)
        if context_value is not None:
            kwargs["_task_context"] = context_value
        return await self._invoke(record.args, kwargs, sync_executor=sync_executor)

    def _bind_injected_call(
        self,
        payload_signature: "inspect.Signature",
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
        injected: "Mapping[str, object]",
        task_context: "TaskExecutionContext | None" = None,
    ) -> "inspect.BoundArguments":
        signature = self.signature
        for name in signature.parameters.keys() - payload_signature.parameters.keys():
            kwargs.pop(name, None)
        payload = payload_signature.bind_partial(*args, **kwargs)
        arguments = payload.arguments
        keyword_rest = next(
            (name for name, param in signature.parameters.items() if param.kind is inspect.Parameter.VAR_KEYWORD), None
        )
        for name, value in injected.items():
            parameter = signature.parameters.get(name)
            if parameter is not None and parameter.kind in (parameter.POSITIONAL_OR_KEYWORD, parameter.KEYWORD_ONLY):
                arguments.setdefault(name, value)
            elif keyword_rest is not None:
                arguments.setdefault(keyword_rest, {}).setdefault(name, value)
        if task_context is not None:
            context_param = signature.parameters.get("_task_context")
            if context_param is not None and context_param.kind in (
                context_param.POSITIONAL_OR_KEYWORD,
                context_param.KEYWORD_ONLY,
            ):
                arguments["_task_context"] = task_context
            elif keyword_rest is not None:
                arguments.setdefault(keyword_rest, {})["_task_context"] = task_context
        call = inspect.BoundArguments(signature, arguments)
        call.apply_defaults()
        return call

    def metadata(self, values: "dict[str, Any] | None" = None) -> "dict[str, Any]":
        """Return enqueue metadata for this task."""
        metadata = dict(self._metadata) if self._metadata is not None else {}
        if values:
            metadata.update(values)
        if self._description is not None:
            metadata["description"] = self._description
        if self._log_level is not None:
            metadata["log_level"] = self._log_level
        if self._log_success is not None:
            metadata["log_success"] = self._log_success
        if self._requeue_on_stale is not None:
            metadata["requeue_on_stale"] = self._requeue_on_stale
        if self._requeue_on_shutdown is not None:
            metadata["requeue_on_shutdown"] = self._requeue_on_shutdown
        if self._retry_backoff is not None:
            metadata["retry_backoff"] = self._retry_backoff.as_metadata()
        return metadata

    def using(
        self,
        *,
        queue: "str | None" = None,
        priority: "int | None" = None,
        retries: "int | None" = None,
        retry_backoff: "float | RetryBackoff | None" = None,
        timeout: "float | None" = None,
        execution_backend: "str | None" = None,
        execution_profile: "str | None" = None,
        key: "str | None" = None,
        unique_by: "TaskUniqueBy | None" = None,
        unique_until: "TaskUniqueUntil | None" = None,
        run_after: "float | timedelta | None" = None,
        scheduled_at: "datetime | None" = None,
        expires_in: "float | timedelta | None" = None,
        expires_at: "datetime | None" = None,
        metadata: "Mapping[str, Any] | None" = None,
        service: "QueueService | None" = None,
        description: "str | None" = None,
        log_level: "str | None" = None,
        log_success: "bool | None" = None,
        requeue_on_stale: "bool | None" = None,
        requeue_on_shutdown: "bool | None" = None,
        on_stale_failure: "StaleFailureHandler | None" = None,
        on_final_failure: "FinalFailureHandler | None" = None,
        sync_to_thread: "bool | None" = None,
        actor: "QueueEventActor | Callable[[], QueueEventActor] | None" = None,
    ) -> "Task[P, T_co]":
        """Return a configured copy with enqueue overrides."""
        if key is not None or unique_by is not None:
            resolved_key = key
            resolved_unique_by = unique_by
        else:
            resolved_key = self._key
            resolved_unique_by = self._unique_by

        resolved_scheduled_at, resolved_run_after = _resolve_exclusive_override(
            scheduled_at,
            run_after,
            self._scheduled_at,
            self._run_after,
            first_name="scheduled_at",
            second_name="run_after",
        )
        resolved_expires_in, resolved_expires_at = _resolve_exclusive_override(
            expires_in,
            expires_at,
            self._expires_in,
            self._expires_at,
            first_name="expires_in",
            second_name="expires_at",
        )

        if metadata is None:
            resolved_metadata = self._metadata
        elif self._metadata is None:
            resolved_metadata = dict(metadata)
        else:
            resolved_metadata = {**self._metadata, **metadata}

        copied = Task(
            self._func,
            sync_to_thread=sync_to_thread if sync_to_thread is not None else self._sync_to_thread,
            name=self._name,
            queue=queue if queue is not None else self._queue,
            priority=priority if priority is not None else self._priority,
            retries=retries if retries is not None else self._retries,
            retry_backoff=retry_backoff if retry_backoff is not None else self._retry_backoff,
            timeout=timeout if timeout is not None else self._timeout,
            execution_backend=execution_backend if execution_backend is not None else self._execution_backend,
            execution_profile=execution_profile if execution_profile is not None else self._execution_profile,
            key=resolved_key,
            unique_by=resolved_unique_by,
            unique_until=unique_until if unique_until is not None else self._unique_until,
            run_after=resolved_run_after,
            scheduled_at=resolved_scheduled_at,
            expires_in=resolved_expires_in,
            expires_at=resolved_expires_at,
            metadata=resolved_metadata,
            service=service if service is not None else self._service,
            non_retryable=self._non_retryable,
            decode_arguments=self._decode_arguments,
            description=description if description is not None else self._description,
            log_level=log_level if log_level is not None else self._log_level,
            log_success=log_success if log_success is not None else self._log_success,
            requeue_on_stale=requeue_on_stale if requeue_on_stale is not None else self._requeue_on_stale,
            requeue_on_shutdown=(requeue_on_shutdown if requeue_on_shutdown is not None else self._requeue_on_shutdown),
            on_stale_failure=on_stale_failure if on_stale_failure is not None else self._on_stale_failure,
            on_final_failure=on_final_failure if on_final_failure is not None else self._on_final_failure,
            actor=actor if actor is not None else self._actor,
        )
        copied._accepted_extra_kwargs = self._accepted_extra_kwargs
        copied._accepts_context = self._accepts_context
        if "signature" in self.__dict__:
            copied.__dict__["signature"] = self.__dict__["signature"]
        return copied

    async def enqueue(self, *args: "P.args", **kwargs: "P.kwargs") -> "TaskResult[T_co]":
        """Enqueue this task using the configured service, default service, or an immediate fallback.

        Keyword arguments matching explicit keyword-capable parameters on this task's
        signature are routed into the task payload; undeclared enqueue-option keywords
        are forwarded as enqueue options. Use ``.using(...)`` when a task declares an
        option name and the caller also wants to override that enqueue option.

        Returns:
            A result handle for the queued record.
        """
        option_kwargs, payload_kwargs = self._split_enqueue_kwargs(cast("Mapping[str, Any]", kwargs))
        service = self._service if self._service is not None else get_default_service()
        if service is not None:
            return await service._enqueue(  # noqa: SLF001
                cast("Task[Any, Any]", self), args=args, kwargs=payload_kwargs, **option_kwargs
            )

        from litestar_queues.config import QueueConfig
        from litestar_queues.service import QueueService

        fallback = QueueConfig(queue_backend="memory", execution_backend="immediate")
        async with QueueService(fallback) as fallback_service:
            return await fallback_service._enqueue(  # noqa: SLF001
                cast("Task[Any, Any]", self), args=args, kwargs=payload_kwargs, **option_kwargs
            )

    def _split_enqueue_kwargs(self, raw_kwargs: "Mapping[str, Any]") -> "tuple[dict[str, Any], dict[str, Any]]":
        if not raw_kwargs:
            return {}, {}
        explicit_params = self._explicit_keyword_parameters
        option_kwargs: "dict[str, Any]" = {}
        payload_kwargs: "dict[str, Any]" = {}
        for name, value in raw_kwargs.items():
            if name not in explicit_params and name in _ENQUEUE_OPTION_NAMES:
                option_kwargs[name] = value
            else:
                payload_kwargs[name] = value
        return option_kwargs, payload_kwargs

    @cached_property
    def _explicit_keyword_parameters(self) -> "frozenset[str]":
        return frozenset(
            name
            for name, param in self.signature.parameters.items()
            if param.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
        )

    def _resolve_signature_caches(self) -> "None":
        parameters = self.signature.parameters
        if any(param.kind is inspect.Parameter.VAR_KEYWORD for param in parameters.values()):
            self._accepted_extra_kwargs = None
            self._accepts_context = True
            return
        accepted = self._explicit_keyword_parameters
        self._accepted_extra_kwargs = accepted
        self._accepts_context = "_task_context" in accepted

    def _filter_extra_kwargs(self, extra_kwargs: "Mapping[str, object]") -> "dict[str, object]":
        if self._accepted_extra_kwargs is _UNSET:
            self._resolve_signature_caches()
        accepted = self._accepted_extra_kwargs
        if accepted is None:
            return dict(extra_kwargs)
        accepted_names = cast("frozenset[str]", accepted)
        return {key: value for key, value in extra_kwargs.items() if key in accepted_names}

    def _accepts_task_context(self) -> "bool":
        if self._accepts_context is None:
            self._resolve_signature_caches()
        return bool(self._accepts_context)


def get_task_registry() -> "dict[str, Task[Any, Any]]":
    """Return the global task registry."""
    return _task_registry


def get_scheduled_tasks() -> "dict[str, ScheduleConfig]":
    """Return the global scheduled task registry."""
    return _schedule_registry


def get_default_service() -> "QueueService | None":
    """Return the global default QueueService instance."""
    return _default_service_holder[0]


def set_default_service(service: "QueueService | None") -> "None":
    """Set the global default QueueService instance."""
    _default_service_holder[0] = service


def clear_task_registry() -> "None":
    """Clear task and schedule registries."""
    _task_registry.clear()
    _schedule_registry.clear()
    _loaded_modules.clear()
    _default_service_holder[0] = None


def load_task_modules(modules: "Sequence[str]", *, force_reload: "bool" = False) -> "int":
    """Import configured task modules so decorators register tasks.

    Returns:
        Number of imported modules.
    """
    loaded = 0
    for module_name in modules:
        if module_name in _loaded_modules and not force_reload:
            continue
        module = _import_or_reload(module_name, force_reload=force_reload)
        child_count = _load_child_modules(module, force_reload=force_reload)
        _loaded_modules.add(module_name)
        loaded += 1 + child_count
    return loaded


def discover_tasks(package: "str", subpackage: "str" = "jobs", *, force_reload: "bool" = False) -> "tuple[str, ...]":
    """Walk ``package`` and import every ``<package>.<...>.<subpackage>.<...>`` module.

    Adopters with ``app.domain.<x>.jobs/`` layouts can call this once at
    startup so ``@task``-decorated callables register without having to
    enumerate ``QueueConfig.task_modules`` by hand.

    Args:
        package: Dotted package name to walk (e.g. ``"app.domain"``).
        subpackage: Path segment that marks task modules. Any module whose
            dotted path (excluding the root) contains this segment is
            imported. Defaults to ``"jobs"``.
        force_reload: Re-import modules already in ``sys.modules``.

    Returns:
        Sorted, deduplicated tuple of task names registered after the walk.

    Raises:
        ModuleNotFoundError: If ``package`` cannot be imported, or if it
            resolves to a plain module rather than a package.
    """
    root = _import_or_reload(package, force_reload=force_reload)
    if not hasattr(root, "__path__"):
        msg = f"discover_tasks requires a package; {package!r} is a module"
        raise ModuleNotFoundError(msg)

    matched: "list[str]" = []
    root_path = root.__dict__["__path__"]
    root_prefix = f"{root.__name__}."
    for _, module_name, _is_package in pkgutil.walk_packages(
        root_path, prefix=root_prefix, onerror=_raise_walk_packages_error
    ):
        relative_name = module_name.removeprefix(root_prefix)
        if subpackage not in relative_name.split("."):
            continue
        matched.append(module_name)

    for module_name in matched:
        if module_name in _loaded_modules and not force_reload:
            continue
        _import_or_reload(module_name, force_reload=force_reload)
        _loaded_modules.add(module_name)

    return tuple(sorted(_task_registry.keys()))


@overload
def task(func: "Callable[P, Awaitable[T]]", /) -> "Task[P, T]": ...


@overload
def task(func: "Callable[P, T]", /) -> "Task[P, T]": ...


@overload
def task(
    func_or_name: "str | None" = None,
    /,
    *,
    name: "str | None" = None,
    queue: "str" = "default",
    priority: "int" = 0,
    retries: "int" = 0,
    retry_backoff: "float | RetryBackoff | None" = None,
    timeout: "float | None" = None,
    execution_backend: "str | None" = None,
    execution_profile: "str | None" = None,
    key: "str | None" = None,
    unique_by: "TaskUniqueBy | None" = None,
    unique_until: "TaskUniqueUntil" = "terminal",
    run_after: "float | timedelta | None" = None,
    scheduled_at: "datetime | None" = None,
    expires_in: "float | timedelta | None" = None,
    expires_at: "datetime | None" = None,
    metadata: "Mapping[str, Any] | None" = None,
    service: "QueueService | None" = None,
    non_retryable: "tuple[type[Exception], ...]" = (),
    decode_arguments: "bool | None" = None,
    description: "str | None" = None,
    log_level: "str | None" = None,
    log_success: "bool | None" = None,
    requeue_on_stale: "bool | None" = None,
    requeue_on_shutdown: "bool | None" = None,
    on_stale_failure: "StaleFailureHandler | None" = None,
    on_final_failure: "FinalFailureHandler | None" = None,
    sync_to_thread: "bool | None" = None,
    actor: "QueueEventActor | Callable[[], QueueEventActor] | None" = None,
    cron: "str | None" = None,
    interval: "float | timedelta | None" = None,
    timezone: "str" = "UTC",
    initial_delay: "float | timedelta" = 0,
    jitter: "float | timedelta" = 0,
    resident_only: "bool" = False,
) -> "_TaskDecorator": ...


def task(
    func_or_name: "AnyTaskCallable | str | None" = None,
    /,
    *,
    name: "str | None" = None,
    queue: "str" = "default",
    priority: "int" = 0,
    retries: "int" = 0,
    retry_backoff: "float | RetryBackoff | None" = None,
    timeout: "float | None" = None,
    execution_backend: "str | None" = None,
    execution_profile: "str | None" = None,
    key: "str | None" = None,
    unique_by: "TaskUniqueBy | None" = None,
    unique_until: "TaskUniqueUntil" = "terminal",
    run_after: "float | timedelta | None" = None,
    scheduled_at: "datetime | None" = None,
    expires_in: "float | timedelta | None" = None,
    expires_at: "datetime | None" = None,
    metadata: "Mapping[str, Any] | None" = None,
    service: "QueueService | None" = None,
    non_retryable: "tuple[type[Exception], ...]" = (),
    decode_arguments: "bool | None" = None,
    description: "str | None" = None,
    log_level: "str | None" = None,
    log_success: "bool | None" = None,
    requeue_on_stale: "bool | None" = None,
    requeue_on_shutdown: "bool | None" = None,
    on_stale_failure: "StaleFailureHandler | None" = None,
    on_final_failure: "FinalFailureHandler | None" = None,
    sync_to_thread: "bool | None" = None,
    actor: "QueueEventActor | Callable[[], QueueEventActor] | None" = None,
    cron: "str | None" = None,
    interval: "float | timedelta | None" = None,
    timezone: "str" = "UTC",
    initial_delay: "float | timedelta" = 0,
    jitter: "float | timedelta" = 0,
    resident_only: "bool" = False,
) -> "Task[Any, Any] | _TaskDecorator":
    """Register a callable as a queue task.

    Returns:
        A task wrapper when used bare, otherwise a decorator.

    Raises:
        ValueError: If both cron and interval are configured, schedule-only
            options are supplied without ``cron`` or ``interval``, or both a
            positional task/name and keyword ``name`` are passed.
        QueueConfigurationError: If ``timeout`` is not a finite positive number.
    """
    if func_or_name is not None and name is not None:
        msg = "Cannot pass both a positional task/name and the 'name' keyword argument."
        raise ValueError(msg)
    if cron is not None and interval is not None:
        msg = "Cannot specify both cron and interval"
        raise ValueError(msg)
    if (
        cron is None
        and interval is None
        and (resident_only or timezone != "UTC" or bool(initial_delay) or bool(jitter))
    ):
        msg = "Schedule options (resident_only, timezone, initial_delay, jitter) require cron or interval."
        raise ValueError(msg)

    explicit_name = name if name is not None else (func_or_name if isinstance(func_or_name, str) else None)
    schedule = (
        ScheduleConfig(
            task_name=explicit_name or "",
            cron=cron,
            initial_delay=initial_delay,
            interval=interval,
            jitter=jitter,
            timezone=timezone,
            resident_only=resident_only,
        )
        if cron is not None or interval is not None
        else None
    )

    def decorator(func: "AnyTaskCallable") -> "Task[Any, Any]":
        task_name = explicit_name or _derive_task_name(func)
        if sync_to_thread is not None and _is_async_callable(func):
            _warn_sync_to_thread_with_async_callable(func)
        task_obj: "Task[Any, Any]" = Task(
            cast("TaskCallable[..., Any]", func),
            name=task_name,
            queue=queue,
            priority=priority,
            retries=retries,
            retry_backoff=retry_backoff,
            timeout=timeout,
            execution_backend=execution_backend,
            execution_profile=execution_profile,
            key=key,
            unique_by=unique_by,
            unique_until=unique_until,
            run_after=run_after,
            scheduled_at=scheduled_at,
            expires_in=expires_in,
            expires_at=expires_at,
            metadata=metadata,
            service=service,
            non_retryable=non_retryable,
            decode_arguments=decode_arguments,
            description=description,
            log_level=log_level,
            log_success=log_success,
            requeue_on_stale=requeue_on_stale,
            requeue_on_shutdown=requeue_on_shutdown,
            on_stale_failure=on_stale_failure,
            on_final_failure=on_final_failure,
            sync_to_thread=sync_to_thread,
            actor=actor,
        )
        _task_registry[task_name] = task_obj
        if schedule is not None:
            _schedule_registry[task_name] = schedule.copy_for_task(task_name)
        else:
            _schedule_registry.pop(task_name, None)
        return task_obj

    if callable(func_or_name):
        return decorator(func_or_name)
    return cast("_TaskDecorator", decorator)


def _validate_uniqueness(*, name: "str", key: "str | None", unique_by: "object", unique_until: "object") -> "None":
    if unique_by is not None and unique_by not in {"task", "arguments"}:
        msg = f"Task {name!r} has invalid unique_by={unique_by!r}; expected 'task' or 'arguments'."
        raise ValueError(msg)
    if unique_until not in {"terminal", "forever"}:
        msg = f"Task {name!r} has invalid unique_until={unique_until!r}; expected 'terminal' or 'forever'."
        raise ValueError(msg)
    if key is not None and unique_by is not None:
        msg = (
            f"Task {name!r} configures both a key and unique_by={unique_by!r}; a configured key is already an "
            "identity, so combining it with unique_by is ambiguous. Choose exactly one."
        )
        raise ValueError(msg)
    if unique_until == "forever" and unique_by is None and key is None:
        msg = (
            f"Task {name!r} sets unique_until='forever' without any identity; forever needs a configured key or "
            "unique_by so there is an identity to retain."
        )
        raise ValueError(msg)


def _is_finite_number(value: "object") -> "TypeGuard[int | float]":
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def _validate_finite_number(name: "str", value: "object") -> "float":
    if not _is_finite_number(value):
        msg = f"{name} must be a finite number."
        raise ValueError(msg)
    return float(value)


def _validate_task_timeout(timeout: "object") -> "None":
    if isinstance(timeout, bool):
        msg = "Task timeout must not be a bool."
        raise QueueConfigurationError(msg)
    if timeout is not None and (not _is_finite_number(timeout) or timeout <= 0):
        msg = "Task timeout must be a finite positive number."
        raise QueueConfigurationError(msg)


def _validate_schedule_and_expiration_args(
    *,
    scheduled_at: "datetime | None",
    run_after: "float | timedelta | None",
    expires_at: "datetime | None",
    expires_in: "float | timedelta | None",
) -> "None":
    if scheduled_at is not None and run_after is not None:
        msg = "Cannot specify both scheduled_at and run_after."
        raise ValueError(msg)
    if expires_in is not None and expires_at is not None:
        msg = "Cannot specify both expires_in and expires_at."
        raise ValueError(msg)


def _validate_non_retryable(
    *, name: "str", non_retryable: "tuple[type[Exception], ...]"
) -> "tuple[type[Exception], ...]":
    raw_entries = cast("tuple[object, ...]", tuple(non_retryable))
    for exc_type in raw_entries:
        if not (isinstance(exc_type, type) and issubclass(exc_type, Exception)):
            msg = f"Task {name!r} non_retryable entries must be Exception subclasses; got {exc_type!r}."
            raise TypeError(msg)
    return cast("tuple[type[Exception], ...]", raw_entries)


def _derive_task_name(func: "object") -> "str":
    target = func
    while isinstance(target, partial):
        target = target.func
    name = getattr(target, "__name__", None)
    if isinstance(name, str) and name:
        return name
    return type(target).__name__


@overload
def _coerce_retry_backoff(value: "None") -> "None": ...


@overload
def _coerce_retry_backoff(value: "float | RetryBackoff") -> "RetryBackoff": ...


def _coerce_retry_backoff(value: "float | RetryBackoff | None") -> "RetryBackoff | None":
    if value is None or isinstance(value, RetryBackoff):
        return value
    return RetryBackoff(initial_delay=value)


def _coerce_interval(value: "float | timedelta | None") -> "timedelta | None":
    if value is None:
        return None
    if isinstance(value, timedelta):
        return value
    return timedelta(seconds=value)


def _get_timezone(name: "str") -> "tzinfo":
    if name in _UTC_TIMEZONE_NAMES:
        return UTC
    try:
        return zoneinfo.ZoneInfo(name)
    except zoneinfo.ZoneInfoNotFoundError as exc:
        try:
            zoneinfo.ZoneInfo("UTC")
        except zoneinfo.ZoneInfoNotFoundError:
            has_tzdb = bool(zoneinfo.available_timezones())
        else:
            has_tzdb = True
        if not has_tzdb:
            msg = (
                f"Cannot resolve timezone {name!r}: no system timezone database is available. "
                "Install the 'tzdata' package (for example, pip install tzdata)."
            )
            raise ValueError(msg) from exc
        msg = f"Invalid timezone: {name}"
        raise ValueError(msg) from exc


def _is_uniform_offset_day(day: "datetime", tz: "tzinfo") -> "bool":
    start_fold_0 = day.replace(hour=0, minute=0, fold=0)
    start_fold_1 = day.replace(hour=0, minute=0, fold=1)
    end_fold_0 = day.replace(hour=23, minute=59, fold=0)
    end_fold_1 = day.replace(hour=23, minute=59, fold=1)
    return (
        _is_valid_local_time(start_fold_0, tz)
        and start_fold_0.utcoffset() == start_fold_1.utcoffset() == end_fold_0.utcoffset() == end_fold_1.utcoffset()
    )


def _first_matching_dst_instant(
    day: "datetime", time_slots: "tuple[tuple[int, int], ...]", *, min_utc: "datetime", tz: "tzinfo"
) -> "datetime | None":
    best_utc: "datetime | None" = None
    for hour, minute in time_slots:
        for fold in (0, 1):
            proposed = day.replace(hour=hour, minute=minute, fold=fold)
            proposed_utc = proposed.astimezone(UTC)
            if proposed_utc < min_utc:
                continue
            if best_utc is not None and proposed_utc >= best_utc:
                continue
            if not _is_valid_local_time(proposed, tz):
                continue
            best_utc = proposed_utc
            if fold == 0:
                break
    return best_utc


def _first_matching_cron_instant(
    day: "datetime", time_slots: "tuple[tuple[int, int], ...]", *, min_utc: "datetime", tz: "tzinfo", is_utc: "bool"
) -> "datetime | None":
    if is_utc:
        return next(
            (proposed for hour, minute in time_slots if (proposed := day.replace(hour=hour, minute=minute)) >= min_utc),
            None,
        )
    if _is_uniform_offset_day(day, tz):
        return next(
            (
                proposed_utc
                for hour, minute in time_slots
                if (proposed_utc := day.replace(hour=hour, minute=minute, fold=0).astimezone(UTC)) >= min_utc
            ),
            None,
        )
    return _first_matching_dst_instant(day, time_slots, min_utc=min_utc, tz=tz)


def _cron_day_matches(parsed: "_ParsedCron", *, day: "int", weekday: "int") -> "bool":
    day_matches = day in parsed.days
    weekday_matches = weekday in parsed.weekdays
    if parsed.day_of_month_restricted and parsed.day_of_week_restricted:
        return day_matches or weekday_matches
    return day_matches and weekday_matches


def _resolve_exclusive_override(
    new_first: "_FirstT | None",
    new_second: "_SecondT | None",
    old_first: "_FirstT | None",
    old_second: "_SecondT | None",
    *,
    first_name: "str",
    second_name: "str",
) -> "tuple[_FirstT | None, _SecondT | None]":
    if new_first is not None and new_second is not None:
        msg = f"Cannot specify both {first_name} and {second_name}."
        raise ValueError(msg)
    if new_first is not None:
        return new_first, None
    if new_second is not None:
        return None, new_second
    return old_first, old_second


def _is_valid_local_time(value: "datetime", tz: "tzinfo") -> "bool":
    round_tripped = value.astimezone(UTC).astimezone(tz)
    return (
        round_tripped.replace(tzinfo=None) == value.replace(tzinfo=None)
        and round_tripped.fold == value.fold
        and round_tripped.utcoffset() == value.utcoffset()
    )


def _is_async_callable(value: "object") -> "bool":
    """Detect async callables the way Litestar's `is_async_callable` does.

    Extends `inspect.iscoroutinefunction()` to also detect async
    `functools.partial` objects and class instances defining `async def
    __call__`. Reimplemented here because importing `litestar.utils` pulls optional
    backend packages into the core import path.

    Returns:
        Whether calling `value` returns an awaitable.
    """
    while isinstance(value, partial):
        value = value.func
    if inspect.isclass(value):
        return False
    if inspect.iscoroutinefunction(value):
        return True
    call = getattr(value, "__call__", None)  # noqa: B004
    return callable(value) and call is not None and inspect.iscoroutinefunction(call)


def _warn_sync_to_thread_with_async_callable(source: "object", stacklevel: "int" = 3) -> "None":
    if os.getenv("LITESTAR_WARN_SYNC_TO_THREAD_WITH_ASYNC") == "0":
        return
    warnings.warn(
        f"Use of an asynchronous callable {source} with sync_to_thread; sync_to_thread has no effect on async "
        "callables, which always run on the event loop. You can disable this warning by setting "
        "LITESTAR_WARN_SYNC_TO_THREAD_WITH_ASYNC=0",
        category=QueueWarning,
        stacklevel=stacklevel,
    )


async def _run_sync_callable(
    func: "Callable[..., T]", args: "tuple[Any, ...]", kwargs: "dict[str, Any]", *, sync_executor: "Executor | None"
) -> "T":
    if sync_executor is None:
        return await asyncio.to_thread(func, *args, **kwargs)
    context = contextvars.copy_context()
    call = partial(context.run, func, *args, **kwargs)
    return await asyncio.get_running_loop().run_in_executor(sync_executor, call)


def _parse_cron_value(value: "str", names: "dict[str, int]") -> "int":
    normalized = value.upper()
    if normalized in names:
        return names[normalized]
    return int(value)


def _expand_cron_field(
    field: "str",
    *,
    minimum: "int",
    maximum: "int",
    names: "dict[str, int] | None" = None,
    normalize_sunday: "bool" = False,
    allow_question: "bool" = False,
) -> "set[int]":
    names = names or {}
    if allow_question and field == "?":
        return set(range(minimum, maximum + 1))

    values: "set[int]" = set()

    for raw_part in field.split(","):
        part = raw_part.strip()
        if not part:
            msg = "Cron fields cannot be empty"
            raise ValueError(msg)

        if "/" in part:
            range_part, step_part = part.split("/", 1)
            step = int(step_part)
            if step <= 0:
                msg = "Cron step values must be positive"
                raise ValueError(msg)
        else:
            range_part = part
            step = 1

        if range_part == "*":
            start = minimum
            end = maximum
        elif "-" in range_part:
            start_part, end_part = range_part.split("-", 1)
            start = _parse_cron_value(start_part, names)
            end = _parse_cron_value(end_part, names)
        else:
            start = _parse_cron_value(range_part, names)
            end = maximum if "/" in part else start

        if start > end:
            msg = f"Invalid cron range: {raw_part}"
            raise ValueError(msg)

        if not minimum <= start <= maximum or not minimum <= end <= maximum:
            msg = f"Cron value out of range: {raw_part}"
            raise ValueError(msg)

        values.update(range(start, end + 1, step))

    if normalize_sunday and SUNDAY_CRON_VALUE in values:
        values.remove(SUNDAY_CRON_VALUE)
        values.add(0)
    return values


def _raise_for_unsupported_cron_syntax(original: "str", expression: "str") -> "None":
    parts = expression.split()
    unsupported: "list[str]" = []
    if original == "@reboot":
        unsupported.append("@reboot")
    if len(parts) > CRON_FIELD_COUNT:
        unsupported.append("year fields")
    if any(
        len(parts) > idx and "L" in parts[idx].upper() for idx in (_CRON_DAY_OF_MONTH_INDEX, _CRON_DAY_OF_WEEK_INDEX)
    ):
        unsupported.append("L")
    if len(parts) > _CRON_DAY_OF_MONTH_INDEX and "W" in parts[_CRON_DAY_OF_MONTH_INDEX].upper():
        unsupported.append("W")
    if any("#" in part for part in parts):
        unsupported.append("#")
    if not unsupported:
        return
    unsupported_text = ", ".join(dict.fromkeys(unsupported))
    msg = (
        f"Unsupported cron syntax in {original!r}: {unsupported_text}. "
        "Use five-field POSIX cron, aliases other than @reboot, ranges, lists, steps, month/day names, or '?'."
    )
    raise ValueError(msg)


def _import_or_reload(module_name: "str", *, force_reload: "bool") -> "ModuleType":
    if force_reload and module_name in sys.modules:
        return reload(sys.modules[module_name])
    return import_module(module_name)


def _load_child_modules(module: "ModuleType", *, force_reload: "bool") -> "int":
    if not hasattr(module, "__path__"):
        return 0
    loaded = 0
    module_paths = module.__dict__["__path__"]
    for _, module_name, is_package in pkgutil.walk_packages(
        module_paths, prefix=f"{module.__name__}.", onerror=_raise_walk_packages_error
    ):
        if not force_reload and (is_package or module_name in _loaded_modules):
            continue
        _import_or_reload(module_name, force_reload=force_reload)
        _loaded_modules.add(module_name)
        loaded += 1
    return loaded


def _raise_walk_packages_error(module_name: "str") -> "NoReturn":
    msg = f"Failed to import package {module_name!r} while discovering queue tasks"
    exc = sys.exc_info()[1]
    if exc is not None:
        raise ModuleNotFoundError(msg) from exc
    raise ModuleNotFoundError(msg)
