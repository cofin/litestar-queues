import asyncio
import sys
import threading
import warnings
import zoneinfo
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from functools import partial
from importlib import import_module
from typing import Any, cast
from uuid import UUID, uuid4

import msgspec
import pytest

from litestar_queues import (
    QueueBackendCapabilities,
    QueueConfig,
    QueuedTaskRecord,
    QueueService,
    RetryBackoff,
    ScheduleConfig,
    Task,
    TaskExecutionContext,
    TaskResult,
    WorkerConfig,
    get_scheduled_tasks,
    get_task_registry,
    task,
)
from litestar_queues.events import NoopQueueEventSink, QueueEventActor, QueueEventPublisher
from litestar_queues.exceptions import QueueConfigurationError, QueueWarning
from litestar_queues.models import TaskRequest, TaskReservation
from litestar_queues.task import clear_task_registry, load_task_modules, set_default_service

pytestmark = pytest.mark.anyio


@pytest.fixture(autouse=True)
def clean_task_registry() -> "None":
    clear_task_registry()


async def test_task_decorator_registers_and_calls_async_and_sync_functions() -> "None":
    @task("math.add", queue="critical", priority=10, retries=2, timeout=5)
    async def add(left: "int", right: "int") -> "int":
        return left + right

    @task
    def uppercase(value: "str") -> "str":
        return value.upper()

    registry = get_task_registry()

    assert registry["math.add"] is add
    assert registry["uppercase"] is uppercase
    assert isinstance(add, Task)
    assert add.name == "math.add"
    assert add.queue == "critical"
    assert add.priority == 10
    assert add.retries == 2
    assert add.timeout == 5
    assert await add(2, 3) == 5
    assert await uppercase("queue") == "QUEUE"


async def test_task_execute_record_merges_extra_kwargs_into_call() -> "None":
    @task("inject.consume")
    async def consume(**kwargs: "object") -> "dict[str, object]":
        return dict(kwargs)

    record = QueuedTaskRecord(task_name="inject.consume", kwargs={"existing": "from_record"})
    context = _build_test_context(record)

    result = await consume.execute_record(
        record, task_context=context, extra_kwargs={"injected_service": "resolved", "another": 42}
    )

    assert result["existing"] == "from_record"
    assert result["injected_service"] == "resolved"
    assert result["another"] == 42


async def test_task_execute_record_injects_only_typed_context() -> "None":
    @task("inject.context")
    async def consume(**kwargs: "object") -> "dict[str, object]":
        return dict(kwargs)

    record = QueuedTaskRecord(task_name="inject.context")
    context = _build_test_context(record)

    result = await consume.execute_record(
        record, task_context=context, extra_kwargs={"injected_service": "resolved", "_task_context": "hijacked"}
    )

    assert result == {"injected_service": "resolved", "_task_context": context}


async def test_task_result_wait_returns_for_expired_record() -> "None":
    record = QueuedTaskRecord(task_name="tasks.expired_result", status="expired")
    result = TaskResult(record.id, record.task_name, service=cast("QueueService", _MissingTaskService()), record=record)

    assert await result.wait(poll_interval=0.01) is result


async def test_task_using_returns_configured_copy_without_mutating_original() -> "None":
    @task("email.send", priority=1, retries=1, requeue_on_stale=False)
    async def send_email(address: "str") -> "str":
        return address

    overridden = send_email.using(priority=20, key="email:1", queue="high", requeue_on_stale=True)

    assert overridden is not send_email
    assert overridden.name == send_email.name
    assert send_email.priority == 1
    assert send_email.queue == "default"
    assert send_email.requeue_on_stale is False
    assert overridden.priority == 20
    assert overridden.queue == "high"
    assert overridden.key == "email:1"
    assert overridden.requeue_on_stale is True
    assert send_email.metadata()["requeue_on_stale"] is False
    assert overridden.metadata()["requeue_on_stale"] is True
    assert await overridden("user@example.com") == "user@example.com"


async def test_task_decorator_and_using_set_expires_in() -> "None":
    @task("tasks.expiry_config", expires_in=30)
    async def expires_by_default() -> "str":
        return "ok"

    overridden = expires_by_default.using(expires_in=60)

    assert expires_by_default.expires_in == timedelta(seconds=30)
    assert overridden.expires_in == timedelta(seconds=60)


async def test_task_enqueue_uses_immediate_memory_service_by_default() -> "None":
    @task("tasks.double")
    async def double(value: "int") -> "int":
        return value * 2

    result = await double.enqueue(21)

    assert result.task_name == "tasks.double"
    assert result.status == "completed"
    assert result.result == 42
    assert result.error is None


async def test_queue_service_enqueue_by_name_executes_immediately_and_refreshes_result() -> "None":
    @task("tasks.greet")
    async def greet(name: "str") -> "dict[str, str]":
        return {"message": f"hello {name}"}

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="immediate")
    ) as service:
        result = await service.enqueue("tasks.greet", "Ada")
        await result.refresh()

    assert result.status == "completed"
    assert result.result == {"message": "hello Ada"}


async def test_task_result_wait_raises_when_record_disappears() -> "None":
    result = TaskResult(uuid4(), "tasks.missing", service=cast("QueueService", _MissingTaskService()))

    with pytest.raises(RuntimeError, match="no longer exists"):
        await asyncio.wait_for(result.wait(poll_interval=0.01), timeout=1.0)


async def test_task_result_wait_pushes_to_completion_events_backend_when_supported(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    sleep_calls = 0

    async def counting_sleep(delay: "float") -> "None":
        nonlocal sleep_calls
        del delay
        sleep_calls += 1

    monkeypatch.setattr(asyncio, "sleep", counting_sleep)
    backend = _CompletionSpyBackend(supports=True)
    running = QueuedTaskRecord(task_name="tasks.spy", status="running")
    completed = QueuedTaskRecord(id=running.id, task_name="tasks.spy", status="completed")
    service = _ScriptedTaskService(backend, [running, completed])
    result = TaskResult(running.id, "tasks.spy", service=cast("QueueService", service), record=running)

    awaited = await result.wait(timeout=1.0, poll_interval=0.01)

    assert awaited.status == "completed"
    assert backend.wait_for_completion_calls == 1
    assert sleep_calls == 0


async def test_task_result_wait_polls_when_completion_events_unsupported(monkeypatch: "pytest.MonkeyPatch") -> "None":
    sleep_calls = 0

    async def counting_sleep(delay: "float") -> "None":
        nonlocal sleep_calls
        del delay
        sleep_calls += 1

    monkeypatch.setattr(asyncio, "sleep", counting_sleep)
    backend = _CompletionSpyBackend(supports=False)
    running = QueuedTaskRecord(task_name="tasks.spy", status="running")
    completed = QueuedTaskRecord(id=running.id, task_name="tasks.spy", status="completed")
    service = _ScriptedTaskService(backend, [running, completed])
    result = TaskResult(running.id, "tasks.spy", service=cast("QueueService", service), record=running)

    awaited = await result.wait(timeout=1.0, poll_interval=0.01)

    assert awaited.status == "completed"
    assert backend.wait_for_completion_calls == 0
    assert sleep_calls == 1


async def test_schedule_config_supports_interval_and_basic_cron_next_run() -> "None":
    interval = ScheduleConfig(task_name="tasks.interval", interval=timedelta(minutes=5))
    base = datetime(2026, 5, 3, 12, 0, tzinfo=UTC)

    cron = ScheduleConfig(task_name="tasks.daily", cron="30 2 * * *")

    assert interval.get_next_run(base) == datetime(2026, 5, 3, 12, 5, tzinfo=UTC)
    assert cron.get_next_run(base) == datetime(2026, 5, 4, 2, 30, tzinfo=UTC)


@pytest.mark.parametrize(
    ("cron", "expected"),
    [
        ("@hourly", datetime(2026, 5, 3, 13, 0, tzinfo=UTC)),
        ("@daily", datetime(2026, 5, 4, 0, 0, tzinfo=UTC)),
        ("@midnight", datetime(2026, 5, 4, 0, 0, tzinfo=UTC)),
        ("@weekly", datetime(2026, 5, 10, 0, 0, tzinfo=UTC)),
        ("@monthly", datetime(2026, 6, 1, 0, 0, tzinfo=UTC)),
        ("@yearly", datetime(2027, 1, 1, 0, 0, tzinfo=UTC)),
        ("@annually", datetime(2027, 1, 1, 0, 0, tzinfo=UTC)),
    ],
)
async def test_schedule_config_supports_cron_aliases(cron: "str", expected: "datetime") -> "None":
    schedule = ScheduleConfig(task_name=f"tasks.{cron.removeprefix('@')}", cron=cron)

    assert schedule.get_next_run(datetime(2026, 5, 3, 12, 34, tzinfo=UTC)) == expected


async def test_schedule_config_supports_cron_names_ranges_lists_steps_and_sunday_aliases() -> "None":
    business_hours = ScheduleConfig(task_name="tasks.business_hours", cron="*/15 9-17 * JAN,MAR MON-FRI")
    sunday_zero = ScheduleConfig(task_name="tasks.sunday_zero", cron="0 0 * * 0")
    sunday_seven = ScheduleConfig(task_name="tasks.sunday_seven", cron="0 0 * * 7")

    assert business_hours.get_next_run(datetime(2026, 1, 1, 8, 59, tzinfo=UTC)) == datetime(
        2026, 1, 1, 9, 0, tzinfo=UTC
    )
    assert sunday_zero.get_next_run(datetime(2026, 5, 2, 23, 59, tzinfo=UTC)) == datetime(2026, 5, 3, 0, 0, tzinfo=UTC)
    assert sunday_seven.get_next_run(datetime(2026, 5, 2, 23, 59, tzinfo=UTC)) == datetime(2026, 5, 3, 0, 0, tzinfo=UTC)


async def test_schedule_config_supports_question_mark_and_posix_day_matching() -> "None":
    monday_only = ScheduleConfig(task_name="tasks.monday_only", cron="0 0 ? * MON")
    first_of_month_or_monday = ScheduleConfig(task_name="tasks.dom_or_dow", cron="0 0 1 * MON")

    assert monday_only.get_next_run(datetime(2026, 5, 3, 12, 0, tzinfo=UTC)) == datetime(2026, 5, 4, 0, 0, tzinfo=UTC)
    assert first_of_month_or_monday.get_next_run(datetime(2026, 5, 3, 12, 0, tzinfo=UTC)) == datetime(
        2026, 5, 4, 0, 0, tzinfo=UTC
    )


async def test_schedule_config_searches_far_enough_for_leap_day_cron() -> "None":
    schedule = ScheduleConfig(task_name="tasks.leap_day", cron="0 0 29 2 *")

    assert schedule.get_next_run(datetime(2026, 3, 1, 0, 0, tzinfo=UTC)) == datetime(2028, 2, 29, 0, 0, tzinfo=UTC)


async def test_schedule_config_skips_nonexistent_local_cron_times() -> "None":
    schedule = ScheduleConfig(task_name="tasks.dst_gap", cron="30 2 * * *", timezone="America/New_York")

    assert schedule.get_next_run(datetime(2026, 3, 7, 12, 0, tzinfo=UTC)) == datetime(2026, 3, 9, 6, 30, tzinfo=UTC)


async def test_schedule_config_returns_cron_runs_in_utc_from_configured_timezone() -> "None":
    schedule = ScheduleConfig(task_name="tasks.local_time", cron="0 3 * * *", timezone="America/New_York")

    assert schedule.get_next_run(datetime(2026, 1, 1, 7, 59, tzinfo=UTC)) == datetime(2026, 1, 1, 8, 0, tzinfo=UTC)


async def test_schedule_config_applies_deterministic_jitter_to_cron(monkeypatch: "pytest.MonkeyPatch") -> "None":
    class FixedRandom:
        def uniform(self, _lower: "float", _upper: "float") -> "float":
            return 2.5

    task_module = import_module("litestar_queues.task")
    monkeypatch.setattr(task_module, "_RANDOM", FixedRandom())
    schedule = ScheduleConfig(task_name="tasks.jittered_cron", cron="0 0 * * *", jitter=10)

    assert schedule.get_next_run(datetime(2026, 5, 3, 12, 0, tzinfo=UTC)) == datetime(
        2026, 5, 4, 0, 0, 2, 500000, tzinfo=UTC
    )


@pytest.mark.parametrize("cron", ["0 0 1,,2 * *", "0 0 * * FRI-MON", "*/0 * * * *", "0 0 ? * ?"])
async def test_schedule_config_rejects_unsupported_or_invalid_cron_syntax(cron: "str") -> "None":
    with pytest.raises(ValueError, match="Invalid cron expression"):
        ScheduleConfig(task_name="tasks.invalid_cron", cron=cron)


@pytest.mark.parametrize("cron", ["0 0 L * *", "0 0 15W * *", "0 0 * * MON#2", "0 0 * * * 2027", "@reboot"])
async def test_schedule_config_rejects_unsupported_cron_syntax_with_documented_reason(cron: "str") -> "None":
    with pytest.raises(ValueError, match="Unsupported cron syntax"):
        ScheduleConfig(task_name="tasks.unsupported_cron", cron=cron)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"interval": 0},
        {"interval": timedelta(seconds=0)},
        {"interval": -1},
        {"interval": 60, "initial_delay": -1},
        {"interval": 60, "jitter": -1},
        {"cron": "0 0 * * *", "timezone": "Not/AZone"},
    ],
)
async def test_schedule_config_rejects_invalid_schedule_values(kwargs: "dict[str, Any]") -> "None":
    with pytest.raises(ValueError):
        ScheduleConfig(task_name="tasks.invalid_values", **kwargs)


async def test_task_decorator_registers_interval_schedule() -> "None":
    @task("tasks.scheduled", interval=60)
    async def scheduled() -> "str":
        return "ok"

    schedules = get_scheduled_tasks()

    assert "tasks.scheduled" in schedules
    assert schedules["tasks.scheduled"].interval == timedelta(seconds=60)


class _MissingTaskService:
    def get_queue_backend(self) -> "_CompletionSpyBackend":
        return _CompletionSpyBackend(supports=False)

    async def get_task(self, task_id: "object") -> "None":
        del task_id
        return None


class _CompletionSpyBackend:
    def __init__(self, *, supports: "bool") -> "None":
        self._supports = supports
        self.wait_for_completion_calls = 0

    @property
    def capabilities(self) -> "QueueBackendCapabilities":
        return QueueBackendCapabilities(supports_completion_events=self._supports)

    async def wait_for_completion(self, task_id: "UUID", *, timeout: "float | None" = None) -> "bool":
        del task_id, timeout
        self.wait_for_completion_calls += 1
        return False


class _ScriptedTaskService:
    def __init__(self, backend: "_CompletionSpyBackend", records: "list[QueuedTaskRecord]") -> "None":
        self._backend = backend
        self._records = records

    def get_queue_backend(self) -> "_CompletionSpyBackend":
        return self._backend

    async def get_task(self, task_id: "object") -> "QueuedTaskRecord | None":
        del task_id
        return self._records.pop(0) if self._records else None


def _build_test_context(record: "QueuedTaskRecord") -> "TaskExecutionContext":
    return TaskExecutionContext(
        task_id=str(record.id),
        task_name=record.task_name,
        queue=record.queue,
        worker_id=None,
        execution_backend=record.execution_backend,
        execution_profile=record.execution_profile,
        attempt=record.retry_count + 1,
        event_publisher=QueueEventPublisher(NoopQueueEventSink()),
    )


async def test_direct_call_offloads_a_sync_task_to_a_worker_thread() -> "None":
    observed: "list[int]" = []

    @task("tasks.direct_sync_offload")
    def sync_task(value: "str") -> "str":
        observed.append(threading.get_ident())
        return value.upper()

    assert await sync_task("done") == "DONE"
    assert observed == [observed[0]]
    assert observed[0] != threading.get_ident()


async def test_direct_call_keeps_an_async_task_on_the_event_loop_thread() -> "None":
    observed: "list[int]" = []

    @task("tasks.direct_async_inline")
    async def async_task() -> "str":
        observed.append(threading.get_ident())
        return "ok"

    assert await async_task() == "ok"
    assert observed == [threading.get_ident()]


async def test_direct_call_propagates_sync_task_exceptions() -> "None":
    @task("tasks.direct_sync_raises")
    def sync_task() -> "None":
        message = "sync task failed"
        raise ValueError(message)

    with pytest.raises(ValueError, match="sync task failed"):
        await sync_task()


async def test_sync_to_thread_false_runs_a_sync_task_inline_on_the_event_loop() -> "None":
    observed: "list[int]" = []

    @task("tasks.sync_inline_opt_in", sync_to_thread=False)
    def sync_task() -> "str":
        observed.append(threading.get_ident())
        return "inline"

    assert await sync_task() == "inline"
    assert observed == [threading.get_ident()]


async def test_sync_to_thread_true_runs_a_sync_task_in_a_worker_thread() -> "None":
    observed: "list[int]" = []

    @task("tasks.sync_thread_opt_in", sync_to_thread=True)
    def sync_task() -> "str":
        observed.append(threading.get_ident())
        return "threaded"

    assert await sync_task() == "threaded"
    assert observed[0] != threading.get_ident()


async def test_sync_to_thread_false_is_honoured_by_execute_record() -> "None":
    observed: "list[int]" = []

    @task("tasks.sync_inline_record", sync_to_thread=False)
    def sync_task() -> "str":
        observed.append(threading.get_ident())
        return "inline"

    record = QueuedTaskRecord(task_name="tasks.sync_inline_record")

    assert await sync_task.execute_record(record) == "inline"
    assert observed == [threading.get_ident()]


def test_sync_to_thread_with_an_async_task_warns_that_it_has_no_effect() -> "None":
    with pytest.warns(QueueWarning, match="no effect on async"):

        @task("tasks.async_with_sync_to_thread", sync_to_thread=True)
        async def async_task() -> "None":
            return None


def test_sync_to_thread_with_an_async_task_warning_is_suppressible(monkeypatch: "pytest.MonkeyPatch") -> "None":
    monkeypatch.setenv("LITESTAR_WARN_SYNC_TO_THREAD_WITH_ASYNC", "0")

    with warnings.catch_warnings():
        warnings.simplefilter("error")

        @task("tasks.async_sync_to_thread_quiet", sync_to_thread=True)
        async def async_task() -> "None":
            return None


def test_implicit_sync_task_does_not_warn() -> "None":
    with warnings.catch_warnings():
        warnings.simplefilter("error")

        @task("tasks.implicit_sync_quiet")
        def sync_task() -> "None":
            return None


async def test_async_callable_instance_is_detected_and_not_offloaded() -> "None":
    observed: "list[int]" = []

    class AsyncHandler:
        async def __call__(self) -> "str":
            observed.append(threading.get_ident())
            return "async-instance"

    handler = task("tasks.async_callable_instance")(AsyncHandler())

    assert await handler() == "async-instance"
    assert observed == [threading.get_ident()]


async def test_using_preserves_sync_to_thread() -> "None":
    @task("tasks.sync_to_thread_using", sync_to_thread=False)
    def sync_task() -> "str":
        return "value"

    assert sync_task.sync_to_thread is False
    assert sync_task.using(priority=5).sync_to_thread is False


def test_retry_backoff_is_normalized_into_task_metadata_and_using() -> None:
    policy = RetryBackoff(initial_delay=1.0, multiplier=2.0, max_delay=30.0)

    @task("tasks.retry_policy", retries=4, retry_backoff=policy)
    async def retry_policy() -> None:
        return None

    assert retry_policy.retry_backoff == policy
    assert retry_policy.metadata()["retry_backoff"] == {"initial_delay": 1.0, "multiplier": 2.0, "max_delay": 30.0}
    assert retry_policy.using(retry_backoff=5.0).retry_backoff == RetryBackoff(initial_delay=5.0)


@pytest.mark.parametrize(
    "kwargs",
    [{"initial_delay": -1.0}, {"initial_delay": 1.0, "multiplier": 0.5}, {"initial_delay": 2.0, "max_delay": 1.0}],
)
def test_retry_backoff_rejects_invalid_policy(kwargs: dict[str, float]) -> None:
    with pytest.raises(ValueError, match="RetryBackoff"):
        RetryBackoff(**kwargs)


def test_task_on_final_failure_is_preserved_and_overridden_by_using() -> "None":
    def first_handler(record: "QueuedTaskRecord", exc: "BaseException") -> "None":
        del record, exc

    async def second_handler(record: "QueuedTaskRecord", exc: "BaseException") -> "None":
        del record, exc

    @task("tasks.final_failure_contract", on_final_failure=first_handler)
    async def sample_task() -> "None":
        return None

    preserved = sample_task.using(priority=5)
    overridden = sample_task.using(on_final_failure=second_handler)

    assert sample_task.on_final_failure is first_handler
    assert preserved.on_final_failure is first_handler
    assert overridden.on_final_failure is second_handler


def test_schedule_config_resident_only_metadata_and_copy() -> "None":
    @task("tasks.resident_schedule", interval=60, resident_only=True)
    async def resident_task() -> "None":
        return None

    @task("tasks.shared_schedule", interval=60)
    async def shared_task() -> "None":
        return None

    resident_schedule = get_scheduled_tasks()["tasks.resident_schedule"]
    shared_schedule = get_scheduled_tasks()["tasks.shared_schedule"]
    copied = resident_schedule.copy_for_task("tasks.resident_copy")

    assert resident_schedule.resident_only is True
    assert resident_schedule.as_metadata()["resident_only"] is True
    assert shared_schedule.resident_only is False
    assert "resident_only" not in shared_schedule.as_metadata()
    assert copied.resident_only is True
    assert copied.task_name == "tasks.resident_copy"


@pytest.mark.parametrize("invalid_value", ["yes", 1, None])
def test_schedule_config_rejects_non_bool_resident_only(invalid_value: "object") -> "None":
    with pytest.raises(TypeError, match="resident_only"):
        ScheduleConfig(task_name="tasks.invalid_resident", interval=10, resident_only=cast("bool", invalid_value))


@pytest.mark.parametrize("tz_name", ["UTC", "Etc/UTC"])
def test_get_timezone_returns_utc_singleton_for_canonical_utc_names(tz_name: "str") -> "None":
    task_module = import_module("litestar_queues.task")

    assert task_module._get_timezone(tz_name) is UTC


@pytest.mark.parametrize("tz_name", ["utc", "Z"])
def test_get_timezone_does_not_fast_path_noncanonical_utc_names(
    monkeypatch: "pytest.MonkeyPatch", tz_name: "str"
) -> "None":
    task_module = import_module("litestar_queues.task")

    def strict_zone(name: "str") -> "Any":
        if name == "UTC":
            return UTC
        raise zoneinfo.ZoneInfoNotFoundError(name)

    monkeypatch.setattr(zoneinfo, "ZoneInfo", strict_zone)

    with pytest.raises(ValueError, match="Invalid timezone"):
        task_module._get_timezone(tz_name)


def test_get_timezone_reports_missing_tzdata_database(monkeypatch: "pytest.MonkeyPatch") -> "None":
    task_module = import_module("litestar_queues.task")

    def missing_zone(name: "str") -> "None":
        raise zoneinfo.ZoneInfoNotFoundError(name)

    monkeypatch.setattr(zoneinfo, "ZoneInfo", missing_zone)
    monkeypatch.setattr(zoneinfo, "available_timezones", set)

    with pytest.raises(ValueError, match="tzdata"):
        task_module._get_timezone("America/New_York")


@pytest.mark.parametrize(
    ("cron", "expected_month", "expected_weekday"),
    [("0 0 * JUL *", 7, None), ("0 0 * JUN-JUL *", 6, None), ("0 0 * * WED", None, 2), ("0 0 * * MON-WED", None, 0)],
)
def test_schedule_config_accepts_month_and_weekday_names_containing_l_or_w(
    cron: "str", expected_month: "int | None", expected_weekday: "int | None"
) -> "None":
    schedule = ScheduleConfig(task_name="tasks.names", cron=cron)

    next_run = schedule.get_next_run(datetime(2026, 1, 1, 0, 0, tzinfo=UTC))
    assert next_run.tzinfo is UTC
    if expected_month is not None:
        assert next_run.month == expected_month
    if expected_weekday is not None:
        assert next_run.weekday() == expected_weekday


@pytest.mark.parametrize("cron", ["0 0 * * 5L", "0 0 * * FRIL", "0 0 LW * *"])
def test_schedule_config_rejects_day_of_week_l_and_day_of_month_lw(cron: "str") -> "None":
    with pytest.raises(ValueError, match="Unsupported cron syntax"):
        ScheduleConfig(task_name="tasks.bad_modifier", cron=cron)


@pytest.mark.parametrize(
    ("after", "expected"),
    [
        (datetime(2026, 11, 1, 5, 45, tzinfo=UTC), datetime(2026, 11, 1, 6, 0, tzinfo=UTC)),
        (datetime(2026, 11, 1, 6, 30, tzinfo=UTC), datetime(2026, 11, 1, 6, 45, tzinfo=UTC)),
        (datetime(2026, 11, 1, 5, 30, tzinfo=UTC), datetime(2026, 11, 1, 5, 45, tzinfo=UTC)),
    ],
)
def test_schedule_config_handles_dst_fall_back_in_utc(after: "datetime", expected: "datetime") -> "None":
    schedule = ScheduleConfig(task_name="tasks.dst_fallback", cron="*/15 * * * *", timezone="America/New_York")

    assert schedule.get_next_run(after) == expected


def test_schedule_config_copy_for_task_reuses_self_and_parsed_cron(monkeypatch: "pytest.MonkeyPatch") -> "None":
    schedule = ScheduleConfig(task_name="tasks.cron", cron="*/15 9-17 * JUL MON-WED")
    assert schedule.copy_for_task("tasks.cron") is schedule

    def fail_parse(self: "ScheduleConfig") -> "None":
        msg = "should not re-parse cron"
        raise AssertionError(msg)

    monkeypatch.setattr(ScheduleConfig, "_parse_cron", fail_parse)
    copied = schedule.copy_for_task("tasks.cron_copy")

    assert copied is not schedule
    assert copied.task_name == "tasks.cron_copy"
    assert copied._parsed_cron is schedule._parsed_cron


def test_reregistering_task_without_schedule_clears_stale_schedule() -> "None":
    @task("tasks.rescheduled", interval=30)
    async def first() -> "None":
        return None

    assert "tasks.rescheduled" in get_scheduled_tasks()

    @task("tasks.rescheduled")
    async def second() -> "None":
        return None

    assert get_task_registry()["tasks.rescheduled"] is second
    assert "tasks.rescheduled" not in get_scheduled_tasks()


def test_task_keyword_name_and_conflict_validation() -> "None":
    @task(name="tasks.keyword_name")
    async def fn() -> "str":
        return "ok"

    assert fn.name == "tasks.keyword_name"
    assert get_task_registry()["tasks.keyword_name"] is fn

    with pytest.raises(ValueError, match="Cannot pass both"):
        task("tasks.pos_name", name="tasks.kw_name")


def test_task_derives_safe_names_and_copies_wrapper_metadata() -> "None":
    def base(a: "int", b: "int") -> "int":
        """Add two integers."""
        return a + b

    class CallableObject:
        """Callable doc."""

        def __call__(self, value: "str") -> "str":
            return value

    partial_task = task(partial(base, 1))
    instance_task = task(CallableObject())

    assert partial_task.name == "base"
    assert partial_task.__name__ == "base"
    assert partial_task.__qualname__ == "base"
    assert partial_task.__wrapped__ is partial_task.function
    assert instance_task.name == "CallableObject"
    assert instance_task.__name__ == "CallableObject"
    assert instance_task.__doc__ == "Callable doc."


def test_is_async_callable_returns_false_for_class_with_async_dunder_call() -> "None":
    task_module = import_module("litestar_queues.task")

    class AsyncCallableClass:
        async def __call__(self) -> "str":
            return "nope"

    assert task_module._is_async_callable(AsyncCallableClass) is False
    assert task_module._is_async_callable(AsyncCallableClass()) is True


def test_accepts_task_context_ignores_positional_only_parameter() -> "None":
    @task("tasks.pos_only_ctx")
    async def handler(_task_context: "object", /, value: "int") -> "int":
        return value

    assert handler._accepts_task_context() is False


def test_retry_backoff_jitter_overflow_and_validation(monkeypatch: "pytest.MonkeyPatch") -> "None":
    class FixedRandom:
        def uniform(self, _lower: "float", upper: "float") -> "float":
            return upper

    task_module = import_module("litestar_queues.task")
    monkeypatch.setattr(task_module, "_RANDOM", FixedRandom())

    no_jitter = RetryBackoff(initial_delay=2.0, multiplier=2.0, max_delay=10.0)
    assert "jitter" not in no_jitter.as_metadata()

    with_jitter = RetryBackoff(initial_delay=2.0, multiplier=10.0, max_delay=5.0, jitter=4.0)
    assert with_jitter.as_metadata()["jitter"] == 4.0
    assert with_jitter.delay_for(0) == 5.0
    assert with_jitter.delay_for(1000) == 5.0

    unbounded_jitter = RetryBackoff(initial_delay=1.0, multiplier=2.0, jitter=0.5)
    assert unbounded_jitter.delay_for(1) == 2.5


@pytest.mark.parametrize(
    "kwargs",
    [
        {"initial_delay": True},
        {"initial_delay": float("nan")},
        {"initial_delay": float("inf")},
        {"initial_delay": 1.0, "multiplier": False},
        {"initial_delay": 1.0, "multiplier": float("inf")},
        {"initial_delay": 1.0, "max_delay": True},
        {"initial_delay": 1.0, "max_delay": float("inf")},
        {"initial_delay": 1.0, "jitter": -0.1},
        {"initial_delay": 1.0, "jitter": True},
        {"initial_delay": 1.0, "jitter": float("nan")},
    ],
)
def test_retry_backoff_rejects_bool_non_finite_and_negative_jitter(kwargs: "dict[str, Any]") -> "None":
    with pytest.raises(ValueError, match="RetryBackoff"):
        RetryBackoff(**kwargs)


async def test_task_new_attributes_preserved_by_using_and_service_enqueue() -> "None":
    actor = QueueEventActor(type="user", id="u-1")
    scheduled_at = datetime.now(UTC) - timedelta(seconds=1)
    expires_at = datetime.now(UTC) + timedelta(hours=1)

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="immediate")
    ) as service:

        @task(
            "tasks.full_opts",
            actor=actor,
            scheduled_at=scheduled_at,
            expires_at=expires_at,
            metadata={"tenant": "acme"},
            service=service,
            non_retryable=(ValueError,),
            decode_arguments=False,
        )
        async def full_opts(value: "int") -> "int":
            return value + 1

        copied = full_opts.using(priority=5, metadata={"request": "r-1"})

        assert copied.actor is actor
        assert copied.scheduled_at == scheduled_at
        assert copied.expires_at == expires_at
        assert copied.metadata() == {"tenant": "acme", "request": "r-1"}
        assert copied.metadata({"override": 1})["tenant"] == "acme"
        assert copied.service is service
        assert copied.non_retryable == (ValueError,)
        assert copied.decode_arguments is False

        result = await copied.enqueue(41)
        assert result.result == 42

        by_run_after = full_opts.using(run_after=15, expires_in=30)
        assert by_run_after.scheduled_at is None
        assert by_run_after.run_after == timedelta(seconds=15)
        assert by_run_after.expires_at is None
        assert by_run_after.expires_in == timedelta(seconds=30)

        with pytest.raises(ValueError, match="both scheduled_at and run_after"):
            full_opts.using(scheduled_at=scheduled_at, run_after=5)
        with pytest.raises(ValueError, match="both expires_in and expires_at"):
            full_opts.using(expires_at=expires_at, expires_in=5)
        with pytest.raises(QueueConfigurationError, match="bool"):
            task("tasks.bool_timeout", timeout=cast("float", True))(lambda: None)
        with pytest.raises(ValueError, match="RetryBackoff"):
            task("tasks.bool_backoff", retry_backoff=cast("float", True))(lambda: None)


def test_task_rejects_invalid_non_retryable_entries() -> "None":
    with pytest.raises(TypeError, match="Exception subclasses"):

        @task("tasks.bad_non_retryable", non_retryable=cast("tuple[type[Exception], ...]", (BaseException,)))
        async def bad() -> "None":
            return None


async def test_task_result_helpers_is_terminal_result_as_and_cancel() -> "None":
    class Payload(msgspec.Struct):
        count: int

    pending = QueuedTaskRecord(task_name="tasks.pending", status="pending")
    completed = QueuedTaskRecord(task_name="tasks.done", status="completed", result={"count": 7})

    assert TaskResult(pending.id, pending.task_name, record=pending).is_terminal is False
    done_result: "TaskResult[dict[str, int]]" = TaskResult(completed.id, completed.task_name, record=completed)
    assert done_result.is_terminal is True
    assert done_result.result_as(Payload) == Payload(count=7)

    with pytest.raises(RuntimeError, match="QueueService"):
        await TaskResult(pending.id, pending.task_name, record=pending).cancel()

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:

        @task("tasks.cancellable")
        async def cancellable() -> "str":
            return "ok"

        enqueued = await service.enqueue(cancellable)
        assert await enqueued.cancel() is True
        assert enqueued.status == "cancelled"
        assert enqueued.is_terminal is True


@pytest.mark.parametrize("bad_interval", [True, False, 0, -0.5, float("inf"), float("nan"), "fast", None])
async def test_task_result_wait_rejects_invalid_poll_interval(bad_interval: "Any") -> "None":
    record = QueuedTaskRecord(task_name="tasks.bad_poll", status="completed")
    result = TaskResult(record.id, record.task_name, record=record)

    with pytest.raises(ValueError, match="poll_interval"):
        await result.wait(poll_interval=bad_interval)


@pytest.mark.parametrize("bad_timeout", [-1.0, -0.01, float("inf"), float("nan")])
async def test_task_result_wait_rejects_negative_or_non_finite_timeout(bad_timeout: "float") -> "None":
    record = QueuedTaskRecord(task_name="tasks.bad_timeout", status="completed")
    result = TaskResult(record.id, record.task_name, record=record)

    with pytest.raises(ValueError, match="timeout"):
        await result.wait(timeout=bad_timeout)


async def test_task_result_wait_uses_longer_timeout_for_durable_push_backend() -> "None":
    recorded_timeouts: "list[float | None]" = []

    class DurableSpyBackend:
        @property
        def capabilities(self) -> "QueueBackendCapabilities":
            return QueueBackendCapabilities(supports_completion_events=True, wakeups_durable=True)

        async def wait_for_completion(self, task_id: "UUID", *, timeout: "float | None" = None) -> "bool":
            del task_id
            recorded_timeouts.append(timeout)
            return True

    running = QueuedTaskRecord(task_name="tasks.durable_spy", status="running")
    completed = QueuedTaskRecord(id=running.id, task_name="tasks.durable_spy", status="completed")
    service = _ScriptedTaskService(cast("_CompletionSpyBackend", DurableSpyBackend()), [running, completed])
    result = TaskResult(running.id, "tasks.durable_spy", service=cast("QueueService", service), record=running)

    await result.wait(poll_interval=0.01)

    assert recorded_timeouts == [5.0]


def test_models_normalize_naive_timestamps_to_utc() -> "None":
    naive = datetime(2026, 5, 3, 12, 0, tzinfo=UTC).replace(tzinfo=None)
    record = QueuedTaskRecord(task_name="tasks.ts", started_at=naive, completed_at=naive, heartbeat_at=naive)
    reservation = TaskReservation(key="k", task_id=record.id, task_name="tasks.ts", created_at=naive)
    request = TaskRequest(task_name="tasks.ts", scheduled_at=naive, expires_at=naive)

    assert record.started_at is not None and record.started_at.tzinfo is UTC
    assert record.completed_at is not None and record.completed_at.tzinfo is UTC
    assert record.heartbeat_at is not None and record.heartbeat_at.tzinfo is UTC
    assert reservation.created_at.tzinfo is UTC
    assert request.scheduled_at is not None and request.scheduled_at.tzinfo is UTC
    assert request.expires_at is not None and request.expires_at.tzinfo is UTC


async def test_task_enqueue_routes_payload_params_before_enqueue_options() -> "None":
    @task("routing.takes_key")
    async def takes_key(key: "str", description: "str") -> "dict[str, str]":
        return {"key": key, "description": description}

    @task("routing.takes_task")
    async def takes_task(task: "str") -> "str":
        return task

    @task("routing.pos_only")
    async def pos_only(key: "str", /) -> "str":
        return key

    @task("routing.var_kw")
    async def var_kw(key: "str", **kwargs: "Any") -> "dict[str, Any]":
        kwargs.pop("_task_context", None)
        return {"key": key, **kwargs}

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="immediate")
    ) as service:
        set_default_service(service)
        key_res = await takes_key.enqueue(key="payload-key", description="payload-desc", queue="custom-q")
        task_res = await takes_task.enqueue(task="payload-task")
        pos_res = await pos_only.enqueue("pos-val", key="dedup-key")
        var_res = await var_kw.enqueue(key="kw-key", queue="kw-q", extra="ok")
        using_res = await takes_key.using(key="dedup-via-using").enqueue(key="payload-k2", description="d2")

    assert key_res.result == {"key": "payload-key", "description": "payload-desc"}
    assert key_res.record is not None and key_res.record.queue == "custom-q"
    assert key_res.record.key is None
    assert task_res.result == "payload-task"
    assert pos_res.result == "pos-val"
    assert pos_res.record is not None and pos_res.record.key == "dedup-key"
    assert var_res.result == {"key": "kw-key", "extra": "ok"}
    assert var_res.record is not None and var_res.record.queue == "kw-q"
    assert using_res.result == {"key": "payload-k2", "description": "d2"}
    assert using_res.record is not None and using_res.record.key == "dedup-via-using"


async def test_task_enqueue_prefers_bound_service_over_default_service() -> "None":
    @task("routing.service_precedence")
    async def sample() -> "str":
        return "ok"

    async with (
        QueueService(
            QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
        ) as default_service,
        QueueService(
            QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
        ) as bound_service,
    ):
        set_default_service(default_service)
        result = await sample.using(service=bound_service).enqueue()
        assert await bound_service.get_task(result.id) is not None
        assert await default_service.get_task(result.id) is None


def test_load_task_modules_accepts_arbitrary_sequence(tmp_path: "Any", monkeypatch: "pytest.MonkeyPatch") -> "None":
    module_name = "seq_loaded_task_mod"
    (tmp_path / f"{module_name}.py").write_text(
        "from litestar_queues import task\n\n@task('seq.loaded')\nasync def loaded() -> str:\n    return 'ok'\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))

    class _ModuleSeq(Sequence[str]):
        def __init__(self, items: "list[str]") -> "None":
            self._items = items

        def __getitem__(self, index: "Any") -> "Any":
            return self._items[index]

        def __len__(self) -> "int":
            return len(self._items)

    try:
        assert load_task_modules(_ModuleSeq([module_name])) == 1
        assert "seq.loaded" in get_task_registry()
    finally:
        sys.modules.pop(module_name, None)


@pytest.mark.parametrize("bad_timeout", [0, -1.0, float("nan"), float("inf")])
def test_task_rejects_non_positive_or_non_finite_timeout(bad_timeout: "float") -> "None":
    with pytest.raises(QueueConfigurationError, match="finite positive"):

        @task("tests.bad_timeout", timeout=bad_timeout)
        async def _fn() -> "None":
            return None


@pytest.mark.parametrize(
    "schedule_kwargs", [{"resident_only": True}, {"timezone": "America/New_York"}, {"initial_delay": 5}, {"jitter": 1}]
)
def test_task_rejects_schedule_only_options_without_cron_or_interval(schedule_kwargs: "dict[str, Any]") -> "None":
    with pytest.raises(ValueError, match=r"cron.*interval"):

        @task("tests.schedule_only_opt", **schedule_kwargs)
        async def _fn() -> "None":
            return None
