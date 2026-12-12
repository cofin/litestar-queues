import asyncio
import threading
import warnings
from datetime import UTC, datetime, timedelta
from importlib import import_module
from typing import Any, cast
from uuid import UUID, uuid4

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
from litestar_queues.events import NoopQueueEventSink, QueueEventPublisher
from litestar_queues.exceptions import QueueWarning
from litestar_queues.task import clear_task_registry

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

    assert await result.wait(poll_interval=0) is result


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
        await asyncio.wait_for(result.wait(poll_interval=0), timeout=1.0)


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
