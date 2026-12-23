"""Unit tests for Cloud Run execution backend lifecycle, config, reconcile, and repair."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import AsyncMock, create_autospec
from uuid import uuid4

import pytest

from litestar_queues import QueueConfig, QueueMaintenanceConfig, QueueService, WorkerConfig
from litestar_queues.backends.base import EXTERNAL_DISPATCH_RESERVATION_PREFIX
from litestar_queues.backends.memory import InMemoryQueueBackend
from litestar_queues.events import EventDeliveryConfig, InMemoryQueueEventSink, QueueEventsConfig
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.execution.base import DispatchRepairResult
from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig
from litestar_queues.execution.cloudrun import backend as backend_module
from litestar_queues.execution.cloudrun.backend import _is_not_found_error
from litestar_queues.execution.cloudtasks import CloudTasksExecutionBackend, CloudTasksExecutionConfig
from litestar_queues.maintenance import QueueMaintenanceService
from litestar_queues.models import QueuedTaskRecord
from litestar_queues.task import RetryBackoff, ScheduleConfig, clear_task_registry, task
from tests.integration.execution.cloudrun.helpers import FakeCloudRunExecution, FakeExecutionsClient, FakeJobsClient
from tests.unit.execution.cloudtasks._fakes import FakeCloudTasksClient

if TYPE_CHECKING:
    from litestar_queues.execution.cloudrun.typing import CloudRunExecutionsClient, CloudRunJobsClient

pytestmark = pytest.mark.anyio


@pytest.fixture(autouse=True)
def _clean_registry() -> "None":
    clear_task_registry()


def _cloudtasks_config() -> "CloudTasksExecutionConfig":
    return CloudTasksExecutionConfig(
        project_id="example-project",
        location="us-central1",
        queue_id="queue-consumer",
        service_url="https://consumer.example.run.app",
        service_account_email="queues@example-project.iam.gserviceaccount.com",
        trust_platform_auth=True,
    )


async def test_close_closes_owned_google_clients(monkeypatch: "pytest.MonkeyPatch") -> "None":
    run_v2 = pytest.importorskip("google.cloud.run_v2")
    jobs_client = create_autospec(run_v2.JobsAsyncClient, instance=True, spec_set=True)
    jobs_client.__aexit__ = AsyncMock(return_value=None)
    executions_client = create_autospec(run_v2.ExecutionsAsyncClient, instance=True, spec_set=True)
    executions_client.__aexit__ = AsyncMock(return_value=None)
    monkeypatch.setattr(
        backend_module,
        "import_module",
        lambda _name: SimpleNamespace(
            JobsAsyncClient=lambda: jobs_client, ExecutionsAsyncClient=lambda: executions_client
        ),
    )
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job")
    )

    assert await backend._get_jobs_client() is jobs_client
    assert await backend._get_executions_client() is executions_client
    await backend.close()

    cast("Any", jobs_client).__aexit__.assert_awaited_once_with(None, None, None)
    cast("Any", executions_client).__aexit__.assert_awaited_once_with(None, None, None)
    assert backend.jobs_client is None
    assert backend.executions_client is None
    assert backend._owns_jobs_client is False
    assert backend._owns_executions_client is False


async def test_close_isolates_errors_and_clears_owned_clients(monkeypatch: "pytest.MonkeyPatch") -> "None":
    class _ClosingClient:
        def __init__(self, *, error: "BaseException | None" = None) -> "None":
            self.error = error
            self.closed = 0

        async def __aexit__(self, exc_type: "object", exc_val: "object", exc_tb: "object") -> "None":
            del exc_type, exc_val, exc_tb
            self.closed += 1
            if self.error is not None:
                raise self.error

    jobs_client = _ClosingClient(error=RuntimeError("jobs close failed"))
    executions_client = _ClosingClient()
    monkeypatch.setattr(
        backend_module,
        "import_module",
        lambda _name: SimpleNamespace(
            JobsAsyncClient=lambda: jobs_client, ExecutionsAsyncClient=lambda: executions_client
        ),
    )
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job")
    )

    await backend._get_jobs_client()
    await backend._get_executions_client()
    with pytest.raises(RuntimeError, match="jobs close failed"):
        await backend.close()

    assert jobs_client.closed == 1
    assert executions_client.closed == 1
    assert backend.jobs_client is None
    assert backend.executions_client is None
    assert backend._owns_jobs_client is False
    assert backend._owns_executions_client is False


async def test_close_preserves_injected_clients() -> "None":
    jobs_client = AsyncMock()
    executions_client = AsyncMock()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job"),
        jobs_client=cast("CloudRunJobsClient", jobs_client),
        executions_client=cast("CloudRunExecutionsClient", executions_client),
    )

    await backend.close()

    jobs_client.__aexit__.assert_not_called()
    executions_client.__aexit__.assert_not_called()
    assert backend.jobs_client is jobs_client
    assert backend.executions_client is executions_client


@pytest.mark.parametrize(
    "kwargs",
    [
        {"project_id": ""},
        {"project_id": "   "},
        {"region": ""},
        {"region": "\t\n"},
        {"timeout": True},
        {"timeout": False},
        {"timeout": 0},
        {"timeout": -10},
        {"timeout": 0.5},
        {"timeout": 1.5},
        {"timeout": float("nan")},
        {"timeout": float("inf")},
        {"extra_env": {"QUEUES_TASK_ID": "override"}},
    ],
)
def test_config_rejects_invalid_fields(kwargs: "dict[str, Any]") -> "None":
    baseline: "dict[str, Any]" = {"project_id": "example-project", "job_name": "worker-job"}
    with pytest.raises(QueueConfigurationError):
        CloudRunExecutionConfig(**{**baseline, **kwargs})


def test_build_task_env_sets_task_id_last() -> "None":
    config = CloudRunExecutionConfig(project_id="example-project", job_name="worker-job", extra_env={"FOO": "bar"})
    config.extra_env["QUEUES_TASK_ID"] = "attacker-value"
    backend = CloudRunExecutionBackend(execution_config=config)
    record = QueuedTaskRecord(id=uuid4(), task_name="tasks.demo", execution_backend="cloudrun")

    env = backend.build_task_env(record)

    assert env == {"FOO": "bar", "QUEUES_TASK_ID": str(record.id)}


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (type("NotFound", (Exception,), {})("missing"), True),
        (type("ApiError", (Exception,), {"code": 404, "status_code": None})("missing"), True),
        (type("ApiError", (Exception,), {"status_code": 404})("missing"), True),
        (type("ApiError", (Exception,), {"status": 404})("missing"), True),
        (type("ApiError", (Exception,), {"status": "NOT_FOUND", "code": 404})("missing"), True),
        (type("ApiError", (Exception,), {"status_code": 0, "code": 404})("missing"), True),
        (type("ApiError", (Exception,), {"status_code": True, "code": 404})("missing"), True),
        (type("ApiError", (Exception,), {"status_code": 500, "code": 404})("server error"), False),
        (RuntimeError("boom"), False),
    ],
)
def test_is_not_found_error_checks_code_status_and_class_name(exc: "BaseException", expected: "bool") -> "None":
    assert _is_not_found_error(exc) is expected


@pytest.mark.parametrize(
    ("metadata_timeout", "expected"),
    [
        (True, "180s"),
        (False, "180s"),
        (0, "180s"),
        (-5, "180s"),
        (float("nan"), "180s"),
        (float("inf"), "180s"),
        (0.5, "1s"),
        (1.2, "2s"),
        (45, "45s"),
    ],
)
async def test_build_run_job_request_validates_metadata_timeout(metadata_timeout: "object", expected: "str") -> "None":
    @task("tasks.timeout_validation")
    async def timeout_validation() -> "None":
        return None

    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job", timeout=180)
    )
    async with QueueService(
        QueueConfig(queue_backend="memory", execution_backend="cloudrun", worker=WorkerConfig(placement="external")),
        execution_backend=backend,
    ) as service:
        record = QueuedTaskRecord(
            id=uuid4(),
            task_name="tasks.timeout_validation",
            execution_backend="cloudrun",
            metadata={"timeout": metadata_timeout},
        )
        request = backend.build_run_job_request(service, record)

    assert request["overrides"]["timeout"] == expected


async def test_reconcile_probes_current_execution_ref_not_stale_record() -> "None":
    queue_backend = InMemoryQueueBackend()
    executions_client = FakeExecutionsClient(FakeCloudRunExecution(succeeded_count=1))
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job"),
        executions_client=executions_client,
    )
    async with QueueService(
        QueueConfig(queue_backend="memory", execution_backend="cloudrun", worker=WorkerConfig(placement="external")),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        record = await queue_backend.enqueue("tasks.stale_ref", execution_backend="cloudrun")
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/stale-run")
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None
        stale = replace(claimed)
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/current-run")

        updated = await backend.reconcile(service, stale)

    assert executions_client.names == ["executions/current-run"]
    assert updated is not None
    assert updated.status == "completed"


@pytest.mark.parametrize(
    ("execution", "expected_status"),
    [
        (FakeCloudRunExecution(succeeded_count=1, failed_count=1), "failed"),
        (FakeCloudRunExecution(succeeded_count=1, cancelled_count=1), "cancelled"),
    ],
)
async def test_reconcile_prefers_failed_and_cancelled_over_succeeded(
    execution: "FakeCloudRunExecution", expected_status: "str"
) -> "None":
    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job"),
        executions_client=FakeExecutionsClient(execution),
    )
    async with QueueService(
        QueueConfig(queue_backend="memory", execution_backend="cloudrun", worker=WorkerConfig(placement="external")),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        record = await queue_backend.enqueue("tasks.mixed_counts", execution_backend="cloudrun", max_retries=0)
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/run-mixed")
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None

        updated = await backend.reconcile(service, claimed)

    assert updated is not None
    assert updated.status == expected_status


@pytest.mark.parametrize(
    ("finalize_error", "expected_status"),
    [(ConnectionError("storage finalize failed"), "error"), (asyncio.CancelledError(), "cancelled")],
)
async def test_dispatch_cancels_orphaned_execution_when_finalize_raises(
    monkeypatch: "pytest.MonkeyPatch",
    caplog: "pytest.LogCaptureFixture",
    finalize_error: "BaseException",
    expected_status: "str",
) -> "None":
    @task("tasks.finalize_error")
    async def finalize_error_task() -> "None":
        return None

    queue_backend = InMemoryQueueBackend()
    executions_client = FakeExecutionsClient(
        FakeCloudRunExecution(), cancel_error=RuntimeError("secondary cancel error")
    )
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job"),
        jobs_client=cast("CloudRunJobsClient", FakeJobsClient()),
        executions_client=executions_client,
    )
    recorded_counters: "list[tuple[str, dict[str, str]]]" = []

    async def fail_finalize(*_args: "Any", **_kwargs: "Any") -> "Any":
        raise finalize_error

    monkeypatch.setattr(InMemoryQueueBackend, "finalize_external_dispatch", fail_finalize)
    async with QueueService(
        QueueConfig(queue_backend="memory", execution_backend="cloudrun", worker=WorkerConfig(placement="external")),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        runtime_cls = type(service.observability_runtime)
        original_record_counter = runtime_cls.record_counter

        def capture_counter(self: "Any", name: "str", value: "int" = 1, *, attributes: "dict[str, str]") -> "None":
            recorded_counters.append((name, dict(attributes)))
            original_record_counter(self, name, value, attributes=attributes)

        monkeypatch.setattr(runtime_cls, "record_counter", capture_counter)
        record = await queue_backend.enqueue(finalize_error_task.name, execution_backend="cloudrun")
        with caplog.at_level("WARNING"), pytest.raises(type(finalize_error)):
            await backend.dispatch(service, record)

    assert executions_client.cancelled_names == ["projects/test/locations/us-central1/jobs/worker/executions/run-1"]
    assert "could not be cancelled" in caplog.text
    dispatch_statuses = [
        attrs["queue.execution.status"]
        for name, attrs in recorded_counters
        if name == "litestar_queues.execution.dispatch"
    ]
    assert dispatch_statuses == [expected_status]


async def test_dispatch_shields_orphan_cancel_from_outer_cancellation(monkeypatch: "pytest.MonkeyPatch") -> "None":
    @task("tasks.shield_cancel")
    async def shield_cancel() -> "None":
        return None

    cancel_started = asyncio.Event()
    allow_cancel_finish = asyncio.Event()
    cancel_finished = asyncio.Event()
    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job"),
        jobs_client=cast("CloudRunJobsClient", FakeJobsClient()),
    )

    async def fail_finalize(*_args: "Any", **_kwargs: "Any") -> "Any":
        raise asyncio.CancelledError

    async def slow_cancel(*_args: "Any", **_kwargs: "Any") -> "None":
        cancel_started.set()
        await allow_cancel_finish.wait()
        cancel_finished.set()

    monkeypatch.setattr(InMemoryQueueBackend, "finalize_external_dispatch", fail_finalize)
    monkeypatch.setattr(CloudRunExecutionBackend, "_cancel_orphaned_execution", slow_cancel)
    async with QueueService(
        QueueConfig(queue_backend="memory", execution_backend="cloudrun", worker=WorkerConfig(placement="external")),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        record = await queue_backend.enqueue(shield_cancel.name, execution_backend="cloudrun")
        dispatch_task = asyncio.create_task(backend.dispatch(service, record))
        await cancel_started.wait()
        dispatch_task.cancel()
        await asyncio.sleep(0)
        assert not cancel_finished.is_set()
        allow_cancel_finish.set()
        with pytest.raises(asyncio.CancelledError):
            await dispatch_task
        await asyncio.wait_for(cancel_finished.wait(), timeout=1.0)


async def test_repair_logs_and_counts_failure(caplog: "pytest.LogCaptureFixture") -> "None":
    @task("tasks.broken_repair")
    async def broken_repair() -> "None":
        return None

    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job"),
        jobs_client=cast("CloudRunJobsClient", FakeJobsClient(error=RuntimeError("run_job outage"))),
    )
    async with QueueService(
        QueueConfig(queue_backend="memory", execution_backend="cloudrun", worker=WorkerConfig(placement="external")),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        await queue_backend.enqueue(broken_repair.name, execution_backend="cloudrun")
        with caplog.at_level("WARNING"):
            result = await backend.repair(service, limit=5)

    assert result == DispatchRepairResult(examined=1, changed=0, failed=1, unchanged=0)
    assert "Cloud Run delivery repair failed" in caplog.text


async def test_repair_recreates_lost_future_wakeup_and_dispatches_lost_due_wakeup() -> "None":
    @task("tasks.due_lost")
    async def due_lost() -> "None":
        return None

    tasks_client = FakeCloudTasksClient()
    jobs_client = FakeJobsClient()
    cloudtasks_cfg = _cloudtasks_config()
    cloudrun_cfg = CloudRunExecutionConfig(
        project_id="example-project", job_name="worker-job", deferred_scheduler="cloudtasks"
    )
    cloudtasks_backend = CloudTasksExecutionBackend(execution_config=cloudtasks_cfg, client=tasks_client)
    cloudrun_backend = CloudRunExecutionBackend(
        execution_config=cloudrun_cfg, jobs_client=cast("CloudRunJobsClient", jobs_client)
    )
    queue_backend = InMemoryQueueBackend()

    async with QueueService(
        QueueConfig(
            queue_backend="redis",
            execution_backend=cloudrun_cfg,
            execution_backends=(cloudtasks_cfg,),
            worker=WorkerConfig(placement="external"),
        ),
        queue_backend=queue_backend,
        execution_backend=cloudrun_backend,
    ) as service:
        service._execution_backends["cloudtasks"] = cloudtasks_backend
        future = await queue_backend.enqueue(
            "tasks.future_lost", execution_backend="cloudrun", scheduled_at=datetime.now(UTC) + timedelta(days=2)
        )
        old_future_ref = f"{cloudtasks_cfg.queue_path}/tasks/lq-{future.id.hex}-r0-gone"
        await queue_backend.reserve_scheduled_execution_ref(
            future.id, "cloudrun", old_future_ref, expected_retry_count=0, expected_execution_ref=None
        )
        due = await queue_backend.enqueue(
            "tasks.due_lost", execution_backend="cloudrun", scheduled_at=datetime.now(UTC) - timedelta(seconds=5)
        )
        old_due_ref = f"{cloudtasks_cfg.queue_path}/tasks/lq-{due.id.hex}-r0-gone"
        await queue_backend.reserve_scheduled_execution_ref(
            due.id, "cloudrun", old_due_ref, expected_retry_count=0, expected_execution_ref=None
        )

        result = await cloudrun_backend.repair(service, limit=10)
        future_after = await queue_backend.get_task(future.id)
        due_after = await queue_backend.get_task(due.id)

    assert result == DispatchRepairResult(examined=2, changed=2, failed=0, unchanged=0)
    assert future_after is not None and future_after.execution_ref != old_future_ref
    assert future_after.execution_ref in tasks_client.existing
    assert due_after is not None
    assert due_after.execution_ref == "projects/test/locations/us-central1/jobs/worker/executions/run-1"
    assert len(jobs_client.requests) == 1


@pytest.mark.parametrize(
    ("service_maintenance", "backend_has_config", "expected_limit"),
    [
        (None, True, 100),
        (QueueMaintenanceConfig(expire_limit=25), True, 25),
        (QueueMaintenanceConfig(expire_limit=17), False, 17),
    ],
)
async def test_recover_dispatch_reservation_passes_bounded_limit(
    monkeypatch: "pytest.MonkeyPatch",
    service_maintenance: "QueueMaintenanceConfig | None",
    backend_has_config: "bool",
    expected_limit: "int",
) -> "None":
    queue_backend = InMemoryQueueBackend()
    queue_config = QueueConfig(
        queue_backend="memory",
        execution_backend="cloudrun",
        worker=WorkerConfig(placement="external"),
        maintenance=service_maintenance,
    )
    backend = CloudRunExecutionBackend(
        config=queue_config if backend_has_config else None,
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job"),
    )
    seen_limits: "list[int | None]" = []
    async with QueueService(queue_config, queue_backend=queue_backend, execution_backend=backend) as service:
        record = await queue_backend.enqueue(
            "tasks.stale_res", execution_backend="cloudrun", expires_at=datetime.now(UTC) + timedelta(minutes=1)
        )
        reserved = await queue_backend.reserve_external_dispatch(
            record.id, "cloudrun", f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}0:abandoned"
        )
        assert reserved is not None

        async def fake_expire(self: "QueueService", *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
            del self
            seen_limits.append(limit)
            return []

        monkeypatch.setattr(QueueService, "expire_overdue_tasks", fake_expire)
        await backend._recover_dispatch_reservation(service, reserved)

    assert seen_limits == [expected_limit]


async def test_concurrent_close_closes_owned_clients_once(monkeypatch: "pytest.MonkeyPatch") -> "None":
    entered = asyncio.Event()
    release = asyncio.Event()

    class _SlowClient:
        def __init__(self) -> "None":
            self.exit_calls = 0

        async def __aexit__(self, *_args: "object") -> "None":
            self.exit_calls += 1
            entered.set()
            await release.wait()

    jobs_client = _SlowClient()
    monkeypatch.setattr(
        backend_module,
        "import_module",
        lambda _name: SimpleNamespace(JobsAsyncClient=lambda: jobs_client, ExecutionsAsyncClient=_SlowClient),
    )
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="example-project", job_name="worker-job")
    )
    await backend._get_jobs_client()
    first = asyncio.create_task(backend.close())
    await entered.wait()
    await backend.close()
    release.set()
    await first

    assert jobs_client.exit_calls == 1


@pytest.mark.parametrize("initial_status", ["pending", "scheduled"])
@pytest.mark.parametrize(
    ("execution", "expected_status", "expected_event", "expected_rescheduled"),
    [
        pytest.param(
            FakeCloudRunExecution(failed_count=1, conditions=[SimpleNamespace(message="image pull failed")]),
            "failed",
            "task.failed",
            True,
            id="preclaim_failed",
        ),
        pytest.param(
            FakeCloudRunExecution(succeeded_count=1), "failed", "task.failed", True, id="preclaim_succeeded_unclaimed"
        ),
        pytest.param(
            FakeCloudRunExecution(cancelled_count=1), "cancelled", "task.cancelled", False, id="preclaim_cancelled"
        ),
    ],
)
async def test_reconcile_preclaim_outcomes_emit_events_hooks_and_reschedule(
    initial_status: "str",
    execution: "FakeCloudRunExecution",
    expected_status: "str",
    expected_event: "str",
    expected_rescheduled: "bool",
) -> "None":
    final_failures: "list[tuple[str, str]]" = []

    async def on_final_failure(record: "QueuedTaskRecord", exc: "BaseException") -> "None":
        final_failures.append((str(record.id), str(exc)))

    @task(
        "tasks.cloudrun.preclaim_terminal",
        retries=0,
        execution_backend="cloudrun",
        interval=60,
        on_final_failure=on_final_failure,
    )
    async def preclaim_task() -> "None":
        return None

    sink = InMemoryQueueEventSink()
    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(
            project_id="example-project", job_name="worker-job", schedules_on_enqueue=False
        ),
        executions_client=cast("CloudRunExecutionsClient", FakeExecutionsClient(execution)),
    )

    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(placement="external"),
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
            error_sanitizer=lambda exc, _record: f"sanitized:{exc}",
        ),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        scheduled_at = datetime.now(UTC) + timedelta(minutes=2) if initial_status == "scheduled" else None
        record = await queue_backend.enqueue(
            preclaim_task.name,
            execution_backend="cloudrun",
            max_retries=0,
            scheduled_at=scheduled_at,
            metadata={"schedule": ScheduleConfig(task_name=preclaim_task.name, interval=60).as_metadata()},
        )
        assert record.status == initial_status
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/preclaim-1")

        reconciled = await service.reconcile_external()
        stored = await queue_backend.get_task(record.id)
        all_records = (await queue_backend.list_tasks(task_name=preclaim_task.name)).items

    assert reconciled == 1
    assert stored is not None
    assert stored.status == expected_status
    matching_events = [event for event in sink.events if event.type == expected_event]
    assert len(matching_events) == 1
    assert matching_events[0].payload["reconciled"] is True
    assert matching_events[0].attempt == 1
    if expected_status == "failed":
        assert stored.error is not None and stored.error.startswith("sanitized:")
        assert len(final_failures) == 1
        assert final_failures[0][0] == str(record.id)
    else:
        assert final_failures == []
    assert (len(all_records) == 2) is expected_rescheduled


@pytest.mark.parametrize(
    ("schedules_on_enqueue", "use_backoff", "deferred_scheduler", "expected_status", "expect_ref_prefix"),
    [
        pytest.param(True, False, None, "pending", "projects/test/", id="due_immediate_dispatch"),
        pytest.param(True, True, "cloudtasks", "scheduled", "projects/example-project/locations/", id="delayed_wakeup"),
        pytest.param(True, True, None, "scheduled", None, id="delayed_without_scheduler"),
        pytest.param(False, False, None, "pending", None, id="polled_mode_leaves_ref_none"),
    ],
)
async def test_reconcile_retryable_failure_respects_backoff_dispatches_and_counts(
    schedules_on_enqueue: "bool",
    use_backoff: "bool",
    deferred_scheduler: "str | None",
    expected_status: "str",
    expect_ref_prefix: "str | None",
) -> "None":
    retry_backoff = RetryBackoff(initial_delay=60.0) if use_backoff else None

    @task("tasks.cloudrun.reconcile_retry", retries=2, retry_backoff=retry_backoff, execution_backend="cloudrun")
    async def retryable_task() -> "None":
        return None

    sink = InMemoryQueueEventSink()
    jobs_client = FakeJobsClient()
    tasks_client = FakeCloudTasksClient()
    cloudtasks_cfg = _cloudtasks_config()
    cloudrun_cfg = CloudRunExecutionConfig(
        project_id="example-project",
        job_name="worker-job",
        schedules_on_enqueue=schedules_on_enqueue,
        deferred_scheduler=cast("Any", deferred_scheduler),
    )
    cloudrun_backend = CloudRunExecutionBackend(
        execution_config=cloudrun_cfg,
        jobs_client=cast("CloudRunJobsClient", jobs_client),
        executions_client=cast(
            "CloudRunExecutionsClient",
            FakeExecutionsClient(FakeCloudRunExecution(failed_count=1, conditions=[SimpleNamespace(message="oom")])),
        ),
    )
    queue_backend = InMemoryQueueBackend()
    extra_backends = (cloudtasks_cfg,) if deferred_scheduler == "cloudtasks" else ()

    async with QueueService(
        QueueConfig(
            queue_backend="redis" if deferred_scheduler == "cloudtasks" else "memory",
            execution_backend=cloudrun_cfg,
            execution_backends=extra_backends,
            worker=WorkerConfig(placement="external"),
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=queue_backend,
        execution_backend=cloudrun_backend,
    ) as service:
        if deferred_scheduler == "cloudtasks":
            service._execution_backends["cloudtasks"] = CloudTasksExecutionBackend(
                execution_config=cloudtasks_cfg, client=tasks_client
            )
        record = await queue_backend.enqueue(
            retryable_task.name, execution_backend="cloudrun", max_retries=2, metadata=retryable_task.metadata()
        )
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/run-initial")

        reconciled = await service.reconcile_external()
        stored = await queue_backend.get_task(record.id)

    assert reconciled == 1
    assert stored is not None
    assert stored.status == expected_status
    assert stored.retry_count == 1
    if expect_ref_prefix is None:
        assert stored.execution_ref is None
    else:
        assert stored.execution_ref is not None
        assert stored.execution_ref.startswith(expect_ref_prefix)
    failed_events = [event for event in sink.events if event.type == "task.failed"]
    assert len(failed_events) == 1
    assert failed_events[0].attempt == 1
    assert failed_events[0].payload["will_retry"] is True
    assert failed_events[0].payload["reconciled"] is True
    if use_backoff:
        assert failed_events[0].payload["retry_delay"] >= 60.0
        assert failed_events[0].payload["retry_at"] is not None


async def test_reconcile_running_completion_emits_event_and_respects_maintenance_resident_only() -> "None":
    schedule = ScheduleConfig(task_name="tasks.cloudrun.resident_complete", interval=60, resident_only=True)

    @task("tasks.cloudrun.resident_complete", execution_backend="cloudrun", interval=60, resident_only=True)
    async def resident_task() -> "None":
        return None

    class _MaintenanceCapableMemoryBackend(InMemoryQueueBackend):
        __slots__ = ("_locks",)

        def __init__(self) -> "None":
            super().__init__()
            self._locks: "dict[str, str]" = {}

        @property
        def capabilities(self) -> "Any":
            return replace(super().capabilities, supports_maintenance=True)

        async def acquire_maintenance(self, name: "str", token: "str", *, ttl: "timedelta") -> "bool":
            del ttl
            if name in self._locks and self._locks[name] != token:
                return False
            self._locks[name] = token
            return True

        async def release_maintenance(self, name: "str", token: "str") -> "bool":
            if self._locks.get(name) != token:
                return False
            self._locks.pop(name, None)
            return True

    sink = InMemoryQueueEventSink()
    queue_backend = _MaintenanceCapableMemoryBackend()
    cloudrun_backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(
            project_id="example-project", job_name="worker-job", schedules_on_enqueue=False
        ),
        executions_client=cast(
            "CloudRunExecutionsClient", FakeExecutionsClient(FakeCloudRunExecution(succeeded_count=1))
        ),
    )

    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(placement="external"),
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=queue_backend,
        execution_backend=cloudrun_backend,
    ) as service:
        record = await queue_backend.enqueue(
            resident_task.name, execution_backend="cloudrun", metadata={"schedule": schedule.as_metadata()}
        )
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/run-done")
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None

        maintenance = QueueMaintenanceService(service, QueueMaintenanceConfig(external_limit=10))
        summary = await maintenance.run(phases=["external"])
        records = (await queue_backend.list_tasks(task_name=resident_task.name)).items

    assert summary.outcome == "completed"
    assert summary.phases[0].changed == 1
    assert len(records) == 1
    assert records[0].status == "completed"
    completed_events = [event for event in sink.events if event.type == "task.completed"]
    assert len(completed_events) == 1
    assert completed_events[0].payload["reconciled"] is True


@pytest.mark.parametrize(
    "execution",
    [
        pytest.param(FakeCloudRunExecution(failed_count=1, conditions=[SimpleNamespace(message="boom")]), id="failed"),
        pytest.param(FakeCloudRunExecution(succeeded_count=1), id="succeeded"),
        pytest.param(FakeCloudRunExecution(cancelled_count=1), id="cancelled"),
    ],
)
@pytest.mark.parametrize("race_kind", ["claimed_concurrently", "execution_ref_replaced"])
async def test_reconcile_preclaim_fences_reject_concurrent_claim_or_ref_replacement(
    execution: "FakeCloudRunExecution", race_kind: "str"
) -> "None":
    sink = InMemoryQueueEventSink()
    queue_backend = InMemoryQueueBackend()

    class _RacingExecutionsClient:
        def __init__(self, target_id: "Any") -> "None":
            self._target_id = target_id

        async def get_execution(self, *, name: "str") -> "FakeCloudRunExecution":
            del name
            target = queue_backend._records[self._target_id]
            if race_kind == "claimed_concurrently":
                target.status = "running"
            else:
                target.execution_ref = "executions/replacement-2"
            return execution

        async def cancel_execution(self, *, name: "str") -> "object":
            return SimpleNamespace(name=name)

    async with QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(placement="external"),
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,), buffer=None)),
        ),
        queue_backend=queue_backend,
    ) as service:
        record = await queue_backend.enqueue("tasks.cloudrun.race", execution_backend="cloudrun", max_retries=1)
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/original-1")
        cloudrun_backend = CloudRunExecutionBackend(
            execution_config=CloudRunExecutionConfig(
                project_id="example-project", job_name="worker-job", schedules_on_enqueue=False
            ),
            executions_client=cast("CloudRunExecutionsClient", _RacingExecutionsClient(record.id)),
        )

        updated = await cloudrun_backend.reconcile(service, record)
        stored = await queue_backend.get_task(record.id)

    assert updated is None
    assert stored is not None
    assert sink.events == []
    if race_kind == "claimed_concurrently":
        assert stored.status == "running"
        assert stored.execution_ref == "executions/original-1"
    else:
        assert stored.status == "pending"
        assert stored.execution_ref == "executions/replacement-2"
