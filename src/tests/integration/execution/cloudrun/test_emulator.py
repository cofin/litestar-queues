import asyncio
import importlib
import logging
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from litestar_queues import QueueConfig, QueueService, Worker, WorkerConfig, task
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.events import QueueEventsConfig
from litestar_queues.task import clear_task_registry, get_task_registry, load_task_modules
from tests.integration.execution.cloudrun.helpers import (
    FakeCloudRunExecution,
    FakeExecutionsClient,
    FakeJobsClient,
    FakeOperation,
    NotFoundError,
    env_map,
    task_id_from_request,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from litestar_queues.execution.cloudrun.typing import CloudRunJobsClient
    from litestar_queues.models import HeartbeatTouch, HeartbeatTouchResult

pytestmark = pytest.mark.anyio


@pytest.fixture(autouse=True)
def clean_task_registry() -> "None":
    clear_task_registry()


class _BeatDetailRecordingBackend(InMemoryQueueBackend):
    """Records every heartbeat touch and signals once one carries beat detail."""

    __slots__ = ("beat_delivered", "touch_calls")

    def __init__(self) -> "None":
        super().__init__()
        self.touch_calls: "list[tuple[HeartbeatTouch, ...]]" = []
        self.beat_delivered = asyncio.Event()

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        self.touch_calls.append(tuple(touches))
        result = await super().touch_heartbeats(touches)
        if any(touch.metadata_patch for touch in touches):
            self.beat_delivered.set()
        return result


def test_load_task_modules_force_reload_imports_never_imported_module(tmp_path: "Any", monkeypatch: "Any") -> "None":
    package_dir = tmp_path / "dynamic_tasks"
    package_dir.mkdir()
    (package_dir / "__init__.py").write_text("")
    (package_dir / "jobs.py").write_text(
        "from litestar_queues import task\n@task('dynamic.force_reload')\ndef run():\n    return 'ok'\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    sys.modules.pop("dynamic_tasks.jobs", None)

    loaded = load_task_modules(("dynamic_tasks.jobs",), force_reload=True)

    assert loaded == 1
    assert "dynamic.force_reload" in get_task_registry()


def test_load_task_modules_failed_import_does_not_poison_loaded_cache(tmp_path: "Any", monkeypatch: "Any") -> "None":
    package_dir = tmp_path / "recovering_tasks"
    package_dir.mkdir()
    (package_dir / "__init__.py").write_text("")
    module_path = package_dir / "jobs.py"
    module_path.write_text("raise RuntimeError('temporary import failure')\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(sys, "dont_write_bytecode", True)

    with pytest.raises(RuntimeError, match="temporary import failure"):
        load_task_modules(("recovering_tasks.jobs",))

    module_path.write_text(
        "from litestar_queues import task\n@task('dynamic.recovered')\ndef run():\n    return 'ok'\n"
    )
    sys.modules.pop("recovering_tasks.jobs", None)
    importlib.invalidate_caches()

    loaded = load_task_modules(("recovering_tasks.jobs",))

    assert loaded == 1
    assert "dynamic.recovered" in get_task_registry()


async def test_cloudrun_dispatch_builds_generic_run_job_request_and_stores_execution_ref() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    @task("tasks.remote", timeout=120)
    async def remote_task(value: "int") -> "int":
        return value + 1

    queue_backend = InMemoryQueueBackend()
    jobs_client = FakeJobsClient()
    service = QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=CloudRunExecutionBackend(
            execution_config=CloudRunExecutionConfig(
                project_id="test-project",
                region="us-central1",
                job_name="default-worker",
                profiles={"heavy": "heavy-worker"},
                extra_env={"EXTRA_SETTING": "enabled"},
            ),
            jobs_client=cast("CloudRunJobsClient", jobs_client),
        ),
    )
    await service.open()
    try:
        result = await service.enqueue(remote_task.using(execution_backend="cloudrun", execution_profile="heavy"), 41)
        record = result.record
        assert record is not None

        execution_ref = record.execution_ref or await service.get_execution_backend().dispatch(service, record)
        stored = await queue_backend.get_task(record.id)
    finally:
        await service.close()

    request = jobs_client.requests[0]

    assert execution_ref == "projects/test/locations/us-central1/jobs/worker/executions/run-1"
    assert request["name"] == "projects/test-project/locations/us-central1/jobs/heavy-worker"
    assert request["overrides"]["timeout"] == "120s"
    assert task_id_from_request(request) == str(record.id)
    assert env_map(request)["EXTRA_SETTING"] == "enabled"
    assert stored is not None
    assert stored.execution_backend == "cloudrun"
    assert stored.execution_profile == "heavy"
    assert stored.execution_ref == execution_ref
    assert stored.status == "pending"


async def test_cloudrun_dispatch_reservation_rejects_an_expired_record_before_side_effect() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = InMemoryQueueBackend()
    jobs_client = FakeJobsClient()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        jobs_client=cast("CloudRunJobsClient", jobs_client),
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        record = await queue_backend.enqueue(
            "tasks.expired_remote", execution_backend="cloudrun", expires_at=datetime.now(UTC) - timedelta(seconds=1)
        )

        execution_ref = await backend.dispatch(service, record)
        stored = await queue_backend.get_task(record.id)

    assert execution_ref is None
    assert jobs_client.requests == []
    assert stored is not None
    assert stored.status == "expired"


async def test_cloudrun_dispatch_env_has_no_legacy_task_fields() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    @task("tasks.remote")
    async def remote_task(value: "int") -> "int":
        return value + 1

    queue_backend = InMemoryQueueBackend()
    jobs_client = FakeJobsClient()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        jobs_client=cast("CloudRunJobsClient", jobs_client),
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        result = await service.enqueue(remote_task.using(execution_backend="cloudrun"), 41)
        record = result.record
        assert record is not None
        await backend.dispatch(service, record)

    env = env_map(jobs_client.requests[0])

    assert set(env) == {"QUEUES_TASK_ID"}
    legacy_names = {
        f"LITESTAR_QUEUES_{suffix}" for suffix in ("TASK_DISPATCH", "TASK_NAME", "TASK_ARGS", "TASK_KWARGS")
    }
    assert legacy_names.isdisjoint(env)


async def test_cloudrun_dispatch_env_excludes_large_and_sensitive_task_args() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    secret = "super-secret-token-do-not-leak"
    large_payload = "x" * 10_000

    @task("tasks.remote_sensitive_args")
    async def remote_sensitive_args(payload: str, token: str) -> str:
        return f"{payload[:1]}{token[:1]}"

    queue_backend = InMemoryQueueBackend()
    jobs_client = FakeJobsClient()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        jobs_client=cast("CloudRunJobsClient", jobs_client),
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        result = await service.enqueue(remote_sensitive_args.using(execution_backend="cloudrun"), large_payload, secret)
        record = result.record
        assert record is not None
        await backend.dispatch(service, record)

    request = jobs_client.requests[0]
    env = env_map(request)

    assert set(env) == {"QUEUES_TASK_ID"}
    assert task_id_from_request(request) == str(record.id)
    serialized_request = repr(request)
    assert secret not in serialized_request
    assert large_payload not in serialized_request
    assert remote_sensitive_args.name not in serialized_request


async def test_cloudrun_dispatch_env_uses_stable_bootstrap_name_with_custom_prefix() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    @task("tasks.remote")
    async def remote_task(value: "int") -> "int":
        return value + 1

    queue_backend = InMemoryQueueBackend()
    jobs_client = FakeJobsClient()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker", env_prefix="PREFIX"),
        jobs_client=cast("CloudRunJobsClient", jobs_client),
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        result = await service.enqueue(remote_task.using(execution_backend="cloudrun"), 41)
        record = result.record
        assert record is not None
        await backend.dispatch(service, record)

    env = env_map(jobs_client.requests[0])

    assert set(env) == {"QUEUES_TASK_ID"}
    assert task_id_from_request(jobs_client.requests[0]) == str(record.id)


async def test_cloudrun_dispatch_returns_without_waiting_for_operation_result() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    @task("tasks.remote_nonblocking")
    async def remote_task() -> "str":
        return "ok"

    queue_backend = InMemoryQueueBackend()
    jobs_client = FakeJobsClient(block_result=True)
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        jobs_client=cast("CloudRunJobsClient", jobs_client),
    )
    service = QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    )
    await service.open()
    try:
        record = await queue_backend.enqueue(remote_task.name, execution_backend="cloudrun")

        execution_ref = await asyncio.wait_for(backend.dispatch(service, record), timeout=1.0)
        stored = await queue_backend.get_task(record.id)
    finally:
        await service.close()

    assert execution_ref == "projects/test/locations/us-central1/jobs/worker/executions/run-1"
    assert jobs_client.operations[0].result_called is False
    assert stored is not None
    assert stored.execution_ref == execution_ref


async def test_cloudrun_dispatch_failure_default_surfaces_and_preserves_backend(
    caplog: "pytest.LogCaptureFixture",
) -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    @task("tasks.remote_default_failure")
    async def remote_task() -> "str":
        return "ok"

    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        jobs_client=cast("CloudRunJobsClient", FakeJobsClient(error=RuntimeError("api unavailable"))),
    )
    service = QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    )
    await service.open()
    try:
        record = await queue_backend.enqueue(remote_task.name, execution_backend="cloudrun")

        with (
            caplog.at_level(logging.WARNING, logger="litestar_queues.execution.cloudrun.backend"),
            pytest.raises(RuntimeError, match="api unavailable"),
        ):
            await backend.dispatch(service, record)
        stored = await queue_backend.get_task(record.id)
    finally:
        await service.close()

    assert "Cloud Run dispatch failed" in caplog.text
    assert stored is not None
    assert stored.execution_backend == "cloudrun"
    assert stored.execution_ref is None


async def test_cloudrun_dispatch_failure_falls_back_to_local_when_remote_has_not_taken_ownership() -> "None":
    from litestar_queues.events import EventDeliveryConfig, InMemoryQueueEventSink
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    @task("tasks.remote")
    async def remote_task() -> "str":
        return "ok"

    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(
            project_id="test-project", job_name="worker", fallback_execution_backend="local"
        ),
        jobs_client=cast("CloudRunJobsClient", FakeJobsClient(error=RuntimeError("api unavailable"))),
    )
    event_sink = InMemoryQueueEventSink()
    service = QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(event_sink,))),
        ),
        queue_backend=queue_backend,
        execution_backend=backend,
    )
    await service.open()
    try:
        record = await queue_backend.enqueue(remote_task.name, execution_backend="cloudrun")

        execution_ref = await backend.dispatch(service, record)
        stored = await queue_backend.get_task(record.id)
    finally:
        await service.close()

    assert execution_ref is None
    assert stored is not None
    assert stored.execution_backend == "local"
    assert stored.execution_ref is None
    assert any(
        event.type == "task.event" and event.payload.get("phase") == "cloudrun.dispatch_fallback"
        for event in event_sink.events
    )


async def test_cloudrun_dispatch_cancellation_releases_reservation() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    @task("tasks.cancelled_dispatch")
    async def cancelled_dispatch() -> "None":
        return None

    class BlockingJobsClient:
        def __init__(self) -> "None":
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def run_job(self, *, request: "object") -> "object":
            del request
            self.started.set()
            await self.release.wait()
            raise AssertionError

    queue_backend = InMemoryQueueBackend()
    jobs_client = BlockingJobsClient()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        jobs_client=cast("CloudRunJobsClient", jobs_client),
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        record = await queue_backend.enqueue(cancelled_dispatch.name, execution_backend="cloudrun")
        dispatch = asyncio.create_task(backend.dispatch(service, record))
        await jobs_client.started.wait()
        dispatch.cancel()

        with pytest.raises(asyncio.CancelledError):
            await dispatch
        stored = await queue_backend.get_task(record.id)

    assert stored is not None
    assert stored.execution_ref is None
    assert stored.status == "pending"


async def test_cloudrun_reconcile_recovers_stale_reservation_and_expires_task() -> "None":
    from litestar_queues.events import EventDeliveryConfig, InMemoryQueueEventSink
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = InMemoryQueueBackend()
    event_sink = InMemoryQueueEventSink()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker")
    )
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="cloudrun",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(event_sink,))),
        ),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        record = await queue_backend.enqueue(
            "tasks.abandoned_dispatch",
            execution_backend="cloudrun",
            expires_at=datetime.now(UTC) + timedelta(minutes=1),
        )
        reserved = await queue_backend.reserve_external_dispatch(
            record.id, "cloudrun", "__litestar_queues_dispatching__:0:abandoned"
        )
        assert reserved is not None
        reserved.expires_at = datetime.now(UTC) - timedelta(seconds=1)

        updated = await backend.reconcile(service, reserved)
        stored = await queue_backend.get_task(record.id)

    assert updated is not None
    assert updated.status == "expired"
    assert stored is not None
    assert stored.status == "expired"
    assert stored.execution_ref is None
    assert [event.type for event in event_sink.events] == ["task.expired"]


@pytest.mark.parametrize(
    ("execution", "expected_status", "expected_error"),
    [
        (FakeCloudRunExecution(succeeded_count=1), "completed", None),
        (
            FakeCloudRunExecution(
                failed_count=1, conditions=[type("Condition", (), {"message": "container failed"})()]
            ),
            "failed",
            "container failed",
        ),
        (FakeCloudRunExecution(cancelled_count=1), "cancelled", None),
    ],
)
async def test_cloudrun_reconcile_updates_terminal_statuses(
    execution: "FakeCloudRunExecution", expected_status: "str", expected_error: "str | None"
) -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        executions_client=FakeExecutionsClient(execution),
    )
    service = QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    )
    await service.open()
    try:
        record = await queue_backend.enqueue("tasks.remote", execution_backend="cloudrun")
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/run-1")
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None

        updated = await backend.reconcile(service, claimed)
    finally:
        await service.close()

    assert updated is not None
    assert updated.status == expected_status
    assert updated.error == expected_error


async def test_cloudrun_reconcile_treats_transient_status_errors_as_running() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        executions_client=FakeExecutionsClient(RuntimeError("temporary api failure")),
    )
    service = QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    )
    await service.open()
    try:
        record = await queue_backend.enqueue("tasks.remote", execution_backend="cloudrun")
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/run-1")
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None

        updated = await backend.reconcile(service, claimed)
    finally:
        await service.close()

    stored = await queue_backend.get_task(record.id)

    assert updated is None
    assert stored is not None
    assert stored.status == "running"


async def test_cloudrun_reconcile_retries_preclaim_not_found_and_clears_execution_ref() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        executions_client=FakeExecutionsClient(NotFoundError("execution not found")),
    )
    service = QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    )
    await service.open()
    try:
        record = await queue_backend.enqueue("tasks.remote", execution_backend="cloudrun", max_retries=1)
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/missing")

        updated = await backend.reconcile(service, record)
        stored = await queue_backend.get_task(record.id)
    finally:
        await service.close()

    assert updated is not None
    assert updated.status == "pending"
    assert updated.retry_count == 1
    assert updated.execution_ref is None
    assert stored is not None
    assert stored.status == "pending"
    assert stored.retry_count == 1
    assert stored.execution_ref is None


async def test_cloudrun_reconcile_does_not_terminal_write_after_stale_retry_reassigns_row() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        executions_client=FakeExecutionsClient(FakeCloudRunExecution(succeeded_count=1)),
    )
    service = QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    )
    await service.open()
    try:
        record = await queue_backend.enqueue("tasks.remote", execution_backend="cloudrun", max_retries=1)
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/run-1")
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None
        claimed.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)
        stale_result = await queue_backend.requeue_stale_running(stale_after=timedelta(seconds=1))

        updated = await backend.reconcile(service, claimed)
        stored = await queue_backend.get_task(record.id)
    finally:
        await service.close()

    assert stale_result.requeued == 1
    assert updated is None
    assert stored is not None
    assert stored.status == "pending"
    assert stored.retry_count == 1
    assert stored.execution_ref is None
    assert stored.result is None


async def test_worker_dispatches_external_records_without_claiming_them() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    @task("tasks.remote")
    async def remote_task() -> "str":
        return "ok"

    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(
            project_id="test-project", job_name="worker", schedules_on_enqueue=False
        ),
        jobs_client=cast("CloudRunJobsClient", FakeJobsClient()),
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        result = await service.enqueue(remote_task.using(execution_backend="cloudrun"))
        worker = Worker(service)

        processed = await worker.run_once()
        stored = await queue_backend.get_task(result.id)

    assert processed == 1
    assert stored is not None
    assert stored.status == "pending"
    assert stored.execution_ref == "projects/test/locations/us-central1/jobs/worker/executions/run-1"


async def test_worker_reconciles_running_external_records() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = InMemoryQueueBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        executions_client=FakeExecutionsClient(FakeCloudRunExecution(failed_count=1)),
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        record = await queue_backend.enqueue("tasks.remote", execution_backend="cloudrun")
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/run-1")
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None

        reconciled = await Worker(service).reconcile_external()
        stored = await queue_backend.get_task(record.id)

    assert reconciled == 1
    assert stored is not None
    assert stored.status == "failed"


async def test_cloudrun_dispatched_task_delivers_beat_detail_through_consumer() -> "None":
    """A Cloud Run Job container runs the dispatched record through ``consume_one``.

    This exercises the same code path ``litestar queues run-task`` uses inside
    the job container, proving beat-detail parity with the local worker: a
    ``beat()`` call made from task code lands in the next heartbeat touch's
    ``metadata_patch`` without the task ever writing to the backend itself.
    """
    from litestar_queues import beat
    from litestar_queues.consumer import TaskExitCode, consume_one
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    ready = asyncio.Event()
    release = asyncio.Event()

    @task("tasks.cloudrun_beat_parity")
    async def cloudrun_beat_parity() -> "str":
        beat("phase one")
        ready.set()
        await release.wait()
        return "ok"

    queue_backend = _BeatDetailRecordingBackend()
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        jobs_client=cast("CloudRunJobsClient", FakeJobsClient()),
    )
    service = QueueService(
        QueueConfig(
            queue_backend="memory",
            execution_backend="cloudrun",
            worker=WorkerConfig(placement="external", heartbeat_interval=0.01),
        ),
        queue_backend=queue_backend,
        execution_backend=backend,
    )
    await service.open()
    try:
        result = await service.enqueue(cloudrun_beat_parity.using(execution_backend="cloudrun"))
        record = result.record
        assert record is not None
        await backend.dispatch(service, record)

        runner = asyncio.create_task(consume_one(service, record.id))
        await asyncio.wait_for(ready.wait(), timeout=1)
        await asyncio.wait_for(queue_backend.beat_delivered.wait(), timeout=1)
        release.set()
        exit_code = await runner
        stored = await queue_backend.get_task(record.id)
    finally:
        await service.close()

    delivered = [touch.metadata_patch for calls in queue_backend.touch_calls for touch in calls if touch.metadata_patch]
    assert exit_code == TaskExitCode.SUCCESS
    assert delivered == [{"progress_detail": "phase one"}]
    assert stored is not None
    assert stored.status == "completed"
    assert stored.metadata["progress_detail"] == "phase one"


def test_cloudrun_factory_registration_and_import_boundary() -> "None":
    command = [
        sys.executable,
        "-c",
        (
            "import sys; "
            "import litestar_queues; "
            "from litestar_queues.execution import get_execution_backend_class; "
            "from litestar_queues.execution.cloudrun import CloudRunExecutionBackend; "
            "assert get_execution_backend_class('cloudrun') is CloudRunExecutionBackend; "
            "loaded=[name for name in sys.modules if name == 'google' or name.startswith('google.cloud.run')]; "
            "print(loaded); "
            "raise SystemExit(1 if loaded else 0)"
        ),
    ]

    completed = subprocess.run(command, check=False, capture_output=True, text=True)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert completed.stdout.strip() == "[]"


async def test_cloudrun_cancel_execution_uses_the_stored_resource_name() -> "None":
    from datetime import datetime
    from uuid import uuid4

    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig
    from litestar_queues.models import QueuedTaskRecord

    client = FakeExecutionsClient(FakeCloudRunExecution())
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"), executions_client=client
    )
    record = QueuedTaskRecord(
        id=uuid4(),
        task_name="tasks.ext",
        status="running",
        queued_at=datetime.now(UTC),
        execution_ref="projects/test-project/locations/us-central1/jobs/worker/executions/run-1",
        queue="default",
        execution_backend="cloudrun",
        retry_count=0,
        max_retries=3,
        kwargs={},
        execution_profile=None,
    )
    result = await backend.cancel_execution(cast("QueueService", None), record)
    assert result.status == "accepted"
    assert client.cancelled_names == [record.execution_ref]
    assert client.names == []


async def test_cloudrun_cancel_execution_not_found_is_idempotent() -> "None":
    from datetime import datetime
    from uuid import uuid4

    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig
    from litestar_queues.models import QueuedTaskRecord

    not_found_error = type("NotFound", (Exception,), {})
    client = FakeExecutionsClient(FakeCloudRunExecution(), cancel_error=not_found_error("gone"))
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"), executions_client=client
    )
    record = QueuedTaskRecord(
        id=uuid4(),
        task_name="tasks.ext",
        status="running",
        queued_at=datetime.now(UTC),
        execution_ref="projects/test-project/locations/us-central1/jobs/worker/executions/run-1",
        queue="default",
        execution_backend="cloudrun",
        retry_count=0,
        max_retries=3,
        kwargs={},
        execution_profile=None,
    )
    result = await backend.cancel_execution(cast("QueueService", None), record)
    assert result.status == "already_cancelled"


async def test_cloudrun_cancel_execution_transient_error_is_retryable() -> "None":
    from datetime import datetime
    from uuid import uuid4

    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig
    from litestar_queues.models import QueuedTaskRecord

    client = FakeExecutionsClient(FakeCloudRunExecution(), cancel_error=RuntimeError("503 backend unavailable"))
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"), executions_client=client
    )
    record = QueuedTaskRecord(
        id=uuid4(),
        task_name="tasks.ext",
        status="running",
        queued_at=datetime.now(UTC),
        execution_ref="projects/test-project/locations/us-central1/jobs/worker/executions/run-1",
        queue="default",
        execution_backend="cloudrun",
        retry_count=0,
        max_retries=3,
        kwargs={},
        execution_profile=None,
    )
    result = await backend.cancel_execution(cast("QueueService", None), record)
    assert result.status == "retryable"
    assert result.detail and "503" in result.detail


async def test_cloudrun_cancel_execution_without_a_reference_is_unsupported() -> "None":
    from datetime import datetime
    from uuid import uuid4

    from litestar_queues.backends.base import EXTERNAL_DISPATCH_RESERVATION_PREFIX
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig
    from litestar_queues.models import QueuedTaskRecord

    client = FakeExecutionsClient(FakeCloudRunExecution())
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"), executions_client=client
    )
    record = QueuedTaskRecord(
        id=uuid4(),
        task_name="tasks.ext",
        status="running",
        queued_at=datetime.now(UTC),
        execution_ref=None,
        queue="default",
        execution_backend="cloudrun",
        retry_count=0,
        max_retries=3,
        kwargs={},
        execution_profile=None,
    )
    result = await backend.cancel_execution(cast("QueueService", None), record)
    assert result.status == "unsupported"

    record.execution_ref = f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}:res"
    result = await backend.cancel_execution(cast("QueueService", None), record)
    assert result.status == "unsupported"


async def test_cloudrun_cancel_execution_does_not_await_the_operation() -> "None":
    from datetime import datetime
    from uuid import uuid4

    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig
    from litestar_queues.models import QueuedTaskRecord

    class InspectableFakeExecutionsClient(FakeExecutionsClient):
        def __init__(self, execution: "FakeCloudRunExecution") -> "None":
            super().__init__(execution)
            self.last_op: "FakeOperation | None" = None

        async def cancel_execution(self, *, name: "str") -> "FakeOperation":
            op = cast("FakeOperation", await super().cancel_execution(name=name))
            self.last_op = op
            return op

    client = InspectableFakeExecutionsClient(FakeCloudRunExecution())
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"), executions_client=client
    )
    record = QueuedTaskRecord(
        id=uuid4(),
        task_name="tasks.ext",
        status="running",
        queued_at=datetime.now(UTC),
        execution_ref="projects/test-project/locations/us-central1/jobs/worker/executions/run-1",
        queue="default",
        execution_backend="cloudrun",
        retry_count=0,
        max_retries=3,
        kwargs={},
        execution_profile=None,
    )
    result = await backend.cancel_execution(cast("QueueService", None), record)
    assert result.status == "accepted"
    assert client.last_op is not None and not client.last_op.result_called


async def test_cancel_task_cancels_a_cloudrun_execution_before_the_durable_write() -> "None":
    from typing import cast

    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = InMemoryQueueBackend()
    jobs_client = FakeJobsClient()
    executions_client = FakeExecutionsClient(FakeCloudRunExecution())
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        jobs_client=cast("CloudRunJobsClient", jobs_client),
        executions_client=executions_client,
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        from litestar_queues.task import task

        @task("tasks.ext")
        async def _ext() -> "None":
            return None

        record = await queue_backend.enqueue("tasks.ext", execution_backend="cloudrun")
        await backend.dispatch(service, record)

        updated = await queue_backend.get_task(record.id)
        assert updated and updated.execution_ref
        assert await service.cancel_task(record.id, include_running=True) is True

        assert executions_client.cancelled_names == [updated.execution_ref]
        stored = await queue_backend.get_task(record.id)
        assert stored and stored.status == "cancelled"


async def test_cancel_task_leaves_the_record_running_when_cloud_run_refuses() -> "None":
    from typing import cast

    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = InMemoryQueueBackend()
    jobs_client = FakeJobsClient()
    executions_client = FakeExecutionsClient(FakeCloudRunExecution(), cancel_error=RuntimeError("boom"))
    backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(project_id="test-project", job_name="worker"),
        jobs_client=cast("CloudRunJobsClient", jobs_client),
        executions_client=executions_client,
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=backend,
    ) as service:
        from litestar_queues.task import task

        @task("tasks.ext")
        async def _ext() -> "None":
            return None

        record = await queue_backend.enqueue("tasks.ext", execution_backend="cloudrun")
        await backend.dispatch(service, record)

        await queue_backend.get_task(record.id)
        assert await service.cancel_task(record.id, include_running=True) is False

        stored = await queue_backend.get_task(record.id)
        assert stored and stored.status == "pending"


@pytest.mark.parametrize("initial_status", ["pending", "scheduled"])
@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            (
                FakeCloudRunExecution(failed_count=1, conditions=[SimpleNamespace(message="container crash")]),
                1,
                "pending",
                1,
            ),
            id="failed_retry",
        ),
        pytest.param(
            (
                FakeCloudRunExecution(failed_count=1, conditions=[SimpleNamespace(message="container crash")]),
                0,
                "failed",
                0,
            ),
            id="failed_terminal",
        ),
        pytest.param((FakeCloudRunExecution(succeeded_count=1), 0, "failed", 0), id="succeeded_unclaimed"),
        pytest.param((FakeCloudRunExecution(cancelled_count=1), 1, "cancelled", 0), id="cancelled"),
    ],
)
async def test_cloudrun_reconcile_handles_preclaim_outcomes_on_sqlspec_sqlite(
    tmp_path: "Path", initial_status: "str", case: "tuple[FakeCloudRunExecution, int, str, int]"
) -> "None":
    execution, max_retries, expected_status, expected_retry_count = case
    pytest.importorskip("aiosqlite")
    pytest.importorskip("sqlspec")
    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    from litestar_queues.backends.sqlspec import SQLSpecBackendConfig, SQLSpecQueueBackend
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    queue_backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AiosqliteConfig(connection_config={"database": str(tmp_path / "cloudrun_preclaim.db")}),
            worker_wakeups=None,
        )
    )
    cloudrun_backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(
            project_id="test-project", job_name="worker", schedules_on_enqueue=False
        ),
        executions_client=FakeExecutionsClient(execution),
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="sqlspec", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=cloudrun_backend,
    ) as service:
        await queue_backend.create_schema()
        scheduled_at = datetime.now(UTC) + timedelta(minutes=5) if initial_status == "scheduled" else None
        record = await queue_backend.enqueue(
            "tasks.sqlspec_preclaim", execution_backend="cloudrun", max_retries=max_retries, scheduled_at=scheduled_at
        )
        assert record.status == initial_status
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/preclaim-sqlite")

        reconciled = await service.reconcile_external()
        stored = await queue_backend.get_task(record.id)

    assert reconciled == 1
    assert stored is not None
    assert stored.status == expected_status
    assert stored.retry_count == expected_retry_count
    if expected_status == "pending":
        assert stored.execution_ref is None


async def test_cloudrun_retry_failure_clears_execution_ref_so_reconcile_leaves_retry_intact(tmp_path: "Path") -> "None":
    pytest.importorskip("aiosqlite")
    pytest.importorskip("sqlspec")
    from sqlspec.adapters.aiosqlite import AiosqliteConfig

    from litestar_queues.backends.sqlspec import SQLSpecBackendConfig, SQLSpecQueueBackend
    from litestar_queues.consumer import TaskExitCode, consume_one
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    @task("tasks.cloudrun_retry_clear", retries=1)
    async def flaky_task() -> "None":
        msg = "transient boom"
        raise RuntimeError(msg)

    queue_backend = SQLSpecQueueBackend(
        backend_config=SQLSpecBackendConfig(
            sqlspec_config=AiosqliteConfig(connection_config={"database": str(tmp_path / "cloudrun_retry.db")}),
            worker_wakeups=None,
        )
    )
    cloudrun_backend = CloudRunExecutionBackend(
        execution_config=CloudRunExecutionConfig(
            project_id="test-project", job_name="worker", schedules_on_enqueue=False
        ),
        executions_client=FakeExecutionsClient(FakeCloudRunExecution(succeeded_count=1)),
    )
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="sqlspec", execution_backend="cloudrun"),
        queue_backend=queue_backend,
        execution_backend=cloudrun_backend,
    ) as service:
        await queue_backend.create_schema()
        record = await queue_backend.enqueue("tasks.cloudrun_retry_clear", execution_backend="cloudrun", max_retries=1)
        await queue_backend.set_execution_ref(record.id, "cloudrun", "executions/attempt-0")

        exit_code = await consume_one(service, record.id)
        reconciled = await service.reconcile_external()
        stored = await queue_backend.get_task(record.id)

    assert exit_code is TaskExitCode.FAILURE
    assert reconciled == 0
    assert stored is not None
    assert stored.status == "pending"
    assert stored.retry_count == 1
    assert stored.execution_ref is None
