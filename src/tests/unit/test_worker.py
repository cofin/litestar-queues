import asyncio
import logging
import os
import threading
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from unittest import mock

import pytest
from litestar import Litestar
from litestar.testing import AsyncTestClient

from litestar_queues import (
    QueueConfig,
    QueuePlugin,
    QueueService,
    TaskExecutionContext,
    Worker,
    WorkerConfig,
    beat,
    clear_task_registry,
    get_current_task_context,
    non_retryable,
    task,
)
from litestar_queues.backends import BaseQueueBackend, InMemoryQueueBackend
from litestar_queues.backends.redis import RedisBackendConfig
from litestar_queues.events import EventDeliveryConfig, InMemoryQueueEventSink, QueueEventsConfig
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.execution import BaseExecutionBackend
from litestar_queues.models import HeartbeatTouchResult, QueuedTaskRecord
from tests.helpers._timing import wait_until

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from typing import Literal
    from uuid import UUID

    from litestar_queues.events import TaskExecutionContext
    from litestar_queues.models import HeartbeatTouch, StaleTaskRecoveryResult
    from litestar_queues.task import TaskResult
    from litestar_queues.worker.heartbeat import WorkerHeartbeatManager

pytestmark = pytest.mark.anyio


async def test_worker_run_once_processes_pending_local_task() -> "None":
    @task("tasks.worker")
    async def worker_task(value: "int") -> "int":
        return value + 1

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        result = await service.enqueue(worker_task, 41)
        worker = Worker(service)

        assert await worker.run_once() == 1
        await result.wait(timeout=1, poll_interval=0.01)

    assert result.status == "completed"
    assert result.result == 42


async def test_worker_retries_failed_task_until_success() -> "None":
    attempts = 0

    @task("tasks.flaky", retries=1)
    async def flaky() -> "str":
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            msg = "not yet"
            raise RuntimeError(msg)
        return "ok"

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        result = await service.enqueue(flaky)
        worker = Worker(service)

        assert await worker.run_once() == 1
        await _wait_for_record_status(result, "pending")

        assert await worker.run_once() == 1
        await result.wait(timeout=1, poll_interval=0.01)

    assert attempts == 2
    completed_status = result.status
    assert completed_status == "completed"
    assert result.result == "ok"


async def test_worker_non_retryable_failure_skips_retries_and_injects_task_context() -> "None":
    captured_task_id: "str | None" = None

    @task("tasks.permanent", retries=3)
    async def permanent_failure(*, _task_context: "TaskExecutionContext") -> "None":
        nonlocal captured_task_id
        captured_task_id = _task_context.task_id
        non_retryable("permanent failure")

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        result = await service.enqueue(permanent_failure)
        worker = Worker(service)

        assert await worker.run_once() == 1
        await result.wait(timeout=1, poll_interval=0.01)

    assert captured_task_id == str(result.id)
    assert result.status == "failed"
    assert result.error == "permanent failure"
    assert result.record is not None
    assert result.record.retry_count == 0


async def test_worker_processes_batch_with_configured_concurrency() -> "None":
    started = 0
    both_started = asyncio.Event()
    release = asyncio.Event()

    @task("tasks.concurrent")
    async def concurrent_task(value: "int") -> "int":
        nonlocal started
        started += 1
        if started == 2:
            both_started.set()
        await release.wait()
        return value

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        first = await service.enqueue(concurrent_task, 1)
        second = await service.enqueue(concurrent_task, 2)
        worker = Worker(service, WorkerConfig(batch_size=2, max_concurrency=2))

        run_once = asyncio.create_task(worker.run_once())
        await asyncio.wait_for(both_started.wait(), timeout=1)
        if not run_once.done():
            release.set()
            await asyncio.wait_for(run_once, timeout=1)
            pytest.fail("run_once should return after scheduling claimed records")
        assert await run_once == 2
        release.set()
        await first.wait(timeout=1, poll_interval=0.01)
        await second.wait(timeout=1, poll_interval=0.01)

    assert first.status == "completed"
    assert second.status == "completed"


async def test_worker_claims_local_records_through_claim_next() -> "None":
    backend = _ClaimNextRecordingInMemoryQueueBackend()

    @task("tasks.capacity")
    async def capacity(value: "int") -> "int":
        return value

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        for value in range(5):
            await service.enqueue(capacity, value)
        worker = Worker(service, WorkerConfig(batch_size=10, max_concurrency=2))

        assert await worker.run_once() == 2

    assert backend.claim_next_calls == [((), "local"), ((), "local")]
    assert backend.list_pending_calls == []
    assert backend.claim_task_calls == []


async def test_worker_uses_claim_many_when_backend_advertises_batch_claim() -> "None":
    backend = _ClaimManyRecordingInMemoryQueueBackend()

    @task("tasks.batch_claim")
    async def batch_claim(value: "int") -> "int":
        return value

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        for value in range(5):
            await service.enqueue(batch_claim, value)
        worker = Worker(service, WorkerConfig(batch_size=10, max_concurrency=3))

        assert await worker.run_once() == 3

    assert backend.claim_many_calls == [(3, (), "local")]
    assert backend.claim_next_calls == []


async def test_worker_claim_available_issues_single_batch_claim() -> "None":
    backend = _ClaimManyRecordingInMemoryQueueBackend()

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(queues=("a", "b")))

        await worker._claim_available(limit=5)

    assert backend.claim_many_calls == [(5, ("a", "b"), "local")]


async def test_worker_queue_filter_restricts_claimed_records() -> "None":
    @task("tasks.filtered")
    async def filtered(value: "str") -> "str":
        return value

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        default_result = await service.enqueue(filtered, "default")
        priority_result = await service.enqueue(filtered.using(queue="priority"), "priority")
        worker = Worker(service, WorkerConfig(queues=("priority",)))

        assert await worker.run_once() == 1
        await priority_result.wait(timeout=1, poll_interval=0.01)
        await default_result.refresh()
        await priority_result.refresh()

    assert default_result.status == "pending"
    assert priority_result.status == "completed"


async def test_worker_start_refills_open_slots_without_waiting_for_slow_batch_member() -> "None":
    slow_started = asyncio.Event()
    release_slow = asyncio.Event()
    fast_values: "list[int]" = []
    fast_tasks_finished = asyncio.Event()

    @task("tasks.refill")
    async def refill(value: "int") -> "int":
        if value == 0:
            slow_started.set()
            await release_slow.wait()
            return value
        fast_values.append(value)
        if sorted(fast_values) == [1, 2]:
            fast_tasks_finished.set()
        return value

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        slow = await service.enqueue(refill, 0)
        first_fast = await service.enqueue(refill, 1)
        second_fast = await service.enqueue(refill, 2)
        worker = Worker(service, WorkerConfig(batch_size=2, max_concurrency=2, poll_interval=0.01))
        worker_task = asyncio.create_task(worker.start())
        refilled = False

        try:
            await asyncio.wait_for(slow_started.wait(), timeout=1)
            await asyncio.wait_for(fast_tasks_finished.wait(), timeout=1)
            assert release_slow.is_set() is False
            refilled = True
        finally:
            release_slow.set()
            if not refilled:
                await worker.stop(force=True)
                with suppress(asyncio.CancelledError):
                    await asyncio.wait_for(worker_task, timeout=1)

        await slow.wait(timeout=1, poll_interval=0.01)
        await first_fast.wait(timeout=1, poll_interval=0.01)
        await second_fast.wait(timeout=1, poll_interval=0.01)
        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert slow.status == "completed"
    assert first_fast.status == "completed"
    assert second_fast.status == "completed"


async def test_worker_start_logs_and_continues_after_transient_loop_error(caplog: "pytest.LogCaptureFixture") -> "None":
    recovered = asyncio.Event()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        worker = _TransientRunOnceWorker(service, recovered=recovered, poll_interval=0.01)

        with caplog.at_level(logging.ERROR, logger="litestar_queues.worker"):
            await worker.start()

    assert worker.run_once_calls == 2
    assert recovered.is_set()
    assert "Queue worker loop iteration failed" in caplog.text


async def test_worker_start_wakes_from_backend_notifications() -> "None":
    @task("tasks.notified_worker")
    async def notified_worker(value: "int") -> "int":
        return value + 1

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=60, poll_backoff_max=None))
        worker_task = asyncio.create_task(worker.start())
        await asyncio.sleep(0)

        result = await service.enqueue(notified_worker, 41)
        await result.wait(timeout=1, poll_interval=0.01)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert result.status == "completed"
    assert result.result == 42


async def test_worker_wakes_from_completion_event() -> "None":
    @task("tasks.completion_wakeup")
    async def completion_wakeup(value: "int") -> "int":
        return value + 1

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        first = await service.enqueue(completion_wakeup, 1)
        second = await service.enqueue(completion_wakeup, 2)
        queue_backend = service.get_queue_backend()
        await queue_backend.wait_for_wakeups(timeout=0)
        worker = Worker(service, WorkerConfig(max_concurrency=1, poll_interval=60, poll_backoff_max=None))
        worker_task = asyncio.create_task(worker.start())

        await first.wait(timeout=1, poll_interval=0.01)
        await second.wait(timeout=1, poll_interval=0.01)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert first.status == "completed"
    assert second.status == "completed"


async def test_worker_repeated_idle_polls_reuse_one_native_read() -> "None":
    backend = InMemoryQueueBackend()
    event = _CountingWaitEvent()
    backend._notification_event = cast("Any", event)
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=0.001))

        for _ in range(10):
            await worker._wait_for_work()

        assert event.waits == 1
        assert backend._pending_read.has_pending is True


async def test_worker_stop_interrupts_blocked_native_read_promptly() -> "None":
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        backend = cast("InMemoryQueueBackend", service.get_queue_backend())
        worker = Worker(service, WorkerConfig(poll_interval=60, poll_backoff_max=None, reconcile_interval=3600))
        worker_task = asyncio.create_task(worker.start())
        await wait_until(
            lambda: backend._pending_read.has_pending, message="worker did not start its native wakeup read"
        )
        assert backend._pending_read.has_pending is True

        started = asyncio.get_running_loop().time()
        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)
        elapsed = asyncio.get_running_loop().time() - started

    assert elapsed < 1.0
    assert bool(backend._pending_read.has_pending) is False


async def test_worker_survives_native_read_failure_and_reconciles(caplog: "pytest.LogCaptureFixture") -> "None":
    @task("tasks.after_read_failure")
    async def after_read_failure(value: "int") -> "int":
        return value + 1

    backend = _FailingReadInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=0.01))

        with caplog.at_level(logging.ERROR, logger="litestar_queues.worker"):
            worker_task = asyncio.create_task(worker.start())
            await asyncio.sleep(0)

            result = await service.enqueue(after_read_failure, 41)
            await result.wait(timeout=2, poll_interval=0.01)

            await worker.stop()
            with suppress(asyncio.CancelledError):
                await asyncio.wait_for(worker_task, timeout=1)

    assert result.status == "completed"
    assert result.result == 42
    assert backend.read_starts >= 1
    assert worker.is_running is False
    assert "Queue worker loop iteration failed" in caplog.text


async def test_worker_processes_task_when_notification_is_dropped() -> "None":
    @task("tasks.dropped_notification")
    async def dropped_notification(value: "int") -> "int":
        return value + 1

    backend = _DroppedNotificationInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=0.01))
        worker_task = asyncio.create_task(worker.start())
        await asyncio.sleep(0)

        result = await service.enqueue(dropped_notification, 41)
        await result.wait(timeout=2, poll_interval=0.01)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert backend.notify_calls >= 1
    assert backend._notification_event.is_set() is False
    assert result.status == "completed"
    assert result.result == 42


async def test_worker_periodic_requeue_calls_backend_on_cadence() -> "None":
    backend = _CountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(stale_after=30, stale_check_interval=0.000001))

        await worker._maybe_requeue_stale()
        await worker._maybe_requeue_stale()

    assert len(backend.requeue_calls) >= 2
    assert backend.requeue_calls[0] == timedelta(seconds=30)


async def test_worker_skips_periodic_requeue_when_stale_after_is_none() -> "None":
    backend = _CountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", stale_after=None),
            queue_backend="memory",
            execution_backend="local",
        ),
        queue_backend=backend,
    ) as service:
        worker = Worker(service)

        for _ in range(3):
            await worker._maybe_requeue_stale()

    assert backend.requeue_calls == []


async def test_local_worker_default_config_recovers_stale_running_task() -> "None":
    clear_task_registry()

    @task("tasks.local_default_stale_recovery", retries=1)
    async def stalled() -> "str":
        return "ok"

    backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(stalled)
        claimed, _ = await service.claim_task(result.id)
        assert claimed is not None
        backend._records[result.id].heartbeat_at = datetime.now(UTC) - timedelta(seconds=301)
        worker = Worker(service)

        await worker._maybe_requeue_stale()
        recovered = await backend.get_task(result.id)

    assert recovered is not None
    assert recovered.status == "pending"
    assert recovered.retry_count == 1


async def test_worker_periodic_requeue_respects_cadence_window() -> "None":
    backend = _CountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(stale_after=30, stale_check_interval=3600.0))

        await worker._maybe_requeue_stale()
        await worker._maybe_requeue_stale()
        await worker._maybe_requeue_stale()

    assert len(backend.requeue_calls) == 1


async def test_worker_periodic_requeue_uses_backend_fleet_lock() -> "None":
    backend = _LockingCountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        first = Worker(service, WorkerConfig(stale_after=30, stale_check_interval=0.000001, id="worker-1"))
        second = Worker(service, WorkerConfig(stale_after=30, stale_check_interval=0.000001, id="worker-2"))

        await first._maybe_requeue_stale()
        await second._maybe_requeue_stale()

    assert backend.lock_calls == ["stale_recovery", "stale_recovery"]
    assert len(backend.requeue_calls) == 1


async def test_worker_periodic_expiry_calls_backend_on_cadence() -> "None":
    backend = _CountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(expiry_check_interval=0.0))

        await worker._maybe_expire_overdue()
        await worker._maybe_expire_overdue()

    assert len(backend.expire_calls) == 2


async def test_worker_skips_periodic_expiry_when_interval_is_none() -> "None":
    backend = _CountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(expiry_check_interval=None))

        await worker._maybe_expire_overdue()

    assert backend.expire_calls == []


async def test_worker_periodic_expiry_respects_cadence_window() -> "None":
    backend = _CountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(expiry_check_interval=3600.0))

        await worker._maybe_expire_overdue()
        await worker._maybe_expire_overdue()

    assert len(backend.expire_calls) == 1


async def test_worker_periodic_expiry_uses_backend_fleet_lock() -> "None":
    backend = _LockingCountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        first = Worker(service, WorkerConfig(expiry_check_interval=0.000001, id="worker-1"))
        second = Worker(service, WorkerConfig(expiry_check_interval=0.000001, id="worker-2"))

        await first._maybe_expire_overdue()
        await second._maybe_expire_overdue()

    assert backend.lock_calls == ["expiry_sweep", "expiry_sweep"]
    assert len(backend.expire_calls) == 1


async def test_worker_external_dispatch_skips_expired_record() -> "None":
    execution_backend = _DispatchRecordingExecutionBackend()
    backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
        execution_backend=execution_backend,
    ) as service:
        record = await backend.enqueue("tasks.external_expired")
        record.expires_at = datetime.now(UTC) - timedelta(seconds=1)
        worker = Worker(service)

        dispatched = await worker._dispatch_external([record])

    assert dispatched == 0
    assert execution_backend.dispatched == []


async def test_worker_periodic_reconcile_skips_calls_inside_cadence_window() -> "None":
    backend = _CountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
        execution_backend=_DispatchRecordingExecutionBackend(),
    ) as service:
        worker = Worker(service, WorkerConfig(batch_size=7, reconcile_interval=3600.0))

        await worker._maybe_reconcile_external()
        await worker._maybe_reconcile_external()
        await worker._maybe_reconcile_external()

    assert backend.list_running_external_calls == 1
    assert backend.list_running_external_limits == [7]


async def test_worker_periodic_reconcile_does_not_take_the_fleet_lock_inside_cadence_window() -> "None":
    backend = _LockingCountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
        execution_backend=_DispatchRecordingExecutionBackend(),
    ) as service:
        worker = Worker(service, WorkerConfig(reconcile_interval=3600.0))

        await worker._maybe_reconcile_external()
        await worker._maybe_reconcile_external()
        await worker._maybe_reconcile_external()

    assert backend.lock_calls == ["external_reconcile"]


async def test_worker_periodic_reconcile_uses_backend_fleet_lock() -> "None":
    backend = _LockingCountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
        execution_backend=_DispatchRecordingExecutionBackend(),
    ) as service:
        first = Worker(service, WorkerConfig(reconcile_interval=0.000001, id="worker-1"))
        second = Worker(service, WorkerConfig(reconcile_interval=0.000001, id="worker-2"))

        await first._maybe_reconcile_external()
        await second._maybe_reconcile_external()

    assert backend.lock_calls == ["external_reconcile", "external_reconcile"]
    assert backend.list_running_external_calls == 1


async def test_worker_periodic_reconcile_skips_lock_for_local_only_backends() -> "None":
    backend = _LockingCountingInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(reconcile_interval=0.000001))

        await worker._maybe_reconcile_external()

    assert backend.lock_calls == []
    assert backend.list_running_external_calls == 0


async def test_worker_reconcile_external_skips_unknown_backend_names(caplog: "pytest.LogCaptureFixture") -> "None":
    backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        record = await backend.enqueue("tasks.remote", execution_backend="missing-backend")
        claimed = await backend.claim_task(record.id)
        assert claimed is not None
        await backend.set_execution_ref(claimed.id, "missing-backend", "jobs/missing")
        worker = Worker(service)

        with caplog.at_level(logging.WARNING, logger="litestar_queues.worker"):
            assert await worker.reconcile_external() == 0

    assert "Skipping external queue record with unknown execution backend" in caplog.text


async def test_worker_default_worker_id_uses_pid() -> "None":
    async with QueueService(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")) as service:
        worker = Worker(service)

    assert worker.worker_id == f"worker-{os.getpid()}"


async def test_worker_explicit_worker_id_overrides_default() -> "None":
    async with QueueService(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")) as service:
        worker = Worker(service, WorkerConfig(id="worker-alpha-7"))

    assert worker.worker_id == "worker-alpha-7"


async def test_wait_started_returns_after_heartbeat_startup_succeeds() -> "None":
    heartbeat_started = asyncio.Event()
    async with QueueService(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")) as service:
        worker = Worker(service, WorkerConfig(poll_interval=60, poll_backoff_max=None))
        worker._heartbeat_manager = cast("WorkerHeartbeatManager", _StartupHeartbeatManager(started=heartbeat_started))
        worker_task = asyncio.create_task(worker.start())

        try:
            await asyncio.wait_for(worker.wait_started(), timeout=1)

            assert heartbeat_started.is_set()
        finally:
            await worker.stop()
            await asyncio.wait_for(worker_task, timeout=1)


async def test_wait_started_propagates_heartbeat_startup_failure() -> "None":
    startup_error = RuntimeError("heartbeat startup failed")
    async with QueueService(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")) as service:
        worker = Worker(service)
        worker._heartbeat_manager = cast(
            "WorkerHeartbeatManager", _StartupHeartbeatManager(startup_error=startup_error)
        )
        worker_task = asyncio.create_task(worker.start())

        with pytest.raises(RuntimeError, match="heartbeat startup failed") as wait_started_error:
            await asyncio.wait_for(worker.wait_started(), timeout=1)
        with pytest.raises(RuntimeError, match="heartbeat startup failed") as worker_error:
            await worker_task

    assert wait_started_error.value is startup_error
    assert worker_error.value is startup_error


async def test_wait_started_observes_immediately_scheduled_second_start() -> "None":
    startup_error = RuntimeError("first heartbeat startup failed")
    heartbeat_started = asyncio.Event()
    async with QueueService(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")) as service:
        worker = Worker(service, WorkerConfig(poll_interval=60, poll_backoff_max=None))
        worker._heartbeat_manager = cast(
            "WorkerHeartbeatManager", _StartupHeartbeatManager(startup_error=startup_error)
        )
        first_task = asyncio.create_task(worker.start())

        with pytest.raises(RuntimeError, match="first heartbeat startup failed"):
            await worker.wait_started()
        with pytest.raises(RuntimeError, match="first heartbeat startup failed"):
            await first_task

        worker._heartbeat_manager = cast("WorkerHeartbeatManager", _StartupHeartbeatManager(started=heartbeat_started))
        second_task = asyncio.create_task(worker.start())

        try:
            await worker.wait_started()

            assert heartbeat_started.is_set()
        finally:
            await asyncio.sleep(0)
            await worker.stop()
            await asyncio.wait_for(second_task, timeout=1)


async def test_wait_started_isolates_concurrent_waiters_from_next_start_generation() -> "None":
    startup_error = RuntimeError("first generation failed")
    heartbeat_started = asyncio.Event()
    async with QueueService(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")) as service:
        worker = Worker(service, WorkerConfig(poll_interval=60, poll_backoff_max=None))
        manager = _RestartSchedulingHeartbeatManager(
            worker=worker, next_manager=_StartupHeartbeatManager(started=heartbeat_started), startup_error=startup_error
        )
        worker._heartbeat_manager = cast("WorkerHeartbeatManager", manager)
        waiters = [asyncio.create_task(worker.wait_started()) for _ in range(2)]
        first_task = asyncio.create_task(worker.start())

        waiter_results = await asyncio.gather(*waiters, return_exceptions=True)
        with pytest.raises(RuntimeError, match="first generation failed") as worker_error:
            await first_task

        second_task = manager.second_task
        assert second_task is not None
        try:
            await worker.wait_started()

            assert waiter_results == [startup_error, startup_error]
            assert worker_error.value is startup_error
            assert heartbeat_started.is_set()
        finally:
            await worker.stop()
            await asyncio.wait_for(second_task, timeout=1)


async def test_worker_heartbeat_miss_threshold_comes_from_config() -> "None":
    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")
    assert config.worker.heartbeat_miss_threshold == 2

    custom_config = QueueConfig(
        queue_backend="memory", worker=WorkerConfig(placement="external", heartbeat_miss_threshold=3)
    )
    assert custom_config.worker.heartbeat_miss_threshold == 3

    async with QueueService(custom_config) as service:
        worker = Worker(service, WorkerConfig(heartbeat_miss_threshold=custom_config.worker.heartbeat_miss_threshold))

    assert worker._heartbeat_manager._miss_threshold == 3


async def test_worker_heartbeat_jitter_comes_from_config() -> "None":
    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")
    assert config.worker.heartbeat_jitter_fraction == 0.1

    custom_config = WorkerConfig(heartbeat_jitter_fraction=0.0)
    async with QueueService(config) as service:
        worker = Worker(service, custom_config)

    assert worker._heartbeat_manager._jitter_fraction == 0.0


async def test_plugin_worker_uses_configured_heartbeat_miss_threshold() -> "None":
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="local",
            worker=WorkerConfig(placement="asgi", heartbeat_miss_threshold=5, poll_interval=0.01),
        )
    )
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app):
        worker = app.state["queue_worker"]

    assert worker._heartbeat_manager._miss_threshold == 5


async def test_execute_claimed_registers_and_unregisters() -> "None":
    events: "list[tuple[object, ...]]" = []
    backend = _HeartbeatCleanupRecordingBackend(events)

    @task("tasks.heartbeat_cleanup")
    async def heartbeat_cleanup() -> "str":
        return "ok"

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(heartbeat_cleanup)
        worker = Worker(service)
        worker._heartbeat_manager = cast("WorkerHeartbeatManager", _SpyHeartbeatManager(events))

        assert await worker.run_once() == 1
        await result.wait(timeout=1, poll_interval=0.01)

    assert events == [("register", result.id, 0), ("unregister", result.id)]


async def test_worker_start_stop_manages_tick() -> "None":
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=60, poll_backoff_max=None))
        worker_task = asyncio.create_task(worker.start())

        try:
            await _wait_for_heartbeat_manager_task(worker)
            manager_task = worker._heartbeat_manager._task
            assert manager_task is not None
            assert manager_task.done() is False

            await worker.stop()
            await asyncio.wait_for(worker_task, timeout=1)
        finally:
            if not worker_task.done():
                await worker.stop(force=True)
                with suppress(asyncio.CancelledError, asyncio.TimeoutError):
                    await asyncio.wait_for(worker_task, timeout=1)

    assert manager_task.done() is True


def test_no_per_task_heartbeat_coroutine() -> "None":
    assert not hasattr(Worker, "_heartbeat")


async def test_worker_wait_for_work_cancels_and_awaits_children_on_outer_cancellation() -> "None":
    cancelled: "list[str]" = []
    wakeup_entered = asyncio.Event()
    control_entered = asyncio.Event()

    class _BlockingWaitBackend(InMemoryQueueBackend):
        async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
            del timeout
            wakeup_entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.append("wakeup")
                raise
            return False

        async def wait_for_worker_control(self, *, worker_id: "str", timeout: "float | None" = None) -> "bool":
            del worker_id, timeout
            control_entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.append("control")
                raise
            return False

    backend = _BlockingWaitBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=30, poll_backoff_max=None))
        waiter = asyncio.create_task(worker._wait_for_work())
        await asyncio.wait_for(asyncio.gather(wakeup_entered.wait(), control_entered.wait()), timeout=1.0)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

    assert set(cancelled) == {"wakeup", "control"}


async def test_run_once_starts_heartbeat_tick_for_standalone_execution() -> "None":
    started = asyncio.Event()
    release = asyncio.Event()
    backend = _HeartbeatTouchRecordingBackend()

    @task("tasks.standalone_heartbeat")
    async def standalone_heartbeat() -> "str":
        started.set()
        await release.wait()
        return "ok"

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(standalone_heartbeat)
        worker = Worker(service, WorkerConfig(heartbeat_interval=0.01))

        assert await worker.run_once() == 1
        await asyncio.wait_for(started.wait(), timeout=1)
        await asyncio.wait_for(backend.touch_recorded.wait(), timeout=1)

        release.set()
        await result.wait(timeout=1, poll_interval=0.01)
        await _wait_for_worker_tasks_done(worker)

    assert backend.touch_calls
    assert backend.touch_calls[0][0].task_id == result.id
    assert worker._heartbeat_manager._task is not None
    assert worker._heartbeat_manager._task.done() is True


async def test_worker_stop_keeps_heartbeat_manager_running_until_drain_completes() -> "None":
    started = asyncio.Event()
    release = asyncio.Event()
    backend = _HeartbeatTouchRecordingBackend()

    @task("tasks.drain_heartbeat")
    async def drain_heartbeat() -> "str":
        started.set()
        await release.wait()
        return "ok"

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(drain_heartbeat)
        worker = Worker(service, WorkerConfig(heartbeat_interval=0.01, poll_interval=0.01))
        worker_task = asyncio.create_task(worker.start())

        await asyncio.wait_for(started.wait(), timeout=1)
        stop_task = asyncio.create_task(worker.stop())
        await asyncio.wait_for(backend.touch_recorded.wait(), timeout=1)
        manager_task = worker._heartbeat_manager._task
        assert manager_task is not None
        assert manager_task.done() is False
        assert stop_task.done() is False

        release.set()
        await asyncio.wait_for(stop_task, timeout=1)
        await asyncio.wait_for(worker_task, timeout=1)
        await result.refresh()

    assert result.status == "completed"
    assert manager_task.done() is True


async def test_execute_claimed_survives_unregister_failure() -> "None":
    events: "list[tuple[object, ...]]" = []
    backend = _HeartbeatCleanupRecordingBackend(events)

    @task("tasks.unregister_failure_cleanup")
    async def unregister_failure_cleanup() -> "str":
        return "ok"

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(unregister_failure_cleanup)
        worker = Worker(service)
        worker._heartbeat_manager = cast("WorkerHeartbeatManager", _FailingUnregisterHeartbeatManager(events))

        assert await worker.run_once() == 1
        await result.wait(timeout=1, poll_interval=0.01)
        await _wait_for_worker_tasks_done(worker)

    assert result.status == "completed"
    assert events == [("register", result.id, 0), ("unregister", result.id)]


async def test_worker_beat_delivers_metadata_on_next_heartbeat_tick() -> "None":
    beat_delivered = asyncio.Event()
    release = asyncio.Event()
    started = asyncio.Event()
    backend = _BeatMetadataRecordingBackend(beat_delivered)

    @task("tasks.beat_metadata")
    async def beat_metadata() -> "str":
        beat("row 30000")
        started.set()
        await release.wait()
        return "ok"

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(beat_metadata)
        worker = Worker(service, WorkerConfig(heartbeat_interval=0.01))

        try:
            assert await worker.run_once() == 1
            await asyncio.wait_for(started.wait(), timeout=1)
            await asyncio.wait_for(beat_delivered.wait(), timeout=1)
        finally:
            release.set()
            await result.wait(timeout=1, poll_interval=0.01)
            await _wait_for_worker_tasks_done(worker)
        stored = await backend.get_task(result.id)

    assert stored is not None
    assert stored.metadata["progress_detail"] == "row 30000"


async def test_worker_id_propagates_into_published_events() -> "None":
    sink = InMemoryQueueEventSink()

    @task("tasks.worker_id_event")
    async def worker_id_task() -> "str":
        return "ok"

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="local",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,))),
        )
    ) as service:
        result = await service.enqueue(worker_id_task)
        worker = Worker(service, WorkerConfig(id="worker-test"))

        assert await worker.run_once() == 1
        await result.wait(timeout=1, poll_interval=0.01)

    assert sink.events, "Expected lifecycle events to be published"
    lifecycle_types = {"task.started", "task.completed", "task.failed"}
    lifecycle_events = [event for event in sink.events if event.type in lifecycle_types]
    assert lifecycle_events, "Expected at least one lifecycle event"
    for event in lifecycle_events:
        assert event.worker_id == "worker-test"


async def test_worker_stop_cancels_stuck_task_after_drain_timeout() -> "None":
    started = asyncio.Event()
    cancelled = asyncio.Event()

    @task("tasks.stuck")
    async def stuck() -> "None":
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        result = await service.enqueue(stuck)
        worker = Worker(service, WorkerConfig(graceful_shutdown_timeout=0.01, final_cancel_timeout=0.2))
        worker_task = asyncio.create_task(worker.start())
        await asyncio.wait_for(started.wait(), timeout=1)

        await worker.stop()
        await asyncio.wait_for(worker_task, timeout=1)
        await result.refresh()

    assert cancelled.is_set()
    assert result.status == "running"


async def test_worker_reconciles_durable_running_cancellation() -> "None":
    started = asyncio.Event()
    stopped = asyncio.Event()

    @task("tasks.external_cancel")
    async def external_cancel() -> "None":
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            stopped.set()
            raise

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        result = await service.enqueue(external_cancel)
        worker = Worker(
            service, WorkerConfig(poll_interval=0.01, poll_backoff_max=None, cancellation_poll_interval=0.01)
        )
        worker_task = asyncio.create_task(worker.start())
        await asyncio.wait_for(started.wait(), timeout=1)

        assert await service.cancel_task(result.id, include_running=True) is True
        await asyncio.wait_for(stopped.wait(), timeout=1)
        await worker.stop()
        await asyncio.wait_for(worker_task, timeout=1)
        await result.refresh()

    assert result.status == "cancelled"


async def test_control_hint_interrupts_saturated_wait_and_cancels_running() -> "None":
    started = asyncio.Event()
    cancelled = asyncio.Event()

    @task("tasks.control_hint_cancel")
    async def control_hint_cancel() -> "None":
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        result = await service.enqueue(control_hint_cancel)
        backend = cast("InMemoryQueueBackend", service.get_queue_backend())
        worker = Worker(
            service,
            WorkerConfig(
                max_concurrency=1,
                poll_interval=30,
                poll_backoff_max=None,
                cancellation_poll_interval=30,
                reconcile_interval=3600,
            ),
        )
        worker_task = asyncio.create_task(worker.start())
        await asyncio.wait_for(started.wait(), timeout=1)
        await wait_until(lambda: backend._pending_read.has_pending, message="worker did not park in its saturated wait")

        assert await service.cancel_task(result.id, include_running=True) is True
        await asyncio.wait_for(cancelled.wait(), timeout=2)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)
        await result.refresh()

    assert result.status == "cancelled"


async def test_worker_control_read_failure_keeps_loop_alive(caplog: "pytest.LogCaptureFixture") -> "None":
    @task("tasks.after_control_failure")
    async def after_control_failure(value: "int") -> "int":
        return value + 1

    backend = _FailingControlReadInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=0.01))

        with caplog.at_level(logging.ERROR, logger="litestar_queues.worker"):
            worker_task = asyncio.create_task(worker.start())
            await asyncio.sleep(0)

            result = await service.enqueue(after_control_failure, 41)
            await result.wait(timeout=2, poll_interval=0.01)

            await worker.stop()
            with suppress(asyncio.CancelledError):
                await asyncio.wait_for(worker_task, timeout=1)

    assert result.status == "completed"
    assert result.result == 42
    assert backend.control_read_starts >= 1
    assert "Queue worker loop iteration failed" in caplog.text


async def test_dropped_control_hint_still_cancelled_by_durable_poll() -> "None":
    started = asyncio.Event()
    cancelled = asyncio.Event()

    @task("tasks.dropped_control_hint")
    async def dropped_control_hint() -> "None":
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    backend = _DroppedControlHintInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(dropped_control_hint)
        worker = Worker(
            service, WorkerConfig(poll_interval=0.01, poll_backoff_max=None, cancellation_poll_interval=0.01)
        )
        worker_task = asyncio.create_task(worker.start())
        await asyncio.wait_for(started.wait(), timeout=1)

        assert await service.cancel_task(result.id, include_running=True) is True
        await asyncio.wait_for(cancelled.wait(), timeout=2)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)
        await result.refresh()

    assert backend.control_notify_calls >= 1
    assert result.status == "cancelled"


async def test_heartbeat_claim_loss_cancels_running_coroutine() -> "None":
    started = asyncio.Event()
    cancelled = asyncio.Event()
    sink = InMemoryQueueEventSink()

    @task("tasks.claim_loss_cancel")
    async def claim_loss_cancel() -> "None":
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    backend = _ClaimLossInMemoryQueueBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="local",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,))),
        ),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(claim_loss_cancel)
        worker = Worker(service, WorkerConfig(heartbeat_interval=60, heartbeat_miss_threshold=1))

        assert await worker.run_once() == 1
        await asyncio.wait_for(started.wait(), timeout=1)
        running = next(iter(worker._running_tasks))

        backend.miss_all = True
        await worker._heartbeat_manager._tick()

        await asyncio.wait_for(cancelled.wait(), timeout=1)
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(running, timeout=1)
        stored = await backend.get_task(result.id)

    assert running.cancelled() is True
    assert backend.terminal_calls == []
    assert backend.interrupt_calls == []
    assert stored is not None
    assert stored.status == "running"
    claim_lost = [event for event in sink.events if event.type == "task.claim_lost"]
    assert len(claim_lost) == 1
    assert claim_lost[0].payload["phase"] == "heartbeat"


async def test_claim_loss_cancel_opt_out_preserves_run_to_completion() -> "None":
    started = asyncio.Event()
    release = asyncio.Event()
    finished = asyncio.Event()
    sink = InMemoryQueueEventSink()

    @task("tasks.claim_loss_no_cancel")
    async def claim_loss_no_cancel() -> "str":
        started.set()
        await release.wait()
        finished.set()
        return "ok"

    backend = _ClaimLossInMemoryQueueBackend(fence_terminal=True)
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="local",
            events=QueueEventsConfig(delivery=EventDeliveryConfig(sinks=(sink,))),
        ),
        queue_backend=backend,
    ) as service:
        result = await service.enqueue(claim_loss_no_cancel)
        worker = Worker(
            service, WorkerConfig(heartbeat_interval=60, heartbeat_miss_threshold=1, cancel_on_claim_loss=False)
        )

        assert await worker.run_once() == 1
        await asyncio.wait_for(started.wait(), timeout=1)
        running = next(iter(worker._running_tasks))

        backend.miss_all = True
        await worker._heartbeat_manager._tick()

        release.set()
        await asyncio.wait_for(running, timeout=1)

    assert finished.is_set() is True
    assert running.cancelled() is False
    assert backend.terminal_calls == [("complete_task", result.id)]
    phases = [event.payload["phase"] for event in sink.events if event.type == "task.claim_lost"]
    assert phases == ["heartbeat", "complete"]


async def test_plugin_shutdown_waits_for_in_flight_worker_task() -> "None":
    started = asyncio.Event()
    release = asyncio.Event()

    @task("tasks.plugin_drain")
    async def plugin_drain() -> "str":
        started.set()
        await release.wait()
        return "ok"

    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="local",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01, graceful_shutdown_timeout=1),
        )
    )
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app):
        service = app.state["queue_service"]
        result = await service.enqueue(plugin_drain)
        await asyncio.wait_for(started.wait(), timeout=1)
        release.set()

    await result.refresh()
    assert result.status == "completed"


async def test_plugin_logs_when_app_worker_task_dies(monkeypatch: "pytest.MonkeyPatch") -> "None":
    from litestar_queues import plugin as plugin_module

    messages: "list[tuple[str, dict[str, object]]]" = []

    def log_error(message: "str", **kwargs: "object") -> "None":
        messages.append((message, kwargs))

    monkeypatch.setattr(plugin_module, "Worker", _FailingWorker)
    plugin = QueuePlugin(
        QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="asgi"), execution_backend="local")
    )
    monkeypatch.setattr(plugin._logger, "error", log_error)
    app = Litestar(plugins=[plugin])

    async with plugin._lifespan(app):
        await asyncio.sleep(0)
        assert messages
        assert messages[0][0] == "In-app queue worker stopped unexpectedly"
        assert "exc_info" in messages[0][1]


async def test_sync_task_uses_configured_executor_and_preserves_task_context() -> "None":
    @task("tasks.sync_context")
    def sync_context(*, _task_context: "TaskExecutionContext") -> "dict[str, str | None]":
        context = get_current_task_context()
        assert context is not None
        return {
            "injected_task_id": _task_context.task_id,
            "context_task_id": context.task_id,
            "thread_name": threading.current_thread().name,
        }

    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="immediate",
            sync_thread_pool_size=1,
            sync_thread_name_prefix="lq",
        )
    ) as service:
        result = await service.enqueue(sync_context)

    assert isinstance(result.result, dict)
    assert result.result["injected_task_id"] == result.result["context_task_id"]
    assert str(result.result["thread_name"]).startswith("lq")


async def test_worker_empty_cycles_grow_and_clamp_to_configured_maximum() -> "None":
    backend = _RecordingTimeoutBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=1.0,
                poll_backoff_max=4.0,
                poll_backoff_multiplier=2.0,
                poll_jitter=0.0,
                reconcile_interval=3600.0,
            ),
        )
        worker_task = asyncio.create_task(worker.start())
        await _wait_for_timeouts(backend, count=5)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert backend.timeouts[:5] == [1.0, 2.0, 4.0, 4.0, 4.0]


async def test_worker_fixed_polling_unaffected_when_backoff_disabled() -> "None":
    """Omitting the maximum preserves the exact current fixed-interval sequence."""
    backend = _RecordingTimeoutBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=0.25, poll_backoff_max=None, reconcile_interval=3600.0))
        worker_task = asyncio.create_task(worker.start())
        await _wait_for_timeouts(backend, count=4)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert backend.timeouts[:4] == [0.25, 0.25, 0.25, 0.25]


async def test_adaptive_worker_makes_fewer_idle_claim_cycles_over_the_same_virtual_duration() -> "None":
    async def count_cycles(config: "WorkerConfig") -> "int":
        backend = _VirtualDurationBackend(duration=32.0)
        async with QueueService(
            QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
            queue_backend=backend,
        ) as service:
            worker = _CountingRunOnceWorker(service, config)
            worker_task = asyncio.create_task(worker.start())
            await asyncio.wait_for(backend.duration_reached.wait(), timeout=1)
            await worker.stop()
            with suppress(asyncio.CancelledError):
                await asyncio.wait_for(worker_task, timeout=1)
        return worker.run_once_calls

    fixed_cycles = await count_cycles(WorkerConfig(poll_interval=1.0, poll_backoff_max=None, reconcile_interval=3600.0))
    adaptive_cycles = await count_cycles(
        WorkerConfig(
            poll_interval=1.0,
            poll_backoff_max=8.0,
            poll_backoff_multiplier=2.0,
            poll_jitter=0.0,
            reconcile_interval=3600.0,
        )
    )

    assert adaptive_cycles < fixed_cycles
    assert (adaptive_cycles, fixed_cycles) == (7, 32)


async def test_worker_resets_backoff_after_claimed_work() -> "None":
    @task("tasks.backoff_reset_claim")
    async def backoff_reset_claim(value: "int") -> "int":
        return value

    backend = _RecordingTimeoutBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=0.5,
                poll_backoff_max=8.0,
                poll_backoff_multiplier=2.0,
                poll_jitter=0.0,
                reconcile_interval=3600.0,
            ),
        )
        worker_task = asyncio.create_task(worker.start())
        await _wait_for_timeouts(backend, count=3)

        result = await service.enqueue(backoff_reset_claim, 7)
        await result.wait(timeout=1, poll_interval=0.01)
        await _wait_for_timeouts(backend, count=4)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert backend.timeouts[:3] == [0.5, 1.0, 2.0]
    assert backend.timeouts[3] == 0.5


async def test_worker_resets_backoff_when_native_wait_returns_true() -> "None":
    backend = _NotifyOnCallInMemoryQueueBackend(notify_on_call=3)
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=1.0,
                poll_backoff_max=8.0,
                poll_backoff_multiplier=2.0,
                poll_jitter=0.0,
                reconcile_interval=3600.0,
            ),
        )
        worker_task = asyncio.create_task(worker.start())
        await _wait_for_timeouts(backend, count=4)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert backend.timeouts[:4] == [1.0, 2.0, 4.0, 1.0]


async def test_worker_resets_backoff_after_recoverable_loop_error(caplog: "pytest.LogCaptureFixture") -> "None":
    backend = _RecordingTimeoutBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = _RaiseOnThirdRunOnceWorker(
            service,
            WorkerConfig(
                poll_interval=0.05,
                poll_backoff_max=1.0,
                poll_backoff_multiplier=2.0,
                poll_jitter=0.0,
                reconcile_interval=3600.0,
            ),
        )
        with caplog.at_level(logging.ERROR, logger="litestar_queues.worker"):
            worker_task = asyncio.create_task(worker.start())
            await _wait_for_timeouts(backend, count=3)

            await worker.stop()
            with suppress(asyncio.CancelledError):
                await asyncio.wait_for(worker_task, timeout=1)

    assert backend.timeouts[:3] == [0.05, 0.1, 0.05]
    assert "Queue worker loop iteration failed" in caplog.text


async def test_worker_start_resets_backoff_state_on_each_call() -> "None":
    backend = _RecordingTimeoutBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=0.05,
                poll_backoff_max=1.0,
                poll_backoff_multiplier=2.0,
                poll_jitter=0.0,
                reconcile_interval=3600.0,
            ),
        )
        worker._current_poll_interval = 0.8

        worker_task = asyncio.create_task(worker.start())
        await _wait_for_timeouts(backend, count=1)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert backend.timeouts[0] == 0.05


async def test_worker_stop_interrupts_backoff_wait_without_extra_sleep() -> "None":
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        backend = cast("InMemoryQueueBackend", service.get_queue_backend())
        worker = Worker(
            service,
            WorkerConfig(poll_interval=60, poll_backoff_max=120, poll_backoff_multiplier=2.0, reconcile_interval=3600),
        )
        worker_task = asyncio.create_task(worker.start())
        await wait_until(
            lambda: backend._pending_read.has_pending, message="worker did not start its native wakeup read"
        )
        assert backend._pending_read.has_pending is True

        started = asyncio.get_running_loop().time()
        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)
        elapsed = asyncio.get_running_loop().time() - started

    assert elapsed < 1.0
    assert bool(backend._pending_read.has_pending) is False


async def test_worker_native_wait_consumes_backoff_timeout_without_additional_sleep(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    """A native (event-based) wait must not be followed by a redundant ``asyncio.sleep``."""
    sleep_calls: "list[float]" = []
    real_sleep = asyncio.sleep

    async def recording_sleep(delay: "float", result: "object" = None) -> "object":
        sleep_calls.append(delay)
        return await real_sleep(0, result)

    monkeypatch.setattr(asyncio, "sleep", recording_sleep)

    backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=0.01, poll_backoff_max=1.0, poll_backoff_multiplier=2.0, reconcile_interval=3600
            ),
        )
        await worker._wait_for_work()

    assert sleep_calls == []


async def test_worker_skips_jitter_sampling_when_backoff_disabled(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """Backoff disabled (maximum unset) preserves the fixed path without extra random calls."""
    from litestar_queues.worker import worker as worker_module

    def _boom() -> "float":
        msg = "jitter must not be sampled when backoff is disabled"
        raise AssertionError(msg)

    monkeypatch.setattr(worker_module, "_sample_symmetric_jitter", _boom)
    backend = _RecordingTimeoutBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=0.05, poll_backoff_max=None, poll_jitter=1.0))

        await worker._wait_for_work()

    assert backend.timeouts == [0.05]


async def test_worker_jitters_the_sampled_wait_without_mutating_stored_backoff_state(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    """Jitter perturbs only the sampled wait; the stored exponential state stays deterministic."""
    from litestar_queues.worker import worker as worker_module

    monkeypatch.setattr(worker_module, "_sample_symmetric_jitter", lambda: 1.0)
    backend = _RecordingTimeoutBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=1.0,
                poll_backoff_max=8.0,
                poll_backoff_multiplier=2.0,
                poll_jitter=0.5,
                reconcile_interval=3600.0,
            ),
        )
        worker_task = asyncio.create_task(worker.start())
        await _wait_for_timeouts(backend, count=3)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert backend.timeouts[:3] == [1.5, 3.0, 6.0]


async def test_worker_wait_is_clamped_to_next_due_scheduled_work() -> "None":
    """A long backoff wait must never sleep past a known scheduled/retry due time.

    No backend notifies a worker the instant a record's scheduled time
    arrives, so an already-grown backoff wait could otherwise sleep well
    past known future work; ``time_until_next_due`` must clamp it down.
    """
    backend = _NextDueRecordingBackend(due_in=0.02)
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=1.0,
                poll_backoff_max=30.0,
                poll_backoff_multiplier=2.0,
                poll_jitter=0.0,
                reconcile_interval=3600.0,
            ),
        )
        worker._current_poll_interval = 10.0

        await worker._wait_for_work()

    assert backend.timeouts == [0.02]


async def test_worker_wait_uses_backoff_when_backend_reports_no_upcoming_due_work() -> "None":
    """When the backend cannot answer (or has no upcoming work), the backoff wait is unclamped."""
    backend = _NextDueRecordingBackend(due_in=None)
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=1.0,
                poll_backoff_max=30.0,
                poll_backoff_multiplier=2.0,
                poll_jitter=0.0,
                reconcile_interval=3600.0,
            ),
        )
        worker._current_poll_interval = 5.0

        await worker._wait_for_work()

    assert backend.timeouts == [5.0]


async def test_worker_skips_next_due_query_when_backoff_disabled() -> "None":
    """The fixed (backoff-disabled) path never queries the backend for upcoming due work."""
    backend = _NextDueQueryCountingBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(service, WorkerConfig(poll_interval=0.01, poll_backoff_max=None))

        await worker._wait_for_work()

    assert backend.next_due_calls == 0


async def test_worker_discovers_scheduled_task_without_waiting_full_backoff() -> "None":
    """A near-due scheduled task wakes the worker well before an already-grown backoff wait would.

    Exercises the real InMemoryQueueBackend's time_until_next_due
    implementation end-to-end, not a test double: the scheduled record is
    not yet due at enqueue time, so no notification fires for it, and only
    the next-due clamp on the (already large) backoff wait can prevent the
    worker from sleeping past its due time.
    """

    @task("tasks.due_soon")
    async def due_soon() -> "str":
        return "ok"

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=0.05, poll_backoff_max=30.0, poll_backoff_multiplier=2.0, reconcile_interval=3600.0
            ),
        )
        worker._current_poll_interval = 20.0
        worker_task = asyncio.create_task(worker.start())

        result = await service.enqueue(due_soon, run_after=0.05)
        await result.wait(timeout=2, poll_interval=0.01)

        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(worker_task, timeout=1)

    assert result.status == "completed"


def test_next_backoff_interval_grows_and_clamps_to_maximum() -> "None":
    from litestar_queues.worker.worker import _next_backoff_interval

    assert _next_backoff_interval(1.0, base=1.0, maximum=4.0, multiplier=2.0) == 2.0
    assert _next_backoff_interval(2.0, base=1.0, maximum=4.0, multiplier=2.0) == 4.0
    assert _next_backoff_interval(4.0, base=1.0, maximum=4.0, multiplier=2.0) == 4.0


def test_next_backoff_interval_never_drops_below_base() -> "None":
    from litestar_queues.worker.worker import _next_backoff_interval

    assert _next_backoff_interval(0.1, base=1.0, maximum=4.0, multiplier=1.0) == 1.0


def test_apply_jitter_clamps_deterministic_endpoints(monkeypatch: "pytest.MonkeyPatch") -> "None":
    from litestar_queues.worker import worker as worker_module

    monkeypatch.setattr(worker_module, "_sample_symmetric_jitter", lambda: 1.0)
    assert worker_module._apply_jitter(2.0, base=1.0, maximum=4.0, jitter=0.5) == 3.0

    monkeypatch.setattr(worker_module, "_sample_symmetric_jitter", lambda: -1.0)
    assert worker_module._apply_jitter(2.0, base=1.0, maximum=4.0, jitter=0.5) == 1.0

    monkeypatch.setattr(worker_module, "_sample_symmetric_jitter", lambda: 1.0)
    assert worker_module._apply_jitter(4.0, base=1.0, maximum=4.0, jitter=1.0) == 4.0


def test_apply_jitter_is_a_noop_when_jitter_is_zero(monkeypatch: "pytest.MonkeyPatch") -> "None":
    from litestar_queues.worker import worker as worker_module

    def _boom() -> "float":
        msg = "jitter must not be sampled when the ratio is zero"
        raise AssertionError(msg)

    monkeypatch.setattr(worker_module, "_sample_symmetric_jitter", _boom)
    assert worker_module._apply_jitter(2.0, base=1.0, maximum=4.0, jitter=0.0) == 2.0


async def _wait_for_timeouts(
    backend: "_RecordingTimeoutBackend | _NotifyOnCallInMemoryQueueBackend", *, count: "int", timeout: "float" = 1.0
) -> "None":
    deadline = asyncio.get_running_loop().time() + timeout
    while len(backend.timeouts) < count:
        if asyncio.get_running_loop().time() > deadline:
            pytest.fail(f"backend did not observe {count} wait_for_wakeups calls; got {backend.timeouts!r}")
        await asyncio.sleep(0)


async def _wait_for_record_status(result: "TaskResult", expected_status: "str", *, timeout: "float" = 1.0) -> "None":
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        await result.refresh()
        if result.status == expected_status:
            return
        await asyncio.sleep(0.01)
    pytest.fail(f"record {result.id} did not reach {expected_status!r}; status={result.status!r}")


async def _wait_for_heartbeat_manager_task(worker: "Worker", *, timeout: "float" = 1.0) -> "None":
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if hasattr(worker, "_heartbeat_manager") and worker._heartbeat_manager._task is not None:
            return
        await asyncio.sleep(0.01)
    pytest.fail("heartbeat manager task was not started")


async def _wait_for_worker_tasks_done(worker: "Worker", *, timeout: "float" = 1.0) -> "None":
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if not worker._running_tasks:
            return
        await asyncio.sleep(0.01)
    pytest.fail("worker tasks did not finish")


class _CountingWaitEvent:
    """Asyncio-event double that counts how many native reads are created."""

    def __init__(self) -> "None":
        self.waits = 0
        self._event = asyncio.Event()

    def is_set(self) -> "bool":
        return self._event.is_set()

    def set(self) -> "None":
        self._event.set()

    def clear(self) -> "None":
        self._event.clear()

    async def wait(self) -> "bool":
        self.waits += 1
        return await self._event.wait()


class _FailingReadInMemoryQueueBackend(InMemoryQueueBackend):
    """Memory backend whose first native read raises to model a listener failure."""

    __slots__ = ("_fail_pending", "read_starts")

    def __init__(self) -> "None":
        super().__init__()
        self.read_starts = 0
        self._fail_pending = True

    async def _native_read(self) -> "bool":
        self.read_starts += 1
        if self._fail_pending:
            self._fail_pending = False
            msg = "listener boom"
            raise RuntimeError(msg)
        return await self._notification_event.wait()

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        if not self._pending_read.has_pending and self._notification_event.is_set():
            self._notification_event.clear()
            return True
        task = await self._pending_read.race(self._native_read, timeout)
        if task is None:
            return False
        exc = task.exception()
        if exc is not None:
            raise exc
        task.result()
        self._notification_event.clear()
        return True


class _FailingControlReadInMemoryQueueBackend(InMemoryQueueBackend):
    """Memory backend whose first worker-control read raises."""

    __slots__ = ("_control_fail_pending", "control_read_starts")

    def __init__(self) -> "None":
        super().__init__()
        self.control_read_starts = 0
        self._control_fail_pending = True

    async def wait_for_worker_control(self, *, worker_id: "str", timeout: "float | None" = None) -> "bool":
        self.control_read_starts += 1
        if self._control_fail_pending:
            self._control_fail_pending = False
            msg = "control listener boom"
            raise RuntimeError(msg)
        return await super().wait_for_worker_control(worker_id=worker_id, timeout=timeout)


class _DroppedControlHintInMemoryQueueBackend(InMemoryQueueBackend):
    """Memory backend that emits control hints nobody ever receives."""

    __slots__ = ("control_notify_calls",)

    def __init__(self) -> "None":
        super().__init__()
        self.control_notify_calls = 0

    async def notify_worker_control(self, worker_id: "str | None") -> "None":
        del worker_id
        self.control_notify_calls += 1

    async def wait_for_worker_control(self, *, worker_id: "str", timeout: "float | None" = None) -> "bool":
        del worker_id
        if timeout is not None:
            await asyncio.sleep(timeout)
        return False


class _DroppedNotificationInMemoryQueueBackend(InMemoryQueueBackend):
    """Memory backend that never emits wakeups, forcing durable polling."""

    __slots__ = ("notify_calls",)

    def __init__(self) -> "None":
        super().__init__()
        self.notify_calls = 0

    async def notify_new_task(self, record: "QueuedTaskRecord") -> "None":
        self.notify_calls += 1


class _ClaimNextRecordingInMemoryQueueBackend(InMemoryQueueBackend):
    __slots__ = ("claim_next_calls", "claim_task_calls", "list_pending_calls")

    def __init__(self) -> "None":
        super().__init__()
        self.claim_next_calls: "list[tuple[tuple[str, ...], str | None]]" = []
        self.claim_task_calls: "list[object]" = []
        self.list_pending_calls: "list[tuple[int, str | None, str | None]]" = []

    async def claim_many(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> 'list["QueuedTaskRecord"]':
        return await BaseQueueBackend.claim_many(
            self, limit=limit, queues=queues, execution_backend=execution_backend, queue_limits=queue_limits
        )

    async def claim_many_with_expired(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> 'tuple[list["QueuedTaskRecord"], list["QueuedTaskRecord"]]':
        return await BaseQueueBackend.claim_many_with_expired(
            self, limit=limit, queues=queues, execution_backend=execution_backend, queue_limits=queue_limits
        )

    async def claim_next(
        self, *, queues: "tuple[str, ...]" = (), execution_backend: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        self.claim_next_calls.append((queues, execution_backend))
        for queue in queues or (None,):
            records = await InMemoryQueueBackend.list_pending(
                self, limit=1, queue=queue, execution_backend=execution_backend
            )
            if not records:
                continue
            claimed = await InMemoryQueueBackend.claim_task(self, records[0].id)
            if claimed is not None:
                return claimed
        return None

    async def claim_task(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        self.claim_task_calls.append(task_id)
        return await super().claim_task(
            task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
        )

    async def list_pending(
        self, *, limit: "int" = 1, queue: "str | None" = None, execution_backend: "str | None" = None
    ) -> 'list["QueuedTaskRecord"]':
        self.list_pending_calls.append((limit, queue, execution_backend))
        return await super().list_pending(limit=limit, queue=queue, execution_backend=execution_backend)


class _ClaimManyRecordingInMemoryQueueBackend(_ClaimNextRecordingInMemoryQueueBackend):
    __slots__ = ("claim_many_calls",)

    def __init__(self) -> "None":
        super().__init__()
        self.claim_many_calls: "list[tuple[int, tuple[str, ...], str | None]]" = []

    async def claim_many(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> 'list["QueuedTaskRecord"]':
        self.claim_many_calls.append((limit, queues, execution_backend))
        records: 'list["QueuedTaskRecord"]' = []
        for queue in queues or (None,):
            if len(records) >= limit:
                break
            for pending in await InMemoryQueueBackend.list_pending(
                self, limit=limit - len(records), queue=queue, execution_backend=execution_backend
            ):
                claimed = await InMemoryQueueBackend.claim_task(self, pending.id)
                if claimed is not None:
                    records.append(claimed)
        return records


class _ClaimLossInMemoryQueueBackend(InMemoryQueueBackend):
    """Memory backend that can force heartbeat misses and fence terminal writes."""

    __slots__ = ("fence_terminal", "interrupt_calls", "miss_all", "terminal_calls")

    def __init__(self, *, fence_terminal: "bool" = False) -> "None":
        super().__init__()
        self.miss_all = False
        self.fence_terminal = fence_terminal
        self.terminal_calls: "list[tuple[str, UUID]]" = []
        self.interrupt_calls: "list[UUID]" = []

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        if self.miss_all:
            return HeartbeatTouchResult(missed_task_ids={touch.task_id for touch in touches})
        return await super().touch_heartbeats(touches)

    async def complete_task(
        self,
        task_id: "UUID",
        *,
        result: "Any" = None,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        self.terminal_calls.append(("complete_task", task_id))
        if self.fence_terminal:
            return None
        return await super().complete_task(
            task_id,
            result=result,
            expected_retry_count=expected_retry_count,
            expected_execution_ref=expected_execution_ref,
        )

    async def fail_task(
        self,
        task_id: "UUID",
        error: "str",
        *,
        retry: "bool" = True,
        expected_retry_count: "int | None" = None,
        retry_at: "datetime | None" = None,
        queued_at: "datetime | None" = None,
        expected_execution_ref: "str | None" = None,
        expected_status: 'Literal["running", "unclaimed"]' = "running",
        clear_execution_ref: "bool" = False,
    ) -> "QueuedTaskRecord | None":
        self.terminal_calls.append(("fail_task", task_id))
        if self.fence_terminal:
            return None
        return await super().fail_task(
            task_id,
            error,
            retry=retry,
            expected_retry_count=expected_retry_count,
            retry_at=retry_at,
            queued_at=queued_at,
            expected_execution_ref=expected_execution_ref,
            expected_status=expected_status,
            clear_execution_ref=clear_execution_ref,
        )

    async def interrupt_task(
        self, task_id: "UUID", *, expected_retry_count: "int", worker_id: "str", queued_at: "datetime"
    ) -> "QueuedTaskRecord | None":
        self.interrupt_calls.append(task_id)
        return await super().interrupt_task(
            task_id, expected_retry_count=expected_retry_count, worker_id=worker_id, queued_at=queued_at
        )


class _HeartbeatCleanupRecordingBackend(InMemoryQueueBackend):
    __slots__ = ("events",)

    def __init__(self, events: "list[tuple[object, ...]]") -> "None":
        super().__init__()
        self.events = events

    async def null_heartbeats(self, task_ids: "list[UUID]", *, expected_retry_count: "int | None" = None) -> "None":
        self.events.append(("null_heartbeats", tuple(task_ids), expected_retry_count))
        await super().null_heartbeats(task_ids, expected_retry_count=expected_retry_count)


class _HeartbeatTouchRecordingBackend(InMemoryQueueBackend):
    __slots__ = ("touch_calls", "touch_recorded")

    def __init__(self) -> "None":
        super().__init__()
        self.touch_calls: "list[tuple[HeartbeatTouch, ...]]" = []
        self.touch_recorded = asyncio.Event()

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        self.touch_calls.append(tuple(touches))
        self.touch_recorded.set()
        return await super().touch_heartbeats(touches)


class _BeatMetadataRecordingBackend(InMemoryQueueBackend):
    __slots__ = ("beat_delivered",)

    def __init__(self, beat_delivered: "asyncio.Event") -> "None":
        super().__init__()
        self.beat_delivered = beat_delivered

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        result = await super().touch_heartbeats(touches)
        for touch in touches:
            stored = await self.get_task(touch.task_id)
            if stored is not None and stored.metadata.get("progress_detail") == "row 30000":
                self.beat_delivered.set()
        return result


class _CountingInMemoryQueueBackend(InMemoryQueueBackend):
    __slots__ = ("expire_calls", "list_running_external_calls", "list_running_external_limits", "requeue_calls")

    def __init__(self) -> "None":
        super().__init__()
        self.expire_calls: "list[int | None]" = []
        self.requeue_calls: "list[timedelta]" = []
        self.list_running_external_calls = 0
        self.list_running_external_limits: "list[int | None]" = []

    async def list_running_external(self, *, limit: "int | None" = None) -> 'list["QueuedTaskRecord"]':
        self.list_running_external_calls += 1
        self.list_running_external_limits.append(limit)
        return await super().list_running_external(limit=limit)

    async def requeue_stale_running(
        self, *, stale_after: "timedelta", limit: "int | None" = None
    ) -> "StaleTaskRecoveryResult":
        self.requeue_calls.append(stale_after)
        return await super().requeue_stale_running(stale_after=stale_after, limit=limit)

    async def expire_overdue(self, *, limit: "int | None" = None) -> 'list["QueuedTaskRecord"]':
        self.expire_calls.append(limit)
        return await super().expire_overdue(limit=limit)

    async def acquire_worker_lock(self, name: "str", *, ttl: "timedelta") -> "bool":
        """Always grant, so cadence tests measure cadence rather than fleet locking."""
        del name, ttl
        return True


class _LockingCountingInMemoryQueueBackend(_CountingInMemoryQueueBackend):
    __slots__ = ("_held_locks", "lock_calls")

    def __init__(self) -> "None":
        super().__init__()
        self._held_locks: "set[str]" = set()
        self.lock_calls: "list[str]" = []

    async def acquire_worker_lock(self, name: "str", *, ttl: "timedelta") -> "bool":
        del ttl
        self.lock_calls.append(name)
        if name in self._held_locks:
            return False
        self._held_locks.add(name)
        return True


class _DispatchRecordingExecutionBackend(BaseExecutionBackend):
    __slots__ = ("dispatched",)

    def __init__(self) -> "None":
        super().__init__()
        self.dispatched: 'list["QueuedTaskRecord"]' = []

    @property
    def is_external(self) -> "bool":
        return True

    async def dispatch(self, service: "QueueService", record: "QueuedTaskRecord") -> "str":
        del service
        self.dispatched.append(record)
        return "external/jobs/1"


class _FailingWorker:
    __slots__ = ()

    def __init__(self, *_args: "object", **_kwargs: "object") -> "None":
        pass

    async def start(self) -> "None":
        msg = "worker boom"
        raise RuntimeError(msg)

    async def stop(self, *, force: "bool" = False) -> "bool":
        return False


class _SpyHeartbeatManager:
    __slots__ = ("_registrations", "_task", "events")

    def __init__(self, events: "list[tuple[object, ...]]") -> "None":
        self.events = events
        self._registrations: "dict[UUID, None]" = {}
        self._task: "asyncio.Task[None] | None" = None

    @property
    def has_registrations(self) -> "bool":
        return bool(self._registrations)

    def register(self, task_id: "UUID", *, expected_retry_count: "int | None") -> "None":
        self._registrations[task_id] = None
        self.events.append(("register", task_id, expected_retry_count))

    def unregister(self, task_id: "UUID") -> "None":
        self._registrations.pop(task_id, None)
        self.events.append(("unregister", task_id))

    def record_failure(self, exc: "BaseException", message: "str" = "") -> "None":
        return None

    async def start(self) -> "None":
        return None

    async def aclose(self) -> "None":
        return None


class _StartupHeartbeatManager(_SpyHeartbeatManager):
    __slots__ = ("_started", "_startup_error")

    def __init__(
        self, *, started: "asyncio.Event | None" = None, startup_error: "BaseException | None" = None
    ) -> "None":
        super().__init__([])
        self._started = started
        self._startup_error = startup_error

    async def start(self) -> "None":
        if self._startup_error is not None:
            raise self._startup_error
        if self._started is not None:
            self._started.set()


class _RestartSchedulingHeartbeatManager(_SpyHeartbeatManager):
    __slots__ = ("_next_manager", "_startup_error", "_worker", "second_task")

    def __init__(
        self, *, worker: "Worker", next_manager: "_SpyHeartbeatManager", startup_error: "BaseException"
    ) -> "None":
        super().__init__([])
        self._worker = worker
        self._next_manager = next_manager
        self._startup_error = startup_error
        self.second_task: "asyncio.Task[None] | None" = None

    async def start(self) -> "None":
        self._worker._heartbeat_manager = cast("WorkerHeartbeatManager", self._next_manager)
        self.second_task = asyncio.create_task(self._worker.start())
        raise self._startup_error


class _FailingUnregisterHeartbeatManager(_SpyHeartbeatManager):
    __slots__ = ()

    def unregister(self, task_id: "UUID") -> "None":
        self._registrations.pop(task_id, None)
        self.events.append(("unregister", task_id))
        msg = "heartbeat unregister failed"
        raise RuntimeError(msg)


class _TransientRunOnceWorker(Worker):
    __slots__ = ("recovered", "run_once_calls")

    def __init__(self, service: "QueueService", *, recovered: "asyncio.Event", poll_interval: "float") -> "None":
        super().__init__(service, WorkerConfig(poll_interval=poll_interval))
        self.recovered = recovered
        self.run_once_calls = 0

    async def run_once(self) -> "int":
        self.run_once_calls += 1
        if self.run_once_calls == 1:
            msg = "transient backend failure"
            raise RuntimeError(msg)
        self.recovered.set()
        await self.stop()
        return 0


class _RecordingTimeoutBackend(InMemoryQueueBackend):
    """Memory backend double that records requested wait timeouts without sleeping.

    Acts as a fake clock for adaptive-backoff assertions: no real time passes,
    so the sequence of ``timeout`` values requested by the worker is the only
    signal under test.
    """

    __slots__ = ("timeouts",)

    def __init__(self) -> "None":
        super().__init__()
        self.timeouts: "list[float | None]" = []

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        self.timeouts.append(timeout)
        return False


class _VirtualDurationBackend(InMemoryQueueBackend):
    """Polling backend whose timeout requests advance a deterministic clock."""

    __slots__ = ("duration", "duration_reached", "elapsed")

    def __init__(self, *, duration: "float") -> "None":
        super().__init__()
        self.duration = duration
        self.duration_reached = asyncio.Event()
        self.elapsed = 0.0

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        assert timeout is not None
        if self.elapsed + timeout >= self.duration:
            self.duration_reached.set()
            await asyncio.Event().wait()
        self.elapsed += timeout
        return False


class _NotifyOnCallInMemoryQueueBackend(InMemoryQueueBackend):
    """Memory backend double whose native wait reports a notification on one call."""

    __slots__ = ("notify_on_call", "timeouts")

    def __init__(self, *, notify_on_call: "int") -> "None":
        super().__init__()
        self.timeouts: "list[float | None]" = []
        self.notify_on_call = notify_on_call

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        self.timeouts.append(timeout)
        return len(self.timeouts) == self.notify_on_call


class _RaiseOnThirdRunOnceWorker(Worker):
    """Worker double whose third ``run_once`` call raises to exercise loop-error recovery."""

    __slots__ = ("run_once_calls",)

    def __init__(self, *args: "Any", **kwargs: "Any") -> "None":
        super().__init__(*args, **kwargs)
        self.run_once_calls = 0

    async def run_once(self) -> "int":
        self.run_once_calls += 1
        if self.run_once_calls == 3:
            msg = "transient backend failure"
            raise RuntimeError(msg)
        return 0


class _CountingRunOnceWorker(Worker):
    """Worker double that records empty claim cycles."""

    __slots__ = ("run_once_calls",)

    def __init__(self, *args: "Any", **kwargs: "Any") -> "None":
        super().__init__(*args, **kwargs)
        self.run_once_calls = 0

    async def run_once(self) -> "int":
        self.run_once_calls += 1
        return 0


class _NextDueRecordingBackend(InMemoryQueueBackend):
    """Memory backend double with a fixed, controllable ``time_until_next_due`` answer."""

    __slots__ = ("due_in", "timeouts")

    def __init__(self, *, due_in: "float | None") -> "None":
        super().__init__()
        self.timeouts: "list[float | None]" = []
        self.due_in = due_in

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        self.timeouts.append(timeout)
        return False

    async def time_until_next_due(self, *, queues: "tuple[str, ...]" = ()) -> "float | None":
        del queues
        return self.due_in


class _NextDueQueryCountingBackend(InMemoryQueueBackend):
    """Memory backend double that counts ``time_until_next_due`` calls."""

    __slots__ = ("next_due_calls",)

    def __init__(self) -> "None":
        super().__init__()
        self.next_due_calls = 0

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        del timeout
        return False

    async def time_until_next_due(self, *, queues: "tuple[str, ...]" = ()) -> "float | None":
        self.next_due_calls += 1
        return await super().time_until_next_due(queues=queues)


async def test_worker_logs_shutdown_requeue_backend_failure(caplog: "pytest.LogCaptureFixture") -> "None":
    started = asyncio.Event()

    @task("tasks.shutdown_requeue_error")
    async def blocking() -> "None":
        started.set()
        await asyncio.Event().wait()

    async def failing_interrupt(*args: "Any", **kwargs: "Any") -> "QueuedTaskRecord | None":
        msg = "backend down"
        raise RuntimeError(msg)

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        result = await service.enqueue(blocking)
        backend = service.get_queue_backend()
        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(type(backend), "interrupt_task", failing_interrupt, raising=True)
            worker = Worker(
                service,
                WorkerConfig(
                    placement="external",
                    requeue_on_shutdown=True,
                    graceful_shutdown_timeout=0.05,
                    final_cancel_timeout=1.0,
                ),
            )
            worker_task = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), timeout=2)
            with caplog.at_level(logging.ERROR):
                await asyncio.wait_for(worker.stop(), timeout=5)
            await asyncio.wait_for(worker_task, timeout=5)

    errors = [record for record in caplog.records if record.levelno >= logging.ERROR]
    assert errors, "Expected the failed shutdown requeue to be logged at ERROR"
    assert any(str(result.id) in str(record.__dict__.get("task_id")) for record in errors)


async def test_worker_warns_when_shutdown_requeue_loses_its_fence(caplog: "pytest.LogCaptureFixture") -> "None":
    started = asyncio.Event()

    @task("tasks.shutdown_requeue_fence")
    async def blocking() -> "None":
        started.set()
        await asyncio.Event().wait()

    async def lost_fence(*args: "Any", **kwargs: "Any") -> "QueuedTaskRecord | None":
        return None

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        await service.enqueue(blocking)
        backend = service.get_queue_backend()
        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(type(backend), "interrupt_task", lost_fence, raising=True)
            worker = Worker(
                service,
                WorkerConfig(
                    placement="external",
                    requeue_on_shutdown=True,
                    graceful_shutdown_timeout=0.05,
                    final_cancel_timeout=1.0,
                ),
            )
            worker_task = asyncio.create_task(worker.start())
            await asyncio.wait_for(started.wait(), timeout=2)
            with caplog.at_level(logging.WARNING):
                await asyncio.wait_for(worker.stop(), timeout=5)
            await asyncio.wait_for(worker_task, timeout=5)

    assert any(
        record.levelno == logging.WARNING and "fence" in record.getMessage().lower() for record in caplog.records
    )


async def test_worker_nulls_heartbeats_for_tasks_that_survive_cancellation() -> "None":
    started = asyncio.Event()
    hang = asyncio.Event()

    @task("tasks.undead")
    async def undead() -> "None":
        started.set()
        try:
            await hang.wait()
        except asyncio.CancelledError:
            await hang.wait()

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        result = await service.enqueue(undead)
        backend = service.get_queue_backend()
        worker = Worker(
            service, WorkerConfig(placement="external", graceful_shutdown_timeout=0.05, final_cancel_timeout=0.1)
        )
        worker_task = asyncio.create_task(worker.start())
        await asyncio.wait_for(started.wait(), timeout=2)
        await wait_until(lambda: _has_heartbeat(backend, result.id), timeout=5)

        await asyncio.wait_for(worker.stop(), timeout=5)
        stored = await backend.get_task(result.id)
        assert stored is not None
        assert stored.status == "running"
        assert stored.heartbeat_at is None

        hang.set()
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(worker_task, timeout=5)


async def _has_heartbeat(backend: "BaseQueueBackend", task_id: "UUID") -> "bool":
    record = await backend.get_task(task_id)
    return record is not None and record.heartbeat_at is not None


async def test_claim_loss_cancel_closes_the_dependency_scope() -> "None":
    """mgy.1's claim-loss cancel must not strand an attempt-scoped resource."""
    import asyncio

    from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
    from litestar_queues.task import clear_task_registry
    from litestar_queues.worker import Worker

    clear_task_registry()
    events: list[str] = []

    class CapturingProvider:
        def __call__(self, task_obj: "Any", record: "Any", context: "Any") -> "Any":
            return self

        async def __aenter__(self) -> dict[str, object]:
            events.append("acquire")
            return {}

        async def __aexit__(
            self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: object
        ) -> bool:
            events.append(exc_type.__name__ if exc_type else "None")
            events.append("cleanup")
            return False

    started = asyncio.Event()
    block = asyncio.Event()

    @task("scoped.claim_loss")
    async def run() -> str:
        events.append("body")
        started.set()
        await block.wait()
        return "done"

    config = QueueConfig(
        worker=WorkerConfig(
            placement="external", heartbeat_miss_threshold=1, cancel_on_claim_loss=True, max_concurrency=1
        ),
        queue_backend="memory",
        task_dependency_provider=cast("Any", CapturingProvider()),
    )
    async with QueueService(config) as service:
        worker = Worker(service)
        record = await service.enqueue("scoped.claim_loss", retries=0)

        backend = service.get_queue_backend()
        claimed = await backend.claim_task(record.id)
        assert claimed is not None

        exec_task = worker._track_execution(claimed)
        await started.wait()

        from litestar_queues.models import HeartbeatTouchResult

        async def patched_touch(*args: Any, **kwargs: Any) -> HeartbeatTouchResult:
            return HeartbeatTouchResult(missed_task_ids={record.id}, touched_task_ids=set())

        with mock.patch(
            "litestar_queues.backends.memory.backend.InMemoryQueueBackend.touch_heartbeats",
            autospec=True,
            side_effect=patched_touch,
        ):
            await worker._heartbeat_manager._tick()

        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(exec_task, timeout=1.0)

    assert events == ["acquire", "body", "CancelledError", "cleanup"]


async def test_dependency_scope_closes_before_shutdown_requeue() -> "None":
    """A resource is released before the record is handed back to the queue."""
    import asyncio

    from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
    from litestar_queues.task import clear_task_registry
    from litestar_queues.worker import Worker

    clear_task_registry()
    events: list[str] = []

    class CapturingProvider:
        def __call__(self, task_obj: "Any", record: "Any", context: "Any") -> "Any":
            return self

        async def __aenter__(self) -> dict[str, object]:
            events.append("acquire")
            return {}

        async def __aexit__(
            self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: object
        ) -> bool:
            events.append(exc_type.__name__ if exc_type else "None")
            events.append("cleanup")
            return False

    started = asyncio.Event()

    @task("scoped.shutdown")
    async def run() -> str:
        events.append("body")
        started.set()
        await asyncio.Event().wait()
        return "done"

    config = QueueConfig(
        worker=WorkerConfig(
            placement="external",
            requeue_on_shutdown=True,
            max_concurrency=1,
            graceful_shutdown_timeout=0.05,
            final_cancel_timeout=1.0,
        ),
        queue_backend="memory",
        task_dependency_provider=cast("Any", CapturingProvider()),
    )
    async with QueueService(config) as service:
        original_interrupt = service.interrupt_task

        async def patched_interrupt(*args: Any, **kwargs: Any) -> None:
            events.append("interrupt")
            await original_interrupt(*args, **kwargs)

        with mock.patch(
            "litestar_queues.service.QueueService.interrupt_task", autospec=True, side_effect=patched_interrupt
        ):
            worker = Worker(service)
            worker_task = asyncio.create_task(worker.start())

            await service.enqueue("scoped.shutdown", retries=0)
            await started.wait()

            await worker.stop()
            await worker_task

    assert events == ["acquire", "body", "CancelledError", "cleanup", "interrupt"]


async def test_dependency_scope_closes_when_shutdown_requeue_is_disabled() -> "None":
    """A resource is released before the record is handed back to the queue."""
    import asyncio

    from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
    from litestar_queues.task import clear_task_registry
    from litestar_queues.worker import Worker

    clear_task_registry()
    events: list[str] = []

    class CapturingProvider:
        def __call__(self, task_obj: "Any", record: "Any", context: "Any") -> "Any":
            return self

        async def __aenter__(self) -> dict[str, object]:
            events.append("acquire")
            return {}

        async def __aexit__(
            self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: object
        ) -> bool:
            events.append("cleanup")
            return False

    started = asyncio.Event()

    @task("scoped.shutdown_no_requeue")
    async def run() -> str:
        events.append("body")
        started.set()
        await asyncio.Event().wait()
        return "done"

    config = QueueConfig(
        worker=WorkerConfig(
            placement="external",
            requeue_on_shutdown=False,
            max_concurrency=1,
            graceful_shutdown_timeout=0.05,
            final_cancel_timeout=1.0,
        ),
        queue_backend="memory",
        task_dependency_provider=cast("Any", CapturingProvider()),
    )
    async with QueueService(config) as service:
        original_interrupt = service.interrupt_task

        async def patched_interrupt(*args: "Any", **kwargs: "Any") -> "None":
            events.append("interrupt")
            await original_interrupt(*args, **kwargs)

        with mock.patch(
            "litestar_queues.service.QueueService.interrupt_task", autospec=True, side_effect=patched_interrupt
        ):
            worker = Worker(service)
            worker_task = asyncio.create_task(worker.start())

            await service.enqueue("scoped.shutdown_no_requeue", retries=0)
            await started.wait()

            await worker.stop()
            await worker_task

    assert events == ["acquire", "body", "cleanup"]
    assert "interrupt" not in events


async def test_second_cancel_during_cleanup_does_not_reenter_cleanup() -> "None":
    import asyncio
    import contextlib

    from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
    from litestar_queues.task import clear_task_registry
    from litestar_queues.worker import Worker

    clear_task_registry()
    events: list[str] = []
    cleanup_started = asyncio.Event()

    class HangingProvider:
        def __call__(self, task_obj: "Any", record: "Any", context: "Any") -> "Any":
            return self

        async def __aenter__(self) -> "dict[str, object]":
            return {}

        async def __aexit__(
            self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: object
        ) -> bool:
            events.append("cleanup")
            cleanup_started.set()
            await asyncio.Event().wait()
            return False

    started = asyncio.Event()

    @task("scoped.hanging_cleanup")
    async def run() -> str:
        started.set()
        await asyncio.Event().wait()
        return "done"

    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        task_dependency_provider=cast("Any", HangingProvider()),
    )
    async with QueueService(config) as service:
        worker = Worker(service)
        task_result = await service.enqueue("scoped.hanging_cleanup", retries=0)
        assert task_result.record is not None

        exec_task = worker._track_execution(task_result.record)
        await started.wait()

        exec_task.cancel()
        await cleanup_started.wait()

        exec_task.cancel()

        with contextlib.suppress(asyncio.CancelledError):
            await exec_task

    assert events.count("cleanup") == 1


async def test_hanging_cleanup_does_not_block_worker_shutdown() -> "None":
    import asyncio

    from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
    from litestar_queues.task import clear_task_registry
    from litestar_queues.worker import Worker

    clear_task_registry()

    class HangingProvider:
        def __call__(self, task_obj: "Any", record: "Any", context: "Any") -> "Any":
            return self

        async def __aenter__(self) -> "dict[str, object]":
            return {}

        async def __aexit__(
            self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: object
        ) -> bool:
            await asyncio.Event().wait()
            return False

    started = asyncio.Event()

    @task("scoped.hanging_shutdown")
    async def run() -> str:
        started.set()
        await asyncio.Event().wait()
        return "done"

    config = QueueConfig(
        worker=WorkerConfig(placement="external", graceful_shutdown_timeout=0.05, final_cancel_timeout=0.2),
        queue_backend="memory",
        task_dependency_provider=cast("Any", HangingProvider()),
    )
    async with QueueService(config) as service:
        worker = Worker(service)
        worker_task = asyncio.create_task(worker.start())

        await service.enqueue("scoped.hanging_shutdown", retries=0)
        await started.wait()

        res = await asyncio.wait_for(worker.stop(), timeout=5.0)
        assert res is True
        assert len(worker._running_tasks) == 1
        await worker_task


async def test_cleanup_cancelled_midway_is_logged_not_raised(caplog: "pytest.LogCaptureFixture") -> "None":
    import asyncio
    import logging

    from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
    from litestar_queues.task import clear_task_registry
    from litestar_queues.worker import Worker

    clear_task_registry()
    cleanup_started = asyncio.Event()
    crash_msg = "Midway crash"

    class HangingProvider:
        def __call__(self, task_obj: "Any", record: "Any", context: "Any") -> "Any":
            return self

        async def __aenter__(self) -> "dict[str, object]":
            return {}

        async def __aexit__(
            self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: object
        ) -> bool:
            cleanup_started.set()
            raise RuntimeError(crash_msg)

    started = asyncio.Event()

    @task("scoped.midway_cancel")
    async def run() -> str:
        started.set()
        await asyncio.sleep(5)
        return "done"

    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        task_dependency_provider=cast("Any", HangingProvider()),
    )

    with caplog.at_level(logging.ERROR, logger=config.names.logger("service")):
        async with QueueService(config) as service:
            worker = Worker(service)
            task_result = await service.enqueue("scoped.midway_cancel", retries=0)
            assert task_result.record is not None

            exec_task = worker._track_execution(task_result.record)
            await started.wait()

            exec_task.cancel()
            await cleanup_started.wait()

            cancelled_caught = False
            try:
                await exec_task
            except asyncio.CancelledError:
                cancelled_caught = True
            assert cancelled_caught is True

            matching_records = [
                rec for rec in caplog.records if rec.message == "Queue task dependency scope cleanup failed"
            ]
            assert matching_records
    record = matching_records[0]
    payload = getattr(record, "queue_task_event_payload", {})
    assert payload.get("primary_error") == "CancelledError"


@pytest.mark.parametrize("invalid_retention", [0.0, -5.0])
async def test_worker_config_rejects_non_positive_terminal_retention(invalid_retention: "float") -> "None":
    with pytest.raises(QueueConfigurationError, match="terminal_retention must be greater than 0"):
        WorkerConfig(terminal_retention=invalid_retention)


@pytest.mark.parametrize("invalid_interval", [0.0, -1.0])
async def test_worker_config_rejects_non_positive_terminal_check_interval(invalid_interval: "float") -> "None":
    with pytest.raises(QueueConfigurationError, match="terminal_check_interval must be greater than 0"):
        WorkerConfig(terminal_check_interval=invalid_interval)


async def test_worker_maybe_cleanup_terminal_sweeps_expired_terminal_records() -> "None":
    backend = InMemoryQueueBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", terminal_retention=60.0, terminal_check_interval=10.0),
            queue_backend="memory",
        ),
        queue_backend=backend,
    ) as service:
        worker = Worker(service)
        old_record = await backend.enqueue("tasks.terminal.old")
        await backend.claim_task(old_record.id)
        completed_old = await backend.complete_task(old_record.id)
        assert completed_old is not None
        completed_old.completed_at = datetime.now(UTC) - timedelta(seconds=120)

        fresh_record = await backend.enqueue("tasks.terminal.fresh")
        await backend.claim_task(fresh_record.id)
        await backend.complete_task(fresh_record.id)

        await worker._maybe_cleanup_terminal()

        assert await backend.get_task(old_record.id) is None
        assert await backend.get_task(fresh_record.id) is not None


async def test_worker_inherits_backend_terminal_ttl_when_terminal_retention_unset() -> "None":
    config = QueueConfig(
        worker=WorkerConfig(placement="external"), queue_backend=RedisBackendConfig(terminal_ttl=900.0)
    )
    service = QueueService(config, queue_backend=InMemoryQueueBackend())
    worker = Worker(service)

    assert worker._terminal_retention == timedelta(seconds=900.0)


@pytest.mark.parametrize("threaded_heartbeat", [False, True])
async def test_worker_preserves_unsealed_kwargs_across_assign_worker(threaded_heartbeat: "bool") -> "None":
    import time

    from litestar_queues.task import clear_task_registry

    clear_task_registry()
    observed: "list[str]" = []
    threaded_touches: "list[int]" = []

    class _SealProtector:
        def __init__(self) -> "None":
            self._counter = 0

        def seal(self, task_name: "str", kwargs: "dict[str, Any]") -> "dict[str, Any]":
            del task_name
            self._counter += 1
            return {"secret": f"sealed:{self._counter}:{kwargs['secret']}"}

        def unseal(self, task_name: "str", kwargs: "dict[str, Any]") -> "dict[str, Any]":
            del task_name
            _, _, plaintext = str(kwargs["secret"]).split(":", 2)
            return {"secret": plaintext}

    @task("tasks.worker_protected_secret")
    async def worker_protected_secret(secret: "str") -> "str":
        observed.append(secret)
        if threaded_heartbeat:
            time.sleep(0.15)  # noqa: ASYNC251 - intentionally block event loop to verify threaded heartbeat.
        return secret

    class _TrackedInMemoryBackend(InMemoryQueueBackend):
        def open_threaded_heartbeater(self) -> "Any":
            inner = super().open_threaded_heartbeater()

            class _TrackedHeartbeater:
                def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
                    threaded_touches.append(len(touches))
                    return inner.touch_heartbeats(touches)

                def close(self) -> "None":
                    inner.close()

            return _TrackedHeartbeater()

    backend = _TrackedInMemoryBackend()

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="local",
        payload_protector=_SealProtector(),
        worker=WorkerConfig(
            placement="external",
            poll_interval=0.01,
            heartbeat_interval=0.03,
            heartbeat_jitter_fraction=0.0,
            threaded_heartbeat=threaded_heartbeat,
        ),
    )
    async with QueueService(config, queue_backend=backend) as service:
        worker = Worker(service)
        assert worker._heartbeat_manager._threaded is threaded_heartbeat
        result = await service.enqueue(worker_protected_secret, secret="top-secret")
        assert await worker.run_once() == 1
        await result.wait(timeout=2.0, poll_interval=0.01)
        stored = await backend.get_task(result.id)

    assert observed == ["top-secret"]
    assert result.status == "completed"
    assert result.result == "top-secret"
    assert stored is not None
    assert stored.kwargs == {"secret": "sealed:1:top-secret"}
    if threaded_heartbeat:
        assert len(threaded_touches) >= 2
    else:
        assert threaded_touches == []


async def test_worker_drains_task_claimed_after_stop_side_drain_completed() -> "None":
    """A task tracked after ``stop()`` finished an empty drain is still awaited on shutdown."""
    clear_task_registry()
    claim_entered = asyncio.Event()
    release_claim = asyncio.Event()
    task_started = asyncio.Event()
    release_task = asyncio.Event()
    completed_marker: "list[str]" = []

    @task("tasks.late_claim_drain")
    async def late_claim_task() -> "str":
        task_started.set()
        await release_task.wait()
        completed_marker.append("done")
        return "finished"

    class _GatedClaimBackend(InMemoryQueueBackend):
        async def claim_many_with_expired(
            self,
            *,
            limit: "int",
            queues: "tuple[str, ...]" = (),
            execution_backend: "str | None" = None,
            queue_limits: "Mapping[str, int] | None" = None,
        ) -> "tuple[list[QueuedTaskRecord], list[QueuedTaskRecord]]":
            if not claim_entered.is_set():
                claim_entered.set()
                await release_claim.wait()
            return await super().claim_many_with_expired(
                limit=limit, queues=queues, execution_backend=execution_backend, queue_limits=queue_limits
            )

    backend = _GatedClaimBackend()
    config = QueueConfig(
        queue_backend="memory",
        execution_backend="local",
        worker=WorkerConfig(placement="external", poll_interval=0.01, graceful_shutdown_timeout=2.0),
    )
    async with QueueService(config, queue_backend=backend) as service:
        result = await service.enqueue(late_claim_task)
        worker = Worker(service)
        worker_task = asyncio.create_task(worker.start())
        await asyncio.wait_for(claim_entered.wait(), timeout=2.0)

        await worker.stop()
        release_claim.set()
        await asyncio.wait_for(task_started.wait(), timeout=2.0)
        assert not worker_task.done()

        release_task.set()
        await asyncio.wait_for(worker_task, timeout=2.0)
        stored = await backend.get_task(result.id)

    assert completed_marker == ["done"]
    assert stored is not None
    assert stored.status == "completed"
    assert stored.result == "finished"


@pytest.mark.parametrize(("control_mode", "expected_outcome"), [("timeout", False), ("signal", None), ("error", False)])
async def test_worker_wait_for_work_handles_control_task_completing_before_wakeup(
    control_mode: "str", expected_outcome: "bool | None"
) -> "None":
    """A control timeout advances adaptive backoff, a signal leaves it unchanged, and a control error keeps waiting for wakeups."""

    class _ControlFirstBackend(_RecordingTimeoutBackend):
        __slots__ = ()

        async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
            self.timeouts.append(timeout)
            if control_mode == "error":
                await asyncio.sleep(0.01)
                return False
            await asyncio.Event().wait()
            return False

        async def wait_for_worker_control(self, *, worker_id: "str", timeout: "float | None" = None) -> "bool":
            del worker_id, timeout
            if control_mode == "signal":
                return True
            if control_mode == "error":
                msg = "control listener boom"
                raise RuntimeError(msg)
            return False

    backend = _ControlFirstBackend()
    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local"),
        queue_backend=backend,
    ) as service:
        worker = Worker(
            service,
            WorkerConfig(
                poll_interval=0.5,
                poll_backoff_max=4.0,
                poll_backoff_multiplier=2.0,
                poll_jitter=0.0,
                reconcile_interval=3600.0,
            ),
        )
        outcome = await worker._wait_for_work()
        assert outcome is expected_outcome

        if control_mode == "timeout":
            worker_task = asyncio.create_task(worker.start())
            await _wait_for_timeouts(backend, count=4)
            await worker.stop()
            with suppress(asyncio.CancelledError):
                await asyncio.wait_for(worker_task, timeout=1)
            assert backend.timeouts[1:4] == [0.5, 1.0, 2.0]


async def test_worker_wait_bounded_on_past_due_work() -> "None":
    """Past-due unclaimable work falls back to poll_interval instead of spinning at timeout=0."""

    class _PastDueBackend(InMemoryQueueBackend):
        __slots__ = ("waits",)

        def __init__(self) -> "None":
            super().__init__()
            self.waits = 0

        async def time_until_next_due(self, *, queues: "tuple[str, ...]" = ()) -> "float | None":
            del queues
            return 0.0

        async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
            self.waits += 1
            return await super().wait_for_wakeups(timeout=timeout)

    backend = _PastDueBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", poll_interval=0.05, poll_backoff_max=5.0, poll_jitter=0.0),
            queue_backend="memory",
            execution_backend="local",
        ),
        queue_backend=backend,
    ) as service:
        worker = Worker(service)
        task = asyncio.create_task(worker.start())
        await asyncio.sleep(0.22)
        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1)

    assert 1 <= backend.waits <= 10


async def test_worker_wait_bounded_and_delivers_wakeup_with_failing_control_listener() -> "None":
    """A failing control listener logs once per wait cycle without spinning or dropping wakeups."""

    class _BadControlBackend(InMemoryQueueBackend):
        __slots__ = ("control_calls", "wakeup_result")

        def __init__(self) -> "None":
            super().__init__()
            self.control_calls = 0
            self.wakeup_result: "bool | None" = None

        async def wait_for_worker_control(self, *, worker_id: "str", timeout: "float | None" = None) -> "bool":
            del worker_id, timeout
            self.control_calls += 1
            msg = "control acl denied"
            raise RuntimeError(msg)

        async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
            if self.wakeup_result is not None:
                await asyncio.sleep(0.01)
                return self.wakeup_result
            return await super().wait_for_wakeups(timeout=timeout)

    backend = _BadControlBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", poll_interval=0.05, poll_backoff_max=5.0, poll_jitter=0.0),
            queue_backend="memory",
            execution_backend="local",
        ),
        queue_backend=backend,
    ) as service:
        worker = Worker(service)
        backend.wakeup_result = True
        assert await asyncio.wait_for(worker._wait_for_work(), timeout=0.5) is True

        backend.wakeup_result = None
        backend.control_calls = 0
        task = asyncio.create_task(worker.start())
        await asyncio.sleep(0.22)
        await worker.stop()
        with suppress(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=1)

    assert 1 <= backend.control_calls <= 10


async def test_worker_force_stop_preserves_and_drains_task_claimed_during_cancel() -> "None":
    """Force stop hands off only the cancelled snapshot and leaves late arrivals to drain."""
    clear_task_registry()
    nulled_ids: "list[UUID]" = []

    class _TrackingNullBackend(InMemoryQueueBackend):
        async def null_heartbeats(self, task_ids: "list[UUID]", *, expected_retry_count: "int | None" = None) -> "None":
            nulled_ids.extend(task_ids)
            await super().null_heartbeats(task_ids, expected_retry_count=expected_retry_count)

    entered_a = asyncio.Event()
    release_a = asyncio.Event()
    late_done = asyncio.Event()

    @task("tasks.force_stop_survivor")
    async def survivor() -> "str":
        entered_a.set()
        try:
            await release_a.wait()
        except asyncio.CancelledError:
            await asyncio.sleep(0.15)
            raise
        return "a"

    @task("tasks.force_stop_late_claim")
    async def late() -> "str":
        await asyncio.sleep(0.05)
        late_done.set()
        return "b"

    backend = _TrackingNullBackend()
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external", final_cancel_timeout=0.03, graceful_shutdown_timeout=0.5),
            queue_backend="memory",
            execution_backend="local",
        ),
        queue_backend=backend,
    ) as service:
        res_a = await service.enqueue(survivor)
        res_b = await service.enqueue(late)
        claimed_a, _ = await service.claim_task(res_a.id)
        assert claimed_a is not None
        worker = Worker(service)
        worker._track_execution(claimed_a)
        await asyncio.wait_for(entered_a.wait(), timeout=1.0)

        stop_task = asyncio.create_task(worker.stop(force=True))
        await asyncio.sleep(0.005)
        claimed_b, _ = await service.claim_task(res_b.id)
        assert claimed_b is not None
        late_task = worker._track_execution(claimed_b)

        await asyncio.wait_for(stop_task, timeout=1.0)
        assert worker._shutdown_drained is False
        assert nulled_ids == [res_a.id]

        await worker._drain_running()
        assert late_done.is_set()
        assert late_task.done()
        release_a.set()
