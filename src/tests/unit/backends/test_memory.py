import asyncio
import threading
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID, uuid4

import pytest

from litestar_queues import (
    EventHistoryConfig,
    HeartbeatTouch,
    QueueConfig,
    QueueService,
    StaleTaskRecoveryResult,
    TaskListPage,
    TaskRequest,
    WorkerConfig,
    task,
)
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.backends.base import ThreadedHeartbeater
from litestar_queues.events import (
    QueueEvent,
    QueueEventActor,
    QueueEventsConfig,
    publish_task_event,
    publish_task_log,
    publish_task_progress,
)
from litestar_queues.events.query import QueueEventQuery
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.task import clear_task_registry
from tests.helpers._timing import MutableClock

if TYPE_CHECKING:
    from collections.abc import Sequence

    from litestar_queues.models import TaskStatus

pytestmark = pytest.mark.anyio


@pytest.fixture(autouse=True)
def clean_task_registry() -> "None":
    clear_task_registry()


async def test_memory_backend_deduplicates_active_keys_and_replaces_terminal_keys() -> "None":
    backend = InMemoryQueueBackend()

    first = await backend.enqueue("tasks.sync", kwargs={"account_id": "acct-1"}, key="sync:acct-1")
    duplicate = await backend.enqueue("tasks.sync", kwargs={"account_id": "acct-2"}, key="sync:acct-1")

    assert duplicate.id == first.id
    assert duplicate.kwargs == {"account_id": "acct-1"}

    await backend.complete_task(first.id, result={"ok": True})
    replacement = await backend.enqueue("tasks.sync", kwargs={"account_id": "acct-2"}, key="sync:acct-1")

    assert replacement.id != first.id
    assert replacement.kwargs == {"account_id": "acct-2"}


async def test_memory_backend_event_log_records_task_history_with_custom_detail() -> "None":
    @task("tasks.memory_event_history")
    async def memory_event_history() -> "str":
        await publish_task_log("loaded", payload={"stage": "load", "duration_ms": 7})
        await publish_task_progress(current=2, total=4, payload={"stage": "load", "duration_ms": 5})
        await publish_task_event("task.event", message="custom", payload={"stage": "store", "duration_ms": 11})
        return "ok"

    event_log_config = EventHistoryConfig(batch_size=100, flush_interval=60)
    async with QueueService(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="immediate",
            events=QueueEventsConfig(history=event_log_config),
        )
    ) as service:
        result = await service.enqueue(memory_event_history)
        event_log = service.get_queue_backend().get_event_log(event_log_config)
        assert event_log is not None
        records = (await event_log.query_events(QueueEventQuery(task_id=str(result.id)))).items
        task_name_records = (
            await event_log.query_events(QueueEventQuery(task_name=memory_event_history.name, limit=2))
        ).items

    assert [record.event_type for record in records] == [
        "task.started",
        "task.log",
        "task.progress",
        "task.event",
        "task.completed",
    ]
    assert [record.sequence for record in task_name_records] == [1, 2]
    custom = next(record for record in records if record.event_type == "task.event")
    assert custom.message == "custom"
    assert custom.detail == {"stage": "store", "duration_ms": 11}


async def test_memory_backend_event_log_is_bounded_and_cleanup_is_queryable() -> "None":
    event_log_config = EventHistoryConfig(memory_capacity=3)
    backend = InMemoryQueueBackend(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(history=event_log_config),
        )
    )
    event_log = backend.get_event_log(event_log_config)
    assert event_log is not None

    for index in range(5):
        await event_log.publish_event(
            QueueEvent(
                type="task.log",
                scope="task",
                task_id=f"task-{index}",
                task_name="tasks.bounded",
                sequence=index,
                payload={"index": index},
                occurred_at=datetime(2026, 1, 1, 0, 0, index, tzinfo=UTC),
            )
        )

    records = (await event_log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items
    cutoff = datetime(2026, 1, 1, 0, 0, 4, tzinfo=UTC)
    first_deleted = await event_log.cleanup_events(before=cutoff, limit=1)
    after_first = (await event_log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items
    second_deleted = await event_log.cleanup_events(before=cutoff, limit=1)
    after_second = (await event_log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items
    final_deleted = await event_log.cleanup_events(before=cutoff, limit=1)
    after_final = (await event_log.query_events(QueueEventQuery(task_name="tasks.bounded"))).items

    assert [record.detail["index"] for record in records] == [2, 3, 4]
    assert first_deleted == 1
    assert [record.detail["index"] for record in after_first] == [3, 4]
    assert second_deleted == 1
    assert [record.detail["index"] for record in after_second] == [4]
    assert final_deleted == 0
    assert [record.detail["index"] for record in after_final] == [4]


async def test_memory_backend_event_log_records_and_filters_the_actor() -> "None":
    event_log_config = EventHistoryConfig()
    backend = InMemoryQueueBackend(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(history=event_log_config),
        )
    )
    event_log = backend.get_event_log(event_log_config)
    assert event_log is not None

    await event_log.publish_event(
        QueueEvent(
            type="task.log",
            scope="task",
            task_name="tasks.actor",
            actor=QueueEventActor(type="user", id="u-1", name="Alice"),
            payload={"index": 0},
        )
    )
    await event_log.publish_event(
        QueueEvent(
            type="task.log",
            scope="task",
            task_name="tasks.actor",
            actor=QueueEventActor(type="service", id="svc-1"),
            payload={"index": 1},
        )
    )
    await event_log.publish_event(
        QueueEvent(type="task.log", scope="task", task_name="tasks.actor", payload={"index": 2})
    )

    recorded = (await event_log.query_events(QueueEventQuery(task_name="tasks.actor"))).items
    assert [(record.actor_type, record.actor_id) for record in recorded] == [
        ("user", "u-1"),
        ("service", "svc-1"),
        (None, None),
    ]


async def test_memory_backend_clear_clears_event_log() -> "None":
    event_log_config = EventHistoryConfig()
    backend = InMemoryQueueBackend(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            events=QueueEventsConfig(history=event_log_config),
        )
    )
    event_log = backend.get_event_log(event_log_config)
    assert event_log is not None

    await event_log.publish_event(QueueEvent(type="task.log", scope="task", task_name="tasks.clear"))
    await backend.clear()

    assert (await event_log.query_events(QueueEventQuery(task_name="tasks.clear"))).items == []


async def test_memory_backend_claims_due_tasks_by_priority_and_marks_lifecycle() -> "None":
    backend = InMemoryQueueBackend()
    later = datetime.now(UTC) + timedelta(minutes=5)

    low = await backend.enqueue("tasks.low", priority=1)
    scheduled = await backend.enqueue("tasks.later", priority=100, scheduled_at=later)
    high = await backend.enqueue("tasks.high", priority=10)

    claimed = await backend.claim_next()

    assert claimed is not None
    assert claimed.id == high.id
    assert claimed.status == "running"
    assert claimed.started_at is not None
    assert await backend.get_task(low.id) is low
    assert (await backend.get_task(scheduled.id)) is scheduled


async def test_memory_backend_statistics_can_filter_by_queue() -> "None":
    backend = InMemoryQueueBackend()
    billing = await backend.enqueue("tasks.billing", queue="billing")
    await backend.enqueue("tasks.reports", queue="reports")
    claimed = await backend.claim_task(billing.id)
    assert claimed is not None
    await backend.complete_task(billing.id)

    global_statistics = await backend.get_statistics()
    billing_statistics = await backend.get_statistics(queue="billing")
    missing_statistics = await backend.get_statistics(queue="missing")

    assert global_statistics.total == 2
    assert billing_statistics.completed == 1
    assert billing_statistics.total == 1
    assert missing_statistics.total == 0


async def test_memory_backend_fail_task_retries_then_fails_permanently() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.flaky", max_retries=1)

    await backend.claim_task(record.id)
    retried = await backend.fail_task(record.id, "first failure")

    assert retried is record
    assert retried.status == "pending"
    assert retried.retry_count == 1

    await backend.claim_task(record.id)
    failed = await backend.fail_task(record.id, "second failure")

    assert failed is record
    assert failed.status == "failed"
    assert failed.error == "second failure"
    assert failed.completed_at is not None


async def test_memory_backend_retry_refreshes_queue_order_and_respects_delay() -> "None":
    backend = InMemoryQueueBackend()
    first = await backend.enqueue("tasks.first", max_retries=1)
    claimed = await backend.claim_task(first.id)
    assert claimed is not None
    waiting = await backend.enqueue("tasks.waiting")
    queued_at = datetime.now(UTC)
    retry_at = queued_at + timedelta(minutes=1)

    retried = await backend.fail_task(first.id, "retry", queued_at=queued_at, retry_at=retry_at)

    assert retried is first
    assert retried.status == "scheduled"
    assert retried.queued_at == queued_at
    assert await backend.claim_next() is waiting
    assert await backend.claim_task(first.id) is None


async def test_memory_backend_zero_delay_retry_sorts_behind_waiting_work() -> "None":
    backend = InMemoryQueueBackend()
    first = await backend.enqueue("tasks.first", max_retries=1)
    claimed = await backend.claim_task(first.id)
    assert claimed is not None
    waiting = await backend.enqueue("tasks.waiting")

    retried = await backend.fail_task(first.id, "retry", queued_at=datetime.now(UTC))

    assert retried is first
    assert retried.status == "pending"
    assert (await backend.claim_next()) is waiting


async def test_memory_backend_only_cancels_running_tasks_when_explicitly_allowed() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.running_cancel")
    claimed = await backend.claim_task(record.id)
    assert claimed is not None

    assert await backend.cancel_task(record.id) is False
    assert await backend.cancel_task(record.id, include_running=True) is True

    stored = await backend.get_task(record.id)
    assert stored is record
    assert stored.status == "cancelled"
    assert stored.completed_at is not None
    assert stored.heartbeat_at is None


async def test_memory_backend_bulk_cancels_matching_domain_predicate() -> "None":
    backend = InMemoryQueueBackend()
    first = await backend.enqueue(
        "tasks.bulk_cancel", kwargs={"workspace_id": "workspace-1", "other": "kept"}, metadata={"kind": "refresh"}
    )
    running = await backend.enqueue("tasks.bulk_cancel", kwargs={"workspace_id": "workspace-1"})
    wrong_workspace = await backend.enqueue("tasks.bulk_cancel", kwargs={"workspace_id": "workspace-2"})
    wrong_task = await backend.enqueue("tasks.other", kwargs={"workspace_id": "workspace-1"})
    claimed = await backend.claim_task(running.id)
    assert claimed is not None

    cancelled = await backend.cancel_tasks(
        task_name="tasks.bulk_cancel", kwargs={"workspace_id": "workspace-1"}, include_running=True
    )

    assert cancelled == 2
    stored_first = await backend.get_task(first.id)
    stored_running = await backend.get_task(running.id)
    stored_wrong_workspace = await backend.get_task(wrong_workspace.id)
    stored_wrong_task = await backend.get_task(wrong_task.id)

    assert stored_first is not None
    assert stored_running is not None
    assert stored_wrong_workspace is not None
    assert stored_wrong_task is not None
    assert stored_first.status == "cancelled"
    assert stored_running.status == "cancelled"
    assert stored_wrong_workspace.status == "pending"
    assert stored_wrong_task.status == "pending"


async def test_memory_backend_requeues_stale_running_task_when_policy_allows() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.stale", max_retries=1, metadata={"requeue_on_stale": True})
    claimed = await backend.claim_task(record.id)
    assert claimed is not None
    claimed.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)

    result = await backend.requeue_stale_running(stale_after=timedelta(seconds=1))
    stored = await backend.get_task(record.id)

    assert result.requeued == 1
    assert result.failed == 0
    assert result.skipped == 0
    assert stored is record
    assert stored.status == "pending"
    assert stored.retry_count == 1
    assert stored.started_at is None
    assert stored.heartbeat_at is None


async def test_memory_backend_demotes_stale_requeue_priority_and_preserves_prior_error() -> "None":
    backend = InMemoryQueueBackend(config=QueueConfig(stale_requeue_priority=4))
    record = await backend.enqueue(
        "tasks.stale_demote", priority=10, max_retries=2, metadata={"requeue_on_stale": True}
    )
    first_claim = await backend.claim_task(record.id)
    assert first_claim is not None
    retried = await backend.fail_task(record.id, "first failure")
    assert retried is record
    second_claim = await backend.claim_task(record.id)
    assert second_claim is not None
    second_claim.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)

    result = await backend.requeue_stale_running(stale_after=timedelta(seconds=1))
    stored = await backend.get_task(record.id)

    assert result.requeued == 1
    assert stored is record
    assert stored.status == "pending"
    assert stored.retry_count == 2
    assert stored.priority == 4
    assert stored.error == "first failure"


async def test_memory_backend_fails_stale_running_task_when_retries_are_exhausted() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.stale_exhausted", max_retries=0, metadata={"requeue_on_stale": True})
    claimed = await backend.claim_task(record.id)
    assert claimed is not None
    claimed.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)

    result = await backend.requeue_stale_running(stale_after=timedelta(seconds=1))
    stored = await backend.get_task(record.id)

    assert result.requeued == 0
    assert result.failed == 1
    assert result.handler_needed == 0
    assert stored is record
    assert stored.status == "failed"
    assert stored.error == "Task heartbeat stale"
    assert stored.completed_at is not None
    assert stored.heartbeat_at is None


async def test_memory_backend_fails_stale_running_task_when_requeue_policy_is_disabled() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.stale_no_requeue", max_retries=3, metadata={"requeue_on_stale": False})
    claimed = await backend.claim_task(record.id)
    assert claimed is not None
    claimed.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)

    result = await backend.requeue_stale_running(stale_after=timedelta(seconds=1))
    stored = await backend.get_task(record.id)

    assert result.requeued == 0
    assert result.failed == 1
    assert result.handler_needed == 1
    assert stored is record
    assert stored.status == "failed"
    assert stored.retry_count == 0
    assert stored.error == "Task heartbeat stale"


async def test_memory_backend_heartbeat_is_fenced_by_status_and_retry_count() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.heartbeat", max_retries=1)

    claimed = await backend.claim_task(record.id)
    assert claimed is not None
    result = await backend.touch_heartbeats([
        HeartbeatTouch(task_id=record.id, expected_retry_count=claimed.retry_count + 1),
        HeartbeatTouch(
            task_id=record.id, expected_retry_count=claimed.retry_count, metadata_patch={"progress_detail": "row 200"}
        ),
    ])
    stored = await backend.get_task(record.id)

    assert result.touched_task_ids == {record.id}
    assert result.missed_task_ids == {record.id}
    assert stored is record
    assert stored.metadata["progress_detail"] == "row 200"


async def test_memory_backend_touch_heartbeats_acquires_lock_once() -> "None":
    backend = InMemoryQueueBackend()
    first = await backend.enqueue("tasks.heartbeat.first")
    second = await backend.enqueue("tasks.heartbeat.second")
    first_claimed = await backend.claim_task(first.id)
    second_claimed = await backend.claim_task(second.id)
    lock = _CountingAsyncLock()
    backend._lock = cast("Any", lock)

    assert first_claimed is not None
    assert second_claimed is not None

    result = await backend.touch_heartbeats([
        HeartbeatTouch(task_id=first.id, expected_retry_count=first_claimed.retry_count),
        HeartbeatTouch(task_id=second.id, expected_retry_count=second_claimed.retry_count),
    ])

    assert lock.entries == 1
    assert result.touched_task_ids == {first.id, second.id}
    assert result.missed_task_ids == set()


async def test_memory_backend_enqueue_many_acquires_lock_once_and_sets_event_once() -> "None":
    backend = InMemoryQueueBackend()
    lock = _CountingAsyncLock()
    event = _CountingEvent()
    backend._lock = cast("Any", lock)
    backend._notification_event = cast("Any", event)
    later = datetime.now(UTC) + timedelta(minutes=5)

    records = await backend.enqueue_many([
        TaskRequest(task_name="tasks.bulk.first", key="bulk:first"),
        TaskRequest(task_name="tasks.bulk.later", scheduled_at=later),
        TaskRequest(task_name="tasks.bulk.second", key="bulk:second"),
    ])

    assert lock.entries == 1
    assert event.sets == 1
    assert [record.task_name for record in records] == ["tasks.bulk.first", "tasks.bulk.later", "tasks.bulk.second"]
    assert [record.id for record in await backend.list_pending(limit=10)] == [records[0].id, records[2].id]


async def test_memory_backend_enqueue_many_future_records_do_not_wake_workers() -> "None":
    backend = InMemoryQueueBackend()
    lock = _CountingAsyncLock()
    event = _CountingEvent()
    backend._lock = cast("Any", lock)
    backend._notification_event = cast("Any", event)
    later = datetime.now(UTC) + timedelta(minutes=5)

    records = await backend.enqueue_many([TaskRequest(task_name="tasks.bulk.later", scheduled_at=later)])

    assert lock.entries == 1
    assert event.sets == 0
    assert records[0].status == "scheduled"
    assert await backend.list_pending(limit=10) == []


async def test_memory_backend_complete_and_fail_are_fenced_by_claim_ownership() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.fenced", max_retries=1)
    claimed = await backend.claim_task(record.id)
    assert claimed is not None
    claimed_retry_count = claimed.retry_count
    claimed.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)

    stale_result = await backend.requeue_stale_running(stale_after=timedelta(seconds=1))
    assert stale_result.requeued == 1

    assert await backend.complete_task(record.id, result="late", expected_retry_count=claimed_retry_count) is None
    assert await backend.fail_task(record.id, "late failure", expected_retry_count=claimed_retry_count) is None

    stored = await backend.get_task(record.id)
    assert stored is record
    assert stored.status == "pending"
    assert stored.retry_count == 1


async def test_memory_backend_null_heartbeats_is_idempotent() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.cleanup")
    claimed = await backend.claim_task(record.id)
    assert claimed is not None

    await backend.null_heartbeats([record.id])
    await backend.null_heartbeats([record.id])
    stored = await backend.get_task(record.id)

    assert stored is record
    assert stored.heartbeat_at is None


async def test_memory_backend_null_heartbeats_is_fenced_by_retry_count() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.cleanup_fenced", max_retries=1)
    first_claim = await backend.claim_task(record.id)
    assert first_claim is not None
    first_retry_count = first_claim.retry_count
    first_claim.heartbeat_at = datetime.now(UTC) - timedelta(minutes=10)
    result = await backend.requeue_stale_running(stale_after=timedelta(seconds=1))
    assert result.requeued == 1
    second_claim = await backend.claim_task(record.id)
    assert second_claim is not None
    second_heartbeat = second_claim.heartbeat_at

    await backend.null_heartbeats([record.id], expected_retry_count=first_retry_count)
    stored = await backend.get_task(record.id)

    assert stored is record
    assert stored.heartbeat_at == second_heartbeat


async def test_memory_backend_repeated_timeouts_reuse_one_notification_read() -> "None":
    backend = InMemoryQueueBackend()
    event = _CountingEvent()
    backend._notification_event = cast("Any", event)

    assert await backend.wait_for_wakeups(timeout=0.01) is False
    assert await backend.wait_for_wakeups(timeout=0.01) is False
    assert await backend.wait_for_wakeups(timeout=0.01) is False

    assert event.waits == 1
    assert backend._pending_read.has_pending is True
    await backend.close()


async def test_memory_backend_notification_after_timeout_is_consumed_once() -> "None":
    backend = InMemoryQueueBackend()
    event = _CountingEvent()
    backend._notification_event = cast("Any", event)

    assert await backend.wait_for_wakeups(timeout=0.01) is False
    await backend.enqueue("tasks.after_timeout")

    assert await backend.wait_for_wakeups(timeout=0.01) is True
    assert event.waits == 1
    assert backend._pending_read.has_pending is False
    assert await backend.wait_for_wakeups(timeout=0.01) is False
    assert event.waits == 2
    await backend.close()


async def test_memory_backend_close_cancels_retained_notification_read() -> "None":
    backend = InMemoryQueueBackend()

    assert await backend.wait_for_wakeups(timeout=0.01) is False
    assert backend._pending_read.has_pending is True

    await backend.close()
    assert backend._pending_read.has_pending is False


async def test_queue_service_memory_fixture_yields_running_service(queue_service_memory: "QueueService") -> "None":
    """The unit-tier `queue_service_memory` fixture yields a running QueueService."""
    assert queue_service_memory.config.queue_backend == "memory"
    assert queue_service_memory.config.execution_backend == "local"


async def test_queue_service_local_enqueue_persists_until_worker_processes_record() -> "None":
    @task("tasks.upper", retries=1)
    async def uppercase(value: "str") -> "str":
        return value.upper()

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="local")
    ) as service:
        result = await service.enqueue(uppercase, "queue")

        pending_status = result.status
        assert pending_status == "pending"

        record = await service.get_queue_backend().claim_next()
        assert record is not None
        await service.execute_record(record)
        await result.refresh()

    completed_status = result.status
    assert completed_status == "completed"
    assert result.result == "QUEUE"


async def test_memory_backend_claim_many_acquires_lock_once_for_non_empty_batch() -> "None":
    backend = InMemoryQueueBackend()
    for index in range(3):
        await backend.enqueue(f"tasks.batch.{index}")
    lock = _CountingAsyncLock()
    backend._lock = cast("Any", lock)

    claimed = await backend.claim_many(limit=3)

    assert lock.entries == 1
    assert len(claimed) == 3
    assert all(record.status == "running" for record in claimed)


async def test_memory_backend_claim_many_matches_sequential_claim_next() -> "None":
    specs = [
        TaskRequest(task_name="tasks.batch.low", priority=1),
        TaskRequest(task_name="tasks.batch.high", priority=10),
        TaskRequest(task_name="tasks.batch.mid", priority=5, execution_backend="cloudrun"),
        TaskRequest(task_name="tasks.batch.mid2", priority=5),
    ]

    sequential_backend = InMemoryQueueBackend()
    await sequential_backend.enqueue_many(specs)
    sequential: "list[Any]" = []
    while (record := await sequential_backend.claim_next()) is not None:
        sequential.append(record)

    native_backend = InMemoryQueueBackend()
    await native_backend.enqueue_many(specs)
    native = await native_backend.claim_many(limit=10)

    compared_fields = (
        "task_name",
        "queue",
        "execution_backend",
        "execution_profile",
        "priority",
        "retry_count",
        "scheduled_at",
        "status",
    )
    assert [{field: getattr(record, field) for field in compared_fields} for record in sequential] == [
        {field: getattr(record, field) for field in compared_fields} for record in native
    ]
    for record in native:
        assert record.status == "running"
        assert record.started_at is not None
        assert record.heartbeat_at == record.started_at


async def test_memory_backend_claim_many_handles_limits_filters_and_scheduled() -> "None":
    backend = InMemoryQueueBackend()
    later = datetime.now(UTC) + timedelta(minutes=5)
    high = await backend.enqueue("tasks.batch.high", priority=10)
    mid = await backend.enqueue("tasks.batch.mid", priority=5)
    low = await backend.enqueue("tasks.batch.low", priority=1)
    await backend.enqueue("tasks.batch.scheduled", priority=100, scheduled_at=later)
    await backend.enqueue("tasks.batch.other_queue", priority=100, queue="reports")

    empty_backend = InMemoryQueueBackend()
    assert await empty_backend.claim_many(limit=5) == []

    assert [record.id for record in await backend.claim_many(limit=1, queues=("default",))] == [high.id]

    remaining = await backend.claim_many(limit=10, queues=("default",))
    assert [record.id for record in remaining] == [mid.id, low.id]

    reports = await backend.claim_many(limit=10, queues=("reports",))
    assert [record.task_name for record in reports] == ["tasks.batch.other_queue"]


async def test_memory_backend_claim_many_skips_saturated_queue() -> "None":
    backend = InMemoryQueueBackend()
    await backend.enqueue("tasks.email.high", queue="email", priority=100)
    email_second = await backend.enqueue("tasks.email.second", queue="email", priority=90)
    reports = await backend.enqueue("tasks.reports", queue="reports", priority=1)

    claimed = await backend.claim_many(limit=3, queue_limits={"email": 1, "reports": 2})

    assert [record.task_name for record in claimed] == ["tasks.email.high", "tasks.reports"]
    stored_email = await backend.get_task(email_second.id)
    stored_reports = await backend.get_task(reports.id)
    assert stored_email is not None and stored_email.status == "pending"
    assert stored_reports is not None and stored_reports.status == "running"


async def test_memory_backend_claim_many_never_double_claims_under_contention() -> "None":
    backend = InMemoryQueueBackend()
    task_count = 40
    enqueued = {(await backend.enqueue(f"tasks.batch.contended.{index}")).id for index in range(task_count)}

    first, second = await asyncio.gather(backend.claim_many(limit=task_count), backend.claim_many(limit=task_count))
    claimed_ids = [record.id for record in (*first, *second)]

    assert len(claimed_ids) == task_count
    assert set(claimed_ids) == enqueued
    assert len(set(claimed_ids)) == len(claimed_ids)


async def test_memory_backend_claim_many_rejects_non_positive_limit() -> "None":
    backend = InMemoryQueueBackend()
    await backend.enqueue("tasks.batch.only")

    assert await backend.claim_many(limit=0) == []
    assert await backend.claim_many(limit=-3) == []


class _CountingAsyncLock:
    def __init__(self) -> "None":
        self.entries = 0

    async def __aenter__(self) -> "None":
        self.entries += 1

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> "None":
        return None


class _CountingEvent:
    def __init__(self) -> "None":
        self.clears = 0
        self.sets = 0
        self.waits = 0
        self._event = asyncio.Event()

    def is_set(self) -> "bool":
        return self._event.is_set()

    def set(self) -> "None":
        self.sets += 1
        self._event.set()

    def clear(self) -> "None":
        self.clears += 1
        self._event.clear()

    async def wait(self) -> "bool":
        self.waits += 1
        return await self._event.wait()


async def test_memory_worker_control_uses_its_own_primitive() -> "None":
    backend = InMemoryQueueBackend()

    await backend.notify_worker_control("worker-a")

    assert await backend.wait_for_wakeups(timeout=0) is False
    assert await backend.wait_for_worker_control(worker_id="worker-a", timeout=0) is True
    assert await backend.wait_for_worker_control(worker_id="worker-a", timeout=0) is False
    await backend.close()


async def test_dispatch_repair_candidates() -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_dispatch_repair_candidates

    await assert_dispatch_repair_candidates(InMemoryQueueBackend())


async def test_scheduled_execution_ref_contenders() -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_scheduled_execution_ref_contenders

    await assert_scheduled_execution_ref_contenders(InMemoryQueueBackend())


async def test_scheduled_execution_ref_rejects_mismatches() -> "None":
    from tests.integration.backends._dispatch_repair_asserts import assert_scheduled_execution_ref_rejects_mismatches

    await assert_scheduled_execution_ref_rejects_mismatches(InMemoryQueueBackend())


async def test_dispatch_repair_equal_timestamps_rotate(monkeypatch: "pytest.MonkeyPatch") -> "None":
    from uuid import UUID

    from tests.helpers._timing import MutableClock

    backend = InMemoryQueueBackend()
    clock = MutableClock()
    monkeypatch.setattr("litestar_queues.backends.memory.backend._utc_now", clock)
    for number in (3, 1, 2):
        await backend.enqueue("repair.equal", execution_backend="cloudtasks", id=UUID(int=number))
    clock.advance(timedelta(seconds=1))
    selected = [await backend.list_dispatch_repair_candidates("cloudtasks", limit=1) for _ in range(3)]
    assert [result.records[0].id for result in selected] == [UUID(int=number) for number in (1, 2, 3)]
    assert all(result.records[0].dispatch_checked_at == clock() for result in selected)


async def test_dispatch_repair_concurrent_marks_preserve_newest(monkeypatch: "pytest.MonkeyPatch") -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("repair.clock", execution_backend="cloudtasks")
    newer = datetime.now(UTC) + timedelta(seconds=1)
    older = newer - timedelta(seconds=1)
    times = iter((newer, older))
    monkeypatch.setattr("litestar_queues.backends.memory.backend._utc_now", lambda: next(times))
    results = await asyncio.gather(
        backend.list_dispatch_repair_candidates("cloudtasks", limit=1),
        backend.list_dispatch_repair_candidates("cloudtasks", limit=1),
    )
    assert all(result.examined == 1 for result in results)
    stored = await backend.get_task(record.id)
    assert stored is not None
    assert stored.dispatch_checked_at == newer


async def test_dispatch_repair_base_defaults_fail_closed() -> "None":
    from uuid import uuid4

    from litestar_queues.backends.base import BaseQueueBackend, DispatchRepairCandidates
    from litestar_queues.exceptions import QueueConfigurationError

    backend = BaseQueueBackend()
    assert await backend.list_dispatch_repair_candidates("cloudtasks", limit=0) == DispatchRepairCandidates()
    with pytest.raises(QueueConfigurationError, match="non-negative"):
        await backend.list_dispatch_repair_candidates("cloudtasks", limit=-1)
    with pytest.raises(NotImplementedError):
        await backend.list_dispatch_repair_candidates("cloudtasks", limit=1)
    with pytest.raises(NotImplementedError):
        await backend.reserve_scheduled_execution_ref(
            uuid4(), "cloudtasks", "reference", expected_retry_count=0, expected_execution_ref=None
        )


@pytest.mark.parametrize(
    ("filters", "expected_names"),
    [
        ({}, ("r5", "r4", "r3", "r2", "r1")),
        ({"status": "running"}, ("r4",)),
        ({"status": ("pending", "scheduled")}, ("r3", "r2")),
        ({"status": ("failed", "pending", "failed")}, ("r5", "r2")),
        ({"queue": "q1"}, ("r3", "r2", "r1")),
        ({"task_name": "t1"}, ("r4", "r2", "r1")),
        ({"key": "k1"}, ("r2", "r1")),
        ({"status": ("pending", "completed"), "queue": "q1", "task_name": "t1", "key": "k1"}, ("r2", "r1")),
        ({"status": "running", "queue": "q1"}, ()),
    ],
)
async def test_memory_backend_list_tasks_filters_and_orders_newest_first(
    monkeypatch: "pytest.MonkeyPatch", filters: "dict[str, Any]", expected_names: "tuple[str, ...]"
) -> "None":
    clock = MutableClock()
    monkeypatch.setattr("litestar_queues.backends.memory.backend._utc_now", clock)
    backend = InMemoryQueueBackend()

    r1 = await backend.enqueue("t1", queue="q1", key="k1")
    await backend.claim_task(r1.id)
    await backend.complete_task(r1.id, result="done")

    clock.advance(timedelta(seconds=1))
    r2 = await backend.enqueue("t1", queue="q1", key="k1")

    clock.advance(timedelta(seconds=1))
    r3 = await backend.enqueue("t2", queue="q1", key="k2", scheduled_at=clock() + timedelta(minutes=10))

    clock.advance(timedelta(seconds=1))
    r4 = await backend.enqueue("t1", queue="q2", key="k3")
    await backend.claim_task(r4.id)

    clock.advance(timedelta(seconds=1))
    r5 = await backend.enqueue("t2", queue="q2", key="k4", max_retries=0)
    await backend.claim_task(r5.id)
    await backend.fail_task(r5.id, "failed")

    records = {"r1": r1, "r2": r2, "r3": r3, "r4": r4, "r5": r5}
    page = await backend.list_tasks(**filters)

    assert [record.id for record in page.items] == [records[name].id for name in expected_names]
    assert page.total == len(expected_names)
    assert page.has_more is False


async def test_memory_backend_list_tasks_tie_breaks_equal_created_at_by_id_desc(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    clock = MutableClock()
    monkeypatch.setattr("litestar_queues.backends.memory.backend._utc_now", clock)
    backend = InMemoryQueueBackend()

    await backend.enqueue("tasks.tie", id=UUID(int=2))
    await backend.enqueue("tasks.tie", id=UUID(int=1))
    await backend.enqueue("tasks.tie", id=UUID(int=3))

    first_page = await backend.list_tasks(limit=2, offset=0)
    second_page = await backend.list_tasks(limit=2, offset=2)

    assert [record.id for record in first_page.items] == [UUID(int=3), UUID(int=2)]
    assert first_page.total == 3
    assert first_page.has_more is True

    assert [record.id for record in second_page.items] == [UUID(int=1)]
    assert second_page.total == 3
    assert second_page.has_more is False


@pytest.mark.parametrize("empty_status", [(), []])
async def test_memory_backend_list_tasks_lock_and_empty_status_short_circuit(
    empty_status: "Sequence[TaskStatus]",
) -> "None":
    backend = InMemoryQueueBackend()
    await backend.enqueue("tasks.one")
    await backend.enqueue("tasks.two")
    lock = _CountingAsyncLock()
    backend._lock = cast("Any", lock)

    empty_page = await backend.list_tasks(status=empty_status)
    assert empty_page == TaskListPage(items=[], limit=50, offset=0, total=0)
    assert lock.entries == 0

    non_empty_page = await backend.list_tasks(limit=2)
    assert len(non_empty_page.items) == 2
    assert non_empty_page.total == 2
    assert lock.entries == 1


async def test_memory_backend_list_tasks_offset_past_total_returns_empty_slice() -> "None":
    backend = InMemoryQueueBackend()
    await backend.enqueue("tasks.one")
    await backend.enqueue("tasks.two")

    page = await backend.list_tasks(limit=5, offset=10)

    assert page == TaskListPage(items=[], limit=5, offset=10, total=2)
    assert page.has_more is False


@pytest.mark.parametrize(
    "query_kwargs",
    [
        {"limit": 0},
        {"limit": -1},
        {"limit": True},
        {"offset": -1},
        {"offset": False},
        {"status": "bogus"},
        {"status": ["pending", "bogus"]},
        {"status": (), "limit": 0},
    ],
)
async def test_memory_backend_list_tasks_rejects_invalid_arguments(query_kwargs: "dict[str, Any]") -> "None":
    backend = InMemoryQueueBackend()
    lock = _CountingAsyncLock()
    backend._lock = cast("Any", lock)

    with pytest.raises(QueueConfigurationError):
        await backend.list_tasks(**query_kwargs)

    assert lock.entries == 0


async def test_memory_backend_threaded_heartbeater_updates_running_task_from_thread() -> "None":
    backend = InMemoryQueueBackend()
    queued = await backend.enqueue("tasks.threaded_heartbeat")
    claimed = await backend.claim_task(queued.id)
    assert claimed is not None
    initial_heartbeat = claimed.heartbeat_at
    assert initial_heartbeat is not None
    claimed.heartbeat_at = initial_heartbeat - timedelta(seconds=10)

    heartbeater = backend.open_threaded_heartbeater()
    assert isinstance(heartbeater, ThreadedHeartbeater)
    outcomes: "list[Any]" = []

    def run_heartbeat() -> "None":
        touch_result = heartbeater.touch_heartbeats([
            HeartbeatTouch(
                task_id=claimed.id,
                expected_retry_count=claimed.retry_count,
                metadata_patch={"progress_detail": {"step": 2, "total": 4}},
            )
        ])
        heartbeater.close()
        heartbeater.close()
        outcomes.append(touch_result)

    worker_thread = threading.Thread(target=run_heartbeat)
    worker_thread.start()
    worker_thread.join(timeout=5.0)
    assert not worker_thread.is_alive()

    assert len(outcomes) == 1
    assert outcomes[0].touched_task_ids == {claimed.id}
    assert outcomes[0].missed_task_ids == set()
    updated = await backend.get_task(claimed.id)
    assert updated is not None
    assert updated.heartbeat_at is not None
    assert updated.heartbeat_at > initial_heartbeat - timedelta(seconds=10)
    assert updated.metadata["progress_detail"] == {"step": 2, "total": 4}


@pytest.mark.parametrize("case", ["retry_mismatch", "pending", "missing"])
async def test_memory_backend_threaded_heartbeater_reports_missed_tasks(case: "str") -> "None":
    backend = InMemoryQueueBackend()
    target_id = uuid4()
    expected_retry_count: "int | None" = 0
    if case in {"retry_mismatch", "pending"}:
        queued = await backend.enqueue("tasks.threaded_missed")
        target_id = queued.id
        if case == "retry_mismatch":
            claimed = await backend.claim_task(queued.id)
            assert claimed is not None
            expected_retry_count = claimed.retry_count + 1

    heartbeater = backend.open_threaded_heartbeater()
    outcomes: "list[Any]" = []

    def run_heartbeat() -> "None":
        outcomes.append(
            heartbeater.touch_heartbeats([HeartbeatTouch(task_id=target_id, expected_retry_count=expected_retry_count)])
        )
        heartbeater.close()

    worker_thread = threading.Thread(target=run_heartbeat)
    worker_thread.start()
    worker_thread.join(timeout=5.0)
    assert not worker_thread.is_alive()

    assert len(outcomes) == 1
    assert outcomes[0].touched_task_ids == set()
    assert outcomes[0].missed_task_ids == {target_id}


async def test_memory_backend_threaded_heartbeater_empty_and_unused_close() -> "None":
    backend = InMemoryQueueBackend()
    heartbeater = backend.open_threaded_heartbeater()

    result = heartbeater.touch_heartbeats([])
    heartbeater.close()
    heartbeater.close()

    assert result.touched_task_ids == set()
    assert result.missed_task_ids == set()


class _CountingThreadLock:
    def __init__(self) -> "None":
        self.entries = 0
        self._lock = threading.Lock()

    def __enter__(self) -> "bool":
        self.entries += 1
        return self._lock.__enter__()

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> "None":
        self._lock.release()


@pytest.mark.parametrize(
    "operation",
    [
        "interrupt_task",
        "cancel_tasks",
        "claim_task_with_expired",
        "claim_many_with_expired",
        "cleanup_terminal",
        "clear",
    ],
)
async def test_memory_backend_mutations_acquire_heartbeat_thread_lock(operation: "str") -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.locked")
    thread_lock = _CountingThreadLock()
    backend._heartbeat_thread_lock = cast("Any", thread_lock)

    if operation == "interrupt_task":
        await backend.interrupt_task(record.id, expected_retry_count=0, worker_id="w1", queued_at=datetime.now(UTC))
    elif operation == "cancel_tasks":
        await backend.cancel_tasks(task_name="tasks.locked")
    elif operation == "claim_task_with_expired":
        await backend.claim_task_with_expired(record.id)
    elif operation == "claim_many_with_expired":
        await backend.claim_many_with_expired(limit=1)
    elif operation == "cleanup_terminal":
        await backend.cleanup_terminal(datetime.now(UTC))
    else:
        await backend.clear()

    assert thread_lock.entries == 1


async def test_memory_backend_event_log_enforces_duplicate_event_immutability() -> "None":
    event_log_config = EventHistoryConfig(memory_capacity=2)
    backend = InMemoryQueueBackend()
    event_log = backend.get_event_log(event_log_config)
    assert event_log is not None
    occurred = datetime(2026, 1, 1, tzinfo=UTC)
    first = QueueEvent(id="evt-1", type="task.log", scope="task", message="same", occurred_at=occurred)
    second = QueueEvent(id="evt-2", type="task.log", scope="task", message="other", occurred_at=occurred)

    await event_log.publish_event(first)
    await event_log.publish_event(second)
    await event_log.publish_event(
        QueueEvent(id="evt-1", type="task.log", scope="task", message="same", occurred_at=occurred)
    )

    items = (await event_log.query_events()).items
    assert [item.event_id for item in items] == ["evt-1", "evt-2"]

    with pytest.raises(QueueConfigurationError, match="Conflicting immutable queue event history record"):
        await event_log.publish_event(
            QueueEvent(id="evt-1", type="task.log", scope="task", message="changed", occurred_at=occurred)
        )


async def test_memory_backend_null_heartbeats_skips_missing_and_mismatched_ids() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.beat")
    claimed = await backend.claim_task(record.id)
    assert claimed is not None

    await backend.null_heartbeats([uuid4(), record.id], expected_retry_count=claimed.retry_count + 1)
    stored = await backend.get_task(record.id)
    assert stored is not None
    assert stored.heartbeat_at is not None

    await backend.null_heartbeats([uuid4(), record.id], expected_retry_count=claimed.retry_count)
    stored = await backend.get_task(record.id)
    assert stored is not None
    assert stored.heartbeat_at is None


async def test_memory_backend_reconciliation_fences_on_fail_cancel_and_complete() -> "None":
    backend = InMemoryQueueBackend()
    retryable = await backend.enqueue("tasks.preclaim_retry", execution_backend="cloudrun", max_retries=1)
    await backend.set_execution_ref(retryable.id, "cloudrun", "executions/run-1")

    assert (
        await backend.fail_task(
            retryable.id, "wrong-status", expected_retry_count=0, expected_execution_ref="executions/run-1"
        )
        is None
    )
    assert (
        await backend.fail_task(
            retryable.id,
            "wrong-ref",
            expected_retry_count=0,
            expected_execution_ref="executions/other",
            expected_status="unclaimed",
        )
        is None
    )
    retried = await backend.fail_task(
        retryable.id,
        "preclaim-oom",
        expected_retry_count=0,
        expected_execution_ref="executions/run-1",
        expected_status="unclaimed",
        clear_execution_ref=True,
    )
    assert retried is not None
    assert retried.status == "pending"
    assert retried.retry_count == 1
    assert retried.execution_ref is None

    cancellable = await backend.enqueue("tasks.preclaim_cancel", execution_backend="cloudrun")
    await backend.set_execution_ref(cancellable.id, "cloudrun", "executions/run-2")
    assert await backend.cancel_task(cancellable.id, expected_execution_ref="executions/other") is False
    assert await backend.cancel_task(cancellable.id, expected_execution_ref="executions/run-2") is True

    completable = await backend.enqueue("tasks.running_complete", execution_backend="cloudrun")
    await backend.set_execution_ref(completable.id, "cloudrun", "executions/run-3")
    claimed = await backend.claim_task(completable.id)
    assert claimed is not None
    assert (
        await backend.complete_task(
            completable.id, result="ok", expected_retry_count=0, expected_execution_ref="executions/other"
        )
        is None
    )
    completed = await backend.complete_task(
        completable.id, result="ok", expected_retry_count=0, expected_execution_ref="executions/run-3"
    )
    assert completed is not None
    assert completed.status == "completed"


@pytest.mark.parametrize("limit", [0, -1])
async def test_memory_backend_non_positive_limits_return_empty(limit: "int") -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.limits")
    await backend.set_execution_ref(record.id, "cloudrun", "executions/run-1")
    claimed = await backend.claim_task(record.id)
    assert claimed is not None

    assert await backend.list_pending(limit=limit) == []
    assert await backend.list_running_external(limit=limit) == []
    assert await backend.requeue_stale_running(stale_after=timedelta(seconds=-1), limit=limit) == (
        StaleTaskRecoveryResult()
    )
    assert await backend.complete_task(record.id, result="ok") is not None
    assert await backend.list_completed_by_task("tasks.limits", limit=limit) == []
    assert await backend.cleanup_terminal(datetime.now(UTC) + timedelta(minutes=1), limit=limit) == 0


async def test_memory_backend_normalizes_naive_datetimes_and_guards_terminal_complete_and_overdue_reserve() -> "None":
    backend = InMemoryQueueBackend()
    record = await backend.enqueue("tasks.naive")
    assert await backend.complete_task(record.id, result="ok") is not None
    assert await backend.complete_task(record.id, result="overwrite") is None

    naive_past = (datetime.now(UTC) - timedelta(minutes=1)).replace(tzinfo=None)
    naive_future = (datetime.now(UTC) + timedelta(minutes=1)).replace(tzinfo=None)
    assert len(await backend.list_completed_by_task("tasks.naive", since=naive_past, limit=10)) == 1
    assert await backend.cleanup_terminal(naive_future, limit=10) == 1

    overdue = await backend.enqueue(
        "tasks.overdue_reserve", execution_backend="cloudrun", expires_at=datetime.now(UTC) - timedelta(seconds=1)
    )
    assert await backend.reserve_external_dispatch(overdue.id, "cloudrun", "ref-1") is None
    still_pending = await backend.get_task(overdue.id)
    assert still_pending is not None
    assert still_pending.status == "pending"
    assert [item.id for item in await backend.expire_overdue()] == [overdue.id]

    event_log = backend.get_event_log(EventHistoryConfig())
    assert event_log is not None
    await event_log.publish_event(QueueEvent(type="task.completed", scope="task", task_id=str(record.id)))
    assert await event_log.cleanup_events(before=naive_future, limit=-1) == 0
    assert await event_log.cleanup_events(before=naive_future, limit=10) == 1


@pytest.mark.parametrize("terminal_status", ["completed", "failed", "cancelled", "expired"])
@pytest.mark.parametrize("retry", [True, False])
async def test_memory_backend_fail_task_does_not_overwrite_terminal_records(
    terminal_status: "str", retry: "bool"
) -> "None":
    backend = InMemoryQueueBackend()
    expires_at = datetime.now(UTC) - timedelta(seconds=1) if terminal_status == "expired" else None
    record = await backend.enqueue("tasks.terminal_fail", max_retries=2, expires_at=expires_at)

    if terminal_status == "completed":
        await backend.claim_task(record.id)
        assert await backend.complete_task(record.id, result="ok") is not None
    elif terminal_status == "failed":
        await backend.claim_task(record.id)
        assert await backend.fail_task(record.id, "original error", retry=False) is not None
    elif terminal_status == "cancelled":
        assert await backend.cancel_task(record.id) is True
    else:
        assert [item.id for item in await backend.expire_overdue()] == [record.id]

    before = await backend.get_task(record.id)
    assert before is not None
    original_completed_at = before.completed_at
    original_retry_count = before.retry_count
    original_error = before.error

    assert await backend.fail_task(record.id, "late overwrite", retry=retry) is None
    after = await backend.get_task(record.id)
    assert after is not None
    assert after.status == terminal_status
    assert after.completed_at == original_completed_at
    assert after.retry_count == original_retry_count
    assert after.error == original_error


async def test_memory_backend_uses_backend_clock_for_due_checks_and_ignores_expired_next_due(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    clock = MutableClock(datetime(2035, 1, 1, tzinfo=UTC))
    monkeypatch.setattr("litestar_queues.backends.memory.backend._utc_now", clock)
    backend = InMemoryQueueBackend()

    future_due = clock() + timedelta(seconds=30)
    expired_scheduled = await backend.enqueue(
        "tasks.expired_scheduled",
        scheduled_at=clock() + timedelta(seconds=10),
        expires_at=clock() - timedelta(seconds=1),
    )
    assert expired_scheduled.status == "scheduled"
    assert await backend.time_until_next_due() is None

    batch = await backend.enqueue_many([
        TaskRequest("tasks.batch_future", scheduled_at=future_due, execution_backend="cloudrun"),
        TaskRequest("tasks.batch_claim", scheduled_at=future_due),
    ])
    assert [item.status for item in batch] == ["scheduled", "scheduled"]
    assert await backend.list_pending(limit=10) == []
    assert await backend.claim_task(batch[1].id) is None
    assert await backend.reserve_external_dispatch(batch[0].id, "cloudrun", "res-1") is None

    clock.advance(timedelta(seconds=30))
    pending = await backend.list_pending(limit=10)
    assert {item.id for item in pending} == {batch[0].id, batch[1].id}
    assert await backend.reserve_external_dispatch(batch[0].id, "cloudrun", "res-1") is not None
    claimed = await backend.claim_task(batch[1].id)
    assert claimed is not None
    assert claimed.status == "running"
