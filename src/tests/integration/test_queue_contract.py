import asyncio
import time
from datetime import UTC, datetime, timedelta, tzinfo
from typing import TYPE_CHECKING, Any, Self, cast
from uuid import UUID, uuid4

import pytest

from litestar_queues import (
    EventDeliveryConfig,
    HeartbeatTouch,
    HeartbeatTouchResult,
    InMemoryQueueEventSink,
    QueueConfig,
    QueueService,
    Task,
    TaskExecutionContext,
    WorkerConfig,
    task,
)
from litestar_queues import models as models_module
from litestar_queues.backends import InMemoryQueueBackend
from litestar_queues.backends.memory import backend as memory_backend_module
from litestar_queues.events import QueueEventPublisher, QueueEventsConfig
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import TaskListPage
from litestar_queues.task import clear_task_registry

try:
    from litestar_queues.backends.sqlspec import backend as sqlspec_backend_module
except ImportError:
    sqlspec_backend_module = None  # type: ignore[assignment]

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path

    from litestar_queues.backends import BaseQueueBackend
    from litestar_queues.events.query import QueueEventOrder
    from litestar_queues.models import QueuedTaskRecord
    from tests.integration._backends import BackendCase

pytestmark = pytest.mark.anyio


async def test_backend_contract_event_pagination_total(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> None:
    from litestar_queues.backends.sqlspec import SQLSpecQueueBackend
    from litestar_queues.events import EventHistoryConfig, QueueEvent, QueueEventActor, QueueEventQuery

    if not isinstance(queue_backend, SQLSpecQueueBackend):
        pytest.skip(f"{queue_backend_case.name}: SQLSpec pagination adapter contract")
    history = EventHistoryConfig(batch_size=1, strict=True)
    queue_backend.config = QueueConfig(events=QueueEventsConfig(history=history))
    log = queue_backend.get_event_log(history)
    assert log is not None
    await queue_backend.create_schema()
    started_at = datetime(2026, 9, 1, tzinfo=UTC)
    for index in range(6):
        await log.publish_event(
            QueueEvent(
                id=f"page-{index}",
                type="task.log",
                scope="task",
                task_id="matching" if index < 5 else "other",
                actor=QueueEventActor(type="user", id="actor"),
                occurred_at=started_at + timedelta(seconds=index),
                sequence=index,
            )
        )
    orders: "tuple[QueueEventOrder, ...]" = ("asc", "desc")
    for order in orders:
        expected = [f"page-{index}" for index in range(5)]
        if order == "desc":
            expected.reverse()
        for offset in (0, 2, 8):
            page = await log.query_events(
                QueueEventQuery(task_id="matching", order=order, offset=offset, limit=2), extra={"actor_id": "actor"}
            )
            assert page.total == 5, (queue_backend_case.name, order, offset, page)
            assert [item.event_id for item in page.items] == expected[offset : offset + 2]
        unpaginated = await log.query_events(QueueEventQuery(task_id="matching", order=order))
        assert unpaginated.total == 5
        assert [item.event_id for item in unpaginated.items] == expected
    missing = await log.query_events(QueueEventQuery(task_id="absent", limit=2))
    assert missing.total == 0 and missing.items == []


async def test_backend_contract_claim_many_claims_owned_ordered_running_records(
    queue_backend: "BaseQueueBackend",
) -> "None":
    """``claim_many`` returns owned, running records in claim order across backends.

    Exercises the shared claim contract for every registered backend: native fast
    paths (memory, SKIP LOCKED SQLSpec stores) and the sequential fallback must
    all preserve priority ordering, the queue/execution filters, scheduled-record
    exclusion, and the partial-batch (fewer-than-limit) result shape.
    """
    later = datetime.now(UTC) + timedelta(minutes=5)
    high = await queue_backend.enqueue("tasks.batch.high", priority=10, queue="default")
    mid = await queue_backend.enqueue("tasks.batch.mid", priority=5, queue="default")
    low = await queue_backend.enqueue("tasks.batch.low", priority=1, queue="default")
    scheduled = await queue_backend.enqueue("tasks.batch.scheduled", priority=100, scheduled_at=later)
    external = await queue_backend.enqueue(
        "tasks.batch.external", priority=7, queue="reports", execution_backend="cloudrun"
    )

    first = await queue_backend.claim_many(limit=1, queues=("default",))
    assert [record.id for record in first] == [high.id]
    assert first[0].status == "running"
    assert first[0].started_at is not None
    assert first[0].heartbeat_at is not None

    remaining = await queue_backend.claim_many(limit=10, queues=("default",))
    assert [record.id for record in remaining] == [mid.id, low.id]
    assert all(record.status == "running" for record in remaining)

    claimed_external = await queue_backend.claim_many(limit=10, execution_backend="cloudrun")
    assert [record.id for record in claimed_external] == [external.id]
    assert claimed_external[0].execution_backend == "cloudrun"

    stored_scheduled = await queue_backend.get_task(scheduled.id)
    assert stored_scheduled is not None
    assert stored_scheduled.status == "scheduled"

    assert await queue_backend.claim_many(limit=5, queues=("default",)) == []
    assert await queue_backend.claim_many(limit=0) == []


async def test_backend_contract_claim_many_concurrent_claimers_never_double_claim(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    """Concurrent ``claim_many`` callers must never share a task, at 2 and 4 workers.

    Single-writer sync drivers share one DBAPI connection and cannot be driven
    concurrently through the bridge; their exclusive-claim behavior is covered by
    the sequential contract tests instead.
    """
    if "sync-driver" in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: single-writer sync driver cannot claim concurrently")

    for worker_count in (2, 4):
        task_count = 12
        enqueued = {
            (await queue_backend.enqueue(f"tasks.batch.race.{worker_count}", priority=5)).id for _ in range(task_count)
        }

        bursts = await asyncio.gather(*(queue_backend.claim_many(limit=task_count) for _ in range(worker_count)))
        claimed = [record for burst in bursts for record in burst]
        claimed_ids = [record.id for record in claimed]
        while stragglers := await queue_backend.claim_many(limit=task_count):
            claimed.extend(stragglers)
            claimed_ids.extend(record.id for record in stragglers)

        assert all(record.status == "running" for record in claimed)
        assert len(claimed_ids) == len(set(claimed_ids)), "a task was claimed by more than one worker"
        assert {task_id for task_id in claimed_ids if task_id in enqueued} == enqueued


async def test_backend_contract_persists_execution_metadata_and_filters_claims(
    queue_backend: "BaseQueueBackend",
) -> "None":
    local = await queue_backend.enqueue("tasks.local", priority=100, execution_backend="local")
    external = await queue_backend.enqueue(
        "tasks.remote", execution_backend="cloudrun", execution_profile="batch-small"
    )

    pending = await queue_backend.list_pending(limit=10, execution_backend="cloudrun")
    claimed = await queue_backend.claim_next(execution_backend="cloudrun")

    assert [record.id for record in pending] == [external.id]
    assert claimed is not None
    assert claimed.id == external.id
    assert claimed.execution_backend == "cloudrun"
    assert claimed.execution_profile == "batch-small"
    assert claimed.execution_ref is None

    await queue_backend.set_execution_ref(claimed.id, "cloudrun", "jobs/abc-123", execution_profile="batch-small")
    running_external = await queue_backend.list_running_external()
    stored_local = await queue_backend.get_task(local.id)

    assert [record.id for record in running_external] == [external.id]
    assert running_external[0].execution_ref == "jobs/abc-123"
    assert stored_local is not None
    assert stored_local.status == "pending"


async def test_backend_contract_lists_active_external_records_awaiting_delivery(
    queue_backend: "BaseQueueBackend",
) -> "None":
    """Records holding a delivery reference count as external before anyone claims them.

    A worker-dispatched record is running by the time it has a reference, but a
    transport that schedules the record itself reserves one while the record is
    still pending or scheduled -- and those are exactly the records whose
    delivery can go missing with nothing polling to notice. A zero budget has to
    come back empty for the same reason: it is what a caller passes once repair
    has already spent the pass.
    """
    later = datetime.now(UTC) + timedelta(minutes=5)
    pending = await queue_backend.enqueue("tasks.awaiting.pending", execution_backend="cloudtasks")
    scheduled = await queue_backend.enqueue(
        "tasks.awaiting.scheduled", execution_backend="cloudtasks", scheduled_at=later
    )
    undelivered = await queue_backend.enqueue("tasks.awaiting.undelivered", execution_backend="cloudtasks")
    await queue_backend.set_execution_ref(pending.id, "cloudtasks", "queues/example/tasks/lq-pending")
    await queue_backend.set_execution_ref(scheduled.id, "cloudtasks", "queues/example/tasks/lq-scheduled")

    listed = await queue_backend.list_running_external()
    bounded = await queue_backend.list_running_external(limit=1)
    spent = await queue_backend.list_running_external(limit=0)

    assert {record.id for record in listed} == {pending.id, scheduled.id}
    assert undelivered.id not in {record.id for record in listed}
    assert all(record.execution_ref is not None for record in listed)
    assert len(bounded) == 1
    assert bounded[0].id in {pending.id, scheduled.id}
    assert spent == []


async def test_backend_contract_external_dispatch_fences_and_reference_rotation(
    queue_backend: "BaseQueueBackend",
) -> "None":
    record = await queue_backend.enqueue("tasks.external.fenced", execution_backend="sqs")
    first_ref = f"sqs:{record.retry_count}:1:00000000-0000-0000-0000-000000000001"
    second_ref = f"sqs:{record.retry_count}:2:00000000-0000-0000-0000-000000000002"

    assert (
        await queue_backend.reserve_external_dispatch(
            record.id, "sqs", first_ref, expected_retry_count=record.retry_count + 1
        )
        is None
    )
    reserved = await queue_backend.reserve_external_dispatch(
        record.id, "sqs", first_ref, expected_retry_count=record.retry_count
    )
    assert reserved is not None

    assert await queue_backend.claim_task(record.id, expected_retry_count=record.retry_count + 1) is None
    assert await queue_backend.claim_task(record.id, expected_execution_ref=second_ref) is None
    assert await queue_backend.clear_execution_ref(record.id, record.retry_count + 1, first_ref) is None
    assert await queue_backend.clear_execution_ref(record.id, record.retry_count, second_ref) is None
    assert await queue_backend.replace_execution_ref(record.id, record.retry_count, second_ref, first_ref) is None

    replaced = await queue_backend.replace_execution_ref(record.id, record.retry_count, first_ref, second_ref)
    assert replaced is not None
    assert replaced.execution_ref == second_ref
    cleared = await queue_backend.clear_execution_ref(record.id, record.retry_count, second_ref)
    assert cleared is not None
    assert cleared.execution_ref is None


async def test_backend_contract_bounds_external_reconciliation_deterministically(
    queue_backend: "BaseQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Equal-age external records use the record id as the stable limit tie-breaker."""
    from litestar_queues import models as models_module
    from litestar_queues.backends.advanced_alchemy import backend as advanced_alchemy_backend_module
    from litestar_queues.backends.advanced_alchemy import service as advanced_alchemy_service_module
    from litestar_queues.backends.memory import backend as memory_backend_module
    from litestar_queues.backends.redis import backend as redis_backend_module
    from litestar_queues.backends.sqlspec import backend as sqlspec_backend_module

    fixed_now = datetime(2026, 7, 22, 12, 0, 0, tzinfo=UTC)

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz: "tzinfo | None" = None) -> Self:
            value = fixed_now if tz is not None else fixed_now.replace(tzinfo=None)
            return cls(
                value.year,
                value.month,
                value.day,
                value.hour,
                value.minute,
                value.second,
                value.microsecond,
                tzinfo=value.tzinfo,
            )

    monkeypatch.setattr(models_module, "datetime", FixedDateTime)
    for module in (
        advanced_alchemy_backend_module,
        advanced_alchemy_service_module,
        memory_backend_module,
        redis_backend_module,
        sqlspec_backend_module,
    ):
        monkeypatch.setattr(module, "_utc_now", lambda: fixed_now)

    high = await queue_backend.enqueue("tasks.external.high", execution_backend="cloudrun", id=UUID(int=2))
    low = await queue_backend.enqueue("tasks.external.low", execution_backend="cloudrun", id=UUID(int=1))
    await queue_backend.set_execution_ref(high.id, "cloudrun", "jobs/high")
    await queue_backend.set_execution_ref(low.id, "cloudrun", "jobs/low")

    assert [record.id for record in await queue_backend.list_running_external(limit=1)] == [low.id]


async def test_backend_contract_cancel_task_honours_retry_generation_fence(queue_backend: "BaseQueueBackend") -> "None":
    task = await queue_backend.enqueue("tasks.fenced.cancel")
    claimed = await queue_backend.claim_many(limit=1)
    assert len(claimed) == 1

    assert await queue_backend.cancel_task(task.id, include_running=True, expected_retry_count=1) is False
    stored = await queue_backend.get_task(task.id)
    assert stored is not None and stored.status == "running"

    assert await queue_backend.cancel_task(task.id, include_running=True, expected_retry_count=0) is True
    stored = await queue_backend.get_task(task.id)
    assert stored is not None and stored.status == "cancelled"

    assert await queue_backend.cancel_task(task.id, include_running=True) is False


async def test_backend_contract_finalize_external_dispatch_does_not_resurrect_cancelled(
    queue_backend: "BaseQueueBackend",
) -> "None":
    task = await queue_backend.enqueue("tasks.race.finalize")
    reservation_ref = f"__litestar_queues_dispatching__:{int(time.time()) + 900}:{uuid4()}"
    reserved = await queue_backend.reserve_external_dispatch(task.id, "cloudrun", reservation_ref)
    assert reserved is not None and reserved.status in {"pending", "scheduled"}

    assert await queue_backend.cancel_task(task.id) is True

    finalized = await queue_backend.finalize_external_dispatch(
        task.id, reservation_ref, "cloudrun", "projects/p/locations/r/jobs/j/executions/e-1"
    )
    assert finalized is None

    stored = await queue_backend.get_task(task.id)
    assert stored is not None
    assert stored.status == "cancelled"
    assert stored.execution_ref == reservation_ref


async def test_backend_contract_bulk_cancels_matching_domain_predicate(queue_backend: "BaseQueueBackend") -> "None":
    first = await queue_backend.enqueue(
        "tasks.bulk.cancel",
        kwargs={"workspace_id": "workspace-1", "collection_id": "collection-1"},
        metadata={"kind": "refresh"},
    )
    running = await queue_backend.enqueue(
        "tasks.bulk.cancel", kwargs={"workspace_id": "workspace-1"}, metadata={"kind": "refresh"}
    )
    wrong_workspace = await queue_backend.enqueue(
        "tasks.bulk.cancel", kwargs={"workspace_id": "workspace-2"}, metadata={"kind": "refresh"}
    )
    wrong_metadata = await queue_backend.enqueue(
        "tasks.bulk.cancel", kwargs={"workspace_id": "workspace-1"}, metadata={"kind": "other"}
    )
    wrong_task = await queue_backend.enqueue(
        "tasks.bulk.keep", kwargs={"workspace_id": "workspace-1"}, metadata={"kind": "refresh"}
    )
    claimed = await queue_backend.claim_task(running.id)
    assert claimed is not None

    without_running = await queue_backend.cancel_tasks(
        task_name="tasks.bulk.cancel", kwargs={"workspace_id": "workspace-1"}, metadata={"kind": "refresh"}
    )
    with_running = await queue_backend.cancel_tasks(
        task_name="tasks.bulk.cancel",
        kwargs={"workspace_id": "workspace-1"},
        metadata={"kind": "refresh"},
        include_running=True,
    )
    stored_first = await queue_backend.get_task(first.id)
    stored_running = await queue_backend.get_task(running.id)
    stored_wrong_workspace = await queue_backend.get_task(wrong_workspace.id)
    stored_wrong_metadata = await queue_backend.get_task(wrong_metadata.id)
    stored_wrong_task = await queue_backend.get_task(wrong_task.id)

    assert without_running == 1
    assert with_running == 1
    assert stored_first is not None
    assert stored_running is not None
    assert stored_wrong_workspace is not None
    assert stored_wrong_metadata is not None
    assert stored_wrong_task is not None
    assert stored_first.status == "cancelled"
    assert stored_running.status == "cancelled"
    assert stored_wrong_workspace.status == "pending"
    assert stored_wrong_metadata.status == "pending"
    assert stored_wrong_task.status == "pending"


async def test_backend_contract_exposes_operational_queries_and_cleanup(queue_backend: "BaseQueueBackend") -> "None":
    completed = await queue_backend.enqueue("tasks.report")
    claimed_completed = await queue_backend.claim_task(completed.id)
    assert claimed_completed is not None
    await queue_backend.complete_task(claimed_completed.id, result={"ok": True})

    running = await queue_backend.enqueue("tasks.running")
    claimed_running = await queue_backend.claim_task(running.id)
    assert claimed_running is not None
    assert claimed_running.heartbeat_at is not None

    await queue_backend.null_heartbeats([claimed_running.id])
    stored_running = await queue_backend.get_task(claimed_running.id)
    statistics = await queue_backend.get_statistics()
    completed_records = await queue_backend.list_completed_by_task("tasks.report")
    cleanup_count = await queue_backend.cleanup_terminal(datetime.now(UTC) + timedelta(seconds=1))

    assert stored_running is not None
    assert stored_running.heartbeat_at is None
    assert statistics.completed == 1
    assert statistics.running == 1
    assert [record.id for record in completed_records] == [completed.id]
    assert cleanup_count == 1
    assert await queue_backend.get_task(completed.id) is None
    assert await queue_backend.get_task(running.id) is not None


async def test_backend_contract_recovers_stale_running_records(queue_backend: "BaseQueueBackend") -> "None":
    requeued = await queue_backend.enqueue(
        "tasks.stale.requeue", priority=10, max_retries=2, metadata={"requeue_on_stale": True}
    )
    failed = await queue_backend.enqueue("tasks.stale.fail", max_retries=0, metadata={"requeue_on_stale": True})
    handler_needed = await queue_backend.enqueue(
        "tasks.stale.handler", max_retries=3, metadata={"requeue_on_stale": False}
    )
    claimed_requeued = await queue_backend.claim_task(requeued.id)
    assert claimed_requeued is not None
    retried_requeued = await queue_backend.fail_task(requeued.id, "first failure")
    assert retried_requeued is not None
    assert retried_requeued.status == "pending"
    claimed_requeued = await queue_backend.claim_task(requeued.id)
    assert claimed_requeued is not None
    for record in (failed, handler_needed):
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None

    result = await queue_backend.requeue_stale_running(stale_after=timedelta(seconds=-2))
    stored_requeued = await queue_backend.get_task(requeued.id)
    stored_failed = await queue_backend.get_task(failed.id)
    stored_handler_needed = await queue_backend.get_task(handler_needed.id)

    assert result.requeued == 1
    assert result.failed == 2
    assert result.handler_needed == 1
    assert stored_requeued is not None
    assert stored_requeued.status == "pending"
    assert stored_requeued.retry_count == 2
    assert stored_requeued.priority == 10
    assert stored_requeued.error == "first failure"
    assert stored_failed is not None
    assert stored_failed.status == "failed"
    assert stored_handler_needed is not None
    assert stored_handler_needed.status == "failed"


async def test_backend_contract_fences_heartbeat_and_terminal_updates(queue_backend: "BaseQueueBackend") -> "None":
    empty_result = await queue_backend.touch_heartbeats([])
    assert empty_result == HeartbeatTouchResult()

    record = await queue_backend.enqueue("tasks.stale.fenced", max_retries=1, metadata={"existing": "kept"})
    claimed = await queue_backend.claim_task(record.id)
    assert claimed is not None
    expected_retry_count = claimed.retry_count

    touch_result = await queue_backend.touch_heartbeats([
        HeartbeatTouch(task_id=record.id, expected_retry_count=expected_retry_count + 1),
        HeartbeatTouch(
            task_id=record.id, expected_retry_count=expected_retry_count, metadata_patch={"progress_detail": "row 5"}
        ),
    ])
    touched = await queue_backend.get_task(record.id)
    assert touch_result.touched_task_ids == {record.id}
    assert touch_result.missed_task_ids == {record.id}
    assert touched is not None
    assert touched.metadata == {"existing": "kept", "progress_detail": "row 5"}

    stale_result = await queue_backend.requeue_stale_running(stale_after=timedelta(seconds=-2))
    assert stale_result.requeued == 1

    reclaimed = await queue_backend.claim_task(record.id)
    assert reclaimed is not None
    heartbeat = reclaimed.heartbeat_at
    assert (
        await queue_backend.complete_task(record.id, result="late", expected_retry_count=expected_retry_count) is None
    )
    assert await queue_backend.fail_task(record.id, "late", expected_retry_count=expected_retry_count) is None
    await queue_backend.null_heartbeats([record.id], expected_retry_count=expected_retry_count)
    stored = await queue_backend.get_task(record.id)

    assert stored is not None
    assert stored.status == "running"
    assert stored.retry_count == 1
    assert stored.heartbeat_at == heartbeat


async def test_backend_contract_cleanup_terminal_honors_bounded_limit(queue_backend: "BaseQueueBackend") -> "None":
    """Bounded terminal cleanup removes at most ``limit`` per call and never overlaps."""
    for index in range(5):
        record = await queue_backend.enqueue(f"tasks.cleanup.bound.{index}")
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None
        await queue_backend.complete_task(claimed.id)

    before = datetime.now(UTC) + timedelta(seconds=1)
    first = await queue_backend.cleanup_terminal(before, limit=2)
    second = await queue_backend.cleanup_terminal(before, limit=2)
    third = await queue_backend.cleanup_terminal(before, limit=2)
    fourth = await queue_backend.cleanup_terminal(before, limit=2)

    assert first == 2
    assert second == 2
    assert third == 1
    assert fourth == 0
    statistics = await queue_backend.get_statistics()
    assert statistics.completed == 0


async def test_backend_contract_requeue_stale_honors_bounded_limit(queue_backend: "BaseQueueBackend") -> "None":
    """Bounded stale recovery recovers at most ``limit`` per call with zero overlap."""
    records = []
    for index in range(4):
        record = await queue_backend.enqueue(
            f"tasks.stale.bound.{index}", max_retries=3, metadata={"requeue_on_stale": True}
        )
        claimed = await queue_backend.claim_task(record.id)
        assert claimed is not None
        records.append(record)

    first = await queue_backend.requeue_stale_running(stale_after=timedelta(seconds=-2), limit=2)
    second = await queue_backend.requeue_stale_running(stale_after=timedelta(seconds=-2), limit=2)
    third = await queue_backend.requeue_stale_running(stale_after=timedelta(seconds=-2), limit=2)

    assert first.requeued == 2
    assert second.requeued == 2
    assert third.requeued == 0
    for record in records:
        stored = await queue_backend.get_task(record.id)
        assert stored is not None
        assert stored.status == "pending"
        assert stored.retry_count == 1


async def test_backend_contract_maintenance_fences_holders(queue_backend: "BaseQueueBackend") -> "None":
    """A held maintenance ownership denies other holders; only the matching token releases it."""
    assert queue_backend.capabilities.supports_maintenance is True
    ttl = timedelta(seconds=60)

    assert await queue_backend.acquire_maintenance("queue-maintenance", "token-a", ttl=ttl) is True
    assert await queue_backend.acquire_maintenance("queue-maintenance", "token-b", ttl=ttl) is False
    assert await queue_backend.release_maintenance("queue-maintenance", "token-b") is False
    assert await queue_backend.release_maintenance("queue-maintenance", "token-a") is True
    assert await queue_backend.acquire_maintenance("queue-maintenance", "token-b", ttl=ttl) is True
    assert await queue_backend.release_maintenance("queue-maintenance", "token-b") is True


async def test_backend_contract_maintenance_expires(queue_backend: "BaseQueueBackend") -> "None":
    """An expired maintenance ownership can be reacquired by a fresh holder."""
    assert (
        await queue_backend.acquire_maintenance("queue-maintenance", "token-a", ttl=timedelta(milliseconds=50)) is True
    )
    await asyncio.sleep(0.2)
    assert await queue_backend.acquire_maintenance("queue-maintenance", "token-b", ttl=timedelta(seconds=60)) is True
    assert await queue_backend.release_maintenance("queue-maintenance", "token-b") is True


async def test_backend_contract_maintenance_renews_same_token(queue_backend: "BaseQueueBackend") -> "None":
    """Reacquiring with the holding token succeeds and extends the lease deadline."""
    assert (
        await queue_backend.acquire_maintenance("queue-maintenance", "token-a", ttl=timedelta(milliseconds=250)) is True
    )
    assert await queue_backend.acquire_maintenance("queue-maintenance", "token-a", ttl=timedelta(seconds=60)) is True
    await asyncio.sleep(0.4)
    assert await queue_backend.acquire_maintenance("queue-maintenance", "token-b", ttl=timedelta(seconds=60)) is False
    assert await queue_backend.release_maintenance("queue-maintenance", "token-a") is True


async def test_memory_backend_notifications_wake_waiters() -> "None":
    backend = InMemoryQueueBackend()
    waiter = asyncio.create_task(backend.wait_for_wakeups(timeout=1))

    await backend.enqueue("tasks.notified")

    assert await waiter is True
    assert await backend.wait_for_wakeups(timeout=0.01) is False


async def test_task_dependency_resolver_merges_kwargs_into_task_call(queue_backend: "BaseQueueBackend") -> "None":
    clear_task_registry()

    async def resolver(
        _task: "Task[..., object]", _record: "QueuedTaskRecord", _context: "TaskExecutionContext"
    ) -> "dict[str, object]":
        return {"injected_service": "from-resolver"}

    @task("contract.resolver.merge")
    async def consume(**kwargs: "object") -> "dict[str, object]":
        return {"injected_service": kwargs["injected_service"]}

    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        execution_backend="immediate",
        task_dependency_resolver=resolver,
    )
    service = QueueService(config, queue_backend=queue_backend)

    async with service:
        result = await service.enqueue("contract.resolver.merge")
        await result.refresh()

    assert result.status == "completed"
    assert isinstance(result.result, dict)
    assert result.result["injected_service"] == "from-resolver"


async def test_task_dependency_provider_scopes_a_successful_attempt(queue_backend: "BaseQueueBackend") -> "None":
    clear_task_registry()

    events: "list[str]" = []

    import contextlib

    @contextlib.asynccontextmanager
    async def provider(
        _task: "Task[..., object]", _record: "QueuedTaskRecord", _context: "TaskExecutionContext"
    ) -> "AsyncIterator[dict[str, object]]":
        events.append("acquire")
        try:
            yield {"injected_service": "from-provider"}
        finally:
            events.append("cleanup")

    @task("contract.provider.success")
    async def consume(**kwargs: "object") -> "dict[str, object]":
        events.append("body")
        return {"injected_service": kwargs["injected_service"]}

    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        execution_backend="immediate",
        task_dependency_provider=cast("Any", provider),
    )
    service = QueueService(config, queue_backend=queue_backend)

    async with service:
        result = await service.enqueue("contract.provider.success")
        await result.refresh()

    assert events == ["acquire", "body", "cleanup"]
    assert result.status == "completed"
    assert isinstance(result.result, dict)
    assert result.result["injected_service"] == "from-provider"


async def test_task_dependency_provider_closes_on_failure(queue_backend: "BaseQueueBackend") -> "None":
    clear_task_registry()

    events: "list[str]" = []

    import contextlib

    @contextlib.asynccontextmanager
    async def provider(
        _task: "Task[..., object]", _record: "QueuedTaskRecord", _context: "TaskExecutionContext"
    ) -> "AsyncIterator[dict[str, object]]":
        events.append("acquire")
        try:
            yield {"injected_service": "from-provider"}
        finally:
            events.append("cleanup")

    boom_msg = "boom"

    @task("contract.provider.failure")
    async def consume(**kwargs: "object") -> "dict[str, object]":
        events.append("body")
        raise RuntimeError(boom_msg)

    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        execution_backend="immediate",
        task_dependency_provider=cast("Any", provider),
    )
    service = QueueService(config, queue_backend=queue_backend)

    async with service:
        result = await service.enqueue("contract.provider.failure", retries=0)
        await result.refresh()

    assert events == ["acquire", "body", "cleanup"]
    assert result.status == "failed"
    assert result.error is not None
    assert "boom" in result.error


async def test_task_dependency_resolver_cannot_override_task_context(queue_backend: "BaseQueueBackend") -> "None":
    clear_task_registry()

    async def resolver(
        _task: "Task[..., object]", _record: "QueuedTaskRecord", _context: "TaskExecutionContext"
    ) -> "dict[str, object]":
        return {"injected_service": "resolved", "_task_context": "hijacked"}

    @task("contract.resolver.context")
    async def consume(**kwargs: "object") -> "dict[str, object]":
        task_context = kwargs.pop("_task_context")
        assert isinstance(task_context, TaskExecutionContext)
        return {
            "ctx_type": type(task_context).__name__,
            "ctx_task_name": task_context.task_name,
            "extra_keys": sorted(kwargs),
        }

    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        execution_backend="immediate",
        task_dependency_resolver=resolver,
    )
    service = QueueService(config, queue_backend=queue_backend)

    async with service:
        result = await service.enqueue("contract.resolver.context")
        await result.refresh()

    assert result.status == "completed"
    assert isinstance(result.result, dict)
    assert result.result["ctx_type"] == "TaskExecutionContext"
    assert result.result["ctx_task_name"] == "contract.resolver.context"
    assert result.result["extra_keys"] == ["injected_service"]


async def test_task_dependency_resolver_exception_records_failure_and_retries(
    queue_backend: "BaseQueueBackend",
) -> "None":
    clear_task_registry()
    sink = InMemoryQueueEventSink()
    publisher = QueueEventPublisher(sink)

    attempts = {"count": 0}

    async def resolver(
        _task: "Task[..., object]", _record: "QueuedTaskRecord", _context: "TaskExecutionContext"
    ) -> "dict[str, object]":
        attempts["count"] += 1
        if attempts["count"] == 1:
            msg = "resolver boom"
            raise RuntimeError(msg)
        return {}

    @task("contract.resolver.retry", retries=1)
    async def succeed() -> "str":
        return "ok"

    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="memory",
        task_dependency_resolver=resolver,
        execution_backend="local",
        events=QueueEventsConfig(delivery=EventDeliveryConfig()),
    )
    service = QueueService(config, queue_backend=queue_backend, event_publisher=publisher)

    async with service:
        enqueued = await service.enqueue("contract.resolver.retry")
        assert enqueued.record is not None
        first_claim = await queue_backend.claim_task(enqueued.record.id)
        assert first_claim is not None
        first_outcome = await service.execute_record(first_claim)
        assert first_outcome.status == "pending"
        assert first_outcome.retry_count == 1
        assert first_outcome.error == "resolver boom"

        assert enqueued.record is not None
        second_claim = await queue_backend.claim_task(enqueued.record.id)
        assert second_claim is not None
        second_outcome = await service.execute_record(second_claim)

    assert attempts["count"] == 2
    assert second_outcome.status == "completed"

    event_types = [event.type for event in sink.events]
    assert "task.failed" in event_types
    failed_event = next(event for event in sink.events if event.type == "task.failed")
    assert failed_event.message == "resolver boom"
    failed_index = event_types.index("task.failed")
    completed_index = event_types.index("task.completed")
    assert failed_index < completed_index


async def test_task_dependency_resolver_default_is_none_with_no_invocation(queue_backend: "BaseQueueBackend") -> "None":
    clear_task_registry()
    config = QueueConfig(
        worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="immediate"
    )
    assert config.task_dependency_resolver is None

    @task("contract.resolver.default")
    async def default() -> "str":
        return "ok"

    service = QueueService(config, queue_backend=queue_backend)
    captured: "list[object]" = []

    original = Task.execute_record

    async def spy(self: "Task[..., object]", record: "QueuedTaskRecord", **kwargs: "object") -> "object":
        extra_kwargs = kwargs.get("extra_kwargs")
        task_context = kwargs.get("task_context")
        assert extra_kwargs is None or isinstance(extra_kwargs, dict)
        assert task_context is None or isinstance(task_context, TaskExecutionContext)
        captured.append(extra_kwargs if "extra_kwargs" in kwargs else "MISSING")
        return await original(self, record, task_context=task_context, extra_kwargs=extra_kwargs)

    from unittest.mock import patch

    with patch.object(Task, "execute_record", spy):
        async with service:
            result = await service.enqueue("contract.resolver.default")
            await result.refresh()

    assert result.status == "completed"
    assert captured == [None]


async def test_queue_service_runtime_overrides_preserve_execution_metadata_and_delay() -> "None":
    @task("tasks.external", execution_backend="local")
    async def external_task() -> "str":
        return "ok"

    delayed = external_task.using(
        description="external profile task",
        execution_backend="cloudrun",
        execution_profile="batch-small",
        log_level="debug",
        log_success=True,
        run_after=timedelta(minutes=5),
    )

    async with QueueService(
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="immediate")
    ) as service:
        result = await service.enqueue(delayed)

    assert result.status == "scheduled"
    assert result.record is not None
    assert result.record.execution_backend == "cloudrun"
    assert result.record.execution_profile == "batch-small"
    assert result.record.metadata["description"] == "external profile task"
    assert result.record.metadata["log_level"] == "debug"
    assert result.record.metadata["log_success"] is True
    assert result.record.scheduled_at is not None
    assert result.record.scheduled_at > datetime.now(UTC) + timedelta(minutes=4)


async def test_backend_contract_forever_reservation_returns_owner_on_conflict(
    queue_backend: "BaseQueueBackend",
) -> "None":
    from tests.integration._uniqueness_contract import assert_reserve_returns_owner_on_conflict

    await assert_reserve_returns_owner_on_conflict(queue_backend)


async def test_backend_contract_forever_reset_is_only_deletion_path(queue_backend: "BaseQueueBackend") -> "None":
    from tests.integration._uniqueness_contract import assert_reset_is_only_deletion_path

    await assert_reset_is_only_deletion_path(queue_backend)


async def test_backend_contract_forever_reservation_survives_terminal_cleanup(
    queue_backend: "BaseQueueBackend",
) -> "None":
    from tests.integration._uniqueness_contract import assert_reservation_survives_terminal_cleanup

    await assert_reservation_survives_terminal_cleanup(queue_backend)


async def test_backend_contract_forever_concurrent_reservation_single_winner(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    if "sync-driver" in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: single-writer sync driver cannot reserve concurrently")
    from tests.integration._uniqueness_contract import assert_concurrent_reservation_has_single_winner

    await assert_concurrent_reservation_has_single_winner(queue_backend)


async def test_backend_contract_fences_expired_claims(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    if "expiry" not in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: backend does not advertise expiry support")
    from tests.integration._expiry_contract import assert_expired_claim_is_fenced

    await assert_expired_claim_is_fenced(queue_backend)


async def test_backend_contract_expire_overdue_transitions_and_reports(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    if "expiry" not in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: backend does not advertise expiry support")
    from tests.integration._expiry_contract import assert_expire_overdue_transitions_and_reports

    await assert_expire_overdue_transitions_and_reports(queue_backend)


async def test_backend_contract_claim_many_reports_owned_expirations(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    if "expiry" not in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: backend does not advertise expiry support")
    from tests.integration._expiry_contract import assert_claim_many_reports_owned_expirations

    await assert_claim_many_reports_owned_expirations(queue_backend)


async def test_backend_contract_expiry_fences_retry_requeue(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    if "expiry" not in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: backend does not advertise expiry support")
    from tests.integration._expiry_contract import assert_expiry_fences_retry_requeue

    await assert_expiry_fences_retry_requeue(queue_backend)


async def test_backend_contract_future_deadline_is_claimable(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    if "expiry" not in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: backend does not advertise expiry support")
    from tests.integration._expiry_contract import assert_future_deadline_is_claimable

    await assert_future_deadline_is_claimable(queue_backend)


async def test_backend_contract_external_dispatch_reservation_is_fenced(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    if "expiry" not in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: backend does not advertise expiry support")
    from tests.integration._expiry_contract import assert_external_dispatch_reservation_is_fenced

    await assert_external_dispatch_reservation_is_fenced(queue_backend)


async def test_backend_contract_finalized_dispatch_claims_after_queue_deadline(
    queue_backend: "BaseQueueBackend", queue_backend_case: "BackendCase"
) -> "None":
    if "expiry" not in queue_backend_case.capabilities:
        pytest.skip(f"{queue_backend_case.name}: backend does not advertise expiry support")
    from tests.integration._expiry_contract import assert_finalized_dispatch_claims_after_queue_deadline

    await assert_finalized_dispatch_claims_after_queue_deadline(queue_backend)


async def test_backend_contract_retires_a_record_whose_task_name_is_unknown(
    queue_backend: "BaseQueueBackend",
) -> "None":
    """A name this process cannot resolve ends the record on every backend.

    Redelivering will not teach the process a task it does not have, so the
    record has to reach a terminal state. That failure is a write, and every
    persistent backend only accepts one over a record that is running and owned
    at the retry count the writer claimed -- which is why the claim has to be
    taken before the name is looked up. The in-memory backend accepts the write
    either way, so it is the one place this ordering mistake stays invisible.
    """
    from litestar_queues.consumer import TaskExitCode, consume_one

    clear_task_registry()
    config = QueueConfig(
        worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend="cloudrun"
    )
    record = await queue_backend.enqueue("contract.consumer.never_registered", max_retries=0)

    async with QueueService(config, queue_backend=queue_backend) as service:
        exit_code = await consume_one(service, record.id)
        stored = await queue_backend.get_task(record.id)

    assert exit_code == TaskExitCode.UNKNOWN_TASK
    assert stored is not None
    assert stored.status == "failed"
    assert stored.is_terminal
    assert stored.error is not None
    assert "contract.consumer.never_registered" in stored.error


async def test_backend_contract_assign_worker_persists_ownership(queue_backend: "BaseQueueBackend") -> "None":
    from tests.integration._interrupt_contract import assert_assign_worker_persists_ownership

    await assert_assign_worker_persists_ownership(queue_backend)


async def test_backend_contract_interrupts_owned_running_record(queue_backend: "BaseQueueBackend") -> "None":
    from tests.integration._interrupt_contract import assert_interrupts_owned_running_record

    await assert_interrupts_owned_running_record(queue_backend)


async def test_backend_contract_interruption_does_not_consume_retry_budget(queue_backend: "BaseQueueBackend") -> "None":
    from tests.integration._interrupt_contract import assert_interruption_does_not_consume_retry_budget

    await assert_interruption_does_not_consume_retry_budget(queue_backend)


async def test_backend_contract_interruption_does_not_consume_failure_budget(
    queue_backend: "BaseQueueBackend",
) -> "None":
    from tests.integration._interrupt_contract import assert_interruption_does_not_consume_failure_budget

    await assert_interruption_does_not_consume_failure_budget(queue_backend)


async def test_backend_contract_stale_requeue_priority_policy(queue_backend: "BaseQueueBackend") -> "None":
    from tests.integration._interrupt_contract import assert_stale_requeue_priority_policy

    await assert_stale_requeue_priority_policy(queue_backend)


async def test_backend_contract_event_extra(queue_backend: "BaseQueueBackend") -> "None":
    from tests.integration._event_extra_contract import assert_event_extra_contract

    await assert_event_extra_contract(queue_backend)


async def test_backend_contract_event_actor(queue_backend: "BaseQueueBackend") -> "None":
    from tests.integration._event_extra_contract import assert_event_actor_contract

    await assert_event_actor_contract(queue_backend)


async def _run_list_tasks_parity_workload(
    service: "QueueService", backend: "BaseQueueBackend", advance_clock: "Callable[[], None]"
) -> "dict[str, object]":
    t1 = await service.enqueue("tasks.parity.email", queue="emails", key="parity:completed:1")
    claimed_t1 = await backend.claim_task(t1.id)
    assert claimed_t1 is not None
    await backend.complete_task(claimed_t1.id, result={"ok": True})

    advance_clock()
    t2 = await service.enqueue("tasks.parity.report", queue="reports", retries=0)
    claimed_t2 = await backend.claim_task(t2.id)
    assert claimed_t2 is not None
    await backend.fail_task(claimed_t2.id, "report failed", retry=False)

    advance_clock()
    t3 = await service.enqueue("tasks.parity.digest", queue="emails", retries=0)
    claimed_t3 = await backend.claim_task(t3.id)
    assert claimed_t3 is not None
    await backend.fail_task(claimed_t3.id, "digest failed", retry=False)

    advance_clock()
    t4 = await service.enqueue("tasks.parity.email", queue="emails")
    claimed_t4 = await backend.claim_task(t4.id)
    assert claimed_t4 is not None

    advance_clock()
    t5 = await service.enqueue("tasks.parity.email", queue="emails", key="parity:active:1")

    labels = {t1.id: "t1", t2.id: "t2", t3.id: "t3", t4.id: "t4", t5.id: "t5"}

    page_one = await service.list_tasks(status=("completed", "failed"), queue="emails", limit=1, offset=0)
    page_two = await service.list_tasks(status=("completed", "failed"), queue="emails", limit=1, offset=1)
    by_task_name = await service.list_tasks(task_name="tasks.parity.email", limit=10, offset=0)
    by_key = await service.list_tasks(key="parity:active:1")
    empty_status = await service.list_tasks(status=())
    past_end = await service.list_tasks(limit=2, offset=10)

    assert [item.id for item in page_one.items] == [t3.id]
    assert [item.id for item in page_two.items] == [t1.id]
    assert [item.id for item in by_task_name.items] == [t5.id, t4.id, t1.id]
    assert [item.id for item in by_key.items] == [t5.id]
    assert empty_status == TaskListPage(items=[], limit=50, offset=0, total=0)
    assert past_end == TaskListPage(items=[], limit=2, offset=10, total=5)

    with pytest.raises(QueueConfigurationError):
        await service.list_tasks(limit=0)
    with pytest.raises(QueueConfigurationError):
        await service.list_tasks(status="bogus")  # type: ignore[arg-type]

    return {
        "page_one": ([labels[item.id] for item in page_one.items], page_one.total, page_one.has_more),
        "page_two": ([labels[item.id] for item in page_two.items], page_two.total, page_two.has_more),
        "by_task_name": ([labels[item.id] for item in by_task_name.items], by_task_name.total, by_task_name.has_more),
        "by_key": ([labels[item.id] for item in by_key.items], by_key.total, by_key.has_more),
        "empty_status": (len(empty_status.items), empty_status.total, empty_status.has_more),
        "past_end": (len(past_end.items), past_end.total, past_end.has_more),
    }


async def test_queue_service_list_tasks_advanced_alchemy_and_memory_parity(
    tmp_path: "Path", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    pytest.importorskip("advanced_alchemy")
    pytest.importorskip("aiosqlite")
    pytest.importorskip("sqlalchemy")

    from advanced_alchemy.base import UUIDAuditBase
    from advanced_alchemy.extensions.litestar import SQLAlchemyAsyncConfig
    from sqlalchemy import MetaData

    from litestar_queues.backends.advanced_alchemy import (
        QueueTaskModelMixin,
        SQLAlchemyBackend,
        SQLAlchemyBackendConfig,
    )
    from litestar_queues.backends.advanced_alchemy import service as advanced_alchemy_service_module
    from tests.integration.backends.advanced_alchemy._aa_schema import create_tables

    clear_task_registry()

    @task("tasks.parity.email")
    async def parity_email() -> "str":
        return "email"

    @task("tasks.parity.report")
    async def parity_report() -> "str":
        return "report"

    @task("tasks.parity.digest")
    async def parity_digest() -> "str":
        return "digest"

    class _ParityBase(UUIDAuditBase):
        __abstract__ = True
        metadata = MetaData()

    class _ParityQueueTask(_ParityBase, QueueTaskModelMixin):
        __tablename__ = "aa_queue_service_parity_task"

    current_now = [datetime(2026, 11, 10, 18, 0, 0, tzinfo=UTC)]

    class _FixedDateTime(datetime):
        @classmethod
        def now(cls, tz: "tzinfo | None" = None) -> "Self":
            value = current_now[0] if tz is not None else current_now[0].replace(tzinfo=None)
            return cls(
                value.year,
                value.month,
                value.day,
                value.hour,
                value.minute,
                value.second,
                value.microsecond,
                tzinfo=value.tzinfo,
            )

    def _advance_clock() -> "None":
        current_now[0] += timedelta(seconds=10)

    monkeypatch.setattr(models_module, "datetime", _FixedDateTime)
    monkeypatch.setattr(advanced_alchemy_service_module, "_utc_now", lambda: current_now[0])
    monkeypatch.setattr(memory_backend_module, "_utc_now", lambda: current_now[0])

    sqlalchemy_config = SQLAlchemyAsyncConfig(connection_string=f"sqlite+aiosqlite:///{tmp_path / 'parity.db'}")
    await create_tables(sqlalchemy_config, _ParityQueueTask)
    aa_backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(sqlalchemy_config=sqlalchemy_config, model_class=_ParityQueueTask)
    )
    memory_backend = InMemoryQueueBackend()
    worker_cfg = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")

    try:
        async with QueueService(worker_cfg, queue_backend=aa_backend) as aa_service:
            aa_snapshot = await _run_list_tasks_parity_workload(aa_service, aa_backend, _advance_clock)
    finally:
        await sqlalchemy_config.get_engine().dispose()

    current_now[0] = datetime(2026, 11, 10, 18, 0, 0, tzinfo=UTC)
    async with QueueService(worker_cfg, queue_backend=memory_backend) as memory_service:
        memory_snapshot = await _run_list_tasks_parity_workload(memory_service, memory_backend, _advance_clock)

    assert aa_snapshot == memory_snapshot
    assert aa_snapshot == {
        "page_one": (["t3"], 2, True),
        "page_two": (["t1"], 2, False),
        "by_task_name": (["t5", "t4", "t1"], 3, False),
        "by_key": (["t5"], 1, False),
        "empty_status": (0, 0, False),
        "past_end": (0, 5, False),
    }


async def _seed_list_tasks_contract_records(
    queue_backend: "BaseQueueBackend", advance_clock: "Callable[[], None]"
) -> "dict[str, QueuedTaskRecord]":
    t1 = await queue_backend.enqueue("tasks.list.alpha", queue="alpha")
    advance_clock()
    t2 = await queue_backend.enqueue("tasks.list.beta", queue="beta", key="k1")
    claimed_t2 = await queue_backend.claim_task(t2.id)
    assert claimed_t2 is not None
    advance_clock()
    t3 = await queue_backend.enqueue("tasks.list.alpha", queue="beta", max_retries=0)
    claimed_t3 = await queue_backend.claim_task(t3.id)
    assert claimed_t3 is not None
    await queue_backend.complete_task(claimed_t3.id, result={"ok": True})
    advance_clock()
    t4 = await queue_backend.enqueue("tasks.list.beta", queue="alpha", max_retries=0)
    claimed_t4 = await queue_backend.claim_task(t4.id)
    assert claimed_t4 is not None
    await queue_backend.fail_task(claimed_t4.id, "boom", retry=False)
    advance_clock()
    tie_low = await queue_backend.enqueue("tasks.list.tie", queue="tie", id=UUID(int=1))
    tie_high = await queue_backend.enqueue("tasks.list.tie", queue="tie", id=UUID(int=2))
    return {"t1": t1, "t2": t2, "t3": t3, "t4": t4, "tie_low": tie_low, "tie_high": tie_high}


async def test_backend_contract_list_tasks_filters_paginates_and_tiebreaks(
    queue_backend: "BaseQueueBackend", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Backend list_tasks filters, slices, orders newest-first, and breaks timestamp ties by id DESC."""
    current_now = [datetime(2026, 11, 10, 18, 0, 0, tzinfo=UTC)]

    class _FixedDateTime(datetime):
        @classmethod
        def now(cls, tz: "tzinfo | None" = None) -> "Self":
            value = current_now[0] if tz is not None else current_now[0].replace(tzinfo=None)
            return cls(
                value.year,
                value.month,
                value.day,
                value.hour,
                value.minute,
                value.second,
                value.microsecond,
                tzinfo=value.tzinfo,
            )

    def _advance_clock() -> "None":
        current_now[0] += timedelta(seconds=10)

    monkeypatch.setattr(models_module, "datetime", _FixedDateTime)
    monkeypatch.setattr(memory_backend_module, "_utc_now", lambda: current_now[0])
    if sqlspec_backend_module is not None:
        monkeypatch.setattr(sqlspec_backend_module, "_utc_now", lambda: current_now[0])

    seeded = await _seed_list_tasks_contract_records(queue_backend, _advance_clock)
    all_page = await queue_backend.list_tasks(limit=2, offset=0)
    slice_page = await queue_backend.list_tasks(status=("pending", "running", "completed", "failed"), limit=2, offset=1)
    beta_page = await queue_backend.list_tasks(status=("running", "completed"), queue="beta")
    alpha_tasks = await queue_backend.list_tasks(task_name="tasks.list.alpha")
    keyed_page = await queue_backend.list_tasks(key="k1")
    tie_page_0 = await queue_backend.list_tasks(queue="tie", limit=1, offset=0)
    tie_page_1 = await queue_backend.list_tasks(queue="tie", limit=1, offset=1)
    empty_status = await queue_backend.list_tasks(status=())
    past_end = await queue_backend.list_tasks(queue="tie", limit=1, offset=5)

    assert (all_page.total, all_page.has_more) == (6, True)
    assert [item.id for item in all_page.items] == [seeded["tie_high"].id, seeded["tie_low"].id]
    assert (slice_page.total, slice_page.has_more) == (6, True)
    assert [item.id for item in slice_page.items] == [seeded["tie_low"].id, seeded["t4"].id]
    assert (beta_page.total, beta_page.has_more) == (2, False)
    assert [item.id for item in beta_page.items] == [seeded["t3"].id, seeded["t2"].id]
    assert (alpha_tasks.total, [item.id for item in alpha_tasks.items]) == (2, [seeded["t3"].id, seeded["t1"].id])
    assert (keyed_page.total, keyed_page.has_more, [item.id for item in keyed_page.items]) == (
        1,
        False,
        [seeded["t2"].id],
    )
    assert (tie_page_0.total, tie_page_0.has_more, [item.id for item in tie_page_0.items]) == (2, True, [UUID(int=2)])
    assert (tie_page_1.total, tie_page_1.has_more, [item.id for item in tie_page_1.items]) == (2, False, [UUID(int=1)])
    assert empty_status == TaskListPage(items=[], limit=50, offset=0, total=0)
    assert past_end == TaskListPage(items=[], limit=1, offset=5, total=2)

    with pytest.raises(QueueConfigurationError):
        await queue_backend.list_tasks(limit=0)
    with pytest.raises(QueueConfigurationError):
        await queue_backend.list_tasks(status="bogus")  # type: ignore[arg-type]


async def test_backend_contract_reconciliation_fences_for_fail_cancel_and_complete(
    queue_backend: "BaseQueueBackend",
) -> "None":
    """All storage backends enforce expected_status, expected_execution_ref, and clear_execution_ref fences."""
    retryable = await queue_backend.enqueue(
        "tasks.contract.preclaim_retry", execution_backend="cloudrun", max_retries=1
    )
    await queue_backend.set_execution_ref(retryable.id, "cloudrun", "executions/run-1")

    assert (
        await queue_backend.fail_task(
            retryable.id, "wrong-status", expected_retry_count=0, expected_execution_ref="executions/run-1"
        )
        is None
    )
    assert (
        await queue_backend.fail_task(
            retryable.id,
            "wrong-ref",
            expected_retry_count=0,
            expected_execution_ref="executions/other",
            expected_status="unclaimed",
        )
        is None
    )
    retried = await queue_backend.fail_task(
        retryable.id,
        "preclaim-failed",
        expected_retry_count=0,
        expected_execution_ref="executions/run-1",
        expected_status="unclaimed",
        clear_execution_ref=True,
    )
    assert retried is not None
    assert retried.status == "pending"
    assert retried.retry_count == 1
    assert retried.execution_ref is None

    terminal = await queue_backend.enqueue(
        "tasks.contract.preclaim_terminal", execution_backend="cloudrun", max_retries=0
    )
    await queue_backend.set_execution_ref(terminal.id, "cloudrun", "executions/run-term")
    failed = await queue_backend.fail_task(
        terminal.id,
        "preclaim-terminal",
        expected_retry_count=0,
        expected_execution_ref="executions/run-term",
        expected_status="unclaimed",
        clear_execution_ref=True,
    )
    assert failed is not None
    assert failed.status == "failed"
    assert failed.error == "preclaim-terminal"

    cancellable = await queue_backend.enqueue("tasks.contract.preclaim_cancel", execution_backend="cloudrun")
    await queue_backend.set_execution_ref(cancellable.id, "cloudrun", "executions/run-cancel")
    assert await queue_backend.cancel_task(cancellable.id, expected_execution_ref="executions/other") is False
    assert await queue_backend.cancel_task(cancellable.id, expected_execution_ref="executions/run-cancel") is True

    completable = await queue_backend.enqueue("tasks.contract.running_complete", execution_backend="cloudrun")
    await queue_backend.set_execution_ref(completable.id, "cloudrun", "executions/run-done")
    claimed = await queue_backend.claim_task(completable.id)
    assert claimed is not None
    assert (
        await queue_backend.complete_task(
            completable.id, result={"ok": True}, expected_retry_count=0, expected_execution_ref="executions/other"
        )
        is None
    )
    completed = await queue_backend.complete_task(
        completable.id, result={"ok": True}, expected_retry_count=0, expected_execution_ref="executions/run-done"
    )
    assert completed is not None
    assert completed.status == "completed"

    stale = await queue_backend.enqueue("tasks.contract.stale_clear_ref", execution_backend="cloudrun", max_retries=1)
    await queue_backend.set_execution_ref(stale.id, "cloudrun", "executions/run-stale")
    stale_claimed = await queue_backend.claim_task(stale.id)
    assert stale_claimed is not None
    stale_result = await queue_backend.requeue_stale_running(stale_after=timedelta(seconds=-2))
    stale_stored = await queue_backend.get_task(stale.id)
    assert stale_result.requeued >= 1
    assert stale_stored is not None
    assert stale_stored.status == "pending"
    assert stale_stored.retry_count == 1
    assert stale_stored.execution_ref is None
