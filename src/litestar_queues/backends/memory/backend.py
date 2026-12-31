"""In-memory queue backend implementation."""

import asyncio
import threading
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from litestar_queues.backends._notification_wait import PendingNativeRead
from litestar_queues.backends._transitions import (
    ACTIVE_STATUSES,
    apply_assign_worker,
    apply_cancel_task,
    apply_claim_task,
    apply_complete_task,
    apply_fail_task,
    apply_finalize_external_dispatch,
    apply_interrupt_task,
    apply_release_external_dispatch,
    apply_replace_execution_ref,
    apply_reserve_external_dispatch,
    apply_set_execution_ref,
    apply_stale_recovery,
    apply_touch_heartbeat,
    build_new_record,
    build_record_from_request,
    expire_record,
)
from litestar_queues.backends.base import (
    BaseQueueBackend,
    DispatchRepairCandidates,
    is_external_dispatch_reservation,
    normalize_task_list_query,
    record_matches_filters,
)
from litestar_queues.backends.memory.event_log import InMemoryQueueEventLog
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import (
    HeartbeatTouchResult,
    QueueBackendCapabilities,
    QueuedTaskRecord,
    QueueStatistics,
    StaleTaskRecoveryResult,
    TaskListPage,
    TaskReservation,
    _ensure_utc_datetime,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from typing import Literal
    from uuid import UUID

    from litestar_queues.backends.base import ThreadedHeartbeater
    from litestar_queues.config import QueueConfig
    from litestar_queues.events import EventHistoryConfig, QueueEventLog
    from litestar_queues.models import HeartbeatTouch, TaskRequest, TaskStatus

__all__ = ("InMemoryQueueBackend",)

_MIN_DATETIME = datetime(1, 1, 1, tzinfo=UTC)


class _InMemoryThreadedHeartbeater:
    """Thread-safe synchronous heartbeater for ``InMemoryQueueBackend``."""

    __slots__ = ("_backend",)

    def __init__(self, backend: "InMemoryQueueBackend") -> "None":
        self._backend = backend

    def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        """Refresh heartbeats synchronously under the backend's thread lock.

        Returns:
            The task IDs confirmed touched or missed by the backend.
        """
        return self._backend._touch_heartbeats_sync(touches)  # noqa: SLF001

    def close(self) -> "None":
        """Release resources held by the heartbeater (no-op for memory backend)."""


class InMemoryQueueBackend(BaseQueueBackend):
    """In-process queue backend for tests, local development, and examples."""

    __slots__ = (
        "_control_event",
        "_control_pending_read",
        "_event_log",
        "_heartbeat_thread_lock",
        "_keys",
        "_lock",
        "_maintenances",
        "_notification_event",
        "_pending_read",
        "_records",
        "_reservations",
    )

    def __init__(self, config: "QueueConfig | None" = None) -> "None":
        super().__init__(config=config)
        self._records: "dict[UUID, QueuedTaskRecord]" = {}
        self._keys: "dict[str, UUID]" = {}
        self._reservations: "dict[str, TaskReservation]" = {}
        self._lock = asyncio.Lock()
        self._heartbeat_thread_lock = threading.Lock()
        self._notification_event = asyncio.Event()
        self._pending_read = PendingNativeRead()
        self._control_event = asyncio.Event()
        self._control_pending_read = PendingNativeRead()
        self._event_log: "InMemoryQueueEventLog | None" = None
        self._maintenances: "dict[str, tuple[str, datetime]]" = {}

    @property
    def capabilities(self) -> "QueueBackendCapabilities":
        """Backend behavior capabilities."""
        return QueueBackendCapabilities(
            supports_worker_wakeups=True,
            wakeup_backend="asyncio-event",
            wakeups_durable=False,
            supports_maintenance=True,
        )

    def get_event_log(self, config: "EventHistoryConfig") -> "QueueEventLog | None":
        """Return bounded, process-local queue event history when enabled."""
        if self._event_log is None:
            self._event_log = InMemoryQueueEventLog(config)
        return self._event_log

    async def enqueue(
        self,
        task_name: "str",
        *,
        args: "tuple[Any, ...]" = (),
        kwargs: "dict[str, Any] | None" = None,
        queue: "str" = "default",
        priority: "int" = 0,
        max_retries: "int" = 0,
        scheduled_at: "datetime | None" = None,
        expires_at: "datetime | None" = None,
        key: "str | None" = None,
        execution_backend: "str" = "local",
        execution_profile: "str | None" = None,
        metadata: "dict[str, Any] | None" = None,
        id: "UUID | None" = None,  # noqa: A002
    ) -> "QueuedTaskRecord":
        """Persist a queued task in process memory and signal local waiters.

        Returns:
            The created or deduplicated queued task record.
        """
        async with self._lock:
            with self._heartbeat_thread_lock:
                if key is not None:
                    existing_id = self._keys.get(key)
                    if existing_id is not None:
                        existing = self._records.get(existing_id)
                        if existing is not None and not existing.is_terminal:
                            return existing

                record = build_new_record(
                    task_name,
                    args=args,
                    kwargs=kwargs,
                    queue=queue,
                    priority=priority,
                    max_retries=max_retries,
                    scheduled_at=scheduled_at,
                    expires_at=expires_at,
                    key=key,
                    execution_backend=execution_backend,
                    execution_profile=execution_profile,
                    metadata=metadata,
                    now=_utc_now(),
                    task_id=id,
                )
                self._records[record.id] = record
                if key is not None:
                    self._keys[key] = record.id
        await self.notify_new_task(record)
        return record

    async def enqueue_many(self, requests: "Sequence[TaskRequest]") -> "list[QueuedTaskRecord]":
        """Persist multiple in-memory tasks while signaling waiters once.

        Returns:
            Queue task records in the same order as ``requests``.
        """
        if not requests:
            return []

        records: "list[QueuedTaskRecord]" = []
        now = _utc_now()
        async with self._lock:
            with self._heartbeat_thread_lock:
                for request in requests:
                    if request.key is not None:
                        existing_id = self._keys.get(request.key)
                        if existing_id is not None:
                            existing = self._records.get(existing_id)
                            if existing is not None and not existing.is_terminal:
                                records.append(existing)
                                continue

                    record = build_record_from_request(request, now=_utc_now())
                    if request.scheduled_at is not None and request.scheduled_at > now:
                        record.status = "scheduled"
                    self._records[record.id] = record
                    if request.key is not None:
                        self._keys[request.key] = record.id
                    records.append(record)

        await self.notify_new_tasks(records)
        self._record_enqueue_batch(len(requests))
        return records

    async def get_task(self, task_id: "UUID") -> "QueuedTaskRecord | None":
        """Return a queued task record by ID."""
        with self._heartbeat_thread_lock:
            return self._records.get(task_id)

    async def get_task_by_key(self, key: "str") -> "QueuedTaskRecord | None":
        """Return a queued task record by deduplication key."""
        task_id = self._keys.get(key)
        if task_id is None:
            return None
        return self._records.get(task_id)

    async def get_tasks(self, task_ids: "Sequence[UUID]") -> "list[QueuedTaskRecord]":
        """Return existing queued task records matching ``task_ids``."""
        return [record for task_id in task_ids if (record := self._records.get(task_id)) is not None]

    async def list_tasks(
        self,
        *,
        status: "TaskStatus | Sequence[TaskStatus] | None" = None,
        queue: "str | None" = None,
        task_name: "str | None" = None,
        key: "str | None" = None,
        limit: "int" = 50,
        offset: "int" = 0,
    ) -> "TaskListPage":
        """Return a paginated slice of in-memory task records ordered newest first.

        Raises:
            QueueConfigurationError: If ``status``, ``limit``, or ``offset`` is invalid.
        """
        statuses, resolved_limit, resolved_offset = normalize_task_list_query(status=status, limit=limit, offset=offset)
        if statuses == ():
            return TaskListPage(items=[], limit=resolved_limit, offset=resolved_offset, total=0)
        status_set = set(statuses) if statuses is not None else None
        async with self._lock:
            with self._heartbeat_thread_lock:
                matched = [
                    record
                    for record in self._records.values()
                    if record_matches_filters(record, statuses=status_set, queue=queue, task_name=task_name, key=key)
                ]
        matched.sort(key=lambda record: (record.created_at, str(record.id)), reverse=True)
        page_items = matched[resolved_offset : resolved_offset + resolved_limit]
        return TaskListPage(items=page_items, limit=resolved_limit, offset=resolved_offset, total=len(matched))

    async def notify_worker_control(self, worker_id: "str | None") -> "None":
        """Signal in-process worker control waiters."""
        del worker_id
        self._control_event.set()

    async def assign_worker(
        self, task_id: "UUID", *, worker_id: "str", expected_retry_count: "int"
    ) -> "QueuedTaskRecord | None":
        """Record the active worker owner on a fenced running task attempt."""
        async with self._lock:
            with self._heartbeat_thread_lock:
                record = self._records.get(task_id)
                if record is None or not apply_assign_worker(
                    record, worker_id=worker_id, expected_retry_count=expected_retry_count
                ):
                    return None
                return record

    async def list_pending(
        self, *, limit: "int" = 1, queue: "str | None" = None, execution_backend: "str | None" = None
    ) -> "list[QueuedTaskRecord]":
        """Return due pending or scheduled tasks ordered for execution."""
        if limit <= 0:
            return []
        with self._heartbeat_thread_lock:
            due_records = [
                record
                for record in self._records.values()
                if record.status in {"pending", "scheduled"}
                and record.is_due
                and not record.is_expired
                and not is_external_dispatch_reservation(record.execution_ref)
                and (queue is None or record.queue == queue)
                and (execution_backend is None or record.execution_backend == execution_backend)
            ]
        due_records.sort(key=lambda record: (-record.priority, record.queued_at, record.created_at, record.id.int))
        return due_records[:limit]

    async def claim_task(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Claim a due pending or scheduled task for execution."""
        claimed, _ = await self.claim_task_with_expired(
            task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
        )
        return claimed

    async def claim_task_with_expired(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "tuple[QueuedTaskRecord | None, QueuedTaskRecord | None]":
        """Claim one task and return an expiry transitioned under the same lock."""
        async with self._lock:
            with self._heartbeat_thread_lock:
                record = self._records.get(task_id)
                if record is None:
                    return None, None
                claimed, expired = apply_claim_task(
                    record,
                    now=_utc_now(),
                    expected_retry_count=expected_retry_count,
                    expected_execution_ref=expected_execution_ref,
                )
                return (record, None) if claimed else ((None, record) if expired else (None, None))

    async def claim_many(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> "list[QueuedTaskRecord]":
        """Claim up to ``limit`` due tasks under a single lock acquisition.

        Selects eligible records with the same queue/execution/due filter and
        priority ordering as ``list_pending``, then transitions them to
        ``running`` inside one critical section using a single ``now`` snapshot.
        The returned records carry the same owner/start/heartbeat fields a
        sequential ``claim_next`` loop would produce.

        Returns:
            Claimed task records in claim order.
        """
        claimed, _ = await self.claim_many_with_expired(
            limit=limit, queues=queues, execution_backend=execution_backend, queue_limits=queue_limits
        )
        return claimed

    async def claim_many_with_expired(  # noqa: C901
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> "tuple[list[QueuedTaskRecord], list[QueuedTaskRecord]]":
        """Claim records and return overdue records expired under the same lock."""
        if limit <= 0:
            return [], []
        async with self._lock:
            with self._heartbeat_thread_lock:
                now = _utc_now()
                eligible: "list[QueuedTaskRecord]" = []
                expired: "list[QueuedTaskRecord]" = []
                for record in self._records.values():
                    if record.status not in {"pending", "scheduled"}:
                        continue
                    if queues and record.queue not in queues:
                        continue
                    if execution_backend is not None and record.execution_backend != execution_backend:
                        continue
                    if is_external_dispatch_reservation(record.execution_ref):
                        continue
                    if record.expires_at is not None and record.expires_at <= now:
                        if record.execution_ref is None:
                            expire_record(record, now)
                            expired.append(record)
                        continue
                    if record.scheduled_at is not None and record.scheduled_at > now:
                        continue
                    eligible.append(record)
                eligible.sort(key=lambda record: (-record.priority, record.queued_at, record.created_at, record.id.int))
                claimed: "list[QueuedTaskRecord]" = []
                remaining = dict(queue_limits or {})
                for record in eligible:
                    if len(claimed) >= limit:
                        break
                    if record.queue in remaining and remaining[record.queue] <= 0:
                        continue
                    record.status = "running"
                    record.started_at = now
                    record.heartbeat_at = now
                    claimed.append(record)
                    if record.queue in remaining:
                        remaining[record.queue] -= 1
                return claimed, expired

    async def complete_task(
        self,
        task_id: "UUID",
        *,
        result: "Any" = None,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Transition a running task attempt to ``completed``."""
        async with self._lock:
            with self._heartbeat_thread_lock:
                record = self._records.get(task_id)
                if record is None or not apply_complete_task(
                    record,
                    result=result,
                    now=_utc_now(),
                    expected_retry_count=expected_retry_count,
                    expected_execution_ref=expected_execution_ref,
                ):
                    return None
                return record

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
        """Record a task failure and either schedule a retry or mark it ``failed``."""
        async with self._lock:
            with self._heartbeat_thread_lock:
                record = self._records.get(task_id)
                if record is None or not apply_fail_task(
                    record,
                    error=error,
                    retry=retry,
                    now=_utc_now(),
                    retry_at=retry_at,
                    queued_at=queued_at,
                    expected_retry_count=expected_retry_count,
                    expected_execution_ref=expected_execution_ref,
                    expected_status=expected_status,
                    clear_execution_ref=clear_execution_ref,
                ):
                    return None
                return record

    async def cancel_task(
        self,
        task_id: "UUID",
        *,
        include_running: "bool" = False,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "bool":
        """Cancel a pending, scheduled, or optionally running task."""
        async with self._lock:
            with self._heartbeat_thread_lock:
                record = self._records.get(task_id)
                return record is not None and apply_cancel_task(
                    record,
                    now=_utc_now(),
                    include_running=include_running,
                    expected_retry_count=expected_retry_count,
                    expected_execution_ref=expected_execution_ref,
                )

    async def interrupt_task(
        self, task_id: "UUID", *, expected_retry_count: "int", worker_id: "str", queued_at: "datetime"
    ) -> "QueuedTaskRecord | None":
        """Return a running task interrupted during worker shutdown to ``pending``."""
        async with self._lock:
            with self._heartbeat_thread_lock:
                record = self._records.get(task_id)
                if record is None or not apply_interrupt_task(
                    record, expected_retry_count=expected_retry_count, worker_id=worker_id, queued_at=queued_at
                ):
                    return None
                return record

    async def cancel_tasks(
        self,
        *,
        task_name: "str | None" = None,
        queue: "str | None" = None,
        kwargs: "Mapping[str, Any] | None" = None,
        metadata: "Mapping[str, Any] | None" = None,
        include_running: "bool" = False,
    ) -> "int":
        """Cancel all tasks matching the provided filter predicates."""
        cancellable_statuses = {"pending", "scheduled", "running"} if include_running else {"pending", "scheduled"}
        cancelled = 0
        async with self._lock:
            with self._heartbeat_thread_lock:
                for record in self._records.values():
                    if record.status not in cancellable_statuses:
                        continue
                    if not record_matches_filters(
                        record, task_name=task_name, queue=queue, kwargs=kwargs, metadata=metadata
                    ):
                        continue
                    record.status = "cancelled"
                    record.completed_at = _utc_now()
                    record.heartbeat_at = None
                    cancelled += 1
        return cancelled

    def _touch_heartbeats_sync(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        result = HeartbeatTouchResult()
        if not touches:
            return result

        now = _utc_now()
        with self._heartbeat_thread_lock:
            for touch in touches:
                record = self._records.get(touch.task_id)
                if record is not None and apply_touch_heartbeat(record, touch, now=now):
                    result.touched_task_ids.add(touch.task_id)
                else:
                    result.missed_task_ids.add(touch.task_id)
        return result

    def open_threaded_heartbeater(self) -> "ThreadedHeartbeater":
        """Open a thread-safe synchronous heartbeater for dedicated-thread heartbeat loops.

        Returns:
            A heartbeater sharing the backend's thread lock for heartbeat writes.
        """
        return _InMemoryThreadedHeartbeater(self)

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        """Refresh ``heartbeat_at`` for active fenced running task attempts."""
        if not touches:
            return HeartbeatTouchResult()

        async with self._lock:
            return self._touch_heartbeats_sync(touches)

    async def null_heartbeats(self, task_ids: "list[UUID]", *, expected_retry_count: "int | None" = None) -> "None":
        """Clear ``heartbeat_at`` for the given task IDs."""
        async with self._lock:
            with self._heartbeat_thread_lock:
                for task_id in set(task_ids):
                    record = self._records.get(task_id)
                    if record is None:
                        continue
                    if expected_retry_count is not None and record.retry_count != expected_retry_count:
                        continue
                    record.heartbeat_at = None

    async def requeue_stale_running(
        self, *, stale_after: "timedelta", limit: "int | None" = None
    ) -> "StaleTaskRecoveryResult":
        """Recover running tasks whose heartbeats are older than ``stale_after``."""
        result = StaleTaskRecoveryResult()
        if limit is not None and limit <= 0:
            return result
        cutoff = _utc_now() - stale_after
        async with self._lock:
            with self._heartbeat_thread_lock:
                candidates = [
                    record
                    for record in self._records.values()
                    if record.status == "running" and (record.heartbeat_at is None or record.heartbeat_at < cutoff)
                ]
                candidates.sort(key=_stale_sort_key)
                if limit is not None:
                    candidates = candidates[:limit]
                policy = self._stale_requeue_priority_policy()
                for record in candidates:
                    apply_stale_recovery(record, now=_utc_now(), policy=policy, result=result)
        return result

    async def expire_overdue(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Transition overdue pending or scheduled records to ``expired``.

        Returns:
            Records transitioned during this call.
        """
        if limit is not None and limit <= 0:
            return []
        now = _utc_now()
        expired: "list[QueuedTaskRecord]" = []
        async with self._lock:
            with self._heartbeat_thread_lock:
                for record in self._records.values():
                    if limit is not None and len(expired) >= limit:
                        break
                    if record.status not in ACTIVE_STATUSES:
                        continue
                    if record.execution_ref is not None:
                        continue
                    if record.expires_at is None or record.expires_at > now:
                        continue
                    expire_record(record, now)
                    expired.append(record)
        return expired

    async def list_dispatch_repair_candidates(
        self, execution_backend: "str", *, limit: "int"
    ) -> "DispatchRepairCandidates":
        """Select and mark a bounded set of active deliveries for fair repair.

        Raises:
            QueueConfigurationError: If the limit is negative.
        """
        if limit < 0:
            message = "Dispatch repair limit must be non-negative."
            raise QueueConfigurationError(message)
        if limit == 0:
            return DispatchRepairCandidates()
        async with self._lock:
            now = _utc_now()
            records = sorted(
                (
                    record
                    for record in self._records.values()
                    if record.execution_backend == execution_backend
                    and record.status in {"pending", "scheduled"}
                    and (record.expires_at is None or record.expires_at > now)
                ),
                key=lambda record: (record.dispatch_checked_at or record.created_at, str(record.id)),
            )[:limit]
            for record in records:
                if record.dispatch_checked_at is None or record.dispatch_checked_at < now:
                    record.dispatch_checked_at = now
            return DispatchRepairCandidates(tuple(records), len(records), len(records) == limit)

    async def reserve_scheduled_execution_ref(
        self,
        task_id: "UUID",
        execution_backend: "str",
        execution_ref: "str",
        *,
        expected_retry_count: "int",
        expected_execution_ref: "str | None",
    ) -> "QueuedTaskRecord | None":
        """Atomically reserve the exact active attempt, including future tasks."""
        async with self._lock:
            record = self._records.get(task_id)
            now = _utc_now()
            if (
                record is None
                or record.execution_backend != execution_backend
                or record.retry_count != expected_retry_count
                or record.execution_ref != expected_execution_ref
                or record.status not in {"pending", "scheduled"}
                or (record.expires_at is not None and record.expires_at <= now)
            ):
                return None
            record.execution_ref = execution_ref
            return record

    async def reserve_external_dispatch(
        self,
        task_id: "UUID",
        execution_backend: "str",
        reservation_ref: "str",
        *,
        execution_profile: "str | None" = None,
        expected_retry_count: "int | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Reserve a due pending or scheduled task for external execution dispatch."""
        now = _utc_now()
        async with self._lock:
            record = self._records.get(task_id)
            if record is None:
                return None
            reserved, _ = apply_reserve_external_dispatch(
                record,
                now=now,
                execution_backend=execution_backend,
                reservation_ref=reservation_ref,
                execution_profile=execution_profile,
                expected_retry_count=expected_retry_count,
            )
            return record if reserved else None

    async def clear_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Clear a fenced ``execution_ref`` on a pending or scheduled task."""
        async with self._lock:
            record = self._records.get(task_id)
            if record is None or not apply_replace_execution_ref(
                record,
                expected_retry_count=expected_retry_count,
                expected_execution_ref=expected_execution_ref,
                execution_ref=None,
            ):
                return None
        await self.notify_new_task(record)
        return record

    async def replace_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str", execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Replace a fenced ``execution_ref`` on a pending or scheduled task."""
        async with self._lock:
            record = self._records.get(task_id)
            if record is None or not apply_replace_execution_ref(
                record,
                expected_retry_count=expected_retry_count,
                expected_execution_ref=expected_execution_ref,
                execution_ref=execution_ref,
            ):
                return None
            return record

    async def release_external_dispatch(
        self,
        task_id: "UUID",
        reservation_ref: "str",
        execution_backend: "str",
        *,
        execution_profile: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Release a provisional external-dispatch reservation back to the queue."""
        async with self._lock:
            record = self._records.get(task_id)
            if record is None or not apply_release_external_dispatch(
                record,
                reservation_ref=reservation_ref,
                execution_backend=execution_backend,
                execution_profile=execution_profile,
            ):
                return None
        await self.notify_new_task(record)
        return record

    async def finalize_external_dispatch(
        self,
        task_id: "UUID",
        reservation_ref: "str",
        execution_backend: "str",
        execution_ref: "str",
        *,
        execution_profile: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Commit the concrete provider ``execution_ref`` for a dispatch reservation."""
        async with self._lock:
            record = self._records.get(task_id)
            if record is None or not apply_finalize_external_dispatch(
                record,
                reservation_ref=reservation_ref,
                execution_backend=execution_backend,
                execution_ref=execution_ref,
                execution_profile=execution_profile,
            ):
                return None
            return record

    async def set_execution_ref(
        self, task_id: "UUID", execution_backend: "str", execution_ref: "str", *, execution_profile: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Record an external execution reference on a queued task."""
        async with self._lock:
            record = self._records.get(task_id)
            if record is None:
                return None
            apply_set_execution_ref(
                record,
                execution_backend=execution_backend,
                execution_ref=execution_ref,
                execution_profile=execution_profile,
            )
            return record

    async def set_execution_backend(
        self, task_id: "UUID", execution_backend: "str", *, execution_profile: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Update a task's execution backend and clear its ``execution_ref``."""
        async with self._lock:
            record = self._records.get(task_id)
            if record is None:
                return None
            apply_set_execution_ref(
                record, execution_backend=execution_backend, execution_ref=None, execution_profile=execution_profile
            )
        await self.notify_new_task(record)
        return record

    async def list_running_external(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Return non-terminal tasks carrying an external ``execution_ref``."""
        if limit is not None and limit <= 0:
            return []
        with self._heartbeat_thread_lock:
            records = [
                record
                for record in self._records.values()
                if not record.is_terminal and record.execution_ref is not None
            ]
        records.sort(key=lambda record: (record.started_at or record.created_at, str(record.id)))
        return records[:limit] if limit is not None else records

    async def get_statistics(self, *, queue: "str | None" = None) -> "QueueStatistics":
        """Return aggregate task counts grouped by status."""
        statistics = QueueStatistics()
        with self._heartbeat_thread_lock:
            records = list(self._records.values())
        for record in records:
            if queue is not None and record.queue != queue:
                continue
            setattr(statistics, record.status, getattr(statistics, record.status) + 1)
        return statistics

    async def list_completed_by_task(
        self, task_name: "str", *, since: "datetime | None" = None, limit: "int" = 10
    ) -> "list[QueuedTaskRecord]":
        """Return recent completed records for ``task_name`` ordered newest first."""
        if limit <= 0:
            return []
        since_utc = _ensure_utc_datetime(since) if since is not None else None
        with self._heartbeat_thread_lock:
            records = [
                record
                for record in self._records.values()
                if record.task_name == task_name
                and record.status == "completed"
                and record.completed_at is not None
                and (since_utc is None or record.completed_at >= since_utc)
            ]
        records.sort(key=lambda record: record.completed_at or record.created_at, reverse=True)
        return records[:limit]

    async def cleanup_terminal(self, before: "datetime", *, limit: "int | None" = None) -> "int":
        """Delete terminal task records completed before ``before``."""
        if limit is not None and limit <= 0:
            return 0
        before_utc = _ensure_utc_datetime(before)
        removed = 0
        async with self._lock:
            with self._heartbeat_thread_lock:
                candidates = [
                    record
                    for record in self._records.values()
                    if record.is_terminal and record.completed_at is not None and record.completed_at < before_utc
                ]
                candidates.sort(key=lambda record: (record.completed_at, str(record.id)))
                if limit is not None:
                    candidates = candidates[:limit]
                for record in candidates:
                    removed += 1
                    del self._records[record.id]
                    if record.key is not None and self._keys.get(record.key) == record.id:
                        del self._keys[record.key]
        return removed

    async def acquire_maintenance(self, name: "str", token: "str", *, ttl: "timedelta") -> "bool":
        """Acquire expiring, token-fenced maintenance ownership under the async lock.

        Returns:
            True when ownership was granted to ``token``.
        """
        async with self._lock:
            now = _utc_now()
            existing = self._maintenances.get(name)
            if existing is not None and existing[1] > now and existing[0] != token:
                return False
            self._maintenances[name] = (token, now + ttl)
            return True

    async def release_maintenance(self, name: "str", token: "str") -> "bool":
        """Release maintenance ownership only when ``token`` matches the holder.

        Returns:
            True when ownership held under ``token`` was released.
        """
        async with self._lock:
            existing = self._maintenances.get(name)
            if existing is None or existing[0] != token:
                return False
            del self._maintenances[name]
            return True

    async def reserve_identity(self, key: "str", *, task_id: "UUID", task_name: "str") -> "TaskReservation | None":
        """Reserve a forever identity under the shared lock beside key ownership.

        Returns:
            ``None`` when this caller won the reservation; otherwise the existing
            owner reservation.
        """
        async with self._lock:
            existing = self._reservations.get(key)
            if existing is not None:
                return existing
            reservation = TaskReservation(key=key, task_id=task_id, task_name=task_name, created_at=_utc_now())
            self._reservations[key] = reservation
            return None

    async def has_identity(self, key: "str") -> "TaskReservation | None":
        """Return the reservation owning a reserved forever identity, if any."""
        return self._reservations.get(key)

    async def reset_identity(self, key: "str", *, expected_task_id: "UUID | None" = None) -> "bool":
        """Delete a forever identity reservation under the shared lock.

        Args:
            key: The exact effective identity key.
            expected_task_id: Optional task owner required for deletion.

        Returns:
            ``True`` when a reservation was removed.
        """
        async with self._lock:
            owner = self._reservations.get(key)
            if owner is None or (expected_task_id is not None and owner.task_id != expected_task_id):
                return False
            del self._reservations[key]
            return True

    async def notify_new_task(self, record: "QueuedTaskRecord") -> "None":
        """Signal in-process worker waiters when ``record`` is due."""
        if record.status in {"pending", "scheduled"} and record.is_due:
            self._notification_event.set()
            self._record_wakeup_emitted()

    @staticmethod
    async def _wait_event(pending_read: "PendingNativeRead", event: "asyncio.Event", timeout: "float | None") -> "bool":
        if not pending_read.has_pending and event.is_set():
            event.clear()
            return True
        task = await pending_read.race(event.wait, timeout)
        if task is None or task.cancelled():
            return False
        task.result()
        event.clear()
        return True

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        """Wait for a task wakeup notification or until ``timeout`` elapses."""
        return await self._wait_event(self._pending_read, self._notification_event, timeout)

    async def wait_for_worker_control(self, *, worker_id: "str", timeout: "float | None" = None) -> "bool":
        """Wait for a worker-control notification or until ``timeout`` elapses."""
        del worker_id
        return await self._wait_event(self._control_pending_read, self._control_event, timeout)

    async def time_until_next_due(self, *, queues: "tuple[str, ...]" = ()) -> "float | None":
        """Return seconds until the earliest not-yet-due pending/scheduled record.

        Returns:
            Seconds until the next due record, or ``None`` when there is no
            upcoming scheduled work.
        """
        now = _utc_now()
        async with self._lock:
            upcoming = [
                record.scheduled_at
                for record in self._records.values()
                if record.status in {"pending", "scheduled"}
                and record.scheduled_at is not None
                and record.scheduled_at > now
                and (not queues or record.queue in queues)
            ]
        if not upcoming:
            return None
        return max((min(upcoming) - _utc_now()).total_seconds(), 0.0)

    async def close(self) -> "None":
        """Cancel any retained notification and worker-control waits."""
        await self._pending_read.aclose()
        await self._control_pending_read.aclose()

    async def clear(self) -> "None":
        """Clear all in-memory records."""
        async with self._lock:
            with self._heartbeat_thread_lock:
                self._records.clear()
                self._keys.clear()
                self._maintenances.clear()
                self._reservations.clear()
            self._notification_event.clear()
            self._control_event.clear()
        await self._pending_read.aclose()
        await self._control_pending_read.aclose()
        if self._event_log is not None:
            await self._event_log.clear()


def _stale_sort_key(record: "QueuedTaskRecord") -> "tuple[datetime, str]":
    """Order stale candidates oldest-heartbeat-first, then by record id.

    Records that never heartbeated sort first (most stale).

    Returns:
        A sort key of (effective heartbeat, record id).
    """
    return (record.heartbeat_at or _MIN_DATETIME, str(record.id))


def _utc_now() -> "datetime":
    return datetime.now(UTC)
