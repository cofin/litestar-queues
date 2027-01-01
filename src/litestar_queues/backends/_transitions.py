"""Shared in-memory record transition helpers for memory and ephemeral queue backends."""

from typing import TYPE_CHECKING, Any

from litestar_queues.backends.base import (
    STALE_HEARTBEAT_ERROR,
    attempts_consumed,
    interruption_count,
    is_external_dispatch_reservation,
    retry_schedule,
    stale_requeue_error,
    stale_requeue_priority,
)
from litestar_queues.models import QueuedTaskRecord, _ensure_utc_datetime

if TYPE_CHECKING:
    from datetime import datetime
    from typing import Literal
    from uuid import UUID

    from litestar_queues.config import StaleRequeuePriority
    from litestar_queues.models import HeartbeatTouch, StaleTaskRecoveryResult, TaskRequest

__all__ = (
    "ACTIVE_STATUSES",
    "apply_assign_worker",
    "apply_cancel_task",
    "apply_claim_task",
    "apply_complete_task",
    "apply_fail_task",
    "apply_finalize_external_dispatch",
    "apply_interrupt_task",
    "apply_release_external_dispatch",
    "apply_replace_execution_ref",
    "apply_reserve_external_dispatch",
    "apply_set_execution_ref",
    "apply_stale_recovery",
    "apply_touch_heartbeat",
    "build_new_record",
    "build_record_from_request",
    "expire_record",
)

ACTIVE_STATUSES: "tuple[str, ...]" = ("pending", "scheduled")


def build_new_record(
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
    now: "datetime",
    task_id: "UUID | None" = None,
) -> "QueuedTaskRecord":
    """Construct a newly enqueued ``QueuedTaskRecord`` with normalized initial status."""
    record = QueuedTaskRecord(
        task_name=task_name,
        args=args,
        kwargs=dict(kwargs or {}),
        queue=queue,
        execution_backend=execution_backend,
        execution_profile=execution_profile,
        status="scheduled" if scheduled_at is not None and scheduled_at > now else "pending",
        priority=priority,
        max_retries=max_retries,
        scheduled_at=scheduled_at,
        expires_at=expires_at,
        key=key,
        metadata=dict(metadata or {}),
        created_at=now,
        queued_at=now,
    )
    if task_id is not None:
        record.id = task_id
    return record


def build_record_from_request(request: "TaskRequest", *, now: "datetime") -> "QueuedTaskRecord":
    """Construct a newly enqueued ``QueuedTaskRecord`` from a ``TaskRequest``."""
    return build_new_record(
        request.task_name,
        args=request.args,
        kwargs=request.kwargs,
        queue=request.queue,
        priority=request.priority,
        max_retries=request.max_retries,
        scheduled_at=request.scheduled_at,
        expires_at=request.expires_at,
        key=request.key,
        execution_backend=request.execution_backend,
        execution_profile=request.execution_profile,
        metadata=request.metadata,
        now=now,
    )


def expire_record(record: "QueuedTaskRecord", completed_at: "datetime") -> "None":
    """Transition a record in place to ``expired``."""
    record.status = "expired"
    record.completed_at = completed_at
    record.heartbeat_at = None


def _check_fenced_record(
    record: "QueuedTaskRecord",
    *,
    expected_retry_count: "int | None",
    expected_execution_ref: "str | None" = None,
    expected_status: 'Literal["running", "unclaimed"]' = "running",
) -> "bool":
    """Return whether ``record`` satisfies status, retry-count, and execution-ref fences."""
    if expected_status == "unclaimed":
        if record.status not in ACTIVE_STATUSES:
            return False
    elif (expected_retry_count is not None or expected_execution_ref is not None) and record.status != "running":
        return False
    if expected_retry_count is not None and record.retry_count != expected_retry_count:
        return False
    return expected_execution_ref is None or record.execution_ref == expected_execution_ref


def apply_assign_worker(record: "QueuedTaskRecord", *, worker_id: "str", expected_retry_count: "int") -> "bool":
    """Assign ``worker_id`` to a running record when the retry fence matches."""
    if record.status != "running" or record.retry_count != expected_retry_count:
        return False
    record.worker_id = worker_id
    return True


def apply_claim_task(
    record: "QueuedTaskRecord",
    *,
    now: "datetime",
    expected_retry_count: "int | None" = None,
    expected_execution_ref: "str | None" = None,
) -> "tuple[bool, bool]":
    """Attempt to claim or expire one due task record.

    Returns:
        ``(claimed, expired)`` where at most one element is ``True``.
    """
    if (
        record.status not in ACTIVE_STATUSES
        or (record.scheduled_at is not None and _ensure_utc_datetime(record.scheduled_at) > now)
        or is_external_dispatch_reservation(record.execution_ref)
        or (expected_retry_count is not None and record.retry_count != expected_retry_count)
        or (expected_execution_ref is not None and record.execution_ref != expected_execution_ref)
    ):
        return False, False
    if record.execution_ref is None and record.expires_at is not None and record.expires_at <= now:
        expire_record(record, now)
        return False, True
    record.status = "running"
    record.started_at = now
    record.heartbeat_at = now
    return True, False


def apply_complete_task(
    record: "QueuedTaskRecord",
    *,
    result: "Any",
    now: "datetime",
    expected_retry_count: "int | None" = None,
    expected_execution_ref: "str | None" = None,
) -> "bool":
    """Transition ``record`` to ``completed`` when fences hold."""
    if record.is_terminal:
        return False
    if not _check_fenced_record(
        record, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
    ):
        return False
    record.status = "completed"
    record.completed_at = now
    record.heartbeat_at = None
    record.result = result
    record.error = None
    return True


def apply_fail_task(
    record: "QueuedTaskRecord",
    *,
    error: "str",
    retry: "bool",
    now: "datetime",
    retry_at: "datetime | None" = None,
    queued_at: "datetime | None" = None,
    expected_retry_count: "int | None" = None,
    expected_execution_ref: "str | None" = None,
    expected_status: 'Literal["running", "unclaimed"]' = "running",
    clear_execution_ref: "bool" = False,
) -> "bool":
    """Transition ``record`` to a retryable or terminal failure when fences hold."""
    if record.is_terminal:
        return False
    if expected_status == "running" and record.status != "running":
        return False
    if not _check_fenced_record(
        record,
        expected_retry_count=expected_retry_count,
        expected_execution_ref=expected_execution_ref,
        expected_status=expected_status,
    ):
        return False
    record.error = error
    if retry and attempts_consumed(record) < record.max_retries:
        effective_now = queued_at or now
        record.retry_count += 1
        record.queued_at = effective_now
        record.scheduled_at = retry_at
        record.status = "scheduled" if retry_at is not None and retry_at > effective_now else "pending"
        record.started_at = None
        record.heartbeat_at = None
        if clear_execution_ref:
            record.execution_ref = None
        return True
    record.status = "failed"
    record.completed_at = now
    record.heartbeat_at = None
    return True


def apply_cancel_task(
    record: "QueuedTaskRecord",
    *,
    now: "datetime",
    include_running: "bool" = False,
    expected_retry_count: "int | None" = None,
    expected_execution_ref: "str | None" = None,
) -> "bool":
    """Transition ``record`` to ``cancelled`` when status and fences permit."""
    statuses = (*ACTIVE_STATUSES, "running") if include_running else ACTIVE_STATUSES
    if (
        record.status not in statuses
        or (expected_retry_count is not None and record.retry_count != expected_retry_count)
        or (expected_execution_ref is not None and record.execution_ref != expected_execution_ref)
    ):
        return False
    record.status = "cancelled"
    record.completed_at = now
    record.heartbeat_at = None
    return True


def apply_interrupt_task(
    record: "QueuedTaskRecord", *, expected_retry_count: "int", worker_id: "str", queued_at: "datetime"
) -> "bool":
    """Requeue a shutdown-interrupted running task when worker and retry fences hold."""
    if record.status != "running" or record.retry_count != expected_retry_count or record.worker_id != worker_id:
        return False
    record.status = "pending"
    record.queued_at = queued_at
    record.scheduled_at = None
    record.started_at = None
    record.heartbeat_at = None
    record.completed_at = None
    record.execution_ref = None
    record.worker_id = None
    record.metadata["interruptions"] = interruption_count(record) + 1
    record.retry_count += 1
    return True


def apply_touch_heartbeat(record: "QueuedTaskRecord", touch: "HeartbeatTouch", *, now: "datetime") -> "bool":
    """Refresh ``heartbeat_at`` and merge optional ``metadata_patch`` on a running record."""
    if record.status != "running":
        return False
    if touch.expected_retry_count is not None and record.retry_count != touch.expected_retry_count:
        return False
    record.heartbeat_at = now
    if touch.metadata_patch:
        record.metadata.update(touch.metadata_patch)
    return True


def apply_stale_recovery(
    record: "QueuedTaskRecord", *, now: "datetime", policy: "StaleRequeuePriority", result: "StaleTaskRecoveryResult"
) -> "None":
    """Apply stale-heartbeat requeue or terminal failure to ``record`` and update ``result``."""
    requeue_on_stale = record.metadata.get("requeue_on_stale", True) is not False
    if requeue_on_stale and attempts_consumed(record) < record.max_retries:
        queued_at, retry_at = retry_schedule(record, now=now)
        record.status = "scheduled" if retry_at is not None else "pending"
        record.queued_at = queued_at
        record.scheduled_at = retry_at
        record.priority = stale_requeue_priority(record.priority, policy)
        record.started_at = None
        record.heartbeat_at = None
        record.execution_ref = None
        record.error = stale_requeue_error(record.error)
        record.retry_count += 1
        result.requeued += 1
        result.requeued_task_ids.append(record.id)
        return
    record.status = "failed"
    record.completed_at = now
    record.heartbeat_at = None
    record.error = STALE_HEARTBEAT_ERROR
    result.failed += 1
    result.failed_task_ids.append(record.id)
    if not requeue_on_stale:
        result.handler_needed += 1
        result.handler_needed_task_ids.append(record.id)


def apply_reserve_external_dispatch(
    record: "QueuedTaskRecord",
    *,
    now: "datetime",
    execution_backend: "str",
    reservation_ref: "str",
    execution_profile: "str | None" = None,
    expected_retry_count: "int | None" = None,
) -> "bool":
    """Reserve a due, unexpired task for external dispatch without expiring overdue rows.

    Returns:
        ``True`` when the record was reserved, ``False`` otherwise.
    """
    if (
        record.status not in ACTIVE_STATUSES
        or (record.scheduled_at is not None and _ensure_utc_datetime(record.scheduled_at) > now)
        or record.execution_ref is not None
        or (record.expires_at is not None and record.expires_at <= now)
        or (expected_retry_count is not None and record.retry_count != expected_retry_count)
    ):
        return False
    record.execution_backend = execution_backend
    record.execution_profile = execution_profile
    record.execution_ref = reservation_ref
    return True


def apply_replace_execution_ref(
    record: "QueuedTaskRecord",
    *,
    expected_retry_count: "int",
    expected_execution_ref: "str",
    execution_ref: "str | None",
) -> "bool":
    """Clear or rotate a fenced ``execution_ref`` on an unclaimed task."""
    if (
        record.status not in ACTIVE_STATUSES
        or record.retry_count != expected_retry_count
        or record.execution_ref != expected_execution_ref
    ):
        return False
    record.execution_ref = execution_ref
    return True


def apply_release_external_dispatch(
    record: "QueuedTaskRecord",
    *,
    reservation_ref: "str",
    execution_backend: "str",
    execution_profile: "str | None" = None,
) -> "bool":
    """Release an owned provisional dispatch reservation."""
    if record.execution_ref != reservation_ref:
        return False
    record.execution_backend = execution_backend
    record.execution_profile = execution_profile
    record.execution_ref = None
    return True


def apply_finalize_external_dispatch(
    record: "QueuedTaskRecord",
    *,
    reservation_ref: "str",
    execution_backend: "str",
    execution_ref: "str",
    execution_profile: "str | None" = None,
) -> "bool":
    """Commit the concrete provider ``execution_ref`` for an owned reservation."""
    if record.execution_ref != reservation_ref or record.status not in ACTIVE_STATUSES:
        return False
    record.execution_backend = execution_backend
    record.execution_profile = execution_profile
    record.execution_ref = execution_ref
    return True


def apply_set_execution_ref(
    record: "QueuedTaskRecord",
    *,
    execution_backend: "str",
    execution_ref: "str | None",
    execution_profile: "str | None" = None,
) -> "bool":
    """Unfenced update of ``execution_backend``, ``execution_profile``, and ``execution_ref``."""
    record.execution_backend = execution_backend
    record.execution_profile = execution_profile
    record.execution_ref = execution_ref
    return True
