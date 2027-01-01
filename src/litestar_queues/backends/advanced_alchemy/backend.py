"""Advanced Alchemy queue backend."""

import asyncio
from collections.abc import Mapping
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, TypeVar, cast
from uuid import UUID

from advanced_alchemy.exceptions import IntegrityError as AdvancedAlchemyIntegrityError
from sqlalchemy import delete, or_, text, update
from sqlalchemy import inspect as sqlalchemy_inspect
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError as SQLAlchemyIntegrityError

from litestar_queues.backends.advanced_alchemy._notifications import (
    SUPPORTED_NOTIFY_DRIVERS,
    create_notification_listener,
)
from litestar_queues.backends.advanced_alchemy.config import SQLAlchemyBackendConfig
from litestar_queues.backends.advanced_alchemy.event_log import AdvancedAlchemyQueueEventLog
from litestar_queues.backends.advanced_alchemy.mixins import (
    QueueEventHistoryModelMixin,
    QueueMaintenanceModelMixin,
    QueueTaskModelMixin,
    QueueTaskReservationModelMixin,
)
from litestar_queues.backends.advanced_alchemy.service import (
    QueueEventLogService,
    QueueTaskReservationService,
    QueueTaskService,
)
from litestar_queues.backends.base import BaseQueueBackend, DispatchRepairCandidates, normalize_task_list_query
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import HeartbeatTouchResult, QueueBackendCapabilities, TaskListPage, TaskReservation

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence
    from contextlib import AbstractAsyncContextManager
    from datetime import timedelta
    from typing import Literal

    from advanced_alchemy.config.asyncio import SQLAlchemyAsyncConfig
    from sqlalchemy.ext.asyncio import AsyncSession

    from litestar_queues.backends.advanced_alchemy._notifications import NotificationListener
    from litestar_queues.config import QueueConfig
    from litestar_queues.events import EventHistoryConfig
    from litestar_queues.models import (
        HeartbeatTouch,
        QueuedTaskRecord,
        QueueStatistics,
        StaleTaskRecoveryResult,
        TaskRequest,
        TaskStatus,
    )

__all__ = ("SQLAlchemyBackend",)

_POSTGRES_NOTIFY_BACKEND = "postgres-listen-notify"
_POSTGRES_NOTIFY_PAYLOAD = "tasks"
_ServiceT = TypeVar("_ServiceT")
_TASK_MODEL_COLUMNS = frozenset({
    "id",
    "created_at",
    "queued_at",
    "task_name",
    "args_json",
    "kwargs_json",
    "queue",
    "execution_backend",
    "execution_profile",
    "execution_ref",
    "worker_id",
    "status",
    "priority",
    "max_retries",
    "retry_count",
    "scheduled_at",
    "expires_at",
    "started_at",
    "completed_at",
    "heartbeat_at",
    "dispatch_checked_at",
    "result_json",
    "error",
    "task_key",
    "metadata_json",
})
_EVENT_HISTORY_MODEL_COLUMNS = frozenset({
    "created_at",
    "event_id",
    "event_type",
    "task_id",
    "task_name",
    "queue",
    "worker_id",
    "execution_backend",
    "execution_profile",
    "actor_type",
    "actor_id",
    "stage",
    "scope",
    "scope_key",
    "actor",
    "entity",
    "level",
    "message",
    "detail_json",
    "progress_current",
    "progress_total",
    "progress_percent",
    "duration_ms",
    "sequence",
    "occurred_at",
})
_MAINTENANCE_MODEL_COLUMNS = frozenset({"name", "token", "expires_at"})
_TASK_RESERVATION_MODEL_COLUMNS = frozenset({"id", "created_at", "identity_key", "task_id", "task_name"})


def _utc_now() -> "datetime":
    return datetime.now(UTC)


class SQLAlchemyBackend(BaseQueueBackend):
    """SQLAlchemy queue backend using Advanced Alchemy services."""

    _model_class: "type[QueueTaskModelMixin]"
    _service_class: 'type["QueueTaskService"]'
    _event_history_model_class: "type[QueueEventHistoryModelMixin]"
    _event_log_service_class: 'type["QueueEventLogService"]'
    _maintenance_model_class: "type[QueueMaintenanceModelMixin]"
    _task_reservation_model_class: "type[QueueTaskReservationModelMixin]"
    _task_reservation_service_class: 'type["QueueTaskReservationService"]'

    __slots__ = (
        "_cached_driver_name",
        "_driver_name_resolved",
        "_event_history_model_class",
        "_event_log",
        "_event_log_service_class",
        "_event_poll_interval",
        "_heartbeat_session_maker",
        "_maintenance_model_class",
        "_model_class",
        "_notification_listener",
        "_notifications",
        "_opened",
        "_service_class",
        "_sqlalchemy_config",
        "_task_reservation_model_class",
        "_task_reservation_service_class",
        "_wakeup_channel",
    )

    def __init__(
        self, config: "QueueConfig | None" = None, *, backend_config: "SQLAlchemyBackendConfig | None" = None
    ) -> "None":
        super().__init__(config=config)
        backend_config = backend_config or SQLAlchemyBackendConfig()
        self._sqlalchemy_config = backend_config.sqlalchemy_config
        self._heartbeat_session_maker = backend_config.heartbeat_session_maker
        self._model_class = self._validate_model_class(
            backend_config.model_class,
            config_attr="model_class",
            mixin=QueueTaskModelMixin,
            label="queue",
            required_columns=_TASK_MODEL_COLUMNS,
        )
        self._service_class = QueueTaskService.for_model(self._model_class)
        self._event_history_model_class = self._validate_model_class(
            backend_config.event_history_model_class,
            config_attr="event_history_model_class",
            mixin=QueueEventHistoryModelMixin,
            label="event-log",
            required_columns=_EVENT_HISTORY_MODEL_COLUMNS,
        )
        self._event_log_service_class = QueueEventLogService.for_model(self._event_history_model_class)
        self._maintenance_model_class = self._validate_model_class(
            backend_config.maintenance_model_class,
            config_attr="maintenance_model_class",
            mixin=QueueMaintenanceModelMixin,
            label="coordination",
            required_columns=_MAINTENANCE_MODEL_COLUMNS,
        )
        self._task_reservation_model_class = self._validate_model_class(
            backend_config.task_reservation_model_class,
            config_attr="task_reservation_model_class",
            mixin=QueueTaskReservationModelMixin,
            label="reservation",
            required_columns=_TASK_RESERVATION_MODEL_COLUMNS,
        )
        self._task_reservation_service_class = QueueTaskReservationService.for_model(self._task_reservation_model_class)
        self._notifications = backend_config.worker_wakeups
        self._wakeup_channel = (
            backend_config.wakeup_channel
            if backend_config.wakeup_channel is not None
            else config.names.database_channel("tasks")
            if config is not None
            else "litestar_queues_tasks"
        )
        self._event_poll_interval = backend_config.wakeup_poll_interval
        self._notification_listener: "NotificationListener | None" = None
        self._event_log: "AdvancedAlchemyQueueEventLog | None" = None
        self._cached_driver_name: "str | None" = None
        self._driver_name_resolved = False
        self._opened = False

    @property
    def capabilities(self) -> "QueueBackendCapabilities":
        """Backend behavior capabilities."""
        notifications_enabled = self._notifications_supported()
        return QueueBackendCapabilities(
            supports_worker_wakeups=notifications_enabled,
            wakeup_backend=_POSTGRES_NOTIFY_BACKEND if notifications_enabled else None,
            wakeups_durable=False,
            supports_maintenance=True,
        )

    async def open(self) -> "bool":
        """Open Advanced Alchemy resources.

        Returns:
            True when resources are ready.
        """
        if self._opened:
            return True
        self._ensure_configured()
        self._opened = True
        return True

    async def close(self) -> "None":
        """Close backend-owned resources."""
        event_log, self._event_log = self._event_log, None
        listener, self._notification_listener = self._notification_listener, None
        primary: BaseException | None = None
        try:
            if event_log is not None:
                try:
                    await event_log.aclose()
                except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 - finish listener cleanup first.
                    primary = error
            if listener is not None:
                try:
                    await listener.close()
                except (Exception, asyncio.CancelledError) as error:
                    if primary is None:
                        primary = error
                    elif isinstance(error, asyncio.CancelledError) and not isinstance(primary, asyncio.CancelledError):
                        with suppress(Exception):
                            self._logger.warning(
                                "Advanced Alchemy event-log cleanup failed before cancellation",
                                exc_info=(type(primary), primary, primary.__traceback__),
                            )
                        primary = error
                    else:
                        with suppress(Exception):
                            self._logger.warning("Advanced Alchemy notification cleanup also failed", exc_info=True)
        finally:
            self._opened = False
        if primary is not None:
            raise primary

    def get_event_log(self, config: "EventHistoryConfig") -> "AdvancedAlchemyQueueEventLog":
        """Return Advanced Alchemy-managed queue event history."""
        if self._event_log is None:
            self._event_log = AdvancedAlchemyQueueEventLog(
                config=config,
                service_factory=self._event_log_service,
                transaction_factory=self._event_log_operation,
                runtime_logger=self._logger,
            )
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
        """Persist a queued task via the Advanced Alchemy task service.

        Returns:
            The created or deduplicated queued task record.
        """
        created = False
        try:
            async with self._operation() as service:
                record, created = await service.enqueue_with_created(
                    task_name,
                    args=args,
                    kwargs=dict(kwargs or {}),
                    queue=queue,
                    priority=priority,
                    max_retries=max_retries,
                    scheduled_at=scheduled_at,
                    expires_at=expires_at,
                    key=key,
                    execution_backend=execution_backend,
                    execution_profile=execution_profile,
                    metadata=dict(metadata or {}),
                    id=id,
                )
        except (AdvancedAlchemyIntegrityError, SQLAlchemyIntegrityError):
            if key is None:
                raise
            async with self._service() as service:
                existing = await service.get_task_by_key(key)
            if existing is None or existing.is_terminal:
                raise
            record = existing
        if created:
            self._increment_queue_metric("enqueue")
            await self.notify_new_task(record)
        return record

    async def enqueue_many(self, requests: "Sequence[TaskRequest]") -> "list[QueuedTaskRecord]":
        """Persist multiple queued tasks in one Advanced Alchemy operation.

        Returns:
            Queue task records in input order.
        """
        if not requests:
            return []
        async with self._operation() as service:
            records, created_records = await service.enqueue_many_with_created(requests)
        if created_records:
            self._increment_queue_metric("enqueue", float(len(created_records)))
            await self.notify_new_tasks(created_records)
        self._record_enqueue_batch(len(requests))
        return records

    async def get_task(self, task_id: "UUID") -> "QueuedTaskRecord | None":
        """Return a queued task record by ID."""
        async with self._service() as service:
            return await service.get_task(task_id)

    async def get_task_by_key(self, key: "str") -> "QueuedTaskRecord | None":
        """Return a queued task record by deduplication key."""
        async with self._service() as service:
            return await service.get_task_by_key(key)

    async def get_tasks(self, task_ids: "Sequence[UUID]") -> "list[QueuedTaskRecord]":
        """Return existing queued task records matching ``task_ids``."""
        if not task_ids:
            return []
        async with self._service() as service:
            return await service.get_tasks(task_ids)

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
        """Return a paginated slice of queued tasks ordered newest first.

        Raises:
            QueueConfigurationError: If ``status``, ``limit``, or ``offset`` is invalid.

        Returns:
            A ``TaskListPage`` slice and total match count.
        """
        statuses, resolved_limit, resolved_offset = normalize_task_list_query(status=status, limit=limit, offset=offset)
        if statuses == ():
            return TaskListPage(items=[], limit=resolved_limit, offset=resolved_offset, total=0)
        async with self._service() as service:
            return await service.list_tasks(
                status=statuses, queue=queue, task_name=task_name, key=key, limit=resolved_limit, offset=resolved_offset
            )

    async def list_pending(
        self, *, limit: "int" = 1, queue: "str | None" = None, execution_backend: "str | None" = None
    ) -> "list[QueuedTaskRecord]":
        """Return due pending or scheduled tasks ordered for execution."""
        async with self._service() as service:
            return await service.list_pending(limit=limit, queue=queue, execution_backend=execution_backend)

    async def time_until_next_due(self, *, queues: "tuple[str, ...]" = ()) -> "float | None":
        """Return seconds until the earliest not-yet-due pending/scheduled record.

        Returns:
            Seconds until the next due record, or ``None`` when there is no
            upcoming scheduled work.
        """
        async with self._service() as service:
            next_at = await service.next_scheduled_at(queues=queues)
        if next_at is None:
            return None
        return max((next_at - _utc_now()).total_seconds(), 0.0)

    async def claim_task(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Claim a due pending or scheduled task for execution."""
        async with self._operation() as service:
            return await service.claim_task(
                task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
            )

    async def claim_task_with_expired(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "tuple[QueuedTaskRecord | None, QueuedTaskRecord | None]":
        """Claim one task and return any claim-time expiry owned by this call."""
        async with self._operation() as service:
            return await service.claim_task_with_expired(
                task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
            )

    async def claim_next(
        self, *, queues: "tuple[str, ...]" = (), execution_backend: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Claim the next due pending or scheduled task across ``queues``."""
        async with self._operation() as service:
            for queue in queues or (None,):
                claimed = await service.claim_next(queue=queue, execution_backend=execution_backend)
                if claimed is not None:
                    return claimed
        return None

    async def claim_many(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> "list[QueuedTaskRecord]":
        """Claim up to ``limit`` due tasks across the requested queues.

        Returns:
            Claimed task records.
        """
        if queue_limits is not None:
            return await super().claim_many(
                limit=limit, queues=queues, execution_backend=execution_backend, queue_limits=queue_limits
            )
        if limit <= 0:
            return []
        records: "list[QueuedTaskRecord]" = []
        async with self._operation() as service:
            for queue in queues or (None,):
                if len(records) >= limit:
                    break
                remaining = limit - len(records)
                claimed_records = await service.claim_many(
                    limit=remaining, queue=queue, execution_backend=execution_backend
                )
                records.extend(claimed_records)
        self._increment_queue_metric("claim", float(len(records)))
        return records

    async def claim_many_with_expired(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> "tuple[list[QueuedTaskRecord], list[QueuedTaskRecord]]":
        """Claim records and report expiry transitions from the same transactions."""
        if queue_limits is not None:
            return await super().claim_many_with_expired(
                limit=limit, queues=queues, execution_backend=execution_backend, queue_limits=queue_limits
            )
        if limit <= 0:
            return [], []
        records: "list[QueuedTaskRecord]" = []
        expired: "list[QueuedTaskRecord]" = []
        async with self._operation() as service:
            for queue in queues or (None,):
                if len(records) >= limit:
                    break
                claimed_records, expired_records = await service.claim_many_with_expired(
                    limit=limit - len(records), queue=queue, execution_backend=execution_backend
                )
                records.extend(claimed_records)
                expired.extend(expired_records)
        self._increment_queue_metric("claim", float(len(records)))
        unique_expired = {record.id: record for record in expired}
        return records, list(unique_expired.values())

    async def complete_task(
        self,
        task_id: "UUID",
        *,
        result: "Any" = None,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Transition a running task attempt to ``completed``."""
        async with self._operation() as service:
            return await service.complete_task(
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
        """Record a task failure and either schedule a retry or mark it ``failed``."""
        async with self._operation() as service:
            record = await service.fail_task(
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
        if record is not None and record.status in {"pending", "scheduled"}:
            await self.notify_new_task(record)
        return record

    async def assign_worker(
        self, task_id: "UUID", *, worker_id: "str", expected_retry_count: "int"
    ) -> "QueuedTaskRecord | None":
        """Record the active worker owner on a fenced running task attempt."""
        async with self._operation() as service:
            return await service.assign_worker(task_id, worker_id=worker_id, expected_retry_count=expected_retry_count)

    async def interrupt_task(
        self, task_id: "UUID", *, expected_retry_count: "int", worker_id: "str", queued_at: "datetime"
    ) -> "QueuedTaskRecord | None":
        """Return a running task interrupted during worker shutdown to ``pending``."""
        async with self._operation() as service:
            record = await service.interrupt_task(
                task_id, expected_retry_count=expected_retry_count, worker_id=worker_id, queued_at=queued_at
            )
        if record is not None:
            await self.notify_new_task(record)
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
        async with self._operation() as service:
            return await service.cancel_task(
                task_id,
                include_running=include_running,
                expected_retry_count=expected_retry_count,
                expected_execution_ref=expected_execution_ref,
            )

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
        async with self._operation() as service:
            return await service.cancel_tasks(
                task_name=task_name, queue=queue, kwargs=kwargs, metadata=metadata, include_running=include_running
            )

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        """Refresh ``heartbeat_at`` for active fenced running task attempts."""
        if not touches:
            return HeartbeatTouchResult()
        async with self._heartbeat_operation() as service:
            return await service.touch_heartbeats(touches)

    async def null_heartbeats(self, task_ids: "list[UUID]", *, expected_retry_count: "int | None" = None) -> "None":
        """Clear ``heartbeat_at`` for the given task IDs."""
        if not task_ids:
            return
        async with self._heartbeat_operation() as service:
            await service.null_heartbeats(task_ids, expected_retry_count=expected_retry_count)

    async def requeue_stale_running(
        self, *, stale_after: "timedelta", limit: "int | None" = None
    ) -> "StaleTaskRecoveryResult":
        """Recover running tasks whose heartbeats are older than ``stale_after``."""
        async with self._operation() as service:
            return await service.requeue_stale_running(
                stale_after=stale_after, limit=limit, priority_policy=self._stale_requeue_priority_policy()
            )

    async def set_execution_ref(
        self, task_id: "UUID", execution_backend: "str", execution_ref: "str", *, execution_profile: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Record an external execution reference on a queued task."""
        async with self._operation() as service:
            return await service.set_execution_ref(
                task_id, execution_backend, execution_ref, execution_profile=execution_profile
            )

    async def list_dispatch_repair_candidates(
        self, execution_backend: "str", *, limit: "int"
    ) -> "DispatchRepairCandidates":
        """Commit examination marks before exposing bounded repair candidates.

        Raises:
            QueueConfigurationError: If the limit is negative.
        """
        if limit < 0:
            message = "Dispatch repair limit must be non-negative."
            raise QueueConfigurationError(message)
        if limit == 0:
            return DispatchRepairCandidates()
        async with self._operation() as service:
            return await service.list_dispatch_repair_candidates(execution_backend, limit=limit)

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
        async with self._operation() as service:
            return await service.reserve_scheduled_execution_ref(
                task_id,
                execution_backend,
                execution_ref,
                expected_retry_count=expected_retry_count,
                expected_execution_ref=expected_execution_ref,
            )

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
        async with self._operation() as service:
            return await service.reserve_external_dispatch(
                task_id,
                execution_backend,
                reservation_ref,
                execution_profile=execution_profile,
                expected_retry_count=expected_retry_count,
            )

    async def clear_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Clear a fenced ``execution_ref`` on a pending or scheduled task."""
        async with self._operation() as service:
            record = await service.clear_execution_ref(task_id, expected_retry_count, expected_execution_ref)
        if record is not None:
            await self.notify_new_task(record)
        return record

    async def replace_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str", execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Replace a fenced ``execution_ref`` on a pending or scheduled task."""
        async with self._operation() as service:
            return await service.replace_execution_ref(
                task_id, expected_retry_count, expected_execution_ref, execution_ref
            )

    async def release_external_dispatch(
        self,
        task_id: "UUID",
        reservation_ref: "str",
        execution_backend: "str",
        *,
        execution_profile: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Release a provisional external-dispatch reservation back to the queue."""
        async with self._operation() as service:
            record = await service.release_external_dispatch(
                task_id, reservation_ref, execution_backend, execution_profile=execution_profile
            )
        if record is not None:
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
        async with self._operation() as service:
            return await service.finalize_external_dispatch(
                task_id, reservation_ref, execution_backend, execution_ref, execution_profile=execution_profile
            )

    async def set_execution_backend(
        self, task_id: "UUID", execution_backend: "str", *, execution_profile: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Update a task's execution backend and clear its ``execution_ref``."""
        async with self._operation() as service:
            record = await service.set_execution_backend(
                task_id, execution_backend, execution_profile=execution_profile
            )
        if record is not None:
            await self.notify_new_task(record)
        return record

    async def notify_new_task(self, record: "QueuedTaskRecord") -> "None":
        """Publish a PostgreSQL worker wakeup marker when enabled."""
        if not self._notifications_supported() or record.status not in {"pending", "scheduled"} or not record.is_due:
            return
        await self._send_notification_marker()
        self._increment_queue_metric("notify")
        self._record_wakeup_emitted()

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        """Wait for a PostgreSQL worker wakeup marker when configured.

        Due rows are checked only when the listener opens or reconnects. Rows
        committed without sending a wakeup are picked up by the worker's next
        claim pass.

        Returns:
            True when a wakeup marker or due-row check on connect is observed.
        """
        if not self._notifications_supported():
            return await super().wait_for_wakeups(timeout=timeout)
        if self._notification_listener is None:
            self._notification_listener = self._create_notification_listener()
        listener = self._notification_listener
        reconnected = await listener.start()
        if reconnected and await self._has_due_tasks():
            self._increment_queue_metric("poll_fallback")
            return True
        if self._event_poll_interval is None:
            wait_timeout = timeout
        elif timeout is None:
            wait_timeout = self._event_poll_interval
        else:
            wait_timeout = min(self._event_poll_interval, timeout)
        notified = await listener.wait(wait_timeout)
        if notified:
            self._increment_queue_metric("listener_wakeup")
        return bool(notified)

    async def list_running_external(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Return non-terminal tasks carrying an external ``execution_ref``."""
        async with self._service() as service:
            return await service.list_running_external(limit=limit)

    async def get_statistics(self, *, queue: "str | None" = None) -> "QueueStatistics":
        """Return aggregate task counts grouped by status."""
        async with self._service() as service:
            return await service.get_statistics(queue=queue)

    async def expire_overdue(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Transition overdue pending or scheduled records to ``expired``."""
        async with self._operation() as service:
            return await service.expire_overdue(limit=limit)

    async def list_completed_by_task(
        self, task_name: "str", *, since: "datetime | None" = None, limit: "int" = 10
    ) -> "list[QueuedTaskRecord]":
        """Return recent completed records for ``task_name`` ordered newest first."""
        async with self._service() as service:
            return await service.list_completed_by_task(task_name, since=since, limit=limit)

    async def cleanup_terminal(self, before: "datetime", *, limit: "int | None" = None) -> "int":
        """Delete terminal task records completed before ``before``."""
        async with self._operation() as service:
            return await service.cleanup_terminal(before, limit=limit)

    async def acquire_maintenance(self, name: "str", token: "str", *, ttl: "timedelta") -> "bool":
        """Acquire maintenance ownership via a portable compare-and-set.

        Updates an existing expired row or a row already owned by ``token`` in
        one transaction. If no row matched, attempts a fresh insert in a
        separate transaction so a uniqueness race (live ownership held
        elsewhere) is treated as a denied acquisition.

        Returns:
            True when maintenance ownership is held under ``token``.
        """
        self._ensure_opened()
        model = cast("Any", self._maintenance_model_class)
        now = _utc_now()
        new_expiry = now + ttl
        async with self._session() as session, session.begin():
            result = cast(
                "Any",
                await session.execute(
                    update(model)
                    .where(model.name == name, or_(model.expires_at <= now, model.token == token))
                    .values(token=token, expires_at=new_expiry)
                    .execution_options(synchronize_session=False)
                ),
            )
            if result.rowcount == 1:
                return True

        try:
            async with self._session() as session, session.begin():
                session.add(model(name=name, token=token, expires_at=new_expiry))
                await session.flush()
        except (AdvancedAlchemyIntegrityError, SQLAlchemyIntegrityError):
            return False
        return True

    async def release_maintenance(self, name: "str", token: "str") -> "bool":
        """Release maintenance ownership only when ``token`` matches the holder.

        Returns:
            True when ownership held under ``token`` was deleted.
        """
        self._ensure_opened()
        model = cast("Any", self._maintenance_model_class)
        async with self._session() as session, session.begin():
            result = cast(
                "Any",
                await session.execute(
                    delete(model)
                    .where(model.name == name, model.token == token)
                    .execution_options(synchronize_session=False)
                ),
            )
            return bool(result.rowcount == 1)

    def _ensure_configured(self) -> "SQLAlchemyAsyncConfig":
        sqlalchemy_config = self._sqlalchemy_config
        if sqlalchemy_config is None:
            msg = "SQLAlchemyBackend requires sqlalchemy_config."
            raise QueueConfigurationError(msg)
        return sqlalchemy_config

    def _ensure_opened(self) -> "None":
        if not self._opened:
            msg = "SQLAlchemyBackend.open() must be called before using the backend."
            raise RuntimeError(msg)

    def _driver_name(self) -> "str | None":
        if self._driver_name_resolved:
            return self._cached_driver_name
        sqlalchemy_config = self._sqlalchemy_config
        if sqlalchemy_config is None:
            return None
        if sqlalchemy_config.connection_string is not None:
            driver_name = make_url(sqlalchemy_config.connection_string).drivername
        elif sqlalchemy_config.engine_instance is not None:
            driver_name = sqlalchemy_config.engine_instance.url.drivername
        else:
            return None
        self._cached_driver_name = driver_name
        self._driver_name_resolved = True
        return driver_name

    def _notifications_supported(self) -> "bool":
        return self._notifications and self._driver_name() in SUPPORTED_NOTIFY_DRIVERS

    def _create_notification_listener(self) -> "NotificationListener":
        sqlalchemy_config = self._sqlalchemy_config
        if sqlalchemy_config is None:
            msg = "SQLAlchemyBackend requires sqlalchemy_config for PostgreSQL notifications."
            raise QueueConfigurationError(msg)
        connection_string = sqlalchemy_config.connection_string
        if connection_string is None and sqlalchemy_config.engine_instance is not None:
            connection_string = sqlalchemy_config.engine_instance.url.render_as_string(hide_password=False)
        if connection_string is None:
            msg = "SQLAlchemyBackend requires sqlalchemy_config for PostgreSQL notifications."
            raise QueueConfigurationError(msg)
        raw_connect_args = sqlalchemy_config.engine_config_dict.get("connect_args")
        connect_args = raw_connect_args if isinstance(raw_connect_args, Mapping) and raw_connect_args else None
        return create_notification_listener(
            connection_string=connection_string, channel=self._wakeup_channel, connect_args=connect_args
        )

    async def _send_notification_marker(self) -> "None":
        sqlalchemy_config = self._sqlalchemy_config
        if sqlalchemy_config is None:
            msg = "SQLAlchemyBackend requires sqlalchemy_config for PostgreSQL notifications."
            raise QueueConfigurationError(msg)
        engine = sqlalchemy_config.get_engine()
        async with engine.begin() as connection:
            await connection.execute(
                text("SELECT pg_notify(:channel, :payload)"),
                {"channel": self._wakeup_channel, "payload": _POSTGRES_NOTIFY_PAYLOAD},
            )

    async def _has_due_tasks(self) -> "bool":
        async with self._service() as service:
            return bool(await service.list_pending(limit=1, queue=None, execution_backend=None))

    def _increment_queue_metric(self, name: "str", amount: "float" = 1.0) -> "None":
        runtime = self._transport_observability_runtime
        if amount == 0 or self.config is None or runtime is None:
            return
        runtime.record_counter(
            f"litestar_queues.queue.{name}",
            int(amount),
            attributes={"messaging.system": self.config.names.root, "backend": "advanced-alchemy"},
        )

    @staticmethod
    def _validate_model_class(
        model_class: "type[object] | None",
        *,
        config_attr: "str",
        mixin: "type[Any]",
        label: "str",
        required_columns: "frozenset[str]",
    ) -> "type[Any]":
        if model_class is None:
            msg = f"SQLAlchemyBackendConfig.{config_attr} must inherit {mixin.__name__}."
            raise QueueConfigurationError(msg)
        try:
            valid_model = issubclass(model_class, mixin)
        except TypeError:
            valid_model = False
        if not valid_model:
            msg = f"SQLAlchemyBackendConfig.{config_attr} must inherit {mixin.__name__}."
            raise QueueConfigurationError(msg)
        if "__tablename__" not in model_class.__dict__:
            msg = f"SQLAlchemyBackendConfig.{config_attr} must declare __tablename__."
            raise QueueConfigurationError(msg)
        mapper = cast("Any", sqlalchemy_inspect(model_class))
        missing_columns = required_columns - {property_.key for property_ in mapper.column_attrs}
        if missing_columns:
            columns = ", ".join(sorted(missing_columns))
            msg = f"SQLAlchemyBackendConfig.{config_attr} is missing {label} columns: {columns}."
            raise QueueConfigurationError(msg)
        return model_class

    async def reserve_identity(self, key: "str", *, task_id: "UUID", task_name: "str") -> "TaskReservation | None":
        """Reserve a forever identity via select-then-insert with an integrity fallback.

        The reservation table's unique ``identity_key`` column is the atomicity
        arbiter: a losing concurrent insert surfaces an integrity error and the
        loser re-reads the winning owner. The reservation table is separate from
        the task table and terminal cleanup never touches it.

        Returns:
            ``None`` when this caller won the reservation; otherwise the existing
            owner reservation.
        """
        try:
            async with self._task_reservation_operation() as service:
                existing = await service.reserve(key, task_id=task_id, task_name=task_name)
                if existing is not None:
                    return self._reservation_from_model(existing)
        except (AdvancedAlchemyIntegrityError, SQLAlchemyIntegrityError):
            owner = await self.has_identity(key)
            if owner is not None:
                return owner
            raise
        else:
            return None

    async def has_identity(self, key: "str") -> "TaskReservation | None":
        """Return the reservation owning a reserved forever identity, if any."""
        async with self._service_context(self._task_reservation_service_class, transactional=False) as service:
            model = await service.get_owner(key)
            return self._reservation_from_model(model) if model is not None else None

    async def reset_identity(self, key: "str", *, expected_task_id: "UUID | None" = None) -> "bool":
        """Delete a forever identity reservation via atomic compare-and-delete.

        Args:
            key: The exact effective identity key.
            expected_task_id: Optional task owner required for deletion.

        Returns:
            ``True`` when a reservation was removed.
        """
        async with self._task_reservation_operation() as service:
            return await service.delete_by_key(key, expected_task_id=expected_task_id)

    def _reservation_from_model(self, model: "Any") -> "TaskReservation":
        created_at = model.created_at
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=UTC)
        return TaskReservation(
            key=str(model.identity_key),
            task_id=UUID(str(model.task_id)),
            task_name=str(model.task_name),
            created_at=created_at.astimezone(UTC),
        )

    @asynccontextmanager
    async def _session(self) -> "AsyncIterator[AsyncSession]":
        sqlalchemy_config = self._ensure_configured()
        session_maker = sqlalchemy_config.create_session_maker()
        async with session_maker() as session:
            yield session

    @asynccontextmanager
    async def _service_context(
        self, service_class: "type[_ServiceT]", *, transactional: "bool"
    ) -> "AsyncIterator[_ServiceT]":
        self._ensure_opened()
        if transactional:
            async with self._session() as session, session.begin():
                yield cast("Any", service_class)(session=session)
        else:
            async with self._session() as session:
                yield cast("Any", service_class)(session=session)

    def _service(self) -> 'AbstractAsyncContextManager["QueueTaskService"]':
        return self._service_context(self._service_class, transactional=False)

    def _operation(self) -> 'AbstractAsyncContextManager["QueueTaskService"]':
        return self._service_context(self._service_class, transactional=True)

    def _event_log_service(self) -> 'AbstractAsyncContextManager["QueueEventLogService"]':
        return self._service_context(self._event_log_service_class, transactional=False)

    def _event_log_operation(self) -> 'AbstractAsyncContextManager["QueueEventLogService"]':
        return self._service_context(self._event_log_service_class, transactional=True)

    def _task_reservation_operation(self) -> 'AbstractAsyncContextManager["QueueTaskReservationService"]':
        return self._service_context(self._task_reservation_service_class, transactional=True)

    @asynccontextmanager
    async def _heartbeat_operation(self) -> 'AsyncIterator["QueueTaskService"]':
        """Yield a ``QueueTaskService`` bound to the dedicated heartbeat session maker.

        Falls back to ``_operation`` when ``heartbeat_session_maker`` is not
        configured. The dedicated engine is supplied and owned by the adopter;
        ``close`` does not dispose it.

        Yields:
            Queue task service bound to the heartbeat or default operation.
        """
        self._ensure_opened()
        if self._heartbeat_session_maker is None:
            async with self._operation() as service:
                yield service
        else:
            async with self._heartbeat_session_maker() as session, session.begin():
                yield self._service_class(session=session)
