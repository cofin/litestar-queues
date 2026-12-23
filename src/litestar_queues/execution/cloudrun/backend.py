"""Google Cloud Run Jobs execution backend implementation."""

import asyncio
import math
import time
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import import_module
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

from litestar_queues._environment import TASK_ID_ENV
from litestar_queues.backends.base import (
    EXTERNAL_DISPATCH_RESERVATION_PREFIX,
    is_dispatch_reservation_stale,
    is_external_dispatch_reservation,
)
from litestar_queues.events import QueueEvent
from litestar_queues.events.sinks import _select_lifecycle_error
from litestar_queues.exceptions import MissingDependencyError, QueueConfigurationError
from litestar_queues.execution.base import (
    BaseExecutionBackend,
    DispatchRepairResult,
    ExecutionCancelResult,
    _close_owned_client,
    _queue_metric_attributes,
    _queue_observability_attributes,
)
from litestar_queues.execution.cloudrun.config import CloudRunExecutionConfig, _execution_config_from_queue_config
from litestar_queues.execution.cloudtasks.config import (
    CLOUD_TASKS_MAX_SCHEDULE_HORIZON,
    _is_cloudtasks_wakeup_ref,
    _normalize_utc,
)

if TYPE_CHECKING:
    from typing import Literal

    from litestar_queues.config import QueueConfig
    from litestar_queues.execution.cloudrun._typing import (
        CloudRunExecutionLike,
        CloudRunExecutionsClient,
        CloudRunJobsClient,
    )
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.service import QueueService

__all__ = ("CloudRunExecutionBackend", "CloudRunExecutionStatus")

_GOOGLE_CLOUD_RUN_PACKAGE = "google-cloud-run"
_CLOUDRUN_EXTRA = "cloudrun"
_DISPATCH_RESERVATION_LEASE_SECONDS = 15 * 60
_DISPATCH_OWNERSHIP_LOST_ERROR = "Cloud Run dispatch reservation ownership was lost before finalization"
_HTTP_NOT_FOUND = 404


@dataclass(frozen=True, slots=True)
class CloudRunExecutionStatus:
    """Backend-neutral status for a Cloud Run execution."""

    succeeded: "bool" = False
    """Whether the Cloud Run Job execution completed with zero failed tasks."""

    failed: "bool" = False
    """Whether the Cloud Run Job execution terminated with one or more failed tasks."""

    cancelled: "bool" = False
    """Whether the Cloud Run Job execution was cancelled."""

    running: "bool" = True
    """Whether the Cloud Run Job execution is still in progress."""

    error: "str | None" = None
    """Optional error message extracted from the Cloud Run execution conditions."""


class CloudRunExecutionBackend(BaseExecutionBackend):
    """Execution backend that dispatches queued records to Cloud Run Jobs."""

    __slots__ = (
        "_execution_config",
        "_owns_executions_client",
        "_owns_jobs_client",
        "executions_client",
        "jobs_client",
    )

    def __init__(
        self,
        config: "QueueConfig | None" = None,
        *,
        execution_config: "CloudRunExecutionConfig | None" = None,
        jobs_client: "CloudRunJobsClient | None" = None,
        executions_client: "CloudRunExecutionsClient | None" = None,
    ) -> "None":
        super().__init__(config=config)
        self._execution_config = execution_config
        self.jobs_client = jobs_client
        self.executions_client = executions_client
        self._owns_jobs_client = False
        self._owns_executions_client = False

    async def close(self) -> "None":
        """Release clients this backend created.

        Injected clients belong to whoever built them and are left untouched.
        """
        errors: "list[BaseException]" = []
        if self._owns_jobs_client:
            client = self.jobs_client
            self.jobs_client = None
            self._owns_jobs_client = False
            if client is not None:
                try:
                    await _close_owned_client(client)
                except BaseException as exc:
                    errors.append(exc)
        if self._owns_executions_client:
            exec_client = self.executions_client
            self.executions_client = None
            self._owns_executions_client = False
            if exec_client is not None:
                try:
                    await _close_owned_client(exec_client)
                except BaseException as exc:
                    errors.append(exc)
        error = _select_lifecycle_error(errors)
        if error is not None:
            raise error

    @property
    def is_external(self) -> "bool":
        """Whether this backend dispatches records to another process."""
        return True

    @property
    def schedules_on_enqueue(self) -> "bool":
        """Whether the backend schedules a persisted record without a Worker."""
        if self._execution_config is not None:
            return self._execution_config.schedules_on_enqueue
        if self.config is not None:
            try:
                return _execution_config_from_queue_config(self.config).schedules_on_enqueue
            except QueueConfigurationError:
                return False
        return True

    @property
    def execution_config(self) -> "CloudRunExecutionConfig":
        """Resolved Cloud Run execution config."""
        if self._execution_config is None:
            self._execution_config = _execution_config_from_queue_config(self.config)
        return self._execution_config

    async def schedule(self, service: "QueueService", record: "QueuedTaskRecord") -> "str | None":
        """Dispatch a due persisted record to Cloud Run Jobs or schedule a deferred wakeup.

        Delayed records (`scheduled_at > now`) within the Cloud Tasks 30-day
        horizon delegate to Cloud Tasks when ``deferred_scheduler == 'cloudtasks'``
        and reuse existing wakeup refs. Records beyond the horizon or without a
        deferred scheduler remain persisted with ``execution_ref=None`` until
        ``repair()`` schedules or dispatches them.

        Returns:
            The Cloud Run execution or Cloud Tasks wakeup reference, or
            ``None`` when deferred or ineligible.
        """
        if not self.schedules_on_enqueue:
            return None
        queue_backend = service.get_queue_backend()
        current = await queue_backend.get_task(record.id)
        if current is None or current.status not in {"pending", "scheduled"}:
            return None
        now = datetime.now(UTC)
        scheduled_at = _normalize_utc(current.scheduled_at)
        if (
            scheduled_at is not None
            and scheduled_at > now
            and self.execution_config.deferred_scheduler == "cloudtasks"
            and _within_cloudtasks_horizon(scheduled_at, now)
        ):
            if current.execution_ref is not None and current.execution_ref.startswith(
                EXTERNAL_DISPATCH_RESERVATION_PREFIX
            ):
                return None
            if current.execution_ref is not None and not _is_cloudtasks_wakeup_ref(current.execution_ref):
                current = await queue_backend.clear_execution_ref(
                    current.id, current.retry_count, current.execution_ref
                )
                if current is None:
                    return None
            cloudtasks = service.get_execution_backend("cloudtasks")
            return cast("str | None", await cast("Any", cloudtasks).schedule_deferred_wakeup(service, current))
        if current.execution_ref is not None and not current.execution_ref.startswith(
            EXTERNAL_DISPATCH_RESERVATION_PREFIX
        ):
            current = await queue_backend.clear_execution_ref(current.id, current.retry_count, current.execution_ref)
            if current is None:
                return None
        if scheduled_at is not None and scheduled_at > now:
            return None
        return await self.dispatch(service, current)

    async def repair(self, service: "QueueService", *, limit: "int") -> "DispatchRepairResult":
        """Dispatch due Cloud Run candidates and schedule eligible deferred wakeups.

        Returns:
            Counts of examined, dispatched, failed, and unchanged candidates.

        Raises:
            QueueConfigurationError: If ``limit`` is negative.
        """
        if limit < 0:
            msg = "Dispatch repair limit must be non-negative."
            raise QueueConfigurationError(msg)
        if limit == 0 or not self.schedules_on_enqueue:
            return DispatchRepairResult(examined=0, changed=0)
        queue_backend = service.get_queue_backend()
        page = await queue_backend.list_dispatch_repair_candidates("cloudrun", limit=limit)
        changed = failed = 0
        unchanged = page.examined - len(page.records)
        now = datetime.now(UTC)
        for candidate in page.records:
            outcome = await self._repair_candidate(service, queue_backend, candidate, now)
            if outcome == "changed":
                changed += 1
            elif outcome == "failed":
                failed += 1
            else:
                unchanged += 1
        return DispatchRepairResult(
            examined=page.examined,
            changed=changed,
            failed=failed,
            unchanged=unchanged,
            limit_reached=page.limit_reached,
        )

    async def _repair_candidate(
        self, service: "QueueService", queue_backend: "Any", candidate: "QueuedTaskRecord", now: "datetime"
    ) -> "str":
        """Attempt deferred wakeup scheduling or due dispatch for one repair candidate.

        Returns:
            ``'changed'``, ``'failed'``, or ``'unchanged'``.
        """
        current = await queue_backend.get_task(candidate.id)
        if current is None or current.status not in {"pending", "scheduled"}:
            return "unchanged"
        if current.execution_ref is not None and is_dispatch_reservation_stale(current.execution_ref):
            current = await queue_backend.release_external_dispatch(
                current.id,
                current.execution_ref,
                current.execution_backend,
                execution_profile=current.execution_profile,
            )
            if current is None:
                return "unchanged"
        scheduled_at = _normalize_utc(current.scheduled_at)
        if current.execution_ref is not None:
            if self.execution_config.deferred_scheduler == "cloudtasks" and _is_cloudtasks_wakeup_ref(
                current.execution_ref
            ):
                return await self._repair_wakeup_ref(service, queue_backend, current, scheduled_at, now)
            return "unchanged"
        if scheduled_at is not None and scheduled_at > now:
            if not (
                self.execution_config.deferred_scheduler == "cloudtasks"
                and _within_cloudtasks_horizon(scheduled_at, now)
            ):
                return "unchanged"
            try:
                cloudtasks = service.get_execution_backend("cloudtasks")
                execution_ref = await cast("Any", cloudtasks).schedule_deferred_wakeup(service, current)
            except Exception as exc:
                self._record_repair_failure(service, current, exc)
                return "failed"
            return "changed" if execution_ref is not None else "unchanged"
        try:
            execution_ref = await self.dispatch(service, current)
        except Exception as exc:
            self._record_repair_failure(service, current, exc)
            return "failed"
        return "changed" if execution_ref is not None else "unchanged"

    async def _repair_wakeup_ref(
        self,
        service: "QueueService",
        queue_backend: "Any",
        current: "QueuedTaskRecord",
        scheduled_at: "datetime | None",
        now: "datetime",
    ) -> "str":
        """Verify or repair a Cloud Tasks deferred wakeup attached to a Cloud Run record.

        Returns:
            ``'changed'``, ``'failed'``, or ``'unchanged'``.
        """
        wakeup_ref = current.execution_ref
        if wakeup_ref is None:
            return "unchanged"
        try:
            cloudtasks = cast("Any", service.get_execution_backend("cloudtasks"))
            if scheduled_at is not None and scheduled_at > now:
                if not _within_cloudtasks_horizon(scheduled_at, now):
                    return "unchanged"
                return cast("str", await cloudtasks.repair_deferred_wakeup(service, current))
            if await cloudtasks.delivery_exists(wakeup_ref):
                return "unchanged"
            cleared = await queue_backend.clear_execution_ref(current.id, current.retry_count, wakeup_ref)
            if cleared is None:
                return "unchanged"
            execution_ref = await self.dispatch(service, cleared)
        except Exception as exc:
            self._record_repair_failure(service, current, exc)
            return "failed"
        return "changed" if execution_ref is not None else "unchanged"

    def _record_repair_failure(
        self, service: "QueueService", record: "QueuedTaskRecord", exc: "BaseException"
    ) -> "None":
        """Log a repair failure and increment the repair error counter."""
        self._logger.warning(
            "Cloud Run delivery repair failed",
            exc_info=(type(exc), exc, exc.__traceback__),
            extra={
                "queue_task_id": str(record.id),
                "queue_task_name": record.task_name,
                "queue_task_queue": record.queue,
                "queue_task_execution_backend": record.execution_backend,
                "queue_task_execution_profile": record.execution_profile,
            },
        )
        service.observability_runtime.record_counter(
            "litestar_queues.execution.repair",
            attributes={**_queue_metric_attributes(record), "queue.repair.outcome": "error"},
        )

    async def execute(
        self, service: "QueueService", record: "QueuedTaskRecord", *, worker_id: "str | None" = None
    ) -> "QueuedTaskRecord":
        """Dispatch a record and return its persisted state.

        The ``worker_id`` argument is accepted for protocol parity but not
        forwarded: external dispatch does not run ``service.execute_record``
        locally, so the remote runner is responsible for its own worker
        identity binding.

        Returns:
            The persisted queue record after dispatch.
        """
        del worker_id
        await self.dispatch(service, record)
        return await service.get_queue_backend().get_task(record.id) or record

    async def dispatch(self, service: "QueueService", record: "QueuedTaskRecord") -> "str | None":
        """Dispatch a queue record to Cloud Run Jobs.

        Returns:
            The Cloud Run execution reference, if dispatch succeeds.
        """
        runtime = service.observability_runtime
        attributes = _queue_observability_attributes("dispatch", record)
        attributes["messaging.message.id"] = str(record.id)
        metric_attributes = _queue_metric_attributes(record)
        span = runtime.start_span("litestar_queues.dispatch", kind="producer", attributes=attributes)
        reservation_ref = (
            f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}{int(time.time() + _DISPATCH_RESERVATION_LEASE_SECONDS)}:{uuid4()}"
        )
        queue_backend = service.get_queue_backend()
        reserved = await queue_backend.reserve_external_dispatch(
            record.id, "cloudrun", reservation_ref, execution_profile=record.execution_profile
        )
        if reserved is None:
            runtime.record_counter(
                "litestar_queues.execution.dispatch",
                attributes={**metric_attributes, "queue.execution.status": "skipped"},
            )
            runtime.end_span(span)
            return None
        try:
            request = self.build_run_job_request(service, reserved)
            client = await self._get_jobs_client()
            operation = await client.run_job(request=request)
            execution_ref = _require_operation_execution_ref(operation)
        except asyncio.CancelledError:
            with suppress(Exception):
                await asyncio.shield(
                    queue_backend.release_external_dispatch(
                        record.id, reservation_ref, record.execution_backend, execution_profile=record.execution_profile
                    )
                )
            runtime.record_counter(
                "litestar_queues.execution.dispatch",
                attributes={**metric_attributes, "queue.execution.status": "cancelled"},
            )
            raise
        except Exception as exc:
            runtime.record_exception(span, exc)
            await self._publish_dispatch_failure(service, record, exc)
            fallback = self.execution_config.fallback_execution_backend
            if fallback is None:
                await queue_backend.release_external_dispatch(
                    record.id, reservation_ref, record.execution_backend, execution_profile=record.execution_profile
                )
                runtime.record_counter(
                    "litestar_queues.execution.dispatch",
                    attributes={**metric_attributes, "queue.execution.status": "error"},
                )
                raise
            await queue_backend.release_external_dispatch(
                record.id, reservation_ref, fallback, execution_profile=record.execution_profile
            )
            runtime.record_counter(
                "litestar_queues.execution.dispatch",
                attributes={**metric_attributes, "queue.execution.status": "fallback"},
            )
            return None
        finally:
            runtime.end_span(span)

        return await self._finalize_dispatch(
            queue_backend=queue_backend,
            runtime=runtime,
            metric_attributes=metric_attributes,
            record=record,
            reservation_ref=reservation_ref,
            execution_ref=execution_ref,
        )

    async def _finalize_dispatch(
        self,
        *,
        queue_backend: "Any",
        runtime: "Any",
        metric_attributes: "dict[str, str]",
        record: "QueuedTaskRecord",
        reservation_ref: "str",
        execution_ref: "str",
    ) -> "str":
        """Finalize a started Cloud Run execution or cancel it when ownership is lost."""
        try:
            finalized = await queue_backend.finalize_external_dispatch(
                record.id, reservation_ref, "cloudrun", execution_ref, execution_profile=record.execution_profile
            )
        except BaseException as exc:
            status = "cancelled" if isinstance(exc, asyncio.CancelledError) else "error"
            try:
                await asyncio.shield(
                    self._cancel_orphaned_execution(
                        runtime, metric_attributes, record.id, execution_ref, trigger="dispatch_finalization_error"
                    )
                )
            finally:
                runtime.record_counter(
                    "litestar_queues.execution.dispatch",
                    attributes={**metric_attributes, "queue.execution.status": status},
                )
            raise
        if finalized is None:
            await self._cancel_orphaned_execution(
                runtime, metric_attributes, record.id, execution_ref, trigger="dispatch_race"
            )
            runtime.record_counter(
                "litestar_queues.execution.dispatch",
                attributes={**metric_attributes, "queue.execution.status": "ownership_lost"},
            )
            raise RuntimeError(_DISPATCH_OWNERSHIP_LOST_ERROR)
        runtime.record_counter(
            "litestar_queues.execution.dispatch",
            attributes={**metric_attributes, "queue.execution.status": "dispatched"},
        )
        return execution_ref

    async def _cancel_orphaned_execution(
        self,
        runtime: "Any",
        metric_attributes: "dict[str, str]",
        task_id: "object",
        execution_ref: "str",
        *,
        trigger: "str",
    ) -> "None":
        """Attempt best-effort cancellation of an execution that lost durable ownership."""
        try:
            result = await self._cancel_execution_ref(execution_ref)
            runtime.record_counter(
                "litestar_queues.execution.cancel",
                attributes={
                    **metric_attributes,
                    "queue.execution.status": result.status,
                    "queue.cancel.trigger": trigger,
                },
            )
            if result.status == "retryable":
                self._logger.warning(
                    "Cloud Run execution orphaned by a lost dispatch race could not be cancelled",
                    extra={"queue_task_id": str(task_id), "cloudrun_execution_ref": execution_ref},
                )
        except Exception:
            self._logger.warning(
                "Cloud Run cleanup failed for orphaned execution",
                exc_info=True,
                extra={"queue_task_id": str(task_id), "cloudrun_execution_ref": execution_ref},
            )

    async def cancel_execution(self, service: "QueueService", record: "QueuedTaskRecord") -> "ExecutionCancelResult":
        """Cancel the Cloud Run execution or deferred Cloud Tasks wakeup backing this attempt.

        Returns:
            The provider's answer, mapped to the shared cancellation contract.
        """
        execution_ref = record.execution_ref
        if execution_ref is None or execution_ref.startswith(EXTERNAL_DISPATCH_RESERVATION_PREFIX):
            return ExecutionCancelResult.unsupported("no Cloud Run execution reference")
        if _is_cloudtasks_wakeup_ref(execution_ref) and self.execution_config.deferred_scheduler == "cloudtasks":
            return await service.get_execution_backend("cloudtasks").cancel_execution(service, record)
        return await self._cancel_execution_ref(execution_ref)

    async def _cancel_execution_ref(self, execution_ref: "str") -> "ExecutionCancelResult":
        """Cancel one Cloud Run execution by its full resource name.

        Returns:
            ``accepted`` once the cancellation operation is created,
            ``already_cancelled`` when the execution no longer exists, and
            ``retryable`` for anything else.
        """
        try:
            await (await self._get_executions_client()).cancel_execution(name=execution_ref)
        except Exception as exc:
            if _is_not_found_error(exc):
                return ExecutionCancelResult.already_cancelled("Cloud Run execution not found")
            self._logger.warning(
                "Cloud Run cancellation failed", exc_info=True, extra={"cloudrun_execution_ref": execution_ref}
            )
            return ExecutionCancelResult.retryable(str(exc))
        return ExecutionCancelResult.accepted(execution_ref)

    async def reconcile(self, service: "QueueService", record: "QueuedTaskRecord") -> "QueuedTaskRecord | None":
        """Reconcile a Cloud Run execution with the queue record.

        Returns:
            The updated queue record when reconciliation transitioned it.
        """
        queue_backend = service.get_queue_backend()
        current = await queue_backend.get_task(record.id) or record
        if current.is_terminal or current.retry_count != record.retry_count:
            return None
        execution_ref = current.execution_ref
        if execution_ref is None or _is_cloudtasks_wakeup_ref(execution_ref):
            return None
        if is_external_dispatch_reservation(execution_ref):
            return await self._recover_dispatch_reservation(service, current)
        if current.status == "running":
            expected_status: 'Literal["running", "unclaimed"]' = "running"
        elif current.status in {"pending", "scheduled"}:
            expected_status = "unclaimed"
        else:
            return None

        runtime = service.observability_runtime
        attributes = _queue_observability_attributes("reconcile", current)
        attributes["messaging.message.id"] = str(current.id)
        metric_attributes = _queue_metric_attributes(current)
        span = runtime.start_span("litestar_queues.reconcile", kind="consumer", attributes=attributes)
        try:
            status = await self.check_execution_status(execution_ref)
        except Exception as exc:
            runtime.record_exception(span, exc)
            runtime.record_counter(
                "litestar_queues.execution.reconcile", attributes={**metric_attributes, "queue.task.status": "error"}
            )
            raise
        finally:
            runtime.end_span(span)
        if status.running:
            return None

        if status.failed:
            updated = await service._reconcile_failed_task(  # noqa: SLF001
                current,
                status.error or "Cloud Run execution failed",
                expected_status=expected_status,
                expected_execution_ref=execution_ref,
            )
            _record_reconcile_result(runtime, metric_attributes, updated)
            return updated

        if status.cancelled:
            updated = await service._reconcile_cancelled_task(  # noqa: SLF001
                current,
                message=status.error or "Cloud Run execution cancelled",
                expected_status=expected_status,
                expected_execution_ref=execution_ref,
            )
            _record_reconcile_result(runtime, metric_attributes, updated)
            return updated

        if status.succeeded:
            if expected_status == "unclaimed":
                updated = await service._reconcile_failed_task(  # noqa: SLF001
                    current,
                    "Cloud Run execution succeeded without claiming the task",
                    expected_status="unclaimed",
                    expected_execution_ref=execution_ref,
                )
            else:
                updated = await service._reconcile_completed_task(  # noqa: SLF001
                    current,
                    result=current.result
                    if current.result is not None
                    else {"cloudrun_execution": execution_ref, "status": "succeeded"},
                    expected_execution_ref=execution_ref,
                )
            _record_reconcile_result(runtime, metric_attributes, updated)
            return updated

        return None

    async def _recover_dispatch_reservation(
        self, service: "QueueService", record: "QueuedTaskRecord"
    ) -> "QueuedTaskRecord | None":
        """Release an elapsed dispatch lease and expire its task when overdue."""
        execution_ref = record.execution_ref
        if execution_ref is None or not is_dispatch_reservation_stale(execution_ref):
            return None
        released = await service.get_queue_backend().release_external_dispatch(
            record.id, execution_ref, record.execution_backend, execution_profile=record.execution_profile
        )
        if released is None:
            return None
        maintenance = (
            service.config.maintenance
            if service.config.maintenance is not None
            else (self.config.maintenance if self.config is not None else None)
        )
        limit = maintenance.expire_limit if maintenance is not None else 100
        expired = await service.expire_overdue_tasks(limit=limit)
        return next((candidate for candidate in expired if candidate.id == record.id), None)

    async def check_execution_status(self, execution_ref: "str") -> "CloudRunExecutionStatus":
        """Return Cloud Run execution status.

        Transient API failures are treated as still running so reconciliation does
        not create false terminal queue states.
        """
        try:
            execution = await (await self._get_executions_client()).get_execution(name=execution_ref)
        except Exception as exc:
            if _is_not_found_error(exc):
                return CloudRunExecutionStatus(running=False, failed=True, error="Cloud Run execution not found")
            self._logger.warning(
                "Cloud Run status probe failed", exc_info=True, extra={"cloudrun_execution_ref": execution_ref}
            )
            return CloudRunExecutionStatus(running=True, error=str(exc))

        succeeded = int(getattr(execution, "succeeded_count", 0) or 0) > 0
        failed = int(getattr(execution, "failed_count", 0) or 0) > 0
        cancelled = int(getattr(execution, "cancelled_count", 0) or 0) > 0
        return CloudRunExecutionStatus(
            succeeded=succeeded,
            failed=failed,
            cancelled=cancelled,
            running=not (succeeded or failed or cancelled),
            error=_execution_error(execution) if failed else None,
        )

    def build_run_job_request(self, service: "QueueService", record: "QueuedTaskRecord") -> "dict[str, Any]":
        """Build the Cloud Run Jobs API request for a queue record.

        Returns:
            Cloud Run Jobs API request data.
        """
        config = self.execution_config
        task_obj = service.resolve_task(record.task_name)
        timeout = record.metadata.get("timeout", task_obj.timeout)
        timeout_seconds = (
            max(1, math.ceil(timeout))
            if isinstance(timeout, (int, float))
            and not isinstance(timeout, bool)
            and math.isfinite(timeout)
            and timeout > 0
            else config.timeout
        )
        job_name = config.resolve_job_name(record.execution_profile)
        env = self.build_task_env(record)
        return {
            "name": f"projects/{config.project_id}/locations/{config.region}/jobs/{job_name}",
            "overrides": {
                "container_overrides": [{"env": [{"name": key, "value": value} for key, value in env.items()]}],
                "timeout": f"{timeout_seconds}s",
            },
        }

    def build_task_env(self, record: "QueuedTaskRecord") -> "dict[str, str]":
        """Build the task environment for a Cloud Run task process.

        The record travels as its id in ``QUEUES_TASK_ID`` (intentionally
        unprefixed); the consumer re-fetches the live record by that id. Adopter
        ``extra_env`` values are merged in before ``QUEUES_TASK_ID`` is set.

        Returns:
            Environment variables for the Cloud Run task process.
        """
        config = self.execution_config
        env = dict(config.extra_env)
        env[TASK_ID_ENV] = str(record.id)
        return env

    async def _get_jobs_client(self) -> "CloudRunJobsClient":
        if self.jobs_client is None:
            try:
                run_v2 = import_module("google.cloud.run_v2")
            except ImportError as exc:
                raise MissingDependencyError(_GOOGLE_CLOUD_RUN_PACKAGE, _CLOUDRUN_EXTRA) from exc
            self.jobs_client = cast("CloudRunJobsClient", run_v2.JobsAsyncClient())
            self._owns_jobs_client = True
        return self.jobs_client

    async def _get_executions_client(self) -> "CloudRunExecutionsClient":
        if self.executions_client is None:
            try:
                run_v2 = import_module("google.cloud.run_v2")
            except ImportError as exc:
                raise MissingDependencyError(_GOOGLE_CLOUD_RUN_PACKAGE, _CLOUDRUN_EXTRA) from exc
            self.executions_client = cast("CloudRunExecutionsClient", run_v2.ExecutionsAsyncClient())
            self._owns_executions_client = True
        return self.executions_client

    async def _publish_dispatch_failure(
        self, service: "QueueService", record: "QueuedTaskRecord", exc: "BaseException"
    ) -> "None":
        fallback = self.execution_config.fallback_execution_backend
        self._logger.warning(
            "Cloud Run dispatch failed",
            exc_info=(type(exc), exc, exc.__traceback__),
            extra={
                "queue_task_id": str(record.id),
                "queue_task_name": record.task_name,
                "queue_task_queue": record.queue,
                "queue_task_execution_backend": record.execution_backend,
                "queue_task_execution_profile": record.execution_profile,
                "cloudrun_fallback_execution_backend": fallback,
            },
        )
        try:
            await service.get_event_publisher().publish(
                QueueEvent(
                    type="task.event",
                    scope="task",
                    task_id=str(record.id),
                    task_name=record.task_name,
                    queue=record.queue,
                    execution_backend=record.execution_backend,
                    execution_profile=record.execution_profile,
                    attempt=record.retry_count + 1,
                    level="warning",
                    message="Cloud Run dispatch failed",
                    payload={
                        "phase": "cloudrun.dispatch_fallback",
                        "error": str(exc),
                        "fallback_execution_backend": fallback,
                    },
                )
            )
        except Exception:
            self._logger.warning(
                "Cloud Run dispatch failure event publish failed",
                exc_info=True,
                extra={"queue_task_id": str(record.id)},
            )


def _execution_error(execution: "CloudRunExecutionLike") -> "str | None":
    conditions = getattr(execution, "conditions", None) or []
    for condition in reversed(conditions):
        message = getattr(condition, "message", None)
        if message:
            return str(message)
    return None


def _record_reconcile_result(
    runtime: "Any", metric_attributes: "dict[str, str]", record: "QueuedTaskRecord | None"
) -> "None":
    if record is not None:
        runtime.record_counter(
            "litestar_queues.execution.reconcile", attributes={**metric_attributes, "queue.task.status": record.status}
        )


def _require_operation_execution_ref(operation: "object") -> "str":
    execution_ref = _execution_ref_from_value(getattr(operation, "metadata", None))
    if execution_ref is None:
        msg = "Cloud Run run_job operation did not include execution metadata."
        raise RuntimeError(msg)
    return execution_ref


def _execution_ref_from_value(value: "object") -> "str | None":
    if value is None:
        return None
    if isinstance(value, str):
        return value or None
    name = getattr(value, "name", None)
    if name:
        return str(name)
    if isinstance(value, Mapping):
        mapped_name = value.get("name")
        if mapped_name:
            return str(mapped_name)
        mapped_execution = value.get("execution")
        if mapped_execution is not None:
            return _execution_ref_from_value(mapped_execution)
    execution = getattr(value, "execution", None)
    if execution is not None:
        return _execution_ref_from_value(execution)
    return None


def _within_cloudtasks_horizon(scheduled_at: "datetime", now: "datetime") -> "bool":
    return scheduled_at <= now + CLOUD_TASKS_MAX_SCHEDULE_HORIZON


def _is_not_found_error(exc: "BaseException") -> "bool":
    if exc.__class__.__name__ == "NotFound":
        return True
    for attr in ("status_code", "status", "code"):
        value = getattr(exc, attr, None)
        if isinstance(value, int) and not isinstance(value, bool) and value != 0:
            return value == _HTTP_NOT_FOUND
    return False
