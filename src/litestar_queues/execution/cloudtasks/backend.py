"""Cloud Tasks execution backend.

Constructing the backend never builds a Google client: the client is resolved on
first use so an installation without the ``cloud-tasks`` extra can still import,
configure, and validate this backend.

Scheduling only ever runs against an already-durable record, and the delivery's
resource name is persisted before the create call so an ambiguous response still
leaves a handle to look the delivery up by.
"""

import logging
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from importlib import import_module
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import uuid4

from litestar.serialization import encode_json

from litestar_queues.events import QueueEvent
from litestar_queues.exceptions import MissingDependencyError, QueueConfigurationError, QueueDispatchError
from litestar_queues.execution.base import (
    BaseExecutionBackend,
    DispatchRepairResult,
    ExecutionCancelResult,
    _close_owned_client,
    _queue_metric_attributes,
    _queue_observability_attributes,
)
from litestar_queues.execution.cloudtasks.config import (
    CLOUD_TASKS_BACKEND_NAME,
    CLOUD_TASKS_MAX_SCHEDULE_HORIZON,
    CLOUD_TASKS_PROTOCOL_VERSION,
    CloudTasksExecutionConfig,
    _execution_config_from_queue_config,
)

if TYPE_CHECKING:
    from litestar_queues.config import QueueConfig
    from litestar_queues.execution.cloudtasks._typing import CloudTasksClient
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.observability import QueueObservabilityRuntimeProtocol
    from litestar_queues.service import QueueService

__all__ = ("CloudTasksExecutionBackend",)

_RepairOutcome = Literal["changed", "failed", "unchanged"]

_GOOGLE_CLOUD_TASKS_PACKAGE = "google-cloud-tasks"
_CLOUD_TASKS_EXTRA = "cloud-tasks"
_BACKEND_NAME = CLOUD_TASKS_BACKEND_NAME
_HTTP_CONFLICT = 409
_HTTP_NOT_FOUND = 404
_REPAIRABLE_STATUSES = frozenset({"pending", "scheduled"})
logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _DeliveryOperation:
    """What one delivery-creating operation calls the things that happen to it.

    Scheduling and repair create a delivery exactly the same way and differ only
    in how the result should be reported, so the difference lives in one object
    rather than in branches through the shared path.

    ``metric`` deliberately differs between the two. A Prometheus collector fixes
    its label names when the metric name is first registered, so two operations
    with different outcome vocabularies need two families -- reusing one name
    would make whichever backend recorded second raise instead of counting.
    """

    phase: "str"
    """Bounded identifier attached to failure logs and events."""

    failure_message: "str"
    """Fixed human-readable summary; never the API's own text."""

    metric: "str"
    """Counter family this operation reports into."""

    outcome_label: "str"
    """The one label key this operation adds to the shared label set."""

    created: "str"
    """Outcome for a delivery this call created."""

    already_present: "str"
    """Outcome for a delivery an earlier call had already created."""

    failed: "str"
    """Outcome for a delivery that could not be created."""


_SCHEDULE = _DeliveryOperation(
    phase="cloudtasks.schedule_failed",
    failure_message="Cloud Tasks delivery creation failed",
    metric="litestar_queues.execution.dispatch",
    outcome_label="queue.execution.status",
    created="scheduled",
    already_present="already_exists",
    failed="error",
)
_REPAIR = _DeliveryOperation(
    phase="cloudtasks.repair_failed",
    failure_message="Cloud Tasks delivery repair failed",
    metric="litestar_queues.execution.repair",
    outcome_label="queue.repair.outcome",
    created="recreated",
    already_present="recreated",
    failed="error",
)
_DISPATCH_SKIPPED = "skipped"
"""Dispatch outcome for a record that settled before its delivery was created."""

_REPAIR_PRESENT = "present"
"""Repair outcome for a delivery the transport was still holding."""


class CloudTasksExecutionBackend(BaseExecutionBackend):
    """Execution backend that hands persisted records to Google Cloud Tasks."""

    __slots__ = ("_execution_config", "_owns_client", "_resolved_execution_config", "client")

    def __init__(
        self,
        config: "QueueConfig | None" = None,
        *,
        execution_config: "CloudTasksExecutionConfig | None" = None,
        client: "CloudTasksClient | None" = None,
    ) -> "None":
        """Initialize the Cloud Tasks execution backend."""
        super().__init__(config=config)
        self._execution_config = execution_config
        self._resolved_execution_config: "CloudTasksExecutionConfig | None" = None
        self.client = client
        self._owns_client = False

    @property
    def is_external(self) -> "bool":
        """Whether this backend dispatches records to another process."""
        return True

    @property
    def schedules_on_enqueue(self) -> "bool":
        """Whether the backend schedules a persisted record without a Worker."""
        return True

    @property
    def max_schedule_horizon(self) -> "timedelta":
        """How far ahead Cloud Tasks will hold a scheduled delivery."""
        return CLOUD_TASKS_MAX_SCHEDULE_HORIZON

    @property
    def execution_config(self) -> "CloudTasksExecutionConfig":
        """Resolved Cloud Tasks execution config."""
        if self._resolved_execution_config is None:
            if self._execution_config is not None:
                self._resolved_execution_config = self._execution_config.resolve(
                    self.config.names if self.config is not None else None
                )
            else:
                self._resolved_execution_config = _execution_config_from_queue_config(self.config)
        return self._resolved_execution_config

    async def schedule(self, service: "QueueService", record: "QueuedTaskRecord") -> "str | None":
        """Create the Cloud Tasks delivery for an already-persisted record.

        The record is read back rather than trusted: between the caller's copy
        and this call it may have been cancelled, expired, or removed, and a
        delivery for an id storage no longer holds would retry against the
        consumer until it expired.

        Returns:
            The delivery's full resource name, or ``None`` when the record is no
            longer eligible.

        Raises:
            QueueDispatchError: An ordinary dispatch failure after commit. The
                original task identity is retained; do not retry the enqueue.
        """
        return await self._schedule_record(service, record, allow_any_backend=False)

    async def schedule_deferred_wakeup(self, service: "QueueService", record: "QueuedTaskRecord") -> "str | None":
        """Create a deferred Cloud Tasks wakeup delivery for another backend's record.

        Preserves ``record.execution_backend`` (such as ``'cloudrun'``) while
        validating Cloud Tasks' 30-day schedule horizon and reserving an
        ID-only v1 delivery scheduled at ``record.scheduled_at``.

        Returns:
            The Cloud Tasks delivery resource name, or ``None`` if the record is
            missing or no longer repairable.

        Raises:
            QueueConfigurationError: If ``record.scheduled_at`` exceeds the
                30-day Cloud Tasks schedule horizon.
            QueueDispatchError: If Cloud Tasks delivery creation fails after
                commit.
        """
        return await self._schedule_record(service, record, allow_any_backend=True)

    async def repair_deferred_wakeup(
        self, service: "QueueService", record: "QueuedTaskRecord"
    ) -> 'Literal["changed", "failed", "unchanged"]':
        """Verify or recreate a deferred Cloud Tasks wakeup delivery for another backend's record.

        Returns:
            ``'changed'``, ``'failed'``, or ``'unchanged'``.
        """
        return await self._repair_one(service, record, self.execution_config, allow_any_backend=True)

    async def delivery_exists(self, task_name: "str") -> "bool":
        """Return whether Cloud Tasks currently holds the named delivery."""
        return await self._delivery_exists(task_name, self.execution_config)

    async def _schedule_record(
        self, service: "QueueService", record: "QueuedTaskRecord", *, allow_any_backend: "bool"
    ) -> "str | None":
        snapshot = replace(record)
        runtime = None
        span = None
        try:
            runtime = service.observability_runtime
            current = await service.get_queue_backend().get_task(snapshot.id)
            if current is None or current.status not in _REPAIRABLE_STATUSES:
                _record_outcome(service, snapshot, _SCHEDULE, _DISPATCH_SKIPPED)
                return None
            current = replace(current)
            span = runtime.start_span(
                "litestar_queues.dispatch",
                kind="producer",
                attributes=_queue_observability_attributes("dispatch", current),
            )
            return await self._schedule_delivery(service, current, allow_any_backend=allow_any_backend)
        except QueueConfigurationError as exc:
            _mark_dispatch_span_error(runtime, span)
            if allow_any_backend:
                raise
            await self._report_delivery_failure(service, snapshot, exc, operation=_SCHEDULE)
            msg = f"Cloud Tasks delivery could not be created for task {snapshot.id}."
            raise QueueDispatchError(msg, task_id=snapshot.id, committed=True) from exc
        except QueueDispatchError:
            _mark_dispatch_span_error(runtime, span)
            raise
        except Exception as exc:
            _mark_dispatch_span_error(runtime, span)
            await self._report_delivery_failure(service, snapshot, exc, operation=_SCHEDULE)
            msg = f"Cloud Tasks delivery could not be created for task {snapshot.id}."
            raise QueueDispatchError(msg, task_id=snapshot.id, committed=True) from exc
        finally:
            if span is not None and runtime is not None:
                try:
                    runtime.end_span(span)
                except Exception:  # noqa: BLE001 - diagnostics must not mask the committed task identity.
                    with suppress(Exception):
                        logger.warning("Cloud Tasks dispatch span finalization failed")

    async def _schedule_delivery(
        self, service: "QueueService", current: "QueuedTaskRecord", *, allow_any_backend: "bool" = False
    ) -> "str | None":
        """Reserve a name for the current attempt and create its delivery.

        Returns:
            The delivery's full resource name, or ``None`` when the record went
            away while its name was being reserved.

        Raises:
            QueueConfigurationError: If Cloud Tasks would refuse the record, or
                would accept a delivery that can never run.
        """
        config = self.execution_config
        _validate_schedulable(current, allow_any_backend=allow_any_backend)

        task_name = current.execution_ref
        had_client = self.client is not None
        if task_name is None or not _is_current_delivery_name(task_name, config, current):
            reserved = await self._reserve_delivery_name(service, current, config, allow_any_backend=allow_any_backend)
            if reserved is None:
                _record_outcome(service, current, _SCHEDULE, _DISPATCH_SKIPPED)
                return None
            current, task_name = reserved
        return await self._create_delivery(
            service,
            current,
            config,
            task_name,
            operation=_SCHEDULE,
            allow_any_backend=allow_any_backend,
            recheck_before_create=not had_client,
        )

    async def repair(self, service: "QueueService", *, limit: "int") -> "DispatchRepairResult":
        """Recreate deliveries Cloud Tasks no longer holds for still-active records.

        A delivery can go missing while its record stays active: a create call
        that failed after Google had already accepted it, an operator purging
        the queue, a retention window closing before the schedule time arrived.
        Nothing polls these records, so without this pass they wait forever.

        Every candidate is attempted at most once per pass, so a queue whose
        target is broken cannot spin inside one maintenance window.

        Args:
            service: The queue service whose records to repair.
            limit: Ceiling on how many records this pass may examine.

        Returns:
            How many records the pass looked at, and how many it re-delivered.
        """
        if limit < 0:
            msg = "Dispatch repair limit must be non-negative."
            raise QueueConfigurationError(msg)
        if limit == 0:
            return DispatchRepairResult(examined=0, changed=0)
        page = await service.get_queue_backend().list_dispatch_repair_candidates(_BACKEND_NAME, limit=limit)
        candidates = tuple(replace(record) for record in page.records)
        config = self.execution_config
        changed = failed = 0
        unchanged = page.examined - len(candidates)
        for candidate in candidates:
            outcome = await self._repair_one(service, candidate, config)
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

    async def close(self) -> "None":
        """Release a client this backend created.

        An injected client belongs to whoever built it and is left untouched.
        """
        if self._owns_client:
            client = self.client
            self.client = None
            self._owns_client = False
            if client is not None:
                await _close_owned_client(client)

    async def _repair_one(
        self,
        service: "QueueService",
        record: "QueuedTaskRecord",
        config: "CloudTasksExecutionConfig",
        *,
        allow_any_backend: "bool" = False,
    ) -> "_RepairOutcome":
        """Re-deliver one candidate when Cloud Tasks no longer holds its delivery.

        The candidate list is a snapshot, so the record is re-read: between the
        listing and here it may have been cancelled, or claimed by a consumer
        whose delivery Cloud Tasks is still holding open for the response.

        Returns:
            One exclusive outcome, including failures before provider creation.
        """
        snapshot = replace(record)
        expected_backend = snapshot.execution_backend if allow_any_backend else _BACKEND_NAME
        try:
            current = await service.get_queue_backend().get_task(snapshot.id)
            if current is None or not _same_attempt(
                current, snapshot, snapshot.execution_ref, expected_backend=expected_backend
            ):
                return "unchanged"
            current = replace(current)
            _validate_schedulable(current, allow_any_backend=allow_any_backend)
            if current.execution_ref is not None and await self._delivery_exists(current.execution_ref, config):
                _record_outcome(service, current, _REPAIR, _REPAIR_PRESENT)
                return "unchanged"
            reserved = await self._reserve_delivery_name(service, current, config, allow_any_backend=allow_any_backend)
            if reserved is None:
                return "unchanged"
            current, task_name = reserved
            delivery = await self._create_delivery(
                service,
                current,
                config,
                task_name,
                operation=_REPAIR,
                allow_any_backend=allow_any_backend,
                recheck_before_create=True,
            )
        except QueueDispatchError:
            return "failed"
        except Exception as exc:  # noqa: BLE001 - one broken candidate must not end the pass.
            await self._report_delivery_failure(service, snapshot, exc, operation=_REPAIR)
            return "failed"
        else:
            return "changed" if delivery is not None else "unchanged"

    async def cancel_execution(self, service: "QueueService", record: "QueuedTaskRecord") -> "ExecutionCancelResult":
        """Delete the Cloud Tasks delivery holding this record's attempt.

        Cloud Tasks holds a future delivery rather than a running process, so
        cancellation is a delete: after it, nothing will be delivered. A
        delivery that is already in flight has been claimed by the consumer, and
        the delete answers not-found -- idempotent success, with the running body
        left to cooperative cancellation.

        Returns:
            The provider's answer, mapped to the shared cancellation contract.
        """
        task_name = record.execution_ref
        if task_name is None:
            return ExecutionCancelResult.unsupported("no Cloud Tasks delivery reference")
        del service
        config = self.execution_config
        try:
            await (await self._get_client()).delete_task(name=task_name, timeout=config.api_timeout)
        except Exception as exc:
            if _is_not_found(exc):
                return ExecutionCancelResult.already_cancelled("Cloud Tasks delivery not found")
            self._logger.warning(
                "Cloud Tasks delivery deletion failed", exc_info=True, extra={"cloudtasks_task_name": task_name}
            )
            return ExecutionCancelResult.retryable(str(exc))
        return ExecutionCancelResult.accepted(task_name)

    async def _delivery_exists(self, task_name: "str", config: "CloudTasksExecutionConfig") -> "bool":
        """Whether Cloud Tasks still holds the named delivery.

        Returns:
            True when the task is present.

        Raises:
            Exception: Any lookup error other than a definite absence, so the
                caller does not treat an unknown answer as a missing delivery.
        """
        client = await self._get_client()
        try:
            await client.get_task(name=task_name, timeout=config.api_timeout)
        except Exception as exc:
            if _is_not_found(exc):
                return False
            raise
        return True

    async def _reserve_delivery_name(
        self,
        service: "QueueService",
        record: "QueuedTaskRecord",
        config: "CloudTasksExecutionConfig",
        *,
        allow_any_backend: "bool" = False,
    ) -> "tuple[QueuedTaskRecord, str] | None":
        """Assign a fresh delivery name and persist it before anything is created.

        Returns:
            The stored record paired with its reserved name, or ``None`` when
            the record no longer exists or lost ownership.
        """
        snapshot = replace(record)
        task_name = _delivery_name(config, snapshot)
        expected_backend = snapshot.execution_backend if allow_any_backend else _BACKEND_NAME
        stored = await service.get_queue_backend().reserve_scheduled_execution_ref(
            snapshot.id,
            snapshot.execution_backend,
            task_name,
            expected_retry_count=snapshot.retry_count,
            expected_execution_ref=snapshot.execution_ref,
        )
        if stored is None:
            return None
        stored = replace(stored)
        if not _same_attempt(stored, snapshot, task_name, expected_backend=expected_backend):
            return None
        _validate_schedulable(stored, allow_any_backend=allow_any_backend)
        return stored, task_name

    async def _create_delivery(
        self,
        service: "QueueService",
        record: "QueuedTaskRecord",
        config: "CloudTasksExecutionConfig",
        task_name: "str",
        *,
        operation: "_DeliveryOperation",
        allow_any_backend: "bool" = False,
        recheck_before_create: "bool" = True,
    ) -> "str | None":
        """Create the named delivery on the queue.

        Ownership is checked just before the RPC when requested, though
        cancellation or a claim can still race with provider creation. The wire
        carries only task_id: atomic consumer claims reject terminal, expired,
        or already-running work; an old delivery can wake a later due attempt.
        This is neither a cross-provider transaction nor an exactly-once
        transport guarantee.

        Returns:
            The delivery's full resource name, or None after ownership is lost.

        Raises:
            QueueDispatchError: If the delivery could not be created. The record
                is committed, so the caller must not retry the enqueue.
        """
        snapshot = replace(record)
        expected_backend = snapshot.execution_backend if allow_any_backend else _BACKEND_NAME
        try:
            client = await self._get_client()
            current = snapshot
            if recheck_before_create:
                reloaded = await service.get_queue_backend().get_task(snapshot.id)
                if reloaded is None or not _same_attempt(
                    reloaded, snapshot, task_name, expected_backend=expected_backend
                ):
                    return None
                current = replace(reloaded)
                _validate_schedulable(current, allow_any_backend=allow_any_backend)
            elif not _same_attempt(snapshot, snapshot, task_name, expected_backend=expected_backend):
                return None
            await client.create_task(
                request=_create_task_request(config, current, task_name), timeout=config.api_timeout
            )
        except Exception as exc:
            if allow_any_backend and isinstance(exc, QueueConfigurationError):
                raise
            if _is_already_exists(exc) and await self._owns_delivery(
                service, snapshot, task_name, expected_backend=expected_backend
            ):
                _record_outcome(service, snapshot, operation, operation.already_present)
                return task_name
            await self._report_delivery_failure(service, snapshot, exc, operation=operation)
            msg = f"Cloud Tasks delivery could not be created for task {snapshot.id}."
            raise QueueDispatchError(msg, task_id=snapshot.id, committed=True) from exc
        _record_outcome(service, snapshot, operation, operation.created)
        return task_name

    async def _owns_delivery(
        self,
        service: "QueueService",
        record: "QueuedTaskRecord",
        task_name: "str",
        *,
        expected_backend: "str" = _BACKEND_NAME,
    ) -> "bool":
        """Check the exact still-eligible attempt after an ambiguous provider result.

        Returns:
            Whether the durable attempt still owns the name.
        """
        snapshot = replace(record)
        current = await service.get_queue_backend().get_task(snapshot.id)
        return current is not None and _same_attempt(current, snapshot, task_name, expected_backend=expected_backend)

    async def _report_delivery_failure(
        self,
        service: "QueueService",
        record: "QueuedTaskRecord",
        exc: "BaseException",
        *,
        operation: "_DeliveryOperation",
    ) -> "None":
        """Keep diagnostics from replacing the durable dispatch failure."""
        try:
            _record_outcome(service, record, operation, operation.failed)
            await self._publish_delivery_failure(service, record, exc, operation=operation)
        except Exception:  # noqa: BLE001 - diagnostics must not mask the committed task identity.
            with suppress(Exception):
                logger.warning("Cloud Tasks dispatch diagnostics failed")

    async def _get_client(self) -> "CloudTasksClient":
        """Return the Cloud Tasks client, creating it on first use.

        Returns:
            The Cloud Tasks async client.

        Raises:
            MissingDependencyError: If the ``cloud-tasks`` extra is not installed.
        """
        if self.client is None:
            try:
                tasks_v2 = import_module("google.cloud.tasks_v2")
            except ImportError as exc:
                raise MissingDependencyError(_GOOGLE_CLOUD_TASKS_PACKAGE, _CLOUD_TASKS_EXTRA) from exc
            self.client = cast("CloudTasksClient", tasks_v2.CloudTasksAsyncClient())
            self._owns_client = True
        return self.client

    async def _publish_delivery_failure(
        self,
        service: "QueueService",
        record: "QueuedTaskRecord",
        exc: "BaseException",
        *,
        operation: "_DeliveryOperation",
    ) -> "None":
        """Report a failed delivery without repeating the API's message.

        Google's error text routinely quotes the target URL and the calling
        service account, so only the phase reaches the event payload; the
        original exception stays on the log record and chained to the raise,
        which is what keeps the failure diagnosable for the operator who owns
        both.
        """
        message = operation.failure_message
        self._logger.warning(
            message,
            exc_info=(type(exc), exc, exc.__traceback__),
            extra={
                "queue_task_id": str(record.id),
                "queue_task_name": record.task_name,
                "queue_task_queue": record.queue,
                "queue_task_execution_backend": record.execution_backend,
                "queue_task_execution_profile": record.execution_profile,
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
                    message=message,
                    payload={"phase": operation.phase},
                )
            )
        except Exception:
            self._logger.warning(
                "Cloud Tasks delivery failure event publish failed",
                exc_info=True,
                extra={"queue_task_id": str(record.id)},
            )


def _record_outcome(
    service: "QueueService", record: "QueuedTaskRecord", operation: "_DeliveryOperation", outcome: "str"
) -> "None":
    """Count one operation outcome under its family's fixed label set.

    Every value is bounded: the shared labels come from the deployment's own
    configuration, and the outcome comes from this operation's vocabulary. The
    record's id and its delivery's resource name are both unique per attempt and
    so appear on neither.
    """
    service.observability_runtime.record_counter(
        operation.metric, attributes={**_queue_metric_attributes(record), operation.outcome_label: outcome}
    )


def _mark_dispatch_span_error(runtime: "QueueObservabilityRuntimeProtocol | None", span: "Any") -> "None":
    if span is not None and runtime is not None:
        try:
            runtime.set_status_error(span, _SCHEDULE.phase)
        except Exception:  # noqa: BLE001 - observability cannot replace the durable error.
            with suppress(Exception):
                logger.warning("Cloud Tasks dispatch span status failed")


def _same_attempt(
    current: "QueuedTaskRecord",
    snapshot: "QueuedTaskRecord",
    reference: "str | None",
    *,
    expected_backend: "str" = _BACKEND_NAME,
) -> "bool":
    return (
        current.id == snapshot.id
        and current.execution_backend == snapshot.execution_backend == expected_backend
        and current.retry_count == snapshot.retry_count
        and current.execution_ref == reference
        and current.status in _REPAIRABLE_STATUSES
        and (current.expires_at is None or current.expires_at > datetime.now(UTC))
    )


def _validate_schedulable(record: "QueuedTaskRecord", *, allow_any_backend: "bool" = False) -> "None":
    """Refuse a record Cloud Tasks would reject or silently never run.

    The enqueue path already checks both of these, but a recurrence computes its
    next run long afterwards, so the horizon has to be re-checked where the
    delivery is actually created.

    Raises:
        QueueConfigurationError: If the record names another backend or is due
            beyond the Cloud Tasks scheduling horizon.
    """
    if not allow_any_backend and record.execution_backend != _BACKEND_NAME:
        msg = (
            f"Task {record.id} names execution_backend={record.execution_backend!r}, which no worker "
            f"polls on a Cloud Tasks queue; it would never run."
        )
        raise QueueConfigurationError(msg)
    if record.scheduled_at is not None and record.scheduled_at > datetime.now(UTC) + (CLOUD_TASKS_MAX_SCHEDULE_HORIZON):
        msg = (
            f"Task {record.id} is scheduled beyond the "
            f"{CLOUD_TASKS_MAX_SCHEDULE_HORIZON.days}-day Cloud Tasks horizon; "
            f"the create call would be refused."
        )
        raise QueueConfigurationError(msg)


def _delivery_name(config: "CloudTasksExecutionConfig", record: "QueuedTaskRecord") -> "str":
    """Build a fresh full resource name for this record's current attempt.

    The random suffix keeps names unguessable and sidesteps the tombstone Cloud
    Tasks keeps for a completed or deleted task id.

    Returns:
        The full Cloud Tasks resource name.
    """
    return f"{_delivery_name_prefix(config, record)}{uuid4().hex}"


def _delivery_name_prefix(config: "CloudTasksExecutionConfig", record: "QueuedTaskRecord") -> "str":
    delivery_name_prefix = config.delivery_name_prefix or "lq-"
    return f"{config.queue_path}/tasks/{delivery_name_prefix}{record.id.hex}-r{record.retry_count}-"


def _is_current_delivery_name(name: "str", config: "CloudTasksExecutionConfig", record: "QueuedTaskRecord") -> "bool":
    """Whether a persisted name belongs to this record's current attempt.

    Returns:
        True when the name can be reused instead of creating a second delivery.
    """
    return name.startswith(_delivery_name_prefix(config, record))


def _create_task_request(
    config: "CloudTasksExecutionConfig", record: "QueuedTaskRecord", task_name: "str"
) -> "dict[str, Any]":
    """Build the CreateTask request for one delivery.

    Plain data throughout: the Google client converts the mapping itself, so
    nothing here imports ``google-cloud-tasks``. Only the record id crosses the
    transport -- the consumer re-reads everything else from storage.

    Returns:
        The Cloud Tasks CreateTask request.
    """
    task: "dict[str, Any]" = {
        "name": task_name,
        "dispatch_deadline": timedelta(seconds=config.dispatch_deadline),
        "http_request": {
            "http_method": "POST",
            "url": config.target_url,
            "headers": {"Content-Type": "application/json"},
            "body": encode_json({"version": CLOUD_TASKS_PROTOCOL_VERSION, "task_id": str(record.id)}),
            "oidc_token": {"service_account_email": config.service_account_email, "audience": config.audience},
        },
    }
    if record.scheduled_at is not None:
        task["schedule_time"] = record.scheduled_at
    return {"parent": config.queue_path, "task": task}


def _is_already_exists(exc: "BaseException") -> "bool":
    """Whether an API error reports the named task as already present.

    Matched structurally so the check works against an injected fake and does not
    drag ``google.api_core`` into the import graph.

    Returns:
        True for an already-exists error.
    """
    return exc.__class__.__name__ == "AlreadyExists" or getattr(exc, "code", None) == _HTTP_CONFLICT


def _is_not_found(exc: "BaseException") -> "bool":
    """Whether an API error reports the named task as absent.

    Returns:
        True for a not-found error.
    """
    return exc.__class__.__name__ == "NotFound" or getattr(exc, "code", None) == _HTTP_NOT_FOUND
