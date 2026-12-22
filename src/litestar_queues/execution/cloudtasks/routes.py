"""The private HTTP route Cloud Tasks delivers each record to.

Cloud Tasks treats any non-2xx response as "deliver this again". That is why
this route answers so few statuses: every outcome the queue reached durably is
acknowledged, whether the task succeeded, failed for the last time, was
cancelled, or was a stale duplicate. None of those change if the same delivery
arrives a second time.

Retryable 503 answers are reserved for cases where redelivery repairs or
preserves the record: storage could not be reached, scheduling the next retry
failed, the record is still running after a lost claim, a matching unclaimed
record is due or within the near-due window, or a deferred Cloud Run wakeup
arrived early.

A request that cannot be authenticated or parsed is never acknowledged. That is
a deployment fault, and letting Cloud Tasks retry it is what makes it visible.
"""

import asyncio
import logging
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID  # noqa: TC003 - msgspec resolves the struct's annotations at runtime.

import msgspec
from litestar import Request, Response, post
from litestar.exceptions import ValidationException
from litestar.params import JSONBody

from litestar_queues.backends.base import EXTERNAL_DISPATCH_RESERVATION_PREFIX
from litestar_queues.consumer import _NEAR_DUE_CLAIM_WINDOW, TaskExitCode, consume_one
from litestar_queues.exceptions import QueueDispatchError
from litestar_queues.execution.cloudtasks.config import (
    CLOUD_TASKS_BACKEND_NAME,
    CLOUD_TASKS_PROTOCOL_VERSION,
    _dispatch_reservation_is_stale,
    _execution_config_from_queue_config,
    _is_cloudtasks_wakeup_ref,
    _normalize_utc,
)
from litestar_queues.execution.cloudtasks.oidc import _build_oidc_route_options

if TYPE_CHECKING:
    from litestar.handlers import HTTPRouteHandler

    from litestar_queues.config import QueueConfig
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.observability import QueueObservabilityRuntimeProtocol
    from litestar_queues.service import QueueService

__all__ = ("CloudTasksDelivery", "build_cloud_tasks_route")

_ACKNOWLEDGED = 204
_REDELIVER = 503
_TASK_NAME_HEADER = "x-cloudtasks-taskname"
_UNCLAIMED_STATUSES = frozenset({"pending", "scheduled"})
_EARLY_DELIVERY_WAIT_SECONDS = 0.5
_EARLY_DELIVERY_WAIT_JITTER_SECONDS = 0.001

_DELIVERY_METRIC = "litestar_queues.execution.delivery"
_DELIVERY_LABEL = "queue.delivery.outcome"
_DELIVERY_LABELS = {"queue.execution.backend": CLOUD_TASKS_BACKEND_NAME}
"""The only label a delivery carries besides its outcome.

The route holds an id, not a record. Labelling with the queue or task name would
mean reading storage again on the one path -- a plain success -- that currently
needs nothing, and the per-task breakdown already exists on the task execution
metrics the run itself emits.
"""

_OUTCOME_ACKNOWLEDGED = "acknowledged"
_OUTCOME_DUPLICATE = "duplicate"
_OUTCOME_RETRY_SCHEDULED = "retry_scheduled"
_OUTCOME_TRANSIENT_ERROR = "transient_error"


class CloudTasksDelivery(msgspec.Struct, forbid_unknown_fields=True, frozen=True):
    """Everything that crosses the transport for one delivery.

    Rejecting unknown fields is the point rather than strictness for its own
    sake: the record in storage is authoritative, so anything a caller adds here
    would either be ignored or, worse, believed.
    """

    version: "int"
    """Wire protocol version (`CLOUD_TASKS_PROTOCOL_VERSION`)."""

    task_id: "UUID"
    """Identifier of the authoritative task record stored in the queue backend."""


def build_cloud_tasks_route(queue_config: "QueueConfig") -> "HTTPRouteHandler":
    """Build the delivery route for a queue configured for Cloud Tasks.

    Returns:
        The route handler Cloud Tasks posts each record to.
    """
    config = _execution_config_from_queue_config(queue_config)
    max_early_wait = min(_EARLY_DELIVERY_WAIT_SECONDS, config.response_margin / 2)
    guards, route_opt = _build_oidc_route_options(
        config.guards,
        config.opt,
        verify_oidc=config.verify_oidc,
        audience=config.audience,
        service_account_email=config.service_account_email,
        queue_id=config.queue_id,
    )

    @post(
        path=config.route_path,
        guards=guards,
        opt=route_opt,
        status_code=_ACKNOWLEDGED,
        include_in_schema=False,
        summary="Cloud Tasks delivery",
    )
    async def consume_cloud_task(
        data: JSONBody[CloudTasksDelivery], request: "Request[Any, Any, Any]"
    ) -> "Response[None]":
        """Run the delivered record and answer with whether to deliver it again.

        Returns:
            An empty response carrying only the acknowledgement decision.

        Raises:
            ValidationException: If the body is not a protocol version this
                build knows how to read.
        """
        if data.version != CLOUD_TASKS_PROTOCOL_VERSION:
            msg = f"Unsupported Cloud Tasks delivery version: {data.version!r}."
            raise ValidationException(msg)
        return await _run_delivered_record(
            queue_config.get_service(request.app.state),
            data.task_id,
            delivery_task_name=request.headers.get(_TASK_NAME_HEADER),
            max_early_wait=max_early_wait,
        )

    return consume_cloud_task


async def _run_delivered_record(
    service: "QueueService", task_id: "UUID", *, delivery_task_name: "str | None" = None, max_early_wait: "float" = 0.0
) -> "Response[None]":
    """Execute one delivered record and map its outcome onto a delivery answer.

    Returns:
        An empty acknowledgement, or an empty retryable response.
    """
    runtime = service.observability_runtime
    runtime_logger = logging.getLogger(service.config.names.logger("execution", "cloudtasks", "delivery"))
    started_at = datetime.now(UTC)
    started_mono = time.monotonic()
    try:
        cloudrun_config = service.config.resolved_execution_backends().get("cloudrun")
        if cloudrun_config is not None and getattr(cloudrun_config, "deferred_scheduler", None) == "cloudtasks":
            current = await service.get_queue_backend().get_task(task_id)
            if current is not None and current.execution_backend == "cloudrun":
                return await _dispatch_cloudrun_wakeup(service, current, runtime=runtime, runtime_logger=runtime_logger)
    except Exception:
        runtime_logger.exception("Cloud Tasks delivery failed", extra={"queue_task_id": str(task_id)})
        _record_delivery(runtime, _OUTCOME_TRANSIENT_ERROR)
        return Response(content=None, status_code=_REDELIVER)

    initial = await _invoke_consume_one(service, task_id, runtime=runtime, runtime_logger=runtime_logger)
    if not isinstance(initial, TaskExitCode):
        return initial
    exit_code = initial

    if exit_code is TaskExitCode.CLAIM_LOST:
        resolved = await _resolve_claim_lost(
            service,
            task_id,
            delivery_task_name=delivery_task_name,
            started_at=started_at,
            started_mono=started_mono,
            max_early_wait=max_early_wait,
            runtime=runtime,
            runtime_logger=runtime_logger,
        )
        if not isinstance(resolved, TaskExitCode):
            return resolved
        exit_code = resolved

    try:
        outcome = await _delivery_outcome(service, task_id, exit_code)
    except Exception:  # noqa: BLE001 - naming an outcome must never revoke one.
        outcome = _OUTCOME_ACKNOWLEDGED
    _record_delivery(runtime, outcome)
    return Response(content=None, status_code=_ACKNOWLEDGED)


async def _invoke_consume_one(
    service: "QueueService",
    task_id: "UUID",
    *,
    runtime: "QueueObservabilityRuntimeProtocol",
    runtime_logger: "logging.Logger",
) -> "TaskExitCode | Response[None]":
    """Run ``consume_one`` once and map transport or storage errors to HTTP 503.

    Returns:
        The consumer exit code, or a retryable 503 response on failure.
    """
    try:
        return await consume_one(service, task_id)
    except QueueDispatchError:
        runtime_logger.warning(
            "Cloud Tasks delivery could not schedule the next attempt", extra={"queue_task_id": str(task_id)}
        )
        _record_delivery(runtime, _OUTCOME_TRANSIENT_ERROR)
        return Response(content=None, status_code=_REDELIVER)
    except Exception:
        runtime_logger.exception("Cloud Tasks delivery failed", extra={"queue_task_id": str(task_id)})
        _record_delivery(runtime, _OUTCOME_TRANSIENT_ERROR)
        return Response(content=None, status_code=_REDELIVER)


async def _load_record_after_claim_lost(
    service: "QueueService", task_id: "UUID", *, runtime_logger: "logging.Logger"
) -> "tuple[QueuedTaskRecord | None, bool]":
    """Re-read a record after ``CLAIM_LOST`` and flag lookup failures.

    Returns:
        A tuple of ``(record, lookup_failed)``.
    """
    try:
        return await service.get_task(task_id), False
    except Exception:
        runtime_logger.exception(
            "Cloud Tasks delivery could not verify task state after losing claim", extra={"queue_task_id": str(task_id)}
        )
        return None, True


async def _resolve_claim_lost(
    service: "QueueService",
    task_id: "UUID",
    *,
    delivery_task_name: "str | None",
    started_at: "datetime",
    started_mono: "float",
    max_early_wait: "float",
    runtime: "QueueObservabilityRuntimeProtocol",
    runtime_logger: "logging.Logger",
) -> "TaskExitCode | Response[None]":
    """Wait once for a brief early delivery, or decide between HTTP 503 and 204.

    Returns:
        A settled non-``CLAIM_LOST`` exit code from the retry, or the HTTP response.
    """
    current, lookup_failed = await _load_record_after_claim_lost(service, task_id, runtime_logger=runtime_logger)
    if lookup_failed:
        _record_delivery(runtime, _OUTCOME_TRANSIENT_ERROR)
        return Response(content=None, status_code=_REDELIVER)
    now = datetime.now(UTC)
    wait_seconds = _early_delivery_wait_seconds(
        current,
        delivery_task_name=delivery_task_name,
        started_at=started_at,
        elapsed=time.monotonic() - started_mono,
        max_early_wait=max_early_wait,
        now=now,
    )
    if wait_seconds is not None:
        if wait_seconds > 0.0:
            await asyncio.sleep(wait_seconds)
        retried = await _invoke_consume_one(service, task_id, runtime=runtime, runtime_logger=runtime_logger)
        if not isinstance(retried, TaskExitCode) or retried is not TaskExitCode.CLAIM_LOST:
            return retried
        current, lookup_failed = await _load_record_after_claim_lost(service, task_id, runtime_logger=runtime_logger)
        if lookup_failed:
            _record_delivery(runtime, _OUTCOME_TRANSIENT_ERROR)
            return Response(content=None, status_code=_REDELIVER)
        now = datetime.now(UTC)
    if _should_redeliver_after_claim_lost(current, delivery_task_name=delivery_task_name, now=now):
        _record_delivery(runtime, _OUTCOME_RETRY_SCHEDULED)
        return Response(content=None, status_code=_REDELIVER)
    _record_delivery(runtime, _OUTCOME_DUPLICATE)
    return Response(content=None, status_code=_ACKNOWLEDGED)


def _is_eligible_unclaimed_delivery(
    current: "QueuedTaskRecord", *, delivery_task_name: "str | None", now: "datetime"
) -> "bool":
    """Return whether an unclaimed record belongs to this Cloud Tasks delivery."""
    if current.status not in _UNCLAIMED_STATUSES:
        return False
    expires_at = _normalize_utc(current.expires_at)
    if current.execution_ref is None and expires_at is not None and expires_at <= now:
        return False
    return _delivery_matches_execution_ref(current.execution_ref, delivery_task_name)


def _delivery_matches_execution_ref(execution_ref: "str | None", delivery_task_name: "str | None") -> "bool":
    """Return whether a delivery header matches the stored Cloud Tasks resource name."""
    if execution_ref is None:
        return True
    if not _is_cloudtasks_wakeup_ref(execution_ref):
        return False
    if delivery_task_name is None:
        return True
    candidate = delivery_task_name.strip()
    if not candidate:
        return True
    return candidate == execution_ref.rpartition("/tasks/")[2]


def _early_delivery_wait_seconds(
    current: "QueuedTaskRecord | None",
    *,
    delivery_task_name: "str | None",
    started_at: "datetime",
    elapsed: "float",
    max_early_wait: "float",
    now: "datetime",
) -> "float | None":
    """Return seconds to wait before one inline reclaim, or ``None`` to skip."""
    if max_early_wait <= 0.0 or current is None:
        return None
    if not _is_eligible_unclaimed_delivery(current, delivery_task_name=delivery_task_name, now=now):
        return None
    scheduled_at = _normalize_utc(current.scheduled_at)
    if scheduled_at is None or scheduled_at <= started_at:
        return None
    remaining = max(0.0, (scheduled_at - now).total_seconds())
    sleep_for = remaining + _EARLY_DELIVERY_WAIT_JITTER_SECONDS if remaining > 0.0 else 0.0
    if elapsed + sleep_for > max_early_wait:
        return None
    return sleep_for


def _should_redeliver_after_claim_lost(
    current: "QueuedTaskRecord | None", *, delivery_task_name: "str | None", now: "datetime"
) -> "bool":
    """Return whether Cloud Tasks should retry a delivery after a lost claim."""
    if current is None:
        return False
    if current.status == "running":
        return True
    if not _is_eligible_unclaimed_delivery(current, delivery_task_name=delivery_task_name, now=now):
        return False
    scheduled_at = _normalize_utc(current.scheduled_at)
    return scheduled_at is None or scheduled_at <= now + _NEAR_DUE_CLAIM_WINDOW


async def _prepare_cloudrun_wakeup_record(
    service: "QueueService", current: "QueuedTaskRecord"
) -> "tuple[QueuedTaskRecord | None, str, int]":
    """Validate eligibility and clear any stale wakeup or dispatch ref before Cloud Run dispatch.

    Returns:
        A tuple of ``(ready_record, outcome, status_code)``. When ``ready_record``
        is ``None``, the caller should record ``outcome`` and return ``status_code``.
    """
    now = datetime.now(UTC)
    if current.is_terminal or current.status == "running":
        return None, _OUTCOME_DUPLICATE, _ACKNOWLEDGED
    expires_at = _normalize_utc(current.expires_at)
    if expires_at is not None and expires_at <= now:
        if current.execution_ref is not None:
            await _claim_wakeup_ref(service, current)
        return None, _OUTCOME_DUPLICATE, _ACKNOWLEDGED
    scheduled_at = _normalize_utc(current.scheduled_at)
    if scheduled_at is not None and scheduled_at > now:
        if current.execution_ref is not None and _is_cloudtasks_wakeup_ref(current.execution_ref):
            return None, _OUTCOME_RETRY_SCHEDULED, _REDELIVER
        return None, _OUTCOME_DUPLICATE, _ACKNOWLEDGED
    if current.execution_ref is None:
        return current, _OUTCOME_ACKNOWLEDGED, _ACKNOWLEDGED
    return await _claim_wakeup_ref(service, current)


async def _claim_wakeup_ref(
    service: "QueueService", current: "QueuedTaskRecord"
) -> "tuple[QueuedTaskRecord | None, str, int]":
    """Clear a Cloud Tasks wakeup ref or release a stale dispatch reservation.

    Returns:
        A tuple of ``(ready_record, outcome, status_code)``.
    """
    execution_ref = current.execution_ref
    if execution_ref is None:
        return current, _OUTCOME_ACKNOWLEDGED, _ACKNOWLEDGED
    queue_backend = service.get_queue_backend()
    if execution_ref.startswith(EXTERNAL_DISPATCH_RESERVATION_PREFIX):
        if not _dispatch_reservation_is_stale(execution_ref, prefix=EXTERNAL_DISPATCH_RESERVATION_PREFIX):
            return None, _OUTCOME_DUPLICATE, _ACKNOWLEDGED
        released = await queue_backend.release_external_dispatch(
            current.id, execution_ref, current.execution_backend, execution_profile=current.execution_profile
        )
        return (
            (released, _OUTCOME_ACKNOWLEDGED, _ACKNOWLEDGED)
            if released is not None
            else (None, _OUTCOME_DUPLICATE, _ACKNOWLEDGED)
        )
    if _is_cloudtasks_wakeup_ref(execution_ref):
        cleared = await queue_backend.clear_execution_ref(current.id, current.retry_count, execution_ref)
        return (
            (cleared, _OUTCOME_ACKNOWLEDGED, _ACKNOWLEDGED)
            if cleared is not None
            else (None, _OUTCOME_DUPLICATE, _ACKNOWLEDGED)
        )
    return None, _OUTCOME_DUPLICATE, _ACKNOWLEDGED


async def _dispatch_cloudrun_wakeup(
    service: "QueueService",
    current: "QueuedTaskRecord",
    *,
    runtime: "QueueObservabilityRuntimeProtocol",
    runtime_logger: "logging.Logger",
) -> "Response[None]":
    """Hand off a deferred Cloud Run wakeup delivery to Cloud Run Jobs.

    Returns:
        An empty acknowledgement when dispatched or deduplicated, or ``503``
        when redelivery is required.
    """
    ready, outcome, status_code = await _prepare_cloudrun_wakeup_record(service, current)
    if ready is None:
        _record_delivery(runtime, outcome)
        return Response(content=None, status_code=status_code)
    try:
        await service.get_execution_backend("cloudrun").dispatch(service, ready)
    except QueueDispatchError:
        runtime_logger.warning(
            "Cloud Tasks wakeup delivery could not dispatch Cloud Run job", extra={"queue_task_id": str(ready.id)}
        )
        _record_delivery(runtime, _OUTCOME_TRANSIENT_ERROR)
        return Response(content=None, status_code=_REDELIVER)
    except Exception:
        runtime_logger.exception("Cloud Tasks wakeup delivery failed", extra={"queue_task_id": str(ready.id)})
        _record_delivery(runtime, _OUTCOME_TRANSIENT_ERROR)
        return Response(content=None, status_code=_REDELIVER)
    _record_delivery(runtime, _OUTCOME_ACKNOWLEDGED)
    return Response(content=None, status_code=_ACKNOWLEDGED)


async def _delivery_outcome(service: "QueueService", task_id: "UUID", exit_code: "TaskExitCode") -> "str":
    """Name what this delivery did, for a signal an operator reads by rate.

    A queue whose deliveries are nearly all retries is not idle and not broken --
    it is paying Google twice for every unit of work -- and that is invisible if
    a retry and a settled failure count as the same thing.

    Returns:
        One of the fixed delivery outcomes.
    """
    if exit_code is TaskExitCode.CLAIM_LOST:
        return _OUTCOME_DUPLICATE
    if exit_code is not TaskExitCode.FAILURE:
        return _OUTCOME_ACKNOWLEDGED
    record = await service.get_task(task_id)
    return _OUTCOME_ACKNOWLEDGED if record is None or record.is_terminal else _OUTCOME_RETRY_SCHEDULED


def _record_delivery(runtime: "QueueObservabilityRuntimeProtocol", outcome: "str") -> "None":
    """Count one delivery under its fixed outcome vocabulary."""
    runtime.record_counter(_DELIVERY_METRIC, attributes={**_DELIVERY_LABELS, _DELIVERY_LABEL: outcome})
