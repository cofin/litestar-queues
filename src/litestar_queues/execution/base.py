"""Base execution backend contracts, delivery repair summaries, and cancellation models."""

import asyncio
import logging
import time
from contextlib import suppress
from dataclasses import dataclass
from importlib import import_module
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol, Self, TypeVar, cast
from uuid import UUID, uuid4

from litestar_queues.events.sinks import _select_lifecycle_error
from litestar_queues.exceptions import MissingDependencyError, QueueConfigurationError, QueueDispatchError
from litestar_queues.namespace import QueueNamespace

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from datetime import timedelta
    from types import TracebackType

    from litestar_queues.config import QueueConfig
    from litestar_queues.consumer import TaskExitCode
    from litestar_queues.models import QueuedTaskRecord, TaskRequest
    from litestar_queues.service import QueueService

__all__ = (
    "BaseConsumerExecutionBackend",
    "BaseExecutionBackend",
    "DispatchRepairResult",
    "ExecutionCancelResult",
    "ExecutionCancelStatus",
    "ExternalReconciliationResult",
    "resolve_execution_config",
)

_ExecutionConfigT = TypeVar("_ExecutionConfigT")
_MESSAGING_SYSTEM = "litestar_queues"
_ATTEMPT_PART_COUNT = 4
_HTTP_NOT_FOUND = 404
ATTEMPT_METADATA_KEY = "litestar_queues_attempt"


def resolve_execution_config(
    config: "QueueConfig | None", config_type: "type[_ExecutionConfigT]", *, backend_name: "str", error_message: "str"
) -> "_ExecutionConfigT":
    """Resolve a typed execution backend config from ``QueueConfig``.

    Returns:
        The resolved typed execution configuration.

    Raises:
        QueueConfigurationError: If no matching execution config is present.
    """
    if config is not None:
        if isinstance(config.execution_backend, config_type):
            return config.execution_backend
        resolved = config.resolved_execution_backends().get(backend_name)
        if isinstance(resolved, config_type):
            return resolved
    raise QueueConfigurationError(error_message)


def _import_optional_module(
    module_name: "str", *, package: "str", extra: "str", importer: "Callable[[str], Any]" = import_module
) -> "Any":
    """Import an optional dependency module or raise ``MissingDependencyError``."""
    try:
        return importer(module_name)
    except ImportError as exc:
        raise MissingDependencyError(package, extra) from exc


def _is_not_found_error(exc: "BaseException") -> "bool":
    """Return whether a provider exception represents an HTTP/gRPC 404 NotFound."""
    if exc.__class__.__name__ == "NotFound":
        return True
    for attr in ("status_code", "status", "code"):
        value = getattr(exc, attr, None)
        if isinstance(value, int) and not isinstance(value, bool) and value != 0:
            return value == _HTTP_NOT_FOUND
    return False


async def _stop_background_task(task: "asyncio.Task[Any] | None") -> "None":
    """Cancel an optional background task and await its completion without raising."""
    if task is None:
        return
    if not task.done():
        task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def _close_resources(closers: "Sequence[Callable[[], Awaitable[Any]]]") -> "None":
    """Run every async cleanup callback and re-raise the highest-priority error."""
    errors: "list[BaseException]" = []
    for close_fn in closers:
        try:
            await close_fn()
        except BaseException as exc:  # noqa: BLE001 - attempt every cleanup before re-raising.
            errors.append(exc)
    error = _select_lifecycle_error(errors)
    if error is not None:
        raise error


async def _run_repair_page(
    candidates: "Sequence[QueuedTaskRecord]",
    *,
    examined: "int",
    limit_reached: "bool",
    repair_one: "Callable[[QueuedTaskRecord], Awaitable[str]]",
) -> "DispatchRepairResult":
    """Tally repair outcomes for one bounded page of repair candidates."""
    changed = failed = 0
    unchanged = examined - len(candidates)
    for candidate in candidates:
        outcome = await repair_one(candidate)
        if outcome == "changed":
            changed += 1
        elif outcome == "failed":
            failed += 1
        else:
            unchanged += 1
    return DispatchRepairResult(
        examined=examined, changed=changed, failed=failed, unchanged=unchanged, limit_reached=limit_reached
    )


class _OwnedAsyncClient(Protocol):
    """Async client resource owned and closed by an execution backend."""

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "object":
        """Close the owned client resource."""
        ...


async def _close_owned_client(client: "object") -> "None":
    """Close an owned async context-manager client."""
    await cast("_OwnedAsyncClient", client).__aexit__(None, None, None)


def _queue_observability_attributes(operation: "str", record: "QueuedTaskRecord | TaskRequest") -> "dict[str, object]":
    """Build the span attributes for one execution-backend operation.

    Returns:
        Span attributes describing the record and the operation.
    """
    attributes: "dict[str, object]" = {
        "messaging.system": _MESSAGING_SYSTEM,
        "messaging.operation.name": operation,
        "messaging.destination.name": record.queue,
        "queue.task.name": record.task_name,
        "queue.execution.backend": record.execution_backend,
    }
    if record.execution_profile:
        attributes["queue.execution.profile"] = record.execution_profile
    return attributes


def _queue_metric_attributes(record: "QueuedTaskRecord | TaskRequest") -> "dict[str, str]":
    """Build the label set every execution-backend metric family carries.

    Shared rather than per-backend because a Prometheus collector is registered
    once per metric name and registry, label names included: a backend that adds
    or drops one key raises on the first recording instead of opening a second
    series. Every value here is bounded by the deployment's own configuration --
    queue names, task names, backend and profile selectors -- and the operation's
    outcome is the only key a caller adds.

    Returns:
        The shared metric labels for this record.
    """
    return {
        "messaging.destination.name": record.queue,
        "queue.task.name": record.task_name,
        "queue.execution.backend": record.execution_backend,
        "queue.execution.profile": record.execution_profile or "",
    }


@dataclass(frozen=True, slots=True)
class DispatchRepairResult:
    """Outcome of one bounded delivery-repair pass.

    ``examined`` is how much of the caller's budget the pass consumed, whether
    or not a candidate needed anything done, so the caller can spend what is
    left on its other work.

    Built-in Cloud Tasks and broker repair partition ``examined`` into
    ``changed``, ``failed`` and ``unchanged``. Legacy backends may populate
    only the first two original fields; their unchanged counts are not inferred.
    A full selection allowance sets ``limit_reached`` conservatively: more work
    may remain, but no backlog count is performed.
    """

    examined: "int" = 0
    """Number of candidate records inspected within the repair budget."""

    changed: "int" = 0
    """Number of candidate records whose external delivery was created or updated."""

    failed: "int" = 0
    """Number of candidate records whose external delivery repair attempt failed."""

    unchanged: "int" = 0
    """Number of candidate records that required no external delivery change."""

    limit_reached: "bool" = False
    """Whether the candidate scan hit the caller's examination limit."""


@dataclass(frozen=True, slots=True)
class ExternalReconciliationResult:
    """Repair evidence and completed reconciliation under one shared budget."""

    repair: "DispatchRepairResult"
    """Delivery-repair summary produced before or during external reconciliation."""

    reconciled: "int" = 0
    """Number of external records reconciled (terminal transitions and requeued retries)."""

    @property
    def changed(self) -> "int":
        """Total records repaired or reconciled."""
        return self.repair.changed + self.reconciled


ExecutionCancelStatus = Literal["accepted", "already_cancelled", "retryable", "unsupported"]


@dataclass(frozen=True, slots=True)
class ExecutionCancelResult:
    """Outcome of one provider-level cancellation attempt.

    `detail` carries the provider's own words for the log line and the
    lifecycle event; it is never parsed.
    """

    status: "ExecutionCancelStatus"
    """Provider cancellation status (`"accepted"`, `"already_cancelled"`, `"retryable"`, or `"unsupported"`)."""

    detail: "str | None" = None
    """Optional unparsed diagnostic message returned by the external provider."""

    @property
    def permits_durable_cancel(self) -> "bool":
        """Whether this outcome may win the durable transition to cancelled.

        Only a control plane that exists and refused blocks the write. A
        transport with no control plane cannot strand anything, because the
        dispatch-by-id claim fence makes an in-flight delivery a no-op.

        Returns:
            True unless the provider refused a cancellation it could have made.
        """
        return self.status != "retryable"

    @classmethod
    def accepted(cls, detail: "str | None" = None) -> "Self":
        """Return an accepted cancellation result.

        Returns:
            A result whose status is ``accepted``.
        """
        return cls(status="accepted", detail=detail)

    @classmethod
    def already_cancelled(cls, detail: "str | None" = None) -> "Self":
        """Return an idempotent already-cancelled result.

        Returns:
            A result whose status is ``already_cancelled``.
        """
        return cls(status="already_cancelled", detail=detail)

    @classmethod
    def retryable(cls, detail: "str | None" = None) -> "Self":
        """Return a transient or rejected cancellation result.

        Returns:
            A result whose status is ``retryable``.
        """
        return cls(status="retryable", detail=detail)

    @classmethod
    def unsupported(cls, detail: "str | None" = None) -> "Self":
        """Return a result for a transport with no cancellation control plane.

        Returns:
            A result whose status is ``unsupported``.
        """
        return cls(status="unsupported", detail=detail)


class BaseExecutionBackend:
    """Base class for queue execution backends."""

    __slots__ = ("_logger", "config")

    def __init__(self, config: "QueueConfig | None" = None) -> "None":
        """Initialize the execution backend."""
        self.config = config
        names = config.names if config is not None else QueueNamespace()
        self._logger = logging.getLogger(names.logger("execution", type(self).__name__))

    @property
    def is_external(self) -> "bool":
        """Whether this backend dispatches records to another process."""
        return False

    @property
    def schedules_on_enqueue(self) -> "bool":
        """Whether the backend schedules a persisted record without a Worker.

        Deliberately separate from `is_external`. Cloud Run Jobs and the
        broker backends are external but still rely on a worker loop noticing a
        pending record; only a managed transport that accepts the record itself
        answers true here.
        """
        return False

    @property
    def max_schedule_horizon(self) -> "timedelta | None":
        """How far ahead this backend will hold a scheduled delivery.

        ``None`` means unbounded, which is every backend that keeps due records
        in the queue store. A managed transport that takes ownership of the
        record has its own ceiling, and a schedule past it is not a call that
        fails once -- it is a recurrence that can never run.
        """
        return None

    async def schedule(self, service: "QueueService", record: "QueuedTaskRecord") -> "str | None":
        """Schedule one already-persisted record for external delivery.

        Returns:
            The external delivery reference, if one was created.
        """
        return await self.dispatch(service, record)

    async def repair(self, service: "QueueService", *, limit: "int") -> "DispatchRepairResult":
        """Recreate deliveries this backend owns that its transport no longer holds.

        A no-op for every backend whose records are found by polling: nothing
        can go missing from a store the worker reads directly. Only a managed
        transport that took ownership of the record can lose it silently.

        Args:
            service: The queue service whose records to repair.
            limit: Ceiling on how many records one pass may examine. Bounded
                maintenance is the only caller, and it always passes a positive
                budget it needs back.

        Returns:
            An empty result.
        """
        return DispatchRepairResult()

    async def open(self) -> "bool":
        """Open execution resources.

        Returns:
            True when resources are ready.
        """
        return True

    async def close(self) -> "None":
        """Close execution resources."""

    async def execute(
        self, service: "QueueService", record: "QueuedTaskRecord", *, worker_id: "str | None" = None
    ) -> "QueuedTaskRecord":
        """Execute a queue record."""
        raise NotImplementedError

    async def dispatch(self, service: "QueueService", record: "QueuedTaskRecord") -> "str | None":
        """Dispatch a queue record to an external executor.

        Returns:
            The external execution reference, if one was created.
        """
        await self.execute(service, record)
        return record.execution_ref

    async def reconcile(self, service: "QueueService", record: "QueuedTaskRecord") -> "QueuedTaskRecord | None":
        """Reconcile an externally running queue record.

        Returns:
            The updated record when reconciliation changes state.
        """
        return None

    async def cancel_execution(self, service: "QueueService", record: "QueuedTaskRecord") -> "ExecutionCancelResult":
        """Cancel the provider resource backing one external attempt.

        Called before any durable transition to ``cancelled`` for a record whose
        ``execution_ref`` names a live provider resource. Implementations must
        contain their client's exceptions and answer with a result: a not-found
        resource is ``already_cancelled``, anything transient or refused is
        ``retryable``. Raising is reserved for programming errors.

        Returns:
            ``unsupported`` for a transport with no cancellation control plane.
        """
        del service, record
        return ExecutionCancelResult.unsupported()

    async def __aenter__(self) -> "Self":
        await self.open()
        return self

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "None":
        await self.close()


class BaseConsumerExecutionBackend(BaseExecutionBackend):
    """Base for external backends that continuously receive broker deliveries."""

    __slots__ = ()

    backend_name: "ClassVar[str]" = ""
    """Registered execution backend identifier used for attempts, repair filtering, and metrics."""

    @property
    def is_external(self) -> "bool":
        """Whether this backend dispatches records to an external broker consumer."""
        return True

    @property
    def _dispatch_stale_after(self) -> "float":
        """Age in seconds after which a reserved attempt can be rotated and republished."""
        raise NotImplementedError

    async def dispatch(self, service: "QueueService", record: "QueuedTaskRecord") -> "str | None":
        """Reserve external dispatch and publish the task ID with uniform tracing and metrics.

        Returns:
            The attempt reference when published, or ``None`` when skipped.
        """
        runtime = service.observability_runtime
        attributes = _queue_observability_attributes("dispatch", record)
        attributes["messaging.message.id"] = str(record.id)
        span = runtime.start_span("litestar_queues.dispatch", kind="producer", attributes=attributes)
        attempt_ref = self._new_attempt(record.retry_count)
        try:
            reserved = await service.get_queue_backend().reserve_external_dispatch(
                record.id,
                self.backend_name,
                attempt_ref,
                execution_profile=record.execution_profile,
                expected_retry_count=record.retry_count,
            )
            if reserved is None:
                self._record_metric(service, record, "dispatch", "skipped")
                return None
            await self._send(service, reserved, attempt_ref)
            self._record_metric(service, reserved, "dispatch", "dispatched")
        except asyncio.CancelledError:
            self._record_metric(service, record, "dispatch", "cancelled")
            raise
        except Exception:
            runtime.set_status_error(span, f"{self.backend_name}.dispatch_failed")
            self._record_metric(service, record, "dispatch", "error")
            raise
        else:
            return attempt_ref
        finally:
            runtime.end_span(span)

    async def _run_publish(
        self,
        service: "QueueService",
        record: "QueuedTaskRecord",
        attempt_ref: "str",
        publish_coro: "Awaitable[Any]",
        *,
        is_definitive: "Callable[[BaseException], bool]",
        label: "str",
    ) -> "Any":
        """Execute a broker publish, clearing the reservation only on definitive rejections.

        Raises:
            QueueDispatchError: When the broker outcome is ambiguous.
        """
        try:
            return await publish_coro
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if is_definitive(exc):
                with suppress(Exception):
                    await service.get_queue_backend().clear_execution_ref(record.id, record.retry_count, attempt_ref)
                raise
            msg = f"{label} dispatch outcome is unknown"
            raise QueueDispatchError(msg, task_id=record.id, committed=True) from exc

    def _parse_attempt_delivery(
        self, raw_id: "bytes | str | None", raw_attempt: "object"
    ) -> "tuple[UUID, int, str] | None":
        """Decode a broker task ID and attempt header into ``(task_id, retry_count, attempt)``."""
        attempt = raw_attempt
        if isinstance(attempt, bytes):
            try:
                attempt = attempt.decode()
            except UnicodeDecodeError:
                return None
        parsed = self._parse_attempt(attempt)
        if parsed is None or not isinstance(attempt, str):
            return None
        try:
            raw_text = raw_id.decode() if isinstance(raw_id, bytes) else raw_id
            task_id = UUID(raw_text) if isinstance(raw_text, str) else None
        except (ValueError, UnicodeDecodeError, AttributeError):
            task_id = None
        if task_id is None:
            return None
        retry_count, _attempt_ms = parsed
        return task_id, retry_count, attempt

    async def _finalize_failure_outcome(
        self,
        service: "QueueService",
        task_id: "UUID",
        *,
        attempt: "str",
        outcome: "TaskExitCode",
        record_metric: "bool" = False,
    ) -> "bool":
        """Clear the external ref when a failed task was rescheduled for retry.

        Returns:
            ``True`` when the caller may acknowledge/delete the broker message,
            or ``False`` when the broker should redeliver.
        """
        if outcome.name != "FAILURE":
            return True
        latest = await service.get_task(task_id)
        if latest is None:
            return False
        if not latest.is_terminal:
            cleared = await service.get_queue_backend().clear_execution_ref(task_id, latest.retry_count, attempt)
            if cleared is None:
                if record_metric:
                    self._record_delivery_metric(service, "retry_clear_lost")
                return False
        return True

    async def execute(
        self, service: "QueueService", record: "QueuedTaskRecord", *, worker_id: "str | None" = None
    ) -> "QueuedTaskRecord":
        """Dispatch a record and return its latest persisted state."""
        del worker_id
        await self.dispatch(service, record)
        return await service.get_queue_backend().get_task(record.id) or record

    async def repair(self, service: "QueueService", *, limit: "int") -> "DispatchRepairResult":
        """Rotate stale dispatch reservations owned by this backend and republish their task IDs.

        Args:
            service: The queue service whose records to repair.
            limit: Maximum number of records fetched from ``list_running_external``.

        Returns:
            Counts partitioned across ``changed``, ``failed``, and ``unchanged``
            for records belonging to this backend.
        """
        if limit <= 0 or not self.backend_name:
            return DispatchRepairResult()
        records = await service.get_queue_backend().list_running_external(limit=limit)
        candidates = [record for record in records if record.execution_backend == self.backend_name]
        examined = len(candidates)
        changed = failed = unchanged = 0
        now_ms = int(time.time() * 1000)
        stale_ms = self._dispatch_stale_after * 1000
        for record in candidates:
            old_ref = record.execution_ref
            parsed = self._parse_attempt(old_ref)
            if old_ref is None or parsed is None:
                unchanged += 1
                continue
            attempt_retry, attempt_ms = parsed
            if attempt_retry == record.retry_count and now_ms - attempt_ms < stale_ms:
                unchanged += 1
                continue
            new_ref = self._new_attempt(record.retry_count)
            rotated = await service.get_queue_backend().replace_execution_ref(
                record.id, record.retry_count, old_ref, new_ref
            )
            if rotated is None:
                unchanged += 1
                continue
            try:
                await self._send(service, rotated, new_ref)
            except asyncio.CancelledError:
                raise
            except Exception:
                self._logger.warning(
                    "%s delivery repair failed",
                    self.backend_name,
                    exc_info=True,
                    extra={"queue_task_id": str(record.id), "queue_task_queue": record.queue},
                )
                self._record_metric(service, rotated, "repair", "error")
                failed += 1
            else:
                self._record_metric(service, rotated, "repair", "republished")
                changed += 1
        return DispatchRepairResult(
            examined=examined, changed=changed, failed=failed, unchanged=unchanged, limit_reached=len(records) >= limit
        )

    async def run_consumer(self, service: "QueueService", *, max_concurrency: "int", drain_timeout: "float") -> "None":
        """Receive and execute deliveries until cancelled."""
        raise NotImplementedError

    async def _send(self, service: "QueueService", record: "QueuedTaskRecord", attempt_ref: "str") -> "None":
        """Publish an already-reserved attempt reference to the broker."""
        raise NotImplementedError

    def _new_attempt(self, retry_count: "int") -> "str":
        """Build a timestamped, unique attempt reference for this backend."""
        return f"{self.backend_name}:{retry_count}:{int(time.time() * 1000)}:{uuid4()}"

    def _parse_attempt(self, value: "object") -> "tuple[int, int] | None":
        """Parse an attempt reference into ``(retry_count, timestamp_ms)``."""
        if not isinstance(value, str):
            return None
        parts = value.split(":")
        if len(parts) != _ATTEMPT_PART_COUNT or parts[0] != self.backend_name:
            return None
        try:
            retry_count = int(parts[1])
            timestamp = int(parts[2])
            UUID(parts[3])
        except (ValueError, TypeError):
            return None
        return (retry_count, timestamp) if retry_count >= 0 and timestamp >= 0 else None

    def _record_metric(
        self, service: "QueueService", record: "QueuedTaskRecord", operation: "str", outcome: "str"
    ) -> "None":
        """Record a dispatch or repair counter metric using the shared label set."""
        label = "queue.repair.outcome" if operation == "repair" else "queue.execution.status"
        service.observability_runtime.record_counter(
            f"litestar_queues.execution.{operation}", attributes={**_queue_metric_attributes(record), label: outcome}
        )

    def _record_delivery_metric(self, service: "QueueService", outcome: "str") -> "None":
        """Record a consumer delivery outcome counter metric."""
        service.observability_runtime.record_counter(
            "litestar_queues.execution.delivery",
            attributes={"queue.execution.backend": self.backend_name, "queue.delivery.outcome": outcome},
        )

    def _consumer_task_done(self, running: "set[asyncio.Task[None]]", completed: "asyncio.Task[None]") -> "None":
        """Remove a finished delivery task and log any unhandled exception."""
        running.discard(completed)
        if completed.cancelled():
            return
        error = completed.exception()
        if error is not None:
            self._logger.error(
                "%s delivery processing failed",
                self.backend_name or type(self).__name__,
                exc_info=(type(error), error, error.__traceback__),
            )

    async def _drain_tasks(self, running: "set[asyncio.Task[None]]", drain_timeout: "float") -> "None":
        """Wait up to ``drain_timeout`` for running tasks, cancelling survivors on timeout or re-cancellation."""
        if not running:
            return
        try:
            done, pending = await asyncio.wait(running, timeout=drain_timeout)
        except asyncio.CancelledError:
            for task in running:
                task.cancel()
            await asyncio.gather(*running, return_exceptions=True)
            raise
        for task in pending:
            task.cancel()
        await asyncio.gather(*done, *pending, return_exceptions=True)
