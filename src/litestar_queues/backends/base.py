"""Abstract queue storage backend contract and retry/heartbeat helper functions."""

import asyncio
import logging
import math
import random
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Protocol, Self, cast, get_args, runtime_checkable
from uuid import uuid4

from litestar_queues.config import STALE_REQUEUE_PRIORITY, queue_backend_name
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import (
    HeartbeatTouchResult,
    QueueBackendCapabilities,
    QueueStatistics,
    StaleTaskRecoveryResult,
    TaskStatus,
)
from litestar_queues.namespace import QueueNamespace

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping
    from types import TracebackType
    from typing import Literal
    from uuid import UUID

    from litestar_queues.config import QueueConfig, StaleRequeuePriority
    from litestar_queues.events import EventHistoryConfig, QueueEventLog
    from litestar_queues.models import HeartbeatTouch, QueuedTaskRecord, TaskListPage, TaskRequest, TaskReservation
    from litestar_queues.observability import QueueObservabilityRuntimeProtocol

__all__ = (
    "EXTERNAL_DISPATCH_RESERVATION_PREFIX",
    "STALE_REQUEUE_PRIORITY",
    "VALID_TASK_STATUSES",
    "BaseQueueBackend",
    "DispatchRepairCandidates",
    "ThreadedHeartbeater",
    "attempts_consumed",
    "interruption_count",
    "is_dispatch_reservation_stale",
    "is_external_dispatch_reservation",
    "normalize_task_list_query",
    "normalize_task_statuses",
    "retry_schedule",
    "validate_task_list_pagination",
)

EXTERNAL_DISPATCH_RESERVATION_PREFIX = "__litestar_queues_dispatching__:"
NEXT_DUE_LOOKBACK_SECONDS = 1.0
STALE_HEARTBEAT_ERROR = "Task heartbeat stale"
VALID_TASK_STATUSES: "frozenset[str]" = frozenset(get_args(TaskStatus))
_RANDOM = random.SystemRandom()


@dataclass(frozen=True, slots=True)
class DispatchRepairCandidates:
    """A bounded page of scheduled deliveries to inspect.

    `examined` includes selected records that became ineligible before they
    could be returned. `limit_reached` signals a full allowance, not a known
    backlog size, so callers need not count or scan the remaining records.
    """

    records: "tuple[QueuedTaskRecord, ...]" = ()
    """Eligible candidate task records selected and stamped for repair inspection."""

    examined: "int" = 0
    """Total number of candidate rows scanned against the repair allowance."""

    limit_reached: "bool" = False
    """Whether the candidate scan consumed the full caller limit."""


def coerce_task_status(value: "Any", *, source: "str") -> "TaskStatus":
    """Validate and narrow a raw storage status value to ``TaskStatus``.

    Raises:
        ValueError: If ``value`` is not a recognized task status.
    """
    status = str(value)
    if status not in VALID_TASK_STATUSES:
        msg = f"Unknown queued task status from {source}: {status!r}"
        raise ValueError(msg)
    return cast("TaskStatus", status)


def interruption_count(record: "QueuedTaskRecord") -> "int":
    """Return how many times an attempt has been interrupted by a shutdown.

    Returns:
        The recorded interruption count, or ``0`` when it is absent or unusable.
    """
    value = record.metadata.get("interruptions")
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return 0
    if isinstance(value, float) and not math.isfinite(value):
        return 0
    if isinstance(value, Decimal) and not value.is_finite():
        return 0
    count = int(value)
    return max(0, count)


def attempts_consumed(record: "QueuedTaskRecord") -> "int":
    """Return the retry attempts a record has actually consumed.

    An interruption bumps ``retry_count`` so the old owner's fences can never
    settle the reclaimed attempt, but it is not a failed attempt: it must not
    spend the record's retry budget.

    Returns:
        ``retry_count`` less the recorded interruptions, clamped at ``0``.
    """
    return max(0, record.retry_count - interruption_count(record))


def retry_schedule(record: "QueuedTaskRecord", *, now: "datetime | None" = None) -> "tuple[datetime, datetime | None]":
    """Return refreshed queue and optional due timestamps for a retry.

    Reads ``record.metadata["retry_backoff"]`` with optional ``initial_delay``
    (default ``0.0``), ``multiplier`` (default ``1.0``), ``max_delay`` (default
    ``None``), and ``jitter`` (default ``0.0``). When ``multiplier ** attempts``
    overflows, the delay clamps to ``float(max_delay)`` if ``max_delay`` is set
    and re-raises ``OverflowError`` otherwise.

    When ``jitter`` is finite and greater than ``0``, adds random additive
    seconds drawn uniformly from ``[0, jitter]`` via ``random.SystemRandom()``.
    When ``jitter`` is absent, ``0``, negative, non-numeric, or non-finite, no
    random draw occurs. If ``max_delay`` is set, the combined delay (base delay
    plus jitter) is capped at ``float(max_delay)``.

    Returns:
        A ``(queued_at, retry_at)`` pair where ``retry_at`` is ``None`` when
        the computed delay is not positive.
    """
    queued_at = now or datetime.now(UTC)
    value = record.metadata.get("retry_backoff")
    if not isinstance(value, dict):
        return queued_at, None
    raw_initial = value.get("initial_delay", 0.0)
    raw_multiplier = value.get("multiplier", 1.0)
    max_delay = value.get("max_delay")
    attempts = attempts_consumed(record)
    try:
        initial_delay = float(raw_initial)
        if initial_delay == 0.0:
            delay = 0.0
        else:
            multiplier = float(raw_multiplier)
            delay = float(initial_delay * (multiplier**attempts))
    except OverflowError:
        if max_delay is None:
            raise
        delay = float(max_delay)
    else:
        if not math.isfinite(delay):
            if max_delay is None:
                msg = "Retry delay overflowed to a non-finite value."
                raise OverflowError(msg)
            delay = float(max_delay)
    raw_jitter = value.get("jitter", 0.0)
    jitter = (
        float(raw_jitter) if not isinstance(raw_jitter, bool) and isinstance(raw_jitter, (int, float, Decimal)) else 0.0
    )
    if jitter > 0 and math.isfinite(jitter):
        delay += _RANDOM.uniform(0.0, jitter)
    if max_delay is not None:
        delay = min(delay, float(max_delay))
    return queued_at, queued_at + timedelta(seconds=delay) if delay > 0 else None


@runtime_checkable
class ThreadedHeartbeater(Protocol):
    """Synchronous, thread-affine heartbeat writer executed on a dedicated worker thread.

    Callers must execute all ``touch_heartbeats()`` calls and ``close()`` on the
    same heartbeat thread (except closing an unused instance whose thread never started).
    """

    def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        """Refresh heartbeats synchronously for active running task attempts."""
        ...

    def close(self) -> "None":
        """Release any thread-affine resources owned by this heartbeater."""
        ...


class BaseQueueBackend:
    """Base class for queue persistence backends."""

    __slots__ = ("_logger", "_transport_observability_runtime", "config")

    def __init__(self, config: "QueueConfig | None" = None) -> "None":
        """Initialize the queue backend."""
        self.config = config
        self._transport_observability_runtime: "QueueObservabilityRuntimeProtocol | None" = None
        names = config.names if config is not None else QueueNamespace()
        self._logger = logging.getLogger(names.logger("backends", type(self).__name__))

    def _set_transport_observability_runtime(self, runtime: "QueueObservabilityRuntimeProtocol | None") -> "None":
        """Attach the package runtime used for backend-owned transport metrics."""
        self._transport_observability_runtime = runtime

    def _set_package_observability_enabled(self, enabled: "bool") -> "None":
        """Configure whether package observability replaces backend-native telemetry."""

    def _set_sqlcommenter_enabled(self, enabled: "bool") -> "None":
        """Configure whether SQLCommenter attribution is attached to backend statements."""

    def _transport_metric_attributes(self) -> "dict[str, str]":
        backend = queue_backend_name(self.config.queue_backend) if self.config is not None else "custom"
        return {"queue.backend": backend, "queue.transport": self.capabilities.wakeup_backend or "polling"}

    def _record_enqueue_batch(self, size: "int") -> "None":
        runtime = self._transport_observability_runtime
        if runtime is None:
            return
        attributes = self._transport_metric_attributes()
        runtime.record_histogram(
            "litestar_queues.enqueue.batch.size",
            size,
            unit="records",
            attributes={"queue.backend": attributes["queue.backend"], "queue.operation": "enqueue_many"},
        )

    def _record_wakeup_emitted(self) -> "None":
        runtime = self._transport_observability_runtime
        if runtime is None or not self.capabilities.supports_worker_wakeups:
            return
        runtime.record_counter("litestar_queues.wakeup.emitted", attributes=self._transport_metric_attributes())

    def _record_wakeup_coalesced(self, count: "int") -> "None":
        runtime = self._transport_observability_runtime
        if runtime is None or count <= 0 or not self.capabilities.supports_worker_wakeups:
            return
        runtime.record_counter(
            "litestar_queues.wakeup.coalesced", count, attributes=self._transport_metric_attributes()
        )

    def _stale_requeue_priority_policy(self) -> "StaleRequeuePriority":
        """Return the configured stale-recovery priority policy.

        Returns:
            The owning config's policy, or the package default when a backend
            was built without a config.
        """
        return self.config.stale_requeue_priority if self.config is not None else STALE_REQUEUE_PRIORITY

    @property
    def capabilities(self) -> "QueueBackendCapabilities":
        """Backend behavior capabilities."""
        return QueueBackendCapabilities()

    async def open(self) -> "bool":
        """Open queue resources.

        Returns:
            True when resources are ready.
        """
        return True

    async def close(self) -> "None":
        """Close queue resources."""

    def get_event_log(self, config: "EventHistoryConfig") -> "QueueEventLog | None":
        """Return a backend-owned queue event history implementation, if supported."""
        return None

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
        """Persist a queued task.

        When ``id`` is provided the persisted record uses it instead of a freshly
        generated identifier; the service pre-generates it for
        ``unique_until="forever"`` enqueues so the identity reservation and the
        executable record share one id.
        """
        raise NotImplementedError

    async def enqueue_many(self, requests: "Sequence[TaskRequest]") -> "list[QueuedTaskRecord]":
        """Persist multiple queued tasks, returning records in input order.

        The default implementation issues one `enqueue()` per request, which
        preserves per-key deduplication and ordering. Backends with a native
        bulk path (e.g. SQLSpec COPY/Arrow/`execute_many`) override this for
        throughput while keeping the same semantics.

        Returns:
            Queue task records in the same order as `requests`.
        """
        records = [
            await self.enqueue(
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
            )
            for request in requests
        ]
        await self.notify_new_tasks(records)
        self._record_enqueue_batch(len(requests))
        return records

    async def get_task(self, task_id: "UUID") -> "QueuedTaskRecord | None":
        """Return a queued task by ID."""
        raise NotImplementedError

    async def get_task_by_key(self, key: "str") -> "QueuedTaskRecord | None":
        """Return a queued task by deduplication key."""
        raise NotImplementedError

    async def get_tasks(self, task_ids: "Sequence[UUID]") -> "list[QueuedTaskRecord]":
        """Return existing records for the supplied identifiers."""
        records = await asyncio.gather(*(self.get_task(task_id) for task_id in task_ids))
        return [record for record in records if record is not None]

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
        """Return a paginated slice of task records matching optional filters.

        Raises:
            NotImplementedError: Always; every concrete backend must implement this.
        """
        del status, queue, task_name, key, limit, offset
        raise NotImplementedError

    async def notify_worker_control(self, worker_id: "str | None") -> "None":
        """Publish a best-effort worker-control hint.

        ``worker_id`` is the record's persisted owner, or ``None`` when the
        record was cancelled before any worker claimed it. It travels for
        observability only: the control channel is shared and every subscribed
        worker reconciles its own running tasks against durable status on
        receipt.

        Worker-control hints are lossy: durable status remains authoritative,
        and a dropped hint costs cancellation latency, never correctness.
        """

    async def wait_for_worker_control(self, *, worker_id: "str", timeout: "float | None" = None) -> "bool":
        """Wait for a best-effort worker-control hint.

        Mirrors `wait_for_wakeups()`: polling-only backends inherit this
        sleep-and-report-nothing default and stay pure-poll.

        Returns:
            True when a control hint was observed.
        """
        del worker_id
        if timeout is not None:
            await asyncio.sleep(timeout)
        return False

    async def assign_worker(
        self, task_id: "UUID", *, worker_id: "str", expected_retry_count: "int"
    ) -> "QueuedTaskRecord | None":
        """Persist the owner of a running retry generation.

        The write is fenced on ``status='running' AND retry_count = expected``
        so a worker can never claim ownership of a generation it lost.

        Args:
            task_id: Queue record identifier.
            worker_id: Identity to persist as the record owner.
            expected_retry_count: Retry generation the caller believes it owns.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def list_pending(
        self, *, limit: "int" = 1, queue: "str | None" = None, execution_backend: "str | None" = None
    ) -> "list[QueuedTaskRecord]":
        """Return due pending or scheduled tasks ordered for execution."""
        raise NotImplementedError

    async def claim_task(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Atomically claim a pending task."""
        raise NotImplementedError

    async def claim_task_with_expired(
        self, task_id: "UUID", *, expected_retry_count: "int | None" = None, expected_execution_ref: "str | None" = None
    ) -> "tuple[QueuedTaskRecord | None, QueuedTaskRecord | None]":
        """Claim one task and report when this call expires that task.

        Returns:
            The claimed record and the expired record, at most one of which is set.
        """
        expired = await self.expire_overdue()
        claimed = await self.claim_task(
            task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
        )
        expired.extend(await self.expire_overdue())
        expired_record = next((record for record in expired if record.id == task_id), None)
        return claimed, expired_record

    async def claim_next(
        self, *, queues: "tuple[str, ...]" = (), execution_backend: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Claim the next due task across the requested queues.

        An empty ``queues`` tuple claims across all queues.

        Returns:
            The claimed task record, if one was available.
        """
        for queue in queues or (None,):
            records = await self.list_pending(limit=1, queue=queue, execution_backend=execution_backend)
            if not records:
                continue
            claimed = await self.claim_task(records[0].id)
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
        """Claim up to `limit` due tasks across the requested queues.

        An empty `queues` tuple claims across all queues. Backends with a
        native batch-claim primitive override this method; the fallback here
        preserves `claim_next()` semantics for backends with only a
        single-record primitive.

        Returns:
            Claimed task records.
        """
        records: "list[QueuedTaskRecord]" = []
        remaining = dict(queue_limits or {})
        for _ in range(max(0, limit)):
            if queue_limits is not None:
                candidates: "list[QueuedTaskRecord]" = []
                if queues:
                    for queue in queues:
                        if remaining.get(queue, 1) <= 0:
                            continue
                        candidates.extend(
                            await self.list_pending(limit=limit, queue=queue, execution_backend=execution_backend)
                        )
                else:
                    candidates = await self.list_pending(
                        limit=max(1000, limit * 10), execution_backend=execution_backend
                    )
                    candidates = [record for record in candidates if remaining.get(record.queue, 1) > 0]
                candidates.sort(
                    key=lambda record: (-record.priority, record.queued_at, record.created_at, record.id.int)
                )
                claimed = None
                for candidate in candidates:
                    claimed = await self.claim_task(candidate.id)
                    if claimed is not None:
                        break
                if claimed is None:
                    break
                records.append(claimed)
                if claimed.queue in remaining:
                    remaining[claimed.queue] -= 1
                continue
            claimed = await self.claim_next(queues=queues, execution_backend=execution_backend)
            if claimed is None:
                break
            records.append(claimed)
        return records

    async def claim_many_with_expired(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> "tuple[list[QueuedTaskRecord], list[QueuedTaskRecord]]":
        """Claim records and report overdue records transitioned while claiming.

        Returns:
            Claimed records and records expired by this call.
        """
        expired = await self.expire_overdue()
        if queue_limits is None:
            claimed = await self.claim_many(limit=limit, queues=queues, execution_backend=execution_backend)
        else:
            claimed = await self.claim_many(
                limit=limit, queues=queues, execution_backend=execution_backend, queue_limits=queue_limits
            )
        expired.extend(await self.expire_overdue())
        unique = {record.id: record for record in expired}
        return claimed, list(unique.values())

    async def complete_task(
        self,
        task_id: "UUID",
        *,
        result: "Any" = None,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Mark a task as completed.

        Args:
            task_id: Queue record identifier.
            result: Task result payload.
            expected_retry_count: When provided, update only if the record is
                still running with this retry count.
            expected_execution_ref: When provided, update only if the record is
                still running with this execution reference.
        """
        raise NotImplementedError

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
        """Mark a task as failed or retry it.

        Args:
            task_id: Queue record identifier.
            error: Error message to persist.
            retry: Whether retry policy may requeue the task.
            expected_retry_count: When provided, update only if the record still
                matches this retry count.
            retry_at: Scheduled eligibility timestamp for a delayed retry.
            queued_at: Queue ordering timestamp for the new retry attempt.
            expected_execution_ref: When provided, update only if the record still
                carries this execution reference.
            expected_status: Status fence required for the transition: ``"running"``
                for claimed attempts or ``"unclaimed"`` for ``pending``/``scheduled``
                records whose external execution failed before claiming.
            clear_execution_ref: When ``True`` and the task is requeued for retry,
                atomically clear ``execution_ref`` in the same write.
        """
        raise NotImplementedError

    async def cancel_task(
        self,
        task_id: "UUID",
        *,
        include_running: "bool" = False,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "bool":
        """Cancel a task.

        Args:
            task_id: ID of the task to cancel.
            include_running: Whether to cancel a task that is currently running.
            expected_retry_count: Only cancel if the task is still on this retry generation.
            expected_execution_ref: Only cancel if the task still carries this
                execution reference.

        Returns:
            True if the task was successfully cancelled, False otherwise.
        """
        raise NotImplementedError

    async def interrupt_task(
        self, task_id: "UUID", *, expected_retry_count: "int", worker_id: "str", queued_at: "datetime"
    ) -> "QueuedTaskRecord | None":
        """Return an owned running attempt to pending after interruption.

        The write is fenced on ``status='running' AND retry_count = expected
        AND worker_id = worker_id``. It resets the record to ``pending`` with a
        fresh ``queued_at`` and clears ``scheduled_at``, ``started_at``,
        ``heartbeat_at``, ``completed_at``, ``execution_ref``, and ``worker_id``.

        Args:
            task_id: Queue record identifier.
            expected_retry_count: Retry generation the caller owns.
            worker_id: Identity that must currently own the record.
            queued_at: Requeue timestamp used for fair claim ordering.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def cancel_tasks(
        self,
        *,
        task_name: "str | None" = None,
        queue: "str | None" = None,
        kwargs: "Mapping[str, Any] | None" = None,
        metadata: "Mapping[str, Any] | None" = None,
        include_running: "bool" = False,
    ) -> "int":
        """Cancel tasks matching a domain predicate.

        Args:
            task_name: Optional task name exact match.
            queue: Optional queue exact match.
            kwargs: Optional top-level kwargs exact-match subset.
            metadata: Optional top-level metadata exact-match subset.
            include_running: When true, running records are included for
                cooperative cancellation.

        Returns:
            Number of records cancelled.
        """
        raise NotImplementedError

    async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult":
        """Update heartbeat timestamps for running tasks.

        Returns:
            The task IDs confirmed touched or missed by the backend.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def null_heartbeats(self, task_ids: "list[UUID]", *, expected_retry_count: "int | None" = None) -> "None":
        """Clear heartbeat timestamps for task IDs.

        Args:
            task_ids: Queue record identifiers.
            expected_retry_count: When provided, clear only records that still
                match this retry count.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    def open_threaded_heartbeater(self) -> "ThreadedHeartbeater":
        """Open a thread-safe synchronous heartbeater for dedicated-thread heartbeat loops.

        Raises:
            QueueConfigurationError: When the backend does not support threaded heartbeats.
        """
        msg = (
            f"Backend {type(self).__name__} does not support WorkerConfig(threaded_heartbeat=True). "
            "Use a backend with threaded heartbeat support (InMemoryQueueBackend, EphemeralQueueBackend, "
            "or SQLSpecQueueBackend) or disable threaded_heartbeat."
        )
        raise QueueConfigurationError(msg)

    async def requeue_stale_running(
        self, *, stale_after: "timedelta", limit: "int | None" = None
    ) -> "StaleTaskRecoveryResult":
        """Recover running tasks with stale heartbeats.

        Tasks requeued for a fresh attempt clear ``execution_ref`` so external
        dispatchers can schedule the retry and reconciliation does not probe
        the previous attempt's execution.

        Args:
            stale_after: Heartbeat age past which a running task is stale.
            limit: When provided, recover at most this many records ordered
                oldest-first (oldest heartbeat, then record id). ``None``
                preserves the historical unbounded behavior; bounded
                maintenance always supplies a positive limit.

        Returns:
            Summary of requeued, failed, skipped, and handler-needed records.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def expire_overdue(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Transition overdue pending or scheduled records to ``expired``.

        Returns:
            Records transitioned to ``expired``.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def acquire_worker_lock(self, name: "str", *, ttl: "timedelta") -> "bool":
        """Acquire a backend-scoped worker coordination lock.

        Fleet coordination and maintenance ownership are the same primitive, so
        this routes to `acquire_maintenance()` under a fresh token. The lock
        is never released explicitly: `ttl` bounds it so a worker that dies
        mid-pass cannot wedge the fleet, and the next holder takes over once the
        stored ownership expires.

        Returns:
            True when the caller should run the coordinated worker action.
        """
        return await self.acquire_maintenance(name, str(uuid4()), ttl=ttl)

    async def acquire_maintenance(self, name: "str", token: "str", *, ttl: "timedelta") -> "bool":
        """Acquire token-fenced distributed maintenance ownership.

        Only backends advertising ``supports_maintenance`` implement a
        real coordination record. The base raises so maintenance fails closed
        rather than silently running unfenced on a backend that cannot prevent
        overlapping runs.

        Raises:
            NotImplementedError: Always, on backends without maintenance support.
        """
        raise NotImplementedError

    async def release_maintenance(self, name: "str", token: "str") -> "bool":
        """Release maintenance ownership held under ``token``.

        Releases only when the persisted token matches ``token``, so a stale
        holder can never delete a successor's ownership record.

        Returns:
            True when ownership held under ``token`` was released.

        Raises:
            NotImplementedError: Always, on backends without maintenance support.
        """
        raise NotImplementedError

    async def set_execution_ref(
        self, task_id: "UUID", execution_backend: "str", execution_ref: "str", *, execution_profile: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Persist an external execution reference for a running task.

        Returns:
            The updated queued task record, if one exists.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def reserve_external_dispatch(
        self,
        task_id: "UUID",
        execution_backend: "str",
        reservation_ref: "str",
        *,
        execution_profile: "str | None" = None,
        expected_retry_count: "int | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Atomically reserve a due, unexpired task for external dispatch.

        The default rejects dispatch because a read-then-write fallback cannot
        protect the external side effect.
        """
        return None

    async def reserve_scheduled_execution_ref(
        self,
        task_id: "UUID",
        execution_backend: "str",
        execution_ref: "str",
        *,
        expected_retry_count: "int",
        expected_execution_ref: "str | None",
    ) -> "QueuedTaskRecord | None":
        """Atomically reserve a delivery for an unexpired pending attempt.

        Compare the backend, retry count and exact nullable reference while
        requiring pending/scheduled status. Future schedules are eligible;
        only the reference changes. No read-then-write fallback is safe.

        Returns:
            The updated record, or ``None`` when a predicate no longer holds
            or a concurrent transaction prevents reservation.

        Raises:
            NotImplementedError: If the backend does not support this fence.
        """
        raise NotImplementedError

    async def clear_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Clear an exact pending external attempt and wake dispatchers."""
        raise NotImplementedError

    async def replace_execution_ref(
        self, task_id: "UUID", expected_retry_count: "int", expected_execution_ref: "str", execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        """Atomically rotate an exact pending external attempt reference."""
        raise NotImplementedError

    async def release_external_dispatch(
        self,
        task_id: "UUID",
        reservation_ref: "str",
        execution_backend: "str",
        *,
        execution_profile: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Release a matching external-dispatch reservation."""
        return None

    async def finalize_external_dispatch(
        self,
        task_id: "UUID",
        reservation_ref: "str",
        execution_backend: "str",
        execution_ref: "str",
        *,
        execution_profile: "str | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Replace an owned dispatch reservation with its execution reference."""
        return None

    async def set_execution_backend(
        self, task_id: "UUID", execution_backend: "str", *, execution_profile: "str | None" = None
    ) -> "QueuedTaskRecord | None":
        """Persist an execution backend/profile change for a queued task.

        Returns:
            The updated queued task record, if one exists.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def list_running_external(self, *, limit: "int | None" = None) -> "list[QueuedTaskRecord]":
        """Return externally dispatched tasks with references to reconcile.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def list_dispatch_repair_candidates(
        self, execution_backend: "str", *, limit: "int"
    ) -> "DispatchRepairCandidates":
        """Select and mark a bounded, fair page of pending deliveries.

        Include pending/scheduled, unexpired records for the exact backend,
        including future schedules and NULL references. Order by the last
        dispatch check (creation time when unset), then id. Persist check times
        before returning without overwriting newer concurrent marks.

        Returns:
            Eligible records and the allowance consumed selecting them.

        Raises:
            QueueConfigurationError: If ``limit`` is negative.
            NotImplementedError: If the backend cannot perform bounded repair.
        """
        if limit < 0:
            msg = "Dispatch repair limit must be non-negative."
            raise QueueConfigurationError(msg)
        if limit == 0:
            return DispatchRepairCandidates()
        raise NotImplementedError

    async def get_statistics(self, *, queue: "str | None" = None) -> "QueueStatistics":
        """Return queue status counts.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def list_completed_by_task(
        self, task_name: "str", *, since: "datetime | None" = None, limit: "int" = 10
    ) -> "list[QueuedTaskRecord]":
        """Return recent completed records for a task name.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def cleanup_terminal(self, before: "datetime", *, limit: "int | None" = None) -> "int":
        """Delete terminal records completed before a cutoff.

        Routine terminal cleanup never touches `unique_until="forever"`
        reservations; only `reset_identity()` removes them.

        Args:
            before: Delete terminal records completed strictly before this UTC
                cutoff.
            limit: When provided, delete at most this many records ordered
                oldest-first (oldest ``completed_at``, then record id). ``None``
                preserves the historical unbounded behavior; bounded maintenance
                always supplies a positive limit.

        Returns:
            The number of deleted records.

        Raises:
            NotImplementedError: Always; every backend must answer this.
        """
        raise NotImplementedError

    async def reserve_identity(self, key: "str", *, task_id: "UUID", task_name: "str") -> "TaskReservation | None":
        """Atomically reserve a ``unique_until="forever"`` identity.

        Reservation is atomic: exactly one concurrent caller wins a given key.
        The winner receives ``None`` and owns the durable reservation; every other
        caller receives the existing owner reservation. Reservation is the only
        way a reservation is created and must run before the executable record is
        persisted so a committed forever task can never lack its reservation.

        Args:
            key: The effective identity key to reserve.
            task_id: The originating task id (shared with the executable record).
            task_name: The originating registered task name.

        Returns:
            ``None`` when this caller won the reservation; otherwise the existing
            owner reservation.
        """
        raise NotImplementedError

    async def has_identity(self, key: "str") -> "TaskReservation | None":
        """Return the reservation owning a reserved forever identity, if any."""
        raise NotImplementedError

    async def reset_identity(self, key: "str", *, expected_task_id: "UUID | None" = None) -> "bool":
        """Delete a forever identity reservation.

        This is the only reservation deletion path; routine terminal and event
        maintenance never remove reservations. When ``expected_task_id`` is
        provided, delete only when that task still owns the reservation. This
        compare-and-delete form lets enqueue recovery release its own failed
        reservation without deleting a successor created after an explicit
        reset. Omitting it preserves the explicit administrative reset behavior.

        Args:
            key: The exact effective identity key.
            expected_task_id: Optional task owner required for deletion.

        Returns:
            ``True`` when a reservation was removed.
        """
        raise NotImplementedError

    async def notify_new_task(self, record: "QueuedTaskRecord") -> "None":
        """Notify waiters that a new task is available."""

    async def notify_new_tasks(self, records: "Sequence[QueuedTaskRecord]") -> "None":
        """Emit one worker-wakeup hint for a batch of newly available tasks."""
        due = tuple(record for record in records if record.status in {"pending", "scheduled"} and record.is_due)
        if due:
            await self.notify_new_task(due[0])
            self._record_wakeup_coalesced(len(due) - 1)

    async def wait_for_wakeups(self, timeout: "float | None" = None) -> "bool":
        """Wait until backend notification arrives.

        Returns:
            True when a notification was observed.
        """
        if timeout is not None:
            await asyncio.sleep(timeout)
        return False

    async def time_until_next_due(self, *, queues: "tuple[str, ...]" = ()) -> "float | None":
        """Return seconds until the earliest not-yet-due pending/scheduled record.

        Bounds the worker's adaptive polling wait so a scheduled or retried
        task is never discovered later than its own due time: no backend has
        a push notification for "a record's scheduled time arrived," so a
        worker asleep on a long backoff wait would otherwise only notice
        after that wait elapses. The default reports ``None`` (unknown);
        concrete backends that can answer this cheaply override it. An
        unfiltered or slightly-early answer is always safe here (it can only
        wake the worker sooner than strictly necessary, never later).

        Returns:
            Seconds until the next due record across ``queues`` (all queues
            when empty), or ``None`` when there is no upcoming scheduled work
            or the backend does not support this query.
        """
        del queues
        return None

    async def wait_for_completion(self, task_id: "UUID", *, timeout: "float | None" = None) -> "bool":
        """Wait for a terminal-completion signal for one task.

        Backends that advertise ``supports_completion_events`` override this to
        subscribe to a completion channel. The default returns ``False`` so
        callers fall back to polling.

        Returns:
            True when a completion signal for ``task_id`` was observed.
        """
        return False

    async def __aenter__(self) -> "Self":
        await self.open()
        return self

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "None":
        await self.close()


def is_external_dispatch_reservation(execution_ref: "str | None") -> "bool":
    """Return whether an execution reference is a temporary dispatch lease."""
    return execution_ref is not None and execution_ref.startswith(EXTERNAL_DISPATCH_RESERVATION_PREFIX)


def is_dispatch_reservation_stale(execution_ref: "str | None") -> "bool":
    """Return whether a temporary dispatch reservation lease has elapsed.

    Non-reservation references and ``None`` return ``False``. A reservation
    whose lease deadline is missing, malformed, non-finite, or at or before
    the current wall clock returns ``True``.

    Args:
        execution_ref: Stored execution reference to inspect.

    Returns:
        ``True`` when ``execution_ref`` is a dispatch reservation whose lease
        has elapsed or cannot be parsed; ``False`` otherwise.
    """
    if not is_external_dispatch_reservation(execution_ref) or execution_ref is None:
        return False
    payload = execution_ref.removeprefix(EXTERNAL_DISPATCH_RESERVATION_PREFIX)
    deadline, separator, _ = payload.partition(":")
    if not separator:
        return True
    try:
        parsed = float(deadline)
    except ValueError:
        return True
    return not math.isfinite(parsed) or parsed <= time.time()


def validate_task_list_pagination(*, limit: "int" = 50, offset: "int" = 0) -> "tuple[int, int]":
    """Validate and return bounded ``(limit, offset)`` pagination arguments.

    Raises:
        QueueConfigurationError: When ``limit`` is not a positive integer or
            ``offset`` is not a non-negative integer.
    """
    raw_limit: "object" = limit
    if isinstance(raw_limit, bool) or not isinstance(raw_limit, int) or raw_limit < 1:
        msg = f"Task list limit must be an integer >= 1; got {limit!r}."
        raise QueueConfigurationError(msg)
    raw_offset: "object" = offset
    if isinstance(raw_offset, bool) or not isinstance(raw_offset, int) or raw_offset < 0:
        msg = f"Task list offset must be an integer >= 0; got {offset!r}."
        raise QueueConfigurationError(msg)
    return raw_limit, raw_offset


def normalize_task_statuses(status: "TaskStatus | Sequence[TaskStatus] | None") -> "tuple[TaskStatus, ...] | None":
    """Validate and normalize a single status, status sequence, or ``None``.

    Raises:
        QueueConfigurationError: When ``status`` is not ``None``, a valid
            ``TaskStatus`` string, or a sequence of valid ``TaskStatus`` strings.
    """
    raw_status: "object" = status
    if raw_status is None:
        return None
    if isinstance(raw_status, str):
        if raw_status not in VALID_TASK_STATUSES:
            msg = f"Invalid task status {raw_status!r}; expected one of {sorted(VALID_TASK_STATUSES)}."
            raise QueueConfigurationError(msg)
        return (cast("TaskStatus", raw_status),)
    if isinstance(raw_status, (bytes, bytearray, memoryview)) or not isinstance(raw_status, Sequence):
        msg = f"Task status filter must be a status string, sequence of statuses, or None; got {status!r}."
        raise QueueConfigurationError(msg)
    normalized: "list[TaskStatus]" = []
    seen: "set[str]" = set()
    for item in raw_status:
        raw_item: "object" = item
        if not isinstance(raw_item, str) or raw_item not in VALID_TASK_STATUSES:
            msg = f"Invalid task status {raw_item!r}; expected one of {sorted(VALID_TASK_STATUSES)}."
            raise QueueConfigurationError(msg)
        if raw_item not in seen:
            seen.add(raw_item)
            normalized.append(cast("TaskStatus", raw_item))
    return tuple(normalized)


def normalize_task_list_query(
    *, status: "TaskStatus | Sequence[TaskStatus] | None" = None, limit: "int" = 50, offset: "int" = 0
) -> "tuple[tuple[TaskStatus, ...] | None, int, int]":
    """Validate pagination bounds and normalize ``status`` into deduplicated status tuples or ``None``."""
    validated_limit, validated_offset = validate_task_list_pagination(limit=limit, offset=offset)
    normalized_statuses = normalize_task_statuses(status)
    return normalized_statuses, validated_limit, validated_offset


def record_matches_filters(
    record: "QueuedTaskRecord",
    *,
    statuses: "Collection[TaskStatus] | None" = None,
    task_name: "str | None" = None,
    queue: "str | None" = None,
    key: "str | None" = None,
    kwargs: "Mapping[str, Any] | None" = None,
    metadata: "Mapping[str, Any] | None" = None,
) -> "bool":
    """Return whether `record` matches all supplied status, task, queue, key, kwargs, and metadata filters."""
    if statuses is not None and record.status not in statuses:
        return False
    if task_name is not None and record.task_name != task_name:
        return False
    if queue is not None and record.queue != queue:
        return False
    if key is not None and record.key != key:
        return False
    if kwargs is not None and not _contains_items(record.kwargs, kwargs):
        return False
    return metadata is None or _contains_items(record.metadata, metadata)


def _contains_items(source: "Mapping[str, Any]", expected: "Mapping[str, Any]") -> "bool":
    return all(key in source and source[key] == value for key, value in expected.items())


def stale_requeue_error(current_error: "str | None") -> "str":
    """Return the error to retain when a stale running task is requeued."""
    return current_error or STALE_HEARTBEAT_ERROR


def stale_requeue_priority(priority: "int", policy: "StaleRequeuePriority") -> "int":
    """Return the priority a stale-recovered record re-enters the queue with.

    Returns:
        The priority resolved by ``policy``.

    Raises:
        QueueConfigurationError: If a callable policy returns a non-integer.
    """
    if callable(policy):
        resolved = policy(priority)
        if isinstance(resolved, bool) or not isinstance(resolved, int):
            msg = f"QueueConfig.stale_requeue_priority callable returned {resolved!r}; an int is required."
            raise QueueConfigurationError(msg)
        return resolved
    if policy == "preserve":
        return priority
    return min(priority, policy)


def _validate_terminal_ttl(value: "float | None", *, name: "str") -> "None":
    if value is not None and (
        isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0
    ):
        msg = f"{name} must be greater than 0 and finite."
        raise QueueConfigurationError(msg)
