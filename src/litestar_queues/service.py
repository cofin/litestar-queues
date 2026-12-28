"""High-level queue service orchestrating storage, execution transports, events, and observability."""

import asyncio
import contextlib
import inspect
import logging
import sys
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from inspect import Parameter, isawaitable
from typing import TYPE_CHECKING, Any, Self, cast, get_type_hints
from uuid import uuid4

import msgspec

from litestar_queues._correlation import (
    bind_correlation_id,
    capture_correlation_id,
    preload_correlation_context,
    reset_correlation_id,
)
from litestar_queues._identity import IDENTITY_VERSION, arguments_identity, task_identity
from litestar_queues.backends.base import (
    interruption_count,
    is_external_dispatch_reservation,
    normalize_task_list_query,
    retry_schedule,
)
from litestar_queues.config import execution_backend_name, queue_backend_name
from litestar_queues.events._history_buffer import _in_event_release_callback
from litestar_queues.events.context import TaskExecutionContext, bind_task_context
from litestar_queues.events.models import QueueEvent, QueueEventActor
from litestar_queues.events.producer import QueueEventProducer
from litestar_queues.events.sinks import _call_optional_lifecycle, _raise_lifecycle_errors
from litestar_queues.exceptions import (
    JobCancelledError,
    NonRetryableError,
    QueueConfigurationError,
    QueueDispatchError,
    QueueDispatchRepairError,
)
from litestar_queues.execution.base import (
    DispatchRepairResult,
    ExecutionCancelResult,
    ExternalReconciliationResult,
    _queue_metric_attributes,
    _queue_observability_attributes,
)
from litestar_queues.models import ScheduleAssertionResult, TaskListPage, TaskRequest, _ensure_utc_datetime
from litestar_queues.task import (
    RetryBackoff,
    ScheduleConfig,
    Task,
    TaskResult,
    _coerce_interval,
    _coerce_retry_backoff,
    _is_async_callable,
    _is_finite_number,
    _run_sync_callable,
    _validate_task_timeout,
    get_scheduled_tasks,
    get_task_registry,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Sequence
    from inspect import Signature
    from types import TracebackType
    from typing import Literal
    from uuid import UUID

    from litestar_queues.backends import BaseQueueBackend
    from litestar_queues.config import ExecutionBackendConfig, QueueConfig
    from litestar_queues.events import QueueEventLog, QueueEventPublisher
    from litestar_queues.execution import BaseExecutionBackend
    from litestar_queues.models import (
        QueuedTaskRecord,
        QueueStatistics,
        StaleTaskRecoveryResult,
        TaskReservation,
        TaskStatus,
    )
    from litestar_queues.observability import QueueObservabilityRuntimeProtocol

__all__ = ("QueueService",)

_CLOUD_TASKS_BACKEND = "cloudtasks"
INTERRUPTION_LIMIT_ERROR = "Interrupted during shutdown"
_RECONCILE_INCLUDE_RESIDENT_ONLY: "ContextVar[bool]" = ContextVar(
    "litestar_queues_reconcile_resident_only", default=True
)

_LOG_LEVELS = {
    "critical": logging.CRITICAL,
    "error": logging.ERROR,
    "warning": logging.WARNING,
    "warn": logging.WARNING,
    "info": logging.INFO,
    "debug": logging.DEBUG,
}
_PER_ATTEMPT_METADATA_KEYS = frozenset({"_correlation_id", "_otel_context", "interruptions", "progress_detail"})
_UNVERIFIED_PERSISTENCE = object()
_RESOURCE_BUFFER = "buffer"
_RESOURCE_DEPENDENCY_PROVIDER = "dependency_provider"
_RESOURCE_EVENT_LOG = "event_log"
_RESOURCE_EXECUTION_BACKEND = "execution_backend"
_RESOURCE_QUEUE_BACKEND = "queue_backend"
_RESOURCE_SINK = "sink"
_RESOURCE_SYNC_EXECUTOR = "sync_executor"
_CLOSE_ORDER = (
    _RESOURCE_EXECUTION_BACKEND,
    _RESOURCE_EVENT_LOG,
    _RESOURCE_BUFFER,
    _RESOURCE_QUEUE_BACKEND,
    _RESOURCE_SINK,
    _RESOURCE_SYNC_EXECUTOR,
    _RESOURCE_DEPENDENCY_PROVIDER,
)


def _utc_now() -> "datetime":
    """Return the current UTC instant.

    One indirection so a single operation reads the clock once and boundary
    checks can be tested without racing it.

    Returns:
        The current time in UTC.
    """
    return datetime.now(UTC)


async def _release_failed_forever_reservation(
    backend: "BaseQueueBackend", key: "str", reserved_id: "UUID", *, enqueue_attempted: "bool"
) -> "None":
    """Release a confirmed-unpersisted reservation without deleting a successor."""
    persisted: "object | QueuedTaskRecord | None" = None
    if enqueue_attempted:
        persisted = _UNVERIFIED_PERSISTENCE
        with contextlib.suppress(Exception):
            persisted = await backend.get_task(reserved_id)
    if persisted is None:
        with contextlib.suppress(Exception):
            await backend.reset_identity(key, expected_task_id=reserved_id)


async def _raise_forever_identity_collision(backend: "BaseQueueBackend", key: "str", reserved_id: "UUID") -> "None":
    """Release this reservation and reject a cross-policy active-key collision."""
    with contextlib.suppress(Exception):
        await backend.reset_identity(key, expected_task_id=reserved_id)
    msg = (
        "A unique_until='forever' enqueue collided with an active task under the same effective key, "
        "but the backend returned a different task ID. The existing task was preserved and this "
        "reservation was released. Do not reuse a deduplication key across uniqueness policies."
    )
    raise QueueConfigurationError(msg)


class QueueService:
    """High-level facade for queue and execution backends."""

    __slots__ = (
        "_config",
        "_event_log",
        "_event_publisher",
        "_execution_backend",
        "_execution_backends",
        "_is_open",
        "_lifecycle_lock",
        "_logger",
        "_observability_runtime",
        "_opened_execution_backends",
        "_opened_resources",
        "_payload_signature_cache",
        "_queue_backend",
        "_resolved_execution_backends",
        "_schedule_assert_offset",
        "_sync_executor",
        "_type_hints_cache",
    )

    def __init__(
        self,
        config: "QueueConfig",
        *,
        queue_backend: "BaseQueueBackend | None" = None,
        execution_backend: "BaseExecutionBackend | None" = None,
        execution_backends: "Mapping[str, BaseExecutionBackend] | None" = None,
        event_publisher: "QueueEventPublisher | None" = None,
        observability_runtime: "QueueObservabilityRuntimeProtocol | None" = None,
    ) -> "None":
        """Initialize the queue service."""
        self._config = config
        self._logger = logging.getLogger(config.names.logger("service"))
        self._queue_backend = queue_backend
        self._execution_backend = execution_backend
        self._execution_backends: "dict[str, BaseExecutionBackend]" = {}
        self._resolved_execution_backends: "dict[str, ExecutionBackendConfig]" = config.resolved_execution_backends()
        default_name = execution_backend_name(config.execution_backend)
        if execution_backend is not None:
            self._execution_backends[default_name] = execution_backend
        if execution_backends is not None:
            raw_execution_backends: "object" = execution_backends
            if not isinstance(raw_execution_backends, Mapping):
                msg = "QueueService execution_backends must be a mapping of backend names to backend instances."
                raise QueueConfigurationError(msg)
            for name, backend in execution_backends.items():
                raw_name: "object" = name
                if not isinstance(raw_name, str) or not raw_name:
                    msg = "QueueService execution_backends keys must be non-empty strings."
                    raise QueueConfigurationError(msg)
                if name in self._execution_backends and self._execution_backends[name] is not backend:
                    msg = f"QueueService received conflicting execution backend instances for {name!r}."
                    raise QueueConfigurationError(msg)
                self._execution_backends[name] = backend
            if self._execution_backend is None and default_name in self._execution_backends:
                self._execution_backend = self._execution_backends[default_name]
        self._event_log: "QueueEventLog | None" = None
        self._event_publisher = event_publisher
        self._is_open = False
        self._lifecycle_lock = asyncio.Lock()
        self._opened_execution_backends: "tuple[BaseExecutionBackend, ...]" = ()
        self._opened_resources: "frozenset[str]" = frozenset()
        self._payload_signature_cache: "dict[tuple[str, frozenset[str]], tuple[Signature, Signature | None]]" = {}
        self._schedule_assert_offset = 0
        self._type_hints_cache: "dict[str, tuple[object, dict[str, Any]]]" = {}
        if observability_runtime is None and config.observability is not None:
            from litestar_queues.observability import create_observability_runtime

            observability_runtime = create_observability_runtime(config.observability, namespace=config.names)
        self._observability_runtime = observability_runtime
        self._sync_executor: "ThreadPoolExecutor | None" = None
        if queue_backend is not None:
            self._configure_backend_observability(queue_backend)

    @property
    def config(self) -> "QueueConfig":
        """Queue configuration."""
        return self._config

    @property
    def is_open(self) -> "bool":
        """Whether this service has finished opening and can accept work."""
        return self._is_open

    def get_queue_backend(self) -> "BaseQueueBackend":
        """Return the configured queue backend."""
        if self._queue_backend is None:
            self._queue_backend = self._config.get_queue_backend()
            self._configure_backend_observability(self._queue_backend)
        return self._queue_backend

    def _configure_backend_observability(self, backend: "BaseQueueBackend") -> "None":
        runtime = self._observability_runtime
        enabled = runtime is not None and runtime.enabled
        backend._set_transport_observability_runtime(runtime if enabled else None)  # noqa: SLF001
        backend._set_package_observability_enabled(enabled)  # noqa: SLF001
        backend._set_sqlcommenter_enabled(bool(runtime is not None and getattr(runtime, "sqlcommenter_enabled", False)))  # noqa: SLF001

    def get_execution_backend(self, name: "str | None" = None) -> "BaseExecutionBackend":
        """Return the configured execution backend for ``name`` (or the default backend)."""
        default_name = execution_backend_name(self._config.execution_backend)
        target_name = default_name if name is None else name
        if target_name == default_name and self._execution_backend is not None:
            self._execution_backends.setdefault(default_name, self._execution_backend)
            return self._execution_backend
        if target_name in self._execution_backends:
            return self._execution_backends[target_name]
        backend = self._config.get_execution_backend(target_name)
        self._execution_backends[target_name] = backend
        if target_name == default_name:
            self._execution_backend = backend
        return backend

    def get_execution_backends(self) -> "Mapping[str, BaseExecutionBackend]":
        """Return all configured execution backends keyed by backend name."""
        for name in self._resolved_execution_backends:
            self.get_execution_backend(name)
        return dict(self._execution_backends)

    def get_event_publisher(self) -> "QueueEventPublisher":
        """Return the configured event publisher."""
        if self._event_publisher is None:
            self._event_publisher = self._config.get_event_publisher()
        if self._observability_runtime is not None:
            self._event_publisher.set_observability_runtime(self._observability_runtime)
        return self._event_publisher

    def get_event_producer(self) -> "QueueEventProducer":
        """Return a producer over this service's event publisher."""
        return QueueEventProducer(self.get_event_publisher())

    def get_event_log(self) -> "QueueEventLog | None":
        """Return the backend-owned durable event history, if configured.

        History is wired during `open()` only when `events.history` is
        present; otherwise this returns `None` and history maintenance is a
        no-op.
        """
        return self._event_log

    @property
    def observability_runtime(self) -> "QueueObservabilityRuntimeProtocol":
        """Return the configured observability runtime."""
        if self._observability_runtime is None:
            from litestar_queues.observability import create_observability_runtime

            self._observability_runtime = create_observability_runtime(
                self._config.observability, namespace=self._config.names
            )
        return self._observability_runtime

    async def open(self) -> "Self":
        """Open queue and execution backends.

        If the configured task dependency provider exposes an ``open()`` method,
        it is called first. If the provider fails to open, it will not be closed.

        Returns:
            The opened service.
        """
        self._require_lifecycle_boundary()
        async with self._lifecycle_lock:
            return await self._open_resources()

    async def _open_resources(self) -> "Self":
        if self._is_open:
            return self
        opened: "list[str]" = []
        try:
            preload_correlation_context()
            provider = self._config.task_dependency_provider
            if provider is not None:
                has_open = await _call_optional_lifecycle(provider, "open")
                if has_open or callable(getattr(provider, "close", None)):
                    opened.append(_RESOURCE_DEPENDENCY_PROVIDER)
            queue_backend = self.get_queue_backend()
            opened.append(_RESOURCE_QUEUE_BACKEND)
            await queue_backend.open()
            try:
                self._configure_event_log(queue_backend)
            finally:
                if self._event_log is not None:
                    opened.append(_RESOURCE_EVENT_LOG)
            execution_backends = self.get_execution_backends()
            opened.append(_RESOURCE_EXECUTION_BACKEND)
            seen_execution_backends: "set[int]" = set()
            attempted_execution_backends: "list[BaseExecutionBackend]" = []
            try:
                for execution_backend in execution_backends.values():
                    backend_id = id(execution_backend)
                    if backend_id in seen_execution_backends:
                        continue
                    seen_execution_backends.add(backend_id)
                    attempted_execution_backends.append(execution_backend)
                    await execution_backend.open()
            finally:
                self._opened_execution_backends = tuple(attempted_execution_backends)
            event_publisher = self.get_event_publisher()
            opened.append(_RESOURCE_SINK)
            await _call_optional_lifecycle(event_publisher.sink, "open")
            opened.append(_RESOURCE_BUFFER)
            event_publisher.start_buffer()
            if self._sync_executor is None:
                self._sync_executor = ThreadPoolExecutor(
                    max_workers=self._config.sync_thread_pool_size,
                    thread_name_prefix=cast("str", self._config.sync_thread_name_prefix),
                )
                opened.append(_RESOURCE_SYNC_EXECUTOR)
        except BaseException:
            await self._teardown_resources(frozenset(opened), raise_errors=False)
            raise
        self._opened_resources = frozenset(opened)
        self._is_open = True
        return self

    async def close(self) -> "None":
        """Close queue and execution backends."""
        self._require_lifecycle_boundary()
        async with self._lifecycle_lock:
            opened = self._opened_resources
            if not self._is_open and not opened:
                return
            self._opened_resources = frozenset()
            self._is_open = False
            await self._teardown_resources(opened, raise_errors=True, include_lazy_execution=True)

    @staticmethod
    def _require_lifecycle_boundary() -> "None":
        if _in_event_release_callback():
            message = "Queue service lifecycle cannot change from an active event release callback."
            raise QueueConfigurationError(message)

    async def _teardown_resources(
        self, opened: "frozenset[str]", *, raise_errors: "bool", include_lazy_execution: "bool" = False
    ) -> "None":
        errors: "list[BaseException]" = []
        for resource in _CLOSE_ORDER:
            if resource in opened:
                await self._teardown_resource(resource, errors, include_lazy_execution=include_lazy_execution)
        if raise_errors:
            _raise_lifecycle_errors(errors, self._logger, "Queue service teardown encountered additional error")
            return
        for suppressed in errors:
            self._logger.warning(
                "Queue service rollback error suppressed",
                exc_info=(type(suppressed), suppressed, suppressed.__traceback__),
            )

    async def _close_execution_backends(
        self, errors: "list[BaseException]", *, include_lazy_execution: "bool"
    ) -> "None":
        backends_to_close = list(self._opened_execution_backends)
        self._opened_execution_backends = ()
        if include_lazy_execution:
            seen = {id(backend) for backend in backends_to_close}
            for backend in self._execution_backends.values():
                if id(backend) not in seen:
                    seen.add(id(backend))
                    backends_to_close.append(backend)
        for backend in backends_to_close:
            try:
                await backend.close()
            except BaseException as exc:
                errors.append(exc)

    async def _teardown_resource(
        self, resource: "str", errors: "list[BaseException]", *, include_lazy_execution: "bool"
    ) -> "None":
        try:
            if resource == _RESOURCE_EXECUTION_BACKEND:
                await self._close_execution_backends(errors, include_lazy_execution=include_lazy_execution)
            elif resource == _RESOURCE_EVENT_LOG and self._event_log is not None:
                event_log, self._event_log = self._event_log, None
                await event_log.aclose()
            elif resource == _RESOURCE_BUFFER and self._event_publisher is not None:
                await self._event_publisher.stop_buffer()
            elif resource == _RESOURCE_QUEUE_BACKEND and self._queue_backend is not None:
                await self._queue_backend.close()
            elif resource == _RESOURCE_SINK and self._event_publisher is not None:
                await _call_optional_lifecycle(self._event_publisher.sink, "close")
            elif resource == _RESOURCE_SYNC_EXECUTOR and self._sync_executor is not None:
                executor = self._sync_executor
                await asyncio.to_thread(executor.shutdown, wait=True, cancel_futures=True)
            elif resource == _RESOURCE_DEPENDENCY_PROVIDER:
                await _call_optional_lifecycle(self._config.task_dependency_provider, "close")
        except BaseException as exc:
            errors.append(exc)
        finally:
            if resource == _RESOURCE_SYNC_EXECUTOR:
                self._sync_executor = None

    def _configure_event_log(self, queue_backend: "BaseQueueBackend") -> "None":
        event_log_config = self._config.events.history if self._config.events is not None else None
        if event_log_config is None:
            return
        event_log = queue_backend.get_event_log(event_log_config)
        if event_log is None:
            msg = (
                f"{type(queue_backend).__name__} does not support backend-managed queue event history; "
                "disable EventHistoryConfig or use a backend that supports durable event history."
            )
            raise QueueConfigurationError(msg)
        self._event_log = event_log
        self.get_event_publisher().set_event_log(event_log)

    async def __aenter__(self) -> "Self":
        await self.open()
        return self

    async def __aexit__(
        self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
    ) -> "None":
        await self.close()

    async def enqueue(
        self,
        task: "str | Task[Any, Any]",
        *args: "Any",
        scheduled_at: "datetime | None" = None,
        run_after: "float | timedelta | None" = None,
        expires_in: "float | timedelta | None" = None,
        expires_at: "datetime | None" = None,
        key: "str | None" = None,
        queue: "str | None" = None,
        priority: "int | None" = None,
        retries: "int | None" = None,
        retry_backoff: "float | RetryBackoff | None" = None,
        timeout: "float | None" = None,
        execution_backend: "str | None" = None,
        execution_profile: "str | None" = None,
        description: "str | None" = None,
        log_level: "str | None" = None,
        log_success: "bool | None" = None,
        requeue_on_stale: "bool | None" = None,
        metadata: "dict[str, Any] | None" = None,
        **kwargs: "Any",
    ) -> "TaskResult":
        """Enqueue a registered task.

        Returns:
            A result handle for the queued record.
        """
        return await self._enqueue(
            task,
            args=args,
            kwargs=kwargs,
            scheduled_at=scheduled_at,
            run_after=run_after,
            expires_in=expires_in,
            expires_at=expires_at,
            key=key,
            queue=queue,
            priority=priority,
            retries=retries,
            retry_backoff=retry_backoff,
            timeout=timeout,
            execution_backend=execution_backend,
            execution_profile=execution_profile,
            description=description,
            log_level=log_level,
            log_success=log_success,
            requeue_on_stale=requeue_on_stale,
            metadata=metadata,
        )

    async def _enqueue(
        self,
        task: "str | Task[Any, Any]",
        *,
        args: "tuple[Any, ...]" = (),
        kwargs: "dict[str, Any] | None" = None,
        scheduled_at: "datetime | None" = None,
        run_after: "float | timedelta | None" = None,
        expires_in: "float | timedelta | None" = None,
        expires_at: "datetime | None" = None,
        key: "str | None" = None,
        queue: "str | None" = None,
        priority: "int | None" = None,
        retries: "int | None" = None,
        retry_backoff: "float | RetryBackoff | None" = None,
        timeout: "float | None" = None,
        execution_backend: "str | None" = None,
        execution_profile: "str | None" = None,
        description: "str | None" = None,
        log_level: "str | None" = None,
        log_success: "bool | None" = None,
        requeue_on_stale: "bool | None" = None,
        metadata: "dict[str, Any] | None" = None,
    ) -> "TaskResult":
        """Internal enqueue shared by ``QueueService.enqueue`` and ``Task.enqueue``."""
        task_obj = self.resolve_task(task)
        call_kwargs = dict(kwargs) if kwargs is not None else {}
        request = self._prepare_enqueue(
            task_obj,
            args=args,
            kwargs=call_kwargs,
            scheduled_at=scheduled_at,
            run_after=run_after,
            expires_in=expires_in,
            expires_at=expires_at,
            key=key,
            queue=queue,
            priority=priority,
            retries=retries,
            retry_backoff=retry_backoff,
            timeout=timeout,
            execution_backend=execution_backend,
            execution_profile=execution_profile,
            description=description,
            log_level=log_level,
            log_success=log_success,
            requeue_on_stale=requeue_on_stale,
            metadata=metadata,
        )
        persisted_kwargs = await self._seal_kwargs(task_obj.name, call_kwargs)
        reserved_id: "UUID | None" = None
        if task_obj.unique_until == "forever" and request.key is not None:
            reserved_id = uuid4()
            owner = await self.get_queue_backend().reserve_identity(
                request.key, task_id=reserved_id, task_name=task_obj.name
            )
            if owner is not None:
                return TaskResult(owner.task_id, owner.task_name, service=self)

        record = await self._persist_enqueued_record(
            replace(request, kwargs=persisted_kwargs), reserved_id=reserved_id, runtime=self._observability_runtime
        )
        record = await self._expire_if_due(record)
        record = await self.schedule_persisted(record)
        record = await self._run_immediate(record)
        return TaskResult(record.id, task_obj.name, service=self, record=record)

    async def _expire_if_due(self, record: "QueuedTaskRecord") -> "QueuedTaskRecord":
        if record.status not in {"pending", "scheduled"} or not record.is_expired:
            return record
        expired = await self.expire_overdue_tasks()
        refreshed = next((candidate for candidate in expired if candidate.id == record.id), None)
        return refreshed if refreshed is not None else (await self.get_queue_backend().get_task(record.id) or record)

    async def _persist_enqueued_record(
        self, request: "TaskRequest", *, reserved_id: "UUID | None", runtime: "QueueObservabilityRuntimeProtocol | None"
    ) -> "QueuedTaskRecord":
        metadata = request.metadata if request.metadata is not None else {}
        telemetry_enabled = runtime is not None and runtime.enabled
        span: "Any | None" = None
        started_at = 0.0
        metric_attributes: "dict[str, str]" = {}
        collision_handled = False
        enqueue_attempted = False
        try:
            if telemetry_enabled and runtime is not None:
                span_attributes: "dict[str, object]" = {
                    "messaging.system": "litestar_queues",
                    "messaging.operation.name": "publish",
                    "messaging.destination.name": request.queue,
                    "queue.task.name": request.task_name,
                    "queue.execution.backend": request.execution_backend,
                }
                if request.execution_profile:
                    span_attributes["queue.execution.profile"] = request.execution_profile
                metric_attributes = _publish_metric_attributes(
                    queue=request.queue,
                    task_name=request.task_name,
                    execution_backend=request.execution_backend,
                    execution_profile=request.execution_profile,
                )
                span = runtime.start_span("litestar_queues.publish", kind="producer", attributes=span_attributes)
                started_at = time.perf_counter()
                runtime.inject_trace_context(metadata)
            capture_correlation_id(metadata)
            enqueue_attempted = True
            record = await self.get_queue_backend().enqueue(
                request.task_name,
                args=request.args,
                kwargs=request.kwargs or {},
                queue=request.queue,
                priority=request.priority,
                max_retries=request.max_retries,
                scheduled_at=request.scheduled_at,
                expires_at=request.expires_at,
                key=request.key,
                execution_backend=request.execution_backend,
                execution_profile=request.execution_profile,
                metadata=metadata,
                id=reserved_id,
            )
            if reserved_id is not None and record.id != reserved_id and request.key is not None:
                collision_handled = True
                await _raise_forever_identity_collision(self.get_queue_backend(), request.key, reserved_id)
        except BaseException as exc:
            if telemetry_enabled and runtime is not None:
                runtime.record_exception(span, exc)
            if reserved_id is not None and request.key is not None and not collision_handled:
                await _release_failed_forever_reservation(
                    self.get_queue_backend(), request.key, reserved_id, enqueue_attempted=enqueue_attempted
                )
            raise
        else:
            if telemetry_enabled and runtime is not None:
                runtime.set_attribute(span, "messaging.message.id", str(record.id))
                runtime.record_counter("litestar_queues.enqueue", attributes=metric_attributes)
                runtime.record_duration(
                    "litestar_queues.enqueue.duration", time.perf_counter() - started_at, attributes=metric_attributes
                )
        finally:
            if telemetry_enabled and runtime is not None:
                runtime.end_span(span)
        return record

    def _prepare_enqueue(
        self,
        task_obj: "Task[Any, Any]",
        *,
        args: "tuple[Any, ...]",
        kwargs: "dict[str, Any]",
        scheduled_at: "datetime | None",
        run_after: "float | timedelta | None",
        expires_in: "float | timedelta | None",
        expires_at: "datetime | None",
        key: "str | None",
        queue: "str | None",
        priority: "int | None",
        retries: "int | None",
        retry_backoff: "float | RetryBackoff | None",
        timeout: "float | None",
        execution_backend: "str | None",
        execution_profile: "str | None",
        description: "str | None",
        log_level: "str | None",
        log_success: "bool | None",
        requeue_on_stale: "bool | None",
        metadata: "dict[str, Any] | None",
    ) -> "TaskRequest":
        effective_key, identity_metadata = self._resolve_identity(task_obj, key, args, kwargs)
        effective_scheduled_at, effective_expires_at = _resolve_schedule_and_expiration(
            task_obj, scheduled_at=scheduled_at, run_after=run_after, expires_in=expires_in, expires_at=expires_at
        )
        effective_execution_backend = (
            execution_backend or task_obj.execution_backend or execution_backend_name(self._config.execution_backend)
        )
        effective_execution_profile = execution_profile if execution_profile is not None else task_obj.execution_profile
        registered = get_task_registry().get(task_obj.name)
        metadata_timeout = timeout
        if (
            metadata_timeout is None
            and task_obj.timeout is not None
            and (registered is None or task_obj.timeout != registered.timeout)
        ):
            metadata_timeout = task_obj.timeout
        _validate_task_timeout(timeout)
        _validate_task_timeout(task_obj.timeout)
        effective_metadata = _task_metadata(
            task_obj,
            metadata=metadata,
            description=description,
            log_level=log_level,
            log_success=log_success,
            requeue_on_stale=requeue_on_stale,
            retry_backoff=retry_backoff,
            default_retry_backoff=self._config.retry_backoff,
            timeout=metadata_timeout,
        )
        effective_metadata.setdefault("log_success", self._config.log_success)
        effective_metadata.update(identity_metadata)
        effective_queue = queue if queue is not None else task_obj.queue
        effective_execution_backend = self._prepare_cloud_tasks_routing(
            record_execution=effective_execution_backend,
            execution_profile=effective_execution_profile,
            task_timeout=task_obj.timeout,
            timeout=timeout,
            scheduled_at=effective_scheduled_at,
            metadata=effective_metadata,
        )
        return TaskRequest(
            task_name=task_obj.name,
            args=args,
            kwargs=kwargs,
            queue=effective_queue,
            priority=priority if priority is not None else task_obj.priority,
            max_retries=retries if retries is not None else task_obj.retries,
            scheduled_at=effective_scheduled_at,
            expires_at=effective_expires_at,
            key=effective_key,
            execution_backend=effective_execution_backend,
            execution_profile=effective_execution_profile,
            metadata=effective_metadata,
        )

    async def enqueue_many(self, requests: "Sequence[TaskRequest]") -> "list[QueuedTaskRecord]":
        """Persist multiple task requests through the configured backend.

        Seals keyword arguments, applies the default ``log_success`` policy,
        captures trace and correlation context, validates Cloud Tasks routing,
        and dispatches self-scheduling or immediate records after persistence.

        Returns:
            Persisted (or freshly executed for ``immediate``) queue records in
            request order.
        """
        if not requests:
            return []
        runtime = self._observability_runtime
        telemetry_enabled = runtime is not None and runtime.enabled
        registry = get_task_registry()
        prepared: "list[TaskRequest]" = []
        for request in requests:
            registered = registry.get(request.task_name)
            metadata = dict(request.metadata) if request.metadata is not None else {}
            default_log_success = (
                registered.log_success
                if registered is not None and registered.log_success is not None
                else self._config.log_success
            )
            metadata.setdefault("log_success", default_log_success)
            default_retry_backoff = (
                registered.retry_backoff
                if registered is not None and registered.retry_backoff is not None
                else self._config.retry_backoff
            )
            if default_retry_backoff is not None:
                metadata.setdefault("retry_backoff", _coerce_retry_backoff(default_retry_backoff).as_metadata())
            raw_timeout = metadata.get("timeout")
            _validate_task_timeout(raw_timeout)
            task_timeout = registered.timeout if registered is not None else None
            _validate_task_timeout(task_timeout)
            if telemetry_enabled and runtime is not None:
                runtime.inject_trace_context(metadata)
            capture_correlation_id(metadata)
            resolved_execution = self._prepare_cloud_tasks_routing(
                record_execution=request.execution_backend,
                execution_profile=request.execution_profile,
                task_timeout=task_timeout,
                timeout=raw_timeout,
                scheduled_at=request.scheduled_at,
                metadata=metadata,
            )
            sealed_kwargs = await self._seal_kwargs(
                request.task_name, dict(request.kwargs) if request.kwargs is not None else {}
            )
            prepared.append(
                replace(request, kwargs=sealed_kwargs, execution_backend=resolved_execution, metadata=metadata)
            )
        persisted = await self.get_queue_backend().enqueue_many(prepared)
        results: "list[QueuedTaskRecord]" = []
        for record in persisted:
            if telemetry_enabled and runtime is not None:
                runtime.record_counter(
                    "litestar_queues.enqueue",
                    attributes=_publish_metric_attributes(
                        queue=record.queue,
                        task_name=record.task_name,
                        execution_backend=record.execution_backend,
                        execution_profile=record.execution_profile,
                    ),
                )
            current = await self._expire_if_due(record)
            scheduled = await self.schedule_persisted(current)
            results.append(await self._run_immediate(scheduled))
        return results

    async def _run_immediate(self, record: "QueuedTaskRecord") -> "QueuedTaskRecord":
        """Run an immediate-mode record inline, before ``enqueue`` returns."""
        if record.execution_backend != "immediate" or record.status != "pending":
            return record
        backend = self.get_execution_backend(record.execution_backend)
        if backend.is_external:
            return record
        claimed, _ = await self.claim_task(record.id)
        if claimed is not None:
            return await backend.execute(self, claimed)
        return await self.get_queue_backend().get_task(record.id) or record

    def _resolve_identity(
        self, task_obj: "Task[Any, Any]", key: "str | None", args: "tuple[Any, ...]", kwargs: "dict[str, Any]"
    ) -> "tuple[str | None, dict[str, Any]]":
        """Select the effective uniqueness key by strict precedence, with diagnostic metadata.

        Precedence: explicit enqueue ``key`` -> configured task ``key`` ->
        ``unique_by="task"`` -> ``unique_by="arguments"`` -> no identity. The
        explicit, configured, and task-only paths never bind, serialize, or hash
        arguments; only ``unique_by="arguments"`` inspects the call.

        Returns:
            The effective key (or ``None``) and JSON-safe diagnostic metadata that
            never contains raw argument material.
        """
        declared_names = self._declared_dependency_names(task_obj)
        if declared_names:
            injected_names = kwargs.keys() & declared_names
            if injected_names:
                msg = f"Task {task_obj.name!r} receives {', '.join(sorted(injected_names))} from its attempt context."
                raise TypeError(msg)
        if key is not None:
            return key, self._identity_lifetime_metadata(task_obj, {})
        if task_obj.key is not None:
            return task_obj.key, self._identity_lifetime_metadata(task_obj, {})
        unique_by = task_obj.unique_by
        if unique_by is None:
            return None, {}
        if unique_by == "task":
            derived = task_identity(task_obj.name)
        else:
            payload_signature = self._task_payload_signature(task_obj, declared_names=declared_names)
            derived = arguments_identity(
                task_obj.name,
                payload_signature if payload_signature is not None else task_obj.signature,
                args,
                kwargs,
                max_payload_bytes=self._config.max_argument_identity_bytes,
            ).key
        metadata = {"unique_by": unique_by, "unique_version": IDENTITY_VERSION}
        return derived, self._identity_lifetime_metadata(task_obj, metadata)

    @staticmethod
    def _identity_lifetime_metadata(task_obj: "Task[Any, Any]", metadata: "dict[str, Any]") -> "dict[str, Any]":
        if task_obj.unique_until != "terminal":
            metadata["unique_until"] = task_obj.unique_until
        return metadata

    def _prepare_cloud_tasks_routing(
        self,
        *,
        record_execution: "str",
        execution_profile: "str | None",
        task_timeout: "float | None",
        timeout: "float | None",
        scheduled_at: "datetime | None",
        metadata: "dict[str, Any]",
    ) -> "str":
        """Apply Cloud Tasks overflow routing, limit validation, and timeout metadata.

        Returns:
            The resolved execution backend name after any overflow routing.
        """
        resolved_execution = self._resolve_cloud_tasks_overflow(
            record_execution=record_execution,
            task_timeout=task_timeout,
            timeout=timeout,
            execution_profile=execution_profile,
        )
        configured_execution = execution_backend_name(self._config.execution_backend)
        if _CLOUD_TASKS_BACKEND in {configured_execution, resolved_execution}:
            validated_timeout = self._validate_cloud_tasks_record(
                configured_execution=configured_execution,
                record_execution=resolved_execution,
                task_timeout=task_timeout,
                timeout=timeout,
                scheduled_at=scheduled_at,
            )
            if validated_timeout is not None:
                metadata["timeout"] = validated_timeout
        if resolved_execution != record_execution:
            candidate_timeout = timeout if timeout is not None else task_timeout
            if candidate_timeout is not None:
                metadata["timeout"] = candidate_timeout
        return resolved_execution

    def _resolve_cloud_tasks_overflow(
        self,
        *,
        record_execution: "str",
        task_timeout: "float | None",
        timeout: "float | None",
        execution_profile: "str | None",
    ) -> "str":
        """Route a Cloud Tasks record to its configured overflow backend when triggered.

        Invalid timeouts return early so ``_validate_cloud_tasks_record`` rejects
        them with ``QueueConfigurationError`` rather than silently overflowing.

        Returns:
            The overflow execution backend name when triggered, else ``record_execution``.
        """
        if record_execution != _CLOUD_TASKS_BACKEND:
            return record_execution
        from litestar_queues.execution.cloudtasks import CloudTasksExecutionConfig

        resolved_backends = self._resolved_execution_backends
        cloud_tasks = resolved_backends.get(_CLOUD_TASKS_BACKEND)
        if not isinstance(cloud_tasks, CloudTasksExecutionConfig):
            return record_execution
        overflow_target = cloud_tasks.overflow_execution_backend
        if overflow_target is None:
            return record_execution

        effective_timeout = timeout if timeout is not None else task_timeout
        if effective_timeout is not None and (not _is_finite_number(effective_timeout) or effective_timeout <= 0):
            return record_execution
        if (
            effective_timeout is not None
            and effective_timeout + cloud_tasks.response_margin > cloud_tasks.dispatch_deadline
        ):
            return overflow_target
        if execution_profile is not None:
            overflow_cfg = resolved_backends.get(overflow_target)
            target_profiles = (
                getattr(overflow_cfg, "profiles", ())
                if overflow_cfg is not None and not isinstance(overflow_cfg, str)
                else ()
            )
            if execution_profile in cloud_tasks.overflow_profiles or execution_profile in target_profiles:
                return overflow_target
        return record_execution

    def _validate_cloud_tasks_record(
        self,
        *,
        configured_execution: "str",
        record_execution: "str",
        task_timeout: "float | None",
        timeout: "float | None",
        scheduled_at: "datetime | None",
    ) -> "float | None":
        """Reject a record a Cloud Tasks queue could never deliver.

        Cloud Tasks owns delivery once it accepts a task, so a budget or
        schedule it cannot honour has to fail here, before any reservation or
        record is written.

        Returns:
            The effective task timeout to persist onto the record, or ``None``
            when the record routes to another configured backend.

        Raises:
            QueueConfigurationError: If the record mixes unconfigured execution
                backends, or its timeout or schedule falls outside what the
                queue accepts.
        """
        from litestar_queues.execution.cloudtasks import CLOUD_TASKS_MAX_SCHEDULE_HORIZON, CloudTasksExecutionConfig

        resolved_backends = self._resolved_execution_backends
        if record_execution != _CLOUD_TASKS_BACKEND:
            if (
                record_execution == "immediate"
                or record_execution in resolved_backends
                or record_execution in self._execution_backends
            ):
                return None
            msg = (
                f"execution_backend={record_execution!r} cannot be mixed into a Cloud Tasks queue: "
                f"no worker polls it, so the record would never run. Remove the override."
            )
            raise QueueConfigurationError(msg)
        cloud_tasks = resolved_backends.get(_CLOUD_TASKS_BACKEND)
        if not isinstance(cloud_tasks, CloudTasksExecutionConfig):
            msg = (
                f"execution_backend={record_execution!r} needs a typed CloudTasksExecutionConfig on "
                f"the queue; this queue is configured for {configured_execution!r}, which carries no "
                f"project, queue, delivery target, or audience."
            )
            raise QueueConfigurationError(msg)

        effective_timeout = timeout if timeout is not None else task_timeout
        if effective_timeout is None:
            effective_timeout = cloud_tasks.default_task_timeout
        if not _is_finite_number(effective_timeout) or effective_timeout <= 0:
            msg = "Cloud Tasks task timeout must be a finite positive number of seconds."
            raise QueueConfigurationError(msg)
        if effective_timeout + cloud_tasks.response_margin > cloud_tasks.dispatch_deadline:
            msg = (
                f"Cloud Tasks task timeout {effective_timeout} plus the "
                f"{cloud_tasks.response_margin}s response margin exceeds the "
                f"{cloud_tasks.dispatch_deadline}s delivery budget."
            )
            raise QueueConfigurationError(msg)

        if scheduled_at is not None and scheduled_at > _utc_now() + CLOUD_TASKS_MAX_SCHEDULE_HORIZON:
            msg = (
                f"Cloud Tasks schedules at most {CLOUD_TASKS_MAX_SCHEDULE_HORIZON.days} days ahead; "
                f"the create call would be refused."
            )
            raise QueueConfigurationError(msg)
        return effective_timeout

    async def schedule_persisted(self, record: "QueuedTaskRecord") -> "QueuedTaskRecord":
        """Hand an already-persisted record to a self-scheduling execution backend.

        A no-op for every polled backend, so persistence paths can call it
        unconditionally. The record is reloaded afterwards because the backend
        may have written a delivery reference the caller would otherwise miss.

        Returns:
            The live record.

        Raises:
            QueueDispatchError: If dispatch or the final reload fails after the
                record was committed. The error retains the original task ID.
        """
        try:
            backend = self.get_execution_backend(record.execution_backend)
        except ValueError:
            return record
        if not backend.schedules_on_enqueue:
            return record
        task_id = record.id
        await backend.schedule(self, record)
        try:
            return await self.get_queue_backend().get_task(task_id) or record
        except Exception as exc:
            msg = f"Dispatched task {task_id} could not be reloaded."
            raise QueueDispatchError(msg, task_id=task_id, committed=True) from exc

    def resolve_task(self, task: "str | Task[Any, Any]") -> "Task[Any, Any]":
        """Resolve a task name or wrapper to a registered task.

        Returns:
            The registered task wrapper.

        Raises:
            KeyError: If a task name is not registered.
        """
        if isinstance(task, Task):
            return task
        registry = get_task_registry()
        try:
            return registry[task]
        except KeyError as exc:
            msg = f"Unknown queue task: {task!r}"
            raise KeyError(msg) from exc

    async def get_task(self, task_id: "UUID") -> "QueuedTaskRecord | None":
        """Return a queued task record by ID."""
        return await self.get_queue_backend().get_task(task_id)

    async def get_task_by_key(self, key: "str") -> "QueuedTaskRecord | None":
        """Return a queued task record by deduplication key."""
        return await self.get_queue_backend().get_task_by_key(key)

    async def get_statistics(self, *, queue: "str | None" = None) -> "QueueStatistics":
        """Return global or queue-scoped task status counts."""
        return await self.get_queue_backend().get_statistics(queue=queue)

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
        """Return a paginated, newest-first slice of queued task records.

        Raises:
            QueueConfigurationError: If ``status``, ``limit``, or ``offset`` is invalid.
        """
        statuses, resolved_limit, resolved_offset = normalize_task_list_query(status=status, limit=limit, offset=offset)
        if statuses == ():
            return TaskListPage(items=[], limit=resolved_limit, offset=resolved_offset, total=0)
        return await self.get_queue_backend().list_tasks(
            status=statuses, queue=queue, task_name=task_name, key=key, limit=resolved_limit, offset=resolved_offset
        )

    async def cancel_task(self, task_id: "UUID", *, include_running: "bool" = False) -> "bool":
        """Cancel one queued task and publish its terminal lifecycle event.

        Args:
            task_id: Identifier of the task to cancel.
            include_running: Whether a running task may transition to cancelled.

        Returns:
            ``True`` only for the caller that wins the durable state transition.
        """
        cancelled, _ = await self._cancel_task(task_id, include_running=include_running)
        return cancelled

    async def _cancel_task(
        self,
        task_id: "UUID",
        *,
        include_running: "bool" = False,
        expected_retry_count: "int | None" = None,
        message: "str | None" = None,
        cancel_external: "bool" = True,
    ) -> "tuple[bool, QueuedTaskRecord | None]":
        backend = self.get_queue_backend()
        if cancel_external:
            current = await backend.get_task(task_id)
            if (
                current is None
                or current.is_terminal
                or (current.status == "running" and not include_running)
                or (expected_retry_count is not None and current.retry_count != expected_retry_count)
            ):
                return False, None
            if _external_attempt_ref(current) is not None:
                outcome = await self._cancel_external_attempt(current)
                if not outcome.permits_durable_cancel:
                    return False, None
        if not await backend.cancel_task(
            task_id, include_running=include_running, expected_retry_count=expected_retry_count
        ):
            return False, None
        record = await backend.get_task(task_id)
        if record is None:
            return True, None
        payload = {"status": record.status, "retry_count": record.retry_count}
        task_context = _task_execution_context(record, worker_id=None, event_publisher=self.get_event_publisher())
        await task_context.lifecycle("task.cancelled", message=message, payload=payload)
        self._log_task_event("Queue task cancelled", record, level=logging.INFO, payload=payload)
        if include_running:
            await backend.notify_worker_control(record.worker_id)
        return True, record

    async def _cancel_external_attempt(
        self, record: "QueuedTaskRecord", *, trigger: "str" = "request"
    ) -> "ExecutionCancelResult":
        """Ask the record's execution backend to cancel its provider resource.

        Returns:
            The provider's answer, or ``unsupported`` when no reachable backend
            owns this record.
        """
        try:
            execution_backend = self.get_execution_backend(record.execution_backend)
        except ValueError:
            self._logger.warning(
                "Skipping provider cancellation for an unknown execution backend",
                extra={"queue_task_id": str(record.id), "queue_task_execution_backend": record.execution_backend},
            )
            return ExecutionCancelResult.unsupported("unknown execution backend")
        if not execution_backend.is_external:
            return ExecutionCancelResult.unsupported()
        result = await execution_backend.cancel_execution(self, record)
        self._record_cancel_result(record, result, trigger=trigger)
        if result.status == "retryable":
            await self._publish_cancel_refused(record, result)
        return result

    def _record_cancel_result(
        self, record: "QueuedTaskRecord", result: "ExecutionCancelResult", *, trigger: "str"
    ) -> "None":
        runtime = self._observability_runtime
        if runtime is None or not runtime.enabled:
            return
        runtime.record_counter(
            "litestar_queues.execution.cancel",
            attributes={
                **_queue_metric_attributes(record),
                "queue.execution.status": result.status,
                "queue.cancel.trigger": trigger,
            },
        )

    async def interrupt_task(
        self,
        record: "QueuedTaskRecord",
        *,
        worker_id: "str",
        reason: "str" = "shutdown",
        max_interruptions: "int | None" = None,
    ) -> "QueuedTaskRecord | None":
        """Requeue one owned running attempt after local execution unwinds.

        An attempt that keeps being interrupted would otherwise cycle forever
        without ever consuming its retry budget, so at ``max_interruptions`` the
        interruption is routed through the ordinary retry policy instead.

        Returns:
            The requeued or failed record, or ``None`` when the fence was lost.
        """
        if max_interruptions is not None and interruption_count(record) >= max_interruptions:
            return await self._fail_interrupted_task(record, worker_id=worker_id)
        updated = await self.get_queue_backend().interrupt_task(
            record.id, expected_retry_count=record.retry_count, worker_id=worker_id, queued_at=_utc_now()
        )
        if updated is None:
            return None
        payload = {"reason": reason, "status": updated.status, "retry_count": updated.retry_count}
        context = _task_execution_context(updated, worker_id=worker_id, event_publisher=self.get_event_publisher())
        await context.lifecycle("task.interrupted", payload=payload)
        self._log_task_event("Queue task interrupted", updated, level=logging.INFO, payload=payload)
        if updated.status in {"pending", "scheduled"}:
            updated = await self.schedule_persisted(updated)
        return updated

    async def _fail_interrupted_task(
        self, record: "QueuedTaskRecord", *, worker_id: "str"
    ) -> "QueuedTaskRecord | None":
        queued_at, retry_at = retry_schedule(record)
        updated = await self.get_queue_backend().fail_task(
            record.id,
            INTERRUPTION_LIMIT_ERROR,
            retry=True,
            expected_retry_count=record.retry_count,
            retry_at=retry_at,
            queued_at=queued_at,
        )
        if updated is None:
            return None
        payload = {"status": updated.status, "retry_count": updated.retry_count, "will_retry": not updated.is_terminal}
        context = _task_execution_context(updated, worker_id=worker_id, event_publisher=self.get_event_publisher())
        await context.lifecycle("task.failed", message=INTERRUPTION_LIMIT_ERROR, payload=payload)
        self._log_task_event(
            "Queue task exceeded its shutdown interruption budget",
            updated,
            level=logging.ERROR,
            payload={**payload, "error": INTERRUPTION_LIMIT_ERROR},
        )
        if updated.status == "failed":
            await self._invoke_final_failure_hook(updated, RuntimeError(INTERRUPTION_LIMIT_ERROR))
            await self._reschedule_if_needed(updated)
        elif updated.status in {"pending", "scheduled"}:
            updated = await self.schedule_persisted(updated)
        return updated

    async def reset_task_identity(self, key: "str") -> "bool":
        """Delete a ``unique_until="forever"`` reservation by its exact effective key.

        This is the only supported way to allow a forever identity to be enqueued
        again. It never infers or resets an identity from raw arguments; the caller
        must pass the exact effective key (for example the ``lq:u:v1:...`` value or
        the configured/explicit key).

        Returns:
            ``True`` when a reservation was removed.
        """
        return await self.get_queue_backend().reset_identity(key)

    async def get_task_identity(self, key: "str") -> "TaskReservation | None":
        """Return the forever reservation owning an identity key, if any."""
        return await self.get_queue_backend().has_identity(key)

    async def execute_record(
        self, record: "QueuedTaskRecord", *, worker_id: "str | None" = None, include_resident_only: "bool" = True
    ) -> "QueuedTaskRecord":
        """Execute a claimed queue record and persist the lifecycle result.

        Args:
            record: The claimed queue record to execute.
            worker_id: Identity of the worker driving execution, if any. The
                value is forwarded to ``TaskExecutionContext.worker_id`` so
                published events carry stable worker provenance. Service-driven
                executions (no worker) leave this as ``None``.
            include_resident_only: Whether completing or terminally failing a
                ``resident_only`` recurring schedule should enqueue its next
                occurrence.

        Returns:
            The updated queue record.

        Raises:
            asyncio.CancelledError: If task execution is cancelled.
        """
        task_obj = self.resolve_task(record.task_name)
        timeout = record.metadata.get("timeout", task_obj.timeout)
        telemetry = _start_execution_observability(self._observability_runtime, record, worker_id=worker_id)
        final_status = "failed"
        failure_exc: "BaseException | None" = None
        is_retryable = False
        result: "object" = None

        def _set_final_status(status: "str") -> "None":
            nonlocal final_status
            final_status = status

        try:
            task_context = _task_execution_context(
                record, worker_id=worker_id, event_publisher=self.get_event_publisher()
            )
            task_context.actor = _resolve_task_actor(task_obj)
            with bind_task_context(task_context):
                correlation_state = bind_correlation_id(record.metadata)
                try:
                    await task_context.lifecycle("task.started")
                    result = await self._execute_task(record, task_obj, task_context, timeout)
                except asyncio.CancelledError as exc:
                    final_status = "interrupted"
                    if telemetry is not None:
                        telemetry.record_exception(exc)
                    raise
                except JobCancelledError as exc:
                    cancelled_record, final_status = await self._handle_job_cancelled(
                        record, exc, task_context, on_status=_set_final_status
                    )
                    return cancelled_record
                except Exception as exc:
                    if telemetry is not None:
                        telemetry.record_exception(exc)
                    failure_exc = exc
                    is_retryable = not isinstance(exc, NonRetryableError) and not (
                        task_obj.non_retryable and isinstance(exc, task_obj.non_retryable)
                    )
                finally:
                    reset_correlation_id(correlation_state)

            if failure_exc is not None:
                failed_record, final_status = await self._fail_record(
                    record,
                    failure_exc,
                    task_context,
                    retry=is_retryable,
                    include_resident_only=include_resident_only,
                    on_status=_set_final_status,
                )
                return failed_record

            completed_record = await self.get_queue_backend().complete_task(
                record.id, result=result, expected_retry_count=record.retry_count
            )
            if completed_record is None:
                final_status = "claim_lost"
                return await self.publish_claim_lost(record, phase="complete", task_context=task_context)
            final_status = completed_record.status
            await task_context.lifecycle(
                "task.completed",
                payload={"status": completed_record.status, "retry_count": completed_record.retry_count},
            )
            self._log_task_completed(completed_record)
            await self._reschedule_if_needed(completed_record, include_resident_only=include_resident_only)
            return completed_record
        finally:
            if telemetry is not None:
                telemetry.finish(final_status)

    async def _handle_job_cancelled(
        self,
        record: "QueuedTaskRecord",
        exc: "JobCancelledError",
        task_context: "TaskExecutionContext",
        *,
        on_status: "Callable[[str], None] | None" = None,
    ) -> "tuple[QueuedTaskRecord, str]":
        cancelled, updated = await self._cancel_task(
            record.id,
            include_running=True,
            expected_retry_count=record.retry_count,
            message=str(exc),
            cancel_external=False,
        )
        if not cancelled:
            if on_status is not None:
                on_status("claim_lost")
            current = await self.publish_claim_lost(record, phase="cancel", task_context=task_context)
            return current, "claim_lost"
        cancelled_record = updated or record
        if on_status is not None:
            on_status(cancelled_record.status)
        return cancelled_record, cancelled_record.status

    async def _execute_task(
        self,
        record: "QueuedTaskRecord",
        task_obj: "Task[Any, Any]",
        task_context: "TaskExecutionContext",
        timeout: "object",
    ) -> "object":
        if isinstance(timeout, bool):
            msg = "Task timeout must not be a bool."
            raise NonRetryableError(msg)
        effective_timeout = timeout if isinstance(timeout, (int, float)) else None
        return await asyncio.wait_for(self._run_task_body(record, task_obj, task_context), timeout=effective_timeout)

    async def _run_task_body(
        self, record: "QueuedTaskRecord", task_obj: "Task[Any, Any]", task_context: "TaskExecutionContext"
    ) -> "object":
        provider = self._config.task_dependency_provider
        declared_names = self._declared_dependency_names(task_obj) if provider is not None else frozenset()
        payload_signature = (
            self._task_payload_signature(task_obj, declared_names=declared_names) if provider is not None else None
        )
        should_decode = (
            task_obj.decode_arguments if task_obj.decode_arguments is not None else self._config.decode_arguments
        )
        execution_record = (
            self._decode_record_arguments(
                record, task_obj, payload_signature=payload_signature, declared_names=declared_names
            )
            if should_decode
            else record
        )
        if provider is None:
            resolver = self._config.task_dependency_resolver
            extra_kwargs = await resolver(task_obj, record, task_context) if resolver is not None else None
            return await task_obj.execute_record(
                execution_record,
                task_context=task_context,
                extra_kwargs=extra_kwargs,
                sync_executor=self._sync_executor,
            )
        scope = provider(task_obj, record, task_context)
        extra_kwargs = await scope.__aenter__()
        try:
            result = await task_obj.execute_record(
                execution_record,
                task_context=task_context,
                extra_kwargs=extra_kwargs,
                sync_executor=self._sync_executor,
                payload_signature=payload_signature,
            )
        except BaseException as exc:
            await self._close_dependency_scope(scope, record, exc)
            raise
        await self._close_dependency_scope(scope, record, None)
        return result

    def _task_type_hints(
        self, task_obj: "Task[Any, Any]", *, skipped: "frozenset[str]" = frozenset()
    ) -> "dict[str, Any]":
        target = _unwrap_type_hints_target(task_obj.function)
        cached = self._type_hints_cache.get(task_obj.name)
        if cached is not None and cached[0] is target:
            return cached[1]
        try:
            hints = get_type_hints(target, include_extras=True)
        except (NameError, TypeError, AttributeError):
            hints = _resolve_partial_type_hints(target, logger=self._logger, task_name=task_obj.name, skipped=skipped)
        self._type_hints_cache[task_obj.name] = (target, hints)
        return hints

    def _decode_record_arguments(
        self,
        record: "QueuedTaskRecord",
        task_obj: "Task[Any, Any]",
        *,
        payload_signature: "Signature | None",
        declared_names: "frozenset[str]",
    ) -> "QueuedTaskRecord":
        if not record.args and not record.kwargs:
            return record
        skipped = declared_names | {"_task_context"}
        hints = self._task_type_hints(task_obj, skipped=skipped)
        if not hints:
            return record
        signature = payload_signature if payload_signature is not None else task_obj.signature
        parameters = signature.parameters
        positional_params = [
            param
            for param in parameters.values()
            if param.kind in (Parameter.POSITIONAL_ONLY, Parameter.POSITIONAL_OR_KEYWORD)
        ]
        var_positional_param = next(
            (param for param in parameters.values() if param.kind is Parameter.VAR_POSITIONAL), None
        )
        var_keyword_param = next((param for param in parameters.values() if param.kind is Parameter.VAR_KEYWORD), None)
        decoded_args: "list[Any]" = []
        for index, value in enumerate(record.args):
            if index < len(positional_params):
                param = positional_params[index]
                decoded_args.append(
                    value
                    if param.name in skipped
                    else _convert_argument(value, hints.get(param.name), task_name=task_obj.name, label=param.name)
                )
            elif var_positional_param is not None:
                decoded_args.append(
                    _convert_argument(
                        value, hints.get(var_positional_param.name), task_name=task_obj.name, label=f"args[{index}]"
                    )
                )
            else:
                decoded_args.append(value)
        decoded_kwargs: "dict[str, Any]" = {}
        for name, value in record.kwargs.items():
            if name in skipped:
                decoded_kwargs[name] = value
                continue
            kw_param = parameters.get(name)
            if kw_param is not None and kw_param.kind in (Parameter.POSITIONAL_OR_KEYWORD, Parameter.KEYWORD_ONLY):
                decoded_kwargs[name] = _convert_argument(value, hints.get(name), task_name=task_obj.name, label=name)
            elif var_keyword_param is not None:
                decoded_kwargs[name] = _convert_argument(
                    value, hints.get(var_keyword_param.name), task_name=task_obj.name, label=name
                )
            else:
                decoded_kwargs[name] = value
        return replace(record, args=tuple(decoded_args), kwargs=decoded_kwargs)

    def _declared_dependency_names(self, task: "Task[Any, Any]") -> "frozenset[str]":
        names_for_task = getattr(self._config.task_dependency_provider, "dependency_parameter_names", None)
        if not callable(names_for_task):
            return frozenset()
        names = cast("Callable[[Task[Any, Any]], Collection[str]]", names_for_task)(task)
        return frozenset(name for name in names if name in task.signature.parameters) if names else frozenset()

    def _task_payload_signature(
        self, task: "Task[Any, Any]", *, declared_names: "frozenset[str] | None" = None
    ) -> "Signature | None":
        names = self._declared_dependency_names(task) if declared_names is None else declared_names
        if not names:
            return None
        signature = task.signature
        cache_key = (task.name, names)
        cached = self._payload_signature_cache.get(cache_key)
        if cached is not None and cached[0] is signature:
            return cached[1]
        payload_signature = signature.replace(
            parameters=[
                param for name, param in signature.parameters.items() if name not in names and name != "_task_context"
            ]
        )
        self._payload_signature_cache[cache_key] = (signature, payload_signature)
        return payload_signature

    async def _close_dependency_scope(
        self,
        scope: "contextlib.AbstractAsyncContextManager[Mapping[str, object]]",
        record: "QueuedTaskRecord",
        exc: "BaseException | None",
    ) -> "None":
        """Close one attempt's dependency scope without displacing its outcome.

        A cleanup failure after a successful body fails the attempt: work that
        could not release its resource did not succeed. A cleanup failure after
        an ordinary exception logs and keeps the body error, except that a
        control-flow ``BaseException`` raised during cleanup still propagates.
        The ``__aexit__`` return value is deliberately ignored -- suppressing the
        body exception would leave no result to complete the attempt with.
        """
        if exc is None:
            await scope.__aexit__(None, None, None)
            return
        try:
            await scope.__aexit__(type(exc), exc, exc.__traceback__)
        except BaseException as cleanup_exc:
            self._log_task_event(
                "Queue task dependency scope cleanup failed",
                record,
                level=logging.ERROR,
                payload={"error": self._error_message(cleanup_exc, record), "primary_error": type(exc).__name__},
            )
            if isinstance(exc, Exception) and not isinstance(cleanup_exc, Exception):
                raise

    def _format_failure_message(
        self, record: "QueuedTaskRecord", exc: "BaseException", *, isolate_errors: "bool"
    ) -> "str":
        if not isolate_errors:
            return self._error_message(exc, record)
        try:
            return self._error_message(exc, record)
        except Exception:
            self._logger.warning(
                "Failed to sanitize task error message",
                exc_info=True,
                extra={"queue_task_id": str(record.id), "queue_task_name": record.task_name},
            )
            return type(exc).__name__

    async def _persist_task_failure(
        self, record: "QueuedTaskRecord", error_message: "str", *, retry: "bool", isolate_errors: "bool"
    ) -> "tuple[bool, QueuedTaskRecord | None, datetime | None, float]":
        try:
            if retry:
                queued_at, retry_at = retry_schedule(record)
                retry_delay = (retry_at - queued_at).total_seconds() if retry_at is not None else 0.0
                updated = await self.get_queue_backend().fail_task(
                    record.id,
                    error_message,
                    retry=True,
                    expected_retry_count=record.retry_count,
                    retry_at=retry_at,
                    queued_at=queued_at,
                    clear_execution_ref=record.execution_backend == "cloudrun",
                )
            else:
                retry_at = None
                retry_delay = 0.0
                updated = await self.get_queue_backend().fail_task(
                    record.id, error_message, retry=False, expected_retry_count=record.retry_count
                )
        except Exception:
            if not isolate_errors:
                raise
            self._logger.warning(
                "Failed to persist task failure",
                exc_info=True,
                extra={"queue_task_id": str(record.id), "queue_task_name": record.task_name},
            )
            return False, None, None, 0.0
        return True, updated, retry_at, retry_delay

    async def _post_fail_record(
        self,
        updated: "QueuedTaskRecord",
        exc: "BaseException",
        *,
        include_resident_only: "bool",
        isolate_errors: "bool",
        propagate_dispatch_error: "bool",
    ) -> "QueuedTaskRecord":
        if updated.status == "failed":
            await self._invoke_final_failure_hook(updated, exc)
            try:
                await self._reschedule_if_needed(updated, include_resident_only=include_resident_only)
            except Exception:
                if not isolate_errors:
                    raise
                self._logger.warning(
                    "Failed to reschedule recurring task after failure",
                    exc_info=True,
                    extra={"queue_task_id": str(updated.id), "queue_task_name": updated.task_name},
                )
            return updated
        if updated.status in {"pending", "scheduled"}:
            try:
                return await self.schedule_persisted(updated)
            except Exception:
                if not isolate_errors or propagate_dispatch_error:
                    raise
                self._logger.warning(
                    "Failed to redispatch task after retryable failure",
                    exc_info=True,
                    extra={"queue_task_id": str(updated.id), "queue_task_name": updated.task_name},
                )
        return updated

    async def _fail_record(
        self,
        record: "QueuedTaskRecord",
        exc: "BaseException",
        task_context: "TaskExecutionContext",
        *,
        retry: "bool",
        include_resident_only: "bool" = True,
        log_message: "str" = "Queue task failed",
        isolate_errors: "bool" = False,
        propagate_dispatch_error: "bool" = False,
        publish_claim_lost_on_miss: "bool" = True,
        on_status: "Callable[[str], None] | None" = None,
        on_settled: "Callable[[], None] | None" = None,
    ) -> "tuple[QueuedTaskRecord, str]":
        error_message = self._format_failure_message(record, exc, isolate_errors=isolate_errors)
        persisted, updated, retry_at, retry_delay = await self._persist_task_failure(
            record, error_message, retry=retry, isolate_errors=isolate_errors
        )
        if not persisted:
            return record, "failed"
        if on_settled is not None:
            on_settled()
        if updated is None:
            if on_status is not None:
                on_status("claim_lost")
            if publish_claim_lost_on_miss:
                return await self.publish_claim_lost(record, phase="fail", task_context=task_context), "claim_lost"
            return record, "claim_lost"
        if on_status is not None:
            on_status(updated.status)
        will_retry = retry and updated.status in {"pending", "scheduled"}
        payload: "dict[str, Any]" = {
            "status": updated.status,
            "retry_count": updated.retry_count,
            "will_retry": will_retry,
        }
        if will_retry:
            payload["retry_delay"] = retry_delay
            payload["retry_at"] = retry_at.isoformat() if retry_at is not None else None
        log_payload: "dict[str, Any]" = {**payload, "error": error_message, "error_type": type(exc).__name__}
        self._log_task_event(
            log_message,
            updated,
            level=logging.WARNING if will_retry else logging.ERROR,
            payload=log_payload,
            exc_info=None if isinstance(exc, NonRetryableError) else exc,
        )
        try:
            await task_context.lifecycle("task.failed", message=error_message, payload=payload)
        except Exception:
            if not isolate_errors:
                raise
            self._logger.warning(
                "Failed to publish task.failed event",
                exc_info=True,
                extra={"queue_task_id": str(updated.id), "queue_task_name": updated.task_name},
            )
        final_record = await self._post_fail_record(
            updated,
            exc,
            include_resident_only=include_resident_only,
            isolate_errors=isolate_errors,
            propagate_dispatch_error=propagate_dispatch_error,
        )
        return final_record, final_record.status

    async def reconcile_external(self, limit: "int | None" = None) -> "int":
        """Reconcile externally dispatched records against their executor.

        A bounded call first asks the configured backend to repair deliveries
        its transport lost, then spends what is left of the budget on ordinary
        reconciliation, so one maintenance pass stays finite however the two
        divide the work. The worker's unbounded sweep skips repair: it has no
        ceiling to respect, and repair is a maintenance responsibility.

        Args:
            limit: When provided, examine at most this many external records
                across both halves. ``None`` reconciles every outstanding
                external record and repairs nothing.

        Returns:
            Number of records repaired or reconciled (both terminal transitions
            and requeued retries).

        Raises:
            QueueDispatchRepairError: If any bounded repair failed. The error
                carries the structured result, including successful changes.
        """
        if limit is None:
            return await self._reconcile_external_records(limit=None)
        result = await self.reconcile_external_result(limit=limit)
        if result.repair.failed:
            raise QueueDispatchRepairError(result)
        return result.changed

    async def reconcile_external_result(
        self, *, limit: "int", include_resident_only: "bool" = True
    ) -> "ExternalReconciliationResult":
        """Repair and reconcile external records within one shared allowance.

        A zero allowance returns a deferred result without accessing storage or
        the execution backend. Exhausting a repair page conservatively signals
        more work may remain; it does not count a backlog. Provider calls are
        not interrupted by the maintenance phase's time budget.

        Args:
            limit: Maximum number of records to examine across repair and
                reconciliation combined.
            include_resident_only: Whether reconciled terminal outcomes on
                ``resident_only`` recurring schedules may enqueue their next
                occurrence.

        Returns:
            Repair counts and the number of records reconciled afterward.

        Raises:
            QueueConfigurationError: If the allowance is negative.
        """
        if limit < 0:
            msg = "External reconciliation limit must be non-negative."
            raise QueueConfigurationError(msg)
        if limit == 0:
            return ExternalReconciliationResult(repair=DispatchRepairResult(limit_reached=True))
        examined = changed = failed = unchanged = 0
        limit_reached = False
        for backend in self.get_execution_backends().values():
            remaining_for_repair = max(0, limit - examined)
            if remaining_for_repair == 0:
                limit_reached = True
                break
            part = await backend.repair(self, limit=remaining_for_repair)
            examined += part.examined
            changed += part.changed
            failed += part.failed
            unchanged += part.unchanged
            if part.limit_reached:
                limit_reached = True
        repair = DispatchRepairResult(
            examined=examined, changed=changed, failed=failed, unchanged=unchanged, limit_reached=limit_reached
        )
        remaining = max(0, limit - repair.examined)
        token = _RECONCILE_INCLUDE_RESIDENT_ONLY.set(include_resident_only)
        try:
            reconciled = await self._reconcile_external_records(limit=remaining) if remaining else 0
        finally:
            _RECONCILE_INCLUDE_RESIDENT_ONLY.reset(token)
        return ExternalReconciliationResult(repair=repair, reconciled=reconciled)

    async def _reconcile_external_records(self, *, limit: "int | None") -> "int":
        """Reconcile outstanding external records against their execution backends.

        Records naming an unknown execution backend are skipped with a warning.

        Returns:
            Number of records reconciled (terminal transitions and requeued retries).
        """
        queue_backend = self.get_queue_backend()
        records = await queue_backend.list_running_external(limit=limit)
        reconciled = 0
        for record in records:
            if record.execution_ref is None:
                continue
            try:
                execution_backend = self.get_execution_backend(record.execution_backend)
            except ValueError:
                self._logger.warning(
                    "Skipping external queue record with unknown execution backend",
                    extra={"task_id": str(record.id), "execution_backend": record.execution_backend},
                )
                continue
            updated = await execution_backend.reconcile(self, record)
            if updated is not None:
                reconciled += 1
        return reconciled

    async def _reconcile_failed_task(
        self,
        record: "QueuedTaskRecord",
        error_message: "str",
        *,
        expected_status: 'Literal["running", "unclaimed"]',
        expected_execution_ref: "str",
    ) -> "QueuedTaskRecord | None":
        attempt = record.retry_count + 1
        queued_at, retry_at = retry_schedule(record)
        retry_delay = (retry_at - queued_at).total_seconds() if retry_at is not None else 0.0
        exc = RuntimeError(error_message)
        sanitized_error = self._format_failure_message(record, exc, isolate_errors=True)
        updated = await self.get_queue_backend().fail_task(
            record.id,
            sanitized_error,
            retry=True,
            expected_retry_count=record.retry_count,
            retry_at=retry_at,
            queued_at=queued_at,
            expected_execution_ref=expected_execution_ref,
            expected_status=expected_status,
            clear_execution_ref=True,
        )
        if updated is None:
            return None
        will_retry = updated.status in {"pending", "scheduled"}
        payload: "dict[str, Any]" = {
            "status": updated.status,
            "retry_count": updated.retry_count,
            "will_retry": will_retry,
            "reconciled": True,
        }
        if will_retry:
            payload["retry_delay"] = retry_delay
            payload["retry_at"] = retry_at.isoformat() if retry_at is not None else None
        self._log_task_event(
            "Queue task failed",
            updated,
            level=logging.WARNING if will_retry else logging.ERROR,
            payload={**payload, "error": sanitized_error},
        )
        try:
            await self.get_event_publisher().publish(
                _task_queue_event(updated, "task.failed", attempt=attempt, message=sanitized_error, payload=payload)
            )
        except Exception:
            self._logger.warning(
                "Failed to publish task.failed event during reconciliation",
                exc_info=True,
                extra={"queue_task_id": str(updated.id), "queue_task_name": updated.task_name},
            )
        if updated.status == "failed":
            await self._invoke_final_failure_hook(updated, exc)
            try:
                await self._reschedule_if_needed(updated, include_resident_only=_RECONCILE_INCLUDE_RESIDENT_ONLY.get())
            except Exception:
                self._logger.warning(
                    "Failed to reschedule recurring task after reconciled failure",
                    exc_info=True,
                    extra={"queue_task_id": str(updated.id), "queue_task_name": updated.task_name},
                )
            return updated
        if will_retry and not self._beyond_scheduling_horizon(
            updated.scheduled_at, execution_backend=updated.execution_backend
        ):
            try:
                return await self.schedule_persisted(updated)
            except Exception:
                self._logger.warning(
                    "Failed to redispatch task after reconciled retryable failure",
                    exc_info=True,
                    extra={"queue_task_id": str(updated.id), "queue_task_name": updated.task_name},
                )
        return updated

    async def _reconcile_cancelled_task(
        self,
        record: "QueuedTaskRecord",
        *,
        message: "str | None",
        expected_status: 'Literal["running", "unclaimed"]',
        expected_execution_ref: "str",
    ) -> "QueuedTaskRecord | None":
        attempt = record.retry_count + 1
        queue_backend = self.get_queue_backend()
        cancelled = await queue_backend.cancel_task(
            record.id,
            include_running=expected_status == "running",
            expected_retry_count=record.retry_count,
            expected_execution_ref=expected_execution_ref,
        )
        if not cancelled:
            return None
        updated = await queue_backend.get_task(record.id)
        if updated is None:
            return None
        payload: "dict[str, Any]" = {"status": updated.status, "retry_count": updated.retry_count, "reconciled": True}
        self._log_task_event("Queue task cancelled", updated, level=logging.INFO, payload=payload)
        try:
            await self.get_event_publisher().publish(
                _task_queue_event(updated, "task.cancelled", attempt=attempt, message=message, payload=payload)
            )
        except Exception:
            self._logger.warning(
                "Failed to publish task.cancelled event during reconciliation",
                exc_info=True,
                extra={"queue_task_id": str(updated.id), "queue_task_name": updated.task_name},
            )
        return updated

    async def _reconcile_completed_task(
        self, record: "QueuedTaskRecord", *, result: "Any", expected_execution_ref: "str"
    ) -> "QueuedTaskRecord | None":
        attempt = record.retry_count + 1
        updated = await self.get_queue_backend().complete_task(
            record.id,
            result=result,
            expected_retry_count=record.retry_count,
            expected_execution_ref=expected_execution_ref,
        )
        if updated is None:
            return None
        payload: "dict[str, Any]" = {"status": updated.status, "retry_count": updated.retry_count, "reconciled": True}
        try:
            await self.get_event_publisher().publish(
                _task_queue_event(updated, "task.completed", attempt=attempt, payload=payload)
            )
        except Exception:
            self._logger.warning(
                "Failed to publish task.completed event during reconciliation",
                exc_info=True,
                extra={"queue_task_id": str(updated.id), "queue_task_name": updated.task_name},
            )
        self._log_task_completed(updated)
        try:
            await self._reschedule_if_needed(updated, include_resident_only=_RECONCILE_INCLUDE_RESIDENT_ONLY.get())
        except Exception:
            self._logger.warning(
                "Failed to reschedule recurring task after reconciled completion",
                exc_info=True,
                extra={"queue_task_id": str(updated.id), "queue_task_name": updated.task_name},
            )
        return updated

    async def recover_stale_tasks(
        self,
        *,
        stale_after: "timedelta",
        worker_id: "str | None" = None,
        limit: "int | None" = None,
        redispatch: "bool" = True,
        include_resident_only: "bool" = True,
    ) -> "StaleTaskRecoveryResult":
        """Recover stale running tasks and publish a worker summary event.

        Args:
            stale_after: Heartbeat age past which a running task is stale.
            worker_id: Identity attached to published recovery events.
            limit: When provided, recover at most this many records in one
                bounded batch. ``None`` preserves the unbounded worker behavior.
            redispatch: Whether to immediately schedule requeued records on
                self-scheduling execution backends.
            include_resident_only: Whether terminally failed ``resident_only``
                recurring schedules should enqueue their next occurrence.

        Returns:
            Summary of recovered, failed, skipped, and handler-needed tasks.
        """
        backend = self.get_queue_backend()
        result = await backend.requeue_stale_running(stale_after=stale_after, limit=limit)
        if result.requeued or result.failed or result.skipped or result.handler_needed:
            await self._publish_stale_failed_events(
                result, worker_id=worker_id, include_resident_only=include_resident_only
            )
            await self.get_event_publisher().publish(
                QueueEvent(
                    type="worker.stale_recovery",
                    scope="worker",
                    worker_id=worker_id,
                    message="Recovered stale running tasks",
                    payload=result.to_payload(),
                )
            )
        if redispatch and result.requeued_task_ids:
            result.repair = await self._redispatch_requeued_tasks(result.requeued_task_ids)
        return result

    async def _redispatch_requeued_tasks(self, task_ids: "Sequence[UUID]") -> "DispatchRepairResult | None":
        if not task_ids:
            return None
        if not any(backend.schedules_on_enqueue for backend in self.get_execution_backends().values()):
            return None
        records_by_id = {record.id: record for record in await self.get_queue_backend().get_tasks(task_ids)}
        examined = changed = failed = unchanged = 0
        for task_id in task_ids:
            record = records_by_id.get(task_id)
            if record is None:
                continue
            try:
                exec_backend = self.get_execution_backend(record.execution_backend)
            except ValueError:
                continue
            if not exec_backend.schedules_on_enqueue:
                continue
            examined += 1
            if record.status not in {"pending", "scheduled"} or self._beyond_scheduling_horizon(
                record.scheduled_at, execution_backend=record.execution_backend
            ):
                unchanged += 1
                continue
            try:
                ref = await exec_backend.schedule(self, record)
            except Exception:
                failed += 1
            else:
                if ref is not None:
                    changed += 1
                else:
                    unchanged += 1
        if examined == 0:
            return None
        return DispatchRepairResult(examined=examined, changed=changed, failed=failed, unchanged=unchanged)

    async def expire_overdue_tasks(
        self, *, limit: "int | None" = None, worker_id: "str | None" = None
    ) -> "list[QueuedTaskRecord]":
        """Expire overdue pending or scheduled records and publish one event each.

        Returns:
            Records transitioned to ``expired``.
        """
        expired = await self.get_queue_backend().expire_overdue(limit=limit)
        for record in expired:
            if _external_attempt_ref(record) is not None:
                try:
                    await self._cancel_external_attempt(record, trigger="expire")
                except Exception:
                    self._logger.warning(
                        "Failed to cancel expired external execution attempt",
                        exc_info=True,
                        extra={
                            "queue_task_id": str(record.id),
                            "queue_task_execution_backend": record.execution_backend,
                        },
                    )
            await self._publish_expired_event(record, worker_id=worker_id)
        return expired

    async def claim_tasks(
        self,
        *,
        limit: "int",
        queues: "tuple[str, ...]" = (),
        execution_backend: "str | None" = None,
        worker_id: "str | None" = None,
        queue_limits: "Mapping[str, int] | None" = None,
    ) -> "list[QueuedTaskRecord]":
        """Claim due tasks and publish events for claim-time expirations.

        Returns:
            Records successfully transitioned to ``running``.
        """
        backend = self.get_queue_backend()
        claimed, expired = await backend.claim_many_with_expired(
            limit=limit, queues=queues, execution_backend=execution_backend, queue_limits=queue_limits
        )
        runtime = self._observability_runtime
        if runtime is not None and runtime.enabled:
            runtime.record_histogram(
                "litestar_queues.claim.batch.size",
                len(claimed),
                unit="records",
                attributes={
                    "queue.backend": queue_backend_name(self._config.queue_backend),
                    "queue.operation": "claim_many",
                },
            )
        snapshots = [(record.id, record.retry_count, record.worker_id, record.task_name) for record in claimed]
        try:
            for record in expired:
                await self._safe_publish_expired_event(record, worker_id=worker_id)
        except BaseException:
            await self._release_claimed_records(backend, snapshots, settled_ids=set())
            raise
        unsealed, _ = await self._unseal_claimed_records(claimed, worker_id=worker_id, snapshots=snapshots)
        return unsealed

    async def claim_task(
        self,
        task_id: "UUID",
        *,
        worker_id: "str | None" = None,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
    ) -> "tuple[QueuedTaskRecord | None, QueuedTaskRecord | None]":
        """Claim one task and publish its claim-time expiration event.

        Returns:
            The claimed record and the expired record, at most one of which is set.
        """
        claimed, expired, _ = await self._claim_task_with_outcome(
            task_id,
            worker_id=worker_id,
            expected_retry_count=expected_retry_count,
            expected_execution_ref=expected_execution_ref,
        )
        return claimed, expired

    async def _claim_task_with_outcome(
        self,
        task_id: "UUID",
        *,
        worker_id: "str | None" = None,
        expected_retry_count: "int | None" = None,
        expected_execution_ref: "str | None" = None,
        propagate_dispatch_error: "bool" = False,
        include_resident_only: "bool" = True,
    ) -> "tuple[QueuedTaskRecord | None, QueuedTaskRecord | None, bool]":
        """Claim one task, returning ``(claimed, expired, unseal_failed)``."""
        backend = self.get_queue_backend()
        claimed, expired = await backend.claim_task_with_expired(
            task_id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
        )
        snapshots = (
            [(claimed.id, claimed.retry_count, claimed.worker_id, claimed.task_name)] if claimed is not None else []
        )
        if expired is not None:
            try:
                await self._safe_publish_expired_event(expired, worker_id=worker_id)
            except BaseException:
                if snapshots:
                    await self._release_claimed_records(backend, snapshots, settled_ids=set())
                raise
        if claimed is None:
            return None, expired, False
        unsealed, unseal_failed = await self._unseal_claimed_records(
            [claimed],
            worker_id=worker_id,
            snapshots=snapshots,
            propagate_dispatch_error=propagate_dispatch_error,
            include_resident_only=include_resident_only,
        )
        return (unsealed[0] if unsealed else None), expired, unseal_failed

    async def _safe_publish_expired_event(self, record: "QueuedTaskRecord", *, worker_id: "str | None") -> "None":
        try:
            await self._publish_expired_event(record, worker_id=worker_id)
        except Exception:
            self._logger.warning(
                "Failed to publish task.expired event",
                exc_info=True,
                extra={"queue_task_id": str(record.id), "queue_task_name": record.task_name},
            )

    async def _unseal_claimed_records(
        self,
        claimed: "list[QueuedTaskRecord]",
        *,
        worker_id: "str | None",
        snapshots: "Sequence[tuple[UUID, int, str | None, str]] | None" = None,
        propagate_dispatch_error: "bool" = False,
        include_resident_only: "bool" = True,
    ) -> "tuple[list[QueuedTaskRecord], bool]":
        if self._config.payload_protector is None or not claimed:
            return claimed, False
        backend = self.get_queue_backend()
        claim_snapshots = (
            list(snapshots)
            if snapshots is not None
            else [(record.id, record.retry_count, record.worker_id, record.task_name) for record in claimed]
        )
        settled_ids: "set[UUID]" = set()
        unsealed: "list[QueuedTaskRecord]" = []
        unseal_failed = False
        try:
            for record in claimed:
                pre_fail = replace(record)
                try:
                    unsealed.append(await self._unseal_record(record))
                except NonRetryableError as exc:
                    unseal_failed = True
                    await self._settle_unseal_failure(
                        pre_fail,
                        exc,
                        retry=False,
                        worker_id=worker_id,
                        settled_ids=settled_ids,
                        propagate_dispatch_error=propagate_dispatch_error,
                        include_resident_only=include_resident_only,
                    )
                except Exception as exc:
                    unseal_failed = True
                    await self._settle_unseal_failure(
                        pre_fail,
                        exc,
                        retry=True,
                        worker_id=worker_id,
                        settled_ids=settled_ids,
                        propagate_dispatch_error=propagate_dispatch_error,
                        include_resident_only=include_resident_only,
                    )
        except BaseException:
            await self._release_claimed_records(backend, claim_snapshots, settled_ids=settled_ids)
            raise
        return unsealed, unseal_failed

    async def _settle_unseal_failure(
        self,
        record: "QueuedTaskRecord",
        exc: "BaseException",
        *,
        retry: "bool",
        worker_id: "str | None",
        settled_ids: "set[UUID]",
        propagate_dispatch_error: "bool" = False,
        include_resident_only: "bool" = True,
    ) -> "None":
        task_context = _task_execution_context(record, worker_id=worker_id, event_publisher=self.get_event_publisher())
        await self._fail_record(
            record,
            exc,
            task_context,
            retry=retry,
            include_resident_only=include_resident_only,
            log_message="Queue task payload unseal failed",
            isolate_errors=True,
            propagate_dispatch_error=propagate_dispatch_error,
            publish_claim_lost_on_miss=False,
            on_settled=lambda: settled_ids.add(record.id),
        )

    async def _release_claimed_records(
        self,
        backend: "BaseQueueBackend",
        snapshots: "Sequence[tuple[UUID, int, str | None, str]]",
        *,
        settled_ids: "set[UUID]",
    ) -> "None":
        queued_at = _utc_now()
        for record_id, expected_retry_count, owner, task_name in snapshots:
            if record_id in settled_ids:
                continue
            try:
                release_owner = owner
                if release_owner is None:
                    release_owner = f"claim-release-{uuid4().hex}"
                    assigned = await backend.assign_worker(
                        record_id, worker_id=release_owner, expected_retry_count=expected_retry_count
                    )
                    if assigned is None:
                        continue
                await backend.interrupt_task(
                    record_id, expected_retry_count=expected_retry_count, worker_id=release_owner, queued_at=queued_at
                )
            except Exception:
                self._logger.warning(
                    "Failed to release claimed task after unseal interruption",
                    exc_info=True,
                    extra={"queue_task_id": str(record_id), "queue_task_name": task_name},
                )

    async def initialize_schedules(self, *, include_resident_only: "bool" = True) -> "list[QueuedTaskRecord]":
        """Create queue records for registered recurring schedules.

        New occurrences snapshot the registered retry budget. Reusing a
        nonterminal occurrence preserves its existing budget and backoff.

        Returns:
            The created or reused schedule records.
        """
        records: "list[QueuedTaskRecord]" = []
        for task_name, schedule in get_scheduled_tasks().items():
            if schedule.resident_only and not include_resident_only:
                continue
            task_obj, schedule_key, schedule_metadata, _, active = await self._lookup_schedule_occurrence(
                task_name, schedule
            )
            if active is not None and active.metadata.get("schedule") == schedule_metadata:
                if (
                    active.status in {"pending", "scheduled"}
                    and active.execution_ref is None
                    and not self._beyond_scheduling_horizon(
                        active.scheduled_at, execution_backend=active.execution_backend
                    )
                ):
                    active = await self.schedule_persisted(active)
                records.append(active)
                continue
            record_execution = self._resolve_schedule_execution_backend(task_obj)
            scheduled_at = schedule.get_next_run(use_initial_delay=True)
            self._reject_beyond_scheduling_horizon(task_name, scheduled_at, execution_backend=record_execution)
            record, created = await self._create_schedule_occurrence(
                task_name,
                task_obj,
                schedule_key=schedule_key,
                schedule_metadata=schedule_metadata,
                scheduled_at=scheduled_at,
                active=active,
                execution_backend=record_execution,
            )
            if created:
                record = await self.schedule_persisted(record)
            records.append(record)
        return records

    def has_registered_schedules(self, *, include_resident_only: "bool" = True) -> "bool":
        """Return whether recurring schedules are enabled and registered."""
        return self._config.initialize_schedules and any(
            include_resident_only or not schedule.resident_only for schedule in get_scheduled_tasks().values()
        )

    async def reassert_schedules(
        self, *, limit: "int | None" = None, include_resident_only: "bool" = True
    ) -> "ScheduleAssertionResult":
        """Create missing recurring schedule occurrences and repair undispatched active ones.

        Returns:
            Counts of created and repaired schedule occurrences plus dispatch repair details.

        Raises:
            QueueConfigurationError: If ``limit`` is negative.
        """
        if limit is not None and limit < 0:
            msg = "Schedule assertion limit must be non-negative."
            raise QueueConfigurationError(msg)
        if not self._config.initialize_schedules:
            return ScheduleAssertionResult()
        scheduled_tasks = [
            (task_name, schedule)
            for task_name, schedule in get_scheduled_tasks().items()
            if include_resident_only or not schedule.resident_only
        ]
        if not scheduled_tasks:
            return ScheduleAssertionResult()
        if limit == 0:
            return ScheduleAssertionResult(repair=DispatchRepairResult(limit_reached=True))

        total = len(scheduled_tasks)
        if limit is not None and limit < total:
            start = self._schedule_assert_offset % total
            selected = (scheduled_tasks[start:] + scheduled_tasks[:start])[:limit]
            self._schedule_assert_offset = (start + limit) % total
            limit_reached = True
        else:
            selected = scheduled_tasks
            self._schedule_assert_offset = 0
            limit_reached = False
        created = repaired = repair_examined = repair_changed = repair_failed = repair_unchanged = 0

        for task_name, schedule in selected:
            c, r, ex, ch, fl, un = await self._reassert_single_schedule(task_name, schedule)
            created += c
            repaired += r
            repair_examined += ex
            repair_changed += ch
            repair_failed += fl
            repair_unchanged += un

        repair = (
            DispatchRepairResult(
                examined=repair_examined,
                changed=repair_changed,
                failed=repair_failed,
                unchanged=repair_unchanged,
                limit_reached=limit_reached,
            )
            if (repair_examined > 0 or limit_reached)
            else None
        )
        return ScheduleAssertionResult(created=created, repaired=repaired, repair=repair)

    async def _lookup_schedule_occurrence(
        self, task_name: "str", schedule: "ScheduleConfig"
    ) -> "tuple[Task[Any, Any], str, dict[str, Any], QueuedTaskRecord | None, QueuedTaskRecord | None]":
        task_obj = self.resolve_task(task_name)
        schedule_metadata = schedule.as_metadata()
        schedule_key = f"scheduled:{task_name}"
        existing = await self.get_queue_backend().get_task_by_key(schedule_key)
        active = existing if existing is not None and not existing.is_terminal else None
        return task_obj, schedule_key, schedule_metadata, existing, active

    def _resolve_schedule_execution_backend(self, task_obj: "Task[Any, Any]") -> "str":
        configured_execution = execution_backend_name(self._config.execution_backend)
        return self._resolve_cloud_tasks_overflow(
            record_execution=task_obj.execution_backend or configured_execution,
            task_timeout=task_obj.timeout,
            timeout=None,
            execution_profile=task_obj.execution_profile,
        )

    async def _create_schedule_occurrence(
        self,
        task_name: "str",
        task_obj: "Task[Any, Any]",
        *,
        schedule_key: "str",
        schedule_metadata: "dict[str, Any]",
        scheduled_at: "datetime",
        active: "QueuedTaskRecord | None",
        execution_backend: "str",
    ) -> "tuple[QueuedTaskRecord, bool]":
        metadata = self._schedule_occurrence_metadata(task_obj, schedule_metadata, scheduled_at)
        queue_backend = self.get_queue_backend()
        if active is not None and not await self.cancel_task(active.id):
            current = await queue_backend.get_task(active.id)
            if current is not None and not current.is_terminal:
                return current, False
        persisted_kwargs = await self._seal_kwargs(task_name, {})
        record = await queue_backend.enqueue(
            task_name,
            kwargs=persisted_kwargs,
            queue=task_obj.queue,
            key=schedule_key,
            max_retries=task_obj.retries,
            priority=task_obj.priority,
            scheduled_at=scheduled_at,
            expires_at=_resolve_expires_at(task_obj, expires_in=None, expires_at=None, scheduled_at=scheduled_at),
            execution_backend=execution_backend,
            execution_profile=task_obj.execution_profile,
            metadata=metadata,
        )
        return record, True

    async def _reassert_single_schedule(
        self, task_name: "str", schedule: "ScheduleConfig"
    ) -> "tuple[int, int, int, int, int, int]":
        task_obj, schedule_key, schedule_metadata, existing, active = await self._lookup_schedule_occurrence(
            task_name, schedule
        )
        if active is not None and active.metadata.get("schedule") == schedule_metadata:
            examined, changed, failed, unchanged = await self._repair_active_schedule_occurrence(active)
            return (0, changed, examined, changed, failed, unchanged)

        if (
            existing is not None
            and existing.is_terminal
            and existing.completed_at is not None
            and existing.metadata.get("schedule") == schedule_metadata
        ):
            scheduled_at = schedule.get_next_run(existing.completed_at)
        else:
            scheduled_at = schedule.get_next_run(use_initial_delay=existing is None)

        record_execution = self._resolve_schedule_execution_backend(task_obj)
        if self._beyond_scheduling_horizon(scheduled_at, execution_backend=record_execution):
            if existing is not None:
                await self._publish_schedule_rejected(existing)
                return (0, 0, 0, 0, 0, 0)
            self._reject_beyond_scheduling_horizon(task_name, scheduled_at, execution_backend=record_execution)

        record, created = await self._create_schedule_occurrence(
            task_name,
            task_obj,
            schedule_key=schedule_key,
            schedule_metadata=schedule_metadata,
            scheduled_at=scheduled_at,
            active=active,
            execution_backend=record_execution,
        )
        if not created:
            return (0, 0, 0, 0, 0, 0)
        examined, changed, failed, unchanged = await self._dispatch_schedule_occurrence(record)
        return (1, 0, examined, changed, failed, unchanged)

    async def _repair_active_schedule_occurrence(self, active: "QueuedTaskRecord") -> "tuple[int, int, int, int]":
        if active.status not in {"pending", "scheduled"}:
            return (0, 0, 0, 0)
        if active.execution_ref is not None or self._beyond_scheduling_horizon(
            active.scheduled_at, execution_backend=active.execution_backend
        ):
            try:
                exec_backend = self.get_execution_backend(active.execution_backend)
            except ValueError:
                return (0, 0, 0, 0)
            return (1, 0, 0, 1) if exec_backend.schedules_on_enqueue else (0, 0, 0, 0)
        return await self._dispatch_schedule_occurrence(active)

    async def _dispatch_schedule_occurrence(self, record: "QueuedTaskRecord") -> "tuple[int, int, int, int]":
        try:
            exec_backend = self.get_execution_backend(record.execution_backend)
        except ValueError:
            return (0, 0, 0, 0)
        if not exec_backend.schedules_on_enqueue:
            return (0, 0, 0, 0)
        try:
            ref = await exec_backend.schedule(self, record)
        except Exception:
            return (1, 0, 1, 0)
        if ref is not None:
            return (1, 1, 0, 0)
        return (1, 0, 0, 1)

    def _beyond_scheduling_horizon(
        self, scheduled_at: "datetime | None", *, execution_backend: "str | None" = None
    ) -> "bool":
        """Whether the configured transport would refuse to hold a delivery this far out.

        Returns:
            True when the schedule is past the backend's ceiling.
        """
        try:
            backend = self.get_execution_backend(execution_backend)
        except ValueError:
            return False
        horizon = backend.max_schedule_horizon
        return horizon is not None and scheduled_at is not None and scheduled_at > _utc_now() + horizon

    def _reject_beyond_scheduling_horizon(
        self, task_name: "str", scheduled_at: "datetime | None", *, execution_backend: "str | None" = None
    ) -> "None":
        """Refuse a recurrence the configured transport could never deliver.

        Raises:
            QueueConfigurationError: If the schedule is past the backend's ceiling.
        """
        if not self._beyond_scheduling_horizon(scheduled_at, execution_backend=execution_backend):
            return
        target_name = execution_backend or execution_backend_name(self._config.execution_backend)
        horizon = self.get_execution_backend(target_name).max_schedule_horizon
        msg = (
            f"Schedule for {task_name!r} is due beyond the {horizon} that "
            f"{target_name!r} will hold a delivery, "
            f"so the occurrence would never run."
        )
        raise QueueConfigurationError(msg)

    def _schedule_occurrence_metadata(
        self, task_obj: "Task[Any, Any]", schedule_metadata: "dict[str, Any]", scheduled_at: "datetime | None"
    ) -> "dict[str, Any]":
        """Build the metadata one occurrence of a recurring schedule runs under.

        Returns:
            The occurrence metadata.
        """
        metadata = task_obj.metadata({"schedule": schedule_metadata})
        metadata.setdefault("log_success", self._config.log_success)
        if self._config.retry_backoff is not None:
            metadata.setdefault("retry_backoff", _coerce_retry_backoff(self._config.retry_backoff).as_metadata())
        _validate_task_timeout(task_obj.timeout)
        initial_execution = task_obj.execution_backend or execution_backend_name(self._config.execution_backend)
        self._prepare_cloud_tasks_routing(
            record_execution=initial_execution,
            execution_profile=task_obj.execution_profile,
            task_timeout=task_obj.timeout,
            timeout=None,
            scheduled_at=scheduled_at,
            metadata=metadata,
        )
        return metadata

    async def _reschedule_if_needed(
        self, record: "QueuedTaskRecord", *, include_resident_only: "bool" = True
    ) -> "None":
        """Create a successor with current retries, retaining the persisted backoff."""
        schedule_data = record.metadata.get("schedule")
        if not isinstance(schedule_data, dict) or record.completed_at is None:
            return
        resident_only = bool(schedule_data.get("resident_only", False))
        if resident_only and not include_resident_only:
            return
        schedule = ScheduleConfig(
            task_name=str(schedule_data["task_name"]),
            cron=schedule_data.get("cron"),
            initial_delay=schedule_data.get("initial_delay", 0),
            interval=schedule_data.get("interval"),
            jitter=schedule_data.get("jitter", 0),
            timezone=str(schedule_data.get("timezone", "UTC")),
            resident_only=resident_only,
        )
        task_obj = self.resolve_task(record.task_name)
        scheduled_at = schedule.get_next_run(record.completed_at)
        if self._beyond_scheduling_horizon(scheduled_at, execution_backend=record.execution_backend):
            await self._publish_schedule_rejected(record)
            return
        expires_at = _resolve_expires_at(task_obj, expires_in=None, expires_at=None, scheduled_at=scheduled_at)
        next_metadata = {key: value for key, value in record.metadata.items() if key not in _PER_ATTEMPT_METADATA_KEYS}
        next_metadata["schedule"] = schedule.as_metadata()
        persisted_kwargs = await self._seal_kwargs(record.task_name, {})
        next_record = await self.get_queue_backend().enqueue(
            record.task_name,
            kwargs=persisted_kwargs,
            key=record.key,
            queue=record.queue,
            max_retries=task_obj.retries,
            priority=record.priority,
            scheduled_at=scheduled_at,
            expires_at=expires_at,
            execution_backend=record.execution_backend,
            execution_profile=record.execution_profile,
            metadata=next_metadata,
        )
        await self.schedule_persisted(next_record)

    async def _publish_schedule_rejected(self, record: "QueuedTaskRecord") -> "None":
        """Report a recurrence that stops because the transport cannot hold it.

        The phase names the backend that refused rather than repeating its
        configuration: the event travels wherever sinks go, and the delivery
        target and calling identity are not part of the news.
        """
        payload = {"phase": f"{record.execution_backend}.schedule_rejected"}
        await self.get_event_publisher().publish(
            _task_queue_event(
                record,
                "task.event",
                level="warning",
                message="Recurring schedule stopped: the next run is beyond the delivery horizon",
                payload=payload,
            )
        )
        self._log_task_event(
            "Recurring schedule stopped beyond the delivery horizon", record, level=logging.WARNING, payload=payload
        )

    async def _publish_cancel_refused(self, record: "QueuedTaskRecord", result: "ExecutionCancelResult") -> "None":
        payload = {
            "phase": f"{record.execution_backend}.cancel_failed",
            "result": result.status,
            "error": result.detail,
        }
        await self.get_event_publisher().publish(
            _task_queue_event(
                record,
                "task.event",
                level="warning",
                message="Remote execution cancellation was refused",
                payload=payload,
            )
        )
        self._log_task_event("Remote execution cancellation refused", record, level=logging.WARNING, payload=payload)

    async def publish_claim_lost(
        self,
        record: "QueuedTaskRecord",
        *,
        phase: "str",
        task_context: "TaskExecutionContext | None" = None,
        worker_id: "str | None" = None,
        expected_retry_count: "int | None" = None,
    ) -> "QueuedTaskRecord":
        """Publish an ownership-loss event and return the current record state.

        Returns:
            Current queue task record state.
        """
        current = await self.get_queue_backend().get_task(record.id) or record
        expected = record.retry_count if expected_retry_count is None else expected_retry_count
        payload = {
            "phase": phase,
            "expected_retry_count": expected,
            "current_status": current.status,
            "current_retry_count": current.retry_count,
        }
        message = "Queue task ownership lost"
        if task_context is not None:
            await task_context.lifecycle("task.claim_lost", message=message, payload=payload)
        else:
            await self.get_event_publisher().publish(
                _task_queue_event(
                    record,
                    "task.claim_lost",
                    worker_id=worker_id,
                    attempt=expected + 1,
                    message=message,
                    payload=payload,
                )
            )
        self._log_task_event(message, current, level=logging.WARNING, payload=payload)
        return current

    async def _publish_stale_failed_events(
        self, result: "StaleTaskRecoveryResult", *, worker_id: "str | None", include_resident_only: "bool" = True
    ) -> "None":
        if not result.failed_task_ids:
            return
        handler_needed_ids = set(result.handler_needed_task_ids)
        records_by_id = {
            record.id: record for record in await self.get_queue_backend().get_tasks(result.failed_task_ids)
        }
        for task_id in result.failed_task_ids:
            record = records_by_id.get(task_id)
            if record is None:
                continue
            requeue_on_stale = record.metadata.get("requeue_on_stale", True) is not False
            payload = {
                "status": record.status,
                "retry_count": record.retry_count,
                "max_retries": record.max_retries,
                "requeue_on_stale": requeue_on_stale,
                "handler_needed": record.id in handler_needed_ids,
            }
            message = record.error or "Task heartbeat stale"
            await self.get_event_publisher().publish(
                _task_queue_event(record, "task.stale_failed", worker_id=worker_id, message=message, payload=payload)
            )
            self._log_task_event(
                "Queue task failed after stale heartbeat", record, level=logging.ERROR, payload=payload
            )
            await self._invoke_task_hook(
                record, hook_attr="on_stale_failure", args=(record,), label="stale failure hook"
            )
            await self._invoke_final_failure_hook(record, RuntimeError(message))
            try:
                await self._reschedule_if_needed(record, include_resident_only=include_resident_only)
            except Exception:
                self._logger.warning(
                    "Failed to reschedule recurring task after stale failure",
                    exc_info=True,
                    extra={"queue_task_id": str(record.id), "queue_task_name": record.task_name},
                )

    async def _publish_expired_event(self, record: "QueuedTaskRecord", *, worker_id: "str | None") -> "None":
        payload = {
            "status": record.status,
            "retry_count": record.retry_count,
            "expires_at": record.expires_at.isoformat() if record.expires_at is not None else None,
        }
        await self.get_event_publisher().publish(
            _task_queue_event(
                record, "task.expired", worker_id=worker_id, message="Task expired before execution", payload=payload
            )
        )
        self._log_task_event("Queue task expired before execution", record, level=logging.WARNING, payload=payload)

    def _log_task_completed(self, record: "QueuedTaskRecord") -> "None":
        if not record.metadata.get("log_success", self._config.log_success):
            return
        raw_level = record.metadata.get("log_level")
        level = _LOG_LEVELS.get(raw_level.lower(), logging.INFO) if isinstance(raw_level, str) else logging.INFO
        self._log_task_event("Queue task completed", record, level=level)

    def _log_task_event(
        self,
        message: "str",
        record: "QueuedTaskRecord",
        *,
        level: "int",
        payload: "Mapping[str, object] | None" = None,
        exc_info: "BaseException | bool | None" = None,
    ) -> "None":
        if not self._logger.isEnabledFor(level):
            return
        formatted_exc_info = (
            (type(exc_info), exc_info, exc_info.__traceback__) if isinstance(exc_info, BaseException) else exc_info
        )
        self._logger.log(
            level,
            message,
            exc_info=formatted_exc_info,
            extra={
                "queue_task_id": str(record.id),
                "queue_task_name": record.task_name,
                "queue_task_queue": record.queue,
                "queue_task_status": record.status,
                "queue_task_retry_count": record.retry_count,
                "queue_task_max_retries": record.max_retries,
                "queue_task_execution_backend": record.execution_backend,
                "queue_task_execution_profile": record.execution_profile,
                "queue_task_description": record.metadata.get("description"),
                "queue_task_event_payload": dict(payload or {}),
            },
        )

    def _error_message(self, exc: "BaseException", record: "QueuedTaskRecord") -> "str":
        sanitizer = self._config.error_sanitizer
        if sanitizer is None:
            return str(exc)
        return sanitizer(exc, record)

    async def _invoke_task_hook(
        self, record: "QueuedTaskRecord", *, hook_attr: "str", args: "tuple[Any, ...]", label: "str"
    ) -> "None":
        try:
            task_obj = self.resolve_task(record.task_name)
        except KeyError:
            self._logger.warning(
                "Queue task %s skipped for unknown task",
                label,
                extra={"queue_task_id": str(record.id), "queue_task_name": record.task_name},
            )
            return
        hook = getattr(task_obj, hook_attr)
        if hook is None:
            return
        try:
            if _is_async_callable(hook):
                await hook(*args)
                return
            result = await _run_sync_callable(hook, args, {}, sync_executor=self._sync_executor)
            if isawaitable(result):
                await result
        except Exception:
            self._logger.warning(
                "Queue task %s failed",
                label,
                exc_info=True,
                extra={"queue_task_id": str(record.id), "queue_task_name": record.task_name},
            )

    async def _invoke_final_failure_hook(self, record: "QueuedTaskRecord", exc: "BaseException") -> "None":
        await self._invoke_task_hook(
            record, hook_attr="on_final_failure", args=(record, exc), label="final failure hook"
        )

    async def _seal_kwargs(self, task_name: "str", kwargs: "dict[str, Any]") -> "dict[str, Any]":
        protector = self._config.payload_protector
        if protector is None:
            return kwargs
        sealed = protector.seal(task_name, dict(kwargs))
        if isawaitable(sealed):
            sealed = await sealed
        return dict(sealed)

    async def _unseal_record(self, record: "QueuedTaskRecord") -> "QueuedTaskRecord":
        protector = self._config.payload_protector
        if protector is None:
            return record
        unsealed = protector.unseal(record.task_name, dict(record.kwargs))
        if isawaitable(unsealed):
            unsealed = await unsealed
        return replace(record, kwargs=dict(unsealed))


def _resolve_schedule_and_expiration(
    task_obj: "Task[Any, Any]",
    *,
    scheduled_at: "datetime | None",
    run_after: "float | timedelta | None",
    expires_in: "float | timedelta | None",
    expires_at: "datetime | None",
) -> "tuple[datetime | None, datetime | None]":
    if scheduled_at is not None and run_after is not None:
        msg = "Cannot specify both scheduled_at and run_after."
        raise ValueError(msg)
    if scheduled_at is not None:
        effective_scheduled_at: "datetime | None" = _ensure_utc_datetime(scheduled_at)
    elif run_after is not None:
        delta = _coerce_interval(run_after)
        effective_scheduled_at = _utc_now() + delta if delta is not None else None
    elif task_obj.scheduled_at is not None:
        effective_scheduled_at = _ensure_utc_datetime(task_obj.scheduled_at)
    elif task_obj.run_after is not None:
        effective_scheduled_at = _utc_now() + task_obj.run_after
    else:
        effective_scheduled_at = None
    return effective_scheduled_at, _resolve_expires_at(
        task_obj, expires_in=expires_in, expires_at=expires_at, scheduled_at=effective_scheduled_at
    )


def _resolve_expires_at(
    task_obj: "Task[Any, Any]",
    *,
    expires_in: "float | timedelta | None",
    expires_at: "datetime | None",
    scheduled_at: "datetime | None",
) -> "datetime | None":
    if expires_in is not None and expires_at is not None:
        msg = "Cannot specify both expires_in and expires_at."
        raise ValueError(msg)
    if expires_at is not None:
        return _ensure_utc_datetime(expires_at)
    if expires_in is not None:
        effective_expires_in = _coerce_interval(expires_in)
    elif task_obj.expires_at is not None:
        return _ensure_utc_datetime(task_obj.expires_at)
    else:
        effective_expires_in = task_obj.expires_in
    if effective_expires_in is None:
        return None
    if effective_expires_in < timedelta():
        msg = "expires_in must not be negative."
        raise ValueError(msg)
    return (scheduled_at or _utc_now()) + effective_expires_in


def _task_metadata(
    task_obj: "Task[Any, Any]",
    *,
    metadata: "dict[str, Any] | None",
    description: "str | None",
    log_level: "str | None",
    log_success: "bool | None",
    requeue_on_stale: "bool | None",
    retry_backoff: "float | RetryBackoff | None",
    default_retry_backoff: "float | RetryBackoff | None",
    timeout: "float | None",
) -> "dict[str, Any]":
    effective_metadata = task_obj.metadata(metadata)
    for key, value in (
        ("description", description),
        ("log_level", log_level),
        ("log_success", log_success),
        ("requeue_on_stale", requeue_on_stale),
        ("timeout", timeout),
    ):
        if value is not None:
            effective_metadata[key] = value
    if retry_backoff is not None:
        effective_metadata["retry_backoff"] = _coerce_retry_backoff(retry_backoff).as_metadata()
    elif default_retry_backoff is not None:
        effective_metadata.setdefault("retry_backoff", _coerce_retry_backoff(default_retry_backoff).as_metadata())
    _validate_task_timeout(effective_metadata.get("timeout"))
    return effective_metadata


def _task_queue_event(
    record: "QueuedTaskRecord",
    event_type: "str",
    *,
    worker_id: "str | None" = None,
    attempt: "int | None" = None,
    level: "str | None" = None,
    message: "str | None" = None,
    payload: "dict[str, Any] | None" = None,
) -> "QueueEvent":
    return QueueEvent(
        type=event_type,
        scope="task",
        task_id=str(record.id),
        task_name=record.task_name,
        queue=record.queue,
        worker_id=worker_id,
        execution_backend=record.execution_backend,
        execution_profile=record.execution_profile,
        attempt=record.retry_count + 1 if attempt is None else attempt,
        level=level,
        message=message,
        payload=payload if payload is not None else {},
    )


def _task_execution_context(
    record: "QueuedTaskRecord", *, worker_id: "str | None", event_publisher: "QueueEventPublisher"
) -> "TaskExecutionContext":
    return TaskExecutionContext(
        task_id=str(record.id),
        task_name=record.task_name,
        queue=record.queue,
        worker_id=worker_id,
        execution_backend=record.execution_backend,
        execution_profile=record.execution_profile,
        attempt=record.retry_count + 1,
        event_publisher=event_publisher,
    )


def _resolve_task_actor(task_obj: "Task[Any, Any]") -> "QueueEventActor | None":
    """Resolve a task's declared actor for this attempt.

    Returns:
        The resolved actor, or ``None`` when the task declares none.

    Raises:
        QueueConfigurationError: If a declared resolver returns a non-actor.
    """
    declared = task_obj.actor
    if declared is None or isinstance(declared, QueueEventActor):
        return declared
    resolved: Any = declared()
    if not isinstance(resolved, QueueEventActor):
        msg = (
            f"@task(actor=...) resolver for {task_obj.name!r} returned "
            f"{type(resolved).__name__}; QueueEventActor is required."
        )
        raise QueueConfigurationError(msg)
    return resolved


def _unwrap_type_hints_target(func: "object") -> "object":
    target: "Any" = inspect.unwrap(cast("Any", func))
    while isinstance(target, partial):
        target = inspect.unwrap(target.func)
    if inspect.isfunction(target) or inspect.ismethod(target):
        return target
    if inspect.isclass(target):
        return inspect.unwrap(target.__init__)
    if callable(target):
        call = getattr(type(target), "__call__", None)  # noqa: B004
        if call is not None:
            return inspect.unwrap(call)
    return target


def _resolve_partial_type_hints(
    target: "object", *, logger: "logging.Logger", task_name: "str", skipped: "frozenset[str]"
) -> "dict[str, Any]":
    """Resolve parameter annotations individually when another annotation is unavailable at runtime."""
    try:
        raw_annotations = inspect.get_annotations(cast("Any", target))
    except (NameError, TypeError, AttributeError):
        return {}
    globalns = getattr(target, "__globals__", None)
    if globalns is None:
        bound = getattr(target, "__func__", None)
        globalns = getattr(bound, "__globals__", None)
    if globalns is None:
        module = sys.modules.get(getattr(target, "__module__", ""))
        globalns = vars(module) if module is not None else {}

    def _annotation_holder() -> "None":
        return None

    hints: "dict[str, Any]" = {}
    for name, annotation in raw_annotations.items():
        if name in {"return", "_task_context"}:
            continue
        _annotation_holder.__annotations__ = {name: annotation}
        try:
            resolved = get_type_hints(_annotation_holder, globalns=globalns, include_extras=True)
        except (NameError, TypeError, AttributeError) as exc:
            if name not in skipped:
                logger.debug(
                    "Unable to resolve parameter annotation for task argument decoding",
                    extra={"queue_task_name": task_name, "queue_parameter": name, "error": str(exc)},
                )
            continue
        if name in resolved:
            hints[name] = resolved[name]
    return hints


def _convert_argument(value: "Any", annotation: "Any", *, task_name: "str", label: "str") -> "Any":
    if annotation is None or annotation is Any:
        return value
    try:
        return msgspec.convert(value, type=annotation, strict=False, str_keys=True)
    except (msgspec.ValidationError, NotImplementedError, TypeError, ValueError) as exc:
        msg = f"Failed to decode argument {label!r} for task {task_name!r}: {exc}"
        raise NonRetryableError(msg) from exc


def _publish_metric_attributes(
    *, queue: "str", task_name: "str", execution_backend: "str", execution_profile: "str | None"
) -> "dict[str, str]":
    return {
        "messaging.destination.name": queue,
        "queue.task.name": task_name,
        "queue.execution.backend": execution_backend,
        "queue.execution.profile": execution_profile or "",
    }


class _ExecutionObservability:
    """One execution's telemetry handles, kept together as they are always used together."""

    __slots__ = ("metric_attributes", "runtime", "span", "started_at")

    def __init__(
        self,
        runtime: "QueueObservabilityRuntimeProtocol",
        span: "Any | None",
        started_at: "float",
        metric_attributes: "dict[str, str]",
    ) -> "None":
        self.runtime = runtime
        self.span = span
        self.started_at = started_at
        self.metric_attributes = metric_attributes

    def record_exception(self, exc: "BaseException") -> "None":
        """Attach a failure to this execution's span."""
        self.runtime.record_exception(self.span, exc)

    def finish(self, status: "str") -> "None":
        """Close out the span and emit the duration and count for ``status``."""
        self.runtime.set_attribute(self.span, "queue.task.status", status)
        if status == "failed":
            self.runtime.set_status_error(self.span, "task failed")
        attributes = {**self.metric_attributes, "queue.task.status": status}
        self.runtime.record_duration(
            "litestar_queues.task.execution.duration", time.perf_counter() - self.started_at, attributes=attributes
        )
        self.runtime.record_counter("litestar_queues.task.execution", attributes=attributes)
        self.runtime.end_span(self.span)


def _start_execution_observability(
    runtime: "QueueObservabilityRuntimeProtocol | None", record: "QueuedTaskRecord", *, worker_id: "str | None" = None
) -> "_ExecutionObservability | None":
    if runtime is None or not runtime.enabled:
        return None
    parent_context = runtime.extract_trace_context(record.metadata)
    span_attributes = _queue_observability_attributes("process", record)
    span_attributes["queue.task.attempt"] = record.retry_count + 1
    span_attributes["messaging.message.id"] = str(record.id)
    if worker_id is not None:
        span_attributes["queue.worker.id"] = worker_id
    span = runtime.start_span(
        "litestar_queues.process", kind="consumer", attributes=span_attributes, parent=parent_context
    )
    return _ExecutionObservability(runtime, span, time.perf_counter(), _queue_metric_attributes(record))


def _external_attempt_ref(record: "QueuedTaskRecord") -> "str | None":
    """Return the provider resource this record's attempt owns, if any.

    ``None`` covers both a local attempt (no reference at all) and a dispatch
    still holding a reservation marker: in neither case is a provider resource
    known to exist, so there is nothing to cancel first. A dispatch that goes
    on to create one fences on its own status-checked finalize instead.

    Returns:
        The provider reference, or ``None`` when the attempt is not external.
    """
    execution_ref = record.execution_ref
    if execution_ref is None or is_external_dispatch_reservation(execution_ref):
        return None
    return execution_ref
