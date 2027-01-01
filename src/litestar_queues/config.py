"""Queue, worker, and dependency injection configuration models and protocols."""

import asyncio
import inspect
import logging
import os
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Literal, Protocol, cast, get_args, runtime_checkable

from litestar_queues._compat import get_litestar_di_symbols, resolve_app_dependency_scope
from litestar_queues.events.sinks import _call_optional_lifecycle, _raise_lifecycle_errors
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.namespace import DEFAULT_NAMESPACE, QueueNamespace
from litestar_queues.task import (
    RetryBackoff,
    _coerce_retry_backoff,
    _is_finite_number,
    get_default_service,
    set_default_service,
)

if TYPE_CHECKING:
    from collections.abc import Iterable
    from types import TracebackType

    from litestar.config.app import AppConfig
    from litestar.datastructures import State

    from litestar_queues.backends import BaseQueueBackend
    from litestar_queues.events import (
        QueueEventProducer,
        QueueEventPublisher,
        QueueEventsConfig,
        QueueEventSink,
        TaskExecutionContext,
    )
    from litestar_queues.events.typing import ChannelsLike
    from litestar_queues.execution import BaseExecutionBackend
    from litestar_queues.maintenance import QueueMaintenanceConfig
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.observability import ObservabilityConfig
    from litestar_queues.service import QueueService
    from litestar_queues.task import Task

__all__ = (
    "DEFAULT_STALE_AFTER",
    "STALE_REQUEUE_PRIORITY",
    "ExecutionBackendConfig",
    "ExecutionBackendConfigProtocol",
    "MigrationConfiguringBackend",
    "QueueBackendConfig",
    "QueueBackendConfigProtocol",
    "QueueConfig",
    "QueueNamespace",
    "StaleRequeuePriority",
    "TaskDependencyGroup",
    "TaskDependencyProvider",
    "TaskDependencyResolver",
    "TaskErrorSanitizer",
    "TaskPayloadProtector",
    "WorkerConfig",
    "WorkerPlacement",
    "execution_backend_name",
    "queue_backend_name",
)

DEFAULT_STALE_AFTER: "float" = 300.0
"""Default stale-running heartbeat age threshold in seconds."""

STALE_REQUEUE_PRIORITY: "StaleRequeuePriority" = "preserve"
"""Default stale-requeue policy: recovered work keeps the priority it was enqueued with."""

logger = logging.getLogger(__name__)
_DEFAULT_WORKER = cast("WorkerConfig", object())


def _is_positive_int(value: "object") -> "bool":
    return not isinstance(value, bool) and isinstance(value, int) and value > 0


def _cgroup_cpu_limit(
    *,
    cpu_max: "Path" = Path("/sys/fs/cgroup/cpu.max"),
    cpu_quota: "Path" = Path("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"),
    cpu_period: "Path" = Path("/sys/fs/cgroup/cpu/cpu.cfs_period_us"),
) -> "int | None":
    """Return the rounded-up cgroup v2 or v1 CPU quota when available."""
    with suppress(OSError, ValueError):
        quota_text, period_text = cpu_max.read_text(encoding="utf-8").split()
        if quota_text == "max":
            return None
        quota = int(quota_text)
        period = int(period_text)
        if quota > 0 and period > 0:
            return max(1, (quota + period - 1) // period)
    with suppress(OSError, ValueError):
        quota = int(cpu_quota.read_text(encoding="utf-8"))
        period = int(cpu_period.read_text(encoding="utf-8"))
        if quota > 0 and period > 0:
            return max(1, (quota + period - 1) // period)
    return None


def _effective_cpu_count() -> "int":
    """Return CPUs usable by this process, including a Linux cgroup quota."""
    counts: "list[int]" = []
    process_cpu_count = cast("Callable[[], int | None] | None", getattr(os, "process_cpu_count", None))
    if process_cpu_count is not None:
        with suppress(OSError):
            count = process_cpu_count()
            if count is not None and count > 0:
                counts.append(count)
    sched_getaffinity = cast("Callable[[int], set[int]] | None", getattr(os, "sched_getaffinity", None))
    if sched_getaffinity is not None:
        with suppress(OSError):
            affinity_count = len(sched_getaffinity(0))
            if affinity_count > 0:
                counts.append(affinity_count)
    host_count = os.cpu_count()
    if host_count is not None and host_count > 0:
        counts.append(host_count)
    cgroup_count = _cgroup_cpu_limit()
    if cgroup_count is not None:
        counts.append(cgroup_count)
    return max(1, min(counts, default=1))


def _default_sync_thread_pool_size() -> "int":
    """Match the modern Python executor default using process-usable CPUs."""
    return min(32, _effective_cpu_count() + 4)


class QueueBackendConfigProtocol(Protocol):
    """Protocol for typed queue backend configuration objects."""

    backend_name: "ClassVar[str]"


@runtime_checkable
class MigrationConfiguringBackend(Protocol):
    """Backend config that registers its own migrations during plugin init.

    A backend owns whatever application wiring its storage needs. ``QueuePlugin``
    only asks whether the configured backend provides this hook, so selecting one
    backend never imports another backend's package -- or requires its extra to be
    installed.
    """

    def configure_migrations(self, config: "QueueConfig") -> "None":
        """Register backend-owned migrations with the application."""
        ...


class ExecutionBackendConfigProtocol(Protocol):
    """Protocol for typed execution backend configuration objects."""

    backend_name: "ClassVar[str]"


QueueBackendConfig = str | QueueBackendConfigProtocol
"""Type alias for queue backend selectors."""

ExecutionBackendConfig = str | ExecutionBackendConfigProtocol
"""Type alias for execution backend selectors."""

WorkerPlacement = Literal["server", "asgi", "external"]
"""Which process owns the queue worker.

``server``
    The Litestar CLI server lifespan owns exactly one fresh worker process per
    ``litestar run`` invocation. This is the default.
``asgi``
    Each ASGI worker owns one queue worker inside its own application lifespan.
    Deliberately multiplicative with the web-worker count.
``external``
    Nothing is started automatically; a separate process manager runs
    ``litestar queues run``, or the caller executes tasks inline.
"""

_PLACEMENTS: "tuple[str, ...]" = get_args(WorkerPlacement)
_MANAGED_PLACEMENTS = ("server", "asgi")


def queue_backend_name(backend: "QueueBackendConfig") -> "str":
    """Return the registered queue backend name for a selector."""
    return backend if isinstance(backend, str) else backend.backend_name


def execution_backend_name(backend: "ExecutionBackendConfig") -> "str":
    """Return the registered execution backend name for a selector."""
    return backend if isinstance(backend, str) else backend.backend_name


class TaskDependencyProvider(Protocol):
    """Per-attempt async context manager supplying task keyword arguments.

    The queue enters this scope inside the attempt timeout, merges the yielded
    mapping into the task's keyword arguments, and awaits `__aexit__` exactly
    once for every attempt outcome: success, retryable failure, terminal
    failure, timeout, cancellation, claim loss, and shutdown interruption.

    `__aexit__` receives `asyncio.CancelledError` for timeout,
    cancellation, claim loss, and shutdown alike, because all four reach the
    attempt as a coroutine cancellation. Read `record` and `context` to
    distinguish outcomes; never the exception type. A truthy `__aexit__`
    return value is ignored: this is a resource scope, not an exception filter.

    An implementation that also owns process-level state may expose `open()`
    and `close()` (synchronous or asynchronous); `QueueService`
    includes them in its own lifecycle and partial-open rollback.

    A provider may expose `dependency_parameter_names(task)` to declare the
    parameters it supplies at execution. The queue excludes those parameters
    from the task payload signature and argument-based identity.

    A provider may also expose `bind_app_state(state) -> bool` and
    `unbind_app_state() -> None` to borrow an application-owned container from
    `app.state` during `QueuePlugin` startup and release it on shutdown.
    """

    def __call__(
        self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
    ) -> "AbstractAsyncContextManager[Mapping[str, object]]":
        """Return the attempt-scoped dependency context manager."""
        ...


TaskDependencyResolver = Callable[
    ["Task[..., object]", "QueuedTaskRecord", "TaskExecutionContext"], Awaitable[Mapping[str, object]]
]
"""User-supplied callable that resolves extra kwargs for a task before execution."""

TaskErrorSanitizer = Callable[["BaseException", "QueuedTaskRecord"], str]
"""User-supplied callable that converts task exceptions into persisted error messages."""


@runtime_checkable
class TaskPayloadProtector(Protocol):
    """Protocol for sealing task keyword arguments at rest and unsealing them on claim."""

    def seal(self, task_name: "str", kwargs: "dict[str, Any]") -> "dict[str, Any] | Awaitable[dict[str, Any]]":
        """Seal task keyword arguments before persisting them at rest."""
        ...

    def unseal(self, task_name: "str", kwargs: "dict[str, Any]") -> "dict[str, Any] | Awaitable[dict[str, Any]]":
        """Unseal persisted task keyword arguments upon claim."""
        ...


class TaskDependencyGroup:
    """Compose multiple task dependency providers and resolvers into one scope.

    Providers open in declaration order and close in reverse order, rolling back
    already-opened providers when an earlier ``open()`` fails. Close-only
    providers exposing ``close()`` are tracked once their position is reached.
    During execution, mappings merge in declaration order so later providers
    override earlier ones.
    """

    __slots__ = ("_bind_count", "_bound_providers", "_lock", "_open_services", "_opened_providers", "_providers")

    def __init__(self, providers: "Sequence[TaskDependencyProvider | TaskDependencyResolver]") -> "None":
        """Validate and store child dependency providers and resolvers.

        Raises:
            QueueConfigurationError: If ``providers`` is a bare string or bytes
                value, is not a sequence, or contains a non-callable entry.
        """
        raw_providers: "object" = providers
        if isinstance(raw_providers, (str, bytes)) or not isinstance(raw_providers, Sequence):
            msg = "TaskDependencyGroup requires a sequence of callable dependency providers or resolvers."
            raise QueueConfigurationError(msg)
        entries: "list[TaskDependencyProvider | TaskDependencyResolver]" = []
        for entry in raw_providers:
            if not callable(entry):
                msg = f"TaskDependencyGroup entries must be callable, not {type(entry).__name__}."
                raise QueueConfigurationError(msg)
            entries.append(cast("TaskDependencyProvider | TaskDependencyResolver", entry))
        self._providers = tuple(entries)
        self._opened_providers: "tuple[object, ...]" = ()
        self._bound_providers: "tuple[object, ...]" = ()
        self._bind_count = 0
        self._open_services = 0
        self._lock = asyncio.Lock()

    @property
    def providers(self) -> "tuple[TaskDependencyProvider | TaskDependencyResolver, ...]":
        """Child dependency providers and resolvers in declaration order."""
        return self._providers

    async def open(self) -> "None":
        """Open child providers in order on the first reference, rolling back on failure."""
        async with self._lock:
            if self._open_services > 0:
                self._open_services += 1
                return
            opened: "list[object]" = []
            try:
                for provider in self._providers:
                    has_open = await _call_optional_lifecycle(provider, "open")
                    if has_open or callable(getattr(provider, "close", None)):
                        opened.append(provider)
            except BaseException:
                for opened_provider in reversed(opened):
                    try:
                        await _call_optional_lifecycle(opened_provider, "close")
                    except BaseException:
                        logger.warning("Task dependency provider rollback failed", exc_info=True)
                raise
            self._opened_providers = tuple(opened)
            self._open_services = 1

    async def close(self) -> "None":
        """Release one service reference and close tracked child providers on the last."""
        async with self._lock:
            if self._open_services == 0:
                return
            self._open_services -= 1
            if self._open_services > 0:
                return
            opened = self._opened_providers
            self._opened_providers = ()
            errors: "list[BaseException]" = []
            for provider in reversed(opened):
                try:
                    await _call_optional_lifecycle(provider, "close")
                except BaseException as exc:  # noqa: BLE001 - attempt to close every tracked provider.
                    errors.append(exc)
            _raise_lifecycle_errors(errors, logger, "Task dependency provider close also failed")

    def bind_app_state(self, state: "Any") -> "bool":
        """Bind application state to child providers that support auto-binding.

        Returns:
            ``True`` when at least one child provider bound application state.
        """
        if self._bind_count > 0:
            self._bind_count += 1
            return True
        bound: "list[object]" = list(self._bound_providers)
        newly_bound: "list[object]" = []
        bound_any = False
        try:
            for provider in self._providers:
                bind_method = getattr(provider, "bind_app_state", None)
                if callable(bind_method) and bind_method(state):
                    if not any(existing is provider for existing in bound):
                        bound.append(provider)
                        newly_bound.append(provider)
                    bound_any = True
        except BaseException:
            for bound_provider in reversed(newly_bound):
                unbind_method = getattr(bound_provider, "unbind_app_state", None)
                if callable(unbind_method):
                    try:
                        unbind_method()
                    except BaseException:
                        logger.warning("Task dependency provider bind rollback failed", exc_info=True)
            raise
        self._bound_providers = tuple(bound)
        if bound_any:
            self._bind_count = 1
        return bound_any

    def unbind_app_state(self) -> "None":
        """Unbind previously bound child providers in reverse order."""
        if self._bind_count > 1:
            self._bind_count -= 1
            return
        self._bind_count = 0
        bound = self._bound_providers
        self._bound_providers = ()
        errors: "list[BaseException]" = []
        for provider in reversed(bound):
            unbind_method = getattr(provider, "unbind_app_state", None)
            if callable(unbind_method):
                try:
                    unbind_method()
                except BaseException as exc:  # noqa: BLE001 - attempt to unbind every bound provider.
                    errors.append(exc)
        _raise_lifecycle_errors(errors, logger, "Task dependency provider unbind also failed")

    def dependency_parameter_names(self, task: "Task[..., object]") -> "frozenset[str]":
        """Return the union of dependency parameter names declared by child providers."""
        names: "set[str]" = set()
        for provider in self._providers:
            declare = getattr(provider, "dependency_parameter_names", None)
            if callable(declare):
                names.update(cast("Iterable[str]", declare(task)))
        return frozenset(names)

    @asynccontextmanager
    async def __call__(
        self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
    ) -> "AsyncIterator[Mapping[str, object]]":
        """Enter each child provider or resolver in order and merge yielded mappings.

        Yields:
            The merged keyword arguments for this task attempt.

        Raises:
            TypeError: If a child provider or resolver does not return an async
                context manager or awaitable producing a mapping.
        """
        merged: "dict[str, object]" = {}
        async with AsyncExitStack() as stack:
            for provider in self._providers:
                result: "object" = provider(task, record, context)
                values: "object"
                if isinstance(result, AbstractAsyncContextManager):
                    values = await self._enter_no_suppress(
                        stack, cast("AbstractAsyncContextManager[Mapping[str, object]]", result)
                    )
                elif inspect.isawaitable(result):
                    values = await result
                else:
                    msg = (
                        f"Task dependency provider {provider!r} returned {type(result).__name__}, "
                        "expected an async context manager or awaitable mapping."
                    )
                    raise TypeError(msg)
                if not isinstance(values, Mapping):
                    msg = f"Task dependency provider {provider!r} returned {type(values).__name__}, expected a Mapping."
                    raise TypeError(msg)
                merged.update(values)
            yield merged

    @staticmethod
    async def _enter_no_suppress(
        stack: "AsyncExitStack", manager: "AbstractAsyncContextManager[Mapping[str, object]]"
    ) -> "object":
        values = await manager.__aenter__()

        async def _exit_no_suppress(
            exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "TracebackType | None"
        ) -> "bool":
            await manager.__aexit__(exc_type, exc_val, exc_tb)
            return False

        stack.push_async_exit(_exit_no_suppress)
        return values


StaleRequeuePriority = Literal["preserve"] | int | Callable[[int], int]
"""Priority policy applied to work recovered by the stale sweep.

``"preserve"`` keeps the original priority, an ``int`` is a ceiling clamp, and a
callable maps the current priority to the recovered one.
"""


@dataclass(slots=True)
class WorkerConfig:
    """Configuration shared by in-app and standalone workers."""

    placement: "WorkerPlacement" = "server"
    """Which process owns this worker; see `WorkerPlacement`."""

    id: "str | None" = None
    """Explicit worker identity; ``None`` uses a process-derived identifier."""

    batch_size: "int" = 10
    """Maximum task records claimed in one worker iteration."""

    poll_interval: "float" = 0.1
    """Base worker polling interval in seconds."""

    poll_backoff_max: "float | None" = 30.0
    """Maximum adaptive polling interval in seconds; ``None`` disables backoff."""

    poll_backoff_multiplier: "float" = 2.0
    """Multiplier applied after an empty polling iteration."""

    poll_jitter: "float" = 0.15
    """Symmetric polling jitter ratio from zero through one."""

    max_concurrency: "int" = 1
    """Maximum number of tasks executed concurrently."""

    queue_concurrency: "Mapping[str, int]" = field(default_factory=dict)
    """Per-worker concurrency caps for named queues."""

    heartbeat_interval: "float" = 30
    """Interval between bulk heartbeat writes in seconds."""

    heartbeat_jitter_fraction: "float" = 0.1
    """Positive heartbeat delay jitter ratio from zero through one."""

    heartbeat_miss_threshold: "int" = 2
    """Consecutive heartbeat misses tolerated before claim loss."""

    threaded_heartbeat: "bool" = False
    """Whether heartbeats run on a dedicated daemon thread instead of the main asyncio event loop."""

    cancel_on_claim_loss: "bool" = True
    """Whether heartbeat claim loss cancels the locally running coroutine.

    Writes are already fenced on the claim, but side effects are not: while a
    lost claim keeps running, a replacement worker executes the same record.
    Cancelling closes that duplicate-execution window. Set to ``False`` to let
    a lost attempt run to completion and have its terminal write rejected.
    """

    cancellation_poll_interval: "float" = 1.0
    """Interval between durable running-cancellation reconciliation passes."""

    reconcile_interval: "float" = 30
    """Interval between external-execution reconciliation passes in seconds."""

    stale_after: "float | None" = DEFAULT_STALE_AFTER
    """Running-task age threshold in seconds; defaults to ``300.0`` and scales up when ``heartbeat_interval * (heartbeat_miss_threshold + 1)`` is larger. ``None`` disables stale recovery."""

    stale_check_interval: "float" = 60.0
    """Interval between stale-task recovery passes in seconds."""

    expiry_check_interval: "float | None" = 60.0
    """Interval between pending-job expiration passes; ``None`` disables sweeps."""

    terminal_retention: "float | None" = None
    """Age threshold in seconds for in-worker terminal-record cleanup; ``None`` inherits backend ``terminal_ttl`` when set."""

    terminal_check_interval: "float" = 300.0
    """Interval between in-worker terminal-record cleanup passes in seconds."""

    graceful_shutdown_timeout: "float" = 30
    """Maximum graceful drain time in seconds."""

    final_cancel_timeout: "float" = 5
    """Maximum post-cancellation drain time in seconds."""

    hard_exit_timeout: "float | None" = 10.0
    """Wall-clock budget from forced shutdown to process exit; ``None`` disables the watchdog."""

    requeue_on_shutdown: "bool" = False
    """Whether cancelled executions are requeued after shutdown drain timeout."""

    max_interruptions: "int" = 3
    """Shutdown requeues an attempt may absorb before interruptions consume the retry budget."""

    startup_timeout: "float" = 30
    """Maximum time to wait for worker startup readiness in seconds."""

    queues: "tuple[str, ...]" = ()
    """Queue names claimed by this worker; empty claims every queue."""

    run_app_lifespan: "bool" = True
    """Whether standalone worker, consumer, and maintenance processes enter the Litestar application lifespan."""

    def __post_init__(self) -> "None":  # noqa: C901
        """Validate worker placement, concurrency, intervals, and adaptive polling."""
        if self.placement not in _PLACEMENTS:
            msg = f"WorkerConfig.placement must be one of {_PLACEMENTS}, not {self.placement!r}."
            raise QueueConfigurationError(msg)
        threaded_heartbeat: "object" = self.threaded_heartbeat
        if not isinstance(threaded_heartbeat, bool):
            msg = "WorkerConfig.threaded_heartbeat must be a bool."
            raise QueueConfigurationError(msg)
        positive_ints = {
            "batch_size": self.batch_size,
            "max_concurrency": self.max_concurrency,
            "heartbeat_miss_threshold": self.heartbeat_miss_threshold,
            "max_interruptions": self.max_interruptions,
        }
        for name, value in positive_ints.items():
            if not _is_positive_int(value):
                msg = f"WorkerConfig.{name} must be a positive integer greater than 0."
                raise QueueConfigurationError(msg)
        positive_numbers = {
            "poll_interval": self.poll_interval,
            "heartbeat_interval": self.heartbeat_interval,
            "cancellation_poll_interval": self.cancellation_poll_interval,
            "reconcile_interval": self.reconcile_interval,
            "stale_check_interval": self.stale_check_interval,
            "terminal_check_interval": self.terminal_check_interval,
            "graceful_shutdown_timeout": self.graceful_shutdown_timeout,
            "final_cancel_timeout": self.final_cancel_timeout,
            "startup_timeout": self.startup_timeout,
        }
        for name, number in positive_numbers.items():
            if not _is_finite_number(number) or number <= 0:
                msg = f"WorkerConfig.{name} must be greater than 0."
                raise QueueConfigurationError(msg)
        if self.poll_backoff_max is not None and (
            not _is_finite_number(self.poll_backoff_max) or self.poll_backoff_max < self.poll_interval
        ):
            msg = "WorkerConfig.poll_backoff_max must be greater than or equal to poll_interval."
            raise QueueConfigurationError(msg)
        if not _is_finite_number(self.poll_backoff_multiplier) or self.poll_backoff_multiplier < 1.0:
            msg = "WorkerConfig.poll_backoff_multiplier must be greater than or equal to 1.0."
            raise QueueConfigurationError(msg)
        for name, fraction in (
            ("poll_jitter", self.poll_jitter),
            ("heartbeat_jitter_fraction", self.heartbeat_jitter_fraction),
        ):
            if not _is_finite_number(fraction) or not 0.0 <= fraction <= 1.0:
                msg = f"WorkerConfig.{name} must be between 0.0 and 1.0, inclusive."
                raise QueueConfigurationError(msg)
        for name, optional_positive in (
            ("hard_exit_timeout", self.hard_exit_timeout),
            ("stale_after", self.stale_after),
            ("terminal_retention", self.terminal_retention),
        ):
            if optional_positive is not None and (not _is_finite_number(optional_positive) or optional_positive <= 0):
                msg = f"WorkerConfig.{name} must be greater than 0 when set."
                raise QueueConfigurationError(msg)
        if self.expiry_check_interval is not None and (
            not _is_finite_number(self.expiry_check_interval) or self.expiry_check_interval < 0
        ):
            msg = "WorkerConfig.expiry_check_interval must be greater than or equal to 0 when set."
            raise QueueConfigurationError(msg)
        for queue, cap in self.queue_concurrency.items():
            if not queue:
                msg = "WorkerConfig.queue_concurrency queue names must not be empty."
                raise QueueConfigurationError(msg)
            if not _is_positive_int(cap):
                msg = "WorkerConfig.queue_concurrency values must be positive integers greater than 0."
                raise QueueConfigurationError(msg)
            if self.queues and queue not in self.queues:
                msg = f"WorkerConfig.queue_concurrency contains {queue!r}, which is not in WorkerConfig.queues."
                raise QueueConfigurationError(msg)
        if self.stale_after == DEFAULT_STALE_AFTER:
            heartbeat_budget = self.heartbeat_interval * (self.heartbeat_miss_threshold + 1)
            self.stale_after = max(DEFAULT_STALE_AFTER, heartbeat_budget)


@dataclass(slots=True)
class QueueConfig:
    """Configuration for QueuePlugin."""

    namespace: "str" = DEFAULT_NAMESPACE
    """Root used to derive package-owned runtime identifiers."""

    queue_backend: "QueueBackendConfig" = "ephemeral"
    """Queue-record persistence backend selector or typed backend configuration."""

    execution_backend: "ExecutionBackendConfig" = "local"
    """Default placement backend used to execute claimed tasks."""

    execution_backends: "Sequence[ExecutionBackendConfig] | Mapping[str, ExecutionBackendConfig]" = ()
    """Additional execution backend configurations available for task routing."""

    task_dependency_resolver: "TaskDependencyResolver | None" = None
    """Per-attempt dependency resolver; ``None`` injects no additional task keyword arguments."""

    task_dependency_provider: "TaskDependencyProvider | None" = None
    """Per-attempt dependency scope; `None` opens no scope around the task body.

    Mutually exclusive with `task_dependency_resolver`. Use the resolver
    for stateless keyword arguments and the provider when the attempt must own a
    resource that has to be released on every outcome.
    """

    error_sanitizer: "TaskErrorSanitizer | None" = None
    """Persisted task-error formatter; ``None`` stores the default exception representation."""

    payload_protector: "TaskPayloadProtector | None" = None
    """Optional at-rest payload protector sealing task kwargs on enqueue and unsealing on claim."""

    worker: "WorkerConfig" = _DEFAULT_WORKER
    """Shared configuration for in-app and standalone workers."""

    service_dependency_key: "str | None" = None
    """Litestar dependency key for the injected queue service; ``None`` derives it from the namespace."""

    events_dependency_key: "str | None" = None
    """Litestar dependency key for the event producer; ``None`` derives it from the namespace."""

    events: "QueueEventsConfig | None" = None
    """Task-event capabilities; ``None`` disables delivery, streams, and history."""

    observability: "ObservabilityConfig | None" = None
    """Package telemetry configuration; ``None`` disables the observability runtime."""

    task_modules: "Sequence[str]" = ()
    """Module names imported during startup to register decorated tasks."""

    initialize_schedules: "bool" = True
    """Whether application startup synchronizes registered recurring schedules."""

    log_success: "bool" = False
    """Whether successful task completion emits an informational log by default."""

    sync_thread_pool_size: "int" = field(default_factory=_default_sync_thread_pool_size)
    """Maximum threads running synchronous tasks concurrently.

    Defaults to the cgroup-aware effective CPU count plus four, capped at 32.
    Threads are created on demand, so this is a ceiling rather than a startup cost.
    """

    sync_thread_name_prefix: "str | None" = None
    """Thread-name prefix for synchronous tasks; ``None`` derives it from the namespace."""

    scheduler_canary_task: "str | None" = None
    """Scheduler-health task name; ``None`` derives the package-owned default."""

    maintenance: "QueueMaintenanceConfig | None" = None
    """Automatic maintenance policy; ``None`` disables the maintenance loop."""

    max_argument_identity_bytes: "int | None" = None
    """Maximum canonical argument-identity size in bytes; ``None`` disables the bound."""

    stale_requeue_priority: "StaleRequeuePriority" = STALE_REQUEUE_PRIORITY
    """Priority applied to stale-recovered work; see `StaleRequeuePriority`."""

    retry_backoff: "float | RetryBackoff | None" = None
    """Default retry delay policy applied when a task or enqueue call omits ``retry_backoff``."""

    decode_arguments: "bool" = False
    """Whether task argument decoding is enabled when reading persisted arguments."""

    names: "QueueNamespace" = field(init=False)
    """Validated format-specific runtime-name renderer."""

    def __post_init__(self) -> "None":
        """Validate the synchronous task thread pool and the placement matrix."""
        self.names = QueueNamespace(self.namespace)
        if self.service_dependency_key is None:
            self.service_dependency_key = self.names.registration("service")
        if self.events_dependency_key is None:
            self.events_dependency_key = self.names.registration("events")
        if self.service_dependency_key == self.events_dependency_key:
            msg = "QueueConfig.service_dependency_key and QueueConfig.events_dependency_key must differ."
            raise QueueConfigurationError(msg)
        if self.sync_thread_name_prefix is None:
            self.sync_thread_name_prefix = self.names.resource()
        if self.scheduler_canary_task is None:
            self.scheduler_canary_task = self.names.package_task("scheduler", "heartbeat")
        if not _is_positive_int(self.sync_thread_pool_size):
            msg = "QueueConfig.sync_thread_pool_size must be greater than 0."
            raise QueueConfigurationError(msg)
        if self.max_argument_identity_bytes is not None and not _is_positive_int(self.max_argument_identity_bytes):
            msg = "QueueConfig.max_argument_identity_bytes must be a positive integer when set."
            raise QueueConfigurationError(msg)
        decode_arguments: "object" = self.decode_arguments
        if not isinstance(decode_arguments, bool):
            msg = "QueueConfig.decode_arguments must be a bool."
            raise QueueConfigurationError(msg)
        self._validate_task_modules()
        payload_protector: "object" = self.payload_protector
        if payload_protector is not None and not isinstance(payload_protector, TaskPayloadProtector):
            msg = "QueueConfig.payload_protector must implement TaskPayloadProtector."
            raise QueueConfigurationError(msg)
        if self.worker is _DEFAULT_WORKER:
            self.worker = WorkerConfig(placement=self._default_worker_placement())
        self._validate_task_dependencies()
        self._validate_stale_requeue_priority()
        self._validate_retry_backoff()
        self._validate_placement()

    def resolved_execution_backends(self) -> "dict[str, ExecutionBackendConfig]":
        """Return all configured execution backends keyed by registered backend name.

        Raises:
            QueueConfigurationError: If ``execution_backends`` is a bare string or
                bytes value, a mapping key does not match its backend name, or
                conflicting configurations are provided for the same backend.
        """
        raw_backends: "object" = self.execution_backends
        if isinstance(raw_backends, (str, bytes)):
            msg = (
                "QueueConfig.execution_backends must be a sequence or mapping of execution backend configs, "
                "not a bare string or bytes value."
            )
            raise QueueConfigurationError(msg)
        resolved: "dict[str, ExecutionBackendConfig]" = {
            execution_backend_name(self.execution_backend): self.execution_backend
        }
        entries: "Sequence[tuple[str | None, ExecutionBackendConfig]]"
        if isinstance(self.execution_backends, Mapping):
            entries = tuple(self.execution_backends.items())
        else:
            entries = tuple((None, cfg) for cfg in self.execution_backends)
        for key, cfg in entries:
            name = execution_backend_name(cfg)
            if key is not None and key != name:
                msg = f"QueueConfig.execution_backends key {key!r} does not match backend name {name!r}."
                raise QueueConfigurationError(msg)
            if name in resolved and resolved[name] != cfg:
                msg = f"QueueConfig.execution_backends defines conflicting configurations for backend {name!r}."
                raise QueueConfigurationError(msg)
            resolved[name] = cfg
        return resolved

    def _validate_placement(self) -> "None":
        """Reject storage, execution, and placement combinations that cannot work.

        Selectors are compared by registered name so validating a configuration
        never imports an optional backend or its driver extra.

        Raises:
            QueueConfigurationError: If the combination has no coherent owner.
        """
        resolved_backends = self.resolved_execution_backends()
        backend = queue_backend_name(self.queue_backend)
        execution = execution_backend_name(self.execution_backend)
        placement = self.worker.placement

        if placement in _MANAGED_PLACEMENTS and execution == "immediate":
            msg = (
                f"execution_backend='immediate' runs tasks inline at enqueue time, so "
                f"placement={placement!r} would start a worker with nothing to claim. "
                f"Use execution_backend='local', or placement='external'."
            )
            raise QueueConfigurationError(msg)
        if "cloudtasks" in resolved_backends:
            if isinstance(resolved_backends["cloudtasks"], str):
                msg = (
                    "execution_backend='cloudtasks' has no defaults for the project, queue, "
                    "delivery target, or audience. Configure it as "
                    "execution_backend=CloudTasksExecutionConfig(...)."
                )
                raise QueueConfigurationError(msg)
            if backend in {"memory", "ephemeral"}:
                msg = (
                    "execution_backend='cloudtasks' delivers each record to a separate process, "
                    "which cannot reach process-local storage. Use a shared persistent queue backend."
                )
                raise QueueConfigurationError(msg)
            overflow_target = getattr(resolved_backends["cloudtasks"], "overflow_execution_backend", None)
            if overflow_target is not None and (
                overflow_target == "cloudtasks" or overflow_target not in resolved_backends
            ):
                msg = (
                    "CloudTasksExecutionConfig.overflow_execution_backend must reference a backend "
                    "registered in QueueConfig.execution_backends."
                )
                raise QueueConfigurationError(msg)
        if (
            "cloudrun" in resolved_backends
            and not isinstance(resolved_backends["cloudrun"], str)
            and getattr(resolved_backends["cloudrun"], "deferred_scheduler", None) == "cloudtasks"
            and ("cloudtasks" not in resolved_backends or isinstance(resolved_backends["cloudtasks"], str))
        ):
            msg = (
                "CloudRunExecutionConfig(deferred_scheduler='cloudtasks') requires a typed "
                "CloudTasksExecutionConfig registered in QueueConfig.execution_backends."
            )
            raise QueueConfigurationError(msg)
        if execution == "cloudtasks" and placement != "external":
            msg = (
                "execution_backend='cloudtasks' schedules work itself and requires WorkerConfig(placement='external')."
            )
            raise QueueConfigurationError(msg)
        if (
            execution == "cloudrun"
            and not isinstance(self.execution_backend, str)
            and getattr(self.execution_backend, "schedules_on_enqueue", False)
            and placement != "external"
        ):
            msg = (
                "execution_backend='cloudrun' with schedules_on_enqueue=True schedules work itself "
                "and requires WorkerConfig(placement='external')."
            )
            raise QueueConfigurationError(msg)
        if backend == "memory" and placement == "server":
            msg = (
                "queue_backend='memory' is process-local, so a separate server-owned worker "
                "process could never see its records. Use WorkerConfig(placement='asgi') for "
                "in-process workers, WorkerConfig(placement='external') for inline or external "
                "execution, the default queue_backend='ephemeral' for zero-setup background work, "
                "or a persistent backend."
            )
            raise QueueConfigurationError(msg)

    @property
    def signature_namespace(self) -> "dict[str, Any]":
        """Names Litestar must resolve for handler signatures using quoted annotations.

        Route handlers that import ``QueueService``, ``QueueEventProducer``,
        ``NamedDependency``, or ``TypeDependency`` under ``TYPE_CHECKING`` rely
        on this namespace on both Litestar 2 and Litestar 3 (``litestar.di`` is
        not in Litestar's built-in global signature names). Litestar 2 dependency
        providers also resolve their quoted return annotations here, while
        Litestar 3 ``Provider`` callables bind runtime annotations directly.

        Nothing else belongs here. Config, backend, worker, and event types are
        named in application setup code, not in handler signatures, and a
        handler that does annotate one has already imported it. Registering the
        whole public API instead made ``QueuePlugin.on_app_init`` import every
        installed adapter on every application startup, which defeated the
        package's lazy-import boundary and charged applications for extras they
        never selected.
        """
        from litestar_queues.events import QueueEventProducer
        from litestar_queues.service import QueueService

        namespace: "dict[str, Any]" = {"QueueEventProducer": QueueEventProducer, "QueueService": QueueService}
        di_symbols = get_litestar_di_symbols()
        if di_symbols.named_dependency is not None:
            namespace["NamedDependency"] = di_symbols.named_dependency
        if di_symbols.type_dependency is not None:
            namespace["TypeDependency"] = di_symbols.type_dependency
        return namespace

    @property
    def dependencies(self) -> "dict[str, Any]":
        """Dependency providers for Litestar's DI system."""
        return self._build_named_dependencies(scope="handler")

    def _register_plugin_dependencies(self, app_config: "AppConfig", *, register_typed: "bool") -> "None":
        """Register Litestar 2 Provide or Litestar 3 Provider bindings on ``app_config``."""
        app_scope = resolve_app_dependency_scope(app_config)
        dependencies = cast("dict[Any, Any]", app_config.dependencies)
        named_dependencies = self._build_named_dependencies(scope=app_scope)
        overridden_named_keys = {key for key in named_dependencies if key in dependencies}
        for key, provider in named_dependencies.items():
            dependencies.setdefault(key, provider)
        if register_typed:
            for target_type, provider in self._build_v3_type_dependencies(
                scope=app_scope, overridden_named_keys=overridden_named_keys
            ).items():
                dependencies.setdefault(target_type, provider)

    def _build_named_dependencies(self, *, scope: "str") -> "dict[str, Any]":
        service_key = cast("str", self.service_dependency_key)
        events_key = cast("str", self.events_dependency_key)
        di_symbols = get_litestar_di_symbols()
        if di_symbols.provider is None:
            provide = cast("Any", di_symbols.provide)
            return {
                service_key: provide(self.provide_service_dependency),
                events_key: provide(self.provide_event_producer_dependency),
            }
        from litestar.datastructures import State

        from litestar_queues.events import QueueEventProducer
        from litestar_queues.service import QueueService

        return {
            service_key: di_symbols.provider(
                _build_v3_state_provider(State, QueueService, self.get_service),
                key=service_key,
                kind="named",
                scope=scope,
                sync_to_thread=False,
            ),
            events_key: di_symbols.provider(
                _build_v3_state_provider(State, QueueEventProducer, self._resolve_event_producer),
                key=events_key,
                kind="named",
                scope=scope,
                sync_to_thread=False,
            ),
        }

    def _build_v3_type_dependencies(
        self, *, scope: "str", overridden_named_keys: "frozenset[str] | set[str]" = frozenset()
    ) -> "dict[Any, Any]":
        di_symbols = get_litestar_di_symbols()
        if di_symbols.provider is None or di_symbols.dependency is None:
            return {}

        from litestar_queues.events import QueueEventProducer
        from litestar_queues.service import QueueService

        service_key = cast("str", self.service_dependency_key)
        events_key = cast("str", self.events_dependency_key)
        service_scope = "handler" if service_key in overridden_named_keys else scope
        events_scope = "handler" if events_key in overridden_named_keys else scope

        return {
            QueueService: _build_v3_type_alias_provider(
                di_symbols.provider,
                di_symbols.dependency,
                named_key=service_key,
                target_type=QueueService,
                scope=service_scope,
            ),
            QueueEventProducer: _build_v3_type_alias_provider(
                di_symbols.provider,
                di_symbols.dependency,
                named_key=events_key,
                target_type=QueueEventProducer,
                scope=events_scope,
            ),
        }

    def _resolve_event_producer(self, state: "State") -> "QueueEventProducer":
        from litestar_queues.events import QueueEventProducer

        state_key = self.event_publisher_state_key
        if state_key not in state:
            msg = (
                "Queue event publisher is not available in app state under "
                f"{state_key!r}; ensure QueuePlugin startup has completed before "
                "resolving queue events."
            )
            raise RuntimeError(msg)
        return QueueEventProducer(state[state_key])

    @property
    def service_state_key(self) -> "str":
        """Litestar state key holding the queue service."""
        return self.names.registration("service")

    @property
    def worker_state_key(self) -> "str":
        """Litestar state key holding the in-process worker."""
        return self.names.registration("worker")

    @property
    def event_publisher_state_key(self) -> "str":
        """Litestar state key holding the event publisher."""
        return self.names.registration("event", "publisher")

    @property
    def event_channels_state_key(self) -> "str":
        """Litestar state key holding the resolved channels backend."""
        return self.names.registration("event", "channels")

    @property
    def observability_runtime_state_key(self) -> "str":
        """Litestar state key holding the observability runtime."""
        return self.names.registration("observability", "runtime")

    @property
    def maintenance_name(self) -> "str":
        """Distributed maintenance coordination name."""
        return self.names.coordination("maintenance")

    def get_service(self, state: "State | None" = None) -> "QueueService":
        """Return a QueueService for this configuration."""
        from litestar_queues.service import QueueService

        if state is None:
            return QueueService(self)

        state_key = self.service_state_key
        if state_key not in state:
            msg = (
                f"QueueService is not available in app state under {state_key!r}; "
                "ensure QueuePlugin startup has completed before resolving the queue service."
            )
            raise RuntimeError(msg)

        cached = state[state_key]
        if isinstance(cached, QueueService):
            return cached

        msg = f"QueueService has not been opened in app state under {state_key!r}; found {type(cached).__name__}."
        raise RuntimeError(msg)

    @asynccontextmanager
    async def provide_service(self, *, bind_default: "bool" = True) -> "AsyncIterator[QueueService]":
        """Open a QueueService for this configuration and optionally bind it as default.

        Args:
            bind_default: Whether to bind the opened service with ``set_default_service()``
                for the duration of the context, restoring the previous default on exit
                only when it is still the active default.

        Yields:
            The opened ``QueueService``.
        """
        from litestar_queues.service import QueueService

        async with QueueService(self) as service:
            if not bind_default:
                yield service
                return
            previous = get_default_service()
            set_default_service(service)
            try:
                yield service
            finally:
                if get_default_service() is service:
                    set_default_service(previous)

    def get_queue_backend(self) -> "BaseQueueBackend":
        """Return a configured queue backend instance."""
        from litestar_queues.backends import get_queue_backend

        return get_queue_backend(self.queue_backend, config=self)

    def get_execution_backend(self, name: "str | None" = None) -> "BaseExecutionBackend":
        """Return a configured execution backend instance."""
        from litestar_queues.execution import get_execution_backend

        if name is None:
            return get_execution_backend(self.execution_backend, config=self)
        resolved = self.resolved_execution_backends()
        selector: "ExecutionBackendConfig" = resolved.get(name, name)
        return get_execution_backend(selector, config=self)

    def get_event_publisher(
        self, *, channels_backend: "ChannelsLike | None" = None, manage_channels_lifecycle: "bool" = False
    ) -> "QueueEventPublisher":
        """Return a configured queue event publisher.

        Args:
            channels_backend: Fallback live sink target used only when
                ``QueueEventsConfig.channels`` is unset. ``QueuePlugin`` passes the
                app's registered ``ChannelsPlugin`` here so event delivery
                needs no manual channel wiring.
            manage_channels_lifecycle: Whether the publisher owns the resolved
                Channels target lifecycle.
        """
        from litestar_queues.events import (
            ChannelsQueueEventSink,
            CompositeQueueEventSink,
            NoopQueueEventSink,
            QueueEventPublisher,
        )

        events_config = self.events
        if events_config is None or events_config.delivery is None:
            sink: "QueueEventSink" = NoopQueueEventSink()
            return QueueEventPublisher(sink, namespace=self.names)
        delivery = events_config.delivery
        sinks: "list[QueueEventSink]" = []
        live_backend: "ChannelsLike | None"
        if events_config.channels is False:
            live_backend = None
        elif events_config.channels is not None:
            live_backend = events_config.channels
        else:
            live_backend = channels_backend
        if live_backend is not None:
            sinks.append(
                ChannelsQueueEventSink(
                    live_backend,
                    manage_lifecycle=manage_channels_lifecycle,
                    max_payload_bytes=delivery.max_payload_bytes,
                    payload_size_estimator=delivery.payload_size_estimator,
                )
            )
        sinks.extend(delivery.sinks)
        if not sinks:
            msg = "EventDeliveryConfig requires events.channels, an app ChannelsPlugin, or at least one custom sink."
            raise QueueConfigurationError(msg)
        sink = (
            sinks[0]
            if len(sinks) == 1
            else CompositeQueueEventSink(sinks, strict=delivery.strict, namespace=self.names)
        )
        return QueueEventPublisher(
            sink,
            buffer_config=delivery.buffer,
            strict=delivery.strict,
            publish_task_channel=delivery.publish_task_channel,
            publish_queue_channel=delivery.publish_queue_channel,
            publish_global_lifecycle=delivery.publish_global_lifecycle,
            namespace=self.names,
        )

    async def provide_service_dependency(self, state: "State") -> "AsyncIterator[QueueService]":
        """Yield the application-scoped QueueService for Litestar dependency injection."""
        yield self.get_service(state)

    async def provide_event_producer_dependency(self, state: "State") -> "AsyncIterator[QueueEventProducer]":
        """Yield the application-scoped QueueEventProducer for Litestar dependency injection."""
        yield self._resolve_event_producer(state)

    def _validate_task_modules(self) -> "None":
        raw_modules: "object" = self.task_modules
        if isinstance(raw_modules, (str, bytes)) or not isinstance(raw_modules, Sequence):
            msg = "QueueConfig.task_modules must be a sequence of module name strings, not a bare string."
            raise QueueConfigurationError(msg)
        normalized: "list[str]" = []
        for entry in raw_modules:
            if not isinstance(entry, str):
                msg = f"QueueConfig.task_modules entries must be strings, not {type(entry).__name__}."
                raise QueueConfigurationError(msg)
            normalized.append(entry)
        self.task_modules = tuple(normalized)

    def _default_worker_placement(self) -> "WorkerPlacement":
        execution = execution_backend_name(self.execution_backend)
        if execution == "immediate" or self._is_self_scheduling_execution():
            return "external"
        if queue_backend_name(self.queue_backend) == "memory":
            return "asgi"
        return "server"

    def _is_self_scheduling_execution(self) -> "bool":
        execution = execution_backend_name(self.execution_backend)
        if execution == "cloudtasks":
            return True
        if execution == "cloudrun" or (
            not isinstance(self.execution_backend, str) and hasattr(self.execution_backend, "schedules_on_enqueue")
        ):
            return (
                True
                if isinstance(self.execution_backend, str)
                else bool(getattr(self.execution_backend, "schedules_on_enqueue", False))
            )
        factory = sys.modules.get("litestar_queues.execution.factory")
        registry = getattr(factory, "_execution_backend_registry", None)
        backend_cls = registry.get(execution) if isinstance(registry, Mapping) else None
        if backend_cls is None:
            return False
        attr = getattr(backend_cls, "schedules_on_enqueue", False)
        if isinstance(attr, bool):
            return attr
        if isinstance(attr, property) and attr.fget is not None:
            base_cls = getattr(sys.modules.get("litestar_queues.execution.base"), "BaseExecutionBackend", None)
            if attr is getattr(base_cls, "schedules_on_enqueue", None):
                return False
            with suppress(TypeError, ValueError, QueueConfigurationError):
                return bool(backend_cls().schedules_on_enqueue)
        return False

    def _validate_task_dependencies(self) -> "None":
        """Reject configuring both task dependency hooks.

        Raises:
            QueueConfigurationError: If a resolver and a provider are both set.
        """
        if self.task_dependency_resolver is not None and self.task_dependency_provider is not None:
            msg = (
                "QueueConfig sets both task_dependency_resolver and task_dependency_provider. "
                "Two mappings merging into one task call has no defined precedence. "
                "Use task_dependency_provider when the attempt owns a resource, or "
                "task_dependency_resolver when it only supplies stateless keyword arguments."
            )
            raise QueueConfigurationError(msg)

    def _validate_stale_requeue_priority(self) -> "None":
        """Reject a stale-requeue policy that is neither ``"preserve"``, a priority, nor a mapper.

        Raises:
            QueueConfigurationError: If the configured policy cannot be applied.
        """
        policy = self.stale_requeue_priority
        if callable(policy) or policy == "preserve":
            return
        if isinstance(policy, bool) or not isinstance(policy, int) or policy < 0:
            msg = (
                "QueueConfig.stale_requeue_priority must be 'preserve', a non-negative priority ceiling, "
                f"or a callable mapping the old priority to the new one, not {policy!r}."
            )
            raise QueueConfigurationError(msg)

    def _validate_retry_backoff(self) -> "None":
        """Validate and normalize the default retry backoff policy.

        Raises:
            QueueConfigurationError: If ``retry_backoff`` is not a valid delay or ``RetryBackoff``.
        """
        if self.retry_backoff is None:
            return
        try:
            self.retry_backoff = _coerce_retry_backoff(self.retry_backoff)
        except (TypeError, ValueError) as exc:
            msg = f"QueueConfig.retry_backoff is invalid: {exc}"
            raise QueueConfigurationError(msg) from exc


def _build_v3_state_provider(
    state_cls: "type[State]", return_type: "type[Any]", resolver: "Callable[[State], Any]"
) -> "Callable[[State], Any]":
    """Create a synchronous Litestar 3 ``Provider`` callable accepting runtime ``State``."""

    def provide_from_state(state: "State") -> "Any":
        return resolver(state)

    provide_from_state.__signature__ = inspect.Signature(  # type: ignore[attr-defined]
        parameters=[inspect.Parameter("state", inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=state_cls)],
        return_annotation=return_type,
    )
    provide_from_state.__annotations__ = {"state": state_cls, "return": return_type}
    return provide_from_state


def _build_v3_type_alias_provider(
    provider_cls: "Any", dependency_fn: "Any", *, named_key: "str", target_type: "type[Any]", scope: "str"
) -> "Any":
    """Create a Litestar 3 typed ``Provider`` delegating to an existing named dependency key."""
    target_any: "Any" = target_type
    value_annotation = Annotated[target_any, dependency_fn(key=named_key, kind="named")]

    def provide_by_type(value: "Any") -> "Any":
        return value

    provide_by_type.__signature__ = inspect.Signature(  # type: ignore[attr-defined]
        parameters=[inspect.Parameter("value", inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=value_annotation)],
        return_annotation=target_type,
    )
    provide_by_type.__annotations__ = {"value": value_annotation, "return": target_type}
    return provider_cls(provide_by_type, key=target_type, kind="type", scope=scope, sync_to_thread=False)
