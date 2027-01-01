import subprocess
import sys
import tomllib
from datetime import UTC
from inspect import signature
from pathlib import Path

import pytest

import litestar_queues


def test_public_exports() -> "None":
    """Test that the package exposes the public queue API.

    Optional backends (advanced_alchemy, sqlspec, redis, valkey) are NOT in the
    top-level public API and must be imported explicitly from their submodules.
    The factory imports them lazily on first lookup.
    """
    import litestar_queues
    from litestar_queues import (
        CloudRunExecutionBackend,
        CloudRunExecutionConfig,
        CloudRunExecutionStatus,
        EventDeliveryConfig,
        EventHistoryConfig,
        EventStreamConfig,
        ExecutionBackendConfig,
        ExecutionBackendConfigProtocol,
        HeartbeatTouch,
        HeartbeatTouchResult,
        ImmediateExecutionBackend,
        InMemoryQueueBackend,
        LocalExecutionBackend,
        QueueBackendConfig,
        QueueBackendConfigProtocol,
        QueueConfig,
        QueuedTaskRecord,
        QueueError,
        QueueEventsConfig,
        QueuePlugin,
        QueueService,
        ScheduleConfig,
        StaleTaskRecoveryResult,
        Task,
        TaskExitCode,
        TaskReservation,
        TaskResult,
        Worker,
        WorkerConfig,
        beat,
        consume_one,
        get_execution_backend_class,
        get_queue_backend_class,
        get_scheduled_tasks,
        get_task_registry,
        list_execution_backends,
        list_queue_backends,
        run_task,
        task,
    )

    expected_exports = {
        "BaseExecutionBackend",
        "BaseQueueBackend",
        "CloudRunExecutionBackend",
        "CloudRunExecutionConfig",
        "CloudRunExecutionStatus",
        "TaskRequest",
        "EventDeliveryConfig",
        "EventHistoryConfig",
        "EventStreamConfig",
        "ExecutionBackendConfig",
        "ExecutionBackendConfigProtocol",
        "FinalFailureHandler",
        "HeartbeatTouch",
        "HeartbeatTouchResult",
        "ImmediateExecutionBackend",
        "InMemoryQueueBackend",
        "LocalExecutionBackend",
        "QueueBackendConfig",
        "QueueBackendConfigProtocol",
        "QueuedTaskRecord",
        "QueueConfig",
        "QueueEventsConfig",
        "QueueError",
        "QueuePlugin",
        "QueueService",
        "ScheduleConfig",
        "StaleTaskRecoveryResult",
        "Task",
        "TaskExitCode",
        "TaskPayloadProtector",
        "TaskResult",
        "TaskReservation",
        "Worker",
        "WorkerConfig",
        "beat",
        "consume_one",
        "discover_tasks",
        "get_execution_backend_class",
        "get_queue_backend_class",
        "get_scheduled_tasks",
        "get_task_registry",
        "list_execution_backends",
        "list_queue_backends",
        "run_task",
        "task",
    }
    forbidden_exports = {
        "SQLAlchemyBackend",
        "RedisBackendConfig",
        "RedisQueueBackend",
        "SQLSpecQueueBackend",
        "ValkeyBackendConfig",
        "ValkeyQueueBackend",
    }

    assert expected_exports.issubset(set(litestar_queues.__all__))
    assert forbidden_exports.isdisjoint(set(litestar_queues.__all__))
    assert QueueConfig().queue_backend == "ephemeral"
    assert EventDeliveryConfig().buffer is not None
    assert EventHistoryConfig().batch_size == 20
    assert EventStreamConfig().transports == {"sse", "websocket"}
    assert QueueEventsConfig is not None
    assert QueueBackendConfig is not None
    assert ExecutionBackendConfig is not None
    assert QueueBackendConfigProtocol is not None
    assert ExecutionBackendConfigProtocol is not None
    heartbeat_touch = HeartbeatTouch(task_id=QueuedTaskRecord(task_name="example").id, expected_retry_count=0)
    assert heartbeat_touch.metadata_patch is None
    assert HeartbeatTouchResult().touched_task_ids == set()
    assert HeartbeatTouchResult().missed_task_ids == set()
    assert get_queue_backend_class("memory") is InMemoryQueueBackend
    assert {"advanced-alchemy", "memory", "redis", "sqlspec", "valkey"}.issubset(set(list_queue_backends()))
    assert get_execution_backend_class("cloudrun") is CloudRunExecutionBackend
    assert get_execution_backend_class("immediate") is ImmediateExecutionBackend
    assert get_execution_backend_class("local") is LocalExecutionBackend
    assert {"cloudrun", "immediate", "local"}.issubset(set(list_execution_backends()))
    assert QueuePlugin().config.queue_backend == "ephemeral"
    assert QueuePlugin().config.execution_backend == "local"
    assert QueuePlugin().config.worker.placement == "server"
    assert QueueService(QueueConfig()).config.queue_backend == "ephemeral"
    assert QueueService(QueueConfig()).config.execution_backend == "local"
    assert issubclass(QueueError, Exception)
    assert ScheduleConfig(task_name="example", interval=1).task_name == "example"
    assert StaleTaskRecoveryResult().requeued == 0
    assert QueuedTaskRecord(task_name="example").task_name == "example"
    assert CloudRunExecutionBackend is not None
    assert CloudRunExecutionConfig(project_id="example", job_name="worker").resolve_job_name() == "worker"
    assert CloudRunExecutionStatus().running is True
    assert Task is not None
    assert TaskResult is not None
    assert TaskReservation is not None
    assert Worker is not None
    assert WorkerConfig().placement == "server"
    assert TaskExitCode.SUCCESS.value == 0
    assert callable(consume_one)
    assert callable(run_task)
    assert callable(beat)
    assert get_task_registry() == {}
    assert get_scheduled_tasks() == {}
    assert callable(task)


def test_cloud_tasks_execution_surface_is_publicly_exported() -> "None":
    """Choosing Cloud Tasks is application setup code, so the typed config is a root export.

    The backend itself stays lazy: naming it here must not import
    ``google-cloud-tasks``, which is an extra.
    """
    import litestar_queues
    from litestar_queues import (
        CloudTasksExecutionBackend,
        CloudTasksExecutionConfig,
        CloudTasksOIDCGuard,
        get_execution_backend_class,
        list_execution_backends,
    )
    from litestar_queues.execution.cloudtasks import CloudTasksOIDCGuard as SubmoduleCloudTasksOIDCGuard

    assert {"CloudTasksExecutionBackend", "CloudTasksExecutionConfig", "CloudTasksOIDCGuard"}.issubset(
        set(litestar_queues.__all__)
    )
    assert CloudTasksExecutionConfig.backend_name == "cloudtasks"
    assert CloudTasksOIDCGuard is SubmoduleCloudTasksOIDCGuard
    assert get_execution_backend_class("cloudtasks") is CloudTasksExecutionBackend
    assert "cloudtasks" in list_execution_backends()


def test_enqueue_many_uses_task_request_vocabulary() -> "None":
    """Bulk enqueue parameters describe submitted task requests."""
    from litestar_queues.backends import BaseQueueBackend
    from litestar_queues.backends.memory import InMemoryQueueBackend

    assert tuple(signature(BaseQueueBackend.enqueue_many).parameters) == ("self", "requests")
    assert tuple(signature(InMemoryQueueBackend.enqueue_many).parameters) == ("self", "requests")


def test_signature_namespace_carries_only_the_injectable_dependencies() -> "None":
    """The namespace resolves this package's own DI providers and nothing else.

    Config, backend, worker, and event types are named in application setup
    code rather than handler signatures, so registering them here bought
    nothing and forced every optional adapter to be imported at startup.
    """
    from litestar_queues import QueueConfig
    from litestar_queues._compat import get_litestar_di_symbols

    di_symbols = get_litestar_di_symbols()
    expected = {"QueueEventProducer", "QueueService"}
    if di_symbols.named_dependency is not None:
        expected.add("NamedDependency")
    if di_symbols.type_dependency is not None:
        expected.add("TypeDependency")

    namespace = QueueConfig().signature_namespace

    assert set(namespace) == expected


def test_consolidated_public_types_are_importable_from_the_package_root() -> "None":
    """Every consolidated core type stays reachable as a top-level export."""
    import litestar_queues

    required = {
        "EventBufferConfig",
        "EventDeliveryConfig",
        "EventHistoryConfig",
        "EventStreamConfig",
        "HeartbeatTouch",
        "HeartbeatTouchResult",
        "QueueEventsConfig",
        "TaskIdentityError",
        "TaskIdentityTooLargeError",
        "TaskRequest",
        "TaskReservation",
        "TaskStatus",
        "WorkerConfig",
    }

    assert required <= set(litestar_queues.__all__)
    for name in required:
        assert getattr(litestar_queues, name) is not None
    retired = {"Enqueue" + "Spec", "Event" + "Config", "EventLog" + "Config", "Uniqueness" + "Tombstone"}
    assert retired.isdisjoint(litestar_queues.__all__)


def test_signature_namespace_does_not_import_optional_backends() -> "None":
    """Building the signature namespace must not pull in optional backends or their drivers.

    ``QueuePlugin.on_app_init`` builds this namespace on every application
    startup, so importing every installed adapter here would undo the package's
    lazy-import boundary and pay for extras the application never selected.
    """
    import subprocess
    import sys

    code = """
import sys
import litestar
from litestar_queues import QueueConfig

baseline = set(sys.modules)

namespace = QueueConfig().signature_namespace
assert "QueueService" in namespace, "core names must still resolve"

optional_prefixes = (
    "litestar_queues.backends.advanced_alchemy",
    "litestar_queues.backends.redis",
    "litestar_queues.backends.sqlspec",
    "litestar_queues.backends.valkey",
    "litestar_queues.execution.cloudrun",
)
leaked = sorted(m for m in sys.modules if m.startswith(optional_prefixes))
assert not leaked, leaked

drivers = sorted(
    m for m in ("advanced_alchemy", "redis", "sqlspec", "valkey", "google")
    if m in sys.modules and m not in baseline
)
assert not drivers, drivers
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, check=False, text=True)

    assert result.returncode == 0, result.stderr


def test_optional_backends_resolve_lazily_via_factory() -> "None":
    """Optional backends are not top-level exports but are resolvable by name through the factory."""
    from litestar_queues import get_queue_backend_class
    from litestar_queues.backends.advanced_alchemy import SQLAlchemyBackend
    from litestar_queues.backends.redis import RedisQueueBackend
    from litestar_queues.backends.sqlspec import SQLSpecQueueBackend
    from litestar_queues.backends.valkey import ValkeyQueueBackend

    assert get_queue_backend_class("advanced-alchemy") is SQLAlchemyBackend
    assert get_queue_backend_class("redis") is RedisQueueBackend
    assert get_queue_backend_class("sqlspec") is SQLSpecQueueBackend
    assert get_queue_backend_class("valkey") is ValkeyQueueBackend


def test_core_imports_do_not_load_optional_backend_packages() -> "None":
    """Core package imports must not load optional backend dependencies."""
    code = """
import sys

import litestar_queues
import litestar_queues.backends
import litestar_queues.models
from litestar_queues import QueueConfig

for module_name in (
    "advanced_alchemy",
    "dishka",
    "opentelemetry",
    "prometheus_client",
    "redis",
    "sqlalchemy",
    "sqlspec",
    "valkey",
):
    assert module_name not in sys.modules, module_name

assert QueueConfig().queue_backend == "ephemeral"
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert result.returncode == 0, result.stderr


def test_plugin_starts_an_app_without_sqlspec_installed() -> "None":
    """Selecting one backend must not require another backend's package to be installed."""
    code = """
import builtins
import sys

original_import = builtins.__import__


def blocked_import(name, *args, **kwargs):
    if name == "sqlspec" or name.startswith("sqlspec."):
        raise ModuleNotFoundError(name)
    return original_import(name, *args, **kwargs)


builtins.__import__ = blocked_import

from litestar import Litestar

from litestar_queues import QueueConfig, QueuePlugin
from litestar_queues.backends.redis import RedisBackendConfig

config = QueueConfig(queue_backend=RedisBackendConfig(url="redis://localhost:6379/0"))
app = Litestar(plugins=[QueuePlugin(config)])

assert app is not None
assert "sqlspec" not in sys.modules
"""
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert result.returncode == 0, result.stderr


def test_queued_task_record_normalizes_naive_scheduled_at() -> "None":
    """Queued records normalize naive scheduled datetimes before due checks."""
    from datetime import datetime, timedelta

    from litestar_queues import QueuedTaskRecord

    naive_scheduled_at = (datetime.now(UTC) - timedelta(minutes=1)).replace(tzinfo=None)

    record = QueuedTaskRecord(task_name="example", scheduled_at=naive_scheduled_at)

    assert record.scheduled_at == naive_scheduled_at.replace(tzinfo=UTC)
    assert record.is_due is True


def test_optional_backend_configs_live_on_submodules() -> "None":
    """Backend-specific config dataclasses are not top-level exports."""
    from litestar_queues.backends.redis import RedisBackendConfig
    from litestar_queues.backends.valkey import ValkeyBackendConfig

    assert RedisBackendConfig(url="redis://example").url == "redis://example"
    assert ValkeyBackendConfig(url="valkey://example").url == "valkey://example"


def test_task_dependency_resolver_is_re_exported_from_package_root() -> "None":
    """TaskDependencyResolver is part of the package root surface."""
    import litestar_queues
    from litestar_queues import TaskDependencyResolver, TaskErrorSanitizer
    from litestar_queues.config import TaskDependencyResolver as ConfigTaskDependencyResolver
    from litestar_queues.config import TaskErrorSanitizer as ConfigTaskErrorSanitizer

    assert TaskDependencyResolver is ConfigTaskDependencyResolver
    assert TaskErrorSanitizer is ConfigTaskErrorSanitizer
    assert "TaskDependencyResolver" in litestar_queues.__all__
    assert "TaskErrorSanitizer" in litestar_queues.__all__


def test_task_dependency_resolver_config_surface() -> "None":
    """The TaskDependencyResolver alias and config field are part of the config module surface."""
    from litestar_queues import config as config_module
    from litestar_queues.config import QueueConfig, TaskDependencyResolver, TaskErrorSanitizer

    assert "TaskDependencyResolver" in config_module.__all__
    assert "TaskErrorSanitizer" in config_module.__all__
    import litestar_queues

    assert TaskDependencyResolver is not None
    assert TaskErrorSanitizer is not None
    instance = QueueConfig()
    assert instance.task_dependency_resolver is None
    assert instance.error_sanitizer is None
    assert litestar_queues.TaskDependencyResolver is TaskDependencyResolver
    assert litestar_queues.TaskErrorSanitizer is TaskErrorSanitizer


def test_task_dependency_provider_is_re_exported_from_package_root() -> "None":
    """TaskDependencyProvider is part of the package root surface."""
    import litestar_queues
    from litestar_queues import TaskDependencyProvider
    from litestar_queues.config import TaskDependencyProvider as ConfigTaskDependencyProvider

    assert TaskDependencyProvider is ConfigTaskDependencyProvider
    assert "TaskDependencyProvider" in litestar_queues.__all__


def test_task_dependency_provider_config_surface() -> "None":
    """The provider alias and config field are part of the config module surface."""
    from litestar_queues import config as config_module
    from litestar_queues.config import QueueConfig

    assert "TaskDependencyProvider" in config_module.__all__
    assert QueueConfig().task_dependency_provider is None


def test_task_dependency_provider_is_not_in_signature_namespace() -> "None":
    """Only types named in this package's own DI providers belong there."""
    from litestar_queues import QueueConfig

    assert "TaskDependencyProvider" not in QueueConfig().signature_namespace


def test_job_cancelled_helper_is_public() -> "None":
    """Cooperative cancellation is available from the package root."""
    import litestar_queues
    from litestar_queues import JobCancelledError, job_cancelled
    from litestar_queues.exceptions import JobCancelledError as ExceptionsJobCancelledError

    assert JobCancelledError is ExceptionsJobCancelledError
    assert "JobCancelledError" in litestar_queues.__all__
    assert "job_cancelled" in litestar_queues.__all__
    assert litestar_queues.JobCancelledError is JobCancelledError
    assert litestar_queues.job_cancelled is job_cancelled


def test_public_typing_facade_exports_optional_observability_types() -> "None":
    """The supported typing facade should expose optional observability shims."""
    from litestar_queues import typing as queue_typing

    assert isinstance(queue_typing.OPENTELEMETRY_INSTALLED, bool)
    assert isinstance(queue_typing.PROMETHEUS_INSTALLED, bool)
    assert queue_typing.OtelSpan is not None
    assert queue_typing.OtelTracer is not None
    assert queue_typing.OtelSpanKind is not None
    assert queue_typing.OtelStatus is not None
    assert queue_typing.OtelStatusCode is not None
    assert queue_typing.otel_trace is not None
    assert queue_typing.otel_propagate is not None
    assert queue_typing.OtelMeter is not None
    assert queue_typing.otel_metrics is not None
    assert queue_typing.PrometheusCounter is not None
    assert queue_typing.PrometheusGauge is not None
    assert queue_typing.PrometheusHistogram is not None
    assert not hasattr(queue_typing, "Counter")
    assert not hasattr(queue_typing, "Span")


def test_public_typing_facade_exports_asyncapi_shims() -> "None":
    """AsyncAPI shims live on litestar_queues.typing without leaking to package root."""
    import litestar_queues
    from litestar_queues import typing as queue_typing

    assert "ASYNCAPI_INSTALLED" in queue_typing.__all__
    assert "asyncapi_message" in queue_typing.__all__
    assert isinstance(queue_typing.ASYNCAPI_INSTALLED, bool)
    assert callable(queue_typing.asyncapi_message)
    assert "ASYNCAPI_INSTALLED" not in litestar_queues.__all__
    assert "asyncapi_message" not in litestar_queues.__all__
    assert not hasattr(litestar_queues, "ASYNCAPI_INSTALLED")
    assert not hasattr(litestar_queues, "asyncapi_message")


def test_observability_optional_extras_are_declared() -> "None":
    """OpenTelemetry and Prometheus stay optional package extras."""
    pyproject = tomllib.loads(Path("pyproject.toml").read_text())

    optional_dependencies = pyproject["project"]["optional-dependencies"]
    assert optional_dependencies["otel"] == ["opentelemetry-api", "opentelemetry-sdk"]
    assert optional_dependencies["prometheus"] == ["prometheus-client"]
    assert "observability" not in optional_dependencies

    dependency_groups: dict[str, list[str | dict[str, str]]] = pyproject["dependency-groups"]

    def resolve_group(name: str) -> set[str]:
        dependencies: set[str] = set()
        for dependency in dependency_groups[name]:
            if isinstance(dependency, str):
                dependencies.add(dependency)
            elif included_group := dependency.get("include-group"):
                dependencies.update(resolve_group(included_group))
        return dependencies

    tests_dependencies = resolve_group("tests")
    assert "opentelemetry-api" in tests_dependencies
    assert "opentelemetry-sdk" in tests_dependencies
    assert "prometheus-client" in tests_dependencies


def test_package_import_does_not_import_observability_dependencies() -> "None":
    """Base package import must not import optional telemetry modules."""
    script = """
import sys
import litestar_queues
forbidden = (
    "opentelemetry",
    "opentelemetry.trace",
    "opentelemetry.metrics",
    "prometheus_client",
)
loaded = [name for name in forbidden if name in sys.modules]
if loaded:
    raise SystemExit(",".join(loaded))
"""

    result = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)

    assert result.returncode == 0, result.stderr or result.stdout


def test_event_package_does_not_expose_standalone_sqlite_sink() -> "None":
    """Durable queue event history must not be exposed as a standalone SQLite sink."""
    script = """
import sys
from litestar_queues import events

sink_name = "SQLite" + "QueueEvent" + "Sink"
sqlite_module = "sqlite" + "3"
if hasattr(events, sink_name):
    raise SystemExit("standalone SQLite event sink is still public")
if sink_name in events.__all__:
    raise SystemExit("standalone SQLite event sink is still exported")
if sqlite_module in sys.modules:
    raise SystemExit("importing litestar_queues.events imported SQLite runtime module")
"""

    result = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)

    assert result.returncode == 0, result.stderr or result.stdout


def test_importing_queue_config_does_not_import_streaming_stack() -> "None":
    """The config surface must not import plugin-owned stream routing code."""
    script = """
import sys
import litestar_queues
import litestar_queues.events
from litestar_queues import QueueConfig
from litestar_queues.events import EventStreamConfig, QueueEventProducer, create_event_producer

if QueueConfig().signature_namespace["QueueEventProducer"] is not QueueEventProducer:
    raise SystemExit("QueueEventProducer missing from signature namespace")
if create_event_producer is None:
    raise SystemExit("create_event_producer missing from events")

forbidden = (
    "litestar_queues.events.streaming",
    "litestar_queues.events.channels_sink",
    "litestar.channels",
    "litestar.channels.plugin",
    "litestar.channels.backends.memory",
)
loaded = [name for name in forbidden if name in sys.modules]
if loaded:
    raise SystemExit(",".join(loaded))
"""

    result = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)

    assert result.returncode == 0, result.stderr or result.stdout


def test_public_cli_facade_reexports_click_commands() -> "None":
    from litestar_queues import _cli, cli

    expected = {
        "list_command",
        "queues_group",
        "register",
        "run_command",
        "run_consumer_command",
        "run_maintenance_command",
        "run_task_command",
        "scheduler_health_command",
        "status_command",
    }
    assert set(cli.__all__) == expected
    for name in expected:
        assert getattr(cli, name) is getattr(_cli, name)


def test_issue_217_public_exports_and_protector_protocol() -> "None":
    import litestar_queues
    from litestar_queues import FinalFailureHandler, QueueConfig, TaskPayloadProtector
    from litestar_queues.exceptions import QueueConfigurationError

    assert FinalFailureHandler is not None
    assert TaskPayloadProtector is not None
    assert "FinalFailureHandler" in litestar_queues.__all__
    assert "TaskPayloadProtector" in litestar_queues.__all__

    class _ValidProtector:
        def seal(self, task_name: "str", kwargs: "dict[str, object]") -> "dict[str, object]":
            return {**kwargs, "task": task_name}

        def unseal(self, task_name: "str", kwargs: "dict[str, object]") -> "dict[str, object]":
            del task_name
            return dict(kwargs)

    protector = _ValidProtector()
    assert isinstance(protector, TaskPayloadProtector)
    assert not isinstance(object(), TaskPayloadProtector)
    assert QueueConfig(payload_protector=protector).payload_protector is protector

    with pytest.raises(QueueConfigurationError, match="payload_protector"):
        QueueConfig(payload_protector=object())  # type: ignore[arg-type]


@pytest.mark.parametrize("threaded_heartbeat", [False, True])
def test_worker_config_threaded_heartbeat_accepts_booleans(threaded_heartbeat: "bool") -> "None":
    from litestar_queues import WorkerConfig

    assert WorkerConfig(threaded_heartbeat=threaded_heartbeat).threaded_heartbeat is threaded_heartbeat


@pytest.mark.parametrize("invalid_value", ["yes", 1, None])
def test_worker_config_threaded_heartbeat_rejects_non_booleans(invalid_value: "object") -> "None":
    from litestar_queues import WorkerConfig
    from litestar_queues.exceptions import QueueConfigurationError

    with pytest.raises(QueueConfigurationError, match="threaded_heartbeat"):
        WorkerConfig(threaded_heartbeat=invalid_value)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "name",
    [
        "CONFIG_FACTORY_ENV",
        "TASK_ID_ENV",
        "TaskDependencyGroup",
        "QueueWarning",
        "QueueEventBufferFull",
        "StaleFailureHandler",
        "MaintenanceCompleteHandler",
        "clear_task_registry",
    ],
)
def test_additional_root_exports_and_deduplicated_dir(name: "str") -> "None":
    assert name in litestar_queues.__all__
    assert getattr(litestar_queues, name) is not None
    directory = dir(litestar_queues)
    assert len(directory) == len(set(directory))


def test_missing_click_raises_missing_dependency_error_for_cli_extra() -> "None":
    script = """
import builtins
import sys
from litestar_queues.exceptions import MissingDependencyError

real_import = builtins.__import__

def block_click(name, *args, **kwargs):
    if name in ("click", "rich_click") or name.startswith(("click.", "rich_click.")):
        missing = name.split(".", 1)[0]
        raise ModuleNotFoundError(f"No module named {missing!r}", name=missing)
    return real_import(name, *args, **kwargs)

builtins.__import__ = block_click
for key in list(sys.modules):
    if (
        key in ("click", "rich_click", "litestar_queues._cli", "litestar_queues.cli")
        or key.startswith(("click.", "rich_click."))
    ):
        sys.modules.pop(key, None)

try:
    import litestar_queues._cli
except MissingDependencyError as exc:
    assert "litestar-queues[cli]" in str(exc), str(exc)
    assert "'click'" in str(exc), str(exc)
else:
    raise SystemExit("Expected MissingDependencyError")
"""
    result = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr or result.stdout


def test_cli_prefers_rich_click_and_falls_back_to_plain_click() -> "None":
    script_rich = """
import importlib.util
import litestar_queues._cli as cli_mod

if importlib.util.find_spec("rich_click") is not None:
    assert cli_mod.click.__name__ == "rich_click", cli_mod.click.__name__
"""
    res_rich = subprocess.run([sys.executable, "-c", script_rich], check=False, capture_output=True, text=True)
    assert res_rich.returncode == 0, res_rich.stderr or res_rich.stdout

    script_fallback = """
import builtins
import sys

real_import = builtins.__import__

def block_rich_click(name, *args, **kwargs):
    if name in ("rich_click", "rich") or name.startswith(("rich_click.", "rich.")):
        missing = name.split(".", 1)[0]
        raise ModuleNotFoundError(f"No module named {missing!r}", name=missing)
    return real_import(name, *args, **kwargs)

builtins.__import__ = block_rich_click
for key in list(sys.modules):
    if (
        key in ("rich_click", "rich", "litestar_queues._cli", "litestar_queues.cli")
        or key.startswith(("rich_click.", "rich."))
    ):
        sys.modules.pop(key, None)

import litestar_queues._cli as cli_mod

assert cli_mod.click.__name__ == "click", cli_mod.click.__name__
"""
    res_fallback = subprocess.run([sys.executable, "-c", script_fallback], check=False, capture_output=True, text=True)
    assert res_fallback.returncode == 0, res_fallback.stderr or res_fallback.stdout


@pytest.mark.parametrize(("package", "extra"), [("redis", "redis"), ("click", "cli")])
def test_missing_dependency_error_names_package_and_extra(package: "str", extra: "str") -> "None":
    from litestar_queues.exceptions import MissingDependencyError

    message = str(MissingDependencyError(package, extra))
    assert f"litestar-queues[{extra}]" in message
    assert f"install {package!r} separately" in message


@pytest.mark.parametrize(
    ("backend_name", "missing_pkg", "expected_extra"),
    [
        ("advanced-alchemy", "advanced_alchemy", "advanced-alchemy"),
        ("advanced-alchemy", "sqlalchemy", "advanced-alchemy"),
        ("sqlspec", "sqlspec", "sqlspec"),
        ("sqlspec", "sqlglot", "sqlspec"),
        ("redis", "redis", "redis"),
        ("valkey", "valkey", "valkey"),
    ],
)
def test_missing_storage_backend_dependency_raises_missing_dependency_error(
    monkeypatch: "pytest.MonkeyPatch", backend_name: "str", missing_pkg: "str", expected_extra: "str"
) -> "None":
    from litestar_queues import _registry as backend_registry
    from litestar_queues.backends import factory as backend_factory
    from litestar_queues.exceptions import MissingDependencyError

    monkeypatch.setattr(backend_factory._REGISTRY, "entries", {})

    def fail_import(_module_path: "str") -> "object":
        msg = f"No module named {missing_pkg!r}"
        raise ModuleNotFoundError(msg, name=missing_pkg)

    monkeypatch.setattr(backend_registry, "import_module", fail_import)

    with pytest.raises(MissingDependencyError, match=expected_extra):
        backend_factory.get_queue_backend_class(backend_name)


def test_unrelated_internal_import_error_is_not_masked_by_backend_factory(monkeypatch: "pytest.MonkeyPatch") -> "None":
    from litestar_queues import _registry as backend_registry
    from litestar_queues.backends import factory as backend_factory
    from litestar_queues.exceptions import MissingDependencyError

    monkeypatch.setattr(backend_factory._REGISTRY, "entries", {})

    def fail_import(_module_path: "str") -> "object":
        msg = "No module named 'broken_internal_module'"
        raise ModuleNotFoundError(msg, name="broken_internal_module")

    monkeypatch.setattr(backend_registry, "import_module", fail_import)

    with pytest.raises(ModuleNotFoundError, match="broken_internal_module") as exc_info:
        backend_factory.get_queue_backend_class("sqlspec")
    assert not isinstance(exc_info.value, MissingDependencyError)


def test_incompatible_installed_package_import_error_is_not_masked_as_missing(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    from litestar_queues import _registry as backend_registry
    from litestar_queues.backends import factory as backend_factory
    from litestar_queues.exceptions import MissingDependencyError

    monkeypatch.setattr(backend_factory._REGISTRY, "entries", {})

    def fail_import(_module_path: "str") -> "object":
        msg = "cannot import name 'RemovedSymbol' from 'sqlspec'"
        raise ImportError(msg, name="sqlspec")

    monkeypatch.setattr(backend_registry, "import_module", fail_import)

    with pytest.raises(ImportError, match="RemovedSymbol") as exc_info:
        backend_factory.get_queue_backend_class("sqlspec")
    assert not isinstance(exc_info.value, MissingDependencyError)
