import inspect
import sys
import types
from typing import Any, get_args, get_origin

import litestar
import pytest
from litestar import Litestar
from litestar.config.app import AppConfig
from litestar.datastructures import State
from litestar.plugins import CLIPlugin, InitPlugin
from litestar.testing import AsyncTestClient

from litestar_queues import QueueConfig, QueuePlugin, QueueService, WorkerConfig
from litestar_queues.events import NoopQueueEventSink, QueueEventProducer, QueueEventPublisher

pytestmark = pytest.mark.anyio


def test_plugin_instantiation_with_defaults() -> "None":
    """Test that the plugin can be instantiated with default configuration."""
    plugin = QueuePlugin()
    assert plugin.config.queue_backend == "ephemeral"
    assert plugin.config.execution_backend == "local"
    assert plugin.config.worker.placement == "server"


def test_plugin_instantiation_with_config(queue_config: "QueueConfig") -> "None":
    """Test that the plugin can be instantiated with custom configuration."""
    plugin = QueuePlugin(config=queue_config)
    assert plugin.config.queue_backend == "memory"
    assert plugin.config.worker.placement == "external"


def test_config_defaults() -> "None":
    """Test that the configuration has sensible defaults."""
    config = QueueConfig()
    assert config.queue_backend == "ephemeral"
    assert config.execution_backend == "local"
    assert config.service_dependency_key == "queue_service"
    assert config.worker.placement == "server"
    assert config.log_success is False
    assert config.scheduler_canary_task == "scheduler.heartbeat"


def test_worker_placement_selects_the_process_that_owns_the_worker() -> "None":
    """``WorkerConfig.placement`` replaces the old in-app boolean."""
    config = QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="external"))
    assert config.worker.placement == "external"


def test_scheduler_canary_task_is_overridable() -> "None":
    """Operators can override the canary task name used by scheduler-health."""
    config = QueueConfig(
        worker=WorkerConfig(placement="external"), queue_backend="memory", scheduler_canary_task="ops.healthcheck"
    )
    assert config.scheduler_canary_task == "ops.healthcheck"


def test_plugin_with_litestar_app(app: "Litestar", queue_plugin: "QueuePlugin") -> "None":
    """Test that the plugin integrates with a Litestar application."""
    assert queue_plugin in app.plugins
    assert queue_plugin.config.queue_backend == "memory"


def test_queue_plugin_is_detected_as_cli_plugin(queue_plugin: "QueuePlugin") -> "None":
    """``QueuePlugin`` subclasses ``CLIPlugin`` and is registered on ``app.plugins.cli``."""
    app = Litestar(plugins=[queue_plugin])
    assert isinstance(queue_plugin, InitPlugin)
    assert isinstance(queue_plugin, CLIPlugin)
    assert any(p is queue_plugin for p in app.plugins.cli)


def test_plugin_registers_dependencies_and_state() -> "None":
    """Test that the plugin registers dependencies, state, and signature namespace."""
    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")
    plugin = QueuePlugin(config=config)
    app_config = AppConfig()

    plugin.on_app_init(app_config)

    assert config.service_dependency_key in app_config.dependencies
    assert "queue_service" in app_config.state
    assert app_config.state["queue_service"] is config
    assert "QueueService" in app_config.signature_namespace
    assert app_config.state["queue_service"] is config


def test_queue_config_get_service_requires_opened_app_state_service() -> "None":
    """QueueConfig state lookup should not create an unopened app service."""
    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")
    app_config = AppConfig()
    service = QueueService(config)

    assert isinstance(config.get_service(), QueueService)

    with pytest.raises(RuntimeError, match="QueueService is not available"):
        config.get_service(app_config.state)

    app_config.state["queue_service"] = config
    with pytest.raises(RuntimeError, match="QueueService has not been opened"):
        config.get_service(app_config.state)

    app_config.state["queue_service"] = service
    assert config.get_service(app_config.state) is service


def test_custom_namespace_registers_disjoint_dependencies_and_state() -> "None":
    alpha = QueueConfig(namespace="alpha", worker=WorkerConfig(placement="external"), queue_backend="memory")
    beta = QueueConfig(namespace="beta", worker=WorkerConfig(placement="external"), queue_backend="memory")
    app_config = AppConfig()

    QueuePlugin(alpha).on_app_init(app_config)
    QueuePlugin(beta).on_app_init(app_config)

    assert {"alpha_service", "alpha_events", "beta_service", "beta_events"} <= app_config.dependencies.keys()
    assert app_config.state["alpha_service"] is alpha
    assert app_config.state["beta_service"] is beta
    assert "queue_service" not in app_config.state


async def test_plugin_worker_receives_configured_poll_backoff_settings() -> "None":
    """Backoff settings are passed explicitly into the plugin-started worker, not read from config in the loop."""
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="local",
            worker=WorkerConfig(
                placement="asgi",
                poll_interval=0.01,
                poll_backoff_max=1.0,
                poll_backoff_multiplier=3.0,
                poll_jitter=0.25,
            ),
        )
    )
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app):
        worker = app.state["queue_worker"]

    assert worker._poll_backoff_max == 1.0
    assert worker._poll_backoff_multiplier == 3.0
    assert worker._poll_jitter == 0.25


async def test_plugin_worker_defaults_to_enabled_poll_backoff() -> "None":
    """Default config produces a worker with adaptive polling backoff enabled."""
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory", execution_backend="local", worker=WorkerConfig(placement="asgi", poll_interval=0.01)
        )
    )
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app):
        worker = app.state["queue_worker"]

    assert worker._poll_backoff_max == 30.0
    assert worker._poll_backoff_multiplier == 2.0
    assert worker._poll_jitter == 0.15


async def test_plugin_worker_explicit_backoff_max_none_opts_out_to_fixed_polling() -> "None":
    """worker_poll_backoff_max=None threads through the plugin as the explicit fixed-polling opt-out."""
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="local",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01, poll_backoff_max=None),
        )
    )
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app):
        worker = app.state["queue_worker"]

    assert worker._poll_backoff_max is None


def _make_fake_v3_di_module() -> "types.ModuleType":
    """Return a minimal Litestar 3 ``litestar.di`` stand-in with ``Provider`` and ``Dependency``."""
    module = types.ModuleType("litestar.di")

    class _FakeProvider:
        def __init__(
            self,
            dependency: "Any",
            *,
            key: "Any" = None,
            kind: "str" = "named",
            scope: "str" = "handler",
            sync_to_thread: "bool | None" = None,
        ) -> "None":
            self.dependency = dependency
            self.key = key
            self.kind = kind
            self.scope = scope
            self.sync_to_thread = sync_to_thread

    class _FakeDependencyMarker:
        def __init__(self, *, key: "Any" = None, kind: "str" = "named") -> "None":
            self.key = key
            self.kind = kind

    def _fake_dependency(*, key: "Any" = None, kind: "str" = "named") -> "_FakeDependencyMarker":
        return _FakeDependencyMarker(key=key, kind=kind)

    module.Provider = _FakeProvider  # type: ignore[attr-defined]
    module.Dependency = _fake_dependency  # type: ignore[attr-defined]
    return module


def test_litestar_v3_di_registers_named_and_typed_providers_with_sync_resolution(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    """Under Litestar 3, a single QueuePlugin registers named and typed Provider bindings."""
    fake_di = _make_fake_v3_di_module()
    monkeypatch.setitem(sys.modules, "litestar.di", fake_di)
    monkeypatch.setattr(litestar, "di", fake_di, raising=False)

    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")
    plugin = QueuePlugin(config=config)
    app_config = AppConfig(plugins=[plugin])
    plugin.on_app_init(app_config)

    deps: "dict[Any, Any]" = app_config.dependencies
    service_provider = deps[config.service_dependency_key]
    events_provider = deps[config.events_dependency_key]
    typed_service_provider = deps[QueueService]
    typed_events_provider = deps[QueueEventProducer]

    assert (service_provider.kind, service_provider.scope, service_provider.sync_to_thread) == ("named", "app", False)
    assert (events_provider.kind, events_provider.scope, events_provider.sync_to_thread) == ("named", "app", False)
    assert inspect.signature(service_provider.dependency).parameters["state"].annotation is State
    assert inspect.signature(service_provider.dependency).return_annotation is QueueService
    assert inspect.signature(events_provider.dependency).parameters["state"].annotation is State
    assert inspect.signature(events_provider.dependency).return_annotation is QueueEventProducer

    assert (typed_service_provider.kind, typed_service_provider.key, typed_service_provider.scope) == (
        "type",
        QueueService,
        "app",
    )
    service_param = inspect.signature(typed_service_provider.dependency).parameters["value"]
    assert get_origin(service_param.annotation) is not None
    service_target, service_marker = get_args(service_param.annotation)
    assert (service_target, service_marker.key, service_marker.kind) == (
        QueueService,
        config.service_dependency_key,
        "named",
    )

    events_target, events_marker = get_args(
        inspect.signature(typed_events_provider.dependency).parameters["value"].annotation
    )
    assert (typed_events_provider.kind, typed_events_provider.key, typed_events_provider.scope) == (
        "type",
        QueueEventProducer,
        "app",
    )
    assert (events_target, events_marker.key, events_marker.kind) == (
        QueueEventProducer,
        config.events_dependency_key,
        "named",
    )

    service = QueueService(config)
    publisher = QueueEventPublisher(NoopQueueEventSink(), namespace=config.names)
    state = State({config.service_state_key: service, config.event_publisher_state_key: publisher})
    assert service_provider.dependency(state) is service
    assert typed_service_provider.dependency(service) is service
    resolved_producer = events_provider.dependency(state)
    assert isinstance(resolved_producer, QueueEventProducer)
    assert typed_events_provider.dependency(resolved_producer) is resolved_producer

    standalone_deps = config.dependencies
    service_key = config.service_dependency_key
    assert service_key is not None
    assert isinstance(standalone_deps[service_key], fake_di.Provider)
    assert standalone_deps[service_key].scope == "handler"


def test_litestar_v3_di_preserves_user_overrides_suppresses_multi_plugin_types_and_falls_back_scope(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    """Litestar 3 DI respects user typed overrides, multi-plugin apps, and custom dependency_scopes."""
    fake_di = _make_fake_v3_di_module()
    monkeypatch.setitem(sys.modules, "litestar.di", fake_di)
    monkeypatch.setattr(litestar, "di", fake_di, raising=False)

    custom_override = object()
    custom_named_override = object()
    custom_namespace_override = object()
    single_plugin = QueuePlugin(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"))
    override_config = AppConfig(
        plugins=[single_plugin],
        dependencies={
            QueueService: custom_override,  # type: ignore[dict-item]
            "queue_service": custom_named_override,  # type: ignore[dict-item]
        },
        signature_namespace={"QueueService": custom_namespace_override},
    )
    setattr(override_config, "dependency_scopes", ("outer", "app", "request", "handler"))
    single_plugin.on_app_init(override_config)

    override_deps: "dict[Any, Any]" = override_config.dependencies
    assert override_deps[QueueService] is custom_override
    assert override_deps["queue_service"] is custom_named_override
    assert isinstance(override_deps[QueueEventProducer], fake_di.Provider)
    assert override_deps[single_plugin.config.events_dependency_key].scope == "app"
    assert override_deps[QueueEventProducer].scope == "app"
    assert override_config.signature_namespace["QueueService"] is custom_namespace_override
    assert override_config.signature_namespace["QueueEventProducer"] is QueueEventProducer

    named_only_plugin = QueuePlugin(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"))
    named_only_config = AppConfig(plugins=[named_only_plugin], dependencies={"queue_service": custom_named_override})
    named_only_plugin.on_app_init(named_only_config)
    named_only_deps: "dict[Any, Any]" = named_only_config.dependencies
    assert named_only_deps[QueueService].scope == "handler"
    assert named_only_deps[QueueEventProducer].scope == "app"

    no_app_plugin = QueuePlugin(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"))
    no_app_config = AppConfig(plugins=[no_app_plugin])
    setattr(no_app_config, "dependency_scopes", ("outer", "request", "handler"))
    no_app_plugin.on_app_init(no_app_config)
    no_app_deps: "dict[Any, Any]" = no_app_config.dependencies
    assert no_app_deps[no_app_plugin.config.service_dependency_key].scope == "handler"
    assert no_app_deps[QueueService].scope == "handler"

    alpha = QueuePlugin(
        QueueConfig(namespace="alpha", worker=WorkerConfig(placement="external"), queue_backend="memory")
    )
    beta = QueuePlugin(QueueConfig(namespace="beta", worker=WorkerConfig(placement="external"), queue_backend="memory"))
    multi_config = AppConfig(plugins=[alpha, beta])
    alpha.on_app_init(multi_config)
    beta.on_app_init(multi_config)

    multi_deps: "dict[Any, Any]" = multi_config.dependencies
    assert {"alpha_service", "alpha_events", "beta_service", "beta_events"} <= multi_deps.keys()
    assert QueueService not in multi_deps
    assert QueueEventProducer not in multi_deps


async def test_real_litestar_v3_di_injects_named_and_typed_queue_dependencies() -> "None":
    """Exercise real Litestar 3 Provider resolution when Litestar 3 DI is installed."""
    from litestar import get

    from litestar_queues._compat import get_litestar_di_symbols

    di_symbols = get_litestar_di_symbols()
    if di_symbols.provider is None or di_symbols.named_dependency is None or di_symbols.type_dependency is None:
        pytest.skip("Litestar 3 Provider DI is not installed")

    async def check_handler(queue_service: Any, typed_service: Any, typed_events: Any) -> "dict[str, bool]":
        return {
            "same_service": queue_service is typed_service,
            "has_events": isinstance(typed_events, QueueEventProducer),
        }

    check_handler.__annotations__ = {
        "queue_service": di_symbols.named_dependency[QueueService],
        "typed_service": di_symbols.type_dependency[QueueService],
        "typed_events": di_symbols.type_dependency[QueueEventProducer],
        "return": dict[str, bool],
    }

    plugin = QueuePlugin(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"))
    app = Litestar(route_handlers=[get("/check-v3-di")(check_handler)], plugins=[plugin])
    async with AsyncTestClient(app=app) as client:
        response = await client.get("/check-v3-di")
        assert response.status_code == 200
        assert response.json() == {"same_service": True, "has_events": True}


async def test_real_litestar_v3_named_override_and_no_app_scope_do_not_break_unrelated_routes() -> "None":
    """Overriding queue_service or omitting the app scope keeps unrelated routes working in Litestar 3."""
    from litestar import get

    from litestar_queues._compat import get_litestar_di_symbols

    di_symbols = get_litestar_di_symbols()
    if di_symbols.provider is None or di_symbols.provide is None:
        pytest.skip("Litestar 3 Provider DI is not installed")

    @get("/plain")
    async def plain() -> "dict[str, bool]":
        return {"ok": True}

    def custom_service() -> "object":
        return object()

    override_plugin = QueuePlugin(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"))
    override_app = Litestar(
        route_handlers=[plain],
        plugins=[override_plugin],
        dependencies={"queue_service": di_symbols.provide(custom_service)},
    )
    async with AsyncTestClient(app=override_app) as client:
        response = await client.get("/plain")
        assert response.status_code == 200
        assert response.json() == {"ok": True}

    scoped_plugin = QueuePlugin(QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory"))
    scoped_app = Litestar(
        route_handlers=[plain],
        plugins=[scoped_plugin],
        dependency_scopes=("request", "handler"),  # type: ignore[call-arg]
    )
    async with AsyncTestClient(app=scoped_app) as client:
        response = await client.get("/plain")
        assert response.status_code == 200
        assert response.json() == {"ok": True}


@pytest.mark.parametrize(
    ("attrs", "expected_backend", "expected_started", "expected_arbitrary"),
    [
        ({"backend": "pub", "is_running": True, "arbitrary_channels_allowed": True}, "pub", True, True),
        ({"backend": "pub", "is_running": lambda: False, "arbitrary_channels_allowed": False}, "pub", False, False),
        ({"_backend": "priv", "_pub_queue": object(), "_arbitrary_channels_allowed": True}, "priv", True, True),
        ({"_backend": "priv", "_pub_queue": None, "_arbitrary_channels_allowed": False}, "priv", False, False),
    ],
)
def test_compat_channels_helpers_probe_public_attributes_before_private_fallbacks(
    attrs: "dict[str, Any]", expected_backend: "str", expected_started: "bool", expected_arbitrary: "bool"
) -> "None":
    from types import SimpleNamespace

    from litestar_queues._compat import (
        channels_plugin_allows_arbitrary,
        channels_plugin_is_started,
        get_channels_plugin_backend,
    )

    plugin = SimpleNamespace(**attrs)
    assert get_channels_plugin_backend(plugin) == expected_backend
    assert channels_plugin_is_started(plugin) is expected_started
    assert channels_plugin_allows_arbitrary(plugin) is expected_arbitrary
