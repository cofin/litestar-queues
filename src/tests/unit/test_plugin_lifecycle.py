import asyncio
import contextlib
import logging
import subprocess
import sys
import textwrap
from typing import TYPE_CHECKING, Any, cast

import pytest
from litestar import Litestar
from litestar.channels import ChannelsPlugin
from litestar.channels.backends.memory import MemoryChannelsBackend
from litestar.config.app import AppConfig
from litestar.datastructures import State
from litestar.testing import AsyncTestClient

from litestar_queues import (
    QueueConfig,
    QueuePlugin,
    QueueService,
    TaskDependencyGroup,
    Worker,
    WorkerConfig,
    get_scheduled_tasks,
    get_task_registry,
    task,
)
from litestar_queues.backends import BaseQueueBackend, queue_backend
from litestar_queues.backends.ephemeral.server import EphemeralServerContext
from litestar_queues.backends.factory import _queue_backend_registry
from litestar_queues.events import (
    EventBufferConfig,
    EventDeliveryConfig,
    InMemoryQueueEventSink,
    QueueChannels,
    QueueEvent,
    QueueEventPublisher,
    QueueEventsConfig,
    TaskExecutionContext,
    publish_task_progress,
)
from litestar_queues.events.channels_sink import ChannelsQueueEventSink
from litestar_queues.exceptions import QueueConfigurationError, QueueWarning
from litestar_queues.execution.cloudrun import CloudRunExecutionConfig
from litestar_queues.models import QueuedTaskRecord
from litestar_queues.task import clear_task_registry, get_default_service, set_default_service
from litestar_queues.worker.invocation import server_context

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable
    from pathlib import Path

pytestmark = pytest.mark.anyio


@pytest.fixture(autouse=True)
def clean_task_registry() -> "None":
    clear_task_registry()


async def test_plugin_startup_loads_task_modules_for_every_placement() -> "None":
    """Task modules load in every application process so string enqueue resolves."""
    plugin = QueuePlugin(
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="memory",
            execution_backend="local",
            task_modules=("tests.helpers.queue_tasks",),
        )
    )
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app):
        service = app.state["queue_service"]
        assert isinstance(service, QueueService)
        assert "support_ping" in get_task_registry()
        assert "support_ping" in get_scheduled_tasks()
        assert await service.get_queue_backend().get_task_by_key("scheduled:support_ping") is None


async def test_schedules_are_initialized_by_the_process_that_owns_the_worker() -> "None":
    @task("tests.scheduled_ping", interval=3600)
    async def scheduled_ping() -> "str":
        return "pong"

    plugin = QueuePlugin(
        QueueConfig(worker=WorkerConfig(placement="asgi"), queue_backend="memory", execution_backend="local")
    )
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app):
        service = app.state["queue_service"]
        scheduled = await service.get_queue_backend().get_task_by_key("scheduled:tests.scheduled_ping")

    assert scheduled is not None
    assert scheduled.status == "scheduled"


async def test_asgi_placement_creates_and_cleans_up_one_worker() -> "None":
    plugin = QueuePlugin(QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="asgi", poll_interval=0.01)))
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app):
        worker = app.state["queue_worker"]
        assert isinstance(worker, Worker)
        assert worker.is_running

    assert not worker.is_running


async def test_plugin_lifecycle_manages_dependency_provider() -> "None":
    import contextlib

    class _LifecycleDependencyProvider:
        def __init__(self, order: "list[str]") -> "None":
            self.order = order

        async def open(self) -> "None":
            self.order.append("provider.open")

        async def close(self) -> "None":
            self.order.append("provider.close")

        from collections.abc import AsyncIterator

        from litestar_queues import Task, TaskExecutionContext
        from litestar_queues.models import QueuedTaskRecord

        def __call__(self, _task: "Any", _record: "Any", _context: "Any") -> "Any":
            @contextlib.asynccontextmanager
            async def _scope() -> "AsyncIterator[dict[str, object]]":
                yield {}

            return _scope()

    order: "list[str]" = []
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01),
            task_dependency_provider=cast("Any", _LifecycleDependencyProvider(order)),
        )
    )
    app = Litestar(plugins=[plugin])

    async with AsyncTestClient(app=app):
        assert "provider.open" in order
        assert "provider.close" not in order

    assert "provider.close" in order
    assert order == ["provider.open", "provider.close"]


def test_app_publisher_is_non_owning_and_worker_publisher_is_owning() -> "None":
    channels = ChannelsPlugin(backend=MemoryChannelsBackend(), arbitrary_channels_allowed=True)
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="external"),
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig(buffer=None)),
        )
    )

    app_service = plugin.get_service(plugin.on_app_init(AppConfig(plugins=[channels])).state)
    worker_service = plugin.create_worker_service()

    app_sink = app_service.get_event_publisher().sink
    worker_sink = worker_service.get_event_publisher().sink
    assert isinstance(app_sink, ChannelsQueueEventSink)
    assert isinstance(worker_sink, ChannelsQueueEventSink)
    assert app_sink.manages_lifecycle is False
    assert worker_sink.manages_lifecycle is True
    assert worker_service.get_queue_backend() is not app_service.get_queue_backend()


def test_app_publisher_owns_explicit_channels_plugin_that_is_not_registered() -> "None":
    channels = ChannelsPlugin(backend=MemoryChannelsBackend(), arbitrary_channels_allowed=True)
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="external"),
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig(buffer=None)),
        )
    )

    app_sink = plugin.get_service(plugin.on_app_init(AppConfig()).state).get_event_publisher().sink

    assert isinstance(app_sink, ChannelsQueueEventSink)
    assert app_sink.manages_lifecycle is True


async def test_explicit_bare_channels_backend_is_started_and_stopped_by_the_plugin(
    caplog: "pytest.LogCaptureFixture",
) -> "None":
    """A bare backend in ``events.channels`` is not a Litestar plugin, so QueuePlugin owns its lifecycle."""
    order: "list[str]" = []

    @task("tests.bare_backend_publisher")
    async def bare_backend_publisher() -> "str":
        await publish_task_progress(percent=50)
        return "ok"

    backend = _RecordingMemoryChannelsBackend(order, history=100)
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01),
            events=QueueEventsConfig(
                channels=backend, delivery=EventDeliveryConfig(buffer=None, publish_global_lifecycle=True)
            ),
        )
    )
    app = Litestar(plugins=[plugin])

    with caplog.at_level(logging.WARNING, logger="litestar_queues.events.publisher"):
        async with AsyncTestClient(app=app) as client:
            publisher = client.app.state["queue_event_publisher"]
            assert isinstance(publisher.sink, ChannelsQueueEventSink)
            assert publisher.sink.manages_lifecycle is True

            result = await client.app.state["queue_service"].enqueue(bare_backend_publisher)
            await result.wait(timeout=5.0, poll_interval=0.01)
            assert result.status == "completed"
            history = await backend.get_history(QueueChannels.queue("default"))

    assert "Queue event publish failed" not in caplog.text
    assert "publish_after_shutdown" not in order
    assert order == ["channels_shutdown"]
    assert any(b"task.progress" in payload for payload in history)


async def test_explicit_backend_owned_by_registered_channels_plugin_is_not_double_started() -> "None":
    """A bare backend wrapped by a registered ChannelsPlugin stays owned by Litestar."""
    starts = 0
    shutdowns = 0

    class _CountingMemoryChannelsBackend(MemoryChannelsBackend):
        async def on_startup(self) -> "None":
            nonlocal starts
            starts += 1
            await super().on_startup()

        async def on_shutdown(self) -> "None":
            nonlocal shutdowns
            shutdowns += 1
            await super().on_shutdown()

    @task("tests.shared_backend_publisher")
    async def shared_backend_publisher() -> "str":
        await publish_task_progress(percent=100)
        return "ok"

    backend = _CountingMemoryChannelsBackend(history=100)
    channels = ChannelsPlugin(backend=backend, arbitrary_channels_allowed=True)
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01),
            events=QueueEventsConfig(channels=backend, delivery=EventDeliveryConfig(buffer=None)),
        )
    )
    app = Litestar(plugins=[channels, plugin])

    async with AsyncTestClient(app=app) as client:
        publisher = client.app.state["queue_event_publisher"]
        assert isinstance(publisher.sink, ChannelsQueueEventSink)
        assert publisher.sink.manages_lifecycle is False
        assert starts == 1

        async with channels.start_subscription([QueueChannels.queue("default")]) as subscriber:
            result = await client.app.state["queue_service"].enqueue(shared_backend_publisher)
            await result.wait(timeout=5.0, poll_interval=0.01)
            assert result.status == "completed"
            events_iter = subscriber.iter_events()
            received: "list[bytes]" = []
            while not any(b"task.progress" in item for item in received):
                received.append(await asyncio.wait_for(anext(events_iter), timeout=2.0))
            assert any(b"task.progress" in item for item in received)

    assert starts == 1
    assert shutdowns == 1


async def test_explicit_backend_owned_by_later_channels_plugin_fails_fast_under_asgi() -> "None":
    """Misordered ChannelsPlugin wrapping an explicit events.channels backend is rejected at startup."""
    backend = MemoryChannelsBackend(history=10)
    channels = ChannelsPlugin(backend=backend, arbitrary_channels_allowed=True)
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01),
            events=QueueEventsConfig(channels=backend, delivery=EventDeliveryConfig(buffer=None)),
        )
    )
    app = Litestar(plugins=[plugin, channels])

    with pytest.raises((QueueConfigurationError, ExceptionGroup)) as exc_info:
        async with app.lifespan():
            pass
    if isinstance(exc_info.value, ExceptionGroup):
        assert any(
            isinstance(err, QueueConfigurationError) and "registered before QueuePlugin" in str(err)
            for err in exc_info.value.exceptions
        )
    else:
        assert "registered before QueuePlugin" in str(exc_info.value)


def test_server_placement_rejects_bare_memory_channels_backend(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """A bare MemoryChannelsBackend cannot cross the server worker process boundary."""
    monkeypatch.setenv("LITESTAR_APP", "example:app")
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="ephemeral",
            execution_backend="local",
            worker=WorkerConfig(placement="server"),
            events=QueueEventsConfig(channels=MemoryChannelsBackend(), delivery=EventDeliveryConfig(buffer=None)),
        )
    )
    app = Litestar(plugins=[plugin])

    with pytest.raises(QueueConfigurationError, match="MemoryChannelsBackend"), plugin.server_lifespan(app):
        pass


async def test_lifespan_teardown_closes_service_when_worker_stop_fails(monkeypatch: "pytest.MonkeyPatch") -> "None":
    """A worker.stop() failure still closes QueueService and clears plugin references."""
    closed: "list[str]" = []
    original_close = QueueService.close

    async def recording_close(self: QueueService) -> "None":
        closed.append("service.close")
        await original_close(self)

    async def failing_stop(self: Worker, *, force: "bool" = False) -> "bool":
        del self, force
        msg = "worker stop failed"
        raise RuntimeError(msg)

    plugin = QueuePlugin(QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="asgi", poll_interval=0.01)))
    app = Litestar(plugins=[plugin])
    monkeypatch.setattr(QueueService, "close", recording_close)

    with pytest.raises((RuntimeError, ExceptionGroup)) as exc_info:
        async with app.lifespan():
            monkeypatch.setattr(Worker, "stop", failing_stop)
    if isinstance(exc_info.value, ExceptionGroup):
        assert any(
            isinstance(err, RuntimeError) and "worker stop failed" in str(err) for err in exc_info.value.exceptions
        )
    else:
        assert "worker stop failed" in str(exc_info.value)

    assert closed == ["service.close"]
    with pytest.raises(RuntimeError, match="asgi"):
        plugin.get_running_service()


def test_importing_litestar_queues_does_not_load_click() -> "None":
    """``click`` is only pulled in when the CLI is actually invoked.

    Verified in a fresh subprocess so prior in-process imports cannot leak
    ``click`` into the test process's ``sys.modules``.
    """
    code = textwrap.dedent(
        """
        import sys
        import litestar_queues  # noqa: F401
        from litestar_queues import QueueConfig, QueuePlugin, discover_tasks  # noqa: F401
        assert "click" not in sys.modules, sorted(m for m in sys.modules if "click" in m)
        """
    )
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, check=False, timeout=20)
    assert result.returncode == 0, result.stderr.decode()


def test_importing_consumer_core_does_not_load_click() -> "None":
    code = "import sys; import litestar_queues.consumer; assert 'click' not in sys.modules"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, check=False, timeout=20)
    assert result.returncode == 0, result.stderr.decode()


def test_queues_run_task_is_discoverable_without_an_app(tmp_path: "Path") -> "None":
    """The ``litestar.commands`` entry point exposes ``queues run-task`` with no app present."""
    import os
    import shutil
    from pathlib import Path

    candidate = Path(sys.executable).with_name("litestar")
    litestar_bin = str(candidate) if candidate.exists() else (shutil.which("litestar") or "")
    if not litestar_bin:
        pytest.skip("litestar console entry point is not available")

    env = {key: value for key, value in os.environ.items() if key != "LITESTAR_APP"}
    result = subprocess.run(
        [litestar_bin, "queues", "run-task", "--help"],
        cwd=tmp_path,
        capture_output=True,
        check=False,
        timeout=30,
        env=env,
    )

    assert result.returncode == 0, result.stderr.decode()
    assert "task id" in result.stdout.decode().lower()


class _RecordingMemoryChannelsBackend(MemoryChannelsBackend):
    """Records teardown order so tests can assert the worker drains before channels close."""

    def __init__(self, order: "list[str]", **kwargs: "object") -> "None":
        super().__init__(**kwargs)  # type: ignore[arg-type]
        self._order = order

    async def on_shutdown(self) -> "None":
        self._order.append("channels_shutdown")
        await super().on_shutdown()

    async def publish(self, data: "bytes", channels: "Iterable[str]") -> "None":
        if self._queue is None:
            self._order.append("publish_after_shutdown")
        await super().publish(data, channels)


async def test_channels_before_queues_drains_worker_before_channels_close(caplog: "pytest.LogCaptureFixture") -> "None":
    """Regression: ChannelsPlugin registered before QueuePlugin must drain the worker first.

    Litestar runs on_startup/on_shutdown hooks around lifespan context managers, so a
    hook-based QueuePlugin drained its worker after the Channels backend had already torn
    down, flushing events into a dead sink ("Backend not yet initialized"). With both
    plugins as lifespan managers, LIFO exit drains the worker before channels close.
    """
    order: "list[str]" = []

    @task("tests.slow_publisher")
    async def slow_publisher() -> "str":
        try:
            for _ in range(10_000):
                await publish_task_progress(percent=1)
                await asyncio.sleep(0.02)
        except asyncio.CancelledError:
            order.append("worker_task_cancelled")
            raise
        return "done"

    channels = ChannelsPlugin(
        backend=_RecordingMemoryChannelsBackend(order, history=50), arbitrary_channels_allowed=True
    )
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01, graceful_shutdown_timeout=1),
            events=QueueEventsConfig(
                channels=channels,
                delivery=EventDeliveryConfig(buffer=EventBufferConfig(batch_size=4, flush_interval=0.05)),
            ),
        )
    )
    app = Litestar(plugins=[channels, plugin])

    with caplog.at_level(logging.DEBUG, logger="litestar_queues.events.publisher"):
        async with AsyncTestClient(app=app) as client:
            service = client.app.state["queue_service"]
            publisher = client.app.state["queue_event_publisher"]
            result = await service.enqueue(slow_publisher)
            for _ in range(200):
                await result.refresh()
                if result.status == "running":
                    break
                await asyncio.sleep(0.01)
            assert result.status == "running"
            await asyncio.sleep(0.1)

    assert "Backend not yet initialized" not in caplog.text
    assert "publish_after_shutdown" not in order
    assert publisher._live_failure_signature is None
    assert order.index("worker_task_cancelled") < order.index("channels_shutdown")


async def test_queues_before_channels_raises_configuration_error_at_startup() -> "None":
    """Misordered registration (QueuePlugin before ChannelsPlugin) fails fast at lifespan enter."""
    channels = ChannelsPlugin(backend=MemoryChannelsBackend(), arbitrary_channels_allowed=True)
    plugin = QueuePlugin(
        QueueConfig(
            worker=WorkerConfig(placement="asgi"),
            queue_backend="memory",
            events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig()),
        )
    )
    app = Litestar(plugins=[plugin, channels])

    def _find_configuration_error(exc: "BaseException") -> "QueueConfigurationError | None":
        if isinstance(exc, QueueConfigurationError):
            return exc
        for sub_exc in getattr(exc, "exceptions", ()):
            found = _find_configuration_error(sub_exc)
            if found is not None:
                return found
        return None

    with pytest.raises(BaseException) as exc_info:
        async with app.lifespan():
            pass

    error = _find_configuration_error(exc_info.value)
    assert error is not None
    assert "ChannelsPlugin must be registered before QueuePlugin" in str(error)
    assert "plugins=[channels, QueuePlugin(config)]" in str(error)


async def test_event_config_auto_resolves_registered_channels_plugin() -> "None":
    """Delivery without explicit Channels targets the registered ChannelsPlugin."""

    @task("tests.auto_resolved")
    async def auto_resolved() -> "str":
        await publish_task_progress(percent=50)
        return "ok"

    channels = ChannelsPlugin(backend=MemoryChannelsBackend(), arbitrary_channels_allowed=True)
    config = QueueConfig(
        queue_backend="memory",
        worker=WorkerConfig(placement="asgi", poll_interval=0.01),
        events=QueueEventsConfig(delivery=EventDeliveryConfig(buffer=None)),
    )
    plugin = QueuePlugin(config)
    app = Litestar(plugins=[channels, plugin])

    assert config.events is not None
    assert config.events.channels is None

    async with AsyncTestClient(app=app) as client:
        assert client.app.state["queue_event_channels"] is channels
        publisher = client.app.state["queue_event_publisher"]
        assert isinstance(publisher.sink, ChannelsQueueEventSink)
        assert publisher.sink.channels_backend is channels

        async with channels.start_subscription(QueueChannels.queue("default")) as subscriber:
            service = client.app.state["queue_service"]
            result = await service.enqueue(auto_resolved)
            received: "list[bytes]" = []

            async def collect() -> "None":
                async for payload in subscriber.iter_events():
                    received.append(payload)
                    if len(received) >= 3:
                        return

            await asyncio.wait_for(collect(), timeout=5)
            await result.refresh()

    assert result.status == "completed"
    assert any(b"task.progress" in payload for payload in received)
    assert config.events.channels is None


async def test_plugin_uses_registered_queue_backend_instance() -> "None":
    class CustomQueueBackend(BaseQueueBackend):
        __slots__ = ()

    try:
        queue_backend("custom-plugin")(CustomQueueBackend)
        plugin = QueuePlugin(QueueConfig(queue_backend="custom-plugin"))
        app_config = plugin.on_app_init(AppConfig())

        assert isinstance(plugin.get_service(app_config.state).get_queue_backend(), CustomQueueBackend)
    finally:
        _queue_backend_registry.pop("custom-plugin", None)


def test_plugin_warns_when_external_backend_has_no_maintenance_configured() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionConfig

    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend=CloudRunExecutionConfig(project_id="demo-project", job_name="worker-job"),
            worker=WorkerConfig(placement="external"),
            maintenance=None,
        )
    )
    with pytest.warns(UserWarning, match="QueueMaintenanceConfig"):
        plugin.on_app_init(AppConfig())


async def test_standalone_worker_lifespan_runs_app_hooks_and_binds_default_service() -> "None":
    from litestar_queues.backends import InMemoryQueueBackend
    from litestar_queues.task import get_default_service
    from litestar_queues.worker.runtime import WorkerRunResult

    events: "list[str]" = []

    class _SharedMemoryBackend(InMemoryQueueBackend):
        __slots__ = ()

    @task("tests.standalone_child")
    async def standalone_child() -> "str":
        return "child"

    @task("tests.standalone_parent")
    async def standalone_parent() -> "str":
        events.append(f"default_bound:{get_default_service() is not None}")
        child = await standalone_child.enqueue()
        return str(child.id)

    async def on_startup(app: "Litestar") -> "None":
        app.state["custom_resource"] = "initialized"
        events.append("app_startup")

    async def on_shutdown(app: "Litestar") -> "None":
        events.append(f"app_shutdown:{app.state.get('custom_resource')}")

    try:
        queue_backend("custom-shared")(_SharedMemoryBackend)
        plugin = QueuePlugin(
            QueueConfig(
                queue_backend="custom-shared",
                execution_backend="local",
                worker=WorkerConfig(placement="server", poll_interval=0.01),
            )
        )
        app = Litestar(plugins=[plugin], on_startup=[on_startup], on_shutdown=[on_shutdown])

        assert plugin.config.worker.run_app_lifespan is True

        async with plugin.open_worker_service(app) as worker_service:
            backend = worker_service.get_queue_backend()
            assert events == ["app_startup"]
            assert app.state["custom_resource"] == "initialized"
            assert app.state[plugin.config.service_state_key] is worker_service
            assert get_default_service() is worker_service
            await worker_service.open()
            try:
                parent_result = await worker_service.enqueue(standalone_parent)
                record = await backend.claim_task(parent_result.id)
                assert record is not None
                await worker_service.execute_record(record)
                stats = await backend.get_statistics()
                assert stats.pending == 1
            finally:
                await worker_service.close()
    finally:
        _queue_backend_registry.pop("custom-shared", None)

    assert events == ["app_startup", "default_bound:True", "app_shutdown:initialized"]
    assert get_default_service() is None
    assert int(WorkerRunResult.CLEAN) == 0


async def test_standalone_worker_lifespan_opt_out_skips_app_hooks_but_binds_default_service() -> "None":
    from litestar_queues.task import get_default_service

    events: "list[str]" = []

    async def on_startup() -> "None":
        events.append("app_startup")

    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="local",
            worker=WorkerConfig(placement="external", run_app_lifespan=False),
        )
    )
    app = Litestar(plugins=[plugin], on_startup=[on_startup])

    async with plugin.open_worker_service(app) as worker_service:
        assert events == []
        assert get_default_service() is worker_service

    assert get_default_service() is None


async def test_plugin_lifespan_filters_resident_only_schedules_by_placement() -> "None":
    from litestar_queues import QueueMaintenanceConfig
    from litestar_queues.execution import BaseExecutionBackend
    from litestar_queues.execution.factory import _execution_backend_registry

    backend_name = "tests-self-scheduling-resident"

    class _SelfSchedulingBackend(BaseExecutionBackend):
        __slots__ = ()

        @property
        def is_external(self) -> "bool":
            return True

        @property
        def schedules_on_enqueue(self) -> "bool":
            return True

        async def schedule(self, service: "QueueService", record: "Any") -> "str | None":
            del service
            return f"ref:{record.id}"

    @task("tests.plugin.resident_only", interval=3600, resident_only=True)
    async def resident_only_task() -> "str":
        return "resident"

    @task("tests.plugin.shared", interval=3600, resident_only=False)
    async def shared_task() -> "str":
        return "shared"

    _execution_backend_registry[backend_name] = _SelfSchedulingBackend
    try:
        external_plugin = QueuePlugin(
            QueueConfig(
                queue_backend="memory",
                execution_backend=backend_name,
                worker=WorkerConfig(placement="external"),
                maintenance=QueueMaintenanceConfig(),
            )
        )
        external_app = Litestar(plugins=[external_plugin])
        async with AsyncTestClient(app=external_app):
            external_backend = external_app.state["queue_service"].get_queue_backend()
            assert await external_backend.get_task_by_key("scheduled:tests.plugin.shared") is not None
            assert await external_backend.get_task_by_key("scheduled:tests.plugin.resident_only") is None

        asgi_plugin = QueuePlugin(
            QueueConfig(queue_backend="memory", execution_backend="local", worker=WorkerConfig(placement="asgi"))
        )
        asgi_app = Litestar(plugins=[asgi_plugin])
        async with AsyncTestClient(app=asgi_app):
            asgi_backend = asgi_app.state["queue_service"].get_queue_backend()
            assert await asgi_backend.get_task_by_key("scheduled:tests.plugin.shared") is not None
            assert await asgi_backend.get_task_by_key("scheduled:tests.plugin.resident_only") is not None
    finally:
        _execution_backend_registry.pop(backend_name, None)


async def test_plugin_auto_binds_and_rebinds_dependency_provider_from_app_state() -> "None":
    class _AppStateProvider:
        def __init__(self) -> "None":
            self.bound_label: "str | None" = None
            self.auto_bound = False

        def bind_app_state(self, state: "Any") -> "bool":
            label = state.get("container_label")
            if label is None or self.bound_label is not None:
                return False
            self.bound_label = label
            self.auto_bound = True
            return True

        def unbind_app_state(self) -> "None":
            if self.auto_bound:
                self.bound_label = None
                self.auto_bound = False

        def dependency_parameter_names(self, task: "Any") -> "frozenset[str]":
            del task
            return frozenset({"label"})

        @contextlib.asynccontextmanager
        async def __call__(self, task: "Any", record: "Any", context: "Any") -> "AsyncIterator[dict[str, object]]":
            del task, record, context
            assert self.bound_label is not None
            yield {"label": self.bound_label}

    @task("tests.provider.auto_bind")
    async def auto_bind_task(*, label: str) -> "str":
        return label

    provider = _AppStateProvider()
    shared_config = QueueConfig(
        queue_backend="memory",
        execution_backend="local",
        worker=WorkerConfig(placement="asgi", poll_interval=0.01),
        task_dependency_provider=provider,
    )

    first_app = Litestar(plugins=[QueuePlugin(shared_config)], state=State({"container_label": "first"}))
    async with AsyncTestClient(app=first_app) as client:
        first_result = await client.app.state[shared_config.service_state_key].enqueue(auto_bind_task)
        await first_result.wait(timeout=5.0, poll_interval=0.01)
        assert first_result.status == "completed", first_result.error
        assert first_result.result == "first"

    assert provider.bound_label is None
    assert provider.auto_bound is False

    second_app = Litestar(plugins=[QueuePlugin(shared_config)], state=State({"container_label": "second"}))
    async with AsyncTestClient(app=second_app) as client:
        second_result = await client.app.state[shared_config.service_state_key].enqueue(auto_bind_task)
        await second_result.wait(timeout=5.0, poll_interval=0.01)
        assert second_result.status == "completed", second_result.error
        assert second_result.result == "second"

    assert provider.bound_label is None
    assert provider.auto_bound is False


async def test_plugin_preserves_explicit_dependency_provider_binding_over_app_state() -> "None":
    class _ExplicitProvider:
        def __init__(self, explicit_label: "str") -> "None":
            self.bound_label = explicit_label
            self.bind_calls = 0
            self.unbind_calls = 0

        def bind_app_state(self, state: "Any") -> "bool":
            del state
            self.bind_calls += 1
            return False

        def unbind_app_state(self) -> "None":
            self.unbind_calls += 1

        def dependency_parameter_names(self, task: "Any") -> "frozenset[str]":
            del task
            return frozenset({"label"})

        @contextlib.asynccontextmanager
        async def __call__(self, task: "Any", record: "Any", context: "Any") -> "AsyncIterator[dict[str, object]]":
            del task, record, context
            yield {"label": self.bound_label}

    @task("tests.provider.explicit_bind")
    async def explicit_bind_task(*, label: str) -> "str":
        return label

    provider = _ExplicitProvider("explicit")
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="local",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01),
            task_dependency_provider=provider,
        )
    )
    app = Litestar(plugins=[plugin], state=State({"container_label": "app-state"}))
    async with AsyncTestClient(app=app) as client:
        result = await client.app.state[plugin.config.service_state_key].enqueue(explicit_bind_task)
        await result.wait(timeout=5.0, poll_interval=0.01)
        assert result.status == "completed", result.error
        assert result.result == "explicit"

    assert provider.bind_calls == 1
    assert provider.unbind_calls == 0


async def test_queue_config_provide_service_binds_and_restores_default() -> "None":
    outer_config = QueueConfig(queue_backend="memory", execution_backend="immediate")
    inner_config = QueueConfig(queue_backend="memory", execution_backend="immediate")

    async with outer_config.provide_service() as outer:
        assert get_default_service() is outer
        async with inner_config.provide_service() as inner:
            assert get_default_service() is inner
        assert get_default_service() is outer

        async with inner_config.provide_service(bind_default=False) as unbound:
            assert get_default_service() is outer
            assert unbound.is_open
        assert get_default_service() is outer

    assert get_default_service() is None

    sentinel = QueueService(outer_config)
    async with outer_config.provide_service() as opened:
        assert get_default_service() is opened
        set_default_service(sentinel)
    assert get_default_service() is sentinel
    set_default_service(None)


async def test_task_dependency_group_lifecycle_and_merging() -> "None":
    events: "list[str]" = []

    class _Provider:
        def __init__(self, name: "str", values: "dict[str, object]", *, fail_open: "bool" = False) -> "None":
            self.name = name
            self.values = values
            self.fail_open = fail_open

        async def open(self) -> "None":
            events.append(f"{self.name}.open")
            if self.fail_open:
                msg = f"{self.name} open failed"
                raise RuntimeError(msg)

        async def close(self) -> "None":
            events.append(f"{self.name}.close")

        def bind_app_state(self, state: "Any") -> "bool":
            events.append(f"{self.name}.bind")
            return bool(state)

        def unbind_app_state(self) -> "None":
            events.append(f"{self.name}.unbind")

        def dependency_parameter_names(self, _task: "Any") -> "frozenset[str]":
            return frozenset(self.values)

        @contextlib.asynccontextmanager
        async def __call__(self, task: "Any", record: "Any", context: "Any") -> "AsyncIterator[dict[str, object]]":
            events.append(f"{self.name}.enter")
            try:
                yield self.values
            finally:
                events.append(f"{self.name}.exit")

    class _CloseOnlyProvider:
        async def close(self) -> "None":
            events.append("close_only.close")

        async def __call__(self, _task: "Any", _record: "Any", _context: "Any") -> "dict[str, object]":
            return {"sync": True}

    async def resolver(_task: "Any", _record: "Any", _context: "Any") -> "dict[str, object]":
        return {"shared": "from-resolver", "resolved": 2}

    with pytest.raises(QueueConfigurationError):
        TaskDependencyGroup(cast("Any", "not-a-sequence"))
    with pytest.raises(QueueConfigurationError):
        TaskDependencyGroup(cast("Any", [object()]))

    first = _Provider("first", {"shared": "first", "one": 1})
    close_only = _CloseOnlyProvider()
    second = _Provider("second", {"shared": "second", "two": 2})
    group = TaskDependencyGroup((first, close_only, resolver, second))
    assert group.providers == (first, close_only, resolver, second)

    @task("tests.group.sample")
    async def sample() -> "None":
        return None

    assert group.dependency_parameter_names(sample) == frozenset({"shared", "one", "two"})
    assert group.bind_app_state({"ok": True}) is True
    await group.open()
    record = QueuedTaskRecord(task_name="tests.group.sample")
    context = TaskExecutionContext(
        task_id=str(record.id),
        task_name=record.task_name,
        queue=record.queue,
        worker_id="worker-1",
        execution_backend="local",
        execution_profile=None,
        attempt=1,
        event_publisher=QueueEventPublisher(),
    )
    async with group(sample, record, context) as merged:
        assert merged == {"shared": "second", "one": 1, "sync": True, "resolved": 2, "two": 2}
    await group.close()
    group.unbind_app_state()

    assert events == [
        "first.bind",
        "second.bind",
        "first.open",
        "second.open",
        "first.enter",
        "second.enter",
        "second.exit",
        "first.exit",
        "second.close",
        "close_only.close",
        "first.close",
        "second.unbind",
        "first.unbind",
    ]

    events.clear()
    failing = _Provider("failing", {}, fail_open=True)
    rollback_group = TaskDependencyGroup((first, close_only, failing))
    with pytest.raises(RuntimeError, match="failing open failed"):
        await rollback_group.open()
    assert events == ["first.open", "failing.open", "close_only.close", "first.close"]


async def test_task_dependency_group_refcounting_rollback_and_no_suppress() -> "None":
    events: "list[str]" = []

    class _Provider:
        def __init__(self, name: "str") -> "None":
            self.name = name

        async def open(self) -> "None":
            events.append(f"{self.name}.open")

        async def close(self) -> "None":
            events.append(f"{self.name}.close")

        def bind_app_state(self, state: "Any") -> "bool":
            events.append(f"{self.name}.bind")
            return bool(state)

        def unbind_app_state(self) -> "None":
            events.append(f"{self.name}.unbind")

        @contextlib.asynccontextmanager
        async def __call__(self, _task: "Any", _record: "Any", _context: "Any") -> "AsyncIterator[dict[str, object]]":
            yield {}

    first = _Provider("first")
    second = _Provider("second")
    shared_group = TaskDependencyGroup(cast("Any", (first, second)))
    await shared_group.open()
    await shared_group.open()
    assert events == ["first.open", "second.open"]
    await shared_group.close()
    assert events == ["first.open", "second.open"]
    await shared_group.close()
    assert events == ["first.open", "second.open", "second.close", "first.close"]

    events.clear()

    class _FailBindProvider:
        def bind_app_state(self, _state: "Any") -> "bool":
            msg = "bind failed"
            raise RuntimeError(msg)

        @contextlib.asynccontextmanager
        async def __call__(self, _task: "Any", _record: "Any", _context: "Any") -> "AsyncIterator[dict[str, object]]":
            yield {}

    bind_rollback = TaskDependencyGroup(cast("Any", (first, _FailBindProvider())))
    with pytest.raises(RuntimeError, match="bind failed"):
        bind_rollback.bind_app_state({"ok": True})
    assert events == ["first.bind", "first.unbind"]

    class _SuppressingContext:
        async def __aenter__(self) -> "dict[str, object]":
            return {}

        async def __aexit__(
            self, exc_type: "type[BaseException] | None", exc_val: "BaseException | None", exc_tb: "object"
        ) -> "bool":
            del exc_type, exc_val, exc_tb
            return True

    def _suppressing_provider(_task: "Any", _record: "Any", _context: "Any") -> "_SuppressingContext":
        return _SuppressingContext()

    @task("tests.group.suppress")
    async def sample() -> "None":
        return None

    record = QueuedTaskRecord(task_name="tests.group.suppress")
    context = TaskExecutionContext(
        task_id=str(record.id),
        task_name=record.task_name,
        queue=record.queue,
        worker_id="worker-1",
        execution_backend="local",
        execution_profile=None,
        attempt=1,
        event_publisher=QueueEventPublisher(),
    )
    suppressing_group = TaskDependencyGroup(cast("Any", (first, _suppressing_provider)))
    with pytest.raises(RuntimeError, match="body boom"):
        async with suppressing_group(sample, record, context):
            msg = "body boom"
            raise RuntimeError(msg)


async def test_channels_false_disables_discovery_and_sinks_do_not_bypass_order_check() -> "None":
    channels = ChannelsPlugin(backend=MemoryChannelsBackend(), arbitrary_channels_allowed=True)
    disabled_plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01),
            events=QueueEventsConfig(
                channels=False, delivery=EventDeliveryConfig(buffer=None, sinks=(InMemoryQueueEventSink(),))
            ),
        )
    )
    disabled_app = Litestar(plugins=[disabled_plugin, channels])
    async with AsyncTestClient(app=disabled_app) as client:
        assert disabled_plugin._effective_channels_backend() is None
        assert disabled_plugin.config.event_channels_state_key not in client.app.state

    misordered_plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01),
            events=QueueEventsConfig(
                channels=channels, delivery=EventDeliveryConfig(buffer=None, sinks=(InMemoryQueueEventSink(),))
            ),
        )
    )
    misordered_app = Litestar(plugins=[misordered_plugin, channels])
    with pytest.raises((QueueConfigurationError, ExceptionGroup)) as exc_info:
        async with misordered_app.lifespan():
            pass
    if isinstance(exc_info.value, ExceptionGroup):
        assert any(
            isinstance(err, QueueConfigurationError) and "registered before QueuePlugin" in str(err)
            for err in exc_info.value.exceptions
        )
    else:
        assert "registered before QueuePlugin" in str(exc_info.value)


async def test_standalone_worker_does_not_double_start_registered_channels_plugin() -> "None":
    starts = 0
    shutdowns = 0

    class _CountingBackend(MemoryChannelsBackend):
        async def on_startup(self) -> "None":
            nonlocal starts
            starts += 1
            await super().on_startup()

        async def on_shutdown(self) -> "None":
            nonlocal shutdowns
            shutdowns += 1
            await super().on_shutdown()

    channels = ChannelsPlugin(backend=_CountingBackend(), arbitrary_channels_allowed=True)
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="external", run_app_lifespan=True),
            events=QueueEventsConfig(delivery=EventDeliveryConfig(buffer=None)),
        )
    )
    app = Litestar(plugins=[channels, plugin])

    async with plugin.open_worker_service(app) as service, service:
        sink = service.get_event_publisher().sink
        assert isinstance(sink, ChannelsQueueEventSink)
        assert sink.manages_lifecycle is False
        assert starts == 1

    assert starts == 1
    assert shutdowns == 1


async def test_plugin_emits_queue_warning_and_restores_state_and_restarts_buffered_events() -> "None":
    warning_plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend=CloudRunExecutionConfig(project_id="demo", job_name="worker"),
            maintenance=None,
        )
    )
    with pytest.warns(QueueWarning, match="QueueMaintenanceConfig"):
        warning_plugin.on_app_init(AppConfig())

    sink = InMemoryQueueEventSink()
    config = QueueConfig(
        queue_backend="memory",
        worker=WorkerConfig(placement="asgi", poll_interval=0.01),
        events=QueueEventsConfig(
            channels=False,
            delivery=EventDeliveryConfig(buffer=EventBufferConfig(batch_size=5, flush_interval=0.05), sinks=(sink,)),
        ),
    )
    plugin = QueuePlugin(config)
    app = Litestar(plugins=[plugin])
    prior = QueueService(QueueConfig(queue_backend="memory"))
    set_default_service(prior)
    try:
        last_active: "QueueService | None" = None
        for _ in range(2):
            async with AsyncTestClient(app=app) as client:
                active = client.app.state[config.service_state_key]
                assert isinstance(active, QueueService)
                assert active is not last_active
                assert plugin.get_service(client.app.state) is active
                other_service = QueueService(QueueConfig(queue_backend="memory"))
                assert plugin.get_service(cast("Any", {config.service_state_key: other_service})) is other_service
                await client.app.state[config.event_publisher_state_key].publish(
                    QueueEvent(type="task.log", scope="task", task_id="restart-task", message="ok")
                )
            assert app.state[config.service_state_key] is active
            assert active.is_open is False
            assert config.worker_state_key not in app.state
            assert get_default_service() is prior
            last_active = active
        assert len(sink.events) == 2

        rebuilt = plugin.get_service()
        assert rebuilt is not last_active
        assert rebuilt.get_event_publisher() is not None
        standalone = QueueService(config)
        async with plugin.standalone_app_lifespan(app, service=standalone) as active_standalone:
            assert app.state[config.service_state_key] is active_standalone
            set_default_service(prior)
        assert app.state[config.service_state_key] is last_active
        assert get_default_service() is prior
    finally:
        set_default_service(None)


async def test_plugin_close_lifespan_reraises_external_cancellation_of_worker_task() -> "None":
    stop_event = asyncio.Event()

    async def _hang() -> "None":
        await stop_event.wait()

    plugin = QueuePlugin(QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="external")))
    task_handle = asyncio.create_task(_hang())
    await asyncio.sleep(0)
    plugin._worker_task = task_handle
    closer = asyncio.create_task(plugin._close_lifespan_resources())
    await asyncio.sleep(0)
    closer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closer
    assert task_handle.done()


async def test_server_placement_does_not_initialize_schedules_on_asgi_worker() -> "None":
    @task("tests.server_schedule_skip", interval=3600)
    async def scheduled() -> "str":
        return "ok"

    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="ephemeral",
            execution_backend="local",
            execution_backends=(CloudRunExecutionConfig(project_id="demo", job_name="job", schedules_on_enqueue=True),),
            worker=WorkerConfig(placement="server"),
        )
    )
    app = Litestar(plugins=[plugin])

    with (
        server_context(plugin.config.names) as nonce,
        EphemeralServerContext(nonce=nonce, namespace=plugin.config.names),
    ):
        async with AsyncTestClient(app=app) as client:
            service = client.app.state[plugin.config.service_state_key]
            assert await service.get_queue_backend().get_task_by_key("scheduled:tests.server_schedule_skip") is None


async def test_standalone_lifespan_restores_event_state_keys_and_refcounts_dependency_group() -> "None":
    from litestar_queues.config import TaskDependencyGroup

    events: "list[str]" = []

    class _TrackingProvider:
        def bind_app_state(self, state: "Any") -> "bool":
            events.append(f"bind:{state.get('tag')}")
            return True

        def unbind_app_state(self) -> "None":
            events.append("unbind")

        @contextlib.asynccontextmanager
        async def __call__(self, task: "Any", record: "Any", context: "Any") -> "AsyncIterator[dict[str, object]]":
            del task, record, context
            yield {}

    group = TaskDependencyGroup((_TrackingProvider(),))
    app_state: "dict[str, Any]" = {"tag": "first"}
    assert group.bind_app_state(app_state) is True
    assert group.bind_app_state(app_state) is True
    group.unbind_app_state()
    assert events == ["bind:first"]
    group.unbind_app_state()
    assert events == ["bind:first", "unbind"]

    channels = ChannelsPlugin(backend=MemoryChannelsBackend(), arbitrary_channels_allowed=True)
    config = QueueConfig(
        queue_backend="memory",
        worker=WorkerConfig(placement="external"),
        events=QueueEventsConfig(channels=channels, delivery=EventDeliveryConfig(buffer=None)),
    )
    plugin = QueuePlugin(config)
    app = Litestar(plugins=[channels, plugin])
    prior_publisher = object()
    prior_channels = object()
    app.state[config.event_publisher_state_key] = prior_publisher
    app.state[config.event_channels_state_key] = prior_channels

    standalone = QueueService(config)
    async with plugin.standalone_app_lifespan(app, service=standalone):
        assert app.state[config.event_publisher_state_key] is standalone.get_event_publisher()

    assert app.state[config.event_publisher_state_key] is prior_publisher
    assert app.state[config.event_channels_state_key] is prior_channels


async def test_nested_lifespan_with_non_binding_provider_keeps_outer_provider_bound() -> "None":
    events: "list[str]" = []

    class _ToggleBindProvider:
        def __init__(self) -> "None":
            self._calls = 0

        def bind_app_state(self, state: "Any") -> "bool":
            del state
            self._calls += 1
            if self._calls == 1:
                events.append("bind:outer")
                return True
            events.append("skip:inner")
            return False

        def unbind_app_state(self) -> "None":
            events.append("unbind")

        @contextlib.asynccontextmanager
        async def __call__(self, task: "Any", record: "Any", context: "Any") -> "AsyncIterator[dict[str, object]]":
            del task, record, context
            yield {}

    config = QueueConfig(
        queue_backend="memory",
        worker=WorkerConfig(placement="external", run_app_lifespan=False),
        task_dependency_provider=_ToggleBindProvider(),
    )
    plugin = QueuePlugin(config)
    app = Litestar(plugins=[plugin])
    standalone = QueueService(config)

    async with AsyncTestClient(app=app):
        assert events == ["bind:outer"]
        async with plugin.standalone_app_lifespan(app, service=standalone), plugin._lifespan(app):
            assert events == ["bind:outer", "skip:inner"]
        assert events == ["bind:outer", "skip:inner"]

    assert events == ["bind:outer", "skip:inner", "unbind"]


async def test_get_service_before_on_app_init_does_not_create_premature_auto_channels_publisher(
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    config = QueueConfig(
        queue_backend="memory",
        worker=WorkerConfig(placement="external"),
        events=QueueEventsConfig(delivery=EventDeliveryConfig(buffer=None)),
    )
    plugin = QueuePlugin(config)
    calls: "list[tuple[Any, bool]]" = []
    original = QueueConfig.get_event_publisher

    def _spy_get_event_publisher(
        self: "QueueConfig", *, channels_backend: "Any" = None, manage_channels_lifecycle: "bool" = False
    ) -> "Any":
        calls.append((channels_backend, manage_channels_lifecycle))
        return original(self, channels_backend=channels_backend, manage_channels_lifecycle=manage_channels_lifecycle)

    monkeypatch.setattr(QueueConfig, "get_event_publisher", _spy_get_event_publisher)

    service_before_init = plugin.get_service()
    assert service_before_init._event_publisher is None
    assert calls == []

    channels = ChannelsPlugin(backend=MemoryChannelsBackend(), arbitrary_channels_allowed=True)
    app_config = AppConfig(plugins=[channels, plugin])
    plugin.on_app_init(app_config)
    assert len(calls) == 1
    assert calls[0][0] is channels

    service_after_init = plugin.get_service()
    assert service_after_init._event_publisher is not None
    assert len(calls) == 2
    assert calls[1][0] is channels
