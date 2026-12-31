"""Tests for generic TaskDependencyProvider contracts and minimal external DI shims."""

import inspect
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from functools import partial
from typing import TYPE_CHECKING, Annotated, Any, get_args, get_origin, get_type_hints

import pytest
from litestar import Litestar
from litestar.datastructures import State
from litestar.testing import AsyncTestClient

from litestar_queues import (
    QueueConfig,
    QueuePlugin,
    QueueService,
    Task,
    TaskDependencyGroup,
    TaskExecutionContext,
    WorkerConfig,
    task,
)
from litestar_queues.backends.ephemeral.server import EphemeralServerContext
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import QueuedTaskRecord
from litestar_queues.worker.invocation import server_context

if TYPE_CHECKING:
    from collections.abc import Mapping

pytestmark = pytest.mark.anyio


class _Inject:
    pass


class _SimpleContainerShim:
    def __init__(self, *, container: "Any | None" = None) -> "None":
        self._bound: "Any | None" = container
        self._auto_bound: "Any | None" = None
        self.open_count = 0
        self.close_count = 0

    def bind_app_state(self, state: "Any") -> "bool":
        if self._bound is not None:
            return False
        candidate = state.get("container")
        if candidate is None:
            return False
        self._bound = candidate
        self._auto_bound = candidate
        return True

    def unbind_app_state(self) -> "None":
        if self._auto_bound is None:
            return
        if self._bound is self._auto_bound:
            self._bound = None
        self._auto_bound = None

    def open(self) -> "None":
        self.open_count += 1

    async def close(self) -> "None":
        self.close_count += 1

    def dependency_parameter_names(self, task_obj: "Task[..., object]") -> "frozenset[str]":
        return frozenset(self._injected_params(task_obj))

    @asynccontextmanager
    async def __call__(
        self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
    ) -> "AsyncIterator[Mapping[str, object]]":
        del record, context
        assert self._bound is not None
        deps = self._injected_params(task)
        yield {name: self._bound[dep_type] for name, dep_type in deps.items()}

    @staticmethod
    def _injected_params(task: "Task[..., object]") -> "dict[str, Any]":
        target = task.function.func if isinstance(task.function, partial) else task.function
        hints = get_type_hints(target, include_extras=True)
        resolved: dict[str, Any] = {}
        for name in inspect.signature(task.function).parameters:
            annotation = hints.get(name)
            if get_origin(annotation) is Annotated:
                base, *meta = get_args(annotation)
                if any(item is _Inject or isinstance(item, _Inject) for item in meta):
                    resolved[name] = base
        return resolved


async def test_dependency_precedence_and_declared_parameter_exclusion() -> "None":
    class _HybridProvider:
        def dependency_parameter_names(self, task: "Task[..., object]") -> "frozenset[str]":
            return frozenset({"injected"}) if "injected" in inspect.signature(task.function).parameters else frozenset()

        @asynccontextmanager
        async def __call__(
            self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
        ) -> "AsyncIterator[Mapping[str, object]]":
            del task, record, context
            yield {
                "injected": "from-provider",
                "sender": "provider@example.com",
                "_task_context": "hijacked",
                "extra": "provider-extra",
            }

    @task("precedence.plain")
    async def plain(sender: str = "fallback", **kwargs: object) -> "list[object]":
        assert isinstance(kwargs.pop("_task_context"), TaskExecutionContext)
        return [sender, kwargs]

    @task("precedence.hybrid")
    async def hybrid(injected: str, sender: str = "fallback", **kwargs: object) -> "list[object]":
        assert isinstance(kwargs.pop("_task_context"), TaskExecutionContext)
        return [injected, sender, kwargs]

    @task("precedence.positional")
    async def positional(
        sender: str = "fallback", _task_context: "TaskExecutionContext | None" = None
    ) -> "list[object]":
        assert isinstance(_task_context, TaskExecutionContext)
        return [sender, True]

    @task("precedence.injected-context")
    async def injected_context(*, injected: str, _task_context: "TaskExecutionContext | None" = None) -> "list[object]":
        assert isinstance(_task_context, TaskExecutionContext)
        return [injected, True]

    async def plain_resolver(
        _task: "Task[..., object]", _record: "QueuedTaskRecord", _context: "TaskExecutionContext"
    ) -> "dict[str, object]":
        return {"sender": "resolver@example.com", "_task_context": "hijacked"}

    plain_config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_resolver=plain_resolver,
    )
    async with QueueService(plain_config) as service:
        overridden = await service.enqueue(plain, sender="explicit@example.com")
        defaulted = await service.enqueue(plain)
        pos_overridden = await service.enqueue(positional, "positional@example.com", "hijacked-context")
        assert overridden.status == "completed", overridden.error
        assert overridden.result == ["explicit@example.com", {}]
        assert defaulted.status == "completed", defaulted.error
        assert defaulted.result == ["resolver@example.com", {}]
        assert pos_overridden.status == "completed", pos_overridden.error
        assert pos_overridden.result == ["positional@example.com", True]

    hybrid_config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=_HybridProvider(),
    )
    async with QueueService(hybrid_config) as service:
        result = await service.enqueue(hybrid, sender="explicit@example.com", extra="explicit-extra")
        context_result = await service.enqueue(injected_context, _task_context="hijacked")
        assert result.status == "completed", result.error
        assert result.result == ["from-provider", "explicit@example.com", {"extra": "explicit-extra"}]
        assert context_result.status == "completed", context_result.error
        assert context_result.result == ["from-provider", True]
        with pytest.raises(TypeError, match="injected"):
            await service.enqueue(hybrid, injected="explicit-injected")


async def test_plugin_lifespan_cleans_up_service_when_startup_fails(monkeypatch: "pytest.MonkeyPatch") -> "None":
    events: list[str] = []

    class _TrackingProvider:
        def open(self) -> "None":
            events.append("open")

        async def close(self) -> "None":
            events.append("close")

        @asynccontextmanager
        async def __call__(
            self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
        ) -> "AsyncIterator[Mapping[str, object]]":
            del task, record, context
            yield {}

    class _FailingOpenProvider(_TrackingProvider):
        def open(self) -> "None":
            msg = "open failed"
            raise QueueConfigurationError(msg)

    failing_plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="external"),
            task_dependency_provider=_FailingOpenProvider(),
        )
    )
    failing_app = Litestar(plugins=[failing_plugin])
    with pytest.raises((QueueConfigurationError, ExceptionGroup)) as open_exc:
        async with failing_app.lifespan():
            pass
    if isinstance(open_exc.value, ExceptionGroup):
        assert any(
            isinstance(err, QueueConfigurationError) and "open failed" in str(err) for err in open_exc.value.exceptions
        )
    else:
        assert "open failed" in str(open_exc.value)
    with pytest.raises(RuntimeError, match="external"):
        failing_plugin.get_running_service()

    schedule_plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory", worker=WorkerConfig(placement="asgi"), task_dependency_provider=_TrackingProvider()
        )
    )

    async def boom_schedules(self: "QueueService") -> "list[QueuedTaskRecord]":
        del self
        msg = "schedule init failed"
        raise RuntimeError(msg)

    app = Litestar(plugins=[schedule_plugin])
    monkeypatch.setattr(QueueService, "initialize_schedules", boom_schedules)
    with pytest.raises((RuntimeError, ExceptionGroup)) as sched_exc:
        async with app.lifespan():
            pass
    if isinstance(sched_exc.value, ExceptionGroup):
        assert any(
            isinstance(err, RuntimeError) and "schedule init failed" in str(err) for err in sched_exc.value.exceptions
        )
    else:
        assert "schedule init failed" in str(sched_exc.value)
    assert events == ["open", "close"]
    with pytest.raises(RuntimeError, match="asgi"):
        schedule_plugin.get_running_service()


async def test_generic_provider_bind_app_state_and_group_composition() -> "None":
    provider = _SimpleContainerShim()
    group = TaskDependencyGroup([provider])
    container = {str: "from-state"}

    assert group.bind_app_state(State()) is False
    assert group.bind_app_state(State({"container": container})) is True

    @task("tests.generic.group")
    async def run(*, label: Annotated[str, _Inject]) -> "str":
        return label

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=group,
    )
    async with QueueService(config) as service:
        result = await service.enqueue(run)
        assert result.status == "completed", result.error
        assert result.result == "from-state"

    group.unbind_app_state()
    assert provider._bound is None
    assert provider.open_count == 1
    assert provider.close_count == 1


async def test_dependency_provider_opens_and_closes_under_server_placement() -> "None":
    provider = _SimpleContainerShim(container={str: "server-mode"})
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="ephemeral",
            worker=WorkerConfig(placement="server", run_app_lifespan=False),
            task_dependency_provider=provider,
        )
    )
    app = Litestar(plugins=[plugin])
    with (
        server_context(plugin.config.names) as nonce,
        EphemeralServerContext(nonce=nonce, namespace=plugin.config.names),
    ):
        async with app.lifespan():
            assert provider.open_count == 1
            assert provider.close_count == 0
        assert provider.close_count == 1

        async with plugin.open_worker_service(app) as worker_service, worker_service:
            assert provider.open_count == 2
            assert provider.close_count == 1
        assert provider.close_count == 2


async def test_declared_dependencies_excluded_from_positional_payload_and_arguments_identity() -> "None":
    provider = _SimpleContainerShim(container={str: "injected-label"})

    @task("tests.generic.unique_args", unique_by="arguments")
    async def unique_task(value: int, *, label: Annotated[str, _Inject]) -> "list[object]":
        return [value, label]

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="local",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=provider,
    )
    async with QueueService(config) as service:
        first = await service.enqueue(unique_task, 42)
        duplicate = await service.enqueue(unique_task, 42)
        stored = await service.get_task(first.id)

        assert duplicate.id == first.id
        assert stored is not None
        assert stored.args == (42,)
        assert "label" not in stored.kwargs

        claimed = await service.get_queue_backend().claim_task(first.id)
        assert claimed is not None
        completed = await service.execute_record(claimed)
        assert completed.status == "completed"
        assert completed.result == [42, "injected-label"]


async def test_declared_dependencies_preserve_defaults_variadics_sync_and_partial_tasks() -> "None":
    provider = _SimpleContainerShim(container={str: "dep-value"})

    @task("tests.generic.variadic")
    async def variadic_task(
        first: int, *rest: int, label: Annotated[str, _Inject], flag: bool = True, **extra: object
    ) -> "dict[str, object]":
        assert isinstance(extra.pop("_task_context"), TaskExecutionContext)
        return {"first": first, "rest": list(rest), "label": label, "flag": flag, "extra": extra}

    @task("tests.generic.sync")
    def sync_task(name: str, *, label: Annotated[str, _Inject]) -> "str":
        return f"{name}:{label}"

    def _base_partial(prefix: str, value: str, *, label: Annotated[str, _Inject]) -> "str":
        return f"{prefix}:{value}:{label}"

    partial_task = task("tests.generic.partial")(partial(_base_partial, "pre"))

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=provider,
    )
    async with QueueService(config) as service:
        variadic_res = await service.enqueue(variadic_task, 1, 2, 3, extra_key="x")
        sync_res = await service.enqueue(sync_task, "ada")
        partial_res = await service.enqueue(partial_task, "val")

    assert variadic_res.result == {
        "first": 1,
        "rest": [2, 3],
        "label": "dep-value",
        "flag": True,
        "extra": {"extra_key": "x"},
    }
    assert sync_res.result == "ada:dep-value"
    assert partial_res.result == "pre:val:dep-value"


async def test_minimal_dishka_user_shim_works_with_queue_plugin() -> "None":
    pytest.importorskip("dishka")
    from dishka import FromDishka, Provider, Scope, from_context, make_async_container, provide
    from dishka.integrations.base import default_parse_dependency
    from dishka.integrations.litestar import setup_dishka

    closed_attempts: list[str] = []

    class _DishkaShim:
        def __init__(self) -> "None":
            self._container: "Any | None" = None
            self._auto_bound = False

        def bind_app_state(self, state: "Any") -> "bool":
            container = state.get("dishka_container") if callable(getattr(state, "get", None)) else None
            if container is None or self._container is not None:
                return False
            self._container = container
            self._auto_bound = True
            return True

        def unbind_app_state(self) -> "None":
            if self._auto_bound:
                self._container = None
                self._auto_bound = False

        def _deps(self, task: "Task[..., object]") -> "dict[str, Any]":
            hints = get_type_hints(task.function, include_extras=True)
            return {
                name: key
                for name, param in inspect.signature(task.function).parameters.items()
                if name in hints and (key := default_parse_dependency(param, hints[name])) is not None
            }

        def dependency_parameter_names(self, task: "Task[..., object]") -> "frozenset[str]":
            return frozenset(self._deps(task))

        @asynccontextmanager
        async def __call__(
            self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
        ) -> "AsyncIterator[Mapping[str, object]]":
            assert self._container is not None
            deps = self._deps(task)
            ctx = {QueuedTaskRecord: record, TaskExecutionContext: context}
            async with self._container(context=ctx, scope=Scope.REQUEST) as request_container:
                resolved = {
                    name: await request_container.get(key.type_hint, component=key.component)
                    for name, key in deps.items()
                }
                yield resolved

    class _AppProvider(Provider):
        record = from_context(provides=QueuedTaskRecord, scope=Scope.REQUEST)
        exec_context = from_context(provides=TaskExecutionContext, scope=Scope.REQUEST)

        @provide(scope=Scope.REQUEST)
        async def attempt_label(self, record: QueuedTaskRecord) -> AsyncIterator[str]:
            try:
                yield f"dishka:{record.task_name}"
            finally:
                closed_attempts.append(str(record.id))

    @task("tests.shims.dishka")
    async def run_dishka(
        name: str,
        *,
        label: FromDishka[str],
        service: FromDishka[QueueService],
        exec_context: FromDishka[TaskExecutionContext],
    ) -> "list[object]":
        return [name, label, isinstance(service, QueueService), exec_context.task_name]

    shim = _DishkaShim()
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="local",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01),
            task_dependency_provider=shim,
        )
    )
    queue_provider = Provider()
    queue_provider.provide(plugin.get_running_service, scope=Scope.APP, provides=QueueService)
    container = make_async_container(_AppProvider(), queue_provider)
    app = Litestar(plugins=[plugin])
    setup_dishka(container, app)
    try:
        async with AsyncTestClient(app=app) as client:
            handle = await client.app.state[plugin.config.service_state_key].enqueue(run_dishka, "Ada")
            await handle.wait(timeout=5.0, poll_interval=0.01)
            assert handle.status == "completed", handle.error
            assert handle.result == ["Ada", "dishka:tests.shims.dishka", True, "tests.shims.dishka"]
            assert closed_attempts == [str(handle.id)]
    finally:
        await container.close()
    assert shim._container is None


async def test_minimal_svcs_user_shim_works_with_queue_plugin() -> "None":
    svcs = pytest.importorskip("svcs")
    closed_attempts: list[str] = []

    class _SvcsShim:
        def __init__(self) -> "None":
            self._registry: "Any | None" = None
            self._auto_bound = False

        def bind_app_state(self, state: "Any") -> "bool":
            registry = state.get("svcs_registry") if callable(getattr(state, "get", None)) else None
            if registry is None or self._registry is not None:
                return False
            self._registry = registry
            self._auto_bound = True
            return True

        def unbind_app_state(self) -> "None":
            if self._auto_bound:
                self._registry = None
                self._auto_bound = False

        def _deps(self, task: "Task[..., object]") -> "dict[str, Any]":
            return _SimpleContainerShim._injected_params(task)

        def dependency_parameter_names(self, task: "Task[..., object]") -> "frozenset[str]":
            return frozenset(self._deps(task))

        @asynccontextmanager
        async def __call__(
            self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
        ) -> "AsyncIterator[Mapping[str, object]]":
            del context
            assert self._registry is not None
            deps = self._deps(task)
            async with svcs.Container(self._registry) as container:
                resolved = {name: await container.aget(dep_type) for name, dep_type in deps.items()}
                try:
                    yield resolved
                finally:
                    closed_attempts.append(str(record.id))

    class _Greeter:
        def greet(self, name: str) -> "str":
            return f"svcs:{name}"

    @task("tests.shims.svcs")
    async def run_svcs(
        name: str, *, greeter: Annotated[_Greeter, _Inject], service: Annotated[QueueService, _Inject]
    ) -> "list[object]":
        return [greeter.greet(name), isinstance(service, QueueService)]

    shim = _SvcsShim()
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="local",
            worker=WorkerConfig(placement="asgi", poll_interval=0.01),
            task_dependency_provider=shim,
        )
    )
    registry = svcs.Registry()
    registry.register_factory(_Greeter, _Greeter)
    registry.register_factory(QueueService, plugin.get_running_service)
    app = Litestar(plugins=[plugin], state=State({"svcs_registry": registry}))
    try:
        async with AsyncTestClient(app=app) as client:
            handle = await client.app.state[plugin.config.service_state_key].enqueue(run_svcs, "Grace")
            await handle.wait(timeout=5.0, poll_interval=0.01)
            assert handle.status == "completed", handle.error
            assert handle.result == ["svcs:Grace", True]
            assert closed_attempts == [str(handle.id)]
    finally:
        await registry.aclose()
    assert shim._registry is None
