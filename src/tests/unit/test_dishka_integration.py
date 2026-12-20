import asyncio
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from functools import partial
from types import SimpleNamespace
from typing import TYPE_CHECKING, Annotated, Any, ForwardRef, Literal, NewType, cast

import pytest
from dishka import (
    AsyncContainer,
    FromComponent,
    FromDishka,
    Provider,
    Scope,
    from_context,
    make_async_container,
    provide,
)
from dishka.integrations.litestar import inject, setup_dishka
from litestar import Litestar, get
from litestar.datastructures import State
from litestar.testing import AsyncTestClient

from litestar_queues import QueueConfig, QueuePlugin, QueueService, Task, WorkerConfig, task
from litestar_queues.backends.ephemeral.server import EphemeralServerContext
from litestar_queues.events import QueueEventProducer, TaskExecutionContext
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.integrations.dishka import (
    DishkaTaskDependencyProvider,
    QueueServiceProvider,
    get_current_app_container,
    get_current_task_container,
)
from litestar_queues.models import QueuedTaskRecord
from litestar_queues.worker import Worker

if TYPE_CHECKING:
    _Payload = str

pytestmark = pytest.mark.anyio

_ReadOnlyUrl = NewType("_ReadOnlyUrl", str)


class _Attempt:
    pass


class _Application:
    pass


class _Resources(Provider):
    def __init__(self) -> None:
        super().__init__()
        self.events: list[str] = []

    @provide(scope=Scope.REQUEST)
    async def attempt(self) -> AsyncIterator[_Attempt]:
        self.events.append("open attempt")
        try:
            yield _Attempt()
        finally:
            self.events.append("close attempt")

    @provide(scope=Scope.APP)
    async def application(self) -> AsyncIterator[_Application]:
        self.events.append("open application")
        try:
            yield _Application()
        finally:
            self.events.append("close application")


class _NamedResources(Provider):
    component = "named"

    @provide(scope=Scope.REQUEST)
    def value(self) -> str:
        return "component"


class _QualifiedResources(Provider):
    @provide(scope=Scope.REQUEST)
    def readonly_url(self) -> _ReadOnlyUrl:
        return _ReadOnlyUrl("postgres://readonly")

    @provide(scope=Scope.REQUEST)
    def plain_url(self) -> str:
        return "postgres://primary"

    @provide(scope=Scope.REQUEST)
    def attempts_batch(self) -> list[_Attempt]:
        return [_Attempt()]

    @provide(scope=Scope.REQUEST)
    def mode(self) -> Literal["fast"]:
        return "fast"


async def _partial_target(prefix: str, value: str, *, attempt: "FromDishka[_Attempt]") -> str:
    assert isinstance(attempt, _Attempt)
    return f"{prefix}:{value}"


async def test_dishka_injects_only_marked_parameters_and_borrows_the_application_container() -> None:
    resources = _Resources()
    container = make_async_container(resources, _NamedResources())
    provider = DishkaTaskDependencyProvider()
    provider.bind(container)

    @task("dishka.scope")
    async def run(
        plain: "_Payload", *, attempt: "FromDishka[_Attempt]", named: Annotated[str, FromComponent("named")]
    ) -> "_Payload":
        child = get_current_task_container()
        assert child is not None
        assert await child.get(_Attempt) is attempt
        assert get_current_app_container() is container
        await child.get(_Application)
        if plain == "fail":
            msg = "attempt failed"
            raise RuntimeError(msg)
        return f"{plain} {named}"

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=provider,
    )
    try:
        async with QueueService(config) as service:
            result = await service.enqueue("dishka.scope", plain="payload")
            failed = await service.enqueue("dishka.scope", plain="fail")
            assert result.status == "completed", result.error
            assert result.result == "payload component"
            assert failed.status == "failed"
            assert failed.error is not None and "attempt failed" in failed.error
        assert get_current_app_container() is None
        assert get_current_task_container() is None
        assert resources.events == [
            "open attempt",
            "open application",
            "close attempt",
            "open attempt",
            "close attempt",
        ]
    finally:
        await container.close()
    assert resources.events[-1] == "close application"


async def test_dishka_omits_injected_parameters_from_positional_payloads_and_arguments_identity() -> None:
    @task("dishka.identity", unique_by="arguments", unique_until="forever")
    async def run(attempt: FromDishka[_Attempt], payload: str) -> str:
        assert isinstance(attempt, _Attempt)
        return f"received {payload}"

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=DishkaTaskDependencyProvider(
            container_factory=lambda: make_async_container(_Resources())
        ),
    )
    async with QueueService(config) as service:
        first = await service.enqueue("dishka.identity", "payload")
        duplicate = await service.enqueue("dishka.identity", payload="payload")
        assert first.status == "completed", first.error
        assert first.result == "received payload"
        assert duplicate.id == first.id
        record = await service.get_task(first.id)
        assert record is not None
        assert record.args == ("payload",)
        assert record.kwargs == {}
        with pytest.raises(TypeError, match="attempt"):
            await service.enqueue("dishka.identity", payload="different", attempt="supplied")


async def test_dishka_detached_child_cannot_access_expired_attempt_containers() -> None:
    child_started = asyncio.Event()
    attempt_closing = asyncio.Event()
    child_observed_teardown = asyncio.Event()
    attempt_finished = asyncio.Event()
    observed: list[tuple[bool, bool]] = []
    child: asyncio.Task[None] | None = None

    async def observe() -> None:
        observed.append((get_current_app_container() is not None, get_current_task_container() is not None))
        child_started.set()
        await attempt_closing.wait()
        observed.append((get_current_app_container() is not None, get_current_task_container() is not None))
        child_observed_teardown.set()
        await attempt_finished.wait()
        observed.append((get_current_app_container() is not None, get_current_task_container() is not None))

    class Resources(Provider):
        @provide(scope=Scope.REQUEST)
        async def attempt(self) -> AsyncIterator[_Attempt]:
            try:
                yield _Attempt()
            finally:
                attempt_closing.set()
                await child_observed_teardown.wait()

    @task("dishka.detached")
    async def run(*, attempt: FromDishka[_Attempt]) -> None:
        nonlocal child
        assert isinstance(attempt, _Attempt)
        child = asyncio.create_task(observe())
        await child_started.wait()

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=DishkaTaskDependencyProvider(
            container_factory=lambda: make_async_container(Resources())
        ),
    )
    async with QueueService(config) as service:
        try:
            result = await service.enqueue("dishka.detached")
            assert result.status == "completed", result.error
        finally:
            attempt_closing.set()
            attempt_finished.set()
            if child is not None:
                await child
        assert observed == [(True, True), (False, False), (False, False)]


async def test_dishka_reconstructs_defaults_and_variadic_payload_arguments() -> None:
    @task("dishka.variadics", unique_by="arguments", unique_until="forever")
    async def run(
        attempt: FromDishka[_Attempt], payload: str = "default", *parts: str, count: int = 1, **options: object
    ) -> list[object]:
        assert isinstance(attempt, _Attempt)
        assert isinstance(options.pop("_task_context"), TaskExecutionContext)
        return [payload, list(parts), count, options]

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=DishkaTaskDependencyProvider(
            container_factory=lambda: make_async_container(_Resources())
        ),
    )
    async with QueueService(config) as service:
        first = await service.enqueue("dishka.variadics", suffix="a")
        same = await service.enqueue("dishka.variadics", "default", count=1, suffix="a")
        variadic = await service.enqueue("dishka.variadics", "custom", "first", "second", count=2, suffix="b")
        assert first.status == "completed", first.error
        assert first.result == ["default", [], 1, {"suffix": "a"}]
        assert same.id == first.id
        assert variadic.status == "completed", variadic.error
        assert variadic.result == ["custom", ["first", "second"], 2, {"suffix": "b"}]


async def test_dishka_factory_stays_open_until_the_last_service_closes_and_reopens() -> None:
    resources = _Resources()
    containers: list[AsyncContainer] = []

    def make_container() -> AsyncContainer:
        container = make_async_container(resources)
        containers.append(container)
        return container

    @task("dishka.factory")
    async def run(*, application: FromDishka[_Application]) -> bool:
        return isinstance(application, _Application)

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=DishkaTaskDependencyProvider(container_factory=make_container),
    )
    first = QueueService(config)
    second = QueueService(config)
    async with first:
        assert containers == []
        async with second:
            result = await second.enqueue("dishka.factory")
            assert result.status == "completed", result.error
            assert result.result is True
        assert resources.events == ["open application"]
        assert (await first.enqueue("dishka.factory")).result is True
    assert resources.events == ["open application", "close application"]
    assert len(containers) == 1
    async with first:
        assert (await first.enqueue("dishka.factory")).result is True
    assert len(containers) == 2
    assert resources.events == ["open application", "close application"] * 2


async def test_dishka_resolves_the_same_running_queue_service_in_a_request_and_task_attempt() -> None:
    provider = DishkaTaskDependencyProvider()
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            execution_backend="local",
            worker=WorkerConfig(placement="asgi"),
            task_dependency_provider=provider,
        )
    )
    resolved: list[QueueService] = []

    @task("dishka.queue-service")
    async def run(*, queue_service: FromDishka[QueueService], events: FromDishka[QueueEventProducer]) -> str:
        resolved.append(queue_service)
        assert isinstance(events, QueueEventProducer)
        return "ran"

    @get("/")
    @inject
    async def enqueue(service: FromDishka[QueueService]) -> str:
        resolved.append(service)
        result = await service.enqueue("dishka.queue-service")
        await result.wait(timeout=5)
        assert result.status == "completed", result.error
        return str(result.result)

    container = make_async_container(QueueServiceProvider(plugin))
    app = Litestar(route_handlers=[enqueue], plugins=[plugin], logging_config=None)
    setup_dishka(container, app)
    provider.bind(container)
    try:
        async with AsyncTestClient(app) as client:
            response = await client.get("/")
            assert response.text == "ran"
            assert resolved == [plugin.get_service(), plugin.get_service()]
    finally:
        await container.close()


async def test_dishka_queue_service_depends_on_the_bound_plugin_and_standalone_lifespan() -> None:
    plugin = QueuePlugin(QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="external")))
    other_plugin = QueuePlugin(plugin.config)
    container = make_async_container(QueueServiceProvider(plugin))
    try:
        async with container() as child:
            with pytest.raises(RuntimeError, match="external"):
                await child.get(QueueService)
            async with (
                plugin.open_worker_service() as worker,
                worker,
                other_plugin.open_worker_service() as other_worker,
                other_worker,
            ):
                assert await child.get(QueueService) is worker
            with pytest.raises(RuntimeError, match="external"):
                await child.get(QueueService)
    finally:
        await container.close()


async def test_dishka_factory_opens_and_closes_for_a_server_placement_worker_service() -> None:
    resources = _Resources()

    def make_container() -> AsyncContainer:
        return make_async_container(resources, QueueServiceProvider(plugin))

    plugin = QueuePlugin(
        QueueConfig(task_dependency_provider=DishkaTaskDependencyProvider(container_factory=make_container))
    )

    @task("dishka.server-worker")
    async def run(*, active_service: FromDishka[QueueService], application: FromDishka[_Application]) -> bool:
        return active_service is service and isinstance(application, _Application)

    with EphemeralServerContext(nonce="dishka-server-test", namespace=plugin.config.names):
        async with plugin.open_worker_service() as service, service:
            result = await service.enqueue("dishka.server-worker")
            worker = Worker(service, plugin.config.worker)
            assert await worker.run_once() == 1
            await result.wait(timeout=5)
            assert result.status == "completed", result.error
            assert result.result is True
    assert resources.events == ["open application", "close application"]


async def test_dishka_resolves_newtype_nested_partial_and_sync_tasks() -> None:
    resources = _Resources()
    provider = DishkaTaskDependencyProvider(
        container_factory=lambda: make_async_container(resources, _QualifiedResources())
    )

    @task("dishka.annotated")
    async def annotated_task(
        payload: "asyncio.MissingType",  # type: ignore[name-defined]
        *,
        url: FromDishka[_ReadOnlyUrl],
        plain_url: FromDishka[str],
        forward_attempt: FromDishka["_Attempt"],
        forward_batch: FromDishka[list["_Attempt"]],
        mode: FromDishka[Literal["fast"]],
    ) -> list[str]:
        assert isinstance(forward_attempt, _Attempt)
        assert len(forward_batch) == 1 and isinstance(forward_batch[0], _Attempt)
        return [str(payload), url, plain_url, mode]

    nested_partial = task("dishka.partial")(partial(partial(_partial_target, "a"), "b"))

    @task("dishka.sync")
    def sync_task(label: str, *, attempt: FromDishka[_Attempt]) -> str:
        assert isinstance(attempt, _Attempt)
        return f"sync:{label}"

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=provider,
    )
    async with QueueService(config) as service:
        annotated_res = await service.enqueue(annotated_task, "ok")
        partial_res = await service.enqueue(nested_partial)
        sync_res = await service.enqueue(sync_task, "done")
        assert annotated_res.status == "completed", annotated_res.error
        assert annotated_res.result == ["ok", "postgres://readonly", "postgres://primary", "fast"]
        assert partial_res.status == "completed", partial_res.error
        assert partial_res.result == "a:b"
        assert sync_res.status == "completed", sync_res.error
        assert sync_res.result == "sync:done"
    assert get_current_task_container() is None
    assert get_current_app_container() is None
    assert resources.events == [
        "open attempt",
        "close attempt",
        "open attempt",
        "close attempt",
        "open attempt",
        "close attempt",
    ]


async def test_dishka_configuration_guards_and_lazy_lifespan_binding() -> None:
    provider = DishkaTaskDependencyProvider()

    @task("dishka.guard")
    async def guarded(*, attempt: FromDishka[_Attempt]) -> bool:
        return isinstance(attempt, _Attempt)

    @task("dishka.posonly")
    async def posonly(attempt: FromDishka[_Attempt], /) -> bool:
        return isinstance(attempt, _Attempt)

    @task("dishka.unresolved")
    async def unresolved(*, missing: "FromDishka[NonExistentType]") -> None:  # type: ignore[name-defined]  # noqa: F821
        del missing

    @task("dishka.unresolved-inner")
    async def unresolved_inner(*, missing: FromDishka["NonExistentType"]) -> None:  # type: ignore[name-defined]  # noqa: F821
        del missing

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=provider,
    )
    container = make_async_container(_Resources())
    other = make_async_container(_Resources())
    try:
        async with QueueService(config) as service:
            failed = await service.enqueue(guarded)
            assert failed.status == "failed"
            assert failed.error is not None and "bound container or a container_factory" in failed.error

            provider.bind(container)
            provider.bind(container)
            with pytest.raises(QueueConfigurationError, match="Bind the Dishka container"):
                provider.bind(other)

            completed = await service.enqueue(guarded)
            assert completed.status == "completed", completed.error
            assert completed.result is True

            with pytest.raises(QueueConfigurationError, match="keyword argument"):
                await service.enqueue(posonly)

            with pytest.raises(QueueConfigurationError, match="Could not resolve Dishka dependency annotation"):
                await service.enqueue(unresolved)

            with pytest.raises(QueueConfigurationError, match="Could not resolve Dishka dependency annotation"):
                await service.enqueue(unresolved_inner)
    finally:
        await container.close()
        await other.close()


async def test_explicit_enqueue_kwargs_take_precedence_over_provider_and_resolver_values() -> None:
    class _HybridProvider:
        def dependency_parameter_names(self, task_obj: "Task[..., object]") -> "frozenset[str]":
            del task_obj
            return frozenset({"injected"})

        @asynccontextmanager
        async def __call__(
            self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
        ) -> "AsyncIterator[Mapping[str, object]]":
            del task, record, context
            yield {
                "injected": "from-provider",
                "sender": "default@example.com",
                "extra": "provider-extra",
                "_task_context": "hijacked",
            }

    @task("precedence.plain")
    async def plain(sender: str = "fallback", **kwargs: object) -> list[object]:
        assert isinstance(kwargs.pop("_task_context"), TaskExecutionContext)
        return [sender, kwargs]

    @task("precedence.hybrid")
    async def hybrid(injected: str, sender: str = "fallback", **kwargs: object) -> list[object]:
        assert isinstance(kwargs.pop("_task_context"), TaskExecutionContext)
        return [injected, sender, kwargs]

    @task("precedence.positional")
    async def positional(sender: str = "fallback", _task_context: "TaskExecutionContext | None" = None) -> list[object]:
        assert isinstance(_task_context, TaskExecutionContext)
        return [sender, True]

    @task("precedence.dishka-context")
    async def dishka_context(*, injected: str, _task_context: "TaskExecutionContext | None" = None) -> list[object]:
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
        context_result = await service.enqueue(dishka_context, _task_context="hijacked")
        assert result.status == "completed", result.error
        assert result.result == ["from-provider", "explicit@example.com", {"extra": "explicit-extra"}]
        assert context_result.status == "completed", context_result.error
        assert context_result.result == ["from-provider", True]


async def test_plugin_lifespan_cleans_up_service_when_startup_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[str] = []

    class _TrackingProvider:
        def open(self) -> None:
            events.append("open")

        async def close(self) -> None:
            events.append("close")

        @asynccontextmanager
        async def __call__(
            self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
        ) -> "AsyncIterator[Mapping[str, object]]":
            del task, record, context
            yield {}

    class _FailingOpenProvider(_TrackingProvider):
        def open(self) -> None:
            msg = "open failed"
            raise QueueConfigurationError(msg)

    failing_plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="external"),
            task_dependency_provider=_FailingOpenProvider(),
        )
    )
    failing_app = Litestar(plugins=[failing_plugin], logging_config=None)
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

    async def boom_schedules(self: QueueService) -> "list[QueuedTaskRecord]":
        del self
        msg = "schedule init failed"
        raise RuntimeError(msg)

    app = Litestar(plugins=[schedule_plugin], logging_config=None)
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


@pytest.mark.parametrize(
    "make_state",
    [
        lambda container: State({"dishka_container": container}),
        lambda container: {"dishka_container": container},
        lambda container: SimpleNamespace(dishka_container=container),
    ],
)
async def test_dishka_bind_app_state_and_unbind_lifecycle(make_state: "Any") -> None:
    container = make_async_container(_Resources())
    provider = DishkaTaskDependencyProvider()
    try:
        assert provider.bind_app_state(State()) is False
        assert provider.bind_app_state({}) is False
        assert provider.bind_app_state(SimpleNamespace()) is False
        assert provider.bind_app_state(None) is False

        assert provider.bind_app_state(make_state(container)) is True
        assert provider._bound_container is container
        assert provider._auto_bound_container is container

        provider.open()
        provider.unbind_app_state()
        assert provider._bound_container is container
        assert provider._auto_bound_container is container

        await provider.close()
        provider.unbind_app_state()
        assert cast("Any", provider)._bound_container is None
        assert cast("Any", provider)._auto_bound_container is None
    finally:
        await container.close()


async def test_dishka_bind_app_state_preserves_explicit_and_factory_containers() -> None:
    explicit = make_async_container(_Resources())
    auto = make_async_container(_Resources())
    try:
        explicit_provider = DishkaTaskDependencyProvider()
        explicit_provider.bind(explicit)
        assert explicit_provider.bind_app_state(State({"dishka_container": auto})) is False
        assert explicit_provider._bound_container is explicit
        assert explicit_provider._auto_bound_container is None
        explicit_provider.unbind_app_state()
        assert explicit_provider._bound_container is explicit

        overridden_provider = DishkaTaskDependencyProvider()
        assert overridden_provider.bind_app_state(State({"dishka_container": auto})) is True
        overridden_provider.bind(explicit)
        overridden_provider.unbind_app_state()
        assert overridden_provider._bound_container is explicit
        assert overridden_provider._auto_bound_container is None

        @task("dishka.factory-state")
        async def run(*, attempt: FromDishka[_Attempt]) -> bool:
            return isinstance(attempt, _Attempt)

        factory_provider = DishkaTaskDependencyProvider(container_factory=lambda: make_async_container(_Resources()))
        config = QueueConfig(
            queue_backend="memory",
            execution_backend="immediate",
            worker=WorkerConfig(placement="external"),
            task_dependency_provider=factory_provider,
        )
        async with QueueService(config) as service:
            result = await service.enqueue(run)
            assert result.status == "completed", result.error
            assert factory_provider.bind_app_state(State({"dishka_container": auto})) is False
            assert factory_provider._bound_container is None
    finally:
        await explicit.close()
        await auto.close()


async def test_dishka_explicit_bind_of_same_container_clears_auto_bound_marker() -> None:
    container = make_async_container(_Resources())
    provider = DishkaTaskDependencyProvider()
    try:
        assert provider.bind_app_state(State({"dishka_container": container})) is True
        provider.bind(container)
        provider.unbind_app_state()
        assert provider._bound_container is container
        assert provider._auto_bound_container is None
    finally:
        await container.close()


async def test_dishka_deferred_unbind_runs_when_last_service_closes() -> None:
    container = make_async_container(_Resources())
    provider = DishkaTaskDependencyProvider()
    try:
        assert provider.bind_app_state(State({"dishka_container": container})) is True
        provider.open()
        provider.unbind_app_state()
        assert provider._bound_container is container
        assert provider._pending_unbind is True

        await provider.close()
        assert cast("Any", provider)._bound_container is None
        assert cast("Any", provider)._auto_bound_container is None
        assert cast("Any", provider)._pending_unbind is False
    finally:
        await container.close()


def test_dishka_annotated_metadata_string_is_not_a_forward_ref() -> None:
    assert DishkaTaskDependencyProvider._contains_forward_ref(Annotated[int, "metadata"]) is False
    assert DishkaTaskDependencyProvider._contains_forward_ref(Annotated[ForwardRef("MissingType"), "metadata"]) is True


async def test_dishka_rebind_same_container_clears_pending_unbind() -> None:
    container = make_async_container(_Resources())
    provider = DishkaTaskDependencyProvider()
    try:
        state = State({"dishka_container": container})
        assert provider.bind_app_state(state) is True
        provider.open()
        provider.unbind_app_state()
        assert provider._pending_unbind is True

        assert provider.bind_app_state(state) is True
        assert cast("Any", provider)._pending_unbind is False
        await provider.close()
        assert provider._bound_container is container
    finally:
        await container.close()


async def test_dishka_passes_record_and_context_in_attempt_container_context() -> None:
    class _ContextProvider(Provider):
        record = from_context(provides=QueuedTaskRecord, scope=Scope.REQUEST)
        exec_context = from_context(provides=TaskExecutionContext, scope=Scope.REQUEST)

    @task("dishka.context-injection")
    async def run(
        *, record: FromDishka[QueuedTaskRecord], exec_context: FromDishka[TaskExecutionContext]
    ) -> tuple[str, str]:
        return (str(record.id), exec_context.task_id)

    config = QueueConfig(
        queue_backend="memory",
        execution_backend="immediate",
        worker=WorkerConfig(placement="external"),
        task_dependency_provider=DishkaTaskDependencyProvider(
            container_factory=lambda: make_async_container(_ContextProvider())
        ),
    )
    async with QueueService(config) as service:
        result = await service.enqueue(run)
        assert result.status == "completed", result.error
        assert result.result == (str(result.id), str(result.id))
