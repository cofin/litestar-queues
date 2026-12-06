import asyncio
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Annotated

import pytest
from dishka import AsyncContainer, FromComponent, FromDishka, Provider, Scope, make_async_container, provide
from dishka.integrations.litestar import inject, setup_dishka
from litestar import Litestar, get
from litestar.testing import AsyncTestClient

from litestar_queues import QueueConfig, QueuePlugin, QueueService, WorkerConfig, task
from litestar_queues.backends.ephemeral.server import EphemeralServerContext
from litestar_queues.events import QueueEventProducer, TaskExecutionContext
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.worker import Worker

if TYPE_CHECKING:
    _Payload = str

__all__ = ()

pytestmark = pytest.mark.anyio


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


async def test_dishka_injects_only_marked_parameters_and_borrows_the_application_container() -> None:
    from litestar_queues.integrations.dishka import (
        DishkaTaskDependencyProvider,
        get_current_app_container,
        get_current_task_container,
    )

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
    from litestar_queues.integrations.dishka import DishkaTaskDependencyProvider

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
        with pytest.raises((QueueConfigurationError, TypeError), match="attempt"):
            await service.enqueue("dishka.identity", payload="different", attempt="supplied")


async def test_dishka_detached_child_cannot_access_expired_attempt_containers() -> None:
    from litestar_queues.integrations.dishka import (
        DishkaTaskDependencyProvider,
        get_current_app_container,
        get_current_task_container,
    )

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
    from litestar_queues.integrations.dishka import DishkaTaskDependencyProvider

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
    from litestar_queues.integrations.dishka import DishkaTaskDependencyProvider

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
    from litestar_queues.integrations.dishka import DishkaTaskDependencyProvider, QueueServiceProvider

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
    from litestar_queues.integrations.dishka import QueueServiceProvider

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
    from litestar_queues.integrations.dishka import DishkaTaskDependencyProvider, QueueServiceProvider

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
