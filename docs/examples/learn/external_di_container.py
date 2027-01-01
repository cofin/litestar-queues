"""Connecting any external scoped DI container to Litestar Queues."""

import inspect
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from typing import Annotated, Any, get_args, get_origin, get_type_hints
from uuid import UUID

from litestar import Litestar, post
from litestar.datastructures import State
from litestar.di import NamedDependency
from litestar.params import FromPath
from litestar.status_codes import HTTP_202_ACCEPTED
from litestar.testing import AsyncTestClient

from litestar_queues import (
    QueueConfig,
    QueuePlugin,
    QueueService,
    Task,
    TaskExecutionContext,
    TaskResult,
    WorkerConfig,
    task,
)
from litestar_queues.models import QueuedTaskRecord


class Inject:
    """Marker tagging task parameters resolved from the application container."""


class Greeting:
    """Example application service resolved per task attempt."""

    def __init__(self, prefix: str = "Hello") -> None:
        self._prefix = prefix

    def format(self, name: str) -> str:
        """Build a greeting string."""
        return f"{self._prefix}, {name}"


class AppContainer:
    """Minimal application container demonstrating per-attempt resource scopes."""

    def __init__(self, factories: Mapping[type[Any], Callable[[], Any]]) -> None:
        self._factories = dict(factories)
        self.closed_scopes = 0

    @asynccontextmanager
    async def enter_scope(self) -> AsyncIterator[Callable[[type[Any]], Any]]:
        """Open a fresh attempt scope and record cleanup on exit.

        Yields:
            A resolver callable for the current attempt scope.
        """
        scoped: dict[type[Any], Any] = {}

        def resolve(dep_type: type[Any]) -> Any:
            if dep_type not in scoped:
                scoped[dep_type] = self._factories[dep_type]()
            return scoped[dep_type]

        try:
            yield resolve
        finally:
            self.closed_scopes += 1


class ContainerTaskDependencyProvider:
    """Minimal TaskDependencyProvider shim for any scoped DI container."""

    def __init__(self, *, state_key: str = "container", container: AppContainer | None = None) -> None:
        self._state_key = state_key
        self._container = container
        self._auto_bound = False

    def bind_app_state(self, state: Any) -> bool:
        """Borrow the container from ``app.state`` when none was explicitly passed."""
        if self._container is not None:
            return False
        candidate = (
            state.get(self._state_key)
            if callable(getattr(state, "get", None))
            else getattr(state, self._state_key, None)
        )
        if candidate is None:
            return False
        self._container = candidate
        self._auto_bound = True
        return True

    def unbind_app_state(self) -> None:
        """Release an auto-bound container during plugin shutdown."""
        if self._auto_bound:
            self._container = None
            self._auto_bound = False

    def dependency_parameter_names(self, task: Task[..., object]) -> frozenset[str]:
        """Exclude container-injected parameters from enqueued payloads."""
        return frozenset(self._injected_types(task))

    @asynccontextmanager
    async def __call__(
        self, task: Task[..., object], record: QueuedTaskRecord, context: TaskExecutionContext
    ) -> AsyncIterator[Mapping[str, object]]:
        """Enter a fresh container scope and resolve injected parameters for one attempt.

        Yields:
            Mapping of parameter names to resolved dependency instances.
        """
        _ = (record, context)
        if self._container is None:
            msg = "No container is bound to ContainerTaskDependencyProvider."
            raise RuntimeError(msg)
        deps = self._injected_types(task)
        if not deps:
            yield {}
            return
        async with self._container.enter_scope() as resolve:
            yield {name: resolve(dep_type) for name, dep_type in deps.items()}

    @staticmethod
    def _injected_types(task: Task[..., object]) -> dict[str, type[Any]]:
        hints = get_type_hints(task.function, include_extras=True)
        resolved: dict[str, type[Any]] = {}
        for name in inspect.signature(task.function).parameters:
            annotation = hints.get(name)
            if get_origin(annotation) is Annotated:
                base, *meta = get_args(annotation)
                if any(item is Inject or isinstance(item, Inject) for item in meta):
                    resolved[name] = base
        return resolved


@task("docs.container.greet")
async def greet(name: str, *, greeting: Annotated[Greeting, Inject]) -> str:
    """Execute a task whose dependency is resolved per attempt."""
    return greeting.format(name)


@post("/greet/{name:str}", status_code=202)
async def enqueue_greeting(name: FromPath[str], queue_service: NamedDependency[QueueService]) -> dict[str, str]:
    """Enqueue the greeting task through the injected QueueService."""
    result = await queue_service.enqueue(greet, name)
    return {"task_id": str(result.id)}


def create_app() -> tuple[Litestar, QueuePlugin, AppContainer]:
    """Create a Litestar application wired with an external container and QueuePlugin."""
    queue_plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="asgi"),
            task_dependency_provider=ContainerTaskDependencyProvider(),
        )
    )
    container = AppContainer({Greeting: Greeting, QueueService: queue_plugin.get_running_service})
    app = Litestar(route_handlers=[enqueue_greeting], plugins=[queue_plugin], state=State({"container": container}))
    return app, queue_plugin, container


async def main() -> None:
    """Verify HTTP enqueueing and container-backed task execution."""
    app, queue_plugin, container = create_app()
    async with AsyncTestClient(app=app) as client:
        response = await client.post("/greet/Ada")
        assert response.status_code == HTTP_202_ACCEPTED
        task_id = UUID(response.json()["task_id"])
        result = TaskResult(task_id, greet.name, service=queue_plugin.get_service())
        await result.wait(timeout=5.0)
        assert result.status == "completed", result.error
        assert result.result == "Hello, Ada"
        assert container.closed_scopes == 1
