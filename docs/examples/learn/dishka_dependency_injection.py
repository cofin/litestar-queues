"""Integrating Dishka scoped dependencies and QueueServiceProvider with Litestar Queues."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from uuid import UUID

from dishka import AsyncContainer, FromDishka, Provider, Scope, make_async_container
from dishka.integrations.litestar import inject, setup_dishka
from litestar import Litestar, post
from litestar.params import FromPath
from litestar.status_codes import HTTP_202_ACCEPTED
from litestar.testing import AsyncTestClient

from litestar_queues import QueueConfig, QueuePlugin, QueueService, TaskResult, WorkerConfig, task
from litestar_queues.integrations.dishka import DishkaTaskDependencyProvider, QueueServiceProvider


class Greeting:
    """Example application service injected into queue tasks."""

    def format(self, name: str) -> str:
        """Build a greeting string."""
        return f"Hello, {name}"


@task("docs.dishka.greet")
async def greet(name: str, *, greeting: FromDishka[Greeting]) -> str:
    """Execute a task whose Dishka dependency is resolved per attempt."""
    return greeting.format(name)


@post("/greet/{name:str}", status_code=202)
@inject
async def enqueue_greeting(name: FromPath[str], queue: FromDishka[QueueService]) -> dict[str, str]:
    """Enqueue the greeting task through the Dishka-provided QueueService."""
    result = await queue.enqueue(greet, name)
    return {"task_id": str(result.id)}


def make_container(queue_plugin: QueuePlugin) -> AsyncContainer:
    """Build the application Dishka container with QueueServiceProvider registered."""
    services = Provider()
    services.provide(Greeting, scope=Scope.APP)
    return make_async_container(services, QueueServiceProvider(queue_plugin))


def create_app() -> tuple[Litestar, QueuePlugin]:
    """Create a Litestar application wired with Dishka and Litestar Queues."""
    dependencies = DishkaTaskDependencyProvider()
    queue_plugin = QueuePlugin(
        QueueConfig(
            queue_backend="memory", worker=WorkerConfig(placement="asgi"), task_dependency_provider=dependencies
        )
    )
    container = make_container(queue_plugin)

    @asynccontextmanager
    async def dishka_lifespan(_app: Litestar) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await container.close()

    app = Litestar(route_handlers=[enqueue_greeting], plugins=[queue_plugin], lifespan=[dishka_lifespan])
    setup_dishka(container, app)
    dependencies.bind(container)
    return app, queue_plugin


async def main() -> None:
    """Verify HTTP enqueueing and Dishka-backed task execution."""
    app, queue_plugin = create_app()
    async with AsyncTestClient(app=app) as client:
        response = await client.post("/greet/Ada")
        assert response.status_code == HTTP_202_ACCEPTED
        task_id = UUID(response.json()["task_id"])
        result = TaskResult(task_id, greet.name, service=queue_plugin.get_service())
        await result.wait(timeout=5.0)
        assert result.status == "completed", result.error
        assert result.result == "Hello, Ada"
