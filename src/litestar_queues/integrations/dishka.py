"""Dishka dependency providers for queue tasks and running queue services."""

import inspect
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
from types import ModuleType
from typing import TYPE_CHECKING, Annotated, get_args, get_origin, get_type_hints

from dishka import DependencyKey, FromComponent, Provider, Scope

from litestar_queues.events import QueueEventProducer
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.service import QueueService

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Mapping

    from dishka import AsyncContainer, BaseScope

    from litestar_queues.events import TaskExecutionContext
    from litestar_queues.models import QueuedTaskRecord
    from litestar_queues.plugin import QueuePlugin
    from litestar_queues.task import Task

__all__ = (
    "DishkaTaskDependencyProvider",
    "QueueServiceProvider",
    "get_current_app_container",
    "get_current_task_container",
)


@dataclass(slots=True)
class _AttemptContainers:
    root: "AsyncContainer | None"
    child: "AsyncContainer | None"


_component_marker_type = type(FromComponent())
_current_containers: "ContextVar[_AttemptContainers | None]" = ContextVar(
    "litestar_queues_dishka_containers", default=None
)


def get_current_task_container() -> "AsyncContainer | None":
    """Return the active attempt container, if inside a Dishka-backed task."""
    containers = _current_containers.get()
    return containers.child if containers is not None else None


def get_current_app_container() -> "AsyncContainer | None":
    """Return the root container for the active Dishka-backed task, if any."""
    containers = _current_containers.get()
    return containers.root if containers is not None else None


class DishkaTaskDependencyProvider:
    """Open a child Dishka scope for each queue task attempt.

    A bound application container stays owned by its caller. With a factory,
    service startup creates the root in the current process and service shutdown
    closes it once the last service using this provider stops.
    """

    def __init__(
        self, *, scope: "BaseScope" = Scope.REQUEST, container_factory: "Callable[[], AsyncContainer] | None" = None
    ) -> None:
        """Configure the attempt scope and optional process-local root factory."""
        self._scope = scope
        self._container_factory = container_factory
        self._bound_container: "AsyncContainer | None" = None
        self._owned_container: "AsyncContainer | None" = None
        self._open_services = 0

    def bind(self, container: "AsyncContainer") -> None:
        """Borrow a root container supplied by the application before startup."""
        if self._open_services and self._bound_container is not container:
            msg = "Bind the Dishka container before starting QueueService."
            raise QueueConfigurationError(msg)
        self._bound_container = container

    def dependency_parameter_names(self, task: "Task[..., object]") -> "frozenset[str]":
        """Return the positional-or-keyword and keyword-only parameters supplied by Dishka."""
        return frozenset(_task_dependencies(task))

    def open(self) -> None:
        """Acquire the root container for a queue service."""
        if self._bound_container is None and self._owned_container is None:
            factory = self._container_factory
            if factory is None:
                msg = "Bind a Dishka container before startup or configure a container_factory."
                raise QueueConfigurationError(msg)
            self._owned_container = factory()
        self._open_services += 1

    async def close(self) -> None:
        """Release a service reference and close the last factory-owned root."""
        if not self._open_services:
            return
        self._open_services -= 1
        if self._open_services == 0 and self._owned_container is not None:
            container, self._owned_container = self._owned_container, None
            await container.close()

    @asynccontextmanager
    async def __call__(
        self, task: "Task[..., object]", record: "QueuedTaskRecord", context: "TaskExecutionContext"
    ) -> "AsyncIterator[Mapping[str, object]]":
        """Resolve marked arguments and expose the request and root containers.

        Yields:
            The keyword arguments supplied by Dishka for this attempt.
        """
        del record, context
        container = self._bound_container if self._bound_container is not None else self._owned_container
        if container is None:
            msg = "Dishka task dependencies require a running QueueService with a configured container."
            raise QueueConfigurationError(msg)
        child = container(scope=self._scope)
        containers = _AttemptContainers(root=container, child=child)
        async with child:
            token = _current_containers.set(containers)
            try:
                yield {
                    name: await child.get(dependency.type_hint, component=dependency.component)
                    for name, dependency in _task_dependencies(task).items()
                }
            finally:
                containers.root = None
                containers.child = None
                _current_containers.reset(token)


class QueueServiceProvider(Provider):
    """Expose a plugin's running queue service and event producer to Dishka."""

    def __init__(self, plugin: "QueuePlugin", *, scope: "BaseScope" = Scope.REQUEST) -> None:
        """Bind queue dependencies to the supplied plugin instance."""
        super().__init__(scope=scope)
        self._plugin = plugin
        self.provide(self._get_service, cache=False)
        self.provide(self._get_event_producer, cache=False)

    def _get_service(self) -> QueueService:
        return self._plugin.get_running_service()

    def _get_event_producer(self) -> QueueEventProducer:
        return self._get_service().get_event_producer()


def _task_dependencies(task: "Task[..., object]") -> "dict[str, DependencyKey]":
    """Read Dishka markers without evaluating unrelated payload and return annotations."""
    function = inspect.unwrap(task.function)
    if isinstance(function, partial):
        function = inspect.unwrap(function.func)
    if not inspect.isroutine(function):
        function = function.__call__
    globalns = getattr(function, "__globals__", None)
    annotation_scope = ModuleType(__name__)
    dependencies: "dict[str, DependencyKey]" = {}
    for name, parameter in task.signature.parameters.items():
        hint = parameter.annotation
        if isinstance(hint, str):
            annotation_scope.__annotations__ = {name: hint}
            try:
                hint = get_type_hints(annotation_scope, globalns=globalns, include_extras=True)[name]
            except NameError:
                continue
        if get_origin(hint) is not Annotated:
            continue
        hint_type, *metadata = get_args(hint)
        marker = next((item for item in metadata if isinstance(item, _component_marker_type)), None)
        if marker is None:
            continue
        if parameter.kind not in {inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY}:
            msg = f"Dishka dependency {name!r} on task {task.name!r} must accept a keyword argument."
            raise QueueConfigurationError(msg)
        dependencies[name] = DependencyKey(hint_type, marker.component)
    return dependencies
