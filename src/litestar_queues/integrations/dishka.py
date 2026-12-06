"""Dishka dependency providers for queue tasks and running queue services."""

import inspect
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
from types import ModuleType
from typing import TYPE_CHECKING, Annotated, Any, get_args, get_origin, get_type_hints
from weakref import WeakKeyDictionary

from litestar_queues.events import QueueEventProducer
from litestar_queues.exceptions import MissingDependencyError, QueueConfigurationError
from litestar_queues.service import QueueService

try:
    from dishka import DependencyKey, FromComponent, Provider, Scope
except ImportError as exc:  # pragma: no cover - exercised only when dishka extra is absent
    _DISHKA_PACKAGE = "dishka"
    raise MissingDependencyError(_DISHKA_PACKAGE) from exc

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
    the first task attempt in a running service creates the root container in
    the current process and service shutdown closes it once the last service
    using this provider stops.
    """

    __slots__ = (
        "_bound_container",
        "_container_factory",
        "_dependency_cache",
        "_open_services",
        "_owned_container",
        "_scope",
    )

    def __init__(
        self, *, scope: "BaseScope" = Scope.REQUEST, container_factory: "Callable[[], AsyncContainer] | None" = None
    ) -> None:
        """Configure the attempt scope and optional process-local root factory."""
        self._scope = scope
        self._container_factory = container_factory
        self._bound_container: "AsyncContainer | None" = None
        self._owned_container: "AsyncContainer | None" = None
        self._open_services = 0
        self._dependency_cache: "WeakKeyDictionary[object, dict[str, DependencyKey]]" = WeakKeyDictionary()

    def bind(self, container: "AsyncContainer") -> None:
        """Borrow a root container supplied by the application."""
        if self._open_services and (
            (self._bound_container is not None and self._bound_container is not container)
            or self._owned_container is not None
        ):
            msg = "Bind the Dishka container before starting QueueService."
            raise QueueConfigurationError(msg)
        self._bound_container = container

    def dependency_parameter_names(self, task: "Task[..., object]") -> "frozenset[str]":
        """Return the positional-or-keyword and keyword-only parameters supplied by Dishka."""
        return frozenset(self._task_dependencies(task))

    def open(self) -> None:
        """Track a running queue service using this provider."""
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
        container = self._resolve_root_container()
        dependencies = self._task_dependencies(task)
        child = container(scope=self._scope)
        containers = _AttemptContainers(root=container, child=child)
        async with child:
            token = _current_containers.set(containers)
            try:
                yield {
                    name: await child.get(dependency.type_hint, component=dependency.component)
                    for name, dependency in dependencies.items()
                }
            finally:
                containers.root = None
                containers.child = None
                _current_containers.reset(token)

    def _resolve_root_container(self) -> "AsyncContainer":
        if self._bound_container is not None:
            return self._bound_container
        if self._owned_container is None:
            if not self._open_services or self._container_factory is None:
                msg = (
                    "Dishka task dependencies require a bound container or a container_factory "
                    "on a running QueueService."
                )
                raise QueueConfigurationError(msg)
            self._owned_container = self._container_factory()
        return self._owned_container

    def _task_dependencies(self, task: "Task[..., object]") -> "dict[str, DependencyKey]":
        """Read Dishka markers without evaluating unrelated payload and return annotations."""
        try:
            cached = self._dependency_cache.get(task.function)
        except TypeError:
            cached = None
        if cached is not None:
            return cached

        globalns: "dict[str, Any] | None" = None
        annotation_scope: "ModuleType | None" = None
        dependencies: "dict[str, DependencyKey]" = {}
        for name, parameter in task.signature.parameters.items():
            hint = parameter.annotation
            if isinstance(hint, str):
                if annotation_scope is None:
                    globalns = self._task_globals(task.function)
                    annotation_scope = ModuleType(__name__)
                hint = self._resolve_string_hint(task.name, name, hint, annotation_scope, globalns)
                if hint is None:
                    continue
            dependency = self._parse_dependency_key(task.name, name, parameter, hint)
            if dependency is not None:
                dependencies[name] = dependency

        with suppress(TypeError):
            self._dependency_cache[task.function] = dependencies
        return dependencies

    @staticmethod
    def _task_globals(function: "Any") -> "dict[str, Any] | None":
        target: "Any" = inspect.unwrap(function)
        while isinstance(target, partial):
            target = inspect.unwrap(target.func)
        if not inspect.isroutine(target):
            target = inspect.unwrap(target.__call__)
        return getattr(target, "__globals__", None)

    @staticmethod
    def _resolve_string_hint(
        task_name: "str",
        param_name: "str",
        hint: "str",
        annotation_scope: "ModuleType",
        globalns: "dict[str, Any] | None",
    ) -> "Any":
        annotation_scope.__annotations__ = {param_name: hint}
        try:
            return get_type_hints(annotation_scope, globalns=globalns, include_extras=True)[param_name]
        except (NameError, AttributeError) as exc:
            if "FromDishka" in hint or "FromComponent" in hint:
                msg = (
                    f"Could not resolve Dishka dependency annotation for parameter {param_name!r} "
                    f"on task {task_name!r}: {exc}"
                )
                raise QueueConfigurationError(msg) from exc
            return None

    @staticmethod
    def _parse_dependency_key(
        task_name: "str", name: "str", parameter: "inspect.Parameter", hint: "Any"
    ) -> "DependencyKey | None":
        if get_origin(hint) is not Annotated:
            return None
        hint_type, *metadata = get_args(hint)
        marker = next((item for item in metadata if isinstance(item, _component_marker_type)), None)
        if marker is None:
            return None
        if parameter.kind not in {inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY}:
            msg = f"Dishka dependency {name!r} on task {task_name!r} must accept a keyword argument."
            raise QueueConfigurationError(msg)
        return DependencyKey(hint_type, marker.component)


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
