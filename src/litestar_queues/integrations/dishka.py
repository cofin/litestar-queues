"""Dishka dependency providers for queue tasks and running queue services."""

import inspect
from collections.abc import Mapping
from contextlib import asynccontextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
from types import ModuleType
from typing import TYPE_CHECKING, Annotated, Any, ForwardRef, Literal, get_args, get_origin, get_type_hints
from weakref import WeakKeyDictionary

from litestar_queues.events import QueueEventProducer, TaskExecutionContext
from litestar_queues.exceptions import MissingDependencyError, QueueConfigurationError
from litestar_queues.models import QueuedTaskRecord
from litestar_queues.service import QueueService

try:
    from dishka import DependencyKey, Provider, Scope
    from dishka.integrations.base import default_parse_dependency
except ImportError as exc:  # pragma: no cover - exercised only when dishka extra is absent
    _DISHKA_PACKAGE = "dishka"
    raise MissingDependencyError(_DISHKA_PACKAGE) from exc

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from dishka import AsyncContainer, BaseScope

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
        "_auto_bound_container",
        "_bound_container",
        "_container_factory",
        "_dependency_cache",
        "_open_services",
        "_owned_container",
        "_pending_unbind",
        "_scope",
    )

    def __init__(
        self, *, scope: "BaseScope" = Scope.REQUEST, container_factory: "Callable[[], AsyncContainer] | None" = None
    ) -> None:
        """Configure the attempt scope and optional process-local root factory."""
        self._scope = scope
        self._container_factory = container_factory
        self._auto_bound_container: "AsyncContainer | None" = None
        self._bound_container: "AsyncContainer | None" = None
        self._owned_container: "AsyncContainer | None" = None
        self._open_services = 0
        self._pending_unbind = False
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
        self._auto_bound_container = None
        self._pending_unbind = False

    def bind_app_state(self, state: "Any") -> "bool":
        """Borrow ``dishka_container`` from application state when no container is bound.

        Returns:
            ``True`` when an application-state container was auto-bound.
        """
        if isinstance(state, Mapping) or callable(getattr(state, "get", None)):
            container = state.get("dishka_container")
        else:
            container = getattr(state, "dishka_container", None)
        if container is None:
            return False
        if self._bound_container is container and self._auto_bound_container is container and self._pending_unbind:
            self._pending_unbind = False
            return True
        if self._bound_container is not None or self._owned_container is not None:
            return False
        self.bind(container)
        self._auto_bound_container = container
        return True

    def unbind_app_state(self) -> "None":
        """Release an auto-bound application-state container after all services close."""
        if self._auto_bound_container is None:
            return
        if self._open_services > 0:
            self._pending_unbind = True
            return
        self._pending_unbind = False
        if self._bound_container is self._auto_bound_container:
            self._bound_container = None
        self._auto_bound_container = None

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
        if self._open_services == 0:
            if self._pending_unbind:
                self._pending_unbind = False
                self.unbind_app_state()
            if self._owned_container is not None:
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
        container = self._resolve_root_container()
        dependencies = self._task_dependencies(task)
        child = container(scope=self._scope, context={QueuedTaskRecord: record, TaskExecutionContext: context})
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
                hint = self._resolve_hint(
                    task.name,
                    name,
                    hint,
                    annotation_scope,
                    globalns,
                    required="FromDishka" in hint or "FromComponent" in hint,
                )
                if hint is None:
                    continue
            dependency = default_parse_dependency(parameter, hint)
            if dependency is None:
                continue
            if parameter.kind not in {inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY}:
                msg = f"Dishka dependency {name!r} on task {task.name!r} must accept a keyword argument."
                raise QueueConfigurationError(msg)
            if self._contains_forward_ref(dependency.type_hint):
                if annotation_scope is None:
                    globalns = self._task_globals(task.function)
                    annotation_scope = ModuleType(__name__)
                resolved_hint = self._resolve_hint(task.name, name, hint, annotation_scope, globalns, required=True)
                dependency = default_parse_dependency(parameter, resolved_hint)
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
        if inspect.isclass(target):
            target = inspect.unwrap(target.__init__)
        elif not inspect.isroutine(target):
            target = inspect.unwrap(target.__call__)
        return getattr(target, "__globals__", None)

    @staticmethod
    def _contains_forward_ref(value: "Any") -> "bool":
        origin = get_origin(value)
        if origin is Literal:
            return False
        if origin is Annotated:
            args = get_args(value)
            return bool(args) and DishkaTaskDependencyProvider._contains_forward_ref(args[0])
        if isinstance(value, (ForwardRef, str)):
            return True
        if isinstance(value, (list, tuple)):
            return any(DishkaTaskDependencyProvider._contains_forward_ref(item) for item in value)
        return any(DishkaTaskDependencyProvider._contains_forward_ref(arg) for arg in get_args(value))

    @staticmethod
    def _resolve_hint(
        task_name: "str",
        param_name: "str",
        hint: "Any",
        annotation_scope: "ModuleType",
        globalns: "dict[str, Any] | None",
        *,
        required: "bool",
    ) -> "Any":
        annotation_scope.__annotations__ = {param_name: hint}
        try:
            return get_type_hints(annotation_scope, globalns=globalns, include_extras=True)[param_name]
        except (NameError, AttributeError) as exc:
            if required:
                msg = (
                    f"Could not resolve Dishka dependency annotation for parameter {param_name!r} "
                    f"on task {task_name!r}: {exc}"
                )
                raise QueueConfigurationError(msg) from exc
            return None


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
