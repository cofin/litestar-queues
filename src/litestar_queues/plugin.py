"""Litestar plugin wiring queue services, workers, routes, CLI commands, and lifespans."""

import asyncio
import contextlib
import logging
import os
import warnings
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, Literal, cast

from litestar.channels import ChannelsPlugin
from litestar.plugins import CLIPlugin, InitPlugin

from litestar_queues._compat import (
    channels_plugin_allows_arbitrary,
    channels_plugin_is_started,
    get_channels_plugin_backend,
)
from litestar_queues.config import MigrationConfiguringBackend, QueueConfig, execution_backend_name, queue_backend_name
from litestar_queues.events.sinks import _raise_lifecycle_errors
from litestar_queues.exceptions import QueueConfigurationError, QueueWarning
from litestar_queues.service import QueueService
from litestar_queues.task import get_default_service, load_task_modules, set_default_service
from litestar_queues.worker import Worker

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Generator, Iterable
    from contextlib import AbstractContextManager

    from click import Group as ClickGroup
    from litestar import Litestar
    from litestar.config.app import AppConfig
    from litestar.datastructures import State

    from litestar_queues.backends import BaseQueueBackend
    from litestar_queues.events import QueueEventPublisher
    from litestar_queues.events.typing import ChannelsLike
    from litestar_queues.observability import QueueObservabilityRuntimeProtocol

__all__ = ("QueuePlugin",)

_MISSING = object()
_APP_PATH_ENV_VAR = "LITESTAR_APP"
_CLOUD_TASKS_BACKEND = "cloudtasks"
_EXTERNAL_EXECUTION_BACKENDS = frozenset({"cloudrun", "cloudtasks", "kafka", "pubsub", "rabbitmq", "sqs"})
_PROCESS_LOCAL_CHANNELS_BACKENDS = frozenset({"MemoryChannelsBackend"})

_MISSING_SERVER_CONTEXT_ERROR = (
    "WorkerConfig(placement='server') requires the Litestar CLI server lifecycle. Start the "
    "application with 'litestar run', or choose placement='asgi' to run one worker inside each "
    "ASGI process, or placement='external' to run 'litestar queues run' separately."
)
_PROCESS_LOCAL_CHANNELS_ERROR = (
    "WorkerConfig(placement='server') runs the worker in its own process, but live event "
    "delivery is configured against a process-local Channels backend ({backend}). Events "
    "published by the worker would never reach this application's subscribers. Use a "
    "cross-process Channels backend (for example RedisChannelsStreamBackend), or choose "
    "placement='asgi' to keep the worker in this process."
)
_MISSING_APP_PATH_ERROR = (
    "WorkerConfig(placement='server') loads a fresh application in the worker process, which "
    "requires an explicit app path. Start with 'litestar --app module:app run' or set the "
    "LITESTAR_APP environment variable; application autodiscovery is not supported for server "
    "placement."
)
_STANDALONE_WORKER_SERVICES: "ContextVar[tuple[tuple[int, QueueService], ...]]" = ContextVar(
    "litestar_queues_standalone_worker_services", default=()
)


def _find_registered_channels_plugin(plugins: "Iterable[object]") -> "ChannelsLike | None":
    return cast("ChannelsLike | None", next((plugin for plugin in plugins if isinstance(plugin, ChannelsPlugin)), None))


def _process_local_channels_backend(channels: "object | None") -> "str | None":
    """Return the backend class name when it cannot cross a process boundary.

    Matched by name, like the other Channels checks here, so this never imports
    a Channels backend module that the application did not choose itself.

    Returns:
        The offending backend class name, or ``None`` when events can be shared.
    """
    if channels is None:
        return None
    inner = get_channels_plugin_backend(channels)
    backend = channels if inner is None else inner
    name = type(backend).__name__
    return name if name in _PROCESS_LOCAL_CHANNELS_BACKENDS else None


class QueuePlugin(InitPlugin, CLIPlugin):
    """Litestar plugin for queue service dependency registration and lifecycle.

    Inheriting the concrete `litestar.plugins.CLIPlugin` is what makes
    Litestar register `server_lifespan()`; implementing `on_cli_init()`
    structurally is not enough.
    """

    __slots__ = (
        "_app_initialized",
        "_auto_bound_dependency_providers",
        "_auto_channels_backend",
        "_config",
        "_event_publisher",
        "_event_publisher_closed",
        "_logger",
        "_manage_channels_lifecycle",
        "_queue_backend",
        "_service",
        "_worker",
        "_worker_task",
    )

    def __init__(self, config: "QueueConfig | None" = None) -> "None":
        """Initialize the queue plugin."""
        self._config = config or QueueConfig()
        self._logger = logging.getLogger(self._config.names.logger("plugin"))
        self._service: "QueueService | None" = None
        self._queue_backend: "BaseQueueBackend | None" = None
        self._event_publisher: "QueueEventPublisher | None" = None
        self._event_publisher_closed = False
        self._manage_channels_lifecycle = False
        self._app_initialized = False
        self._auto_bound_dependency_providers: "list[object | None]" = []
        self._auto_channels_backend: "ChannelsLike | None" = None
        self._worker: "Worker | None" = None
        self._worker_task: "asyncio.Task[None] | None" = None

    @property
    def config(self) -> "QueueConfig":
        """Plugin configuration."""
        return self._config

    def get_service(self, state: "State | None" = None) -> "QueueService":
        """Return a QueueService for this plugin."""
        if state is not None:
            candidate = state.get(self._config.service_state_key)
            if isinstance(candidate, QueueService):
                return candidate
        if self._service is not None:
            return self._service
        event_publisher = (
            self._config.get_event_publisher(
                channels_backend=self._auto_channels_backend, manage_channels_lifecycle=self._manage_channels_lifecycle
            )
            if self._app_initialized
            else self._event_publisher
        )
        return QueueService(self._config, queue_backend=self._queue_backend, event_publisher=event_publisher)

    def get_running_service(self) -> "QueueService":
        """Return this plugin's active worker service or application service.

        Raises:
            RuntimeError: If the service is outside its running lifecycle.
        """
        standalone = self._get_standalone_worker_service()
        service = standalone if standalone is not None else self._service
        if service is None or not service.is_open:
            msg = f"QueueService is not running for placement={self._config.worker.placement!r}."
            raise RuntimeError(msg)
        return service

    def create_worker_service(
        self, *, manage_channels_lifecycle: "bool" = True, app: "Litestar | None" = None
    ) -> "QueueService":
        """Create a fresh service that owns its process-local event resources."""
        return QueueService(
            self._config,
            queue_backend=self._config.get_queue_backend(),
            event_publisher=self._config.get_event_publisher(
                channels_backend=self._auto_channels_backend, manage_channels_lifecycle=manage_channels_lifecycle
            ),
            observability_runtime=self._create_observability_runtime(app) if app is not None else None,
        )

    @asynccontextmanager
    async def standalone_app_lifespan(
        self, app: "Litestar | None" = None, *, service: "QueueService | None" = None
    ) -> "AsyncIterator[QueueService]":
        """Enter the application lifespan around a standalone worker, consumer, or maintenance service.

        Args:
            app: Optional Litestar application instance.
            service: Optional pre-created `QueueService`; defaults to `create_worker_service()`.

        Yields:
            The active `QueueService` with `get_default_service()` bound.
        """
        target = (
            service
            if service is not None
            else self.create_worker_service(
                manage_channels_lifecycle=self._standalone_manage_channels_lifecycle(app), app=app
            )
        )
        previous_default = get_default_service()
        current = _STANDALONE_WORKER_SERVICES.get()
        token = _STANDALONE_WORKER_SERVICES.set((*current, (id(self), target)))
        set_default_service(target)
        try:
            if app is not None and self._config.worker.run_app_lifespan:
                async with app.lifespan():
                    yield target
            else:
                yield target
        finally:
            if get_default_service() is target:
                set_default_service(previous_default)
            _STANDALONE_WORKER_SERVICES.reset(token)

    @asynccontextmanager
    async def open_worker_service(self, app: "Litestar | None" = None) -> "AsyncIterator[QueueService]":
        """Create a standalone worker service and enter the application lifespan when configured.

        Args:
            app: Optional Litestar application instance.

        Yields:
            The worker-owned ``QueueService``.
        """
        async with self.standalone_app_lifespan(app) as active:
            yield active

    def _configure_backend_migrations(self) -> "None":
        """Let the configured backend register whatever migrations it owns."""
        backend_config = self._config.queue_backend
        if isinstance(backend_config, MigrationConfiguringBackend):
            backend_config.configure_migrations(self._config)

    def on_app_init(self, app_config: "AppConfig") -> "AppConfig":
        """Register queue dependencies, signature namespace, state, and the lifespan manager.

        Returns:
            The updated application configuration.
        """
        self._configure_backend_migrations()
        self._queue_backend = self._config.get_queue_backend()
        event_config = self._config.events
        if (
            event_config is not None
            and (event_config.delivery is not None or event_config.stream is not None)
            and event_config.channels is None
        ):
            self._auto_channels_backend = _find_registered_channels_plugin(app_config.plugins)
        explicit_channels = event_config.channels if event_config is not None else None
        self._manage_channels_lifecycle = self._is_unregistered_explicit_channels(explicit_channels, app_config.plugins)
        self._event_publisher = self._config.get_event_publisher(
            channels_backend=self._auto_channels_backend, manage_channels_lifecycle=self._manage_channels_lifecycle
        )
        self._event_publisher_closed = False
        register_typed = sum(1 for plugin in app_config.plugins if isinstance(plugin, QueuePlugin)) <= 1
        self._config._register_plugin_dependencies(app_config, register_typed=register_typed)  # noqa: SLF001
        for key, value in self._config.signature_namespace.items():
            app_config.signature_namespace.setdefault(key, value)
        state: "dict[str, Any]" = {
            self._config.service_state_key: self._config,
            self._config.event_publisher_state_key: self._event_publisher,
        }
        effective_channels = self._effective_channels_backend()
        if self._config.events is not None and effective_channels is not None:
            state[self._config.event_channels_state_key] = effective_channels
        stream_config = self._config.events.stream if self._config.events is not None else None
        if stream_config is not None:
            from litestar_queues.events.streaming import _build_stream_router

            self._verify_stream_channels_source(effective_channels)
            if (
                not app_config.guards
                and not stream_config.guards
                and stream_config.channel_authorizer is None
                and stream_config.unauthenticated_access != "allow"
            ):
                message = (
                    "Queue event streams have no configured authorization. Set a guard or channel_authorizer, "
                    "or explicitly set unauthenticated_access='allow'. See docs/events/streams.md."
                )
                if stream_config.unauthenticated_access == "error":
                    raise QueueConfigurationError(message)
                self._logger.warning(message)
            app_config.route_handlers.append(
                _build_stream_router(self._config, stream_config, channels_backend=effective_channels)
            )
        resolved_execution_backends = self._config.resolved_execution_backends()
        cloud_tasks_cfg = resolved_execution_backends.get(_CLOUD_TASKS_BACKEND)
        if cloud_tasks_cfg is not None and getattr(cloud_tasks_cfg, "mount_route", True):
            from litestar_queues.execution.cloudtasks.routes import build_cloud_tasks_route

            app_config.route_handlers.append(build_cloud_tasks_route(self._config))
        if self._config.maintenance is not None and self._config.maintenance.mount_route:
            from litestar_queues.maintenance import build_maintenance_route

            app_config.route_handlers.append(build_maintenance_route(self._config))
        if (
            self._config.worker.placement == "external"
            and self._config.maintenance is None
            and any(
                name in _EXTERNAL_EXECUTION_BACKENDS
                or getattr(cfg, "schedules_on_enqueue", False)
                or getattr(cfg, "is_external", False)
                for name, cfg in resolved_execution_backends.items()
            )
        ):
            warnings.warn(
                "QueueConfig(worker=WorkerConfig(placement='external')) with an external or self-scheduling "
                "execution backend has maintenance=None. Configure QueueMaintenanceConfig to repair missing "
                "deliveries, recover stale tasks, expire overdue records, and reassert recurring schedules.",
                QueueWarning,
                stacklevel=2,
            )
        app_config.state.update(state)
        app_config.lifespan.append(self._lifespan)
        self._app_initialized = True
        return app_config

    @staticmethod
    def _is_unregistered_explicit_channels(
        explicit: "ChannelsLike | Literal[False] | None", plugins: "Iterable[object]"
    ) -> "bool":
        return (
            explicit is not None
            and explicit is not False
            and not any(
                plugin is explicit
                or (isinstance(plugin, ChannelsPlugin) and get_channels_plugin_backend(plugin) is explicit)
                for plugin in plugins
            )
        )

    def _effective_channels_backend(self) -> "ChannelsLike | None":
        if self._config.events is not None:
            if self._config.events.channels is False:
                return None
            if self._config.events.channels is not None:
                return self._config.events.channels
        return self._auto_channels_backend

    def _validate_channels_shutdown_order(self, app: "Litestar") -> "None":
        """Fail fast at startup when a live-sink ChannelsPlugin is registered after this plugin.

        Litestar exits lifespan managers in LIFO order, so a ChannelsPlugin listed after
        ``QueuePlugin`` tears its backend down before the queue worker drains and every
        event published during the graceful-drain window hits a dead sink. Registration
        order cannot be fixed from ``on_app_init`` (a later ChannelsPlugin has not
        appended its lifespan manager yet), so misordering is rejected here instead.

        Only ASGI placement has a drain to order. Server and external workers
        publish events from their own process and lifecycle, so their teardown
        is unaffected by this application's plugin registration order.

        Raises:
            QueueConfigurationError: If the ChannelsPlugin targeted by the live event
                sink is registered after this plugin.
        """
        if self._config.worker.placement != "asgi":
            return
        event_config = self._config.events
        if event_config is None or event_config.delivery is None:
            return
        target = self._effective_channels_backend()
        if target is None:
            return
        try:
            registered: "object | None" = app.plugins.get(ChannelsPlugin)
        except KeyError:
            registered = _find_registered_channels_plugin(app.plugins)
        if registered is None or (registered is not target and get_channels_plugin_backend(registered) is not target):
            return
        if channels_plugin_is_started(registered):
            return

        msg = (
            "ChannelsPlugin must be registered before QueuePlugin so the queue worker "
            "drains before the channels backend closes on shutdown: "
            "plugins=[channels, QueuePlugin(config)]"
        )
        raise QueueConfigurationError(msg)

    def _verify_stream_channels_source(self, source: "object | None") -> "None":
        if source is None or not isinstance(source, ChannelsPlugin):
            return
        if channels_plugin_allows_arbitrary(source):
            return

        example_channel = self._config.names.channel("task", "<id>", "events")
        msg = (
            "Queue event streaming requires a ChannelsPlugin created with "
            "arbitrary_channels_allowed=True because queue channel names are dynamic "
            f"({example_channel}, ...). Reconstruct the plugin as "
            "ChannelsPlugin(backend=..., arbitrary_channels_allowed=True)."
        )
        raise QueueConfigurationError(msg)

    def on_cli_init(self, cli: "ClickGroup") -> "None":
        """Attach the ``queues`` subcommand group to the Litestar CLI.

        Args:
            cli: The root ``click.Group`` of the Litestar CLI.
        """
        from litestar_queues._cli import register

        self._configure_backend_migrations()
        register(cli)

    def _validate_server_placement(self) -> "None":
        """Reject a server invocation that cannot own a fresh worker process.

        This runs before any marker, database, or child process exists, so a
        misconfigured launch fails without leaving anything behind.

        Raises:
            QueueConfigurationError: If storage is process-local, execution is
                inline, or no explicit application path was selected.
        """
        backend = queue_backend_name(self._config.queue_backend)
        if backend == "memory":
            msg = (
                "queue_backend='memory' is process-local and cannot be shared with a server-owned "
                "worker process. Use the default queue_backend='ephemeral' or a persistent backend."
            )
            raise QueueConfigurationError(msg)
        if execution_backend_name(self._config.execution_backend) == "immediate":
            msg = (
                "execution_backend='immediate' runs tasks inline at enqueue time, so a server-owned "
                "worker would have nothing to claim. Use execution_backend='local'."
            )
            raise QueueConfigurationError(msg)
        if not os.environ.get(_APP_PATH_ENV_VAR):
            raise QueueConfigurationError(_MISSING_APP_PATH_ERROR)
        events = self._config.events
        if events is not None and events.delivery is not None:
            backend_name = _process_local_channels_backend(self._effective_channels_backend())
            if backend_name is not None:
                raise QueueConfigurationError(_PROCESS_LOCAL_CHANNELS_ERROR.format(backend=backend_name))

    def _storage_context(self, nonce: "str") -> "AbstractContextManager[object]":
        """Return the storage lifecycle this invocation owns.

        Returns:
            The private ephemeral database context, or a null context when the
            configured backend already persists outside this invocation.
        """
        if queue_backend_name(self._config.queue_backend) != "ephemeral":
            return contextlib.nullcontext()
        from litestar_queues.backends.ephemeral.server import EphemeralServerContext

        return EphemeralServerContext(nonce=nonce, namespace=self._config.names)

    @contextmanager
    def server_lifespan(self, app: "Litestar") -> "Generator[None]":
        """Own exactly one queue worker for the lifetime of a ``litestar run`` invocation.

        Litestar enters this once, around the whole server command, for both its
        direct Uvicorn call and its multi-worker/reload subprocess path. Any
        alternative run-command plugin enters the same hook, so there is
        deliberately no server-specific detection or flag parsing here.

        Yields:
            None: with the invocation marker, storage, and worker child active.
        """
        del app
        if self._config.worker.placement != "server":
            yield
            return
        self._validate_server_placement()
        from litestar_queues.worker import supervisor
        from litestar_queues.worker.invocation import console_break_unwinds, server_context

        with console_break_unwinds(), server_context(self._config.names) as nonce, self._storage_context(nonce):
            server_worker = supervisor.ServerWorkerSupervisor.from_plugin(self)
            server_worker.start()
            try:
                yield
            finally:
                server_worker.close()

    def _get_standalone_worker_service(self) -> "QueueService | None":
        plugin_id = id(self)
        for entry_id, service in reversed(_STANDALONE_WORKER_SERVICES.get()):
            if entry_id == plugin_id:
                return service
        return None

    def _standalone_manage_channels_lifecycle(self, app: "Litestar | None") -> "bool":
        if app is None or not self._config.worker.run_app_lifespan:
            return True
        event_config = self._config.events
        explicit_channels = event_config.channels if event_config is not None else None
        target = explicit_channels if explicit_channels is not None else self._auto_channels_backend
        return self._is_unregistered_explicit_channels(target, app.plugins)

    def _create_observability_runtime(self, app: "Litestar") -> "QueueObservabilityRuntimeProtocol | None":
        observability_config = self._config.observability
        if observability_config is None:
            return None
        from litestar_queues.observability import create_observability_runtime

        return create_observability_runtime(observability_config, app=app, namespace=self._config.names)

    def _ensure_event_publisher(self) -> "QueueEventPublisher":
        if self._event_publisher is None or self._event_publisher_closed:
            self._event_publisher = self._config.get_event_publisher(
                channels_backend=self._auto_channels_backend, manage_channels_lifecycle=self._manage_channels_lifecycle
            )
            self._event_publisher_closed = False
        return self._event_publisher

    def _bind_dependency_provider(self, app: "Litestar") -> "None":
        provider = self._config.task_dependency_provider
        bind_app_state = getattr(provider, "bind_app_state", None)
        bound = bool(bind_app_state(app.state)) if callable(bind_app_state) else False
        self._auto_bound_dependency_providers.append(provider if bound else None)

    def _unbind_dependency_provider(self) -> "None":
        if not self._auto_bound_dependency_providers:
            return
        provider = self._auto_bound_dependency_providers.pop()
        if provider is None:
            return
        unbind_app_state = getattr(provider, "unbind_app_state", None)
        if callable(unbind_app_state):
            unbind_app_state()

    def _bind_standalone_lifespan_state(
        self, app: "Litestar", service: "QueueService", *, bind_provider: "bool" = True
    ) -> "QueueService | None":
        previous_default = get_default_service()
        if bind_provider:
            self._bind_dependency_provider(app)
        app.state[self._config.service_state_key] = service
        app.state[self._config.event_publisher_state_key] = service.get_event_publisher()
        effective_channels = self._effective_channels_backend()
        if self._config.events is not None and effective_channels is not None:
            app.state[self._config.event_channels_state_key] = effective_channels
        set_default_service(service)
        return previous_default

    async def _open_lifespan_service(self, app: "Litestar") -> "tuple[QueueService, QueueService | None]":
        event_publisher = self._ensure_event_publisher()
        observability_runtime = self._create_observability_runtime(app)
        service = QueueService(
            self._config,
            queue_backend=self._queue_backend,
            event_publisher=event_publisher,
            observability_runtime=observability_runtime,
        )
        self._bind_dependency_provider(app)
        try:
            await service.open()
        except BaseException:
            self._event_publisher_closed = True
            self._unbind_dependency_provider()
            raise
        if observability_runtime is not None:
            app.state[self._config.observability_runtime_state_key] = observability_runtime
        self._service = service
        previous_default = self._bind_standalone_lifespan_state(app, service, bind_provider=False)
        return service, previous_default

    @staticmethod
    async def _await_worker_task(worker_task: "asyncio.Task[None]", errors: "list[BaseException]") -> "None":
        try:
            await worker_task
        except asyncio.CancelledError as exc:
            current = asyncio.current_task()
            externally_cancelled = not worker_task.done() or (current is not None and current.cancelling() > 0)
            if not worker_task.done():
                worker_task.cancel()
                with contextlib.suppress(BaseException):
                    await worker_task
            if externally_cancelled:
                errors.append(exc)
        except BaseException as exc:  # noqa: BLE001 - still close service and unbind provider.
            if not isinstance(exc, Exception):
                errors.append(exc)

    async def _close_lifespan_resources(
        self, app: "Litestar | None" = None, *, previous_default: "QueueService | None" = None
    ) -> "None":
        worker, self._worker = self._worker, None
        worker_task, self._worker_task = self._worker_task, None
        service, self._service = self._service, None
        errors: "list[BaseException]" = []
        if worker is not None:
            try:
                await worker.stop()
            except BaseException as exc:  # noqa: BLE001 - still cancel worker_task and close service.
                errors.append(exc)
                if worker_task is not None and not worker_task.done():
                    worker_task.cancel()
        if worker_task is not None:
            await self._await_worker_task(worker_task, errors)
        if worker is not None and app is not None and app.state.get(self._config.worker_state_key) is worker:
            app.state.pop(self._config.worker_state_key, None)
        if service is not None:
            self._event_publisher_closed = True
            if get_default_service() is service:
                set_default_service(previous_default)
            try:
                await service.close()
            except BaseException as exc:  # noqa: BLE001 - still unbind provider.
                errors.append(exc)
        try:
            self._unbind_dependency_provider()
        except BaseException as exc:  # noqa: BLE001 - preserve earlier errors and report unbind failures.
            errors.append(exc)
        _raise_lifecycle_errors(errors, self._logger, "Queue plugin lifespan teardown also failed")

    @asynccontextmanager
    async def _lifespan(self, app: "Litestar") -> "AsyncIterator[None]":
        standalone_service = self._get_standalone_worker_service()
        if standalone_service is not None:
            previous_service = app.state.get(self._config.service_state_key, self._config)
            previous_publisher = app.state.get(self._config.event_publisher_state_key, _MISSING)
            previous_channels = app.state.get(self._config.event_channels_state_key, _MISSING)
            previous_default = self._bind_standalone_lifespan_state(app, standalone_service)
            try:
                yield
            finally:
                if get_default_service() is standalone_service:
                    set_default_service(previous_default)
                if app.state.get(self._config.service_state_key) is standalone_service:
                    app.state[self._config.service_state_key] = previous_service
                if previous_publisher is _MISSING:
                    app.state.pop(self._config.event_publisher_state_key, None)
                else:
                    app.state[self._config.event_publisher_state_key] = previous_publisher
                if previous_channels is _MISSING:
                    app.state.pop(self._config.event_channels_state_key, None)
                else:
                    app.state[self._config.event_channels_state_key] = previous_channels
                self._unbind_dependency_provider()
            return
        placement = self._config.worker.placement
        if placement == "server":
            from litestar_queues.worker.invocation import server_context_active

            if not server_context_active(self._config.names):
                raise QueueConfigurationError(_MISSING_SERVER_CONTEXT_ERROR)
        self._validate_channels_shutdown_order(app)
        if self._config.task_modules:
            load_task_modules(self._config.task_modules)

        service, previous_default = await self._open_lifespan_service(app)
        try:
            owns_schedules = placement == "asgi" or (
                placement == "external"
                and any(backend.schedules_on_enqueue for backend in service.get_execution_backends().values())
            )
            if owns_schedules and self._config.initialize_schedules:
                if placement == "external":
                    await service.initialize_schedules(include_resident_only=False)
                else:
                    await service.initialize_schedules()
            if placement == "asgi":
                self._worker = Worker(service, self._config.worker)
                self._worker_task = asyncio.create_task(self._worker.start())
                self._worker_task.add_done_callback(self._log_worker_task_result)
                await asyncio.sleep(0)
                app.state[self._config.worker_state_key] = self._worker
            yield
        finally:
            await self._close_lifespan_resources(app, previous_default=previous_default)

    def _log_worker_task_result(self, task: "asyncio.Task[None]") -> "None":
        if task.cancelled():
            return
        exception = task.exception()
        if exception is None:
            return
        self._logger.error(
            "In-app queue worker stopped unexpectedly", exc_info=(type(exception), exception, exception.__traceback__)
        )
