# Plugin, Config & Service

API reference for the Litestar plugin, root configuration dataclasses, queue service, runtime namespace, and deferred post-response task adapter.

## Plugin

`QueuePlugin` automatically binds `app.state.dishka_container` onto `DishkaTaskDependencyProvider` via `bind_app_state` on startup and releases it via `unbind_app_state` on shutdown when no container was explicitly bound.

::: litestar_queues.plugin.QueuePlugin
    options:
      inherited_members: false

## Configuration

`QueueConfig.payload_protector` accepts a `TaskPayloadProtector` for at-rest sealing of keyword arguments (`kwargs` only, not positional `args`), and `QueueMaintenanceConfig.opt` (like `CloudTasksExecutionConfig.opt`) merges optional route metadata over `{"exclude_from_csrf": True, "exclude_from_auth": True}`.

::: litestar_queues.config.QueueConfig
    options:
      inherited_members: false

::: litestar_queues.config.TaskPayloadProtector
    options:
      inherited_members: false

::: litestar_queues.config.WorkerConfig
    options:
      inherited_members: false

::: litestar_queues.maintenance.QueueMaintenanceConfig
    options:
      inherited_members: false

## Service

::: litestar_queues.service.QueueService
    options:
      inherited_members: false

::: litestar_queues.task.get_default_service

::: litestar_queues.task.set_default_service

## Runtime Namespace & Background Tasks

::: litestar_queues.namespace.QueueNamespace
    options:
      inherited_members: false

::: litestar_queues.background.QueuedBackgroundTask
    options:
      inherited_members: false
