# Plugin & Service Configuration

[`QueueConfig`](../reference/plugin-and-config.md#litestar_queues.config.QueueConfig) is the root configuration dataclass passed to [`QueuePlugin`](../reference/plugin-and-config.md#litestar_queues.plugin.QueuePlugin) or [`QueueService`](../reference/plugin-and-config.md#litestar_queues.service.QueueService).

## Configuration Hierarchy

`QueueConfig` composes five specialized sub-configurations:

| Section | Field on `QueueConfig` | Configuration Type | Responsibility |
| :--- | :--- | :--- | :--- |
| **Storage Backend** | `queue_backend` | `str \| QueueBackendConfigProtocol` | Authoritative task state, claims, heartbeats, uniqueness reservations, and event history storage |
| **Execution Transport** | `execution_backend` / `execution_backends` | `str \| ExecutionBackendConfigProtocol` | How tasks are triggered (`"local"`, `"immediate"`, Cloud Tasks, Cloud Run Jobs, Pub/Sub, SQS, RabbitMQ, Kafka) |
| **Worker Runtime** | `worker` | [`WorkerConfig`](workers.md) | Placement (`"server"`, `"asgi"`, `"external"`), concurrency, adaptive polling, heartbeats, stale recovery, and terminal cleanup |
| **Maintenance** | `maintenance` | [`QueueMaintenanceConfig`](../execution/maintenance.md) | Distributed lease coordination, operation selection, and signed HTTP maintenance endpoint mounting |
| **Events & Streams** | `events` | [`QueueEventsConfig`](../events/index.md) | Live SSE/WebSocket stream routes, durable event history retention, and ring buffer tuning |
| **Observability** | `observability` | [`ObservabilityConfig`](../events/observability.md) | OpenTelemetry tracing, Prometheus metrics, and SQLCommenter attribution (`enable_otel`, `enable_prometheus`, `enable_sqlcommenter`) |

## Complete Production Configuration Example

```python
from litestar import Litestar
from litestar_queues import (
    QueueConfig,
    QueueMaintenanceConfig,
    QueuePlugin,
    WorkerConfig,
)
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig, SQLSpecWorkerWakeupConfig
from litestar_queues.events import EventHistoryConfig, EventStreamConfig, QueueEventsConfig
from litestar_queues.observability import ObservabilityConfig
from sqlspec.adapters.asyncpg import AsyncpgConfig

db_config = AsyncpgConfig(connection_config={"dsn": "postgresql://app:secret@db.internal:5432/app"})

queue_config = QueueConfig(
    queue_backend=SQLSpecBackendConfig(
        sqlspec_config=db_config,
        manage_schema=False,
        worker_wakeups=SQLSpecWorkerWakeupConfig(transport="notify_queue"),
        terminal_ttl=86_400.0,
    ),
    execution_backend="local",
    task_modules=["my_app.tasks"],
    initialize_schedules=True,
    worker=WorkerConfig(
        placement="external",
        queues=("critical", "default", "bulk"),
        max_concurrency=32,
        queue_concurrency={"critical": 20, "bulk": 4},
        stale_after=90.0,
        requeue_on_shutdown=True,
    ),
    maintenance=QueueMaintenanceConfig(
        time_budget=300.0,
        coordination_timeout=360.0,
        terminal_retention=86_400.0,
    ),
    events=QueueEventsConfig(
        history=EventHistoryConfig(batch_size=20, flush_interval=1.0),
        stream=EventStreamConfig(path="/queues/events"),
    ),
    observability=ObservabilityConfig(
        enable_otel=None,
        enable_prometheus=None,
        enable_sqlcommenter=None,
    ),
)

app = Litestar(plugins=[QueuePlugin(config=queue_config)])
```

## Multi-Backend Execution Routing

An application can combine local workers with one or more external execution transports by passing `execution_backends` on `QueueConfig`:

- `execution_backend` defines the default transport used when a `@task` or `enqueue()` call does not specify `execution_backend=...`.
- `execution_backends` registers additional named or typed execution backend configurations (such as `CloudTasksExecutionConfig` and `CloudRunExecutionConfig`) so individual tasks can route to serverless transports via `@task(..., execution_backend="cloudrun", execution_profile="heavy-gpu")`.

See [Execution Transports Overview](../execution/index.md) for multi-transport routing examples.

## At-Rest Payload Sealing

Configure `QueueConfig.payload_protector` with a [`TaskPayloadProtector`](../reference/plugin-and-config.md#litestar_queues.config.TaskPayloadProtector) implementation to encrypt or redact task keyword arguments at rest while keeping plaintext arguments available during execution.

--8<-- "tools/docs/includes/diagram-payload-protection.html"

```python
from typing import Any

from litestar_queues import QueueConfig


class FernetPayloadProtector:
    def seal(self, task_name: str, kwargs: dict[str, Any]) -> dict[str, Any]:
        return {"sealed": f"{task_name}:{kwargs!r}"}

    def unseal(self, task_name: str, kwargs: dict[str, Any]) -> dict[str, Any]:
        return kwargs


config = QueueConfig(queue_backend="memory", payload_protector=FernetPayloadProtector())
```

`TaskPayloadProtector.seal(task_name, kwargs)` and `TaskPayloadProtector.unseal(task_name, kwargs)` accept either synchronous functions or coroutines and follow these boundaries:

- **Deduplication Before Sealing**: `seal()` runs after `unique_by="arguments"` identity hashing, so argument-based deduplication hashes plaintext values without storing plaintext in the queue record.
- **No Caller Mutation**: Caller `kwargs` dictionaries are copied before sealing and never mutated in place.
- **Sealed Inspection**: `QueueService.get_task()` and `QueueService.list_tasks()` return records with their sealed at-rest `kwargs`.
- **Single Unseal on Claim**: `QueueService.claim_task()` and `QueueService.claim_tasks()` unseal `kwargs` once when a record is claimed for execution, and `Worker` preserves those unsealed `kwargs` across `assign_worker()`.

## Automatic Dishka Container Binding

When `QueueConfig(task_dependency_provider=DishkaTaskDependencyProvider())` is passed to `QueuePlugin` without an explicitly bound container, `QueuePlugin` automatically borrows `app.state.dishka_container` during startup via `bind_app_state(app.state)` and releases it on shutdown via `unbind_app_state()`. Applications calling `setup_dishka(container, app)` do not need manual post-init container binding. See [Task Dependency Injection](dependency-injection.md#dishka) for scope and lifecycle details.

## Route Handler Metadata (`opt`)

When `mount_route=True` is enabled on `CloudTasksExecutionConfig` or `QueueMaintenanceConfig`, `opt` accepts an optional string-keyed `dict[str, Any]` merged over the default `{"exclude_from_csrf": True, "exclude_from_auth": True}` route metadata. Use `opt` to attach or override application middleware flags on the mounted delivery or maintenance route without replacing the default exclusions.
