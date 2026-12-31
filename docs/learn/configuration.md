# Plugin & Service Configuration

[`QueueConfig`](../reference/plugin-and-config.md#litestar_queues.config.QueueConfig) is the root configuration dataclass passed to [`QueuePlugin`](../reference/plugin-and-config.md#litestar_queues.plugin.QueuePlugin) or [`QueueService`](../reference/plugin-and-config.md#litestar_queues.service.QueueService).

## Configuration Hierarchy

`QueueConfig` composes sub-configurations for storage, execution, workers, maintenance, events, and observability:

| Section | Field on `QueueConfig` | Configuration Type | Responsibility |
| :--- | :--- | :--- | :--- |
| **Storage Backend** | `queue_backend` | `str \| QueueBackendConfigProtocol` | Authoritative task state, claims, heartbeats, uniqueness reservations, and event history storage |
| **Execution Transport** | `execution_backend` / `execution_backends` | `str \| ExecutionBackendConfigProtocol` | How tasks are triggered (`"local"`, `"immediate"`, Cloud Tasks, Cloud Run Jobs, Pub/Sub, SQS, RabbitMQ, Kafka) |
| **Worker Runtime** | `worker` | [`WorkerConfig`](workers.md) | Placement (`"server"`, `"asgi"`, `"external"`), concurrency, adaptive polling, heartbeats, stale recovery, and terminal cleanup |
| **Maintenance** | `maintenance` | [`QueueMaintenanceConfig`](../execution/maintenance.md) | Distributed lease coordination, operation selection, and signed HTTP maintenance endpoint mounting |
| **Events & Streams** | `events` | [`QueueEventsConfig`](../events/index.md) | Live SSE and WebSocket stream routes, durable event history retention, and ring buffer tuning |
| **Observability** | `observability` | [`ObservabilityConfig`](../events/observability.md) | OpenTelemetry tracing, Prometheus metrics, and SQLCommenter attribution (`enable_otel`, `enable_prometheus`, `enable_sqlcommenter`) |

When `worker` is omitted, `QueueConfig` chooses `"external"` for `"immediate"` and self-scheduling execution backends (`cloudtasks` and `cloudrun` when `schedules_on_enqueue` is enabled), `"asgi"` for `queue_backend="memory"`, and `"server"` otherwise. Passing `worker=WorkerConfig(...)` explicitly keeps all placement validation checks active.

`task_modules` accepts any `Sequence[str]` (normalized to a `tuple`) and rejects bare `str` or `bytes` values. Set `decode_arguments=True` to opt in to converting stored JSON arguments into annotated task parameter types via `msgspec.convert(..., strict=False, str_keys=True)`. Set `retry_backoff` on `QueueConfig` (a non-negative delay in seconds or a [`RetryBackoff`](../reference/tasks-and-models.md#litestar_queues.task.RetryBackoff)) to apply a shared retry delay policy whenever `@task`, `Task.using()`, and `enqueue()` omit `retry_backoff`.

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

When you also register `ChannelsPlugin` for live event delivery or browser streams, place it before `QueuePlugin` in `plugins=[channels_plugin, QueuePlugin(config=queue_config)]` and pass `arbitrary_channels_allowed=True` to `ChannelsPlugin` so LIFO shutdown drains worker events before the channels backend closes.

## Multi-Backend Execution Routing

An application can combine local workers with one or more external execution transports by passing `execution_backends` on `QueueConfig`:

- `execution_backend` defines the default transport used when a `@task` or `enqueue()` call does not specify `execution_backend=...`.
- `execution_backends` registers additional named or typed execution backend configurations (such as `CloudTasksExecutionConfig` and `CloudRunExecutionConfig`) so individual tasks can route to serverless transports via `@task(..., execution_backend="cloudrun", execution_profile="heavy-gpu")`.

When constructing a `QueueService` directly in scripts or tests, pass `QueueService(config, execution_backends={"cloudrun": backend})` to inject pre-built execution backend instances. Use `async with config.provide_service(bind_default=True) as service:` to open and close a service while temporarily binding it as the default service and restoring the previous default on exit.

See [Execution Transports Overview](../execution/index.md) for multi-transport routing examples.

## At-Rest Payload Sealing

Configure `QueueConfig.payload_protector` with a [`TaskPayloadProtector`](../reference/plugin-and-config.md#litestar_queues.config.TaskPayloadProtector) implementation to encrypt or redact task keyword arguments at rest while keeping plaintext arguments available during execution.

--8<-- "tools/docs/includes/diagram-payload-protection.html"

```python
import base64
import json
from typing import Any

from litestar_queues import QueueConfig


class FernetPayloadProtector:
    def seal(self, task_name: str, kwargs: dict[str, Any]) -> dict[str, Any]:
        token = base64.b64encode(json.dumps(kwargs).encode()).decode()
        return {"sealed": token}

    def unseal(self, task_name: str, kwargs: dict[str, Any]) -> dict[str, Any]:
        token = kwargs.get("sealed")
        if not isinstance(token, str):
            return kwargs
        return json.loads(base64.b64decode(token.encode()).decode())


config = QueueConfig(queue_backend="memory", payload_protector=FernetPayloadProtector())
```

`TaskPayloadProtector.seal(task_name, kwargs)` and `TaskPayloadProtector.unseal(task_name, kwargs)` accept either synchronous functions or coroutines and follow these boundaries:

- **Keyword Arguments Only**: `payload_protector` seals and unseals keyword arguments (`kwargs`), not positional `args`. Pass sensitive values as keyword arguments so they are protected at rest.
- **Stored-Value Matching**: `BaseQueueBackend.cancel_tasks(kwargs=...)` matches against stored (sealed) `kwargs` values in storage, not unsealed plaintext.
- **Deduplication Before Sealing**: `seal()` runs after `unique_by="arguments"` identity hashing, so argument-based deduplication hashes plaintext values without storing plaintext in the queue record.
- **No Caller Mutation**: Caller `kwargs` dictionaries are copied before sealing and never mutated in place.
- **Sealed Inspection**: `QueueService.get_task()` and `QueueService.list_tasks()` return records with their sealed at-rest `kwargs`.
- **Single Unseal on Claim**: `QueueService.claim_task()` and `QueueService.claim_tasks()` unseal `kwargs` once when a record is claimed for execution, and `Worker` preserves those unsealed `kwargs` across `assign_worker()`.

## Binding Application State to Task Dependency Providers

When `QueueConfig.task_dependency_provider` defines `bind_app_state(state)` and `unbind_app_state()`, `QueuePlugin` calls `bind_app_state(app.state)` during startup and `unbind_app_state()` on shutdown. This lets a custom provider borrow an application-owned dependency container from `app.state` without manual post-init wiring. See [Task Dependency Injection](dependency-injection.md#connecting-an-external-di-container) for an example shim and lifecycle details.

## Route Handler Metadata (`opt`)

When `mount_route=True` is enabled on `CloudTasksExecutionConfig` or `QueueMaintenanceConfig`, `opt` accepts an optional string-keyed `dict[str, Any]` merged over the default `{"exclude_from_csrf": True, "exclude_from_auth": True}` route metadata. Use `opt` to attach or override application middleware flags on the mounted delivery or maintenance route without replacing the default exclusions.
