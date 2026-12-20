# Runtime Namespace Customization

[`QueueNamespace`](../reference/plugin-and-config.md#litestar_queues.namespace.QueueNamespace) renders package-owned dependency keys, state keys, channel names, logger names, metrics, and coordination identifiers from one validated root string. Set `QueueConfig(namespace="...")` to isolate multiple queue deployments or match your application naming rules.

## Validation Rules

`QueueNamespace` holds a single frozen field, `root` (default `"litestar_queues"`). `root` must start with a lowercase ASCII letter and contain only lowercase letters, digits, and single underscores between non-empty segments. Invalid roots raise `QueueConfigurationError`.

```python
from litestar_queues import QueueConfig, QueueNamespace

config = QueueConfig(queue_backend="memory", namespace="billing_queues")
assert config.names == QueueNamespace("billing_queues")
assert config.service_dependency_key == "billing_queues_service"
```

When `root == "litestar_queues"` (`is_default` is `True`), `registration()`, `coordination()`, and `package_task()` preserve the short default names shown below.

## Rendering Methods

Every helper method accepts non-empty string parts and raises `QueueConfigurationError` if any part is empty or no parts are passed:

| Method | Separator | Default Output (`root="litestar_queues"`) | Custom Output (`root="billing_queues"`) |
| :--- | :--- | :--- | :--- |
| `metric("enqueue", "count")` | `.` | `"litestar_queues.enqueue.count"` | `"billing_queues.enqueue.count"` |
| `logger("service")` | `.` | `"litestar_queues.service"` | `"billing_queues.service"` |
| `channel("events")` | `:` | `"litestar_queues:events"` | `"billing_queues:events"` |
| `key("ready")` | `:` | `"litestar_queues:ready"` | `"billing_queues:ready"` |
| `database_channel("tasks")` | `_` | `"litestar_queues_tasks"` | `"billing_queues_tasks"` |
| `registration("service")` | `_` | `"queue_service"` | `"billing_queues_service"` |
| `environment("task", "id")` | `_` (upper) | `"LITESTAR_QUEUES_TASK_ID"` | `"BILLING_QUEUES_TASK_ID"` |
| `resource("sqlspec", "sync")` | `-` | `"litestar-queues-sqlspec-sync"` | `"billing-queues-sqlspec-sync"` |
| `coordination("maintenance")` | `-` | `"queue-maintenance"` | `"billing-queues-maintenance"` |
| `package_task("scheduler", "heartbeat")` | `.` | `"scheduler.heartbeat"` | `"billing_queues.scheduler.heartbeat"` |

`QueueConfig` uses `config.names` automatically for `service_dependency_key`, `events_dependency_key`, `sync_thread_name_prefix`, `scheduler_canary_task`, `app.state` keys, and the default `maintenance_name`.

## Fixed Bootstrap Environment Variables

Subprocess bootstrap variables remain constant across all namespaces and are exported from the package root (`litestar_queues`):

- **`CONFIG_FACTORY_ENV` (`"QUEUES_CONFIG_FACTORY"`)**: Dotted `module:callable` path read by standalone CLI commands (`litestar queues ...`) and Cloud Run Jobs (`python -m litestar_queues.consumer`) when no Litestar `--app` target is given.
- **`TASK_ID_ENV` (`"QUEUES_TASK_ID"`)**: Environment variable read by `litestar queues run-task` (`python -m litestar_queues.consumer`) and injected by `CloudRunExecutionBackend` for single-task execution.
