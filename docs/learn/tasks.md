# Defining & Enqueuing Tasks

Tasks are Python functions decorated with `@task` and registered in the process-wide task registry. Both `async def` coroutines and synchronous `def` functions are supported.

## Registering Tasks with the Decorator

Applying `@task` wraps a callable in a [`Task`](../reference/tasks-and-models.md#litestar_queues.task.Task) descriptor while preserving direct invocation (`await generate_invoice("ord-1001", 4999)`) for unit tests and local callers.

```python title="docs/examples/learn/define_and_enqueue.py"
--8<-- "docs/examples/learn/define_and_enqueue.py"
```

### Task Naming & Logical Queues

- **Explicit Name**: Pass a string as the first argument to `@task("billing.generate_invoice", queue="billing")` or pass `name="billing.generate_invoice"` as a keyword argument (not both). This assigns a stable identifier stored in `QueuedTaskRecord.task_name`.
- **Default Name**: When called as `@task` or `@task()` without a name, the task registers under `function.__name__`.
- **Wrapper Metadata**: `Task` copies `__wrapped__`, `__name__`, `__qualname__`, `__doc__`, and `__module__` from the decorated callable.
- **Logical Queue**: The `queue` argument (default `"default"`) determines which logical queue receives the record unless overridden at enqueue time.

## Enqueuing Work via QueueService and Task

[`QueueService`](../reference/plugin-and-config.md#litestar_queues.service.QueueService) is the primary runtime facade injected into Litestar route handlers or opened as an async context manager via `async with config.provide_service() as service:` (which also binds and restores the default service).

### Single Enqueue

`await queue_service.enqueue(task_or_name, *args, **kwargs)` persists a [`QueuedTaskRecord`](../reference/tasks-and-models.md#litestar_queues.models.QueuedTaskRecord) in the configured storage backend, dispatches or wakes the target execution transport, and returns a [`TaskResult[T]`](../reference/tasks-and-models.md#litestar_queues.task.TaskResult) handle. Passing both `scheduled_at` and `run_after` raises `ValueError`.

You can pass either the `@task`-decorated object or its registered string name:

- **By Task Object**: `await service.enqueue(generate_invoice, "ord-1001", 4999)` validates and normalizes arguments against the callable signature before persisting.
- **By String Name**: `await service.enqueue("billing.generate_invoice", "ord-1002", 8500, queue="priority-billing")` looks up the task if registered locally, or enqueues by raw name when producer processes do not import worker task modules.

### Enqueuing Directly on `Task`

Calling `await generate_invoice.enqueue(*args, **kwargs)` uses the task's bound `service`, the default service from `set_default_service()` / `config.provide_service()`, or an inline immediate in-memory fallback when neither is set.

`Task.enqueue()` uses payload-first keyword routing:

- Keywords matching explicit keyword-capable parameters on the task signature always go into the task payload.
- Undeclared keywords matching enqueue option names (`queue`, `priority`, `retries`, `timeout`, `key`, `run_after`, `scheduled_at`, `expires_in`, `expires_at`, `metadata`, `execution_backend`, `execution_profile`, `description`, `log_level`, `log_success`, `requeue_on_stale`) are forwarded as enqueue options.
- Use `task.using(...)` when a task declares a parameter with an option name and you also want to set that option.

`Task.using(...)` also accepts `actor`, `scheduled_at`, `expires_at`, `metadata` (merged with existing metadata), and `service`. Setting `timeout` on `.using(...)` persists it in task metadata when it differs from the registered task's timeout. Passing only `key` clears `unique_by`, and passing only `unique_by` clears `key`.

### Bulk Enqueue

When submitting batches of tasks in a single transaction or pipeline round-trip, construct [`TaskRequest`](../reference/tasks-and-models.md#litestar_queues.models.TaskRequest) items and call `await queue_service.enqueue_many(requests)`:

```python
from litestar_queues import TaskRequest

records = await queue_service.enqueue_many(
    [
        TaskRequest(task_name="billing.generate_invoice", args=("ord-2001", 1500), queue="billing"),
        TaskRequest(task_name="billing.generate_invoice", args=("ord-2002", 3200), queue="billing"),
    ]
)
```

`enqueue_many` returns `list[QueuedTaskRecord]` in the exact order of the input sequence. `TaskRequest.execution_backend` defaults to `"local"`. Set `execution_backend` on each request when sending batches to Cloud Tasks or `"immediate"`.

## Task Module Auto-Discovery

Workers and standalone CLI processes must import the modules where `@task` functions are defined so the task registry is populated before claims arrive. Configure `QueueConfig.task_modules` with any `Sequence[str]` of dotted module or package paths (normalized to a `tuple`; bare `str` and `bytes` raise `QueueConfigurationError`):

```python
from litestar_queues import QueueConfig

config = QueueConfig(
    queue_backend="memory",
    task_modules=["my_app.tasks", "my_app.billing.jobs"],
)
```

When `QueuePlugin` initializes, `load_task_modules()` imports each configured module and its child submodules so every `@task` definition registers. Passing `force_reload=True` to `load_task_modules()` also reloads subpackage `__init__.py` modules.

For layout-based discovery, `discover_tasks("my_app.domain", subpackage="jobs")` walks the package and imports modules whose dotted path contains `"jobs"`. With `force_reload=True`, it reloads the root package and matched modules (including matching subpackages' `__init__.py` files).

## Execution Outcome Semantics

When a worker or one-shot consumer executes a claimed record via `QueueService.execute_record`:

- A return value becomes the completed result persisted on `QueuedTaskRecord.result`, and the task transitions to `completed`.
- A raised exception follows the configured retry policy: retryable exceptions increment `retry_count` and reschedule the record while `retry_count < max_retries`, whereas exhausting retries or calling `non_retryable()` transitions the record to `failed`.

## Querying and Deduplication Key History

Look up a single record by deduplication key with `await queue_service.get_task_by_key("invoice:ord-1001")`, or pass `key=` to `QueueService.list_tasks(key=...)` to paginate records associated with an explicit or derived deduplication key:

```python
page = await queue_service.list_tasks(key="invoice:ord-1001", limit=20)
```

When a `unique_until="terminal"` deduplication key is reused after an earlier run finishes, historical `key` retention follows each storage backend's native uniqueness implementation:

- **In-Memory, Ephemeral SQLite, Redis, and Valkey**: `InMemoryQueueBackend`, `EphemeralQueueBackend`, `RedisQueueBackend`, and `ValkeyQueueBackend` preserve `key` on historical terminal records, so `list_tasks(key=...)` returns all matching historical and active runs ordered newest-first (`(created_at DESC, id DESC)`).
- **SQLSpec and Advanced Alchemy**: `SQLSpecQueueBackend` and `SQLAlchemyBackend` clear `task_key = None` on superseded terminal rows when a deduplication key is reused, so `list_tasks(key=...)` matches the record currently holding that key.
