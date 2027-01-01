# Task Dependency Injection

Background tasks execute outside the scope of an incoming HTTP request. `litestar-queues` provides two complementary hooks on [`QueueConfig`](../reference/plugin-and-config.md#litestar_queues.config.QueueConfig) for injecting database sessions, API clients, and domain services into task executions:

- **`task_dependency_provider`**: Attempt-scoped async context manager that sets up and tears down resources around each task execution attempt.
- **`task_dependency_resolver`**: Stateless async callable that returns a dictionary of extra keyword arguments before the task body runs.

!!! warning "Mutually Exclusive Configuration"
    Configuring both `task_dependency_provider` and `task_dependency_resolver` on the same `QueueConfig` raises `QueueConfigurationError` during initialization.

## Runnable Example

```python title="docs/examples/learn/dependency_injection.py"
--8<-- "docs/examples/learn/dependency_injection.py"
```

## Litestar 3 Dependency Scopes and Overrides

When running on Litestar 3, `QueuePlugin.on_app_init` registers named and typed `Provider` bindings at `"app"` scope when `"app"` is present in `app_config.dependency_scopes`:

- If your application overrides a named key (such as `queue_service` or `queue_events`) with a different scope, the matching typed alias registers at `"handler"` scope to avoid `CaptiveDependencyError`.
- If `app_config.dependency_scopes` omits `"app"`, queue providers register at `"handler"` scope so unrelated routes continue to work. Injecting `QueueService` in that setup still raises `DIRegistrationError` because Litestar's built-in `State` provider is fixed at `"app"` scope.

## Connecting an External DI Container

`litestar-queues` stays container-agnostic with no extra DI dependencies. To use any third-party or custom scoped DI container, implement a small `TaskDependencyProvider` shim:

- **`__call__(task, record, context)`**: Open a fresh per-attempt container scope, resolve the task's injected parameters, yield the keyword argument mapping, and close the scope in `finally`.
- **`dependency_parameter_names(task)`**: Return the names of parameters resolved by the container so they stay out of enqueued payloads and argument-based uniqueness hashes.
- **`bind_app_state(state)` / `unbind_app_state()`**: Optionally borrow the root container from `app.state` on `QueuePlugin` startup and release it on shutdown.
- **`open()` / `close()`**: Optionally build and close a worker-local container when running standalone worker processes.
- **`QueuePlugin.get_running_service()`**: Register this callable as a factory in your application container so services, HTTP handlers, and tasks resolve the active `QueueService` (or `plugin.get_running_service().get_event_producer()`).

```python title="docs/examples/learn/external_di_container.py"
--8<-- "docs/examples/learn/external_di_container.py"
```

## Composing Multiple Providers with `TaskDependencyGroup`

Use [`TaskDependencyGroup`](../reference/tasks-and-models.md#litestar_queues.config.TaskDependencyGroup) to combine multiple `task_dependency_provider` implementations and `task_dependency_resolver` callables into one `task_dependency_provider` hook (`task_dependency_provider` and `task_dependency_resolver` remain mutually exclusive on `QueueConfig`):

```python
from litestar_queues import QueueConfig, TaskDependencyGroup

config = QueueConfig(
    queue_backend="memory",
    task_dependency_provider=TaskDependencyGroup([container_provider, session_provider, resolve_static_config]),
)
```

`TaskDependencyGroup` opens child providers in declaration order, rolls back already-opened providers if startup fails, merges yielded mappings in declaration order (later entries override earlier ones), and closes or unbinds providers in reverse order. It rejects bare `str`, `bytes`, non-sequence inputs, and non-callable entries with `QueueConfigurationError`.

## Attempt-Scoped Providers vs Stateless Resolvers

| Capability | `task_dependency_provider` | `task_dependency_resolver` |
| :--- | :--- | :--- |
| **Callable Shape** | `(task, record, context) -> AbstractAsyncContextManager[Mapping[str, object]]` | `async (task, record, context) -> Mapping[str, object]` |
| **Per-Attempt Teardown** | Yes, `__aexit__` is awaited `exactly once` after every attempt outcome | No, returns a mapping with no post-attempt teardown hook |
| **Service-Level Lifecycle** | Optional `open()` and `close()` hooks managed by `QueueService` | None |
| **Attempt Timeout Coverage** | Both `__aenter__`, task body, and `__aexit__` run inside `task.timeout` | Resolution and task body run inside `task.timeout` |
| **Recommended Use Case** | Database transactions, unit-of-work sessions, leased connections | Stateless configuration objects, pre-built singletons, request metadata |

## Automatic Signature Filtering

Both `task_dependency_provider` and `task_dependency_resolver` can yield a shared mapping of application dependencies without coupling every task signature to the full dictionary:

1. **Standard Signatures**: When a task function does not declare a `**kwargs` (`VAR_KEYWORD`) parameter, `litestar-queues` filters the yielded mapping to inject only keys matching parameters declared in the task's `inspect.Signature` that were not already supplied explicitly at `enqueue()` time.
2. **Variadic Signatures (`**kwargs`)**: When a task declares `**kwargs`, all non-overlapping keys from the provider or resolver mapping are forwarded.
3. **Explicit Enqueue Precedence**: Arguments passed explicitly to `await queue_service.enqueue(task_fn, ...)` take precedence over keys yielded by a provider or resolver. Parameters declared attempt-injected via `dependency_parameter_names(task)` stay excluded from stored payloads and raise `TypeError` if passed to `enqueue()`.

## Lifecycle & Teardown Guarantees

When `task_dependency_provider` is configured, `QueueService` enforces strict resource safety:

- **Guaranteed Exit**: Once `__aenter__` succeeds, `__aexit__` is awaited `exactly once` for every attempt outcome: completion, retryable exception, `non_retryable()` failure, `job_cancelled()`, attempt timeout, external cancellation, heartbeat claim loss, and worker shutdown interruption.
- **Coroutine Cancellation Semantics**: In `__aexit__(exc_type, exc_val, exc_tb)`, `exc_type` receives `asyncio.CancelledError` for attempt timeout, external cancellation, heartbeat claim loss, and worker shutdown alike because all four interrupt the running coroutine via cancellation. Inspect `record` and `context` (for example `context.is_cancelled`) rather than branching on `exc_type` alone.
- **No Exception Suppression**: Returning a truthy value from `__aexit__` is ignored by `QueueService`; the provider is strictly a resource lifecycle scope, never an exception filter.
- **Process-Level `open()` / `close()`**: If the provider object defines `open()` and/or `close()` methods (sync or async), `QueueService.open()` invokes `provider.open()` before opening queue backends and `QueueService.close()` invokes `provider.close()` during shutdown (including partial-open rollback).
