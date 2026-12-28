# Failures, Retries and Cancellation

`litestar-queues` gives you retry policies, terminal exit helpers, and cooperative or preemptive cancellation across local workers and remote execution providers.

--8<-- "tools/docs/includes/diagram-task-lifecycle.html"

## Runnable Example

```python title="docs/examples/learn/failures_and_cancellation.py"
--8<-- "docs/examples/learn/failures_and_cancellation.py"
```

## Retries and Exponential Backoff

Configure `retries` (maximum retry attempts after the initial attempt fails), `retry_backoff`, and `non_retryable` on `@task`, or set a shared `retry_backoff` default on `QueueConfig`. Per-call `enqueue(..., retry_backoff=...)` overrides `Task.using(retry_backoff=...)` and `@task(retry_backoff=...)`, which override `QueueConfig.retry_backoff`; pass `retry_backoff=0` at any level to opt out of delayed retries.

- **Constant Delay**: Pass a `float` in seconds (`retry_backoff=5.0`) to wait a fixed duration before every retry.
- **Exponential Backoff with Optional Jitter**: Pass [`RetryBackoff(initial_delay=1.0, multiplier=2.0, max_delay=30.0, jitter=0.0)`](../reference/tasks-and-models.md#litestar_queues.task.RetryBackoff). `jitter` adds a uniform random delay in `[0, jitter]` seconds, capped at `max_delay` when `max_delay` is set. For zero-based `retry_count`, the base delay before jitter is:

$$\text{delay} = \min\left(\text{max\_delay},\ \text{initial\_delay} \times \text{multiplier}^{\text{retry\_count}}\right)$$

When a retryable exception is raised and `record.retry_count < record.max_retries`:

1. `retry_count` increments by `1` (which also advances the lease fence counter).
2. If the computed backoff delay is greater than `0`, the record transitions to `scheduled` with `scheduled_at = now + delay` and emits `task.failed` with `will_retry=True` (along with `task.retried`).
3. If the delay is `0`, the record transitions directly to `pending` for immediate reclaiming and emits `task.failed` with `will_retry=True`.

When retries are exhausted, the record transitions to `failed` and emits `task.failed` with `will_retry=False`.

## Explicit Terminal Exits Inside a Task

Task bodies can bypass the remaining retry budget when a failure is permanent or an operation is intentionally aborted:

- **`@task(..., non_retryable=(ValueError, ...))`**: Lists exception subclasses that fail permanently without consuming retries.
- **`non_retryable(message)`**: Return type `NoReturn`. Raises `NonRetryableError`. `QueueService.execute_record` catches it, skips remaining retries, marks the record `failed`, and emits `task.failed` with `will_retry=False`.
- **`job_cancelled(message)`**: Return type `NoReturn`. Raises `JobCancelledError`. `QueueService.execute_record` marks the running record `cancelled` and emits `task.cancelled`.

## Cancelling Tasks via QueueService

Call `await queue_service.cancel_task(task_id, include_running=False)` to cancel a task from an HTTP route handler, CLI command, or maintenance job:

- **Queued Tasks (`include_running=False`, default)**: Atomically transitions `pending` or `scheduled` records to `cancelled`. Returns `True` only for the caller that wins the state transition, or `False` if the task is already `running` or terminal.
- **Running Tasks (`include_running=True`)**: Also permits `running` records to transition to `cancelled`, signals the owning worker (or remote execution provider), and cancels the in-flight execution coroutine.

### Worker-Control Wakeup Transport Matrix

When `cancel_task(task_id, include_running=True)` marks a running record `cancelled`, the storage backend notifies active workers to abort the in-flight task immediately rather than waiting for the next `WorkerConfig.cancellation_poll_interval` (default `1.0s`):

| Backend Family | Worker-Control Transport | Delivery Mechanism |
| :--- | :--- | :--- |
| **Redis, Valkey** | Redis Pub/Sub control channel | Instant push wakeup on `<prefix>:control` with fallback poll |
| **SQLSpec on PostgreSQL** | PostgreSQL `LISTEN` / `NOTIFY` | Push notification on the control channel when `notify` or `notify_queue` is active |
| **memory** | In-process `asyncio.Event` | Immediate in-process wakeup across subscribed local workers |
| **everything else** | Periodic durability poll | Workers reconcile active claims every `WorkerConfig.cancellation_poll_interval` (`1.0s`) |

### Remote Provider Cancellation Outcomes

When a task runs on an external execution backend (`cloudtasks` or `cloudrun`) and holds an active provider reference (`QueuedTaskRecord.execution_ref`), `QueueService.cancel_task` asks the execution backend to cancel the remote resource first and classifies the response via `ExecutionCancelResult`:

| Provider Outcome | Permits Durable `cancelled` Transition | Runtime Behavior |
| :--- | :--- | :--- |
| `accepted` | Yes | Remote Cloud Task or Cloud Run execution was deleted/cancelled; storage record transitions to `cancelled` |
| `already_cancelled` | Yes | Remote resource was already absent or terminated; storage record transitions to `cancelled` |
| `unsupported` | Yes | Execution backend is local or has no remote resource to cancel; storage record transitions to `cancelled` |
| `retryable` | No (`cancel_task` returns `False`) | Transient provider API failure; emits `task.event` warning (`<backend>.cancel_failed`) and preserves current record state |

## Cooperative Cancellation Checkpoints

Long-running tasks that perform multi-step I/O or batch processing can inspect [`TaskExecutionContext`](../reference/events.md#litestar_queues.events.TaskExecutionContext) via `get_current_task_context()` (or `require_current_task_context()`):

- **`context.is_cancelled`**: Boolean property reflecting whether the current attempt has been cancelled or lost its heartbeat claim.
- **`context.raise_if_cancelled()`**: Synchronously raises `JobCancelledError` at a safe checkpoint when `context.is_cancelled` is `True`.
- **`await context.wait_cancelled()`**: Coroutine that suspends until cancellation is signalled, useful inside `asyncio.wait(..., return_when=FIRST_COMPLETED)` races.

## Final Failure Hooks

Pass `on_final_failure` to [`@task`](../reference/tasks-and-models.md#litestar_queues.task.task), [`Task`](../reference/tasks-and-models.md#litestar_queues.task.Task), or `Task.using(on_final_failure=...)` to run a callback when a task reaches a permanent `failed` state. Note that `Task.using(on_final_failure=...)` (like `on_stale_failure`, `actor`, and `service`) is a runtime-only hook and is not serialized onto the queue record for remote workers.

```python
from litestar_queues import task
from litestar_queues.models import QueuedTaskRecord


async def notify_dead_letter(record: QueuedTaskRecord, exc: BaseException) -> None:
    print(f"Task {record.task_name} ({record.id}) failed permanently: {exc}")


@task(retries=3, on_final_failure=notify_dead_letter)
async def charge_invoice(invoice_id: str) -> None:
    ...
```

`FinalFailureHandler` accepts `(record: QueuedTaskRecord, exc: BaseException)` and supports both synchronous and asynchronous callables (synchronous hooks run in the service thread pool):

- **Trigger Semantics**: Runs once after `QueueService` persists `status == "failed"`, either because `NonRetryableError` (`non_retryable()`) bypassed retries or because all retry attempts were exhausted. It is not called when retries remain (`status` transitions to `pending` or `scheduled`), on `JobCancelledError` / `cancel_task()`, or on claim loss. (Stale-claim timeouts that exhaust retries invoke `on_stale_failure` instead.)
- **Error Isolation**: Exceptions raised by `on_final_failure` are caught and logged as warnings so a failing callback never alters the persisted `failed` record or interrupts the worker.

## Sanitizing Persisted Error Messages

To strip sensitive tokens or format tracebacks before exceptions are persisted to `QueuedTaskRecord.error` and emitted in `task.failed` events, configure `QueueConfig.error_sanitizer`:

```python
from litestar_queues import QueueConfig
from litestar_queues.models import QueuedTaskRecord


def sanitize_task_error(exc: BaseException, record: QueuedTaskRecord) -> str:
    return f"{record.task_name} failed with {type(exc).__name__}"


config = QueueConfig(queue_backend="memory", error_sanitizer=sanitize_task_error)
```

`QueueService` logs failed task attempts at `ERROR` with `exc_info` attached for retryable and unexpected exceptions (omitting `exc_info` for explicit `NonRetryableError` stops). The structured log payload (`queue_task_event_payload`) includes the sanitized `error` message and `error_type` while keeping the `task.failed` event payload unchanged.
