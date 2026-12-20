# Task Results & Waiting

Every call to `await queue_service.enqueue(...)` or `await my_task.enqueue(...)` returns a [`TaskResult[T]`](../reference/tasks-and-models.md#litestar_queues.task.TaskResult) handle typed to the task function's return annotation `T` (defaulting to `Any`).

## Runnable Example

```python title="docs/examples/learn/results_and_wait.py"
--8<-- "docs/examples/learn/results_and_wait.py"
```

## Inspecting TaskResult Handles

A `TaskResult` wraps the most recently fetched [`QueuedTaskRecord`](../reference/tasks-and-models.md#litestar_queues.models.QueuedTaskRecord) and exposes convenience properties. Because `TaskResult` caches the snapshot from `enqueue()`, it does not mutate automatically in the background when a remote worker finishes the task. Refresh it after receiving a terminal event (via `await handle.refresh()`) or call `await handle.wait(...)` to fetch the terminal record:

| Property / Method | Return Type | Description |
| :--- | :--- | :--- |
| `handle.id` | `UUID` | Unique task identifier (`QueuedTaskRecord.id`) |
| `handle.status` | `TaskStatus \| None` | Cached status (`pending`, `scheduled`, `running`, `completed`, `failed`, `cancelled`, `expired`) |
| `handle.is_terminal` | `bool` | Whether the cached record is in a terminal status |
| `handle.result` | `T \| None` | Cached return value once `status == "completed"` |
| `handle.result_as(type_)` | `R` | Converts the cached result to `type_` using `msgspec.convert(..., strict=False, str_keys=True)` |
| `handle.error` | `str \| None` | Formatted error string from the latest failed attempt |
| `handle.record` | `QueuedTaskRecord \| None` | Full underlying queue record |
| `await handle.refresh()` | `Self` | Reloads `QueuedTaskRecord` from the storage backend in place |
| `await handle.cancel(*, include_running=False)` | `bool` | Cancels the task via its associated or default `QueueService` and refreshes on success |
| `await handle.wait(...)` | `Self` | Waits for a terminal status, validates `poll_interval > 0`, refreshes `handle.record`, and returns `self` |

On durable backends, `handle.result` holds JSON-decoded values rather than reconstructed Python objects. Call `handle.result_as(type_)` to convert a stored result into a structured type such as `msgspec.Struct` or `UUID`.

## Waiting for Completion

`await handle.wait(timeout=10.0, poll_interval=0.1)` blocks until the task reaches a terminal state (`completed`, `failed`, `cancelled`, or `expired`) and returns the refreshed `TaskResult` handle. `poll_interval` must be a positive finite non-boolean number; otherwise `wait()` raises `ValueError`.

1. **Push-Accelerated Waiting**: When the storage backend sets `capabilities.supports_completion_events == True` (`RedisQueueBackend` and `ValkeyQueueBackend` with `worker_wakeups=True`), `wait()` subscribes to completion notifications and wakes right away when the task finishes.
2. **Polling Fallback**: On `InMemoryQueueBackend`, `EphemeralQueueBackend`, `SQLSpecQueueBackend`, and `SQLAlchemyBackend`, `wait()` polls `backend.get_task(task_id)` every `poll_interval` seconds until the record becomes terminal or `timeout` elapses.

### Outcomes and Exceptions from Wait

| Condition | Behavior of `await handle.wait()` |
| :--- | :--- |
| `status == "completed"` | Returns refreshed `handle` (`handle.result` holds the stored return value; use `result_as()` for typed decoding) |
| `status in {"failed", "cancelled", "expired"}` | Returns refreshed `handle` (`handle.status` and `handle.error` reflect the terminal state) |
| Record missing from storage | Raises `RuntimeError` |
| `poll_interval <= 0`, non-finite, or `bool` | Raises `ValueError` |
| `timeout` elapsed while non-terminal | Raises `TimeoutError` |

## Fetching Records by Task ID

When an HTTP endpoint or CLI command only has a `UUID` (for example from a URL path parameter), look up the record directly through `QueueService.get_task(task_id)`:

```python
record = await queue_service.get_task(task_id)
if record is not None and record.is_terminal:
    print(record.status, record.result)
```

## Listing & Filtering Tasks

Inspect operational slices across statuses, logical queues, registered task names, or deduplication keys with `await queue_service.list_tasks(...)`, which returns a [`TaskListPage`](../reference/tasks-and-models.md#litestar_queues.models.TaskListPage):

```python
offset = 0
failed_records = []
while True:
    page = await queue_service.list_tasks(
        status=("failed", "expired"),
        queue="billing",
        task_name="billing.generate_invoice",
        key=None,
        limit=50,
        offset=offset,
    )
    failed_records.extend(page.items)
    if not page.has_more or not page.items:
        break
    offset += len(page.items)
```

- **Page Contract**: `TaskListPage` exposes `items` (`list[QueuedTaskRecord]`), `limit`, `offset`, `total` (count of all matching records across pages), and the `has_more` property (`(offset + len(items)) < total`).
- **Deterministic Ordering**: Results are ordered newest-first by `(created_at DESC, id DESC)` across every storage backend.
- **Validation & Empty Status Fast Path**: `limit` defaults to `50` (`>= 1`) and `offset` defaults to `0` (`>= 0`); passing booleans, out-of-range integers, or unknown `status` strings raises `QueueConfigurationError`. Passing an empty status sequence (`status=()`) returns `TaskListPage(items=[], limit=limit, offset=offset, total=0)` without hitting storage.

From the command line, inspect the same filtered slices against persistent backends using `litestar queues list`:

```bash
litestar --app app:app queues list --status failed --queue billing --limit 25 --json
```
