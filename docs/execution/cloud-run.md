# Google Cloud Run Jobs Execution

[`CloudRunExecutionBackend`](../reference/execution-and-workers.md#litestar_queues.execution.cloudrun.CloudRunExecutionBackend) (configured via [`CloudRunExecutionConfig`](../reference/execution-and-workers.md#litestar_queues.execution.cloudrun.CloudRunExecutionConfig)) executes each queued task inside an isolated, one-shot Google Cloud Run Job container that scales to zero immediately upon exit.

## Runnable Configuration Example

```python title="docs/examples/execution/cloud_run_config.py"
--8<-- "docs/examples/execution/cloud_run_config.py"
```

## Cloud Run Deployment Topologies

| Topology | `CloudRunExecutionConfig` / `WorkerConfig` | Always-On Instances | Delayed Task Support | Best For |
| :--- | :--- | :--- | :--- | :--- |
| **Direct Enqueue Dispatch (Default)** | `schedules_on_enqueue=True`, `WorkerConfig(placement="external")` | `0` (web tier scales to zero) | Immediate tasks dispatched on `enqueue()`; delayed tasks dispatched by periodic maintenance (`--phase external`) | Scale-to-zero web apps running batch or heavy tasks on demand |
| **Hybrid [Cloud Tasks](cloud-tasks.md) + Cloud Run Jobs** | `execution_backends=(cloud_tasks, cloud_run)`, `deferred_scheduler="cloudtasks"`, `WorkerConfig(placement="external")` | `0` (full scale to zero) | Cloud Tasks handles `< 30m` tasks and deferred Cloud Run wakeups within 30 days; Cloud Run Jobs handles `> 30m` batch tasks | Serverless applications needing both sub-second delayed push and multi-hour batch jobs |
| **External dispatcher (`schedules_on_enqueue=False`)** | `schedules_on_enqueue=False`, `litestar queues run` worker service (`--min-instances 1 --no-cpu-throttling`) | `1` lightweight dispatcher | Polls storage continuously and launches Cloud Run Jobs as delayed tasks become due | High-volume delayed Cloud Run Job workloads without external maintenance crons |
| **In-process worker (`placement="asgi"`)** | `execution_backend="local"`, `WorkerConfig(placement="asgi")` (`--min-instances 1 --no-cpu-throttling`) | `1+` always-on service instances | Full local polling and push wakeups | Traditional always-on Cloud Run services without Cloud Run Jobs |
| **Eventarc** | Not implemented | N/A | Not implemented (use [Cloud Tasks](cloud-tasks.md) or [Pub/Sub](pubsub.md) instead) | Not implemented as a `litestar-queues` execution backend |

## Configuration Validation & Default Placement

`CloudRunExecutionConfig` requires non-blank `project_id` and `region` strings and a positive integer `timeout` (in seconds). Setting `QUEUES_TASK_ID` in `extra_env` raises `QueueConfigurationError` because that variable is reserved for the runtime task ID override.

When `schedules_on_enqueue=True` (the default), `QueueConfig` defaults `worker` placement to `"external"`.

## Deferred Scheduling via Cloud Tasks

Pair `CloudRunExecutionConfig(deferred_scheduler="cloudtasks")` with a typed `CloudTasksExecutionConfig` in `QueueConfig.execution_backends` to schedule delayed Cloud Run Jobs through Cloud Tasks without an always-on polling dispatcher.

--8<-- "tools/docs/includes/diagram-cloud-overflow-deferred.html"

```python
config = QueueConfig(
    queue_backend=backend_config,
    execution_backend=CloudRunExecutionConfig(
        project_id="my-gcp-project",
        region="us-central1",
        job_name="litestar-worker-standard",
        deferred_scheduler="cloudtasks",
    ),
    execution_backends=(cloud_tasks_config,),
    worker=WorkerConfig(placement="external"),
)
```

- **30-day wakeup window**: When a delayed task (`scheduled_at > now`) falls within Cloud Tasks' 30-day schedule horizon, `CloudRunExecutionBackend.schedule()` calls `CloudTasksExecutionBackend.schedule_deferred_wakeup()`, creating an ID-only Cloud Tasks delivery scheduled at `scheduled_at` against the existing Cloud Tasks delivery route while keeping `execution_backend="cloudrun"`.
- **Beyond 30 days**: Tasks scheduled further than 30 days ahead stay persisted with `execution_ref=None` until periodic maintenance (`litestar queues run-maintenance --phase external`, via `CloudRunExecutionBackend.repair()`) runs inside the 30-day window and schedules the wakeup delivery.
- **Route handoff and reconciliation**: When the wakeup request arrives at the Cloud Tasks route, the handler checks `execution_backend == "cloudrun"` and hands off to `CloudRunExecutionBackend.dispatch()`. If the record has already expired, the route clears the wakeup reference and returns `204 No Content`. While a wakeup is pending, `CloudRunExecutionBackend.reconcile()` skips Cloud Tasks wakeup references so they are not treated as missing Cloud Run executions.
- **Wakeup repair**: `CloudRunExecutionBackend.repair()` checks pending Cloud Tasks wakeups, recreates missing deliveries still inside the 30-day horizon, and clears missing wakeups for due records before dispatching directly.
- **Cancellation**: Calling `await queue_service.cancel_task(task_id)` on a task holding a deferred Cloud Tasks wakeup delegates cancellation to `CloudTasksExecutionBackend.cancel_execution()` to remove the pending Cloud Task.

## Job Container Command & Environment Contract

Configure your Cloud Run Job container entrypoint to invoke the one-shot task consumer CLI (`litestar queues run-task`, which requires the `cli` extra, or `python -m litestar_queues.consumer` with no Click dependency):

```dockerfile
ENTRYPOINT ["litestar", "--app", "my_app.main:app", "queues", "run-task"]
```

Or run without loading a Litestar HTTP app by pointing `QUEUES_CONFIG_FACTORY` (`CONFIG_FACTORY_ENV`, exported from `litestar_queues`) to a callable that returns a `QueueConfig`, `QueueService`, or async context manager. `python -m litestar_queues.consumer` uses stdlib `argparse` with no Click dependency and accepts `--task-id`, `--config-factory`, and comma-separated `--task-modules`:

```dockerfile
ENV QUEUES_CONFIG_FACTORY="my_app.queues:build_queue_config"
ENV LITESTAR_QUEUES_TASK_MODULES="my_app.tasks"
ENTRYPOINT ["python", "-m", "litestar_queues.consumer"]
```

Before calling `run_job()`, `CloudRunExecutionBackend.dispatch()` reserves the record with `__litestar_queues_dispatching__:<expiry_epoch>:<uuid>` (`EXTERNAL_DISPATCH_RESERVATION_PREFIX`) via `reserve_external_dispatch()`. It then passes `QUEUES_TASK_ID=<uuid>` (`TASK_ID_ENV`, exported from `litestar_queues`) and any static `CloudRunExecutionConfig.extra_env` entries in the container overrides. Task arguments and metadata stay in storage; `run-task` reads `QUEUES_TASK_ID` and claims the record by ID.

If a fast-starting Cloud Run container reaches `consume_one()` before `finalize_external_dispatch()` replaces the active dispatch reservation, `consume_one()` polls with exponential backoff for up to 5 seconds and claims the record as soon as the reservation finalizes or clears.

## Reconciliation and lifecycle parity

`CloudRunExecutionBackend.reconcile()` probes Cloud Run executions for both `running` tasks and pre-claim (`pending` or `scheduled`) tasks whose execution failed, was cancelled, or exited successfully without claiming the record. All transitions are fenced on status, `retry_count`, and `execution_ref` and routed through `QueueService` so reconciled outcomes publish `task.failed`, `task.cancelled`, and `task.completed` events, run `on_final_failure` hooks and `error_sanitizer`, reschedule recurring schedules, apply `retry_backoff`, and dispatch retries immediately when `schedules_on_enqueue=True`. Both terminal transitions and requeued retries count toward `QueueService.reconcile_external()` and `QueueMaintenanceService` results.

## Execution Profiles & Hardware Sizing

Map logical profile names to distinct Cloud Run Job resources (for example standard CPU vs high-memory vs GPU jobs) using `CloudRunExecutionConfig.profiles`. When resolving which Cloud Run Job to launch for a `QueuedTaskRecord`, `resolve_job_name()` evaluates in strict order:

1. `profiles[record.execution_profile]` when `record.execution_profile` is set and present in `profiles`.
2. `CloudRunExecutionConfig.job_name` when configured.
3. `profiles["default"]` when present.

If none of the three resolves a job name, `QueueConfigurationError` is raised.

## Required IAM Permissions & Cloud SQL Connectivity

Grant the service account executing `QueueService.enqueue()` (and `QueueMaintenanceService`) permission to launch, inspect, and cancel Cloud Run Job executions:

- `run.jobs.run` and `run.jobs.runWithOverrides` (included in `roles/run.developer`)
- `run.executions.get` (used by `reconcile_external(limit=...)` to inspect execution completion or failure)
- `run.executions.cancel` (used by `QueueService.cancel_task()` to terminate running job executions)

When connecting both the web service and Cloud Run Jobs to Cloud SQL or Memorystore, attach the same network path to both. Use either the Cloud SQL Auth Proxy volume (`--add-cloudsql-instances`) or Direct VPC Egress (`--network` / `--subnet`) on the service and every target job definition.

## Dispatch Failure Handling & Container Exit Codes

- **Fallback Backend (`fallback_execution_backend`)**: If `CloudRunExecutionConfig.fallback_execution_backend` is set (for example `"local"`), dispatch failures fall back to the named execution backend. When `None` (default), dispatch errors leave the record eligible for bounded `reconcile_external(limit=...)` repair.
- **Container Exit Codes (`TaskExitCode`)**: `litestar queues run-task` and `python -m litestar_queues.consumer` exit with distinct codes matching [`TaskExitCode`](../reference/execution-and-workers.md#litestar_queues.consumer.TaskExitCode):

| Exit Code | `TaskExitCode` Constant | Meaning |
| :--- | :--- | :--- |
| `0` | `TaskExitCode.SUCCESS` | Task claimed, executed, and persisted as `completed` (or rescheduled for retry) |
| `1` | `TaskExitCode.FAILURE` | Task raised an exception that exhausted retries and settled as `failed` |
| `2` | `TaskExitCode.MISSING_TASK_ID` | Neither `--task-id` nor `QUEUES_TASK_ID` was provided |
| `3` | `TaskExitCode.INVALID_TASK_ID` | Task ID value is not a valid UUID |
| `4` | `TaskExitCode.MISSING_RECORD` | Record was not found |
| `5` | `TaskExitCode.UNKNOWN_TASK` | Record references a `task_name` that is not registered in the current process |
| `6` | `TaskExitCode.CLAIM_LOST` | Record expired, was claimed elsewhere, or lost its heartbeat fence during execution |
| `7` | `TaskExitCode.CANCELLED` | Task execution ended with durable status `cancelled` |
| `8` | `TaskExitCode.MISSING_CONFIG_FACTORY` | Standalone consumer invoked without `QUEUES_CONFIG_FACTORY`, factory failed to import/run or returned an unsupported type, or `QueueConfigurationError` (storage connection errors propagate instead) |
