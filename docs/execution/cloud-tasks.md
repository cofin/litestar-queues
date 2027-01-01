# Google Cloud Tasks Execution

[`CloudTasksExecutionBackend`](../reference/execution-and-workers.md#litestar_queues.execution.cloudtasks.CloudTasksExecutionBackend) (configured via [`CloudTasksExecutionConfig`](../reference/execution-and-workers.md#litestar_queues.execution.cloudtasks.CloudTasksExecutionConfig)) provides scale-to-zero HTTP push execution on Google Cloud Run without running an always-on polling worker process.

## ID-Only Wire Contract & At-Least-Once Delivery

Every Cloud Tasks HTTP delivery body carries only the protocol version and the record's id:

```json
{
  "version": 1,
  "task_id": "2c8d8f72-6a4b-4c5c-9c82-5e3f21a09b41"
}
```

Task arguments, keyword arguments, result payloads, retry state, and metadata stay in your storage backend and never cross the network inside the Cloud Tasks message. When Cloud Tasks posts the delivery payload to your consumer service, the route handler delegates to [`consume_one(service, task_id)`](../reference/execution-and-workers.md#litestar_queues.consumer.consume_one), which claims the authoritative record from storage by ID and executes the attempt.

Google Cloud Tasks provides an **at-least-once** delivery guarantee. Although `consume_one()` fences task claims on `expected_retry_count` in your storage backend, transient network drops after external side effects can trigger redelivery or retry, so task handlers with external side effects must be **idempotent**.

## Runnable Configuration Example

```python title="docs/examples/execution/cloud_tasks_config.py"
--8<-- "docs/examples/execution/cloud_tasks_config.py"
```

## Provisioning Cloud Tasks & Cloud Run

The package never creates queues, Cloud Run services, or IAM bindings at runtime; operators provision them via Terraform or `gcloud` before enqueuing records.

### Create the Cloud Tasks Queue

```bash
gcloud tasks queues create primary-tasks \
  --location=us-central1 \
  --max-dispatches-per-second=50 \
  --max-concurrent-dispatches=100 \
  --max-attempts=5 \
  --min-backoff=10s \
  --max-backoff=300s
```

### Deploy the Cloud Run Consumer Service

Because Cloud Tasks pushes each task as an active HTTP request, the Cloud Run service can scale to zero when idle and keep standard request-scoped CPU allocation (`--cpu-throttling`):

```bash
gcloud run deploy worker-service \
  --image=us-central1-docker.pkg.dev/my-gcp-project/apps/worker:latest \
  --region=us-central1 \
  --no-allow-unauthenticated \
  --cpu-throttling \
  --concurrency=8 \
  --min-instances=0 \
  --timeout=900
```

### Required IAM Roles

| Principal | IAM Role | Target Resource | Purpose |
| :--- | :--- | :--- | :--- |
| Cloud Tasks delivery service account (`service_account_email`) | `roles/run.invoker` | Cloud Run consumer service | Allows Cloud Tasks to invoke the private `--no-allow-unauthenticated` Cloud Run service |
| Application runtime service account (producer & consumer) | `roles/cloudtasks.enqueuer` | Cloud Tasks queue | Allows `QueueService.enqueue()` and remote cancellation to create and delete Cloud Tasks |
| Application runtime service account (producer & consumer) | `roles/iam.serviceAccountUser` | Cloud Tasks delivery service account | Allows the producer to attach `oidc_token.service_account_email` when creating Cloud Tasks |

## Route Mounting & OIDC Authentication

When `CloudTasksExecutionConfig.mount_route=True` (the default), `QueuePlugin` registers the delivery endpoint at `/_litestar-queues/cloud-tasks` (or `/_<namespace>/cloud-tasks` when a custom `QueueNamespace` is configured) with `opt={"exclude_from_auth": True, "exclude_from_csrf": True}` so application-wide session or CSRF middleware does not intercept Cloud Tasks deliveries. Pass `opt: dict[str, Any] | None = None` on `CloudTasksExecutionConfig` to merge additional Litestar route-handler metadata over those defaults (for example, passing custom auth policy metadata on the Cloud Tasks delivery route).

To prevent unauthenticated delivery spoofing, `CloudTasksExecutionConfig` requires at least one route protection layer when `mount_route=True`:

1. **In-Process OIDC Verification (`verify_oidc=True`)**: Attaches [`CloudTasksOIDCGuard`](../reference/execution-and-workers.md#litestar_queues.execution.cloudtasks.CloudTasksOIDCGuard), which checks the case-insensitive `Authorization: Bearer <token>` header against Google's signing certificates. Certificates are cached using `Cache-Control: max-age` (capped at 3600s, defaulting to 300s) and invalidated once for a fresh retry on verification failure. The guard also checks that `aud` matches `audience` (defaulting to the `service_url` origin), `email` matches `service_account_email`, and `email_verified is True`.
2. **Platform IAM (`trust_platform_auth=True`)**: Accepts Cloud Run's `--no-allow-unauthenticated` IAM perimeter. Combine `trust_platform_auth=True` and `verify_oidc=True` for both IAM and in-process checks.
3. **Custom Litestar Guards (`guards=(...)`)**: Attaches application-supplied Litestar `Guard` callables to the route.

For public web tiers that only enqueue tasks and never execute them, set `mount_route=False`. You can reuse the same route and OIDC settings for the HTTP maintenance endpoint via [`QueueMaintenanceConfig.from_cloud_tasks()`](maintenance.md#reusing-cloud-tasks-route-settings).

## Delivery HTTP Response Semantics

The `/_litestar-queues/cloud-tasks` endpoint maps `consume_one()` outcomes to HTTP status codes understood by Cloud Tasks:

| HTTP Status | Condition | Cloud Tasks Behavior |
| :--- | :--- | :--- |
| `204 No Content` | Task completed, permanently failed, was already terminal or cancelled, was rescheduled for a future retry, was a stale or far-future duplicate after `CLAIM_LOST`, or was an expired deferred Cloud Run wakeup (wakeup ref cleared) | Marks the delivery succeeded because storage holds any retry or terminal state |
| `503 Service Unavailable` | Task is still `running` after `CLAIM_LOST`, is a matching `pending` or `scheduled` record that is due or within 5 seconds of `scheduled_at`, is an early deferred Cloud Run wakeup holding a Cloud Tasks wakeup ref, `get_task()` fails while checking state after `CLAIM_LOST`, or execution raises a transient error | Retries the HTTP delivery using the Cloud Tasks queue backoff policy |
| `400 Bad Request` / `422 Unprocessable Entity` | Malformed JSON body, unknown field, or unsupported protocol `version` | Permanent delivery failure |
| `401 Unauthorized` / `403 Forbidden` | Missing or invalid OIDC Bearer token rejected by `CloudTasksOIDCGuard` | Rejects unauthorized caller |

When a matching scheduled delivery arrives slightly early, the route waits once and retries `consume_one()` in the same request. This wait runs only when elapsed time plus remaining delay fits within 0.5 seconds, capped at half of `response_margin`.

Deliveries that stay unclaimed and are due or within 5 seconds of `scheduled_at` return `503 Service Unavailable`. Records scheduled more than 5 seconds ahead, expired undispatched records, and records with a non-Cloud-Tasks `execution_ref` return `204 No Content`.

When a request carries `X-CloudTasks-TaskName` and the record holds a Cloud Tasks `execution_ref`, the route checks the short task ID segment after `/tasks/`. Mismatched stale deliveries return `204 No Content`. For missed claims that stay on the same eligible unclaimed attempt within 5 seconds of `scheduled_at`, `consume_one()` skips `task.claim_lost` so normal clock skew does not log ownership-lost warnings.

## Retry Layers & Inline Stale Recovery

1. **Application Task Retries (`@task(retries=..., retry_backoff=...)`)**: When a task raises a Python exception, `QueueService` increments `retry_count` in storage, schedules a new Cloud Task at `scheduled_at = now + backoff`, and returns `204 No Content` to acknowledge the current HTTP delivery.
2. **Transport Redelivery & Inline Stale Recovery**: If a Cloud Run container crashes or hits an OOM kill while a task is `running`, Cloud Tasks receives a `5xx` or connection reset and redelivers the same `{version, task_id}` payload. On redelivery, `consume_one()` checks whether the `running` claim's `heartbeat_at` is stale using `QueueMaintenanceConfig.stale_after`, then `WorkerConfig.stale_after`, defaulting to `300.0` seconds when neither is set (passing `None` disables the worker sweep, while inline redelivery recovery still falls back to `300.0` seconds). It recovers the stale claim inline before executing the redelivered attempt.

## Deadlines & the 30-Day Scheduling Horizon

- **Timeout Budget Equation**: Keep task timeouts, response margins, Cloud Tasks dispatch deadlines (`15 seconds` to `1800` seconds), and Cloud Run request timeouts ordered as:

$$\text{task.timeout} + \text{response\_margin} \le \text{dispatch\_deadline} < \text{Cloud Run } \texttt{--timeout}$$

- **30-Day Horizon (`CLOUD_TASKS_MAX_SCHEDULE_HORIZON`)**: Google Cloud Tasks accepts `schedule_time` up to 30 days in the future. Enqueuing a task or recurring schedule whose `scheduled_at` exceeds 30 days on `"cloudtasks"` raises `QueueConfigurationError` before mutating active schedule records.

## Cost Model & Scale-to-Zero Trade-Offs (2026)

Each successful task execution performs two operations in Cloud Tasks (one create and one HTTP delivery), billed after the monthly free tier while letting the Cloud Run consumer service scale to zero idle instances (`--min-instances=0 --cpu-throttling`). Scaling the Cloud Run worker tier to zero removes idle compute charges for the worker container. Always-on database charges (such as Cloud SQL or Memorystore) still apply unless paired with a serverless database tier.

## Hybrid Routing with Cloud Run Jobs

Because Cloud Tasks caps `dispatch_deadline` at 30 minutes (`1800` seconds), combine `CloudTasksExecutionConfig` and `CloudRunExecutionConfig` in `QueueConfig.execution_backends`. Fast tasks run over HTTP push, while multi-hour or specialized jobs run on Cloud Run Jobs.

--8<-- "tools/docs/includes/diagram-cloud-overflow-deferred.html"

```python
cloud_tasks_config = CloudTasksExecutionConfig(
    project_id="my-gcp-project",
    location="us-central1",
    queue_id="primary-tasks",
    service_url="https://worker-service-uc.a.run.app",
    service_account_email="cloud-tasks-invoker@my-gcp-project.iam.gserviceaccount.com",
    trust_platform_auth=True,
    overflow_execution_backend="cloudrun",
    overflow_profiles=("gpu",),
)

config = QueueConfig(
    queue_backend=backend_config,
    execution_backend=cloud_tasks_config,
    execution_backends=(cloud_tasks_config, cloud_run_config),
    worker=WorkerConfig(placement="external"),
)
```

When `overflow_execution_backend` is set to a backend registered in `QueueConfig.execution_backends`, `QueueService.enqueue()` routes a Cloud Tasks task to that backend automatically whenever either condition holds:

- **Timeout overflow**: `effective_timeout + response_margin > dispatch_deadline`, where `effective_timeout` is the enqueue-time `timeout` override or `task.timeout`.
- **Profile match**: `execution_profile` matches `CloudTasksExecutionConfig.overflow_profiles` or any profile declared on the overflow target backend (such as `CloudRunExecutionConfig.profiles`).

Overflowed records preserve their resolved `timeout` in task metadata and bypass Cloud Tasks `dispatch_deadline` and 30-day schedule horizon limits because Cloud Tasks does not deliver them. Invalid timeouts still fail configuration validation with `QueueConfigurationError`.

## Delivery Repair & Remote Cancellation

- **Two-Phase Reservation & Repair**: Before calling `create_task()`, `CloudTasksExecutionBackend` reserves a full Cloud Tasks resource name (`{queue_path}/tasks/{delivery_name_prefix}{record.id.hex}-r{record.retry_count}-{uuid4().hex}`, where `delivery_name_prefix` defaults to `"lq-"` or `<namespace>-`) on `QueuedTaskRecord.execution_ref` via `reserve_scheduled_execution_ref()`. If a producer crashes between storage commit and the Cloud Tasks API call, `litestar queues run-maintenance --phase external` (or `QueueService.reconcile_external(limit=...)`) runs delivery repair to recreate the missing Cloud Task.
- **Default Worker Placement**: `QueueConfig` defaults `worker` placement to `"external"` for `"cloudtasks"`.
- **Client Ownership**: Injected `CloudTasksClient` instances stay owned by the caller and the protocol omits `close()`. Clients created by `CloudTasksExecutionBackend` are closed via `__aexit__` when the backend closes.
- **Remote Cancellation**: Calling `await queue_service.cancel_task(task_id)` deletes the scheduled Cloud Task in Google Cloud Tasks (`delete_task`) before marking the storage record `cancelled`.
- **Local Testing Without an Emulator**: Google does not ship an official Cloud Tasks emulator. Because Cloud Tasks routes through `consume_one(service, task_id)`, unit and integration tests can exercise the same execution path with `execution_backend="local"` and `await consume_one(service, handle.id)`.

## Choosing Between Google Cloud Execution Products

| Workload Shape | Recommended Transport | Why |
| :--- | :--- | :--- |
| Short-to-medium tasks (`<= 30 min`) with scale-to-zero and sub-second HTTP push | **Google Cloud Tasks** (`CloudTasksExecutionConfig`) | Direct HTTP push to `--min-instances 0 --cpu-throttling` Cloud Run services with native `schedule_time` delays |
| Heavy batch, ETL, or GPU jobs (`> 30 min`, up to 24 hours) | **Google Cloud Run Jobs** (`CloudRunExecutionConfig`) | Dedicated one-shot job containers per task with named hardware `profiles` |
| High-fanout event streaming into always-on consumer pools | **Google Cloud Pub/Sub** (`PubSubExecutionConfig`) | High-throughput pull subscriptions consumed by `litestar queues run-consumer --backend pubsub` |
| Periodic cron triggers for `litestar queues run-maintenance` | **Cloud Scheduler** | Invokes maintenance or reconciliation endpoints on a fixed cron schedule rather than dispatching per-task payloads |
| Cloud storage or audit-log event routing | **Eventarc** | Routes Google Cloud infrastructure events rather than application task queue records (not an execution backend) |
