# Changelog

Notable changes to Litestar Queues are recorded here. Entries focus on user-visible behavior, public API changes, and operational fixes.

## 0.22.0 - 2026-12-31

**Removed:**

- Remove `litestar_queues.integrations.dishka` (`DishkaTaskDependencyProvider`, `QueueServiceProvider`, `get_current_task_container`, `get_current_app_container`) and the `dishka` optional extra ([#261](https://github.com/cofin/litestar-queues/pull/261)). Applications using an external DI container should wire a small `TaskDependencyProvider` adapter via `QueueConfig.task_dependency_provider` and `QueuePlugin.get_running_service`; see [Task Dependency Injection](learn/dependency-injection.md).
- Remove the versioned SQLSpec migration (`0001_create_queue_tasks.py`), `SQLSpecBackendConfig.migration_mode`, `ExtensionMigrationMode`, `DEFAULT_MIGRATION_MODE`, `VALID_MIGRATION_MODES`, `validate_migration_mode`, and the `migration_mode` parameter on `configure_queue_migration_extension` and `configure_events_migration_extension`. Passing `migration_mode` now raises `TypeError`; delete the argument to upgrade. Existing queue tables and rows are kept, and schema reconciliation checks the schema on every `upgrade("head")` without adding `ext_litestar_queues_*` rows to `ddl_migrations`; see [SQLSpec Backend](backends/sqlspec.md).
- Remove stream handler fallback lookups on ASGI `scope["channels"]`, `scope["queue_event_channels"]`, and app state key `queue_event_channels_backend`. Register `ChannelsPlugin` before `QueuePlugin` or configure `QueueEventsConfig(channels=...)` directly; see [Realtime Streams (SSE & WebSocket)](events/streams.md).
- Remove the undeclared `anyio` import from runtime code (`anyio` was never declared as a core runtime dependency).

**Added:**

- Add the `cli` optional extra (`click`) for `litestar queues ...` commands; `litestar_queues.cli` prefers `rich-click` when installed, falls back to plain `click` when absent, and raises `MissingDependencyError` with install guidance for `litestar-queues[cli]` when neither is installed ([#261](https://github.com/cofin/litestar-queues/pull/261)). On Litestar 3, also install `litestar[cli]` for CLI commands.
- Register `TypeDependency` alongside `NamedDependency` in `QueueConfig.signature_namespace` when running on Litestar 3, and select the `"app"` dependency scope when present in `app_config.dependency_scopes` (falling back to `"handler"` when `"app"` is absent so unrelated routes keep working).
- Emit `litestar_queues.dispatch` producer spans and `litestar_queues.execution.dispatch` outcome counters (`dispatched`, `skipped`, `error`) from `KafkaExecutionBackend.dispatch` and `RabbitMQExecutionBackend.dispatch` via the shared `BaseConsumerExecutionBackend.dispatch` implementation.
- Export `resolve_execution_config` and `ATTEMPT_METADATA_KEY` from `litestar_queues.execution.base`.
- Add CI jobs covering bare installs without extras (`click` absent) and the Litestar `main` (v3) branch.

**Changed:**

- **Behavior change:** Enable stale-task recovery by default with `WorkerConfig.stale_after = 300.0` (raised automatically to `heartbeat_interval * (heartbeat_miss_threshold + 1)` when the default would be shorter). Interrupted tasks are now retried or failed after 300 seconds without a heartbeat, so tasks with side effects should be safe to run again. Pass `stale_after=None` to disable the sweep. `QueueMaintenanceConfig.stale_after` stays `None` and inherits `WorkerConfig.stale_after`.
- Declare `msgspec>=0.19.0` as a direct runtime dependency.
- `SqsExecutionConfig` accepts `visibility_timeout=0` (omitting `VisibilityTimeout` on `ReceiveMessage` so the SQS queue default applies and disabling automatic visibility extension) and rejects `visibility_timeout=1`. `SqsExecutionConfig.queue_url` strips leading and trailing whitespace. See [Amazon SQS Execution](execution/sqs.md).
- `litestar_queues.events.OffsetPagination` is now always the local `OffsetPagination` dataclass rather than aliasing a SQLSpec or Advanced Alchemy class when those packages are installed; OpenAPI schemas for event query endpoints reflect this dataclass definition.
- `@task` rejects schedule-only options (`timezone`, `initial_delay`, `jitter`, `start_date`, `end_date`, `max_runs`, `overlap_policy`, `resident_only`) without `cron` or `interval` with `ValueError`. `Task` and `Task.using()` reject non-positive or non-finite `timeout` values with `QueueConfigurationError`, and `TaskResult.wait` rejects negative or non-finite `timeout` values with `ValueError`.
- `QueuePlugin.on_app_init` preserves app-supplied `dependencies` and `signature_namespace` entries using `setdefault` instead of overwriting them. When a user overrides the named `queue_service` or `queue_events` dependency on Litestar 3, the matching typed alias registers at `"handler"` scope to avoid `CaptiveDependencyError`.
- `WorkerHeartbeatManager` labels `queue.backend` metrics with the registered backend name (for example `"redis"`) instead of the backend class name.
- Missing PostgreSQL notification drivers in Advanced Alchemy (`asyncpg`, `psycopg`) raise `MissingDependencyError` with standalone `pip install <package>` hints instead of `QueueConfigurationError`. `MissingDependencyError` now names the missing package (rather than the extra) in its standalone install hint.
- `litestar queues run-task` and `python -m litestar_queues.consumer` exit with code `8` (`TaskExitCode.MISSING_CONFIG_FACTORY`) only when no config factory is set, importing or calling the factory fails, the factory returns an unsupported type, or `QueueConfigurationError` is raised. Storage connection errors while opening the service now propagate instead of exiting with code `8`.
- `SqsExecutionBackend.run_consumer` and `RabbitMQExecutionBackend.run_consumer` drain active deliveries on any loop exit (not only `asyncio.CancelledError`), and `Worker.start` retries after `_wait_for_work` errors instead of crashing.
- Unfenced `BaseQueueBackend.complete_task` calls accept non-terminal statuses (`pending`, `scheduled`, `running`) and reject terminal statuses (`completed`, `failed`, `cancelled`, `expired`) consistently across In-Memory, Ephemeral, Redis, Valkey, SQLSpec, and Advanced Alchemy backends; fenced calls (`expected_retry_count` or `expected_execution_ref`) continue to require `status == "running"`. Unfenced `fail_task` (`apply_fail_task`) now requires `status == "running"` unless `expected_status="unclaimed"` is passed, matching Redis, Valkey, SQLSpec, and Advanced Alchemy.
- Normalize naive `datetime` bounds to UTC across storage backends and event logs (including Advanced Alchemy `cleanup_terminal`, `list_completed_by_task`, and `cleanup_events`), and return empty results for `limit <= 0`.
- `SQLSpecQueueBackend` `drop_statements()` drops the `dispatch_repair` index (and Oracle and SQL Server event stores drop `entity` and `scope_key` indexes), Oracle DDL ignores `ORA-01408` when an equivalent index already exists, and Oracle reconciliation accepts equivalent indexes with matching column order.
- Skip registering the SQLSpec queue reconciler for Spanner when no explicit `queue_store_class` is set so application `upgrade("head")` commands do not fail while keeping runtime settings intact; apply Spanner DDL via `create_schema()`.
- Recurring schedules whose next run falls past the execution backend's scheduling horizon cancel the pending occurrence instead of leaving it undispatched.
- Interruption-budget exhaustion routes through `QueueService` failure handling, logging retries at `WARNING` and including `retry_delay` and `retry_at` in `task.failed` events.

**Fixed:**

- Refresh heartbeats during `ImmediateExecutionBackend` runs using the async heartbeat loop while keeping `TaskExecutionContext.worker_id` unset for service-driven runs.
- Prevent worker busy loops on overdue scheduled work (looking back `NEXT_DUE_LOOKBACK_SECONDS` in due checks and clamping overdue waits to `poll_interval`), on failing control listeners, and on Advanced Alchemy notification listener due checks (checking due tasks only when a listener connection opens or reconnects).
- Keep tasks claimed during a forced worker stop from being marked abandoned so they can finish draining.
- Emit wakeup notifications from `SQLAlchemyBackend.fail_task` (when retrying to `pending` or `scheduled`) and `SQLAlchemyBackend.interrupt_task`.
- Seek back to the failed message offset and pause briefly before re-reading on Kafka storage errors, seek to `offset + 1` on commit errors, skip seeks for revoked partitions, and avoid leaking an owned Kafka producer if `close()` runs while startup is in progress.
- Drain slow `ChannelsPlugin` subscribers while unsubscribing on event stream teardown so full backlogs do not hang teardown, log shielded cleanup timeouts and errors during cancellation, and exit WebSocket relays promptly on client disconnect even when `heartbeat_interval=0`.
- Keep nested app lifespans from releasing a task dependency provider still used by the outer lifespan, and ensure `QueuePlugin.get_service()` called before app initialization completes does not skip automatically discovered Channels.
- Restore signal handlers in `litestar queues run-consumer` after the service context finishes closing instead of before.
- On databases without reliable row counts, return `None` when completing an already finished task instead of reporting it as completed again.
- Iterate `app.plugins` directly during OpenTelemetry auto-detection so `ObservabilityConfig(enable_otel=None)` detects Litestar's `OpenTelemetryPlugin` and enables SQLCommenter when appropriate.
- Shield SSE disconnect cleanup without busy-looping the event loop under `anyio` cancel scopes, skip stray `: ping` heartbeats when `heartbeat_interval=0` with `max_stream_duration`, and verify the Channels backend before opening the HTTP 200 SSE response.
- Reset `Worker._shutdown_drained` when tracking a newly claimed task so graceful `stop()` drains tasks claimed while an initial drain was already completing.
- Preserve concurrent `beat()` detail updates arriving while async or threaded heartbeat flushes are in flight in `WorkerHeartbeatManager` and `SingleTaskBeatSink`.
- Re-fetch concurrently expired records in `QueueService.enqueue_many` when the expiry sweep returns empty so stale expired records are never dispatched.
- Merge `{"interruptions": n}` inside the Redis/Valkey Lua script during `interrupt_task`, and keep `reserve_external_dispatch` from silently expiring overdue records without emitting `task.expired`.
- Track newly created records directly via `QueueTaskService.enqueue_with_created` and `enqueue_many_with_created` in `SQLAlchemyBackend`, and recover all running rows in `QueueTaskService.requeue_stale_running` when `stale_after <= 0`.
- Reject boolean `max_payload_bytes` on `EventDeliveryConfig`, and narrow optional-dependency import guards to `ModuleNotFoundError` (except Cloud Tasks OIDC verification, which keeps failing closed with `401 Unauthorized` while logging the `google-auth` hint only for the built-in verifier) so incompatible installed packages are not misreported as missing.
- Propagate idle timeout (`False`) from `Worker._wait_for_work` when `control_task` finishes the shared wait before `notification_task`, and return `None` from `Worker._consume_listener_task` on listener errors so failures do not advance idle backoff.
- Reject terminal records (`completed`, `failed`, `cancelled`, `expired`) in `apply_fail_task` so `InMemoryQueueBackend.fail_task` and `EphemeralQueueBackend.fail_task` cannot overwrite or resurrect finished tasks, and evaluate `scheduled_at` against the explicit `now` timestamp in `apply_claim_task`, `apply_reserve_external_dispatch`, `InMemoryQueueBackend.list_pending`, and `SQLSpecQueueBackend.claim_task_with_expired`.
- Exclude expired scheduled tasks from `InMemoryQueueBackend.time_until_next_due`.
- Short-circuit duplicate `SqsExecutionBackend` deliveries for already-terminal tasks (recording the `"terminal"` delivery metric and deleting the receipt without starting heartbeats or emitting `task.claim_lost`), and detach the owned `aiobotocore` client context under `_client_lock` in `SqsExecutionBackend.close` before exiting it.
- Check `task.cancelled()` before calling `task.exception()` in `_PsycopgNotificationListener.wait` and `SQLSpecQueueBackend._wait_for_event_stream` so concurrent listener cancellation returns `False` instead of raising `CancelledError`.

## 0.21.0 - 2026-12-28

**Added:**

- `QueueMaintenanceConfig.on_maintenance_complete` (`MaintenanceCompleteHandler`, exported from the package root and forwarded by `QueueMaintenanceConfig.from_cloud_tasks`) runs a sync or async `(summary, request)` hook after every HTTP maintenance sweep, including `"already_running"` passes, while logging hook exceptions without changing the HTTP response ([#252](https://github.com/cofin/litestar-queues/issues/252)). See [Bounded Queue Maintenance](execution/maintenance.md).
- `QueueConfig.retry_backoff` sets a default retry delay policy applied whenever `@task`, `Task.using()`, and `QueueService.enqueue()` (including `enqueue_many` and recurring schedules) omit `retry_backoff` ([#255](https://github.com/cofin/litestar-queues/issues/255)). Per-call `retry_backoff` overrides `@task` and `Task.using()`, which override `QueueConfig.retry_backoff`, and `retry_backoff=0` opts out at any level. See [Failures, Retries & Cancellation](learn/failures-and-cancellation.md).
- Dual Litestar 2.25+ and Litestar 3 dependency injection support in `QueueConfig` and `QueuePlugin` (related to [#197](https://github.com/cofin/litestar-queues/issues/197)). When `litestar.di.Provider` is available, `QueuePlugin.on_app_init` registers app-scoped named and typed `Provider` bindings for `QueueService` and `QueueEventProducer` (skipping typed aliases when multiple `QueuePlugin` instances are mounted and preserving user overrides), while continuing to register `Provide` bindings on Litestar 2.

**Changed:**

- Update locked dependencies and pre-commit hooks, including `sqlspec` 0.77.1, `croniter` 8.0.1, `ruff` 0.17.8, `zensical` 0.1.7, `uvicorn` 0.58.0, `mssql-python` 1.20.0, and `opentelemetry-api` / `opentelemetry-sdk` 1.46.2.

**Fixed:**

- Attach `exc_info` (except for `NonRetryableError`) and include sanitized `error` and `error_type` fields in `QueueService` failure log payloads without altering the `task.failed` event payload shape ([#251](https://github.com/cofin/litestar-queues/issues/251)). Reconciled and interruption-budget failure logs also include the persisted error string. See [Failures, Retries & Cancellation](learn/failures-and-cancellation.md).
- Honor `WorkerConfig.heartbeat_miss_threshold` and `HeartbeatTouchResult.missed_task_ids` across both the async and threaded heartbeat loops in `consume_one` ([#253](https://github.com/cofin/litestar-queues/issues/253)). Consecutive misses reset on a confirmed touch, and rows absent from both `touched_task_ids` and `missed_task_ids` leave the miss counter and pending `beat()` detail intact for the next tick.
- Catch and log `null_heartbeats` exceptions in `consume_one` teardown instead of masking the task exit code or `asyncio.CancelledError` ([#254](https://github.com/cofin/litestar-queues/issues/254)).
- Sort batched heartbeat touches by `task_id` across `WorkerHeartbeatManager` and `SQLSpecQueueBackend`, and update `PostgresQueueStore.bulk_touch_heartbeats` to lock eligible rows with `ORDER BY id ASC FOR NO KEY UPDATE SKIP LOCKED` followed by a non-locking ownership check for omitted rows ([#256](https://github.com/cofin/litestar-queues/issues/256)). Rows temporarily locked by another transaction are omitted from both `touched_task_ids` and `missed_task_ids` instead of blocking the heartbeat pool or triggering false claim loss. See [SQLSpec Backend](backends/sqlspec.md).

## 0.20.0 - 2026-12-23

**Changed:**

- Add keyword-only `expected_execution_ref`, `expected_status`, and `clear_execution_ref` parameters to `BaseQueueBackend.fail_task`, and `expected_execution_ref` to `BaseQueueBackend.complete_task` and `BaseQueueBackend.cancel_task`, across all five built-in storage backends so external reconciliation fences writes to the exact execution attempt. Custom `BaseQueueBackend` subclasses overriding those methods must accept the new keyword arguments. Also export `is_dispatch_reservation_stale` from `litestar_queues.backends.base`.
- Count requeued retries alongside terminal transitions in `QueueService.reconcile_external`, `Worker.reconcile_external`, and `ExternalReconciliationResult.reconciled`, and add `include_resident_only` (default `True`) to `QueueService.reconcile_external_result` so `QueueMaintenanceService` skips rescheduling `resident_only` schedules during the `external` phase.
- Update locked dependencies from [#249](https://github.com/cofin/litestar-queues/pull/249) (`aio-pika` 10.2.7, `mypy` 2.5.0, `prometheus-client` 0.27.0, and `redis` 8.2.1) and keep runtime `Literal` validation checks compatible with `mypy` 2.5.0.

**Fixed:**

- Wait up to 5 seconds with exponential backoff in `consume_one` when a due unclaimed task holds a non-stale dispatch reservation (`__litestar_queues_dispatching__`) instead of returning `TaskExitCode.CLAIM_LOST` immediately ([#244](https://github.com/cofin/litestar-queues/issues/244)). The consumer claims the record once `finalize_external_dispatch` or `release_external_dispatch` clears the reservation, while stale, future-scheduled, moved, or explicitly fenced records still exit without waiting. See [Google Cloud Run Jobs](execution/cloud-run.md).
- Reconcile pre-claim `pending` and `scheduled` tasks in `CloudRunExecutionBackend.reconcile` when a Cloud Run execution fails, is cancelled, or succeeds without claiming the task ([#245](https://github.com/cofin/litestar-queues/issues/245)). Status, retry-count, and `execution_ref` fences across In-Memory, Ephemeral, Redis, Valkey, SQLSpec, and Advanced Alchemy storage backends prevent concurrent claims or replacement executions from being overwritten. Requeuing stale running tasks and retrying failed Cloud Run attempts also clear `execution_ref` so reconciliation never probes a previous execution. See [Google Cloud Run Jobs](execution/cloud-run.md).
- Multiplex all active PostgreSQL session advisory locks on each `SQLSpecQueueBackend` instance onto a single shared coordination session that closes once the last lock releases or expires ([#246](https://github.com/cofin/litestar-queues/issues/246)). Worker pools no longer pin up to four idle pooled connections for the full 30- to 300-second lock TTLs while preserving cross-worker cadence throttling. See [SQLSpec Backend](backends/sqlspec.md).
- Route `CloudRunExecutionBackend.reconcile` outcomes through `QueueService` lifecycle transitions so reconciled failures, cancellations, and completions publish `task.failed`, `task.cancelled`, and `task.completed` events, run `on_final_failure` hooks and `error_sanitizer`, reschedule recurring tasks, honor `retry_backoff`, and dispatch retries immediately when `schedules_on_enqueue=True` ([#247](https://github.com/cofin/litestar-queues/issues/247)). See [Google Cloud Run Jobs](execution/cloud-run.md).

## 0.19.0 - 2026-12-22

**Changed:**

- Add `acknowledge` and `modify_ack_deadline` to the `PubSubSubscriberClient` protocol so `PubSubExecutionBackend.run_consumer` can send unary control RPCs during shutdown drain. Custom injected subscriber implementations must provide both methods; Google's `SubscriberAsyncClient` already does. See [Google Cloud Pub/Sub](execution/pubsub.md).

**Fixed:**

- Handle early scheduled deliveries in `build_cloud_tasks_route` instead of acknowledging and dropping them with HTTP 204 ([#241](https://github.com/cofin/litestar-queues/issues/241)). After `TaskExitCode.CLAIM_LOST`, matching deliveries due within 0.5 seconds (capped at half of `CloudTasksExecutionConfig.response_margin`) wait once and retry `consume_one` inline. Remaining matching `pending` or `scheduled` records that are due or within 5 seconds of `scheduled_at` return HTTP 503, while far-future, expired undispatched, non-Cloud-Tasks, and mismatched `X-CloudTasks-TaskName` deliveries return HTTP 204. `consume_one` also skips emitting `task.claim_lost` for missed claims that stay on the same eligible unclaimed attempt within 5 seconds of `scheduled_at`. See [Google Cloud Tasks](execution/cloud-tasks.md).
- Flush buffered and drain-time Pub/Sub ack, nack, and deadline-extension updates through unary `acknowledge` and `modify_ack_deadline` RPCs when `PubSubExecutionBackend.run_consumer` is cancelled or its stream exits ([#242](https://github.com/cofin/litestar-queues/issues/242)). The consumer also drains active deliveries on EOF or stream errors, nacks unstarted deliveries, stops deadline-extension tasks before sending a nack, and cancels active deliveries immediately if a second cancellation interrupts the initial flush. See [Google Cloud Pub/Sub](execution/pubsub.md).
- Serialize connection setup, channel creation, queue declaration, and shutdown on each `RabbitMQExecutionBackend` instance. Concurrent `dispatch` and `run_consumer` calls share one connection and one publisher channel instead of leaking a duplicate connection. Serializing declarations also stops a second concurrent quorum-queue declaration from returning before RabbitMQ starts the Ra leader, which closed the consumer connection with AMQP 541 `noproc`. See [RabbitMQ 4.3+ Execution](execution/rabbitmq.md).

## 0.18.0 - 2026-12-20

**Added:**

- Default worker placement on `QueueConfig` when `worker` is omitted. It selects `external` for `immediate` and self-scheduling execution backends, `asgi` for `memory`, and `server` otherwise, while explicit `worker=` values keep all existing checks. See [Workers & Placements](learn/workers.md).
- `QueueConfig.provide_service` opens and closes a `QueueService` as an async context manager and restores the previous default service on exit. See [Plugin & Service Configuration](learn/configuration.md).
- `QueueEventsConfig(channels=False)` skips auto-attaching the application's `ChannelsPlugin` when only custom delivery sinks are configured. See [Task Events Overview](events/index.md).
- `QueueMaintenanceConfig.from_cloud_tasks` copies route mounting, OIDC settings, and route metadata from a `CloudTasksExecutionConfig` without repeating them. See [Bounded Queue Maintenance](execution/maintenance.md).
- `SQLSpecBackendConfig.queue_store_class` and `SQLSpecBackendConfig.native_uuid_id` support custom queue stores and native `UUID` task ID columns on supported dialects (PostgreSQL, CockroachDB, DuckDB, SQL Server, and SQLite; rejected on MySQL, Oracle, Spanner, and `arrow_odbc`). `SQLSpecBackendConfig` also inherits `EventHistoryConfig.extra_columns` when its own tuple is empty, and raises `QueueConfigurationError` when both are set and differ. See [SQLSpec Backend](backends/sqlspec.md).
- `TaskDependencyGroup` combines multiple task dependency providers and resolvers with reverse-order teardown, and `DishkaTaskDependencyProvider` now supplies `QueuedTaskRecord` and `TaskExecutionContext` in each child scope's context mapping. See [Task Dependency Injection](learn/dependency-injection.md).
- Opt-in `decode_arguments` on `QueueConfig` and `@task` converts stored JSON arguments into annotated types such as `UUID`, `Enum`, and `msgspec.Struct` before execution, raising `NonRetryableError` on conversion failure. See [Task Options & Uniqueness](learn/task-options.md).
- Generic `TaskResult[T]` (defaulting to `Any`), typed `Task.enqueue` return handles, `TaskResult.is_terminal`, `TaskResult.result_as`, and `TaskResult.cancel`. See [Task Results](learn/results.md).
- Keyword `@task(name=...)`, wrapper metadata copied onto `Task`, `RetryBackoff.jitter`, `@task(non_retryable=...)`, and `actor`, `scheduled_at`, `expires_at`, `metadata`, and `service` options on `Task.using`. `Task.enqueue` now routes keyword arguments declared on the task signature to the task payload while keeping undeclared enqueue options working. See [Task Options & Uniqueness](learn/task-options.md) and [Failures, Retries & Cancellation](learn/failures-and-cancellation.md).
- `QueueService.enqueue_many`, `QueueService.get_task_by_key`, and the `execution_backends` parameter on `QueueService` for injecting additional execution backend instances. See [Defining & Enqueuing Tasks](learn/tasks.md).
- Standalone `python -m litestar_queues.consumer` entrypoint (`--task-id`, `--config-factory`, `--task-modules`) without requiring Click, plus `litestar queues run-task` fallback to a loaded Litestar app when no config factory is set. See [Google Cloud Run Jobs](execution/cloud-run.md) and [CLI](execution/cli.md).
- SSE `Last-Event-ID` reconnect replay from `QueueEventLog` or Channels history up to `replay_limit`, proceeding straight to live events when the ID is absent or evicted. See [Realtime Streams (SSE & WebSocket)](events/streams.md).
- Package-root exports for `TASK_ID_ENV`, `CONFIG_FACTORY_ENV`, `TaskDependencyGroup`, `QueueWarning`, `QueueEventBufferFull`, `StaleFailureHandler`, and `clear_task_registry`.

**Changed:**

- Require `typing_extensions>=4.12.0` for PEP 696 default type parameters, and raise the `advanced-alchemy` optional extra floor to `advanced-alchemy>=1.13.0rc1`.
- Upgrade locked dependencies and pre-commit hooks, including `sqlspec` 0.76.2, `zensical` 0.1.6 ([#219](https://github.com/cofin/litestar-queues/pull/219)), `asyncmy` 0.3.0, `aio-pika` 10.2.4, `psycopg` 3.3.10, and `ruff` 0.17.7. Also upgrade `pytest-databases` to 0.22.0, `pytest-xdist` to 3.9.0, and `litestar-vite` and the shared HTMX example `litestar-vite-plugin` to 0.36.2.
- Switch `QueueTaskModelMixin.dispatch_checked_at` and `QueueMaintenanceModelMixin.expires_at` to `DateTimeUTC(fsp=6)` so maintenance leases keep microsecond precision on MySQL, MariaDB, and Oracle. See [Advanced Alchemy Backend](backends/advanced-alchemy.md).
- Remove `close()` from the `CloudTasksClient`, `PubSubPublisherClient`, and `PubSubSubscriberClient` protocols so injected client protocols match `CloudRunJobsClient` and `CloudRunExecutionsClient`. Backend-owned Google Cloud clients close through async context exit, and injected clients stay open.
- `CloudRunExecutionConfig` now raises `QueueConfigurationError` for blank `project_id` or `region`, non-integer, boolean, or non-positive `timeout`, and `QUEUES_TASK_ID` in `extra_env`. `CloudTasksExecutionConfig` and `QueueMaintenanceConfig` reject route paths with a scheme or host, and `CloudTasksExecutionConfig` rejects a blank `audience`.
- `QueueService.enqueue` and `Task.using` now raise `ValueError` when both `scheduled_at` and `run_after` (or both `expires_at` and `expires_in`) are passed. Task timeouts reject booleans, and `WorkerConfig` rejects booleans and floats on positive integer fields.
- `ObservabilityConfig.metric_prefix` replaces the leading namespace root instead of prefixing it twice.
- `Worker` skips external reconciliation and its maintenance lock when no configured execution backend is external.
- `RedisQueueBackend` and `ValkeyQueueBackend` now encode and decode JSON with `msgspec` and Litestar's default serializer, supporting types such as `UUID`, `Decimal`, and `Path`, and emitting RFC 3339 timestamps for embedded `datetime` values.
- `SQLSpecQueueBackend` no longer closes `sqlspec_config` or `heartbeat_pool_config` pools that were already open before `open()`.
- `BaseQueueBackend.acquire_maintenance` now returns `True` and extends the lease deadline across all backends when reacquired with the holding token.
- `QueuePlugin` now points its unauthenticated event-stream warning at `docs/events/streams.md` and emits `QueueWarning` for missing-maintenance warnings.
- `QueueConfig.task_modules` and `load_task_modules` accept any `Sequence[str]` (rejecting bare `str` or `bytes`), and `non_retryable` and `job_cancelled` return `NoReturn`.
- Keep `opentelemetry`, `prometheus_client`, `sqlspec`, and Cloud Tasks modules unloaded until used, and run Redis and Valkey Lua scripts with `EVALSHA` and chunked `get_tasks` across backends.

**Fixed:**

- Close backend-owned Google Cloud async clients via `__aexit__` in `CloudTasksExecutionBackend`, `CloudRunExecutionBackend`, and `PubSubExecutionBackend`, fixing `AttributeError` on `google-cloud-tasks` 2.26.0 shutdown ([#221](https://github.com/cofin/litestar-queues/issues/221)).
- Resolve `"UTC"` and `"Etc/UTC"` schedules directly to `datetime.UTC` without requiring a system time zone database, and raise a clear `ValueError` mentioning `tzdata` when another time zone is requested without one ([#220](https://github.com/cofin/litestar-queues/issues/220)).
- Accept `JUL` and `WED` in cron expressions, evaluate both folds across DST fall-back transitions, and clear stale schedule registrations when a task is re-registered without a schedule.
- Isolate teardown errors and preserve injected clients across `QueueService`, `SqsExecutionBackend`, `RabbitMQExecutionBackend`, `KafkaExecutionBackend`, and `SQLSpecQueueEventSink`. Allow broker config resolvers and `litestar queues run-consumer --backend` to select secondary entries in `QueueConfig.execution_backends`.
- Filter broker `repair()` candidates by `execution_backend`, probe the current `execution_ref` and detect `code=404` errors in `CloudRunExecutionBackend`, cancel orphaned Cloud Run executions when finalization fails, repair lost deferred Cloud Tasks wakeups, and clear wakeup references on expired Cloud Run deliveries.
- Cache Google OIDC certificates with `Cache-Control` TTL and single-refresh key rotation, match the `Bearer` scheme case-insensitively, require `email_verified is True`, and return HTTP 503 when Cloud Tasks delivery lookup fails or hits a running `CLAIM_LOST` row.
- Mark the maintenance `stale` phase `"partial"` when repair reaches its limit, and open `QueueService` inside `QueuePlugin.open_worker_service` for `run-consumer` and `run-maintenance`.
- Honor empty `env={}` in `run_task`, catch heartbeat errors, cancel running tasks on unwind, and redispatch sibling requeued IDs during inline stale recovery in `consumer.py`. Cancel all waiter tasks in `Worker`, always unregister and notify on lost heartbeats in `WorkerHeartbeatManager`, and replace the supervisor's 20 Hz stop-event poll with a blocking thread bridge.
- Return fresh records in `immediate` mode, seal `kwargs` before reserving `forever` identities, and isolate per-record `payload_protector` unseal failures and expired-event publish errors in `QueueService`. Pass `queue` and seal empty `kwargs` on scheduled occurrences, rotate `reassert_schedules` when bounded, strip per-attempt metadata on reschedule, and reschedule recurring tasks after `NonRetryableError`. Check task state and retry count before calling external cancellation in `cancel_task`.
- Prevent `QueuePlugin` from starting a registered `ChannelsPlugin` twice in standalone workers, skip schedule initialization in ASGI workers under `placement="server"`, restore the prior default service on shutdown, and release auto-bound Dishka containers after the last service closes.
- Fix `InMemoryQueueBackend` thread-lock coverage and `EphemeralQueueBackend` `queue_limits` recursion, `requeued_task_ids` reporting, cursor-chunked filtering, and `actor` preservation in `EphemeralQueueEventLog`. Enforce duplicate `event_id` immutability across memory and ephemeral event logs.
- Fix Redis and Valkey scheduled-dispatch reservation scoring, `clear_execution_ref` index updates, overdue and `due_limit` handling in claims, retry-budget clamping and `scheduled_at` retention on `fail_task`, `expires_score` restoration in `rebuild_maintenance_indexes`, partial `NOSCRIPT` pipeline retries, and empty-array preservation during heartbeat metadata merges.
- Fix SQLSpec transaction rollback on `BaseException`, SQL-fenced `null_heartbeats`, advisory-lock release and close handling, and single-row stream closing. Fix Oracle claim filtering and UTF-8 error truncation, PostgreSQL `interruptions` parsing and mixed-case table-name consistency, DuckDB heartbeat CTE aggregation, `asyncpg` and Spanner event-log `detail` encoding, and SQL-pushed `cleanup_events` and `summarize_stages`.
- Fix Advanced Alchemy `cleanup_events` on empty `exclude` queries, `touch_heartbeats` partial-row reporting, `expire_overdue` chunking, `engine_instance` notification URLs and SQLAlchemy-only `connect_args` filtering, `summarize_stages` tie-breaking, and `extra` event-log filtering.
- Populate `actor` on persisted event history records, treat `task.expired` as a terminal lifecycle event, close SSE subscriptions on `on_connect` failure, and enter `ChannelsPlugin` lifecycle in `create_event_producer`. Prevent `LiveEventBuffer` races on `stop()`, keep oversized empty event batches intact, guard `ObservabilityConfig` collector caches with locks, and switch the four SQLSpec and Advanced Alchemy HTMX realtime examples to `placement="asgi"`.

## 0.17.0 - 2026-12-12

**Added:**

- AsyncAPI metadata support for live event streams via lazy `ASYNCAPI_INSTALLED` and `asyncapi_message` helpers on `litestar_queues.typing` decorating all five WebSocket and five SSE stream handlers, along with explicit `ServerSentEvent` return annotations on SSE handlers ([#214](https://github.com/cofin/litestar-queues/issues/214)). See [Realtime Streams (SSE & WebSocket)](events/streams.md).
- PostgreSQL advisory-lock maintenance coordination via `SQLSpecBackendConfig.maintenance_coordination="advisory_lock"` (`asyncpg`, `psycopg`, `psqlpy`), skipping `queue_maintenance` DDL across `create_schema()` and schema migrations ([#215](https://github.com/cofin/litestar-queues/issues/215)). See [SQLSpec Backend](backends/sqlspec.md).
- Cloud Tasks overflow routing via `CloudTasksExecutionConfig.overflow_execution_backend` and `overflow_profiles`, plus Cloud Run deferred scheduling via `CloudRunExecutionConfig.deferred_scheduler="cloudtasks"` and `CloudTasksExecutionBackend.schedule_deferred_wakeup` ([#216](https://github.com/cofin/litestar-queues/issues/216)). See [Google Cloud Tasks](execution/cloud-tasks.md) and [Google Cloud Run Jobs](execution/cloud-run.md).
- Permanent failure callbacks via `Task.on_final_failure` (`FinalFailureHandler`), dedicated-thread heartbeats via `WorkerConfig.threaded_heartbeat`, `BaseQueueBackend.open_threaded_heartbeater`, and `SQLSpecBackendConfig.heartbeat_pool_config`, resident-only recurring schedules via `ScheduleConfig.resident_only`, and at-rest payload sealing via `TaskPayloadProtector` and `QueueConfig.payload_protector` ([#217](https://github.com/cofin/litestar-queues/issues/217)). See [Failures, Retries & Cancellation](learn/failures-and-cancellation.md), [Recurring Schedules](learn/schedules.md), [Workers & Placements](learn/workers.md), and [Plugin & Service Configuration](learn/configuration.md).
- Automatic Dishka container binding on `QueuePlugin` startup and shutdown via `DishkaTaskDependencyProvider.bind_app_state` and `unbind_app_state` so apps configured with `setup_dishka(container, app)` can pass `DishkaTaskDependencyProvider()` without manual post-init binding. See [Task Dependency Injection](learn/dependency-injection.md).
- `CloudTasksExecutionConfig.opt` and `QueueMaintenanceConfig.opt` accepting optional Litestar route-handler metadata merged over default `{"exclude_from_csrf": True, "exclude_from_auth": True}`. See [Google Cloud Tasks](execution/cloud-tasks.md) and [Bounded Queue Maintenance](execution/maintenance.md).

## 0.16.2 - 2026-12-08

**Changed:**

- Require `litestar>=2.25.0` and annotate the Cloud Tasks delivery payload in `build_cloud_tasks_route()` with `JSONBody[CloudTasksDelivery]`.

**Fixed:**

- Remove Litestar 2.25 implicit-parameter deprecation warnings in the background-response documentation (`FromQuery`) and server-worker test app (`FromPath`), and update `QueuePlugin` CLI plugin checks to use concrete `CLIPlugin` instead of `CLIPluginProtocol`.

## 0.16.1 - 2026-12-08

**Changed:**

- Reuse `dishka.integrations.base.default_parse_dependency` in `DishkaTaskDependencyProvider` so standard and deprecated Dishka parameter markers match Dishka's own handlers ([#208](https://github.com/cofin/litestar-queues/pull/208)).
- Defer `QueueService._task_payload_signature()` construction inside `QueueService._resolve_identity()` to the `unique_by="arguments"` path ([#208](https://github.com/cofin/litestar-queues/pull/208)).
- Bump GitHub Actions workflow dependencies (`astral-sh/setup-uv` and `amannn/action-semantic-pull-request`) ([#198](https://github.com/cofin/litestar-queues/pull/198)).

**Fixed:**

- Keep a `ChannelsBackend` wrapped by a registered `ChannelsPlugin` owned by Litestar in `QueuePlugin`, preventing duplicate `on_startup()` / `on_shutdown()` calls and validating plugin shutdown order for wrapped backends under `placement="asgi"` ([#208](https://github.com/cofin/litestar-queues/pull/208)).
- Reject unwrapped `MemoryChannelsBackend` instances passed to `QueueEventsConfig.channels` under `placement="server"` ([#208](https://github.com/cofin/litestar-queues/pull/208)).
- Publish `observability_runtime` to `app.state` only after `QueueService.open()` completes, and harden `QueuePlugin._close_lifespan_resources()` to clear plugin references upfront, cancel `_worker_task` if `Worker.stop()` raises, close `QueueService`, and reset the default service only when it still matches the closing instance ([#208](https://github.com/cofin/litestar-queues/pull/208)).
- Resolve quoted inner forward references (such as `FromDishka["Service"]` and `FromDishka[list["Service"]]`) and class-callable `__init__` globals in `DishkaTaskDependencyProvider` while skipping `Literal[...]` string values ([#208](https://github.com/cofin/litestar-queues/pull/208)).
- Preserve explicit positional `QueueService.enqueue()` arguments over `task_dependency_resolver` and `task_dependency_provider` keys in `Task.execute_record()`, keep `_task_context` authoritative over positional collisions, and reject explicit `enqueue()` kwargs only for parameters declared by `dependency_parameter_names(task)` ([#208](https://github.com/cofin/litestar-queues/pull/208)).

## 0.16.0 - 2026-12-06

**Added:**

- The optional `litestar-queues[dishka]` extra adds `DishkaTaskDependencyProvider`, which resolves `FromDishka` parameters in a fresh scope per attempt and excludes them from stored arguments and argument-based uniqueness. `QueueServiceProvider` exposes the running queue service and event producer to Dishka in HTTP requests and workers. See [Task Dependency Injection](learn/dependency-injection.md) and [#204](https://github.com/cofin/litestar-queues/pull/204).

## 0.15.1 - 2026-11-28

**Fixed:**

- `QueuePlugin` now starts and stops explicitly configured Channels backends and unregistered Channels plugins, so live event delivery can publish through them. See [Event Streams](events/streams.md) and [#201](https://github.com/cofin/litestar-queues/pull/201).

## 0.15.0 - 2026-11-18

**Added:**

- Paginated multi-status task listing across all storage backends via `TaskListPage`, `QueueService.list_tasks`, `BaseQueueBackend.list_tasks`, and `litestar queues list` (`list_command`, exported from `litestar_queues.cli`), supporting multi-status, queue, task-name, and key filters with deterministic `(created_at DESC, id DESC)` ordering, companion `created` and `list` secondary indexes across relational and ephemeral stores, and live-hash `HMGET` filtering on `RedisQueueBackend` and `ValkeyQueueBackend` (`RedisQueueBackend.rebuild_maintenance_indexes()` repairs secondary indexes offline for pre-0.15.0 deployments) ([#191](https://github.com/cofin/litestar-queues/issues/191), [#193](https://github.com/cofin/litestar-queues/pull/193)). See [Task Results](learn/results.md) and [CLI Reference](reference/cli.md).
- Additive SQLSpec schema reconciliation via `SQLSpecBackendConfig.migration_mode`, `SQLSpecMigrationMode`, `configure_queue_migration_extension(..., migration_mode=...)`, and `litestar_queues.backends.sqlspec.migrations.reconcile` (`reconcile`, `downgrade`, `down`), reconciling queue, event-history, maintenance, and forever-reservation tables, companion indexes, Postgres autovacuum options, and CockroachDB `terminal_ttl` storage options on `sqlspec>=0.72.0` (`sqlspec db upgrade` and `SQLSpecQueueBackend.create_schema()`) while retaining `migration_mode="versioned"` for `0001_create_queue_tasks` ([#192](https://github.com/cofin/litestar-queues/issues/192), [#193](https://github.com/cofin/litestar-queues/pull/193)). See [SQLSpec Backend](backends/sqlspec.md).
- Upfront SQLSpec pool validation via `validate_queue_sqlspec_config`, rejecting read-replica (`is_replica=True`) and `driver_features["tenant_strategy"]` configurations across `SQLSpecBackendConfig`, `SQLSpecQueueBackend`, and schema reconciliation ([#192](https://github.com/cofin/litestar-queues/issues/192), [#193](https://github.com/cofin/litestar-queues/pull/193)).

**Changed:**

- **Breaking:** `SQLSpecBackendConfig.migration_mode` and `configure_queue_migration_extension` default to `"reconcile"` and require `sqlspec>=0.72.2`; the `advanced-alchemy` optional extra requires `advanced-alchemy>=1.13.0b2` and `sqlalchemy>=2.0.41` with SQLAlchemy 2.1 support ([#192](https://github.com/cofin/litestar-queues/issues/192), [#193](https://github.com/cofin/litestar-queues/pull/193)). See [SQLSpec Backend](backends/sqlspec.md) and [Advanced Alchemy Backend](backends/advanced-alchemy.md).

**Fixed:**

- Truncated Oracle index names in `OracledbQueueStore` append a deterministic SHA-256 suffix within Oracle's 30-character identifier limit so long table names do not collide across schema-scoped index namespaces ([#193](https://github.com/cofin/litestar-queues/pull/193)).
- `AsyncpgQueueStore` and `CockroachAsyncpgQueueStore` serialize native `JSONB` payloads as UTF-8 JSON bytes for `sqlspec>=0.72.0` binary JSON codecs without double-encoding array, scalar string, or `null` values ([#193](https://github.com/cofin/litestar-queues/pull/193)).

## 0.14.0 - 2026-11-03

**Added:**

- Native terminal task TTL (`RedisBackendConfig.terminal_ttl` and `ValkeyBackendConfig.terminal_ttl`) for Redis and Valkey backends, applying `PEXPIRE` atomically when tasks enter a terminal state (`completed`, `failed`, `cancelled`, or `expired`) while opportunistically pruning secondary index memberships (`:tasks`, `:status:*`, `:keys`, `:maintenance:terminal`, and `:queues`) as hashes expire ([#187](https://github.com/cofin/litestar-queues/pull/187)). See [Redis & Valkey Backends](backends/redis-valkey.md).
- Native SQL row-level terminal TTL (`SQLSpecBackendConfig.terminal_ttl`) in the packaged `0001_create_queue_tasks` migration and `create_schema()` DDL for databases that support filtered row expiration: CockroachDB `ttl_expiration_expression` over `completed_at` and terminal `status` values, and Google Cloud Spanner `ROW DELETION POLICY (OLDER_THAN(completed_at, INTERVAL <N> DAY))` ([#187](https://github.com/cofin/litestar-queues/pull/187)). See [SQLSpec Backend](backends/sqlspec.md).
- In-worker periodic terminal record cleanup via `WorkerConfig.terminal_retention` (inheriting the queue backend's `terminal_ttl` when left as `None`) and `WorkerConfig.terminal_check_interval`, running a lock-coordinated `backend.cleanup_terminal()` sweep inside the worker loop ([#187](https://github.com/cofin/litestar-queues/pull/187)). See [Workers & Placements](learn/workers.md) and [Bounded Maintenance](execution/maintenance.md).
- Third-party SQLSpec database adapter configuration support outside the `sqlspec.adapters` package, resolving adapter names and queue stores through an explicit `adapter_name: ClassVar[str]` or `queue_store_class: ClassVar[type[SQLSpecQueueStore]]` attribute before falling back to module MRO inspection ([#186](https://github.com/cofin/litestar-queues/issues/186), [#187](https://github.com/cofin/litestar-queues/pull/187)).
- Custom events queue store resolution for durable worker wakeups via an explicit `events_store_class: ClassVar[type[BaseEventQueueStore]]` attribute on SQLSpec configurations before falling back to upstream `sqlspec.utils.adapters.resolve_extension_store_class` or adapter package inspection ([#186](https://github.com/cofin/litestar-queues/issues/186), [#187](https://github.com/cofin/litestar-queues/pull/187)).

**Changed:**

- **Breaking:** Increased the minimum supported Python version from 3.10 to 3.11 (`requires-python = ">=3.11"`), added Python 3.15 support, and removed Python 3.10 compatibility shims ([#187](https://github.com/cofin/litestar-queues/pull/187)).

## 0.13.0 - 2026-11-03

**Added:**

- Multi-backend execution routing via `QueueConfig.execution_backends` and `QueueService.execution_backends`, allowing tasks to declare `@task(execution_backend="cloudrun")` or `queue_service.enqueue(..., execution_backend="cloudrun")` alongside a default execution backend ([#175](https://github.com/cofin/litestar-queues/issues/175), [#185](https://github.com/cofin/litestar-queues/pull/185)). See [Google Cloud Run Jobs](execution/cloud-run.md) and [Google Cloud Tasks](execution/cloud-tasks.md).
- On-enqueue Cloud Run Jobs execution via `CloudRunExecutionBackend` (`CloudRunExecutionConfig.schedules_on_enqueue`) and single-task execution via `litestar queues run-task --task-id <uuid>`, `QUEUES_TASK_ID`, or `LITESTAR_QUEUES_TASK_ID` ([#176](https://github.com/cofin/litestar-queues/issues/176), [#185](https://github.com/cofin/litestar-queues/pull/185)). See [Google Cloud Run Jobs](execution/cloud-run.md).
- `CloudTasksOIDCGuard`, `CloudTasksExecutionConfig.mount_route`, and `CloudTasksExecutionConfig.opt` for custom route mounting, middleware exclusion, and Google OIDC token verification on Cloud Tasks push callbacks ([#177](https://github.com/cofin/litestar-queues/issues/177), [#185](https://github.com/cofin/litestar-queues/pull/185)). See [Google Cloud Tasks](execution/cloud-tasks.md).
- `QueueMaintenanceConfig(mount_route=True, route_path=..., guards=...)` to mount a guarded HTTP maintenance endpoint (`POST /_litestar-queues/maintenance`) for Cloud Scheduler and scale-to-zero deployments, plus `"expire"` and `"schedules"` maintenance phases ([#172](https://github.com/cofin/litestar-queues/issues/172), [#173](https://github.com/cofin/litestar-queues/issues/173), [#174](https://github.com/cofin/litestar-queues/issues/174), [#185](https://github.com/cofin/litestar-queues/pull/185)). See [Bounded Maintenance](execution/maintenance.md).
- `EventStreamConfig(max_stream_duration=..., retry_ms=...)` for planned SSE and WebSocket stream rollover ahead of serverless request timeouts, closing streams cleanly before proxy deadlines and emitting SSE `retry:` frames so clients reconnect with `Last-Event-ID` ([#179](https://github.com/cofin/litestar-queues/issues/179), [#185](https://github.com/cofin/litestar-queues/pull/185)). See [Realtime Streams (SSE & WebSocket)](events/streams.md).
- Public `litestar_queues.cli` facade exporting `queues_group`, `register`, `run_command`, `run_consumer_command`, `run_task_command`, `run_maintenance_command`, `status_command`, and `scheduler_health_command` ([#185](https://github.com/cofin/litestar-queues/pull/185)). See [CLI Reference](reference/cli.md).
- `WorkerConfig.run_app_lifespan` to enter `async with app.lifespan():` inside standalone `Worker` and `litestar queues` CLI invocations (`run`, `run-consumer`, `run-task`, and `run-maintenance`) when no ASGI server manages the application lifespan ([#184](https://github.com/cofin/litestar-queues/issues/184), [#185](https://github.com/cofin/litestar-queues/pull/185)). See [Workers & Placements](learn/workers.md).
- Scale-to-zero connection pool sizing guidance for Cloud Run and serverless database deployments ([#178](https://github.com/cofin/litestar-queues/issues/178), [#185](https://github.com/cofin/litestar-queues/pull/185)). See [Google Cloud Run Jobs](execution/cloud-run.md).

**Changed:**

- **Breaking:** Calling `publish_task_event`, `publish_task_progress`, or `publish_task_log` when no `TaskExecutionContext` is bound is now a silent no-op (`None`) by default instead of raising `QueueConfigurationError`. Pass `strict=True` to require an active task context ([#185](https://github.com/cofin/litestar-queues/pull/185)). See [Task Events Overview](events/index.md).
- Task dependency resolution filters resolved dependencies against the task function's signature before invocation unless the callable accepts `**kwargs`, allowing global `QueueConfig.task_dependency_provider` scopes to yield shared resources without requiring every task signature to declare them ([#185](https://github.com/cofin/litestar-queues/pull/185)). See [Task Dependency Injection](learn/dependency-injection.md).
- `QueueConfig.initialize_schedules` controls startup schedule seeding, and when `WorkerConfig(placement="external")` is paired with an external execution backend and `maintenance=None`, startup emits a `UserWarning` explaining how to configure `QueueMaintenanceConfig` to advance schedules and recover stale tasks ([#174](https://github.com/cofin/litestar-queues/issues/174), [#185](https://github.com/cofin/litestar-queues/pull/185)).

**Fixed:**

- Cloud Tasks push callback redelivery recovers stale `running` claims whose heartbeat age exceeds `stale_after` before attempting `claim_task()`, and returns HTTP `503 Service Unavailable` when a previous attempt is still actively heartbeating so Cloud Tasks retries according to queue backoff ([#170](https://github.com/cofin/litestar-queues/issues/170), [#185](https://github.com/cofin/litestar-queues/pull/185)). See [Google Cloud Tasks](execution/cloud-tasks.md).
- When a task executed by an on-enqueue push backend (`CloudTasksExecutionBackend` or `CloudRunExecutionBackend` with `schedules_on_enqueue=True`) fails and transitions to `pending` or `scheduled` for retry, the execution backend immediately re-dispatches the follow-up delivery with `scheduled_at=retry_at` and persists the new delivery reference ([#171](https://github.com/cofin/litestar-queues/issues/171), [#185](https://github.com/cofin/litestar-queues/pull/185)).
- SSE and WebSocket event stream unsubscribe cleanup shields asynchronous backend teardown with `anyio.move_on_after(5.0, shield=True)` so client disconnects on Python 3.12+ / Granian do not abort pub/sub channel cleanup ([#180](https://github.com/cofin/litestar-queues/issues/180), [#185](https://github.com/cofin/litestar-queues/pull/185)).

## 0.12.0 - 2026-09-14

**Breaking:**

- The Redis backend now requires `redis>=8.1.0`.
- The SQLSpec backend requires `sqlspec>=0.63.0`.
- The SQLSpec backend consolidates packaged migrations into a single revision (`0001_create_queue_tasks`). Setting `manage_schema=False` registers no migration directory or revisions. See [SQLSpec Backend](backends/sqlspec.md).

**Fixed:**

- SQLSpec duplicate handling preserves uniqueness conflicts while propagating foreign-key, check-constraint, and other unrelated database errors.
- SQLSpec claims use locking capabilities reported by the connected database version. Unsupported servers retain conditional task claims; reopening refreshes capabilities.
- Application-defined SQLSpec config subclasses retain the correct sync or async queue store. PostgreSQL subclass wakeups retain the upstream durable polling fallback; default configs retain native notifications.
- Toggling SQLSpec schema management updates migration registration without losing unrelated extension settings or existing migration records.
- SQLSpec mutation outcomes use the configured driver's rowcount reliability while preserving task ownership checks.
- Synchronous Psycopg mutations that return rows persist before the session closes, including enqueue, batch claims, completion, and retries.
- SQLSpec SQL Server (`pymssql`) stores use native transaction management without skipping explicit transaction blocks.
- SQLSpec PostgreSQL migrations use distinct index names within the server's 63-byte limit for long queue table names.
- SQLSpec wakeup transports validate the presence of the events queue table prior to first use, raising a descriptive `QueueConfigurationError` instead of raw database missing-relation errors.

## 0.11.0 - 2026-09-08

**Changed:**

- **Breaking:** Custom `QueueEventLog` providers must implement `publish_event_after_commit()` and `aclose()`. History strictness is configured via `EventHistoryConfig`. See [Durable Event History](events/history.md).
- Maintenance external phase bounds records examined. Time budget exhaustion or reaching the external scan limit reports partial execution (CLI exit code `2`). See [Bounded Maintenance](execution/maintenance.md).
- Recurring tasks inherit configured retries on startup and succession; persisted occurrences retain their budget and backoff until completion. See [Recurring Schedules](learn/schedules.md).

**Fixed:**

- Cloud Tasks delivery repair selects unexpired pending and scheduled records (including records without delivery references), preserves task identity, and uses bounded fair selection with persisted check timestamps. See [Google Cloud Tasks](execution/cloud-tasks.md).
- DuckDB scheduled-reference reservation handles native CAS transaction conflicts gracefully.
- Sparse event history flushes on timer deadlines, enforces commit-before-live delivery ordering, and bounds failure buffering (`EventHistoryConfig.max_pending`). See [Durable Event History](events/history.md) and [Task Events Overview](events/index.md).
- SQLSpec history pagination totals count all matching records before pagination, including empty pages.
- SQLSpec Arrow ODBC history uses transactional bound inserts.
- External event producers unwind partial startup and attempt all cleanup steps, preserving primary exceptions and cancellation. See [Standalone Events](events/standalone.md).
- Added runnable event history example and aligned documentation with supported public query APIs. See [Durable Event History](events/history.md).

## 0.10.0 - 2026-08-30

**Added:**

- Universal actor attachment: `@task(actor=...)` accepts a `QueueEventActor` or zero-argument resolver, `TaskExecutionContext.actor` provides attempt-scoped defaults, and per-call `actor=` overrides are supported across event publishing helpers. Worker lifecycle events inherit the context actor.
- Backend-neutral event history `extra=` query surface across all backends. **Breaking:** `EventHistoryExtraColumn` and `validate_event_history_extra_columns` moved to `litestar_queues.events`, and extra columns are declared on `EventHistoryConfig` via `extra_columns`. Querying undeclared extra keys raises `QueueConfigurationError`.
- Attempt-scoped task dependency injection via `QueueConfig.task_dependency_provider`, providing an async context manager scope per attempt across all execution outcomes. See [Task Dependency Injection](learn/dependency-injection.md).
- Remote execution cancellation with provider-first ordering: active provider execution (Cloud Run Jobs / Cloud Tasks) is cancelled before writing durable cancellation state. See [Failures, Retries & Cancellation](learn/failures-and-cancellation.md).
- Cross-backend event query protocol (`QueueEventQuery`) supporting multi-field filtering, configurable ordering, and offset pagination.
- Task lifecycle stage summaries (`QueueEventStageSummary` / `summarize_stages`) reporting event counts, duration, and terminal statuses per stage.
- Ordered event retention engine (`QueueEventRetentionRule`) with prioritized rules under a shared deletion budget. See [Durable Event History](events/history.md) and [Bounded Maintenance](execution/maintenance.md).

**Changed:**

- **Breaking:** The SQLSpec `litestar_queues` extension setting for the primary queue table is renamed from `table_name` to `queue_table_name`.

## 0.9.0 - 2026-08-14

**Added:**

- Persisted event dimensions (entity, scope) and context APIs for query and retention rules.
- Apache Kafka is available as an optional execution backend through `litestar-queues[kafka]`. Dispatch publishes only the task UUID, with the attempt fence travelling as a message header, and `litestar queues run-consumer --backend kafka` runs a manual-commit consumer group against the authoritative queue backend. See [Apache Kafka](execution/kafka.md).
- The event subpackage can be adopted on its own by a runtime that has its own task runner and never starts this package's worker. `bind_task_context` and `bind_beat_sink` are public, so module-level publish helpers resolve against a context that external code binds. See [Standalone Events](events/standalone.md).
- The SQLSpec event-history table accepts adopter-defined columns for scoping dimensions the queue does not model, such as a tenant or project ID, with matching filters on `query_events()`. See [Extending Event History](events/history-extending.md).
- Event history stores the event actor and can filter on it. `QueueEventLogRecord` carries `actor_type` and `actor_id`, and `QueueEventLog.query_events()` filters by `actor_id` and `actor_type`. See [Durable Event History](events/history.md).
- Google Cloud Pub/Sub is available as an optional execution backend through `litestar-queues[pubsub]`. Dispatch publishes only the task UUID and an attempt fence; `litestar queues run-consumer --backend pubsub` processes streaming-pull deliveries against the authoritative queue backend. See [Google Cloud Pub/Sub](execution/pubsub.md).
- Shutdown requeue: `WorkerConfig.requeue_on_shutdown` returns an in-flight attempt to `pending` once its coroutine accepts cancellation, with a per-task `@task(requeue_on_shutdown=...)` override, `QueueService.interrupt_task`, and the `task.interrupted` lifecycle event. See [Workers & Placements](learn/workers.md).
- `WorkerConfig.max_interruptions` (default `3`) bounds how many times one attempt may be requeued by shutdown.
- `WorkerConfig.hard_exit_timeout` (default `10.0` seconds, `None` to disable) bounds a forced shutdown.
- `QueueConfig.stale_requeue_priority` chooses the priority recovered work re-enters with: `"preserve"` (the default), an integer ceiling clamp, or a callable mapping the old priority to the new one. See [Workers & Placements](learn/workers.md).
- `WorkerConfig.queue_concurrency` sets per-worker caps for named queues.
- `WorkerConfig.cancellation_poll_interval`: workers reconcile durable `cancelled` state into running executions, so `cancel_task(..., include_running=True)` interrupts a cooperative task on another worker.
- Service-level cancellation, single and bulk, with task name, queue, kwargs, and metadata filters, plus cooperative in-task cancellation checkpoints. See [Failures, Retries & Cancellation](learn/failures-and-cancellation.md).

**Changed:**

- Claim ordering is fair: ready work is ordered by priority, then `queued_at`, then creation time.
- Queue-scoped statistics are enforced filters rather than advisory hints.

## 0.8.0 - 2026-08-03

**Added:**

- Amazon SQS is available as an optional execution backend (`litestar-queues[sqs]`). Configure it with `SqsExecutionConfig` and run long-polling consumers against the persistent queue backend. See [Amazon SQS](execution/sqs.md).
- `litestar queues run-consumer --backend sqs` starts a continuous broker consumer, with `--max-concurrency` and `--drain-timeout` to bound in-flight deliveries and shutdown.
- Every SQS delivery is fenced to the exact persisted retry generation and dispatch attempt through a private message attribute. `consume_one` accepts `expected_retry_count` and `expected_execution_ref` to express the same fence directly.
- SQS reports `litestar_queues.execution` metrics and supports bounded maintenance delivery repair.

**Breaking changes:**

- Queue backends gained `clear_execution_ref` and `replace_execution_ref`, and `claim_task` gained `expected_retry_count` and `expected_execution_ref`.

**Changed:**

- Reduced steady-state pickup latency on Redis, Valkey, and PostgreSQL, and prepared SQLSpec correlation state during service startup.
- Completion subscription registration and shutdown are race-safe.
- The SQLSpec extra requires `sqlspec>=0.58.0`.

## 0.7.0 - 2026-07-28

**Added:**

- Google Cloud Tasks is available as an optional execution backend (`litestar-queues[cloud-tasks]`). Only the record's ID crosses the network—arguments, metadata, and results are re-read from the queue store by the consumer route at `/_litestar-queues/cloud-tasks`. See [Google Cloud Tasks](execution/cloud-tasks.md).
- Queued work can carry a not-started deadline through `expires_in` or `expires_at`, settling in the terminal `expired` state when passed without being claimed.
- `QueueConfig(namespace=...)` isolates Litestar state keys, DI keys, default route prefixes, event channels, maintenance coordination, Redis/Valkey key prefixes, wakeups, and telemetry under a named namespace. See [Multi-Runtime Namespaces](learn/runtime-namespace.md).
- Bounded maintenance repairs deliveries lost by managed transports.
- Managed transports report `litestar_queues.execution.dispatch`, `litestar_queues.execution.delivery`, and `litestar_queues.execution.repair`.

**Breaking changes:**

- Configure streaming through `EventStreamConfig`, which owns the path, transports, guards, channel authorizer, scopes, heartbeat interval, and replay limit.
- Ephemeral storage is no longer restricted by worker placement when an embedder prepares a private database. Process-local `"memory"` storage remains rejected under `placement="server"`.

**Fixed:**

- Fenced worker fleet coordination locks (`acquire_worker_lock`) and external reconciliation interval checks.
- Lazy-loaded queue adapters so applications only import configured extras.
- Durably retired records referencing unregistered tasks and restricted `TaskExitCode.CANCELLED` to records whose durable status is `cancelled`.

## 0.6.0 - 2026-07-25

**Breaking changes:**

- `WorkerConfig.placement` configures which process owns the worker: `"server"` (default) for one worker per `litestar run` invocation, `"asgi"` for one inside each ASGI process, and `"external"` for standalone worker processes.
- `QueueConfig()` defaults to `queue_backend="ephemeral"` instead of `"memory"`.
- Incompatible storage, execution, and placement combinations are rejected at startup with a descriptive `QueueConfigurationError`.

**Added:**

- Added the ephemeral SQLite queue backend (`EphemeralQueueBackend`) built on standard-library `sqlite3` with WAL and `BEGIN IMMEDIATE` transactions.
- Added server-owned worker startup under `placement="server"`.
- Added `sync_to_thread` to `@task` so synchronous `def` tasks run on a bounded thread pool.

**Changed:**

- `litestar queues run` starts standalone workers alongside existing application configurations.
- Default synchronous-task thread-pool size follows process-usable CPU count plus four, capped at 32.
- Consolidated Prometheus counter and duration histogram naming conventions and shared collectors per registry.

## 0.5.0 - 2026-07-23

**Breaking changes:**

- Consolidated event delivery, realtime streams, and event history under `QueueEventsConfig`.
- Consolidated worker startup and runtime settings in `WorkerConfig`.
- Standardized task submission and durable uniqueness under `TaskRequest` and `TaskReservation`, positive `log_success`, and `max_argument_identity_bytes` with `TaskIdentityTooLargeError`.
- Unified worker-wakeup configuration across Redis, Valkey, Advanced Alchemy, and SQLSpec.
- Standardized default relational table names: `queue_task`, `queue_task_event_history`, `queue_task_reservation`, and `queue_maintenance`.

**Added:**

- Added `litestar queues run-task` for single-record external executor dispatch.
- Added task uniqueness policies with argument-based identities, durable forever reservations, and administrative reset support.
- Added bounded maintenance configuration and `litestar queues run-maintenance`.
- Added adaptive worker polling and backend-native worker wakeups.

## 0.4.0 - 2026-07-21

- Reduced queue hot paths, worker wakeup, and status checks to a single database round trip each.
- Added native `claim_many` batching for the memory and SQLSpec backends.
- Added persistent backend-native notification waits across worker poll intervals.

## 0.3.0 - 2026-07-10

- Overhauled queue backends and added Playwright browser end-to-end coverage for the realtime HTMX examples.

## 0.2.0 - 2026-07-08

- Added SQLSpec queue stores for CockroachDB, Spanner, SQL Server, ADBC SQLite, and PyMySQL.
- Added queue observability instrumentation, durable event history, realtime event streams, cooperative task cancellation, Python 3.14 support, and the Cloud Run deployment guide.

## 0.1.0 - 2026-06-29

- Initial release of `litestar-queues` with five queue backends (in-memory, SQLSpec, Advanced Alchemy, Redis, and Valkey) and two execution backends (local and Google Cloud Run Jobs).
