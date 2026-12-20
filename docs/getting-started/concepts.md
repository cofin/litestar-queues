# Core Mental Model

`litestar-queues` separates **authoritative task storage**, **worker wakeups**, **execution dispatch**, and **realtime task events**. Each layer has one job so retries, cancellations, and distributed workers stay predictable.

--8<-- "tools/docs/includes/diagram-storage-vs-execution.html"

## Key Architectural Primitives

### Task and Record

A function decorated with `@task` becomes a `Task`. Calling `await queue_service.enqueue(my_task, *args, **kwargs)` persists a `QueuedTaskRecord` holding status, serialized arguments, priority, retry counters, lease timestamps, and result or error metadata.

### Queue Backend (Authoritative Source of Truth)

The **queue backend** (`BaseQueueBackend`) is the single **source of truth** for task state, arguments, uniqueness reservations (`TaskReservation`), fenced leases (`expected_retry_count`, `expected_execution_ref`), and results:

- **`EphemeralQueueBackend`** (`queue_backend="ephemeral"`, default): Zero-config temporary WAL SQLite database shared across local web and CLI-supervised worker processes.
- **`InMemoryQueueBackend`** (`queue_backend="memory"`): Fast, single-process memory backend for unit tests and `placement="asgi"`.
- **`SQLSpecQueueBackend`** (`SQLSpecBackendConfig`): Production SQL storage for SQLite (including `adbc`), PostgreSQL, CockroachDB, MySQL, MariaDB, Oracle, SQL Server, DuckDB, and Spanner, plus third-party SQLSpec adapters.
- **`SQLAlchemyBackend`** (`SQLAlchemyBackendConfig`): Production SQLAlchemy 2.0 async storage integrated with Advanced Alchemy.
- **`RedisQueueBackend` and `ValkeyQueueBackend`**: Single-node or replica storage using Lua scripts, Sorted Sets, Hashes, and native key expiration (`terminal_ttl`).

### Execution Backend (ID-Only Dispatch Transport)

The **execution backend** (`BaseExecutionBackend`) controls how task execution starts once a `QueuedTaskRecord` is stored in the queue backend:

- **`LocalExecutionBackend`** (`execution_backend="local"`, default): Workers claim and run tasks directly from the queue backend.
- **`ImmediateExecutionBackend`** (`execution_backend="immediate"`): Runs tasks inline inside `enqueue()` for unit tests without a worker loop.
- **Serverless Push and Batch** (`CloudTasksExecutionConfig`, `CloudRunExecutionConfig`): Dispatches an OIDC-authenticated HTTP webhook (`/_litestar-queues/cloud-tasks`) or starts a one-shot Cloud Run Job container (`litestar queues run-task`).
- **Broker Transports** (`PubSubExecutionConfig`, `SqsExecutionConfig`, `RabbitMQExecutionConfig`, `KafkaExecutionConfig`): Publishes an ID-only message to an external broker consumed by `litestar queues run-consumer`.

!!! important "Wire Contract: ID-Only Execution Envelopes"
    External execution transports never serialize task arguments, metadata, or retry state onto the wire. Every external transport carries only `{"version": 1, "task_id": "<uuid>"}`. The receiving worker, consumer, or webhook claims the authoritative `QueuedTaskRecord` from the queue backend with `expected_retry_count` and `expected_execution_ref` fences.

### Worker Discovery and Placement

A `Worker` claims ready tasks from configured queues, keeps fenced heartbeats with `WorkerHeartbeatManager`, runs the task callable (with dependency injection and `TaskExecutionContext`), and records `completed` or `failed`.

- **Queue Scope**: Leaving `WorkerConfig.queues` empty (`()`) lets the worker claim from every queue. Pass a tuple of queue names to restrict a worker to specific queues.
- **Default Placement**: When `QueueConfig.worker` is omitted, `QueueConfig` selects `"external"` for `"immediate"` and self-scheduling backends (`cloudtasks`, `cloudrun`), `"asgi"` for `queue_backend="memory"`, and `"server"` otherwise.
- **Explicit Placements**: `WorkerConfig(placement="server")` supervises a worker subprocess during `litestar run`. `placement="asgi"` runs the worker inside the ASGI event loop. `placement="external"` disables in-app workers so dedicated `litestar queues run` processes execute tasks.

### Worker Wakeup Hints vs Task Events

`litestar-queues` keeps internal **worker wakeup** signals separate from user-facing **task event** streams:

--8<-- "tools/docs/includes/diagram-wakeup-transports.html"

| Layer | Primitive | Responsibility |
| :--- | :--- | :--- |
| **Queue Backend** | `BaseQueueBackend` | Authoritative source of truth for `QueuedTaskRecord`, fenced claims, heartbeats, schedules, and `TaskReservation`. |
| **Worker Wakeup** | `wakeup_transport` | Low-latency control hint (`notify_queue`, `notify`, `aq`, `txeventq`, `poll_queue`, Redis or Valkey Pub/Sub) telling idle workers to poll right away. Adaptive polling backs every transport, so a dropped hint never loses a task. |
| **Execution Backend** | `BaseExecutionBackend` | Dispatches ID-only `{"version": 1, "task_id": "<uuid>"}` execution triggers to local workers, Cloud Tasks, Cloud Run Jobs, or message brokers. |
| **Task Event** | `QueueEvent` / `QueueEventsConfig` | Structured lifecycle (`enqueued`, `started`, `completed`, `failed`, `retrying`, `cancelled`, `expired`) and in-task (`progress`, `log`, `event`, `beat`) payloads saved to `QueueEventLog` and streamed over SSE or WebSockets. |
