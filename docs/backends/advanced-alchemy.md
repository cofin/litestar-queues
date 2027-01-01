# Advanced Alchemy Storage Backend

The Advanced Alchemy backend ([`SQLAlchemyBackend`](../reference/backends.md#litestar_queues.backends.advanced_alchemy.SQLAlchemyBackend), configured via [`SQLAlchemyBackendConfig`](../reference/backends.md#litestar_queues.backends.advanced_alchemy.SQLAlchemyBackendConfig)) integrates task queues with SQLAlchemy 2.0+ async sessions (`advanced-alchemy>=1.13.0rc1`, `sqlalchemy>=2.0.41`) and Alembic migrations.

## Runnable Example

```python title="docs/examples/backends/advanced_alchemy_custom_models.py"
--8<-- "docs/examples/backends/advanced_alchemy_custom_models.py"
```

## Default Models vs Custom Model Mixins

Out of the box, `SQLAlchemyBackendConfig` uses four package-provided ORM models inheriting from `UUIDAuditBase`:

| Default Model Class | Default Table Name | Composable Mixin Class | Purpose |
| :--- | :--- | :--- | :--- |
| `QueueTaskModel` | `queue_task` | `QueueTaskModelMixin` | Primary task records, arguments, lease timestamps, and retry counters |
| `QueueEventHistoryModel` | `queue_task_event_history` | `QueueEventHistoryModelMixin` | Durable task and worker event history rows |
| `QueueMaintenanceModel` | `queue_maintenance` | `QueueMaintenanceModelMixin` | Distributed maintenance lease coordination rows |
| `QueueTaskReservationModel` | `queue_task_reservation` | `QueueTaskReservationModelMixin` | Permanent `unique_until="forever"` identity reservations |

When your application defines its own declarative base or schema conventions, compose all four mixins into your own model classes and pass them to `SQLAlchemyBackendConfig`. All four model class fields (`model_class`, `event_history_model_class`, `maintenance_model_class`, and `task_reservation_model_class`) are required; passing `None` raises `QueueConfigurationError`.

`QueueTaskModelMixin.dispatch_checked_at` and `QueueMaintenanceModelMixin.expires_at` use Advanced Alchemy's `DateTimeUTC(fsp=6)`. Both columns compile to `DATETIME(6)` on MySQL and MariaDB, `TIMESTAMP WITH TIME ZONE` on PostgreSQL and Oracle, and `DATETIME` on SQLite. Existing MySQL, MariaDB, and Oracle deployments that need sub-second maintenance lease expiry should alter `queue_maintenance.expires_at` to match.

## PostgreSQL Push Worker Wakeups

`worker_wakeups` defaults to `False` on `SQLAlchemyBackendConfig`. When running on PostgreSQL with `postgresql+asyncpg` or `postgresql+psycopg`, set `worker_wakeups=True` to use native PostgreSQL `LISTEN` / `NOTIFY` for worker wakeups:

```python
from advanced_alchemy.config.asyncio import SQLAlchemyAsyncConfig
from litestar_queues.backends.advanced_alchemy import SQLAlchemyBackendConfig

alchemy_config = SQLAlchemyAsyncConfig(
    connection_string="postgresql+asyncpg://app:secret@db.internal:5432/app",
)

backend_config = SQLAlchemyBackendConfig(
    sqlalchemy_config=alchemy_config,
    worker_wakeups=True,
    wakeup_channel="billing_queue_wakeups",
)
```

These notifications cover worker wakeups only (`postgres-listen-notify`); `TaskResult.wait()` and running-task cancellation continue to poll. If `sqlalchemy_config.connection_string` is omitted, `SQLAlchemyBackend` derives the listener URL from `sqlalchemy_config.engine_instance.url`. Before opening the dedicated listener connection, it strips SQLAlchemy-only `connect_args` such as `async_creator_fn`, `prepared_statement_cache_size`, and `prepared_statement_name_func` (plus `dsn` on `asyncpg` and `conninfo` on `psycopg`).

Due rows are checked only when the listener opens or reconnects. Tasks written outside `QueueService` or `SQLAlchemyBackend` (for example through the service class in your own transaction) send no wakeup and are picked up by polling within `poll_backoff_max`.

Non-PostgreSQL SQLAlchemy drivers automatically fall back to adaptive interval polling.

## Isolating Heartbeats with heartbeat_session_maker

To prevent bulk worker heartbeat updates from competing with application session checkout limits under burst load, supply a dedicated `async_sessionmaker[AsyncSession]` bound to a small engine pool via `SQLAlchemyBackendConfig.heartbeat_session_maker`:

```python
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from litestar_queues.backends.advanced_alchemy import SQLAlchemyBackendConfig

heartbeat_engine = create_async_engine(
    "postgresql+asyncpg://app:secret@db.internal:5432/app",
    pool_size=2,
    max_overflow=0,
)
heartbeat_sessions = async_sessionmaker(heartbeat_engine, expire_on_commit=False)

backend_config = SQLAlchemyBackendConfig(
    sqlalchemy_config=alchemy_config,
    heartbeat_session_maker=heartbeat_sessions,
)
```

## Schema Indexes for Custom Alembic Migrations

This package ships no Alembic migrations. Generate and apply migrations with Alembic after importing either `litestar_queues.backends.advanced_alchemy.models` or your custom mixin-based models so autogenerate detects all four tables:

- In a Litestar app: `litestar database make-migrations -m "Add queue tables"`, then `litestar database upgrade`.
- Standalone: `alchemy --config <path.to.config> make-migrations`, then `alchemy --config <path.to.config> upgrade`.

When generating Alembic migrations for custom models composed with the Advanced Alchemy mixins, ensure your migration includes:

1. The `dispatch_checked_at` nullable timezone-aware timestamp column and the composite `ix_<table_name>_dispatch_repair` index on `(execution_backend, status, dispatch_checked_at, created_at, id)` on your `QueueTaskModelMixin` table for external dispatch repair scans.
2. The `queue_task_reservation` table (`QueueTaskReservationModelMixin`) with `id`, unique `identity_key`, `task_id`, `task_name`, and `created_at` columns when tasks use `unique_until="forever"`.
3. The two `QueueTaskModelMixin` task-listing indexes used by `QueueService.list_tasks`: `ix_<table_name>_created` on `(created_at, id)` and `ix_<table_name>_list` on `(status, queue, created_at, id)` (with MySQL prefix lengths `status: 32` and `queue: 191`).
