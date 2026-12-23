# Storage Backends

API reference for the authoritative queue storage contract (`BaseQueueBackend`), backend registry helpers, and all built-in storage backend configurations and implementations.

## Backend Registry & Base Contract

::: litestar_queues.backends.get_queue_backend

::: litestar_queues.backends.get_queue_backend_class

::: litestar_queues.backends.list_queue_backends

::: litestar_queues.backends.queue_backend

::: litestar_queues.backends.base.BaseQueueBackend
    options:
      inherited_members: false
      show_source: false
      members:
        - open
        - close
        - enqueue
        - enqueue_many
        - claim_next
        - claim_many
        - claim_task
        - complete_task
        - fail_task
        - cancel_task
        - cancel_tasks
        - expire_overdue
        - requeue_stale_running
        - touch_heartbeats
        - open_threaded_heartbeater
        - cleanup_terminal
        - reset_identity
        - get_task
        - get_tasks
        - list_tasks
        - get_statistics

::: litestar_queues.backends.base.ThreadedHeartbeater
    options:
      inherited_members: false

## SQLSpec Backend

Set `SQLSpecBackendConfig(maintenance_coordination="advisory_lock")` (default `"table"`) on PostgreSQL adapters (`asyncpg`, `psycopg`, `psqlpy`) to replace `queue_maintenance` table rows with session advisory locks and omit `queue_maintenance` DDL across `create_schema()`, schema reconciliation, and `0001_create_queue_tasks`. Other adapters (CockroachDB, SQLite, MySQL, Oracle, Spanner, DuckDB, MSSQL, ADBC, Arrow ODBC) raise `QueueConfigurationError`. All active advisory locks on one `SQLSpecQueueBackend` instance share a single multiplexed session that closes when the last lock releases or expires; size worker pools with `max_size >= 2` and keep the default `"table"` coordination when running behind PgBouncer transaction pooling.

::: litestar_queues.backends.sqlspec.SQLSpecBackendConfig
    options:
      inherited_members: false

::: litestar_queues.backends.sqlspec.SQLSpecWorkerWakeupConfig
    options:
      inherited_members: false

::: litestar_queues.backends.sqlspec.SQLSpecQueueBackend
    options:
      inherited_members: false
      show_source: false
      members:
        - __init__
        - open
        - close
        - create_schema
        - open_threaded_heartbeater

::: litestar_queues.backends.sqlspec.stores.base.SQLSpecQueueStore
    options:
      inherited_members: false
      show_source: false
      members:
        - __init__

::: litestar_queues.backends.sqlspec.stores.factory.create_queue_store

::: litestar_queues.backends.sqlspec.configure_queue_migration_extension

## Advanced Alchemy Backend

::: litestar_queues.backends.advanced_alchemy.SQLAlchemyBackendConfig
    options:
      inherited_members: false

::: litestar_queues.backends.advanced_alchemy.SQLAlchemyBackend
    options:
      inherited_members: false
      show_source: false
      members:
        - __init__
        - open
        - close

::: litestar_queues.backends.advanced_alchemy.mixins.QueueTaskModelMixin
    options:
      inherited_members: false
      show_source: false

::: litestar_queues.backends.advanced_alchemy.mixins.QueueEventHistoryModelMixin
    options:
      inherited_members: false
      show_source: false

::: litestar_queues.backends.advanced_alchemy.mixins.QueueMaintenanceModelMixin
    options:
      inherited_members: false
      show_source: false

::: litestar_queues.backends.advanced_alchemy.mixins.QueueTaskReservationModelMixin
    options:
      inherited_members: false
      show_source: false

## Redis & Valkey Backends

::: litestar_queues.backends.redis.RedisBackendConfig
    options:
      inherited_members: false

::: litestar_queues.backends.redis.RedisQueueBackend
    options:
      inherited_members: false
      show_source: false
      members:
        - __init__
        - open
        - close

::: litestar_queues.backends.valkey.ValkeyBackendConfig
    options:
      inherited_members: false

`ValkeyQueueBackend` inherits `open`, `close`, and all queue operations from `RedisQueueBackend`.

::: litestar_queues.backends.valkey.ValkeyQueueBackend
    options:
      inherited_members: false
      show_source: false
      members:
        - __init__

## Ephemeral & In-Memory Backends

::: litestar_queues.backends.ephemeral.backend.EphemeralQueueBackend
    options:
      inherited_members: false
      show_source: false
      members:
        - __init__
        - open
        - close
        - open_threaded_heartbeater

`InMemoryQueueBackend` inherits `open` from `BaseQueueBackend`.

::: litestar_queues.backends.memory.backend.InMemoryQueueBackend
    options:
      inherited_members: false
      show_source: false
      members:
        - __init__
        - close
        - open_threaded_heartbeater
