# SQLSpec Storage Backend

The SQLSpec backend ([`SQLSpecQueueBackend`](../reference/backends.md#litestar_queues.backends.sqlspec.SQLSpecQueueBackend), configured via [`SQLSpecBackendConfig`](../reference/backends.md#litestar_queues.backends.sqlspec.SQLSpecBackendConfig)) provides relational storage across SQLite (including `adbc`), PostgreSQL, CockroachDB, MySQL, MariaDB, Oracle, SQL Server, DuckDB, and Spanner without an ORM.

## Runnable Example

```python title="docs/examples/backends/sqlspec_sqlite.py"
--8<-- "docs/examples/backends/sqlspec_sqlite.py"
```

## Supported SQLSpec Adapters and Dialects

`litestar-queues` ships dedicated [`SQLSpecQueueStore`](../reference/backends.md#litestar_queues.backends.sqlspec.stores.base.SQLSpecQueueStore) implementations tuned for each driver's parameter binding, locking, and JSON codecs:

| Database Engine | Supported SQLSpec Adapter Names | Claim and Locking Strategy | Default Wakeup Transport | Native Row-Level TTL |
| :--- | :--- | :--- | :--- | :--- |
| **PostgreSQL** | `asyncpg`, `psycopg` (async & sync), `psqlpy` | `UPDATE ... RETURNING` with `FOR UPDATE SKIP LOCKED` | `notify_queue` | Worker `terminal_ttl` sweep |
| **CockroachDB** | `cockroach_asyncpg`, `cockroach_psycopg` (async & sync) | Compare-and-set (`UPDATE` on due rows) | `polling` | Native `ttl_expiration_expression` |
| **Spanner** | `spanner` | Compare-and-set inside read-write transaction | `polling` | Native `ROW DELETION POLICY` |
| **Oracle Database** | `oracledb` (async & sync) | Async: `FOR UPDATE SKIP LOCKED` cursor; Sync: compare-and-set | `polling` (`aq` / `txeventq` optional) | Worker `terminal_ttl` sweep |
| **DuckDB** | `duckdb` | Compare-and-set statement claim | `poll_queue` | Worker `terminal_ttl` sweep |
| **SQLite** | `aiosqlite`, `sqlite`, `adbc` (`dialect="sqlite"`) | Compare-and-set statement claim | `polling` | Worker `terminal_ttl` sweep |
| **MySQL / MariaDB** | `asyncmy`, `aiomysql`, `pymysql`, `mysqlconnector` (async & sync) | Probed `FOR UPDATE SKIP LOCKED` or compare-and-set | `polling` | Worker `terminal_ttl` sweep |
| **Microsoft SQL Server** | `pymssql`, `mssql_python`, `arrow_odbc` | Compare-and-set statement claim | `polling` | Worker `terminal_ttl` sweep |

## Schema Management and Migrations

The SQLSpec queue schema provisions four tables across unversioned schema reconciliation (`migration_mode="reconcile"`, the default in `sqlspec>=0.72.2`), packaged versioned migrations (`0001_create_queue_tasks`), and `await backend.create_schema()`:

1. **`queue_task`** (override via `queue_table_name`): Active and terminal task records, payload JSON, lease timestamps, and retry fences. Set `native_uuid_id=True` on `SQLSpecBackendConfig` to store `id` as a native UUID column (wired through `create_queue_store`, `configure_queue_migration_extension`, and migrations).
   - PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`), CockroachDB (`cockroach_asyncpg`, `cockroach_psycopg`), and DuckDB (`duckdb`) emit `UUID` DDL and bind `uuid.UUID` values.
   - SQL Server (`pymssql`, `mssql_python`) emits `UNIQUEIDENTIFIER` DDL and binds strings. SQLite (`sqlite`, `aiosqlite`, `adbc`) uses `UUID` affinity and binds strings.
   - MySQL and MariaDB (`pymysql`, `aiomysql`, `asyncmy`, `mysqlconnector`), Oracle (`oracledb`), Spanner (`spanner`), and `arrow_odbc` reject `native_uuid_id=True` with `QueueConfigurationError`.
   - Event-history and task-reservation tables always keep text ID columns because `event_id` accepts arbitrary non-UUID strings.
2. **`queue_task_event_history`** (override via `event_history_table_name`): Durable lifecycle and custom progress events when `QueueEventsConfig(history=EventHistoryConfig(...))` is active. When `SQLSpecBackendConfig.event_history_extra_columns` is empty, both `SQLSpecQueueBackend` and `configure_migrations()` inherit `EventHistoryConfig.extra_columns`. Setting both to different non-empty tuples raises `QueueConfigurationError`.
3. **`queue_maintenance`** (override via `maintenance_table_name`): Distributed maintenance coordination rows (skipped when `maintenance_coordination="advisory_lock"` is set on PostgreSQL).
4. **`queue_task_reservation`** (override via `task_reservation_table_name`): Permanent `unique_until="forever"` identity reservations (`TaskReservation`).

### Schema Reconciliation vs. Versioned Migrations (`migration_mode`)

`SQLSpecBackendConfig.migration_mode` selects how `SQLSpecBackendConfig.configure_migrations()` registers both `configure_queue_migration_extension` (`"litestar_queues"`) and `configure_events_migration_extension` (`"events"`):

- **`migration_mode="reconcile"` (default, `sqlspec>=0.72.2`)**: Registers queue and durable event-queue stores in `commands.extension_reconcilers`. Every `upgrade("head")` idempotently creates missing enabled tables, adds missing nullable columns (such as `expires_at` on `queue_task` or declarative `EventHistoryExtraColumn` columns on `queue_task_event_history`), repairs dropped companion indexes via catalog inspection (`metadata_has_index`), and converges CockroachDB `terminal_ttl` policies without inserting `ext_litestar_queues_*` rows into `ddl_migrations`.
- **`migration_mode="versioned"`**: Registers the packaged migration directory (`0001_create_queue_tasks`) in `commands.runner.extension_migrations` and records `ext_litestar_queues_0001` in `ddl_migrations`.
- **Strict Additive Safety & Base Downgrade**: Reconcile mode runs `ensure_schema_sync` / `ensure_schema_async` with `strict=True`, raising `sqlspec.exceptions.MigrationError` before executing DDL whenever an existing table omits required defaultless `NOT NULL` or constrained columns, narrows nullability, or introduces incompatible column type drift. Running `downgrade("base")` invokes `reconcile.downgrade(context)` to drop enabled queue tables in reverse dependency order (`queue_task_reservation`, `queue_maintenance` when table coordination is active, `queue_task_event_history`, `queue_task`).
- **Supported & Refused Reconcile Adapters**: Supported across SQLite (`aiosqlite`, `sqlite`, `adbc` with `dialect="sqlite"`), PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`), CockroachDB (`cockroach_asyncpg`, `cockroach_psycopg`), MySQL and MariaDB (`asyncmy`, `aiomysql`, `pymysql`, `mysqlconnector`), Oracle Database (`oracledb`), DuckDB (`duckdb`), Microsoft SQL Server (`pymssql`, `mssql_python`, `arrow_odbc` targeting `mssql` / `tsql`), and third-party adapters declaring an explicit `queue_store_class`. Refused with `MigrationError` on Spanner (`spanner`, which applies administrative DDL via `await backend.create_schema()` / `Database.update_ddl`), IBM Db2 (`db2`), Snowflake (`snowflake`), Teradata (`teradata`), derived read-replica configurations (`is_replica=True`), tenant-scoped configurations (`driver_features["tenant_strategy"]`), non-`sqlite` `adbc` dialects, and non-`mssql` `arrow_odbc` dialects (including `"db2"`).
- **Programmatic `create_schema()` Parity**: Calling `await backend.create_schema()` reconciles enabled queue, event-history, maintenance, reservation, and durable wakeup tables when `migration_mode="reconcile"`. It keeps idempotent `CREATE` DDL for `migration_mode="versioned"` and Spanner.
- **Adopter-Managed Schemas (`manage_schema=False`)**: Set `manage_schema=False` when external migration pipelines own all DDL. When `manage_schema=False`, `litestar-queues` removes registered queue and event-queue migrations, executes zero `CREATE`, `ALTER`, or `DROP` statements, and supports custom column mappings via `column_map` and `native_json_columns`.

## Pool Ownership on Close

When `sqlspec_config` or `heartbeat_pool_config` already has an open `connection_instance` before `backend.open()` runs, `SQLSpecQueueBackend.close()` leaves that caller-owned pool open. Pools created by `SQLSpecQueueBackend` are closed automatically during shutdown.

## PostgreSQL Advisory-Lock Maintenance Coordination

By default, `SQLSpecBackendConfig(maintenance_coordination="table")` coordinates distributed maintenance and worker locks through rows in the `queue_maintenance` table. On PostgreSQL, set `maintenance_coordination="advisory_lock"` to coordinate through PostgreSQL session advisory locks (`pg_try_advisory_lock` / `pg_advisory_unlock`) instead:

```python
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig
from sqlspec.adapters.asyncpg import AsyncpgConfig

backend_config = SQLSpecBackendConfig(
    sqlspec_config=AsyncpgConfig(connection_config={"dsn": "postgresql://app:secret@db:5432/app", "max_size": 20}),
    maintenance_coordination="advisory_lock",
)
```

- **Supported adapters**: Supported only on PostgreSQL adapters (`asyncpg`, `psycopg`, and `psqlpy`). Passing `maintenance_coordination="advisory_lock"` with CockroachDB, SQLite, MySQL, Oracle, Spanner, DuckDB, MSSQL, ADBC, Arrow ODBC, or custom non-PostgreSQL adapters raises `QueueConfigurationError`.
- **Namespace-scoped keys**: Lock keys (`(classid, objid)`) are hashed via `blake2b` from `QueueConfig.names.root` (default `"litestar_queues"`) and the lock name, isolating multiple namespaces on one database.
- **Same-process token renewal**: Calling `acquire_maintenance(name, token, ttl=...)` with the same `token` that already holds the lock in the current backend returns `True` and resets the local expiry timer.
- **Skipped `queue_maintenance` DDL**: When `maintenance_coordination="advisory_lock"` is active, `await backend.create_schema()`, schema reconciliation (`reconcile.py` / `migration_mode="reconcile"`), and versioned migration `0001_create_queue_tasks` omit the `queue_maintenance` table.
- **Connection pool sizing**: Active advisory locks on one `SQLSpecQueueBackend` instance share a single multiplexed coordination session rather than checking out one connection per lock name. The shared session stays open while at least one advisory lock is held and closes automatically as soon as the last lock releases or expires, so worker pools only need `max_size >= 2` (one slot for coordination plus headroom for task traffic).
- **PgBouncer compatibility**: PostgreSQL session advisory locks bind to the backend server connection across transactions, so `"advisory_lock"` is incompatible with PgBouncer transaction-pooling mode. Use the default `maintenance_coordination="table"` behind transaction-pooled PgBouncer.

## Native Row-Level Terminal TTL & Worker Sweeps

Setting `SQLSpecBackendConfig(terminal_ttl=86_400.0)` configures retention for finished records (`completed`, `failed`, `cancelled`, `expired`) in two complementary ways:

1. **Database-Native Row Expiration (CockroachDB & Spanner)**:
   - **CockroachDB**: `create_statements()`, versioned migration `0001_create_queue_tasks`, and `migration_mode="reconcile"` (`ALTER TABLE ... SET (ttl = 'on', ...)` and `ALTER TABLE ... RESET (ttl)` when cleared) manage a `ttl_expiration_expression` storage parameter computed from `completed_at + INTERVAL '<N> seconds'` so only terminal rows with a non-null `completed_at` expire automatically in the background.
   - **Spanner**: `create_statements()` attaches `ROW DELETION POLICY (OLDER_THAN(completed_at, INTERVAL <N> DAY))` (rounding `terminal_ttl` up to whole days) because Spanner only deletes rows where `completed_at IS NOT NULL`.
2. **In-Worker Periodic Cleanup (All SQL Dialects)**:
   - When `WorkerConfig.terminal_retention` is left as `None`, workers automatically inherit `SQLSpecBackendConfig.terminal_ttl` and run periodic `cleanup_terminal()` sweeps every `WorkerConfig.terminal_check_interval` (`300.0s`).

## Worker Wakeup Transports

Configure [`SQLSpecWorkerWakeupConfig`](../reference/backends.md#litestar_queues.backends.sqlspec.SQLSpecWorkerWakeupConfig) on `SQLSpecBackendConfig.worker_wakeups` to control how workers learn about newly enqueued tasks:

| Transport | Supported Dialects | Durable Queue Table Required | Behavior |
| :--- | :--- | :--- | :--- |
| `notify_queue` | PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`) | Yes (`sqlspec_event_queue`) | Default on PostgreSQL. Combines instant PostgreSQL `LISTEN/NOTIFY` push wakeups with a durable event-queue table fallback across reconnects |
| `notify` | PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`) | No | Transient PostgreSQL `LISTEN/NOTIFY` push wakeups without querying or provisioning `sqlspec_event_queue` (ideal when `manage_schema=False`) |
| `poll_queue` | All SQLSpec dialects (default on `duckdb`) | Yes (`sqlspec_event_queue`) | Polls the SQLSpec durable event-queue table for wakeup hints |
| `aq` / `txeventq` | Oracle (`oracledb`) | Oracle AQ / TxEventQ queues | Native Oracle Advanced Queuing / Transactional Event Queues wakeup delivery |
| `polling` | All SQLSpec dialects | No | Disables event-channel wakeups; workers rely on adaptive interval polling (`WorkerConfig.poll_interval` .. `poll_backoff_max`) |

Passing `worker_wakeups=None` on `SQLSpecBackendConfig` is equivalent to `SQLSpecWorkerWakeupConfig(transport="polling")`. When `notify_queue` or `poll_queue` is selected, `SQLSpecQueueBackend` verifies that the event-queue table exists lazily on the first wakeup operation and raises a descriptive `QueueConfigurationError` if migrations have not been applied.

## Dedicated Heartbeat Connection Pool

Under heavy concurrency, long-running query transactions can contend with periodic worker heartbeat writes. Pass a separate `SQLSpecStoreConfig` with a small dedicated pool to `SQLSpecBackendConfig.heartbeat_pool_config` to isolate `touch_heartbeats()` traffic from normal enqueue and claim queries:

```python
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig
from sqlspec.adapters.asyncpg import AsyncpgConfig

main_pool = AsyncpgConfig(connection_config={"dsn": "postgresql://app:secret@db:5432/app", "min_size": 4, "max_size": 20})
heartbeat_pool = AsyncpgConfig(connection_config={"dsn": "postgresql://app:secret@db:5432/app", "min_size": 1, "max_size": 2})

backend_config = SQLSpecBackendConfig(
    sqlspec_config=main_pool,
    heartbeat_pool_config=heartbeat_pool,
)
```

On PostgreSQL (`asyncpg`, `psycopg`, and `psqlpy`), `touch_heartbeats()` sorts batched task IDs in ascending order and locks eligible running rows with `ORDER BY id ASC FOR NO KEY UPDATE SKIP LOCKED`. When any requested row is omitted from the update, the backend runs a non-locking `id`, `status`, and `retry_count` lookup for omitted rows only: rows still `running` with the expected `retry_count` are left out of both `touched_task_ids` and `missed_task_ids` so temporary row locks do not trigger false claim loss and any pending `beat()` detail carries over to the next tick.

## Read Replicas & Multi-Tenant Configurations

Queue task claims, worker heartbeats, maintenance sweeps, and schema reconciliation execute background read-write sessions outside HTTP request `TenantContext` scopes:

- **Read Replicas (`replicas=[ReplicaSpec(...)]`)**: Pass the primary read-write configuration (not a derived `is_replica=True` member from `config.replica_groups`) to `SQLSpecBackendConfig.sqlspec_config` and `heartbeat_pool_config`.
- **Multi-Tenant Isolation (`driver_features={"tenant_strategy": ...}`)**: When your application request pool enables SQLSpec `tenant_strategy` (`"rls"`, `"schema"`, or `"hybrid"`), pass a separate administrative primary configuration without `tenant_strategy` to `SQLSpecBackendConfig`. Passing a derived read-replica or `tenant_strategy`-enabled pool raises `QueueConfigurationError` at configuration and startup time.

## Third-Party SQLSpec Adapter & Store Resolution

When using an external or custom SQLSpec adapter package outside `sqlspec.adapters.*`, `litestar-queues` resolves the adapter name and store classes through class attributes or `sqlspec.utils.adapters` helpers (`resolve_adapter_name` and `resolve_extension_store_class`) without requiring changes to internal adapter registries:

- **`adapter_name: ClassVar[str]`**: Declares the canonical adapter identifier on the custom SQLSpec config class (or resolves it from the base class MRO).
- **`queue_store_class: ClassVar[type[SQLSpecQueueStore]]`**: Points `create_queue_store()` directly to your custom `SQLSpecQueueStore` subclass. You can also pass `SQLSpecBackendConfig(queue_store_class=...)` directly, which forwards through `create_queue_store()`, `configure_queue_migration_extension()`, and migrations.
- **`events_store_class: ClassVar[type[BaseEventQueueStore]]`**: Points SQLSpec's durable event channel to your custom event-queue store class when using `notify_queue` or `poll_queue`.

```python title="docs/examples/backends/sqlspec_third_party_adapter.py"
--8<-- "docs/examples/backends/sqlspec_third_party_adapter.py"
```
