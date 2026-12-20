# Storage Backends Overview

A **queue backend** (`BaseQueueBackend`) is the authoritative storage layer for task records (`QueuedTaskRecord`), fenced claims and heartbeats (`expected_retry_count`), permanent uniqueness reservations (`TaskReservation`), distributed maintenance leases, and durable event history (`QueueEventLog`).

--8<-- "tools/docs/includes/diagram-wakeup-transports.html"

## Backend Capability Matrix

| Storage Backend | Persistence Scope | Typical Pickup Latency | Default Wakeup Transport | Native Terminal TTL | Durable Event History | Distributed Maintenance |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Ephemeral SQLite (`"ephemeral"`)** | Cross-process temp file (default) | Polling (`~100 ms` base) | Interval polling | In-worker `terminal_retention` sweep | Yes | Yes |
| **In-Memory (`"memory"`)** | Single-process RAM | `< 1 ms` | In-process `asyncio.Event` | In-worker `terminal_retention` sweep | Yes (in-memory) | Yes (in-process) |
| **SQLSpec: PostgreSQL (`asyncpg`, `psycopg`, `psqlpy`)** | Relational database | `5.5 ms` (`asyncpg`), `9.5 ms` (`psycopg`) | `notify_queue` (or `notify`) | In-worker `terminal_ttl` sweep | Yes | Yes |
| **SQLSpec: DuckDB (`duckdb`)** | Embedded analytical file | `~15 ms` | `poll_queue` | In-worker `terminal_ttl` sweep | Yes | Yes |
| **SQLSpec: Oracle (`oracledb`)** | Relational database | Sub-20 ms with AQ or TxEventQ | `polling` (or `aq`, `txeventq`) | In-worker `terminal_ttl` sweep | Yes | Yes |
| **SQLSpec: CockroachDB (`cockroach_asyncpg`, `cockroach_psycopg`)** | Distributed SQL database | Adaptive polling | `polling` | Native `ttl_expiration_expression` and worker sweep | Yes | Yes |
| **SQLSpec: Spanner (`spanner`)** | Distributed SQL database | Adaptive polling | `polling` | Native `ROW DELETION POLICY` and worker sweep | Yes | Yes |
| **SQLSpec: SQLite (`aiosqlite`, `sqlite`, `adbc`), MySQL and MariaDB (`asyncmy`, `aiomysql`, `pymysql`, `mysqlconnector`), SQL Server (`pymssql`, `mssql_python`, `arrow_odbc`)** | Relational database | Adaptive polling | `polling` | In-worker `terminal_ttl` sweep | Yes | Yes |
| **Advanced Alchemy (`SQLAlchemyBackendConfig`)** | SQLAlchemy async ORM | `~8 ms` (PostgreSQL `LISTEN/NOTIFY`) | `polling` (`worker_wakeups=False`); `postgres-listen-notify` when `worker_wakeups=True` on `postgresql+asyncpg` or `postgresql+psycopg` | In-worker `terminal_retention` sweep | Yes | Yes |
| **Redis (`RedisBackendConfig`)** | Single-node or replica (Redis 7.0+) | `4.3 ms` | Redis Pub/Sub (`worker_wakeups=True`) | Native `PEXPIRE` and `{prefix}:terminal_meta` pruning | Yes (Sorted Sets and Hashes) | Yes |
| **Valkey (`ValkeyBackendConfig`)** | Single-node or replica | `4.6 ms` | Valkey Pub/Sub (`worker_wakeups=True`) | Native `PEXPIRE` and `{prefix}:terminal_meta` pruning | Yes (Sorted Sets and Hashes) | Yes |

## Choosing a Storage Backend

<div class="grid cards" markdown>

-   :material-database-sync:{ .lg .middle } **SQLSpec Backend**

    ---

    Driver-first SQL storage across SQLite (including `adbc`), PostgreSQL, CockroachDB, MySQL, MariaDB, Oracle, SQL Server, DuckDB, and Spanner, with durable `notify_queue` wakeups and native CockroachDB and Spanner TTL.

    [:octicons-arrow-right-24: SQLSpec Guide](sqlspec.md)

-   :material-layers-triple-outline:{ .lg .middle } **Advanced Alchemy Backend**

    ---

    Integrate queue tables directly into an existing SQLAlchemy 2.0 declarative base and Alembic migration pipeline using composable model mixins.

    [:octicons-arrow-right-24: Advanced Alchemy Guide](advanced-alchemy.md)

-   :material-lightning-bolt:{ .lg .middle } **Redis and Valkey Backends**

    ---

    Sub-5ms task pickup using Lua claim scripts, Pub/Sub worker wakeups, and native `PEXPIRE` terminal record expiration with secondary-index pruning.

    [:octicons-arrow-right-24: Redis & Valkey Guide](redis-valkey.md)

-   :material-swap-horizontal-bold:{ .lg .middle } **Backend Migration Guide**

    ---

    Move from default `"ephemeral"` or `"memory"` storage to persistent databases, adopt canonical SQLSpec wakeup transport names, and provision forever-uniqueness reservation tables.

    [:octicons-arrow-right-24: Migration Guide](migration.md)

</div>

## Maintenance Lock Renewal and Batch Lookups

Across all built-in storage backends (`InMemoryQueueBackend`, `EphemeralQueueBackend`, `SQLSpecQueueBackend` table and advisory-lock modes, `SQLAlchemyBackend`, `RedisQueueBackend`, and `ValkeyQueueBackend`), calling `acquire_maintenance(name, token, ttl=...)` with the token that already holds the lock returns `True` and extends `expires_at`. `get_tasks(task_ids)` chunks lookups (`500` IDs per query on SQLSpec, Advanced Alchemy, and Ephemeral SQLite) and returns matching records in input order.
