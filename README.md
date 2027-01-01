<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/cofin/litestar-queues/main/docs/assets/banner-inline-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/cofin/litestar-queues/main/docs/assets/banner-inline-light.svg">
    <img alt="Litestar Queues" src="https://raw.githubusercontent.com/cofin/litestar-queues/main/docs/assets/banner-inline-light.svg" width="520">
  </picture>
  <p><strong>Async background tasks, workers, cron schedules, and realtime events for <a href="https://litestar.dev/">Litestar</a>.</strong></p>
  <p>
    <a href="https://pypi.org/project/litestar-queues/"><img src="https://img.shields.io/pypi/v/litestar-queues?color=1d4ed8" alt="PyPI"></a>
    <a href="https://pypi.org/project/litestar-queues/"><img src="https://img.shields.io/pypi/pyversions/litestar-queues?color=1d4ed8" alt="Python"></a>
    <a href="https://github.com/cofin/litestar-queues/actions/workflows/ci.yml"><img src="https://github.com/cofin/litestar-queues/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
    <a href="https://cofin.github.io/litestar-queues/"><img src="https://img.shields.io/badge/docs-cofin.github.io-1d4ed8" alt="Documentation"></a>
    <a href="https://github.com/cofin/litestar-queues/blob/main/LICENSE"><img src="https://img.shields.io/pypi/l/litestar-queues?color=1d4ed8" alt="License"></a>
  </p>
  <p>
    <a href="https://cofin.github.io/litestar-queues/getting-started/quickstart/">Quickstart</a> ·
    <a href="https://cofin.github.io/litestar-queues/backends/">Storage</a> ·
    <a href="https://cofin.github.io/litestar-queues/execution/">Workers &amp; Execution</a> ·
    <a href="https://cofin.github.io/litestar-queues/events/">Realtime Events</a> ·
    <a href="https://cofin.github.io/litestar-queues/reference/">API Reference</a> ·
    <a href="https://discord.gg/litestar">Discord</a>
  </p>
</div>

---

Run background tasks and recurring schedules in Litestar without setting up a separate broker first. `litestar-queues` starts with local SQLite storage and a supervised worker out of the box, then moves cleanly to PostgreSQL, MySQL, SQLite, Redis, Valkey, or cloud and broker transports without changing your task code.

Supports Python 3.11 through 3.15 and Litestar 2.25+ (including Litestar 3).

## Install

```bash
uv add litestar-queues
```

Add optional extras for the storage, execution transport, CLI, or telemetry you use:

| Area | Extras | Example |
| :--- | :--- | :--- |
| **Storage** | `sqlspec`, `advanced-alchemy`, `redis`, `valkey` | `uv add "litestar-queues[sqlspec]"` |
| **Execution** | `cloud-tasks`, `cloudrun`, `pubsub`, `sqs`, `rabbitmq`, `kafka` | `uv add "litestar-queues[cloud-tasks]"` |
| **CLI** | `cli` | `uv add "litestar-queues[cli]"` |
| **Observability** | `otel`, `prometheus` | `uv add "litestar-queues[otel,prometheus]"` |

## Quickstart

Save this as `app.py`:

```python
from uuid import UUID

from litestar import Litestar, get, post
from litestar.di import NamedDependency
from litestar.params import FromPath

from litestar_queues import QueueConfig, QueuePlugin, QueueService, task


@task(queue="reports")
async def build_report(report_id: str) -> dict[str, str]:
    return {"report_id": report_id, "status": "ready"}


@post("/reports/{report_id:str}")
async def start_report(
    report_id: FromPath[str],
    queue_service: NamedDependency[QueueService],
) -> dict[str, str]:
    handle = await queue_service.enqueue(build_report, report_id)
    return {"task_id": str(handle.id), "status": handle.status or "pending"}


@get("/tasks/{task_id:uuid}")
async def get_task(
    task_id: FromPath[UUID],
    queue_service: NamedDependency[QueueService],
) -> dict[str, object]:
    record = await queue_service.get_task(task_id)
    return {"status": record.status, "result": record.result} if record else {"status": "not_found"}


app = Litestar(
    route_handlers=[start_report, get_task],
    plugins=[QueuePlugin(QueueConfig())],
)
```

Start the server. `QueueConfig()` defaults to a local SQLite queue and supervises a background worker automatically:

```bash
litestar --app app:app run --reload
```

Enqueue a task and check its result:

```bash
curl -X POST http://127.0.0.1:8000/reports/q3-revenue
curl http://127.0.0.1:8000/tasks/<task_id>
```

## Persistent and Distributed Queues

When you need durable storage shared across multiple app instances and worker processes, swap the queue backend in `QueueConfig` without changing your tasks or routes.

Use a persistent SQL database with SQLSpec (PostgreSQL, MySQL, MariaDB, SQLite, DuckDB, CockroachDB, Oracle, SQL Server, or Spanner) or Advanced Alchemy:

```python
from sqlspec.adapters.asyncpg import AsyncpgConfig

from litestar_queues import QueueConfig
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig

config = QueueConfig(
    queue_backend=SQLSpecBackendConfig(
        sqlspec_config=AsyncpgConfig(connection_config={"dsn": "postgresql://localhost:5432/app"}),
    ),
)
```

Or use Redis or Valkey for low-latency distributed queues:

```python
from litestar_queues import QueueConfig
from litestar_queues.backends.redis import RedisBackendConfig

config = QueueConfig(queue_backend=RedisBackendConfig(url="redis://localhost:6379/0"))
```

## Highlights

- **Zero setup locally**: Runs out of the box with local SQLite storage and a supervised worker process alongside `litestar run`.
- **Persistent and distributed backends**: Store task state, retries, reservations, and event history in PostgreSQL, MySQL, MariaDB, SQLite, DuckDB, CockroachDB, Oracle, SQL Server, Spanner, Redis, or Valkey.
- **Flexible workers and cloud dispatch**: Run workers alongside your web server, in-process for tests, as standalone `litestar queues run` processes, or dispatch through Google Cloud Tasks, Cloud Run Jobs, Pub/Sub, AWS SQS, RabbitMQ, and Kafka.
- **Retries, schedules, and deduplication**: Priority queues, exponential backoff retries, cron and interval schedules, argument-level uniqueness, cancellation, and typed task dependencies.
- **Realtime progress and telemetry**: Built-in SSE and WebSocket task event streams, durable event history, OpenTelemetry tracing, and Prometheus metrics.

## Documentation

- [Getting Started & Quickstart](https://cofin.github.io/litestar-queues/getting-started/)
- [Core Concepts & Task Options](https://cofin.github.io/litestar-queues/learn/)
- [Storage Backends](https://cofin.github.io/litestar-queues/backends/)
- [Workers, Execution & CLI](https://cofin.github.io/litestar-queues/execution/)
- [Realtime Events & Observability](https://cofin.github.io/litestar-queues/events/)
- [API Reference & Examples](https://cofin.github.io/litestar-queues/reference/)

## Contributing and License

See the [Contributing guide](https://cofin.github.io/litestar-queues/reference/contributing/) for local setup and testing, and the [Security Policy](https://github.com/cofin/litestar-queues/blob/main/.github/SECURITY.md) for private reports. Released under the [MIT License](https://github.com/cofin/litestar-queues/blob/main/LICENSE).
