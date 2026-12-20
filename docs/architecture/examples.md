# Runnable Example Applications

The repository ships 10 runnable realtime dashboard applications under `examples/htmx_realtime_{websocket,sse}*/` that pair `litestar-queues` with Litestar Channels, HTMX, Server-Sent Events (SSE), and WebSockets. For durable event history queries, see `examples/event_history.py`.

## Realtime HTMX Dashboard (`examples/htmx_realtime_*`)

The realtime dashboard applications demonstrate:

- **In-Task Progress & Structured Logs**: Tasks inject `TaskExecutionContext` (`ctx.progress()`, `ctx.log()`, `ctx.event()`) to stream multi-stage progress bars and live log lines to connected browsers.
- **Dual Transport Support**: Compare **WebSockets (`/queues/events/tasks/{task_id}`)** and **Server-Sent Events (`/queues/events/sse/tasks/{task_id}`)** backed by `ChannelsPlugin`.
- **Worker Topologies**: The memory, SQLSpec, and Advanced Alchemy apps default to `WorkerConfig(placement="asgi")` with `MemoryChannelsBackend(history=200)` and omit `signature_namespace` boilerplate. The Redis and Valkey apps use `examples/htmx_realtime_common.py`, which reads `LITESTAR_QUEUES_EXAMPLE_PLACEMENT` (defaulting to `"asgi"`).

## Example Application Matrix

| Entrypoint Module | Storage Backend | Realtime Stream Transport | Default Worker Topology |
| :--- | :--- | :--- | :--- |
| `examples.htmx_realtime_websocket.app:app` | `InMemoryQueueBackend` | WebSocket (`/queues/events/tasks/{task_id}`) | In-process (`placement="asgi"`) |
| `examples.htmx_realtime_sse.app:app` | `InMemoryQueueBackend` | Server-Sent Events (`/queues/events/sse/tasks/{task_id}`) | In-process (`placement="asgi"`) |
| `examples.htmx_realtime_websocket_sqlspec.app:app` | `SQLSpecQueueBackend` (SQLite) | WebSocket (`/queues/events/tasks/{task_id}`) | In-process (`placement="asgi"`) |
| `examples.htmx_realtime_sse_sqlspec.app:app` | `SQLSpecQueueBackend` (SQLite) | Server-Sent Events (`/queues/events/sse/tasks/{task_id}`) | In-process (`placement="asgi"`) |
| `examples.htmx_realtime_websocket_advanced_alchemy.app:app` | `SQLAlchemyBackend` (Advanced Alchemy) | WebSocket (`/queues/events/tasks/{task_id}`) | In-process (`placement="asgi"`) |
| `examples.htmx_realtime_sse_advanced_alchemy.app:app` | `SQLAlchemyBackend` (Advanced Alchemy) | Server-Sent Events (`/queues/events/sse/tasks/{task_id}`) | In-process (`placement="asgi"`) |
| `examples.htmx_realtime_websocket_redis.app:app` | `RedisQueueBackend` (`redis>=8.1.0`) | WebSocket (`/queues/events/tasks/{task_id}`) | Configurable (`asgi` default via `LITESTAR_QUEUES_EXAMPLE_PLACEMENT`) |
| `examples.htmx_realtime_sse_redis.app:app` | `RedisQueueBackend` (`redis>=8.1.0`) | Server-Sent Events (`/queues/events/sse/tasks/{task_id}`) | Configurable (`asgi` default via `LITESTAR_QUEUES_EXAMPLE_PLACEMENT`) |
| `examples.htmx_realtime_websocket_valkey.app:app` | `ValkeyQueueBackend` (`valkey>=6.0.0`) | WebSocket (`/queues/events/tasks/{task_id}`) | Configurable (`asgi` default via `LITESTAR_QUEUES_EXAMPLE_PLACEMENT`) |
| `examples.htmx_realtime_sse_valkey.app:app` | `ValkeyQueueBackend` (`valkey>=6.0.0`) | Server-Sent Events (`/queues/events/sse/tasks/{task_id}`) | Configurable (`asgi` default via `LITESTAR_QUEUES_EXAMPLE_PLACEMENT`) |

## Running the Examples Locally

### Zero-Dependency Memory or SQLSpec SQLite

Run the in-memory or SQLSpec SQLite dashboard directly with `uv`:

```bash
uv run litestar --app examples.htmx_realtime_sse_sqlspec.app:app run --reload
```

Open `http://127.0.0.1:8000` in your browser to enqueue tasks and watch live stage progress bars and logs.

### Two-Process External Worker Topology

To test cross-process queue execution and shared Redis Streams Channels delivery using the Redis example, set `LITESTAR_QUEUES_EXAMPLE_SHARED_CHANNELS=1`:

=== "Terminal 1: Web Server"

    ```bash
    LITESTAR_QUEUES_EXAMPLE_PLACEMENT=external LITESTAR_QUEUES_EXAMPLE_SHARED_CHANNELS=1 \
      uv run litestar --app examples.htmx_realtime_sse_redis.app:app run --port 8000
    ```

=== "Terminal 2: External Worker"

    ```bash
    LITESTAR_QUEUES_EXAMPLE_PLACEMENT=external LITESTAR_QUEUES_EXAMPLE_SHARED_CHANNELS=1 \
      uv run litestar --app examples.htmx_realtime_sse_redis.app:app queues run
    ```
