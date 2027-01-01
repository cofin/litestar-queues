# Google Cloud Pub/Sub Execution

[`PubSubExecutionBackend`](../reference/execution-and-workers.md#litestar_queues.execution.pubsub.PubSubExecutionBackend) (configured via [`PubSubExecutionConfig`](../reference/execution-and-workers.md#litestar_queues.execution.pubsub.PubSubExecutionConfig)) dispatches ID-only task notifications over Google Cloud Pub/Sub topics and executes them across pull consumer fleets.

## Installation

=== "uv"

    ```bash
    uv add "litestar-queues[pubsub]"
    ```

=== "pip"

    ```bash
    pip install "litestar-queues[pubsub]"
    ```

=== "pdm"

    ```bash
    pdm add "litestar-queues[pubsub]"
    ```

=== "poetry"

    ```bash
    poetry add "litestar-queues[pubsub]"
    ```

## Configuration

```python
from litestar_queues import QueueConfig, WorkerConfig
from litestar_queues.backends.redis import RedisBackendConfig
from litestar_queues.execution.pubsub import PubSubExecutionConfig

config = QueueConfig(
    queue_backend=RedisBackendConfig(url="redis://redis.internal:6379/0"),
    execution_backend=PubSubExecutionConfig(
        project_id="my-gcp-project",
        topic_id="litestar-queue-tasks",
        subscription_id="litestar-queue-tasks-sub",
        ack_deadline=60,
        ack_extension_interval=30,
        dispatch_stale_after=60,
    ),
    worker=WorkerConfig(placement="external", max_concurrency=16),
)
```

### Configuration Fields

| Field | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `str` | Required | Google Cloud project owning the Pub/Sub topic and subscription |
| `topic_id` | `str` | Required | Pub/Sub topic receiving ID-only task dispatch messages |
| `subscription_id` | `str` | Required | Pull subscription read by `litestar queues run-consumer --backend pubsub` |
| `ack_deadline` | `int` | `60` | Initial Pub/Sub message ack deadline in seconds (`10`–`600`) |
| `ack_extension_interval` | `int` | `30` | Interval in seconds at which the consumer extends the Pub/Sub message ack deadline while the task executes (`0 < ack_extension_interval < ack_deadline`) |
| `dispatch_stale_after` | `int` | `60` | Seconds after which an unacknowledged dispatch reservation can be rotated and republished |
| `api_timeout` | `float` | `30.0` | Timeout in seconds for unary Pub/Sub gRPC API calls |
| `api_endpoint` | `str \| None` | `None` | Optional custom endpoint or local Pub/Sub emulator host (`localhost:8085`) |
| `api_insecure` | `bool` | `False` | Use plaintext gRPC when connecting to a local emulator (`requires api_endpoint`) |

## Running the Dispatcher & Pull Consumers

Start the dispatcher (`litestar queues run`) and one or more Pub/Sub consumer processes (`litestar queues run-consumer --backend pubsub`). Running `litestar queues` commands requires the `cli` extra (`litestar-queues[pubsub,cli]`):

```bash
litestar --app my_app.main:app queues run
litestar --app my_app.main:app queues run-consumer --backend pubsub --max-concurrency 16
```

While a task executes, the consumer sends `modify_ack_deadline` requests every `ack_extension_interval` seconds so Pub/Sub does not redeliver the message early. Each message carries `str(record.id).encode()` in `data` and the attempt reference in `attributes["litestar_queues_attempt"]`.

When `run_consumer` shuts down or the streaming-pull RPC exits, the consumer closes the outbound request stream and drains active deliveries up to `drain_timeout`. It flushes buffered control updates and sends drain-time ack, nack, and deadline-extension calls through unary `acknowledge` and `modify_ack_deadline` RPCs bounded by `api_timeout`. Unstarted deliveries are nacked without running.

Injected `PubSubSubscriberClient` implementations must provide `streaming_pull`, `acknowledge`, and `modify_ack_deadline`. Both `PubSubPublisherClient` and `PubSubSubscriberClient` omit `close()`; owned clients close through `__aexit__`.

## Required IAM Permissions & Local Emulator Testing

- **Dispatcher Principal**: `roles/pubsub.publisher` (`pubsub.topics.publish`) on `projects/<project_id>/topics/<topic_id>`.
- **Consumer Principal**: `roles/pubsub.subscriber` (`pubsub.subscriptions.consume`) on `projects/<project_id>/subscriptions/<subscription_id>`.
- **Local Emulator**: Point `api_endpoint="localhost:8085"` and `api_insecure=True` on `PubSubExecutionConfig` to test against the Google Cloud Pub/Sub emulator without Google Cloud credentials.
