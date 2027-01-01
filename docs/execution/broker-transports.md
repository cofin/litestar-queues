# Broker Execution Transports

In addition to local workers and serverless Google Cloud transports, `litestar-queues` provides four message broker execution transports:

- [Google Cloud Pub/Sub](pubsub.md) (`PubSubExecutionConfig`, extra `litestar-queues[pubsub]`)
- [Amazon SQS](sqs.md) (`SqsExecutionConfig`, extra `litestar-queues[sqs]`)
- [RabbitMQ 4.3+](rabbitmq.md) (`RabbitMQExecutionConfig`, extra `litestar-queues[rabbitmq]`)
- [Apache Kafka](kafka.md) (`KafkaExecutionConfig`, extra `litestar-queues[kafka]`)

## Runnable Configuration Example

```python title="docs/examples/execution/broker_configs.py"
--8<-- "docs/examples/execution/broker_configs.py"
```

## Shared Broker Architecture: Dispatcher + Consumer Fleet

Unlike Cloud Tasks (`schedules_on_enqueue=True`), general-purpose message brokers do not store 30-day delayed schedules, uniqueness reservations, or fenced retry state. `litestar-queues` pairs your storage backend with two roles:

1. **Worker Dispatcher (`litestar queues run`)**: Claims due `pending` and `scheduled` records from storage, reserves an attempt reference (`litestar_queues_attempt`), and publishes the task ID to the broker topic or queue.
2. **Broker Consumer Fleet (`litestar queues run-consumer --backend <name>`)**: Pulls task ID messages from the broker, checks the attempt fence against storage, runs the task body with periodic worker heartbeats, and acknowledges the message after a durable storage transition.

Secondary broker configs registered in `QueueConfig.execution_backends` work with both task routing and `litestar queues run-consumer --backend <name>`.

## ID-Only Wire Envelope & Generation Fencing

Every broker message carries the raw UTF-8 task ID string (`str(record.id)`) as the body or value, plus the `litestar_queues_attempt` attribute or header holding `<backend>:<retry_count>:<timestamp_ms>:<uuid>`:

- **Pub/Sub**: `data` is `str(record.id).encode()`; `attributes["litestar_queues_attempt"]` holds the attempt reference.
- **SQS**: `MessageBody` is `str(record.id)`; `MessageAttributes["litestar_queues_attempt"]` holds the string attempt reference.
- **RabbitMQ**: body is `str(record.id).encode()` with `message_id=str(record.id)`, `priority` clamped to `0`–`31`, and `headers["litestar_queues_attempt"]`.
- **Kafka**: record value is `str(record.id).encode()`; `headers` includes `("litestar_queues_attempt", attempt_ref.encode())`.

Task arguments, keyword arguments, results, and metadata never travel across the broker wire. Injected Pub/Sub client protocols (`PubSubPublisherClient` and `PubSubSubscriberClient`) omit `close()`; owned clients close via `__aexit__` when the backend closes.

Because message brokers provide at-least-once delivery, duplicate or delayed redeliveries are fenced against `retry_count` and `execution_ref` in storage:

- If a duplicate message arrives for a terminal record or an older attempt, the consumer acknowledges and drops it without re-running the task.
- If a consumer crashes while a task is already `running`, stale recovery sweeps (`WorkerConfig.stale_after`, `300.0` seconds by default) reclaim the task after its heartbeat ages out. `QueueMaintenanceService` uses `dispatch_stale_after` only to rotate and republish dispatch reservations for messages that were never claimed. Each broker backend's `repair()` filters candidates by `execution_backend` so it only repairs its own records.
- Broker redelivery timers (SQS visibility, Pub/Sub ack deadline, RabbitMQ consumer timeout) control only transport redelivery. Storage stays the source of truth for task ownership via `expected_retry_count`.
