import pytest

from litestar_queues import QueueConfig
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.execution.rabbitmq import RabbitMQExecutionConfig
from litestar_queues.execution.rabbitmq.config import _execution_config_from_queue_config


@pytest.mark.parametrize(
    "overrides",
    [
        {"amqp_url": ""},
        {"amqp_url": "http://localhost"},
        {"amqp_url": "amqp://localhost", "queue_name": ""},
        {"amqp_url": "amqp://localhost", "dispatch_stale_after": 0},
        {"amqp_url": "amqp://localhost", "api_timeout": 0},
        {"amqp_url": "amqp://localhost", "delayed_retry_min_ms": 0},
        {"amqp_url": "amqp://localhost", "delayed_retry_min_ms": 2, "delayed_retry_max_ms": 1},
        {"amqp_url": "amqp://localhost", "consumer_timeout_ms": 0},
    ],
)
def test_rabbitmq_config_rejects_invalid_values(overrides: "dict[str, object]") -> "None":
    with pytest.raises(QueueConfigurationError):
        RabbitMQExecutionConfig(**overrides)  # type: ignore[arg-type]


def test_rabbitmq_config_defaults() -> "None":
    config = RabbitMQExecutionConfig(amqp_url="amqps://rabbit.example/vhost")

    assert config.queue_name is None
    assert config.declare_queue is True
    assert config.delayed_retry_type == "returned"
    assert config.delayed_retry_min_ms == 1_000
    assert config.delayed_retry_max_ms == 30_000
    assert config.consumer_timeout_ms is None
    assert "rabbit.example" not in repr(config)


def test_rabbitmq_config_resolves_from_execution_backends_mapping() -> "None":
    execution_config = RabbitMQExecutionConfig(amqp_url="amqps://rabbit.example/vhost")
    queue_config = QueueConfig(
        namespace="demo", execution_backend="local", execution_backends={"rabbitmq": execution_config}
    )

    resolved = _execution_config_from_queue_config(queue_config)

    assert resolved.queue_name == "demo-rabbitmq"
    assert resolved.amqp_url == execution_config.amqp_url


def test_rabbitmq_backend_standalone_default_fills_queue_name() -> "None":
    from litestar_queues.execution.rabbitmq import RabbitMQExecutionBackend

    backend = RabbitMQExecutionBackend(execution_config=RabbitMQExecutionConfig(amqp_url="amqps://rabbit.example/"))
    assert backend.execution_config.queue_name == "litestar-queues-rabbitmq"
