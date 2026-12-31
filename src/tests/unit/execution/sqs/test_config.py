import pytest

from litestar_queues import QueueConfig
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.execution.sqs import SqsExecutionConfig
from litestar_queues.execution.sqs.config import _execution_config_from_queue_config


@pytest.mark.parametrize(
    "overrides",
    [
        {"queue_url": ""},
        {"queue_url": "url", "wait_time_seconds": 21},
        {"queue_url": "url", "receive_batch_size": 0},
        {"queue_url": "url", "visibility_timeout": 43_201},
        {"queue_url": "url", "visibility_timeout": 30, "visibility_extension_interval": 30},
        {"queue_url": "url", "dispatch_stale_after": 0},
        {"queue_url": "url", "api_timeout": 0},
        {"queue_url": "url", "message_group_id": "group"},
    ],
)
def test_sqs_config_rejects_invalid_aws_and_cross_field_values(overrides: "dict[str, object]") -> "None":
    with pytest.raises(QueueConfigurationError):
        SqsExecutionConfig(**overrides)  # type: ignore[arg-type]


def test_sqs_config_defaults_match_long_poll_consumer_contract() -> "None":
    config = SqsExecutionConfig(queue_url="https://sqs.us-east-1.amazonaws.com/123/queue")

    assert config.wait_time_seconds == 20
    assert config.receive_batch_size == 10
    assert config.visibility_timeout == 60
    assert config.visibility_extension_interval == 30
    assert config.dispatch_stale_after == 60
    assert config.api_timeout == 30


def test_sqs_config_resolves_from_execution_backends_mapping() -> "None":
    execution_config = SqsExecutionConfig(queue_url="https://sqs.us-east-1.amazonaws.com/123/queue")
    queue_config = QueueConfig(execution_backend="local", execution_backends={"sqs": execution_config})

    assert _execution_config_from_queue_config(queue_config) is execution_config


def test_sqs_config_strips_queue_url_allows_zero_visibility_and_rejects_one() -> "None":
    config = SqsExecutionConfig(queue_url="  https://sqs.us-east-1.amazonaws.com/123/queue  ", visibility_timeout=0)
    assert config.queue_url == "https://sqs.us-east-1.amazonaws.com/123/queue"
    assert config.visibility_timeout == 0

    with pytest.raises(QueueConfigurationError, match="visibility_timeout"):
        SqsExecutionConfig(queue_url="https://sqs.us-east-1.amazonaws.com/123/queue", visibility_timeout=1)
