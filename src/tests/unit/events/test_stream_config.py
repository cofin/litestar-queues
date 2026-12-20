from dataclasses import fields
from typing import get_type_hints

import pytest

from litestar_queues import WorkerConfig
from litestar_queues.events import EventStreamConfig
from litestar_queues.exceptions import QueueConfigurationError


def test_event_stream_config_defaults() -> "None":
    from litestar_queues.events import EventStreamConfig

    config = EventStreamConfig()

    assert config.transports == {"sse", "websocket"}
    assert config.path == "/queues/events"
    assert config.guards is None
    assert config.channel_authorizer is None
    assert config.unauthenticated_access == "warn"
    assert config.scopes == {"task", "queue", "worker", "global", "custom"}
    assert config.heartbeat_interval == 25.0
    assert config.replay_limit == 0
    assert config.max_stream_duration is None
    assert config.retry_ms is None
    assert config.include_in_schema is False
    assert config.opt is None


@pytest.mark.parametrize("invalid_duration", [0.0, -1.0, float("inf"), float("nan")])
def test_event_stream_config_rejects_non_positive_max_stream_duration(invalid_duration: float) -> "None":
    from litestar_queues.events import EventStreamConfig

    with pytest.raises(QueueConfigurationError, match="max_stream_duration"):
        EventStreamConfig(max_stream_duration=invalid_duration)


@pytest.mark.parametrize("invalid_retry", [0, -100, False, True])
def test_event_stream_config_rejects_non_positive_retry_ms(invalid_retry: int) -> "None":
    from litestar_queues.events import EventStreamConfig

    with pytest.raises(QueueConfigurationError, match="retry_ms"):
        EventStreamConfig(retry_ms=invalid_retry)


@pytest.mark.parametrize("invalid_policy", ["deny", "", None])
def test_event_stream_config_rejects_invalid_unauthenticated_access(invalid_policy: object) -> "None":
    with pytest.raises(QueueConfigurationError, match="unauthenticated_access"):
        EventStreamConfig(unauthenticated_access=invalid_policy)  # type: ignore[arg-type]


@pytest.mark.parametrize("invalid_interval", [-1.0, float("inf"), float("nan"), True, False])
def test_event_stream_config_rejects_invalid_heartbeat_interval(invalid_interval: float) -> "None":
    with pytest.raises(QueueConfigurationError, match="heartbeat_interval"):
        EventStreamConfig(heartbeat_interval=invalid_interval)


@pytest.mark.parametrize("invalid_replay", [-1, True, False, 1.5])
def test_event_stream_config_rejects_invalid_replay_limit(invalid_replay: object) -> "None":
    with pytest.raises(QueueConfigurationError, match="replay_limit"):
        EventStreamConfig(replay_limit=invalid_replay)  # type: ignore[arg-type]


def test_event_stream_config_type_hints_resolve() -> "None":
    from litestar_queues.events.stream_config import ChannelAuthorizer, EventStreamConfig

    hints = get_type_hints(EventStreamConfig)

    assert hints["channel_authorizer"] == ChannelAuthorizer | None


def test_queue_config_carries_stream_config() -> "None":
    import litestar_queues
    from litestar_queues.config import QueueConfig
    from litestar_queues.events import EventStreamConfig

    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")

    assert config.events is None
    assert litestar_queues.EventStreamConfig is EventStreamConfig


def test_queue_config_sub_config_field_defaults() -> "None":
    import litestar_queues
    from litestar_queues.config import QueueConfig
    from litestar_queues.events import EventDeliveryConfig, EventHistoryConfig
    from litestar_queues.observability import ObservabilityConfig

    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")
    field_names = {field.name for field in fields(QueueConfig)}

    assert config.events is None
    assert config.observability is None
    assert EventHistoryConfig().memory_capacity == 1000
    assert litestar_queues.EventDeliveryConfig is EventDeliveryConfig
    assert litestar_queues.EventHistoryConfig is EventHistoryConfig
    assert ObservabilityConfig is not None
    assert {"events", "observability"}.issubset(field_names)
    assert {"event", "event_stream", "event_log"}.isdisjoint(field_names)


def test_queue_config_disables_all_event_capabilities_by_absence() -> "None":
    from litestar_queues.config import QueueConfig

    assert QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", events=None).events is None


def test_event_log_config_requires_positive_memory_capacity() -> "None":
    from litestar_queues.events import EventHistoryConfig

    with pytest.raises(QueueConfigurationError, match="memory_capacity"):
        EventHistoryConfig(memory_capacity=0)
