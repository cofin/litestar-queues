import pytest

from litestar_queues.events import EventBufferConfig
from litestar_queues.exceptions import QueueConfigurationError


def test_buffer_defaults() -> None:
    from litestar_queues.events import EventBufferConfig

    config = EventBufferConfig()

    assert config.batch_size == 20
    assert config.flush_interval == 0.5
    assert config.max_pending == 2000
    assert config.overflow == "drop_oldest"


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"batch_size": 0}, "batch_size"),
        ({"batch_size": True}, "batch_size"),
        ({"batch_size": 1.5}, "batch_size"),
        ({"flush_interval": 0}, "flush_interval"),
        ({"flush_interval": float("nan")}, "flush_interval"),
        ({"flush_interval": float("inf")}, "flush_interval"),
        ({"flush_interval": True}, "flush_interval"),
        ({"max_pending": 0}, "max_pending"),
        ({"max_pending": False}, "max_pending"),
        ({"overflow": "discard"}, "overflow"),
    ],
)
def test_buffer_config_validation(kwargs: "dict[str, object]", match: "str") -> None:
    with pytest.raises(QueueConfigurationError, match=match):
        EventBufferConfig(**kwargs)  # type: ignore[arg-type]


def test_event_config_buffer_default_factory() -> None:
    from litestar_queues.events import EventBufferConfig, EventDeliveryConfig

    first = EventDeliveryConfig()
    second = EventDeliveryConfig()

    assert isinstance(first.buffer, EventBufferConfig)
    assert first.buffer is not second.buffer


def test_event_buffer_config_is_publicly_exported() -> None:
    import litestar_queues
    from litestar_queues.events import EventBufferConfig

    assert litestar_queues.EventBufferConfig is EventBufferConfig
    assert "EventBufferConfig" in litestar_queues.__all__
