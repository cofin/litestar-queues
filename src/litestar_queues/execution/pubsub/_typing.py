"""Private structural types for Google Pub/Sub clients."""

from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

__all__ = ("PubSubPublisherClient", "PubSubSubscriberClient")


class PubSubPublisherClient(Protocol):
    """Publisher operations used by the execution backend."""

    async def publish(self, *, request: "dict[str, Any]", timeout: "float") -> "object": ...


class PubSubSubscriberClient(Protocol):
    """Subscriber operations used by the execution backend."""

    def streaming_pull(self, *, requests: "AsyncIterator[Any]") -> "Any": ...

    async def acknowledge(self, *, request: "dict[str, Any]", timeout: "float") -> "object": ...

    async def modify_ack_deadline(self, *, request: "dict[str, Any]", timeout: "float") -> "object": ...
