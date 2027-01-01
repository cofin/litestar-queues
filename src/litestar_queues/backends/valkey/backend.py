"""Valkey queue backend.

The Valkey wire protocol is API-compatible with Redis, so this backend
inherits the full ``RedisQueueBackend`` implementation and only overrides
the client factory (uses ``valkey.asyncio`` instead of ``redis.asyncio``)
plus the ``_backend_name`` ClassVar that drives lock-name error messages
and the ``valkey-pubsub`` notification capability label.
"""

from typing import TYPE_CHECKING, Any, ClassVar, cast

from litestar_queues.backends.redis.backend import RedisQueueBackend
from litestar_queues.backends.valkey.config import ValkeyBackendConfig
from litestar_queues.exceptions import MissingDependencyError

if TYPE_CHECKING:
    from litestar_queues.backends._protocol import ClientLike
    from litestar_queues.config import QueueConfig

__all__ = ("ValkeyQueueBackend",)


class ValkeyQueueBackend(RedisQueueBackend):
    """Valkey-backed queue backend."""

    __slots__ = ()

    _backend_name: "ClassVar[str]" = "valkey"

    def __init__(
        self, config: "QueueConfig | None" = None, *, backend_config: "ValkeyBackendConfig | None" = None
    ) -> "None":
        backend_config = backend_config or ValkeyBackendConfig()
        super().__init__(config=config, backend_config=cast("Any", backend_config))

    def _create_client(self, url: "str") -> "ClientLike":
        try:
            from valkey import asyncio as valkey_asyncio
        except ModuleNotFoundError as exc:
            if exc.name == "valkey" or (exc.name is not None and exc.name.startswith("valkey.")):
                package = "valkey"
                raise MissingDependencyError(package, package) from exc
            raise

        from_url = cast("Any", valkey_asyncio.from_url)
        return cast("ClientLike", from_url(url, decode_responses=True))
