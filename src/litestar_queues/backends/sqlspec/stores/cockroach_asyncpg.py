"""cockroach_asyncpg SQLSpec queue store."""

from typing import ClassVar

from litestar_queues.backends.sqlspec.stores._dialects import CockroachQueueStore, _AsyncpgJsonCodecMixin

__all__ = ("CockroachAsyncpgQueueStore",)


class CockroachAsyncpgQueueStore(_AsyncpgJsonCodecMixin, CockroachQueueStore):
    """cockroach_asyncpg SQLSpec queue statement store."""

    __slots__ = ()

    table_storage_parameters: "ClassVar[bool]" = False
