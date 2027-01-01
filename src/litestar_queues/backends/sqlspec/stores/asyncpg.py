"""asyncpg SQLSpec queue store."""

from typing import ClassVar

from litestar_queues.backends.sqlspec.stores._dialects import PostgresQueueStore, _AsyncpgJsonCodecMixin

__all__ = ("AsyncpgQueueStore",)


class AsyncpgQueueStore(_AsyncpgJsonCodecMixin, PostgresQueueStore):
    """asyncpg-specific SQLSpec queue statement store."""

    __slots__ = ()

    table_storage_parameters: "ClassVar[bool]" = True
