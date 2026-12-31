"""Create all Litestar Queues tables.

This revision is only discoverable when the queue extension is registered, and
registration happens only when the library owns the queue schema. The stores it
builds are therefore always schema-managing.
"""

from typing import TYPE_CHECKING, Any, cast

from sqlspec.exceptions import MigrationError, SQLSpecError

from litestar_queues.backends.sqlspec.extension import QUEUE_EXTENSION_NAME
from litestar_queues.backends.sqlspec.migrations.reconcile import _resolve_queue_stores
from litestar_queues.exceptions import QueueConfigurationError

if TYPE_CHECKING:
    from sqlspec.migrations.context import MigrationContext

    from litestar_queues.backends.sqlspec.stores.base import SQLSpecQueueStore

__all__ = ("down", "up")


async def up(context: "MigrationContext | None" = None) -> "list[str]":
    """Return SQL statements that provision every queue-owned table."""
    statements: list[str] = []
    for store in _migration_stores(context):
        statements.extend(store.create_statements())
    return statements


async def down(context: "MigrationContext | None" = None) -> "list[str]":
    """Return SQL statements that drop every queue-owned table."""
    statements: list[str] = []
    for store in reversed(_migration_stores(context)):
        statements.extend(store.drop_statements())
    return statements


def _migration_stores(context: "MigrationContext | None") -> "list[SQLSpecQueueStore]":
    if context is None or context.config is None:
        msg = "Migration context with SQLSpec adapter configuration is required"
        raise SQLSpecError(msg)
    config = cast("Any", context.config)
    extension_config = config.extension_config or {}
    queue_settings = dict(extension_config.get(QUEUE_EXTENSION_NAME, {}) or {})
    try:
        return _resolve_queue_stores(config, queue_settings)
    except MigrationError:
        raise
    except (QueueConfigurationError, SQLSpecError, KeyError, ValueError, TypeError) as exc:
        raise MigrationError(str(exc)) from exc
