"""Advanced Alchemy queue task repository."""

from functools import lru_cache
from typing import TYPE_CHECKING, Any, TypeVar, cast

from advanced_alchemy.repository import SQLAlchemyAsyncRepository

if TYPE_CHECKING:
    from litestar_queues.backends.advanced_alchemy.mixins import (
        QueueEventHistoryModelMixin,
        QueueTaskModelMixin,
        QueueTaskReservationModelMixin,
    )

__all__ = ("QueueEventLogRepository", "QueueTaskRepository", "QueueTaskReservationRepository")

_ClassT = TypeVar("_ClassT", bound=type[Any])
_MAX_MODEL_SUBCLASS_CACHE = 128


class QueueTaskRepository(SQLAlchemyAsyncRepository[Any]):
    """Repository for queue task records."""

    @classmethod
    def for_model(cls, model_class: "type[QueueTaskModelMixin]") -> 'type["QueueTaskRepository"]':
        """Return a repository subclass bound to ``model_class``."""
        return _cached_model_subclass(cls, model_class, {"model_type": model_class})


class QueueEventLogRepository(SQLAlchemyAsyncRepository[Any]):
    """Repository for queue event-history records."""

    @classmethod
    def for_model(cls, model_class: "type[QueueEventHistoryModelMixin]") -> 'type["QueueEventLogRepository"]':
        """Return a repository subclass bound to ``model_class``."""
        return _cached_model_subclass(cls, model_class, {"model_type": model_class})


class QueueTaskReservationRepository(SQLAlchemyAsyncRepository[Any]):
    """Repository for forever-uniqueness reservations."""

    @classmethod
    def for_model(cls, model_class: "type[QueueTaskReservationModelMixin]") -> 'type["QueueTaskReservationRepository"]':
        """Return a repository subclass bound to ``model_class``."""
        return _cached_model_subclass(cls, model_class, {"model_type": model_class})


@lru_cache(maxsize=_MAX_MODEL_SUBCLASS_CACHE)
def _build_model_subclass(
    base_cls: "type[Any]", model_class: "type[Any]", attr_items: "tuple[tuple[str, Any], ...]"
) -> "type[Any]":
    return cast("type[Any]", type(f"{base_cls.__name__}For{model_class.__name__}", (base_cls,), dict(attr_items)))


def _cached_model_subclass(base_cls: "_ClassT", model_class: "type[Any]", attrs: "dict[str, Any]") -> "_ClassT":
    return cast("_ClassT", _build_model_subclass(cast("Any", base_cls), cast("Any", model_class), tuple(attrs.items())))
