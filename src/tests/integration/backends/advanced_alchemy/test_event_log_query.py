"""Advanced Alchemy event-history query, summary, and filtered retention."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

pytest.importorskip("advanced_alchemy")
pytest.importorskip("aiosqlite")

from litestar_queues.backends.advanced_alchemy import SQLAlchemyBackend, SQLAlchemyBackendConfig
from litestar_queues.backends.advanced_alchemy.event_log import AdvancedAlchemyQueueEventLog
from litestar_queues.backends.advanced_alchemy.service import QueueEventLogService
from litestar_queues.events import (
    EventHistoryConfig,
    EventHistoryExtraColumn,
    QueueEvent,
    QueueEventActor,
    QueueEventQuery,
)
from litestar_queues.exceptions import QueueConfigurationError
from tests.integration.backends.advanced_alchemy._aa_schema import create_tables
from tests.integration.backends.advanced_alchemy.test_event_log import AAEventQueueEvent, _sqlite_config

pytestmark = pytest.mark.anyio

DIMENSIONS = ("stage", "scope", "scope_key", "actor", "entity")

BASE = datetime(2026, 1, 1, tzinfo=UTC)


def test_event_history_mixin_declares_dimensions() -> "None":
    columns = set(AAEventQueueEvent.__table__.columns.keys())
    indexes = {str(index.name) for index in AAEventQueueEvent.__table__.indexes if index.name}  # type: ignore[attr-defined]

    assert set(DIMENSIONS) <= columns
    assert any(name.endswith("_scope_key") for name in indexes)
    assert any(name.endswith("_entity") for name in indexes)


def _event(event_id: str, *, offset: int, **kwargs: object) -> QueueEvent:
    return QueueEvent(
        id=event_id,
        type=kwargs.pop("type", "task.log"),  # type: ignore[arg-type]
        scope=kwargs.pop("scope", "task"),  # type: ignore[arg-type]
        task_id="t-1",
        task_name="tasks.demo",
        occurred_at=BASE + timedelta(seconds=offset),
        **kwargs,  # type: ignore[arg-type]
    )


@asynccontextmanager
async def _log(tmp_path: Path, *events: QueueEvent) -> AsyncIterator[AdvancedAlchemyQueueEventLog]:
    db_path = tmp_path / f"aa-event-history-{len(events)}.db"
    sqlalchemy_config = _sqlite_config(db_path)
    await create_tables(sqlalchemy_config, AAEventQueueEvent)

    event_history_config = EventHistoryConfig()
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=sqlalchemy_config, event_history_model_class=AAEventQueueEvent
        )
    )

    await backend.open()

    log = backend.get_event_log(event_history_config)
    assert isinstance(log, AdvancedAlchemyQueueEventLog)

    try:
        for event in events:
            await log.publish_event(event)
        await log.flush_events()
        yield log
    finally:
        await backend.close()


async def test_query_filters_on_every_dimension(tmp_path: Path) -> None:
    async with _log(
        tmp_path,
        _event("a", offset=0, scope_key="acme", level="error"),
        _event("b", offset=1, scope_key="other", level="error"),
        _event("c", offset=2, scope_key="acme", level="info"),
    ) as log:
        page = await log.query_events(QueueEventQuery(scope_key="acme", level="error"))

    assert [record.event_id for record in page.items] == ["a"]


async def test_query_orders_and_pages_stably(tmp_path: Path) -> None:
    async with _log(tmp_path, *[_event(str(index), offset=index) for index in range(5)]) as log:
        first = await log.query_events(QueueEventQuery(limit=2))
        second = await log.query_events(QueueEventQuery(limit=2, offset=2))
        descending = await log.query_events(QueueEventQuery(order="desc", limit=2))
        empty = await log.query_events(QueueEventQuery(limit=2, offset=50))

    assert [r.event_id for r in first.items] == ["0", "1"] and first.total == 5
    assert [r.event_id for r in second.items] == ["2", "3"]
    assert [r.event_id for r in descending.items] == ["4", "3"]
    assert empty.items == [] and empty.total == 5


async def test_summaries_are_scoped_and_rank_levels(tmp_path: Path) -> None:
    async with _log(
        tmp_path,
        _event("a", offset=0, scope_key="acme", level="info", message="one", payload={"stage": "load"}),
        _event("b", offset=1, scope_key="acme", level="error", message="two", payload={"stage": "load"}),
        _event("c", offset=2, scope_key="other", level="critical", payload={"stage": "load"}),
    ) as log:
        summaries = await log.summarize_stages(QueueEventQuery(scope_key="acme"))

    assert len(summaries) == 1
    assert summaries[0].stage == "load"
    assert summaries[0].event_count == 2
    assert summaries[0].latest_message == "two"
    assert summaries[0].worst_level == "error"


async def test_summary_rejects_pagination(tmp_path: Path) -> None:
    from litestar_queues.exceptions import QueueConfigurationError

    async with _log(tmp_path, _event("a", offset=0)) as log:
        with pytest.raises(QueueConfigurationError):
            await log.summarize_stages(QueueEventQuery(limit=1))


async def test_filtered_bounded_cleanup_converges_and_spares_unmatched(tmp_path: Path) -> None:
    async with _log(
        tmp_path,
        *[_event(f"m{index}", offset=index, scope_key="acme") for index in range(5)],
        *[_event(f"u{index}", offset=index, scope_key="other") for index in range(3)],
    ) as log:
        cutoff = BASE + timedelta(hours=1)
        match = QueueEventQuery(scope_key="acme")
        deleted = [await log.cleanup_events(before=cutoff, match=match, limit=2) for _ in range(4)]
        remaining = await log.query_events()

    assert deleted == [2, 2, 1, 0]
    assert {record.scope_key for record in remaining.items} == {"other"}
    assert len(remaining.items) == 3


async def test_exclude_implements_first_match_wins(tmp_path: Path) -> None:
    async with _log(
        tmp_path,
        _event("a", offset=0, scope_key="acme", level="error"),
        _event("b", offset=1, scope_key="acme", level="info"),
    ) as log:
        cutoff = BASE + timedelta(hours=1)
        deleted = await log.cleanup_events(
            before=cutoff, match=QueueEventQuery(scope_key="acme"), exclude=(QueueEventQuery(level="error"),)
        )
        remaining = await log.query_events()

    assert deleted == 1
    assert [record.event_id for record in remaining.items] == ["a"]


async def test_exclude_with_empty_query_deletes_nothing(tmp_path: Path) -> None:
    async with _log(tmp_path, _event("a", offset=0), _event("b", offset=1)) as log:
        deleted = await log.cleanup_events(before=BASE + timedelta(hours=1), exclude=(QueueEventQuery(),))
        remaining = await log.query_events()

    assert deleted == 0
    assert [record.event_id for record in remaining.items] == ["a", "b"]


async def test_summary_rejects_descending_order_and_handles_null_stage(tmp_path: Path) -> None:
    async with _log(
        tmp_path,
        _event("a", offset=0, level="info", message="unstaged-old"),
        _event("b", offset=1, level="error", message="unstaged-new"),
        _event("c", offset=2, level="warning", message="load-only", payload={"stage": "load"}),
    ) as log:
        with pytest.raises(QueueConfigurationError):
            await log.summarize_stages(QueueEventQuery(order="desc"))
        summaries = await log.summarize_stages()

    assert [
        (summary.stage, summary.event_count, summary.latest_message, summary.worst_level) for summary in summaries
    ] == [(None, 2, "unstaged-new", "error"), ("load", 1, "load-only", "warning")]


async def test_query_events_validates_and_filters_extras_and_aligns_empty_limit(tmp_path: Path) -> None:
    db_path = tmp_path / "aa-event-extras.db"
    sqlalchemy_config = _sqlite_config(db_path)
    await create_tables(sqlalchemy_config, AAEventQueueEvent)
    event_history_config = EventHistoryConfig(
        extra_columns=(EventHistoryExtraColumn(name="tenant", source="tenant_id"),)
    )
    backend = SQLAlchemyBackend(
        backend_config=SQLAlchemyBackendConfig(
            sqlalchemy_config=sqlalchemy_config, event_history_model_class=AAEventQueueEvent
        )
    )
    await backend.open()
    log = backend.get_event_log(event_history_config)
    try:
        empty_page = await log.query_events()
        assert empty_page.total == 0
        assert empty_page.limit == 0

        await log.publish_event(
            _event("e1", offset=0, actor=QueueEventActor(type="user", id="u1"), payload={"tenant_id": "acme"})
        )
        await log.publish_event(
            _event("e2", offset=1, actor=QueueEventActor(type="service", id="s1"), payload={"tenant_id": "other"})
        )
        await log.flush_events()

        by_tenant = await log.query_events(extra={"tenant": "acme"})
        by_actor = await log.query_events(extra={"actor_id": "s1"})
        assert [record.event_id for record in by_tenant.items] == ["e1"]
        assert by_tenant.limit == 1
        assert [record.event_id for record in by_actor.items] == ["e2"]
        with pytest.raises(QueueConfigurationError):
            await log.query_events(extra={"unknown": "x"})
    finally:
        await backend.close()


def test_record_from_model_does_not_mutate_detail_json() -> None:
    payload = {"stage": "load", "__extra__": "not-a-mapping"}
    model = AAEventQueueEvent(
        event_id="ev-1", event_type="task.log", detail_json=payload, occurred_at=BASE, created_at=BASE
    )

    record = QueueEventLogService.record_from_model(model)

    assert record.detail == {"stage": "load"}
    assert record.extra == {}
    assert payload == {"stage": "load", "__extra__": "not-a-mapping"}


async def test_summary_breaks_equal_rank_worst_level_ties_by_newest_event(tmp_path: Path) -> None:
    async with _log(
        tmp_path,
        _event("e1", offset=0, sequence=1, level="ERROR", payload={"stage": "extract"}),
        _event("e2", offset=1, sequence=2, level="error", payload={"stage": "extract"}),
        _event("e3", offset=2, sequence=3, level="debug", payload={"stage": "extract"}),
    ) as log:
        summaries = await log.summarize_stages()

    assert [(summary.stage, summary.worst_level) for summary in summaries] == [("extract", "error")]
