"""Integration-tier pytest fixtures and pytest-databases plugin registration."""

from contextlib import suppress
from typing import TYPE_CHECKING, cast

import pytest

from tests.integration._backends import QUEUE_BACKENDS, BackendCase, FixtureCtx
from tests.integration._names import table_name_for_test

if TYPE_CHECKING:
    from collections.abc import AsyncIterator
    from pathlib import Path

    from litestar_queues.backends import BaseQueueBackend

_DATABASE_PLUGINS: "tuple[str, ...]" = (
    "cockroachdb",
    "floci",
    "localstack",
    "mssql",
    "mysql",
    "oracle",
    "postgres",
    "pubsub",
    "rabbitmq",
    "redis",
    "redpanda",
    "spanner",
    "valkey",
)


def pytest_configure(config: "pytest.Config") -> "None":
    """Register container fixtures when the integration test dependency is installed."""
    with suppress(ImportError):
        from pytest_databases import register_plugins

        register_plugins(config, *_DATABASE_PLUGINS, ignore_missing=True)


@pytest.fixture
async def queue_backend(request: "pytest.FixtureRequest", tmp_path: "Path") -> "AsyncIterator[BaseQueueBackend]":
    """Yield an opened queue backend parametrized over QUEUE_BACKENDS.

    Service-backed adapters (Postgres, MySQL, Oracle) run against the
    pytest-databases service database and get a unique queue table per test.
    In-process adapters get a unique tmp_path DB file per test.
    """
    case: "BackendCase" = request.param
    for extra in case.extras:
        pytest.importorskip(extra)

    service = None
    if case.service_attr is not None:
        try:
            service = request.getfixturevalue(case.service_attr)
        except Exception as exc:  # noqa: BLE001 - catch arbitrary service fixture failure (e.g. docker unavailability)
            pytest.skip(f"{case.name} requires {case.service_attr} ({exc})")
        if service is None:
            pytest.skip(f"{case.name} requires {case.service_attr} (Docker unavailable)")

    table_name = (
        table_name_for_test("queue_task", case.name, request.node.nodeid) if case.service_attr is not None else None
    )
    ctx = FixtureCtx(tmp_path=tmp_path, service=service, table_name=table_name)

    backend = await case.build(ctx)
    try:
        await backend.open()
        if hasattr(backend, "create_schema"):
            await backend.create_schema()
    except Exception as exc:
        with suppress(Exception):
            await backend.close()
        if _is_missing_arrow_odbc_sql_server_driver(case, exc):
            pytest.skip("arrow-odbc-mssql requires ODBC Driver 18 for SQL Server")
        raise
    except BaseException:
        with suppress(Exception):
            await backend.close()
        raise
    try:
        yield backend
    finally:
        await backend.close()


@pytest.fixture
def queue_backend_case(request: "pytest.FixtureRequest") -> "BackendCase":
    """Return the ``BackendCase`` backing the active ``queue_backend`` parametrization.

    Lets capability-sensitive tests (e.g. concurrency, which single-writer
    sync drivers cannot satisfy) introspect the case without re-parametrizing.
    """
    return cast("BackendCase", request.node.callspec.params["queue_backend"])


def pytest_generate_tests(metafunc: "pytest.Metafunc") -> "None":
    """Parametrize any test consuming the `queue_backend` fixture across QUEUE_BACKENDS.

    Service-backed cases are marked with an xdist group so tests sharing one
    Docker service run serially per service fixture.
    """
    if "queue_backend" in metafunc.fixturenames:
        params = []
        for case in QUEUE_BACKENDS:
            marks: "list[pytest.MarkDecorator]" = []
            if case.service_attr is not None:
                marks.append(pytest.mark.xdist_group(case.service_attr))
            params.append(pytest.param(case, marks=marks, id=case.name))
        metafunc.parametrize("queue_backend", params, indirect=True)


def _is_missing_arrow_odbc_sql_server_driver(case: "BackendCase", exc: "Exception") -> "bool":
    return (
        case.name == "arrow-odbc-mssql" and "ODBC Driver 18 for SQL Server" in str(exc) and "file not found" in str(exc)
    )
