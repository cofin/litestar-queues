"""Cloud Tasks control-plane integration tests against the Floci GCP emulator."""

from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import grpc  # type: ignore[import-untyped]
import pytest

from litestar_queues import QueueConfig, QueueService, WorkerConfig, task
from litestar_queues.backends.sqlspec import SQLSpecBackendConfig, SQLSpecQueueBackend
from litestar_queues.execution.cloudtasks import CloudTasksExecutionBackend, CloudTasksExecutionConfig
from litestar_queues.execution.cloudtasks.backend import _create_task_request, _is_already_exists

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator
    from pathlib import Path

    from pytest_databases._service import ContainerService
    from pytest_databases.docker.floci import FlociGCPService

    from litestar_queues.execution.cloudtasks.typing import CloudTasksClient

pytestmark = [pytest.mark.anyio, pytest.mark.xdist_group("floci_gcp_service")]


@pytest.fixture(scope="module")
def floci_cloudtasks_service(
    request: "pytest.FixtureRequest", container_service: "ContainerService"
) -> "Iterator[FlociGCPService]":
    """Start Floci GCP without the HTTP/1.1 compat proxy so gRPC Cloud Tasks works directly.

    Yields:
        A configured ``FlociGCPService`` bound directly to the Floci GCP gRPC/HTTP port.
    """
    from pytest_databases.docker.floci import provide_floci_gcp_service

    with provide_floci_gcp_service(
        container_service,
        image=request.getfixturevalue("floci_gcp_image"),
        project=request.getfixturevalue("floci_gcp_project"),
        resource_prefix=request.getfixturevalue("floci_resource_prefix"),
        isolation_level=request.getfixturevalue("xdist_floci_isolation_level"),
        compat_proxy=False,
        host_port=request.getfixturevalue("floci_gcp_port"),
        timeout=request.getfixturevalue("floci_startup_timeout"),
        tmpfs=request.getfixturevalue("floci_tmpfs"),
        mem_limit=request.getfixturevalue("floci_mem_limit"),
        env=request.getfixturevalue("floci_env"),
        platform=request.getfixturevalue("floci_platform"),
    ) as service:
        yield service


@asynccontextmanager
async def _cloudtasks_emulator_context(
    floci_cloudtasks_service: "FlociGCPService", tmp_path: "Path"
) -> "AsyncIterator[tuple[CloudTasksExecutionConfig, CloudTasksExecutionBackend, SQLSpecQueueBackend, QueueService, Any]]":
    tasks_v2 = pytest.importorskip("google.cloud.tasks_v2")
    transport_mod = pytest.importorskip("google.cloud.tasks_v2.services.cloud_tasks.transports.grpc_asyncio")
    sqlite_mod = pytest.importorskip("sqlspec.adapters.sqlite")

    channel = grpc.aio.insecure_channel(f"{floci_cloudtasks_service.host}:{floci_cloudtasks_service.port}")
    client = tasks_v2.CloudTasksAsyncClient(transport=transport_mod.CloudTasksGrpcAsyncIOTransport(channel=channel))

    project_id = floci_cloudtasks_service.project
    location = "us-central1"
    queue_id = f"lq-{uuid4().hex[:12]}"
    parent = f"projects/{project_id}/locations/{location}"
    queue_path = f"{parent}/queues/{queue_id}"
    await client.create_queue(parent=parent, queue={"name": queue_path})

    execution_config = CloudTasksExecutionConfig(
        project_id=project_id,
        location=location,
        queue_id=queue_id,
        service_url="https://queue-consumer.example.com",
        service_account_email=f"queues@{project_id}.iam.gserviceaccount.com",
        trust_platform_auth=True,
    )
    sqlspec_backend_config = SQLSpecBackendConfig(
        sqlspec_config=sqlite_mod.SqliteConfig(connection_config={"database": str(tmp_path / f"{queue_id}.db")})
    )
    config = QueueConfig(
        queue_backend=sqlspec_backend_config,
        execution_backend=execution_config,
        worker=WorkerConfig(placement="external"),
    )
    queue_backend = SQLSpecQueueBackend(backend_config=sqlspec_backend_config)
    await queue_backend.open()
    await queue_backend.create_schema()
    backend = CloudTasksExecutionBackend(
        config, execution_config=execution_config, client=cast("CloudTasksClient", client)
    )
    try:
        async with QueueService(config, queue_backend=queue_backend, execution_backend=backend) as service:
            yield execution_config, backend, queue_backend, service, client
    finally:
        with suppress(Exception):
            await queue_backend.close()
        with suppress(Exception):
            await client.delete_queue(name=queue_path)
        await client.transport.close()
        await channel.close()


async def test_floci_cloudtasks_dispatch_creates_and_cancel_deletes_task(
    floci_cloudtasks_service: "FlociGCPService", tmp_path: "Path"
) -> "None":
    """Dispatch creates a real Cloud Tasks delivery on Floci and cancel removes it."""
    api_exceptions = pytest.importorskip("google.api_core.exceptions")

    @task("tests.cloudtasks.floci.dispatch_cancel")
    async def sample() -> "str":
        return "ok"

    async with _cloudtasks_emulator_context(floci_cloudtasks_service, tmp_path) as (
        execution_config,
        backend,
        queue_backend,
        service,
        client,
    ):
        due = datetime.now(UTC) + timedelta(hours=1)
        result = await service.enqueue(sample.using(execution_backend="cloudtasks", scheduled_at=due))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        assert record.execution_ref is not None

        remote_task = await client.get_task(name=record.execution_ref)
        assert remote_task.name == record.execution_ref
        assert remote_task.http_request.url == execution_config.target_url
        assert remote_task.http_request.body == f'{{"version":1,"task_id":"{record.id}"}}'.encode()

        cancelled = await backend.cancel_execution(service, record)
        assert cancelled.status == "accepted"

        with pytest.raises(api_exceptions.NotFound):
            await client.get_task(name=record.execution_ref)

        repeat_cancel = await backend.cancel_execution(service, record)
        assert repeat_cancel.status == "already_cancelled"


async def test_floci_cloudtasks_duplicate_create_matches_already_exists_error(
    floci_cloudtasks_service: "FlociGCPService", tmp_path: "Path"
) -> "None":
    """The gRPC AlreadyExists exception from Floci matches the structural detector."""

    @task("tests.cloudtasks.floci.already_exists")
    async def sample() -> "str":
        return "ok"

    async with _cloudtasks_emulator_context(floci_cloudtasks_service, tmp_path) as (
        execution_config,
        _backend,
        queue_backend,
        service,
        client,
    ):
        due = datetime.now(UTC) + timedelta(hours=1)
        result = await service.enqueue(sample.using(execution_backend="cloudtasks", scheduled_at=due))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        assert record.execution_ref is not None

        with pytest.raises(Exception) as caught:
            await client.create_task(request=_create_task_request(execution_config, record, record.execution_ref))

        assert _is_already_exists(caught.value)


async def test_floci_cloudtasks_repair_recreates_missing_delivery(
    floci_cloudtasks_service: "FlociGCPService", tmp_path: "Path"
) -> "None":
    """Deleting a delivery out of band is repaired by one bounded repair pass."""

    @task("tests.cloudtasks.floci.repair")
    async def sample() -> "str":
        return "ok"

    async with _cloudtasks_emulator_context(floci_cloudtasks_service, tmp_path) as (
        _execution_config,
        backend,
        queue_backend,
        service,
        client,
    ):
        due = datetime.now(UTC) + timedelta(hours=1)
        result = await service.enqueue(sample.using(execution_backend="cloudtasks", scheduled_at=due))
        record = await queue_backend.get_task(result.id)
        assert record is not None
        original_ref = record.execution_ref
        assert original_ref is not None

        await client.delete_task(name=original_ref)
        outcome = await backend.repair(service, limit=5)

        assert outcome.changed == 1
        repaired = await queue_backend.get_task(record.id)
        assert repaired is not None
        assert repaired.execution_ref is not None
        assert repaired.execution_ref != original_ref
        recreated = await client.get_task(name=repaired.execution_ref)
        assert recreated.name == repaired.execution_ref
