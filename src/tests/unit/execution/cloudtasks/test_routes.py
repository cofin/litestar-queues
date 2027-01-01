"""What the delivery route owes Cloud Tasks, and what it must never owe it.

Cloud Tasks reads one thing off a response: whether it was 2xx. Every other
status is a signal to deliver the same task again on the queue's retry policy.
That inverts the usual HTTP instinct. A 404 for a record that no longer exists,
or a 409 for a delivery that lost its claim, would each be honest and each would
put Google into a redelivery loop over an answer that can never change.

So the route acknowledges every outcome the queue reached durably -- including
the failures -- and reserves a retryable status for the one case where the same
delivery genuinely should arrive again: the queue could not be reached, or the
retry it just scheduled never made it to Google.

The one thing the route never acknowledges is a request it could not
authenticate or parse, because that is a deployment fault an operator has to
see rather than a queue outcome.
"""

import threading
import time
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

import pytest
from litestar import Litestar
from litestar.exceptions import NotAuthorizedException
from litestar.testing import AsyncTestClient

from litestar_queues import QueueConfig, QueueMaintenanceConfig, QueuePlugin, QueueService, WorkerConfig, task
from litestar_queues import consumer as consumer_module
from litestar_queues import models as models_module
from litestar_queues.backends.base import EXTERNAL_DISPATCH_RESERVATION_PREFIX
from litestar_queues.backends.memory import backend as memory_backend_module
from litestar_queues.consumer import TaskExitCode
from litestar_queues.exceptions import QueueDispatchError
from litestar_queues.execution.cloudrun import CloudRunExecutionConfig
from litestar_queues.execution.cloudtasks import oidc as cloudtasks_oidc
from litestar_queues.execution.cloudtasks import routes as routes_module
from tests.unit.execution.cloudtasks._fakes import FakeCloudTasksClient

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator

    from litestar.connection import ASGIConnection
    from litestar.handlers.base import BaseRouteHandler

    from litestar_queues.execution.cloudtasks import CloudTasksExecutionConfig
    from litestar_queues.models import QueuedTaskRecord
    from tests.unit.execution.cloudtasks._fakes import CreateCall

pytestmark = pytest.mark.anyio

HTTP_NO_CONTENT = 204
HTTP_BAD_REQUEST = 400
HTTP_UNAUTHORIZED = 401
HTTP_NOT_FOUND = 404
HTTP_UNAVAILABLE = 503

SUCCEEDS = "cloudtasks.route_succeeds"
FAILS_TERMINALLY = "cloudtasks.route_fails_terminally"
FAILS_THEN_RETRIES = "cloudtasks.route_fails_then_retries"
NEVER_REGISTERED = "cloudtasks.route_never_registered"
RECOVERABLE = "cloudtasks.route_recoverable"

executions: "list[str]" = []


@task(SUCCEEDS)
async def succeeds() -> "None":
    """A task that completes, so the delivery has a durable success to report."""
    executions.append(SUCCEEDS)


@task(FAILS_TERMINALLY, retries=0)
async def fails_terminally() -> "None":
    """A task with no retries left, so failing it is a terminal outcome.

    Raises:
        RuntimeError: Always.
    """
    executions.append(FAILS_TERMINALLY)
    msg = "this task always fails"
    raise RuntimeError(msg)


@task(FAILS_THEN_RETRIES, retries=3)
async def fails_then_retries() -> "None":
    """A task whose failure returns the record to pending for another attempt.

    Raises:
        RuntimeError: Always.
    """
    executions.append(FAILS_THEN_RETRIES)
    msg = "this task fails but has attempts left"
    raise RuntimeError(msg)


@task(RECOVERABLE, retries=2, requeue_on_stale=True)
async def recoverable() -> "None":
    """A task whose record may be returned to the queue if its consumer is lost.

    Recovery requeues only a record that still has an attempt left, so this one
    is declared with retries to spare.
    """
    executions.append(RECOVERABLE)


@pytest.fixture(autouse=True)
def _register_route_tasks() -> "None":
    """Undo the suite-wide registry reset for this module's tasks.

    A delivery only carries an id, so the consumer resolves the record's task
    name out of the registry. These tasks are declared once at module scope and
    put back per test, which is also what a real consumer process does when it
    imports its task modules at startup.
    """
    from litestar_queues.task import get_task_registry

    executions.clear()
    registry = get_task_registry()
    for task_obj in (succeeds, fails_terminally, fails_then_retries, recoverable):
        registry[task_obj.name] = task_obj


def _deny_everything(connection: "ASGIConnection[Any, Any, Any, Any]", handler: "BaseRouteHandler") -> "None":
    """Reject every caller.

    Raises:
        NotAuthorizedException: Always.
    """
    del connection, handler
    raise NotAuthorizedException


class Delivery:
    """One running consumer application and the transport that feeds it."""

    __slots__ = ("http", "path", "plugin", "tasks")

    def __init__(
        self, http: "AsyncTestClient[Litestar]", tasks: "FakeCloudTasksClient", plugin: "QueuePlugin", path: "str"
    ) -> "None":
        self.http = http
        self.tasks = tasks
        self.plugin = plugin
        self.path = path

    @property
    def service(self) -> "QueueService":
        """The queue service the application opened."""
        return self.plugin.get_service()

    async def deliver(self, task_id: "UUID | str", *, version: "int" = 1, **kwargs: "Any") -> "Any":
        """POST one well-formed delivery for a task id.

        Returns:
            The consumer's HTTP response.
        """
        return await self.http.post(self.path, json={"version": version, "task_id": str(task_id)}, **kwargs)

    async def record(self, task_id: "UUID") -> "QueuedTaskRecord | None":
        """Read a record back out of the store.

        Returns:
            The current record, or ``None`` when it is gone.
        """
        return await self.service.get_task(task_id)


@pytest.fixture
def shared_store() -> "Iterator[str]":
    """Register a backend name whose every construction is the same store.

    Cloud Run runs several consumer instances against one database, and each of
    them builds its own backend object. Returning one instance is how a
    single-process test can tell "two applications, one queue" apart from "two
    applications, two queues".

    Yields:
        The registered queue backend name.
    """
    from litestar_queues.backends.factory import _queue_backend_registry
    from litestar_queues.backends.memory import InMemoryQueueBackend

    class _SharedStandIn(InMemoryQueueBackend):
        """The store itself. Unslotted so a test can patch a method onto it."""

    store = _SharedStandIn()

    class _OneStore(_SharedStandIn):
        """Hands back the one store. Never initialized: it is not an instance of itself."""

        def __new__(cls, *args: "Any", **kwargs: "Any") -> "_SharedStandIn":  # type: ignore[misc]
            del args, kwargs
            return store

    name = "selftest-one-store"
    _queue_backend_registry[name] = _OneStore
    yield name
    _queue_backend_registry.pop(name, None)


@pytest.fixture
async def delivery(
    shared_store: "str",
    cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]",
    monkeypatch: "pytest.MonkeyPatch",
) -> "AsyncIterator[Callable[..., Any]]":
    """Build running consumer applications that shut down with the test.

    The Google client is injected through the backend's own lazy import rather
    than passed in, so these tests exercise the same client resolution a real
    deployment uses.

    Yields:
        A factory taking queue-config and Cloud Tasks-config overrides.
    """
    from litestar_queues.execution.cloudtasks import backend as cloud_tasks_backend
    from tests.unit.execution.cloudtasks._fakes import FakeCloudTasksClient

    stack = AsyncExitStack()

    async def build(
        *,
        execution_backend: "Any" = None,
        app_guards: "tuple[Any, ...]" = (),
        queue_backend: "str | None" = None,
        initialize_schedules: "bool" = True,
        **overrides: "Any",
    ) -> "Delivery":
        tasks = FakeCloudTasksClient()
        monkeypatch.setattr(
            cloud_tasks_backend,
            "import_module",
            lambda _module_path: SimpleNamespace(CloudTasksAsyncClient=lambda: tasks),
        )
        execution = cloud_tasks_config(**overrides) if execution_backend is None else execution_backend
        plugin = QueuePlugin(
            QueueConfig(
                queue_backend=queue_backend or shared_store,
                execution_backend=execution,
                worker=WorkerConfig(placement="external"),
                maintenance=QueueMaintenanceConfig(),
                initialize_schedules=initialize_schedules,
            )
        )
        app = Litestar(plugins=[plugin], guards=list(app_guards))
        http = await stack.enter_async_context(AsyncTestClient(app=app))
        path = getattr(execution, "route_path", "/_litestar-queues/cloud-tasks")
        return Delivery(http, tasks, plugin, path)

    yield build

    await stack.aclose()


async def test_a_cloud_tasks_queue_exposes_a_delivery_route(delivery: "Callable[..., Any]") -> "None":
    live = await delivery()

    record = await live.service.enqueue(succeeds)
    response = await live.deliver(record.id)

    assert response.status_code == HTTP_NO_CONTENT
    assert executions == [SUCCEEDS]


async def test_a_polled_queue_exposes_no_delivery_route(delivery: "Callable[..., Any]") -> "None":
    """Only a queue that is actually delivered to over HTTP opens a door for it."""
    live = await delivery(execution_backend="local", queue_backend="memory")

    response = await live.http.post("/_litestar-queues/cloud-tasks", json={"version": 1, "task_id": str(uuid4())})

    assert response.status_code == HTTP_NOT_FOUND


async def test_the_route_is_mounted_where_the_producer_points(delivery: "Callable[..., Any]") -> "None":
    """A delivery is addressed by the producer, so the two paths cannot drift."""
    live = await delivery(route_path="/internal/deliveries")
    execution_config = live.service.config.execution_backend

    record = await live.service.enqueue(succeeds)
    call: "CreateCall" = live.tasks.create_calls[0]
    posted_to = str(call.http_request["url"])

    assert posted_to == execution_config.target_url
    assert posted_to.endswith("/internal/deliveries")
    assert (await live.deliver(record.id)).status_code == HTTP_NO_CONTENT


async def test_exactly_one_delivery_route_is_registered(delivery: "Callable[..., Any]") -> "None":
    live = await delivery()

    mounted = [route for route in live.http.app.routes if route.path == live.path]

    assert len(mounted) == 1
    assert set(mounted[0].methods) >= {"POST"}


async def test_mount_route_false_registers_no_delivery_route(delivery: "Callable[..., Any]") -> "None":
    """Producer-only services enqueue Cloud Tasks without exposing the consumer endpoint."""
    live = await delivery(mount_route=False, trust_platform_auth=False, guards=())

    response = await live.deliver(uuid4())

    assert response.status_code == HTTP_NOT_FOUND


def test_build_cloud_tasks_route_excludes_csrf_and_auth_middleware(
    cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]",
) -> "None":
    """Machine-to-machine Cloud Tasks webhooks must bypass browser CSRF and session auth."""
    from litestar_queues.execution.cloudtasks.routes import build_cloud_tasks_route

    handler = build_cloud_tasks_route(
        QueueConfig(
            queue_backend="redis", execution_backend=cloud_tasks_config(), worker=WorkerConfig(placement="external")
        )
    )

    assert handler.opt.get("exclude_from_csrf") is True
    assert handler.opt.get("exclude_from_auth") is True


@pytest.mark.parametrize(
    ("custom_opt", "expected_opt"),
    [
        ({"auth": "public"}, {"exclude_from_csrf": True, "exclude_from_auth": True, "auth": "public"}),
        (
            {"exclude_from_auth": False, "auth": "required"},
            {"exclude_from_csrf": True, "exclude_from_auth": False, "auth": "required"},
        ),
        (
            {"exclude_from_csrf": False, "exclude_from_auth": False},
            {"exclude_from_csrf": False, "exclude_from_auth": False},
        ),
    ],
)
def test_build_cloud_tasks_route_merges_and_overrides_opt(
    cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]",
    custom_opt: "dict[str, Any]",
    expected_opt: "dict[str, Any]",
) -> "None":
    """User-supplied ``opt`` metadata merges over default CSRF and auth exclusions."""
    from litestar_queues.execution.cloudtasks.routes import build_cloud_tasks_route

    execution = cloud_tasks_config(opt=custom_opt)
    handler = build_cloud_tasks_route(
        QueueConfig(queue_backend="redis", execution_backend=execution, worker=WorkerConfig(placement="external"))
    )

    for key, value in expected_opt.items():
        assert handler.opt.get(key) is value if isinstance(value, bool) else handler.opt.get(key) == value
    assert execution.opt == custom_opt


async def test_the_producer_and_the_route_agree_on_the_protocol_version(delivery: "Callable[..., Any]") -> "None":
    """One constant, read by the side that writes the body and the side that reads it."""
    from litestar.serialization import decode_json

    from litestar_queues.execution.cloudtasks import CLOUD_TASKS_PROTOCOL_VERSION

    live = await delivery()

    record = await live.service.enqueue(succeeds)
    body = decode_json(live.tasks.create_calls[0].body)

    assert body["version"] == CLOUD_TASKS_PROTOCOL_VERSION
    response = await live.http.post(live.path, content=live.tasks.create_calls[0].body)
    assert response.status_code == HTTP_NO_CONTENT
    assert body["task_id"] == str(record.id)


async def test_a_body_carrying_an_unknown_field_is_refused(delivery: "Callable[..., Any]") -> "None":
    """The transport carries an id and nothing else; anything more is not ours."""
    live = await delivery()
    record = await live.service.enqueue(succeeds)

    response = await live.http.post(live.path, json={"version": 1, "task_id": str(record.id), "args": ["injected"]})

    assert response.status_code == HTTP_BAD_REQUEST
    assert executions == []


async def test_a_body_with_no_task_id_is_refused(delivery: "Callable[..., Any]") -> "None":
    live = await delivery()

    response = await live.http.post(live.path, json={"version": 1})

    assert response.status_code == HTTP_BAD_REQUEST


async def test_a_task_id_that_is_not_an_identifier_is_refused(delivery: "Callable[..., Any]") -> "None":
    live = await delivery()

    response = await live.http.post(live.path, json={"version": 1, "task_id": "../../etc/passwd"})

    assert response.status_code == HTTP_BAD_REQUEST


async def test_an_unknown_protocol_version_is_refused(delivery: "Callable[..., Any]") -> "None":
    """A body this build cannot read is a deployment fault, not a queue outcome."""
    live = await delivery()
    record = await live.service.enqueue(succeeds)

    response = await live.deliver(record.id, version=2)

    assert response.status_code == HTTP_BAD_REQUEST
    assert executions == []


async def test_a_route_guard_rejects_a_delivery_before_any_queue_work(delivery: "Callable[..., Any]") -> "None":
    live = await delivery(guards=(_deny_everything,), trust_platform_auth=False)
    record = await live.service.enqueue(succeeds)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_UNAUTHORIZED
    assert executions == []
    current = await live.record(record.id)
    assert current is not None
    assert current.status == "pending"


async def test_an_application_guard_still_covers_the_delivery_route(delivery: "Callable[..., Any]") -> "None":
    """The route is an ordinary handler, so app-level protection composes normally."""
    live = await delivery(app_guards=(_deny_everything,))
    record = await live.service.enqueue(succeeds)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_UNAUTHORIZED
    assert executions == []


async def test_delivery_headers_are_never_treated_as_authentication(delivery: "Callable[..., Any]") -> "None":
    """Anyone can send these headers. Only the platform or a guard says who called."""
    live = await delivery(guards=(_deny_everything,), trust_platform_auth=False)
    record = await live.service.enqueue(succeeds)

    response = await live.deliver(
        record.id,
        headers={
            "X-CloudTasks-TaskName": "projects/example-project/locations/us-central1/queues/q/tasks/forged",
            "X-CloudTasks-QueueName": "queue-consumer",
            "X-CloudTasks-TaskRetryCount": "0",
            "User-Agent": "Google-Cloud-Tasks",
        },
    )

    assert response.status_code == HTTP_UNAUTHORIZED
    assert executions == []


async def test_verify_oidc_rejects_missing_or_invalid_bearer_tokens(
    delivery: "Callable[..., Any]", cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]"
) -> "None":
    """Built-in OIDC verification protects the route without custom guards."""
    from litestar_queues.execution.cloudtasks import CloudTasksOIDCGuard

    expected_audience = "https://queue-consumer-abcdef-uc.a.run.app"
    expected_email = "queues@example-project.iam.gserviceaccount.com"

    def fake_verifier(token: "str", audience: "str | None") -> "dict[str, Any]":
        assert audience == expected_audience
        if token == "valid-token":
            return {"email": expected_email, "email_verified": True, "aud": audience}
        if token == "unverified-email":
            return {"email": expected_email, "email_verified": False, "aud": audience}
        if token == "wrong-email":
            return {
                "email": "intruder@example-project.iam.gserviceaccount.com",
                "email_verified": True,
                "aud": audience,
            }
        msg = "invalid token"
        raise ValueError(msg)

    guard = CloudTasksOIDCGuard(
        audience=expected_audience,
        service_account_email=expected_email,
        queue_id="queue-consumer",
        token_verifier=fake_verifier,
    )
    live = await delivery(
        execution_backend=cloud_tasks_config(trust_platform_auth=False, verify_oidc=True, guards=(guard,))
    )
    record = await live.service.enqueue(succeeds)

    missing_auth = await live.deliver(record.id)
    basic_auth = await live.deliver(record.id, headers={"Authorization": "Basic abcdef"})
    empty_bearer = await live.deliver(record.id, headers={"Authorization": "Bearer   "})
    invalid_token = await live.deliver(record.id, headers={"Authorization": "Bearer bad-token"})
    unverified_email = await live.deliver(record.id, headers={"Authorization": "Bearer unverified-email"})
    wrong_email = await live.deliver(record.id, headers={"Authorization": "Bearer wrong-email"})
    wrong_queue = await live.deliver(
        record.id, headers={"Authorization": "Bearer valid-token", "X-CloudTasks-QueueName": "other-queue"}
    )

    assert missing_auth.status_code == HTTP_UNAUTHORIZED
    assert basic_auth.status_code == HTTP_UNAUTHORIZED
    assert empty_bearer.status_code == HTTP_UNAUTHORIZED
    assert invalid_token.status_code == HTTP_UNAUTHORIZED
    assert unverified_email.status_code == HTTP_UNAUTHORIZED
    assert wrong_email.status_code == HTTP_UNAUTHORIZED
    assert wrong_queue.status_code == HTTP_UNAUTHORIZED
    assert executions == []

    valid = await live.deliver(
        record.id, headers={"Authorization": "Bearer valid-token", "X-CloudTasks-QueueName": "queue-consumer"}
    )
    assert valid.status_code == HTTP_NO_CONTENT
    assert executions == [SUCCEEDS]


async def test_verify_oidc_attaches_default_oidc_guard_automatically(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Enabling verify_oidc=True prepends CloudTasksOIDCGuard using config.audience."""
    from litestar_queues.execution.cloudtasks import oidc as cloudtasks_oidc

    captured: "list[tuple[str, str | None]]" = []

    def fake_verify(token: "str", audience: "str | None") -> "dict[str, Any]":
        captured.append((token, audience))
        return {"email": "queues@example-project.iam.gserviceaccount.com", "email_verified": True, "aud": audience}

    monkeypatch.setattr(cloudtasks_oidc, "_verify_google_id_token", fake_verify)
    live = await delivery(trust_platform_auth=False, verify_oidc=True, guards=())
    record = await live.service.enqueue(succeeds)

    unauthenticated = await live.deliver(record.id)
    authenticated = await live.deliver(record.id, headers={"Authorization": "Bearer signed-jwt"})

    assert unauthenticated.status_code == HTTP_UNAUTHORIZED
    assert authenticated.status_code == HTTP_NO_CONTENT
    assert captured == [("signed-jwt", "https://queue-consumer-abcdef-uc.a.run.app")]
    assert executions == [SUCCEEDS]


async def test_a_completed_task_is_acknowledged(delivery: "Callable[..., Any]") -> "None":
    live = await delivery()
    record = await live.service.enqueue(succeeds)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_NO_CONTENT
    current = await live.record(record.id)
    assert current is not None
    assert current.status == "completed"


async def test_a_delivery_for_a_record_that_is_gone_is_acknowledged(delivery: "Callable[..., Any]") -> "None":
    """A delivery whose record vanished can never become valid, so retrying it is waste."""
    live = await delivery()

    response = await live.deliver(uuid4())

    assert response.status_code == HTTP_NO_CONTENT


async def test_a_delivery_for_an_unregistered_task_is_acknowledged_and_failed(delivery: "Callable[..., Any]") -> "None":
    """Redelivering will not teach this process a task name it does not have.

    The record has to reach a terminal state here, because on this queue nothing
    else is watching it: no poller will ever come back to expire it.
    """
    live = await delivery()
    record = await live.service.get_queue_backend().enqueue(NEVER_REGISTERED, max_retries=0)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_NO_CONTENT
    current = await live.record(record.id)
    assert current is not None
    assert current.status == "failed"
    assert current.is_terminal


async def test_a_task_that_failed_for_the_last_time_is_acknowledged(delivery: "Callable[..., Any]") -> "None":
    live = await delivery()
    record = await live.service.enqueue(fails_terminally)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_NO_CONTENT
    current = await live.record(record.id)
    assert current is not None
    assert current.status == "failed"


async def test_a_task_that_will_be_retried_is_acknowledged_with_its_next_delivery_made(
    delivery: "Callable[..., Any]",
) -> "None":
    """The retry is a new delivery, not this one arriving again."""
    live = await delivery()
    record = await live.service.enqueue(fails_then_retries)
    deliveries_before = len(live.tasks.create_calls)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_NO_CONTENT
    current = await live.record(record.id)
    assert current is not None
    assert current.status in {"pending", "scheduled"}
    assert len(live.tasks.create_calls) == deliveries_before + 1


async def test_a_cancelled_record_is_acknowledged(delivery: "Callable[..., Any]") -> "None":
    """The store's decision outlives a delivery Google was already holding."""
    live = await delivery()
    record = await live.service.enqueue(succeeds)
    await live.service.get_queue_backend().cancel_task(record.id)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_NO_CONTENT
    assert executions == []


async def test_a_delivery_that_loses_the_claim_is_acknowledged(delivery: "Callable[..., Any]") -> "None":
    """A concurrent delivery while the original consumer has a live heartbeat asks for redelivery."""
    live = await delivery()
    record = await live.service.enqueue(succeeds)
    claimed, _expired = await live.service.claim_task(record.id)
    assert claimed is not None

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_UNAVAILABLE
    assert executions == []


@pytest.mark.parametrize("eligibility", ["future", "expired"])
async def test_a_delivery_cannot_bypass_due_or_expiry_guards(
    delivery: "Callable[..., Any]", eligibility: "str"
) -> "None":
    """The task-ID-only wire protocol still relies on the atomic storage claim."""
    live = await delivery()
    now = datetime.now(UTC)
    record = await live.service.get_queue_backend().enqueue(
        SUCCEEDS,
        execution_backend="cloudtasks",
        scheduled_at=now + timedelta(hours=1) if eligibility == "future" else None,
        expires_at=now - timedelta(seconds=1) if eligibility == "expired" else None,
    )
    response = await live.deliver(record.id)
    assert response.status_code == HTTP_NO_CONTENT
    assert executions == []
    stored = await live.record(record.id)
    assert stored is not None
    assert stored.status == ("scheduled" if eligibility == "future" else "expired")


async def test_a_second_delivery_after_completion_is_acknowledged(delivery: "Callable[..., Any]") -> "None":
    live = await delivery()
    record = await live.service.enqueue(succeeds)

    first = await live.deliver(record.id)
    second = await live.deliver(record.id)

    assert (first.status_code, second.status_code) == (HTTP_NO_CONTENT, HTTP_NO_CONTENT)
    assert executions == [SUCCEEDS]


async def test_a_queue_that_cannot_be_read_asks_for_redelivery(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Storage being unreachable says nothing about the task, so the delivery must survive."""
    live = await delivery()
    record = await live.service.enqueue(succeeds)

    async def unreachable(task_id: "UUID") -> "QueuedTaskRecord | None":
        msg = "queue storage is unreachable"
        raise ConnectionError(msg)

    monkeypatch.setattr(live.service.get_queue_backend(), "get_task", unreachable)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_UNAVAILABLE


async def test_a_retry_whose_delivery_could_not_be_created_asks_for_redelivery(
    delivery: "Callable[..., Any]",
) -> "None":
    """The record is pending with no delivery; this request coming back is what fixes it."""
    from tests.unit.execution.cloudtasks._fakes import ServiceUnavailable

    live = await delivery()
    record = await live.service.enqueue(fails_then_retries)

    async def refuse(call: "CreateCall") -> "None":
        msg = "the API did not answer"
        raise ServiceUnavailable(msg)

    live.tasks.on_create = refuse

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_UNAVAILABLE


async def test_a_retryable_response_carries_no_diagnostic_text(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """Cloud Tasks logs response bodies, and a storage error routinely quotes a DSN."""
    live = await delivery()
    record = await live.service.enqueue(succeeds)

    async def leaky(task_id: "UUID") -> "QueuedTaskRecord | None":
        msg = "postgres://queue_admin:hunter2@10.0.0.4:5432/queue is unreachable"
        raise ConnectionError(msg)

    monkeypatch.setattr(live.service.get_queue_backend(), "get_task", leaky)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_UNAVAILABLE
    assert b"hunter2" not in response.content
    assert b"10.0.0.4" not in response.content
    assert response.content in {b"", b"null"}


async def test_a_consumer_application_starts_no_worker(delivery: "Callable[..., Any]") -> "None":
    """The whole point of this topology is that nothing polls.

    A worker here would poll the queue from inside the web container, which is
    the always-on cost the managed transport exists to remove -- and it would
    race Cloud Tasks for every record.
    """
    live = await delivery()

    assert QueueConfig().worker_state_key not in live.http.app.state
    assert live.plugin._worker is None
    assert live.plugin._worker_task is None


async def test_recurring_schedules_are_created_without_a_worker(delivery: "Callable[..., Any]") -> "None":
    """Schedules normally belong to the worker, and there is no worker to give them to.

    Somebody still has to write the first occurrence and hand it to the
    transport, and on this topology the web process is the only candidate.
    """
    every_minute = "cloudtasks.route_every_minute"

    @task(every_minute, interval=60)
    async def recurring() -> "None":
        executions.append(every_minute)

    live = await delivery()
    scheduled = await live.service.get_queue_backend().get_task_by_key(f"scheduled:{every_minute}")

    assert scheduled is not None
    assert scheduled.task_name == every_minute
    assert scheduled.execution_ref is not None
    assert [call.name for call in live.tasks.create_calls] == [scheduled.execution_ref]


async def test_an_application_that_opts_out_writes_no_schedule(delivery: "Callable[..., Any]") -> "None":
    every_minute = "cloudtasks.route_opted_out"

    @task(every_minute, interval=60)
    async def recurring() -> "None":
        executions.append(every_minute)

    live = await delivery(initialize_schedules=False)
    scheduled = await live.service.get_queue_backend().get_task_by_key(f"scheduled:{every_minute}")

    assert scheduled is None
    assert live.tasks.create_calls == []


async def test_two_consumer_instances_share_one_authoritative_occurrence(delivery: "Callable[..., Any]") -> "None":
    """Cloud Run runs several instances, and they all start against one database.

    Each writes the schedule at startup, so without deduplication on the
    schedule key every instance would create its own occurrence and the task
    would run once per instance.
    """
    every_minute = "cloudtasks.route_two_instances"

    @task(every_minute, interval=60)
    async def recurring() -> "None":
        executions.append(every_minute)

    first = await delivery()
    second = await delivery()

    scheduled = await second.service.get_queue_backend().get_task_by_key(f"scheduled:{every_minute}")
    assert scheduled is not None
    assert len(first.tasks.create_calls) == 1
    assert second.tasks.create_calls == []
    assert (await first.service.get_task(scheduled.id)) is not None


async def test_the_delivery_client_is_released_when_the_application_stops(
    shared_store: "str",
    cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]",
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    """The producer client is opened once per application and closed with it."""
    from litestar_queues.execution.cloudtasks import backend as cloud_tasks_backend
    from tests.unit.execution.cloudtasks._fakes import FakeCloudTasksClient

    tasks = FakeCloudTasksClient()
    monkeypatch.setattr(
        cloud_tasks_backend, "import_module", lambda _module_path: SimpleNamespace(CloudTasksAsyncClient=lambda: tasks)
    )
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend=shared_store,
            execution_backend=cloud_tasks_config(),
            worker=WorkerConfig(placement="external"),
            maintenance=QueueMaintenanceConfig(),
        )
    )

    async with AsyncTestClient(app=Litestar(plugins=[plugin])) as http:
        await plugin.get_service().enqueue(succeeds)
        assert (
            await http.post("/_litestar-queues/cloud-tasks", json={"version": 1, "task_id": str(uuid4())})
        ).status_code == HTTP_NO_CONTENT
        assert tasks.close_calls == 0

    assert tasks.close_calls == 1


async def test_a_delivery_arriving_after_the_work_finished_changes_nothing(delivery: "Callable[..., Any]") -> "None":
    """A response Google never saw is redelivered, and the record is already terminal."""
    live = await delivery()
    record = await live.service.enqueue(succeeds)
    await live.deliver(record.id)
    completed = await live.record(record.id)
    assert completed is not None

    replayed = await live.deliver(record.id)

    assert replayed.status_code == HTTP_NO_CONTENT
    assert executions == [SUCCEEDS]
    stored = await live.record(record.id)
    assert stored is not None
    assert (stored.status, stored.retry_count) == (completed.status, completed.retry_count)


async def test_a_retry_that_lost_its_delivery_is_run_by_the_redelivery(delivery: "Callable[..., Any]") -> "None":
    """The 503 is not a dead end: the same delivery coming back is what repairs the record.

    The record is left pending with no Cloud Task of its own, which on this
    topology would be a record nothing ever picks up. The delivery Google
    retries is the one thing that can still reach it.
    """
    from tests.unit.execution.cloudtasks._fakes import ServiceUnavailable

    live = await delivery()
    record = await live.service.enqueue(fails_then_retries)

    async def refuse(call: "CreateCall") -> "None":
        msg = "the API did not answer"
        raise ServiceUnavailable(msg)

    live.tasks.on_create = refuse
    lost = await live.deliver(record.id)
    live.tasks.on_create = None

    recovered = await live.deliver(record.id)

    assert (lost.status_code, recovered.status_code) == (HTTP_UNAVAILABLE, HTTP_NO_CONTENT)
    assert executions == [FAILS_THEN_RETRIES, FAILS_THEN_RETRIES]
    stored = await live.record(record.id)
    assert stored is not None
    assert stored.execution_ref in {call.name for call in live.tasks.create_calls}


async def test_a_record_left_running_by_a_lost_consumer_can_be_delivered_again(
    delivery: "Callable[..., Any]",
) -> "None":
    """This is why a cancelled consumer must not acknowledge anything.

    A consumer that disappears mid-task leaves the record running with no
    heartbeat -- exactly the state stale recovery exists to resolve. Had the
    cancellation been reported as a settled outcome, the delivery would have
    been acknowledged and the work would be waiting on a recovery pass that has
    no reason to hurry.
    """
    from datetime import timedelta

    live = await delivery()
    record = await live.service.enqueue(recoverable)
    claimed, _expired = await live.service.claim_task(record.id)
    assert claimed is not None
    await live.service.get_queue_backend().null_heartbeats([record.id], expected_retry_count=claimed.retry_count)

    abandoned = await live.deliver(record.id)
    await live.service.recover_stale_tasks(stale_after=timedelta(seconds=0))
    resumed = await live.deliver(record.id)

    assert (abandoned.status_code, resumed.status_code) == (HTTP_NO_CONTENT, HTTP_NO_CONTENT)
    assert executions == [RECOVERABLE]
    stored = await live.record(record.id)
    assert stored is not None
    assert stored.status == "completed"


async def test_a_redelivery_for_a_stale_running_record_with_backoff_schedules_next_attempt(
    delivery: "Callable[..., Any]",
) -> "None":
    """When a stale running record has a retry backoff, redelivery recovers and schedules the delayed delivery."""
    backed_off_name = "cloudtasks.route_recoverable_backoff"

    @task(backed_off_name, retries=2, retry_backoff=60.0, requeue_on_stale=True)
    async def recoverable_backoff() -> "None":
        executions.append(backed_off_name)

    live = await delivery()
    record = await live.service.enqueue(recoverable_backoff)
    deliveries_before = len(live.tasks.create_calls)
    claimed, _expired = await live.service.claim_task(record.id)
    assert claimed is not None
    await live.service.get_queue_backend().null_heartbeats([record.id], expected_retry_count=claimed.retry_count)

    response = await live.deliver(record.id)

    assert response.status_code == HTTP_NO_CONTENT
    assert executions == []
    stored = await live.record(record.id)
    assert stored is not None
    assert stored.status == "scheduled"
    assert stored.retry_count == 1
    assert len(live.tasks.create_calls) == deliveries_before + 1
    assert stored.execution_ref == live.tasks.create_calls[-1].name


async def _open_cloudrun_wakeup_delivery(
    stack: "AsyncExitStack",
    shared_store: "str",
    cloudtasks_cfg: "CloudTasksExecutionConfig",
    jobs_client: "Any",
    tasks_client: "FakeCloudTasksClient",
) -> "Delivery":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig
    from litestar_queues.execution.cloudtasks import CloudTasksExecutionBackend

    cloudrun_cfg = CloudRunExecutionConfig(
        project_id="example-project", job_name="worker-job", deferred_scheduler="cloudtasks"
    )
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend=shared_store,
            execution_backend=cloudtasks_cfg,
            execution_backends=(cloudrun_cfg,),
            worker=WorkerConfig(placement="external"),
            maintenance=QueueMaintenanceConfig(),
        )
    )
    app = Litestar(plugins=[plugin])
    http = await stack.enter_async_context(AsyncTestClient(app=app))
    service = plugin.get_service()
    service._execution_backends["cloudtasks"] = CloudTasksExecutionBackend(
        execution_config=cloudtasks_cfg, client=tasks_client
    )
    service._execution_backends["cloudrun"] = CloudRunExecutionBackend(
        execution_config=cloudrun_cfg, jobs_client=jobs_client
    )
    return Delivery(http, tasks_client, plugin, cloudtasks_cfg.route_path)


async def test_cloudrun_wakeup_delivery_clears_wakeup_ref_and_dispatches_cloudrun(
    shared_store: "str", cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]"
) -> "None":
    from tests.unit.execution.cloudtasks._fakes import FakeCloudTasksClient

    class _FakeOperation:
        def __init__(self, ref: "str") -> "None":
            self.metadata = {"name": ref}

    class _FakeJobsClient:
        def __init__(self) -> "None":
            self.requests: "list[dict[str, Any]]" = []

        async def run_job(self, *, request: "dict[str, Any]") -> "_FakeOperation":
            self.requests.append(request)
            return _FakeOperation("projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-1")

    jobs_client = _FakeJobsClient()
    tasks_client = FakeCloudTasksClient()
    async with AsyncExitStack() as stack:
        live = await _open_cloudrun_wakeup_delivery(
            stack, shared_store, cloud_tasks_config(), jobs_client, tasks_client
        )
        storage = live.service.get_queue_backend()
        record = await storage.enqueue(
            SUCCEEDS, execution_backend="cloudrun", scheduled_at=datetime.now(UTC) - timedelta(seconds=1)
        )
        wakeup_ref = f"{cloud_tasks_config().queue_path}/tasks/lq-{record.id.hex}-r0-abc"
        await storage.reserve_scheduled_execution_ref(
            record.id, "cloudrun", wakeup_ref, expected_retry_count=0, expected_execution_ref=None
        )

        response = await live.deliver(record.id)

        assert response.status_code == HTTP_NO_CONTENT
        assert len(jobs_client.requests) == 1
        stored = await live.record(record.id)
        assert stored is not None
        assert (
            stored.execution_ref == "projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-1"
        )


@pytest.mark.parametrize(
    ("status", "execution_ref"),
    [
        ("scheduled", "external_dispatch:9999999999:token"),
        ("scheduled", "projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-existing"),
        ("running", "projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-running"),
        ("completed", "projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-done"),
        ("cancelled", None),
    ],
)
async def test_cloudrun_wakeup_duplicate_or_active_delivery_acknowledges_without_clearing_ref(
    shared_store: "str",
    cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]",
    status: "str",
    execution_ref: "str | None",
) -> "None":
    from tests.unit.execution.cloudtasks._fakes import FakeCloudTasksClient

    class _ForbiddenJobsClient:
        async def run_job(self, *, request: "dict[str, Any]") -> "Any":
            del request
            pytest.fail("Duplicate or active Cloud Run wakeup must not dispatch a second job.")

    tasks_client = FakeCloudTasksClient()
    async with AsyncExitStack() as stack:
        live = await _open_cloudrun_wakeup_delivery(
            stack, shared_store, cloud_tasks_config(), _ForbiddenJobsClient(), tasks_client
        )
        storage = live.service.get_queue_backend()
        record = await storage.enqueue(
            SUCCEEDS, execution_backend="cloudrun", scheduled_at=datetime.now(UTC) + timedelta(minutes=10)
        )
        if status == "running":
            await storage.claim_task(record.id)
        elif status == "completed":
            await storage.claim_task(record.id)
            await storage.complete_task(record.id, result={"ok": True})
        elif status == "cancelled":
            await storage.cancel_task(record.id)
        if execution_ref is not None:
            await storage.set_execution_ref(record.id, "cloudrun", execution_ref)

        response = await live.deliver(record.id)

        assert response.status_code == HTTP_NO_CONTENT
        stored = await live.record(record.id)
        assert stored is not None
        assert stored.execution_ref == execution_ref


async def test_cloudrun_wakeup_transient_dispatch_failure_returns_503_and_retries(
    shared_store: "str", cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]"
) -> "None":
    from tests.unit.execution.cloudtasks._fakes import FakeCloudTasksClient, ServiceUnavailable

    class _FakeOperation:
        def __init__(self, ref: "str") -> "None":
            self.metadata = {"name": ref}

    class _FlakyJobsClient:
        def __init__(self) -> "None":
            self.calls = 0

        async def run_job(self, *, request: "dict[str, Any]") -> "_FakeOperation":
            del request
            self.calls += 1
            if self.calls == 1:
                msg = "transient cloudrun outage"
                raise ServiceUnavailable(msg)
            return _FakeOperation(
                "projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-retry"
            )

    jobs_client = _FlakyJobsClient()
    tasks_client = FakeCloudTasksClient()
    async with AsyncExitStack() as stack:
        live = await _open_cloudrun_wakeup_delivery(
            stack, shared_store, cloud_tasks_config(), jobs_client, tasks_client
        )
        storage = live.service.get_queue_backend()
        record = await storage.enqueue(
            SUCCEEDS, execution_backend="cloudrun", scheduled_at=datetime.now(UTC) - timedelta(seconds=1)
        )
        wakeup_ref = f"{cloud_tasks_config().queue_path}/tasks/lq-{record.id.hex}-r0-retry"
        await storage.reserve_scheduled_execution_ref(
            record.id, "cloudrun", wakeup_ref, expected_retry_count=0, expected_execution_ref=None
        )

        first = await live.deliver(record.id)
        after_first = await live.record(record.id)
        assert first.status_code == HTTP_UNAVAILABLE
        assert after_first is not None and after_first.execution_ref is None

        second = await live.deliver(record.id)
        after_second = await live.record(record.id)
        assert second.status_code == HTTP_NO_CONTENT
        assert after_second is not None
        assert (
            after_second.execution_ref
            == "projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-retry"
        )


@pytest.mark.parametrize("scheme", ["bearer", "BEARER", "BeArEr"])
async def test_verify_oidc_accepts_case_insensitive_bearer_scheme(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch", scheme: "str"
) -> "None":
    monkeypatch.setattr(
        cloudtasks_oidc,
        "_verify_google_id_token",
        lambda _token, audience: {
            "email": "queues@example-project.iam.gserviceaccount.com",
            "email_verified": True,
            "aud": audience,
        },
    )
    live = await delivery(trust_platform_auth=False, verify_oidc=True, guards=())
    record = await live.service.enqueue(succeeds)

    response = await live.deliver(record.id, headers={"Authorization": f"{scheme} signed-jwt"})

    assert response.status_code == HTTP_NO_CONTENT


@pytest.mark.parametrize("email_verified", ["false", "true", 1, None, False])
async def test_verify_oidc_requires_boolean_true_email_verified(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch", email_verified: "object"
) -> "None":
    monkeypatch.setattr(
        cloudtasks_oidc,
        "_verify_google_id_token",
        lambda _token, audience: {
            "email": "queues@example-project.iam.gserviceaccount.com",
            "email_verified": email_verified,
            "aud": audience,
        },
    )
    live = await delivery(trust_platform_auth=False, verify_oidc=True, guards=())
    record = await live.service.enqueue(succeeds)

    response = await live.deliver(record.id, headers={"Authorization": "Bearer signed-jwt"})

    assert response.status_code == HTTP_UNAUTHORIZED


async def test_verify_oidc_logs_missing_google_auth_dependency(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch", caplog: "pytest.LogCaptureFixture"
) -> "None":
    def missing_auth(token: "str", audience: "str | None") -> "dict[str, Any]":
        del token, audience
        msg = "No module named 'google.auth'"
        raise ImportError(msg)

    monkeypatch.setattr(cloudtasks_oidc, "_verify_google_id_token", missing_auth)
    live = await delivery(trust_platform_auth=False, verify_oidc=True, guards=())
    record = await live.service.enqueue(succeeds)

    with caplog.at_level("ERROR", logger="litestar_queues.execution.cloudtasks.oidc"):
        response = await live.deliver(record.id, headers={"Authorization": "Bearer signed-jwt"})

    assert response.status_code == HTTP_UNAUTHORIZED
    assert "google-auth" in caplog.text


async def test_verify_oidc_custom_verifier_module_not_found_returns_401_without_google_auth_hint(
    delivery: "Callable[..., Any]", caplog: "pytest.LogCaptureFixture"
) -> "None":
    def broken_verifier(token: "str", audience: "str | None") -> "dict[str, Any]":
        del token, audience
        msg = "No module named 'custom_dep'"
        raise ModuleNotFoundError(msg, name="custom_dep")

    guard = cloudtasks_oidc.CloudTasksOIDCGuard(token_verifier=broken_verifier)
    live = await delivery(trust_platform_auth=False, verify_oidc=False, guards=(guard,))
    record = await live.service.enqueue(succeeds)

    with caplog.at_level("ERROR", logger="litestar_queues.execution.cloudtasks.oidc"):
        response = await live.deliver(record.id, headers={"Authorization": "Bearer signed-jwt"})

    assert response.status_code == HTTP_UNAUTHORIZED
    assert "google-auth" not in caplog.text


def test_oidc_certificate_cache_reuses_request_and_honors_max_age(monkeypatch: "pytest.MonkeyPatch") -> "None":
    google_requests = pytest.importorskip("google.auth.transport.requests")
    google_id_token = pytest.importorskip("google.oauth2.id_token")

    created_requests = 0
    fetch_calls = 0
    clock = 100.0

    class _FakeTransport:
        def __call__(self, *_args: "Any", **_kwargs: "Any") -> "SimpleNamespace":
            nonlocal fetch_calls
            fetch_calls += 1
            return SimpleNamespace(
                status=200, headers={"Cache-Control": "public, max-age=60"}, data=f"{fetch_calls}".encode()
            )

    def fake_request_factory() -> "_FakeTransport":
        nonlocal created_requests
        created_requests += 1
        return _FakeTransport()

    def fake_verify(_token: "str", request: "Any", audience: "str | None" = None) -> "dict[str, Any]":
        del audience
        request("https://www.googleapis.com/oauth2/v1/certs", method="GET")
        return {"email": "sa@example.iam.gserviceaccount.com", "email_verified": True}

    cache = cloudtasks_oidc._CertificateCache()
    monkeypatch.setattr(cloudtasks_oidc, "_CERTIFICATE_CACHE", cache)
    monkeypatch.setattr(time, "monotonic", lambda: clock)
    monkeypatch.setattr(google_requests, "Request", fake_request_factory)
    monkeypatch.setattr(google_id_token, "verify_oauth2_token", fake_verify)

    assert cloudtasks_oidc._verify_google_id_token("tok-1", "https://aud.example")["email_verified"] is True
    assert cloudtasks_oidc._verify_google_id_token("tok-2", "https://aud.example")["email_verified"] is True
    assert created_requests == 1
    assert fetch_calls == 1

    clock += 61.0
    assert cloudtasks_oidc._verify_google_id_token("tok-3", "https://aud.example")["email_verified"] is True
    assert fetch_calls == 2

    cache.invalidate(cache._generation - 1)
    assert cloudtasks_oidc._verify_google_id_token("tok-4", "https://aud.example")["email_verified"] is True
    assert fetch_calls == 2


def test_oidc_certificate_cache_deduplicates_concurrent_rotation(monkeypatch: "pytest.MonkeyPatch") -> "None":
    google_requests = pytest.importorskip("google.auth.transport.requests")
    google_id_token = pytest.importorskip("google.oauth2.id_token")

    fetch_calls = 0
    barrier = threading.Barrier(3)
    errors: "list[BaseException]" = []

    class _FakeTransport:
        def __call__(self, *_args: "Any", **_kwargs: "Any") -> "SimpleNamespace":
            nonlocal fetch_calls
            fetch_calls += 1
            return SimpleNamespace(
                status=200, headers={"Cache-Control": "public, max-age=60"}, data=f"{fetch_calls}".encode()
            )

    def fake_verify(token: "str", request: "Any", audience: "str | None" = None) -> "dict[str, Any]":
        del audience
        response = request("https://www.googleapis.com/oauth2/v1/certs", method="GET")
        if token == "concurrent" and response.data == b"1":
            barrier.wait(timeout=2.0)
            msg = "rotated signing key"
            raise ValueError(msg)
        return {"email": "sa@example.iam.gserviceaccount.com", "email_verified": True}

    cache = cloudtasks_oidc._CertificateCache()
    monkeypatch.setattr(cloudtasks_oidc, "_CERTIFICATE_CACHE", cache)
    monkeypatch.setattr(google_requests, "Request", _FakeTransport)
    monkeypatch.setattr(google_id_token, "verify_oauth2_token", fake_verify)

    assert cloudtasks_oidc._verify_google_id_token("prime", "https://aud.example")["email_verified"] is True
    assert fetch_calls == 1

    def worker() -> "None":
        try:
            assert (
                cloudtasks_oidc._verify_google_id_token("concurrent", "https://aud.example")["email_verified"] is True
            )
        except BaseException as exc:  # noqa: BLE001 - capture worker thread failure
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5.0)
    assert errors == []
    assert fetch_calls == 2


@pytest.mark.parametrize(
    ("header_value", "expected"),
    [
        ("public, max-age=120", 120.0),
        ("max-age=99999", 3600.0),
        ("no-store, max-age=120", 0.0),
        ("no-cache", 0.0),
        ("", 300.0),
    ],
)
def test_parse_cert_cache_ttl(header_value: "str", expected: "float") -> "None":
    headers = {"Cache-Control": header_value} if header_value else {}
    assert cloudtasks_oidc._parse_cert_cache_ttl(headers) == expected


async def test_claim_lost_lookup_failure_returns_503_and_logs(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch", caplog: "pytest.LogCaptureFixture"
) -> "None":
    live = await delivery()
    record = await live.service.enqueue(succeeds)

    async def fake_consume(_service: "QueueService", _task_id: "UUID") -> "TaskExitCode":
        return TaskExitCode.CLAIM_LOST

    async def fail_lookup(self: "QueueService", task_id: "UUID") -> "QueuedTaskRecord | None":
        del self, task_id
        msg = "lookup unavailable"
        raise ConnectionError(msg)

    monkeypatch.setattr(routes_module, "consume_one", fake_consume)
    monkeypatch.setattr(QueueService, "get_task", fail_lookup)

    with caplog.at_level("ERROR"):
        response = await live.deliver(record.id)

    assert response.status_code == HTTP_UNAVAILABLE
    assert "could not verify task state after losing claim" in caplog.text


async def test_route_skips_wakeup_lookup_when_cloudrun_deferred_scheduler_is_disabled(
    shared_store: "str",
    cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]",
    monkeypatch: "pytest.MonkeyPatch",
) -> "None":
    cloudrun_cfg = CloudRunExecutionConfig(project_id="example-project", job_name="worker-job", deferred_scheduler=None)
    plugin = QueuePlugin(
        QueueConfig(
            queue_backend=shared_store,
            execution_backend=cloud_tasks_config(),
            execution_backends=(cloudrun_cfg,),
            worker=WorkerConfig(placement="external"),
            maintenance=QueueMaintenanceConfig(),
        )
    )
    app = Litestar(plugins=[plugin])
    async with AsyncExitStack() as stack:
        http = await stack.enter_async_context(AsyncTestClient(app=app))
        service = plugin.get_service()
        storage = service.get_queue_backend()
        record = await storage.enqueue(SUCCEEDS, execution_backend="cloudtasks")
        get_task_calls = 0
        original_get_task = storage.get_task

        async def counting_get_task(task_id: "UUID") -> "QueuedTaskRecord | None":
            nonlocal get_task_calls
            get_task_calls += 1
            return await original_get_task(task_id)

        monkeypatch.setattr(storage, "get_task", counting_get_task)
        response = await http.post(cloud_tasks_config().route_path, json={"version": 1, "task_id": str(record.id)})

    assert response.status_code == HTTP_NO_CONTENT
    assert get_task_calls == 1


async def test_cloudrun_wakeup_guards_expired_future_and_stale_reservation(
    shared_store: "str", cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]"
) -> "None":
    class _FakeOperation:
        def __init__(self, ref: "str") -> "None":
            self.metadata = {"name": ref}

    class _FakeJobsClient:
        def __init__(self) -> "None":
            self.requests: "list[dict[str, Any]]" = []

        async def run_job(self, *, request: "dict[str, Any]") -> "_FakeOperation":
            self.requests.append(request)
            return _FakeOperation(
                "projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-recovered"
            )

    jobs_client = _FakeJobsClient()
    tasks_client = FakeCloudTasksClient()
    async with AsyncExitStack() as stack:
        live = await _open_cloudrun_wakeup_delivery(
            stack, shared_store, cloud_tasks_config(), jobs_client, tasks_client
        )
        storage = live.service.get_queue_backend()

        expired = await storage.enqueue(
            SUCCEEDS,
            execution_backend="cloudrun",
            expires_at=datetime.now(UTC) - timedelta(seconds=5),
            scheduled_at=datetime.now(UTC) - timedelta(seconds=10),
        )
        expired_wakeup_ref = f"{cloud_tasks_config().queue_path}/tasks/lq-{expired.id.hex}-r0-expired"
        await storage.reserve_scheduled_execution_ref(
            expired.id, "cloudrun", expired_wakeup_ref, expected_retry_count=0, expected_execution_ref=None
        )
        expired_response = await live.deliver(expired.id)
        assert expired_response.status_code == HTTP_NO_CONTENT
        assert jobs_client.requests == []
        expired_record = await live.record(expired.id)
        assert expired_record is not None
        assert expired_record.execution_ref is None

        expired_live_run = await storage.enqueue(
            SUCCEEDS,
            execution_backend="cloudrun",
            expires_at=datetime.now(UTC) - timedelta(seconds=5),
            scheduled_at=datetime.now(UTC) - timedelta(seconds=10),
        )
        live_run_ref = "projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-live"
        await storage.set_execution_ref(expired_live_run.id, "cloudrun", live_run_ref)
        expired_live_response = await live.deliver(expired_live_run.id)
        assert expired_live_response.status_code == HTTP_NO_CONTENT
        expired_live_record = await live.record(expired_live_run.id)
        assert expired_live_record is not None
        assert expired_live_record.execution_ref == live_run_ref

        future_with_wakeup = await storage.enqueue(
            SUCCEEDS, execution_backend="cloudrun", scheduled_at=datetime.now(UTC) + timedelta(minutes=10)
        )
        wakeup_ref = f"{cloud_tasks_config().queue_path}/tasks/lq-{future_with_wakeup.id.hex}-r0-early"
        await storage.reserve_scheduled_execution_ref(
            future_with_wakeup.id, "cloudrun", wakeup_ref, expected_retry_count=0, expected_execution_ref=None
        )
        early_response = await live.deliver(future_with_wakeup.id)
        assert early_response.status_code == HTTP_UNAVAILABLE
        early_record = await live.record(future_with_wakeup.id)
        assert early_record is not None
        assert early_record.execution_ref == wakeup_ref
        assert jobs_client.requests == []

        future_no_ref = await storage.enqueue(
            SUCCEEDS, execution_backend="cloudrun", scheduled_at=datetime.now(UTC) + timedelta(minutes=10)
        )
        future_response = await live.deliver(future_no_ref.id)
        assert future_response.status_code == HTTP_NO_CONTENT
        assert jobs_client.requests == []

        stale = await storage.enqueue(
            SUCCEEDS, execution_backend="cloudrun", scheduled_at=datetime.now(UTC) - timedelta(seconds=5)
        )
        await storage.reserve_external_dispatch(stale.id, "cloudrun", "__litestar_queues_dispatching__:0:stale")
        stale_response = await live.deliver(stale.id)
        assert stale_response.status_code == HTTP_NO_CONTENT
        assert len(jobs_client.requests) == 1
        stored = await live.record(stale.id)
        assert stored is not None
        assert (
            stored.execution_ref
            == "projects/example-project/locations/us-central1/jobs/worker-job/executions/exec-recovered"
        )


def _install_frozen_clock(monkeypatch: "pytest.MonkeyPatch") -> "list[datetime]":
    """Freeze ``datetime.now`` across the route, consumer, model, and memory backend."""
    clock = [datetime.now(UTC)]

    class _Clock(datetime):
        @classmethod
        def now(cls, tz: "Any" = None) -> "_Clock":
            return cls.fromtimestamp(clock[0].timestamp(), tz)

    for module in (routes_module, consumer_module, models_module, memory_backend_module):
        monkeypatch.setattr(module, "datetime", _Clock)
    return clock


async def test_early_delivery_within_wait_cap_waits_and_executes(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch", caplog: "pytest.LogCaptureFixture"
) -> "None":
    """A matching sub-500 ms early delivery waits once, runs, and emits no claim-lost warning."""
    live = await delivery()
    clock = _install_frozen_clock(monkeypatch)
    slept: "list[float]" = []

    async def fake_sleep(seconds: "float") -> "None":
        slept.append(seconds)
        clock[0] += timedelta(seconds=seconds)

    monkeypatch.setattr(routes_module, "asyncio", SimpleNamespace(sleep=fake_sleep))
    monkeypatch.setattr(routes_module, "time", SimpleNamespace(monotonic=lambda: 100.0))

    enqueued = await live.service.enqueue(succeeds, scheduled_at=clock[0] + timedelta(milliseconds=40))
    stored = await live.record(enqueued.id)
    assert stored is not None
    assert stored.execution_ref is not None
    short_name = stored.execution_ref.rpartition("/tasks/")[2]

    with caplog.at_level("WARNING"):
        response = await live.deliver(enqueued.id, headers={"X-CloudTasks-TaskName": short_name})

    assert response.status_code == HTTP_NO_CONTENT
    assert executions == [SUCCEEDS]
    assert len(slept) == 1
    assert slept[0] == pytest.approx(0.041)
    assert "Queue task ownership lost" not in caplog.text


@pytest.mark.parametrize(
    ("elapsed_seconds", "expected_status", "expected_runs"),
    [(0.05, HTTP_NO_CONTENT, [SUCCEEDS]), (0.6, HTTP_UNAVAILABLE, [])],
)
async def test_early_delivery_crossing_due_time_during_first_claim(
    delivery: "Callable[..., Any]",
    monkeypatch: "pytest.MonkeyPatch",
    elapsed_seconds: "float",
    expected_status: "int",
    expected_runs: "list[str]",
) -> "None":
    """A record that turns due mid-claim retries inline within the wait cap, or returns 503."""
    live = await delivery()
    clock = _install_frozen_clock(monkeypatch)
    mono = [100.0]
    slept: "list[float]" = []
    original_consume = consumer_module.consume_one
    calls = 0

    async def fake_sleep(seconds: "float") -> "None":
        slept.append(seconds)

    async def advancing_consume(service: "QueueService", task_id: "UUID") -> "TaskExitCode":
        nonlocal calls
        calls += 1
        result = await original_consume(service, task_id)
        if calls == 1:
            clock[0] += timedelta(milliseconds=50)
            mono[0] += elapsed_seconds
        return result

    monkeypatch.setattr(routes_module, "asyncio", SimpleNamespace(sleep=fake_sleep))
    monkeypatch.setattr(routes_module, "time", SimpleNamespace(monotonic=lambda: mono[0]))
    monkeypatch.setattr(routes_module, "consume_one", advancing_consume)

    enqueued = await live.service.enqueue(succeeds, scheduled_at=clock[0] + timedelta(milliseconds=20))
    response = await live.deliver(enqueued.id)

    assert response.status_code == expected_status
    assert executions == expected_runs
    assert slept == []


async def test_claim_lost_on_undated_pending_record_returns_503_without_inline_retry(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """A pending record with no ``scheduled_at`` asks for redelivery without sleeping or retrying inline."""
    live = await delivery()
    enqueued = await live.service.enqueue(succeeds)
    calls = 0
    slept: "list[float]" = []

    async def fake_consume(_service: "QueueService", _task_id: "UUID") -> "TaskExitCode":
        nonlocal calls
        calls += 1
        return TaskExitCode.CLAIM_LOST

    async def fake_sleep(seconds: "float") -> "None":
        slept.append(seconds)

    monkeypatch.setattr(routes_module, "consume_one", fake_consume)
    monkeypatch.setattr(routes_module, "asyncio", SimpleNamespace(sleep=fake_sleep))

    response = await live.deliver(enqueued.id)

    assert response.status_code == HTTP_UNAVAILABLE
    assert calls == 1
    assert slept == []


@pytest.mark.parametrize(
    ("offset", "expected_status"),
    [
        (timedelta(seconds=2), HTTP_UNAVAILABLE),
        (timedelta(seconds=5), HTTP_UNAVAILABLE),
        (timedelta(seconds=5, milliseconds=1), HTTP_NO_CONTENT),
        (timedelta(hours=1), HTTP_NO_CONTENT),
    ],
)
async def test_early_delivery_due_offset_boundaries(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch", offset: "timedelta", expected_status: "int"
) -> "None":
    """Deliveries past the wait cap return 503 through 5 seconds and 204 beyond it."""
    live = await delivery()
    clock = _install_frozen_clock(monkeypatch)
    slept: "list[float]" = []

    async def fake_sleep(seconds: "float") -> "None":
        slept.append(seconds)

    monkeypatch.setattr(routes_module, "asyncio", SimpleNamespace(sleep=fake_sleep))
    monkeypatch.setattr(routes_module, "time", SimpleNamespace(monotonic=lambda: 100.0))

    enqueued = await live.service.enqueue(succeeds, scheduled_at=clock[0] + offset)
    response = await live.deliver(enqueued.id)

    assert response.status_code == expected_status
    assert slept == []
    assert executions == []


async def test_early_delivery_wait_is_capped_by_response_margin(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch"
) -> "None":
    """A small ``response_margin`` caps the inline wait at half the margin."""
    live = await delivery(dispatch_deadline=15, default_task_timeout=14.9, response_margin=0.1)
    clock = _install_frozen_clock(monkeypatch)
    slept: "list[float]" = []

    async def fake_sleep(seconds: "float") -> "None":
        slept.append(seconds)

    monkeypatch.setattr(routes_module, "asyncio", SimpleNamespace(sleep=fake_sleep))
    monkeypatch.setattr(routes_module, "time", SimpleNamespace(monotonic=lambda: 100.0))

    enqueued = await live.service.enqueue(succeeds, scheduled_at=clock[0] + timedelta(milliseconds=200))
    response = await live.deliver(enqueued.id)

    assert response.status_code == HTTP_UNAVAILABLE
    assert slept == []
    assert executions == []


@pytest.mark.parametrize(
    ("ref_kind", "header_kind", "expired", "offset_ms", "expected_status"),
    [
        ("cloudtasks", "short", False, 2000, HTTP_UNAVAILABLE),
        ("cloudtasks", "absent", False, 2000, HTTP_UNAVAILABLE),
        ("cloudtasks", "blank", False, 2000, HTTP_UNAVAILABLE),
        ("cloudtasks", "stale", False, 2000, HTTP_NO_CONTENT),
        ("cloudtasks", "stale", False, 50, HTTP_NO_CONTENT),
        ("cloudtasks", "full", False, 2000, HTTP_NO_CONTENT),
        ("none", "absent", False, 2000, HTTP_UNAVAILABLE),
        ("none", "absent", True, 2000, HTTP_NO_CONTENT),
        ("cloudtasks", "short", True, 2000, HTTP_UNAVAILABLE),
        ("reservation", "absent", False, 2000, HTTP_NO_CONTENT),
        ("cloudrun", "absent", False, 2000, HTTP_NO_CONTENT),
    ],
)
async def test_early_delivery_execution_ref_and_header_matrix(
    delivery: "Callable[..., Any]",
    cloud_tasks_config: "Callable[..., CloudTasksExecutionConfig]",
    monkeypatch: "pytest.MonkeyPatch",
    *,
    ref_kind: "str",
    header_kind: "str",
    expired: "bool",
    offset_ms: "int",
    expected_status: "int",
) -> "None":
    """Redelivery checks ``execution_ref`` ownership, expiry, and the short task-name header."""
    live = await delivery()
    clock = _install_frozen_clock(monkeypatch)
    slept: "list[float]" = []

    async def fake_sleep(seconds: "float") -> "None":
        slept.append(seconds)

    monkeypatch.setattr(routes_module, "asyncio", SimpleNamespace(sleep=fake_sleep))
    monkeypatch.setattr(routes_module, "time", SimpleNamespace(monotonic=lambda: 100.0))

    storage = live.service.get_queue_backend()
    lead = timedelta(seconds=2) if expired else timedelta(0)
    record = await storage.enqueue(
        SUCCEEDS,
        execution_backend="cloudtasks",
        scheduled_at=clock[0] + lead + timedelta(milliseconds=offset_ms),
        expires_at=clock[0] + timedelta(seconds=1) if expired else None,
    )
    short_name = f"lq-{record.id.hex}-r1-current"
    full_ref = f"{cloud_tasks_config().queue_path}/tasks/{short_name}"
    if ref_kind == "cloudtasks":
        reserved = await storage.reserve_scheduled_execution_ref(
            record.id, "cloudtasks", full_ref, expected_retry_count=0, expected_execution_ref=None
        )
        assert reserved is not None
    elif ref_kind == "reservation":
        await storage.set_execution_ref(
            record.id, "cloudtasks", f"{EXTERNAL_DISPATCH_RESERVATION_PREFIX}9999999999:tok"
        )
    elif ref_kind == "cloudrun":
        await storage.set_execution_ref(
            record.id, "cloudrun", "projects/example-project/locations/us-central1/jobs/worker/executions/exec-1"
        )
    if expired:
        clock[0] += lead

    headers: "dict[str, str]" = {}
    if header_kind == "short":
        headers["X-CloudTasks-TaskName"] = short_name
    elif header_kind == "blank":
        headers["X-CloudTasks-TaskName"] = "   "
    elif header_kind == "stale":
        headers["X-CloudTasks-TaskName"] = f"lq-{record.id.hex}-r0-stale"
    elif header_kind == "full":
        headers["X-CloudTasks-TaskName"] = full_ref

    response = await live.deliver(record.id, headers=headers)

    assert response.status_code == expected_status
    assert slept == []
    assert executions == []


@pytest.mark.parametrize(
    ("second_outcome", "expected_status"),
    [
        ("dispatch_error", HTTP_UNAVAILABLE),
        ("cancelled", HTTP_NO_CONTENT),
        ("running", HTTP_UNAVAILABLE),
        ("lookup_error", HTTP_UNAVAILABLE),
        ("still_scheduled", HTTP_UNAVAILABLE),
    ],
)
async def test_early_delivery_second_attempt_outcomes(
    delivery: "Callable[..., Any]", monkeypatch: "pytest.MonkeyPatch", second_outcome: "str", expected_status: "int"
) -> "None":
    """A second ``consume_one`` after an inline wait maps errors and state changes accurately."""
    live = await delivery()
    clock = _install_frozen_clock(monkeypatch)
    storage = live.service.get_queue_backend()
    enqueued = await live.service.enqueue(succeeds, scheduled_at=clock[0] + timedelta(milliseconds=40))
    calls = 0
    fail_next_lookup = False
    original_get_task = QueueService.get_task

    async def fake_sleep(seconds: "float") -> "None":
        if second_outcome != "still_scheduled":
            clock[0] += timedelta(seconds=seconds)

    async def fake_consume(_service: "QueueService", task_id: "UUID") -> "TaskExitCode":
        nonlocal calls, fail_next_lookup
        calls += 1
        if calls == 1:
            return TaskExitCode.CLAIM_LOST
        if second_outcome == "dispatch_error":
            msg = "retry dispatch failed"
            raise QueueDispatchError(msg, task_id=task_id, committed=True)
        if second_outcome == "cancelled":
            await storage.cancel_task(task_id)
        elif second_outcome == "running":
            claimed = await storage.claim_task(task_id)
            assert claimed is not None
        elif second_outcome == "lookup_error":
            fail_next_lookup = True
        return TaskExitCode.CLAIM_LOST

    async def maybe_fail_get_task(self: "QueueService", task_id: "UUID") -> "QueuedTaskRecord | None":
        if fail_next_lookup:
            msg = "storage unavailable"
            raise ConnectionError(msg)
        return await original_get_task(self, task_id)

    monkeypatch.setattr(routes_module, "asyncio", SimpleNamespace(sleep=fake_sleep))
    monkeypatch.setattr(routes_module, "time", SimpleNamespace(monotonic=lambda: 100.0))
    monkeypatch.setattr(routes_module, "consume_one", fake_consume)
    monkeypatch.setattr(QueueService, "get_task", maybe_fail_get_task)

    response = await live.deliver(enqueued.id)

    assert response.status_code == expected_status
    assert calls == 2


async def test_running_record_with_stale_task_name_header_still_returns_503(delivery: "Callable[..., Any]") -> "None":
    """A live running record still requests redelivery even when the task-name header is older."""
    live = await delivery()
    enqueued = await live.service.enqueue(succeeds)
    claimed, _expired = await live.service.claim_task(enqueued.id)
    assert claimed is not None

    response = await live.deliver(enqueued.id, headers={"X-CloudTasks-TaskName": "lq-stale-r0-old"})

    assert response.status_code == HTTP_UNAVAILABLE
    assert executions == []
