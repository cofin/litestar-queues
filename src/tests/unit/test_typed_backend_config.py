from dataclasses import dataclass
from typing import ClassVar

import pytest

from litestar_queues import QueueConfig, WorkerConfig
from litestar_queues.backends import BaseQueueBackend, queue_backend
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.execution import BaseExecutionBackend, execution_backend


@dataclass(frozen=True, slots=True)
class CustomQueueBackendConfig:
    backend_name: "ClassVar[str]" = "typed-test-queue"
    value: "str" = "queue-configured"


@dataclass(frozen=True, slots=True)
class CustomExecutionBackendConfig:
    backend_name: "ClassVar[str]" = "typed-test-execution"
    value: "str" = "execution-configured"


@queue_backend(CustomQueueBackendConfig.backend_name)
class TypedQueueBackend(BaseQueueBackend):
    __slots__ = ("backend_config",)

    def __init__(
        self, config: "QueueConfig | None" = None, *, backend_config: "CustomQueueBackendConfig | None" = None
    ) -> "None":
        super().__init__(config=config)
        self.backend_config = backend_config


@execution_backend(CustomExecutionBackendConfig.backend_name)
class TypedExecutionBackend(BaseExecutionBackend):
    __slots__ = ("execution_config",)

    def __init__(
        self, config: "QueueConfig | None" = None, *, execution_config: "CustomExecutionBackendConfig | None" = None
    ) -> "None":
        super().__init__(config=config)
        self.execution_config = execution_config


def test_queue_config_selects_typed_queue_backend() -> "None":
    backend_config = CustomQueueBackendConfig(value="configured")
    config = QueueConfig(queue_backend=backend_config)

    backend = config.get_queue_backend()

    assert isinstance(backend, TypedQueueBackend)
    assert backend.config is config
    assert backend.backend_config is backend_config


def test_queue_config_selects_typed_execution_backend() -> "None":
    execution_config = CustomExecutionBackendConfig(value="configured")
    config = QueueConfig(
        worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend=execution_config
    )

    backend = config.get_execution_backend()

    assert isinstance(backend, TypedExecutionBackend)
    assert backend.config is config
    assert backend.execution_config is execution_config


def test_cloudrun_execution_config_selects_cloudrun_backend() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig

    execution_config = CloudRunExecutionConfig(project_id="test-project", job_name="worker")
    config = QueueConfig(
        worker=WorkerConfig(placement="external"), queue_backend="memory", execution_backend=execution_config
    )

    backend = config.get_execution_backend()

    assert isinstance(backend, CloudRunExecutionBackend)
    assert backend.execution_config is execution_config
    assert execution_config.schedules_on_enqueue is True
    assert backend.schedules_on_enqueue is True


def test_queue_config_accepts_multiple_typed_execution_backends() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionBackend, CloudRunExecutionConfig
    from litestar_queues.execution.cloudtasks import CloudTasksExecutionBackend, CloudTasksExecutionConfig

    cloudtasks_cfg = CloudTasksExecutionConfig(
        project_id="test-project",
        location="us-central1",
        queue_id="default",
        service_url="https://app.example.com",
        service_account_email="tasks@test-project.iam.gserviceaccount.com",
        trust_platform_auth=True,
    )
    cloudrun_cfg = CloudRunExecutionConfig(project_id="test-project", job_name="heavy-worker")

    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="redis",
        execution_backend=cloudtasks_cfg,
        execution_backends=(cloudrun_cfg,),
    )

    resolved = config.resolved_execution_backends()
    assert set(resolved) == {"cloudtasks", "cloudrun"}
    assert isinstance(config.get_execution_backend("cloudtasks"), CloudTasksExecutionBackend)
    assert isinstance(config.get_execution_backend("cloudrun"), CloudRunExecutionBackend)


def test_queue_config_rejects_mismatched_execution_backends_mapping_key() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionConfig

    cloudrun_cfg = CloudRunExecutionConfig(project_id="test-project", job_name="heavy-worker")
    with pytest.raises(QueueConfigurationError, match="execution_backends"):
        QueueConfig(
            worker=WorkerConfig(placement="external"), queue_backend="redis", execution_backends={"wrong": cloudrun_cfg}
        )


def test_queue_config_poll_backoff_is_enabled_by_default() -> "None":
    """Adaptive polling backoff is the default; a bare QueueConfig() opts in automatically."""
    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")

    assert config.worker.poll_backoff_max == 30.0
    assert config.worker.poll_backoff_multiplier == 2.0
    assert config.worker.poll_jitter == 0.15


def test_queue_config_poll_backoff_max_none_opts_out_to_fixed_polling() -> "None":
    """worker_poll_backoff_max=None is the explicit, still-supported opt-out to fixed polling."""
    config = QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="external", poll_backoff_max=None))

    assert config.worker.poll_backoff_max is None


def test_queue_config_poll_backoff_accepts_boundary_values() -> "None":
    """Multiplier of one, maximum equal to base, and jitter zero/one are valid boundaries."""
    QueueConfig(
        queue_backend="memory",
        worker=WorkerConfig(placement="external", poll_interval=1.0, poll_backoff_max=1.0, poll_backoff_multiplier=1.0),
    )
    QueueConfig(
        queue_backend="memory",
        worker=WorkerConfig(placement="external", poll_interval=1.0, poll_backoff_max=2.0, poll_jitter=0.0),
    )
    QueueConfig(
        queue_backend="memory",
        worker=WorkerConfig(placement="external", poll_interval=1.0, poll_backoff_max=2.0, poll_jitter=1.0),
    )


def test_queue_config_rejects_backoff_max_below_base_interval() -> "None":
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.poll_backoff_max"):
        QueueConfig(
            queue_backend="memory", worker=WorkerConfig(placement="external", poll_interval=1.0, poll_backoff_max=0.5)
        )


@pytest.mark.parametrize("invalid_max", [0.0, -1.0])
def test_queue_config_rejects_non_positive_backoff_max(invalid_max: "float") -> "None":
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.poll_backoff_max"):
        QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="external", poll_backoff_max=invalid_max))


def test_queue_config_rejects_multiplier_below_one() -> "None":
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.poll_backoff_multiplier"):
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="external", poll_backoff_max=1.0, poll_backoff_multiplier=0.99),
        )


def test_queue_config_rejects_multiplier_below_one_even_without_backoff_max() -> "None":
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.poll_backoff_multiplier"):
        QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="external", poll_backoff_multiplier=0.5))


@pytest.mark.parametrize("invalid_jitter", [-0.01, 1.01])
def test_queue_config_rejects_jitter_outside_unit_interval(invalid_jitter: "float") -> "None":
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.poll_jitter"):
        QueueConfig(
            queue_backend="memory",
            worker=WorkerConfig(placement="external", poll_backoff_max=1.0, poll_jitter=invalid_jitter),
        )


def test_queue_config_rejects_jitter_outside_unit_interval_even_without_backoff_max() -> "None":
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.poll_jitter"):
        QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="external", poll_jitter=1.5))


def test_worker_config_expiry_sweep_defaults_and_disable_contract() -> "None":
    assert WorkerConfig().expiry_check_interval == 60.0
    assert WorkerConfig(expiry_check_interval=None).expiry_check_interval is None
    assert WorkerConfig(expiry_check_interval=0.0).expiry_check_interval == 0.0


def test_cloudrun_deferred_scheduler_accepts_cloudtasks_and_none() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionConfig

    assert CloudRunExecutionConfig(project_id="test-project", job_name="worker").deferred_scheduler is None
    assert (
        CloudRunExecutionConfig(
            project_id="test-project", job_name="worker", deferred_scheduler="cloudtasks"
        ).deferred_scheduler
        == "cloudtasks"
    )


@pytest.mark.parametrize("deferred_scheduler", ["pubsub", "sqs", "", True, 1])
def test_cloudrun_deferred_scheduler_rejects_invalid_values(deferred_scheduler: "object") -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionConfig

    with pytest.raises(QueueConfigurationError, match="deferred_scheduler"):
        CloudRunExecutionConfig(project_id="test-project", job_name="worker", deferred_scheduler=deferred_scheduler)  # type: ignore[arg-type]


def test_queue_config_validates_cloudtasks_overflow_execution_backend_registration() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionConfig
    from litestar_queues.execution.cloudtasks import CloudTasksExecutionConfig

    cloudtasks_cfg = CloudTasksExecutionConfig(
        project_id="test-project",
        location="us-central1",
        queue_id="default",
        service_url="https://app.example.com",
        service_account_email="tasks@test-project.iam.gserviceaccount.com",
        trust_platform_auth=True,
        overflow_execution_backend="cloudrun",
    )

    with pytest.raises(QueueConfigurationError, match="overflow_execution_backend"):
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="redis", execution_backend=cloudtasks_cfg)

    cloudrun_cfg = CloudRunExecutionConfig(project_id="test-project", job_name="heavy-worker")
    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="redis",
        execution_backend=cloudtasks_cfg,
        execution_backends=(cloudrun_cfg,),
    )
    assert set(config.resolved_execution_backends()) == {"cloudtasks", "cloudrun"}


def test_queue_config_validates_cloudrun_deferred_scheduler_registration() -> "None":
    from litestar_queues.execution.cloudrun import CloudRunExecutionConfig
    from litestar_queues.execution.cloudtasks import CloudTasksExecutionConfig

    cloudrun_cfg = CloudRunExecutionConfig(
        project_id="test-project", job_name="worker", deferred_scheduler="cloudtasks"
    )

    with pytest.raises(QueueConfigurationError, match="deferred_scheduler"):
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="redis", execution_backend=cloudrun_cfg)

    with pytest.raises(QueueConfigurationError, match="CloudTasksExecutionConfig"):
        QueueConfig(
            worker=WorkerConfig(placement="external"),
            queue_backend="redis",
            execution_backend=cloudrun_cfg,
            execution_backends=("cloudtasks",),
        )

    cloudtasks_cfg = CloudTasksExecutionConfig(
        project_id="test-project",
        location="us-central1",
        queue_id="default",
        service_url="https://app.example.com",
        service_account_email="tasks@test-project.iam.gserviceaccount.com",
        trust_platform_auth=True,
    )
    config = QueueConfig(
        worker=WorkerConfig(placement="external"),
        queue_backend="redis",
        execution_backend=cloudrun_cfg,
        execution_backends=(cloudtasks_cfg,),
    )
    assert set(config.resolved_execution_backends()) == {"cloudrun", "cloudtasks"}


def test_worker_config_rejects_negative_expiry_check_interval() -> "None":
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.expiry_check_interval"):
        WorkerConfig(expiry_check_interval=-1.0)
