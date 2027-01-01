import dataclasses
import os
from pathlib import Path

import pytest

import litestar_queues.config as config_module
from litestar_queues import QueueConfig, TaskRequest, WorkerConfig
from litestar_queues.backends.memory import InMemoryQueueBackend
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.service import QueueService
from litestar_queues.worker import Worker


def test_worker_receives_one_config_object() -> None:
    worker_config = WorkerConfig(id="worker-a", placement="external", max_concurrency=4, queues=("reports",))
    queue_config = QueueConfig(queue_backend="memory", worker=worker_config)
    service = QueueService(queue_config, queue_backend=InMemoryQueueBackend(queue_config))

    worker = Worker(service, worker_config)

    assert worker.worker_id == "worker-a"
    assert worker._max_concurrency == 4
    assert worker._queues == ("reports",)


def test_worker_cli_overrides_can_copy_without_mutating_app_config() -> None:
    configured = WorkerConfig(max_concurrency=2)
    overridden = dataclasses.replace(configured, max_concurrency=8)

    assert configured.max_concurrency == 2
    assert overridden.max_concurrency == 8


def test_claim_loss_cancellation_defaults_on_and_is_opt_out() -> None:
    queue_config = QueueConfig(queue_backend="memory", worker=WorkerConfig(placement="external"))
    service = QueueService(queue_config, queue_backend=InMemoryQueueBackend(queue_config))

    assert WorkerConfig().cancel_on_claim_loss is True
    assert Worker(service, WorkerConfig())._heartbeat_manager._on_claim_lost is not None
    assert Worker(service, WorkerConfig(cancel_on_claim_loss=False))._heartbeat_manager._on_claim_lost is None


def test_worker_stale_after_defaults_and_scales_with_heartbeat_budget() -> None:
    assert WorkerConfig().stale_after == 300.0
    assert WorkerConfig(stale_after=None).stale_after is None
    assert WorkerConfig(heartbeat_interval=120.0, heartbeat_miss_threshold=2).stale_after == 360.0
    assert WorkerConfig(stale_after=30.0, heartbeat_interval=120.0).stale_after == 30.0


def test_worker_startup_timeout_must_be_positive() -> None:
    assert WorkerConfig(startup_timeout=0.25).startup_timeout == 0.25

    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.startup_timeout"):
        WorkerConfig(startup_timeout=0)


@pytest.mark.parametrize("fraction", [0.0, 1.0])
def test_worker_heartbeat_jitter_accepts_inclusive_boundaries(fraction: float) -> None:
    worker_config = WorkerConfig(heartbeat_jitter_fraction=fraction)

    assert worker_config.heartbeat_jitter_fraction == fraction


@pytest.mark.parametrize("fraction", [-0.1, 1.1])
def test_worker_heartbeat_jitter_rejects_out_of_range_values(fraction: float) -> None:
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.heartbeat_jitter_fraction"):
        WorkerConfig(heartbeat_jitter_fraction=fraction)


def test_worker_queue_concurrency_validates_names_caps_and_selected_queues() -> None:
    assert WorkerConfig(queue_concurrency={"email": 1}).queue_concurrency == {"email": 1}

    with pytest.raises(QueueConfigurationError, match="queue names"):
        WorkerConfig(queue_concurrency={"": 1})
    with pytest.raises(QueueConfigurationError, match="values"):
        WorkerConfig(queue_concurrency={"email": 0})
    with pytest.raises(QueueConfigurationError, match=r"not in WorkerConfig\.queues"):
        WorkerConfig(queues=("reports",), queue_concurrency={"email": 1})


def test_task_request_names_the_bulk_enqueue_input() -> None:
    request = TaskRequest(task_name="reports.generate", args=("report-1",))

    assert request.task_name == "reports.generate"
    assert request.args == ("report-1",)


def test_sync_thread_pool_size_defaults_to_cgroup_aware_executor_policy(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_module, "_effective_cpu_count", lambda: 2)

    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory")

    assert config.sync_thread_pool_size == 6
    assert config.sync_thread_name_prefix == "litestar-queues"


def test_explicit_sync_thread_pool_size_is_preserved(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_module, "_effective_cpu_count", lambda: 2)

    config = QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", sync_thread_pool_size=40)

    assert config.sync_thread_pool_size == 40


def test_cgroup_v2_cpu_quota_is_rounded_up(tmp_path: Path) -> None:
    cpu_max = tmp_path / "cpu.max"
    cpu_max.write_text("150000 100000\n")

    assert config_module._cgroup_cpu_limit(cpu_max=cpu_max) == 2  # pyright: ignore[reportPrivateUsage]


def test_effective_cpu_count_honors_cgroup_quota(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config_module, "_cgroup_cpu_limit", lambda: 2)
    monkeypatch.setattr(os, "cpu_count", lambda: 16)
    monkeypatch.setattr(os, "sched_getaffinity", lambda _pid: set(range(8)), raising=False)
    monkeypatch.setattr(os, "process_cpu_count", lambda: 8, raising=False)

    assert config_module._effective_cpu_count() == 2  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("size", [0, -1])
def test_sync_thread_pool_size_must_be_positive(size: int) -> None:
    with pytest.raises(QueueConfigurationError, match="sync_thread_pool_size must be greater than 0"):
        QueueConfig(worker=WorkerConfig(placement="external"), queue_backend="memory", sync_thread_pool_size=size)


def test_worker_config_max_interruptions_defaults_and_validates() -> "None":
    assert WorkerConfig().max_interruptions == 3
    assert WorkerConfig(max_interruptions=1).max_interruptions == 1
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.max_interruptions"):
        WorkerConfig(max_interruptions=0)


def test_worker_config_hard_exit_timeout_defaults_and_validates() -> "None":
    assert WorkerConfig().hard_exit_timeout == 10.0
    assert WorkerConfig(hard_exit_timeout=None).hard_exit_timeout is None
    with pytest.raises(QueueConfigurationError, match=r"WorkerConfig\.hard_exit_timeout"):
        WorkerConfig(hard_exit_timeout=0)


def test_queue_config_validates_the_stale_requeue_priority_policy() -> "None":
    assert QueueConfig().stale_requeue_priority == "preserve"
    assert QueueConfig(stale_requeue_priority="preserve").stale_requeue_priority == "preserve"
    with pytest.raises(QueueConfigurationError, match=r"QueueConfig\.stale_requeue_priority"):
        QueueConfig(stale_requeue_priority=-1)
    with pytest.raises(QueueConfigurationError, match=r"QueueConfig\.stale_requeue_priority"):
        QueueConfig(stale_requeue_priority="keep")  # type: ignore[arg-type]
    with pytest.raises(QueueConfigurationError, match=r"QueueConfig\.stale_requeue_priority"):
        QueueConfig(stale_requeue_priority=True)


def test_cgroup_v2_max_skips_v1_quota_fallback(tmp_path: Path) -> None:
    cpu_max = tmp_path / "cpu.max"
    cpu_quota = tmp_path / "cpu.cfs_quota_us"
    cpu_period = tmp_path / "cpu.cfs_period_us"
    cpu_max.write_text("max 100000\n")
    cpu_quota.write_text("200000\n")
    cpu_period.write_text("100000\n")

    assert config_module._cgroup_cpu_limit(cpu_max=cpu_max, cpu_quota=cpu_quota, cpu_period=cpu_period) is None  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("batch_size", True),
        ("poll_interval", float("nan")),
        ("poll_interval", float("inf")),
        ("poll_interval", True),
        ("poll_backoff_max", float("inf")),
        ("poll_backoff_max", False),
        ("poll_backoff_multiplier", float("nan")),
        ("poll_jitter", float("nan")),
        ("heartbeat_jitter_fraction", float("inf")),
        ("hard_exit_timeout", float("-inf")),
        ("stale_after", True),
        ("terminal_retention", float("nan")),
        ("expiry_check_interval", float("nan")),
        ("expiry_check_interval", False),
        ("queue_concurrency", {"email": True}),
    ],
)
def test_worker_config_rejects_booleans_and_non_finite_numbers(field_name: str, value: object) -> None:
    with pytest.raises(QueueConfigurationError, match=rf"WorkerConfig\.{field_name}"):
        WorkerConfig(**{field_name: value})  # type: ignore[arg-type]


@pytest.mark.parametrize("invalid", ["cloudrun", b"cloudrun"])
def test_queue_config_rejects_bare_string_or_bytes_execution_backends(invalid: object) -> None:
    with pytest.raises(QueueConfigurationError, match="execution_backends"):
        QueueConfig(execution_backends=invalid)  # type: ignore[arg-type]


@pytest.mark.parametrize("invalid", ["my_app.tasks", b"my_app.tasks", ("ok", 123)])
def test_queue_config_rejects_invalid_task_modules(invalid: object) -> None:
    with pytest.raises(QueueConfigurationError, match="task_modules"):
        QueueConfig(task_modules=invalid)  # type: ignore[arg-type]


def test_queue_config_normalizes_task_modules_and_validates_scalar_fields() -> None:
    config = QueueConfig(task_modules=["pkg.a", "pkg.b"])
    assert config.task_modules == ("pkg.a", "pkg.b")

    with pytest.raises(QueueConfigurationError, match="must differ"):
        QueueConfig(service_dependency_key="shared", events_dependency_key="shared")

    with pytest.raises(QueueConfigurationError, match="decode_arguments"):
        QueueConfig(decode_arguments="yes")  # type: ignore[arg-type]


@pytest.mark.parametrize("invalid", [True, False, 1.5, 0, -10])
def test_queue_config_rejects_invalid_max_argument_identity_bytes(invalid: object) -> None:
    with pytest.raises(QueueConfigurationError, match="max_argument_identity_bytes"):
        QueueConfig(max_argument_identity_bytes=invalid)  # type: ignore[arg-type]


@pytest.mark.parametrize("invalid", [True, False, 1.5])
def test_queue_config_rejects_non_int_sync_thread_pool_size(invalid: object) -> None:
    with pytest.raises(QueueConfigurationError, match="sync_thread_pool_size"):
        QueueConfig(sync_thread_pool_size=invalid)  # type: ignore[arg-type]
