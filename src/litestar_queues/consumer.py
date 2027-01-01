"""Public, framework-agnostic consumer API for external execution backends.

``run_task`` / ``consume_one`` / ``TaskExitCode`` are the programmatic twin of
``litestar queues run-task``: run one queued record by id on any external
executor (a Cloud Run Job, a serverless handler, a custom runner) and exit with
a deterministic code. Click-free on purpose so broker consumers and in-process
handlers can import them without pulling ``click`` into the module graph (see
test_plugin_lifecycle import boundary).
"""

import argparse
import asyncio
import contextlib
import logging
import os
import threading
import time
from datetime import UTC, datetime, timedelta
from enum import IntEnum
from importlib import import_module
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID

from litestar_queues._environment import CONFIG_FACTORY_ENV, TASK_ID_ENV
from litestar_queues.backends.base import is_dispatch_reservation_stale, is_external_dispatch_reservation
from litestar_queues.config import DEFAULT_STALE_AFTER, QueueConfig
from litestar_queues.events import bind_beat_sink
from litestar_queues.exceptions import QueueConfigurationError
from litestar_queues.models import HeartbeatTouch, _ensure_utc_datetime
from litestar_queues.service import QueueService
from litestar_queues.task import load_task_modules
from litestar_queues.worker.heartbeat import SingleTaskBeatSink

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Mapping, Sequence
    from contextlib import AbstractAsyncContextManager

    from litestar_queues.backends.base import ThreadedHeartbeater
    from litestar_queues.models import HeartbeatTouchResult, QueuedTaskRecord

    ServiceFactory = Callable[[], QueueConfig | QueueService | AbstractAsyncContextManager[QueueService]]

__all__ = ("TaskExitCode", "consume_one", "main", "run_task")
_UNCLAIMED_STATUSES = frozenset({"pending", "scheduled"})
_NEAR_DUE_CLAIM_WINDOW = timedelta(seconds=5)
_DISPATCH_RESERVATION_WAIT_TIMEOUT = 5.0
_DISPATCH_RESERVATION_POLL_INITIAL = 0.05
_DISPATCH_RESERVATION_POLL_MAX = 0.5
logger = logging.getLogger("queues.consumer")


class TaskExitCode(IntEnum):
    """Deterministic external-consumer process exit codes.

    ``CANCELLED`` reports a record whose durable execution result is
    ``cancelled``. A consumer whose own caller was cancelled reports nothing at
    all: the cancellation propagates instead, because the record is still
    running and no outcome has been reached.
    """

    SUCCESS = 0
    FAILURE = 1
    MISSING_TASK_ID = 2
    INVALID_TASK_ID = 3
    MISSING_RECORD = 4
    UNKNOWN_TASK = 5
    CLAIM_LOST = 6
    CANCELLED = 7
    MISSING_CONFIG_FACTORY = 8


async def consume_one(
    queue: "QueueService",
    task_id: "UUID",
    *,
    expected_retry_count: "int | None" = None,
    expected_execution_ref: "str | None" = None,
) -> "TaskExitCode":
    """Claim, execute, and report one queued record identified by its id.

    The live record in the queue backend is authoritative; the id only locates
    it. Redelivery is fenced by the live ``expected_retry_count`` at claim time.

    The claim is taken before the task name is resolved, because retiring a
    record this process cannot run is itself a write, and a persistent backend
    only accepts one over a record that is running and owned.

    Returns:
        A deterministic task exit code.
    """
    record = await queue.get_task(task_id)
    if record is None:
        return TaskExitCode.MISSING_RECORD

    initial_now = datetime.now(UTC)
    initial_retry_count = record.retry_count
    initial_near_due = _is_scheduled_within_window(record, now=initial_now)
    initial_dispatch_reservation = _has_active_dispatch_reservation(
        record,
        initial_retry_count=initial_retry_count,
        expected_retry_count=expected_retry_count,
        expected_execution_ref=expected_execution_ref,
        now=initial_now,
    )
    claimed, claim_exit = await _claim_for_consumer(
        queue, record.id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
    )
    if claim_exit is not None:
        return claim_exit
    if claimed is None:
        outcome = await _handle_unclaimed_record(
            queue,
            record,
            initial_near_due=initial_near_due,
            initial_dispatch_reservation=initial_dispatch_reservation,
            initial_retry_count=initial_retry_count,
            expected_retry_count=expected_retry_count,
            expected_execution_ref=expected_execution_ref,
        )
        if isinstance(outcome, TaskExitCode):
            return outcome
        claimed = outcome

    task_registered = True
    try:
        queue.resolve_task(claimed.task_name)
    except KeyError:
        task_registered = False

    if not task_registered:
        return await _retire_unresolvable_record(queue, claimed)

    return await _execute_claimed_record(queue, claimed)


async def _recover_and_claim_stale_record(
    queue: "QueueService",
    record: "QueuedTaskRecord",
    *,
    expected_retry_count: "int | None",
    expected_execution_ref: "str | None",
    current: "QueuedTaskRecord | None" = None,
) -> "tuple[QueuedTaskRecord | None, TaskExitCode | None]":
    """Recover a stale running record inline when its previous consumer vanished.

    Returns:
        A tuple of ``(claimed_record, exit_code)`` where at most one is non-None.
    """
    if current is None:
        current = await queue.get_task(record.id)
    if current is None or current.status != "running":
        return None, None
    if expected_retry_count is not None and current.retry_count != expected_retry_count:
        return None, None
    if expected_execution_ref is not None and current.execution_ref != expected_execution_ref:
        return None, None
    stale_after = _stale_after_delta(queue.config)
    now = datetime.now(UTC)
    if current.heartbeat_at is not None and current.heartbeat_at > now - stale_after:
        return None, None
    previous_ref = current.execution_ref
    recovery = await queue.recover_stale_tasks(stale_after=stale_after, redispatch=False, include_resident_only=False)
    sibling_ids = [tid for tid in recovery.requeued_task_ids if tid != record.id]
    if sibling_ids:
        await queue._redispatch_requeued_tasks(sibling_ids)  # noqa: SLF001
    refreshed = await queue.get_task(record.id)
    if refreshed is None or refreshed.is_terminal:
        return None, TaskExitCode.SUCCESS
    if (
        refreshed.status in {"pending", "scheduled"}
        and refreshed.scheduled_at is not None
        and refreshed.scheduled_at > datetime.now(UTC)
    ):
        await queue.schedule_persisted(refreshed)
        return None, TaskExitCode.SUCCESS
    claimed, claim_exit = await _claim_for_consumer(queue, refreshed.id)
    if claim_exit is not None:
        return None, claim_exit
    if claimed is not None and previous_ref is not None:
        await _restore_execution_ref(queue, claimed, previous_ref)
    return claimed, None


async def _claim_for_consumer(
    queue: "QueueService",
    task_id: "UUID",
    *,
    expected_retry_count: "int | None" = None,
    expected_execution_ref: "str | None" = None,
) -> "tuple[QueuedTaskRecord | None, TaskExitCode | None]":
    claimed, expired, unseal_failed = await queue._claim_task_with_outcome(  # noqa: SLF001
        task_id,
        expected_retry_count=expected_retry_count,
        expected_execution_ref=expected_execution_ref,
        propagate_dispatch_error=True,
        include_resident_only=False,
    )
    if unseal_failed:
        return None, TaskExitCode.FAILURE
    if expired is not None:
        return None, TaskExitCode.CLAIM_LOST
    return claimed, None


async def _restore_execution_ref(queue: "QueueService", claimed: "QueuedTaskRecord", execution_ref: "str") -> "None":
    """Relink a record recovered inline to the execution or delivery that is running it.

    Stale recovery clears ``execution_ref`` because a requeued task normally
    gets a new dispatch. Inline recovery keeps running under the original
    dispatch, which still needs the reference for cancellation, reconciliation,
    and broker acknowledgement.
    """
    try:
        await queue.get_queue_backend().set_execution_ref(
            claimed.id, claimed.execution_backend, execution_ref, execution_profile=claimed.execution_profile
        )
    except Exception:
        logger.warning(
            "Failed to restore execution reference after stale recovery",
            exc_info=True,
            extra={"queue_task_id": str(claimed.id), "queue_task_name": claimed.task_name},
        )
        return
    claimed.execution_ref = execution_ref


async def _retire_unresolvable_record(queue: "QueueService", claimed: "QueuedTaskRecord") -> "TaskExitCode":
    """Fail a claimed record whose task name is not registered in this process.

    Redelivery cannot teach this process a name it does not have, so leaving the
    record active would strand it: on a self-dispatching queue there is no
    worker that will come back for it.

    Returns:
        ``UNKNOWN_TASK``, or ``CLAIM_LOST`` when the attempt moved on first.
    """
    updated = await queue.get_queue_backend().fail_task(
        claimed.id, f"Unknown queue task: {claimed.task_name!r}", retry=False, expected_retry_count=claimed.retry_count
    )
    if updated is None:
        await queue.publish_claim_lost(claimed, phase="unknown_task", expected_retry_count=claimed.retry_count)
        return TaskExitCode.CLAIM_LOST
    return TaskExitCode.UNKNOWN_TASK


async def run_task(
    *,
    config: "QueueConfig | None" = None,
    service: "QueueService | None" = None,
    service_factory: "ServiceFactory | None" = None,
    task_id: "str | None" = None,
    config_factory: "str | None" = None,
    task_modules: "str | None" = None,
    env: "Mapping[str, str] | None" = None,
) -> "TaskExitCode":
    """Resolve a service and run one queued task by id.

    The prefix-aware environment is the default source for every input; the
    override arguments take precedence over it. ``config_factory`` replaces the
    ``CONFIG_FACTORY`` env var, ``task_id`` replaces the ``TASK_ID`` value, and
    ``task_modules`` replaces ``TASK_MODULES``.

    Returns:
        A deterministic task exit code.
    """
    return await _run_task(
        config=config,
        service=service,
        service_factory=service_factory,
        task_id=task_id,
        config_factory=config_factory,
        task_modules=task_modules,
        env=env,
        force_reload_task_modules=True,
    )


def main(argv: "Sequence[str] | None" = None) -> "int":
    """Parse arguments and run one queued task record by id.

    Returns:
        A deterministic integer exit code matching `TaskExitCode`.
    """
    parser = argparse.ArgumentParser(
        prog="python -m litestar_queues.consumer", description="Run one queued task record by id."
    )
    parser.add_argument("--task-id", default=None, help="Run the queued record with this id.")
    parser.add_argument(
        "--config-factory",
        default=None,
        help="module:callable returning a QueueConfig, QueueService, or async context manager.",
    )
    parser.add_argument(
        "--task-modules", default=None, help="Comma-separated modules to import before running the task."
    )
    args = parser.parse_args(argv)
    exit_code = asyncio.run(
        run_task(
            task_id=args.task_id, config_factory=args.config_factory, task_modules=args.task_modules, env=os.environ
        )
    )
    return int(exit_code)


async def _run_task(
    *,
    config: "QueueConfig | None" = None,
    service: "QueueService | None" = None,
    service_factory: "ServiceFactory | None" = None,
    task_id: "str | None" = None,
    config_factory: "str | None" = None,
    task_modules: "str | None" = None,
    env: "Mapping[str, str] | None" = None,
    force_reload_task_modules: "bool" = True,
) -> "TaskExitCode":
    environ = os.environ if env is None else env
    has_task_id_override = task_id is not None
    requires_factory = _requires_config_factory(config=config, service=service, service_factory=service_factory)
    uses_config_factory = config_factory is not None or (requires_factory and bool(environ.get(CONFIG_FACTORY_ENV)))

    if config_factory is None and requires_factory and not environ.get(CONFIG_FACTORY_ENV):
        if not has_task_id_override and not environ.get(TASK_ID_ENV):
            return TaskExitCode.MISSING_TASK_ID
        _runtime_logger(config=config, service=service).error("External consumer process missing CONFIG_FACTORY")
        return TaskExitCode.MISSING_CONFIG_FACTORY

    async with contextlib.AsyncExitStack() as stack:
        provided_context: "Any" = None
        try:
            if service is None:
                if config_factory is not None:
                    resolved_factory: "ServiceFactory | None" = _import_factory(config_factory)
                elif service_factory is not None:
                    resolved_factory = service_factory
                else:
                    import_path = environ.get(CONFIG_FACTORY_ENV)
                    resolved_factory = _import_factory(import_path) if import_path else None
                provided_context = _call_config_factory(resolved_factory) if resolved_factory is not None else None
        except QueueConfigurationError:
            _runtime_logger(config=config, service=service).exception(
                "External consumer process cannot attach to the configured queue backend"
            )
            return TaskExitCode.MISSING_CONFIG_FACTORY
        except Exception:
            if uses_config_factory:
                _runtime_logger(config=config, service=service).exception(
                    "External consumer process could not load CONFIG_FACTORY"
                )
                return TaskExitCode.MISSING_CONFIG_FACTORY
            raise

        try:
            queue = await stack.enter_async_context(
                _open_provided_service(config=config, service=service, provided=provided_context)
            )
        except QueueConfigurationError:
            _runtime_logger(config=config, service=service).exception(
                "External consumer process cannot attach to the configured queue backend"
            )
            return TaskExitCode.MISSING_CONFIG_FACTORY

        _load_configured_task_modules(
            queue.config, environ, override=task_modules, force_reload=force_reload_task_modules
        )
        return await _resolve_and_consume(queue, environ, task_id=task_id)


async def _resolve_and_consume(
    queue: "QueueService", env: "Mapping[str, str]", *, task_id: "str | None"
) -> "TaskExitCode":
    raw = task_id if task_id is not None else env.get(TASK_ID_ENV)
    if not raw:
        return TaskExitCode.MISSING_TASK_ID
    try:
        record_id = UUID(raw)
    except ValueError:
        return TaskExitCode.INVALID_TASK_ID
    return await consume_one(queue, record_id)


async def _execute_claimed_record(queue: "QueueService", claimed: "QueuedTaskRecord") -> "TaskExitCode":
    expected_retry_count = claimed.retry_count
    beat_sink = SingleTaskBeatSink(claimed.id)
    with bind_beat_sink(beat_sink):
        if queue.config.worker.threaded_heartbeat:
            return await _execute_claimed_record_threaded(
                queue, claimed, expected_retry_count=expected_retry_count, beat_sink=beat_sink
            )
        return await _execute_claimed_record_asyncio(
            queue, claimed, expected_retry_count=expected_retry_count, beat_sink=beat_sink
        )


def _exit_code_for_record(updated: "QueuedTaskRecord") -> "TaskExitCode":
    if updated.status == "completed":
        return TaskExitCode.SUCCESS
    if updated.status == "cancelled":
        return TaskExitCode.CANCELLED
    return TaskExitCode.FAILURE


def _completed_cleanly(task: "asyncio.Task[QueuedTaskRecord]") -> "bool":
    return task.done() and not task.cancelled() and task.exception() is None and task.result().status != "running"


async def _await_execution_with_loss_watch(
    queue: "QueueService",
    claimed: "QueuedTaskRecord",
    *,
    expected_retry_count: "int",
    loss_task: "asyncio.Task[Any]",
    claim_was_lost: "Callable[[set[asyncio.Task[Any]]], bool]",
) -> "TaskExitCode":
    execution_task = asyncio.create_task(queue.execute_record(claimed, include_resident_only=False))
    try:
        done, _pending = await asyncio.wait({loss_task, execution_task}, return_when=asyncio.FIRST_COMPLETED)
        if claim_was_lost(done) and not _completed_cleanly(execution_task):
            if not execution_task.done():
                execution_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await execution_task
            await queue.publish_claim_lost(claimed, phase="heartbeat", expected_retry_count=expected_retry_count)
            return TaskExitCode.CLAIM_LOST
        updated = await execution_task
    except BaseException:
        if not execution_task.done():
            execution_task.cancel()
        with contextlib.suppress(BaseException):
            await execution_task
        raise
    return _exit_code_for_record(updated)


async def _execute_claimed_record_asyncio(
    queue: "QueueService", claimed: "QueuedTaskRecord", *, expected_retry_count: "int", beat_sink: "SingleTaskBeatSink"
) -> "TaskExitCode":
    heartbeat_task = asyncio.create_task(
        _heartbeat_loop(queue, claimed.id, expected_retry_count=expected_retry_count, beat_sink=beat_sink)
    )
    try:
        return await _await_execution_with_loss_watch(
            queue,
            claimed,
            expected_retry_count=expected_retry_count,
            loss_task=heartbeat_task,
            claim_was_lost=lambda done: heartbeat_task in done and not heartbeat_task.result(),
        )
    finally:
        heartbeat_task.cancel()
        try:
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat_task
        finally:
            await _null_heartbeats_quietly(queue, claimed.id, expected_retry_count=expected_retry_count)


async def _execute_claimed_record_threaded(
    queue: "QueueService", claimed: "QueuedTaskRecord", *, expected_retry_count: "int", beat_sink: "SingleTaskBeatSink"
) -> "TaskExitCode":
    interval = queue.config.worker.heartbeat_interval
    miss_threshold = max(1, queue.config.worker.heartbeat_miss_threshold)
    heartbeater = queue.get_queue_backend().open_threaded_heartbeater()
    stop_event = threading.Event()
    claim_lost_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    thread = threading.Thread(
        target=_run_consumer_heartbeat_thread,
        kwargs={
            "heartbeater": heartbeater,
            "task_id": claimed.id,
            "expected_retry_count": expected_retry_count,
            "interval": interval,
            "miss_threshold": miss_threshold,
            "beat_sink": beat_sink,
            "stop_event": stop_event,
            "claim_lost_event": claim_lost_event,
            "loop": loop,
        },
        name=f"litestar-queues-consumer-heartbeat-{claimed.id}",
        daemon=True,
    )
    try:
        thread.start()
    except BaseException:
        with contextlib.suppress(Exception):
            heartbeater.close()
        raise

    claim_lost_task = asyncio.create_task(claim_lost_event.wait())
    try:
        return await _await_execution_with_loss_watch(
            queue,
            claimed,
            expected_retry_count=expected_retry_count,
            loss_task=claim_lost_task,
            claim_was_lost=lambda _done: claim_lost_event.is_set(),
        )
    finally:
        stop_event.set()
        try:
            await asyncio.to_thread(thread.join, max(5.0, interval + 1.0))
        finally:
            claim_lost_task.cancel()
            try:
                with contextlib.suppress(asyncio.CancelledError):
                    await claim_lost_task
            finally:
                await _null_heartbeats_quietly(queue, claimed.id, expected_retry_count=expected_retry_count)


async def _null_heartbeats_quietly(queue: "QueueService", task_id: "UUID", *, expected_retry_count: "int") -> "None":
    """Clear a task heartbeat during consumer teardown without masking the task outcome."""
    try:
        await queue.get_queue_backend().null_heartbeats([task_id], expected_retry_count=expected_retry_count)
    except Exception:  # noqa: BLE001 - teardown cleanup must not mask task outcome or cancellation.
        _runtime_logger(service=queue).warning(
            "Clearing heartbeat during consumer teardown failed", exc_info=True, extra={"queue_task_id": str(task_id)}
        )


def _build_heartbeat_touch(task_id: "UUID", expected_retry_count: "int", detail: "str | None") -> "HeartbeatTouch":
    return HeartbeatTouch(
        task_id=task_id,
        expected_retry_count=expected_retry_count,
        metadata_patch={"progress_detail": detail} if detail else None,
    )


def _advance_heartbeat_misses(
    task_id: "UUID",
    result: "HeartbeatTouchResult",
    *,
    detail: "str | None",
    beat_sink: "SingleTaskBeatSink",
    consecutive_misses: "int",
    threshold: "int",
) -> "tuple[int, bool]":
    if task_id in result.touched_task_ids:
        beat_sink.clear_detail(detail)
        return 0, False
    if task_id in result.missed_task_ids:
        next_misses = consecutive_misses + 1
        return next_misses, next_misses >= threshold
    return consecutive_misses, False


def _run_consumer_heartbeat_thread(
    heartbeater: "ThreadedHeartbeater",
    *,
    task_id: "UUID",
    expected_retry_count: "int",
    interval: "float",
    miss_threshold: "int" = 2,
    beat_sink: "SingleTaskBeatSink",
    stop_event: "threading.Event",
    claim_lost_event: "asyncio.Event",
    loop: "asyncio.AbstractEventLoop",
) -> "None":
    threshold = max(1, miss_threshold)
    consecutive_misses = 0
    try:
        while not stop_event.wait(timeout=interval):
            detail = beat_sink.peek_detail()
            try:
                result = heartbeater.touch_heartbeats([_build_heartbeat_touch(task_id, expected_retry_count, detail)])
            except Exception:
                logger.warning("Consumer threaded heartbeat touch failed", exc_info=True)
                continue
            consecutive_misses, lost = _advance_heartbeat_misses(
                task_id,
                result,
                detail=detail,
                beat_sink=beat_sink,
                consecutive_misses=consecutive_misses,
                threshold=threshold,
            )
            if lost:
                with contextlib.suppress(RuntimeError):
                    if not loop.is_closed():
                        loop.call_soon_threadsafe(claim_lost_event.set)
                return
    finally:
        with contextlib.suppress(Exception):
            heartbeater.close()


async def _heartbeat_loop(
    queue: "QueueService", task_id: "UUID", *, expected_retry_count: "int", beat_sink: "SingleTaskBeatSink"
) -> "bool":
    interval = queue.config.worker.heartbeat_interval
    threshold = max(1, queue.config.worker.heartbeat_miss_threshold)
    consecutive_misses = 0
    while True:
        await asyncio.sleep(interval)
        detail = beat_sink.peek_detail()
        try:
            result = await queue.get_queue_backend().touch_heartbeats([
                _build_heartbeat_touch(task_id, expected_retry_count, detail)
            ])
        except Exception:
            logger.warning("Consumer heartbeat touch failed", exc_info=True)
            continue
        consecutive_misses, lost = _advance_heartbeat_misses(
            task_id,
            result,
            detail=detail,
            beat_sink=beat_sink,
            consecutive_misses=consecutive_misses,
            threshold=threshold,
        )
        if lost:
            return False


def _call_config_factory(factory: "ServiceFactory") -> "Any":
    provided = factory()
    if not isinstance(provided, QueueConfig) and not hasattr(provided, "__aenter__"):
        msg = "Consumer config factory must return a QueueConfig, QueueService, or async context manager."
        raise TypeError(msg)
    return provided


@contextlib.asynccontextmanager
async def _open_provided_service(
    *, config: "QueueConfig | None", service: "QueueService | None", provided: "Any"
) -> "AsyncIterator[QueueService]":
    if service is not None:
        yield service
        return
    if provided is not None:
        if isinstance(provided, QueueConfig):
            async with QueueService(provided) as queue:
                yield queue
            return
        async with provided as queue:
            yield queue
        return
    if config is None:
        msg = "External consumer process requires CONFIG_FACTORY when no QueueConfig or QueueService is provided."
        raise QueueConfigurationError(msg)
    async with QueueService(config) as queue:
        yield queue


def _requires_config_factory(
    *, config: "QueueConfig | None", service: "QueueService | None", service_factory: "ServiceFactory | None"
) -> "bool":
    return config is None and service is None and service_factory is None


def _import_factory(import_path: "str") -> "ServiceFactory":
    module_path, separator, attribute = import_path.partition(":")
    if not separator:
        module_path, attribute = import_path.rsplit(".", 1)
    module = import_module(module_path)
    factory = getattr(module, attribute)
    if not callable(factory):
        msg = f"Consumer config factory {import_path!r} is not callable."
        raise TypeError(msg)
    return cast("ServiceFactory", factory)


def _load_configured_task_modules(
    config: "QueueConfig", env: "Mapping[str, str]", *, override: "str | None" = None, force_reload: "bool" = True
) -> "None":
    modules = list(config.task_modules)
    extra = override if override is not None else env.get(_env_name(config, "TASK_MODULES"))
    if extra:
        modules.extend(module.strip() for module in extra.split(",") if module.strip())
    if modules:
        load_task_modules(tuple(modules), force_reload=force_reload)


def _env_name(config: "QueueConfig", suffix: "str") -> "str":
    if suffix == "TASK_ID":
        return TASK_ID_ENV
    for candidate in (config.execution_backend, *config.resolved_execution_backends().values()):
        env_name = getattr(candidate, "env_name", None)
        if callable(env_name):
            return str(env_name(suffix, namespace=config.names))
    return config.names.environment(suffix.lower())


async def _handle_unclaimed_record(
    queue: "QueueService",
    record: "QueuedTaskRecord",
    *,
    initial_near_due: "bool",
    initial_dispatch_reservation: "bool",
    initial_retry_count: "int",
    expected_retry_count: "int | None",
    expected_execution_ref: "str | None",
) -> "QueuedTaskRecord | TaskExitCode":
    """Resolve a missed claim by waiting on dispatch finalization, recovering stale runs, or classifying claim loss.

    Returns:
        A newly claimed record, or the exit code to return to the caller.
    """
    current = await queue.get_task(record.id)
    if initial_dispatch_reservation or _has_active_dispatch_reservation(
        current,
        initial_retry_count=initial_retry_count,
        expected_retry_count=expected_retry_count,
        expected_execution_ref=expected_execution_ref,
        now=datetime.now(UTC),
    ):
        claimed, reservation_exit, current = await _wait_for_dispatch_reservation(
            queue,
            record,
            current=current,
            initial_retry_count=initial_retry_count,
            expected_retry_count=expected_retry_count,
            expected_execution_ref=expected_execution_ref,
        )
        if reservation_exit is not None:
            return reservation_exit
        if claimed is not None:
            return claimed
    if current is not None and current.status == "running":
        claimed, recovered_exit = await _recover_and_claim_stale_record(
            queue,
            record,
            expected_retry_count=expected_retry_count,
            expected_execution_ref=expected_execution_ref,
            current=current,
        )
        if recovered_exit is not None:
            return recovered_exit
        if claimed is not None:
            return claimed
    elif _is_near_due_unclaimed(
        current,
        initial_near_due=initial_near_due,
        initial_retry_count=initial_retry_count,
        expected_retry_count=expected_retry_count,
        expected_execution_ref=expected_execution_ref,
    ):
        _runtime_logger(service=queue).debug(
            "Queue task is not yet due for claim", extra={"queue_task_id": str(record.id)}
        )
        return TaskExitCode.CLAIM_LOST
    await queue.publish_claim_lost(record, phase="claim")
    return TaskExitCode.CLAIM_LOST


def _has_active_dispatch_reservation(
    record: "QueuedTaskRecord | None",
    *,
    initial_retry_count: "int",
    expected_retry_count: "int | None",
    expected_execution_ref: "str | None",
    now: "datetime",
) -> "bool":
    """Return whether ``record`` is due and held by an active external dispatch reservation."""
    if (
        record is None
        or expected_execution_ref is not None
        or record.status not in _UNCLAIMED_STATUSES
        or record.retry_count != initial_retry_count
    ):
        return False
    if expected_retry_count is not None and record.retry_count != expected_retry_count:
        return False
    if record.scheduled_at is not None and _ensure_utc_datetime(record.scheduled_at) > now:
        return False
    return is_external_dispatch_reservation(record.execution_ref) and not is_dispatch_reservation_stale(
        record.execution_ref
    )


async def _wait_for_dispatch_reservation(
    queue: "QueueService",
    record: "QueuedTaskRecord",
    *,
    current: "QueuedTaskRecord | None",
    initial_retry_count: "int",
    expected_retry_count: "int | None",
    expected_execution_ref: "str | None",
) -> "tuple[QueuedTaskRecord | None, TaskExitCode | None, QueuedTaskRecord | None]":
    """Wait briefly for an active dispatch reservation to finalize or clear, then reclaim.

    Returns:
        A tuple of ``(claimed_record, exit_code, latest_record)`` where at most
        one of ``claimed_record`` and ``exit_code`` is non-``None``.
    """
    deadline = time.monotonic() + max(0.0, _DISPATCH_RESERVATION_WAIT_TIMEOUT)
    delay = max(0.0, _DISPATCH_RESERVATION_POLL_INITIAL)
    max_delay = max(delay, _DISPATCH_RESERVATION_POLL_MAX)
    while _has_active_dispatch_reservation(
        current,
        initial_retry_count=initial_retry_count,
        expected_retry_count=expected_retry_count,
        expected_execution_ref=expected_execution_ref,
        now=datetime.now(UTC),
    ):
        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            break
        await asyncio.sleep(min(delay, remaining))
        delay = min(delay * 2.0, max_delay) if delay > 0.0 else max_delay
        current = await queue.get_task(record.id)

    now = datetime.now(UTC)
    if (
        current is None
        or current.status not in _UNCLAIMED_STATUSES
        or current.retry_count != initial_retry_count
        or (expected_retry_count is not None and current.retry_count != expected_retry_count)
        or (current.scheduled_at is not None and _ensure_utc_datetime(current.scheduled_at) > now)
        or is_external_dispatch_reservation(current.execution_ref)
    ):
        return None, None, current

    claimed, claim_exit = await _claim_for_consumer(
        queue, record.id, expected_retry_count=expected_retry_count, expected_execution_ref=expected_execution_ref
    )
    if claim_exit is not None:
        return None, claim_exit, current
    if claimed is not None:
        return claimed, None, current
    return None, None, await queue.get_task(record.id)


def _is_scheduled_within_window(record: "QueuedTaskRecord", *, now: "datetime") -> "bool":
    """Return whether an unclaimed record is scheduled ahead within the near-due window."""
    if record.status not in _UNCLAIMED_STATUSES or record.scheduled_at is None:
        return False
    scheduled_at = _ensure_utc_datetime(record.scheduled_at)
    return now < scheduled_at <= now + _NEAR_DUE_CLAIM_WINDOW


def _is_near_due_unclaimed(
    current: "QueuedTaskRecord | None",
    *,
    initial_near_due: "bool",
    initial_retry_count: "int",
    expected_retry_count: "int | None",
    expected_execution_ref: "str | None",
) -> "bool":
    """Return whether a missed claim stayed on the same near-due unclaimed attempt."""
    if (
        current is None
        or current.status not in _UNCLAIMED_STATUSES
        or current.retry_count != initial_retry_count
        or current.scheduled_at is None
        or is_external_dispatch_reservation(current.execution_ref)
    ):
        return False
    if expected_retry_count is not None and current.retry_count != expected_retry_count:
        return False
    if expected_execution_ref is not None and current.execution_ref != expected_execution_ref:
        return False
    now = datetime.now(UTC)
    if (
        current.execution_ref is None
        and current.expires_at is not None
        and _ensure_utc_datetime(current.expires_at) <= now
    ):
        return False
    scheduled_at = _ensure_utc_datetime(current.scheduled_at)
    return (now < scheduled_at <= now + _NEAR_DUE_CLAIM_WINDOW) or (initial_near_due and scheduled_at <= now)


def _stale_after_delta(config: "QueueConfig") -> "timedelta":
    """Return the configured stale-heartbeat threshold for inline recovery."""
    if config.maintenance is not None and config.maintenance.stale_after is not None:
        return timedelta(seconds=config.maintenance.stale_after)
    if config.worker.stale_after is not None:
        return timedelta(seconds=config.worker.stale_after)
    return timedelta(seconds=DEFAULT_STALE_AFTER)


def _runtime_logger(*, config: "QueueConfig | None" = None, service: "QueueService | None" = None) -> "logging.Logger":
    resolved_config = service.config if service is not None else config
    if resolved_config is None:
        return logger
    return logging.getLogger(resolved_config.names.logger("consumer"))


if __name__ == "__main__":
    raise SystemExit(main())
