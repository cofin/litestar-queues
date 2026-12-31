"""Fenced worker heartbeat loop and claim-loss detection."""

import asyncio
import contextlib
import logging
import random
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import UUID

from litestar_queues.config import queue_backend_name
from litestar_queues.models import HeartbeatTouch

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence
    from typing import Protocol

    from litestar_queues.backends.base import ThreadedHeartbeater
    from litestar_queues.models import HeartbeatTouchResult, QueuedTaskRecord
    from litestar_queues.namespace import QueueNamespace

    class _HeartbeatBackend(Protocol):
        async def touch_heartbeats(self, touches: "Sequence[HeartbeatTouch]") -> "HeartbeatTouchResult": ...

        async def get_task(self, task_id: "UUID") -> "QueuedTaskRecord | None": ...

        def open_threaded_heartbeater(self) -> "ThreadedHeartbeater": ...

    class _HeartbeatConfig(Protocol):
        @property
        def names(self) -> "QueueNamespace": ...

    class _ObservabilityRuntime(Protocol):
        def record_counter(self, name: "str", value: "int" = 1, *, attributes: "Mapping[str, str]") -> "None": ...

        def record_duration(self, name: "str", seconds: "float", *, attributes: "Mapping[str, str]") -> "None": ...

        def record_gauge_delta(self, name: "str", delta: "int" = 1, *, attributes: "Mapping[str, str]") -> "None": ...

    class _HeartbeatService(Protocol):
        @property
        def config(self) -> "_HeartbeatConfig": ...

        @property
        def observability_runtime(self) -> "_ObservabilityRuntime": ...

        def get_queue_backend(self) -> "_HeartbeatBackend": ...

        async def publish_claim_lost(
            self, record: "QueuedTaskRecord", *, phase: "str", worker_id: "str", expected_retry_count: "int | None"
        ) -> "object": ...


__all__ = ("SingleTaskBeatSink", "WorkerHeartbeatManager")

_UNSET = object()

logger = logging.getLogger(__name__)


@dataclass(slots=True)
class _HeartbeatRegistration:
    expected_retry_count: "int | None"
    consecutive_misses: "int" = 0


class SingleTaskBeatSink:
    """Beat-detail sink for one externally executed task.

    Shares ``record_beat()``'s truncation and last-value-wins semantics with
    ``WorkerHeartbeatManager`` but never touches the backend itself. The owning
    heartbeat loop peeks the pending detail before each touch and clears it
    only once that touch succeeds, so a missed touch keeps the detail for the
    next attempt instead of losing it.
    """

    __slots__ = ("_detail", "_lock", "_task_id")

    def __init__(self, task_id: "UUID") -> "None":
        self._task_id = task_id
        self._detail: "str | None" = None
        self._lock = threading.Lock()

    def record_beat(self, task_id: "str", detail: "str | None") -> "None":
        """Store the latest progress detail for the bound task."""
        with contextlib.suppress(ValueError):
            if UUID(task_id) == self._task_id:
                capped = detail[:256] if isinstance(detail, str) else None
                with self._lock:
                    self._detail = capped

    def peek_detail(self) -> "str | None":
        """Return the currently pending detail without clearing it."""
        with self._lock:
            return self._detail

    def clear_detail(self, expected: "object" = _UNSET) -> "None":
        """Clear the pending detail after a successful heartbeat touch.

        When ``expected`` is provided, clears the stored detail only if no
        newer ``record_beat()`` replaced it while the touch was in flight.
        """
        with self._lock:
            if expected is _UNSET or self._detail == expected:
                self._detail = None


class WorkerHeartbeatManager:
    """Worker-owned bulk heartbeat ticker."""

    __slots__ = (
        "_beats",
        "_claim_loss_tasks",
        "_heartbeater",
        "_interval",
        "_jitter_fraction",
        "_lock",
        "_logger",
        "_loop",
        "_miss_threshold",
        "_on_claim_lost",
        "_registrations",
        "_service",
        "_stop_event",
        "_task",
        "_thread",
        "_thread_stop",
        "_threaded",
        "_worker_id",
    )

    def __init__(
        self,
        service: "_HeartbeatService",
        *,
        interval: "float",
        miss_threshold: "int" = 2,
        worker_id: "str",
        jitter_fraction: "float" = 0.1,
        on_claim_lost: "Callable[[UUID], None] | None" = None,
        threaded: "bool" = False,
    ) -> "None":
        self._service = service
        self._on_claim_lost = on_claim_lost
        self._logger = logging.getLogger(service.config.names.logger("worker", "heartbeat"))
        self._interval = interval
        self._miss_threshold = max(1, miss_threshold)
        self._worker_id = worker_id
        self._jitter_fraction = max(0.0, jitter_fraction)
        self._threaded = threaded
        self._lock = threading.Lock()
        self._registrations: "dict[UUID, _HeartbeatRegistration]" = {}
        self._beats: "dict[UUID, str | None]" = {}
        self._stop_event = asyncio.Event()
        self._task: "asyncio.Task[None] | None" = None
        self._thread_stop = threading.Event()
        self._thread: "threading.Thread | None" = None
        self._heartbeater: "ThreadedHeartbeater | None" = None
        self._loop: "asyncio.AbstractEventLoop | None" = None
        self._claim_loss_tasks: "set[asyncio.Task[None]]" = set()

    @property
    def has_registrations(self) -> "bool":
        """Whether any tasks are currently registered for heartbeat ticks."""
        with self._lock:
            return bool(self._registrations)

    def register(self, task_id: "UUID", *, expected_retry_count: "int | None") -> "None":
        """Register a running task for bulk heartbeat ticks."""
        with self._lock:
            is_new = task_id not in self._registrations
            self._registrations[task_id] = _HeartbeatRegistration(expected_retry_count=expected_retry_count)
        if is_new:
            self._record_gauge_delta("litestar_queues.heartbeat.active", 1)

    def unregister(self, task_id: "UUID") -> "None":
        """Remove a task from heartbeat ticks."""
        with self._lock:
            if task_id not in self._registrations:
                return
            del self._registrations[task_id]
            self._beats.pop(task_id, None)
        self._record_gauge_delta("litestar_queues.heartbeat.active", -1)

    def record_beat(self, task_id: "str", detail: "str | None") -> "None":
        """Store the latest progress detail for a registered task."""
        with contextlib.suppress(ValueError):
            parsed_task_id = UUID(task_id)
            capped = detail[:256] if isinstance(detail, str) else None
            with self._lock:
                if parsed_task_id in self._registrations:
                    self._beats[parsed_task_id] = capped

    async def start(self) -> "None":
        """Start the background heartbeat loop once."""
        if not self._threaded:
            if self._task is not None and not self._task.done():
                return
            self._stop_event.clear()
            self._task = asyncio.create_task(self._run())
            return

        if self._thread is not None and self._thread.is_alive():
            return
        self._loop = asyncio.get_running_loop()
        heartbeater = self._service.get_queue_backend().open_threaded_heartbeater()
        self._heartbeater = heartbeater
        self._thread_stop.clear()
        thread = threading.Thread(
            target=self._run_threaded, name=f"litestar-queues-heartbeat-{self._worker_id}", daemon=True
        )
        self._thread = thread
        try:
            thread.start()
        except BaseException:
            self._thread = None
            self._heartbeater = None
            with contextlib.suppress(Exception):
                heartbeater.close()
            raise

    async def aclose(self) -> "None":
        """Stop the loop, flush current registrations, and clear local state."""
        if self._threaded:
            await self._aclose_threaded()
            return
        self._stop_event.set()
        task = self._task
        if task is not None and not task.done():
            with contextlib.suppress(asyncio.CancelledError):
                await task
        await self._tick()
        self._clear_registrations()

    async def _aclose_threaded(self) -> "None":
        self._thread_stop.set()
        thread = self._thread
        self._thread = None
        if thread is not None and thread.is_alive():
            await asyncio.to_thread(thread.join, max(5.0, self._interval + 1.0))
        if thread is None:
            heartbeater = self._heartbeater
            self._heartbeater = None
            if heartbeater is not None:
                with contextlib.suppress(Exception):
                    heartbeater.close()
        if thread is not None:
            await asyncio.sleep(0)
        while self._claim_loss_tasks:
            pending_claim_losses = tuple(self._claim_loss_tasks)
            await asyncio.gather(*pending_claim_losses, return_exceptions=True)
            for pending in pending_claim_losses:
                self._claim_loss_tasks.discard(pending)
        self._clear_registrations()

    def _clear_registrations(self) -> "None":
        with self._lock:
            remaining = tuple(self._registrations)
        for task_id in remaining:
            self.unregister(task_id)
        with self._lock:
            self._beats.clear()

    def _snapshot_touches(self) -> "list[HeartbeatTouch]":
        with self._lock:
            return [
                HeartbeatTouch(
                    task_id=task_id,
                    expected_retry_count=registration.expected_retry_count,
                    metadata_patch={"progress_detail": detail} if (detail := self._beats.get(task_id)) else None,
                )
                for task_id, registration in sorted(self._registrations.items(), key=lambda item: item[0])
            ]

    def _record_flush_metrics(self, started_at: "float", result: "HeartbeatTouchResult") -> "dict[str, str]":
        attributes = self._metric_attributes()
        self._service.observability_runtime.record_duration(
            "litestar_queues.heartbeat.flush.duration", time.perf_counter() - started_at, attributes=attributes
        )
        self._service.observability_runtime.record_counter(
            "litestar_queues.heartbeat.flush", len(result.touched_task_ids), attributes=attributes
        )
        return attributes

    def _apply_touch_result(
        self,
        result: "HeartbeatTouchResult",
        *,
        remove_claim_lost: "bool",
        sent_beats: "dict[UUID, str | None] | None" = None,
    ) -> "tuple[int, list[tuple[UUID, int | None]]]":
        missed_count = 0
        claim_lost: "list[tuple[UUID, int | None]]" = []
        with self._lock:
            for task_id in result.touched_task_ids:
                touched_registration = self._registrations.get(task_id)
                if touched_registration is not None:
                    touched_registration.consecutive_misses = 0
                    if sent_beats is None or self._beats.get(task_id) == sent_beats.get(task_id):
                        self._beats.pop(task_id, None)
            for task_id in result.missed_task_ids:
                missed_registration = self._registrations.get(task_id)
                if missed_registration is None:
                    continue
                missed_registration.consecutive_misses += 1
                missed_count += 1
                if missed_registration.consecutive_misses >= self._miss_threshold:
                    if remove_claim_lost:
                        self._registrations.pop(task_id, None)
                        self._beats.pop(task_id, None)
                    claim_lost.append((task_id, missed_registration.expected_retry_count))
        return missed_count, claim_lost

    def _record_touch_result(
        self,
        started_at: "float",
        result: "HeartbeatTouchResult",
        *,
        remove_claim_lost: "bool",
        sent_beats: "dict[UUID, str | None] | None" = None,
    ) -> "list[tuple[UUID, int | None]]":
        attributes = self._record_flush_metrics(started_at, result)
        missed_count, claim_lost = self._apply_touch_result(
            result, remove_claim_lost=remove_claim_lost, sent_beats=sent_beats
        )
        if missed_count > 0:
            self._service.observability_runtime.record_counter(
                "litestar_queues.heartbeat.missed", missed_count, attributes=attributes
            )
        return claim_lost

    @staticmethod
    def _sent_beat_map(touches: "list[HeartbeatTouch]") -> "dict[UUID, str | None]":
        return {
            touch.task_id: str(touch.metadata_patch["progress_detail"])
            if touch.metadata_patch and "progress_detail" in touch.metadata_patch
            else None
            for touch in touches
        }

    async def _tick(self) -> "None":
        touches = self._snapshot_touches()
        if not touches:
            return
        sent_beats = self._sent_beat_map(touches)
        started_at = time.perf_counter()
        try:
            result = await self._service.get_queue_backend().touch_heartbeats(touches)
        except Exception as exc:  # noqa: BLE001 - backend failures must not kill heartbeat loops.
            self.record_failure(exc)
            return

        for task_id, expected_retry_count in self._record_touch_result(
            started_at, result, remove_claim_lost=False, sent_beats=sent_beats
        ):
            await self._publish_claim_lost(task_id, _HeartbeatRegistration(expected_retry_count=expected_retry_count))

    def _tick_threaded(self) -> "None":
        heartbeater = self._heartbeater
        if heartbeater is None:
            return
        touches = self._snapshot_touches()
        if not touches:
            return
        sent_beats = self._sent_beat_map(touches)
        started_at = time.perf_counter()
        try:
            result = heartbeater.touch_heartbeats(touches)
        except Exception as exc:  # noqa: BLE001 - backend failures must not kill heartbeat loops.
            self.record_failure(exc)
            return

        for task_id, expected_retry_count in self._record_touch_result(
            started_at, result, remove_claim_lost=True, sent_beats=sent_beats
        ):
            self._record_gauge_delta("litestar_queues.heartbeat.active", -1)
            self._schedule_claim_lost_from_thread(task_id, expected_retry_count)

    def _schedule_claim_lost_from_thread(self, task_id: "UUID", expected_retry_count: "int | None") -> "None":
        loop = self._loop
        if loop is None or loop.is_closed():
            return

        def _enqueue() -> "None":
            if loop.is_closed():
                return
            task = loop.create_task(
                self._publish_claim_lost(task_id, _HeartbeatRegistration(expected_retry_count=expected_retry_count))
            )
            self._claim_loss_tasks.add(task)
            task.add_done_callback(self._claim_loss_tasks.discard)

        with contextlib.suppress(RuntimeError):
            if not loop.is_closed():
                loop.call_soon_threadsafe(_enqueue)

    def _run_threaded(self) -> "None":
        try:
            while not self._thread_stop.is_set():
                delay = self._next_tick_delay()
                if self._thread_stop.wait(timeout=delay):
                    break
                self._safe_tick_threaded()
            if self._heartbeater is not None and self.has_registrations:
                self._safe_tick_threaded()
        finally:
            heartbeater = self._heartbeater
            self._heartbeater = None
            if heartbeater is not None:
                with contextlib.suppress(Exception):
                    heartbeater.close()

    def _safe_tick_threaded(self) -> "None":
        try:
            self._tick_threaded()
        except Exception as exc:  # noqa: BLE001 - defensive loop guard.
            self.record_failure(exc)

    async def _run(self) -> "None":
        while not self._stop_event.is_set():
            if await self._wait_for_next_tick():
                await self._safe_tick()

    async def _publish_claim_lost(self, task_id: "UUID", registration: "_HeartbeatRegistration") -> "None":
        try:
            record = await self._service.get_queue_backend().get_task(task_id)
            if record is not None:
                await self._service.publish_claim_lost(
                    record,
                    phase="heartbeat",
                    worker_id=self._worker_id,
                    expected_retry_count=registration.expected_retry_count,
                )
        except Exception as exc:  # noqa: BLE001 - backend/event failures are reported and contained.
            self.record_failure(exc)
        finally:
            superseded = False
            removed = False
            with self._lock:
                current = self._registrations.get(task_id)
                if current is not None and current.expected_retry_count != registration.expected_retry_count:
                    superseded = True
                elif current is not None:
                    del self._registrations[task_id]
                    self._beats.pop(task_id, None)
                    removed = True
            if removed:
                self._record_gauge_delta("litestar_queues.heartbeat.active", -1)
            if not superseded and self._on_claim_lost is not None:
                try:
                    self._on_claim_lost(task_id)
                except Exception as exc:  # noqa: BLE001 - a cancel hiccup must not kill the heartbeat loop.
                    self.record_failure(exc, "Queue worker claim-loss cancellation failed")

    async def _safe_tick(self) -> "None":
        try:
            await self._tick()
        except Exception as exc:  # noqa: BLE001 - defensive loop guard.
            self.record_failure(exc)

    async def _wait_for_next_tick(self) -> "bool":
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=self._next_tick_delay())
        except TimeoutError:
            return True
        return False

    def _next_tick_delay(self) -> "float":
        jitter = random.uniform(0, self._jitter_fraction) if self._jitter_fraction else 0  # noqa: S311
        return max(0.0, self._interval * (1 + jitter))

    def _metric_attributes(self) -> "dict[str, str]":
        backend_selector = getattr(self._service.config, "queue_backend", None)
        backend_name = (
            queue_backend_name(backend_selector)
            if backend_selector is not None
            else type(self._service.get_queue_backend()).__name__
        )
        return {"queue.backend": backend_name}

    def record_failure(self, exc: "BaseException", message: "str" = "Queue worker heartbeat tick failed") -> "None":
        """Record and log a heartbeat failure.

        This is the single emitter of ``litestar_queues.heartbeat.failure``;
        the worker delegates here so the label set stays consistent.
        """
        with contextlib.suppress(Exception):
            self._service.observability_runtime.record_counter(
                "litestar_queues.heartbeat.failure",
                1,
                attributes={**self._metric_attributes(), "worker.error.type": type(exc).__name__},
            )
        self._logger.warning(
            message, exc_info=(type(exc), exc, exc.__traceback__), extra={"worker_id": self._worker_id}
        )

    def _record_gauge_delta(self, name: "str", delta: "int") -> "None":
        self._service.observability_runtime.record_gauge_delta(name, delta, attributes=self._metric_attributes())
