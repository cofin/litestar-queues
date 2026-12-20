"""Task execution context and helper APIs for queue event publishing."""

import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol

from litestar_queues.events.models import (
    QueueEvent,
    QueueEventActor,
    QueueEventEntityRef,
    QueueEventScope,
    _progress_percent,
)
from litestar_queues.exceptions import JobCancelledError

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from litestar_queues.events.publisher import QueueEventPublisher


__all__ = (
    "TaskBeatSink",
    "TaskExecutionContext",
    "beat",
    "bind_beat_sink",
    "bind_task_context",
    "get_current_task_context",
    "publish_task_event",
    "publish_task_log",
    "publish_task_progress",
    "require_current_task_context",
)


_current_task_context: 'ContextVar["TaskExecutionContext | None"]' = ContextVar(
    "litestar_queues_task_context", default=None
)
_current_beat_sink: 'ContextVar["TaskBeatSink | None"]' = ContextVar("litestar_queues_beat_sink", default=None)
_active_task_contexts: "dict[str, TaskExecutionContext]" = {}


class TaskBeatSink(Protocol):
    """Receives last-value-wins beat progress for a running task."""

    def record_beat(self, task_id: "str", detail: "str | None") -> "None":
        """Record the latest beat detail reported by ``task_id``."""
        ...


@dataclass(slots=True)
class TaskExecutionContext:
    """Context bound while a queue task is executing."""

    task_id: "str"
    """Hex or UUID string identifier of the executing task record."""

    task_name: "str"
    """Registered task name being executed."""

    queue: "str"
    """Logical queue name on which the task is running."""

    worker_id: "str | None"
    """Identifier of the worker executing the task, or `None` for inline runs."""

    execution_backend: "str"
    """Name of the execution backend executing the task."""

    execution_profile: "str | None"
    """Optional named execution profile used for this attempt."""

    attempt: "int"
    """One-based execution attempt number."""

    event_publisher: "QueueEventPublisher"
    """Event publisher bound to this task execution attempt."""

    scope_key: "str | None" = None
    """Optional default adopter scoping key (tenant, project, account) attached to events."""

    actor: "QueueEventActor | None" = None
    """Optional default actor metadata attached to events published in this context."""

    entity: "QueueEventEntityRef | None" = None
    """Optional default entity reference attached to events published in this context."""

    _sequence: "int" = field(default=0, init=False, repr=False)
    _cancelled: "asyncio.Event" = field(default_factory=asyncio.Event, init=False, repr=False)

    @property
    def is_cancelled(self) -> "bool":
        """Whether durable cancellation has reached this execution."""
        return self._cancelled.is_set()

    async def wait_cancelled(self) -> "None":
        """Wait until durable cancellation reaches this execution."""
        await self._cancelled.wait()

    def raise_if_cancelled(self) -> "None":
        """Raise `JobCancelledError` after cancellation is requested."""
        if self.is_cancelled:
            raise JobCancelledError

    def mark_cancelled(self) -> "None":
        """Signal that durable cancellation has been requested for this task attempt."""
        self._cancelled.set()

    async def progress(
        self,
        *,
        current: "float | None" = None,
        total: "float | None" = None,
        percent: "float | None" = None,
        message: "str | None" = None,
        payload: "dict[str, Any] | None" = None,
        channels: "Sequence[str] | None" = None,
        scope_key: "str | None" = None,
        actor: "QueueEventActor | None" = None,
        entity: "QueueEventEntityRef | None" = None,
        immediate: "bool" = False,
    ) -> "None":
        """Publish a task progress event."""
        progress_percent = _progress_percent(current, total, percent)
        await self.publish(
            "task.progress",
            message=message,
            progress_current=current,
            progress_total=total,
            progress_percent=progress_percent,
            payload=payload,
            channels=channels,
            scope_key=scope_key,
            actor=actor,
            entity=entity,
            immediate=immediate,
        )

    async def log(
        self,
        message: "str",
        *,
        level: "str" = "info",
        payload: "dict[str, Any] | None" = None,
        channels: "Sequence[str] | None" = None,
        scope_key: "str | None" = None,
        actor: "QueueEventActor | None" = None,
        entity: "QueueEventEntityRef | None" = None,
        immediate: "bool" = False,
    ) -> "None":
        """Publish a task log event."""
        await self.publish(
            "task.log",
            level=level,
            message=message,
            payload=payload,
            channels=channels,
            scope_key=scope_key,
            actor=actor,
            entity=entity,
            immediate=immediate,
        )

    async def event(
        self,
        event_type: "str",
        *,
        message: "str | None" = None,
        payload: "dict[str, Any] | None" = None,
        channels: "Sequence[str] | None" = None,
        scope_key: "str | None" = None,
        actor: "QueueEventActor | None" = None,
        entity: "QueueEventEntityRef | None" = None,
        immediate: "bool" = False,
    ) -> "None":
        """Publish a custom task event."""
        await self.publish(
            event_type,
            message=message,
            payload=payload,
            channels=channels,
            scope_key=scope_key,
            actor=actor,
            entity=entity,
            immediate=immediate,
        )

    async def lifecycle(
        self, event_type: "str", *, message: "str | None" = None, payload: "dict[str, Any] | None" = None
    ) -> "None":
        """Publish a worker-owned lifecycle event."""
        await self.publish(event_type, message=message, payload=payload)

    def beat(self, detail: "str | None" = None) -> "None":
        """Record last-value-wins progress for the next heartbeat tick."""
        sink = _current_beat_sink.get()
        if sink is None:
            return
        sink.record_beat(self.task_id, detail)

    async def publish(
        self,
        event_type: "str",
        *,
        level: "str | None" = None,
        message: "str | None" = None,
        progress_current: "float | None" = None,
        progress_total: "float | None" = None,
        progress_percent: "float | None" = None,
        payload: "dict[str, Any] | None" = None,
        channels: "Sequence[str] | None" = None,
        scope: "QueueEventScope" = "task",
        scope_key: "str | None" = None,
        actor: "QueueEventActor | None" = None,
        entity: "QueueEventEntityRef | None" = None,
        immediate: "bool" = False,
    ) -> "QueueEvent":
        """Build and publish an event for this task context.

        Returns:
            The published queue event.
        """
        event = QueueEvent(
            type=event_type,
            scope=scope,
            scope_key=scope_key if scope_key is not None else self.scope_key,
            task_id=self.task_id,
            task_name=self.task_name,
            queue=self.queue,
            worker_id=self.worker_id,
            execution_backend=self.execution_backend,
            execution_profile=self.execution_profile,
            attempt=self.attempt,
            sequence=self._next_sequence(),
            level=level,
            message=message,
            progress_current=progress_current,
            progress_total=progress_total,
            progress_percent=progress_percent,
            payload=dict(payload or {}),
            actor=actor if actor is not None else self.actor,
            entity=entity if entity is not None else self.entity,
        )
        await self.event_publisher.publish(event, channels=channels, immediate=immediate)
        return event

    def _next_sequence(self) -> "int":
        self._sequence += 1
        return self._sequence


def get_current_task_context() -> "TaskExecutionContext | None":
    """Return the task execution context for the current async context."""
    return _current_task_context.get()


def require_current_task_context() -> "TaskExecutionContext":
    """Return the current task context or raise if none is bound.

    Raises:
        RuntimeError: If no task context is bound.
    """
    context = get_current_task_context()
    if context is None:
        msg = "No queue task execution context is currently bound."
        raise RuntimeError(msg)
    return context


async def publish_task_progress(
    *,
    current: "float | None" = None,
    total: "float | None" = None,
    percent: "float | None" = None,
    message: "str | None" = None,
    payload: "dict[str, Any] | None" = None,
    channels: "Sequence[str] | None" = None,
    scope_key: "str | None" = None,
    actor: "QueueEventActor | None" = None,
    entity: "QueueEventEntityRef | None" = None,
    immediate: "bool" = False,
    strict: "bool" = False,
) -> "None":
    """Publish progress through the currently bound task context, if any."""
    context = require_current_task_context() if strict else get_current_task_context()
    if context is None:
        return
    await context.progress(
        current=current,
        total=total,
        percent=percent,
        message=message,
        payload=payload,
        channels=channels,
        scope_key=scope_key,
        actor=actor,
        entity=entity,
        immediate=immediate,
    )


async def publish_task_log(
    message: "str",
    *,
    level: "str" = "info",
    payload: "dict[str, Any] | None" = None,
    channels: "Sequence[str] | None" = None,
    scope_key: "str | None" = None,
    actor: "QueueEventActor | None" = None,
    entity: "QueueEventEntityRef | None" = None,
    immediate: "bool" = False,
    strict: "bool" = False,
) -> "None":
    """Publish a log event through the currently bound task context, if any."""
    context = require_current_task_context() if strict else get_current_task_context()
    if context is None:
        return
    await context.log(
        message,
        level=level,
        payload=payload,
        channels=channels,
        scope_key=scope_key,
        actor=actor,
        entity=entity,
        immediate=immediate,
    )


async def publish_task_event(
    event_type: "str",
    *,
    message: "str | None" = None,
    payload: "dict[str, Any] | None" = None,
    channels: "Sequence[str] | None" = None,
    scope_key: "str | None" = None,
    actor: "QueueEventActor | None" = None,
    entity: "QueueEventEntityRef | None" = None,
    immediate: "bool" = False,
    strict: "bool" = False,
) -> "None":
    """Publish a custom event through the currently bound task context, if any."""
    context = require_current_task_context() if strict else get_current_task_context()
    if context is None:
        return
    await context.event(
        event_type,
        message=message,
        payload=payload,
        channels=channels,
        scope_key=scope_key,
        actor=actor,
        entity=entity,
        immediate=immediate,
    )


def beat(detail: "str | None" = None) -> "None":
    """Record progress through the currently bound task context, if any."""
    context = get_current_task_context()
    if context is not None:
        context.beat(detail)


@contextmanager
def bind_task_context(context: "TaskExecutionContext") -> "Iterator[TaskExecutionContext]":
    """Bind `context` as the current task execution context.

    This is the supported entry point for external runtimes adopting the events
    subpackage standalone. While bound, `require_current_task_context()` and
    the module-level publish helpers resolve to `context`.

    Yields:
        The bound task execution context.
    """
    previous = _active_task_contexts.get(context.task_id)
    _active_task_contexts[context.task_id] = context
    token = _current_task_context.set(context)
    try:
        yield context
    finally:
        if _active_task_contexts.get(context.task_id) is context:
            if previous is None:
                _active_task_contexts.pop(context.task_id, None)
            else:
                _active_task_contexts[context.task_id] = previous
        _current_task_context.reset(token)


@contextmanager
def bind_beat_sink(sink: "TaskBeatSink") -> "Iterator[TaskBeatSink]":
    """Bind `sink` to receive `TaskExecutionContext.beat()` calls.

    Yields:
        The bound beat sink.
    """
    token = _current_beat_sink.set(sink)
    try:
        yield sink
    finally:
        _current_beat_sink.reset(token)


def _cancel_task_context(task_id: "str") -> "None":
    context = _active_task_contexts.get(task_id)
    if context is not None:
        context.mark_cancelled()
