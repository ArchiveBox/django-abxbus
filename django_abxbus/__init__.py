"""Project events from an existing abxbus bus into Django models."""

from __future__ import annotations

import asyncio
import contextvars
import time
from collections.abc import Awaitable, Callable, Coroutine, Hashable, Iterable
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, NamedTuple, TypeVar
from weakref import WeakValueDictionary

from asgiref.sync import AsyncToSync, ThreadSensitiveContext, sync_to_async
from django.db import connection, connections

# Import the event runtime only when needed. Idle workers can poll the ORM
# without initializing the event validators.
if TYPE_CHECKING:
    from abxbus import BaseEvent, EventBus

T = TypeVar("T")
E = TypeVar("E", bound="BaseEvent[Any]")


def task_context() -> contextvars.Context:
    """Start independent work while retaining the caller's other context variables."""
    from abxbus import EventBus

    context = contextvars.copy_context()
    context.run(EventBus.current_event_context.set, None)
    context.run(EventBus.current_handler_id_context.set, None)
    context.run(EventBus.current_eventbus_context.set, None)
    return context


@asynccontextmanager
async def db_context(*, serialize_sqlite: bool = False):
    """Give concurrent tasks their own ORM thread unless they share a writer."""
    # SQLite allows a single writer. A synchronous caller may also already
    # own the thread and connection for an active transaction.
    if (serialize_sqlite and connection.vendor != "postgresql") or getattr(AsyncToSync.executors, "current", None):
        yield
        return
    async with ThreadSensitiveContext() as context:
        try:
            yield
        finally:
            # A nested context borrows its caller's thread. Close only the
            # connections created on the thread we're about to release.
            if context.token:
                await sync_to_async(connections.close_all)()


def is_external_task_cancelled(error: asyncio.CancelledError) -> bool:
    from abxbus.event_handler import EventHandlerAbortedError, EventHandlerCancelledError

    return not isinstance(error, (EventHandlerAbortedError, EventHandlerCancelledError))


async def run_event_now(event: BaseEvent, timeout: float | None = None):
    """Run an emitted event and propagate any handler failures to the caller."""
    await event.now(timeout=timeout)
    await event.wait(timeout=timeout)
    await event.event_results_list()
    return event


async def drain_write(write: Coroutine[Any, Any, T]) -> T:
    """Finish an outstanding write before propagating cancellation."""
    # Cancelling sync_to_async can discard a write queued behind another
    # transaction. Cleanup must see the reported outcome before releasing a lock.
    task = asyncio.create_task(write)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


class WriteTiming(NamedTuple):
    queue: float
    worker: float
    cpu: float
    queries: int
    driver: float
    resume: float


async def measure_write(callback: Callable[..., T], *args, **kwargs) -> tuple[T, WriteTiming]:
    """Run synchronous ORM work and measure elapsed seconds without recording inputs or SQL."""
    queued = time.monotonic()
    queries = 0
    driver = 0.0

    def measure(execute, sql, params, many, context):
        nonlocal queries, driver
        before = time.monotonic()
        queries += 1
        try:
            return execute(sql, params, many, context)
        finally:
            driver += time.monotonic() - before

    def save():
        entered = time.monotonic()
        cpu = time.thread_time()
        # Driver time is nested in worker time, which also includes
        # transaction management and ORM work.
        with connection.execute_wrapper(measure):
            result = callback(*args, **kwargs)
        return result, entered, time.monotonic(), time.thread_time() - cpu

    result, entered, finished, cpu = await sync_to_async(save, thread_sensitive=True)()
    return result, WriteTiming(entered - queued, finished - entered, cpu, queries, driver, time.monotonic() - finished)


class EventBatch:
    """Collect sibling events for one ORM write at a boundary chosen by the caller."""

    def __init__(self, bus: EventBus, save: Callable, *, flush_on: Iterable[type[BaseEvent]]):
        self._batches: dict[str, list[BaseEvent]] = {}
        self._save = sync_to_async(save, thread_sensitive=True)
        for event in flush_on:
            bus.on(event, self.flush)

    def add(self, event: BaseEvent) -> None:
        if not event.event_parent_id:
            raise ValueError("Batched events need a parent")
        self._batches.setdefault(event.event_parent_id, []).append(event)

    async def flush(self, event: BaseEvent) -> None:
        # Pop before yielding so a second boundary cannot save this batch
        # twice or drain events belonging to a different parent.
        if event.event_parent_id and (events := self._batches.pop(event.event_parent_id, None)):
            await drain_write(self._save(events))


class Projection:
    """Share ordering and event history across a set of Django event handlers."""

    def __init__(self, bus: EventBus):
        self.bus = bus
        self._save_locks: WeakValueDictionary[Hashable, asyncio.Lock] = WeakValueDictionary()
        self._missing_finalize_tasks: set[asyncio.Task] = set()

    def save_lock(self, key: Hashable) -> asyncio.Lock:
        # Holders and waiters keep strong references. A long-running process
        # needn't retain a lock for every row it has ever updated.
        return self._save_locks.setdefault(key, asyncio.Lock())

    async def find_ancestor(self, event: BaseEvent, *event_types: type[E]) -> E | None:
        """Search retained history in order of preference without waiting for new events."""
        for event_type in event_types:
            ancestor = await self.bus.find(
                event_type,
                past=True,
                future=False,
                where=lambda candidate: self.bus.event_is_child_of(event, candidate),
            )
            if ancestor is not None:
                return ancestor

    def finalize_if_missing(
        self,
        request: BaseEvent,
        event_type: type[BaseEvent],
        finalize: Callable[..., Awaitable],
        **filters,
    ) -> None:
        """Run a callback if a request times out or finishes without a matching child."""

        async def when_done():
            try:
                await request.wait(timeout=request.event_timeout)
            except TimeoutError:
                await finalize(request)
                return
            event = await self.bus.find(event_type, child_of=request, past=True, future=False, **filters)
            if not isinstance(event, event_type):
                await finalize(request)

        # Waiting inside the handler itself would prevent request completion.
        task = asyncio.create_task(when_done())
        self._missing_finalize_tasks.add(task)
        task.add_done_callback(lambda done: self._missing_finalize_tasks.discard(done) or (None if done.cancelled() else done.exception()))

    async def flush_missing_finalizers(self) -> None:
        if self._missing_finalize_tasks:
            await asyncio.gather(*tuple(self._missing_finalize_tasks), return_exceptions=False)
