"""Project events from an existing abxbus bus into Django models."""

from __future__ import annotations

import asyncio
import contextvars
import inspect
import logging
import sys
import time
from collections.abc import Awaitable, Callable, Coroutine, Hashable, Iterable
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import datetime
from functools import wraps
from typing import TYPE_CHECKING, Any, Generic, NamedTuple, TypeVar
from weakref import WeakValueDictionary

from asgiref.sync import AsyncToSync, ThreadSensitiveContext, sync_to_async
from django.db import close_old_connections, connection, connections
from django.utils import timezone

# Import the event runtime only when needed. Idle workers can poll the ORM
# without initializing the event validators.
if TYPE_CHECKING:
    from abxbus import BaseEvent, EventBus
    from django.db.models import QuerySet

T = TypeVar("T")
E = TypeVar("E", bound="BaseEvent[Any]")


def task_context() -> contextvars.Context:
    """Copy the current context without the active event, handler or bus.

    Pass the result to `asyncio.create_task` as `context` to start an independent event chain.
    """
    from abxbus import EventBus

    context = contextvars.copy_context()
    context.run(EventBus.current_event_context.set, None)
    context.run(EventBus.current_handler_id_context.set, None)
    context.run(EventBus.current_eventbus_context.set, None)
    return context


@asynccontextmanager
async def db_context(*, serialize_sqlite: bool = False):
    """Use `async with` to give a task its own thread for Django database calls.

    Set `serialize_sqlite=True` to share a writer on SQLite. Nested calls reuse the current database thread.
    SQLite allows a single writer. A synchronous caller may also already
    own the thread and connection for an active transaction.
    """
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
    """Return `True` for cancellation outside abxbus’s handler abort and cancellation exceptions."""
    from abxbus.event_handler import EventHandlerAbortedError, EventHandlerCancelledError

    return not isinstance(error, (EventHandlerAbortedError, EventHandlerCancelledError))


async def run_event_now(event: BaseEvent, timeout: float | None = None):
    """Await this after emitting an event when you need all handlers to finish before continuing.

    Returns the event and propagates any handler error.
    """
    await event.now(timeout=timeout)
    # now() also joins an event already claimed by the bus. Reading results
    # separately is required because handler errors live on the event.
    await event.event_results_list()
    return event


async def drain_write(write: Coroutine[Any, Any, T]) -> T:
    """Wrap a database write in this call when cleanup must wait for the write to finish.

    Returns the write’s result. If the caller is cancelled, the write finishes before cancellation
    propagates.
    """
    # Cancelling sync_to_async can discard a write queued behind another
    # transaction. Cleanup must see the reported outcome before releasing a lock.
    task = asyncio.create_task(write)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


class WriteTiming(NamedTuple):
    """Inspect the timings returned by `measure_write()`. Durations are in seconds. `queue` and `resume`
    measure waits before and after the worker runs. `worker` includes the time spent in the database driver
    (`driver`). `cpu` measures thread CPU time and `queries` counts SQL calls.
    """

    queue: float
    worker: float
    cpu: float
    queries: int
    driver: float
    resume: float


async def measure_write(callback: Callable[..., T], *args, **kwargs) -> tuple[T, WriteTiming]:
    """Call from an async handler to run a synchronous database function on Django’s database thread.

    Returns the function’s result and a timing record. Read `queries` for the SQL call count and `worker`
    for the total time spent in the worker thread in seconds.
    """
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


class WriteTrace(Generic[E]):
    """Measure how long an event waits for the database and how long its handler runs.

    Create one instance for related handlers. Supply a logger and, optionally, functions that return
    the event's timestamp and a safe label for the log. Timings and SQL counts belong to each call.
    """

    def __init__(
        self,
        logger: logging.Logger,
        *,
        enabled: Callable[[], bool] | None = None,
        timestamp: Callable[[E], datetime | None] | None = None,
        context: Callable[[E], str] | None = None,
        slow_seconds: float = 1.0,
    ):
        self.logger = logger
        self.enabled = enabled
        self.timestamp = timestamp
        self.context = context
        self.slow_seconds = slow_seconds

    async def save(self, callback: Callable[..., T], event: E, *args, **kwargs) -> T:
        """Run `callback(event, ...)` on Django's database thread and return its result.

        Log a timing breakdown if the elapsed time since the event reaches `slow_seconds`, or on
        every write while `enabled()` is true. Only the supplied context is logged from the event.
        """
        queued = time.monotonic()
        timestamp = self.timestamp(event) if self.timestamp else None
        age = (timezone.now() - timestamp).total_seconds() if timestamp else 0
        result, timing = await measure_write(callback, event, *args, **kwargs)
        if age + time.monotonic() - queued >= self.slow_seconds or (self.enabled and self.enabled()):
            self.logger.info(
                "PERF_TRACE label=%s%s before_ms=%.1f queue_ms=%.1f worker_ms=%.1f cpu_ms=%.1f queries=%d driver_ms=%.1f resume_ms=%.1f",
                getattr(callback, "__name__", type(callback).__name__),
                f" {self.context(event)}" if self.context else "",
                age * 1000,
                timing.queue * 1000,
                timing.worker * 1000,
                timing.cpu * 1000,
                timing.queries,
                timing.driver * 1000,
                timing.resume * 1000,
            )
        return result

    @contextmanager
    def span(self, label: str):
        """Use `with trace.span(label)` around part of a handler.

        While `enabled()` is true, exiting the block writes elapsed milliseconds to standard error,
        including when the operation fails.
        """
        if not self.enabled or not self.enabled():
            yield
            return
        started_at = time.perf_counter()
        try:
            yield
        finally:
            elapsed_ms = (time.perf_counter() - started_at) * 1000
            print(f"PERF_TRACE label={label} ms={elapsed_ms:.3f}", file=sys.stderr, flush=True)

    def trace(self, label: str):
        """Decorate a synchronous or async handler to time the entire call with `span(label)`."""

        def decorate(func):
            if not inspect.iscoroutinefunction(func):
                return self.span(label)(func)

            # The regular context manager would time only coroutine creation.
            @wraps(func)
            async def wrapped(*args, **kwargs):
                with self.span(label):
                    return await func(*args, **kwargs)

            return wrapped

        return decorate


class EventBatch:
    """Collect related events for a single database write.

    Create one batch when registering handlers. Call `batch.add(event)` as each item arrives. The batch
    keeps items in memory by parent ID. When the bus emits a type in `flush_on`, the batch removes that
    parent’s list and passes it to your synchronous `save` function.
    """

    def __init__(self, bus: EventBus, save: Callable, *, flush_on: Iterable[type[BaseEvent]]):
        self._batches: dict[str, list[BaseEvent]] = {}
        self._save = sync_to_async(save, thread_sensitive=True)
        for event in flush_on:
            bus.on(event, self.flush)

    def add(self, event: BaseEvent) -> None:
        """Queue an event for its parent’s next batch. Raises `ValueError` if the event has no parent."""
        if not event.event_parent_id:
            raise ValueError("Batched events need a parent")
        self._batches.setdefault(event.event_parent_id, []).append(event)

    async def flush(self, event: BaseEvent) -> None:
        # Pop before yielding so a second boundary cannot save this batch
        # twice or drain events belonging to a different parent.
        # Save queued events with the same parent as `event`. An empty batch makes no database call.
        """Take the batch with the same parent as `event` and wait for the save to finish. An empty
        batch makes no database call. A second completion cannot save the same batch twice.
        """
        if event.event_parent_id and (events := self._batches.pop(event.event_parent_id, None)):
            await drain_write(self._save(events))


class Projection:
    """Subclass this to update Django rows when events arrive.

    Create one instance per set of related handlers and register them on the bus. Each instance tracks locks
    for pending writes and outstanding checks for missing events. Use `find_ancestor()` to look up the
    request that triggered an event.
    """

    def __init__(self, bus: EventBus):
        self.bus = bus
        self._save_locks: WeakValueDictionary[Hashable, asyncio.Lock] = WeakValueDictionary()
        self._missing_finalize_tasks: set[asyncio.Task[None]] = set()
        self._missing_finalize_error: BaseException | None = None

    def save_lock(self, key: Hashable) -> asyncio.Lock:
        # Holders and waiters keep strong references. A long-running process
        # needn't retain a lock for every row it has ever updated.
        """Use `async with self.save_lock(key)` around updates to one row.

        Handlers sharing the same instance and key wait for each other. The lock is released on leaving the
        block. Use database constraints for updates from separate processes.
        """
        return self._save_locks.setdefault(key, asyncio.Lock())

    async def find_ancestor(self, event: BaseEvent, *event_types: type[E]) -> E | None:
        """Look up a parent or earlier ancestor in the bus history.

        Try event types in order and return `None` if none match.
        """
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
        """Schedule an asynchronous check when a request should produce a child event.

        The projection calls `finalize(request)` if the request times out or finishes without a match. Await
        `flush_missing_finalizers()` before shutdown to let pending checks complete.
        """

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
        task.add_done_callback(self._missing_finalize_done)

    def _missing_finalize_done(self, task: asyncio.Task[None]) -> None:
        # Workers may run for hours before flushing. Release completed tasks
        # immediately but keep the first failure even if the bus is idle by then.
        self._missing_finalize_tasks.discard(task)
        if not task.cancelled():
            error = task.exception()
            if self._missing_finalize_error is None:
                self._missing_finalize_error = error

    async def flush_missing_finalizers(self) -> None:
        """Finish all pending checks before raising the first failure, once."""
        # A failed write must not let shutdown close the bus under its siblings.
        while self._missing_finalize_tasks:
            await asyncio.gather(*self._missing_finalize_tasks, return_exceptions=True)
        if self._missing_finalize_error is not None:
            error, self._missing_finalize_error = self._missing_finalize_error, None
            raise error


State = TypeVar("State")
Result = TypeVar("Result")


@dataclass
class Lease(Generic[State, Result]):
    """Track the event, expiry and application state of a single `LeasedProjection` attempt. `published` holds its saved result."""

    event_id: str
    expires_at: datetime | None
    state: State
    published: Result | None = None


class LeasedProjection(Projection, Generic[State, Result]):
    """When a worker takes a job, it reserves the row until a deadline. That reservation is called a **lease**.
    LeasedProjection keeps a delayed event from completing a newer attempt at the same job.

    1. After claiming the row, call `begin()` with its ID, request event, deadline and settings for this attempt.
    2. Call `renew_lease()` while the worker runs. A result of `False` means the row or deadline changed.
    3. Use `publish()` to check ownership and prepare data on the database thread. The output writer runs
    separately so lease renewals can continue.
    4. Call `finish()` on completion. Only the matching request receives the saved result, once.

    ![A package scan renews its lease and returns the installed Django version on completion](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/lease.png)

    [Worker example](tests/test_projection.py) · [Batch updates in Django](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/services/archive_result_service.py) · [Worker leases](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/services/snapshot_service.py)
    """

    def __init__(self, bus: EventBus, queryset: QuerySet, *, lease_field: str):
        super().__init__(bus)
        self._rows = queryset
        self._lease_field = lease_field
        self._leases: dict[Hashable, Lease[State, Result]] = {}
        self._ownership_lock = asyncio.Lock()

    def interrupted(self) -> bool:
        """Return whether the worker has lost permission to publish its current work."""
        return False

    async def begin(self, key: Hashable, request: BaseEvent, expires_at: datetime | None, state: State) -> None:
        """Call from the request handler after claiming a row. Use its primary key as `key`.

        This replaces the previous request in memory. Pass the row's current expiry and any data
        needed later by the writer, such as the options chosen for an export.
        """
        async with self._ownership_lock:
            self._leases[key] = Lease(request.event_id, expires_at, state)

    async def renew_lease(self, key: Hashable, lease_until: datetime) -> bool | None:
        """Call on a worker heartbeat to extend the expiry in the database and in memory.

        Returns `True` on success, `False` if the row or expiry no longer matches and `None` if
        this instance has no active request for the key.
        """
        async with self._ownership_lock:
            lease = self._leases.get(key)
            if lease is None:
                return None
            # A heartbeat must only advance the observed expiry. Calling save() here
            # would also change modification timestamps while a file is being written.
            updated = await self._rows.filter(pk=key, **{self._lease_field: lease.expires_at}).aupdate(**{self._lease_field: lease_until})
            if updated:
                lease.expires_at = lease_until
            return bool(updated)

    def _owner(self, key: Hashable, event: BaseEvent) -> Lease[State, Result] | None:
        lease = self._leases.get(key)
        return lease if lease and lease.event_id == event.event_parent_id else None

    async def publish(
        self,
        key: Hashable,
        event: BaseEvent,
        *,
        prepare: Callable[[datetime | None, State], T | None],
        write: Callable[[T, State], Result],
        before: Callable[[], Awaitable[Any]] | None = None,
    ) -> None:
        """Call from a child event when the request has output ready to save.

        After optional async work in `before()`, `prepare(expires_at, state)` runs on Django's database
        thread. Check the latest expiry and the original request options against the row. Return the data
        to save or `None` to skip it. Then `write(data, state)` runs on a separate thread so heartbeats
        can continue. Only the original request receives the return value of `write`.
        """
        if self.interrupted():
            return
        async with self._ownership_lock:
            lease = self._owner(key, event)
        if lease is None:
            return
        if before is not None:
            await before()
        async with self._ownership_lock:
            # Another handler may have claimed the row or renewed it while
            # preparation waited for external data. Match the latest expiry
            # against the original request state, even when the row was edited.
            if self._owner(key, event) is not lease or self.interrupted():
                return
            prepared = await sync_to_async(prepare)(lease.expires_at, lease.state)
        if prepared is None:
            return

        def save():
            try:
                return write(prepared, lease.state)
            finally:
                close_old_connections()

        # A cancelled await cannot stop a filesystem writer in another thread.
        # Finish it before the caller releases the attempt's resources.
        result = await drain_write(asyncio.to_thread(save))
        async with self._ownership_lock:
            if self._owner(key, event) is lease and not self.interrupted():
                lease.published = result

    async def finish(self, key: Hashable, event: BaseEvent) -> Lease[State, Result] | None:
        """Consume the matching request once when its final child event arrives.

        Use `expires_at`, `state` and `published` for your final database update. A stale, repeated or
        interrupted completion returns `None` so the current worker can continue.
        """
        async with self._ownership_lock:
            lease = self._owner(key, event)
            if lease is None:
                return None
            del self._leases[key]
        if self.interrupted():
            return None
        return lease
