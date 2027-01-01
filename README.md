# django-abxbus

[![Tests](https://github.com/ArchiveBox/django-abxbus/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/ArchiveBox/django-abxbus/actions/workflows/tests.yml)
![Django 5.2+](https://img.shields.io/badge/Django-5.2%2B-0C4B33?logo=django&logoColor=white)
![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-306998?logo=python&logoColor=white)

🔄 **Update Django records automatically when programs report events through [abxbus](https://github.com/ArchiveBox/abxbus).**

- Group results by job and save them together.
- Match late results to the correct job attempt.
- Flag missing results and finish pending updates before shutdown.
- Measure time spent waiting for database access and running queries.

![An event records the installed Django version in a database row](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/package.png)

1. **Install**

   ```sh
   uv add git+https://github.com/ArchiveBox/django-abxbus.git
   ```

2. **Define an event and a synchronous database operation** · [Package model](https://github.com/ArchiveBox/django-abxbus/blob/main/tests/inventory/models.py)

   ```python
   from abxbus import BaseEvent
   from .models import Package


   class PackageFoundEvent(BaseEvent):
       name: str
       version: str


   def save_package(event):
       return Package.objects.update_or_create(name=event.name, defaults={"version": event.version})
   ```

3. **Connect the event to the database update**

   ```python
   from abxbus import EventBus
   from django_abxbus import Projection, drain_write, measure_write


   class Inventory(Projection):
       async def update(self, event):
           async with self.save_lock(event.name):
               (_, created), timing = await drain_write(measure_write(save_package, event))
               return created, timing.queries


   bus = EventBus()
   inventory = Inventory(bus)
   bus.on(PackageFoundEvent, inventory.update)
   ```

4. **Send an event from a Python command**

   ```python
   import asyncio
   from importlib.metadata import version
   from django_abxbus import run_event_now

   report = PackageFoundEvent(name="Django", version=version("Django"))


   async def record_package():
       await run_event_now(bus.emit(report))


   asyncio.run(record_package())
   ```

```mermaid
flowchart LR
    A[Event] --> B[Handler] --> C[Lock by key] --> D[Django ORM] --> E[(Database)]
    D --> F[Query count and timing]
```

- **Ordering** · Use `save_lock(key)` on a projection (an event listener that updates Django records) to prevent overlapping edits to the same record. Use database constraints across processes.
- **Timing** · `measure_write` reports how long the update took and how many queries it ran.
- **Errors** · `run_event_now` reports failures to the calling command. `drain_write` waits for a pending write before cancelling.

![The database write returns the saved package, SQL query count and elapsed worker time](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/timing.png)

📦 **Batch writes** · Save the results of each scan together. [Batch handler and model writes](https://github.com/ArchiveBox/django-abxbus/blob/main/tests/inventory/events.py)

![The completed scan saves three installed packages together](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/batch.png)

[Django async queries](https://docs.djangoproject.com/en/5.2/topics/db/queries/#asynchronous-queries) · abxbus ([GitHub](https://github.com/ArchiveBox/abxbus), [PyPI](https://pypi.org/project/abxbus/)) · asgiref ([GitHub](https://github.com/django/asgiref), [PyPI](https://pypi.org/project/asgiref/))

## API Reference

[`task_context`](#task_context) · [`db_context`](#db_context) · [`is_external_task_cancelled`](#is_external_task_cancelled) · [`run_event_now`](#run_event_now) · [`drain_write`](#drain_write) · [`WriteTiming`](#writetiming) · [`measure_write`](#measure_write) · [`WriteTrace`](#writetrace) · [`EventBatch`](#eventbatch) · [`Projection`](#projection) · [`Lease`](#lease) · [`LeasedProjection`](#leasedprojection)

### `task_context`

[`from django_abxbus import task_context`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L33)

```python
def task_context() -> contextvars.Context: ...
```

Copy the current context without the active event, handler or bus.

Pass the result to `asyncio.create_task` as `context` to start an independent event chain.

### `db_context`

[`from django_abxbus import db_context`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L48)

```python
@asynccontextmanager
async def db_context(*, serialize_sqlite: bool = False): ...
```

Use `async with` to give a task its own thread for Django database calls.

Set `serialize_sqlite=True` to share a writer on SQLite. Nested calls reuse the current database thread.
SQLite allows a single writer. A synchronous caller may also already
own the thread and connection for an active transaction.

### `is_external_task_cancelled`

[`from django_abxbus import is_external_task_cancelled`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L68)

```python
def is_external_task_cancelled(error: asyncio.CancelledError) -> bool: ...
```

Return `True` for cancellation outside abxbus’s handler abort and cancellation exceptions.

### `run_event_now`

[`from django_abxbus import run_event_now`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L75)

```python
async def run_event_now(event: BaseEvent, timeout: float | None = None): ...
```

Await this after emitting an event when you need all handlers to finish before continuing.

Returns the event and propagates any handler error.

### `drain_write`

[`from django_abxbus import drain_write`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L87)

```python
async def drain_write(write: Coroutine[Any, Any, T]) -> T: ...
```

Wrap a database write in this call when cleanup must wait for the write to finish.

Returns the write’s result. If the caller is cancelled, the write finishes before cancellation
propagates.

### `WriteTiming`

[`from django_abxbus import WriteTiming`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L103)

```python
class WriteTiming(NamedTuple):
    queue: float
    worker: float
    cpu: float
    queries: int
    driver: float
    resume: float
```

Inspect the timings returned by [`measure_write()`](#measure_write). Durations are in seconds. `queue` and `resume`
measure waits before and after the worker runs. `worker` includes the time spent in the database driver
(`driver`). `cpu` measures thread CPU time and `queries` counts SQL calls.

### `measure_write`

[`from django_abxbus import measure_write`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L117)

```python
async def measure_write(callback: Callable[..., T], *args, **kwargs) -> tuple[T, WriteTiming]: ...
```

Call from an async handler to run a synchronous database function on Django’s database thread.

Returns the function’s result and a timing record. Read `queries` for the SQL call count and `worker`
for the total time spent in the worker thread in seconds.

### `WriteTrace`

[`from django_abxbus import WriteTrace`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L149)

```python
class WriteTrace(Generic[E]):
    def __init__(
        self,
        logger: logging.Logger,
        *,
        enabled: Callable[[], bool] | None = None,
        timestamp: Callable[[E], datetime | None] | None = None,
        context: Callable[[E], str] | None = None,
        slow_seconds: float = 1.0,
    ): ...

    async def save(self, callback: Callable[..., T], event: E, *args, **kwargs) -> T: ...

    @contextmanager
    def span(self, label: str): ...

    def trace(self, label: str): ...
```

Measure how long an event waits for the database and how long its handler runs.

Create one instance for related handlers. Supply a logger and, optionally, functions that return
the event's timestamp and a safe label for the log. Timings and SQL counts belong to each call.

#### `WriteTrace.save`

```python
async def save(self, callback: Callable[..., T], event: E, *args, **kwargs) -> T: ...
```

Run `callback(event, ...)` on Django's database thread and return its result.

Log a timing breakdown if the elapsed time since the event reaches `slow_seconds`, or on
every write while `enabled()` is true. Only the supplied context is logged from the event.

#### `WriteTrace.span`

```python
@contextmanager
def span(self, label: str): ...
```

Use `with trace.span(label)` around part of a handler.

While `enabled()` is true, exiting the block writes elapsed milliseconds to standard error,
including when the operation fails.

#### `WriteTrace.trace`

```python
def trace(self, label: str): ...
```

Decorate a synchronous or async handler to time the entire call with `span(label)`.

### `EventBatch`

[`from django_abxbus import EventBatch`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L231)

```python
class EventBatch:
    def __init__(self, bus: EventBus, save: Callable, *, flush_on: Iterable[type[BaseEvent]]): ...

    def add(self, event: BaseEvent) -> None: ...

    async def flush(self, event: BaseEvent) -> None: ...
```

Collect related events for a single database write.

Create one batch when registering handlers. Call `batch.add(event)` as each item arrives. The batch
keeps items in memory by parent ID. When the bus emits a type in `flush_on`, the batch removes that
parent’s list and passes it to your synchronous `save` function.

#### `EventBatch.add`

```python
def add(self, event: BaseEvent) -> None: ...
```

Queue an event for its parent’s next batch. Raises `ValueError` if the event has no parent.

#### `EventBatch.flush`

```python
async def flush(self, event: BaseEvent) -> None: ...
```

Take the batch with the same parent as `event` and wait for the save to finish. An empty
batch makes no database call. A second completion cannot save the same batch twice.

### `Projection`

[`from django_abxbus import Projection`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L262)

```python
class Projection:
    def __init__(self, bus: EventBus): ...

    def save_lock(self, key: Hashable) -> asyncio.Lock: ...

    async def find_ancestor(self, event: BaseEvent, *event_types: type[E]) -> E | None: ...

    def finalize_if_missing(
        self, request: BaseEvent, event_type: type[BaseEvent], finalize: Callable[..., Awaitable], **filters
    ) -> None: ...

    async def flush_missing_finalizers(self) -> None: ...
```

Subclass this to update Django rows when events arrive.

Create one instance per set of related handlers and register them on the bus. Each instance tracks locks
for pending writes and outstanding checks for missing events. Use [`find_ancestor()`](#projectionfind_ancestor) to look up the
request that triggered an event.

#### `Projection.save_lock`

```python
def save_lock(self, key: Hashable) -> asyncio.Lock: ...
```

Use `async with self.save_lock(key)` around updates to one row.

Handlers sharing the same instance and key wait for each other. The lock is released on leaving the
block. Use database constraints for updates from separate processes.

#### `Projection.find_ancestor`

```python
async def find_ancestor(self, event: BaseEvent, *event_types: type[E]) -> E | None: ...
```

Look up a parent or earlier ancestor in the bus history.

Try event types in order and return `None` if none match.

#### `Projection.finalize_if_missing`

```python
def finalize_if_missing(self, request: BaseEvent, event_type: type[BaseEvent], finalize: Callable[..., Awaitable], **filters) -> None: ...
```

Schedule an asynchronous check when a request should produce a child event.

The projection calls `finalize(request)` if the request times out or finishes without a match. Await
[`flush_missing_finalizers()`](#projectionflush_missing_finalizers) before shutdown to let pending checks complete.

#### `Projection.flush_missing_finalizers`

```python
async def flush_missing_finalizers(self) -> None: ...
```

Finish all pending checks before raising the first failure, once.

### `Lease`

[`from django_abxbus import Lease`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L353)

```python
@dataclass
class Lease(Generic[State, Result]):
    event_id: str
    expires_at: datetime | None
    state: State
    published: Result | None = None
```

Track the event, expiry and application state of a single [`LeasedProjection`](#leasedprojection) attempt. `published` holds its saved result.

### `LeasedProjection`

[`from django_abxbus import LeasedProjection`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L362)

```python
class LeasedProjection(Projection, Generic[State, Result]):
    def __init__(self, bus: EventBus, queryset: QuerySet, *, lease_field: str): ...

    def interrupted(self) -> bool: ...

    async def begin(self, key: Hashable, request: BaseEvent, expires_at: datetime | None, state: State) -> None: ...

    async def renew_lease(self, key: Hashable, lease_until: datetime) -> bool | None: ...

    async def publish(
        self,
        key: Hashable,
        event: BaseEvent,
        *,
        prepare: Callable[[datetime | None, State], T | None],
        write: Callable[[T, State], Result],
        before: Callable[[], Awaitable[Any]] | None = None,
    ) -> None: ...

    async def finish(self, key: Hashable, event: BaseEvent) -> Lease[State, Result] | None: ...
```

When a worker takes a job, it reserves the row until a deadline. That reservation is called a **lease**.
LeasedProjection keeps a delayed event from completing a newer attempt at the same job.

1. After claiming the row, call [`begin()`](#leasedprojectionbegin) with its ID, request event, deadline and settings for this attempt.
2. Call [`renew_lease()`](#leasedprojectionrenew_lease) while the worker runs. A result of `False` means the row or deadline changed.
3. Use [`publish()`](#leasedprojectionpublish) to check ownership and prepare data on the database thread. The output writer runs
separately so lease renewals can continue.
4. Call [`finish()`](#leasedprojectionfinish) on completion. Only the matching request receives the saved result, once.

![A package scan renews its lease and returns the installed Django version on completion](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/lease.png)

[Worker example](https://github.com/ArchiveBox/django-abxbus/blob/main/tests/test_projection.py) · [Batch updates in Django](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/services/archive_result_service.py) · [Worker leases](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/services/snapshot_service.py)

#### `LeasedProjection.interrupted`

```python
def interrupted(self) -> bool: ...
```

Return whether the worker has lost permission to publish its current work.

#### `LeasedProjection.begin`

```python
async def begin(self, key: Hashable, request: BaseEvent, expires_at: datetime | None, state: State) -> None: ...
```

Call from the request handler after claiming a row. Use its primary key as `key`.

This replaces the previous request in memory. Pass the row's current expiry and any data
needed later by the writer, such as the options chosen for an export.

#### `LeasedProjection.renew_lease`

```python
async def renew_lease(self, key: Hashable, lease_until: datetime) -> bool | None: ...
```

Call on a worker heartbeat to extend the expiry in the database and in memory.

Returns `True` on success, `False` if the row or expiry no longer matches and `None` if
this instance has no active request for the key.

#### `LeasedProjection.publish`

```python
async def publish(
    self,
    key: Hashable,
    event: BaseEvent,
    *,
    prepare: Callable[[datetime | None, State], T | None],
    write: Callable[[T, State], Result],
    before: Callable[[], Awaitable[Any]] | None = None,
) -> None: ...
```

Call from a child event when the request has output ready to save.

After optional async work in `before()`, `prepare(expires_at, state)` runs on Django's database
thread. Check the latest expiry and the original request options against the row. Return the data
to save or `None` to skip it. Then `write(data, state)` runs on a separate thread so heartbeats
can continue. Only the original request receives the return value of `write`.

#### `LeasedProjection.finish`

```python
async def finish(self, key: Hashable, event: BaseEvent) -> Lease[State, Result] | None: ...
```

Consume the matching request once when its final child event arrives.

Use `expires_at`, `state` and `published` for your final database update. A stale, repeated or
interrupted completion returns `None` so the current worker can continue.
