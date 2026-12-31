# django-abxbus

[![Tests](https://github.com/ArchiveBox/django-abxbus/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/ArchiveBox/django-abxbus/actions/workflows/tests.yml)
![Django 5.2+](https://img.shields.io/badge/Django-5.2%2B-0C4B33?logo=django&logoColor=white)
![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-306998?logo=python&logoColor=white)

🔄 Turn [abxbus](https://pypi.org/project/abxbus/) events into updates to your Django models. An event reports something that happened, like a payment arriving or a package being installed. A **projection** keeps a database record up to date from those reports.

- **Several events update one row** · Serialize the writes for that key while other handlers keep running.
- **A task gets cancelled** · Finish its queued database write before cleanup reads the row.
- **An import produces many items** · Group related events and write them together when their import finishes.

![An event records the installed Django version in a database row](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/package.png)

1. **Install**

   ```sh
   uv add git+https://github.com/ArchiveBox/django-abxbus.git
   ```

2. **Define an event and a synchronous database operation**

   ```python
   from abxbus import BaseEvent
   from .models import Package


   class PackageFoundEvent(BaseEvent):
       name: str
       version: str


   def save_package(event):
       return Package.objects.update_or_create(name=event.name, defaults={"version": event.version})
   ```

3. **Register the handler on your event bus**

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

4. **Send an event from an async function**

   ```python
   from importlib.metadata import version
   from django_abxbus import run_event_now

   report = PackageFoundEvent(name="Django", version=version("Django"))
   await run_event_now(bus.emit(report))
   ```

```mermaid
flowchart LR
    A[Event] --> B[Handler] --> C[Lock by key] --> D[Django ORM] --> E[(Database)]
    D --> F[Query count and timing]
```

- **Ordering** · `save_lock(key)` coordinates handlers on the same projection instance. Use database constraints to protect rows across processes.
- **Timing** · `measure_write` runs your synchronous function on Django’s ORM thread and returns its result, query count and elapsed times in seconds.
- **Errors** · `run_event_now` waits for the emitted event and raises handler errors. `drain_write` lets a queued write finish before raising cancellation.

![The database write returns the saved package, SQL query count and elapsed worker time](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/timing.png)

📦 **Batch writes** · `EventBatch(bus, save_packages, flush_on=[ScanCompletedEvent])` calls your save function once with the events added via `batch.add(event)` that share the completion event’s `event_parent_id`. [See the full example](https://github.com/ArchiveBox/django-abxbus/blob/main/tests/inventory/events.py).

![The completed scan saves three installed packages together](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/batch.png)

- **Related events** · `find_ancestor` searches the bus history for the parent request. `finalize_if_missing` handles requests that time out or finish without a matching result.
- **Worker tasks** · `task_context()` starts a separate event chain. `db_context()` manages the worker’s database connections. Use `serialize_sqlite=True` to share the SQLite writer.

[Django async queries](https://docs.djangoproject.com/en/5.2/topics/db/queries/#asynchronous-queries) · abxbus ([GitHub](https://github.com/ArchiveBox/abxbus), [PyPI](https://pypi.org/project/abxbus/)) · asgiref ([GitHub](https://github.com/django/asgiref), [PyPI](https://pypi.org/project/asgiref/))

## API Reference

[`run_event_now`](#run_event_now) · [`drain_write`](#drain_write) · [`measure_write`](#measure_write) · [`WriteTrace`](#writetrace) · [`EventBatch`](#eventbatch) · [`Projection`](#projection) · [`LeasedProjection`](#leasedprojection)

### `run_event_now`

[`from django_abxbus import run_event_now`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L73)

Await this after emitting an event when you need all handlers to finish before continuing.

Returns the event and propagates any handler error.

`async run_event_now(event: BaseEvent, timeout: float | None = None)`

### `drain_write`

[`from django_abxbus import drain_write`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L84)

Wrap a database write in this call when cleanup must wait for the write to finish.

Returns the write’s result. If the caller is cancelled, the write finishes before cancellation
propagates.

`async drain_write(write: Coroutine[Any, Any, T]) -> T`

### `measure_write`

[`from django_abxbus import measure_write`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L115)

Call from an async handler to run a synchronous database function on Django’s database thread.

Returns the function’s result and a timing record. Read `queries` for the SQL call count and `worker`
for the total time spent in the worker thread in seconds.

`async measure_write(callback, *args, **kwargs)`

### `WriteTrace`

[`from django_abxbus import WriteTrace`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L147)

Measure how long an event waits for the database and how long its handler runs.

Create one instance for related handlers. Supply a logger and, optionally, functions that return
the event's timestamp and a safe label for the log. Timings and SQL counts belong to each call.

`WriteTrace(logger, *, enabled=None, timestamp=None, context=None, slow_seconds=1.0)`

#### `WriteTrace.save`

Run `callback(event, ...)` on Django's database thread and return its result.

Log a timing breakdown if the elapsed time since the event reaches `slow_seconds`, or on
every write while `enabled()` is true. Only the supplied context is logged from the event.

`async save(callback: Callable[..., T], event: E, *args, **kwargs) -> T`

#### `WriteTrace.span`

Use `with trace.span(label)` around part of a handler.

While `enabled()` is true, exiting the block writes elapsed milliseconds to standard error,
including when the operation fails.

`span(label: str)`

#### `WriteTrace.trace`

Decorate a synchronous or async handler to time the entire call with `span(label)`.

`trace(label: str)`

### `EventBatch`

[`from django_abxbus import EventBatch`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L229)

Collect related events for a single database write.

Create one batch when registering handlers. Call `batch.add(event)` as each item arrives. The batch
keeps items in memory by parent ID. When the bus emits a type in `flush_on`, the batch removes that
parent’s list and passes it to your synchronous `save` function.

`EventBatch(bus: EventBus, save: Callable, *, flush_on: Iterable[type[BaseEvent]])`

### `Projection`

[`from django_abxbus import Projection`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L257)

Subclass this to update Django rows when events arrive.

Create one instance per set of related handlers and register them on the bus. Each instance tracks locks
for pending writes and outstanding checks for missing events. Use `find_ancestor()` to look up the
request that triggered an event.

`Projection(bus: EventBus)`

#### `Projection.save_lock`

Use `async with self.save_lock(key)` around updates to one row.

Handlers sharing the same instance and key wait for each other. The lock is released on leaving the
block. Use database constraints for updates from separate processes.

`save_lock(key: Hashable) -> asyncio.Lock`

#### `Projection.finalize_if_missing`

Schedule an asynchronous check when a request should produce a child event.

The projection calls `finalize(request)` if the request times out or finishes without a match. Await
`flush_missing_finalizers()` before shutdown to let pending checks complete.

`finalize_if_missing(request, event_type, finalize, **filters)`

### `LeasedProjection`

[`from django_abxbus import LeasedProjection`](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L340)

Keep a delayed event from completing a newer request for the same row.

A lease is the time until another worker can take over a row. Pass the rows eligible for renewal
and the name of their expiry field. Your worker claims the row and sends a request event.
Each instance remembers the request ID, expiry and application data until completion.
Supply `interrupted` to stop publication and completion when the worker loses ownership.

![A package scan renews its lease and returns the installed Django version on completion](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/lease.png)

`LeasedProjection(bus, queryset, *, lease_field, interrupted=None)`

#### `LeasedProjection.begin`

Call from the request handler after claiming a row. Use its primary key as `key`.

This replaces the previous request in memory. Pass the row's current expiry and any data
needed later by the writer, such as the options chosen for an export.

`async begin(key, request, expires_at, state)`

#### `LeasedProjection.renew_lease`

Call on a worker heartbeat to extend the expiry in the database and in memory.

Returns `True` on success, `False` if the row or expiry no longer matches and `None` if
this instance has no active request for the key.

`async renew_lease(key: Hashable, lease_until: datetime) -> bool | None`

#### `LeasedProjection.publish`

Call from a child event when the request has output ready to save.

After optional async work in `before()`, `prepare(expires_at, state)` runs on Django's database
thread. Check the latest expiry and the original request options against the row. Return the data
to save or `None` to skip it. Then `write(data, state)` runs on a separate thread so heartbeats
can continue. Only the original request receives the return value of `write`.

`async publish(key, event, *, prepare, write, before=None)`

#### `LeasedProjection.finish`

Consume the matching request once when its final child event arrives.

Use `expires_at`, `state` and `published` for your final database update. A stale, repeated or
interrupted completion returns `None` so the current worker can continue.

`async finish(key: Hashable, event: BaseEvent) -> Lease[State, Result] | None`
