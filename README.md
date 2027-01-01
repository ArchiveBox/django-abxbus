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

- **[Wait for handlers](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L73)** · `run_event_now()` propagates handler errors to the caller. Use `drain_write()` when cleanup must wait for a database operation to finish.
- **[Trace slow writes](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L147)** · `WriteTrace` logs the SQL query count and elapsed times when a write takes longer than the configured threshold. Compare time waiting for a thread (`queue`), running the operation (`worker`), executing SQL within it (`driver`) and returning to the event loop (`resume`).
- **[Group updates by request](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L229)** · `EventBatch` collects items in memory by `event_parent_id`. When a matching completion arrives, it passes that request’s items to the save function.
- **[Recover a missing result](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L257)** · `Projection.finalize_if_missing()` schedules a check for a specific child event. Await `flush_missing_finalizers()` at shutdown to finish outstanding checks.

### `LeasedProjection`

When a worker takes a job, it reserves the row until a deadline. That reservation is called a **lease**. [LeasedProjection](https://github.com/ArchiveBox/django-abxbus/blob/main/django_abxbus/__init__.py#L354) keeps a delayed event from completing a newer attempt at the same job.

1. After claiming the row, call `begin()` with its ID, request event, deadline and settings for this attempt.
2. Call `renew_lease()` while the worker runs. A result of `False` means the row or deadline changed.
3. Use `publish()` to check ownership and prepare data on the database thread. The output writer runs separately so lease renewals can continue.
4. Call `finish()` on completion. Only the matching request receives the saved result, once.

![A package scan renews its lease and returns the installed Django version on completion](https://raw.githubusercontent.com/ArchiveBox/django-abxbus/main/docs/images/lease.png)

[Worker example](https://github.com/ArchiveBox/django-abxbus/blob/main/tests/test_projection.py) · [Batch updates in Django](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/services/archive_result_service.py) · [Worker leases](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/services/snapshot_service.py)
