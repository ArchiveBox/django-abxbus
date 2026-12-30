# django-abxbus

[![Tests](https://github.com/ArchiveBox/django-abxbus/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/ArchiveBox/django-abxbus/actions/workflows/tests.yml)
![Django 5.2+](https://img.shields.io/badge/Django-5.2%2B-0C4B33?logo=django&logoColor=white)
![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-306998?logo=python&logoColor=white)

🔄 Turn [abxbus](https://pypi.org/project/abxbus/) events into updates to your Django models. An event reports something that happened, like a payment arriving or a package being installed. A **projection** keeps a database record up to date from those reports.

- **Several events update one row** · Serialize the writes for that key while other handlers keep running.
- **A task gets cancelled** · Finish its queued database write before cleanup reads the row.
- **An import produces many items** · Group related events and write them together when their import finishes.

![An event records the installed Django version in a database row](docs/images/package.png)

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

![The database write returns the saved package, SQL query count and elapsed worker time](docs/images/timing.png)

📦 **Batch writes** · `EventBatch(bus, save_packages, flush_on=[ScanCompletedEvent])` calls your save function once with the events added via `batch.add(event)` that share the completion event’s `event_parent_id`. [See the full example](tests/inventory/events.py).

![The completed scan saves three installed packages together](docs/images/batch.png)

- **Related events** · `find_ancestor` searches the bus history for the parent request. `finalize_if_missing` handles requests that time out or finish without a matching result.
- **Worker tasks** · `task_context()` starts a separate event chain. `db_context()` manages the worker’s database connections. Use `serialize_sqlite=True` to share the SQLite writer.

[Django async queries](https://docs.djangoproject.com/en/5.2/topics/db/queries/#asynchronous-queries) · abxbus ([GitHub](https://github.com/ArchiveBox/abxbus), [PyPI](https://pypi.org/project/abxbus/)) · asgiref ([GitHub](https://github.com/django/asgiref), [PyPI](https://pypi.org/project/asgiref/)) · [Result handler](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/services/archive_result_service.py) · [Process handler](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/services/process_service.py) · [Worker](https://github.com/ArchiveBox/ArchiveBox/blob/dev/archivebox/workers/runner.py)
