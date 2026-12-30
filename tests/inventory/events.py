from importlib.metadata import PackageNotFoundError, version

from abxbus import BaseEvent

from django_abxbus import EventBatch, Projection, drain_write, measure_write, run_event_now

from .models import Package


class ScanEvent(BaseEvent):
    names: list[str]


class PackageFoundEvent(BaseEvent):
    name: str
    version: str


class ScanCompletedEvent(BaseEvent):
    pass


def save_package(event):
    return Package.objects.update_or_create(name=event.name, defaults={"version": event.version})


def save_packages(events):
    Package.objects.bulk_create([Package(name=e.name, version=e.version) for e in events])


class Inventory(Projection):
    def __init__(self, bus):
        super().__init__(bus)
        bus.on(PackageFoundEvent, self.update)

    async def update(self, event):
        async with self.save_lock(event.name):
            (_, created), timing = await drain_write(measure_write(save_package, event))
            return created, timing.queries


class Scan(Projection):
    def __init__(self, bus):
        super().__init__(bus)
        self.batch = EventBatch(bus, save_packages, flush_on=[ScanCompletedEvent])
        bus.on(ScanEvent, self.scan)
        bus.on(PackageFoundEvent, self.collect)

    async def scan(self, event):
        for name in event.names:
            try:
                installed = version(name)
            except PackageNotFoundError:
                continue
            await run_event_now(self.bus.emit(PackageFoundEvent(name=name, version=installed, event_parent_id=event.event_id)))
        await run_event_now(self.bus.emit(ScanCompletedEvent(event_parent_id=event.event_id)))

    async def collect(self, event):
        if await self.find_ancestor(event, ScanEvent):
            self.batch.add(event)
