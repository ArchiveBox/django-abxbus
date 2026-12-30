import asyncio
from contextvars import ContextVar
from importlib.metadata import version
from threading import Event, get_ident

import pytest
from abxbus import EventBus
from abxbus.event_bus import in_handler_context
from asgiref.sync import async_to_sync, sync_to_async
from django.db import IntegrityError, connection, connections
from inventory.events import Inventory, PackageFoundEvent, Scan, ScanCompletedEvent, ScanEvent, save_package
from inventory.models import Package

from django_abxbus import db_context, drain_write, measure_write, run_event_now, task_context

pytestmark = pytest.mark.django_db(transaction=True)


def test_commit_queued_write_before_cancellation():
    @db_context()
    async def run():
        bus = EventBus()
        inventory = Inventory(bus)
        report = PackageFoundEvent(name="Django", version=version("Django"))
        release = Event()
        # Occupy Django's real executor so the write is still waiting for
        # its thread when the caller cancels the handler.
        blocker = asyncio.create_task(sync_to_async(release.wait)(10))
        write = asyncio.create_task(inventory.update(report))
        try:
            async with asyncio.timeout(5):
                while not inventory._save_locks:
                    assert not write.done()
                    await asyncio.sleep(0)
            write.cancel()
            await asyncio.sleep(0)
        finally:
            asyncio.get_running_loop().call_soon(release.set)
            assert await blocker
            await bus.destroy()
        with pytest.raises(asyncio.CancelledError):
            await write

    asyncio.run(run())
    assert Package.objects.get(pk="Django").version == version("Django")


def test_key_lock_lifetime_and_query_timing():
    @db_context()
    async def run():
        bus = EventBus()
        inventory = Inventory(bus)
        report = PackageFoundEvent(name="abxbus", version=version("abxbus"))
        try:
            async with inventory.save_lock(report.name):
                write = asyncio.create_task(inventory.update(report))
                await asyncio.sleep(0)
                assert not write.done()
                assert inventory.save_lock(report.name).locked()
                assert not inventory.save_lock("asgiref").locked()
            created, queries = await write
            assert created and queries > 0
            assert not inventory._save_locks
            (package, created), timing = await drain_write(measure_write(save_package, report))
            assert package.version == report.version and not created
            assert timing.queries > 0
            assert min(timing) >= 0 and timing.worker >= timing.driver
        finally:
            await bus.destroy()

    asyncio.run(run())


def test_batch_boundaries_and_failure():
    @db_context()
    async def run():
        bus = EventBus()
        scan = Scan(bus)
        try:
            for name in ("Django", "asgiref"):
                await run_event_now(bus.emit(ScanEvent(names=[name])))
            assert await Package.objects.acount() == 2
            assert not scan.batch._batches
            with pytest.raises(IntegrityError):
                await run_event_now(bus.emit(ScanEvent(names=["Django"])))
        finally:
            await bus.destroy()

    asyncio.run(run())


def test_flush_only_siblings():
    @db_context()
    async def run():
        bus = EventBus()
        scan = Scan(bus)
        try:
            first, second = [ScanEvent(names=[name]) for name in ("Django", "asgiref")]
            for parent in (first, second):
                name = parent.names[0]
                scan.batch.add(PackageFoundEvent(name=name, version=version(name), event_parent_id=parent.event_id))
            await run_event_now(bus.emit(ScanCompletedEvent(event_parent_id=second.event_id)))
            assert (await Package.objects.aget()).name == "asgiref"
            await run_event_now(bus.emit(ScanCompletedEvent(event_parent_id=second.event_id)))
            assert await Package.objects.acount() == 1
            await run_event_now(bus.emit(ScanCompletedEvent(event_parent_id=first.event_id)))
            assert await Package.objects.acount() == 2
        finally:
            await bus.destroy()

    asyncio.run(run())


def test_missing_report():
    @db_context()
    async def run():
        bus = EventBus()
        scan = Scan(bus)
        missing = []

        async def missing_package(event):
            missing.extend(event.names)

        async def check(event):
            scan.finalize_if_missing(event, PackageFoundEvent, missing_package, name=event.names[0])

        bus.on(ScanEvent, check)
        try:
            for name in ["abxbus", "django-haystack"]:
                await run_event_now(bus.emit(ScanEvent(names=[name])))
            await scan.flush_missing_finalizers()
            assert missing == ["django-haystack"]
        finally:
            await bus.destroy()

    asyncio.run(run())


def test_task_context_clears_inherited_handler_context():
    tenant = ContextVar("tenant")
    tenant.set("inventory")
    bus = EventBus()

    async def inspect_context():
        assert not in_handler_context()
        assert tenant.get() == "inventory"

    async def inspect_scan(event):
        assert in_handler_context()
        await asyncio.create_task(inspect_context(), context=task_context())

    @db_context()
    async def run():
        bus.on(ScanEvent, inspect_scan)
        try:
            await run_event_now(bus.emit(ScanEvent(names=["abxbus"])))
        finally:
            await bus.destroy()

    asyncio.run(run())


def test_connection_ownership():
    def open_connection():
        Package.objects.count()
        return get_ident(), connections["default"]

    async def run(*, borrowed):
        async with db_context():
            thread, owned = await sync_to_async(open_connection)()
            async with db_context():
                assert await sync_to_async(open_connection)() == (thread, owned)
            assert owned.connection is not None
        if borrowed:
            assert owned.connection is not None
        elif connection.vendor == "postgresql":
            assert owned.connection is None
        async with db_context(serialize_sqlite=True):
            return await sync_to_async(get_ident)()

    assert async_to_sync(run)(borrowed=True) == get_ident()
    asyncio.run(run(borrowed=False))
