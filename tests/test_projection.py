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


@pytest.mark.parametrize("failed_before_flush", [True, False], ids=["before_flush", "during_flush"])
def test_missing_report_write_failure(failed_before_flush):
    Package.objects.create(name="django-haystack", version="")

    @db_context()
    async def run():
        bus = EventBus()
        scan = Scan(bus)

        async def record_missing(request):
            async with scan.save_lock(Package):
                await Package.objects.acreate(name=request.names[0], version="")

        try:
            first, second = [await run_event_now(bus.emit(ScanEvent(names=[name]))) for name in ("django-haystack", "django-filter")]
            # The first insert violates the primary key. Flushing must report
            # it once and finish the other insert regardless of the timing.
            scan.finalize_if_missing(first, PackageFoundEvent, record_missing)
            if failed_before_flush:
                await asyncio.wait(scan._missing_finalize_tasks)
            scan.finalize_if_missing(second, PackageFoundEvent, record_missing)
            with pytest.raises(IntegrityError):
                await scan.flush_missing_finalizers()
            assert not scan._missing_finalize_tasks
            await scan.flush_missing_finalizers()
        finally:
            await bus.destroy()

    asyncio.run(run())
    assert Package.objects.get(pk="django-filter").version == ""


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


def test_renew_during_publication(tmp_path):
    from datetime import timedelta

    from django.utils import timezone

    from django_abxbus import LeasedProjection

    until = timezone.now() + timedelta(minutes=1)
    renewed = until + timedelta(minutes=1)
    package = Package.objects.create(name="Django", version=version("Django"), scan_until=until)
    output = tmp_path / "requirements.txt"

    @db_context()
    async def run():
        bus = EventBus()
        scan = LeasedProjection(bus, Package.objects.all(), lease_field="scan_until")
        writing, resume = Event(), Event()

        async def start(event):
            await scan.begin(package.pk, event, until, package.name)

        def write(row, name):
            writing.set()
            assert resume.wait(5)
            return output.write_text(f"{name}=={row.version}\n")

        async def publish(event):
            await scan.publish(
                package.pk,
                event,
                prepare=lambda expiry, name: Package.objects.get(pk=name, scan_until=expiry),
                write=write,
            )

        bus.on(ScanEvent, start)
        bus.on(ScanCompletedEvent, publish)
        try:
            request = await run_event_now(bus.emit(ScanEvent(names=[package.pk])))
            complete = ScanCompletedEvent(event_parent_id=request.event_id)
            pending = asyncio.create_task(run_event_now(bus.emit(complete)))
            try:
                assert await asyncio.to_thread(writing.wait, 5)
                assert await scan.renew_lease(package.pk, renewed) is True
            finally:
                resume.set()
                await pending
            lease = await scan.finish(package.pk, complete)
            assert lease.expires_at == renewed
            assert lease.published == output.stat().st_size
            assert await scan.finish(package.pk, complete) is None
            assert await scan.renew_lease(package.pk, renewed) is None
        finally:
            await bus.destroy()

    asyncio.run(run())
    package.refresh_from_db()
    assert package.scan_until == renewed
    assert output.read_text() == f"Django=={version('Django')}\n"


def test_package_upgrade_during_scan(tmp_path):
    from datetime import timedelta

    from django.utils import timezone

    from django_abxbus import LeasedProjection

    until = timezone.now() + timedelta(minutes=1)
    package = Package.objects.create(name="Django", version="5.1", scan_until=until)
    output = tmp_path / "requirements.txt"

    @db_context()
    async def run():
        bus = EventBus()
        rows = Package.objects.filter(pk=package.pk)
        scan = LeasedProjection(bus, rows, lease_field="scan_until")
        try:
            request = await run_event_now(bus.emit(ScanEvent(names=[package.pk])))
            await scan.begin(package.pk, request, until, package.version)
            complete = await run_event_now(bus.emit(ScanCompletedEvent(event_parent_id=request.event_id)))
            # An upgrade can change the version without changing the lease.
            # Do not publish the old version in a new requirements file.
            await scan.publish(
                package.pk,
                complete,
                before=lambda: rows.aupdate(version=version("Django")),
                prepare=lambda expiry, original: rows.filter(scan_until=expiry, version=original).first(),
                write=lambda row, original: output.write_text(f"{row.name}=={original}\n"),
            )
            lease = await scan.finish(package.pk, complete)
            assert lease.expires_at == until
            assert lease.state == "5.1"
            assert lease.published is None
        finally:
            await bus.destroy()

    asyncio.run(run())
    package.refresh_from_db()
    assert package.version == version("Django")
    assert not output.exists()


def test_stale_completion_cannot_change_the_next_scan():
    from datetime import timedelta

    from django.utils import timezone

    from django_abxbus import LeasedProjection

    until = timezone.now() + timedelta(minutes=1)
    package = Package.objects.create(name="abxbus", version=version("abxbus"), scan_until=until)

    @db_context()
    async def run():
        bus = EventBus()
        scan = LeasedProjection(bus, Package.objects.all(), lease_field="scan_until")

        async def start(event):
            await scan.begin(package.pk, event, until, package.name)

        bus.on(ScanEvent, start)
        try:
            first = await run_event_now(bus.emit(ScanEvent(names=[package.pk])))
            stale = await run_event_now(bus.emit(ScanCompletedEvent(event_parent_id=first.event_id)))

            async def restart():
                return await run_event_now(bus.emit(ScanEvent(names=[package.pk])))

            # Discovery can yield to another request between reading the parent ID and saving a record.
            await scan.publish(
                package.pk, stale, before=restart, prepare=lambda expiry, name: package, write=lambda row, name: row.delete()
            )
            assert await scan.finish(package.pk, stale) is None
            await Package.objects.filter(pk=package.pk).aupdate(scan_until=None)
            assert await scan.renew_lease(package.pk, until + timedelta(minutes=1)) is False
            assert (await Package.objects.aget(pk=package.pk)).scan_until is None
        finally:
            await bus.destroy()

    asyncio.run(run())


def test_trace_saves_and_handler_timings(caplog, capsys):
    import logging

    from django_abxbus import WriteTrace

    logger = logging.getLogger("inventory")
    caplog.set_level(logging.INFO, logger=logger.name)
    trace = WriteTrace(logger, enabled=lambda: True, context=lambda event: f"package={event.name}")

    @trace.trace("inventory.store")
    def store(event):
        return save_package(event)

    @trace.trace("inventory.update")
    async def update(event):
        with trace.span("inventory.record"):
            return await trace.save(store, event)

    @db_context()
    async def run():
        bus = EventBus()
        bus.on(PackageFoundEvent, update)
        try:
            event = await run_event_now(bus.emit(PackageFoundEvent(name="Django", version=version("Django"))))
            row, created = await event.event_result()
            assert created and row.pk == "Django"
        finally:
            await bus.destroy()

    asyncio.run(run())
    assert "PERF_TRACE label=store package=Django before_ms=0.0" in caplog.text
    assert "queries=" in caplog.text and "driver_ms=" in caplog.text
    assert [line.split()[1] for line in capsys.readouterr().err.splitlines() if line.startswith("PERF_TRACE")] == [
        "label=inventory.store",
        "label=inventory.record",
        "label=inventory.update",
    ]
