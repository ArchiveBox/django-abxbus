#!/usr/bin/env bash
# Run under xvfb-run with the installed wheel.
set -euo pipefail
out=$(realpath "$1")
inventory=$(realpath tests/inventory)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
django-admin startproject packages
cd packages
cp -r "$inventory" .
echo 'INSTALLED_APPS.append("inventory")' >> packages/settings.py
uv run python manage.py migrate --run-syncdb --no-input -v 0

# X can map the window before the shell accepts keystrokes. Wait for Python
# itself, both at startup and after each database operation.
wait_for_prompt() {
    local deadline=$((SECONDS + 15))
    while true; do
        if (( SECONDS >= deadline )) || ! kill -0 "$term" 2>/dev/null || grep -aqs Traceback "$work/terminal.log"; then
            cat "$work/terminal.log" >&2
            exit 1
        fi
        if [[ -f "$work/terminal.log" && $(grep -aoF '>>> ' "$work/terminal.log" | wc -l) -ge $1 ]]; then
            return
        fi
        sleep 0.05
    done
}

send() {
    local prompts
    prompts=$(grep -aoF '>>> ' "$work/terminal.log" | wc -l)
    xdotool type --delay 1 -- "$1"
    xdotool key Return
    wait_for_prompt "$((prompts + 1))"
}

export PYTHON_BASIC_REPL=1 DJANGO_SETTINGS_MODULE=packages.settings
xterm -u8 +lc -fa 'DejaVu Sans Mono' -fs 13 -geometry 90x15 -b 20 \
    -fg '#e2e8f0' -bg '#101923' -xrm 'XTerm*color10: #75d8a6' \
    -xrm 'XTerm*color14: #63d7ed' -xrm 'XTerm*color3: #f5cc72' \
    -e script -qefc 'exec uv run python -m asyncio' "$work/terminal.log" &
term=$!
wait_for_prompt 1
window=$(xdotool search --onlyvisible --pid "$term" | head -1)
xdotool windowfocus "$window"
send 'import django; django.setup()'
send 'from abxbus import EventBus'
send 'from django_abxbus import run_event_now'
send 'from inventory.events import PackageFoundEvent, Inventory'
send 'from inventory.models import Package'
send 'from importlib.metadata import version'
send 'bus = EventBus()'
send 'inventory = Inventory(bus)'
send 'report = PackageFoundEvent(name="Django", version=version("Django"))'
send 'event = await run_event_now(bus.emit(report))'
send 'event.event_status'
send 'await Package.objects.values("name", "version").aget()'
sleep 0.1
import -window "$window" "$out/package.png"
xdotool windowsize --sync --usehints "$window" 89 11
xdotool key ctrl+l
sleep 0.1
send 'from django_abxbus import measure_write, drain_write'
send 'from inventory.events import save_package'
send 'report = PackageFoundEvent(name="asgiref", version=version("asgiref"))'
send '(package, created), timing = await drain_write(measure_write(save_package, report))'
send 'package.name, package.version, created'
send 'timing.queries'
send 'round(timing.worker * 1000, 2)  # milliseconds'
sleep 0.1
import -window "$window" "$out/timing.png"
send 'await bus.destroy()'
xdotool windowsize --sync --usehints "$window" 90 12
xdotool key ctrl+l
sleep 0.1
send 'from inventory.events import Scan, ScanEvent'
send 'bus = EventBus()'
send 'scan = Scan(bus)'
send 'names = ["abxbus", "pydantic", "sqlparse"]'
send 'event = await run_event_now(bus.emit(ScanEvent(names=names)))'
send 'event.event_status'
send 'packages = Package.objects.filter(name__in=names).order_by("name")'
send '[row async for row in packages.values_list("name", "version")]'
sleep 0.1
import -window "$window" "$out/batch.png"
send 'await bus.destroy()'
xdotool windowsize --sync --usehints "$window" 90 27
xdotool key ctrl+l
sleep 0.1
send 'from datetime import timedelta'
send 'from pathlib import Path'
send 'from django.utils import timezone'
send 'from django_abxbus import LeasedProjection'
send 'from inventory.events import ScanCompletedEvent'
send 'bus = EventBus()'
send 'scan = LeasedProjection(bus, Package.objects.all(), lease_field="scan_until")'
send 'request = await run_event_now(bus.emit(ScanEvent(names=["Django"])))'
send 'until = timezone.now() + timedelta(minutes=1)'
send 'packages = Package.objects.filter(pk="Django")'
send 'await packages.filter(scan_until=None).aupdate(scan_until=until)'
send 'await scan.begin("Django", request, until, state=version("Django"))'
send 'await scan.renew_lease("Django", until + timedelta(minutes=1))'
send 'done = ScanCompletedEvent(event_parent_id=request.event_id)'
send 'done = await run_event_now(bus.emit(done))'
send 'output = Path("requirements.txt")'
send 'prepare = lambda end, v: packages.filter(scan_until=end, version=v).first()'
send 'write = lambda row, v: output.write_text(f"{row.name}=={v}\n")'
send 'await scan.publish("Django", done, prepare=prepare, write=write)'
send 'lease = await scan.finish("Django", done)'
send 'lease.state, lease.expires_at > until, lease.published'
send 'output.read_text()'
sleep 0.1
import -window "$window" "$out/lease.png"
send 'await bus.destroy()'
xdotool key ctrl+d
wait "$term"
