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
cat > "$work/bashrc" <<'RC'
PS1='\[\e[1;36m\]\W \[\e[1;32m\]$\[\e[0m\] '
export PYTHON_BASIC_REPL=1
RC

# Wait for the real shell prompt after each database operation so queued
# keystrokes cannot appear in the output of the preceding command.
send() {
    local prompts
    prompts=$(grep -aoF ">>> " "$work/terminal.log" | wc -l || true)
    xdotool type --delay 1 -- "$1"
    xdotool key Return
    prompts=$((prompts + 1))
    until [[ $(grep -aoF '>>> ' "$work/terminal.log" | wc -l) -ge $prompts ]]; do
        if ! kill -0 "$term" 2>/dev/null || grep -aq Traceback "$work/terminal.log"; then
            cat "$work/terminal.log"
            exit 1
        fi
        sleep 0.05
    done
}

xterm -u8 +lc -fa 'DejaVu Sans Mono' -fs 13 -geometry 90x15 -b 20 \
    -fg '#e2e8f0' -bg '#101923' -xrm 'XTerm*color10: #75d8a6' \
    -xrm 'XTerm*color14: #63d7ed' -xrm 'XTerm*color3: #f5cc72' \
    -e script -qefc "bash --rcfile $work/bashrc -i" "$work/terminal.log" &
term=$!
window=$(xdotool search --sync --onlyvisible --pid "$term" | head -1)
xdotool windowfocus "$window"
send 'exec env DJANGO_SETTINGS_MODULE=packages.settings uv run python -m asyncio'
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
xdotool key ctrl+d
wait "$term"
