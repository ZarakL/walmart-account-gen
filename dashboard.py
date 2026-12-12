"""Live rich-based dashboard: banner + running stats + rolling event log."""
import sys
import re
import os
import time
import threading
from collections import deque

_MARKUP_RE = re.compile(r"\[/?[a-zA-Z0-9_ ]*\]")


def _strip_markup(s):
    return _MARKUP_RE.sub("", s)

from rich.console import Console, Group
from rich.panel import Panel
from rich.text import Text
from rich.table import Table
from rich.live import Live
from rich.align import Align

# On Windows, legacy console codepages (cp1252 etc.) can't encode the
# box-drawing banner and crash on write. Force UTF-8 output and tell rich to
# use ANSI escapes (legacy_windows=False) instead of the charmap code path.
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

console = Console(legacy_windows=False)

_BANNER_ROWS = [
    r"███████╗ ██████╗██╗     ██╗██████╗ ███████╗███████╗",
    r"██╔════╝██╔════╝██║     ██║██╔══██╗██╔════╝██╔════╝",
    r"█████╗  ██║     ██║     ██║██████╔╝███████╗█████╗  ",
    r"██╔══╝  ██║     ██║     ██║██╔═══╝ ╚════██║██╔══╝  ",
    r"███████╗╚██████╗███████╗██║██║     ███████║███████╗",
    r"╚══════╝ ╚═════╝╚══════╝╚═╝╚═╝     ╚══════╝╚══════╝",
]


def _banner():
    t = Text()
    for row in _BANNER_ROWS:
        t.append(row + "\n", style="bold green")
    return t


PHASE_LABELS = {
    "bootstrapping": "Bootstrapping",
    "checking": "Checking",
    "logging_in": "Logging in",
    "waiting_email": "Waiting email",
    "step_up": "Step-up",
    "elevating": "Elevating",
    "renting_number": "Renting #",
    "waiting_sms": "Waiting SMS",
    "committing": "Committing",
}


class BatchStats:
    """Thread-safe counters + live per-worker phase gauges + rolling event log.
    Every log() call also appends a timestamped, markup-stripped line to a
    persistent log file (the on-screen view only ever shows the last ~12
    lines; the file keeps the full history for later review)."""

    def __init__(self, total, counter_names, log_path=None):
        self.total = total
        self.counters = {name: 0 for name in counter_names}
        self._phases = {}  # login_id -> phase key
        self._lock = threading.Lock()
        self._events = deque(maxlen=12)
        self._t0 = time.time()
        self.log_path = log_path
        self._log_fh = None
        if log_path:
            os.makedirs(os.path.dirname(log_path), exist_ok=True)
            self._log_fh = open(log_path, "a", encoding="utf-8")

    def inc(self, name, n=1):
        with self._lock:
            self.counters[name] = self.counters.get(name, 0) + n

    def set_phase(self, login_id, phase):
        with self._lock:
            self._phases[login_id] = phase

    def clear_phase(self, login_id):
        with self._lock:
            self._phases.pop(login_id, None)

    def log(self, msg):
        with self._lock:
            self._events.append(msg)
            if self._log_fh:
                ts = time.strftime("%Y-%m-%d %H:%M:%S")
                self._log_fh.write(f"[{ts}] {_strip_markup(msg)}\n")
                self._log_fh.flush()

    def close(self):
        with self._lock:
            if self._log_fh:
                self._log_fh.close()
                self._log_fh = None

    def snapshot(self):
        with self._lock:
            phase_counts = {}
            for p in self._phases.values():
                phase_counts[p] = phase_counts.get(p, 0) + 1
            return dict(self.counters), phase_counts, list(self._events), time.time() - self._t0

    def done(self):
        with self._lock:
            processed = sum(self.counters.values())
            in_flight = len(self._phases)
        return processed >= self.total and in_flight == 0


class CancelListener:
    """Background thread: watches for 'Q' or ESC (non-blocking, via msvcrt on
    Windows) and sets .cancel_event when pressed. No-op on platforms without
    msvcrt (cancel_event just never fires)."""

    def __init__(self):
        self.cancel_event = threading.Event()
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        try:
            import msvcrt
        except ImportError:
            return self
        def _watch():
            while not self._stop.is_set() and not self.cancel_event.is_set():
                if msvcrt.kbhit():
                    ch = msvcrt.getch().lower()
                    if ch in (b"q", b"\x1b"):
                        self.cancel_event.set()
                        return
                time.sleep(0.1)
        self._thread = threading.Thread(target=_watch, daemon=True)
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()


def _render(title, stats, extra_line=None, extra_stats_fn=None):
    counters, phase_counts, events, elapsed = stats.snapshot()
    processed = sum(counters.values())
    in_flight = sum(phase_counts.values())
    rate_min = processed / (elapsed / 60) if elapsed > 0 else 0
    rate_hr = rate_min * 60

    stat_table = Table.grid(padding=(0, 3))
    cols = []
    colors = {"ok": "green", "verified": "green", "sms": "green", "fail": "red",
             "invalid": "red", "nosms": "yellow", "waiting": "yellow", "skipped": "dim"}
    for name, count in counters.items():
        color = colors.get(name, "white")
        cols.append(Text(f"{name.capitalize()}: {count}", style=f"bold {color}"))
    stat_table.add_row(*cols)

    phase_line = None
    if phase_counts:
        parts = [f"{PHASE_LABELS.get(p, p)}: {c}" for p, c in
                sorted(phase_counts.items(), key=lambda kv: -kv[1])]
        phase_line = Text("  ·  ".join(parts), style="yellow")

    rate_text = Text(f"Rate: processed {rate_min:.0f}/min · {rate_hr:.0f}/hr   "
                     f"elapsed {elapsed:.0f}s   done {processed}/{stats.total}   in-flight {in_flight}",
                     style="dim")

    finished = processed >= stats.total and in_flight == 0
    status = "Running..." if not finished else "Done."
    dot_color = "green" if not finished else "cyan"
    status_line = Text(f"● {status}", style=f"bold {dot_color}")

    log_lines = Text.from_markup("\n".join(events[-8:]))

    rows = [
        Align.center(_banner()),
        Text(f"{title}", style="bold white", justify="center"),
        Text(""),
        Align.center(stat_table),
    ]
    if phase_line:
        rows.append(Align.center(phase_line))
    if extra_stats_fn:
        try:
            extra_stats_text = extra_stats_fn()
        except Exception:
            extra_stats_text = None
        if extra_stats_text:
            # from_markup, not Text(): this line carries inline markup (the
            # red AYCD-429 and waiting-for-OTP warnings, and the proxy-load
            # error branch). Plain Text() renders the tags literally.
            rows.append(Align.center(Text.from_markup(extra_stats_text, style="cyan")))
    rows += [
        Align.center(rate_text),
        Align.center(status_line),
        Text(""),
        log_lines,
    ]
    body = Group(*rows)
    if extra_line:
        body = Group(body, Text(extra_line, style="italic dim"))
    return Panel(body, border_style="bright_magenta", padding=(1, 2))


def run_live(title, stats, poll_fn, refresh_hz=4, extra_stats_fn=None):
    """Render stats live until poll_fn() returns False (i.e. batch finished).
    extra_stats_fn, if given, is called every tick and its returned string
    (or None to skip) is shown as an extra cyan line -- e.g. a live PX
    active/waiting count, so a throttled-but-working batch doesn't look
    frozen."""
    with Live(_render(title, stats, extra_stats_fn=extra_stats_fn), console=console, refresh_per_second=refresh_hz) as live:
        while poll_fn():
            live.update(_render(title, stats, extra_stats_fn=extra_stats_fn))
            time.sleep(1.0 / refresh_hz)
        live.update(_render(title, stats, extra_stats_fn=extra_stats_fn))
