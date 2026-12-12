"""Keep the local tls-client binary alive for the lifetime of a run.

Why this exists
---------------
tls-client-win.exe is a separate process that every Walmart request goes
through, and NOTHING owned it. start.bat launched it in its own console
window and cli.py assumed it was there -- so running `python cli.py` directly
started nothing, and closing the "TLS Client - do not close" window killed it
mid-run with no supervisor to bring it back.

Its absence was also expensive and misleading. pipeline._bootstrap_session
used to spend a BILLED PX gen before ever touching the binary, so a dead
binary cost 3-4 units per account to discover while reporting
"TLSError: /forward HTTP 500" -- which reads like a proxy fault. Measured
2026-08-13: 374 PX units burned in a few minutes for zero accounts, and hours
of debugging aimed at the wrong subsystem. pipeline._tls_alive() now refuses
to spend when it is down; this module makes sure it is up in the first place.

Ownership rule: we only ever kill a process WE started. If the binary is
already listening -- because start.bat or another instance owns it -- we
attach to it, use it, and leave it running on exit. Two instances sharing one
binary is fine (sessions are isolated by session id).
"""
import atexit
import os
import socket
import subprocess
import threading
import time
from urllib.parse import urlparse

import config

BINARY = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      "tls-client-win.exe")

_proc = None                  # Popen if WE started it, else None
_watchdog = None
_stop = threading.Event()
_lock = threading.Lock()
_restarts = [0]
_owned = [False]


def _endpoint():
    u = urlparse(config.TLS_BASE)
    return (u.hostname or "127.0.0.1", u.port or 3000)


def is_up(timeout=2.0):
    """True if something is accepting connections on the tls-client port."""
    host, port = _endpoint()
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except Exception:
        return False


def _spawn():
    """Launch the binary detached from this console. Returns Popen or None."""
    if not os.path.exists(BINARY):
        return None
    flags = 0
    if os.name == "nt":
        # DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP: survives Ctrl-C aimed
        # at the CLI, and does not inherit (or die with) our console window --
        # the exact failure that killed it mid-run before.
        flags = 0x00000008 | 0x00000200
    try:
        return subprocess.Popen(
            [BINARY], cwd=os.path.dirname(BINARY), creationflags=flags,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL)
    except Exception:
        return None


def ensure_running(wait_sec=20, on_log=None):
    """Make sure the binary is listening. Returns (ok, started_by_us).

    Attaches to an existing instance rather than starting a second one --
    binding the same port twice would fail and leave a zombie.
    """
    global _proc
    log = on_log or (lambda m: None)
    if is_up():
        return True, False
    with _lock:
        if is_up():
            return True, False
        log("tls-client not listening -- starting it")
        p = _spawn()
        if p is None:
            log(f"could not start {BINARY}")
            return False, False
        deadline = time.time() + wait_sec
        while time.time() < deadline:
            if is_up():
                _proc = p
                log(f"tls-client up (pid {p.pid})")
                return True, True
            if p.poll() is not None:
                log(f"tls-client exited immediately (code {p.returncode})")
                return False, False
            time.sleep(0.5)
        log(f"tls-client did not open {config.TLS_BASE} within {wait_sec}s")
        return False, False


def _watch(interval, on_log):
    log = on_log or (lambda m: None)
    while not _stop.wait(interval):
        if is_up():
            continue
        log("tls-client went DOWN -- restarting")
        ok, _ = ensure_running(on_log=on_log)
        if ok:
            _restarts[0] += 1
            log(f"tls-client restarted (restart #{_restarts[0]})")
        else:
            log("tls-client restart FAILED -- runs will refuse to spend PX "
                "until it is back")


def start_watchdog(interval=15, on_log=None):
    """Ensure it is up now, and keep it up. Idempotent."""
    global _watchdog
    ok, _ = ensure_running(on_log=on_log)
    with _lock:
        if _watchdog is None or not _watchdog.is_alive():
            _stop.clear()
            _watchdog = threading.Thread(target=_watch, args=(interval, on_log),
                                          daemon=True, name="tls-watchdog")
            _watchdog.start()
    return ok


def shutdown(on_log=None):
    """Stop watching, and stop the binary ONLY if we started it."""
    log = on_log or (lambda m: None)
    _stop.set()
    global _proc
    p, _proc = _proc, None
    if p is None:
        return False                      # not ours; leave it running
    try:
        p.terminate()
        try:
            p.wait(timeout=5)
        except Exception:
            p.kill()
        log("tls-client stopped (we started it)")
        return True
    except Exception:
        return False


def restarts():
    return _restarts[0]


def _atexit_shutdown():
    """Only the process that CLAIMED ownership tears the binary down.

    This used to be an unconditional atexit hook, which meant any throwaway
    script that happened to start the binary killed it on exit -- measured
    2026-08-13: a supervisor SELF-TEST started it, exited, and took the binary
    down under a live 150-worker run, which then burned 508 PX units and
    produced 3,991 TLSErrors and zero accounts before anyone noticed.

    claim_ownership() is called by the CLI (a long-lived owner). Helper
    scripts call ensure_running() without claiming, so they can start the
    binary and leave it running for whatever else is using it.
    """
    if _owned[0]:
        shutdown()


def claim_ownership():
    """Take responsibility for stopping the binary at exit. CLI only."""
    _owned[0] = True


atexit.register(_atexit_shutdown)
