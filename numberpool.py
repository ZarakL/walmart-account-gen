"""Central SMS number pool -- the ONLY place that asks hero for a number.

WHY THIS EXISTS
Every worker used to call sms_provider.get_number() itself, so hero's call rate
was coupled to worker concurrency multiplied by the 8-deep retry ladder. That
produced a measured **8.2 failed rental calls per email** and got the account
suspended three times inside 90 minutes -- at 320 workers, again at 160, and
again at 40. Worker count was never the lever; the call rate was.

Routing every rental through one rate-limited rentier decouples hero traffic
from worker count entirely, and gives a single place to back off when hero
pushes back instead of 40 workers independently hammering a throttled account.

DESIGN
  * ONE rentier thread performs every get_number() call, spaced by MIN_INTERVAL.
  * It keeps at most DEPTH numbers parked in a queue. Depth is deliberately
    small: a parked number is billed and hero will not release it for 120s, so
    a deep queue just recreates the held-balance problem.
  * Workers acquire() from the queue and never call hero directly.
  * A number is reusable across a worker's whole INKIRU rebuild ladder -- INKIRU
    keys on the IP/velocity, not the phone -- so workers only release on a
    terminal outcome.
  * Rentals that fail back off exponentially. A 403 BANNED trips a long circuit
    break, because continuing to ask is what sustains a suspension.
  * Parked numbers older than MAX_PARK are released and replaced; hero's rental
    window is ~20 min and a stale number would expire mid-flow.
"""
import os
import queue
import threading
import time

import hero
import sms_provider

MIN_INTERVAL = 4.0      # seconds between rental calls -- the global rate limit
# Raised 1.5 -> 4.0 after the FOURTH suspension. 1.5s measured ~29 rentals/min
# and hero still banned UK+Walmart even with every rental funnelled through this
# single rentier at 24 workers. I have now underestimated hero's tolerance four
# times, so this is deliberately conservative rather than another shave: ~14/min
# total, and with hero_rotate_countries splitting across UK and Colombia that is
# ~7/min per country/service pair. Throughput suffers badly; a run that survives
# is worth more than a fast run that gets cut off every 20 minutes. Tighten only
# on evidence of a clean sustained pass.
DEPTH = int(os.environ.get("WV_POOL_DEPTH", "12"))   # max numbers parked at once (each one is billed while parked); small for tiny test runs
MAX_PARK = 780          # 13 min; hero's window is ~20, so replace before it rots
BACKOFF_START = 5.0
BACKOFF_MAX = 120.0
BANNED_PAUSE = 300.0    # circuit break: asking again is what keeps a ban alive

_q = queue.Queue(maxsize=DEPTH)
_stop = threading.Event()
# Set while hero is actually REFUSING (banned / erroring), cleared on any
# successful rental. Callers must not treat an empty queue as a hero failure:
# the rentier is rate limited BY DESIGN and will often be behind demand, and
# abandoning an email for that would burn it for no reason.
_refusing = threading.Event()

# Consecutive rental failures. `refusing` latches only after REFUSE_STREAK of
# them in a row, because hero uses NO_BALANCE as a generic "not right now" and a
# single blip must not make every in-flight email abandon. Kept as a one-element
# list so the rentier thread can mutate it without a `global`.
REFUSE_STREAK = 4
_consecutive = [0]
# Hero's ACTUAL most-recent refusal response, surfaced to workers so a give-up
# carries hero's own words instead of a made-up "no_number" code.
_last_detail = [""]
_thread = None
_stats_lock = threading.Lock()
stats = {"rented": 0, "failed": 0, "banned_pauses": 0, "expired": 0, "served": 0,
         "returned": 0}


def _bump(k, n=1):
    with _stats_lock:
        stats[k] += n


def _rentier(on_log=None):
    """Single producer. Every hero rental call in the process happens here."""
    backoff = BACKOFF_START
    _last_report = 0.0
    while not _stop.is_set():
        # Periodic heartbeat so supply-vs-demand is visible in the log rather
        # than only in the end-of-pass snapshot.
        if on_log and time.time() - _last_report > 60:
            _last_report = time.time()
            on_log(f"[pool] {snapshot()}")
        if _q.full():
            _stop.wait(0.25)
            continue
        try:
            st, num = sms_provider.get_number()
        except Exception as e:
            _bump("failed")
            if on_log:
                on_log(f"[pool] rent exception {type(e).__name__}")
            _stop.wait(backoff)
            backoff = min(backoff * 2, BACKOFF_MAX)
            continue

        if isinstance(num, dict) and num.get("success"):
            # Operator filter (measured 2026-12-11): WOM delivered 0/458 codes --
            # a WOM rental is a guaranteed no_sms that would still cost a worker a
            # full SignUp+PX+SMS-wait cycle. Reject it at the rentier so it never
            # reaches a worker; cancel_sms hands it back (refunded after hero's
            # 120s hold via the sweeper). Settings-driven, default blocks wom.
            try:
                import config as _c
                _blk = set(x.strip().lower() for x in _c.load_settings().get("blocked_operators", ["wom"]))
            except Exception:
                _blk = {"wom"}
            if str(num.get("operator") or "").lower() in _blk:
                try: hero.cancel_sms(num["PhoneNumber"])
                except Exception: pass
                if on_log:
                    on_log(f"[pool] rejected {num.get('operator')} (0%-delivery carrier) -- re-renting")
                _stop.wait(0.5)
                continue
            _q.put((num, time.time()))
            _bump("rented")
            # Reset the STREAK, not just the flag. Without this the counter only
            # ever climbs and would latch after REFUSE_STREAK failures spread
            # across the whole run rather than four in a row -- which is the
            # opposite of what this is for.
            _consecutive[0] = 0
            _refusing.clear()
            backoff = BACKOFF_START
            try:  # live-tunable rental pace (settings.json rent_interval_sec), no restart needed
                import config as _c
                _iv = float(_c.load_settings().get("rent_interval_sec", MIN_INTERVAL))
            except Exception:
                _iv = MIN_INTERVAL
            _stop.wait(max(0.3, _iv))
            continue

        # Failure. Distinguish a suspension from ordinary refusal: continuing to
        # ask during a suspension is what keeps it alive.
        _bump("failed")
        detail = str(num)
        _last_detail[0] = detail[:400]
        # Latch `refusing` only on SUSTAINED failure. hero emits NO_BALANCE as a
        # generic "not right now" (verified 2026-09-11: raw probes rented fine
        # seconds later, balance $535 across three keys), so treating a single
        # blip as an outage made smsgen abandon every in-flight email at the
        # rental step -- measured no_number=20 of 40, i.e. HALF the pass thrown
        # away by this latch rather than by hero. A real BANNED still trips it
        # immediately, because that one is not transient.
        _consecutive[0] += 1
        if "BANNED" in detail or "suspended" in detail.lower() or st == 403:
            _refusing.set()
        elif _consecutive[0] >= REFUSE_STREAK:
            _refusing.set()
        if "BANNED" in detail or "suspended" in detail.lower() or st == 403:
            # hero states exactly how long: info.retry_after_seconds. Honour it
            # rather than guessing -- and note the ban is scoped to a specific
            # COUNTRY/SERVICE pair ("scope":"specific"), not the whole account,
            # so another country in the chain may still be rentable.
            wait = BANNED_PAUSE
            try:
                import json as _j, re as _re
                m = _re.search(r'\{.*\}', detail, _re.S)
                if m:
                    info = (_j.loads(m.group(0)).get("info") or {})
                    if info.get("retry_after_seconds"):
                        wait = float(info["retry_after_seconds"]) + 10
            except Exception:
                pass
            _bump("banned_pauses")
            if on_log:
                on_log(f"[pool] hero suspended for this country/service -- pausing {wait:.0f}s (hero's own retry_after)")
            _stop.wait(wait)
            backoff = BACKOFF_START
        else:
            # Log ORDINARY failures too, not just bans. Without this the rentier
            # is silent whenever hero merely refuses, so a starving pool looks
            # identical to a pool that is simply rate limited -- which made a
            # 42%-abandonment pass impossible to diagnose.
            if on_log:
                on_log(f"[pool] rent refused ({detail[:400]}) -- backoff {backoff:.0f}s, "
                       f"parked={_q.qsize()} rented={stats['rented']} failed={stats['failed']}")
            _stop.wait(backoff)
            backoff = min(backoff * 2, BACKOFF_MAX)


def start(on_log=None):
    global _thread
    if _thread and _thread.is_alive():
        return
    _stop.clear()
    _thread = threading.Thread(target=_rentier, args=(on_log,), daemon=True)
    _thread.start()


def stop():
    _stop.set()
    # Hand back everything still parked rather than let it expire billed.
    while True:
        try:
            num, _at = _q.get_nowait()
        except queue.Empty:
            break
        try:
            hero.cancel_sms(num["PhoneNumber"])
        except Exception:
            pass


def acquire(timeout=90):
    """A number for this attempt, or None if the pool cannot supply one.

    None means hero is refusing or throttled -- the caller should abandon the
    email, NOT climb its rebuild ladder. Rebuilding a Walmart session cannot
    make hero rent, and retrying it per rebuild is exactly what caused the
    suspensions.
    """
    deadline = time.time() + timeout
    while time.time() < deadline and not _stop.is_set():
        try:
            num, at = _q.get(timeout=1.0)
        except queue.Empty:
            continue
        if time.time() - at > MAX_PARK:
            _bump("expired")
            try:
                hero.cancel_sms(num["PhoneNumber"])
            except Exception:
                pass
            continue
        _bump("served")
        return num
    return None


def release(num):
    """Terminal outcome: hand the number back to hero.

    Workers must NOT call this between rebuilds -- the same number is reused for
    the whole ladder.
    """
    if not num:
        return
    _bump("returned")
    try:
        hero.cancel_sms(num["PhoneNumber"] if isinstance(num, dict) else num)
    except Exception:
        pass


def refusing():
    """True only when hero is actually rejecting rentals.

    An empty queue is NOT this. The rentier is deliberately rate limited and
    routinely runs behind demand, so callers must wait in that case rather than
    abandoning the email -- otherwise our own rate limit looks like a hero
    outage and burns emails that were perfectly workable.
    """
    return _refusing.is_set()


def last_detail():
    """Hero's actual most-recent refusal response (real API text, not a code)."""
    return _last_detail[0]


def snapshot():
    with _stats_lock:
        s = dict(stats)
    s["parked"] = _q.qsize()
    return s
