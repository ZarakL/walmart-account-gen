"""PX cookie-mint facade -- dispatches to whichever provider is active via
config.PX_PROVIDER ("parallax" or "clearcaptcha"). Every caller (pipeline.py,
walmart.py, run_batch.py, ...) imports ONLY this module and never the
provider-specific clients directly, so flipping config.PX_PROVIDER is the
entire hotswap -- no call sites change.

Parallax quota note: /gen and /holdcaptcha each consume 1 request. /usage is
free. Cookies returned are IP-locked to `proxy` and reusable until a block.
See clearcaptcha_client.py for the ClearCaptcha side (no free tier, no
separate hold step, $0.06/request).
"""
import json
import collections
import os
import random
import threading
import time
import urllib.request
import urllib.error

import config
import clearcaptcha_client


def encode_auth(token=config.PX_TOKEN):
    """Parallax shift cipher: every char's ASCII code +3, no wrapping (per docs)."""
    return "".join(chr(ord(c) + 3) for c in token)


def _post(path, payload, timeout=60):
    # Every /gen and /holdcaptcha request bills 1 unit -- including the ones
    # that come back as errors -- so count here, at the single point where a
    # billable request actually leaves the process.
    _tls.n = getattr(_tls, "n", 0) + 1      # this worker's own spend
    with _cpf_lock:
        _call_count[0] += 1                  # process-wide total
    url = config.PX_BASE + path
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url, data=data, method="POST",
        headers={"Content-Type": "application/json", "User-Agent": "px-sketch/1.0"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")
        try:
            body = json.loads(body)
        except Exception:
            pass
        return e.code, body


def _parallax_gen(proxy, site=config.PX_SITE, region=config.PX_REGION,
                   proxyregion=config.PX_PROXYREGION):
    """POST /gen -> (status, json). Consumes 1 quota. Returns px cookie bundle."""
    payload = {
        "auth": encode_auth(),
        "site": site,
        "proxyregion": proxyregion,
        "region": region,
        "proxy": proxy,
    }
    return _post("/gen", payload)


def _parallax_holdcaptcha(proxy, data, pow_pro="", site=config.PX_SITE,
                           region=config.PX_REGION, proxyregion=config.PX_PROXYREGION):
    """POST /holdcaptcha -> (status, json). Consumes 1 quota. Pass `data` from gen."""
    payload = {
        "auth": encode_auth(),
        "site": site,
        "proxyregion": proxyregion,
        "region": region,
        "proxy": proxy,
        "POW_PRO": pow_pro,
        "data": data,
    }
    return _post("/holdcaptcha", payload)


def _parallax_usage(site=config.PX_SITE):
    """GET /usage -> (status, json). Free."""
    url = f"{config.PX_BASE}/usage?authToken={config.PX_TOKEN}&site={site}"
    req = urllib.request.Request(url, headers={"User-Agent": "px-sketch/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


# Parallax error strings that mean "the PROXY failed", not "PX said no".
# These are billed like any other call, so treating them as retryable triples
# the cost of a dead proxy for zero chance of success.
_PROXY_FAILURE_MARKERS = (
    "error initializing",      # could not connect through the proxy at all
    "error sending request",   # connection dropped mid-request
    "proxy",                   # any explicit proxy complaint
)


def _is_proxy_failure(resp):
    msg = str(resp.get("cookie") or resp.get("error") or "").lower()
    return any(m in msg for m in _PROXY_FAILURE_MARKERS)


class ProxyPoolDead(RuntimeError):
    """Raised when consecutive proxy failures indicate the pool is out of data
    or otherwise unusable, so the run can ABORT instead of burning quota."""


# Consecutive proxy-side gen failures (across all threads) before we conclude
# the pool itself is dead rather than an individual proxy being bad. A healthy
# pool essentially never produces a run of these; a pool that has run out of
# data produces nothing else.
_DEAD_POOL_THRESHOLD = int(os.environ.get("WV_DEAD_POOL_THRESHOLD", "25"))
_consec_proxy_failures = [0]
_cpf_lock = threading.Lock()

# A CONSECUTIVE-failure rule is the wrong test at high concurrency. Measured
# 2026-08-09: a healthy LiveProxies pool answers 73% of draws, but 500 workers
# starting at once overwhelm the gateway, so the opening burst produces a long
# run of timeouts before any success resets the counter -- and a 25-consecutive
# rule aborts a pool that is fine. A truly dead pool (proxy-haus at HTTP 402)
# fails ~100% sustained, which a RATE over a window separates cleanly from a
# burst of transient timeouts.
# _MIN_SAMPLES must exceed the worst cold-start burst, or a healthy pool whose
# gateway briefly chokes on N simultaneous connections looks identical to a
# dead one. Sized against the 500-worker case: even if the entire opening
# burst times out, the window keeps sampling until real successes dilute it.
# Cost of being wrong in the safe direction is bounded -- a genuinely dead pool
# burns at most _MIN_SAMPLES units (~120) before aborting, versus the 524 it
# burned with no protection at all.
_WINDOW = int(os.environ.get("WV_DEAD_POOL_WINDOW", "150"))      # recent results
_FAIL_RATE = float(os.environ.get("WV_DEAD_POOL_RATE", "0.97"))  # abort above this
_MIN_SAMPLES = int(os.environ.get("WV_DEAD_POOL_MIN", "120"))    # need this many first
_recent = collections.deque(maxlen=_WINDOW)
_abort_announced = [False]


# Total billed PX calls this process has made (gen + holdcaptcha, successes
# AND failures -- everything bills). Callers use deltas on this to enforce
# their own spend caps; see careers_signup.MAX_PX_PER_JOB.
_call_count = [0]

# PER-THREAD billed-call counter. The global total is useless for enforcing a
# per-job budget: a worker computing `call_count() - at_job_start` would be
# measuring what ALL other workers spent during its job. Measured 2026-08-09
# at 500 workers, that made a 12-unit cap report "hit 948 units" and fire on
# essentially every job. Each worker owns exactly one job at a time, so a
# thread-local counter is precisely the per-job spend.
_tls = threading.local()


def call_count():
    """Billed PX calls made by THIS thread (gen + holdcaptcha, incl. failures)."""
    return getattr(_tls, "n", 0)


def total_call_count():
    """Billed PX calls made by the whole process."""
    return _call_count[0]


def _note_proxy_result(is_proxy_failure):
    """Track consecutive proxy failures; raise ProxyPoolDead once the pool
    looks exhausted. Any success resets the counter."""
    with _cpf_lock:
        _recent.append(bool(is_proxy_failure))
        if len(_recent) < _MIN_SAMPLES:
            return
        fails = sum(_recent)
        rate = fails / len(_recent)
        if rate < _FAIL_RATE:
            return
        first = not _abort_announced[0]
        _abort_announced[0] = True
    # Only the FIRST caller raises with the full message; the rest abort
    # quietly, so a 500-worker pool-death doesn't spam hundreds of identical
    # lines through the dashboard.
    raise ProxyPoolDead(
        f"{fails}/{len(_recent)} recent gens ({100*rate:.0f}%) failed at the "
        f"proxy -- the pool looks out of data or unreachable. Aborting instead "
        f"of burning PX quota (each failed gen still bills)."
        if first else "proxy pool unusable"
    )


def _retry_parallax(fn, retries=2, delay=1.5):
    """Parallax occasionally returns a transient error (observed: 'NaN',
    'Error initializing.', 'Error sending request!', 'No valid data
    provided!') under concurrent load, even well under the 50-worker scale
    this project already runs at -- a live batch confirmed these clear up
    on a plain retry seconds later, so absorb them here instead of failing
    the whole account over what's usually a one-off blip. ClearCaptcha
    already does its own semaphore+busy-retry internally, so this only
    wraps the Parallax path."""
    last = None
    for attempt in range(retries + 1):
        st, resp = fn()
        if st == 200 and not resp.get("error"):
            return st, resp
        last = (st, resp)
        # A PROXY-side failure will not clear in 1.5s -- the proxy is dead,
        # out of data, or unreachable. Retrying it re-bills every attempt:
        # measured 2026-08-08, 5 gen() calls at an unreachable proxy moved
        # /usage by 15, i.e. 3 units each (1 + 2 retries), all wasted. When a
        # proxy pool runs out of data mid-run every worker hits this, so the
        # app burns quota at full speed while creating nothing. Fail fast and
        # let the caller draw a DIFFERENT proxy instead.
        if isinstance(resp, dict) and _is_proxy_failure(resp):
            _note_proxy_result(True)      # may raise ProxyPoolDead -> abort run
            return last
        if attempt < retries:
            time.sleep(delay)
    return last


# Probe targets for proxy_alive(), tried in order. httpbin is a neutral echo;
# walmart.com is the actual destination and therefore the most meaningful
# "can this proxy do the job" signal. Providers block different third-party IP
# echoes, so never rely on just one.
# Every provider blocks a different set of third-party echoes, so probe
# several and only declare a proxy dead when ALL fail. Measured:
#   ip-api.com   -> 502 on LiveProxies
#   httpbin.org  -> 503 on NexaProxies  (dropped entirely for that reason)
#   walmart.com  -> works on both, and is the actual destination
_ALIVE_TARGETS = (
    "https://www.walmart.com/",         # real destination: the most meaningful signal
    "https://api.ipify.org?format=json",
    "http://ip-api.com/json/?fields=query",
)


def proxy_alive(proxy, timeout=15):
    """Can we actually route through this proxy? Costs ZERO PX units.

    Returns (ok: bool, detail: str). A dead/expired pool answers instantly --
    proxy-haus returns HTTP 402 Payment Required when data runs out -- so this
    catches the expensive failure mode for free.

    Why it matters: every /gen bills 1 unit even when it fails at the proxy.
    Measured 2026-08-08 with an exhausted pool, 500 workers fired 524 gens in
    about one second and burned 524 units producing nothing, because the only
    way the app could learn a proxy was dead was to pay Parallax to tell it.
    """
    # Try SEVERAL targets and only call the proxy dead if all of them fail.
    # A single probe URL is not safe: LiveProxies answers 502 for ip-api.com
    # and times out on api.ipify.org while routing walmart.com perfectly
    # (measured 2026-08-08). A one-URL check would have refused to start on a
    # completely healthy pool -- a false negative here is worse than the cost
    # it saves, since it blocks the whole run.
    last = "?"
    for target in _ALIVE_TARGETS:
        op = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy, "https": proxy}))
        try:
            with op.open(target, timeout=timeout) as r:
                r.read(200)
            return True, "ok"
        except urllib.error.HTTPError as e:
            # 402 = out of data, 407 = bad auth -- pool-level and decisive, so
            # report immediately rather than trying more targets.
            if e.code in (402, 407):
                return False, f"HTTP {e.code}"
            last = f"HTTP {e.code}"
        except Exception as e:
            last = type(e).__name__
    return False, last


def pool_health(sample=6, timeout=6):
    """Pre-flight the proxy pool before a run spends anything on PX.

    Returns (alive, total, detail). Callers should refuse to start on 0/N --
    that is an out-of-data pool, and starting would burn a unit per worker
    before the mid-run abort can engage.

    PARALLEL with a short timeout, and returns as soon as ONE proxy answers.
    The first version probed serially at a 15s timeout across 2 targets, so a
    pool with normal transient timeouts (LiveProxies is ~27%) could stall
    startup for over two minutes before a single worker ran -- all the user
    saw was a dashboard sitting at 0 with no PX spent. We only need to know
    the pool is not 100% dead, and one success proves that.
    """
    found = threading.Event()
    results, lock = [], threading.Lock()

    def probe():
        if found.is_set():
            return
        try:
            p = config.next_proxy()
        except Exception as e:
            with lock:
                results.append(f"proxy load failed: {e}")
            return
        ok, why = proxy_alive(p, timeout=timeout)
        with lock:
            results.append("ok" if ok else why)
        if ok:
            found.set()

    threads = [threading.Thread(target=probe, daemon=True) for _ in range(sample)]
    for t in threads:
        t.start()
    # One success is all we need, so stop waiting the moment it arrives --
    # otherwise the slowest proxy in the sample sets startup latency, which is
    # what left the dashboard idle for ~12s (and, before the parallel rewrite,
    # for minutes). Threads are daemons; stragglers just finish unobserved.
    deadline = (2 * timeout) + 3
    if found.wait(timeout=deadline):
        return 1, max(len(results), 1), "ok"
    for t in threads:
        t.join(timeout=0.1)

    alive = sum(1 for r in results if r == "ok")
    bad = [r for r in results if r != "ok"]
    common = max(set(bad), key=bad.count) if bad else "ok"
    return alive, max(len(results), 1), common


"""PX-solve proxy split.

Parallax connects to the target THROUGH the proxy we hand it, so every /gen
and /holdcaptcha spends that pool's bandwidth -- measured at ~1.4 solves per
attempt versus only ~25-45 KB of our own Walmart traffic, i.e. the solves are
almost all of the data bill. Pointing them at a cheap pool (px_proxy_file)
while the real requests keep riding the good mobile pool moves that bill off
the expensive provider. The cookie is NOT hard-locked to the solving IP.

A session's holdcaptcha refreshes must reuse the SAME solving IP its gen used,
so the choice is stashed thread-locally rather than redrawn per call.
"""
_px_pool = None
_px_pool_lock = threading.Lock()
_px_tl = threading.local()


def _px_proxy_pool():
    """Returns a config.ProxyPool (proper shuffled deck, dealt without
    replacement until exhausted) for the solving pool, NOT a plain list.

    CRITICAL (found 2026-09-16): this used to return a plain list and
    _px_proxy() drew from it with random.choice() (WITH replacement) --
    exactly the bug config.ProxyPool's own docstring documents as "the
    actual cause of a wall of holdcaptcha/NaN blocks even with clean
    proxies loaded" for the MAIN pool, fixed there but never applied here.
    At high worker counts, every PX block fires a fresh gen() draw for a
    new solving proxy; random.choice() across many concurrent threads with
    no shared state produces frequent same-line collisions -- two workers
    minting a PX cookie through the identical sticky-session mobile IP at
    once, which measurably tanks holdcaptcha to NaN. Isolated single-shot
    testing (zero concurrency, can't collide) showed 80% success (4/5)
    against the SAME pool file that a live 300-worker run was getting 0%
    (670/670 refreshes needing the fallback) on -- the deck fixes exactly
    that gap by guaranteeing no repeat until every proxy has been dealt."""
    global _px_pool
    if _px_pool is None:
        with _px_pool_lock:
            if _px_pool is None:
                path = (config.load_settings() or {}).get("px_proxy_file") or ""
                if path and os.path.exists(path):
                    _px_pool = config.ProxyPool(path)
                else:
                    _px_pool = None
    return _px_pool


def _px_proxy(proxy, new_session):
    """Substitute the solving proxy when a px_proxy_file is configured."""
    # DIAGNOSTIC (2026-09-16): force solving IP == session IP to test whether
    # Akamai rejects a PX cookie presented from a DIFFERENT IP than the one
    # Parallax actually solved it through -- the split-pool design assumed
    # this doesn't matter ("cookie is NOT hard-locked to the solving IP") but
    # that may no longer hold. Set WV_FORCE_SAME_PX_IP=1 to test.
    if os.environ.get("WV_FORCE_SAME_PX_IP") == "1":
        return proxy
    pool = _px_proxy_pool()
    if not pool:
        return proxy
    if new_session or not getattr(_px_tl, "proxy", None):
        _px_tl.proxy = pool.get()
    return _px_tl.proxy


def gen(proxy, **kw):
    proxy = _px_proxy(proxy, True)
    if config.PX_PROVIDER == "clearcaptcha":
        return clearcaptcha_client.gen(proxy, **kw)
    st, resp = _retry_parallax(lambda: _parallax_gen(proxy, **kw))
    if st == 200 and isinstance(resp, dict) and not resp.get("error"):
        _note_proxy_result(False)   # healthy proxy -- reset the dead-pool counter
    return st, resp


def holdcaptcha(proxy, data, retries=2, **kw):
    """retries default matches _retry_parallax's own default (preserves
    existing behavior for other callers) -- careers_signup.py's _refresh_px
    passes retries=0 since a live batch showed holdcaptcha failing ~79% of
    the time there, and Parallax charges the same 1 quota unit per call
    regardless of endpoint, so each internal retry on an already-failing
    call was pure waste before ever reaching the gen() fallback that
    actually works. Not applied here as the new default because that's
    unverified for OTHER callers (e.g. pipeline.py's phone-verify flow)."""
    proxy = _px_proxy(proxy, False)
    if config.PX_PROVIDER == "clearcaptcha":
        return clearcaptcha_client.holdcaptcha(proxy, data, **kw)
    st, resp = _retry_parallax(lambda: _parallax_holdcaptcha(proxy, data, **kw), retries=retries)
    # Record SUCCESSES too. _retry_parallax already feeds every proxy-side
    # FAILURE into the dead-pool deque, but only gen() ever recorded a success,
    # so holdcaptcha -- which the verify pipeline calls far more often than gen
    # -- could only ever push the failure rate UP. That starved denominator is
    # why the breaker read "120/120 recent gens (100%) failed" on 2026-09-14
    # against a pool that tested 40/40 healthy, aborting a 2,848-account run
    # 15 seconds in. Counting the successes makes the ratio mean what its own
    # error message claims it means. This only ever makes the breaker LESS
    # trigger-happy; a genuinely dead pool fails holdcaptcha too (same proxy),
    # so real pool death still trips it.
    if st == 200 and isinstance(resp, dict) and not resp.get("error"):
        _note_proxy_result(False)
    return st, resp


def usage(site=config.PX_SITE):
    if config.PX_PROVIDER == "clearcaptcha":
        return clearcaptcha_client.usage()
    return _parallax_usage(site)


def px_cookies_from(resp):
    """Map a gen()/holdcaptcha() response to the cookie dict Walmart expects.
    Both providers normalize to the same flat {cookie,vid,cts,pxde,...} shape
    (see clearcaptcha_client._normalize), so this one mapping covers both.
    The `cookie` field arrives WITH the `_px3=` name prefix on Parallax --
    strip it so the jar doesn't double it."""
    raw = resp.get("cookie") or ""
    if raw.startswith("_px3="):
        raw = raw[len("_px3="):]
    return {
        "_px3": raw,
        "_pxvid": resp.get("vid"),
        "__pxvid": resp.get("vid"),   # docs: use vid for BOTH
        "pxcts": resp.get("cts"),
        "_pxde": resp.get("pxde"),
    }


if __name__ == "__main__":
    # Free self-tests only (no gen).
    enc = encode_auth()
    print("encoded auth (first 12):", enc[:12], "...")
    print("decode check:", "".join(chr(ord(c) - 3) for c in enc) == config.PX_TOKEN)
    st, body = usage()
    print("usage:", st, body)
