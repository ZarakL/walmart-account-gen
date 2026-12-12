"""ClearCaptcha PX3 API client: /captcha/px_global, /captcha/balance.

Walmart's PX sensor mints _px3/_pxvid/pxcts (confirmed against the HAR
capture), so px3 is the endpoint we use -- px2 only mints the legacy _px2
cookie. Both are actually the same HTTP endpoint on ClearCaptcha's side.

Single-call mint: unlike Parallax's gen+holdcaptcha two-step, px_global
returns the full _px3/_pxvid/pxcts/_pxde cookie set in one request. There's
no separate hold step -- a PX block just means the cookie is burned, so
holdcaptcha() here re-mints from scratch.

No free tier: $0.06/request pay-as-you-go, or $1000/week or $3500/month
unlimited (per clearcaptcha.gitbook.io/clearcaptcha-api). Every gen() call
spends real money -- unlike Parallax's /usage, there's no way to check
whether a request would succeed without actually making it.

gen()/holdcaptcha() return the SAME flat shape Parallax's gen() does
({cookie, vid, cts, UserAgent, secHeader, data, error, pxde}) so pxclient.py
can dispatch to either provider without every caller needing to know which
one is active.
"""
import json
import os
import threading
import time
import urllib.request
import urllib.error

import config

API_KEY_FILE = os.path.join(config.BASE_DIR, "clearCaptchaApiKey.txt")

# This project's pipeline defaults to 50 worker threads (tuned for Parallax,
# which absorbed that fine). ClearCaptcha's backend measured live 2026-08-04
# is slow (30-60s/call) and has a real failure rate even at 2-4 concurrent --
# NOT a clean "N triggers a rate limit" ceiling. Rather than let 50 threads
# all pile onto ClearCaptcha at once (which just produces a wall of "busy"/
# "Runtime error, please try again" errors), queue them locally so only
# config.CLEARCAPTCHA_MAX_CONCURRENT are ever in flight against ClearCaptcha
# at a time -- the rest wait their turn instead of failing and retrying.
_GEN_SEM = threading.Semaphore(config.CLEARCAPTCHA_MAX_CONCURRENT)
_stats_lock = threading.Lock()
_active = 0
_waiting = 0


def stats():
    """Live snapshot for the dashboard: how many gen() calls are actually in
    flight against ClearCaptcha right now vs. parked waiting for a slot --
    lets the UI show 'throttled, not frozen' instead of a silent stall."""
    with _stats_lock:
        return {"active": _active, "waiting": _waiting, "max_concurrent": config.CLEARCAPTCHA_MAX_CONCURRENT}


def load_token():
    if not os.path.exists(API_KEY_FILE):
        raise FileNotFoundError(f"{API_KEY_FILE} not found — put your ClearCaptcha API token there.")
    with open(API_KEY_FILE, encoding="utf-8") as f:
        token = f.read().strip()
    if not token:
        raise ValueError(f"{API_KEY_FILE} is empty.")
    return token


def _reformat_proxy(proxy):
    """config.next_proxy() hands back 'http://user:pass@host:port' (built for
    the TLS binary's proxyUrl). ClearCaptcha wants raw 'host:port:user:pass'."""
    if "://" not in proxy:
        return proxy  # already raw
    rest = proxy.split("://", 1)[1]
    userpass, hostport = rest.split("@", 1)
    user, pw = userpass.split(":", 1)
    host, port = hostport.split(":", 1)
    return f"{host}:{port}:{user}:{pw}"


def _post_json(path, payload, timeout=60):
    url = config.CLEARCAPTCHA_BASE + path
    data = json.dumps(payload).encode()
    req = urllib.request.Request(
        url, data=data, method="POST",
        headers={"Content-Type": "application/json", "User-Agent": "cc-sketch/1.0"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            status, raw = r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")
        try:
            body = json.loads(body)
        except Exception:
            pass
        return e.code, body
    except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
        # their backend is slow/unstable under concurrency (confirmed
        # 2026-08-04: raw socket timeouts starting at just 2-3 concurrent
        # requests) -- treat like a busy response so gen()'s retry loop
        # covers it instead of the caller getting an uncaught exception.
        return 0, {"code": 0, "msg": f"generator is busy (network: {e})"}

    try:
        return status, json.loads(raw)
    except ValueError:
        # confirmed 2026-08-04 at CLEARCAPTCHA_MAX_CONCURRENT=50: their
        # backend returns HTTP 200 with an EMPTY body under heavy overload --
        # not even an error message. json.loads("") raised an uncaught
        # JSONDecodeError here that skipped gen()'s busy-retry loop entirely
        # (that loop only inspects the normalized dict, not exceptions) and
        # crashed straight up to the caller. Route it through the same
        # busy-retry path instead.
        return status, {"code": 0, "msg": f"generator is busy (empty/malformed body: {raw[:120]!r})"}


def _normalize(status, body):
    """Reshape ClearCaptcha's {code,msg,data:{cookie:{...}}} into Parallax's
    flat {cookie,vid,cts,UserAgent,secHeader,data,error,pxde} so
    pxclient.px_cookies_from() and every raw g.get(...) call site
    (pipeline.py, walmart.py, run_batch.py, ...) works unchanged.

    Confirmed live (2026-08-04) against http://api.clearcaptcha.com with a
    placeholder token: the server replies HTTP 200 with a body-level
    {"code":500,"msg":"Token invalid"} on auth failure -- NOT the
    {"success":false,"message":...} shape the GitBook docs page describes.
    Success is presumably {"code":200,"data":{"cookie":{...}}}, matching the
    /captcha/balance doc example ({"code":200,"msg":"Success","data":{...}}).
    """
    if not isinstance(body, dict) or body.get("code") != 200:
        msg = body.get("msg") if isinstance(body, dict) else str(body)
        # dead-key detection in pipeline.py inspects g.get("cookie"), so the
        # error text needs to land there too, matching Parallax's pattern.
        return status, {"error": msg, "cookie": msg}

    cookie = (body.get("data") or {}).get("cookie") or {}
    if isinstance(cookie, str):
        # some responses may return "_px3=...; _pxvid=...; ..." as a raw
        # string rather than a dict -- handle both shapes.
        cookie = {k.strip(): v.strip()
                   for k, v in (p.split("=", 1) for p in cookie.split(";") if "=" in p)}

    return status, {
        "cookie": cookie.get("_px3"),
        "vid": cookie.get("_pxvid"),
        "cts": cookie.get("pxcts"),
        "pxde": cookie.get("_pxde"),
        "UserAgent": config.CLEARCAPTCHA_UA,
        "secHeader": None,
        "data": None,
        "error": None,
    }


_BUSY_MARKERS = ("generator is busy", "please try again")
_BUSY_RETRIES = 5
_BUSY_BACKOFF_SEC = 2.0


def gen(proxy, referer=None, pxAppId=None, tag=None, user_agent=None, **_ignored):
    """POST /captcha/px_global -> (status, normalized_json). Costs $0.06 (or
    unlimited plan).

    ClearCaptcha's generator pool has much lower concurrency headroom than
    Parallax's -- at this project's default 50 workers, most calls come back
    {"code":500,"msg":"Generator is busy, please try again"} (confirmed
    2026-08-04, ~62/1370 accounts erroring in the first few seconds of a
    Check-mode run). That's a transient rate-limit, not a dead token/proxy,
    so retry in place a few times before surfacing it as a real failure --
    the pipeline's own retry logic rotates PROXIES, which does nothing for a
    provider-side concurrency cap.
    """
    payload = {
        "token": load_token(),
        "tag": tag or config.CLEARCAPTCHA_TAG,
        "referer": referer or config.CLEARCAPTCHA_REFERER,
        "proxy": _reformat_proxy(proxy),
        "pxAppId": pxAppId or config.CLEARCAPTCHA_PXAPPID,
        "user_agent": user_agent or config.CLEARCAPTCHA_UA,
    }
    global _active, _waiting
    with _stats_lock:
        _waiting += 1
    with _GEN_SEM:
        with _stats_lock:
            _waiting -= 1
            _active += 1
        try:
            for attempt in range(_BUSY_RETRIES + 1):
                status, body = _post_json("/captcha/px_global", payload)
                st, resp = _normalize(status, body)
                err = (resp.get("error") or "").lower()
                if not err or not any(m in err for m in _BUSY_MARKERS):
                    return st, resp
                if attempt < _BUSY_RETRIES:
                    time.sleep(_BUSY_BACKOFF_SEC * (attempt + 1))
            return st, resp
        finally:
            with _stats_lock:
                _active -= 1


def holdcaptcha(proxy, data="", **kw):
    """No hold-step concept on ClearCaptcha -- a block means the cookie is
    burned, so just re-mint. `data` (Parallax's gen_data payload) is accepted
    for call-site compatibility but ignored."""
    return gen(proxy, **kw)


def usage(site=None):
    """GET /captcha/balance -> (status, json). Free. NOTE: shape differs from
    Parallax's /usage ({"code":200,"data":{"balance":109.6076}}, a dollar
    balance, not a request count) -- not normalized since nothing in the hot
    path reads it."""
    url = f"{config.CLEARCAPTCHA_BASE}/captcha/balance?token={load_token()}"
    req = urllib.request.Request(url, headers={"User-Agent": "cc-sketch/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")


if __name__ == "__main__":
    st, body = usage()
    print("balance:", st, body)
