"""Wrapper for the local Parallax TLS-client binary (v1.4.0) at 127.0.0.1:3000.

Prereq: download the binary from the /docs_tls page and run it; it listens on
http://127.0.0.1:3000. This module is the ONLY path Walmart traffic takes, so
the JA3 fingerprint always matches the Chrome UA that /gen hands back.

None of these calls consume PX quota (the binary is local).
"""
import atexit
import json
import threading
import time
import urllib.request
import urllib.error

import config

AUTH_TOKEN = config.PX_TOKEN  # sent as x-auth-token to /init

# Every /init allocates a client object the binary holds until told to drop it,
# and the binary is a SEPARATE process -- so anything we fail to free outlives
# this app entirely. Workers free their own sessions on a normal queue drain,
# but they are daemon threads: closing the window or killing the process skips
# all of that. Measured leftovers from exactly that: 400 clients after one run,
# 687 after another.
#
# Tracking every sid here (rather than in careers_signup) means all callers are
# covered -- careers_signup, pipeline, and any standalone use.
_live_sids = set()
_live_lock = threading.Lock()


def live_session_count():
    """How many sessions THIS process believes it still holds open."""
    with _live_lock:
        return len(_live_sids)


def free_all_owned(verbose=False):
    """Release every session this process created and has not already freed.

    Only touches our own sids, so it is safe with another instance running --
    unlike the binary's /freeAllSessions, which would drop that instance's live
    sessions too."""
    with _live_lock:
        sids = list(_live_sids)
    for sid in sids:
        free_session(sid)
    if verbose and sids:
        print(f"[tls] released {len(sids)} session(s) on exit")
    return len(sids)


# Runs on a normal interpreter exit (menu Exit, Ctrl-C, end of script). It will
# NOT run if the process is hard-killed -- Windows closing a console window can
# skip it -- so this reduces the leak rather than eliminating it.
atexit.register(free_all_owned)


class TLSError(Exception):
    pass


# The binary returns an HTTP error whose body describes the UPSTREAM failure
# when the proxied request itself couldn't complete -- a proxy timeout/reset,
# dial failure, TLS handshake abort, etc. These never reached Walmart, so the
# request is safe to re-send (unlike a decode error like the 307->520, where
# Walmart DID respond and a resend would double-submit). Retrying these in
# place absorbs the transient-proxy blips that otherwise fail an account or
# force an expensive rebuild -- the dominant non-login failure at 200 workers.
_FORWARD_TRANSPORT_MARKERS = (
    "context deadline exceeded", "connection reset", "connection refused",
    "i/o timeout", "timeout", "dial tcp", "no such host", "tls handshake",
    "unexpected eof", "\"eof\"", ": eof", "broken pipe", "proxyconnect",
    "read: connection", "server misbehaving", "handshake failure",
)


def _is_retryable_upstream(body):
    b = (body or "").lower()
    return any(m in b for m in _FORWARD_TRANSPORT_MARKERS)


def _post(path, payload, timeout=90, retries=3):
    url = config.TLS_BASE + path
    data = json.dumps(payload).encode()
    last = None
    for attempt in range(retries):
        req = urllib.request.Request(
            url, data=data, method="POST",
            headers={"Content-Type": "application/json", "x-auth-token": AUTH_TOKEN},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")
            if _is_retryable_upstream(body) and attempt < retries - 1:
                # upstream transport blip (never reached Walmart) -> retry
                last = TLSError(f"{path} HTTP {e.code}: {body[:120]}")
                time.sleep(1.5 * (attempt + 1))
                continue
            raise TLSError(f"{path} HTTP {e.code}: {body}")
        except (urllib.error.URLError, ConnectionResetError, TimeoutError) as e:
            # transient (proxy blip / upstream reset) -> retry
            last = e
            time.sleep(1.5 * (attempt + 1))
    raise TLSError(f"{path} failed after {retries} attempts (last: {last}). "
                   f"Is the TLS binary running on {config.TLS_BASE}?")


def is_running():
    """GET /clientsAmount as a liveness probe."""
    try:
        req = urllib.request.Request(config.TLS_BASE + "/clientsAmount",
                                     headers={"x-auth-token": AUTH_TOKEN})
        with urllib.request.urlopen(req, timeout=10) as r:
            return True, json.loads(r.read().decode("utf-8", "replace"))
    except Exception as e:
        return False, str(e)


def init_session(proxy_url, profile=config.TLS_PROFILE, follow_redirects=True):
    """POST /init -> sessionId (string)."""
    resp = _post("/init", {
        "tlsClientIdentifier": profile,
        "proxyUrl": proxy_url,
        "followRedirects": follow_redirects,
        "withRandomTLSExtensionOrder": True,
    })
    if not resp.get("success"):
        raise TLSError(f"/init failed: {resp}")
    sid = resp["sessionId"]
    with _live_lock:
        _live_sids.add(sid)
    return sid


def forward(session_id, uri, method="GET", headers=None, body=None,
            follow_redirects=None):
    """POST /forward. headers is a list of [key, value] pairs (order preserved).
    Returns the full response dict {status, body, headers, cookies, ...}."""
    payload = {
        "sessionId": session_id,
        "uri": uri,
        "method": method.upper(),
        "headers": headers or [],
    }
    if body is not None:
        payload["body"] = body if isinstance(body, str) else json.dumps(body)
    if follow_redirects is not None:
        payload["followRedirects"] = follow_redirects
    return _post("/forward", payload)


def change_proxy(session_id, proxy_url):
    return _post("/changeProxy", {"sessionId": session_id, "proxyUrl": proxy_url})


def free_session(session_id):
    # Drop it from the owned set FIRST: even if the call below fails, this sid
    # is finished as far as we're concerned, and leaving it in would make
    # free_all_owned() retry a dead session on every exit.
    with _live_lock:
        _live_sids.discard(session_id)
    try:
        return _post("/freeSession", {"sessionId": session_id})
    except TLSError:
        return None


if __name__ == "__main__":
    ok, info = is_running()
    print("TLS binary running:", ok, "|", info)
    if not ok:
        print("\n>> Download the v1.4.0 binary from the /docs_tls page and launch it,")
        print(">> then re-run this to confirm it answers on", config.TLS_BASE)
