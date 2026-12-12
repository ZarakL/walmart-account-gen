"""
Shared per-account processing logic for both CLI modes:
  - check_account(): soft check, GetLoginOptions only (no login, no IMAP)
  - verify_account(): full login + phone add/verify flow

Each call is fully self-contained (own PX gen, own TLS session) so it's safe
to run many of these concurrently across threads.
"""
import json
import collections
import re
import threading
import time
import random

import config
import pkce
import pxclient
import tlsclient
import walmart
import sms_provider   # provider-agnostic front end; picks oh-my-otp or
                      # sms-online.pro from settings["sms_provider"]

_RETRY_AFTER_RE = re.compile(r"in (\d+)s", re.I)
# "You are rate limited for about 8 minute(s) and 57 second(s)." -- a
# DIFFERENT 429 message shape than "Try again in Ns" (confirmed live
# 2026-08-05: this one fires on cancel-rate limiting specifically, not stock
# exhaustion). Minutes group is required, seconds is optional.
_RETRY_MINSEC_RE = re.compile(r"rate limited for about (\d+)\s*minute\(?s\)?(?:\s*and\s*(\d+)\s*second\(?s\)?)?", re.I)


def _random_new_password():
    """Format matches what Walmart's own signup accepts (mapped from
    walmartaccountcreate.har's example 'Chimchar!1'): upper+lower+digit+symbol."""
    import string
    word = "".join(random.choice(string.ascii_lowercase) for _ in range(8))
    return word[0].upper() + word[1:] + "!" + str(random.randint(0, 9))


# --- holdcaptcha health, so the refresh strategy follows reality ---------
# /holdcaptcha can go bad independently of /gen: measured 2026-08-15,
# /gen was 10/10 healthy while /holdcaptcha returned {"error":true,
# "cookie":"NaN"} 10/10. Calling it in that state spends a unit and installs
# a dead cookie, which the next request reads as a PX block. Rather than a
# fixed setting (the right answer inverts with HC's health), track the last
# N outcomes and skip HC while it is failing, re-probing occasionally so we
# pick it back up when it recovers.
_hc_hist = collections.deque(maxlen=12)
_hc_lock = threading.Lock()
_HC_DEAD_AFTER = 6        # consecutive-ish failures before we stop calling it
_HC_REPROBE_EVERY = 25    # occasionally try again so recovery is detected
_hc_calls = [0]


def _hc_note(ok):
    with _hc_lock:
        _hc_hist.append(bool(ok))


def _hc_is_dead():
    """True when holdcaptcha has been failing enough to be worth skipping."""
    with _hc_lock:
        _hc_calls[0] += 1
        if _hc_calls[0] % _HC_REPROBE_EVERY == 0:
            return False                      # periodic re-probe
        if len(_hc_hist) < _HC_DEAD_AFTER:
            return False
        recent = list(_hc_hist)[-_HC_DEAD_AFTER:]
        return not any(recent)


def hc_health():
    with _hc_lock:
        h = list(_hc_hist)
    return {"recent": h, "dead": (len(h) >= _HC_DEAD_AFTER and not any(h[-_HC_DEAD_AFTER:]))}


def _apply_px(sess, resp):
    """Chain the freshest `data` and install the PX cookies from a gen/hc resp."""
    if resp.get("data"):
        sess.px_gen_data = resp["data"]
    for k, v in pxclient.px_cookies_from(resp).items():
        if v:
            sess.jar.set(k, v)


def _pace_sec():
    s = config.load_settings()
    return s.get("holdcaptcha_pace_sec", 8) if s.get("double_init_holdcaptcha", True) else 0


def _fresh_gen_validated(sess, proxy):
    """Mint a FRESH gen and upgrade it to a holdcaptcha-VALIDATED cookie, the
    same double-init the bootstrap does: gen -> wait holdcaptcha_pace_sec ->
    holdcaptcha. Parallax registers the gen solve async, so a holdcaptcha on
    brand-new `data` too soon returns NaN (measured 0/6 immediate vs 4/8 at
    8s) -- which is exactly why the OLD unpaced fallback installed a RAW gen
    cookie and SignInWithOTP (a high-risk credential submit) then blocked it.
    Returns (resp_to_apply, ok). The pacing sleep also throttles the gen-storm
    at high concurrency, which is a bonus not a cost."""
    st, g = pxclient.gen(proxy)
    if st != 200 or g.get("error") or not g.get("cookie"):
        return g, False
    _apply_px(sess, g)                 # raw gen cookie stands even if the hold fails
    pace = _pace_sec()
    if pace:
        try:
            time.sleep(pace)
            st2, hc = pxclient.holdcaptcha(proxy, g.get("data", ""))
            if not hc.get("error"):
                _apply_px(sess, hc)    # upgrade to the validated cookie
                return hc, True
        except Exception:
            pass
    return g, True


def _account_state(sess, proxy, login_id, challenge):
    """Ask Walmart what state an account is actually in.

    Returns the loginOptions dict (signInPreference CREATE = does not exist,
    PASSWORD/CHOICE = exists) or None if the call could not be made. Used to
    disambiguate "no email OTP", which otherwise hides a missing account.
    """
    body = json.dumps({"query": walmart.Q_GET_LOGIN_OPTIONS,
                       "variables": {"input": {"loginId": login_id,
                                               "loginIdType": "EMAIL",
                                               "ssoOptions": walmart.sso(challenge)}}})
    r = _with_px_retry(sess, proxy, lambda: sess.get_login_options(login_id, challenge),
                       max_retries=1, label="glo_pre")
    if sess.is_px_block(r):
        return None
    glo = (json.loads(r["body"]).get("data") or {}).get("getLoginOptions") or {}
    return glo.get("loginOptions")


def _refresh_px(sess, proxy, gen_data_fallback=""):
    """Re-mint PX cookies. First try holdcaptcha on the session's EXISTING
    (already server-registered) `data` -- that needs no pacing. If it fails
    (NaN/stale) OR holdcaptcha is broadly dead, fall back to a FRESH gen that
    is then paced-and-validated (see _fresh_gen_validated) rather than applied
    raw. This makes reactive recovery carry the same validated cookie the
    proactive double-init does, instead of the weak raw-gen cookie the old
    path left -- the direct cause of the residual SignInWithOTP blocks.
    Returns the (resp, ok) the caller should apply."""
    data = getattr(sess, "px_gen_data", "") or gen_data_fallback or ""
    if _hc_is_dead():
        # holdcaptcha is answering NaN for everyone right now -- mint+validate
        # directly (the pace lets the fresh solve register first). Measured
        # 2026-08-15 that calling hc in this state installs a NaN cookie that
        # itself reads as a block; _fresh_gen_validated avoids that.
        return _fresh_gen_validated(sess, proxy)
    st, hc = pxclient.holdcaptcha(proxy, data)
    _hc_note(not hc.get("error"))
    if hc.get("error"):
        return _fresh_gen_validated(sess, proxy)
    _apply_px(sess, hc)
    return hc, True


def _with_px_retry(sess, proxy, fn, max_retries=2, label="?"):
    """Call fn() (a zero-arg thunk returning a session._fwd()-style response).
    On a PX block, refresh cookies via holdcaptcha and retry in place, up to
    max_retries times, before returning the (still-blocked) response to the
    caller. Without this, a single transient block on any of GetLoginOptions/
    GenerateOtp/SignInWithOTP/getPhoneInfo/the reset-flow calls immediately
    failed the WHOLE account -- burning one of only 3 retry attempts for
    something a cheap in-place cookie refresh could often fix right away.
    _commit_with_retry() and the generate_phone_otp() site already do this;
    this generalizes the same pattern to every other PX-gated call."""
    r = None
    for attempt in range(max_retries + 1):
        r = fn()
        if not sess.is_px_block(r):
            # TEMP INSTRUMENTATION: which retry depth actually recovers a block?
            # Silent recovery made the ladder unmeasurable -- we only ever saw
            # "persisted after retry" (the exhaustion case), never the wins.
            if attempt:
                print(f"  [px-ladder] {label} recovered@{attempt}", flush=True)
            return r
        if attempt < max_retries:
            _refresh_px(sess, proxy)
    print(f"  [px-ladder] {label} exhausted@{max_retries}", flush=True)
    return r


def _attempt_password_reset(sess, login_id, challenge, imap_pool, settings, proxy, on_log=None,
                            cached_reset_code=None):
    """Recovers a USER_AUTH_FAIL/PASSWORD_MISSING account via the emailed-OTP
    reset flow (mapped from wallysigninotpresetpass.har). Returns
    (auth_code, new_password, reset_code), or (None, None, reset_code) on any
    failure -- the caller treats that exactly like signin_v2_with_retry failing
    outright. reset_code is handed back so a rebuild can REUSE it instead of
    drawing another AYCD code: this ladder is re-entered on every rebuild pass
    that hits USER_AUTH_FAIL, and each pass used to re-request the email."""
    def _log(msg):
        if on_log: on_log(f"{login_id}: [reset] {msg}")

    if cached_reset_code:
        code = cached_reset_code
        _log("[reset-reuse] carrying the reset code from the previous attempt")
    else:
        t_anchor = time.time() - 5
        # Same depth GenerateOtp(email) gets: this is the identical call type,
        # and GenerateOtp recovers in place ~94% of the time. At the default
        # depth the reset ladder scored 0/72 with 61 of those dying right here
        # on PX (2026-09-14) -- every USER_AUTH_FAIL account was unrecoverable.
        r = _with_px_retry(sess, proxy, lambda: sess.generate_reset_otp(login_id, challenge),
                           max_retries=settings.get("px_inplace_retries_reset", 4),
                           label="generateotp_reset")
        if sess.is_px_block(r):
            _log("PX block on GenerateOtp(reset) (persisted after retry)")
            return None, None, None
        try:
            gen = json.loads(r["body"])["data"]["generateOTP"]
        except Exception as e:
            _log(f"generateOTP parse failed: {e}")
            return None, None, None
        if gen.get("errors"):
            _log(f"generateOTP errors: {gen['errors']}")
            return None, None, None

        code = imap_pool.wait_for_code(login_id, t_anchor, settings["imap_wait_timeout_sec"])
        if not code:
            _log("no reset-code email arrived in time")
            return None, None, None

    r = _with_px_retry(sess, proxy, lambda: sess.validate_reset_otp(login_id, code, challenge), label="validateotp_reset")
    if sess.is_px_block(r):
        _log("PX block on validateOtp(reset) (persisted after retry)")
        return None, None, code
    try:
        val = json.loads(r["body"])["data"]["validateOTP"]
    except Exception as e:
        _log(f"validateOTP parse failed: {e}")
        return None, None, code
    if val.get("errors"):
        _log(f"validateOTP errors: {val['errors']}")
        return None, None, code

    new_password = _random_new_password()
    r = _with_px_retry(sess, proxy, lambda: sess.reset_password(login_id, new_password, challenge), label="resetpassword")
    if sess.is_px_block(r):
        _log("PX block on resetPassword (persisted after retry)")
        return None, None, code
    try:
        rp = json.loads(r["body"])["data"]["resetPassword"]
    except Exception as e:
        _log(f"resetPassword parse failed: {e}")
        return None, None, code
    if rp.get("errors"):
        _log(f"resetPassword errors: {rp['errors']}")
        return None, None, code
    auth_code = (rp.get("authCode") or {}).get("authCode")
    if not auth_code:
        _log("resetPassword returned no authCode")
        return None, None, code

    _log(f"succeeded, new password set")
    return auth_code, new_password, code


def _rate_limit_hint(num):
    """Pull an explicit wait time out of a 429 detail. Two known shapes:
    'Too many recent failed attempts... Try again in 18s.' and (confirmed
    live 2026-08-05, fires on cancel-rate limiting specifically) 'You are
    rate limited for about 8 minute(s) and 57 second(s)...'. Without
    recognizing the second shape, the caller falls back to the ~10s default
    retry base and hammers the SAME rate-limited endpoint every ~10s for the
    entire 8-9 MINUTE cooldown instead of waiting it out once."""
    if not isinstance(num, dict):
        return None
    detail = str(num.get("detail", ""))
    m = _RETRY_AFTER_RE.search(detail)
    if m:
        return int(m.group(1))
    m = _RETRY_MINSEC_RE.search(detail)
    if m:
        minutes = int(m.group(1))
        seconds = int(m.group(2)) if m.group(2) else 0
        return minutes * 60 + seconds
    return None


# Markers that CLAIM the account is dead but are sometimes just contention.
# Verified against the provider's own balance before aborting a run.
_SMS_SOFT_FATAL = ("NO_BALANCE", "NO_MONEY", "ERROR_NO_BALANCE")
_SMS_MIN_BALANCE = 1.0     # dollars; below this, believe the provider


def _try_rent_number_once(service, on_log=None):
    """ONE non-blocking /getnumber attempt. Returns (phone, rental_minutes,
    retry_at, meta) -- phone is None on failure (stock-out or rate-limited),
    with retry_at set to the absolute time (via the API's own rate-limit hint,
    or a jittered base interval) the NEXT attempt should happen. Never sleeps
    itself -- that's the whole point: the sms_queue worker that calls this
    reschedules the account for retry_at and immediately moves on to other
    work instead of blocking a thread for however long the wait is (we've
    seen this be 8-9+ MINUTES on a cancel-rate 429).

    `meta` is (country_code, iso_country) for the number that was issued. It
    MUST be carried through to both GenerateOtp and the commit: a number
    rented in Colombia and submitted as US fails with "phone number is not
    valid", which reads like a bad number and is really a mislabel."""
    s = config.load_settings()
    base = s["sms_stock_retry_base_sec"]
    st, num = sms_provider.get_number()
    if st == 200 and num.get("success"):
        meta = (num.get("country_code") or "1", num.get("iso_country") or "US")
        return num["PhoneNumber"], num.get("rental_minutes") or 10, None, meta
    detail = str(num.get("detail", ""))
    marker = next((m for m in _SMS_FATAL_MARKERS if m in detail.upper()), None)
    if marker in _SMS_SOFT_FATAL:
        # NO_BALANCE is not always true. Measured 2026-08-13: at 150 workers
        # hero returned NO_BALANCE / "Payment Required" and aborted a healthy
        # run, while getBalance said $33.92 and a manual UK rent succeeded
        # seconds later -- it is what hero says under concurrent-rent pressure,
        # not necessarily an empty wallet. Confirm against the provider's own
        # balance before killing the batch; a genuinely empty account still
        # stops the run, which is the behaviour we want.
        try:
            bal = float(sms_provider.balance())
        except Exception:
            bal = None
        if bal is not None and bal > _SMS_MIN_BALANCE:
            if on_log:
                on_log(f"{marker} from provider but balance is ${bal:.2f} -- "
                       f"treating as transient rent pressure, not a dead account")
            marker = None
    if marker:
        # Out of money / bad key. Never retryable, and the caller must stop
        # the whole run rather than reschedule this account forever.
        raise SmsProviderDead(
            f"{sms_provider.describe_short()} cannot issue numbers: {marker} "
            f"({detail[:120]})")
    if on_log:
        # Label the provider that was ACTUALLY used. This printed
        # settings["sms_service"] (oh-my-otp's name) regardless of provider,
        # so a sms-online.pro run reported "[WalmartVOIPRental]" and looked
        # like the wrong provider was selected when it wasn't.
        on_log(f"[{sms_provider.describe_short()}] no number ({st}): {num.get('detail', num)}")
    wait = _rate_limit_hint(num) or base
    wait = max(1.0, wait + random.uniform(-2.0, 2.0))  # jitter, desync concurrent workers
    return None, None, time.time() + wait, ("1", "US")


def _wait_for_sms_code(phone, rental_minutes, poll_interval, max_wait_sec=None):
    """Poll for the code, giving up well before the rental expires.

    This used to wait the FULL rental window (20 minutes on the SMS-Activate
    style providers). That is a throughput trap: a number that never receives
    pins an SMS worker for 20 minutes, and a meaningful share never receive
    (hero publishes ~58% for Colombia / ~51% for the UK, and we measured 0/8
    on several countries). Every code we have actually seen landed in 5-26s,
    so a couple of minutes is already generous -- past that, renting a fresh
    number is strictly faster than continuing to wait on a dead one.

    Concretely, at a ~58% hit rate: waiting the full window costs
    0.58*8s + 0.42*1200s = ~509s per attempt; capping at 120s costs
    0.58*8s + 0.42*120s = ~55s. That is a ~9x difference in how many workers
    are needed for the same output.

    max_wait_sec=None falls back to the rental window (old behaviour)."""
    limit = rental_minutes * 60
    if max_wait_sec:
        limit = min(limit, max_wait_sec)
    t0 = time.time()
    while time.time() - t0 < limit:
        st, res = sms_provider.sms_code(phone)
        if res.get("status") == "new_code":
            return res["code"]
        time.sleep(poll_interval)
    return None


def _commit_with_retry(sess, phone, sms_code, has_existing, proxy, gen_data, attempts=5, delay=1.0,
                        country_code="1", iso_country="US"):
    """Submit the code up to `attempts` times, `delay`s apart. Returns
    (ok, last4_or_None, last_error_or_None). A PX block mid-retry refreshes
    cookies via holdcaptcha and continues the same attempt budget.

    country_code/iso_country must match what GenerateOtp was given. They
    default to US so any caller that hasn't been updated is unaffected."""
    last_err = None
    px_refreshes = 0
    # Cap the cookie re-mints separately from the attempt budget. Every attempt
    # used to refresh, so a stubbornly-blocked commit spent up to `attempts`
    # units (5) on ONE number -- and with up to 4 rents per account that alone
    # is 20 units. If two fresh cookies on this session/IP have not cleared it,
    # a third will not either (same lesson as the login path: the block is on
    # the IP, and only a different IP helps). Keep retrying the commit -- it is
    # the last step and worth attempts -- just stop paying PX for each one.
    _MAX_COMMIT_PX_REFRESH = 2
    for attempt in range(attempts):
        if has_existing:
            r = sess.modify_validated_full_phone(phone, sms_code, country_code, iso_country)
        else:
            r = sess.validate_phone_otp(phone, sms_code, has_existing, country_code, iso_country)

        if sess.is_px_block(r):
            if px_refreshes < _MAX_COMMIT_PX_REFRESH:
                _refresh_px(sess, proxy, gen_data_fallback=gen_data)
                px_refreshes += 1
            last_err = "PX block"
            time.sleep(delay)
            continue

        try:
            if has_existing:
                mv = json.loads(r["body"])["data"]["modifyValidatedFullPhone"]
                if not mv.get("errors"):
                    res = mv.get("result") or {}
                    return True, res.get("phoneLastFourDigits"), None
                last_err = mv["errors"]
            else:
                vo = json.loads(r["body"])["data"]["validateOTP"]
                if not vo.get("errors"):
                    return True, phone[-4:], None
                last_err = vo["errors"]
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"
        time.sleep(delay)
    return False, None, last_err

FALLBACK_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")


class PXKeyDead(RuntimeError):
    """The PX API key/subscription itself is dead — retrying with a different
    proxy can never fix this, so callers should fail the WHOLE run fast
    rather than burn quota/time retrying every remaining account 3x."""


class SmsProviderDead(RuntimeError):
    """The SMS provider cannot issue a number for a reason no retry fixes —
    out of balance, or a rejected API key.

    This needs to abort the run the same way PXKeyDead does, because the
    failure is indistinguishable from an ordinary stock-out at the call site
    and the retry path treats it as one: verify_phone_step returns
    {"outcome": "retry"}, the queue reschedules for ~10s later, and every
    remaining account then loops forever making no progress while holding its
    TLS session and its logged-in Walmart session open. A run that has run out
    of money should stop and say so, not spin."""


# Markers that mean "stop", not "try again shortly". Matched as substrings
# because the two SMS-Activate-style providers word them differently: bare
# "NO_BALANCE" on some endpoints, a JSON {"title": "NO_BALANCE", ...} on
# others.
_SMS_FATAL_MARKERS = ("NO_BALANCE", "NO_MONEY", "BAD_KEY", "WRONG_API_KEY",
                      "ERROR_NO_BALANCE", "NO_KEY")


_KEY_DEAD_MARKERS = ("expired", "open a ticket", "subscription")


def _ua_major(ua):
    """Chrome/Edge major version in a UA string, or None."""
    m = re.search(r"(?:Chrome|Edg)/(\d+)", ua or "")
    return int(m.group(1)) if m else None


def _gen_ua_too_new(g):
    """Parallax randomly mints UAs for Chrome versions that don't exist in the
    wild yet (e.g. 152 while stable is 151). PX blocks those 100% at
    GetLoginOptions regardless of how consistent the rest of the request is --
    measured 2026-08-27: chrome_v=151 PASS 7/7, chrome_v=152 PASS 0/3, same
    clean fingerprint. /gen has no version parameter (confirmed in the docs),
    so the only lever is to reject a too-new solve and re-draw. Cap is
    settings.max_chrome_major (default 151); 0/absent disables the filter."""
    cap = config.load_settings().get("max_chrome_major", 151)
    if not cap:
        return False
    v = _ua_major(g.get("UserAgent"))
    return v is not None and v > cap


# ---- per-worker PX solve reuse -------------------------------------------
# A PX solve is IP-locked to its proxy, and the TLS session on top of it is
# free (the binary is local). So the expensive thing to keep is the
# (proxy, gen response) pair, NOT the session object -- which matters here
# because on success the session is handed to the SMS queue and this thread
# no longer owns it.
#
# Measured 2026-08-11 with a per-stage thread-local counter: the login stage
# costs 2.0 units/account early in a run and 12.7 by mid-run, essentially all
# of it proxy draws hunting for a clean IP, while the SMS stage is a flat 1.0.
# Amortising one hunt over N accounts is the only thing that moves that:
#     N=1 -> 13.7 px/verified   N=4 -> 4.2   N=6 -> 3.1   N=12 -> 2.1
#
# This is careers_signup's model (create_accounts_pooled + _reset_identity),
# which is why the signup path sits near 3 units/account.
_reuse = threading.local()

# Telemetry so reuse depth is measurable instead of assumed.
_reuse_stats = {"solves": 0, "reuses": 0, "dropped": 0, "depths": []}
_reuse_lock = threading.Lock()


def reuse_report():
    with _reuse_lock:
        d = _reuse_stats["depths"]
        return {"solves_minted": _reuse_stats["solves"],
                "reuses": _reuse_stats["reuses"],
                "dropped_on_block": _reuse_stats["dropped"],
                "avg_accounts_per_solve": (sum(d)/len(d)) if d else 0.0,
                "max_depth": max(d) if d else 0}


def _cached_gen(proxy):
    """(proxy, gen) for this worker thread, or (None, None) if it should mint
    a fresh one. Retired once it has served login_session_max_reuse accounts."""
    ent = getattr(_reuse, "px", None)
    if not ent:
        return None, None
    cap = config.load_settings().get("login_session_max_reuse", 1)
    if cap <= 1 or ent["uses"] >= cap:
        _reuse.px = None
        return None, None
    return ent["proxy"], ent["gen"]


def _remember_gen(proxy, g):
    ent = getattr(_reuse, "px", None)
    if ent and ent["gen"] is g:
        ent["uses"] += 1
        with _reuse_lock:
            _reuse_stats["reuses"] += 1
    else:
        with _reuse_lock:
            _reuse_stats["solves"] += 1
            if ent:
                _reuse_stats["depths"].append(ent["uses"])
        _reuse.px = {"proxy": proxy, "gen": g, "uses": 1}


def drop_cached_gen():
    _note_drop()
    """Discard this thread's PX solve -- call when it has actually been
    blocked. Re-minting on a proxy PX has rejected cannot help (established
    twice today), so the next account must draw a different IP."""
    _reuse.px = None


def _note_drop():
    ent = getattr(_reuse, "px", None)
    with _reuse_lock:
        _reuse_stats["dropped"] += 1
        if ent:
            _reuse_stats["depths"].append(ent["uses"])


_tls_probe = {"at": 0.0, "ok": True}
_tls_probe_lock = threading.Lock()
_TLS_PROBE_TTL = 10.0     # seconds; long enough that 60 workers share one probe


def _tls_alive():
    """Is the local tls-client binary accepting connections? Costs 0 PX.

    Cached for _TLS_PROBE_TTL so a burst of workers performs ONE probe rather
    than one each, and re-probed after that so a restart is picked up without
    bouncing the run.
    """
    now = time.time()
    with _tls_probe_lock:
        if now - _tls_probe["at"] < _TLS_PROBE_TTL:
            return _tls_probe["ok"]
    ok = True
    try:
        import socket
        from urllib.parse import urlparse
        u = urlparse(config.TLS_BASE)
        with socket.create_connection((u.hostname or "127.0.0.1", u.port or 3000),
                                      timeout=2):
            pass
    except Exception:
        ok = False
    with _tls_probe_lock:
        _tls_probe.update(at=now, ok=ok)
    return ok


def _bootstrap_session(proxy, max_proxy_retries=2):
    """PX gen -> TLS session -> visitor-cookie bootstrap. Returns (sess, g,
    challenge, proxy_used). A gen failure is often just a dead proxy picked
    from the random pool (network-level, not a Walmart/PX rejection) — retry
    with a FRESH random proxy up to max_proxy_retries times before giving up.
    But if the failure reason indicates the KEY itself is dead (expired
    subscription), fail immediately — a new proxy won't help, and retrying
    would just waste 2 extra requests on every account for nothing.
    Callers must use the returned proxy_used for any later PX calls (e.g.
    holdcaptcha) tied to this session.

    Reuses this worker's previous PX solve when one is still good, which
    costs 0 units -- see _cached_gen."""
    cached_proxy, cached_g = _cached_gen(proxy)
    if cached_g is not None:
        proxy, g = cached_proxy, cached_g
        _remember_gen(proxy, g)
        return _session_from_gen(proxy, g, fresh=False)

    # Check the LOCAL binary before spending a BILLED gen. gen() came first
    # because _session_from_gen needs gen's UserAgent to pick the JA3 profile
    # -- but that ordering means a dead tls-client costs one PX unit per
    # attempt to discover, and _bootstrap_session retries, so 3-4 units per
    # account. Measured 2026-08-13: the binary died mid-session for the third
    # time and burned 374 units in a few minutes for zero accounts, with every
    # failure reading "TLSError: /init failed" long after the money was gone.
    # The probe is a local socket call: free, ~ms, and cached so 60 workers
    # don't each pay for it.
    if not _tls_alive():
        raise tlsclient.TLSError(
            "tls-client is not responding on {} -- refusing to spend a PX unit "
            "per account to rediscover that. Start tls-client-win.exe."
            .format(config.TLS_BASE))

    # A too-new UA gets re-drawn like a failed gen, but its own allowance so a
    # streak of 152s doesn't eat the proxy-failure budget. Each redraw is a
    # billed gen, so the cap is a real (small) PX cost -- worth it: a 152 solve
    # is a guaranteed GetLoginOptions block downstream.
    ua_redraws = 0
    max_ua_redraws = 6
    last_err = None
    attempt = 0
    while attempt <= max_proxy_retries:
        st, g = pxclient.gen(proxy)
        if st == 200 and not g.get("error") and g.get("cookie"):
            if _gen_ua_too_new(g) and ua_redraws < max_ua_redraws:
                ua_redraws += 1
                last_err = f"gen UA too new ({g.get('UserAgent','')[:40]!r})"
                proxy = config.next_proxy()
                continue  # does NOT consume a proxy-retry attempt
            break
        last_err = f"px gen failed: {g}"
        cookie_msg = str(g.get("cookie", "")).lower()
        if any(m in cookie_msg for m in _KEY_DEAD_MARKERS):
            raise PXKeyDead(f"PX key/subscription is dead: {g.get('cookie')}")
        proxy = config.next_proxy()  # fresh proxy for next attempt
        attempt += 1
    else:
        raise RuntimeError(last_err)

    _remember_gen(proxy, g)
    return _session_from_gen(proxy, g)


def _session_from_gen(proxy, g, fresh=True):
    """Build a fresh TLS session + warmed jar on top of an EXISTING PX solve.

    Split out of _bootstrap_session so a reused solve takes exactly the same
    path as a fresh one. The TLS session is deliberately new per account: it
    is free (local binary) and it keeps each account's identity cookies
    isolated, which is the job careers_signup does with _reset_identity.

    `fresh` says this gen was minted just now (vs pulled from the reuse cache),
    which is when the DOUBLE-INIT applies -- see below."""
    t_solve = time.time()   # ~ when gen() completed (it was the call right before this)
    ua = g.get("UserAgent") or FALLBACK_UA
    # Match the JA3 fingerprint to the ACTUAL browser+version this gen()
    # call returned (see walmart.tls_profile_for_ua) instead of the static
    # config.TLS_PROFILE default -- confirmed live: Parallax returns a real
    # mix of Chrome/Edge versions, so the old hardcoded profile was wrong on
    # nearly every request. Falls back if the guessed profile isn't shipped.
    profile = walmart.tls_profile_for_ua(ua)
    # OPTIONAL mobile fp for the verify path (settings: verify_mobile_fp).
    # careers_signup already does this for the gen path, with the note: "Our
    # proxies are mobile IPs but we were sending a desktop UA/JA3 -> mismatch
    # -> block." The verify path never got that fix -- it runs whatever DESKTOP
    # UA Parallax hands back over the same mobile IPs. Off by default; flip it
    # per instance so the change can be A/B'd rather than assumed.
    _mob = None
    if config.load_settings().get("verify_mobile_fp", False):
        try:
            import careers_signup as _cs
            _mob = _cs._next_fp()   # deck, not random.choice: see careers_signup._next_fp
            profile, ua = _mob[0], _mob[1]
        except Exception:
            _mob = None
    try:
        sid = tlsclient.init_session(proxy, profile=profile, follow_redirects=False)
    except tlsclient.TLSError:
        sid = tlsclient.init_session(proxy, profile=config.TLS_PROFILE, follow_redirects=False)
    jar = walmart.Jar()
    for k, v in pxclient.px_cookies_from(g).items():
        jar.set(k, v)
    sess = walmart.WalmartSession(sid, ua, jar, verbose=False)
    sess.px_gen_data = g.get("data", "")  # needed by holdcaptcha on refresh (Parallax rejects empty data)
    if g.get("secHeader"):
        sess.sec_ua = g["secHeader"]
    if _mob:
        # keep JA3 + UA + client hints + platform from ONE tuple, or the
        # fingerprint is internally inconsistent (a chrome_120 JA3 sending
        # v="131" hints is a stronger tell than a plain desktop fp).
        sess.sec_ua = _mob[2]
        sess.platform = _mob[3]
    verifier, challenge = pkce.new_pkce()
    jar.set("walmart-identity-web-code-verifier", verifier)
    s = config.load_settings()
    # visit_homepage is a 66 KB GET of walmart.com/. harvest_visitor_cookies()
    # (a small GraphQL call right after) sets the SAME device cookies (vtc,
    # bstc, xpa, ...) and the code's own note says the graphql path "breaks
    # through" where the homepage gets Akamai-gated -- so the homepage GET is
    # the expensive, usually-redundant half of the warm-up. It is fetched on
    # EVERY bootstrap AND every PX-block rebuild, so at high block rates it
    # dominates proxy-bandwidth burn (measured 2026-08-29: ~7 GB in ~40 min,
    # ~157 KB/bootstrap of page GETs). Gate it so we can drop it and rely on
    # harvest. Default True keeps the old behaviour until proven safe.
    if s.get("warmup_visit_homepage", True):
        sess.visit_homepage()
    sess.harvest_visitor_cookies()

    # DOUBLE-INIT: proactively upgrade the raw gen cookie to a holdcaptcha-
    # VALIDATED one before login -- Refract's second "Initializing" phase.
    # Parallax registers the gen solve server-side ASYNCHRONOUSLY, so a
    # holdcaptcha chained onto fresh `data` too soon returns NaN. Measured
    # 2026-08-27, interleaved: gen->hc immediately = 0/6 valid, gen->wait 8s
    # ->hc = 4/8 valid. Pace to holdcaptcha_pace_sec then hold. Only on a FRESH
    # gen (a reused solve is already long-registered and its data may be stale).
    pace = s.get("holdcaptcha_pace_sec", 8)
    # TEMP: report WHICH condition blocks the double-init. Static reading of
    # this gate has been wrong twice; let it say so itself.
    try:
        print(f"  [double-init/gate] fresh={fresh} flag={s.get('double_init_holdcaptcha', True)} "
              f"pace={pace!r} px_gen_data={'yes' if sess.px_gen_data else 'EMPTY'}", flush=True)
    except Exception:
        pass
    if fresh and s.get("double_init_holdcaptcha", True) and pace and sess.px_gen_data:
        remain = pace - (time.time() - t_solve)
        if remain > 0:
            time.sleep(remain)
        try:
            st, hc = pxclient.holdcaptcha(proxy, sess.px_gen_data)
            if not hc.get("error"):
                if hc.get("data"):
                    sess.px_gen_data = hc["data"]
                for k, v in pxclient.px_cookies_from(hc).items():
                    if v:
                        sess.jar.set(k, v)
                print("  [double-init/login] holdcaptcha upgraded the gen cookie", flush=True)
            else:
                print(f"  [double-init/login] FAILED ({str(hc.get('cookie'))[:20]!r}) -- raw gen stands", flush=True)
        except Exception as _die:
            print(f"  [double-init/login] err {type(_die).__name__} -- raw gen stands", flush=True)
            pass  # double-init is best-effort; the raw gen cookie still stands
    return sess, g, challenge, proxy


# =====================================================================
# MODE 1: soft check — does this account have a phone on file or not?
# GetLoginOptions alone reveals loginPhoneLastFour, no OTP/login needed.
# =====================================================================
def check_account(login_id, proxy, on_phase=None):
    t0 = time.time()
    result = {"login_id": login_id, "has_phone": None, "phone_last4": None,
             "error": None, "elapsed": None}
    sid = None
    try:
        if on_phase: on_phase("checking")
        sess, g, challenge, proxy = _bootstrap_session(proxy)
        sid = sess.sid
        sess.prime_login_page(login_id)

        # Settings-driven, mirroring GenerateOtp's proven depth-4 ladder --
        # GetLoginOptions is historically the single hardest-blocked call in
        # the whole flow (measured 2026-08-30: 100% blocked on screened
        # sessions), and check_account's call to it was still hardcoded on
        # _with_px_retry's bare default (2) with no way to tune it separately,
        # unlike every other call site fixed today.
        _glo_depth = config.load_settings().get("px_inplace_retries_glo_check", 4)
        r = _with_px_retry(sess, proxy, lambda: sess.get_login_options(login_id, challenge),
                            max_retries=_glo_depth, label="glo_main")
        try:
            _body = str(r.get("body") or "")[:250]
            print(f"  [glo-check RAW] status={r.get('status')!r} "
                  f"is_px_block={sess.is_px_block(r)} body={_body!r}", flush=True)
        except Exception:
            pass
        if sess.is_px_block(r):
            result["error"] = "PX block on GetLoginOptions (persisted after retry)"
            return result
        d = json.loads(r["body"])["data"]["getLoginOptions"]
        errs = d.get("errors") or []
        lo = d.get("loginOptions") or {}
        if errs and not lo:
            result["error"] = f"GetLoginOptions errors: {errs}"
            return result
        last4 = lo.get("loginPhoneLastFour")
        result["has_phone"] = bool(last4)
        result["phone_last4"] = last4
        return result
    except PXKeyDead:
        raise  # propagate — caller should abort the whole batch, not just this account
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {e}"
        return result
    finally:
        result["elapsed"] = round(time.time() - t0, 1)
        if sid:
            tlsclient.free_session(sid)


# =====================================================================
# MODE 2: full verify — login, elevate if needed, rent+verify phone.
#
# Split into two independently-scheduled stages so a stock-out/rate-limit
# on the rent step never blocks a whole worker thread (previously an
# 8-9 MINUTE cancel-rate 429 tied up an entire login-pool slot doing
# nothing but sleeping):
#   login_and_prepare() -- bootstrap/OTP-login/reset-if-needed/elevate.
#     Runs on the regular login worker pool. On success, hands the LIVE
#     session off to the sms_queue instead of continuing inline.
#   verify_phone_step() -- ONE rent attempt (+ generate/wait/commit if that
#     attempt got a number). Runs on the separate sms_queue worker pool.
#     Returns {"outcome": "retry", "retry_at": T} instead of sleeping when
#     rent fails, so the queue reschedules it and the worker thread is
#     immediately free for other accounts.
# =====================================================================
# SESSION REUSE (gen -> verify one-shot): an account that was just created via
# careers signup carries an authenticated `_auth` cookie. Hitting GetLoginOptions
# on that SAME session (www.walmart.com client = WM_CLIENT_ID) returns an authCode
# DIRECTLY -- no email OTP, no password, no fresh PX. Confirmed from a live
# www.walmart.com auto-sign-in capture: SignUp sets `_auth`, GetLoginOptions hands
# back a fresh authCode, verifyToken exchanges it for the account session, then
# getPhoneInfo/phone-add proceed. This skips the entire re-login the two-phase
# flow otherwise pays (an AYCD code + a second PX solve + the OTP wait).
# =====================================================================
def login_reuse(sess, login_id, proxy, on_phase=None, on_log=None):
    """Bring an already-authenticated (just-signed-up) session to the
    phone-add-ready state without re-logging-in. Returns the same shape as
    login_and_prepare's success/skip: {ok, sess, proxy, has_existing,
    phone_last4, g, already_verified?}. On any sign the session is NOT actually
    authenticated (no authCode), returns {ok:False, reuse_failed:True} so the
    caller can fall back to a full login_and_prepare."""
    s = config.load_settings()
    result = {"login_id": login_id, "ok": False, "error": None, "sess": sess,
              "proxy": proxy, "has_existing": None, "phone_last4": None,
              "new_password": None, "px_blocked": False,
              "g": {"data": getattr(sess, "px_gen_data", "") or ""}}
    try:
        if on_phase: on_phase("reusing_session")
        # Fresh PKCE for the www client on the reused jar (GetLoginOptions binds
        # the returned authCode to this verifier, which exchange_token replays).
        verifier, challenge = pkce.new_pkce()
        sess.jar.set("walmart-identity-web-code-verifier", verifier)
        sess.prime_login_page(login_id)

        r = _with_px_retry(sess, proxy, lambda: sess.get_login_options(login_id, challenge), label="glo_reuse")
        if sess.is_px_block(r):
            result["error"] = "PX block on GetLoginOptions (reuse)"
            result["px_blocked"] = True
            return result
        glo = json.loads(r["body"])["data"]["getLoginOptions"]
        # already-has-phone shortcut (same as the full path's early check)
        _last4 = (glo.get("loginOptions") or {}).get("loginPhoneLastFour")
        _ac = glo.get("authCode")
        auth_code = (_ac.get("authCode") if isinstance(_ac, dict) else _ac) or None
        if not auth_code:
            # Session did not carry a usable auth -> let the caller do a full login.
            result["error"] = "reuse: GetLoginOptions returned no authCode"
            result["reuse_failed"] = True
            return result
        if on_log:
            on_log(f"{login_id}: reusing gen session -- authCode from GetLoginOptions, "
                   f"no re-login")

        sess.exchange_token(auth_code)          # www.walmart.com verifyToken
        if not sess.jar.has("auth"):
            result["error"] = "reuse: verifyToken did not set session cookies"
            result["reuse_failed"] = True
            return result

        r = _with_px_retry(sess, proxy, lambda: sess.get_phone_info(), label="getphoneinfo_reuse")
        if sess.is_px_block(r):
            result["error"] = "PX block on getPhoneInfo (reuse)"
            result["px_blocked"] = True
            return result
        pi = json.loads(r["body"])["data"]["getPhoneInfo"]["phoneInfo"]
        result["has_existing"] = bool(pi.get("phoneLastFour"))
        result["phone_last4"] = pi.get("phoneLastFour") or _last4
        result["ok"] = True
        if result["has_existing"] and s.get("skip_accounts_with_phone", True):
            result["already_verified"] = True
        return result
    except Exception as e:
        result["error"] = f"reuse: {type(e).__name__}: {e}"
        result["reuse_failed"] = True
        return result


def login_and_prepare(login_id, password, proxy, imap_pool, on_phase=None, on_log=None,
                       max_rebuilds=None):
    """Log in, rebuilding on a FRESH PROXY if PX blocks, and reusing the email
    OTP code across rebuilds.

    Why the rebuild loop exists: _with_px_retry re-mints cookies on the SAME
    proxy, and _refresh_px even falls back to a full fresh gen() -- yet the
    block still "persisted after retry" on 3 of 4 accounts measured
    2026-08-11. A new cookie for an IP that PX has already flagged cannot
    help; only a different IP can. Every one of those failures had already
    spent a gen, an AYCD code and a ~90s wait, then threw the account away.

    Reusing `code` is what makes the retry cheap. Walmart's emailed OTP stays
    valid for ~10 minutes (careers_otp_timeout_sec is 300 for the same
    reason), so a rebuild must NOT call generate_email_otp again: that would
    burn a second AYCD code from the resource with the tightest ceiling we
    have, and invalidate the code already in hand."""
    s = config.load_settings()
    if max_rebuilds is None:
        # 12 to match careers_signup._MAX_SCREEN_DRAWS. Each draw costs ONE
        # gen unit (no holdcaptcha), so the expected spend is 1/clean_rate --
        # about 2-4 units per account, which is the signup path's measured
        # figure. Hitting the cap means PX has broadly escalated rather than
        # that this account is bad.
        max_rebuilds = s.get("login_max_rebuilds", 12)
    t0 = time.time()
    last = None
    for attempt in range(max_rebuilds + 1):
        # Carry a code we ALREADY paid for into the retry. This is what the
        # docstring above promises and what was never wired: cached_code was
        # hardcoded None, so every rebuild re-ran generate_email_otp and burned
        # another AYCD code. Measured 2026-09-14: 13 of 46 accounts died at the
        # post-OTP cap purely because of this.
        _carry = last.get("otp_code") if last else None
        _rcarry = last.get("reset_code") if last else None
        last = _login_attempt(login_id, password, proxy, imap_pool, _carry,
                              s, on_phase=on_phase, on_log=on_log,
                              can_rebuild=(attempt < max_rebuilds),
                              cached_reset_code=_rcarry)
        if last.get("ok"):
            last["elapsed"] = round(time.time() - t0, 1)
            last["rebuilds"] = attempt
            return last
        if not last.get("px_blocked") or attempt >= max_rebuilds:
            break
        # A rebuild BEFORE the OTP was sent is cheap: one proxy draw, ~4s and
        # 1 PX unit, which is what the 12-draw allowance is sized for. A
        # rebuild AFTER it is a completely different price -- a full re-login,
        # meaning another AYCD code and another wait of up to
        # imap_wait_timeout_sec. At 12 draws that is up to 12 codes and ~36
        # minutes on ONE account; observed live 2026-08-11 as a hunt that
        # stalled for 25 minutes while PX crawled 724 -> 1062.
        if last.get("otp_code") and attempt + 1 >= s.get("login_max_rebuilds_post_otp", 2):
            last["error"] = (f"{last.get('error')} (stopping: {attempt + 1} rebuilds "
                             f"after the OTP was already sent)")
            break
        # Whether a block actually BURNS the solve is not obvious, and
        # assuming it does is expensive. otp_required looked IP-bound and
        # turned out to be session-bound (a fresh login on the SAME proxy and
        # SAME solve cleared it), so "blocked => discard the solve" may be
        # throwing away good solves on every SignInWithOTP block -- the most
        # common block we see. px_drop_solve_on_block=False keeps the solve
        # for the NEXT account and only this attempt moves to a new IP.
        if s.get("px_drop_solve_on_block", True):
            drop_cached_gen()            # treat the solve as burned
        proxy = config.next_proxy()      # a DIFFERENT IP for THIS attempt
        if on_log:
            on_log(f"{login_id}: {last.get('error')} -- rebuilding on a fresh proxy "
                   f"({attempt + 1}/{max_rebuilds})")
    last["elapsed"] = round(time.time() - t0, 1)
    last["rebuilds"] = attempt
    return last


def _login_attempt(login_id, password, proxy, imap_pool, cached_code, s,
                    on_phase=None, on_log=None, can_rebuild=False,
                    cached_reset_code=None):
    """ONE login attempt on ONE proxy. Returns the usual result dict plus
    `px_blocked` (is this worth retrying on a different IP?) and `otp_code`
    (so the caller can carry a code it already paid for into the next try).

    can_rebuild says a fresh-proxy attempt will follow if this one blocks, in
    which case we do NOT pay to re-mint a cookie for an IP that PX has already
    rejected -- we just take a different IP.

    This mirrors what the signup path settled on after measuring it (see
    careers_signup._HOLDCAPTCHA_SCREEN / _MAX_SCREEN_DRAWS): re-minting on a
    bad IP is the expensive road, drawing a new one is the cheap road, and the
    draw allowance has to be generous enough to actually find a clean IP --
    12, not 3. On the NexaProxies pool it measured 4.06 px/account at 53%
    success without screening vs 13.00 at 27% with it.

    Getting this wrong in BOTH directions has already cost a run each:
      * budget 0 with only 3 draws  -> 31% success, 10.2 px/account (too few
        draws; a third of accounts ran out of attempts while still on dirty IPs)
      * budget 2 on every attempt   -> ~12 px/account (paying to re-mint
        cookies for IPs that were never going to work)
    The fix is a 0 budget WITH a 12-draw allowance, not one or the other."""
    # Even when a rebuild is available, give pre-OTP blocks ONE in-place
    # recovery first. Measured 2026-08-27: when /holdcaptcha is healthy it
    # clears a GetLoginOptions block on the FIRST refresh (2/2 recovered@1),
    # which is far cheaper than a full rebuild (new gen + homepage warm-up).
    # _refresh_px falls back to a fresh gen when holdcaptcha is NaN, so this
    # costs at most one PX unit before the rebuild loop takes over. Was 0,
    # which skipped the cheap recovery and jumped straight to rebuild.
    px_retries = (s.get("px_inplace_retries_rebuildable", 1) if can_rebuild
                  else s.get("px_inplace_retries_final", 2))
    result = {"login_id": login_id, "ok": False, "error": None, "elapsed": None,
             "has_existing": None, "new_password": None, "px_blocked": False,
             # NOT cached_code. Seeding otp_code here meant that an attempt
             # which carried a code and then died BEFORE the pop at the
             # signInWithOTP parse (a PX block at GenerateOtp, SignInWithOTP,
             # anywhere early) handed that SPENT code straight back to
             # _carry = last.get("otp_code") for the next rebuild to re-submit.
             # Measured 2026-09-14: 79/95 carriers hit BAD_REQUEST vs 0/269
             # non-carriers (p=0.0000) -- the same signature as the original
             # carry bug, surviving my first fix because that fix only covered
             # the path that reaches the parse. A code is re-carried ONLY by
             # being re-set at line ~1088 after it is freshly fetched.
             "otp_code": None, "reset_code": cached_reset_code}
    sid = None
    t0 = time.time()
    try:
        if on_phase: on_phase("bootstrapping")
        sess, g, challenge, proxy = _bootstrap_session(proxy)
        sid = sess.sid
        sess.prime_login_page(login_id)

        # Harvest the Akamai Bot Manager + location cookies (bm_sv/_pxhd/ACID etc)
        # BEFORE the login sequence. signInV2 (the password step-up) is gated by
        # Akamai BM on top of PerimeterX; Parallax only solves PX, so without
        # these the browser's 40-cookie signInV2 request degrades to ~15 and gets
        # 412'd. Measured 2026-09-14: signInV2 blocked 62% (nexa) to 100%
        # (masterISP), and the verify flow NEVER called this harvest -- only
        # careers-create did (careers_signup.py:1561). One 81-byte GET on the
        # same session, zero Parallax cost.
        if s.get("harvest_akamai_cookies", True):
            try:
                sess.harvest_location_cookies()
            except Exception:
                pass  # best-effort, same as careers

        if on_phase: on_phase("logging_in")
        # SKIP-GETLOGINOPTIONS (measured 2026-08-30): GetLoginOptions is PX-walled
        # 100% (12/12 blocked on screened sessions of every fp/IP), while the very
        # next step, GenerateOtp(email), passes 0% on the SAME sessions. It is an
        # authenticated account-recon call PX flags unconditionally. Skipping it
        # removes the dominant block + all its refresh-retries; its only unique
        # output is the EARLY already-has-phone exit, which the post-login
        # getPhoneInfo check re-derives anyway (just after login instead of before).
        if not s.get("skip_getloginoptions", False):
            r = _with_px_retry(sess, proxy, lambda: sess.get_login_options(login_id, challenge),
                                max_retries=px_retries, label="glo_login")
            if sess.is_px_block(r):
                result["error"] = "PX block on GetLoginOptions (persisted after retry)"
                result["px_blocked"] = True
                return result
            try:
                _lo = (json.loads(r["body"]).get("data", {}) or {}).get("getLoginOptions", {}) or {}
                _early_last4 = (_lo.get("loginOptions") or {}).get("loginPhoneLastFour")
            except Exception:
                _early_last4 = None
            if _early_last4 and s.get("skip_accounts_with_phone", True):
                result["ok"] = True
                result["has_existing"] = True
                result["phone_last4"] = _early_last4
                result["already_verified"] = True   # caller routes this to alreadyVerified.txt
                if on_log:
                    on_log(f"{login_id}: already has a phone (last4={_early_last4}) "
                           f"-- skipping login/verify")
                return result

        # ALWAYS request a fresh OTP for this session. An earlier version
        # carried the previous attempt's code across a rebuild to avoid
        # spending a second AYCD code -- that cannot work: _bootstrap_session
        # mints a NEW pkce verifier/challenge every time, and both
        # generate_email_otp and signin_with_otp send that challenge in
        # ssoOptions. Submitting a code issued under the old challenge gets
        # BAD_REQUEST "something went wrong with your request" -- measured
        # 2026-08-11 as 12 of 24 accounts, the single largest failure class,
        # and it looked like Walmart rejecting good codes.
        t_anchor = time.time() - 5
        # Arm the mail task BEFORE the OTP is sent, the way careers_signup does
        # around SignUp(1). Otherwise the task is only created on the first
        # poll AFTER GenerateOtp has returned, leaving a window in which
        # Walmart has already sent the code and nothing is watching -- which
        # falls back on AYCD's history search.
        # PREARM DISABLED 2026-08-11 pending re-test -- it was landed in the
        # same change as the shared-group experiment that dropped success to
        # 3%, so it is not yet cleared of blame. Re-enable only after the AYCD
        # path is measured healthy again.
        if cached_code:
            # Reuse the code from a previous attempt: Walmart's emailed OTP is
            # valid ~10 min, so a fresh-IP retry must NOT re-request it. Skips
            # one PX-gated call AND the email wait.
            code = cached_code
            if on_log:
                on_log(f"{login_id}: [otp-reuse] carrying the code from the previous attempt")
        else:
            r = _with_px_retry(sess, proxy, lambda: sess.generate_email_otp(login_id, challenge),
                                max_retries=px_retries, label="generateotp_email")
            if sess.is_px_block(r):
                result["error"] = "PX block on GenerateOtp(email) (persisted after retry)"
                result["px_blocked"] = True
                return result

            if on_phase: on_phase("waiting_email")
            code = imap_pool.wait_for_code(login_id, t_anchor, s["imap_wait_timeout_sec"])
        if not code:
            # Not a PX problem -- a rebuild would just re-send and wait again
            # on the resource that is already our tightest ceiling.
            #
            # But "no email OTP" is AMBIGUOUS and has burned us: it is emitted
            # when the mailbox genuinely is not receiving, when the AYCD key is
            # 401, AND when the account simply DOES NOT EXIST (Walmart cannot
            # send a code for an account it has no record of). Measured
            # 2026-09-03: nikopoll1000's last account spent 9 of its 25 attempts
            # on "no email OTP" while GetLoginOptions said signInPreference=
            # CREATE -- it had never been created, so no code was ever coming.
            # Ask Walmart which it is, and if the account is missing say so
            # plainly and record it for the gen queue instead of retrying
            # verification forever.
            try:
                _opts = _account_state(sess, proxy, login_id, challenge)
            except Exception:
                _opts = None
            if _opts is not None and _opts.get("signInPreference") == "CREATE":
                result["error"] = ("ACCOUNT_DOES_NOT_EXIST -- Walmart reports "
                                   "signInPreference=CREATE, so no OTP can ever "
                                   "arrive. Needs GEN, not verify.")
                result["needs_gen"] = True
                try:
                    with open("_needs_gen.txt", "a", encoding="utf-8") as _f:
                        _f.write(login_id + chr(10))
                except Exception:
                    pass
                return result
            result["error"] = "no email OTP arrived in time"
            return result
        result["otp_code"] = code

        if on_phase: on_phase("logging_in")
        # The session has just sat idle for the whole email wait, which is
        # where PX escalates: measured on a live 200-worker run, 199 of 219
        # blocks landed HERE and only 1 on GetLoginOptions. Refresh the
        # cookies proactively rather than waiting to be blocked -- one
        # holdcaptcha unit, against a rebuild that now costs a gen AND a
        # second AYCD code AND a full re-login.
        _refresh_px(sess, proxy, gen_data_fallback=g.get("data", ""))

        # Past this point a rebuild is expensive in the currency we are
        # shortest of (AYCD codes), so ALWAYS spend the cheap in-place retries
        # here even when a rebuild is available -- the opposite of the
        # pre-email stages, where drawing a new IP is the cheap option.
        r = _with_px_retry(sess, proxy, lambda: sess.signin_with_otp(login_id, code, challenge),
                            max_retries=2, label="signinwithotp")
        # The code is SPENT the instant signInWithOTP is submitted -- drop it NOW,
        # BEFORE the px_block check. A 412/blocked RESPONSE does NOT mean the
        # request failed to reach Walmart: measured 2026-09-14, a signInWithOTP
        # 412 followed by carrying the code resubmitted a code Walmart had already
        # consumed and produced BAD_REQUEST (authCode=null on HTTP 200) in 3/4
        # carriers. My first fix popped only after a successful parse, so the
        # px_block return below still carried a spent code. A rebuild simply
        # re-requests a fresh code (one GenerateOtp) -- far cheaper than a
        # guaranteed BAD_REQUEST death. Carrying is only ever safe BEFORE
        # submission, and there is no rebuild path between the fetch and here,
        # so this makes the email-OTP carry correctly inert.
        result.pop("otp_code", None)
        try:
            _b2 = str(r.get("body") or "")
            if on_log:
                on_log(f"{login_id}: SIGNINOTP RAW status={r.get('status')!r} body={_b2[:300]!r}")
        except Exception:
            pass
        if sess.is_px_block(r):
            result["error"] = "PX block on SignInWithOTP (persisted after retry)"
            result["px_blocked"] = True
            return result
        data = json.loads(r["body"])["data"]["signInWithOTP"]
        auth_code = (data.get("authCode") or {}).get("authCode")
        errs = data.get("errors") or []

        if not auth_code and any(e.get("code") == "STEP_UP_REQUIRED" for e in errs):
            if on_phase: on_phase("step_up")
            # Same ladder depth GenerateOtp gets. Previously signInV2 got ONE
            # holdcaptcha against GenerateOtp's four, so deep-laddering the
            # earlier step just relocated every failure here (435 vs 25 blocks,
            # 2026-09-14). Parallax's docs say to chain holdcaptcha and reuse
            # until blocked -- that has to apply to every PX-gated call, not one.
            r, auth_code = sess.signin_v2_with_retry(login_id, password, challenge,
                                                      proxy=proxy, gen_data=g.get("data"),
                                                      max_hc=s.get("px_inplace_retries_signinv2", 4))
            if not auth_code:
                # A PX block here is NOT a credentials problem, and the
                # password-reset ladder below cannot fix it -- that ladder is
                # itself four more PX-gated calls plus an AYCD code, all on the
                # IP that just got blocked. Measured 2026-08-11: 6 accounts
                # took this path with a raw /blocked body and every reset also
                # failed. Bail to a fresh proxy instead; the rebuild loop keeps
                # the account alive without spending any of that.
                # TEMP DIAGNOSTIC: capture the RAW signInV2 payload before we
                # classify it. A wrong password can surface as a vague
                # STEP_UP_REQUIRED (see the note below), which is
                # indistinguishable from a block unless the body is inspected.
                try:
                    _b = str(r.get("body") or "")
                    _pxmark = ("412" if r.get("status") == 412 else
                               "appId" if "PXu6b0qd2S" in _b else
                               "/blocked" if '"redirectUrl"' in _b and "/blocked" in _b else
                               "NONE")
                    if on_log:
                        on_log(f"{login_id}: SIGNINV2 RAW status={r.get('status')!r} "
                               f"pxmarker={_pxmark} body={_b[:400]!r}")
                except Exception:
                    pass
                if sess.is_px_block(r):
                    result["error"] = "PX block on signInV2 (step-up)"
                    result["px_blocked"] = True
                    return result
                try:
                    d2 = json.loads(r["body"])["data"]["signInV2"]
                    errs2 = d2.get("errors") or []
                except Exception:
                    errs2 = None
                errs2_desc = errs2 if errs2 is not None else str(r.get("body"))[:200]

                # signin_v2_with_retry() already retried the SAME password a
                # few times (including a PX-cookie refresh) -- if it's STILL
                # failing here, fall back to the password-reset flow as a
                # last resort before giving up, regardless of which error code
                # comes back. This matters because Walmart doesn't reliably
                # label a real credentials problem: explicit USER_AUTH_FAIL/
                # PASSWORD_MISSING obviously mean the password is wrong, but
                # we've also seen signInV2 itself return a vague error CODED
                # "STEP_UP_REQUIRED" (not a real "step up again" -- see the
                # ambiguous-error note on signin_v2_with_retry) that turned
                # out to be exactly as unrecoverable by retrying. A successful
                # reset always yields a fresh authCode no matter which of
                # these it was, so there's no real cost to always trying it
                # here rather than guessing from the error code first.
                if on_phase: on_phase("resetting_password")
                if on_log: on_log(f"{login_id}: signInV2 failed ({errs2_desc}) -- attempting password reset")
                auth_code, new_password, _rcode = _attempt_password_reset(
                    sess, login_id, challenge, imap_pool, s, proxy, on_log=on_log,
                    cached_reset_code=cached_reset_code)
                if _rcode:
                    result["reset_code"] = _rcode
                if auth_code:
                    result["new_password"] = new_password
                else:
                    result["error"] = f"signInV2 failed ({errs2_desc}) and password reset also failed"
                    return result
        elif not auth_code:
            result["error"] = f"SignInWithOTP failed: {errs}"; return result

        sess.exchange_token(auth_code)
        if not sess.jar.has("auth"):
            # Measured 2026-08-11 at 200 workers: 3 accounts died here as hard
            # failures. The authCode was valid (SignInWithOTP had just issued
            # it) -- the token exchange itself is what didn't stick, which is a
            # session/IP-level problem, not a bad account. Retry on a fresh
            # proxy instead of burning one of the account's 3 strikes.
            result["error"] = "verifyToken did not set session cookies"
            result["px_blocked"] = True
            return result

        r = _with_px_retry(sess, proxy, lambda: sess.get_phone_info(), label="getphoneinfo")
        if sess.is_px_block(r):
            result["error"] = "PX block on getPhoneInfo (persisted after retry)"; return result
        pi = json.loads(r["body"])["data"]["getPhoneInfo"]["phoneInfo"]
        has_existing = bool(pi.get("phoneLastFour"))
        result["has_existing"] = has_existing
        result["phone_last4"] = pi.get("phoneLastFour")

        if has_existing and s.get("skip_accounts_with_phone", True):
            # This account already has a phone Walmart accepts. Replacing it
            # would spend a rent and a number to end up where we already are,
            # so stop here and let the caller file it under alreadyVerified.
            # Returning ok=True with has_existing set (and NOT elevating) also
            # skips the whole step-up ladder, which is several PX-gated calls.
            result["ok"] = True
            result["already_verified"] = True
            result["sess"] = sess
            result["proxy"] = proxy
            result["g"] = g
            return result

        if has_existing:
            if on_phase: on_phase("elevating")
            elevated = sess.elevate_session_for_phone_modify(password)
            if not elevated:
                result["error"] = "could not elevate session for MODIFY"; return result

        result["ok"] = True
        result["sess"] = sess
        result["proxy"] = proxy
        result["g"] = g
        return result

    except PXKeyDead:
        raise  # propagate — caller should abort the whole batch, not just this account
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {e}"
        # A transport-level failure is not a verdict on the account. Measured
        # 2026-08-11: a bare "TLSError: /forward HTTP 500" from the local
        # tls-client binary threw away an otherwise fine account. Mark it
        # retryable so the caller rebuilds instead of giving up -- these cost
        # nothing but a gen and are frequently just a blip.
        if isinstance(e, (tlsclient.TLSError, ConnectionError, TimeoutError)):
            result["px_blocked"] = True     # "worth another proxy", not literally PX
            result["transient"] = True
        return result
    finally:
        result["elapsed"] = round(time.time() - t0, 1)
        if sid and not result["ok"]:
            tlsclient.free_session(sid)  # only free on failure -- success passes ownership on


def verify_phone_step(sess, login_id, proxy, has_existing, password, g, service, on_phase=None, on_log=None):
    """ONE rent attempt (+ generate/wait/commit if it got a number). Never
    sleeps to wait out a stock-out/rate-limit -- returns
    {"outcome": "retry", "retry_at": T} instead so the sms_queue can
    reschedule this account and free the worker thread immediately. This is
    what used to be verify_account's inline 'infinite retry cycle' while
    loop; the looping now happens externally via the queue."""
    s = config.load_settings()

    def _log(msg):
        if on_log: on_log(f"{login_id}: {msg}")

    try:
        if on_phase: on_phase("renting_number")
        phone, rental_minutes, retry_at, meta = _try_rent_number_once(service, on_log=_log)
        country_code, iso_country = meta
        if not phone:
            # No number was issued, so nothing was spent -- this retry must NOT
            # count against the per-account rent budget.
            return {"outcome": "retry", "retry_at": retry_at, "rented": False,
                    "reason": "no_stock"}

        # NOTE: do NOT add a proactive PX refresh here. It was tried
        # 2026-08-11 on the theory that this stage was where the PX went, and
        # a per-stage thread-local measurement disproved it outright:
        #     login stage  2.0 -> 12.7 units/account (and climbing within a run)
        #     SMS stage    1.0 units/account, flat
        # The SMS stage is already cheap; the entire cost is proxy draws during
        # login. The proactive refresh just added ~1 unit/account for nothing.
        r = sess.generate_phone_otp(phone, has_existing, country_code, iso_country)
        if sess.is_px_block(r) and s.get("px_holdcaptcha_on_block"):
            _refresh_px(sess, proxy, gen_data_fallback=g.get("data", ""))
            r = sess.generate_phone_otp(phone, has_existing, country_code, iso_country)
        go = json.loads(r["body"])["data"]["generateOTP"]
        if go.get("errors"):
            codes = [e.get("code") for e in go["errors"]]
            msgs = " ".join(str(e.get("message", "")) for e in go["errors"]).lower()
            sms_provider.cancel_sms(phone)
            # "otp is required" is a property of the ACCOUNT/session, not of the
            # number: measured 2026-08-10, one account rejected 11 different
            # numbers from four provinces in 55s, each one a real charge. Renting
            # again cannot help, so stop instead of looping.
            if "otp is required" in msgs:
                # RECOVERABLE -- it is bound to the authenticated SESSION, and
                # only a fresh login clears it. Isolated 2026-08-11 across
                # three stages on the same victim sessions:
                #     new number                       -> fail (3/3)
                #     PX cookie refresh                -> fail (3/3)
                #     new PX solve, SAME ip            -> fail (3/3)
                #     new PX solve, NEW ip             -> fail (2/2)  <- not the IP
                #     fresh login, SAME ip, SAME solve -> PASS (1/1)  <- this
                #     fresh login, new ip, new solve   -> PASS (4/4)
                # The earlier note here ("account-level, renting again cannot
                # help") was half right: it correctly ruled out the number,
                # then wrongly concluded the account was dead -- that
                # experiment only ever varied the number, never the session.
                # The account has ALREADY paid for an AYCD code and a login by
                # this point, so discarding it wastes that outright; one more
                # login recovers it.
                if not s.get("otp_required_relogin", True):
                    _log(f"{phone}: GenerateOtp {go['errors']} -- session-level (relogin disabled)")
                    return {"outcome": "failed", "reason": "otp_required",
                            "detail": str(go["errors"])[:200]}
                _log(f"{phone}: 'otp is required' -- session-level, needs a fresh login")
                return {"outcome": "relogin", "reason": "otp_required",
                        "detail": str(go["errors"])[:200]}
            _log(f"{phone}: GenerateOtp errors {go['errors']} — renting a new number")
            return {"outcome": "retry", "retry_at": time.time(), "rented": True,
                    "reason": f"generate_otp:{codes}"}

        if has_existing:
            sess.get_phone_info()

        if on_phase: on_phase("waiting_sms")
        sms_code = _wait_for_sms_code(phone, rental_minutes, s["sms_poll_interval_sec"],
                                       max_wait_sec=s.get("sms_wait_timeout_sec"))
        if not sms_code:
            _log(f"{phone}: expired with no code — renting a new number")
            sms_provider.cancel_sms(phone)
            return {"outcome": "retry", "retry_at": time.time(), "rented": True,
                    "reason": "no_sms"}

        if on_phase: on_phase("committing")
        ok, last4, commit_err = _commit_with_retry(
            sess, phone, sms_code, has_existing, proxy, g.get("data"),
            attempts=s["commit_retry_attempts"], delay=s["commit_retry_delay_sec"],
            country_code=country_code, iso_country=iso_country)
        if ok:
            # Close the activation out on the provider's side rather than
            # leaving it to time out. No-op for oh-my-otp, which has no such
            # concept; sms-online.pro wants an explicit status=6.
            try:
                sms_provider.finish(phone)
            except Exception:
                pass
            # Save the FULL number attached to the account, not just last4.
            # `phone` is the national number and `country_code` its dial code,
            # so the E.164 form Walmart stored is +<dial><national>.
            phone_full = f"+{country_code}{phone}" if phone else None
            return {"outcome": "success", "phone_last4": last4,
                    "phone_full": phone_full}

        _log(f"{phone}: commit failed after retries ({commit_err}) — renting a new number")
        sms_provider.cancel_sms(phone)
        return {"outcome": "retry", "retry_at": time.time(), "rented": True,
                "reason": "commit_failed"}

    except (PXKeyDead, SmsProviderDead):
        raise  # propagate — caller should abort the whole batch, not just this account
    except Exception as e:
        # An unexpected exception here shouldn't crash the sms_queue worker
        # thread or silently drop the account -- treat it as a transient
        # hiccup and let the queue retry shortly.
        #
        # BUT: a TLSError here is usually a DEAD PROXY (measured 2026-08-28 as
        # repeated 502 Bad Gateway on GenerateOtp). The session's proxy is
        # fixed at login, so retrying on the SAME session hits the SAME dead
        # proxy forever -- one account looped 144x and froze a whole shard.
        # After a few transient TLS errors, relogin so the account gets a FRESH
        # proxy instead of spinning on the broken one. PX cookies are IP-locked
        # so we can't just swap the proxy on the live session; a relogin is the
        # cheapest thing that actually moves it to a new IP.
        sess._sms_transient = getattr(sess, "_sms_transient", 0) + 1
        if isinstance(e, (tlsclient.TLSError, ConnectionError, TimeoutError)) and sess._sms_transient >= 4:
            # The session's proxy is dead and cannot be swapped (PX cookies are
            # IP-locked), so give up on this account rather than spin on the
            # broken proxy forever -- it lands in accounts_invalid.txt and is
            # recoverable in a later run on a fresh proxy. ("relogin" is NOT an
            # option here: run_verify's SMS worker doesn't handle that outcome.)
            _log(f"verify_phone_step: {sess._sms_transient}x transient proxy errors "
                 f"(dead proxy) — giving up so the shard isn't frozen")
            return {"outcome": "failed", "reason": f"dead_proxy_x{sess._sms_transient}",
                    "detail": f"{type(e).__name__}: {str(e)[:120]}"}
        _log(f"verify_phone_step error ({type(e).__name__}: {e}) — retrying shortly")
        return {"outcome": "retry", "retry_at": time.time() + 10, "rented": False,
                "reason": f"exception:{type(e).__name__}"}
