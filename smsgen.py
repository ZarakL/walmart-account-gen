"""SMS-route account generation: create the account WITH the phone inline on
identity.walmart.com (one SignUp), then satisfy whatever OTP factors Walmart
asks for (PHONE_OTP alone, or EMAIL_OTP then PHONE_OTP). Inkiru/velocity is
beaten the same way the smsless gen does it: FULL SESSION REBUILD (fresh
screened proxy + PX + number) on each FRAUD_RETRY_CODE.

Output: generatedSMS.txt  ->  email:password:last4
"""
import os
import json, time, sys, random, threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import config, walmart, careers_signup, sms_provider, pkce, hero, aycd_inbox
from urllib.parse import quote
import numberpool   # every hero rental goes through this one rate-limited rentier

Q_SIGNUP = open("signup_q.txt",encoding="utf-8").read().strip()

# Auxiliary page-load queries a REAL browser fires that we never did -- lifted
# verbatim from signupsms.har (a genuine desktop/wifi signup captured
# 2026-09-16). See _warmup/_page_url for why these matter.
Q_SHIPCOUNTRY  = open("q_shipcountry.txt",  encoding="utf-8").read().strip()
Q_SHIPCOUNTRY2 = open("q_shipcountry2.txt", encoding="utf-8").read().strip()
Q_SIGNUPMODULE = open("q_signupmodule.txt", encoding="utf-8").read().strip()

IDP = careers_signup.IDP_URL
SIGNUP_PAGE = ("https://identity.walmart.com"
               + (os.environ.get("WV_ACCOUNT_PATH") or "/en/account/")
               + "signup?client_id=" + config.WM_CLIENT_ID)
FRAUD = careers_signup.FRAUD_RETRY_CODES
OUT_FILE = os.environ.get("WV_OUT_FILE") or "generatedSMS.txt"
_out_lock = threading.Lock()
_stats = {"ok": 0, "fail": 0, "inkiru_giveup": 0, "no_sms": 0, "no_email": 0, "exists": 0,
          "no_number": 0}
_stats_lock = threading.Lock()


def _har_pace(lo, hi):
    """Sleep a human-plausible interval. The HAR's real gaps are 13s to
    GetLoginOptions and another 26s before SignUp; we were firing the whole
    chain in 1-3s."""
    time.sleep(random.uniform(lo, hi))


IDENTITY = "https://identity.walmart.com"
# CA tenant rejects a US residency with CREATE_ACCOUNT_FAILED ("failed to
# create the account in CA or iAM"). Env-overridable so US instances keep "US".
_RESIDENCY = os.environ.get("WV_RESIDENCY") or "CA"


def _page_url(stage, challenge):
    """The exact page URL the real SPA displays at each stage -- this is what
    goes into Referer and wm_page_url.

    Ground truth (signupsms.har, a REAL successful signup, 2026-09-16):
      /account/signup?scope=openid%20email%20offline_access
        &redirect_uri=https%3A%2F%2Fwww.walmart.com%2Faccount%2FverifyToken
        &client_id=5f3fb121-076a-45f6-9587-249f0bc160ff&tenant_id=elh9ie
        &code_challenge=<ch>&state=%2F

    We were sending a stub -- "identity.walmart.com/account/signup?client_id=X"
    -- with no scope/redirect_uri/tenant_id/code_challenge/state, identically on
    EVERY call regardless of stage. The real referer walks
    login -> signup -> phone-otp-choice/sign-up -> verifyyouraccount as the SPA
    routes; that walk is the "flow" signal.

    The client is the CONSUMER app (config.WM_*), matching the HAR field for
    field -- NOT the careers client. Verified: WM_CLIENT_ID, WM_CALLBACK,
    WM_SCOPE and WM_STATE all equal the HAR values exactly."""
    # CA serves these pages under /en/account/<stage>; US used /account/<stage>.
    _base = os.environ.get("WV_ACCOUNT_PATH") or "/en/account/"
    return (f"{IDENTITY}{_base}{stage}"
            f"?scope={quote(config.WM_SCOPE)}"
            f"&redirect_uri={quote(config.WM_CALLBACK, safe='')}"
            f"&client_id={config.WM_CLIENT_ID}"
            f"&tenant_id={careers_signup.CAREERS_TENANT}"
            f"&code_challenge={challenge}"
            f"&state={quote(walmart.current_state(), safe='')}")


def _warmup(sess, proxy, challenge):
    """Replay the real page-load graph before the first identity call.
    HAR order: login page GET -> ccm bootstrap -> shippingCountryList, then
    GetLoginOptions ~13s in. Auxiliaries are best-effort page furniture."""
    ua, sec_ua, platform = sess.ua, sess.sec_ua, sess.platform
    login_url = _page_url("login", challenge)
    if not config.load_settings().get("skip_login_page_gen", False):
        r = careers_signup._with_px_retry(sess, proxy, lambda: sess._fwd(
            login_url, "GET", careers_signup._nav_headers_login_page(ua, sec_ua, platform)))
        sess.log(f"  [login page] {r.get('status')}")
    if not config.load_settings().get("har_aux_calls", True):
        return
    try:
        sess._fwd(f"{IDENTITY}/orchestra/api/ccm/v3/bootstrap"
                  "?configNames=identity,pulse,shared,footer,account", "GET",
                  careers_signup._idp_post_headers(ua, sec_ua, platform, "bootstrap", "",
                                                   login_url, 0,
                                                   device_ref=careers_signup._device_ref(sess, login_url)))
    except Exception as _e:
        sess.log(f"  [aux] ccm bootstrap skipped: {type(_e).__name__}")
    try:
        careers_signup._with_px_retry(sess, proxy, lambda: _idp(
            sess, "shippingCountryList", "query shippingCountryList",
            Q_SHIPCOUNTRY, {}, page_url=login_url), max_retries=2)
    except Exception as _e:
        sess.log(f"  [aux] shippingCountryList skipped: {type(_e).__name__}")


def _signup_page_aux(sess, proxy, challenge):
    """What the app fires the instant it routes to /account/signup."""
    if not config.load_settings().get("har_aux_calls", True):
        return
    pu = _page_url("signup", challenge)
    for op, label, q, v in (
        ("getSignUpModule", "query getSignUpModule", Q_SIGNUPMODULE,
         {"pageType": "SignUpPage", "tenant": "WM_GLASS",
          # targeting embeds the CLIENT ID -- must be this tenant's, not the US one
          "tempo": {"targeting": "%7B%22identityClientTarget%22%3A%22"
                                 + config.WM_CLIENT_ID + "%22%7D"},
          "isCustomModuleEnabled": False}),
        ("shippingCountryListV2", "query shippingCountryListV2", Q_SHIPCOUNTRY2,
         {"input": {"includeRegions": True}}),
    ):
        try:
            careers_signup._with_px_retry(sess, proxy,
                lambda op=op, label=label, q=q, v=v: _idp(sess, op, label, q, v, page_url=pu),
                max_retries=2)
        except Exception as _e:
            sess.log(f"  [aux] {op} skipped: {type(_e).__name__}")


def _bump(k, n=1):
    with _stats_lock: _stats[k] += n


def _free(sess):
    """Release a session's slot in the tls-client binary.

    smsgen had NO free_session calls at all, while careers_signup frees on its
    own paths. Every session this module ever built leaked: create_one rebuilds
    up to 8x per email and each `continue` abandoned a live session, so the
    binary accumulated them across the whole run. Measured 2026-09-11:
    tls-client-win holding **15.3 GB**.

    tlsclient's atexit free_all_owned() is no safety net -- it only fires on a
    CLEAN interpreter exit, and a hard-killed instance (which is how the fleet
    gets restarted) releases nothing. So the frees have to be explicit, on
    every abandon path as well as the successful one.

    careers_signup._free_session tolerates None and swallows errors, so this is
    safe to call unconditionally.
    """
    careers_signup._free_session(sess)


def _release(phone):
    """Release a rented number, tolerating None.

    Only the TERMINAL exits call this. A fraud verdict rebuilds the SESSION and
    keeps the number -- see the rental block in create_one for why.
    """
    if not phone:
        return
    try:
        hero.cancel_sms(phone)
    except Exception:
        pass


# Phone currently rented by THIS thread's create_one, so the wrapper below can
# hand it back on any failure exit.
_cur_tl = threading.local()


def create_one(email, max_rebuilds=8, log=lambda m: None):
    """Wrapper that guarantees a rented number is released on failure.

    The real body is _create_one_inner. It has 16 `return None` exits and only
    a handful released the number -- verified against the pre-change file:
    1 released, 15 did not. A `no sms after 4 numbers` exit alone stranded up
    to FOUR numbers, each billed until it expired ~20 min later. That is a
    large part of both the held-balance pile and the rental pressure that
    suspended the hero account twice.

    Per-site fixes are not possible here: several exits are textually identical
    (`_bump("fail"); return None`), so they cannot be targeted individually.
    Wrapping also covers any exit added in future, which per-site edits would
    not. The SUCCESS path returns the saved line and KEEPS its number -- that
    number is the one attached to the created account.
    """
    _cur_tl.phone = None
    try:
        r = _create_one_inner(email, max_rebuilds=max_rebuilds, log=log)
        if r is None:
            _release(getattr(_cur_tl, "phone", None))
        return r
    except BaseException:
        _release(getattr(_cur_tl, "phone", None))
        raise
    finally:
        _cur_tl.phone = None

def _idp(sess, op, label, query, variables, page_url=None):
    page_url = page_url or SIGNUP_PAGE
    body = json.dumps({"query": query, "variables": variables})
    h = careers_signup._idp_post_headers(sess.ua, sess.sec_ua, sess.platform, op, label,
                                         page_url, len(body),
                                         device_ref=careers_signup._device_ref(sess, page_url))
    return sess._fwd(IDP, "POST", h, body=body)

_GEP_DISCLAIMER = (
    "By clicking Continue, you acknowledge you have read and agreed to our Terms of Use "
    "https://help.walmart.com/app/answers/detail/a_id/8 and Privacy Policy "
    "http://corporate.walmart.com/privacy-security/walmart-privacy-policy. Message and data "
    "rates may apply. View our Mobile Alerts Terms "
    "https://www.walmart.com/help/article/mobile-alerts-terms-of-use/499122d9bba94d08b50e8facf42fcc82.")
_GEP_MODULE_ID = "f3bb96c8-6c68-4a42-b00f-388409b42472"
_GEP_MODULE_VERSION = "22"


def _signup_input(email, password, first, last, phone, dial, iso, sso_fn, stepup=None):
    """Match signupsms.har field for field. Gaps found 2026-09-16 on stepUp:
    emailId missing; stepUpOptions carried only {otpOperation,otpCode} where the
    real one repeats phoneNumber + nonProfilePhoneNumber inside it;
    gepAdditionalInfo (consent text + CMS module id/version) missing entirely;
    countryCode is "+1" on SignUp(1)/GenerateOtp but a BARE "1" throughout the
    stepUp payload."""
    bare_dial = str(dial).lstrip("+")
    inp = {"loginId": email, "loginIdType": "EMAIL", "password": password,
           "firstName": first, "lastName": last, "rememberMe": True,
           "marketingEmailsAccepted": False,
           "ssoOptions": sso_fn()}
    # CA is SMSLESS on this client: the real capture sends NO phone fields.
    # Only include them when a number was actually rented (US path).
    if phone and (os.environ.get("WV_SMSLESS") or "1") != "1":
        inp["phoneNumber"] = phone
        inp["nonProfilePhoneNumber"] = {"number": phone, "countryCode": dial,
                                        "isoCountryCode": iso}
    if stepup:
        inp["nonProfilePhoneNumber"] = {"number": phone, "countryCode": bare_dial,
                                        "isoCountryCode": iso}
        inp["emailId"] = email
        su = dict(stepup)
        su.setdefault("phoneNumber", phone)
        su.setdefault("nonProfilePhoneNumber", {"number": phone, "countryCode": bare_dial,
                                                "isoCountryCode": iso})
        inp["stepUpOptions"] = su
        inp["gepAdditionalInfo"] = {"disclaimerText": _GEP_DISCLAIMER,
                                    "moduleId": _GEP_MODULE_ID,
                                    "moduleVersion": _GEP_MODULE_VERSION}
    return {"input": inp}


def _signup(sess, proxy, variables, page_url=None):
    """One SignUp mutation -> the signUp dict (auth/authCode/generateOtpResult/errors)."""
    r = careers_signup._with_px_retry(sess, proxy,
          lambda: _idp(sess, "SignUp", "mutation SignUp", Q_SIGNUP, variables,
                       page_url=page_url), max_retries=10)
    try:
        _parsed = (json.loads(r.get("body") or "{}").get("data") or {}).get("signUp") or {}
    except Exception as _pe:
        # A non-JSON body here is a PROXY-GATEWAY failure (e.g. bart's status=456
        # "Forbidden" garbage page), not a real Walmart verdict -- is_px_block()
        # doesn't recognize it so _with_px_retry passes it straight through.
        # Raising lets the caller's existing SignUp(1)-exception handler treat
        # it as a transient proxy hiccup (free session, rebuild on a fresh
        # proxy) instead of silently becoming a permanent "non-fraud UNKNOWN".
        print(f"  SIGNUP PARSE-EXC {type(_pe).__name__} status={r.get('status')!r} "
              f"body={str(r.get('body'))[:120]!r}", flush=True)
        raise RuntimeError(f"non-JSON SignUp response (proxy gateway error, status={r.get('status')!r})") from _pe
    if not _parsed:
        # TEMP DIAGNOSTIC: an empty dict is ambiguous -- it means EITHER a parse
        # failure OR a clean response whose data.signUp was null. The raw payload
        # is discarded either way, which makes "non-fraud UNKNOWN" unattributable.
        print(f"  SIGNUP RAW status={r.get('status')!r} len={len(str(r.get('body') or ''))} "
              f"body={str(r.get('body'))[:300]!r}", flush=True)
    return _parsed


def _signup_with_phone(sess, proxy, email, password, phone, dial, iso, sso_fn, first=None, last=None, page_url=None):
    # NEVER default to a real person's name. Both call sites pass
    # random_name() explicitly; this guard exists so a future caller cannot
    # silently create accounts under "Zarak Khan".
    if not first or not last:
        first, last = careers_signup.random_name()
    return _signup(sess, proxy, _signup_input(email, password, first, last, phone, dial, iso, sso_fn),
                   page_url=page_url)

def _gen_otp(sess, proxy, email, op, channel, phone=None, dial=None, iso=None, sso_fn=None, page_url=None):
    inp = {"loginId": email, "loginIdType": "EMAIL", "otpOperation": op,
           "otpChannel": channel, "ssoOptions": sso_fn()}
    if phone:
        inp["phoneNumber"] = phone
        inp["nonProfilePhoneNumber"] = {"number": phone, "countryCode": dial, "isoCountryCode": iso}
    r = careers_signup._with_px_retry(sess, proxy,
          lambda: _idp(sess, "GenerateOtp", "mutation GenerateOtp", walmart.Q_GENERATE_OTP,
                       {"input": inp}, page_url=page_url), max_retries=10)
    try: g = (json.loads(r.get("body") or "{}").get("data") or {}).get("generateOTP") or {}
    except Exception: g = {}
    if g.get("errors"): return None, g["errors"]
    return (g.get("otpResult") or {}).get("receiptId"), None

def _validate(sess, proxy, email, code, receipt, op, sso_fn):
    inp = {"loginId": email, "loginIdType": "EMAIL", "otpCode": code, "receiptId": receipt,
           "otpOperation": op, "ssoOptions": sso_fn()}
    r = careers_signup._with_px_retry(sess, proxy,
          lambda: _idp(sess, "validateOtp", "mutation validateOtp", walmart.Q_VALIDATE_OTP, {"input": inp}), max_retries=10)
    try: v = (json.loads(r.get("body") or "{}").get("data") or {}).get("validateOTP") or {}
    except Exception: v = {}
    return v

_SMS_WAIT = float(config.load_settings().get("sms_code_wait_sec", 30))
# Numbers to rotate through per account before giving up as no_sms. Each gets the
# full _SMS_WAIT listen window (28s), which covers the measured delivery envelope
# (p95 11s, max 16s). Trimmed 4->3: a code that was going to arrive still does;
# this only drops the lowest-probability 4th number, freeing rentier capacity
# (the real throughput choke) back to accounts that convert. Settings-tunable.
_SMS_NUM_RENTS = int(config.load_settings().get("sms_numbers_per_account", 3))


def _sms_code(phone, timeout=150):
    t0 = time.time()
    while time.time() - t0 < timeout:
        _s, c = sms_provider.sms_code(phone)
        code = c.get("code") if isinstance(c, dict) else (c if (c and str(c).isdigit()) else None)
        if code and str(code).isdigit():
            try:
                with _out_lock:
                    # phone included so the outcome can be joined back to the
                    # latency: without it we can measure HOW LONG a code took
                    # but not whether a slow code still converted, which is the
                    # question that actually decides the cutoff.
                    open("_otplatency.txt", "a", encoding="utf-8").write(
                        f"{time.time() - t0:.1f}|{phone}" + chr(10))
            except Exception:
                pass
            return str(code)
        time.sleep(5)
    return None

_USE_IMAP = None
def _email_via_imap():
    global _USE_IMAP
    if _USE_IMAP is None:
        try:
            import imap_pool
            _USE_IMAP = any(en for _, _, en in imap_pool.load_imap_accounts_all())
        except Exception:
            _USE_IMAP = False
    return _USE_IMAP

def _email_code(email, since, timeout=150):
    # IMAP if imap_accounts.txt is populated (e.g. sonthy catch-all), else AYCD.
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if _email_via_imap():
                import imap_otp
                code = imap_otp.get_code_any_inbox(to_alias=email, since_epoch=since, verbose=False)
            else:
                code = aycd_inbox.get_code(email, since_epoch=since, task_timeout=timeout, verbose=False)
            if code and str(code).isdigit():
                return str(code)
        except Exception:
            pass
        time.sleep(6)
    return None

_fp_log_lock = threading.Lock()


def _fplog(email, outcome, ua, proxy):
    """Per-email fingerprint->outcome join, for the pool-burn test.

    The run log records tls_profile/ua only on [bootstrap] lines, which carry
    email=- and therefore cannot be joined to an outcome. The UA uniquely
    identifies the (profile, ua, sec-ch-ua, platform) tuple dealt by
    careers_signup._next_fp() -- all 244 pool UAs are distinct and each encodes
    its own Chrome major + device model -- so recording it at the decision
    point lets us ask whether the Nth reuse of a fingerprint succeeds less
    often than its 1st (the ThreatMetrix device-profile burn hypothesis).
    """
    try:
        with _fp_log_lock:
            open("_fpjoin.txt", "a", encoding="utf-8").write(
                f"{time.strftime('%H:%M:%S')}|{email}|{outcome}|{ua or ''}|{proxy}\n")
    except Exception:
        pass


_NUMBER_WAIT_CAP = float(os.environ.get("WV_NUMBER_WAIT_CAP", "1800"))  # per-email ceiling; the pool is paced, so WAITING never raises hero's call rate


def _acquire_number(email, log, cap=None):
    """Wait for a number from the paced pool instead of abandoning the email.

    The rentier is a SINGLE rate-limited producer, so queuing here NEVER raises
    hero's call rate -- it just lets this worker wait its turn for a number.
    We give up only when hero is GENUINELY refusing (BANNED / sustained) past the
    cap, and then we surface hero's ACTUAL response instead of inventing a code.
    An empty pool is the rentier running behind demand -- normal, not a failure.
    """
    cap = cap if cap is not None else _NUMBER_WAIT_CAP
    start = time.time(); warned = False
    while True:
        num = numberpool.acquire(timeout=120)
        if isinstance(num, dict) and num.get("success"):
            return num
        waited = time.time() - start
        if numberpool.refusing():
            detail = numberpool.last_detail() or "(no detail)"
            if not warned:
                log(f"{email}: hero refusing numbers -> {detail[:160]} -- waiting it out"); warned = True
            if waited > cap:
                log(f"{email}: no number after {waited:.0f}s, hero still refusing ({detail[:120]}) -- deferring to re-run")
                return None
            time.sleep(10); continue
        if waited > cap:
            log(f"{email}: no number after {waited:.0f}s of an empty pool (rentier behind demand) -- deferring to re-run")
            return None
        if waited > 180 and not warned:
            log(f"{email}: waiting for a number ({waited:.0f}s, pool behind demand)"); warned = True
        continue


def _create_one_inner(email, max_rebuilds=8, log=lambda m: None):
    password = careers_signup.random_password()  # per-account random (user request 2026-12-03)
    first, last = careers_signup.random_name()   # real random names, not "Zarak Khan"
    su = phone = dial = iso = sso_fn = sess = proxy = None
    fp_ua = fp_proxy = None   # fingerprint that actually faced the SignUp(1) verdict
    # --- SignUp with phone, full rebuild on fraud/Inkiru ---
    # Rent ONCE and reuse the number across the whole rebuild ladder.
    #
    # Renting a fresh number on every rebuild fired **8.2 hero calls per email**
    # (measured 2026-09-11: 2,289 failed rentals over 280 emails) because ~96.6%
    # of emails are killed by INKIRU and each rebuild rented again. That call
    # volume got the hero account suspended (403 BANNED) TWICE -- once at 320
    # workers and again at 160, which is what proved worker count was never the
    # driver. INKIRU keys on the IP/velocity, not the phone, so rebuilding the
    # SESSION while keeping the SAME number preserves what actually beats the
    # block and cuts hero traffic ~8x.
    phone = dial = iso = None
    _rented_at = 0.0
    # 2026-12-03: acquire the number BEFORE opening any PX session. ~25% of emails
    # used to bootstrap + pass PX + GetLoginOptions (~4 Parallax req) and THEN find
    # no number (pool starved by the rental pace) -> PX spent on nothing. Numbers are
    # the bottleneck, so gating on them first costs no speed and saves that PX.
    _pause_evt.wait()
    num = _acquire_number(email, log)
    if not (isinstance(num, dict) and num.get("success")):
        # Reached only on a GENUINE, sustained hero refusal past the cap (already
        # logged above with hero's real response) -- not our own rate limit.
        _bump("no_number"); return None
    phone = num["PhoneNumber"]; dial = "+" + str(num["country_code"]); iso = num["iso_country"]
    _rented_at = time.time()
    _cur_tl.phone = phone
    for attempt in range(max_rebuilds + 1):
        try:
            sess, proxy = careers_signup._bootstrap_with_retry()
        except Exception as e:
            # Silent before: bootstrap failures consume a rebuild slot and then
            # land in inkiru_giveup, so the counter reads as a Walmart verdict
            # when it is really the proxy/PX layer failing to build a session.
            log(f"{email}: bootstrap failed {type(e).__name__}: {str(e)[:70]} -- rebuild {attempt + 1}/{max_rebuilds}")
            continue
        verifier, challenge = pkce.new_pkce()
        walmart.new_state()   # one state per session, shared with _page_url
        sess.jar.set("walmart-identity-web-code-verifier", verifier)
        sso_fn = lambda: walmart.sso(challenge)
        _warmup(sess, proxy, challenge)
        gl = {"input": {"loginId": email, "loginIdType": "EMAIL", "ssoOptions": sso_fn()}}
        # HAR: 13s of page load + typing an email before GetLoginOptions fires.
        _s = config.load_settings()
        _har_pace(*_s.get("har_pace_pre_glo", [9.0, 15.0]))
        try:
            if not config.load_settings().get("skip_getloginoptions_gen", False):
                careers_signup._with_px_retry(sess, proxy,
                    lambda: _idp(sess, "GetLoginOptions", "query GetLoginOptions", walmart.Q_GET_LOGIN_OPTIONS, gl), max_retries=10)
            # Real app now routes to /account/signup and pulls the page modules.
            _signup_page_aux(sess, proxy, challenge)
        except Exception as _ge:
            log(f"{email}: GetLoginOptions failed {type(_ge).__name__}: {str(_ge)[:70]} -- rebuild {attempt + 1}/{max_rebuilds}")
            _free(sess)
            continue  # spent PX on this proxy -> rebuild
        # Gate BEFORE renting: never block mid-flow, or we would sit paused
        # while already holding a billed number.
        _pause_evt.wait()
        # Only rent if we do not already hold a usable number. hero's rental
        # window is ~20 min, so re-rent past 15 min rather than carry a number
        # that may expire mid-flow.
        if phone is None or (time.time() - _rented_at) > 900:
            num = _acquire_number(email, log)
            if not (isinstance(num, dict) and num.get("success")):
                # Only on a genuine, sustained hero refusal past the cap (logged
                # with hero's real response). Waiting on the paced pool never
                # raises hero's call rate, so we no longer abandon an email for our
                # OWN rate limit -- we defer it to a re-run instead.
                _free(sess); _bump("no_number"); return None
            phone = num["PhoneNumber"]; dial = "+" + str(num["country_code"]); iso = num["iso_country"]
            _rented_at = time.time()
            _cur_tl.phone = phone          # so the wrapper can release it on any failure exit
        try:
            # Snapshot the fp BEFORE the verdict: the finalize loop can later
            # rebuild sess onto a DIFFERENT fingerprint, and the INKIRU verdict
            # belongs to this one. Reading sess.ua at the outcome site instead
            # would misattribute successes and corrupt the analysis.
            fp_ua = getattr(sess, "ua", ""); fp_proxy = proxy
            # HAR: 26s between GetLoginOptions and SignUp -- a person filling in
            # name/email/password/phone. We were firing it ~1s later.
            _har_pace(*config.load_settings().get("har_pace_pre_signup", [18.0, 30.0]))
            su = _signup_with_phone(sess, proxy, email, password, phone, dial, iso, sso_fn, first, last,
                                    page_url=_page_url("signup", challenge))
        except Exception as _ex:
            # cancel_sms, not raw set_status(8) -- only cancel_sms keeps the
            # activation mapped for _sweeper to retry after hero's 120s hold.
            try: hero.cancel_sms(phone)
            except Exception: pass
            # Log it: this path silently ate 923 rebuilds in one pass and the
            # cause was invisible in the logs, which made the giveup counter
            # impossible to attribute without patching the code mid-run.
            log(f"{email}: SignUp(1) exc {type(_ex).__name__}: {str(_ex)[:80]} -- rebuilding")
            _free(sess)
            continue  # PX exhausted mid-SignUp -> rebuild on fresh proxy
        errs = su.get("errors"); otp = su.get("generateOtpResult")
        if otp: break
        code = errs[0]["code"] if errs else "UNKNOWN"
        if code == "UNKNOWN":
            # TEMP DIAGNOSTIC: the raw SignUp(1) payload is otherwise discarded,
            # so an UNKNOWN is unattributable (PX block page vs empty body vs
            # an unparsed error shape). Remove once the cause is identified.
            log(f"{email}: SignUp(1) RAW -> {str(su)[:300]}")
        # cancel_sms, NOT raw set_status(8): hero refuses a cancel for the
        # activation's first 120s (EARLY_CANCEL_DENIED), and only cancel_sms
        # KEEPS the _activations mapping so _sweeper can retry once that hold
        # elapses. It also converts an OTP_RECEIVED refusal into finish(),
        # which raw set_status would retry forever. Raw set_status additionally
        # never pops the mapping on success, so the sweeper kept re-cancelling
        # numbers that were already released.
        # Deliberately NOT released here. A fraud verdict falls through to a
        # session rebuild that reuses this same number; releasing and re-renting
        # per rebuild is exactly what suspended the hero account twice. Only the
        # terminal exits below hand the number back.
        if code == "EMAIL_ALREADY_EXISTS" or (code and "EXIST" in code):
            _release(phone); _free(sess); _bump("exists"); return None
        if code not in FRAUD:
            _fplog(email, code, fp_ua, fp_proxy)
            _release(phone); _free(sess)
            log(f"{email}: non-fraud {code}"); _bump("fail"); return None
        # fraud -> rebuild. Log the code: this branch is the OTHER silent path
        # (the first being the SignUp(1) exception handler above) and together
        # they made inkiru_giveup unattributable -- the counter name implies
        # INKIRU, but under fail-fast INKIRU never reaches here.
        log(f"{email}: fraud {code} -- rebuild {attempt + 1}/{max_rebuilds}")
        _free(sess)   # this session is finished; the next iteration builds a new one
    else:
        pass
    if not su or not su.get("generateOtpResult"):
        _fplog(email, "GIVEUP", fp_ua, fp_proxy)
        _release(phone)   # ladder exhausted: hand the number back
        _free(sess)
        _bump("inkiru_giveup"); log(f"{email}: fraud-blocked after {max_rebuilds} rebuilds"); return None

    otp = su["generateOtpResult"]
    # Persist the password immediately (crash-safe) before the OTP round-trips.
    with _out_lock:
        open("created_pending.txt", "a", encoding="utf-8").write(f"{email}:{password}\n")
    # ---- FINALIZE via SignUp stepUp (the fix, verified 2026-09-10) ----
    # Satisfy each OTP factor by SUBMITTING the code back through a SECOND
    # SignUp with stepUpOptions:{otpOperation,otpCode} (NOT validateOTP, which
    # returns multiFactorInfo but never an authCode). The SignUp that clears the
    # final factor returns authCode -> the account is actually created. Without
    # this the account never persists (probe: signInPreference=CREATE).
    op = otp.get("otpOperation")
    su_receipt = otp.get("receiptId") or ""
    auth_code = None
    # A PX_EXHAUSTED/TLSError mid-loop (session's PX cookie/session TTL expiring
    # during the SMS wait, e.g. nexa's lifetime-120 sessions) used to just abandon
    # the email outright here -- discarding an already-rented phone and, often,
    # an already-sent SMS. Give it up to MAX_FINALIZE_REBUILDS full rebuilds
    # (fresh proxy+session, same phone) before actually giving up.
    MAX_FINALIZE_REBUILDS = 2
    for finalize_attempt in range(MAX_FINALIZE_REBUILDS + 1):
        try:
            for step in range(3):                     # email + phone (+1 safety)
                if not op:
                    break
                if "PHONE" in op:
                    code = None
                    for rent_i in range(_SMS_NUM_RENTS):
                        if rent_i > 0:
                            # Rotating to a fresh number: release the dead one
                            # through cancel_sms so it is retried after the
                            # 120s hold instead of sitting billed to expiry.
                            try: hero.cancel_sms(phone)
                            except Exception: pass
                            # Through the pool as well -- a rental call escaping
                            # the rentier defeats the single-choke-point design.
                            num2 = _acquire_number(email, log, cap=240)
                            if not (isinstance(num2, dict) and num2.get("success")): continue
                            phone = num2["PhoneNumber"]; dial = "+" + str(num2["country_code"]); iso = num2["iso_country"]
                            _cur_tl.phone = phone   # rotated number: track the new one
                        rc, e = _gen_otp(sess, proxy, email, op, "PHONE_TEXT",
                                         phone=phone, dial=dial, iso=iso, sso_fn=sso_fn,
                                         page_url=_page_url("phone-otp-choice/sign-up", challenge))
                        if not rc: continue
                        # Measured 2026-09-10: EVERY delivered code arrived within 16s
                        # (n=64, median 6s, p95 11s). The old 75s cutoff spent ~59s of
                        # dead waiting per non-delivering number, holding its $0.1125
                        # locked the whole time. Settings-driven so it stays tunable.
                        code = _sms_code(phone, timeout=_SMS_WAIT)
                        if code: break
                    if not code:
                        _bump("no_sms"); log(f"{email}: no sms after {_SMS_NUM_RENTS} numbers"); return None
                elif "EMAIL" in op:
                    since = time.time()
                    rc = su_receipt if (step == 0 and su_receipt) else None
                    if not rc:
                        rc, e = _gen_otp(sess, proxy, email, op, "EMAIL", sso_fn=sso_fn,
                                         page_url=_page_url("phone-otp-choice/sign-up", challenge))
                        if not rc: log(f"{email}: email gen fail {e}"); _bump("fail"); return None
                    code = _email_code(email, since)
                    if not code:
                        _bump("no_email"); log(f"{email}: no email code"); return None
                else:
                    log(f"{email}: unknown factor {op}"); _bump("fail"); return None
                # Submit this factor's code via SignUp stepUp.
                # This is the LAST step and the number is ALREADY PAID FOR by the
                # time we get here, so a single error used to throw away a fully
                # working, billed account. Retry by cause -- none of these cost a
                # new rental or a new SMS:
                #   BAD_PASSWORD          -> Walmart rejected the password only;
                #                            swap a fresh one and resubmit the SAME
                #                            otp_code (mirrors careers_signup:1705).
                #   SOMETHING_WENT_WRONG  -> transient, resubmit.
                #   CREATE_ACCOUNT_FAILED -> transient ("CA or iAM"), resubmit.
                #   OTP_INVALID           -> often a transient server-side race, so
                #                            resubmit the SAME code before spending a
                #                            fresh SMS: 3 tries per code, up to 3
                #                            codes (9 submissions) before giving up.
                OTHER_RETRIES       = 3   # BAD_PASSWORD / transient budget
                OTP_SAME_CODE_TRIES = 3   # resubmits of the SAME code
                OTP_CODE_FETCHES    = 3   # distinct codes to try in total
                HARD_CAP            = 16  # safety: never spin
                su2 = None
                _other = 0
                _same = 0        # submissions made on the CURRENT code
                _fetches = 1     # codes used so far (we already hold one)
                _iters = 0
                while True:
                    _iters += 1
                    if _iters > HARD_CAP:
                        _free(sess)
                        log(f"{email}: stepUp hard cap hit"); _bump("fail"); return None
                    su2 = _signup(sess, proxy, _signup_input(email, password, first, last, phone, dial, iso,
                                                             sso_fn, stepup={"otpOperation": op, "otpCode": code}),
                                  page_url=_page_url("verifyyouraccount", challenge))
                    errs2 = su2.get("errors")
                    if not errs2:
                        break
                    c2 = (errs2[0] or {}).get("code")
                    if c2 == "OTP_INVALID":
                        _same += 1
                        if _same < OTP_SAME_CODE_TRIES:
                            log(f"{email}: OTP_INVALID -- same code retry {_same+1}/{OTP_SAME_CODE_TRIES}")
                            time.sleep(1.0)
                            continue
                        if _fetches >= OTP_CODE_FETCHES:
                            log(f"{email}: OTP_INVALID -- gave up after {_fetches} codes x {OTP_SAME_CODE_TRIES}")
                            _free(sess); _bump("fail"); return None
                        rc3, _e3 = _gen_otp(sess, proxy, email, op, "PHONE_TEXT",
                                            phone=phone, dial=dial, iso=iso, sso_fn=sso_fn,
                                            page_url=_page_url("verifyyouraccount", challenge))
                        newcode = _sms_code(phone, timeout=60) if rc3 else None
                        if not newcode:
                            log(f"{email}: OTP_INVALID -- no fresh code on the same number")
                            _free(sess); _bump("fail"); return None
                        code = newcode; _same = 0; _fetches += 1
                        log(f"{email}: OTP_INVALID -- fresh code {_fetches}/{OTP_CODE_FETCHES}")
                        continue
                    if c2 == "BAD_PASSWORD":
                        _other += 1
                        if _other > OTHER_RETRIES:
                            log(f"{email}: stepUp err {errs2} (BAD_PASSWORD budget spent)")
                            _bump("fail"); return None
                        password = careers_signup.random_password()
                        log(f"{email}: BAD_PASSWORD -- new password, resubmit {_other}/{OTHER_RETRIES}")
                        continue
                    if c2 in ("SOMETHING_WENT_WRONG", "CREATE_ACCOUNT_FAILED"):
                        _other += 1
                        if _other > OTHER_RETRIES:
                            log(f"{email}: stepUp err {errs2} (transient budget spent)")
                            _bump("fail"); return None
                        log(f"{email}: {c2} -- transient, resubmit {_other}/{OTHER_RETRIES}")
                        time.sleep(1.5)
                        continue
                    log(f"{email}: stepUp err {errs2}"); _bump("fail"); return None
                auth_code = (su2.get("authCode") or {}).get("authCode")
                if auth_code:
                    break
                nxt = su2.get("generateOtpResult") or {}
                op = nxt.get("otpOperation"); su_receipt = nxt.get("receiptId") or ""
            break  # inner loop finished without an infra exception
        except Exception as ex:
            if finalize_attempt >= MAX_FINALIZE_REBUILDS:
                log(f"{email}: factor-step exc {type(ex).__name__} (gave up after {MAX_FINALIZE_REBUILDS} rebuilds)")
                _bump("fail"); return None
            log(f"{email}: factor-step exc {type(ex).__name__} -- rebuilding session ({finalize_attempt+1}/{MAX_FINALIZE_REBUILDS})")
            try:
                # Free BEFORE rebinding: this line strands the outgoing session
                # otherwise, once per finalize rebuild. It was the residual leak
                # after the create_one paths were fixed -- live clients still
                # climbed 424 -> 1059 in six minutes at only 320 workers.
                _free(sess)
                sess, proxy = careers_signup._bootstrap_with_retry()
                verifier, challenge = pkce.new_pkce()
                walmart.new_state()   # one state per session, shared with _page_url
                sess.jar.set("walmart-identity-web-code-verifier", verifier)
                sso_fn = lambda: walmart.sso(challenge)
                _warmup(sess, proxy, challenge)
                gl = {"input": {"loginId": email, "loginIdType": "EMAIL", "ssoOptions": sso_fn()}}
                if not config.load_settings().get("skip_getloginoptions_gen", False):
                    careers_signup._with_px_retry(sess, proxy,
                        lambda: _idp(sess, "GetLoginOptions", "query GetLoginOptions", walmart.Q_GET_LOGIN_OPTIONS, gl), max_retries=10)
                su_rb = _signup_with_phone(sess, proxy, email, password, phone, dial, iso, sso_fn, first, last,
                                           page_url=_page_url("signup", challenge))
                otp2 = su_rb.get("generateOtpResult")
                if not otp2:
                    errs2 = su_rb.get("errors"); code2 = errs2[0]["code"] if errs2 else "UNKNOWN"
                    if code2 not in FRAUD:
                        _free(sess)
                        log(f"{email}: rebuild SignUp(1) non-fraud {code2}"); _bump("fail"); return None
                    continue  # still fraud/exhausted this rebuild -- try again if attempts remain
                op = otp2.get("otpOperation"); su_receipt = otp2.get("receiptId") or ""
            except Exception:
                continue  # rebuild itself failed -- try again if attempts remain

    if not auth_code:
        _free(sess)
        _bump("fail"); log(f"{email}: no authCode -- NOT finalized"); return None

    # Save the FULL attached number (dial is "+<cc>", phone is national) to
    # match the # phone= format the verify/gen modes use. Full > last4.
    full = (str(dial) + str(phone)) if dial else str(phone)
    line = f"{email}:{password}  # phone={full}"
    with _out_lock:
        open(OUT_FILE, "a", encoding="utf-8").write(line + "\n")
    _bump("ok")
    _fplog(email, "OK", fp_ua, fp_proxy)
    # The SUCCESS path leaked too -- one session per created account, ~21,000
    # of them, which is the single biggest contributor to tls-client's 15.3 GB.
    _free(sess)
    log(f"{email}: DONE(created) phone={full} authCode={auth_code[:8]}")
    return line

_low_streak = [0]
_pause_evt = threading.Event()
_pause_evt.set()          # set = rentals allowed, cleared = paused


def _avail_balance():
    """Sum the hero keys, or None if the reads are not trustworthy.

    hero.balance() UNDER-REPORTS (observed $0.76 while a key held $56.73), so
    read per-key. CRITICAL: under concurrent load hero's per-key endpoint
    intermittently returns None for a key. Summing only the numeric ones then
    yields a SMALL or ZERO total that looks like depletion -- observed live as
    "$0.00 below $50.00 -- PAUSING" while the account actually held ~$637.
    Return None unless EVERY hero key read cleanly, so the caller can skip
    rather than act on a phantom zero."""
    try:
        kb = [(k, v) for k, v in hero.key_balances() if k != "tiger"]
    except Exception:
        return None
    if not kb or any(not isinstance(v, (int, float)) for _, v in kb):
        return None
    return sum(v for _, v in kb)


def _balance_watchdog(stop_evt):
    """Pause renting when AVAILABLE balance runs low, flush held numbers, resume.

    Most of the balance is not spent -- it is HELD by pending activations and
    returns when they refund. Running "out of money" is therefore usually
    running out of AVAILABLE balance while hundreds of dollars sit locked.
    Pausing and sweeping reclaims it instead of hard-stopping the run.
    Thresholds are settings-driven so they can be tuned without a code change.
    """
    s = config.load_settings()
    low = float(s.get("balance_pause_below", 50.0))
    resume = float(s.get("balance_resume_above", 150.0))
    while not stop_evt.is_set():
        stop_evt.wait(30)
        bal = _avail_balance()
        if bal is None:
            continue
        # Require TWO consecutive low reads before pausing: a single low
        # sample is usually an in-flight trough (holds routinely exceed the
        # threshold at 800 workers), not real depletion.
        if bal < low:
            _low_streak[0] += 1
        else:
            _low_streak[0] = 0
        if _pause_evt.is_set():
            if bal < low and _low_streak[0] >= 2:
                _pause_evt.clear()
                print(f"[{time.strftime('%H:%M:%S')}] [balance] ${bal:.2f} below ${low:.2f} "
                      f"-- PAUSING rentals, flushing held numbers", flush=True)
        else:
            try:
                freed = sms_provider.sweep_cancellable(min_age_sec=125)
                if freed:
                    print(f"[{time.strftime('%H:%M:%S')}] [balance] flushed {freed} held number(s) "
                          f"(avail ${bal:.2f})", flush=True)
            except Exception:
                pass
            if bal >= resume:
                _pause_evt.set()
                print(f"[{time.strftime('%H:%M:%S')}] [balance] ${bal:.2f} at/above ${resume:.2f} "
                      f"-- RESUMING", flush=True)


def _sweeper(stop_evt):
    """Retry the cancels Hero refused with EARLY_CANCEL_DENIED.

    Every rebuild rents a number and releases it immediately on inkiru, but
    Hero refuses a cancel for the first 120s (minActivationTime). Without this
    sweep those numbers stay open until they time out and are billed in full --
    measured 2026-08-30 at ~$0.05 per abandoned rebuild. cli.py already does
    this for the verify path; smsgen never did.
    """
    while not stop_evt.is_set():
        stop_evt.wait(60)
        try:
            freed = sms_provider.sweep_cancellable()
            if freed:
                print(f"[{time.strftime('%H:%M:%S')}] [sweeper] refunded {freed} number(s)", flush=True)
        except Exception:
            pass


def main():
    workers = int(sys.argv[1]) if len(sys.argv) > 1 else 20
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else 0
    emails = [l.split(':')[0].split(',')[0].strip() for l in open("emails.txt", encoding="utf-8", errors="replace") if '@' in l]
    done = set()
    try:
        done = set(l.split(':')[0].strip().lower() for l in open(OUT_FILE, encoding="utf-8", errors="replace") if '@' in l)
        for _extra in (x for x in (os.environ.get("WV_SKIP_FILES") or "").split(",") if x):
            try: done |= set(l.split(':')[0].strip().lower() for l in open(_extra, encoding="utf-8", errors="replace") if '@' in l)
            except Exception: pass
    except Exception: pass
    emails = [e for e in emails if e.lower() not in done]
    if limit: emails = emails[:limit]
    print(f"[smsgen] {len(emails)} emails, {workers} workers", flush=True)
    t0 = time.time()
    def log(m): print(f"[{time.strftime('%H:%M:%S')}] {m}", flush=True)
    # Start the rentier BEFORE any worker runs: it is the only thing allowed to
    # call hero for a number, so its rate is the account's exposure regardless
    # of how many workers are running.
    numberpool.start(on_log=log)
    _stop_sweep = threading.Event()
    threading.Thread(target=_sweeper, args=(_stop_sweep,), daemon=True).start()
    threading.Thread(target=_balance_watchdog, args=(_stop_sweep,), daemon=True).start()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(create_one, e, 3, log): e for e in emails}
        n = 0
        for fut in as_completed(futs):
            n += 1
            try: fut.result()
            except Exception as e: log(f"{futs[fut]}: EXC {type(e).__name__}: {str(e)[:60]}")
            if n % 10 == 0 or n == len(emails):
                el = time.time() - t0
                rate = _stats["ok"] / el * 3600 if el > 0 else 0
                log(f"progress {n}/{len(emails)} | ok={_stats['ok']} exists={_stats['exists']} fail={_stats['fail']} "
                    f"inkiru_giveup={_stats['inkiru_giveup']} no_sms={_stats['no_sms']} no_email={_stats['no_email']} "
                    f"no_number={_stats['no_number']} "
                    f"| {rate:.0f}/hr")
    # Hand back every number still parked in the pool before reporting, rather
    # than leaving them billed until expiry.
    try:
        print(f"[smsgen] pool: {numberpool.snapshot()}", flush=True)
        numberpool.stop()
    except Exception:
        pass
    el = time.time() - t0
    print(f"[smsgen] DONE: {_stats['ok']} created in {el/60:.1f}min = {_stats['ok']/el*3600:.0f}/hr", flush=True)
    print(f"[smsgen] stats: {_stats}", flush=True)
    # The last rentals still have to clear Hero's 120s hold before a cancel is
    # accepted, so keep sweeping past the end of the run rather than leaking them.
    for i in range(3):
        time.sleep(50)
        try:
            freed = sms_provider.sweep_cancellable()
            if freed:
                print(f"[smsgen] final sweep {i+1}: refunded {freed} number(s)", flush=True)
        except Exception:
            pass
    _stop_sweep.set()

if __name__ == "__main__":
    main()
