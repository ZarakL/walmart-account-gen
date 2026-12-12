"""
Walmart login + add/verify-phone flow, executed entirely through the local
Parallax TLS-client (/forward) so JA3 matches the Chrome UA from /gen.

Flow per account:
  0. PX /gen (+ /holdcaptcha)  -> px cookies + UserAgent   [costs quota]
     TLS /init on same proxy   -> sessionId
  1. GET identity login page   (prime akamai/F5 cookies)
  2. POST GetLoginOptions      (confirm email OTP available)
  3. POST GenerateOtp (EMAIL)  -> Walmart emails 6-digit code
  4. IMAP -> code
  5. POST SignInWithOTP        -> authCode | STEP_UP_REQUIRED
  6. (if step-up) POST signInV2 with password -> authCode
  7. GET verifyToken?code=..   -> 307, sets auth/CID/SPID session cookies
  8. GET getPhoneInfo          -> shouldCollectPhone / phoneLastFour
  9. POST GenerateOtp (PHONE)  -> Walmart texts code   [PX-gated: 412 -> holdcaptcha+retry]
 10. (manual) SMS code
 11. POST ValidateOTP          -> phone verified
 12. GET getPhoneInfo          -> confirm

Header order per endpoint is lifted from the Fiddler HAR (real wire order).
Hop-by-hop headers (Host, Content-Length, Connection, Accept-Encoding) are left
to the TLS client; everything else is sent in captured order, Cookie last.
"""
import json
import random
import re
import threading
import time
import os
import string
from urllib.parse import quote, urlencode, urlparse

import config
import pkce
import pxclient
import tlsclient

# ---------------- constants from HAR ----------------
# Storefront host. The CA signup carries CA store/location cookies (_intlbu,
# isoLoc, locDataV3, locGuestData, assortmentStoreId) that only www.walmart.ca
# sets; hitting www.walmart.com never produces them.
_HOME_HOST = os.environ.get("WV_HOME_HOST") or "https://www.walmart.ca"

IDP_URL = os.environ.get("WV_IDP_URL") or "https://identity.walmart.com/orchestra/graphql"
TENANT = os.environ.get("WV_TENANT") or "qxjed8"
# Sent as x-o-platform-version on every idp/home GraphQL call, so it is part
# of how we look to Walmart. Kept in step with careers_signup.PLATFORM_VERSION
# -- the two drifted (verify sat on 1.290.0 while the signup path had moved to
# 1.293.0), which meant the two flows were fingerprinting as different, older
# clients on the same box. If you refresh one, refresh both.
PLATFORM_VERSION = os.environ.get("WV_PLATFORM_VERSION") or "intlc-1.165.0-7087ab4e56c2f31d82ee4fc3082977c1a42af00d-9081602"


# --- client hints: ONE device per session, for EVERY builder ---------------
# Pinned per-thread at bootstrap (careers_signup._bootstrap) and read by every
# header builder in both modules. Before this, dpr/downlink/sec-ch-ua-mobile/
# device-memory were hardcoded per-builder and disagreed with each other and
# with the session's own fingerprint. See _apply_header_consistency.py.
_ch_tl = threading.local()

# Android Chrome reports a handful of real densities; desktop Chrome reports
# its display scale. Paired with plausible RAM so device-memory agrees too.
_CH_MOBILE = [("2.625", "4"), ("2.75", "8"), ("3", "8"), ("3.5", "8"), ("2", "4")]
_CH_DESKTOP = [("1", "8"), ("1.25", "8"), ("1.5", "8"), ("1.5", "32"), ("2", "16")]


def set_client_hints(platform, dpr=None):
    """Pin this thread's device hints for the whole account flow."""
    mobile = platform == '"Android"'
    pool = _CH_MOBILE if mobile else _CH_DESKTOP
    d, mem = random.choice(pool)
    if dpr:
        d = str(dpr)
    _ch_tl.mobile = mobile
    _ch_tl.dpr = d
    _ch_tl.mem = mem
    # downlink is a live estimate, but a real page reports one value for its
    # whole session (HAR: 10 on every request). Mobile links report lower.
    _ch_tl.downlink = random.choice(["1.75", "2.5", "3.15", "4.3"] if mobile
                                    else ["10", "10", "10", "9.75", "8.45"])


def ch_dpr():
    return getattr(_ch_tl, "dpr", "1.5")


def ch_downlink():
    return getattr(_ch_tl, "downlink", "10")


def ch_mem():
    return getattr(_ch_tl, "mem", "8")


def ch_mobile():
    """sec-ch-ua-mobile value for this session's pinned device."""
    return "?1" if getattr(_ch_tl, "mobile", False) else "?0"

HOME_HASHES = {
    "getPhoneInfo": "14ee687b91c90b00975d6f56f0175c0bc6a04c631e65ec24a7508bf5e826950d",
    "GenerateOtp":  "f5e46eb81630cea93872ccc4bdca8af631356c95580fcfd7ce7ea27d543cb635",
    "ValidateOTP":  "03581deae54ce07c8fb2c4646c3942ea0ad2950915a06e13f2102cd2d301fb52",
    # MODIFY-only (replacing an already-verified phone) — confirmed via wallyverify.har
    "CheckAssertionUpdatePhone": "a890b73626ce042c1367a7185dd5646cfdd8169da6f5ba0f1388c0fa81a0f705",
    "GetStepUpLoginOptions":     "808962e31d6472c578a82f359fe979a69475b103a1f0e77ec65ee0fea9cfe19c",
    "factorVerifyPassword":      "e79a7fce72c95f8615d55ca55b790033ad5a0493d593503d726c4614f05304f3",
    "modifyValidatedFullPhone":  "681585e2dfb04227782731000975c5ec46d68bd1ecc24716d8e59150b90f348e",
}

DISCLAIMER = ("By clicking &#x27;Text Me&#x27; or &#x27;Call Me&#x27; with a one-time code, "
              "you consent to receive an automated text message or voice call to verify your "
              "account phone number and agree to the Mobile Alert Terms "
              "https://www.walmart.com/help/article/mobile-alerts-terms-of-use/499122d9bba94d08b50e8facf42fcc82. "
              "Msg, Data, or other Call Rates may apply.")

# Full identity GraphQL query documents (verbatim from HAR)
Q_GET_LOGIN_OPTIONS = ("query GetLoginOptions($input:UserOptionsInput!){getLoginOptions(input:$input)"
    "{loginOptions{...LoginOptionsFragment}ssoOptions{...SsoOptionsFragment}canUseEmailOTP "
    "phoneCollectionRequired consentCollectionRequired authCode errors{...LoginOptionsErrorFragment}}}"
    "fragment SsoOptionsFragment on SsoOptionsResult{clientId callbackUrl scope state nonce challenge "
    "prompt wasConsentCaptured}fragment LoginOptionsFragment on LoginOptions{loginId loginIdType emailId "
    "phoneNumber{number countryCode isoCountryCode}canUsePassword canUsePhoneOTP canUseEmailOTP "
    "loginPhoneLastFour maskedPhoneNumberDetails{loginPhoneLastFour countryCode isoCountryCode}"
    "loginMaskedEmailId signInPreference loginPreference lastLoginPreference hasRemainingFactors "
    "secondFactor isPhoneConnected otherAccountsWithPhone hasPasskeyOnProfile accountDomain "
    "residencyRegion{residencyCountryCode residencyRegionCode}isIdentityMergeRequired consentRequired "
    "requiresTokenBasedPasswordSetup supportedOtpChannels}fragment LoginOptionsErrorFragment on "
    "IdentityLoginOptionsError{code message version}")

Q_GENERATE_OTP = ("mutation GenerateOtp($input:GenerateOTPInput!){generateOTP(input:$input)"
    "{errors{...GenerateOtpErrorFragment}otpResult{...GenerateOtpResultFragment}}}"
    "fragment GenerateOtpErrorFragment on IdentityGenerateOTPError{code message}"
    "fragment GenerateOtpResultFragment on GenerateOTPResult{receiptId otpOperation otpType "
    "otherAccountsWithPhone action{alternateOption currentOption}supportedOtpChannels}")

Q_SIGNIN_OTP = ("mutation SignInWithOTP( $input:SignInWithOTPInput! $includePhoneInfo:Boolean = false )"
    "{signInWithOTP(input:$input){auth{...SignInOtpAuthFragment}authCode{authCode cid}canUseEmailOTP "
    "phoneInfo @include(if:$includePhoneInfo){...SignInOtpPhoneInfoFragment}multiFactorInfo"
    "{ignoreFactor nextFactor}errors{...SignInOtpErrorFragment}}}fragment SignInOtpAuthFragment on "
    "AuthResult{loginId cid authCode identityToken}fragment SignInOtpPhoneInfoFragment on PhoneInfo"
    "{phoneLastFour shouldCollectPhone isEmailSessionTrusted loginId isPhoneSessionTrusted isFirstSession "
    "isEmailValidated isPhoneCollMandatory}fragment SignInOtpErrorFragment on IdentitySignInWithOTPError"
    "{code message}")

Q_SIGNIN_V2 = ("mutation signInV2( $input:SignInV2Input! $includeSuggestedPhoneNumbers:Boolean = false )"
    "{signInV2(input:$input){canUseEmailOTP authCode{authCode cid}auth{...AuthResultFragment}"
    "multiFactorInfo{...MultiFactorInfoFragment}loginOptions{...LoginOptionsFragment}phoneInfo"
    "{...PhoneInfoFragment suggestedPhoneNumbers @include(if:$includeSuggestedPhoneNumbers)"
    "{phoneNumber countryCode isoCountryCode}}otpConsentInfo{...OtpConsentInfoFragment}"
    "isMandatory2FASetupRequired twoFALoginOptions{...TwoFALoginOptionsFragment}errors"
    "{...SignInErrorFragment}}}fragment AuthResultFragment on AuthResult{loginId loginIdType emailId "
    "phoneNumber{number countryCode isVerified isoCountryCode}cid authCode identityToken firstName "
    "lastName clientConsentRequired accessToken refreshToken}fragment MultiFactorInfoFragment on "
    "MultiFactorInfo{nextFactor ignoreFactor hasRemainingFactors phoneLastFour maskedPhoneNumberDetails"
    "{...MaskedPhoneNumberDetailsFragment}receiptId loginMaskedEmailId hasPasskeyOnProfile}"
    "fragment LoginOptionsFragment on LoginOptions{loginId loginIdType loginMaskedEmailId emailId "
    "loginPhoneLastFour isPhoneConnected otherAccountsWithPhone phoneNumber{countryCode isoCountryCode "
    "isVerified number}maskedPhoneNumberDetails{...MaskedPhoneNumberDetailsFragment}canUsePassword "
    "canUseEmailOTP canUsePhoneOTP hasRemainingFactors hasPasskeyOnProfile requiresTokenBasedPasswordSetup "
    "loginPreference lastLoginPreference supportedOtpChannels}fragment PhoneInfoFragment on PhoneInfo"
    "{phoneLastFour shouldCollectPhone isEmailSessionTrusted loginId isPhoneSessionTrusted isFirstSession "
    "isEmailValidated isPhoneCollMandatory}fragment OtpConsentInfoFragment on OtpConsentInfo"
    "{showEmailOtpConsent showPhoneOtpConsent}fragment SignInErrorFragment on IdentitySignInError"
    "{code message version}fragment MaskedPhoneNumberDetailsFragment on MaskedPhoneNumberDetails"
    "{loginPhoneLastFour countryCode isoCountryCode formattedMaskedPhoneNumber}fragment "
    "TwoFALoginOptionsFragment on TwoFALoginOptions{twoFALoginMethods{method isConfigured precedence "
    "identity{phoneNumber{number countryCode isoCountryCode}formattedMaskedPhoneNumber emailId "
    "maskedEmailId}}}")

# Password-reset flow (mapped from wallysigninotpresetpass.har). Recovers an
# account whose stored password no longer matches (USER_AUTH_FAIL /
# PASSWORD_MISSING) via an emailed OTP, same email-OTP infra already used for
# sign-in. Flow: GetResetOptions (informational only -- didn't gate anything
# in the captured trace, phoneResetAvailable/emailResetAvailable were both
# false yet the reset still worked) -> GenerateOtp(OTP_EMAIL_RESET) -> IMAP/
# AYCD for the code -> validateOtp -> resetPassword -> authCode, exchanged
# via the existing exchange_token().
Q_GET_RESET_OPTIONS = ("query GetResetOptions($input:UserOptionsInput!){getResetOptions(input:$input)"
    "{resetOptions{...ResetOptionsFragment}twoFALoginOptions{...TwoFALoginOptionsFragment}"
    "otpConsentInfo{showEmailOtpConsent showPhoneOtpConsent}errors{...ResetOptionsErrorFragment}}}"
    "fragment ResetOptionsFragment on ResetOptions{loginId loginIdType phoneNumber{number countryCode}"
    "emailId phoneResetAvailable emailResetAvailable resetPhoneLastFour loginMaskedEmailId "
    "maskedPhoneNumberDetails{loginPhoneLastFour countryCode isoCountryCode}residencyRegion"
    "{residencyCountryCode residencyRegionCode}}fragment ResetOptionsErrorFragment on "
    "IdentityResetOptionsError{code message}fragment TwoFALoginOptionsFragment on TwoFALoginOptions"
    "{twoFALoginMethods{method isConfigured precedence identity{phoneNumber{number countryCode "
    "isoCountryCode}formattedMaskedPhoneNumber emailId maskedEmailId}}}")

Q_VALIDATE_OTP = ("mutation validateOtp($input:ValidateOTPInput!){validateOTP(input:$input)"
    "{otpResult{...ValidateOTPFragment}errors{...ValidateOTPErrorFragment}}}"
    "fragment ValidateOTPFragment on ValidateOTPResult{allowSkipResetPassword otpOperation "
    "multiFactorInfo{nextFactor hasRemainingFactors phoneLastFour maskedPhoneNumberDetails"
    "{loginPhoneLastFour countryCode isoCountryCode}receiptId}}fragment ValidateOTPErrorFragment on "
    "IdentityValidateOTPError{code message}")

Q_RESET_PASSWORD = ("mutation resetPassword( $input:ResetPasswordInput! $includePhoneInfo:Boolean = false )"
    "{resetPassword(input:$input){auth{...ResetPasswordAuthFragment}phoneInfo "
    "@include(if:$includePhoneInfo){...ResetPasswordPhoneInfoFragment}errors"
    "{...ResetPasswordErrorFragment}authCode{authCode cid}isMandatory2FASetupRequired twoFALoginOptions"
    "{...TwoFALoginOptionsFragment}}}fragment ResetPasswordErrorFragment on IdentityResetPasswordError"
    "{code message}fragment ResetPasswordAuthFragment on AuthResult{loginId cid authCode identityToken}"
    "fragment ResetPasswordPhoneInfoFragment on PhoneInfo{phoneLastFour shouldCollectPhone "
    "isEmailSessionTrusted isPhoneSessionTrusted}fragment TwoFALoginOptionsFragment on TwoFALoginOptions"
    "{twoFALoginMethods{method isConfigured precedence identity{phoneNumber{number countryCode "
    "isoCountryCode}formattedMaskedPhoneNumber emailId maskedEmailId}}}")


# ---------------- small helpers ----------------
def _hex(n):
    return "".join(os.urandom((n + 1) // 2).hex()[:n])

def _rand(n, alphabet=string.ascii_letters + string.digits):
    return "".join(alphabet[b % len(alphabet)] for b in os.urandom(n))

def traceparent():
    return f"00-{_hex(32)}-{_hex(16)}-00"

def corr_id():
    return _rand(36, string.ascii_letters + string.digits + "-_")

def device_profile_ref_id():
    """ThreatMetrix profiling session id (DEVICE_PROFILE_REF_ID header).

    Walmart's own JS generates this client-side and keeps it in localStorage
    under `tmxProfileId` (org id "hgy2n0ks"), so it is not server-issued and
    is not verified against ThreatMetrix -- which is why a well-formed stable
    value is enough: supplying one took INKIRU from dominant to zero on a
    clean pool. What matters is that it LOOKS like a real one.

    Real values, pooled from BOTH captures:
        8j2rrn0t_zyp4ujs0lzxynjsbfkkwdpoghzo   (brandnewsignup2)
        gvxzjtmieo3rb35nwrr2uhfugbvs79jvrmdc
        wbg9oueily7ozvxvjqh3uq4tebjoh1guctn7
        xyoyrsys7sg1lksobkk7srhjpfyxiz9juyfj   (wallysignup)
        vnyou-3_tneg_anh8gna0yd-w1rfesb7w1h4   <- dashes AND underscore
        m2tucavj6qmbx4sduarnh758jjgf8odjj5im
    -> always 36 chars, alphabet [a-z0-9-_].

    A brief detour: on the first three samples alone it looked like dashes
    never occur, and the alphabet was narrowed to [a-z0-9]. The second capture
    disproved that immediately. Keep the full alphabet -- three samples was
    simply not enough to infer a charset from.
    """
    return _rand(36, string.ascii_lowercase + string.digits + "-_")

def client_traceid():
    return _hex(32)


# CA puts the SAME state UUID in the page URL and in ssoOptions. Generating a
# fresh one per sso() call made them disagree -> CREATE_ACCOUNT_FAILED.
# One value per thread, reset at session start via new_state().
_state_tl = threading.local()


def new_state():
    import uuid
    _state_tl.v = str(uuid.uuid4())
    return _state_tl.v


def current_state():
    if not getattr(config, "WM_STATE_IS_UUID", False):
        return config.WM_STATE
    v = getattr(_state_tl, "v", None)
    return v or new_state()


def sso(challenge, consent=True):
    return {
        "wasConsentCaptured": consent,
        "callbackUrl": config.WM_CALLBACK,
        "clientId": config.WM_CLIENT_ID,
        "scope": config.WM_SCOPE,
        # CA sends a fresh UUID per signup; US sent "/". getattr keeps US
        # instances working even though they never define the flag.
        "state": current_state(),
        "challenge": challenge,
    }


def sec_ch_ua_from_ua(ua):
    """Build a sec-ch-ua value matching the Chrome major version in `ua`.

    Brand order and GREASE token match real Chrome as captured in
    wallyloginotp.har (2026-08-27): 'Google Chrome' first, then the
    '"Not.A/Brand";v="8"' GREASE token, then 'Chromium' -- the old
    '"Not;A=Brand"' string and Chromium-first order were both wrong. Only a
    fallback: when Parallax's gen() returns a secHeader we use that instead
    (it is minted to match the UA it hands back)."""
    major = "146"
    m = ua.split("Chrome/")
    if len(m) > 1:
        major = m[1].split(".")[0]
    return f'"Google Chrome";v="{major}", "Not.A/Brand";v="8", "Chromium";v="{major}"'


def platform_from_ua(ua):
    """sec-ch-ua-platform value derived from the UA (must agree with the UA)."""
    u = ua.lower()
    if "windows" in u:
        return '"Windows"'
    if "macintosh" in u or "mac os x" in u:
        return '"macOS"'
    if "android" in u:
        return '"Android"'
    if "linux" in u:
        return '"Linux"'
    return '"Windows"'


def tls_profile_for_ua(ua, fallback=None):
    """Pick a tls-client JA3 profile matching the ACTUAL browser+version a PX
    gen() call returned, instead of always using the same static default.

    Confirmed live (2026-08-06): Parallax returns a real mix of UAs -- e.g.
    'Edg/150', 'Edg/151', plain 'Chrome/150' -- while config.TLS_PROFILE is
    a hardcoded 'chrome_146_PSK'. That's a genuine JA3-vs-UA mismatch (wrong
    browser AND wrong version) on nearly every request, exactly the kind of
    inconsistency fraud/bot-detection systems are built to catch. The local
    tls-client binary ships per-version profiles for both browsers
    (confirmed: chrome_150/151, edge_150/151, all with _PSK variants), so
    there's no reason not to match exactly.

    Falls back to `fallback` (or config.TLS_PROFILE) if the UA doesn't
    parse -- callers should ALSO catch tlsclient.TLSError around init_session
    and retry with the fallback, in case the guessed version isn't a profile
    this build actually ships."""
    fallback = fallback or config.TLS_PROFILE
    if not ua:
        return fallback
    m = re.search(r"Edg/(\d+)", ua)
    if m:
        return f"edge_{m.group(1)}_PSK"
    m = re.search(r"Chrome/(\d+)", ua)
    if m:
        return f"chrome_{m.group(1)}_PSK"
    return fallback


# ---------------- cookie jar ----------------
def _slot_key(name, domain, host_only):
    # host-only (no Domain= attribute) and an explicit Domain= cookie are
    # DISTINCT jar entries per RFC 6265, even when the domain string is
    # identical — a host-only clear must never wipe a domain-scoped cookie
    # set moments earlier in the same response (confirmed against real Chrome
    # behavior in wallyverify.har: both Set-Cookie lines occur together and
    # the browser keeps the domain-scoped value).
    return f"{name}\x00{domain}\x00{'H' if host_only else 'D'}"


class Jar:
    """Domain-aware cookie jar keyed by (name, domain) — NOT name alone.

    Walmart sets the same cookie NAME (e.g. slToken, auth, CID) multiple times
    in a single response with DIFFERENT Domain scopes (narrow www.walmart.com
    vs broad .walmart.com), or clears an old-scoped one while setting a new one.
    A name-only jar collapses these into one slot and can silently keep the
    WRONG value. Storage is per (name, domain); header_for() picks the most
    specific match per name (host-only > longest matching domain) — mirroring
    real browser cookie-jar semantics, which never send two cookies with the
    same name in one Cookie header.
    """
    def __init__(self):
        self.c = {}  # "name\x00domain" -> {"name":.., "value":.., "domain":.., "host_only":bool}

    def set(self, name, value, domain="walmart.com", host_only=False):
        if value is not None:
            domain = domain.lstrip(".")
            self.c[_slot_key(name, domain, host_only)] = {"name": name, "value": value,
                                                          "domain": domain, "host_only": host_only}

    @staticmethod
    def _match(ck, host):
        d = ck["domain"]
        if ck["host_only"]:
            return host == d
        return host == d or host.endswith("." + d)

    def header_for(self, host):
        # gather all slots matching this host, then keep only the MOST SPECIFIC
        # slot per cookie name (host_only exact match wins, else longest domain)
        best = {}  # name -> (specificity, ck)
        for ck in self.c.values():
            if ck["value"] is None or not self._match(ck, host):
                continue
            specificity = (2 if ck["host_only"] else 1, len(ck["domain"]))
            name = ck["name"]
            if name not in best or specificity > best[name][0]:
                best[name] = (specificity, ck)
        return "; ".join(f"{name}={ck['value']}" for name, (_, ck) in best.items())

    def _apply_setcookie(self, sc, req_host):
        parts = sc.split(";")
        nv = parts[0].strip()
        if "=" not in nv:
            return
        name, value = nv.split("=", 1)
        name, value = name.strip(), value.strip()
        domain = None
        deleted = False
        for attr in parts[1:]:
            a = attr.strip()
            low = a.lower()
            if low.startswith("domain="):
                domain = a.split("=", 1)[1].strip().lstrip(".")
            elif low == "max-age=0":
                deleted = True
        effective_domain = domain if domain else req_host
        host_only = domain is None
        key = _slot_key(name, effective_domain, host_only)
        if deleted:
            self.c.pop(key, None)
            return
        self.c[key] = {"name": name, "value": value, "domain": effective_domain,
                       "host_only": domain is None}

    def update_from_forward(self, resp, req_host):
        hdrs = resp.get("headers") or {}
        for hk, hv in hdrs.items():
            if hk.lower() == "set-cookie":
                vals = hv if isinstance(hv, list) else [hv]
                for sc in vals:
                    self._apply_setcookie(sc, req_host)

    def names(self):
        """Set of distinct cookie NAMES held (any domain) — for logging/checks."""
        return {ck["name"] for ck in self.c.values()}

    def has(self, name):
        return name in self.names()


# ---------------- debug logging ----------------
# sess.log() used to be a bare print() -- no timestamp, no way to tell which
# session/proxy/email a line belonged to, and nothing survived past the
# terminal's scrollback. At real concurrency (dozens to hundreds of workers
# interleaving output) that made it impossible to reconstruct what actually
# happened for e.g. one specific stuck job, or to confirm/deny things like
# two workers sharing the same proxy at once. Kept as a single shared file
# handle (not reopened per line) with writes serialized by one lock -- cheap
# enough to not be a bottleneck at high worker counts, but still durable.
_debug_log_lock = threading.Lock()
_debug_log_handle = {"path": None, "file": None}
_SESSION_ID_RE = re.compile(r"session-([a-zA-Z0-9]+)")


def _short_proxy_tag(proxy):
    """Compact, credential-free identifier for a proxy line -- the
    proxy-haus sticky-session id if present (the actual thing that
    identifies which real mobile IP is in use), else host:port."""
    if not proxy:
        return "-"
    m = _SESSION_ID_RE.search(proxy)
    if m:
        return m.group(1)
    parts = proxy.split(":")
    return ":".join(parts[:2]) if len(parts) >= 2 else proxy[:20]


def _write_debug_log(path, line):
    with _debug_log_lock:
        if _debug_log_handle["path"] != path:
            if _debug_log_handle["file"]:
                try:
                    _debug_log_handle["file"].close()
                except Exception:
                    pass
            _debug_log_handle["file"] = open(path, "a", encoding="utf-8")
            _debug_log_handle["path"] = path
        _debug_log_handle["file"].write(line + "\n")
        _debug_log_handle["file"].flush()


# ---------------- session object ----------------
class WalmartSession:
    def __init__(self, session_id, user_agent, jar, verbose=True, debug_log_path=None):
        self.sid = session_id
        self.ua = user_agent
        self.sec_ua = sec_ch_ua_from_ua(user_agent)
        self.platform = platform_from_ua(user_agent)
        self.jar = jar
        self.debug_log_path = debug_log_path
        self.proxy = None           # set by the caller once bootstrapped
        self.current_email = None   # set by the caller when a job starts using this session
        self.verbose = verbose
        self.trace = []

    def set_identity(self, ua):
        """Update ua + derived sec_ua/platform TOGETHER, atomically -- never
        change one without the others. A holdcaptcha/gen() refresh returning
        a different UserAgent than the session started with used to just
        reassign self.ua alone, leaving sec_ua/platform (and the JA3 profile,
        fixed at TLS-session-init time) pointing at the OLD browser identity
        -- a User-Agent header, sec-ch-ua headers, and TLS fingerprint that
        each claim a different browser is a much stronger bot signal than
        never updating at all. Callers that also need the JA3 fingerprint to
        match (i.e. anything besides pinning it deliberately) should re-init
        the TLS session with a profile for this new `ua` and update
        self.sid too -- this method only handles the header-level triple."""
        self.ua = ua
        self.sec_ua = sec_ch_ua_from_ua(ua)
        self.platform = platform_from_ua(ua)

    def log(self, *a):
        if not self.verbose:
            return
        msg = " ".join(str(x) for x in a)
        line = (f"[{time.strftime('%H:%M:%S')}] [sid={self.sid[:8]}] "
                f"[proxy={_short_proxy_tag(self.proxy)}] [email={self.current_email or '-'}] {msg}")
        print(line)
        if self.debug_log_path:
            try:
                _write_debug_log(self.debug_log_path, line)
            except Exception:
                pass

    # ---- header builders (order from HAR2) ----
    def _idp_headers(self, op, gql_query_label, referer, page_url, content_len):
        # Per-request integrity invariants confirmed across every idp request in
        # wallyloginotp.har (2026-08-27):
        #   * wm_qos.correlation_id and x-o-correlation-id are the SAME value
        #   * baggage's tpid equals the traceparent value exactly
        # A real Chrome always ties these together. Sending independently-random
        # values (two corr_id() calls, a traceparent unrelated to baggage) is a
        # cheap server-side tell: a high-trust mobile IP is waved through anyway
        # (~63% on nexa) but a residential IP is scrutinised and blocked at
        # GetLoginOptions (0% on LiveProxies). Generate one of each and reuse.
        cid = corr_id()
        tp = traceparent()
        h = [
            ["Content-Length", str(content_len)],
            ["x-o-mart", "B2C"],
            ["x-o-gql-query", gql_query_label],
            ["sec-ch-ua-platform", self.platform],
            ["x-o-segment", "oaoh"],
            ["DEVICE_PROFILE_REF_ID", device_profile_ref_id()],
            ["sec-ch-ua", self.sec_ua],
            ["x-enable-server-timing", "1"],
            ["sec-ch-ua-mobile", ch_mobile()],
            ["baggage", f"requestTs={int(time.time()*1000)},tpid={tp}"],
            ["x-latency-trace", "1"],
            ["traceparent", tp],
            ["WM_MP", "true"],
            ["accept", "application/json"],
            ["Content-Type", "application/json"],
            ["X-APOLLO-OPERATION-NAME", op],
            ["tenant-id", TENANT],
            ["downlink", ch_downlink()],
            ["wm_qos.correlation_id", cid],
            ["x-o-platform", "rweb"],
            ["x-o-platform-version", PLATFORM_VERSION],
            ["accept-language", os.environ.get("WV_ACCEPT_LANG") or "en-CA"],
            ["x-o-ccm", "server"],
            ["x-o-bu", os.environ.get("WV_O_BU") or "WALMART-CA"],
            ["dpr", ch_dpr()],
            ["User-Agent", self.ua],
            ["WM_PAGE_URL", page_url],
            ["x-o-correlation-id", cid],
            ["Origin", "https://identity.walmart.com"],
            ["Sec-Fetch-Site", "same-origin"],
            ["Sec-Fetch-Mode", "cors"],
            ["Sec-Fetch-Dest", "empty"],
            ["Referer", referer],
            ["priority", "u=1, i"],
        ]
        return h

    def _home_headers(self, op, gql_query_label, referer, page_url, method="POST", content_len=None):
        # Same correlation-id invariant as _idp_headers: wm_qos.correlation_id ==
        # x-o-correlation-id on every www.walmart.com request (verified in
        # wallyloginotp.har). The home baggage is page-context, not W3C trace, so
        # it carries no tpid.
        cid = corr_id()
        h = []
        if method == "POST":
            h.append(["Content-Length", str(content_len if content_len is not None else 0)])
        h += [
            ["x-o-mart", "B2C"],
            ["x-o-gql-query", gql_query_label],
            ["sec-ch-ua-platform", self.platform],
            ["x-o-segment", "oaoh"],
            ["DEVICE_PROFILE_REF_ID", device_profile_ref_id()],
            ["device-memory", ch_mem()],
            ["sec-ch-dpr", ch_dpr()],
            ["x-enable-server-timing", "1"],
            ["sec-ch-ua-mobile", ch_mobile()],
            ["baggage", "trafficType=customer,deviceType=desktop,renderScope=CSR,webRequestSource=Browser,pageName=account"],
            ["x-latency-trace", "1"],
            ["traceparent", traceparent()],
            ["sec-ch-ua", self.sec_ua],
            ["WM_MP", "true"],
            ["accept", "application/json"],
            ["Content-Type", "application/json"],
            ["X-APOLLO-OPERATION-NAME", op],
            ["tenant-id", TENANT],
            ["downlink", ch_downlink()],
            ["wm_qos.correlation_id", cid],
            ["x-o-platform", "rweb"],
            ["x-o-platform-version", PLATFORM_VERSION],
            ["accept-language", os.environ.get("WV_ACCEPT_LANG") or "en-CA"],
            ["x-o-ccm", "server"],
            ["x-o-bu", os.environ.get("WV_O_BU") or "WALMART-CA"],
            ["wm-client-traceid", client_traceid()],
            ["sec-ch-device-memory", ch_mem()],
            ["dpr", ch_dpr()],
            ["User-Agent", self.ua],
            ["WM_PAGE_URL", page_url],
            ["x-o-correlation-id", cid],
        ]
        if method == "POST":
            h.append(["Origin", "https://www.walmart.com"])
        h += [
            ["Sec-Fetch-Site", "same-origin"],
            ["Sec-Fetch-Mode", "cors"],
            ["Sec-Fetch-Dest", "empty"],
            ["Referer", referer],
            ["priority", "u=1, i"],
        ]
        return h

    def _nav_headers(self, referer, sec_fetch_site="same-site"):
        h = [
            ["device-memory", ch_mem()],
            ["sec-ch-device-memory", ch_mem()],
            ["dpr", ch_dpr()],
            ["sec-ch-dpr", ch_dpr()],
            ["downlink", ch_downlink()],
            ["sec-ch-ua", self.sec_ua],
            ["sec-ch-ua-mobile", ch_mobile()],
            ["sec-ch-ua-platform", self.platform],
            ["Upgrade-Insecure-Requests", "1"],
            ["User-Agent", self.ua],
            ["Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7"],
            ["Sec-Fetch-Site", sec_fetch_site],
            ["Sec-Fetch-Mode", "navigate"],
            ["Sec-Fetch-User", "?1"],
            ["Sec-Fetch-Dest", "document"],
        ]
        if referer:
            h.append(["Referer", referer])
        h += [
            ["Accept-Encoding", "gzip"],   # gzip only: tls-client decodes it reliably
            ["Accept-Language", "en-CA,en;q=0.9"],
            ["priority", "u=0, i"],
        ]
        return h

    def visit_homepage(self):
        """GET www.walmart.com first, like a real browser, to collect the visitor/
        device cookies (vtc, bstc, xpa, _pxde, _m, ...) that lower login risk.
        Non-fatal: a failure here just means we proceed without those cookies."""
        try:
            resp = self._fwd(_HOME_HOST + "/", "GET",
                             self._nav_headers("", sec_fetch_site="none"))
            self.log(f"  [home] {resp.get('status')}  cookies now: {len(self.jar.names())}")
            return resp
        except Exception as e:
            self.log(f"  [home] skipped ({type(e).__name__}: {str(e)[:80]})")
            return None

    def harvest_visitor_cookies(self):
        """Hit a www home-graphql endpoint so the origin mints the visitor cookies
        (vtc, bstc, xpa, xpm, ...) that a real browser carries into login. The
        homepage alone gets Akamai-gated; the graphql path breaks through."""
        url = (_HOME_HOST + "/orchestra/home/graphql/shippingCountryList/"
               "fc56a9b8e0e3c9e7d6c2f1a0")  # hash need not resolve; edge still sets cookies
        try:
            r = self._fwd(url, "GET",
                          self._home_headers("shippingCountryList", "query shippingCountryList",
                                             "https://www.walmart.com/", "https://www.walmart.com/",
                                             method="GET"))
            self.log(f"  [harvest] {r.get('status')}  vtc={self.jar.has('vtc')} "
                     f"bstc={self.jar.has('bstc')}  total={len(self.jar.names())}")
        except Exception as e:
            self.log(f"  [harvest] skipped ({type(e).__name__})")

    def harvest_location_cookies(self):
        """GET the home Location graphql endpoint. 81 bytes on the wire, but the
        edge mints the cookies a real browser carries that harvest_visitor_cookies
        does NOT set -- notably _pxhd (PerimeterX device history), bm_sv (Akamai
        Bot Manager) and ACID (identity anchor). Measured from signin.har
        2026-09-13: this single call sets 26 cookies, 11 of which we were missing
        entirely at signInV2 time (we carried 15 of the browser's 40)."""
        # FULL persisted-query hash + ?variables. Ours was truncated at ...a527
        # (missing b0d0b7fe457818c5b349 and the query param), which is an unknown
        # query hash -> 403 -> ACID never set. Verified against signin.har
        # 2026-09-14: the browser's Location GET is 200 and sets ACID+bm_sv.
        url = ("https://www.walmart.com/orchestra/home/graphql/Location/"
               "26e4ca8c866334908ce825a5749f6aa13f772b98a527b0d0b7fe457818c5b349"
               "?variables=%7B%7D")
        try:
            # Match signin.har exactly: the browser issues this from a PRODUCT
            # page with renderScope=SSR. Our _home_headers hardcodes CSR/account,
            # and a "/" referer is inconsistent with sec-fetch-site: same-origin
            # -- the mismatch 403s, which is why ACID never gets set.
            ref = "https://www.walmart.com/ip/FNF/19965460207"
            hdrs = self._home_headers("Location", "query Location", ref, ref, method="GET")
            for kv in hdrs:
                if kv[0] == "baggage":
                    kv[1] = ("trafficType=customer,deviceType=desktop,renderScope=SSR,"
                             "webRequestSource=Browser,pageName=itemPage")
            r = self._fwd(url, "GET", hdrs)
            # print(), NOT self.log(): verify sessions are verbose=False, and a
            # muted harvest log left us blind to whether Akamai cookies landed.
            print(f"  [location] {r.get('status')} _pxhd={self.jar.has('_pxhd')} "
                  f"bm_sv={self.jar.has('bm_sv')} bm_mi={self.jar.has('bm_mi')} "
                  f"ak_bmsc={self.jar.has('ak_bmsc')} ACID={self.jar.has('ACID')} "
                  f"total={len(self.jar.names())}", flush=True)
            return r
        except Exception as e:
            self.log(f"  [location] skipped ({type(e).__name__})")
            return {"status": 0, "body": ""}

    # ---- low-level forward with block detection ----
    def _fwd(self, uri, method, headers, body=None, follow_redirects=None):
        host = urlparse(uri).netloc
        # inject the host-scoped Cookie header LAST (builders no longer add it)
        headers = list(headers) + [["Cookie", self.jar.header_for(host)]]
        sent_cookie = headers[-1][1]
        sent_names = [c.split("=", 1)[0].strip() for c in sent_cookie.split(";") if "=" in c]
        resp = tlsclient.forward(self.sid, uri, method=method, headers=headers,
                                 body=body, follow_redirects=follow_redirects)
        before = set(self.jar.c)
        self.jar.update_from_forward(resp, host)
        new_slots = set(self.jar.c) - before
        new_cookies = sorted({self.jar.c[k]["name"] for k in new_slots})
        # record Set-Cookie names AND full raw lines seen on this response
        setc = []
        setc_raw = []
        for hk, hv in (resp.get("headers") or {}).items():
            if hk.lower() == "set-cookie":
                vals = hv if isinstance(hv, list) else [hv]
                for sc in vals:
                    nv = sc.split(";", 1)[0].strip()
                    if "=" in nv:
                        setc.append(nv.split("=", 1)[0])
                        setc_raw.append(sc)
        self.trace.append({
            "uri": uri.split("?")[0],
            "method": method,
            "status": resp.get("status"),
            "sent_cookies": sent_names,
            "sent_cookie_string": sent_cookie,
            "sent_body": (body[:1500] if isinstance(body, str) else body),
            "set_cookie_names": setc,
            "set_cookie_raw": setc_raw,
            "new_in_jar": new_cookies,
            "resp_cookies_obj": sorted((resp.get("cookies") or {}).keys()),
            "resp_body": str(resp.get("body"))[:1500],
        })
        return resp

    @staticmethod
    def is_px_block(resp):
        if resp.get("status") == 412:
            return True
        body = resp.get("body") or ""
        if not isinstance(body, str):
            return False
        if '"appId"' in body and "PXu6b0qd2S" in body:
            return True
        # A DIFFERENT block shape (observed on long-lived reused sessions):
        # a plain JSON body redirecting to /blocked instead of the inline PX
        # challenge page -- previously invisible here, so it fell through to
        # a hard parse-error crash instead of triggering the refresh/retry
        # path like every other block does.
        if '"redirectUrl"' in body and "/blocked" in body:
            return True
        return False

    # ---- flow steps ----
    def prime_login_page(self, login_id):
        # ~90 KB GET of the identity login page, fetched every bootstrap/rebuild
        # to warm Akamai/F5 cookies for the IDP graphql domain. Gate it so we can
        # test dropping it (biggest single fetch after the homepage). Default on.
        if not config.load_settings().get("prime_login_page", True):
            return {"status": "skipped"}
        url = ("https://identity.walmart.com/account/login?client_id=" + config.WM_CLIENT_ID +
               "&redirect_uri=" + quote(config.WM_CALLBACK, safe="") +
               "&scope=" + quote(config.WM_SCOPE) + "&state=/")
        resp = self._fwd(url, "GET", self._nav_headers("https://www.walmart.com/"))
        self.log(f"  [prime] {resp.get('status')}  cookies now: {len(self.jar.names())}")
        return resp

    def _idp_post(self, op, label, variables, query, referer, page_url):
        body = json.dumps({"query": query, "variables": variables})
        headers = self._idp_headers(op, label, referer, page_url, len(body))
        resp = self._fwd(IDP_URL, "POST", headers, body=body)
        return resp

    def get_login_options(self, login_id, challenge):
        ref = ("https://identity.walmart.com/account/login?client_id=" + config.WM_CLIENT_ID)
        variables = {"input": {"loginId": login_id, "loginIdType": "EMAIL", "ssoOptions": sso(challenge)}}
        resp = self._idp_post("GetLoginOptions", "query GetLoginOptions", variables,
                              Q_GET_LOGIN_OPTIONS, ref, ref)
        return resp

    def generate_email_otp(self, login_id, challenge):
        ref = "https://identity.walmart.com/account/signin/withotpchoice"
        variables = {"input": {"loginId": login_id, "loginIdType": "EMAIL",
                               "otpOperation": "OTP_EMAIL_SIGN_IN", "ssoOptions": sso(challenge)}}
        return self._idp_post("GenerateOtp", "mutation GenerateOtp", variables,
                              Q_GENERATE_OTP, ref, ref)

    # ---- password reset (recovers USER_AUTH_FAIL / PASSWORD_MISSING accounts) ----
    def get_reset_options(self, login_id, challenge):
        ref = "https://identity.walmart.com/account/forgotpassword?client_id=" + config.WM_CLIENT_ID
        variables = {"input": {"loginId": login_id, "loginIdType": "EMAIL", "ssoOptions": sso(challenge)}}
        return self._idp_post("GetResetOptions", "query GetResetOptions", variables,
                              Q_GET_RESET_OPTIONS, ref, ref)

    def generate_reset_otp(self, login_id, challenge):
        ref = "https://identity.walmart.com/account/forgotpassword?client_id=" + config.WM_CLIENT_ID
        variables = {"input": {"loginId": login_id, "loginIdType": "EMAIL",
                               "otpOperation": "OTP_EMAIL_RESET", "ssoOptions": sso(challenge)}}
        return self._idp_post("GenerateOtp", "mutation GenerateOtp", variables,
                              Q_GENERATE_OTP, ref, ref)

    def validate_reset_otp(self, login_id, otp_code, challenge):
        ref = "https://identity.walmart.com/account/verifyitsyou?client_id=" + config.WM_CLIENT_ID
        variables = {"input": {"loginId": login_id, "loginIdType": "EMAIL", "otpCode": otp_code,
                               "otpOperation": "OTP_EMAIL_RESET", "ssoOptions": sso(challenge)}}
        return self._idp_post("validateOtp", "mutation validateOtp", variables,
                              Q_VALIDATE_OTP, ref, ref)

    def reset_password(self, login_id, new_password, challenge):
        ref = "https://identity.walmart.com/account/resetpassword?client_id=" + config.WM_CLIENT_ID
        variables = {"input": {"loginId": login_id, "loginIdType": "EMAIL", "password": new_password,
                               "otpOperation": "OTP_EMAIL_RESET", "ssoOptions": sso(challenge)},
                     "includePhoneInfo": True}
        return self._idp_post("resetPassword", "mutation resetPassword", variables,
                              Q_RESET_PASSWORD, ref, ref)

    def signin_with_otp(self, login_id, otp_code, challenge):
        ref = "https://identity.walmart.com/account/signin/otponly"
        variables = {"input": {"loginId": login_id, "loginIdType": "EMAIL", "otpCode": otp_code,
                               "otpOperation": "OTP_EMAIL_SIGN_IN", "rememberMe": True,
                               "ssoOptions": sso(challenge)}, "includePhoneInfo": True}
        return self._idp_post("SignInWithOTP", "mutation SignInWithOTP", variables,
                              Q_SIGNIN_OTP, ref, ref)

    def signin_v2_password(self, login_id, password, challenge):
        ref = "https://identity.walmart.com/account/verifyitsyou"
        variables = {"input": {"loginId": login_id, "password": password, "rememberMe": True,
                               "useCase": "STEP_UP_REQUIRED", "ssoOptions": sso(challenge)},
                     "includeSuggestedPhoneNumbers": False}
        return self._idp_post("signInV2", "mutation signInV2", variables,
                              Q_SIGNIN_V2, ref, ref)

    def signin_v2_with_retry(self, login_id, password, challenge, proxy=None, gen_data=None,
                             max_hc=4):
        """signInV2 with escalating retry for generic (non-STEP_UP) errors like
        SOMETHING_WENT_WRONG, which could be a transient glitch OR a soft PX
        flag that is_px_block() doesn't catch (no 412/appId marker, still a 200
        with a vague GraphQL error). Order: (1) plain resubmit — free, covers
        transient glitches; (2) PX holdcaptcha refresh + resubmit — covers a
        soft PX flag on this session. Returns (resp, auth_code) — auth_code is
        None if all attempts failed."""
        def _try():
            r = self.signin_v2_password(login_id, password, challenge)
            if self.is_px_block(r):
                return r, None, "px_block"
            try:
                d = json.loads(r["body"])["data"]["signInV2"]
            except Exception:
                return r, None, "parse_error"
            auth_code = (d.get("authCode") or {}).get("authCode")
            if auth_code:
                return r, auth_code, None
            errs = d.get("errors") or []
            if any(e.get("code") == "STEP_UP_REQUIRED" for e in errs):
                return r, None, "step_up_required"  # not retryable — different factor needed
            return r, None, "generic_error"

        # /holdcaptcha CONSUMES the `data` it is handed and returns a FRESH one.
        # Chaining therefore means carrying that new token forward -- replaying
        # the original token (what this did before) can only ever work once, and
        # measured 2026-09-14 it produced 18 real refreshes against 196
        # "unavailable" over 214 attempts, i.e. depths 2-4 were always dead.
        # pipeline.py:729-732 already does this correctly for double-init.
        import pxclient
        chain = {"data": gen_data}
        # One re-gen per two rungs: a fresh gen is a billed unit, and at 4 rungs
        # x 40 workers an uncapped fallback would run away with quota.
        max_regens = max(1, max_hc // 2)

        chain["regens"] = 0

        def _apply(resp):
            """Put a gen/holdcaptcha cookie bundle on the jar. True if anything landed."""
            got = False
            for k, v in pxclient.px_cookies_from(resp).items():
                if v:
                    self.jar.set(k, v)
                    got = True
            if resp.get("data"):
                chain["data"] = resp["data"]
            elif got:
                chain["data"] = ""
            return got

        def _refresh():
            """One ladder rung: holdcaptcha, falling back to a fresh gen.

            /holdcaptcha is measured unreliable -- 32-44% success across every
            run on 2026-09-14, and a controlled probe the same day returned
            /gen 5/6 ok vs /holdcaptcha 1/5 (4x 'NaN'). Without a fallback a
            failed rung silently degrades into resubmitting the SAME flagged
            cookie, which is exactly the behaviour this ladder exists to stop.
            A re-gen costs one extra billed unit, so it is capped per ladder.
            """
            if not proxy:
                return False
            import pxclient
            if chain["data"]:
                st, hc = pxclient.holdcaptcha(proxy, chain["data"])
                if isinstance(hc, dict) and not hc.get("error") and _apply(hc):
                    return True
            # holdcaptcha refused (usually 'NaN') -- mint a brand-new cookie.
            if chain["regens"] >= max_regens:
                return False
            chain["regens"] += 1
            st, g = pxclient.gen(proxy)
            if isinstance(g, dict) and not g.get("error") and _apply(g):
                print(f"  [signInV2] hc failed -- re-gen {chain['regens']}/{max_regens} minted a fresh cookie", flush=True)
                return True
            return False

        # signInV2 used to get ONE holdcaptcha (attempt 3 only), while
        # GenerateOtp got four via _with_px_retry -- and a real px_block fell
        # through to a PLAIN resubmit, refreshing nothing. That asymmetry, not
        # a poisoned IP, is what produced 435 signInV2 blocks against 25 at
        # GenerateOtp in the depth-4 run (2026-09-14): deep-laddering one step
        # just pushed every failure onto the next unladdered step. Parallax's
        # docs say to chain holdcaptcha and reuse until blocked, so give this
        # call the same ladder every other PX-gated call gets.
        # max_hc arrives from the caller -- WalmartSession has no .settings, so
        # reading one here silently pinned the depth and made the knob dead.
        r, auth_code, reason = _try()
        attempt = 0          # bound up front: max_hc < 0 yields zero iterations,
                             # and the success branch below reads `attempt`.
        for attempt in range(1, max_hc + 2):
            if auth_code or reason == "step_up_required":
                return r, auth_code
            if attempt > max_hc:
                break
            # A px_block MUST be refreshed before resubmitting -- resubmitting
            # the same flagged cookie is what "attempt 2 plain resubmit" did.
            if reason == "px_block" or attempt > 1:
                # print(), NOT self.log(): pipeline.py builds the session with
                # verbose=False, so self.log() is silent -- which already cost
                # us the double-init diagnostics once. A ladder you cannot see
                # is indistinguishable from a ladder that never runs.
                if _refresh():
                    print(f"  [signInV2] attempt {attempt} ({reason}) -- hc refresh {attempt}/{max_hc}, retrying", flush=True)
                else:
                    print(f"  [signInV2] attempt {attempt} ({reason}) -- hc refresh unavailable, plain resubmit", flush=True)
            else:
                print(f"  [signInV2] attempt {attempt} failed ({reason}), plain resubmit", flush=True)
            r, auth_code, reason = _try()
        if not auth_code and reason != "step_up_required":
            print(f"  [signInV2] gave up after {max_hc} hc refreshes ({reason})", flush=True)
        elif auth_code:
            print(f"  [signInV2] RECOVERED after {attempt} hc refresh(es)", flush=True)
        return r, auth_code

    def exchange_token(self, auth_code):
        params = {"state": "/", "client_id": config.WM_CLIENT_ID,
                  "redirect_uri": config.WM_CALLBACK, "scope": config.WM_SCOPE,
                  "code": auth_code, "action": "SignIn", "rm": "true"}
        url = "https://www.walmart.com/account/verifyToken?" + urlencode(params)
        # Do NOT follow the 307: the 307 itself sets auth/CID/SPID/customer, and
        # following it fetches a huge page that breaks the tls-client decoder (520).
        resp = self._fwd(url, "GET", self._nav_headers("https://identity.walmart.com/"),
                         follow_redirects=False)
        loc = ""
        for hk, hv in (resp.get("headers") or {}).items():
            if hk.lower() == "location":
                loc = hv if isinstance(hv, str) else (hv[0] if hv else "")
        self.log(f"  [verifyToken] {resp.get('status')} loc={loc[:60]!r}  session cookies: "
                 f"auth={self.jar.has('auth')} CID={self.jar.has('CID')} customer={self.jar.has('customer')}")
        return resp

    def get_phone_info(self):
        variables = {"input": {"shouldGetSuggestedPhoneNumbers": False,
                               "ssoOptions": {"clientId": config.WM_CLIENT_ID,
                                              "callbackUrl": config.WM_CALLBACK, "scope": config.WM_SCOPE}}}
        url = ("https://www.walmart.com/orchestra/home/graphql/getPhoneInfo/" +
               HOME_HASHES["getPhoneInfo"] + "?" + urlencode({"variables": json.dumps(variables)}))
        ref = "https://www.walmart.com/account/profile"
        headers = self._home_headers("getPhoneInfo", "query getPhoneInfo", ref, ref, method="GET")
        return self._fwd(url, "GET", headers)

    def check_assertion_update_phone(self):
        """GET CheckAssertionUpdatePhone. Gates MODIFY (replacing an existing
        verified phone): fails with SESSION_ELEVATION_REQUIRED until the session
        is step-up-verified via factor_verify_password()."""
        url = ("https://www.walmart.com/orchestra/home/graphql/CheckAssertionUpdatePhone/" +
               HOME_HASHES["CheckAssertionUpdatePhone"] + "?" + urlencode({"variables": "{}"}))
        ref = "https://www.walmart.com/account/profile"
        headers = self._home_headers("CheckAssertionUpdatePhone", "query CheckAssertionUpdatePhone",
                                     ref, ref, method="GET")
        return self._fwd(url, "GET", headers)

    def get_step_up_login_options(self):
        variables = {"input": {"assuranceLevel": "AUTHENTICATION_ASSERTION_LEVEL_2",
                               "ssoOptions": {"clientId": config.WM_CLIENT_ID,
                                              "callbackUrl": config.WM_CALLBACK, "scope": config.WM_SCOPE}}}
        url = ("https://www.walmart.com/orchestra/home/graphql/GetStepUpLoginOptions/" +
               HOME_HASHES["GetStepUpLoginOptions"] + "?" + urlencode({"variables": json.dumps(variables)}))
        ref = "https://www.walmart.com/account/profile"
        headers = self._home_headers("GetStepUpLoginOptions", "query GetStepUpLoginOptions",
                                     ref, ref, method="GET")
        return self._fwd(url, "GET", headers)

    def factor_verify_password(self, password):
        """Session step-up: re-verify password to elevate the session so it's
        allowed to modify an already-verified phone number."""
        variables = {"input": {"password": password,
                               "ssoOptions": {"clientId": config.WM_CLIENT_ID,
                                              "callbackUrl": config.WM_CALLBACK, "scope": config.WM_SCOPE}}}
        url = "https://www.walmart.com/orchestra/home/graphql/factorVerifyPassword/" + HOME_HASHES["factorVerifyPassword"]
        ref = "https://www.walmart.com/account/profile"
        body = json.dumps({"variables": variables})
        headers = self._home_headers("factorVerifyPassword", "mutation factorVerifyPassword", ref, ref,
                                     method="POST", content_len=len(body))
        return self._fwd(url, "POST", headers, body=body)

    def modify_validated_full_phone(self, phone, otp_code, country_code="1", iso_country="US"):
        """The real commit mutation for MODIFY (replacing an existing verified
        phone) — NOT ValidateOTP. Smaller payload: no phoneNumber/loginIdType.

        country_code/iso_country default to US so every existing caller is
        unchanged. See generate_phone_otp for why they are parameters at all."""
        variables = {"input": {"otpCode": otp_code,
                               "nonProfilePhoneNumber": {"number": phone, "countryCode": country_code, "isoCountryCode": iso_country},
                               "otpOperation": "OTP_PHONE_MODIFY",
                               "gepAdditionalInfo": {"disclaimerText": DISCLAIMER},
                               "ssoOptions": {"clientId": config.WM_CLIENT_ID,
                                              "callbackUrl": config.WM_CALLBACK, "scope": config.WM_SCOPE}}}
        url = "https://www.walmart.com/orchestra/home/graphql/modifyValidatedFullPhone/" + HOME_HASHES["modifyValidatedFullPhone"]
        ref = "https://www.walmart.com/account/profile"
        body = json.dumps({"variables": variables})
        headers = self._home_headers("modifyValidatedFullPhone", "mutation modifyValidatedFullPhone", ref, ref,
                                     method="POST", content_len=len(body))
        return self._fwd(url, "POST", headers, body=body)

    def elevate_session_for_phone_modify(self, password):
        """Run the full step-up gate for MODIFY: CheckAssertionUpdatePhone ->
        (if needed) factorVerifyPassword -> CheckAssertionUpdatePhone again.
        Returns True if the session is elevated (checkPassed) and safe to proceed."""
        r = self.check_assertion_update_phone()
        try:
            d = json.loads(r["body"])
        except Exception:
            return False
        errs = d.get("errors") or []
        already_ok = bool((d.get("data") or {}).get("checkAssertion", {}).get("updatePhone") or {})
        if already_ok and not errs:
            ca = d["data"]["checkAssertion"]["updatePhone"]
            if (ca.get("result") or {}).get("checkPassed"):
                self.log("  [elevate] already elevated")
                return True
        needs_elevation = any(e.get("extensions", {}).get("code") == "SESSION_ELEVATION_REQUIRED" for e in errs)
        if not needs_elevation:
            self.log(f"  [elevate] unexpected CheckAssertionUpdatePhone response: {str(r.get('body'))[:200]}")
            return False
        self.get_step_up_login_options()  # matches browser sequence; informational
        rv = self.factor_verify_password(password)
        try:
            dv = json.loads(rv["body"])
            completed = dv["data"]["factorVerify"]["password"]["result"]["factorVerifyCompleted"]
        except Exception:
            completed = False
        if not completed:
            self.log(f"  [elevate] factorVerifyPassword failed: {str(rv.get('body'))[:200]}")
            return False
        r2 = self.check_assertion_update_phone()
        try:
            d2 = json.loads(r2["body"])
            passed = d2["data"]["checkAssertion"]["updatePhone"]["result"]["checkPassed"]
        except Exception:
            passed = False
        self.log(f"  [elevate] post-factorVerify checkPassed={passed}")
        return bool(passed)

    def generate_phone_otp(self, phone, has_existing_phone, country_code="1", iso_country="US"):
        """Ask Walmart to text an OTP to `phone`.

        countryCode/isoCountryCode used to be hardcoded "1"/"US". That was OUR
        assumption, not Walmart's requirement: measured 2026-08-11, Walmart
        accepts a foreign dial code here and delivers the SMS normally --
        verified end-to-end on real accounts with Colombia (+57, $0.0825) and
        the UK (+44, $0.0825) against $0.1912 for a US/Canada number. The
        hardcode was the only thing keeping us on expensive NANP stock.

        Defaults are unchanged so any caller that doesn't pass them behaves
        exactly as before."""
        op_variant = ("OTP_PHONE_MODIFY", "profile") if has_existing_phone else ("OTP_PHONE_COLLECT", "account")
        variables = {"input": {"loginIdType": "EMAIL", "otpOperation": op_variant[0],
                               "otpChannel": "PHONE_TEXT", "useCase": op_variant[1],
                               "phoneNumber": phone,
                               "nonProfilePhoneNumber": {"number": phone, "countryCode": country_code, "isoCountryCode": iso_country},
                               "ssoOptions": {"clientId": config.WM_CLIENT_ID,
                                              "callbackUrl": config.WM_CALLBACK, "scope": config.WM_SCOPE}}}
        url = "https://www.walmart.com/orchestra/home/graphql/GenerateOtp/" + HOME_HASHES["GenerateOtp"]
        ref = "https://www.walmart.com/account/profile"
        body = json.dumps({"variables": variables})
        headers = self._home_headers("GenerateOtp", "mutation GenerateOtp", ref, ref,
                                     method="POST", content_len=len(body))
        return self._fwd(url, "POST", headers, body=body)

    def validate_phone_otp(self, phone, otp_code, has_existing_phone,
                            country_code="1", iso_country="US"):
        """Commit the code. MUST be given the SAME country_code/iso_country
        that generate_phone_otp used -- a mismatch reads to Walmart as a
        different number and fails with "phone number is not valid"."""
        otp_op = "OTP_PHONE_MODIFY" if has_existing_phone else "OTP_PHONE_COLLECT"
        variables = {"input": {"loginIdType": "EMAIL", "otpCode": otp_code, "phoneNumber": phone,
                               "nonProfilePhoneNumber": {"number": phone, "countryCode": country_code, "isoCountryCode": iso_country},
                               "otpOperation": otp_op,
                               "gepAdditionalInfo": {"disclaimerText": DISCLAIMER},
                               "ssoOptions": {"wasConsentCaptured": True, "clientId": config.WM_CLIENT_ID,
                                              "callbackUrl": config.WM_CALLBACK, "scope": config.WM_SCOPE}}}
        url = "https://www.walmart.com/orchestra/home/graphql/ValidateOTP/" + HOME_HASHES["ValidateOTP"]
        ref = "https://www.walmart.com/account/profile"
        body = json.dumps({"variables": variables})
        headers = self._home_headers("ValidateOTP", "mutation ValidateOTP", ref, ref,
                                     method="POST", content_len=len(body))
        return self._fwd(url, "POST", headers, body=body)
