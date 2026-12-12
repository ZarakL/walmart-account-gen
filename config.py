"""Central config + proxy/settings loader for the Walmart phone-verifier CLI."""
import os
import json
import random
import threading

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PX_API_KEY_FILE = os.path.join(BASE_DIR, "pxApiKey.txt")


def load_px_api_key():
    if not os.path.exists(PX_API_KEY_FILE):
        raise FileNotFoundError(f"{PX_API_KEY_FILE} not found — put your ParallaxSystems PX API key there.")
    with open(PX_API_KEY_FILE, encoding="utf-8") as f:
        key = f.read().strip()
    if not key:
        raise ValueError(f"{PX_API_KEY_FILE} is empty.")
    return key


# ---- PX cookie-mint provider hotswap ----
# "parallax" or "clearcaptcha". pxclient.py reads this and dispatches every
# gen()/holdcaptcha()/usage()/px_cookies_from() call to the matching backend --
# every caller (pipeline.py, walmart.py, run_batch.py, ...) only ever imports
# pxclient, so flipping this one string is the entire hotswap.
PX_PROVIDER = "parallax"

# ---- ParallaxSystems PX API ----
PX_TOKEN = load_px_api_key()
PX_BASE = "https://api.parallaxsystems.io"
PX_SITE = "walmart"          # confirmed valid via /usage -> HTTP 200
PX_REGION = "com"            # walmart.com
PX_PROXYREGION = "us"        # LiveProxies lv_us zone

# ---- ClearCaptcha PX API (px3 endpoint) ----
# Walmart's PX sensor mints _px3/_pxvid/pxcts (confirmed against the HAR
# capture), so px3 is the correct ClearCaptcha endpoint -- px2 only mints the
# legacy _px2 cookie for older sites. Both are actually the SAME HTTP
# endpoint (/captcha/px_global); the doc page you pick just tells you which
# cookie shape to expect back.
CLEARCAPTCHA_BASE = "http://api.clearcaptcha.com"
CLEARCAPTCHA_PXAPPID = "PXu6b0qd2S"        # Walmart's PX appId, from the HAR
CLEARCAPTCHA_REFERER = "https://www.walmart.com/"
CLEARCAPTCHA_TAG = "v8.6.6"                # doc's example tag -- UNVERIFIED, confirm with a live test call
CLEARCAPTCHA_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")  # keep in sync with TLS_PROFILE
CLEARCAPTCHA_MAX_CONCURRENT = 2  # bruteforce-tested at 50 (2026-08-04): busy-retry alone does NOT save you --
                                  # their backend degrades to returning empty/malformed HTTP 200 bodies under
                                  # that load, not just "busy" errors. 2 is the real ceiling, back to it.

# ---- Local TLS-client microservice (Parallax v1.4.0 binary) ----
# NOTE: this is unrelated to which PX_PROVIDER mints cookies -- it's the local
# JA3-forwarding proxy, and ClearCaptcha has no equivalent of its own. Every
# provider's cookies still get forwarded to Walmart through this same binary.
# WV_TLS_BASE lets a second instance point at its own tls-client binary on a
# different port. Sharing one binary between instances also works (sessions are
# isolated by session id), so override this only if you actually run two.
TLS_BASE = os.environ.get("WV_TLS_BASE", "http://127.0.0.1:3000")
TLS_PROFILE = "chrome_146_PSK"   # pair with the Chrome UA that /gen returns

# ---- Walmart identity / OAuth constants (from HAR analysis) ----
WM_CLIENT_ID = os.environ.get("WV_CLIENT_ID") or "0b0aa478-7a54-45a7-b166-6065a0a66c56"
WM_SCOPE = "openid email offline_access"
WM_CALLBACK = os.environ.get("WV_CALLBACK") or "https://advertising.walmart.com/ca/signin/walmart/verifyToken"
WM_STATE = os.environ.get("WV_STATE") or "/"
# CA sends a fresh UUID as state; US sent "/". See _apply_ca_signup.py
WM_STATE_IS_UUID = (os.environ.get("WV_STATE_UUID") or "1") == "1"
WM_PLATFORM_VERSION = "usweb-1.290.0"

# ---- File layout (all relative to this directory) ----
# WV_PROXY_FILE overrides the pool, so alternative providers can be measured
# end-to-end (PX clean-rate AND Walmart's Inkiru check) without editing files.
# Clean-rate alone doesn't decide a pool: an ISP range can pass PX and still
# fail Inkiru, which mobile ranges reportedly clear more easily.
PROXY_FILE = os.environ.get("WV_PROXY_FILE") or os.path.join(BASE_DIR, "proxies.txt")
API_KEY_FILE = os.path.join(BASE_DIR, "apiKey.txt")
IMAP_ACCOUNTS_FILE = os.path.join(BASE_DIR, "imap_accounts.txt")
AYCD_API_KEY_FILE = os.path.join(BASE_DIR, "aycdApiKey.txt")
SETTINGS_FILE = os.path.join(BASE_DIR, "settings.json")


def load_aycd_api_key():
    """Unlike the other *_API_KEY loaders, this one doesn't raise -- AYCD is
    an optional fallback OTP source, not a hard requirement to start the
    app. Returns "" if the file is missing or empty."""
    if not os.path.exists(AYCD_API_KEY_FILE):
        return ""
    with open(AYCD_API_KEY_FILE, encoding="utf-8") as f:
        return f.read().strip()

# WV_SHARD isolates one process's state files so several verify processes can
# run side-by-side in ONE directory without racing on each other's files (the
# multiprocessing scale-out; see run_scaled.py). Empty by default -> every path
# below is byte-for-byte the original, so single-instance behavior is unchanged.
_SHARD = os.environ.get("WV_SHARD", "")
ACCOUNTS_FILE = os.environ.get("WV_ACCOUNTS_FILE") or os.path.join(BASE_DIR, f"accounts{_SHARD}.txt")
ACCOUNTS_VERIFIED_FILE = os.path.join(BASE_DIR, f"accounts_verified{_SHARD}.txt")
# Accounts that ALREADY had a phone on file when we signed in. They are not
# failures and they are not ours to re-verify -- replacing a phone Walmart
# already trusts spends a number and a rent for no gain -- so they are moved
# aside on detection rather than run through the verify flow.
ACCOUNTS_ALREADY_VERIFIED_FILE = os.path.join(BASE_DIR, f"alreadyVerified{_SHARD}.txt")
ACCOUNTS_INVALID_FILE = os.path.join(BASE_DIR, f"accounts_invalid{_SHARD}.txt")
ACCOUNTS_SMS_FILE = os.path.join(BASE_DIR, f"accounts_sms{_SHARD}.txt")
ACCOUNTS_NOSMS_FILE = os.path.join(BASE_DIR, f"accounts_nosms{_SHARD}.txt")
FAILCOUNT_FILE = os.path.join(BASE_DIR, f"fail_counts{_SHARD}.json")

# ---- Create Accounts mode (careers.walmart.com signup) ----
SKIPPED_FILE = os.path.join(BASE_DIR, "Skipped.txt")      # addresses no OTP source can ever
                                                           # receive mail for (not in the AYCD
                                                           # account, no IMAP fallback enabled)
EMAILS_FILE = os.path.join(BASE_DIR, "emails.txt")        # input work list, one email per line
GENERATED_FILE = os.path.join(BASE_DIR, "Generated.txt")  # output, email:password per line
GENERATED_SMS_FILE = os.path.join(BASE_DIR, "GeneratedSMS.txt")  # gen+verify one-shot: account
                                                                 # made AND phone-verified
ALREADY_GENERATED_FILE = os.path.join(BASE_DIR, "AlreadyGenerated.txt")  # emails that already
                                                                          # had a Walmart account
                                                                          # (no password -- not ours)

DEFAULT_SETTINGS = {
    "max_workers": 50,
    "sms_workers": 160,  # separate pool draining the SMS rent/verify queue --
                       # SMS rental doesn't touch PX at all, so it runs at its
                       # own concurrency instead of sharing the login pool's
                       # slots. Sizing: ~57s of worker time per account at
                       # cap 4 (mostly the 60s wait on numbers that never
                       # receive), so sustaining 10k/hr needs ~157. At the old
                       # 60 the SMS stage silently capped the whole pipeline
                       # at ~3,800/hr regardless of how fast login ran.
    "sms_service": "WalmartVOIP",
    # ---- SMS provider selection (see sms_provider.py) ----
    # "ohmyotp" (dev.oh-my-otp.com) or "smsonline" (sms-online.pro). Both stay
    # available; US Walmart stock and price move on both providers, so being
    # able to switch without a code change is the point.
    "sms_provider": "ohmyotp",
    "sms_online_service": "wr",      # Walmart on sms-online.pro
    "sms_online_country": 187,       # 187 USA, 36 Canada (54 Mexico has no "wr")
    "sms_online_max_price": "",      # "" = pay retail; set a cap to use the
                                     # free-price market (Canada floor ~$0.06
                                     # vs $0.195 retail, measured 2026-08-10)
    "sms_online_operator": "",       # "" = any
    # ---- HeroSMS (hero-sms.com) ----
    # Cheapest verified source at $0.0825/number, vs $0.1912 on sms-online.pro
    # Canada. Walmart accepts foreign dial codes (measured 2026-08-11), so the
    # cheap non-US catalogue is usable -- see hero.py and walmart.py's
    # generate_phone_otp. NANP stock on this provider is advertised but not
    # real (Canada lists 500k, fills 0/8), so the chain is deliberately
    # non-NANP.
    "hero_service": "wr",
    "hero_country_chain": [33, 16],  # Colombia first (faster + higher success
                                      # rate), UK as fallback (4x the stock)
    "hero_max_price": 0.09,          # ceiling; both links fill flat at $0.0825
    # Hard budget on numbers spent per account. Only rents that actually
    # issued a number count -- stock-outs are free. Stops an account that
    # can never verify from renting indefinitely.
    # Measured 2026-08-11 against hero's ~58% Colombia delivery rate:
    #   cap 2 -> 82% of accounts get a code, 21 AYCD codes wasted per 100 verified
    #   cap 4 -> 97%,                         3 wasted per 100 verified
    # An abandoned number is cancelled and REFUNDED, so extra tries cost only
    # ~9s of SMS-worker time each. The account that gets dropped, however, has
    # already spent an AYCD code -- and AYCD is the tightest ceiling we have --
    # so a low cap trades a free resource for a scarce one. Past 4 it is
    # diminishing returns (99% at 5).
    "sms_max_rents_per_account": 4,
    # An account that already has a phone on file is moved to
    # alreadyVerified.txt instead of being run through the flow. Set False to
    # go back to REPLACING the existing phone (the old behaviour), which costs
    # a rent and a number per account for no net gain.
    "skip_accounts_with_phone": True,
    "sms_stock_retry_base_sec": 10,
    "imap_poll_interval_sec": 3,
    "imap_wait_timeout_sec": 180,
    "sms_poll_interval_sec": 5,
    # Give up on a silent number instead of holding it for the full 20-minute
    # rental. A dead number otherwise pins an SMS worker for 20 minutes, and a
    # large share never receive. Every real code we have observed landed in
    # 5-26s, so 60s is already generous.
    #
    # NOTE the interaction with refunds: hero's minActivationTime is 120s, so
    # a cancel at 60s comes back EARLY_CANCEL_DENIED and the money is NOT
    # returned at that moment. sms_provider.sweep_cancellable() retries those
    # once the hold elapses -- the CLI runs it on a background sweeper during
    # verify runs. Without that sweeper a 60s timeout would silently pay for
    # every number it abandoned.
    "sms_wait_timeout_sec": 60,
    "sms_sweep_interval_sec": 60,   # how often to retry refused cancels
    "commit_retry_attempts": 5,
    "commit_retry_delay_sec": 1.0,
    "permanent_failure_threshold": 3,
    "px_holdcaptcha_on_block": True,
    "careers_workers": 25,       # session-pool size for Create Accounts mode
    "careers_max_retries": 10,   # full-rebuild retries per email before giving up
    "careers_otp_timeout_sec": 600,  # 10min -- matches how long Walmart's OTP code stays
                                      # valid; separate from imap_wait_timeout_sec (phone-
                                      # verifier flow) so this doesn't change that flow's wait
    "aycd_enabled": True,        # whether the AYCD Inbox fallback is checked at all
    # Reject a Parallax /gen whose UA Chrome/Edge major is ABOVE this and
    # re-draw (see pipeline._gen_ua_too_new). Parallax randomly mints
    # not-yet-released versions (e.g. 152 while stable is 151) and PX blocks
    # those 100% at GetLoginOptions regardless of header consistency
    # (measured 2026-08-27: v151 7/7 pass, v152 0/3). Raise as Chrome stable
    # advances; 0 disables the filter.
    "max_chrome_major": 151,
    # DOUBLE-INIT (see pipeline._session_from_gen): after gen, wait
    # holdcaptcha_pace_sec then call /holdcaptcha to upgrade the cookie to a
    # validated one before login -- mirrors Refract's two "Initializing"
    # phases. The pace matters: Parallax registers the gen solve async, so an
    # immediate holdcaptcha returns NaN (measured 0/6 immediate vs 4/8 at 8s).
    "double_init_holdcaptcha": True,
    "holdcaptcha_pace_sec": 8,
    "careers_fixed_password": "",  # "" -> a fresh random password per account.
                                    # Set a string to use that ONE password for every
                                    # account created. Edited via Settings, which
                                    # validates it against Walmart's complexity rules
                                    # first. Either way the password actually used is
                                    # recorded per-account in Generated.txt.
}


# ---------------- settings ----------------
_settings_lock = threading.Lock()


def load_settings():
    with _settings_lock:
        if not os.path.exists(SETTINGS_FILE):
            save_settings(DEFAULT_SETTINGS)
            return dict(DEFAULT_SETTINGS)
        try:
            with open(SETTINGS_FILE, encoding="utf-8") as f:
                s = json.load(f)
        except Exception:
            s = {}
        merged = dict(DEFAULT_SETTINGS)
        merged.update(s)
        return merged


def save_settings(settings):
    with _settings_lock:
        with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
            json.dump(settings, f, indent=2)


# ---------------- SMS API key ----------------
def load_api_key():
    if not os.path.exists(API_KEY_FILE):
        raise FileNotFoundError(f"{API_KEY_FILE} not found — put your oh-my-otp API key there.")
    with open(API_KEY_FILE, encoding="utf-8") as f:
        key = f.read().strip()
    if not key:
        raise ValueError(f"{API_KEY_FILE} is empty.")
    return key


# ---------------- proxies ----------------
def _parse_proxy_line(line):
    """LiveProxies format 'host:port:user:pass' -> 'http://user:pass@host:port'.
    Also accepts an already-formed 'http://...' line as-is."""
    line = line.strip()
    if not line or line.startswith("#"):
        return None
    if line.startswith("http://") or line.startswith("https://"):
        return line
    parts = line.split(":")
    if len(parts) != 4:
        return None
    host, port, user, pw = parts
    return f"http://{user}:{pw}@{host}:{port}"


def load_proxies(path=None):
    path = path or PROXY_FILE
    if not os.path.exists(path):
        raise FileNotFoundError(f"{path} not found — put your proxy list there.")
    with open(path, "r", encoding="utf-8") as f:
        out = [p for p in (_parse_proxy_line(l) for l in f) if p]
    if not out:
        raise ValueError(f"{path} has no usable proxy lines.")
    return out


_SESSION_ALPHABET = "abcdefghijklmnopqrstuvwxyz0123456789"


def _fresh_session(proxy):
    """Give each draw a NEVER-USED exit IP by minting a new session label.

    Measured 2026-09-11 across 132,687 proxy uses (_fpjoin.txt), success rate
    by how many times that session had already been presented:

        1st use 7.56%  |  2nd 5.71%  |  3rd 4.14%  |  4th 1.96%  |  5th+ 1.74%

    A monotonic ~4x decay. ProxyPool deals without replacement but RESHUFFLES
    on exhaustion, so against a 100k-line file every draw past the first cycle
    is a repeat -- ~25% of all draws were. Inkiru tracks the IP, not the device
    profile (JA3/UA within a family measured flat), so those repeats are close
    to wasted attempts.

    Providers whose session label is arbitrary (nexa: "...__session-xxxx__
    lifetime-120...") hand out a fresh IP for a fresh label, so substituting a
    random one drives reuse to zero without needing a larger file.

    Anything WITHOUT that marker is returned untouched -- bart's
    "B_83164_US___90_r9z9J3s0O7A8" encodes no session we may invent, and
    rewriting it would simply break the credential.
    """
    if not proxy or "session-" not in proxy:
        return proxy
    # A/B, INTERLEAVED. Minting every draw looked catastrophic on a before/after
    # split (4.73% -> 0.00%, z=-3.66), but that comparison straddled a falling
    # yield trend AND three other changes landed within minutes of it, so it is
    # not trustworthy -- the same cross-window trap that has produced false
    # verdicts repeatedly here. Minting only half the draws puts both arms in
    # the SAME window, pool and clock, so only the mint differs.
    #
    # Minted tokens are 9 chars starting "zz"; file tokens are 8 chars, so
    # _fpjoin can separate the arms unambiguously after the fact.
    # MINTING DISABLED 2026-09-11. It went live at 18:13 and mix.nexa yield fell
    # 6.30% (17:00) -> 0.00% (18:00+) with every session PX-blocked at SignUp(1)
    # and holdcaptcha NaN-ing on the refresh. A brand-new exit IP has no Parallax
    # solve history, which is the plausible mechanism. The interleaved A/B could
    # not settle it (control 0/41 vs minted 0/53 -- both arms dead, far too thin),
    # and with the order needing to finish there is no time to power it properly.
    # Reverting to the configuration that last actually produced.
    #
    # The reuse FINDING still stands (1st use 7.56% -> 4th 1.96% over 132,687
    # draws); it is only this remedy that is unproven. Revisit with a real A/B
    # when there is headroom.
    return proxy
    if random.random() < 0.5:
        return proxy                      # control arm: reuse the file's token
    head, _sep, rest = proxy.partition("session-")
    cut = len(rest)
    for sep in ("__", ":", "@"):
        i = rest.find(sep)
        if i != -1 and i < cut:
            cut = i
    # 9 chars, "zz"-prefixed. File tokens are 8 chars, so this is what makes the
    # two A/B arms separable in _fpjoin after the fact. Without the marker both
    # arms look identical in the log and the experiment is unreadable.
    token = "zz" + "".join(random.choice(_SESSION_ALPHABET) for _ in range(7))
    return head + "session-" + token + rest[cut:]


class ProxyPool:
    """Thread-safe proxy picker: a shuffled deck, dealt without replacement
    until exhausted, then reshuffled -- NOT sequential round-robin (deal
    order is randomized every cycle, per the original random-not-round-robin
    requirement), but no proxy can repeat until every other one has been
    handed out once.

    Plain random.choice() (with replacement) let two concurrent callers draw
    the IDENTICAL proxy line at the same time often enough to matter: these
    are STICKY-SESSION mobile proxies (one line = one real mobile IP for its
    TTL), so two workers drawing the same line means two different PX cookie
    mints happening through the same IP at once -- confirmed live as the
    actual cause of a wall of holdcaptcha/'NaN' blocks even with clean
    proxies loaded. At 300 concurrent workers over 1000 proxies the expected
    number of simultaneous same-proxy collisions is ~300^2/(2*1000) = 45
    pairs -- not an edge case. The deck guarantees zero such collisions as
    long as concurrent draws stay under the pool size."""
    def __init__(self, path=None):
        self._proxies = load_proxies(path)
        self._lock = threading.Lock()
        self._deck = []

    def get(self):
        with self._lock:
            if not self._deck:
                self._deck = list(self._proxies)
                random.shuffle(self._deck)
            return _fresh_session(self._deck.pop())

    def __len__(self):
        return len(self._proxies)


_pool = None
_pool_init_lock = threading.Lock()


def next_proxy():
    """Backward-compatible single accessor — draw from the shared deck.

    The lazy singleton init below used to race: with many workers all
    calling this for the first time within the same instant (a batch's
    startup burst), multiple threads could see `_pool is None` before any
    of them finished constructing one, each building its OWN independent
    ProxyPool (own independent shuffled deck of the same file) -- whichever
    assignment happened last won as the module-level singleton, but the
    others had already popped a card from their own soon-discarded deck.
    That didn't matter when this was plain random.choice() (no uniqueness
    guarantee to break), but it directly defeats ProxyPool's whole point
    now -- confirmed live as two different bootstraps drawing the identical
    proxy line seconds apart despite proxies.txt itself having zero
    duplicates. Double-checked locking makes the singleton actually single."""
    global _pool
    if _pool is None:
        with _pool_init_lock:
            if _pool is None:
                _pool = ProxyPool()
    return _pool.get()


if __name__ == "__main__":
    ps = load_proxies()
    print(f"loaded {len(ps)} proxies")
    print("example:", ps[0])
    print("settings:", load_settings())
