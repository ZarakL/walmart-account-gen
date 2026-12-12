"""Client for the HeroSMS virtual-number API (hero-sms.com).

Protocol notes (verified live 2026-08-11):

    base    https://hero-sms.com/stubs/handler_api.php
    auth    api_key as a QUERY PARAMETER
    style   SMS-Activate compatible -- HeroSMS is SMS-Activate's successor and
            kept the protocol, so this mirrors smsonline.py almost exactly.

    A browser User-Agent is REQUIRED on every request. Without one the host
    answers 403 Forbidden even for getBalance, which reads like a dead key.

    Walmart is service code "wr" (getServicesList works here and returns
    {"code":"wr","name":"Walmart"} -- unlike sms-online.pro, where it 400s).

WHY THIS PROVIDER, AND WHY NON-US NUMBERS
    walmart.py used to hardcode countryCode "1"/"US". That was our assumption,
    not Walmart's rule. Measured 2026-08-11, Walmart accepts a foreign dial
    code and delivers the SMS normally, which unlocks the cheap catalogue:

        Colombia (+57)   $0.0825   8/8 rents filled, flat price
        UK       (+44)   $0.0825   8/8 rents filled, flat price
        vs sms-online.pro Canada   $0.1912   <- what we were paying

    Both were verified end-to-end on real Walmart accounts (Colombia last4
    9756 in 10s; UK last4 9168 in 21s). Colombia additionally delivered a real
    Walmart SMS on 6/6 incidental probes.

    NANP stock is a mirage here exactly as it is on GrizzlySMS: Canada
    advertises 476,864 Walmart numbers and fills 0/8; USA advertises 33,045
    and fills 0/8. Treat listed `count` as marketing, not inventory.

RATE LIMITS
    Measured 2026-08-11: 64 concurrent / 256 requests -> zero 429s, 196 rps,
    p50 0.25s; 40 rps sustained for 20s -> 788/788 ok. There is deliberately
    NO client-side throttle here. GrizzlySMS needed one (it 429'd at 8
    concurrent); Hero does not, and a 0.25s global lock would have capped the
    whole verify pipeline at 4 rps.
"""
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = "https://hero-sms.com/stubs/handler_api.php"
KEY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "heroApiKey.txt")
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36")

WALMART_SERVICE = "wr"

COUNTRY_COLOMBIA = 33
COUNTRY_UK = 16
COUNTRY_USA = 187
COUNTRY_CANADA = 36
COUNTRY_MEXICO = 54

# country id -> (display name, dial code, ISO 3166-1 alpha-2)
# The dial code is not cosmetic: it is what gets sent to Walmart as
# nonProfilePhoneNumber.countryCode, and it is how the national number is
# sliced out of the E.164 string the provider returns.
COUNTRIES = {
    COUNTRY_COLOMBIA: ("Colombia", "57", "CO"),
    COUNTRY_UK: ("United Kingdom", "44", "GB"),
    COUNTRY_USA: ("USA", "1", "US"),
    COUNTRY_CANADA: ("Canada", "1", "CA"),
    COUNTRY_MEXICO: ("Mexico", "52", "MX"),
    # 2026-12-04 delivery test set (all listed <= $0.10 for service wr)
    39: ("Argentina", "54", "AR"),
    151: ("Chile", "56", "CL"),
    56: ("Spain", "34", "ES"),
    43: ("Germany", "49", "DE"),
    78: ("France", "33", "FR"),
    48: ("Netherlands", "31", "NL"),
    15: ("Poland", "48", "PL"),
    117: ("Portugal", "351", "PT"),
    86: ("Italy", "39", "IT"),
    65: ("Peru", "51", "PE"),
    4: ("Philippines", "63", "PH"),
    6: ("Indonesia", "62", "ID"),
}
COUNTRY_NAMES = {cid: meta[0] for cid, meta in COUNTRIES.items()}

_activations = {}          # national phone -> {id, cost, country, dial, iso, at}
_act_lock = threading.Lock()


def load_key():
    if not os.path.exists(KEY_FILE):
        raise FileNotFoundError(f"{KEY_FILE} not found -- put your HeroSMS API key there.")
    with open(KEY_FILE, encoding="utf-8") as f:
        key = f.read().strip()
    if not key:
        raise ValueError(f"{KEY_FILE} is empty.")
    return key


# ---- multi-account (round-robin two Hero accounts to double the per-account
# rate-limit headroom). The account that RENTS a number must poll/cancel it, so
# get_number stamps the chosen key onto the activation and sms_code/set_status
# reuse it. Backward-compatible: with only heroApiKey.txt present it behaves
# exactly as before (a single-key list).
KEY_FILE2 = os.path.join(os.path.dirname(os.path.abspath(__file__)), "heroApiKey2.txt")
KEY_FILE3 = os.path.join(os.path.dirname(os.path.abspath(__file__)), "heroApiKey3.txt")
# Secondary SMS provider (tiger-sms), used ONLY as a fallback when hero cannot
# supply a number. A number rented from tiger must be polled/refunded on tiger,
# so get_number stamps the base onto the activation (see _base_for).
SECONDARY_BASE = "https://api.tiger-sms.com/stubs/handler_api.php"
SECONDARY_KEY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tigerApiKey.txt")
_rr_lock = threading.Lock()


def _secondary_key():
    try:
        with open(SECONDARY_KEY_FILE, encoding="utf-8") as f:
            k = f.read().strip()
        return k or None
    except Exception:
        return None
_rr_i = 0


def load_keys():
    keys = [load_key()]
    for _kf in (KEY_FILE2, KEY_FILE3):
        if os.path.exists(_kf):
            with open(_kf, encoding="utf-8") as f:
                k = f.read().strip()
            if k and k not in keys:
                keys.append(k)
    return keys


def _next_key(keys):
    global _rr_i
    with _rr_lock:
        k = keys[_rr_i % len(keys)]
        _rr_i += 1
    return k


def _key_for(phone):
    with _act_lock:
        e = _activations.get(str(phone))
    return (e or {}).get("key")


def _base_for(phone):
    with _act_lock:
        e = _activations.get(str(phone))
    return (e or {}).get("base")   # None -> _call uses the primary hero BASE


# --- optional proxy routing for hero API calls -------------------------------
# Normally hero calls go direct (from our server IP). Setting `hero_proxy_file`
# in settings routes each call through a random proxy from that list, to test
# whether the NO_BALANCE throttle is IP-based (proxy helps) or key-based (it
# does not). A dead proxy falls back to direct so reliability is unaffected.
_hero_px_cache = {"path": None, "mtime": 0, "list": []}
_hero_px_lock = threading.Lock()


def _hero_proxies():
    try:
        import config
        path = config.load_settings().get("hero_proxy_file")
    except Exception:
        path = None
    if not path or not os.path.exists(path):
        return []
    with _hero_px_lock:
        mt = os.path.getmtime(path)
        if _hero_px_cache["path"] != path or _hero_px_cache["mtime"] != mt:
            out = []
            for l in open(path, encoding="utf-8", errors="replace"):
                p = l.strip().split(":")
                if len(p) >= 4:
                    out.append(f"http://{p[2]}:{':'.join(p[3:])}@{p[0]}:{p[1]}")
                elif len(p) == 2:
                    out.append(f"http://{p[0]}:{p[1]}")
            _hero_px_cache.update({"path": path, "mtime": mt, "list": out})
        return _hero_px_cache["list"]


def _open(req, timeout):
    pool = _hero_proxies()
    if pool:
        import random
        px = random.choice(pool)
        try:
            opener = urllib.request.build_opener(
                urllib.request.ProxyHandler({"http": px, "https": px}))
            return opener.open(req, timeout=timeout)
        except (urllib.error.HTTPError,):
            raise
        except Exception:
            pass  # dead proxy -> fall through to direct
    return urllib.request.urlopen(req, timeout=timeout)


def _call(action, timeout=45, key=None, base=None, **params):
    """(http_status, body_text). Never raises on an HTTP error code -- this
    API signals plenty of ordinary outcomes with a non-200 plus a JSON body
    (e.g. 409 OTP_RECEIVED on a cancel).

    `key` pins the call to a specific Hero account. Omitted -> primary key
    (read-only/global calls). Rent/poll/cancel pass an explicit key so the
    account that rented a number is the one that polls and refunds it."""
    q = {"api_key": key or load_key(), "action": action}
    q.update({k: v for k, v in params.items() if v is not None})
    url = (base or BASE) + "?" + urllib.parse.urlencode(q)
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
    try:
        with _open(req, timeout) as r:
            return r.status, r.read().decode("utf-8", "replace").strip()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace").strip()[:300]
    except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
        return 0, f"NETWORK_ERROR:{e}"


def country_meta(country):
    """(name, dial, iso) for a country id, falling back to US so an unknown
    id degrades to today's behaviour instead of raising mid-run."""
    return COUNTRIES.get(int(country), (str(country), "1", "US"))


def _national(raw, dial):
    """E.164 digits -> the national number Walmart wants.

    Walmart takes the country code as its own field, so the number must NOT
    repeat it. Colombia comes back as 573236557984 and must be sent as
    3236557984 with countryCode "57"; sending the full string fails the commit
    with "phone number is not valid", which looks like a rejected number and
    is really a formatting bug (same trap as smsonline._national).

    UK is a SECOND instance of the same trap: hero's raw number is dial-code
    + trunk-0 + subscriber, e.g. 4407516776804, not the correct 447516776804.
    A number in true E.164/international form never carries the national
    trunk prefix ("0" in the UK, France, Germany, etc.) right after the dial
    code -- confirmed live 2026-09-15, 5/5 UK commits failed identically with
    'phone number is not valid' until this was found. Stripping it here is
    the correct international-dialing rule generally, not UK-specific, and
    does nothing to countries (Colombia) whose raw format never had it."""
    p = "".join(ch for ch in str(raw) if ch.isdigit())
    if dial and p.startswith(dial) and len(p) > len(dial):
        p = p[len(dial):]
        if p.startswith("0"):
            p = p[1:]
        return p
    # NANP fallback: 11 digits starting with 1
    return p[1:] if len(p) == 11 and p.startswith("1") else p


# ---- read-only ----------------------------------------------------------

def _parse_balance(st, body):
    if st == 200 and body.startswith("ACCESS_BALANCE:"):
        try:
            return float(body.split(":", 1)[1])
        except ValueError:
            return None
    return None


def key_balance(k):
    """Balance for ONE hero key, or None if the call failed."""
    return _parse_balance(*_call("getBalance", key=k))


def tiger_balance():
    """Balance on the tiger-sms fallback account, or None if unconfigured."""
    k = _secondary_key()
    if not k:
        return None
    return _parse_balance(*_call("getBalance", key=k, base=SECONDARY_BASE))


def key_balances():
    """[(label, balance-or-None), ...] for every hero key + the tiger fallback,
    so callers can show the real per-account split instead of one opaque sum
    (and, critically, include tiger -- which balance() below leaves out)."""
    out = []
    for i, k in enumerate(load_keys(), 1):
        out.append((f"hero{i}", key_balance(k)))
    out.append(("tiger", tiger_balance()))
    return out


def balance():
    """Total available balance across all configured Hero accounts.
    (Excludes tiger -- it is a different provider; see key_balances().)"""
    total = None
    for k in load_keys():
        b = key_balance(k)
        if b is not None:
            total = (total or 0.0) + b
    return total


def stock(service=WALMART_SERVICE, country=COUNTRY_COLOMBIA):
    """(cost, listed_count). listed_count is advertising, not inventory --
    see the module docstring. Only a real rent proves availability."""
    st, body = _call("getPrices", service=service, country=country)
    try:
        e = json.loads(body).get(str(country), {}).get(service) or {}
        return e.get("cost"), e.get("count")
    except Exception:
        return None, None


def true_price(service=WALMART_SERVICE, country=COUNTRY_COLOMBIA):
    """Live floor price at zero cost: bid below any real price and the server
    replies WRONG_MAX_PRICE:<price> without renting anything."""
    st, body = _call("getNumberV2", service=service, country=country, maxPrice=0.0001)
    if body.startswith("WRONG_MAX_PRICE:"):
        try:
            return float(body.split(":", 1)[1])
        except ValueError:
            return None
    return None


# ---- rent / poll / release ----------------------------------------------

def get_number(service=WALMART_SERVICE, country=COUNTRY_COLOMBIA, max_price=None,
               operator=None, allow_secondary=True):
    """Rent one number from ONE country.

    Returns (status, dict) shaped like smsapi/smsonline get_number, plus the
    country_code/iso_country the caller must hand to walmart.py:
        success -> {"success": True, "PhoneNumber": "3236557984",
                    "country_code": "57", "iso_country": "CO", ...}
        failure -> {"success": False, "detail": "<marker>"}

    max_price is a ceiling. Unlike GrizzlySMS -- where a cap became the price
    (Australia billed exactly the $0.10 cap, Anguilla billed $2.1953 against a
    $0.0130 listing) -- Hero filled at a flat $0.0825 across 16 consecutive
    rents regardless of cap. Still pass one; an uncapped bid has no ceiling.
    """
    name, dial, iso = country_meta(country)
    # Round-robin across accounts; if the chosen one is out of balance, fall
    # through to the others so one drained account doesn't stall the run.
    keys = load_keys()
    start = _next_key(keys)
    order = [start] + [k for k in keys if k != start]
    st, body, used_key, used_base = None, None, order[0], None
    for used_key in order:
        st, body = _call("getNumberV2", key=used_key, base=None, service=service,
                         country=country, maxPrice=max_price, operator=operator)
        _b = str(body)
        # Fall through to the next key on any refusal that is scoped to THIS
        # ACCOUNT, not to the provider. A 403 BANNED is the important one: hero
        # suspends a specific key/country/service triple ("scope":"specific"),
        # and this loop used to break on it, aborting the rental while other
        # keys were happily rentable. Measured 2026-09-11 mid-outage:
        #   key1 UK BANNED(715s) | key2 UK RENTABLE | key3 UK RENTABLE
        # so one rental call in three was thrown away for nothing. Price floors
        # differ per account too (key3 wanted >$0.15 on USA while others did
        # not), so WRONG_MAX_PRICE is likewise worth retrying elsewhere.
        # NO_NUMBERS is NOT here: stock is provider-wide, so another key cannot
        # help and the country chain already handles it.
        _keyscoped = ("BANNED" in _b or "suspended" in _b.lower() or st == 403
                      or "NO_BALANCE" in _b or "NO_MONEY" in _b
                      or "WRONG_MAX_PRICE" in _b)
        if not _keyscoped:
            break
    # Fallback to the secondary provider (tiger) for THIS country when hero
    # yields no number (stock-out / error). With the settings chain [33,16]
    # the effective order becomes hero-CO -> tiger-CO -> hero-UK -> tiger-UK.
    if allow_secondary and not (st == 200 and str(body).startswith("{")):
        _tk = _secondary_key()
        if _tk:
            used_key, used_base = _tk, SECONDARY_BASE
            st, body = _call("getNumberV2", key=used_key, base=used_base, service=service,
                             country=country, maxPrice=max_price, operator=operator)
    if st == 200 and body.startswith("{"):
        try:
            d = json.loads(body)
        except ValueError:
            return st, {"success": False, "detail": body[:160]}
        raw = str(d.get("phoneNumber") or "")
        act_id = d.get("activationId")
        phone = _national(raw, dial)
        if phone and act_id is not None:
            with _act_lock:
                _activations[phone] = {"id": act_id, "cost": d.get("activationCost"),
                                       "country": int(country), "dial": dial,
                                       "iso": iso, "at": time.time(), "raw": raw,
                                       "key": used_key, "base": used_base}
            try:  # carrier-vs-delivery analysis: phone|operator|cost|epoch
                with _act_lock:
                    open("_rented_ops.txt", "a", encoding="utf-8").write(
                        f"{phone}|{d.get('activationOperator')}|{d.get('activationCost')}|{time.time():.0f}" + chr(10))
            except Exception:
                pass
            return st, {"success": True, "PhoneNumber": phone, "raw_number": raw,
                        "rental_minutes": 20, "activation_id": act_id,
                        "cost": d.get("activationCost"),
                        "country": int(country), "country_name": name,
                        "country_code": dial, "iso_country": iso,
                        "operator": d.get("activationOperator")}
    return st, {"success": False, "detail": body[:200], "country": int(country),
                "country_name": name}


def _id_for(phone):
    with _act_lock:
        e = _activations.get(str(phone))
    return e["id"] if e else None


def meta_for(phone):
    """(country_code, iso_country) for a rented number, so the commit can be
    sent with the same pair generate used. Defaults to US if unknown."""
    with _act_lock:
        e = _activations.get(str(phone))
    return (e["dial"], e["iso"]) if e else ("1", "US")


def sms_code(phone):
    act_id = _id_for(phone)
    if act_id is None:
        return 0, {"status": "unknown", "detail": "no activation for that number"}
    st, body = _call("getStatus", key=_key_for(phone), base=_base_for(phone), id=act_id)
    if body.startswith("STATUS_OK:"):
        return st, {"status": "new_code", "code": body.split(":", 1)[1].strip()}
    if body.startswith("STATUS_WAIT_RETRY:"):
        return st, {"status": "waiting", "previous_code": body.split(":", 1)[1].strip()}
    if body in ("STATUS_WAIT_CODE", "STATUS_WAIT_RESEND"):
        return st, {"status": "waiting"}
    if body == "STATUS_CANCEL":
        return st, {"status": "cancelled"}
    if st != 200:
        return st, {"status": "waiting", "detail": body[:120]}
    return st, {"status": "unknown", "detail": body[:120]}


def set_status(phone, status):
    """1 = ready, 3 = resend, 6 = finish (code was good), 8 = cancel+refund."""
    act_id = _id_for(phone)
    if act_id is None:
        return 0, "no activation for that number"
    return _call("setStatus", key=_key_for(phone), base=_base_for(phone), id=act_id, status=status)


def finish(phone):
    """Close a used activation out. Also the correct call for an activation
    that CANNOT be cancelled because a code already landed (see cancel_sms)."""
    st, body = set_status(phone, 6)
    with _act_lock:
        _activations.pop(str(phone), None)
    return st, {"finished": "ACCESS_ACTIVATION" in str(body), "detail": str(body)[:160]}


def cancel_sms(phone):
    """Cancel and refund. Two refusals matter, and they need OPPOSITE handling:

    EARLY_CANCEL_DENIED (409) -- an activation cannot be released for its
        first 120s (the response carries minActivationTime). The mapping is
        KEPT so sweep_cancellable() can retry once the hold elapses; dropping
        it would strand the number and lose the money.

    OTP_RECEIVED (409) -- a code already arrived, so there is nothing to
        refund and cancelling is refused permanently. Retrying forever would
        leak the activation, so close it out with finish() instead. Measured
        2026-08-11: six probe numbers each received a real Walmart SMS after
        the caller had already moved on, and every cancel was refused.
    """
    st, body = set_status(phone, 8)
    text = str(body)
    ok = "ACCESS_CANCEL" in text
    if "OTP_RECEIVED" in text:
        _st, fin = finish(phone)
        return st, {"cancelled": False, "detail": "OTP_RECEIVED -- finished instead",
                    "retry_later": False, "finished": fin.get("finished")}
    if ok or text == "no activation for that number":
        with _act_lock:
            _activations.pop(str(phone), None)
    return st, {"cancelled": ok, "detail": text[:160],
                "retry_later": "EARLY_CANCEL_DENIED" in text}


def sweep_cancellable(min_age_sec=130):
    """Retry the cancels that EARLY_CANCEL_DENIED refused. Call periodically
    from a long run: without it, every rent whose GenerateOtp failed stays
    open until it times out and is billed. Default is just past Hero's
    published 120s minActivationTime."""
    now = time.time()
    with _act_lock:
        due = [p for p, e in _activations.items() if now - e["at"] >= min_age_sec]
    freed = 0
    for phone in due:
        _st, r = cancel_sms(phone)
        if r.get("cancelled"):
            freed += 1
    return freed


def active_activations():
    """Hero wraps the list differently from the SMS-Activate original:
        {"status":"success","data":[],"activeActivations":{"rows":[...]}}
    Handle a bare array too, in case that changes back."""
    st, body = _call("getActiveActivations")
    try:
        d = json.loads(body)
    except Exception:
        return []
    if isinstance(d, list):
        return d
    if isinstance(d, dict):
        aa = d.get("activeActivations")
        if isinstance(aa, dict):
            return aa.get("rows") or aa.get("row") or []
        if isinstance(aa, list):
            return aa
        if isinstance(d.get("data"), list) and d["data"]:
            return d["data"]
    return []


if __name__ == "__main__":
    print("balance: $%s" % balance())
    for cid in (COUNTRY_COLOMBIA, COUNTRY_UK, COUNTRY_USA, COUNTRY_CANADA, COUNTRY_MEXICO):
        name, dial, iso = country_meta(cid)
        cost, count = stock(country=cid)
        print(f"  {name:<16} +{dial:<3} {iso}  cost={cost}  listed={count}")
