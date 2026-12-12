"""Client for the sms-online.pro virtual-number API.

Protocol notes (verified live 2026-08-10, the docs page is a JS SPA that
renders nothing useful to a fetcher):

    base    https://sms-online.pro/stubs/handler_api.php
    auth    api_key as a QUERY PARAMETER, not a header
    style   SMS-Activate compatible: ?api_key=..&action=..&<params>
            Responses are bare colon-delimited strings, not JSON, except
            getNumberV2/getPrices/getCountries which return JSON.

    Walmart service code is "wr". There is no documented way to discover
    that: `getServicesList` answers BAD_ACTION and the docs never show the
    code. It came from an undocumented catalogue endpoint the site's own
    frontend uses:  https://sms-online.pro/api/service/list

    Country ids: USA 187, Canada 36. Mexico (54) does NOT offer "wr".

    Prices measured 2026-08-10:
        USA     retail $0.2375   79,460 total / 46,929 physical
        Canada  retail $0.1950   91,920 total / 11,795 physical
        Canada free-price floor  $0.0600 with 180,103 numbers offered

This module deliberately mirrors smsapi.py's function signatures --
get_number/sms_code/cancel_sms keyed by PHONE NUMBER -- so pipeline.py can
use either provider without changes. sms-online.pro keys everything by an
ACTIVATION ID instead, so the mapping is kept here (see _activations).
"""
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import config

BASE = "https://sms-online.pro/stubs/handler_api.php"
KEY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "smsOnlineApiKey.txt")

COUNTRY_USA = 187
COUNTRY_CANADA = 36
WALMART_SERVICE = "wr"

# phone -> {"id": activation id, "cost": float, "at": epoch}. sms-online.pro
# addresses an activation by id; pipeline.py addresses it by phone number.
_activations = {}
_act_lock = threading.Lock()


def load_key():
    if not os.path.exists(KEY_FILE):
        raise FileNotFoundError(f"{KEY_FILE} not found -- put your sms-online.pro API key there.")
    with open(KEY_FILE, encoding="utf-8") as f:
        key = f.read().strip()
    if not key:
        raise ValueError(f"{KEY_FILE} is empty.")
    return key


def _national(phone):
    """Strip the NANP country code so callers get a bare 10-digit number.

    MEASURED 2026-08-10: this provider returns 11 digits with the leading 1
    ("14385545070"), while oh-my-otp returned 10 ("4794831877"). walmart.py
    sends whatever it is given as `nonProfilePhoneNumber.number` alongside a
    hardcoded `countryCode: "1"`, so the 11-digit form double-counts the
    country code. GenerateOtp tolerates it -- the SMS is delivered -- but the
    commit rejects it with BAD_REQUEST "phone number is not valid", which
    reads exactly like the number being foreign and is not.
    """
    p = "".join(ch for ch in str(phone) if ch.isdigit())
    return p[1:] if len(p) == 11 and p.startswith("1") else p


def _call(action, timeout=30, **params):
    """Returns (http_status, body_text). Never raises on an HTTP error code --
    this API signals most failures with a 200 and a marker string."""
    q = {"api_key": load_key(), "action": action}
    q.update({k: v for k, v in params.items() if v is not None})
    url = BASE + "?" + urllib.parse.urlencode(q)
    req = urllib.request.Request(url, headers={"Accept": "*/*"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace").strip()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace").strip()[:200]
    except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
        return 0, f"NETWORK_ERROR:{e}"


# ---- read-only endpoints -------------------------------------------------

def balance():
    """Returns float dollars, or None if the response didn't parse."""
    st, body = _call("getBalance")
    if st == 200 and body.startswith("ACCESS_BALANCE:"):
        try:
            return float(body.split(":", 1)[1])
        except ValueError:
            return None
    return None


def stock(service=WALMART_SERVICE, country=COUNTRY_USA):
    """(cost, count, physical_count) for one service/country, or (None,)*3."""
    st, body = _call("getPrices", country=country, service=service)
    if st != 200:
        return None, None, None
    try:
        entry = json.loads(body).get(str(country), {}).get(service) or {}
    except ValueError:
        return None, None, None
    return entry.get("cost"), entry.get("count"), entry.get("physicalCount")


_MEMO_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sms_price_memo.json")
_memo_lock = threading.Lock()


def _memo_key(service, country):
    return f"{service}@{country}"


def remember_price(service, country, cost):
    """Record what a rent ACTUALLY cost.

    Neither published figure predicts it (see the note on max_price below), so
    the only trustworthy price is the last one paid. Persisted so the settings
    screen can show it before you spend anything."""
    if cost is None:
        return
    try:
        with _memo_lock:
            memo = {}
            if os.path.exists(_MEMO_FILE):
                with open(_MEMO_FILE, encoding="utf-8") as f:
                    memo = json.load(f)
            memo[_memo_key(service, country)] = {"cost": float(cost), "at": time.time()}
            with open(_MEMO_FILE, "w", encoding="utf-8") as f:
                json.dump(memo, f, indent=2)
    except Exception:
        pass


def last_paid(service=WALMART_SERVICE, country=COUNTRY_USA):
    """(cost, age_seconds) of the last real rent, or (None, None)."""
    try:
        with open(_MEMO_FILE, encoding="utf-8") as f:
            e = json.load(f).get(_memo_key(service, country))
        return (e["cost"], time.time() - e["at"]) if e else (None, None)
    except Exception:
        return None, None


def free_price_ladder(service=WALMART_SERVICE, country=COUNTRY_USA, top=8):
    """[(price, numbers_offered), ...] from getTopCountriesByService.

    WARNING -- this is NOT buyable stock for a given service+country, and it
    must not be presented as a price you can pay. Measured 2026-08-10: the
    Canada ladder advertised $0.0600 with 180,103 numbers, yet caps of $0.08,
    $0.13, $0.16, $0.185 and $0.19 ALL returned NO_NUMBERS, while $0.22 filled
    instantly at $0.1912. Kept only for diagnostics."""
    st, body = _call("getTopCountriesByService", service=service, freePrice="true")
    if st != 200 or not body.startswith("{"):
        return []
    try:
        data = json.loads(body)
    except ValueError:
        return []
    for entry in data.values():
        if entry.get("country") == country:
            fm = entry.get("freePriceMap") or {}
            return sorted(((float(p), n) for p, n in fm.items()))[:top]
    return []


_CATALOGUE_URL = "https://sms-online.pro/api/service/list"


def find_services(query, limit=15):
    """Search the service catalogue by name -> [(code, name, price, stock)].

    The documented API has no services listing (`getServicesList` answers
    BAD_ACTION), so service codes are undiscoverable through it. This is the
    endpoint the site's own frontend uses, and it is how "wr" was resolved."""
    try:
        req = urllib.request.Request(_CATALOGUE_URL,
                                     headers={"Accept": "application/json",
                                              "User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=30) as r:
            payload = json.loads(r.read().decode("utf-8", "replace"))
        items = payload.get("data") if isinstance(payload, dict) else payload
        if not isinstance(items, list):
            return []
    except Exception:
        return []
    q = (query or "").strip().lower()
    hits = [i for i in items if q in str(i.get("serviceName", "")).lower()]
    hits.sort(key=lambda i: (str(i.get("serviceName", "")) != q, str(i.get("serviceName", ""))))
    return [(i.get("service"), i.get("serviceName"), i.get("priceAmount"),
             i.get("availablePhonesAmount")) for i in hits[:limit]]


COUNTRY_NAMES = {COUNTRY_USA: "USA", COUNTRY_CANADA: "Canada"}


def countries_for(service=WALMART_SERVICE, ids=(COUNTRY_USA, COUNTRY_CANADA)):
    """[(id, name, retail_cost, total, physical, cheapest_free_price)] so the
    settings screen can show what is actually buyable before you pick."""
    out = []
    for cid in ids:
        cost, count, phys = stock(service, cid)
        ladder = free_price_ladder(service, cid, top=1)
        out.append((cid, COUNTRY_NAMES.get(cid, str(cid)), cost, count, phys,
                    ladder[0][0] if ladder else None))
    return out


# ---- rent / poll / release ----------------------------------------------

def get_number(service=WALMART_SERVICE, country=COUNTRY_USA, max_price=None,
                operator=None):
    """Rent one number.

    max_price is REQUIRED in practice, and it is a CEILING, not the price.

    MEASURED 2026-08-10, same service ("wr"), minutes apart:

        Canada 36   retail / 0.08 / 0.13 / 0.16 / 0.185 / 0.19  -> NO_NUMBERS
        Canada 36   cap 0.20  -> filled at $0.1912
        Canada 36   cap 0.22  -> filled at $0.1912   (twice, identical)
        USA   187   retail / 0.25 / 0.30             -> NO_NUMBERS
        USA   187   cap 0.35  -> filled at $0.3342

    Three consequences:
      * There is ONE market price per service+country, not a spread. You pay
        that price, not your cap -- caps of 0.20 and 0.22 both paid 0.1912, so
        a generous cap costs nothing extra.
      * A cap BELOW the market price does not get you a cheaper number, it
        gets you NO_NUMBERS. Setting it too tight looks exactly like a
        stock-out.
      * Neither published number predicts the market price: Canada retail
        $0.195 vs $0.1912 actual is close, but USA retail $0.2375 vs $0.3342
        actual is 40% low. Use last_paid() -- the price actually paid -- and
        set the cap above it with headroom.

    Returns (status, dict) shaped like smsapi.get_number so pipeline.py can
    treat both providers identically:
        success -> {"success": True, "PhoneNumber": "1444...", "rental_minutes": N,
                    "activation_id": ..., "cost": ...}
        failure -> {"success": False, "detail": "<marker>"}
    """
    st, body = _call("getNumberV2", service=service, country=country,
                      maxPrice=max_price, operator=operator)
    if st == 200 and body.startswith("{"):
        try:
            d = json.loads(body)
        except ValueError:
            return st, {"success": False, "detail": body[:120]}
        phone = _national(str(d.get("phoneNumber") or ""))
        act_id = d.get("activationId")
        if phone and act_id is not None:
            with _act_lock:
                _activations[phone] = {"id": act_id,
                                        "cost": d.get("activationCost"),
                                        "at": time.time()}
            # activationTime is a timestamp string; the rental window on this
            # provider is 20 minutes. Report minutes so pipeline's existing
            # expiry loop works unchanged.
            remember_price(service, country, d.get("activationCost"))
            return st, {"success": True, "PhoneNumber": phone,
                        "rental_minutes": 20, "activation_id": act_id,
                        "cost": d.get("activationCost"),
                        "operator": d.get("activationOperator")}
    # Bare-marker failures: NO_NUMBERS, NO_BALANCE, BAD_SERVICE, BAD_KEY,
    # WRONG_MAX_PRICE, ...
    return st, {"success": False, "detail": body[:160]}


def _id_for(phone):
    with _act_lock:
        entry = _activations.get(str(phone))
    return entry["id"] if entry else None


def sms_code(phone):
    """Poll one activation. Shaped like smsapi.sms_code:
        {"status": "new_code", "code": "123456"}  when the SMS has landed
        {"status": "waiting"}                      while it hasn't
        {"status": "cancelled"|"unknown", ...}     otherwise
    """
    act_id = _id_for(phone)
    if act_id is None:
        return 0, {"status": "unknown", "detail": "no activation for that number"}
    st, body = _call("getStatus", id=act_id)
    if st != 200:
        return st, {"status": "waiting", "detail": body[:120]}
    if body.startswith("STATUS_OK:"):
        return st, {"status": "new_code", "code": body.split(":", 1)[1].strip()}
    if body.startswith("STATUS_WAIT_RETRY:"):
        # A code arrived earlier and we asked for another; the old one is echoed.
        return st, {"status": "waiting", "previous_code": body.split(":", 1)[1].strip()}
    if body in ("STATUS_WAIT_CODE", "STATUS_WAIT_RESEND"):
        return st, {"status": "waiting"}
    if body == "STATUS_CANCEL":
        return st, {"status": "cancelled"}
    return st, {"status": "unknown", "detail": body[:120]}


def set_status(phone, status):
    """status 1 = number ready / SMS sent, 3 = request another code,
    6 = finish (confirm the code was good), 8 = cancel + refund."""
    act_id = _id_for(phone)
    if act_id is None:
        return 0, "no activation for that number"
    return _call("setStatus", id=act_id, status=status)


def cancel_sms(phone):
    """Cancel and refund.

    MEASURED 2026-08-10: a cancel issued immediately after renting is refused
    with EARLY_CANCEL_DENIED -- the provider enforces a minimum hold before
    an activation may be released. That matters because pipeline.py cancels
    as soon as GenerateOtp errors, i.e. seconds after renting, so the refund
    silently would not happen.

    On a denied cancel the phone->activation mapping is KEPT, so the caller
    (or the sweeper below) can retry once the hold has elapsed. Dropping it
    would strand the activation and lose the money outright."""
    st, body = set_status(phone, 8)
    ok = body == "ACCESS_CANCEL"
    if ok or body == "no activation for that number":
        with _act_lock:
            _activations.pop(str(phone), None)
    return st, {"cancelled": ok, "detail": body,
                "retry_later": body == "EARLY_CANCEL_DENIED"}


def sweep_cancellable(min_age_sec=120):
    """Retry the cancels that EARLY_CANCEL_DENIED refused.

    Call periodically from a long run. Without this, every rent whose
    GenerateOtp failed stays open until it times out and is charged for."""
    now = time.time()
    with _act_lock:
        due = [p for p, e in _activations.items() if now - e["at"] >= min_age_sec]
    freed = 0
    for phone in due:
        _st, r = cancel_sms(phone)
        if r.get("cancelled"):
            freed += 1
    return freed


def finish(phone):
    """Mark the activation complete after a code was accepted. Not required
    for correctness, but it closes the activation out cleanly on their side
    rather than leaving it to time out."""
    st, body = set_status(phone, 6)
    with _act_lock:
        _activations.pop(str(phone), None)
    return st, {"finished": body == "ACCESS_ACTIVATION", "detail": body}


if __name__ == "__main__":
    print("balance: $%.4f" % (balance() or 0))
    for name, cid in [("USA", COUNTRY_USA), ("Canada", COUNTRY_CANADA)]:
        cost, count, phys = stock(country=cid)
        print(f"  {name:7} cost={cost}  count={count}  physical={phys}")
