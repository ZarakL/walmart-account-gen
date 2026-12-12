"""Provider-agnostic front end for renting numbers and reading SMS codes.

pipeline.py talks to THIS module, not to a specific provider, so a provider
can be swapped from settings without touching the verify flow. Both backends
are kept available rather than one replacing the other: US Walmart stock and
price swing on both, and being able to fail over is worth the indirection.

    settings["sms_provider"]:
        "ohmyotp"    -> smsapi.py    (dev.oh-my-otp.com, JSON POST)
        "smsonline"  -> smsonline.py (sms-online.pro, SMS-Activate style)
        "hero"       -> hero.py      (hero-sms.com, SMS-Activate style)

Each backend keeps its own service identifier, because they do not share a
namespace -- oh-my-otp names it "WalmartVOIP", the other two call it "wr".
Which one is used is decided here, not by the caller.

COUNTRY CHAIN (hero only)
    get_number() walks settings["hero_country_chain"] in order and returns the
    first country that actually fills, defaulting to Colombia then UK. Both
    cost $0.0825 and both are verified end-to-end on Walmart; Colombia is
    first because it delivers faster (10s vs 21s measured) and Hero's own
    stats rate it highest for Walmart (58.57% vs 50.57%), while UK carries ~4x
    the listed stock and so makes the better fallback.

    A rent now carries country_code/iso_country back to the caller. That is
    load-bearing: walmart.py must be given the SAME pair for GenerateOtp and
    for the commit, or the commit fails with "phone number is not valid".
"""
import config

import smsapi
import smsonline
import hero

import itertools
import time

# Round-robin offset so consecutive rents start at different countries.
_rent_seq = itertools.count()

OHMYOTP = "ohmyotp"
SMSONLINE = "smsonline"
HERO = "hero"


def _settings():
    return config.load_settings()


def active_provider(s=None):
    s = s or _settings()
    p = (s.get("sms_provider") or OHMYOTP).strip().lower()
    return p if p in (OHMYOTP, SMSONLINE, HERO) else OHMYOTP


def _hero_chain(s=None):
    """Ordered country ids to try. Falls back to Colombia -> UK."""
    s = s or _settings()
    chain = s.get("hero_country_chain") or [hero.COUNTRY_COLOMBIA, hero.COUNTRY_UK]
    if isinstance(chain, (int, str)):
        chain = [chain]
    out = []
    for c in chain:
        try:
            out.append(int(c))
        except (TypeError, ValueError):
            continue
    return out or [hero.COUNTRY_COLOMBIA, hero.COUNTRY_UK]


AUTO = "auto"
_AUTO_HEADROOM = 1.30     # first bid above the last price actually paid
_AUTO_STEP = 1.15         # escalation per consecutive NO_NUMBERS
_AUTO_CEILING = 2.50      # never bid more than this multiple of last paid
_auto_bump = {}           # (service, country) -> current escalation multiplier


def _auto_cap(service, country):
    """Cap derived from what a rent last actually cost, escalating while the
    market says NO_NUMBERS.

    A fixed cap silently stops working when the price moves: measured
    2026-08-10, Canada 'wr' went $0.1912 -> $0.2260 within 25 minutes, and a
    cap of $0.20 that had been filling instantly began returning NO_NUMBERS
    for every worker -- indistinguishable from a stock-out."""
    paid, _age = smsonline.last_paid(service, country)
    if not paid:
        cost, _c, _p = smsonline.stock(service, country)
        paid = cost or 0.30
    bump = _auto_bump.get((service, country), 1.0)
    return round(min(paid * _AUTO_HEADROOM * bump, paid * _AUTO_CEILING), 4)


def describe():
    """One line for the dashboard/preflight so it's never ambiguous which
    provider and which market a run is actually spending money on."""
    s = _settings()
    p = active_provider(s)
    if p == HERO:
        chain = _hero_chain(s)
        cap = s.get("hero_max_price") or 0.09
        parts = []
        for cid in chain:
            name, dial, _iso = hero.country_meta(cid)
            cost, count = hero.stock(country=cid)
            # `count` is advertising, not inventory -- Canada advertises
            # 500k Walmart numbers here and fills 0/8. Shown for reference
            # only, never as a promise.
            parts.append(f"{name}(+{dial}) ${cost} listed~{count}")
        return (f"hero-sms.com · chain: {' -> '.join(parts)} · cap ${cap}"
                f" · balance ${hero.balance()}")
    if p == SMSONLINE:
        country = int(s.get("sms_online_country") or smsonline.COUNTRY_USA)
        svc = s.get("sms_online_service") or smsonline.WALMART_SERVICE
        name = smsonline.COUNTRY_NAMES.get(country, str(country))
        cap = s.get("sms_online_max_price")
        # Lead with the only price that has ever been true: what a rent
        # actually cost. The API publishes three others (a global catalogue
        # figure, a per-country "retail", and a freePriceMap floor) and none of
        # them predicted the bill -- USA listed $0.2375 and charged $0.3342.
        paid, _age = smsonline.last_paid(svc, country)
        price = f"${paid:.4f}/number" if paid else "price unknown (no rent recorded yet)"
        _cost, count, phys = smsonline.stock(svc, country)
        auto = str(cap).strip().lower() in (AUTO, "", "none") or cap is None
        warn = ""
        if auto:
            cap_txt = f"auto (${_auto_cap(svc, country)})"
        else:
            cap_txt = f"${cap}"
            # The failure this catches is silent: a fixed cap below the moving
            # market price returns NO_NUMBERS on every rent, which reads as a
            # stock-out. Canada moved $0.1912 -> $0.2260 in 25 minutes.
            if paid and float(cap) < paid:
                warn = (f" · [cap ${cap} is BELOW the ${paid:.4f} last paid — "
                        f"expect NO_NUMBERS; use 'auto']")
        return (f"sms-online.pro · {name} · {svc} · {price} · cap {cap_txt}"
                f" · {count} listed ({phys} physical) · balance ${smsonline.balance()}{warn}")
    return f"oh-my-otp · service={s.get('sms_service')}"


# Rent failures that are TRANSPORT, not stock. Retried in get_number()
# because each one otherwise discards an account we have already paid PX and
# an AYCD code for. Costs 0 PX.
_RENT_TRANSIENT = ("NETWORK_ERROR", "WRONG_VERSION_NUMBER", "SSL",
                   "TIMED OUT", "TIMEOUT", "HTTP500", "HTTP502", "HTTP503",
                   "CONNECTION", "TUNNEL")
_RENT_TRANSPORT_RETRIES = 3


def get_number():
    """(status, {success, PhoneNumber, rental_minutes, country_code, ...}).

    For hero, walks the configured country chain and returns the first fill.
    A NO_NUMBERS on one country is not a stock-out overall -- it just means
    move to the next link, which is the whole point of the chain."""
    s = _settings()
    provider = active_provider(s)

    if provider == HERO:
        service = s.get("hero_service") or hero.WALMART_SERVICE
        cap = s.get("hero_max_price")
        try:
            cap = float(cap) if cap not in (None, "") else 0.09
        except (TypeError, ValueError):
            cap = 0.09
        last = (0, {"success": False, "detail": "no countries configured"})
        chain = _hero_chain(s)
        # ROTATE the starting country per rent, don't always begin at the head.
        #
        # The chain only ever fell through on NO_NUMBERS, i.e. on STOCK. But a
        # country can rent perfectly well and simply not DELIVER: measured
        # 2026-08-12, Colombia filled every request (15,464 listed) while 47
        # accounts burned all 4 of their attempts on it and received zero
        # codes -- never once reaching the UK, which had verified fine hours
        # earlier. Rotating means consecutive attempts for the same account
        # land on different countries, so a delivery outage in one is escaped
        # instead of consuming the whole retry budget.
        # Rotation is OPT-IN, and off by default.
        #
        # It was added when Colombia filled every request but delivered no
        # codes, so alternating stopped one dead country eating an account's
        # whole retry budget. But it is wrong for the opposite failure:
        # measured 2026-08-12, UK went NO_NUMBERS under ~314 concurrent rents
        # while still advertising 72,557, and rotating would then push traffic
        # onto lower-quality countries even when the preferred one has stock.
        # Strict order + fall-through-on-NO_NUMBERS handles a stock-out
        # correctly; set hero_rotate_countries true to get the old behaviour
        # back if a country starts silently failing to deliver again.
        if s.get("hero_rotate_countries", False) and len(chain) > 1:
            off = next(_rent_seq) % len(chain)
            chain = chain[off:] + chain[:off]
        for cid in chain:
            st, res = None, {}
            # 2026-12-03: carrier order. Measured on 322 Colombia numbers, code
            # delivery was tigo 52% / claro 46% / movistar 22% / wom 0% / virgin 0%.
            # Walk the preferred carriers first (no tiger fallback while pinned, so
            # results stay clean), then fall back to the unpinned pool only if every
            # preferred carrier is out of stock.
            _ops = s.get("hero_operator_order") or []
            if isinstance(_ops, str):
                _ops = [x.strip() for x in _ops.split(",") if x.strip()]
            if int(cid) == 33:
                for _op in _ops:
                    st, res = hero.get_number(service=service, country=cid, max_price=cap,
                                              operator=_op, allow_secondary=False)
                    if res.get("success"):
                        break
                    if "NO_NUMBERS" not in str(res.get("detail", "")).upper():
                        break   # price/balance/ban: not carrier-scoped, stop walking
            if not res.get("success"):
                st, res = hero.get_number(service=service, country=cid, max_price=cap)
            detail = str(res.get("detail", ""))
            # Transport faults are NOT verdicts on stock. hero rents through
            # the proxy pool and intermittently returns
            # NETWORK_ERROR/SSL: WRONG_VERSION_NUMBER -- measured 2026-08-13 as
            # the single biggest loss in a clean run (13 of 45 accounts on one
            # arm), and each one discards a login we have already paid PX, an
            # AYCD code and ~60s for. Retrying costs 0 PX and the same country
            # fills on the next attempt; direct+proxied both rented 5/5 in
            # isolation, so this is intermittent, not a routing fault.
            for _retry in range(_RENT_TRANSPORT_RETRIES):
                if res.get("success") or not any(
                        m in detail.upper() for m in _RENT_TRANSIENT):
                    break
                time.sleep(0.8 * (_retry + 1))
                st, res = hero.get_number(service=service, country=cid,
                                          max_price=cap)
                detail = str(res.get("detail", ""))
            if res.get("success"):
                return st, res
            last = (st, res)
            # Fail over to the next country on any PER-COUNTRY miss: stock-out
            # (NO_NUMBERS) OR priced above the cap (WRONG_MAX_PRICE). Prices
            # differ per country -- Colombia can sit above the cap while UK is
            # cheap -- so a priced-out link must NOT stop the walk. Truly global
            # failures (bad key, NO_MONEY on every account) repeat identically
            # on every link, so those still break early.
            du = detail.upper()
            # NO_BALANCE belongs here too: it is PRICE-RELATIVE, not global.
            # Measured 2026-09-11 -- Colombia ($0.0562) returned 402 NO_BALANCE
            # in the same second that UK ($0.1125) rented successfully on the
            # same keys, and minutes earlier the pair was reversed. A key that
            # cannot cover one country's price still affords another, so
            # breaking the walk on NO_BALANCE strands the account on a link it
            # can never fill. Cost of leaving it out: 10,217 consecutive rental
            # failures and a fleet at zero accounts/hr while UK sat rentable.
            if ("NO_NUMBERS" not in du and "WRONG_MAX_PRICE" not in du
                    and "NO_BALANCE" not in du):
                break
        return last

    if provider != SMSONLINE:
        return smsapi.get_number(s.get("sms_service"))

    service = s.get("sms_online_service") or smsonline.WALMART_SERVICE
    country = int(s.get("sms_online_country") or smsonline.COUNTRY_USA)
    raw = s.get("sms_online_max_price")
    auto = (str(raw).strip().lower() == AUTO) or raw in (None, "")
    cap = _auto_cap(service, country) if auto else float(raw)

    st, res = smsonline.get_number(service=service, country=country, max_price=cap,
                                   operator=s.get("sms_online_operator") or None)
    if auto:
        key = (service, country)
        if res.get("success"):
            _auto_bump.pop(key, None)          # market found; reset the ladder
        elif "NO_NUMBERS" in str(res.get("detail", "")):
            _auto_bump[key] = min(_auto_bump.get(key, 1.0) * _AUTO_STEP,
                                   _AUTO_CEILING / _AUTO_HEADROOM)
        res.setdefault("cap_used", cap)
    return st, res


def sms_code(phone):
    p = active_provider()
    if p == HERO:
        return hero.sms_code(phone)
    if p == SMSONLINE:
        return smsonline.sms_code(phone)
    return smsapi.sms_code(phone)


def cancel_sms(phone):
    p = active_provider()
    if p == HERO:
        return hero.cancel_sms(phone)
    if p == SMSONLINE:
        return smsonline.cancel_sms(phone)
    return smsapi.cancel_sms(phone)


def finish(phone):
    """Close a successful activation out. oh-my-otp has no such concept, so
    it's a no-op there rather than an error the caller has to know about."""
    p = active_provider()
    if p == HERO:
        return hero.finish(phone)
    if p == SMSONLINE:
        return smsonline.finish(phone)
    return 200, {"finished": True, "detail": "not applicable"}


def meta_for(phone):
    """(country_code, iso_country) for a rented number.

    walmart.py needs the SAME pair on GenerateOtp and on the commit. Only hero
    rents non-US numbers today; every other provider is US, and returning the
    US pair keeps those call sites byte-identical to their old behaviour."""
    if active_provider() == HERO:
        return hero.meta_for(phone)
    return "1", "US"


def sweep_cancellable(min_age_sec=130):
    """Retry cancels that were refused during the provider's minimum hold.
    Both SMS-Activate-style providers enforce one; oh-my-otp does not."""
    p = active_provider()
    if p == HERO:
        return hero.sweep_cancellable(min_age_sec)
    if p == SMSONLINE:
        return smsonline.sweep_cancellable(min_age_sec)
    return 0


def describe_short():
    """Compact 'provider/service' tag for log lines."""
    s = _settings()
    if active_provider(s) == HERO:
        names = "/".join(hero.country_meta(c)[0] for c in _hero_chain(s))
        return f"hero-sms:{s.get('hero_service') or 'wr'}/{names}"
    if active_provider(s) == SMSONLINE:
        cid = int(s.get("sms_online_country") or smsonline.COUNTRY_USA)
        return (f"sms-online.pro:{s.get('sms_online_service') or 'wr'}"
                f"/{smsonline.COUNTRY_NAMES.get(cid, cid)}")
    return f"oh-my-otp:{s.get('sms_service')}"


def balance():
    """Provider-agnostic balance, used to sanity-check a NO_BALANCE claim
    before it is allowed to abort a whole run."""
    p = active_provider()
    if p == HERO:
        return hero.balance()
    if p == SMSONLINE:
        return smsonline.balance()
    return 0.0


def balance_summary():
    """Human-readable balance for the ACTIVE provider's real accounts. For
    hero this is the per-key split PLUS the tiger fallback -- the plain
    balance() is a single number that (for hero) silently excludes tiger, and
    the CLI used to show smsapi/oh-my-otp's balance instead of the active
    provider's at all. Returns (text, total_float)."""
    p = active_provider()
    if p == HERO:
        rows = hero.key_balances()          # [(label, bal|None), ...] incl. tiger
        hero_total = sum(b for lbl, b in rows if lbl != "tiger" and b is not None)
        parts = ", ".join(f"{lbl} ${b:.2f}" if b is not None else f"{lbl} ?"
                          for lbl, b in rows)
        tiger = next((b for lbl, b in rows if lbl == "tiger"), None)
        grand = hero_total + (tiger or 0.0)
        return (f"hero ${hero_total:.2f} + tiger ${tiger:.2f} ({parts})"
                if tiger is not None else f"hero ${hero_total:.2f} ({parts})"), grand
    if p == SMSONLINE:
        st, bal = smsonline.balance()
        v = bal.get("balance") if isinstance(bal, dict) else bal
        return f"sms-online ${v}", (float(v) if v not in (None, "") else 0.0)
    st, bal = smsapi.balance()
    v = bal.get("balance") if isinstance(bal, dict) else bal
    return f"oh-my-otp ${v}", (float(v) if v not in (None, "") else 0.0)
