"""AYCD Inbox Tasks API client -- a second OTP source alongside imap_otp.py,
for accounts whose Walmart verification email only lands in AYCD Inbox (not
the two Gmail inboxes imap_otp.py polls).

Docs: Desktop/aycd-inbox-tasks-api.md. Endpoint/auth confirmed against
OperationEXEACO/scripts/_probeAycdTasksApiV3.ts (a working prior probe of
this same API):
    base   https://inbox-api.aycd.io/api/v1
    auth   header "Authorization: Token <API_KEY>"
    create POST /tasks/mail/create -> {id}
    poll   GET  /tasks/completed?group=<group> -> {tasks: [{id,status,results}]}

Requires AYCD Inbox (the desktop app) to be running -- the API returns 401
if it's not open (per the docs).

Usage pattern per the docs: create the task BEFORE the OTP email is actually
triggered ("receivedAt... usually the timestamp right before you click a
submit button"), then poll for completion. get_code() below handles the
create-once-poll-many pattern internally via a small task cache, so callers
can just call it repeatedly the same way imap_otp.get_code_any_inbox() is
already called in a polling loop -- no call-site changes needed.
"""
import bisect
import os
import json
import threading
import time
import urllib.request
import urllib.error

import config

def _api_key():
    """Read the key on every request rather than caching it at import.

    This used to be a module-level `API_KEY = config.load_aycd_api_key()`,
    which captured whatever was in aycdApiKey.txt the moment the module was
    first imported. Swapping keys while the app was running therefore had NO
    effect -- confirmed live 2026-08-08: the CLI was started with one account's
    key, the file was then pointed at a different (working) account, and every
    task kept being created against the ORIGINAL account. From the app's side
    it looked like AYCD had simply stopped returning codes; from the working
    account's dashboard it looked like no tasks were arriving at all.

    Reading per request is cheap (a small file read) next to the HTTP call it
    accompanies, and makes a key swap take effect immediately.
    """
    return config.load_aycd_api_key()


class _KeyProxy(str):
    """Back-compat for code/tests that reference aycd_inbox.API_KEY directly:
    still a str, but always reflects the CURRENT key rather than a stale one."""

    def __new__(cls):
        return super().__new__(cls, _api_key())

    def __str__(self):
        return _api_key()


def __getattr__(name):
    # Module-level dynamic attribute: aycd_inbox.API_KEY stays valid but is
    # re-read on each access.
    if name == "API_KEY":
        return _api_key()
    raise AttributeError(name)
BASE = "https://inbox-api.aycd.io/api/v1"

# Walmart's OTP mail: subject is exactly "Your verification code is 674273"
# from a from-address containing "walmart" (per imap_otp.py's own docstring).
_MAIL_FILTERS = [
    {"target": "from", "comparator": "includes", "value": "walmart"},
    {"target": "subject", "comparator": "includes", "value": os.environ.get("WV_OTP_SUBJECT") or "verification code"},
]
_OTP_TARGET = os.environ.get("WV_OTP_TARGET") or "body"
# CA mail carries the code in the BODY; US carried it in the subject.
_MAIL_ELEMENTS = [
    {"name": "otpCode", "target": _OTP_TARGET, "regex": r"\b\d{6}\b"},
]

# AYCD resolves which mailboxes an address belongs to PER TEMPLATE, and the
# task payload never carried one -- so every lookup silently fell back to
# "default". For an account whose mailboxes live under another template that
# fails as:
#
#   No mail accounts found. email=<addr>, templateId=default
#
# which reads exactly like "that address isn't synced" and sent us hunting the
# mailbox config instead of the request. Measured 2026-08-12: the same address
# that errors under default returns a code under templateId=cole, 8/8 with
# these very filters.
#
# The field is `templateId` (`templateID` also works; `template`,
# `mailTemplate`, `templateName` and `template_id` are ACCEPTED AND SILENTLY
# IGNORED -- the create call still returns 200 and the task still resolves
# against default, so a typo here fails invisibly).
#
# Read per call, like _api_key() above and for the same reason: so the
# template can be changed without restarting a running batch.
_TEMPLATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                              "aycdTemplate.txt")


def _template_id():
    """Template whose mailboxes this instance's addresses live in.

    WV_AYCD_TEMPLATE wins, then aycdTemplate.txt, then "default" -- the same
    value the server assumes, so a missing file changes nothing. Names come
    from GET /templates.
    """
    env = os.environ.get("WV_AYCD_TEMPLATE")
    if env and env.strip():
        return env.strip()
    try:
        with open(_TEMPLATE_FILE, encoding="utf-8") as f:
            name = f.read().strip()
        if name:
            return name
    except OSError:
        pass
    return "default"

# to_alias -> {"task_id":..., "group":..., "created_at":...}. Lets get_code()
# be called repeatedly (same shape as imap_otp.get_code_any_inbox()'s own
# polling loop) without re-creating a task -- and therefore re-consuming
# quota -- on every call for the same address.
_task_cache = {}
_cache_lock = threading.Lock()

# ONE group for this whole process run. The group is an app-level namespace,
# not a per-task id (see _create_task). AycdPool already did this; the
# module-level get_code path -- which is what imap_pool.ImapPool drives, and
# therefore what the whole verify flow uses -- did NOT, and minted a fresh
# group per email address. That is the exact mistake the _create_task comment
# warns about, and it survived here because the fix was only applied to the
# pooled class.
_RUN_GROUP = f"walmartverifier-{int(time.time() * 1000)}"

# Shared /tasks/completed result, so N waiting aliases cost ONE request rather
# than N. get_code() is called per alias every ~3s by imap_pool.wait_for_code;
# at 200 concurrent logins that is ~4,000 req/min against a documented
# 5,000/min IP limit -- which is how a run slides into 429s and then looks
# exactly like "the OTP just hasn't arrived". With one shared group and this
# cache it is ~30/min, matching the ~60/min the docs describe as correct usage.
_COMPLETED_TTL = 2.0
_completed = {"ts": 0.0, "tasks": {}, "status": 0}
_completed_lock = threading.Lock()


def _completed_tasks(group):
    """{task_id: task} for `group`, refreshed at most every _COMPLETED_TTL.

    One in-flight refresh at a time: the lock is held across the request so
    concurrent callers wait for that single response instead of each firing
    their own, which is the whole point."""
    with _completed_lock:
        now = time.time()
        if now - _completed["ts"] < _COMPLETED_TTL and _completed["tasks"] is not None:
            return _completed["tasks"], _completed["status"]
        status, resp = _req(f"/tasks/completed?group={group}")
        _completed["ts"] = time.time()
        _completed["status"] = status
        if status == 200 and isinstance(resp, dict):
            _completed["tasks"] = {t.get("id"): t for t in resp.get("tasks", [])
                                   if isinstance(t, dict)}
        elif status == 429:
            note_rate_limited()
        return _completed["tasks"], status



# --- optional proxying of the AYCD API (WV_AYCD_PROXY=1) --------------------
# AYCD 429s clustered on high-concurrency passes; every call came from one IP
# because _req used a bare urllib opener. Draw a proxy per call to spread it.
# If AYCD limits per TOKEN instead of per IP this is a no-op -- hence the flag.
_AYCD_PROXY_POOL = None
_aycd_pool_lock = threading.Lock()


def _aycd_proxy():
    global _AYCD_PROXY_POOL
    if os.environ.get("WV_AYCD_PROXY") != "1":
        return None
    try:
        with _aycd_pool_lock:
            if _AYCD_PROXY_POOL is None:
                path = os.environ.get("WV_AYCD_PROXY_FILE") or "masterISP.txt"
                _AYCD_PROXY_POOL = config.ProxyPool(path)
        return _AYCD_PROXY_POOL.get()
    except Exception:
        return None


def _aycd_open(req, timeout):
    """urlopen, optionally through a per-call proxy. build_opener() returns an
    OpenerDirector whose method is .open(), not .urlopen()."""
    px = _aycd_proxy()
    if not px:
        return urllib.request.urlopen(req, timeout=timeout)
    try:
        h = urllib.request.ProxyHandler({"http": px, "https": px})
        return urllib.request.build_opener(h).open(req, timeout=timeout)
    except Exception:
        return urllib.request.urlopen(req, timeout=timeout)


def _req(path, method="GET", body=None, timeout=30):
    url = BASE + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Authorization": f"Token {_api_key()}", "Content-Type": "application/json"},
    )
    try:
        with _aycd_open(req, timeout) as r:
            return r.status, json.loads(r.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        body_txt = e.read().decode("utf-8", "replace")
        try:
            body_txt = json.loads(body_txt)
        except Exception:
            pass
        return e.code, body_txt
    except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
        return 0, {"error": str(e)}


# Retries after a transient "no mail accounts found". No cooldown is needed:
# measured 2026-08-09, AYCD takes ~5.8s (median, range 5.55-6.19) to return the
# verdict, so task resolution already paces recreation at ~1 per 6s -- an added
# sleep would only delay recovery. Retry is therefore immediate.
#
# The cap bounds the waste when an address really can produce nothing. Recovery
# landed on attempt 2 in 4/4 addresses tested and attempt 5 worst-case, so 20 is
# ~4x the worst observed. At ~5.8s each that gives up after ~2 minutes instead
# of burning the full 300s OTP wait, and hands back to the retry ladder, which
# rebuilds with a fresh proxy AND requests a brand new code.
_NO_MAILBOX_MAX_RETRIES = int(os.environ.get("WV_NO_MAILBOX_RETRIES", "20"))
_nomail_tries = {}

# 429s were silently swallowed (`if status != 200: return None`), so being rate
# limited looked exactly like mail not arriving. Counted and surfaced instead.
_rate_limited = [0, 0.0]        # [count, last_epoch]
_rl_lock = threading.Lock()


def note_rate_limited():
    with _rl_lock:
        _rate_limited[0] += 1
        _rate_limited[1] = time.time()


def rate_limit_count():
    with _rl_lock:
        return _rate_limited[0]


def rate_limit_status():
    """Short string for the CLI dashboard, or None when clean."""
    with _rl_lock:
        n, last = _rate_limited
    if not n:
        return None
    return f"AYCD 429s: {n} (last {int(time.time() - last)}s ago)"


class AddressNotInAccount(Exception):
    """Retained only so an older pickle/import cannot break; nothing raises it.

    AYCD's "No mail accounts found" was originally read as a permanent fact
    about an address. It is not -- see the note in get_code. Kept as a name so
    any lingering `except aycd_inbox.AddressNotInAccount` stays valid."""


def _is_no_mailbox(results):
    """True if an AYCD task error means 'this address is not in the account'.

    Matched on both the machine-readable status and the message text, since
    only the message is documented by example and either could change."""
    if not isinstance(results, dict):
        return False
    msg = str(results.get("errorMessage", "")).lower()
    status = str(results.get("errorStatus", "")).lower()
    return "no mail accounts found" in msg or (
        status == "not found" and "mail account" in msg)


# How much later a caller's since_epoch must be before we treat it as a NEW OTP
# request rather than another poll of the same one. Comfortably above any
# within-wait jitter, comfortably below the gap between a failed attempt and its
# rebuild (which is at minimum a full bootstrap + signup, tens of seconds).
_ANCHOR_SLACK_SEC = 30


def forget(to_alias):
    """Drop any cached task for this address.

    Call when a wait gives up: get_code only clears the cache when AYCD itself
    reports success/error/timeout, so a wait that times out on OUR side leaves
    the entry behind for the next attempt to re-poll."""
    with _cache_lock:
        _task_cache.pop(to_alias, None)


# --- clock skew -------------------------------------------------------------
# receivedAt tells Inbox "ignore mail older than this". It is compared against
# the MAIL SERVER's timestamp, so any error in OUR clock shifts the cutoff.
#
# Measured 2026-08-10 on this machine: system time was +7.9s AHEAD of real time
# (agreeing to 0.1s across two independent servers). With the old flat -5s
# slack that put the cutoff ~3s in the FUTURE, and since otp_request_ts is taken
# just BEFORE SignUp 1 -- which itself takes 2-3s -- the OTP's timestamp landed
# right on the boundary. Mail a moment early was silently dropped, a moment late
# was found: erratic, partial delivery that looks exactly like "mail never
# arrived". The docs call this out ("Inbox constantly syncs with ntp servers...
# the system time you may be using in your application can be incorrect").
#
# Correcting the skew is better than simply widening the window: a wide window
# can match a SUPERSEDED code from an earlier attempt on the same address, which
# Walmart then rejects as OTP_INVALID.
_SKEW_SLACK_SEC = int(os.environ.get("WV_AYCD_SLACK_SEC", "15"))
_skew = [None]
_skew_lock = threading.Lock()


def clock_skew(force=False):
    """Seconds our clock is AHEAD of the mail-side clock (negative = behind).

    Read from the Date header of AYCD's own API so we compare against the same
    clock domain Inbox uses. Measured once per process; falls back to 0 so a
    probe failure can never make things worse than the old behaviour."""
    with _skew_lock:
        if _skew[0] is not None and not force:
            return _skew[0]
    val = 0.0
    try:
        import email.utils
        t0 = time.time()
        req = urllib.request.Request(BASE + "/tasks/completed?group=skewprobe",
                                     headers={"Authorization": f"Token {_api_key()}"})
        try:
            r = urllib.request.urlopen(req, timeout=15)
            hdr = r.headers.get("Date")
        except urllib.error.HTTPError as e:
            hdr = e.headers.get("Date")
        t1 = time.time()
        if hdr:
            server = email.utils.parsedate_to_datetime(hdr).timestamp()
            # midpoint of the round trip is our best estimate of "now"
            val = ((t0 + t1) / 2) - server
    except Exception:
        val = 0.0
    with _skew_lock:
        _skew[0] = val
    return val


def _received_at(since_epoch):
    """receivedAt corrected for clock skew, with a modest safety margin."""
    base = since_epoch if since_epoch else time.time()
    return int(base - clock_skew() - _SKEW_SLACK_SEC)


def _create_task(email, since_epoch, task_timeout, group=None):
    # `group` is an APP-GROUP NAMESPACE, not a per-task id -- per the docs it
    # exists so several apps sharing one API key don't read each other's tasks,
    # and is meant to be static for the application. Creating one per email (the
    # original behaviour) forced a separate /tasks/completed poll per address:
    # 200 workers x 30 polls/min = 6,000 req/min against a documented 5,000/min
    # IP limit, where correct usage is ~60/min. Callers now pass one shared
    # group and a single poller fans results out by task id.
    # REVERTED 2026-08-11. A shared per-run group looks correct from the
    # request-volume note above, and it is not: measured at 200 workers it
    # took success from ~90% to 3% with 1,387 "no email OTP arrived in time".
    # /tasks/completed?group= appears to return a BOUNDED set, so once one
    # group holds hundreds of tasks an individual completion gets crowded out
    # of the window and is never seen. The per-email group is therefore
    # load-bearing for correctness, not just an oversight. If request volume
    # needs fixing, it has to be done with a single fast-draining poller (the
    # AycdPool model), not by merging groups under the existing per-alias poll.
    group = group or f"walmartverifier-{int(time.time() * 1000)}"
    task = {
        "group": group,
        # Without this every lookup resolves against the "default" template --
        # see _template_id(). Note the server accepts unknown keys silently, so
        # this name is load-bearing and must stay `templateId`.
        "templateId": _template_id(),
        "email": email,
        # Corrected for measured clock skew -- see _received_at(). A flat -5s
        # here was putting the cutoff in the future on a fast clock.
        "receivedAt": _received_at(since_epoch),
        "timeout": task_timeout,
        "mailFilters": _MAIL_FILTERS,
        "mailElements": _MAIL_ELEMENTS,
    }
    status, resp = _req("/tasks/mail/create", method="POST", body=task)
    if status not in (200, 201) or not isinstance(resp, dict) or "id" not in resp:
        raise RuntimeError(f"AYCD create task failed: {status} {resp}")
    return resp["id"], group


def prearm_task(to_alias, since_epoch, task_timeout=180, verbose=False):
    """Create the mail task BEFORE the OTP is triggered, module-level.

    Same intent as AycdPool.prearm, but usable from the plain get_code path
    that imap_pool.ImapPool drives -- the verify flow uses ImapPool, so it
    never got the pooled version and always created its task lazily, on the
    first poll AFTER GenerateOtp had already sent the mail. That leaves a
    window the length of the GenerateOtp round trip in which Walmart has sent
    the code and nothing is watching, making us depend on AYCD's history
    search (the exact thing the clock-skew bug defeated).

    Seeds _task_cache so the get_code() poll that follows reuses this task
    rather than creating a second one. Best-effort: on failure get_code just
    creates the task itself, exactly as before."""
    if not to_alias or not since_epoch:
        return False
    with _cache_lock:
        entry = _task_cache.get(to_alias)
        # Already armed for this OTP (same anchor within slack) -- nothing to do.
        if entry is not None and since_epoch <= entry.get("since", 0) + _ANCHOR_SLACK_SEC:
            return True
        if _nomail_tries.get(to_alias, 0) >= _NO_MAILBOX_MAX_RETRIES:
            return False
    try:
        task_id, group = _create_task(to_alias, since_epoch, task_timeout)
    except Exception as e:
        if verbose:
            print(f"[aycd] prearm failed for {to_alias}: {e}")
        return False
    with _cache_lock:
        _task_cache[to_alias] = {"task_id": task_id, "group": group,
                                  "since": since_epoch}
    return True


def get_code(to_alias, since_epoch=None, task_timeout=180, verbose=True):
    """Non-blocking: creates (or reuses) a mail task for `to_alias` and
    checks once whether it has completed. Returns the 6-digit code, or None
    if not ready yet / failed / AYCD Inbox isn't running. Call this
    repeatedly from the same kind of poll loop imap_otp.get_code_any_inbox()
    is already called from -- it only creates ONE task per to_alias
    regardless of how many times you call it."""
    with _cache_lock:
        entry = _task_cache.get(to_alias)
        # A task is permanently anchored to the since_epoch it was created
        # with. If the caller now passes a LATER anchor, this address has been
        # sent a NEW OTP -- which invalidates the previous code at Walmart. The
        # cached task still matches the older mail, so reusing it can hand back
        # a superseded code that SignUp(2) then rejects as OTP_INVALID.
        #
        # Repeated polls inside one wait pass the SAME anchor, so the slack
        # keeps those on the cached task; only a genuinely new OTP request
        # (a rebuild, minutes later) crosses the threshold and re-creates.
        if (entry is not None and since_epoch
                and since_epoch > entry.get("since", 0) + _ANCHOR_SLACK_SEC):
            if verbose:
                print(f"[aycd] newer OTP requested for {to_alias} -- "
                      f"dropping stale task {entry.get('task_id')}")
            _task_cache.pop(to_alias, None)
            entry = None
        if entry is None:
            # Out of no-mailbox retries: stop recreating. wait_for_code sees the
            # exhausted counter and gives up early rather than idling out the
            # rest of the OTP budget on an address that keeps answering nothing.
            if _nomail_tries.get(to_alias, 0) >= _NO_MAILBOX_MAX_RETRIES:
                return None
            try:
                task_id, group = _create_task(to_alias, since_epoch, task_timeout)
            except Exception as e:
                if verbose:
                    print(f"[aycd] task create failed for {to_alias}: {e}")
                return None
            entry = {"task_id": task_id, "group": group,
                     "since": since_epoch or time.time()}
            _task_cache[to_alias] = entry
            if verbose:
                print(f"[aycd] task created for {to_alias}: {task_id}")

    status, resp = _req(f"/tasks/completed?group={entry['group']}")
    if status == 429:
        note_rate_limited()
        if verbose:
            print(f"[aycd] HTTP 429 rate limited ({rate_limit_count()} this run)")
        return None
    if status != 200 or not isinstance(resp, dict):
        return None
    for t in resp.get("tasks", []):
        if t.get("id") != entry["task_id"]:
            continue
        if t.get("status") == "success":
            code = (t.get("results") or {}).get("otpCode")
            if code:
                with _cache_lock:
                    _task_cache.pop(to_alias, None)
                if verbose:
                    print(f"[aycd] code={code} for {to_alias}")
                return code
        elif t.get("status") in ("error", "timeout"):
            with _cache_lock:
                _task_cache.pop(to_alias, None)
            res = t.get("results") or {}
            # "No mail accounts found" is a PERMANENT fact about this address:
            # the AYCD account simply does not hold that mailbox, so no amount
            # of waiting or rebuilding can ever produce a code for it. Raise so
            # the caller can retire the email instead of burning a proxy, a PX
            # solve and another OTP send on every retry. Distinct from a plain
            # timeout, which only means the mail has not shown up YET.
            if _is_no_mailbox(res):
                # NOT a permanent fact about the address, despite the wording.
                # Measured 2026-08-09: addresses with mail definitely waiting
                # returned this on 2 of 4 tries, and recreating the task
                # recovered them (one on the 2nd attempt, one on the 5th, both
                # yielding a real code). It fires at ~30-40% independent of
                # concurrency -- 5 workers and 60 workers alike -- so it is a
                # flaky negative response, not a signal to act on.
                #
                # Treat it as "nothing yet" and let the caller keep polling; a
                # fresh task gets created after a short cooldown so one wait
                # does not spam task creation.
                with _cache_lock:
                    n = _nomail_tries.get(to_alias, 0) + 1
                    _nomail_tries[to_alias] = n
                if verbose:
                    print(f"[aycd] transient no-mailbox for {to_alias} "
                          f"-- retry {n}/{_NO_MAILBOX_MAX_RETRIES}")
                return None
            if verbose:
                print(f"[aycd] task ended without a code for {to_alias}: {t.get('status')} {res}")
        return None
    return None  # task still pending, not in the completed list yet


class AycdPool:
    """Drop-in replacement for imap_pool.ImapPool that sources codes ONLY from
    the AYCD Inbox API -- same start()/stop()/wait_for_code() surface, so
    careers_signup.create_accounts_pooled takes it unchanged.

    Why this exists instead of reusing ImapPool: the Gmail path costs ~10s per
    IMAP command against a 110k-message mailbox, needs a background map builder
    with UID watermarks per mailbox, and is bounded by Gmail's ~15 concurrent
    connection limit. AYCD answers in ~0.1s per call with no connection ceiling,
    so none of that machinery is needed -- a worker can just poll its own task.

    There is no shared cache and no background thread: an AYCD task is created
    per address and resolves independently, so there is nothing to coordinate.
    """

    def __init__(self, poll_interval=2.0, task_timeout=None, log=None, group=None):
        self.poll_interval = poll_interval
        self.task_timeout = task_timeout
        self.log = log or (lambda *a: None)
        self._stop_evt = threading.Event()
        # ONE app-group for the whole batch. A single background poller fetches
        # every completed task in one request and fans them out by task id, so
        # request volume is independent of worker count.
        self.group = group or f"walmartverifier-{int(time.time() * 1000)}"
        self._done = {}                 # task_id -> completed task dict
        self._done_lock = threading.Lock()
        self._prearmed = {}             # alias -> task_id created before the OTP was sent
        self._thread = None
        # Delivery times of every code this pool has handed back, ascending.
        # Lets a worker that just timed out ask "was mail flowing while I
        # waited?" -- the difference between a dead mailbox and a stalled
        # pipeline. Bounded so a long run can't grow it without limit.
        self._code_times = []
        self._code_lock = threading.Lock()

    def start(self):
        self._stop_evt.clear()
        if self._thread is None or not self._thread.is_alive():
            self._thread = threading.Thread(target=self._poll_loop, daemon=True)
            self._thread.start()

    def stop(self):
        self._stop_evt.set()

    def _poll_loop(self):
        """Single poller for the whole batch: ~1 request per poll_interval
        regardless of how many workers are waiting (was 1 per worker)."""
        backoff = self.poll_interval
        while not self._stop_evt.is_set():
            status, resp = _req(f"/tasks/completed?group={self.group}")
            if status == 429:
                # Previously invisible: get_code treated any non-200 as "no code
                # yet", so being rate limited was indistinguishable from mail
                # simply not arriving -- the exact signature of a silent stall.
                note_rate_limited()
                backoff = min(backoff * 2, 30)
                self.log(f"[aycd] HTTP 429 rate limited -- backing off {backoff:.0f}s "
                          f"({rate_limit_count()} total this run)")
            elif status == 200 and isinstance(resp, dict):
                backoff = self.poll_interval
                tasks = resp.get("tasks") or []
                if tasks:
                    with self._done_lock:
                        for t in tasks:
                            if t.get("id"):
                                self._done[t["id"]] = t
            elif status != 200:
                self.log(f"[aycd] poll returned HTTP {status}")
            self._stop_evt.wait(backoff)

    def _claim(self, task_id):
        with self._done_lock:
            return self._done.pop(task_id, None)

    def _record_code(self):
        with self._code_lock:
            self._code_times.append(time.time())
            if len(self._code_times) > 5000:
                del self._code_times[:2500]

    def codes_since(self, ts):
        """How many codes this pool delivered after `ts`.

        Used as a liveness check when an OTP wait times out: if plenty of OTHER
        addresses received mail while this one waited, the pipeline was healthy
        and the silence is a property of this address. If nothing was flowing,
        the timeout says nothing about the address and must not count against
        it -- that distinction is what the earlier NO_MAILBOX-based detector
        lacked, and why it wrongly condemned 41 working addresses."""
        with self._code_lock:
            return len(self._code_times) - bisect.bisect_left(self._code_times, ts)

    def prearm(self, alias, since_epoch, timeout):
        """Create the mail task BEFORE the OTP is triggered.

        This is the pattern the AYCD docs prescribe ("create the task before the
        OTP email is actually triggered"). Our flow previously created it after
        SignUp 1 returned, leaving a ~2-3s window -- the whole SignUp 1 round
        trip -- in which Walmart had already sent the code but no task existed.
        History search back to receivedAt normally covers that, so it only bit
        us in combination with the clock-skew bug; closing the window removes
        the dependency on history search entirely.

        Best-effort: on failure wait_for_code just creates the task itself, as
        before."""
        tt = self.task_timeout or max(int(timeout), 60)
        try:
            task_id, _ = _create_task(alias, since_epoch, tt, group=self.group)
        except Exception as e:
            self.log(f"[aycd] prearm failed for {alias}: {e}")
            return False
        with self._done_lock:
            self._prearmed[alias] = task_id
        return True

    def wait_for_code(self, alias, since_epoch, timeout):
        """Block until AYCD reports a code for `alias`, or timeout elapses.

        The task is created on the FIRST call (get_code caches per alias), with
        receivedAt anchored to since_epoch, so a code that lands before the
        first poll is still matched -- the failure mode that cost us a whole
        batch on the IMAP path."""
        deadline = time.time() + timeout
        # Give the AYCD task the same lifetime as our own wait, so it doesn't
        # expire early and strand a code we are still waiting for.
        tt = self.task_timeout or max(int(timeout), 60)
        tries = 0
        task_id = None
        while time.time() < deadline and not self._stop_evt.is_set():
            if task_id is None:
                # Use the task prearmed just before SignUp 1, if there is one --
                # it has been watching since before the code was sent. Popped so
                # a later attempt on this address can't reuse a stale one.
                with self._done_lock:
                    task_id = self._prearmed.pop(alias, None)
            if task_id is None:
                if tries >= _NO_MAILBOX_MAX_RETRIES:
                    self.log(f"[aycd] {alias}: {_NO_MAILBOX_MAX_RETRIES} no-mailbox "
                              f"retries exhausted -- giving up early")
                    return None
                try:
                    task_id, _ = _create_task(alias, since_epoch, tt, group=self.group)
                except Exception as e:
                    self.log(f"[aycd] task create failed for {alias}: {e}")
                    self._stop_evt.wait(self.poll_interval)
                    continue
            t = self._claim(task_id)
            if t is not None:
                res = t.get("results") or {}
                if t.get("status") == "success" and res.get("otpCode"):
                    self._record_code()
                    return res["otpCode"]
                if _is_no_mailbox(res):
                    # Transient (see the note in get_code): drop this task and
                    # make a fresh one immediately -- no cooldown, because AYCD
                    # takes ~5.8s to return the verdict and already paces us.
                    tries += 1
                    task_id = None
                    continue
                # error/timeout on AYCD's side -- retry with a new task while
                # our own budget lasts.
                task_id = None
                continue
            self._stop_evt.wait(self.poll_interval)
        return None


if __name__ == "__main__":
    # Free self-test: just confirms Inbox is reachable/authenticated (401 ==
    # AYCD Inbox desktop app isn't running).
    status, resp = _req("/tasks/completed?group=walmartverifier-selftest")
    print("status:", status, "resp:", resp)
