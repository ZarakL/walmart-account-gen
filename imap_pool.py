"""
Single background IMAP poller shared by every worker.

Problem this solves: with N concurrent workers each independently opening IMAP
connections and scanning the inbox every few seconds, N workers means N times
the IMAP load on the same 1-2 shared inboxes — this measurably stalled a
worker in testing (a poll cycle that should take ~3s took 750s+ under 6-way
concurrency). Instead, ONE background thread scans all configured inboxes on
an interval and publishes a shared {alias: (code, ts)} cache; workers just
read from that cache (no IMAP calls of their own).
"""
import os
import imaplib
import email
import queue
import re
import select
import socket
import time
import threading

import config

SUBJECT_RE = re.compile(r"verification code is\s*(\d{6})", re.I)
BODY_PHRASE_RE = re.compile(r"here'?s your verification code[:\s]*\s*(\d{6})", re.I)

# Host/port are configurable: this deployment can point at a custom mail
# server (e.g. Fastmail) instead of Gmail. Env wins, then settings.json,
# then the historical Gmail default.
def _imap_target():
    host = os.environ.get("WV_IMAP_HOST")
    port = os.environ.get("WV_IMAP_PORT")
    if not host:
        try:
            import config as _cfg
            _s = _cfg.load_settings()
            host = _s.get("imap_host")
            port = port or _s.get("imap_port")
        except Exception:
            pass
    return host or "imap.gmail.com", int(port or 993)

IMAP_HOST, IMAP_PORT = _imap_target()
MAX_SCAN_PER_INBOX = int(os.environ.get("WV_IMAP_SCAN", "300"))  # newest N matching mails per inbox per pass -- batched
                          # FETCH made a larger window cheap (one round trip
                          # regardless of size), and 60 proved too small once a
                          # large batch's total OTP-mail volume outpaced it,
                          # burying older-but-still-pending codes past the cutoff


def _decode(s):
    if s is None:
        return ""
    from email.header import decode_header
    parts = decode_header(s)
    out = ""
    for text, enc in parts:
        if isinstance(text, bytes):
            out += text.decode(enc or "utf-8", "replace")
        else:
            out += text
    return out


def _body_text(msg):
    chunks = []
    if msg.is_multipart():
        for part in msg.walk():
            ctype = part.get_content_type()
            if ctype in ("text/plain", "text/html"):
                try:
                    payload = part.get_payload(decode=True)
                    if payload:
                        chunks.append(payload.decode(part.get_content_charset() or "utf-8", "replace"))
                except Exception:
                    pass
    else:
        try:
            payload = msg.get_payload(decode=True)
            if payload:
                chunks.append(payload.decode(msg.get_content_charset() or "utf-8", "replace"))
        except Exception:
            pass
    return "\n".join(chunks)


def _extract_code(subject, body):
    m = SUBJECT_RE.search(subject)
    if m:
        return m.group(1)
    m = BODY_PHRASE_RE.search(body)
    if m:
        return m.group(1)
    return None


def load_imap_accounts(path=None):
    path = path or config.IMAP_ACCOUNTS_FILE
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or ":" not in line:
                    continue
                user, pw = line.split(":", 1)
                out.append((user.strip(), pw.strip()))
    except FileNotFoundError:
        pass
    return out


def load_imap_accounts_all(path=None):
    """Same source as load_imap_accounts(), but ALSO returns disabled entries
    (a line commented out with '#') for UI display/toggling -- a disabled
    inbox is just a '#'-prefixed line, so it's invisible to the scanner
    (load_imap_accounts skips it) without deleting the credentials.
    Returns a list of (email, password, enabled: bool)."""
    path = path or config.IMAP_ACCOUNTS_FILE
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                stripped = line.strip()
                if not stripped:
                    continue
                enabled = True
                body = stripped
                if body.startswith("#"):
                    enabled = False
                    body = body.lstrip("#").strip()
                if ":" not in body:
                    continue
                user, pw = body.split(":", 1)
                out.append((user.strip(), pw.strip(), enabled))
    except FileNotFoundError:
        pass
    return out


def save_imap_accounts_all(entries, path=None):
    """Write back the full (email, password, enabled) list, encoding
    disabled entries as a '#'-prefixed line."""
    path = path or config.IMAP_ACCOUNTS_FILE
    with open(path, "w", encoding="utf-8") as f:
        for user, pw, enabled in entries:
            prefix = "" if enabled else "# "
            f.write(f"{prefix}{user}:{pw}\n")


_IDLE_MAILBOXES = ["INBOX", "[Gmail]/Spam"]
_IDLE_WAKE_TIMEOUT = 60       # bounded so a watcher thread checks pool._stop regularly
_IDLE_RECONNECT_BACKOFF = 3   # seconds before reconnecting after an error


def _idle_wait_for_change(conn, timeout):
    """Issue IDLE (RFC 2177), block up to `timeout` seconds for the server to
    push an untagged notification (new mail etc), then terminate with DONE.
    imaplib has no native IDLE support -- hand-rolled via its own
    send()/readline() primitives, the standard workaround for this gap.

    Uses select() rather than conn.sock.settimeout() for the wait: a raw
    socket-level timeout leaves imaplib's underlying buffered file object
    permanently broken for further reads (confirmed live -- 'cannot read
    from timed out object', even after clearing the timeout). select() only
    calls readline() once data is already known to be available, sidestepping
    that entirely -- confirmed live across repeated idle/timeout/re-idle
    cycles on the same connection without breaking."""
    tag = conn._new_tag()
    if isinstance(tag, bytes):
        tag = tag.decode()
    conn.send(f"{tag} IDLE\r\n".encode())
    line = conn.readline()
    if not line.startswith(b"+"):
        raise imaplib.IMAP4.error(f"IDLE not accepted: {line!r}")
    got_notification = False
    ready, _, _ = select.select([conn.sock], [], [], timeout)
    if ready:
        line = conn.readline()
        if line and line.startswith(b"*"):
            got_notification = True
    conn.send(b"DONE\r\n")
    for _ in range(10):
        resp = conn.readline()
        if not resp or resp.startswith(tag.encode()):
            break
    return got_notification


def _fetch_new_messages(conn, old_count, new_count):
    """Delta-fetch just the messages new since old_count (sequence numbers
    old_count+1..new_count) -- no windowing/truncation, so nothing can be
    pushed out of view the way the broad newest-N poll (_scan_inbox) can be."""
    if new_count <= old_count:
        return []
    typ, msgdata = conn.fetch(f"{old_count + 1}:{new_count}", "(RFC822)")
    if typ != "OK" or not msgdata:
        return []
    return [item[1] for item in msgdata if isinstance(item, tuple)]


def _parse_walmart_otp(raw):
    """Parse one raw RFC822 message. Returns (alias, code, ts) or None."""
    msg = email.message_from_bytes(raw)
    subject = _decode(msg.get("Subject"))
    frm = _decode(msg.get("From"))
    to = _decode(msg.get("To")) + " " + _decode(msg.get("Delivered-To"))
    if "walmart" not in (frm + subject).lower():
        return None
    body = _body_text(msg)
    code = _extract_code(subject, body)
    if not code:
        return None
    date_hdr = msg.get("Date")
    try:
        ts = email.utils.parsedate_to_datetime(date_hdr).timestamp()
    except Exception:
        ts = time.time()
    m = re.search(r"[\w.+-]+@[\w.-]+", to)
    alias = m.group(0).lower() if m else None
    if not alias:
        return None
    return (alias, code, ts)


def _idle_watch(pool, user, pw, mailbox):
    """Persistent IDLE watcher for ONE mailbox on ONE account -- runs until
    pool._stop is set. Pushes any new Walmart OTP code straight into the
    shared cache the instant Gmail notifies of new mail: no polling window,
    so nothing can be buried past a recency cutoff the way _scan_inbox's
    newest-300 window can be. Reconnects on any error rather than dying --
    there's only one Gmail account backing this, no failover, so this needs
    to keep trying rather than silently going dark."""
    conn = None
    last_count = None
    while not pool._stop.is_set():
        try:
            if conn is None:
                conn = imaplib.IMAP4_SSL(IMAP_HOST, IMAP_PORT, timeout=20)
                conn.login(user, pw.replace(" ", ""))
                typ, data = conn.select(mailbox)
                last_count = int(data[0]) if typ == "OK" and data and data[0] else 0
                pool.log(f"[imap_pool] IDLE watching {mailbox} on {user} (count={last_count})")

            got = _idle_wait_for_change(conn, _IDLE_WAKE_TIMEOUT)

            if got:
                typ, data = conn.select(mailbox)
                new_count = int(data[0]) if typ == "OK" and data and data[0] else last_count
                if new_count > last_count:
                    for raw in _fetch_new_messages(conn, last_count, new_count):
                        parsed = _parse_walmart_otp(raw)
                        if not parsed:
                            continue
                        alias, code, ts = parsed
                        with pool._lock:
                            existing = pool._cache.get(alias)
                            if not existing or ts > existing[1]:
                                pool._cache[alias] = (code, ts)
                        pool.log(f"[imap_pool] IDLE ({mailbox}) caught code for {alias}")
                last_count = new_count
        except Exception as e:
            pool.log(f"[imap_pool] IDLE watcher {user}/{mailbox} error: {type(e).__name__}: {e} -- reconnecting")
            try:
                if conn:
                    conn.logout()
            except Exception:
                pass
            conn = None
            pool._stop.wait(_IDLE_RECONNECT_BACKOFF)
    try:
        if conn:
            conn.logout()
    except Exception:
        pass


_GM_RAW_QUERY = 'in:anywhere from:walmart "verification code"'


def _scan_inbox(user, app_password, log=None):
    """One pass over one inbox. Returns list of (alias, code, ts, subject).

    Uses Gmail's X-GM-RAW search extension with 'in:anywhere' so mail that
    Gmail routed to Spam (common for a never-before-seen sender doing bulk
    signups) is still found, not just INBOX. X-GM-RAW ignores the currently
    selected mailbox when matching, but IMAP still requires one to be
    selected and returned ids are only valid via UID commands in that case
    -- falls back to a plain INBOX-only SEARCH/FETCH if X-GM-RAW errors
    (e.g. a future non-Gmail host)."""
    found = []
    pw = app_password.replace(" ", "")
    try:
        M = imaplib.IMAP4_SSL(IMAP_HOST, IMAP_PORT, timeout=20)
    except Exception as e:
        if log:
            log(f"[imap_pool] {user}: connect error {type(e).__name__}: {e}")
        return found
    try:
        M.login(user, pw)
        M.select("INBOX")
        use_uid = False
        ids = []
        try:
            escaped = _GM_RAW_QUERY.replace('"', '\\"')
            typ, data = M.uid("search", None, "X-GM-RAW", f'"{escaped}"')
            if typ == "OK" and data and data[0]:
                ids = data[0].split()
                use_uid = True
        except Exception as e:
            if log:
                log(f"[imap_pool] {user}: X-GM-RAW search error {type(e).__name__}: {e}")
        if not ids:
            typ, data = M.search(None, '(FROM "walmart") (OR (SUBJECT "verification code") (BODY "verification code"))')
            ids = data[0].split() if data and data[0] else []
            use_uid = False
        if not ids:
            return found
        ids = ids[-MAX_SCAN_PER_INBOX:][::-1]
        # One FETCH per message was the actual bottleneck (~0.6s of round-trip
        # latency each, ~35s+ for a 60-message scan) even though the search
        # itself takes ~2s -- batching every id into a single FETCH command
        # cuts that to well under 1s regardless of scan size.
        batch = b",".join(i if isinstance(i, bytes) else i.encode() for i in ids)
        if use_uid:
            typ, msgdata = M.uid("fetch", batch, "(RFC822)")
        else:
            typ, msgdata = M.fetch(batch, "(RFC822)")
        if typ != "OK" or not msgdata:
            return found
        raw_messages = [item[1] for item in msgdata if isinstance(item, tuple)]
        for raw in raw_messages:
            msg = email.message_from_bytes(raw)
            subject = _decode(msg.get("Subject"))
            frm = _decode(msg.get("From"))
            to = _decode(msg.get("To")) + " " + _decode(msg.get("Delivered-To"))
            date_hdr = msg.get("Date")
            try:
                dt = email.utils.parsedate_to_datetime(date_hdr)
                ts = dt.timestamp()
            except Exception:
                ts = 0
            if "walmart" not in (frm + subject).lower():
                continue
            body = _body_text(msg)
            code = _extract_code(subject, body)
            if not code:
                continue
            # extract the destination alias (the address the OTP was actually sent to)
            m = re.search(r"[\w.+-]+@[\w.-]+", to)
            alias = m.group(0).lower() if m else None
            if alias:
                found.append((alias, code, ts, subject))
    except Exception as e:
        if log:
            log(f"[imap_pool] {user}: scan error {type(e).__name__}: {e}")
    finally:
        try:
            M.logout()
        except Exception:
            pass
    return found


# ---- batched resolver ----
# The per-alias targeted search (_targeted_search) is correct but scales the
# WRONG way: one search, on its own connection, per waiting worker. Gmail
# allows ~15 simultaneous IMAP connections per account, so worker count runs
# straight into that ceiling -- measured live at 24 workers, where a plain
# login was refused with "[ALERT] Too many simultaneous connections".
#
# The resolver inverts it: ONE thread, ONE connection, issuing ONE search
# that covers EVERY alias currently waiting:
#
#   in:anywhere (to:a OR to:b OR ...) "verification code" newer_than:1h
#
# Gmail does the fan-out server-side, so 50 waiting workers cost the same as
# 1, and connection count stops depending on worker count entirely. The
# `newer_than` clause also keeps the query cheap against a mailbox that has
# accumulated ~45k verification-code mails.
_RESOLVER_INTERVAL_SEC = float(os.environ.get("WV_IMAP_RESOLVER_SEC", "5"))   # cadence; also the worst-case pickup latency
_RESOLVER_BATCH = int(os.environ.get("WV_IMAP_BATCH", "25"))         # aliases per search -- X-GM-RAW has a practical
                              # length ceiling, so chunk rather than build one
                              # unbounded query. Still O(1) connections.
_RESOLVER_WINDOW = "1h"      # only look at recent mail
# Mailboxes the map builder sweeps, each with its OWN watermark (IMAP UIDs are
# per-mailbox, so they are not interchangeable).
#
# Gmail's All Mail is a superset of INBOX and archived mail but deliberately
# EXCLUDES Spam and Trash -- so sweeping All Mail alone is not enough, Spam has
# to be swept explicitly. Measured 2026-08-08: Spam held 0 Walmart codes, so
# this is insurance rather than a live fix, but a bulk signup run is exactly
# the workload Gmail starts spam-foldering, and going blind there would cost a
# 600s timeout plus a redundant OTP for every affected account.
#
# The quotes are REQUIRED -- these names contain spaces, and an unquoted SELECT
# fails with 'Could not parse command'.
_ALL_MAIL = '"[Gmail]/All Mail"'
_BUILDER_MAILBOXES = [_ALL_MAIL, '"[Gmail]/Spam"']
# How much older than since_epoch a code may be and still count as "ours".
#
# This compares two DIFFERENT clocks: since_epoch is local time taken just
# before SignUp(1), while ts comes from the Date header stamped by Walmart's
# mail server. The old value was 2 seconds, which is far tighter than the skew
# between two unrelated machines. Observed 2026-08-08: the pool logged
# "IDLE caught code for <alias>" and wait_for_code STILL returned nothing --
# the code was published and then rejected as stale by this check. The worker
# then sat out its full timeout and its retry sent another OTP, which is both
# the throughput loss and the address-poisoning loop.
#
# 90s is far beyond any plausible NTP skew while staying well inside the ~10
# minute code lifetime. Accepting a slightly older code is cheap: if it is
# genuinely a stale one from a previous attempt, SignUp(2) rejects it and we
# retry -- much cheaper than discarding a valid code and re-sending.
_CLOCK_SKEW_SLACK_SEC = 90

_RESOLVER_REWIND_UIDS = 400  # how far BEHIND the current high-water mark to
                              # start, so codes already in flight when the pool
                              # starts are still harvested (see _resolver_loop)

_TARGETED_GRACE_SEC = float(os.environ.get("WV_IMAP_GRACE_SEC", "120"))    # was 45. The batched resolver now sweeps every
                              # waiting alias every _RESOLVER_INTERVAL_SEC on a
                              # SHARED connection, so it should always find a
                              # delivered code long before this fires. Kept as a
                              # last-resort backstop only -- it's the path that
                              # scales connections with worker count, which is
                              # exactly what exhausted Gmail's limit at 24
                              # workers, so it must stay rare.
_TARGETED_INTERVAL_SEC = float(os.environ.get("WV_IMAP_TARGETED_SEC", "15"))  # cadence for the fallback checks thereafter
_TARGETED_POOL_SIZE = int(os.environ.get("WV_IMAP_CONNS", "5"))      # max concurrent connections per account for the fallback


def _targeted_search(conn, alias, since_epoch, log=None):
    """One alias-scoped search on an already-connected+selected IMAP
    connection. Unlike _scan_inbox's broad newest-N window, this is immune
    to burial -- Gmail indexes 'to:' server-side, so it finds the message
    regardless of how much other mail has landed since. Returns (code, ts)
    or None."""
    try:
        # X-GM-RAW is a GMAIL-ONLY extension. On any other server (this
        # deployment can point at Fastmail) it errors, which silently killed
        # this whole fallback path: 520 signups yielded only 142 codes because
        # the targeted lookup never worked and the batched resolver's UID
        # rewind window could not keep up. Try Gmail's fast path, then fall
        # back to a plain RFC-3501 TO search, which every IMAP server supports.
        ids = []
        try:
            query = f'in:anywhere to:{alias} "verification code"'
            escaped = query.replace('"', '\\"')
            typ, data = conn.uid("search", None, "X-GM-RAW", f'"{escaped}"')
            ids = data[0].split() if typ == "OK" and data and data[0] else []
        except Exception:
            ids = []
        if not ids:
            try:
                typ, data = conn.uid("search", None, "TO", f'"{alias}"')
                ids = data[0].split() if typ == "OK" and data and data[0] else []
            except Exception as e:
                if log:
                    log(f"[imap_pool] TO-search failed for {alias}: {type(e).__name__}")
                return None
        if not ids:
            return None
        ids = ids[-10:]  # only need the newest handful for one alias
        batch = b",".join(ids)
        typ, msgdata = conn.uid("fetch", batch, "(RFC822)")
        if typ != "OK" or not msgdata:
            return None
        raws = [item[1] for item in msgdata if isinstance(item, tuple)]
        best = None
        for raw in raws:
            msg = email.message_from_bytes(raw)
            subject = _decode(msg.get("Subject"))
            frm = _decode(msg.get("From"))
            to = (_decode(msg.get("To")) + " " + _decode(msg.get("Delivered-To"))).lower()
            if alias not in to or "walmart" not in (frm + subject).lower():
                continue
            date_hdr = msg.get("Date")
            try:
                ts = email.utils.parsedate_to_datetime(date_hdr).timestamp()
            except Exception:
                ts = 0
            if ts < since_epoch - 2:
                continue
            body = _body_text(msg)
            code = _extract_code(subject, body)
            if code and (not best or ts > best[1]):
                best = (code, ts)
        return best
    except Exception as e:
        if log:
            log(f"[imap_pool] targeted search error for {alias}: {type(e).__name__}: {e}")
        return None


def _harvest_new(conn, last_uid, log=None):
    """Map-builder sweep: parse every Walmart OTP mail NEWER than last_uid.

    Returns (results, new_last_uid) where results is [(alias, code, ts), ...].

    This is deliberately NOT scoped to the aliases anyone is currently waiting
    for. Building the whole alias->code map from each message exactly once is
    O(new mail); searching per-waiting-alias re-reads the same backlog on
    every sweep and is O(aliases x recent mail). Measured 2026-08-08: the
    per-alias form took 20.6s for just 5 aliases and re-fetched 11 messages it
    had already seen, so at 40 workers a nominally 5s sweep took longer than a
    minute and codes were arriving faster than they could be picked up.

    The UID watermark is what makes it gap-free: UIDs only ever increase, so
    "everything above the last one I processed" can't silently skip a message
    the way a newest-N window can once volume is high.
    """
    out = []
    try:
        # Restrict by UID range server-side, so an inbox with 100k+ messages
        # costs the same as an empty one.
        # Plain UID-range search, deliberately WITHOUT X-GM-RAW. Gmail's
        # full-text search costs ~10s against this 110k-message mailbox no
        # matter how the range is restricted (measured), which would put a
        # floor under the sweep cadence. A bare UID range is answered from the
        # index and returns in milliseconds; we then fetch only the handful of
        # genuinely new messages and apply _parse_walmart_otp ourselves.
        # Filtering in Python is also strictly safer here -- it no longer
        # depends on Gmail matching `from:walmart`, so a sender-format change
        # can't silently empty the map.
        # NOOP first: a long-lived connection with INBOX selected is only told
        # about newly-arrived messages in response to a command, so without
        # this a sweep can keep answering from a stale view of the mailbox.
        try:
            conn.noop()
        except Exception:
            pass
        rng = f"{last_uid + 1}:*"
        typ, data = conn.uid("search", None, "UID", rng)
        if typ != "OK" or not data or not data[0]:
            return out, last_uid
        ids = [int(x) for x in data[0].split()]
        # '<n>:*' always returns at least the highest UID even when nothing is
        # newer, so drop anything we've already accounted for.
        ids = [u for u in ids if u > last_uid]
        if not ids:
            return out, last_uid
        batch = ",".join(str(u) for u in ids).encode()
        typ, msgdata = conn.uid("fetch", batch, "(RFC822)")
        if typ != "OK":
            return out, last_uid
        for part in msgdata or []:
            if not isinstance(part, tuple) or len(part) < 2:
                continue
            parsed = _parse_walmart_otp(part[1])
            if parsed:
                out.append(parsed)
        return out, max(ids)
    except Exception as e:
        if log:
            log(f"[imap_pool] harvest error: {type(e).__name__}: {e}")
    return out, last_uid


def _highest_uid(conn):
    """Current max UID, used to start the watermark at 'now' so a first sweep
    doesn't drag the entire historical backlog through the parser.

    Uses the last message's UID via a bounded FETCH rather than
    `UID SEARCH ALL`, which returns every UID in a 110k-message mailbox and
    measured at ~10s."""
    try:
        typ, data = conn.status("INBOX", "(UIDNEXT)")
        if typ == "OK" and data and data[0]:
            m = re.search(rb"UIDNEXT\s+(\d+)", data[0])
            if m:
                return int(m.group(1)) - 1
    except Exception:
        pass
    try:  # fallback: newest message by sequence number
        typ, data = conn.fetch("*", "(UID)")
        if typ == "OK" and data and data[0]:
            m = re.search(rb"UID\s+(\d+)", data[0] if isinstance(data[0], bytes) else data[0][0])
            if m:
                return int(m.group(1))
    except Exception:
        pass
    return 0


class ImapPool:
    """Background poller + shared code cache. Call start() once, then
    wait_for_code(alias, since_epoch, timeout) from any number of threads."""

    # NOTE: deliberately NO prearm() method here.
    #
    # careers_signup guards its pre-arm with hasattr(imap_pool, "prearm"), so
    # adding one to this class silently changes the SIGNUP flow too. A version
    # of that was added 2026-08-11 alongside a shared-AYCD-group experiment,
    # and the pair took verify from ~90% to 3% ("no email OTP arrived in
    # time" x1387 at 200 workers). Both were reverted. Pre-arming may well be
    # right -- it is what the AYCD docs prescribe -- but it must be measured
    # on the verify path ALONE before it is allowed to affect gen.

    def __init__(self, poll_interval=None, log=None):
        s = config.load_settings()
        self.poll_interval = poll_interval or s["imap_poll_interval_sec"]
        self.log = log or (lambda *a: None)
        self._cache = {}   # alias(lower) -> (code, ts)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None
        self._scan_count = 0
        # Targeted-lookup fallback (see _targeted_search): a small BOUNDED
        # pool of persistent connections per account -- up to
        # _TARGETED_POOL_SIZE running truly concurrently (not one-per-worker,
        # that's the exact problem ImapPool exists to avoid; just enough
        # parallelism that a burst of stragglers doesn't queue behind a
        # single connection). Gmail allows ~15 simultaneous IMAP connections
        # per account, so 5 here + 1 for the broad scan leaves headroom.
        self._targeted_meta_lock = threading.Lock()
        self._targeted_ready = {}  # user -> queue.Queue of idle live connections
        self._targeted_sems = {}   # user -> Semaphore capping total connections created
        self._idle_threads = []    # one per (account, mailbox) -- see _idle_watch
        # Batched resolver (see _resolver_loop): the set of aliases currently
        # blocked in wait_for_code, so ONE search can cover all of them.
        self._waiting = {}         # alias(lower) -> earliest since_epoch still wanted
        self._waiting_lock = threading.Lock()
        self._resolver_thread = None

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        # IDLE watchers are the fast path (push notifications, no polling
        # window to be buried past); _run()'s poll above stays running
        # unchanged underneath as a redundant backstop -- this is the only
        # Gmail account available (no failover to a second inbox), so
        # keeping both live is deliberate rather than replacing one with
        # the other.
        self._idle_threads = []
        for user, pw in load_imap_accounts():
            for mailbox in _IDLE_MAILBOXES:
                t = threading.Thread(target=_idle_watch, args=(self, user, pw, mailbox), daemon=True)
                t.start()
                self._idle_threads.append(t)
        # Batched resolver: constant connection count, covers every waiting
        # alias per sweep. This is the backstop that lets worker count scale
        # independently of Gmail's per-account connection limit.
        self._resolver_thread = threading.Thread(target=self._resolver_loop, daemon=True)
        self._resolver_thread.start()

        # Pre-warm the targeted pool with a STAGGER.
        #
        # The server limits how fast you may LOG IN, not how many connections
        # you may hold: measured on Fastmail, 40 simultaneous logins got 19
        # rejected with "too many authentication attempts", while 100 logins
        # spaced 250ms apart all connected and then served 825 searches/sec.
        # Creating connections lazily (on worker demand) produces exactly the
        # burst that trips the limiter, so open them gently up front instead
        # and let _targeted_acquire reuse them for the rest of the run.
        n = int(os.environ.get("WV_IMAP_PREWARM", "0"))
        if n > 0:
            delay = float(os.environ.get("WV_IMAP_PREWARM_DELAY", "0.25"))
            threading.Thread(target=self._prewarm, args=(n, delay), daemon=True).start()

    def _prewarm(self, n, delay):
        opened = 0
        for user, pw in load_imap_accounts():
            ready = self._targeted_ready.setdefault(user, queue.Queue())
            sem = self._targeted_sems.setdefault(user, threading.Semaphore(_TARGETED_POOL_SIZE))
            for _ in range(n):
                if self._stop.is_set():
                    return
                if not sem.acquire(blocking=False):
                    break                      # pool is already at its cap
                try:
                    conn = imaplib.IMAP4_SSL(IMAP_HOST, IMAP_PORT, timeout=20)
                    conn.login(user, pw.replace(" ", ""))
                    conn.select("INBOX")
                    ready.put(conn)
                    opened += 1
                except Exception:
                    sem.release()
                time.sleep(delay)
        if self.log:
            self.log(f"imap prewarm: {opened} connections ready")

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
        # daemon=True on each -- worst case (mid-IDLE-wait) takes up to
        # _IDLE_WAKE_TIMEOUT to notice _stop, so this join is best-effort,
        # not a hard requirement for clean shutdown.
        for t in self._idle_threads:
            t.join(timeout=2)
        self._idle_threads = []
        if self._resolver_thread:
            self._resolver_thread.join(timeout=_RESOLVER_INTERVAL_SEC + 2)
            self._resolver_thread = None
        with self._targeted_meta_lock:
            for q in self._targeted_ready.values():
                while not q.empty():
                    try:
                        q.get_nowait().logout()
                    except Exception:
                        pass
            self._targeted_ready.clear()
            self._targeted_sems.clear()

    def _publish(self, alias, code, ts):
        """Record a code in the shared cache, keeping the newest per alias."""
        alias_l = alias.lower()
        with self._lock:
            existing = self._cache.get(alias_l)
            if not existing or ts > existing[1]:
                self._cache[alias_l] = (code, ts)

    def _resolver_loop(self):
        """MAP BUILDER: one connection per account, re-used for the whole run,
        parsing every new Walmart OTP mail exactly once into the shared
        alias->code map.

        Runs unconditionally rather than only when someone is waiting: a code
        that lands slightly before its worker starts waiting still belongs in
        the map, and harvesting is cheap because the UID watermark means each
        message is fetched once, ever.

        Worker threads never open IMAP connections -- they only read the map --
        so connection count is independent of worker count. That's what lifts
        the ~15-connection-per-account Gmail ceiling that refused logins
        outright at 24 workers.
        """
        conns = {}
        watermarks = {}
        while not self._stop.is_set():
            for user, pw in load_imap_accounts():
                conn = conns.get(user)
                try:
                    if conn is None:
                        conn = imaplib.IMAP4_SSL(IMAP_HOST, IMAP_PORT, timeout=30)
                        conn.login(user, pw.replace(" ", ""))
                        conns[user] = conn
                        self.log(f"[imap_pool] map builder connected ({user})")
                    # Sweep each mailbox with its OWN watermark -- IMAP UIDs are
                    # per-mailbox, so one shared number would be meaningless.
                    for mailbox in _BUILDER_MAILBOXES:
                        key = (user, mailbox)
                        typ, _sel = conn.select(mailbox)
                        if typ != "OK":
                            if key not in watermarks:   # log once, not every sweep
                                self.log(f"[imap_pool] cannot select {mailbox} -- skipping")
                                watermarks[key] = 0
                            continue
                        if key not in watermarks:
                            # Start the watermark in the PAST, not at "now".
                            # Learned the hard way: a code can land between
                            # SignUp(1) and the builder's first sweep, and
                            # starting at "now" makes it permanently invisible
                            # -- the worker then times out and its retry sends
                            # ANOTHER OTP, which is exactly the address-
                            # poisoning loop we are trying to stop. Rewinding
                            # is also the only configuration measured to work
                            # end-to-end (6/6 on a path that scored 0/25).
                            # wait_for_code still discards anything older than
                            # its own since_epoch, so over-reaching is harmless.
                            watermarks[key] = max(_highest_uid(conn) - _RESOLVER_REWIND_UIDS, 0)
                            self.log(f"[imap_pool] sweeping {mailbox} from uid={watermarks[key]}")
                        found, watermarks[key] = _harvest_new(conn, watermarks[key], self.log)
                        for alias, code, ts in found:
                            self._publish(alias, code, ts)
                        if found:
                            self.log(f"[imap_pool] map builder +{len(found)} codes "
                                     f"from {mailbox} (uid<={watermarks[key]})")
                except Exception as e:
                    self.log(f"[imap_pool] map builder error ({user}): "
                             f"{type(e).__name__}: {e} -- reconnecting")
                    try:
                        conn.logout()
                    except Exception:
                        pass
                    conns.pop(user, None)
            self._stop.wait(_RESOLVER_INTERVAL_SEC)
        for c in conns.values():
            try:
                c.logout()
            except Exception:
                pass

    def _targeted_acquire(self, user, pw):
        """Reuse an idle pooled connection if one's free; otherwise create a
        new one, blocking only if _TARGETED_POOL_SIZE connections for this
        account are already alive and checked out."""
        with self._targeted_meta_lock:
            ready = self._targeted_ready.setdefault(user, queue.Queue())
            sem = self._targeted_sems.setdefault(user, threading.Semaphore(_TARGETED_POOL_SIZE))
        try:
            conn = ready.get_nowait()
            try:
                conn.noop()
                return conn
            except Exception:
                try:
                    conn.logout()
                except Exception:
                    pass
                sem.release()  # that slot's connection died -- free the permit, fall through
        except queue.Empty:
            pass
        sem.acquire()
        try:
            conn = imaplib.IMAP4_SSL(IMAP_HOST, IMAP_PORT, timeout=20)
            conn.login(user, pw.replace(" ", ""))
            conn.select("INBOX")
            return conn
        except Exception:
            sem.release()
            raise

    def _targeted_release(self, user, conn):
        self._targeted_ready[user].put(conn)

    def _targeted_lookup(self, alias, since_epoch):
        """Alias-scoped fallback search across every enabled inbox, up to
        _TARGETED_POOL_SIZE of these running truly concurrently. Only
        reached after wait_for_code's grace period, so this stays rare
        relative to the free cache checks."""
        for user, pw in load_imap_accounts():
            try:
                conn = self._targeted_acquire(user, pw)
            except Exception as e:
                self.log(f"[imap_pool] targeted connect error for {user}: {type(e).__name__}: {e}")
                continue
            try:
                hit = _targeted_search(conn, alias, since_epoch, log=self.log)
            finally:
                self._targeted_release(user, conn)
            if hit:
                return hit
        return None

    def _run(self):
        while not self._stop.is_set():
            accounts = load_imap_accounts()
            if not accounts:
                self.log("[imap_pool] no imap_accounts.txt entries configured")
            for user, pw in accounts:
                if self._stop.is_set():
                    return
                found = _scan_inbox(user, pw, log=self.log)
                if found:
                    with self._lock:
                        for alias, code, ts, subject in found:
                            existing = self._cache.get(alias)
                            if not existing or ts > existing[1]:
                                self._cache[alias] = (code, ts)
            self._scan_count += 1
            self._stop.wait(self.poll_interval)

    def wait_for_code(self, alias, since_epoch, timeout):
        """Block (cheaply, just checking the shared cache) until a code newer
        than since_epoch appears for this alias, or timeout elapses. Falls
        back to AYCD Inbox (aycd_inbox.py) for aliases whose mail never lands
        in the Gmail inboxes this pool scans -- checked every few seconds
        alongside the cheap cache check, not on every 0.5s tick. After
        _TARGETED_GRACE_SEC with no hit, also starts a targeted per-alias
        IMAP search every _TARGETED_INTERVAL_SEC -- the broad background
        scan only ever looks at the newest MAX_SCAN_PER_INBOX matches across
        EVERY alias combined, so a real, already-delivered code can get
        pushed out of that window before any scan pass ever sees it once
        total OTP-mail volume is high enough (confirmed live). A targeted
        search is scoped to just this alias, so it's immune to that.

        The alias is REGISTERED with the batched resolver for the duration of
        the wait (see _resolver_loop): one shared connection sweeps every
        waiting alias every _RESOLVER_INTERVAL_SEC, so this call opens no
        IMAP connection of its own. That's what decouples worker count from
        Gmail's ~15-connection-per-account limit -- measured live: at 24
        workers the old per-alias fallback exhausted it outright. The
        per-alias targeted search is kept as a last-resort backstop, but its
        grace period is now long enough that the resolver normally wins
        first."""
        alias_l = alias.lower()
        aycd_enabled = config.load_settings().get("aycd_enabled", True)
        t0 = time.time()
        next_aycd_check = t0
        aycd_interval = 3  # matches this pool's own IMAP scan cadence
        next_targeted_check = t0 + _TARGETED_GRACE_SEC
        with self._waiting_lock:
            prev = self._waiting.get(alias_l)
            self._waiting[alias_l] = min(prev, since_epoch) if prev else since_epoch
        try:
            return self._wait_loop(alias, alias_l, since_epoch, timeout, t0,
                                    aycd_enabled, next_aycd_check, aycd_interval,
                                    next_targeted_check)
        finally:
            with self._waiting_lock:
                self._waiting.pop(alias_l, None)

    def _wait_loop(self, alias, alias_l, since_epoch, timeout, t0,
                    aycd_enabled, next_aycd_check, aycd_interval, next_targeted_check):
        while time.time() - t0 < timeout:
            with self._lock:
                entry = self._cache.get(alias_l)
            if entry:
                code, ts = entry
                if ts >= since_epoch - _CLOCK_SKEW_SLACK_SEC:
                    return code
            now = time.time()
            if aycd_enabled and now >= next_aycd_check:
                next_aycd_check = now + aycd_interval
                try:
                    import aycd_inbox
                    code = aycd_inbox.get_code(alias, since_epoch=since_epoch, verbose=False)
                    if code:
                        return code
                except Exception as e:
                    self.log(f"[imap_pool] aycd check error for {alias}: {type(e).__name__}: {e}")
            if now >= next_targeted_check:
                next_targeted_check = now + _TARGETED_INTERVAL_SEC
                hit = self._targeted_lookup(alias_l, since_epoch)
                if hit:
                    code, ts = hit
                    with self._lock:
                        existing = self._cache.get(alias_l)
                        if not existing or ts > existing[1]:
                            self._cache[alias_l] = (code, ts)
                    return code
            time.sleep(0.5)
        return None

    def stats(self):
        with self._lock:
            return {"cached_aliases": len(self._cache), "scan_passes": self._scan_count}


if __name__ == "__main__":
    pool = ImapPool(poll_interval=3, log=print)
    pool.start()
    print("polling... Ctrl+C to stop")
    try:
        while True:
            time.sleep(5)
            print("stats:", pool.stats())
    except KeyboardInterrupt:
        pool.stop()
