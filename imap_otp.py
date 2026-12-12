"""
IMAP OTP reader for Walmart email verification codes.

Walmart sends codes from an iCloud relay address whose local part contains
"walmart" (e.g. help_at_walmart_com_...@icloud.com) with subject:
    "Your verification code is 674273"
and body containing:
    "here's your verification code:  674273"

Codes arrive to whichever Gmail inbox backs the iCloud Hide-My-Email alias,
so we search multiple inboxes and take the newest matching mail.
"""
import os
import imaplib
import email
import re
import time
from email.header import decode_header
from datetime import datetime, timezone

import config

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

# Both candidate inboxes (app passwords). Spaces are stripped on login.
def _load_inboxes():
    """Read imap_accounts.txt so a deployment's real mailboxes are used.

    Without this the hardcoded pair below gets tried against whatever
    IMAP_HOST resolves to, every login fails AUTHENTICATIONFAILED, and the
    OTP lookup silently starves -- signups complete but no code is ever
    found, which looks like "the mail never arrived"."""
    import os as _os
    path = _os.path.join(_os.path.dirname(_os.path.abspath(__file__)), "imap_accounts.txt")
    rows = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or ":" not in line:
                    continue
                user, pw = line.split(":", 1)
                if "@" in user:
                    rows.append((user.strip(), pw.strip()))
    except Exception:
        pass
    return rows or [
        ("YOUR_INBOX@gmail.com", "YOUR_GMAIL_APP_PASSWORD"),
        ("YOUR_INBOX2@gmail.com", "YOUR_GMAIL_APP_PASSWORD"),
    ]

INBOXES = _load_inboxes()

SUBJECT_RE = re.compile(r"verification code is\s*(\d{6})", re.I)
BODY_PHRASE_RE = re.compile(r"here'?s your verification code[:\s]*\s*(\d{6})", re.I)
# strict: a mail is only an OTP if the subject or the exact body phrase matches.


def _decode(s):
    if s is None:
        return ""
    parts = decode_header(s)
    out = ""
    for text, enc in parts:
        if isinstance(text, bytes):
            out += text.decode(enc or "utf-8", "replace")
        else:
            out += text
    return out


def _body_text(msg):
    """Return concatenated text/plain + text/html payloads."""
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
    """Return the 6-digit code ONLY for genuine OTP mail. Marketing mail that
    merely contains a 6-digit number is rejected (returns None)."""
    m = SUBJECT_RE.search(subject)
    if m:
        return m.group(1)
    m = BODY_PHRASE_RE.search(body)
    if m:
        return m.group(1)
    # 2026-12-03 template: "Here’s your unique account verification code: &nbsp; 126543"
    # (curly apostrophe, HTML tags/&nbsp; between the phrase and the digits).
    txt = re.sub(r"<[^>]+>", " ", body or "")
    txt = re.sub(r"&nbsp;|&#160;|\xa0", " ", txt)
    m = re.search(r"verification code\s*:?\s*(\d{6})\b", txt, re.I)
    if m:
        return m.group(1)
    return None


def fetch_latest_code(user, app_password, to_alias=None, since_epoch=None,
                      max_scan=15, verbose=True, host=None):
    """
    Connect to one inbox, find the newest Walmart verification mail, return
    (code, meta) or (None, meta). If to_alias is given, prefer mails delivered
    to that alias. If since_epoch is given, ignore mails older than it.
    host defaults to IMAP_HOST (Gmail, for the catch-all inboxes) -- pass a
    different host to poll a directly-owned mailbox (e.g. outlook.office365.com)
    instead."""
    pw = app_password.replace(" ", "")
    meta = {"inbox": user, "matched": None}
    M = imaplib.IMAP4_SSL(host or IMAP_HOST, IMAP_PORT)
    try:
        M.login(user, pw)
        ids = None
        # 2026-12-03: on a huge catch-all Gmail (vesum25, ~940k msgs) the broad
        # SEARCH below returns >1MB of ids and imaplib aborts ("got more than
        # 1000000 bytes") -> EVERY email-code lookup silently fails. On Gmail,
        # do a targeted server-side X-GM-RAW search for this exact alias in
        # All Mail (covers Promotions/Updates/archived) instead.
        if to_alias and "gmail" in (host or IMAP_HOST).lower():
            try:
                if M.select('"[Gmail]/All Mail"', readonly=True)[0] != "OK":
                    M.select("INBOX", readonly=True)
                q = f'in:anywhere to:{to_alias} from:walmart newer_than:1d'
                typ, data = M.search(None, "X-GM-RAW", f'"{q}"')
                ids = data[0].split() if typ == "OK" else None
            except Exception:
                ids = None
                try:
                    M.logout()
                except Exception:
                    pass
                M = imaplib.IMAP4_SSL(host or IMAP_HOST, IMAP_PORT)
                M.login(user, pw)
        if ids is None:
            M.select("INBOX")
            # Broad search: anything mentioning walmart in FROM or SUBJECT.
            typ, data = M.search(None, '(OR FROM "walmart" SUBJECT "verification code")')
            ids = data[0].split()
        if not ids:
            return None, meta
        ids = ids[-max_scan:][::-1]  # newest first
        best = None
        for msgid in ids:
            typ, msgdata = M.fetch(msgid, "(RFC822)")
            if typ != "OK":
                continue
            raw = msgdata[0][1]
            msg = email.message_from_bytes(raw)
            subject = _decode(msg.get("Subject"))
            frm = _decode(msg.get("From"))
            to = _decode(msg.get("To")) + " " + _decode(msg.get("Delivered-To"))
            date_hdr = msg.get("Date")
            try:
                dt = email.utils.parsedate_to_datetime(date_hdr)
                ts = dt.timestamp()
            except Exception:
                dt, ts = None, 0
            if "walmart" not in (frm + subject).lower():
                continue
            if since_epoch and ts and ts < since_epoch:
                continue
            # HARD alias filter: when we know which account we logged into, only
            # accept the code delivered to that exact Hide-My-Email alias. Other
            # accounts' codes share this inbox and must be ignored.
            if to_alias and to_alias.lower() not in to.lower():
                continue
            body = _body_text(msg)
            code = _extract_code(subject, body)
            if not code:
                continue  # not a genuine OTP mail (e.g. marketing)
            cand = {
                "code": code, "subject": subject, "from": frm,
                "to": to.strip(), "date": date_hdr, "ts": ts,
                "alias_match": bool(to_alias and to_alias.lower() in to.lower()),
            }
            if best is None or cand["ts"] > best["ts"]:
                best = cand
        meta["matched"] = best
        return (best["code"] if best else None), meta
    finally:
        try:
            M.logout()
        except Exception:
            pass


def get_code_any_inbox(to_alias=None, since_epoch=None, verbose=True, skip_gmail=False):
    """Search all configured Gmail inboxes, return the newest code found.
    Falls back to AYCD Inbox (aycd_inbox.py) when to_alias is given and
    nothing turned up here -- for accounts whose mail only lands in AYCD's
    Inbox app, never these Gmail inboxes.

    skip_gmail=True skips the Gmail scan entirely and goes straight to
    AYCD -- for a real mailbox (e.g. outlook.com) that will NEVER show up
    in these Gmail catch-all inboxes, scanning them every poll cycle is
    pure wasted time (2 real IMAP login+search+fetch round trips per call,
    called every few seconds for up to otp_wait_timeout) that delays how
    fast an actually-arrived AYCD code gets noticed."""
    if skip_gmail:
        if to_alias:
            try:
                import aycd_inbox
                return aycd_inbox.get_code(to_alias, since_epoch=since_epoch, verbose=verbose)
            except Exception as e:
                if verbose:
                    print(f"[aycd] ERROR {type(e).__name__}: {e}")
        return None

    results = []
    for user, pw in INBOXES:
        try:
            code, meta = fetch_latest_code(user, pw, to_alias=to_alias,
                                           since_epoch=since_epoch, verbose=verbose)
            results.append((code, meta))
            if verbose:
                m = meta.get("matched")
                if m:
                    print(f"[{user}] code={code} to={m['to'][:60]!r} "
                          f"date={m['date']} alias_match={m['alias_match']} subj={m['subject']!r}")
                else:
                    print(f"[{user}] no walmart mail found")
        except Exception as e:
            print(f"[{user}] ERROR {type(e).__name__}: {e}")
    # pick newest code across inboxes
    best = None
    for code, meta in results:
        m = meta.get("matched")
        if code and m:
            if best is None or m["ts"] > best[1]["matched"]["ts"]:
                best = (code, meta)
    if best:
        return best[0]

    if to_alias and config.load_settings().get("aycd_enabled", True):
        try:
            import aycd_inbox
            code = aycd_inbox.get_code(to_alias, since_epoch=since_epoch, verbose=verbose)
            if code:
                return code
        except Exception as e:
            if verbose:
                print(f"[aycd] ERROR {type(e).__name__}: {e}")
    return None


if __name__ == "__main__":
    print("=== TEST A: no alias filter (should find a real OTP, reject marketing) ===")
    code_a = get_code_any_inbox(to_alias=None)
    print("SELECTED CODE (A):", code_a)
    print("\n=== TEST B: hard alias filter for YOUR_ALIAS (should be None if no fresh code) ===")
    code_b = get_code_any_inbox(to_alias="YOUR_ALIAS@icloud.com")
    print("SELECTED CODE (B):", code_b)
