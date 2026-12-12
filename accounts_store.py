"""
Idempotent, thread-safe management of the accounts.txt / output-list files.

Core guarantee: reconcile_membership() ensures an account ends up in EXACTLY
one file among a mutually-exclusive group (e.g. accounts_sms.txt vs
accounts_nosms.txt), with no duplicate entries across re-runs, and
automatically migrates an account between files if its status changes on a
later run (e.g. an account moves from nosms -> sms once it gets a number).
"""
import os
import re
import json
import threading

import config

_lock = threading.Lock()


def _read_lines(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [l.rstrip("\n") for l in f if l.strip()]


def _write_lines(path, lines):
    with open(path, "w", encoding="utf-8") as f:
        for l in lines:
            f.write(l + "\n")


def _parse_entry(line):
    """'email:password' or 'email:password  # reason' -> (email, password, reason_or_None)."""
    line = line.strip()
    reason = None
    # A '#' only starts a trailing comment when WHITESPACE precedes it, which
    # is how this module writes annotations ('email:password  # reason').
    # partition('#') on a bare '#' silently truncated any password containing
    # one: flynavy supplied 791 of 2726 passwords with '#', and every account
    # that reached this parser logged in with a chopped password and failed
    # USER_AUTH_FAIL forever -- indistinguishable from genuinely bad
    # credentials. Requiring the space keeps the annotation format working.
    m = re.search(r"\s#", line)
    if m:
        reason = line[m.end():].strip() or None
        line = line[:m.start()].strip()
    # Accept 'email:password' OR 'email,password' -- use whichever separator
    # comes first (the email contains neither before it). Comma-format lists
    # were silently dropped before this, losing the entire file if it used
    # commas (measured 2026-08-29: 1477 of 1721 accounts skipped on one list).
    seps = [i for i in (line.find(":"), line.find(",")) if i != -1]
    if not seps:
        return None
    idx = min(seps)
    email, password = line[:idx].strip(), line[idx + 1:].strip()
    if not email:
        return None
    return email, password, reason


def _format_entry(email, password, reason=None):
    base = f"{email}:{password}"
    if reason:
        base += f"  # {reason}"
    return base


# ---------------- master accounts.txt (input work list) ----------------
def load_accounts(path=None):
    path = path or config.ACCOUNTS_FILE
    out = []
    seen = set()
    skipped = 0
    for l in _read_lines(path):
        parsed = _parse_entry(l)
        if parsed and parsed[0].lower() not in seen:
            out.append((parsed[0], parsed[1]))
            seen.add(parsed[0].lower())
        elif not parsed and "@" in l:
            skipped += 1  # a line that looks like an account but would not parse
    if skipped:
        # LOUD: silently dropping account lines once cost 1477/1721 accounts on
        # a comma-format list. Never let a format mismatch pass quietly again.
        import sys
        print(f"[accounts] WARNING: {skipped} account-looking line(s) in {path} "
              f"could NOT be parsed and were SKIPPED — expected 'email:password' "
              f"or 'email,password'. Loaded {len(out)}.", file=sys.stderr)
    return out


def remove_from_accounts(email, path=None):
    path = path or config.ACCOUNTS_FILE
    with _lock:
        email_l = email.lower()
        lines = _read_lines(path)
        kept = []
        for l in lines:
            parsed = _parse_entry(l)
            if parsed and parsed[0].lower() == email_l:
                continue
            kept.append(l)
        if len(kept) != len(lines):
            _write_lines(path, kept)


def update_account_password(email, new_password, path=None):
    """Rewrite this account's password in place in accounts.txt (position
    and any trailing '# reason' comment preserved). Used after an in-flow
    password reset so the NEXT run (or retry) doesn't hit the same stale,
    now-wrong password again."""
    path = path or config.ACCOUNTS_FILE
    with _lock:
        email_l = email.lower()
        lines = _read_lines(path)
        out = []
        changed = False
        for l in lines:
            parsed = _parse_entry(l)
            if parsed and parsed[0].lower() == email_l:
                out.append(_format_entry(parsed[0], new_password, parsed[2]))
                changed = True
            else:
                out.append(l)
        if changed:
            _write_lines(path, out)
        return changed


# ---------------- generic mutually-exclusive list reconciliation ----------------
def reconcile_membership(target_path, other_paths, email, password, reason=None):
    """Ensure `email` ends up ONLY in target_path among [target_path] + other_paths.
    No duplicates on repeat runs; migrates between files if status changed."""
    with _lock:
        email_l = email.lower()

        for p in other_paths:
            lines = _read_lines(p)
            kept = []
            changed = False
            for l in lines:
                parsed = _parse_entry(l)
                if parsed and parsed[0].lower() == email_l:
                    changed = True
                    continue
                kept.append(l)
            if changed:
                _write_lines(p, kept)

        lines = _read_lines(target_path)
        already = False
        out = []
        for l in lines:
            parsed = _parse_entry(l)
            if parsed and parsed[0].lower() == email_l:
                already = True
                out.append(_format_entry(email, password, reason))
            else:
                out.append(l)
        if not already:
            out.append(_format_entry(email, password, reason))
        _write_lines(target_path, out)


def is_member(path, email):
    email_l = email.lower()
    for l in _read_lines(path):
        parsed = _parse_entry(l)
        if parsed and parsed[0].lower() == email_l:
            return True
    return False


def load_emails(path):
    out = set()
    for l in _read_lines(path):
        parsed = _parse_entry(l)
        if parsed:
            out.add(parsed[0].lower())
    return out


# ---------------- per-mode convenience wrappers ----------------
def record_check_result(email, password, has_phone):
    """has_phone True -> accounts_sms.txt, False -> accounts_nosms.txt, and
    removed from accounts.txt (a definitive result — not retried again).
    Never called for errored/undetermined checks (caller should skip those,
    leaving them in accounts.txt so the next run retries them)."""
    if has_phone:
        reconcile_membership(config.ACCOUNTS_SMS_FILE, [config.ACCOUNTS_NOSMS_FILE], email, password)
    else:
        reconcile_membership(config.ACCOUNTS_NOSMS_FILE, [config.ACCOUNTS_SMS_FILE], email, password)
    remove_from_accounts(email)


def record_verify_success(email, password, phone_last4=None, phone_full=None):
    # Save the FULL phone number attached to the account when we have it
    # (falls back to last4 for paths that only know the masked digits).
    if phone_full:
        reason = f"phone={phone_full}"
    elif phone_last4:
        reason = f"last4={phone_last4}"
    else:
        reason = None
    reconcile_membership(config.ACCOUNTS_VERIFIED_FILE, [config.ACCOUNTS_INVALID_FILE], email, password, reason)
    remove_from_accounts(email)
    clear_failure(email)


def record_verify_invalid(email, password, reason):
    reconcile_membership(config.ACCOUNTS_INVALID_FILE, [config.ACCOUNTS_VERIFIED_FILE], email, password, reason)
    remove_from_accounts(email)
    clear_failure(email)


def record_already_verified(email, password, phone_last4=None):
    """The account already had a phone on file when we signed in.

    Not a success (we did not verify it) and not a failure (nothing is wrong
    with it) -- it simply does not need this flow. Moving it aside keeps it
    out of every future run instead of paying for a number to replace a phone
    Walmart already accepts. Removed from accounts.txt like any other terminal
    outcome, and its failure count is cleared since it never actually failed."""
    # If WE already SMS-verified this account, the "phone on file" it now reports
    # is the one WE added -- re-detecting it and filing to alreadyVerified would
    # double-count our own work (measured 2026-08-28: 161 such dupes on zarak
    # after re-processing). It's already recorded under accounts_verified, so
    # just take it out of the queue rather than counting it a second time.
    if is_member(config.ACCOUNTS_VERIFIED_FILE, email):
        remove_from_accounts(email)
        clear_failure(email)
        return
    # Same trap, two more files. In a gen+verify instance EVERY account is one we
    # made, so a phone "already on file" is a phone WE added -- most often when
    # mode 7 completed the phone-add but was killed before _gv_promote_to_sms
    # moved the entry from Generated.txt to GeneratedSMS.txt. A later verify pass
    # then signs in, sees the phone, and files our own work as a foreign account.
    # Measured 2026-09-05 on BM25_20K: 18 accounts, all present in Generated.txt
    # and none in AlreadyGenerated.txt, i.e. every one was ours. Record them as
    # the successes they are instead of parking them out of the deliverable.
    if is_member(config.GENERATED_SMS_FILE, email) or is_member(config.GENERATED_FILE, email):
        record_verify_success(email, password, phone_last4)
        return
    reason = f"already had last4={phone_last4}" if phone_last4 else "already had a phone"
    reconcile_membership(config.ACCOUNTS_ALREADY_VERIFIED_FILE,
                          [config.ACCOUNTS_INVALID_FILE], email, password, reason)
    remove_from_accounts(email)
    clear_failure(email)


# ---------------- consecutive-failure tracking (permanent vs transient) ----------------
def _load_failcounts():
    if not os.path.exists(config.FAILCOUNT_FILE):
        return {}
    try:
        with open(config.FAILCOUNT_FILE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def _save_failcounts(d):
    with open(config.FAILCOUNT_FILE, "w", encoding="utf-8") as f:
        json.dump(d, f, indent=2)


# Failures produced by our OWN infrastructure -- a spent proxy, the TLS client
# returning 500, a PX solve that came back 'NaN'. These say nothing about the
# account, so they must never retire one permanently. (2026-09-06: three
# live accounts were written off on "TLSError: /forward HTTP 500" while
# GetLoginOptions still reported signInPreference=PASSWORD for all three.)
_TRANSPORT_MARKERS = (
    "TLSError", "HTTP 500", "HTTP 502", "HTTP 503", "HTTP 504",
    "px refresh failed", "holdcaptcha", "No client initiated",
    "Connection reset", "Read timed out", "Max retries exceeded",
)


def is_transport_error(error):
    """True when `error` is one of ours rather than a verdict about the account."""
    if not error:
        return False
    e = str(error)
    return any(m in e for m in _TRANSPORT_MARKERS)


def record_failure(email, error):
    """Increment this account's consecutive-failure count (across separate
    runs). Returns the new count."""
    with _lock:
        d = _load_failcounts()
        email_l = email.lower()
        entry = d.get(email_l, {"count": 0})
        entry["count"] = entry.get("count", 0) + 1
        entry["last_error"] = str(error)[:200]
        d[email_l] = entry
        _save_failcounts(d)
        return entry["count"]


def clear_failure(email):
    with _lock:
        d = _load_failcounts()
        email_l = email.lower()
        if email_l in d:
            del d[email_l]
            _save_failcounts(d)


def get_failure_count(email):
    d = _load_failcounts()
    entry = d.get(email.lower())
    return entry["count"] if entry else 0


def load_invalid_emails():
    """Emails already permanently marked invalid — both modes skip these."""
    return load_emails(config.ACCOUNTS_INVALID_FILE)


# ---------------- Create Accounts mode (emails.txt / Generated.txt) ----------------
# Plain one-email-per-line format (no ':password' -- careers_signup generates
# its own password per account), separate from the email:password work-list
# format the rest of this module manages.
def load_email_list(path):
    out = []
    seen = set()
    for l in _read_lines(path):
        email = l.split("#", 1)[0].strip()
        if email and email.lower() not in seen:
            out.append(email)
            seen.add(email.lower())
    return out


def remove_email_from_list(email, path):
    with _lock:
        email_l = email.lower()
        lines = _read_lines(path)
        kept = [l for l in lines if l.split("#", 1)[0].strip().lower() != email_l]
        if len(kept) != len(lines):
            _write_lines(path, kept)


def append_generated(email, password, path):
    with _lock:
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"{email}:{password}\n")


def append_already_generated(email, path):
    """Email already had a Walmart account -- no password to record (we
    didn't create it), just note it so it's never retried again."""
    with _lock:
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"{email}\n")
