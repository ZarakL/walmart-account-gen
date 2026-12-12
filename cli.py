"""
Walmart Phone Verifier — interactive CLI.

  1) Check accounts   — soft, GetLoginOptions only, no login/IMAP needed
  2) Verify accounts  — full login + phone add/verify pipeline
  3) Create accounts  — careers.walmart.com signup, one new account per email
  4) Configure IMAP inboxes
  5) Settings
  6) Exit

accounts.txt is the master work list (email:password per line). Verified
accounts move to accounts_verified.txt (removed from accounts.txt);
permanently-failing accounts move to accounts_invalid.txt (also removed).
Checked accounts are sorted into accounts_sms.txt / accounts_nosms.txt
without ever duplicating or leaving stale entries across re-runs.

emails.txt is Create Accounts' own separate work list (one email per line,
no password — a fresh Walmart account + random password is generated per
email). A successfully created account moves to Generated.txt as
email:password and is removed from emails.txt. An email that already had a
Walmart account moves to AlreadyGenerated.txt instead (no password — we
didn't create it, and retrying can never change that fact). An email that
exhausts all retries for any other reason is LEFT in emails.txt so a later
run can retry it.
"""
import itertools
import os
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

from rich.table import Table

import config
import accounts_store
import careers_signup
import dashboard
import imap_pool
import aycd_inbox
import pipeline
import pxclient
import smsapi
import sms_provider
import smsonline
import hero
import sms_queue
import tlsclient
import tls_supervisor

console = dashboard.console  # shared: already patched for Windows console encoding

LOGS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")


def _timestamped_log_path(prefix):
    ts = time.strftime("%Y-%m-%d_%H-%M-%S")
    shard = os.environ.get("WV_SHARD", "")   # keep shards' logs from colliding
    return os.path.join(LOGS_DIR, f"{prefix}{shard}_{ts}.log")


_parallax_balance_cache = {"ts": 0.0, "text": None}
_PARALLAX_BALANCE_REFRESH_SEC = 20
_parallax_session_baseline = {"used": None}  # set on the first balance check this process makes

_proxy_count_cache = {"ts": 0.0, "text": None}
_PROXY_COUNT_REFRESH_SEC = 10  # the dashboard redraws at 4Hz -- no reason to
                                # re-read proxies.txt off disk that often


def _parallax_balance_stats():
    """Live Parallax PX quota line, throttled to one real /usage call every
    _PARALLAX_BALANCE_REFRESH_SEC seconds -- /usage is documented free, but
    the dashboard redraws at 4Hz and there's no reason to hit the real
    endpoint that often. Without this, a key running low on quota gives no
    warning until requests just start failing mid-batch.

    Also shows a session counter: usedRequests minus whatever it was the
    FIRST time this process checked, so you can see how much THIS run has
    burned separately from the account's lifetime total."""
    now = time.time()
    if now - _parallax_balance_cache["ts"] > _PARALLAX_BALANCE_REFRESH_SEC or not _parallax_balance_cache["text"]:
        try:
            st, body = pxclient.usage()
            if st == 200 and isinstance(body, dict):
                used_str = body.get("usedRequests", "?")
                left = body.get("requestsLeft", "?")
                try:
                    used_num = int(str(used_str).split("/")[0])
                except (ValueError, IndexError):
                    used_num = None
                session_part = ""
                if used_num is not None:
                    if _parallax_session_baseline["used"] is None:
                        _parallax_session_baseline["used"] = used_num
                    session_used = used_num - _parallax_session_baseline["used"]
                    session_part = f"  ·  {session_used} used this session"
                _parallax_balance_cache["text"] = (f"Parallax PX balance: {used_str} used  ·  "
                                                    f"{left} left{session_part}")
        except Exception:
            pass
        _parallax_balance_cache["ts"] = now
    return _parallax_balance_cache["text"]


def _px_extra_stats():
    """Live PX-provider stats line for the dashboard: ClearCaptcha's real
    concurrency ceiling (config.CLEARCAPTCHA_MAX_CONCURRENT is usually much
    lower than max_workers, so most workers sit queued behind the semaphore
    at any given moment -- without this, that looks identical to a frozen
    batch), or Parallax's live quota balance."""
    now = time.time()
    if now - _proxy_count_cache["ts"] > _PROXY_COUNT_REFRESH_SEC or not _proxy_count_cache["text"]:
        try:
            _proxy_count_cache["text"] = f"  ·  proxies.txt: {len(config.load_proxies())}"
        except Exception:
            _proxy_count_cache["text"] = "  ·  proxies.txt: [red]error[/red]"
        _proxy_count_cache["ts"] = now
    proxy_part = _proxy_count_cache["text"]
    # Surface AYCD rate limiting on the dashboard. Without this a 429 is
    # indistinguishable from "the OTP just hasn't arrived", which is exactly
    # how a rate-limited run looks: healthy start, then a silent stall.
    rl = aycd_inbox.rate_limit_status()
    if rl:
        proxy_part += f"  ·  [red]{rl}[/red]"
    # Workers parked in the OTP wait. Each has already paid for a proxy and a
    # PX solve, so a number near the worker count means PX is being spent on
    # accounts that are stalled rather than progressing -- the difference
    # between "slow" and "stuck", which nothing else on this line shows.
    try:
        waiting = careers_signup.otp_waiting_count()
    except Exception:
        waiting = 0
    if waiting:
        workers = config.load_settings().get("careers_workers", 0)
        colour = "red" if workers and waiting >= workers * 0.8 else "yellow"
        proxy_part += f"  ·  [{colour}]waiting for OTP: {waiting}[/{colour}]"
    # pxclient.usage() returns a DICT on success but a (status, body) tuple on
    # an API error -- e.g. Parallax answering 400 "No valid Auth token provided!"
    # (observed 2026-09-01 17:06). Calling .get() on that raised AttributeError
    # at the banner, killing the whole run before it could report the real
    # problem, and the orchestrator then relaunched into the same crash every
    # 60s. Fail legibly instead.
    if not isinstance(u, dict):
        console.print(f"[red]PX API error -- cannot read quota: {str(u)[:160]}[/red]")
        console.print("[red]Every gen/verify needs a PX solve, so this run cannot proceed.[/red]")
        return
    if config.PX_PROVIDER == "clearcaptcha":
        import clearcaptcha_client
        s = clearcaptcha_client.stats()
        return (f"ClearCaptcha PX: {s['active']}/{s['max_concurrent']} active  ·  "
                f"{s['waiting']} waiting for a slot{proxy_part}")
    return _parallax_balance_stats() + proxy_part


def _execute_batch(todo, worker, stats, mode_label, extra_stats_fn=_px_extra_stats,
                    external_abort=None, external_reason=None):
    """Shared orchestration for both modes:
      - worker(login_id, password) processes one account and records its own
        result (via accounts_store); it must let PXKeyDead propagate.
      - 'Q' or ESC cancels: stops scheduling new work, lets already-running
        accounts finish in the background, returns to the menu immediately.
      - A PXKeyDead from any worker aborts the WHOLE batch immediately —
        every remaining account would fail identically, so there's no point
        letting hundreds of workers each rediscover that independently.
      - external_abort lets a pool OUTSIDE this executor stop the run the same
        way. Verify mode needs it: its SMS workers are a separate pool, so an
        SmsProviderDead raised there (out of balance / bad key) would
        otherwise never reach this abort path, and every queued account would
        reschedule itself every ~10s forever holding a live session open.
      - extra_stats_fn defaults to the ClearCaptcha PX-slot line; verify mode
        overrides it with a combined closure that also shows the SMS queue.
    Returns True if the batch ran to completion, False if cancelled/aborted.
    """
    settings = config.load_settings()
    max_workers = min(settings["max_workers"], len(todo))
    abort_event = threading.Event()
    abort_reason = []

    def _aborted():
        return abort_event.is_set() or (external_abort is not None
                                        and external_abort.is_set())

    def _wrapped(login_id, password):
        if _aborted():
            return
        try:
            worker(login_id, password)
        except pipeline.PXKeyDead as e:
            abort_reason.append(str(e))
            abort_event.set()
        except pipeline.SmsProviderDead as e:
            abort_reason.append(str(e))
            abort_event.set()

    executor = ThreadPoolExecutor(max_workers=max_workers)
    futures = [executor.submit(_wrapped, e, p) for e, p in todo]

    def run_batch():
        for f in as_completed(futures):
            pass

    t = threading.Thread(target=run_batch, daemon=True)
    t.start()

    listener = dashboard.CancelListener().start()
    dashboard.run_live(
        f"{mode_label}  (press Q to cancel)", stats,
        poll_fn=lambda: not stats.done() and not listener.cancel_event.is_set()
                        and not _aborted(),
        extra_stats_fn=extra_stats_fn)
    listener.stop()

    completed = True
    if _aborted():
        reason = (abort_reason or external_reason or [])
        detail = reason[0] if reason else "PX key dead"
        console.print(f"\n[bold red]ABORTED:[/bold red] {detail}")
        # Point at the thing that actually needs fixing rather than always
        # blaming the PX key -- an out-of-balance SMS provider is a top-up,
        # not a new key, and saying the wrong one sends you down a dead end.
        if any(m in detail.upper() for m in ("NO_BALANCE", "NO_MONEY", "BAD_KEY",
                                             "WRONG_API_KEY", "NO_KEY")):
            console.print("[red]Top up the SMS provider (or fix its API key) "
                          "before running again.[/red]")
            console.print("[dim]Accounts that had already logged in were not "
                          "charged for a number; nothing was lost.[/dim]")
        else:
            console.print("[red]Get a new/renewed PX key before running again.[/red]")
        executor.shutdown(wait=False, cancel_futures=True)
        completed = False
    elif listener.cancel_event.is_set():
        console.print("\n[yellow]Cancelled.[/yellow] In-flight accounts will finish in the "
                      "background (they can't be force-stopped mid-request); no new work "
                      "will start. Results already completed are recorded correctly.")
        executor.shutdown(wait=False, cancel_futures=True)
        completed = False
    else:
        t.join()
        executor.shutdown(wait=True)

    stats.close()
    return completed


def preflight(need_sms=False):
    # Refuse to start if another Create Accounts run is already going.
    #
    # Killing a wrapper shell does NOT kill the python child, so a "restart"
    # can silently leave the previous run alive. Three stacked runs happened on
    # 2026-08-16: ~1350 workers competing for one emails.txt, PX spend tripled,
    # and the throughput numbers were meaningless. An OS-held lock is
    # self-clearing -- if the owner dies, the lock dies with it.
    global _RUN_LOCK_FH
    _lock_path = os.path.join(config.BASE_DIR, f".create_accounts{os.environ.get('WV_SHARD','')}.lock")
    try:
        _RUN_LOCK_FH = open(_lock_path, "a+")
        try:
            import msvcrt
            # msvcrt.locking locks ONE BYTE at the CURRENT file position, so the
            # seek matters: writing the pid first left the pointer at EOF and
            # every process then locked a different byte, which is why two runs
            # still stacked on 2026-08-16. Always lock byte 0.
            _RUN_LOCK_FH.seek(0)
            msvcrt.locking(_RUN_LOCK_FH.fileno(), msvcrt.LK_NBLCK, 1)
        except ImportError:
            import fcntl
            fcntl.flock(_RUN_LOCK_FH.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        console.print("[red]Another Create Accounts run is already active.[/red] "
                      "Stop it first -- two runs share emails.txt and both waste PX.")
        return
    # note: do NOT rewrite byte 0 -- it is the locked byte. Record the pid after it.
    _RUN_LOCK_FH.seek(1)
    _RUN_LOCK_FH.truncate(1)
    _RUN_LOCK_FH.write(" pid=" + str(os.getpid()))
    _RUN_LOCK_FH.flush()

    ok, info = tlsclient.is_running()
    if not ok:
        console.print(f"[red]TLS binary not reachable on {config.TLS_BASE}.[/red] "
                      f"Launch the Parallax TLS-client binary first.")
        return False
    if not os.path.exists(config.ACCOUNTS_FILE):
        console.print(f"[red]{config.ACCOUNTS_FILE} not found.[/red] Create it with email:password lines.")
        return False
    try:
        config.load_proxies()
    except Exception as e:
        console.print(f"[red]Proxy load failed:[/red] {e}")
        return False
    if need_sms:
        try:
            config.load_api_key()
        except Exception as e:
            console.print(f"[red]SMS API key load failed:[/red] {e}")
            return False
    return True


def _status_line():
    accounts = accounts_store.load_accounts()
    verified = len(accounts_store.load_emails(config.ACCOUNTS_VERIFIED_FILE))
    invalid = len(accounts_store.load_emails(config.ACCOUNTS_INVALID_FILE))
    sms = len(accounts_store.load_emails(config.ACCOUNTS_SMS_FILE))
    nosms = len(accounts_store.load_emails(config.ACCOUNTS_NOSMS_FILE))
    emails_pending = len(accounts_store.load_email_list(config.EMAILS_FILE))
    generated = len(accounts_store.load_email_list(config.GENERATED_FILE))
    generated_sms = len(accounts_store.load_email_list(config.GENERATED_SMS_FILE))
    already_generated = len(accounts_store.load_email_list(config.ALREADY_GENERATED_FILE))
    tls_ok, _ = tlsclient.is_running()
    tls_str = "[green]up[/green]" if tls_ok else "[red]down[/red]"
    try:
        proxy_count = len(config.load_proxies())
        proxy_str = f"[bold]{proxy_count}[/bold]"
    except Exception as e:
        proxy_str = f"[red]error: {e}[/red]"

    t = Table.grid(padding=(0, 2))
    t.add_row(f"TLS: {tls_str}", f"accounts.txt: [bold]{len(accounts)}[/bold]",
             f"verified: [green]{verified}[/green]", f"invalid: [red]{invalid}[/red]",
             f"sms: [green]{sms}[/green]", f"nosms: [yellow]{nosms}[/yellow]")
    t.add_row(f"emails.txt: [bold]{emails_pending}[/bold]", f"generated: [green]{generated}[/green]",
             f"generatedSMS: [green]{generated_sms}[/green]",
             f"already existed: [yellow]{already_generated}[/yellow]", f"proxies.txt: {proxy_str}")
    console.print(t)


# ======================================================================
# Mode 1: Check
# ======================================================================
def run_check():
    if not preflight():
        return
    accounts = accounts_store.load_accounts()
    invalid_set = accounts_store.load_invalid_emails()
    todo = [(e, p) for e, p in accounts if e.lower() not in invalid_set]
    skipped = len(accounts) - len(todo)
    if not todo:
        console.print("[yellow]No accounts to check.[/yellow]")
        return

    settings = config.load_settings()
    log_path = _timestamped_log_path("check")
    console.print(f"Checking [bold]{len(todo)}[/bold] accounts "
                  f"(skipping {skipped} already marked invalid), "
                  f"{min(settings['max_workers'], len(todo))} workers...")
    console.print(f"[dim]Log: {log_path}[/dim]\n")

    stats = dashboard.BatchStats(len(todo), ["sms", "nosms", "error"], log_path=log_path)

    def worker(login_id, password):
        proxy = config.next_proxy()
        try:
            r = pipeline.check_account(login_id, proxy,
                                       on_phase=lambda p: stats.set_phase(login_id, p))
        except pipeline.PXKeyDead:
            raise
        except Exception as e:
            r = {"has_phone": None, "error": f"{type(e).__name__}: {e}"}
        finally:
            stats.clear_phase(login_id)

        if r.get("error"):
            stats.inc("error")
            stats.log(f"[red]ERR[/red] {login_id}: {r['error']}")
        elif r.get("has_phone"):
            accounts_store.record_check_result(login_id, password, True)
            stats.inc("sms")
            stats.log(f"[green]HAS PHONE[/green] {login_id} (last4={r.get('phone_last4')})")
        else:
            accounts_store.record_check_result(login_id, password, False)
            stats.inc("nosms")
            stats.log(f"[yellow]NO PHONE[/yellow] {login_id}")

    _execute_batch(todo, worker, stats, f"Check Mode · {len(todo)} accounts")

    c = stats.counters
    console.print(f"\n[bold]Check complete.[/bold] "
                  f"sms=[green]{c['sms']}[/green]  nosms=[yellow]{c['nosms']}[/yellow]  "
                  f"error=[red]{c['error']}[/red]")
    console.print(f"[dim]Full log: {log_path}[/dim]")


# ======================================================================
# Mode 2: Verify
# ======================================================================
def run_verify():
    if not preflight(need_sms=True):
        return
    accounts = accounts_store.load_accounts()
    invalid_set = accounts_store.load_invalid_emails()
    todo = [(e, p) for e, p in accounts if e.lower() not in invalid_set]
    skipped = len(accounts) - len(todo)
    if not todo:
        console.print("[yellow]No accounts to verify.[/yellow]")
        return

    settings = config.load_settings()
    threshold = settings["permanent_failure_threshold"]
    log_path = _timestamped_log_path("verify")

    st, u = pxclient.usage()
    # Show the ACTIVE provider's balance (hero's 3 keys + tiger fallback), not
    # smsapi/oh-my-otp -- which isn't the provider that rents and made the line
    # read a stale, wrong number.
    try:
        sms_bal_text, _ = sms_provider.balance_summary()
    except Exception as e:
        sms_bal_text = f"(balance unavailable: {type(e).__name__})"
    if config.PX_PROVIDER == "clearcaptcha":
        # ClearCaptcha's /captcha/balance is a dollar amount ({"data":{"balance":N}}),
        # not Parallax's request-count shape -- showing the Parallax field names
        # here just printed "None used, None left" instead of an error.
        px_quota_text = f"ClearCaptcha balance: ${(u.get('data') or {}).get('balance')}"
    else:
        px_quota_text = f"PX quota: {u.get('usedRequests')} used, {u.get('requestsLeft')} left."
    console.print(f"{px_quota_text}  SMS balance: {sms_bal_text}")

    # Pre-flight the proxy pool before spending a single PX unit. This is what
    # careers_signup does (see create_accounts_pooled): with an out-of-data
    # pool every worker fires a gen before the mid-run abort can propagate --
    # measured there at 524 billed units in ~1 second for zero accounts. Costs
    # nothing and returns as soon as one proxy answers.
    try:
        alive, sampled, why = pxclient.pool_health(sample=5)
        if alive == 0:
            console.print(f"\n[bold red]ABORT:[/bold red] proxy pool is unusable — "
                          f"0/{sampled} test proxies could connect ({why}).")
            console.print("[red]Refusing to start; this would burn ~1 PX unit per "
                          "worker for nothing. Check proxies.txt / your proxy "
                          "provider's balance.[/red]")
            return
        if alive < sampled:
            console.print(f"[dim]preflight: {alive}/{sampled} proxies reachable "
                          f"({why} on the rest)[/dim]")
    except Exception as e:
        console.print(f"[dim]preflight skipped ({type(e).__name__}: {e})[/dim]")

    console.print(f"Verifying [bold]{len(todo)}[/bold] accounts "
                  f"(skipping {skipped} already marked invalid), "
                  f"{min(settings['max_workers'], len(todo))} login workers + "
                  f"{settings['sms_workers']} SMS workers...")
    console.print(f"[dim]Log: {log_path}[/dim]\n")

    # Pick the mail source this instance is actually configured for. Mode 3
    # already did this; the verify path did NOT -- it always built an ImapPool,
    # so an AYCD-only deployment could never receive a login OTP and every
    # account died "no email OTP arrived" after burning its full retry budget.
    if settings.get("aycd_enabled") and config.load_aycd_api_key():
        pool = aycd_inbox.AycdPool(poll_interval=2.0)
        console.print("[dim]OTP source: AYCD Inbox API[/dim]")
    else:
        pool = imap_pool.ImapPool()
        console.print("[dim]OTP source: IMAP[/dim]")
    pool.start()
    try:
        stats = dashboard.BatchStats(len(todo), ["verified", "failed"], log_path=log_path)
        queue = sms_queue.SmsQueue()
        # Raised by the SMS worker pool, watched by _execute_batch. The two
        # pools are separate, so this is the only way an out-of-balance
        # provider discovered in one can stop the other.
        sms_dead = threading.Event()
        sms_dead_reason = []

        def _extra_stats():
            # Combines the ClearCaptcha PX-slot line (shared helper) with a
            # live SMS-queue line -- ready/delayed/in-flight -- so a batch
            # sitting through stock-outs or rate-limit cooldowns visibly
            # shows accounts queued and waiting instead of looking frozen.
            lines = []
            px_line = _px_extra_stats()
            if px_line:
                lines.append(px_line)
            c = queue.counts()
            lines.append(f"SMS queue: {c['ready']} ready  ·  {c['delayed']} delayed  ·  "
                        f"{c['in_progress']} in-flight  ·  {c['pending']} total queued")
            return "\n".join(lines)

        def _finish(item, phone_last4, phone_full=None):
            login_id, password = item["login_id"], item["password"]
            accounts_store.record_verify_success(login_id, password, phone_last4, phone_full)
            stats.inc("verified")
            stats.log(f"[green]OK[/green] {login_id} phone={phone_full or ('...' + str(phone_last4))}")
            tlsclient.free_session(item["sess"].sid)
            stats.clear_phase(login_id)
            queue.mark_done(item)

        def _release(item):
            """Give the account back cleanly: free its TLS session, clear its
            dashboard phase, and take it out of the queue's pending count."""
            try:
                tlsclient.free_session(item["sess"].sid)
            except Exception:
                pass
            stats.clear_phase(item["login_id"])
            queue.mark_done(item)

        def _process_sms(item):
            login_id = item["login_id"]
            # Provider already declared dead by another worker -- don't call it
            # again, just hand the account back. These accounts were logged in
            # but never charged for a number, so they stay eligible for the
            # next run rather than being marked failed.
            if sms_dead.is_set():
                _release(item)
                return
            try:
                outcome = pipeline.verify_phone_step(
                    item["sess"], login_id, item["proxy"], item["has_existing"],
                    item["password"], item["g"], settings["sms_service"],
                    on_phase=lambda p: stats.set_phase(login_id, p),
                    on_log=lambda m: stats.log(f"[dim]{m}[/dim]"))
            except pipeline.SmsProviderDead as e:
                # Out of balance / bad key. Stop the whole run: every other
                # account would hit the identical wall, and the retry path
                # would otherwise reschedule each of them every ~10s forever
                # while holding a logged-in session open.
                if not sms_dead.is_set():
                    sms_dead_reason.append(str(e))
                    sms_dead.set()
                    stats.log(f"[bold red]SMS PROVIDER UNUSABLE[/bold red] {e}")
                    stats.log("[yellow]Stopping the run — no numbers were charged "
                              "for the accounts still queued.[/yellow]")
                _release(item)
                return
            if outcome["outcome"] == "success":
                _finish(item, outcome["phone_last4"], outcome.get("phone_full"))
                return
            if outcome["outcome"] == "failed":
                # Account-level rejection -- another number cannot help. But a
                # failure from OUR side (spent proxy, TLS 500, PX 'NaN') is not
                # a rejection and must not retire the account.
                _det = outcome.get("detail") or outcome.get("reason")
                if accounts_store.is_transport_error(_det):
                    accounts_store.clear_failure(login_id)
                    stats.inc("failed")
                    stats.log(f"[yellow]TRANSPORT[/yellow] {login_id}: {_det} -- not retiring")
                    _release(item)
                    return
                accounts_store.record_verify_invalid(
                    login_id, item["password"], _det)
                stats.inc("failed")
                stats.log(f"[red]FAIL[/red] {login_id}: {outcome.get('reason')}")
                tlsclient.free_session(item["sess"].sid)
                stats.clear_phase(login_id)
                queue.mark_done(item)
                return
            # Budget the retries that actually SPENT a number. Stock-outs cost
            # nothing and are excluded. Without this an account that can never
            # succeed rents forever: measured 2026-08-10, two accounts burned
            # 18 numbers (~$3.44) in under two minutes before anyone noticed.
            if outcome.get("rented"):
                item["rents"] = item.get("rents", 0) + 1
                cap = settings.get("sms_max_rents_per_account", 3)
                if item["rents"] >= cap:
                    accounts_store.record_failure(
                        login_id, f"{cap} numbers spent without verifying "
                                  f"(last: {outcome.get('reason')})")
                    stats.inc("failed")
                    stats.log(f"[red]FAIL[/red] {login_id}: gave up after {cap} numbers "
                              f"({outcome.get('reason')})")
                    tlsclient.free_session(item["sess"].sid)
                    stats.clear_phase(login_id)
                    queue.mark_done(item)
                    return
            # stock-out or rate-limited -- reschedule for retry_at
            # instead of blocking this worker thread; frees it
            # immediately for other queued/ready accounts.
            queue.reschedule(item, outcome["retry_at"])

        sms_workers = sms_queue.SmsQueueWorkers(queue, settings["sms_workers"], _process_sms)
        sms_workers.start()

        # Refund sweeper. sms_wait_timeout_sec (60s) is deliberately SHORTER
        # than hero's 120s minActivationTime, so the cancel issued when a
        # number stays silent is refused with EARLY_CANCEL_DENIED and the
        # money is not returned at that moment. This retries those once the
        # hold has elapsed. Without it the 60s timeout would quietly pay for
        # every number it walked away from.
        _sweep_stop = threading.Event()

        def _sweeper():
            interval = settings.get("sms_sweep_interval_sec", 60)
            while not _sweep_stop.wait(interval):
                try:
                    freed = sms_provider.sweep_cancellable()
                    if freed:
                        stats.log(f"[dim]refunded {freed} abandoned number(s)[/dim]")
                except Exception:
                    pass  # a sweep failure must never take the run down
            try:
                sms_provider.sweep_cancellable()   # final pass on the way out
            except Exception:
                pass

        threading.Thread(target=_sweeper, daemon=True).start()

        # Spread worker start-up instead of firing every login at once.
        # careers_signup learned this the hard way at scale (see its
        # WV_WORKER_RAMP_SEC note): a wide simultaneous burst mostly times out
        # at the proxy gateway -- which then looks like a dead pool to the
        # abort logic -- and produced Walmart RATE_LIMIT_EXCEEDED within the
        # first 25s at 40+ workers. The verify path had no equivalent, which
        # was survivable at max_workers=12 and is not at 200.
        _ramp = float(os.environ.get("WV_WORKER_RAMP_SEC", "0.05"))
        _ramp_seq = itertools.count()

        def worker(login_id, password):
            if _ramp:
                time.sleep(min(next(_ramp_seq) * _ramp, 30))
            proxy = config.next_proxy()
            try:
                r = pipeline.login_and_prepare(login_id, password, proxy, pool,
                                               on_phase=lambda p: stats.set_phase(login_id, p),
                                               on_log=lambda m: stats.log(f"[dim]{m}[/dim]"))
            except pipeline.PXKeyDead:
                raise
            except Exception as e:
                r = {"ok": False, "error": f"{type(e).__name__}: {e}", "elapsed": None}

            new_password = r.get("new_password")
            if new_password:
                # persist REGARDLESS of ok/fail below -- otherwise a reset that
                # succeeded but was followed by an unrelated failure (e.g. no
                # SMS stock) would get retried next time with the OLD, still-
                # broken password and hit USER_AUTH_FAIL all over again.
                accounts_store.update_account_password(login_id, new_password)
                stats.log(f"[yellow]RESET[/yellow] {login_id}: password reset, accounts.txt updated")
                password = new_password

            if r.get("already_verified"):
                # Already had a phone Walmart accepts. Never reaches the SMS
                # queue, so no number is rented and nothing is charged.
                accounts_store.record_already_verified(login_id, password,
                                                        r.get("phone_last4"))
                stats.inc("verified")
                stats.log(f"[cyan]ALREADY[/cyan] {login_id} already had "
                          f"last4={r.get('phone_last4')} -> alreadyVerified.txt")
                try:
                    tlsclient.free_session(r["sess"].sid)
                except Exception:
                    pass
                stats.clear_phase(login_id)
            elif r.get("ok"):
                # Hand off to the SMS queue instead of continuing inline --
                # do NOT clear_phase here, this account isn't done, it's
                # just moved to a different (separately-pooled) stage.
                stats.set_phase(login_id, "queued_for_sms")
                queue.add({
                    "login_id": login_id, "password": password, "sess": r["sess"],
                    "proxy": r["proxy"], "has_existing": r["has_existing"], "g": r["g"],
                })
            else:
                stats.clear_phase(login_id)
                fc = accounts_store.record_failure(login_id, r.get("error"))
                stats.inc("failed")
                if fc >= threshold:
                    if accounts_store.is_transport_error(r.get("error")):
                        # our own failure -- do not retire a live account for it
                        accounts_store.clear_failure(login_id)
                        stats.log(f"[yellow]TRANSPORT[/yellow] {login_id}: {r.get('error')} -- not retiring")
                    else:
                        accounts_store.record_verify_invalid(login_id, password, f"{fc}x: {r.get('error')}")
                        stats.log(f"[bold red]INVALID[/bold red] {login_id} after {fc}x: {r.get('error')}")
                else:
                    stats.log(f"[red]FAIL[/red] {login_id} ({fc}/{threshold}): {r.get('error')}")

        _execute_batch(todo, worker, stats, f"Verify Mode · {len(todo)} accounts",
                      extra_stats_fn=_extra_stats,
                      external_abort=sms_dead, external_reason=sms_dead_reason)
        _sweep_stop.set()   # stop sweeping; the thread does one last pass
        # _execute_batch only returns once stats.done() (or cancelled/aborted)
        # -- and stats.done() requires in_flight==0, which already accounts
        # for anything still parked in the SMS queue (its phase is only
        # cleared on a true final outcome). So by the time we're here the
        # queue should already be drained; stop() just lets the now-idle
        # worker threads exit their loops cleanly.
        queue.stop()

        c = stats.counters
        console.print(f"\n[bold]Verify complete.[/bold] "
                      f"verified=[green]{c['verified']}[/green]  failed=[red]{c['failed']}[/red]")
        console.print(f"[dim]Full log: {log_path}[/dim]")
    finally:
        pool.stop()


# ======================================================================
# Mode 3: Create Accounts (careers.walmart.com signup)
# ======================================================================
_RUN_LOCK_FH = None


def run_create_accounts():
    """Reads emails.txt (one email per line), creates a Walmart account for
    each via careers.walmart.com's signup flow. On success the email:password
    line is appended to Generated.txt and removed from emails.txt; on
    exhausting all retries the email is left in emails.txt untouched (picked
    up again on a future run, in case the block was transient)."""
    ok, info = tlsclient.is_running()
    if not ok:
        console.print(f"[red]TLS binary not reachable on {config.TLS_BASE}.[/red] "
                      f"Launch the Parallax TLS-client binary first.")
        return
    try:
        config.load_proxies()
    except Exception as e:
        console.print(f"[red]Proxy load failed:[/red] {e}")
        return
    if not os.path.exists(config.EMAILS_FILE):
        console.print(f"[red]{config.EMAILS_FILE} not found.[/red] Create it with one email per line.")
        return

    emails = accounts_store.load_email_list(config.EMAILS_FILE)
    if not emails:
        console.print(f"[yellow]{config.EMAILS_FILE} is empty — nothing to do.[/yellow]")
        return

    settings = config.load_settings()
    workers = min(settings.get("careers_workers", 25), len(emails))
    max_retries = settings.get("careers_max_retries", 10)
    otp_timeout = settings.get("careers_otp_timeout_sec", 300)

    # PX preflight. A gen() can return 200 with a cookie and still be dead on
    # arrival: holdcaptcha answering "NaN" means PX will 412 the flow, which is
    # a property of PX's current posture, not of the IP or the pool. When that
    # happens EVERY account fails while still paying gen + holdcaptcha -- 623
    # units in 45 seconds, measured. Three probes cost ~6 units and turn that
    # into an immediate refusal.
    # PX preflight. gen() can return 200 with a valid-looking cookie that PX
    # then 412s on the very first Walmart request -- a property of PX's current
    # posture, not of the IP or the pool (confirmed 2026-08-10: 8/8 blocked on
    # proxy-haus AND 8/8 on nexaproxies simultaneously). When that happens every
    # account fails while still paying for its solve: 623 units in 45 seconds.
    #
    # Asks Walmart directly rather than holdcaptcha: holdcaptcha screening is
    # deliberately OFF (see _HOLDCAPTCHA_SCREEN) because it doubles per-draw
    # cost, and it is only the RECOVERY step here -- the block itself is the
    # real signal. So this costs 1 unit per probe, not 2.
    if os.environ.get("WV_SKIP_PX_PREFLIGHT") != "1":
        console.print("[dim]PX preflight...[/dim]", end="")
        counts = {"clean": 0, "blocked": 0}
        clock = threading.Lock()

        def _probe():
            sess = None
            try:
                proxy = config.next_proxy()
                st, g = pxclient.gen(proxy)
                if st != 200 or not isinstance(g, dict) or not g.get("cookie"):
                    return
                sess = careers_signup._bootstrap(proxy, gen_resp=g)
                with clock:
                    counts["clean"] += 1        # warmed up on Walmart with no block
            except careers_signup.SignupError as e:
                if getattr(e, "code", None) == careers_signup.PX_EXHAUSTED_CODE:
                    with clock:
                        counts["blocked"] += 1
            except Exception:
                pass
            finally:
                careers_signup._free_session(sess)

        # Parallel: three sequential bootstraps would add ~20s to every batch
        # start; run together it is one bootstrap's worth of wall clock.
        _ts = [threading.Thread(target=_probe, daemon=True) for _ in range(3)]
        _t0 = time.time()
        for _t in _ts:
            _t.start()
        # Hard deadline so the preflight can never become the slow part of a
        # start-up. Whatever has answered by then decides; if nothing has, we
        # allow the run rather than block on an inconclusive check.
        _budget = float(os.environ.get("WV_PX_PREFLIGHT_SEC", "20"))
        for _t in _ts:
            _t.join(max(0.0, _budget - (time.time() - _t0)))
        clean, blocked = counts["clean"], counts["blocked"]
        if clean == 0 and blocked:
            console.print(f" [red]FAILED[/red] — PX blocked {blocked}/3 probes immediately.")
            console.print("[red]PerimeterX is rejecting every solve right now, on any IP.[/red] "
                          "Every account would fail while still paying for its solve. "
                          "Wait for PX to relax, or check with Parallax.")
            console.print("[dim]Override with WV_SKIP_PX_PREFLIGHT=1 to run anyway.[/dim]")
            return
        console.print(f" [green]OK[/green] ({clean}/3 clean)")

    log_path = _timestamped_log_path("create")
    debug_log_path = _timestamped_log_path("create_debug")
    console.print(f"[dim]Debug log (every bootstrap/px-block/login-page line, tagged with "
                  f"timestamp/session/proxy/email): {debug_log_path}[/dim]")
    stats = dashboard.BatchStats(len(emails), ["created", "already_exists", "failed"], log_path=log_path)

    # Password mode. A job with no 'password' key gets a fresh random one per
    # account inside careers_signup; setting it here applies one password to the
    # whole batch. Either way the password actually used is what gets written to
    # Generated.txt, so a BAD_PASSWORD fallback can never desync that file.
    fixed_pw = (config.load_settings().get("careers_fixed_password") or "").strip()
    if fixed_pw:
        problem = careers_signup.password_problem(fixed_pw)
        if problem:
            # Refuse rather than run: Walmart would reject it on every account and
            # each one would silently fall back to a random password.
            console.print(f"[red]careers_fixed_password is invalid ({problem}).[/red] "
                          f"Fix it in Settings, or clear it to use random passwords.")
            return
        console.print(f"[dim]Passwords: FIXED for all accounts ({fixed_pw})[/dim]")
    else:
        console.print("[dim]Passwords: random per account[/dim]")

    jobs = [dict({"email": e}, **({"password": fixed_pw} if fixed_pw else {}))
            for e in emails]

    def on_result(ok_, r):
        email = r["job"]["email"]
        # PX-cost telemetry so a saved log can be analyzed after the fact --
        # previously only visible live in the scrolling console (the
        # [bootstrap]/[px block] lines), never written to the persisted
        # log file, so there was no way to tell post-run whether a success
        # was cheap (0 rebuilds) or won only after several silent retries.
        level = r.get("retry_level", "?")
        rebuilds = r.get("job_rebuilds", 0)
        refreshes = r.get("job_holdcaptcha_refreshes", 0)
        cost = f"level={level} rebuilds={rebuilds} refreshes={refreshes}"
        if ok_:
            accounts_store.append_generated(email, r["password"], config.GENERATED_FILE)
            accounts_store.remove_email_from_list(email, config.EMAILS_FILE)
            stats.inc("created")
            stats.log(f"[green]OK[/green] {email}  {cost}")
        elif r.get("code") == careers_signup.ALREADY_EXISTS_CODE:
            # permanent fact about this email, not a proxy/timing issue --
            # retrying it (now or on a future run) can never succeed, so
            # route it out of emails.txt instead of leaving it to be
            # retried forever.
            accounts_store.append_already_generated(email, config.ALREADY_GENERATED_FILE)
            accounts_store.remove_email_from_list(email, config.EMAILS_FILE)
            stats.inc("already_exists")
            stats.log(f"[yellow]EXISTS[/yellow] {email}: already has a Walmart account  {cost}")
        else:
            stats.inc("failed")
            reason = r.get("code") or r.get("error", "")[:80]
            stats.log(f"[red]FAIL[/red] {email}: {reason}  {cost}")

    # OTP source. AYCD Inbox when it's configured, Gmail IMAP otherwise.
    #
    # AYCD answers in ~0.1s per call and has no connection ceiling. The Gmail
    # path costs ~10s per IMAP command against a large mailbox, needs a
    # background map builder with per-mailbox UID watermarks, and tops out at
    # Gmail's ~15 concurrent connections -- which refused logins outright at
    # 24 workers. When AYCD is available there is no reason to pay any of that.
    if settings.get("aycd_enabled") and config.load_aycd_api_key():
        pool = aycd_inbox.AycdPool(poll_interval=2.0,
                                    log=lambda m: stats.log(f"[dim]{m}[/dim]"))
        console.print("[dim]OTP source: AYCD Inbox API[/dim]")
    else:
        pool = imap_pool.ImapPool()
        console.print("[dim]OTP source: Gmail IMAP[/dim]")
    pool.start()

    cancel_event = threading.Event()

    def _run():
        # pool.stop() lives HERE (not in an outer finally) so it only stops
        # once every straggler this batch's workers are still processing has
        # actually finished -- stopping it eagerly on cancel would starve
        # any in-flight OTP wait of a live cache mid-request.
        try:
            careers_signup.create_accounts_pooled(
                jobs, workers=workers, max_job_retries=max_retries,
                otp_wait_timeout=otp_timeout,
                on_result=on_result, cancel_event=cancel_event, imap_pool=pool,
                on_log=lambda msg: stats.log(f"[yellow]{msg}[/yellow]"),
                debug_log_path=debug_log_path)
        finally:
            stats.close()
            pool.stop()

    t = threading.Thread(target=_run, daemon=True)
    t.start()

    listener = dashboard.CancelListener().start()
    dashboard.run_live(
        f"Create Accounts · {len(jobs)} emails  (press Q to cancel)", stats,
        poll_fn=lambda: not stats.done() and not listener.cancel_event.is_set(),
        extra_stats_fn=_px_extra_stats)
    listener.stop()

    if listener.cancel_event.is_set():
        # Non-blocking, same as every other mode's cancel path: signal and
        # return to the menu immediately. cancel_event now also stops
        # workers from starting ANOTHER rebuild attempt on their current
        # job (not just from picking up a new one), so "in-flight" caps out
        # at roughly one attempt's duration instead of a full 10-retry
        # ladder run -- t.join() would otherwise block the menu on whatever
        # that worst case turns out to be. The daemon thread (and pool.stop())
        # finish on their own; results already written are already correct.
        cancel_event.set()
        console.print("\n[yellow]Cancelled.[/yellow] In-flight accounts finish in the background "
                      "(each caps out around one more attempt, not a full retry run); no new "
                      "emails will start. Already-created accounts are recorded correctly.")
        return

    t.join()  # normal completion: the thread is already done or finishing imminently

    c = stats.counters
    console.print(f"\n[bold]Create Accounts complete.[/bold] "
                  f"created=[green]{c['created']}[/green]  "
                  f"already existed=[yellow]{c['already_exists']}[/yellow]  "
                  f"failed=[red]{c['failed']}[/red]")
    console.print(f"[dim]Full log: {log_path}[/dim]")


# ======================================================================
# Mode 7: Gen + Verify (one-shot) -- create the account, then add SMS in the
# SAME worker, reusing the warm proxy + OTP pool. Streamlines the two-run
# gen-then-verify pipeline into a single pass with crash-safe file routing:
#   * account created + phone verified -> GeneratedSMS.txt
#   * account created, SMS could not be added -> Generated.txt (never lost)
#   * account NOT created (gen failed) -> stays in emails.txt (not consumed)
#   * genuinely pre-existing (foreign) email -> AlreadyGenerated.txt
# ======================================================================
_gv_file_lock = threading.Lock()


def _gv_promote_to_sms(email, password, last4, phone_full=None):
    """Move an already-in-Generated.txt account to GeneratedSMS.txt once its
    phone is verified. Crash-safe ordering: it was written to Generated.txt at
    creation, so a crash mid-promote leaves it recoverable there."""
    with _gv_file_lock:
        entry = f"{email}:{password}"
        # Save the FULL attached number when we have it, else fall back to last4.
        if phone_full:
            ann = f"  # phone={phone_full}"
        elif last4:
            ann = f"  # last4={last4}"
        else:
            ann = ""
        # append to GeneratedSMS first (never lose the finished account) ...
        with open(config.GENERATED_SMS_FILE, "a", encoding="utf-8", newline="") as f:
            f.write(entry + ann + "\r\n")
        # ... then drop it from Generated.txt (email:password format -> parse the
        # email out; remove_email_from_list matches whole plain-email lines and
        # would never match an "email:password" entry).
        accounts_store.remove_from_accounts(email, config.GENERATED_FILE)


def run_gen_verify():
    """One-shot gen + phone-verify per email from emails.txt."""
    if not preflight(need_sms=True):
        return
    emails = accounts_store.load_email_list(config.EMAILS_FILE)
    if not emails:
        console.print("[yellow]No emails to process (emails.txt is empty).[/yellow]")
        return
    settings = config.load_settings()
    workers = min(settings.get("careers_workers", 25), len(emails))
    max_retries = settings.get("careers_max_retries", 2)
    otp_timeout = settings.get("careers_otp_timeout_sec", 900)
    sms_service = settings.get("sms_service")
    sms_max_rents = settings.get("sms_max_rents_per_account", 4)
    sms_wait = settings.get("sms_wait_timeout_sec", 90)
    fixed_pw = (settings.get("careers_fixed_password") or "").strip() or None
    log_path = _timestamped_log_path("genverify")

    st, u = pxclient.usage()
    try:
        sms_bal_text, _ = sms_provider.balance_summary()
    except Exception as e:
        sms_bal_text = f"(balance unavailable: {type(e).__name__})"
    console.print(f"PX quota: {u.get('usedRequests')} used.  SMS balance: {sms_bal_text}")
    debug_log_path = _timestamped_log_path("genverify_debug")
    console.print(f"Gen+Verify [bold]{len(emails)}[/bold] emails  "
                  f"({workers} workers)  -> GeneratedSMS.txt / Generated.txt")
    console.print(f"[dim]Log: {log_path}  ·  debug: {debug_log_path}[/dim]\n")

    # OTP source (same selection as the other modes).
    if settings.get("aycd_enabled") and config.load_aycd_api_key():
        pool = aycd_inbox.AycdPool(poll_interval=2.0)
        console.print("[dim]OTP source: AYCD Inbox API[/dim]")
    else:
        pool = imap_pool.ImapPool()
        console.print("[dim]OTP source: Gmail IMAP[/dim]")
    pool.start()

    stats = dashboard.BatchStats(len(emails), ["gen_sms", "gen_nosms", "exists", "failed"],
                                  log_path=log_path)

    def _log(m):
        stats.log(f"[dim]{str(m)[:160]}[/dim]")

    def _one(email):
        # ---- 1. GEN --------------------------------------------------------
        proxy = config.next_proxy()
        try:
            gen = careers_signup.create_account_with_retries(
                proxy=proxy, email=email, password=fixed_pw,
                otp_wait_timeout=otp_timeout, max_retries=max_retries,
                on_log=_log, imap_pool=pool, debug_log_path=debug_log_path)
        except careers_signup.SignupError as e:
            if getattr(e, "code", None) == careers_signup.ALREADY_EXISTS_CODE:
                # genuinely pre-existing foreign account
                accounts_store.append_already_generated(email, config.ALREADY_GENERATED_FILE)
                accounts_store.remove_email_from_list(email, config.EMAILS_FILE)
                stats.inc("exists")
                stats.log(f"[yellow]EXISTS[/yellow] {email}")
                return
            # gen failed, account was NOT created -> LEAVE in emails.txt
            stats.inc("failed")
            stats.log(f"[red]GEN-FAIL[/red] {email}: {str(e)[:70]} (kept in emails.txt)")
            return
        except Exception as e:
            stats.inc("failed")
            stats.log(f"[red]GEN-ERR[/red] {email}: {type(e).__name__} (kept in emails.txt)")
            return

        password = gen.get("password") or fixed_pw
        # ---- 2. ACCOUNT MADE: persist NOW (crash-safe) ---------------------
        accounts_store.append_generated(email, password, config.GENERATED_FILE)
        accounts_store.remove_email_from_list(email, config.EMAILS_FILE)
        # ---- 3. REUSE the gen session (no re-login) -----------------------
        # The just-created account's session is already authenticated, so
        # login_reuse skips the whole email-OTP sign-in. Fall back to a full
        # fresh login only if the session didn't carry a usable auth.
        gen_sess = gen.get("sess")            # None for a race-recovered account
        gen_proxy = gen.get("proxy") or config.next_proxy()
        r = None
        if gen_sess is not None:
            try:
                r = pipeline.login_reuse(gen_sess, email, gen_proxy, on_log=_log)
            except Exception:
                r = None
        # Fall back to a full FRESH login whenever reuse didn't succeed -- not
        # only on an auth-miss (reuse_failed) but ALSO on a PX block. A PX block
        # on the reused session's GetLoginOptions was the single biggest reason
        # accounts fell to Generated.txt (86 of 126 in one run); a fresh login
        # mints a NEW PX solve on a NEW proxy, dodging the blocked cookie.
        if not r or not r.get("ok"):
            # reuse didn't complete -> free that session, do a full login
            if gen_sess is not None:
                try:
                    tlsclient.free_session(gen_sess.sid)
                except Exception:
                    pass
            try:
                r = pipeline.login_and_prepare(email, password, config.next_proxy(), pool,
                                               on_log=_log)
            except Exception as e:
                stats.inc("gen_nosms")
                stats.log(f"[cyan]MADE[/cyan] {email}: login err {type(e).__name__} "
                          f"-> Generated.txt (add SMS later)")
                return
        if not r.get("ok"):
            stats.inc("gen_nosms")
            stats.log(f"[cyan]MADE[/cyan] {email}: login failed ({str(r.get('error'))[:50]}) "
                      f"-> Generated.txt")
            return
        if r.get("already_verified"):
            _gv_promote_to_sms(email, password, r.get("phone_last4"), r.get("phone_full"))
            stats.inc("gen_sms")
            stats.log(f"[green]DONE[/green] {email}: already had phone -> GeneratedSMS.txt")
            return

        # ---- 4. ADD SMS (rent -> verify), bounded retry loop --------------
        # The account is ALREADY in Generated.txt, so any failure/exception here
        # is just "made, no SMS" -- never a lost account. The broad except also
        # guarantees exactly one counter increment per email so the live
        # dashboard's done() is reached (a swallowed exception would hang it).
        sess = r["sess"]; g = r.get("g"); has_existing = r.get("has_existing")
        vproxy = r.get("proxy")
        rents = 0
        deadline = time.time() + max(otp_timeout, 120)
        try:
            while time.time() < deadline and not listener.cancel_event.is_set():
                outcome = pipeline.verify_phone_step(
                    sess, email, vproxy, has_existing, password, g, sms_service,
                    on_log=_log)
                oc = outcome.get("outcome")
                if oc == "success":
                    _gv_promote_to_sms(email, password, outcome.get("phone_last4"),
                                       outcome.get("phone_full"))
                    stats.inc("gen_sms")
                    stats.log(f"[green]DONE[/green] {email} phone={outcome.get('phone_full') or outcome.get('phone_last4')} "
                              f"-> GeneratedSMS.txt")
                    return
                if oc in ("failed", "relogin"):
                    stats.inc("gen_nosms")
                    stats.log(f"[cyan]MADE[/cyan] {email}: SMS {outcome.get('reason')} "
                              f"-> Generated.txt")
                    return
                if outcome.get("rented"):
                    rents += 1
                    if rents >= sms_max_rents:
                        stats.inc("gen_nosms")
                        stats.log(f"[cyan]MADE[/cyan] {email}: gave up after {rents} numbers "
                                  f"-> Generated.txt")
                        return
                # retry (stock-out / rate-limit): honor retry_at, bounded
                ra = outcome.get("retry_at") or (time.time() + 8)
                time.sleep(max(0, min(ra - time.time(), 20)))
            # ran out the clock (or cancelled) without a number -> safe in Generated
            stats.inc("gen_nosms")
            stats.log(f"[cyan]MADE[/cyan] {email}: SMS timed out -> Generated.txt")
        except Exception as sms_e:
            stats.inc("gen_nosms")
            stats.log(f"[cyan]MADE[/cyan] {email}: SMS error {type(sms_e).__name__} "
                      f"-> Generated.txt")
        finally:
            try:
                tlsclient.free_session(sess.sid)
            except Exception:
                pass

    # Run the work in a background thread so the main thread can drive the live
    # ECLIPSE dashboard (same pattern as Create/Verify modes). Workers check the
    # cancel flag so 'Q' returns to the menu promptly.
    listener = dashboard.CancelListener().start()

    def _run():
        try:
            with ThreadPoolExecutor(max_workers=workers) as ex:
                futs = []
                for e in emails:
                    if listener.cancel_event.is_set():
                        break
                    futs.append(ex.submit(_one, e))
                for _f in as_completed(futs):
                    try:
                        _f.result()
                    except Exception as ex_e:
                        stats.log(f"[red]worker exc[/red] {type(ex_e).__name__}: {ex_e}")
        finally:
            stats.close()
            pool.stop()

    t = threading.Thread(target=_run, daemon=True)
    t.start()

    dashboard.run_live(
        f"Gen + Verify · {len(emails)} emails  (press Q to cancel)", stats,
        poll_fn=lambda: not stats.done() and not listener.cancel_event.is_set(),
        extra_stats_fn=_px_extra_stats)
    listener.stop()

    if listener.cancel_event.is_set():
        console.print("\n[yellow]Cancelled.[/yellow] In-flight accounts finish in the "
                      "background; already-created accounts are recorded in "
                      "Generated.txt / GeneratedSMS.txt.")
        return

    t.join()
    c = stats.counters
    console.print(f"\n[bold]Gen + Verify complete.[/bold] "
                  f"finished(SMS)=[green]{c['gen_sms']}[/green]  "
                  f"made-no-SMS=[cyan]{c['gen_nosms']}[/cyan]  "
                  f"exists=[yellow]{c['exists']}[/yellow]  failed=[red]{c['failed']}[/red]")
    console.print(f"[dim]-> GeneratedSMS.txt (finished) + Generated.txt (awaiting SMS). "
                  f"Log: {log_path}[/dim]")


# ======================================================================
# Mode 4: Configure IMAP
# ======================================================================
def _mask_key(key):
    if not key:
        return "[dim](not set)[/dim]"
    if len(key) <= 12:
        return key
    return f"{key[:10]}...{key[-4:]}"


def _verify_imap_login(user, app_password, host="imap.gmail.com", timeout=15):
    """Real connectivity check (login + SELECT INBOX), not just a format
    check -- returns (ok, message)."""
    import imaplib
    try:
        M = imaplib.IMAP4_SSL(host, 993, timeout=timeout)
        try:
            M.login(user, app_password.replace(" ", ""))
            M.select("INBOX")
        finally:
            try:
                M.logout()
            except Exception:
                pass
        return True, "connected OK"
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"


def configure_imap():
    while True:
        console.print("\n[bold]IMAP Inboxes[/bold] (used to read Walmart email OTP codes)")
        accs = imap_pool.load_imap_accounts_all()
        if not accs:
            console.print("  [dim](none configured)[/dim]")
        if accs:
            console.print("  [dim](checking live connectivity...)[/dim]")
        for i, (u, p, enabled) in enumerate(accs, 1):
            if enabled:
                ok, _ = _verify_imap_login(u, p)
                status = "[green]CONNECTED[/green]" if ok else "[red]DISCONNECTED[/red]"
            else:
                status = "[red]DISCONNECTED[/red]"
            console.print(f"  {i}) {u:40s} {status}")

        settings = config.load_settings()
        aycd_on = settings.get("aycd_enabled", True)
        aycd_key = config.load_aycd_api_key()
        aycd_status = "[green]ENABLED[/green]" if aycd_on else "[red]DISABLED[/red]"
        console.print(f"\n[bold]AYCD Inbox API[/bold]: {aycd_status}   key: {_mask_key(aycd_key)}")

        console.print("\n1) Add inbox   2) Remove inbox   3) Toggle inbox on/off")
        console.print("4) Toggle AYCD on/off   5) Set AYCD API key   6) Back")
        choice = input("> ").strip()

        if choice == "1":
            email = input("  Gmail address: ").strip()
            app_pw = input("  App password: ").strip()
            if not email or not app_pw:
                console.print("[red]Both fields required.[/red]")
                continue
            console.print("  Verifying login...", end="")
            ok, msg = _verify_imap_login(email, app_pw)
            if ok:
                console.print(" [green]OK[/green]")
                accs.append((email, app_pw, True))
                imap_pool.save_imap_accounts_all(accs)
                console.print("[green]Added.[/green]")
            else:
                console.print(f" [red]FAILED[/red] ({msg})")
                keep = input("  Save anyway? (y/N): ").strip().lower()
                if keep == "y":
                    accs.append((email, app_pw, True))
                    imap_pool.save_imap_accounts_all(accs)
                    console.print("[yellow]Added (unverified -- login failed just now).[/yellow]")
                else:
                    console.print("[dim]Not added.[/dim]")

        elif choice == "2":
            if not accs:
                continue
            idx = input("  Number to remove: ").strip()
            try:
                i = int(idx) - 1
                if not (0 <= i < len(accs)):
                    raise ValueError()
                removed = accs.pop(i)
                imap_pool.save_imap_accounts_all(accs)
                console.print(f"[green]Removed {removed[0]}.[/green]")
            except (ValueError, IndexError):
                console.print("[red]Invalid selection.[/red]")

        elif choice == "3":
            if not accs:
                continue
            idx = input("  Number to toggle: ").strip()
            try:
                i = int(idx) - 1
                if not (0 <= i < len(accs)):
                    raise ValueError()
                u, p, enabled = accs[i]
                accs[i] = (u, p, not enabled)
                imap_pool.save_imap_accounts_all(accs)
                console.print(f"[green]{u} is now {'ENABLED' if not enabled else 'DISABLED'}.[/green]")
            except (ValueError, IndexError):
                console.print("[red]Invalid selection.[/red]")

        elif choice == "4":
            settings["aycd_enabled"] = not aycd_on
            config.save_settings(settings)
            console.print(f"[green]AYCD Inbox is now {'ENABLED' if not aycd_on else 'DISABLED'}.[/green]")

        elif choice == "5":
            new_key = input(f"  New AYCD API key (current: {_mask_key(aycd_key)}): ").strip()
            if not new_key:
                console.print("[red]Key cannot be empty.[/red]")
                continue
            with open(config.AYCD_API_KEY_FILE, "w", encoding="utf-8") as f:
                f.write(new_key)
            console.print("[green]Saved.[/green] Restart the app for it to take effect.")

        elif choice == "6":
            return
        else:
            console.print("[red]Invalid choice.[/red]")


# ======================================================================
# Mode 5: Settings
# ======================================================================
def configure_settings():
    while True:
        s = config.load_settings()
        console.print("\n[bold]Settings[/bold]")
        # One authoritative line for the SMS source, so the per-key values
        # below never have to be assembled in your head.
        try:
            console.print(f"[dim]SMS numbers:[/dim] {sms_provider.describe()}")
        except Exception as e:
            console.print(f"[dim]SMS numbers:[/dim] [red]unavailable ({e})[/red]")
        keys = list(s.keys())
        # Which SMS keys are live depends on the selected provider. Showing all
        # of them undecorated made it look like sms_service still controlled
        # sms-online.pro runs, which it never did.
        _active = sms_provider.active_provider(s)
        _owner = {"sms_service": sms_provider.OHMYOTP,
                  "sms_online_service": sms_provider.SMSONLINE,
                  "sms_online_country": sms_provider.SMSONLINE,
                  "sms_online_max_price": sms_provider.SMSONLINE,
                  "sms_online_operator": sms_provider.SMSONLINE,
                  "hero_service": sms_provider.HERO,
                  "hero_country_chain": sms_provider.HERO,
                  "hero_max_price": sms_provider.HERO}
        _owner_label = {sms_provider.OHMYOTP: "oh-my-otp only",
                        sms_provider.SMSONLINE: "sms-online.pro only",
                        sms_provider.HERO: "hero-sms only"}
        for i, k in enumerate(keys, 1):
            owner = _owner.get(k)
            if owner and owner != _active:
                label = _owner_label.get(owner, f"{owner} only")
                console.print(f"  [dim]{i}) {k} = {s[k]}   ({label} — not in use)[/dim]")
                continue
            if k == "careers_fixed_password":
                # "" is a real mode (random per account), not a blank value --
                # render it as the choice it is instead of an empty string.
                shown = f"[green]{s[k]}[/green] (same for every account)" if s[k] \
                        else "[cyan]random per account[/cyan]"
                console.print(f"  {i}) {k} = {shown}")
            else:
                console.print(f"  {i}) {k} = {s[k]}")
        console.print("\n0) Back")
        choice = input("> ").strip()
        if choice == "0":
            return
        try:
            idx = int(choice) - 1
            key = keys[idx]
        except (ValueError, IndexError):
            console.print("[red]Invalid selection.[/red]")
            continue
        cur = s[key]

        if key == "sms_service" and sms_provider.active_provider(s) != sms_provider.OHMYOTP:
            # Editing this while another provider is selected changes nothing
            # about the run -- it is oh-my-otp's namespace. Say so and offer
            # the setting the user actually meant.
            _alt = ("hero_service" if sms_provider.active_provider(s) == sms_provider.HERO
                    else "sms_online_service")
            _who = ("hero-sms.com" if _alt == "hero_service" else "sms-online.pro")
            console.print("\n  [yellow]sms_service only applies to oh-my-otp.[/yellow] "
                          f"You are on {_who}, which uses "
                          f"[cyan]{_alt}[/cyan] (currently '{s.get(_alt)}').")
            if input(f"  Edit {_alt} instead? [Y/n] ").strip().lower() in ("", "y"):
                key = _alt
                cur = s.get(key)
            else:
                continue

        if key == "sms_service":
            st, svcs = smsapi.sms_services()
            if st != 200:
                console.print(f"[red]Could not fetch service list:[/red] {svcs}")
                continue
            services = svcs.get("services", [])
            if not services:
                console.print("[red]No services returned by the SMS API.[/red]")
                continue
            for i, sv in enumerate(services, 1):
                console.print(f"  {i}) {sv['service']:20s} ${sv.get('price')}  "
                              f"{sv.get('rental_time_minutes')}min")
            pick = input(f"  Pick a service (current: {cur}): ").strip()
            try:
                svc_idx = int(pick) - 1
                s[key] = services[svc_idx]["service"]
                config.save_settings(s)
                console.print(f"[green]Saved.[/green] sms_service = {s[key]}")
            except (ValueError, IndexError):
                console.print("[red]Invalid selection.[/red]")
            continue

        if key == "sms_provider":
            console.print("\n  Which service rents the phone numbers:")
            console.print(f"  1) ohmyotp    dev.oh-my-otp.com   service={s.get('sms_service')}")
            console.print("  2) smsonline  sms-online.pro      (live stock shown below)")
            try:
                svc0 = s.get("sms_online_service") or "wr"
                for cid, name, cost, count, phys, _floor in smsonline.countries_for(svc0):
                    paid, _age = smsonline.last_paid(svc0, cid)
                    actual = f"last paid ${paid:.4f}" if paid else "no rent recorded"
                    console.print(f"       {name:7} retail ${cost}  {count} listed "
                                  f"({phys} physical)  {actual}")
                console.print(f"       balance ${smsonline.balance()}")
            except Exception as e:
                console.print(f"       [red]could not reach sms-online.pro: {e}[/red]")
            console.print("  3) hero       hero-sms.com        [green]cheapest verified[/green]")
            try:
                for cid in sms_provider._hero_chain(s):
                    nm, dial, iso = hero.country_meta(cid)
                    cost, count = hero.stock(s.get("hero_service") or "wr", cid)
                    console.print(f"       {nm:<15} +{dial:<3} ${cost}  listed~{count}")
                console.print(f"       balance ${hero.balance()}  "
                              f"[dim]verified on Walmart: Colombia 10s, UK 21s[/dim]")
            except Exception as e:
                console.print(f"       [red]could not reach hero-sms.com: {e}[/red]")
            pick = input(f"  > (current: {cur}) ").strip()
            if pick in ("1", "2", "3"):
                s[key] = {"1": "ohmyotp", "2": "smsonline", "3": "hero"}[pick]
                config.save_settings(s)
                console.print(f"[green]Saved.[/green] {sms_provider.describe()}")
            else:
                console.print("[red]Invalid choice.[/red] Nothing was changed.")
            continue

        if key == "hero_country_chain":
            # Order matters: get_number() tries these left to right and takes
            # the first that fills, so this is both preference AND fallback.
            console.print("\n  Countries tried in order (first that fills wins).")
            console.print("  [dim]Walmart accepts foreign dial codes, so non-US numbers are"
                          " usable and far cheaper.[/dim]")
            opts = [hero.COUNTRY_COLOMBIA, hero.COUNTRY_UK, hero.COUNTRY_USA,
                    hero.COUNTRY_CANADA, hero.COUNTRY_MEXICO]
            for i, cid in enumerate(opts, 1):
                nm, dial, iso = hero.country_meta(cid)
                try:
                    cost, count = hero.stock(s.get("hero_service") or "wr", cid)
                except Exception:
                    cost, count = "?", "?"
                note = ""
                if cid in (hero.COUNTRY_USA, hero.COUNTRY_CANADA, hero.COUNTRY_MEXICO):
                    note = "  [yellow](listed stock is not real — filled 0/8 when tested)[/yellow]"
                console.print(f"  {i}) {nm:<15} +{dial:<3} ${cost}  listed~{count}{note}")
            console.print(f"\n  Current: {cur}")
            pick = input("  Enter numbers in order, comma-separated (e.g. 1,2): ").strip()
            try:
                chain = [opts[int(x.strip()) - 1] for x in pick.split(",") if x.strip()]
                if not chain:
                    raise ValueError("empty")
                s[key] = chain
                config.save_settings(s)
                console.print(f"[green]Saved.[/green] {sms_provider.describe()}")
            except (ValueError, IndexError):
                console.print("[red]Invalid selection.[/red] Nothing was changed.")
            continue

        if key == "hero_max_price":
            svc = s.get("hero_service") or "wr"
            console.print("\n  Ceiling per number. Unlike GrizzlySMS (where the cap BECAME the "
                          "price),\n  hero filled flat at $0.0825 across 16 consecutive rents.")
            for cid in sms_provider._hero_chain(s):
                nm, dial, _iso = hero.country_meta(cid)
                try:
                    cost, count = hero.stock(svc, cid)
                    floor = hero.true_price(svc, cid)
                except Exception:
                    cost = count = floor = "?"
                console.print(f"    {nm:<15} listed ${cost}  live floor ${floor}  ~{count} listed")
            pick = input(f"  New cap (current: {cur}): ").strip()
            try:
                s[key] = float(pick)
                config.save_settings(s)
                console.print(f"[green]Saved.[/green] hero_max_price = {s[key]}")
            except ValueError:
                console.print("[red]Not a number.[/red] Nothing was changed.")
            continue

        if key == "sms_online_country":
            svc = s.get("sms_online_service") or "wr"
            console.print(f"\n  Countries offering service '{svc}' (live):")
            rows = []
            try:
                rows = smsonline.countries_for(svc)
            except Exception as e:
                console.print(f"  [red]could not reach sms-online.pro: {e}[/red]")
            for i, (cid, name, cost, count, phys, _floor) in enumerate(rows, 1):
                paid, _a = smsonline.last_paid(svc, cid)
                actual = f"last paid ${paid:.4f}" if paid else "no rent recorded"
                avail = "[red]none offered[/red]" if cost is None else \
                        f"retail ${cost}  {count} listed ({phys} physical)  {actual}"
                console.print(f"  {i}) {name:7} (id {cid})  {avail}")
            pick = input(f"  Pick (current: {cur}), or type a country id: ").strip()
            try:
                s[key] = rows[int(pick) - 1][0] if pick.isdigit() and 1 <= int(pick) <= len(rows) \
                         else int(pick)
                config.save_settings(s)
                console.print(f"[green]Saved.[/green] sms_online_country = {s[key]}")
            except (ValueError, IndexError):
                console.print("[red]Invalid selection.[/red] Nothing was changed.")
            continue

        if key == "sms_online_max_price":
            svc = s.get("sms_online_service") or "wr"
            cid = int(s.get("sms_online_country") or smsonline.COUNTRY_USA)
            cname = smsonline.COUNTRY_NAMES.get(cid, str(cid))
            console.print(f"\n  [bold]Max price per number — '{svc}' in {cname}[/bold]")
            console.print("  This is a [bold]ceiling, not the price[/bold]. There is one market "
                          "price per\n  service+country; you pay that, so a generous cap costs "
                          "nothing extra.\n  A cap BELOW the market price returns NO_NUMBERS — it "
                          "looks exactly\n  like a stock-out, so setting it too tight silently "
                          "stalls a run.")
            retail, count, phys = (None, None, None)
            try:
                retail, count, phys = smsonline.stock(svc, cid)
            except Exception as e:
                console.print(f"  [red]could not reach sms-online.pro: {e}[/red]")
            paid, age = smsonline.last_paid(svc, cid)
            console.print(f"\n  published retail : ${retail}   ({count} listed, {phys} physical)")
            if paid:
                mins = int((age or 0) // 60)
                console.print(f"  last ACTUALLY paid: [green]${paid:.4f}[/green]  "
                              f"({mins} min ago) — trust this one")
                rec = round(paid * 1.25, 4)
                console.print(f"  suggested cap    : [cyan]${rec}[/cyan]  (25% headroom)")
            else:
                rec = round((retail or 0.25) * 1.5, 4)
                console.print(f"  no rent recorded yet for this service+country.")
                console.print(f"  suggested cap    : [cyan]${rec}[/cyan]  (retail + 50% — retail "
                              f"under-predicts:\n                     measured USA retail $0.2375 "
                              f"vs $0.3342 actually paid)")
            console.print(f"\n  [cyan]auto[/cyan] — track the market: bid 30% over the last price "
                          f"paid, escalating\n         while it answers NO_NUMBERS. Recommended, "
                          f"because the price moves:\n         Canada went $0.1912 -> $0.2260 in 25 "
                          f"minutes and a fixed $0.20 cap\n         then failed every single rent.")
            pick = input(f"\n  Max price — a number, or 'auto' "
                         f"(current: {cur or 'unset'}), Enter for auto: ").strip().lower()
            try:
                s[key] = sms_provider.AUTO if pick in ("", "auto") else float(pick)
                config.save_settings(s)
                console.print(f"[green]Saved.[/green] sms_online_max_price = {s[key]}")
                if paid and not isinstance(s[key], str) and s[key] < paid:
                    console.print(f"  [yellow]Warning:[/yellow] that is below the ${paid:.4f} last "
                                  f"paid — expect NO_NUMBERS.")
            except ValueError:
                console.print("[red]Not a number.[/red] Nothing was changed.")
            continue

        if key == "sms_online_service":
            q = input("  Search the service catalogue (e.g. walmart): ").strip()
            hits = smsonline.find_services(q)
            if not hits:
                console.print("[red]No match.[/red] Nothing was changed.")
                continue
            console.print("  [dim]The catalogue lists one GLOBAL figure per service. What you "
                          "actually pay\n  depends on the country — set sms_online_country after "
                          "this.[/dim]")
            for i, (code, name, price, avail) in enumerate(hits, 1):
                console.print(f"  {i}) {code:6} {name:28} {avail} numbers worldwide "
                              f"[dim](list ${price}, not the price you pay)[/dim]")
            pick = input(f"  Pick (current: {cur}): ").strip()
            try:
                s[key] = hits[int(pick) - 1][0]
                config.save_settings(s)
                console.print(f"[green]Saved.[/green] sms_online_service = {s[key]}")
            except (ValueError, IndexError):
                console.print("[red]Invalid selection.[/red] Nothing was changed.")
            continue

        if key == "careers_fixed_password":
            console.print(f"\n  Current: "
                          f"{cur if cur else 'random password per account'}")
            console.print("  1) Random password per account")
            console.print("  2) One fixed password for every account")
            pick = input("  > ").strip()
            if pick == "1":
                s[key] = ""
                config.save_settings(s)
                console.print("[green]Saved.[/green] Each account gets its own random password.")
            elif pick == "2":
                pw = input("  Password to use for every account: ").strip()
                problem = careers_signup.password_problem(pw)
                if problem:
                    console.print(f"[red]Rejected: {problem}.[/red] "
                                  f"Walmart needs upper + lower + digit + symbol, 8+ chars "
                                  f"(e.g. Chimchar!1). Nothing was changed.")
                    continue
                s[key] = pw
                config.save_settings(s)
                console.print(f"[green]Saved.[/green] Every account will use: {pw}")
            else:
                console.print("[red]Invalid choice.[/red] Nothing was changed.")
            continue

        newval = input(f"  New value for {key} (current: {cur}): ").strip()
        try:
            if isinstance(cur, bool):
                s[key] = newval.lower() in ("1", "true", "yes", "y")
            elif isinstance(cur, int):
                s[key] = int(newval)
            elif isinstance(cur, float):
                s[key] = float(newval)
            elif isinstance(cur, list):
                s[key] = [x.strip() for x in newval.split(",") if x.strip()]
            else:
                s[key] = newval
            config.save_settings(s)
            console.print("[green]Saved.[/green]")
        except Exception as e:
            console.print(f"[red]Invalid value: {e}[/red]")


# ======================================================================
# Main menu
# ======================================================================
def main():
    # Own the tls-client binary for this run. start.bat launches it in a
    # separate window that nothing supervises, so running cli.py directly
    # started nothing and a closed window killed it mid-run.
    tls_supervisor.claim_ownership()
    if not tls_supervisor.start_watchdog(
            on_log=lambda m: console.print(f"[dim][tls] {m}[/dim]")):
        console.print("[red]tls-client not running and could not be started.[/red]")
    try:
        _menu_loop()
    finally:
        tls_supervisor.shutdown(
            on_log=lambda m: console.print(f"[dim][tls] {m}[/dim]"))


def _menu_loop():
    while True:
        console.clear()
        console.print(dashboard._banner())
        console.print("[bold white]Walmart Phone Verifier[/bold white]\n")
        try:
            _status_line()
        except Exception:
            pass
        console.print("\n1) Check accounts   (soft — has a number?)")
        console.print("2) Verify accounts  (full pipeline)")
        console.print("3) Create accounts  (careers.walmart.com signup)")
        console.print("7) Gen + Verify     (one-shot: create THEN add SMS, reuses the PX session)")
        console.print("4) Configure IMAP inboxes")
        console.print("5) Settings")
        console.print("6) Exit")
        choice = input("\n> ").strip()
        if choice == "1":
            run_check()
            input("\nPress Enter to continue...")
        elif choice == "2":
            run_verify()
            input("\nPress Enter to continue...")
        elif choice == "3":
            run_create_accounts()
            input("\nPress Enter to continue...")
        elif choice == "7":
            run_gen_verify()
            input("\nPress Enter to continue...")
        elif choice == "4":
            configure_imap()
        elif choice == "5":
            configure_settings()
        elif choice == "6":
            break
        else:
            console.print("[red]Invalid choice.[/red]")
            input("\nPress Enter to continue...")


if __name__ == "__main__":
    # Graceful stop WITHOUT orphaning tls sessions. A hard .kill() skips atexit,
    # abandoning every session this shard holds -- they have NO TTL, so they leak
    # in the tls-client forever. Free them first, then hard-exit. Two triggers,
    # both console-independent (CTRL_BREAK can't be delivered under a headless/
    # Bash launch, which is how the watchdog runs us):
    #   * a stop-flag file the run_scaled watchdog drops  (primary)
    #   * SIGBREAK, for an interactive CTRL_BREAK          (bonus)
    def _free_and_exit(reason):
        try:
            n = tlsclient.free_all_owned()
            print(f"[cli] {reason}: freed {n} tls session(s) before exit", flush=True)
        finally:
            os._exit(0)
    _stop_flag = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                              f"_stop{os.environ.get('WV_SHARD', '')}.flag")
    try:
        if os.path.exists(_stop_flag):
            os.remove(_stop_flag)  # clear a stale flag from a previous run
    except OSError:
        pass
    def _watch_stop_flag():
        while True:
            if os.path.exists(_stop_flag):
                _free_and_exit("stop-flag")
            time.sleep(0.5)
    threading.Thread(target=_watch_stop_flag, daemon=True).start()
    import signal as _signal
    try:
        _signal.signal(_signal.SIGBREAK, lambda *_: _free_and_exit("CTRL_BREAK"))
    except (AttributeError, ValueError):
        pass
    try:
        main()
    except (EOFError, KeyboardInterrupt):
        console.print("\n[dim]Exiting.[/dim]")
