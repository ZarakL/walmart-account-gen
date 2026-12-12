"""Real smsless CA account creation via the careers country=ca flow.
Env (set by the launcher) selects the careers entry/tenant/endpoint. Uses AYCD
Inbox for the email OTP. Alerts loudly the first time any account passes INKIRU
(SignUp issues an EMAIL OTP) and again when one is fully CREATED.

Usage: run_ca_smsless.py <start_idx> <count> [workers]
"""
import sys, os, threading
sys.path.insert(0, os.getcwd())
import aycd_inbox, careers_signup, config

START = int(sys.argv[1]) if len(sys.argv) > 1 else 10
N = int(sys.argv[2]) if len(sys.argv) > 2 else 13
WORKERS = int(sys.argv[3]) if len(sys.argv) > 3 else 3
PW = config.load_settings().get("fixed_password") or "Xc&xsX98EP"

emails = [l.split(":")[0].strip() for l in open("emails.txt", encoding="utf-8") if "@" in l]
batch = emails[START:START + N]
jobs = [{"email": e, "password": PW} for e in batch]
print(f"[run] INIT={os.environ.get('WV_INITIATE_URL','')[:55]} TENANT={os.environ.get('WV_TENANT')} "
      f"IDP={os.environ.get('WV_IDP_URL','')[-18:]}", flush=True)
print(f"[run] {len(jobs)} emails (idx {START}..{START+N-1}), workers={WORKERS}", flush=True)

pool = aycd_inbox.AycdPool(poll_interval=2.0, log=lambda m: None)
pool.start()

created, lock, done = [], threading.Lock(), [0]
def on_result(ok, r):
    with lock:
        done[0] += 1
        email = r.get("email")
        if ok:
            created.append(email)
            open("Generated.txt", "a", encoding="utf-8").write(f"{email}:{r.get('password', PW)}\n")
            print(f"\n*** BREAKTHROUGH: ACCOUNT CREATED -> {email}  ({len(created)} total) ***\n", flush=True)
        else:
            print(f"[fail {done[0]}/{len(jobs)}] {email} -> {str(r.get('code') or r.get('error'))[:90]}", flush=True)

# on_log surfaces the moment a session gets PAST inkiru (EMAIL OTP issued).
_past = [False]
def on_log(m):
    if "otpOperation=" in m and "EMAIL" in m and not _past[0]:
        _past[0] = True
        print(f"\n>>> PAST INKIRU: SignUp issued an EMAIL OTP — {m[-80:]}\n", flush=True)
    if "INKIRU" in m or "created" in m.lower():
        print(f"[log] {m[-100:]}", flush=True)

careers_signup.create_accounts_pooled(
    jobs, workers=WORKERS, max_job_retries=2,
    otp_wait_timeout=150, otp_poll_interval=4,
    on_result=on_result, imap_pool=pool, on_log=on_log,
    debug_log_path="ca_smsless_debug.log")
pool.stop()
print(f"\n[run] DONE: created={len(created)}/{len(jobs)} | past_inkiru_seen={_past[0]}", flush=True)
if created:
    print("[run] CREATED:", created, flush=True)
