"""Morning auto-resume for the silkCA batch-2 run (target 7,150 NEW accounts).

Walmart SMS delivery stalls in the afternoon/evening (0 codes arrive even though
GenerateOtp succeeds and AYCD email codes work); mornings deliver well. At 9 AM:
  1. Make sure the shared TLS client (127.0.0.1:3000) is up.
  2. Run a small canary (6 workers, ~4 min) into the SAME batch-2 out-file.
  3. If any account creates (SMS actually arrived) -> launch governor_batch2.py,
     which runs to 7,150 created with a $40 hero floor, then exit.
  4. If still stalled -> wait 1 hour and canary again, from 6 AM through ~3 PM.
Canary creations persist and count toward 7,150 (smsgen skips already-done).
"""
import os, sys, time, socket, subprocess, datetime

BASE = r"C:\Users\zarak\Desktop\silkCA"
PY   = r"C:\Users\zarak\AppData\Local\Programs\Python\Python313\python.exe"
TLS  = os.path.join(BASE, "tls-client-win.exe")
OUT  = "generatedSMS_batch2_7150.txt"
ENV  = dict(os.environ, WV_SMSLESS="0", WV_POOL_DEPTH="24", PYTHONUNBUFFERED="1",
           WV_OUT_FILE=OUT)
CANARY_LOG = os.path.join(BASE, "batch2_canary.log")
RESUME_LOG = os.path.join(BASE, "morning_resume_batch2.log")

MAX_HOURS      = 9     # 6 AM -> 3 PM: canary hourly until delivery wakes up
CANARY_SECONDS = 240
RETRY_WAIT     = 3600   # retry every hour (was 30 min)


def log(m):
    line = f"[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] {m}"
    print(line, flush=True)
    try:
        open(RESUME_LOG, "a", encoding="utf-8").write(line + "\n")
    except Exception:
        pass


def port_up(host="127.0.0.1", port=3000):
    try:
        with socket.create_connection((host, port), timeout=2):
            return True
    except Exception:
        return False


def ensure_tls():
    if port_up():
        return True
    log("TLS client down -> starting it")
    try:
        subprocess.Popen([TLS], cwd=BASE,
                         creationflags=getattr(subprocess, "CREATE_NEW_CONSOLE", 0))
    except Exception as e:
        log(f"failed to start TLS client: {e}")
        return False
    for _ in range(15):
        time.sleep(1)
        if port_up():
            log("TLS client up")
            return True
    log("TLS client did not come up in 15s")
    return False


def run_canary():
    open(CANARY_LOG, "w").close()
    f = open(CANARY_LOG, "w", encoding="utf-8")
    p = subprocess.Popen([PY, "smsgen.py", "6"], cwd=BASE, env=ENV,
                         stdout=f, stderr=subprocess.STDOUT)
    deadline = time.time() + CANARY_SECONDS
    created = False
    try:
        while time.time() < deadline:
            time.sleep(10)
            if p.poll() is not None:
                break
            try:
                txt = open(CANARY_LOG, encoding="utf-8", errors="replace").read()
            except Exception:
                txt = ""
            if "DONE(created)" in txt:
                created = True
                break
    finally:
        try:
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(p.pid)], capture_output=True)
        except Exception:
            pass
        try:
            f.close()
        except Exception:
            pass
    return created


def launch_governor():
    log("CODES LANDING -> launching governor_batch2.py (runs to 7,150, $40 hero floor)")
    gf = open(os.path.join(BASE, "governor_batch2_stdout.log"), "w", encoding="utf-8")
    subprocess.Popen([PY, "governor_batch2.py"], cwd=BASE, env=dict(os.environ),
                     stdout=gf, stderr=subprocess.STDOUT)
    log("governor launched -> governor_batch2.log")


def main():
    log("=== morning resume (batch2) started ===")
    if not ensure_tls():
        log("aborting: TLS client unavailable")
        return
    end = time.time() + MAX_HOURS * 3600
    attempt = 0
    while time.time() < end:
        attempt += 1
        log(f"canary attempt {attempt} ...")
        if run_canary():
            launch_governor()
            log("=== done: delivery recovered, governor handed off ===")
            return
        log(f"still stalled (no codes) -> waiting {RETRY_WAIT//60} min")
        time.sleep(RETRY_WAIT)
    log("=== morning window elapsed; delivery never recovered. Not resuming. ===")


if __name__ == "__main__":
    main()
