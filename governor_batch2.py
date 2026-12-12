"""Governed silkCA run -> make 7,150 NEW accounts into generatedSMS_batch2_7150.txt.

Launches smsgen.py, then watches two stop conditions:
  * created count in the batch out-file reaches TARGET  -> clean stop
  * hero balance drops below HERO_FLOOR                 -> safety stop (never run dead)
Also stops if smsgen exits on its own (list exhausted).
All progress is tee'd to governor_batch2.log so the parent can tail it.
"""
import os, sys, time, subprocess, datetime

BASE = r"C:\Users\zarak\Desktop\silkCA"
PY   = sys.executable
OUT  = "generatedSMS_batch2_7150.txt"
RUN_LOG = os.path.join(BASE, "smsgen_batch2_run.log")
GOV_LOG = os.path.join(BASE, "governor_batch2.log")

TARGET     = 7150
HERO_FLOOR = 40.0
WORKERS    = "120"
MAX_PASSES = 5      # re-run the non-created emails this many times, chasing TARGET
MIN_GAIN   = 40     # if a whole pass adds fewer than this, stop (dead emails / poisoning guard)
# WV_NO_INKIRU_RETRY=1 -> fail-fast per email, so re-running the same list across
# passes does NOT poison emails (one clean attempt per pass instead of hammering).
ENV = dict(os.environ, WV_SMSLESS="0", WV_POOL_DEPTH="48", WV_NO_INKIRU_RETRY="1",
           PYTHONUNBUFFERED="1", WV_OUT_FILE=OUT)


def log(m):
    line = f"[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] {m}"
    print(line, flush=True)
    try:
        open(GOV_LOG, "a", encoding="utf-8").write(line + "\n")
    except Exception:
        pass


def created_count():
    try:
        return sum(1 for l in open(os.path.join(BASE, OUT), encoding="utf-8", errors="replace") if "@" in l)
    except Exception:
        return 0


def hero_balance():
    try:
        import hero
        b = hero.balance()
        return float(b) if b is not None else None
    except Exception as e:
        log(f"hero balance check failed: {e}")
        return None


def run_pass(pass_no, append_runlog):
    """Launch one smsgen pass (auto-skips already-created emails) and watch it.
    Returns (reason, created_now): reason in {'target','floor','exhausted'}."""
    mode = "a" if append_runlog else "w"
    f = open(RUN_LOG, mode, encoding="utf-8")
    p = subprocess.Popen([PY, "smsgen.py", WORKERS], cwd=BASE, env=ENV,
                         stdout=f, stderr=subprocess.STDOUT)
    log(f"pass {pass_no}: smsgen launched pid={p.pid} ({WORKERS} workers, pool {ENV['WV_POOL_DEPTH']}) -> {RUN_LOG}")
    pass_start = created_count()
    last_report = 0.0
    last_n = pass_start
    try:
        while True:
            time.sleep(20)
            n = created_count()
            if n >= TARGET:
                log(f"TARGET REACHED: {n} created >= {TARGET} -> stopping smsgen")
                _kill(p)
                return "target", n
            if p.poll() is not None:
                log(f"pass {pass_no}: smsgen exited (code {p.returncode}); created {n} "
                    f"(+{n-pass_start} this pass). List exhausted.")
                return "exhausted", n
            if time.time() - last_report > 120:
                bal = hero_balance()
                d = n - last_n
                last_n = n
                log(f"progress {n}/{TARGET} ({n-pass_start} this pass, +{d} since last); hero ${bal if bal is not None else '?'}")
                last_report = time.time()
                if bal is not None and bal < HERO_FLOOR:
                    log(f"HERO FLOOR HIT: ${bal:.2f} < ${HERO_FLOOR:.0f} -> stopping smsgen to protect balance")
                    _kill(p)
                    return "floor", n
    finally:
        if p.poll() is None:
            _kill(p)


def main():
    log(f"=== governed batch2 start: target {TARGET}, hero floor ${HERO_FLOOR:.0f}, "
        f"{WORKERS} workers, up to {MAX_PASSES} passes ===")
    start_n = created_count()
    log(f"batch out-file starts at {start_n} created")
    for pass_no in range(1, MAX_PASSES + 1):
        before = created_count()
        reason, n = run_pass(pass_no, append_runlog=(pass_no > 1))
        if reason == "target":
            log(f"=== DONE: target {TARGET} reached ({n} created) ===")
            break
        if reason == "floor":
            log(f"=== STOPPED on hero floor at {n} created; top up Hero and re-launch to continue ===")
            break
        # reason == exhausted: list ran out this pass. Decide whether to re-run the non-created.
        gain = n - before
        if n >= TARGET:
            log(f"=== DONE: {n} created ===")
            break
        if pass_no >= MAX_PASSES:
            log(f"=== STOPPED: {MAX_PASSES} passes done, {n}/{TARGET} created. "
                f"Remaining non-created are likely dead emails; fresh emails needed to reach {TARGET}. ===")
            break
        if gain < MIN_GAIN:
            log(f"=== STOPPED: pass {pass_no} only added {gain} (< {MIN_GAIN}); diminishing returns at {n}/{TARGET}. "
                f"Remaining non-created won't convert on retry -> fresh emails needed. ===")
            break
        bal = hero_balance()
        if bal is not None and bal < HERO_FLOOR:
            log(f"=== STOPPED on hero floor (${bal:.2f}) between passes at {n} created ===")
            break
        log(f"pass {pass_no} added {gain}; {n}/{TARGET} -> re-running non-created emails (pass {pass_no+1})")
    final = created_count()
    log(f"=== governed batch2 END: {final} created total in batch ({final-start_n} this session) ===")


def _kill(p):
    try:
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(p.pid)],
                       capture_output=True)
    except Exception as e:
        log(f"kill failed: {e}")
    try:
        p.wait(timeout=30)
    except Exception:
        pass


if __name__ == "__main__":
    main()
