"""Staged ramp of numberpool rental pace (settings.json rent_interval_sec).

Every STEP_SEC: read the run log's latest [pool] snapshot. If no new failures /
banned_pauses since the last step -> go to the next (faster) interval. On the
first sign of trouble (failed or banned_pauses increase, or BANNED/NO_BALANCE
text in the new log lines) -> revert to the previous interval and HOLD there.
Never goes below FLOOR. Logs every decision to ramp.log.
"""
import json, os, re, time, ast

BASE = os.path.dirname(os.path.abspath(__file__))
LOG = os.path.join(BASE, "smsgen_run_silkCA.log")
SET = os.path.join(BASE, "settings.json")
OUT = os.path.join(BASE, "ramp.log")
STEPS = [4.0, 3.0, 2.5, 2.0, 1.75]       # 1.75 = floor (hero banned at ~1.5 historically)
STEP_SEC = 180

def say(m):
    line = f"[{time.strftime('%H:%M:%S')}] {m}"
    print(line, flush=True)
    open(OUT, "a", encoding="utf-8").write(line + "\n")

def set_interval(v):
    s = open(SET, encoding="utf-8").read()
    d = json.loads(s)
    d["rent_interval_sec"] = v
    open(SET, "w", encoding="utf-8", newline="").write(json.dumps(d, indent=2))

def snap():
    last = None
    try:
        for l in open(LOG, encoding="utf-8", errors="replace"):
            if "[pool] {" in l:
                last = l
    except Exception:
        return None
    if not last:
        return None
    try:
        return ast.literal_eval(last[last.index("{"):last.rindex("}") + 1])
    except Exception:
        return None

def trouble_text(since_pos):
    try:
        with open(LOG, encoding="utf-8", errors="replace") as f:
            f.seek(since_pos); txt = f.read()
        return bool(re.search(r"\bBANNED\b|suspended|NO_BALANCE|rent refused", txt, re.I)), f.tell() if False else since_pos + len(txt.encode("utf-8", "replace"))
    except Exception:
        return False, since_pos

i = 0
set_interval(STEPS[0]); say(f"start interval={STEPS[0]}")
prev = snap() or {"rented": 0, "failed": 0, "banned_pauses": 0}
pos = os.path.getsize(LOG) if os.path.exists(LOG) else 0
t_prev = time.time()
held = False
while True:
    time.sleep(STEP_SEC)
    cur = snap()
    if not cur:
        continue
    bad_txt, pos = trouble_text(pos)
    dr = cur["rented"] - prev["rented"]; dt = (time.time() - t_prev) / 60
    d_fail = cur["failed"] - prev["failed"]; d_ban = cur["banned_pauses"] - prev["banned_pauses"]
    say(f"interval={STEPS[i]}  rented +{dr} in {dt:.1f}min = {dr/dt:.1f}/min  failed+{d_fail} bans+{d_ban} trouble_text={bad_txt}")
    prev, t_prev = cur, time.time()
    if d_fail > 0 or d_ban > 0 or bad_txt:
        if i > 0:
            i -= 1
        set_interval(STEPS[i]); held = True
        say(f"TROUBLE -> reverted to {STEPS[i]} and HOLDING")
        continue
    if held:
        continue
    if i < len(STEPS) - 1:
        i += 1; set_interval(STEPS[i]); say(f"clean -> stepping to {STEPS[i]}")
    else:
        say("at floor, clean -- holding")
