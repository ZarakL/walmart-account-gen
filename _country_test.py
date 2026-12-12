"""One-worker delivery test: one country at a time, 2 fresh emails each."""
import json, subprocess, time, os, sys
ORDER = [(16,"UK"),(39,"Argentina"),(151,"Chile"),(56,"Spain"),(43,"Germany"),(78,"France"),
         (48,"Netherlands"),(15,"Poland"),(117,"Portugal"),(86,"Italy"),(65,"Peru"),(4,"Philippines")]
free = [l.strip() for l in open("emails_free738_backup.txt") if l.strip()]
free = free[::-1]            # take from the END of the list (not touched by tonight's tests)
env = dict(os.environ, WV_SMSLESS="0", WV_POOL_DEPTH="1", PYTHONUNBUFFERED="1")
res = open("_country_test_results.txt", "a", encoding="utf-8")
def created(): return sum(1 for l in open("generatedSMS.txt", encoding="utf-8") if "@" in l)
for i, (cid, name) in enumerate(ORDER):
    s = json.load(open("settings.json", encoding="utf-8"))
    s["hero_country_chain"] = [cid]; s["hero_operator_order"] = []; s["hero_rotate_countries"] = False
    s["hero_max_price"] = 0.10
    open("settings.json", "w", encoding="utf-8", newline="").write(json.dumps(s, indent=2))
    open("emails.txt", "w", encoding="utf-8", newline="\n").write("\n".join(free[i*2:i*2+2]) + "\n")
    before = created(); t0 = time.time()
    log = f"_ctest_{cid}_{name}.log"
    with open(log, "w", encoding="utf-8") as lf:
        p = subprocess.Popen([sys.executable, "smsgen.py", "1"], stdout=lf, stderr=subprocess.STDOUT, env=env)
        try:
            p.wait(timeout=420)
        except subprocess.TimeoutExpired:
            p.kill()
    txt = open(log, encoding="utf-8", errors="replace").read()
    line = (f"{time.strftime('%H:%M:%S')} {name}({cid}): created+{created()-before} "
            f"no_sms={txt.count('no sms after')} no_number={txt.count('no number from pool')} "
            f"done_lines={txt.count('DONE(created')} secs={time.time()-t0:.0f}")
    print(line, flush=True); res.write(line + "\n"); res.flush()
print("ALL DONE", flush=True)
