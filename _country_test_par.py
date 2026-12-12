"""Parallel delivery test: 4 countries at a time, each in its own temp dir, 3 workers / 3 fresh emails."""
import json, subprocess, time, os, sys, shutil, glob
SRC = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(os.path.dirname(SRC), "_ctest")
ORDER = [(16,"UK"),(39,"Argentina"),(151,"Chile"),(56,"Spain"),(43,"Germany"),(78,"France"),
         (48,"Netherlands"),(15,"Poland"),(117,"Portugal"),(86,"Italy"),(65,"Peru"),(4,"Philippines")]
free = [l.strip() for l in open(os.path.join(SRC, "emails_free738_backup.txt")) if l.strip()][::-1][10:]
env = dict(os.environ, WV_SMSLESS="0", WV_POOL_DEPTH="3", PYTHONUNBUFFERED="1")
KEEP = ("apiKey.txt","pxApiKey.txt","heroApiKey.txt","heroApiKey2.txt","heroApiKey3.txt","aycdApiKey.txt",
        "smsOnlineApiKey.txt","imap_accounts.txt","signup_q.txt","proxies.txt","mobile_ca.txt","nexa_ca.txt","nexa_mobile.txt")
res = open(os.path.join(SRC, "_country_test_results.txt"), "a", encoding="utf-8")
def setup(i, cid):
    d = os.path.join(ROOT, str(cid)); os.makedirs(d, exist_ok=True)
    for f in glob.glob(os.path.join(SRC, "*.py")) + glob.glob(os.path.join(SRC, "q_*.txt")) + [os.path.join(SRC, k) for k in KEEP]:
        if os.path.exists(f) and not os.path.basename(f).startswith("_"):
            shutil.copy2(f, d)
    s = json.load(open(os.path.join(SRC, "settings.json"), encoding="utf-8"))
    s["hero_country_chain"] = [cid]; s["hero_operator_order"] = []; s["hero_rotate_countries"] = False
    s["hero_max_price"] = 0.10
    open(os.path.join(d, "settings.json"), "w", encoding="utf-8", newline="").write(json.dumps(s, indent=2))
    open(os.path.join(d, "emails.txt"), "w", encoding="utf-8", newline="\n").write("\n".join(free[i*3:i*3+3]) + "\n")
    open(os.path.join(d, "generatedSMS.txt"), "w").close()
    return d
for b in range(0, len(ORDER), 4):
    batch = ORDER[b:b+4]; procs = []
    for j, (cid, name) in enumerate(batch):
        d = setup(b + j, cid)
        lf = open(os.path.join(d, "run.log"), "w", encoding="utf-8")
        procs.append((cid, name, d, lf, subprocess.Popen([sys.executable, "smsgen.py", "3"], cwd=d, stdout=lf, stderr=subprocess.STDOUT, env=env)))
    t0 = time.time()
    for cid, name, d, lf, p in procs:
        try: p.wait(timeout=max(5, 330 - (time.time() - t0)))
        except subprocess.TimeoutExpired: p.kill()
        lf.close()
        txt = open(os.path.join(d, "run.log"), encoding="utf-8", errors="replace").read()
        won = [l.strip() for l in open(os.path.join(d, "generatedSMS.txt"), encoding="utf-8") if "@" in l]
        if won:
            open(os.path.join(SRC, "generatedSMS.txt"), "a", encoding="utf-8").write("\n".join(won) + "\n")
        rented = sum(1 for _ in open(os.path.join(d, "_rented_ops.txt"))) if os.path.exists(os.path.join(d, "_rented_ops.txt")) else 0
        codes = sum(1 for _ in open(os.path.join(d, "_otplatency.txt"))) if os.path.exists(os.path.join(d, "_otplatency.txt")) else 0
        line = (f"{time.strftime('%H:%M:%S')} {name}({cid}): CREATED={len(won)} codes_received={codes} numbers_rented={rented} "
                f"no_sms={txt.count('no sms after')} no_number={txt.count('no number from pool')} "
                f"errs={txt.count('non-fraud')+txt.count('stepUp err')}")
        print(line, flush=True); res.write(line + "\n"); res.flush()
print("ALL DONE", flush=True)
