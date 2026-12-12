import json, hero
st, body = hero._call("getPrices", service=hero.WALMART_SERVICE)
try:
    d = json.loads(body)
except Exception:
    print("raw", st, body[:300]); raise SystemExit
rows = []
for cid, v in d.items():
    e = v.get(hero.WALMART_SERVICE) or {}
    if e.get("count"):
        rows.append((float(e.get("cost") or 0), int(cid), e.get("count")))
rows.sort()
print(len(rows), "countries with stock")
for c, cid, n in rows[:45]:
    print(cid, c, n)
