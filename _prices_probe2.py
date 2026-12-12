import json, hero
st, body = hero._call("getPrices", service=hero.WALMART_SERVICE)
d = json.loads(body)
for cid in (16,33,39,151,54,56,43,78,48,15,117,86,65,4,6,22,175,36,187,31,73):
    e = (d.get(str(cid)) or {}).get(hero.WALMART_SERVICE) or {}
    print(cid, e.get("cost"), e.get("count"))
