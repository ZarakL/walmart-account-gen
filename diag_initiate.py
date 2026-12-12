"""Follow the WV_INITIATE_URL redirect chain and print every hop + the final
identity URL's query params, so we can see what client_id / tenant_id /
redirect_uri / state the careers country=ca entry actually issues vs. what the
SignUp code hardcodes. No SignUp, cheap."""
import sys, os
sys.path.insert(0, os.getcwd())
from urllib.parse import urlparse, parse_qs
import careers_signup

sess, proxy = careers_signup._bootstrap_with_retry()
ua, sec_ua, platform = sess.ua, sess.sec_ua, sess.platform
url = os.environ.get("WV_INITIATE_URL") or careers_signup.INITIATE_LOGIN_URL
print("START:", url, flush=True)
loc = None
for hop in range(6):
    r = sess._fwd(url, "GET", careers_signup._nav_headers_initiate(ua, sec_ua, platform),
                  follow_redirects=False)
    nxt = careers_signup._header(r, "Location")
    print(f"hop{hop}: status={r.get('status')}  Location={str(nxt)[:140]}", flush=True)
    if not nxt:
        break
    if nxt.startswith("/"):
        p = urlparse(url); nxt = f"{p.scheme}://{p.netloc}" + nxt
    url = nxt
    if "identity.walmart.com" in url and "code_challenge=" in url:
        loc = url
        break
print("\n--- final identity URL params ---", flush=True)
if loc:
    qp = parse_qs(urlparse(loc).query)
    for k in ["client_id", "tenant_id", "redirect_uri", "scope", "state", "code_challenge"]:
        v = qp.get(k)
        print(f"  {k:14} = {v[0][:80] if v else None}", flush=True)
else:
    print("  (never reached an identity URL with code_challenge)", flush=True)
print("\n--- what our SignUp HARDCODES ---", flush=True)
print("  header tenant-id =", careers_signup.CAREERS_TENANT, flush=True)
print("  default client   =", careers_signup.CAREERS_CLIENT_ID, flush=True)
print("  default callback =", careers_signup.CAREERS_CALLBACK, flush=True)
