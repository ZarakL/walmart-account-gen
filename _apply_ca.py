"""Convert this instance from the US endpoint to the Canadian one.

Extracted from `www.walmart.ca (1).har` (consumer flow, client_id ebc4bf34-…,
redirect www.walmart.ca/account/verifyToken):

  endpoint      /orchestra/graphql        (US used /orchestra/idp/graphql)
  tenant-id     qxjed8                    (US elh9ie)
  x-o-bu        WALMART-CA                (US WALMART-US)
  platform-ver  intlc-1.165.0-7087ab4e…   (US usweb-1.307.0-…)
  accept-lang   en-CA                     (US en-US)
  pages         /en/account/<stage>       (US /account/<stage>)

Every value is env-overridable so this file never has to be edited again if
Walmart bumps a version. US instances are untouched — this only runs here.
"""
import io
import re

CA = {
    "IDP_URL": "https://identity.walmart.com/orchestra/graphql",
    "TENANT": "qxjed8",
    "PLATFORM_VERSION": "intlc-1.165.0-7087ab4e56c2f31d82ee4fc3082977c1a42af00d-9081602",
    "CLIENT_ID": "ebc4bf34-398f-4ee7-8e0c-91e8ea508158",
    "CALLBACK": "https://www.walmart.ca/account/verifyToken",
    "BU": "WALMART-CA",
    "LANG": "en-CA",
}

edits = []


def patch(path, subs):
    s = io.open(path, encoding="utf-8").read()
    n = 0
    for pat, rep in subs:
        s2, c = re.subn(pat, rep, s)
        if c:
            s = s2
            n += c
    io.open(path, "w", encoding="utf-8", newline="\n").write(s)
    edits.append(f"{path}: {n} replacements")


common = [
    (r'"https://identity\.walmart\.com/orchestra/idp/graphql"',
     f'os.environ.get("WV_IDP_URL") or "{CA["IDP_URL"]}"'),
    (r'^(PLATFORM_VERSION = )"[^"]*"',
     lambda m: f'{m.group(1)}os.environ.get("WV_PLATFORM_VERSION") or "{CA["PLATFORM_VERSION"]}"'),
    (r'\["accept-language", "en-US"\]',
     f'["accept-language", os.environ.get("WV_ACCEPT_LANG") or "{CA["LANG"]}"]'),
    (r'\["x-o-bu", "WALMART-US"\]',
     f'["x-o-bu", os.environ.get("WV_O_BU") or "{CA["BU"]}"]'),
]

patch("walmart.py", common + [
    (r'^(TENANT = )"[^"]*"',
     lambda m: f'{m.group(1)}os.environ.get("WV_TENANT") or "{CA["TENANT"]}"'),
])

patch("careers_signup.py", common + [
    (r'^(CAREERS_TENANT = )"[^"]*"',
     lambda m: f'{m.group(1)}os.environ.get("WV_TENANT") or "{CA["TENANT"]}"'),
    (r'^(CAREERS_CLIENT_ID = )"[^"]*"',
     lambda m: f'{m.group(1)}os.environ.get("WV_CLIENT_ID") or "{CA["CLIENT_ID"]}"'),
    (r'^(CAREERS_CALLBACK = )"[^"]*"',
     lambda m: f'{m.group(1)}os.environ.get("WV_CALLBACK") or "{CA["CALLBACK"]}"'),
])

patch("config.py", [
    (r'^(WM_CLIENT_ID = )"[^"]*"',
     lambda m: f'{m.group(1)}os.environ.get("WV_CLIENT_ID") or "{CA["CLIENT_ID"]}"'),
    (r'^(WM_CALLBACK = )"[^"]*"',
     lambda m: f'{m.group(1)}os.environ.get("WV_CALLBACK") or "{CA["CALLBACK"]}"'),
])

# CA pages live under /en/account/<stage>, not /account/<stage>
s = io.open("smsgen.py", encoding="utf-8").read()
s2, c = re.subn(r'f"\{IDENTITY\}/account/\{stage\}"',
                'f"{IDENTITY}" + (os.environ.get("WV_ACCOUNT_PATH") or "/en/account/") + stage',
                s)
if c:
    io.open("smsgen.py", "w", encoding="utf-8", newline="\n").write(s2)
edits.append(f"smsgen.py page path: {c}")

for e in edits:
    print(" ", e)
print("\nverify:")
for f in ("walmart.py", "careers_signup.py", "config.py"):
    t = io.open(f, encoding="utf-8").read()
    print(f"  {f}: idp_graphql={'orchestra/graphql' in t and 'idp/graphql' not in t}"
          f" qxjed8={'qxjed8' in t} WALMART-CA={'WALMART-CA' in t} intlc={'intlc-1.165' in t}")
