"""Finish the CA conversion: the line-anchored constants.

The first pass used ^ without re.MULTILINE, so TENANT / PLATFORM_VERSION /
CLIENT_ID / CALLBACK never matched. Redo those with line-aware replacement.
"""
import io
import re

CA_TENANT = "qxjed8"
CA_PV = "intlc-1.165.0-7087ab4e56c2f31d82ee4fc3082977c1a42af00d-9081602"
CA_CLIENT = "ebc4bf34-398f-4ee7-8e0c-91e8ea508158"
CA_CALLBACK = "https://www.walmart.ca/account/verifyToken"

RULES = {
    "walmart.py": [
        (r'^TENANT = .*$', f'TENANT = os.environ.get("WV_TENANT") or "{CA_TENANT}"'),
        (r'^PLATFORM_VERSION = .*$', f'PLATFORM_VERSION = os.environ.get("WV_PLATFORM_VERSION") or "{CA_PV}"'),
    ],
    "careers_signup.py": [
        (r'^CAREERS_TENANT = .*$', f'CAREERS_TENANT = os.environ.get("WV_TENANT") or "{CA_TENANT}"'),
        (r'^PLATFORM_VERSION = .*$', f'PLATFORM_VERSION = os.environ.get("WV_PLATFORM_VERSION") or "{CA_PV}"'),
        (r'^CAREERS_CLIENT_ID = .*$', f'CAREERS_CLIENT_ID = os.environ.get("WV_CLIENT_ID") or "{CA_CLIENT}"'),
        (r'^CAREERS_CALLBACK = .*$', f'CAREERS_CALLBACK = os.environ.get("WV_CALLBACK") or "{CA_CALLBACK}"'),
    ],
    "config.py": [
        (r'^WM_CLIENT_ID = .*$', f'WM_CLIENT_ID = os.environ.get("WV_CLIENT_ID") or "{CA_CLIENT}"'),
        (r'^WM_CALLBACK = .*$', f'WM_CALLBACK = os.environ.get("WV_CALLBACK") or "{CA_CALLBACK}"'),
    ],
}

for path, rules in RULES.items():
    s = io.open(path, encoding="utf-8").read()
    total = 0
    for pat, rep in rules:
        s, c = re.subn(pat, rep, s, flags=re.M)
        total += c
    io.open(path, "w", encoding="utf-8", newline="\n").write(s)
    print(f"  {path}: {total} constants set")
