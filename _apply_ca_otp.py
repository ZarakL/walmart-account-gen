"""CA verification emails put the code in the BODY, not the subject.

US:  Subject "Your verification code is 805147"   -> regex on subject works
CA:  Subject "Here's your verification code"      -> NO digits in subject
     From    noreply@walmart.com  (US used help@walmart.com)
     Code    in the body only

So the AYCD mailElement has to target the body. Left env-overridable
(WV_OTP_TARGET) so a US instance can still use the subject.
"""
import io
import re

p = "aycd_inbox.py"
s = io.open(p, encoding="utf-8").read()

old_el = re.search(r"_MAIL_ELEMENTS = \[.*?\]\n", s, re.S)
print("before:", old_el.group(0).strip() if old_el else "(not found)")

new_el = (
    '_OTP_TARGET = os.environ.get("WV_OTP_TARGET") or "body"\n'
    '# CA mail carries the code in the BODY; US carried it in the subject.\n'
    '_MAIL_ELEMENTS = [\n'
    '    {"name": "otpCode", "target": _OTP_TARGET, "regex": r"\\b\\d{6}\\b"},\n'
    ']\n'
)
s = re.sub(r"_MAIL_ELEMENTS = \[.*?\]\n", new_el, s, count=1, flags=re.S)

# subject filter must still match "Here's your verification code"
s = s.replace(
    '{"target": "subject", "comparator": "includes", "value": "verification code"}',
    '{"target": "subject", "comparator": "includes", '
    '"value": os.environ.get("WV_OTP_SUBJECT") or "verification code"}')

io.open(p, "w", encoding="utf-8", newline="\n").write(s)

import importlib
import sys
sys.path.insert(0, ".")
import aycd_inbox
importlib.reload(aycd_inbox)
print("after :", aycd_inbox._MAIL_ELEMENTS)
print("filters:", aycd_inbox._MAIL_FILTERS)
