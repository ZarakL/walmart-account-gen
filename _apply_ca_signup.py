"""Match the CA SignUp payload to the one that actually works.

Ground truth, lifted verbatim from `www.walmart.ca (1).har` -- a real CA signup
whose response was errors:[] + OTP_UNREGISTERED_USER_EMAIL_VERIFY:

  {"loginId","loginIdType":"EMAIL","password","firstName","lastName",
   "rememberMe":true,"marketingEmailsAccepted":false,
   "ssoOptions":{"wasConsentCaptured":true,
     "callbackUrl":"https://advertising.walmart.com/ca/signin/walmart/verifyToken",
     "clientId":"0b0aa478-7a54-45a7-b166-6065a0a66c56",
     "scope":"openid email offline_access",
     "state":"<uuid>","challenge":"<pkce>"}}

Four differences from what we were sending, each of which broke it:
  * NO phone fields          -> CA is genuinely SMSLESS on this client
  * NO residencyRegion       -> sending it returned CREATE_ACCOUNT_FAILED
  * ADVERTISING client id    -> the consumer client returned PHONE_REQUIRED
  * state is a UUID          -> US used "/"
"""
import io
import re

CA_CLIENT = "0b0aa478-7a54-45a7-b166-6065a0a66c56"
CA_CALLBACK = "https://advertising.walmart.com/ca/signin/walmart/verifyToken"

# ---- config: client + callback -------------------------------------------
s = io.open("config.py", encoding="utf-8").read()
s = re.sub(r'^WM_CLIENT_ID = .*$',
           f'WM_CLIENT_ID = os.environ.get("WV_CLIENT_ID") or "{CA_CLIENT}"', s, flags=re.M)
s = re.sub(r'^WM_CALLBACK = .*$',
           f'WM_CALLBACK = os.environ.get("WV_CALLBACK") or "{CA_CALLBACK}"', s, flags=re.M)
# CA state is a per-session UUID, not "/"
if "WM_STATE_IS_UUID" not in s:
    s = re.sub(r'^WM_STATE = .*$',
               'WM_STATE = os.environ.get("WV_STATE") or "/"\n'
               '# CA sends a fresh UUID as state; US sent "/". See _apply_ca_signup.py\n'
               'WM_STATE_IS_UUID = (os.environ.get("WV_STATE_UUID") or "1") == "1"', s, flags=re.M)
io.open("config.py", "w", encoding="utf-8", newline="\n").write(s)
print("  config.py: client/callback/state set")

# ---- careers_signup: same client for the careers constants ----------------
c = io.open("careers_signup.py", encoding="utf-8").read()
c = re.sub(r'^CAREERS_CLIENT_ID = .*$',
           f'CAREERS_CLIENT_ID = os.environ.get("WV_CLIENT_ID") or "{CA_CLIENT}"', c, flags=re.M)
c = re.sub(r'^CAREERS_CALLBACK = .*$',
           f'CAREERS_CALLBACK = os.environ.get("WV_CALLBACK") or "{CA_CALLBACK}"', c, flags=re.M)
io.open("careers_signup.py", "w", encoding="utf-8", newline="\n").write(c)
print("  careers_signup.py: client/callback set")

# ---- smsgen: drop residencyRegion + phone, add wasConsentCaptured ---------
g = io.open("smsgen.py", encoding="utf-8").read()

# 1. residencyRegion must not be sent at all on CA
g = g.replace(
    '           "residencyRegion": {"residencyCountryCode": _RESIDENCY, "residencyRegionCode": _RESIDENCY},\n',
    '')
print("  smsgen.py: residencyRegion removed" if '"residencyRegion"' not in g.split("def _signup_input")[1][:900] else "  smsgen.py: residencyRegion STILL PRESENT")

# 2. smsless: omit phone fields unless a phone is actually supplied
g = g.replace(
    '           "marketingEmailsAccepted": False, "phoneNumber": phone,\n'
    '           "nonProfilePhoneNumber": {"number": phone, "countryCode": dial, "isoCountryCode": iso},\n',
    '           "marketingEmailsAccepted": False,\n')
g = g.replace(
    '           "ssoOptions": sso_fn()}\n',
    '           "ssoOptions": sso_fn()}\n'
    '    # CA is SMSLESS on this client: the real capture sends NO phone fields.\n'
    '    # Only include them when a number was actually rented (US path).\n'
    '    if phone and (os.environ.get("WV_SMSLESS") or "1") != "1":\n'
    '        inp["phoneNumber"] = phone\n'
    '        inp["nonProfilePhoneNumber"] = {"number": phone, "countryCode": dial,\n'
    '                                        "isoCountryCode": iso}\n',
    1)
io.open("smsgen.py", "w", encoding="utf-8", newline="\n").write(g)
print("  smsgen.py: phone fields gated behind WV_SMSLESS!=1")

# ---- walmart.sso: wasConsentCaptured true + UUID state --------------------
w = io.open("walmart.py", encoding="utf-8").read()
m = re.search(r"def sso\(.*?\n(?:.*?\n)*?    return \{[^}]*\}", w)
print("\n  walmart.sso() current shape:")
print("   ", (m.group(0)[:400] if m else "(sso not found -- inspect manually)"))
