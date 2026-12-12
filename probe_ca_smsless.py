"""Does the CA consumer flow accept a SignUp with NO phone (smsless)?

Two reasons this matters:
  1. The ask is smsless -- email OTP only, no number rented.
  2. The phone-inline attempts all returned CREATE_ACCOUNT_FAILED while we were
     attaching UK/Colombia numbers to a Canadian account, which is a plausible
     cause on its own.

Verdict is read straight off the response:
  generateOtpResult.otpOperation contains EMAIL -> smsless CA works
  errors[].code PHONE_REQUIRED                  -> CA needs a phone like US did
  anything else                                 -> print it verbatim
"""
import json
import sys
import traceback

import careers_signup
import config
import pkce
import smsgen
import walmart

N = int(sys.argv[1]) if len(sys.argv) > 1 else 3


def one(i):
    sess = None
    try:
        sess, proxy = careers_signup._bootstrap_with_retry()
        verifier, challenge = pkce.new_pkce()
        sess.jar.set("walmart-identity-web-code-verifier", verifier)
        sso_fn = lambda: walmart.sso(challenge)
        smsgen._warmup(sess, proxy, challenge)

        email = f"caprobe{i}{walmart._rand(8)}@outlook.com"
        password = careers_signup.random_password()
        first, last = careers_signup.random_name()

        gl = {"input": {"loginId": email, "loginIdType": "EMAIL",
                        "ssoOptions": sso_fn()}}
        careers_signup._with_px_retry(sess, proxy, lambda: smsgen._idp(
            sess, "GetLoginOptions", "query GetLoginOptions",
            walmart.Q_GET_LOGIN_OPTIONS, gl), max_retries=6)
        smsgen._signup_page_aux(sess, proxy, challenge)

        # NO phone fields at all
        inp = {"loginId": email, "loginIdType": "EMAIL", "password": password,
               "firstName": first, "lastName": last, "rememberMe": True,
               "marketingEmailsAccepted": False,
               "residencyRegion": {"residencyCountryCode": smsgen._RESIDENCY,
                                   "residencyRegionCode": smsgen._RESIDENCY},
               "ssoOptions": sso_fn()}
        su = smsgen._signup(sess, proxy, {"input": inp},
                            page_url=smsgen._page_url("signup", challenge))

        errs = su.get("errors") or []
        otp = su.get("generateOtpResult") or {}
        op = otp.get("otpOperation")
        code = errs[0].get("code") if errs else None
        if op and "EMAIL" in str(op):
            verdict = "*** SMSLESS CA WORKS (email OTP issued) ***"
        elif op:
            verdict = f"otp issued, factor={op}"
        else:
            verdict = f"rejected code={code}"
        print(f"[{i}] {verdict}")
        print(f"    op={op!r} receipt={otp.get('receiptId')!r}")
        if errs:
            print(f"    errors={json.dumps(errs)[:300]}")
        return op, code
    except Exception:
        print(f"[{i}] EXC")
        traceback.print_exc()
        return None, "EXC"
    finally:
        if sess is not None:
            try:
                smsgen._free(sess)
            except Exception:
                pass


if __name__ == "__main__":
    res = [one(i) for i in range(N)]
    ops = [o for o, _ in res if o]
    print("\n==== SUMMARY ====")
    print(f"{len(ops)}/{N} issued an OTP; factors={set(ops) or '-'}")
    print(f"codes={[c for _, c in res if c]}")
