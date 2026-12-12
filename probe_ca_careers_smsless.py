"""Does the CA SERVER-ISSUED-PKCE flow (careers_signup: advertising.walmart.com
/ca auth-start, server state+code_challenge) still accept a SMSLESS SignUp
(email OTP, no phone)? This is how the 581 Generated.txt accounts were made --
distinct from the LOCAL-pkce path probe_ca_smsless.py tested.

Reads the verdict off SignUp(1): otpOperation contains EMAIL -> smsless works;
SignupError code PHONE_REQUIRED -> needs a phone; anything else -> verbatim.
Stops right after SignUp (2s OTP timeout), so no OTP/SMS spend."""
import sys, os
sys.path.insert(0, os.getcwd())
import careers_signup, walmart

N = int(sys.argv[1]) if len(sys.argv) > 1 else 2

def main():
    for i in range(N):
        email = f"caprobe{i}{walmart._rand(8)}@outlook.com"
        print(f"\n==== probe {i}: {email} ====", flush=True)
        try:
            sess, proxy = careers_signup._bootstrap_with_retry()
            fn, ln = careers_signup.random_name()
            res = careers_signup._do_signup_flow(
                sess, proxy, email, careers_signup.random_password(), fn, ln,
                2, 1, imap_pool=None)
            print(f"[{i}] SIGNUP PASSED -> smsless EMAIL-OTP path alive (then OTP step: {str(res)[:120]})", flush=True)
        except careers_signup.SignupError as e:
            print(f"[{i}] SignupError code={getattr(e,'code',None)!r} :: {str(e)[:200]}", flush=True)
        except Exception as e:
            print(f"[{i}] EXC {type(e).__name__}: {str(e)[:200]}", flush=True)

if __name__ == "__main__":
    main()
