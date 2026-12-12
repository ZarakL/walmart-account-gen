"""probe_real_email.py <email> : run ONE smsless SignUp(1) for a real email via
whatever WV_INITIATE_URL / WV_RESIDENCY are set, print the verdict, stop before
creating (2s OTP timeout)."""
import sys, os
sys.path.insert(0, os.getcwd())
import careers_signup

email = sys.argv[1]
print(f"=== {email} | INIT={os.environ.get('WV_INITIATE_URL','(default)')[:60]} | RESID={os.environ.get('WV_RESIDENCY','US')} ===", flush=True)
try:
    sess, proxy = careers_signup._bootstrap_with_retry()
    fn, ln = careers_signup.random_name()
    res = careers_signup._do_signup_flow(sess, proxy, email, careers_signup.random_password(), fn, ln, 2, 1, imap_pool=None)
    print("RESULT:", str(res)[:200], flush=True)
except careers_signup.SignupError as e:
    print("SignupError code=%r :: %s" % (getattr(e, "code", None), str(e)[:220]), flush=True)
except Exception as e:
    print("EXC %s: %s" % (type(e).__name__, str(e)[:220]), flush=True)
