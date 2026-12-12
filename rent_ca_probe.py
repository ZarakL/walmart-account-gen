"""Rent ONE Canada number from Hero and poll it for ~18 min so a manual
walmart.ca OTP test can be checked by hand. Prints the number immediately,
then prints the code the instant Hero surfaces it. Cancels/refunds on exit."""
import sys, os, time
sys.path.insert(0, os.getcwd())
import hero

CA = 36
CAP = 0.15          # respect the hard price cap
POLL_SECS = 5
WINDOW_SECS = 18 * 60

def main():
    print("[probe] renting one Canada number (cap $%.2f)..." % CAP, flush=True)
    d = hero.get_number(service="wr", country=CA, max_price=CAP)
    if not (isinstance(d, dict) and d.get("success")):
        print("[probe] RENT FAILED:", d, flush=True)
        return
    phone = d["PhoneNumber"]
    cc = d.get("country_code"); iso = d.get("iso_country")
    print("", flush=True)
    print("================ GIVE THIS TO THE USER ================", flush=True)
    print("  National : %s" % phone, flush=True)
    print("  E.164    : +%s%s" % (cc, phone), flush=True)
    print("  Country  : %s (+%s)  cost=$%s" % (iso, cc, d.get("cost")), flush=True)
    print("=======================================================", flush=True)
    print("[probe] polling every %ss for up to %smin ... trigger the OTP now."
          % (POLL_SECS, WINDOW_SECS // 60), flush=True)
    t0 = time.time()
    last = None
    try:
        while time.time() - t0 < WINDOW_SECS:
            st, c = hero.sms_code(phone)
            status = c.get("status") if isinstance(c, dict) else c
            code = c.get("code") if isinstance(c, dict) else None
            if code and str(code).strip():
                print("\n*** CODE RECEIVED after %.0fs: %s ***" % (time.time() - t0, code), flush=True)
                hero.finish(phone)   # close it out (code was good)
                return
            if status != last:
                print("  [%.0fs] hero status: %s" % (time.time() - t0, status), flush=True)
                last = status
            time.sleep(POLL_SECS)
        print("\n[probe] NO CODE after %smin -- cancelling/refunding." % (WINDOW_SECS // 60), flush=True)
    finally:
        try:
            r = hero.cancel_sms(phone)
            print("[probe] cancel ->", r, flush=True)
        except Exception as e:
            print("[probe] cancel err:", e, flush=True)
        print("[probe] hero balance:", hero.balance(), flush=True)

if __name__ == "__main__":
    main()
