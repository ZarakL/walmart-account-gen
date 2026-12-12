"""Rent ONE Canada Walmart number from Tiger SMS and poll it ~18 min for a
manual walmart.ca OTP test. Prints the number immediately; prints the code the
instant Tiger surfaces it; cancels/refunds (or finishes) on exit."""
import sys, os, time, urllib.request, urllib.parse
sys.path.insert(0, os.getcwd())

KEY = open("tigerApiKey.txt").read().strip()
BASE = "https://api.tiger-sms.com/stubs/handler_api.php"
UA = "Mozilla/5.0"
POLL = 5
WINDOW = 18 * 60

def call(**p):
    p["api_key"] = KEY
    u = BASE + "?" + urllib.parse.urlencode(p)
    r = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": UA}), timeout=30)
    return r.read().decode().strip()

def main():
    print("[tiger] renting one Canada (wr) number...", flush=True)
    resp = call(action="getNumber", service="wr", country="36")
    print("[tiger] getNumber ->", resp, flush=True)
    if not resp.startswith("ACCESS_NUMBER"):
        print("[tiger] RENT FAILED (not fillable):", resp, flush=True)
        return
    _, act_id, phone = resp.split(":")
    nat = phone[1:] if phone.startswith("1") and len(phone) == 11 else phone
    print("", flush=True)
    print("================ GIVE THIS TO THE USER ================", flush=True)
    print("  National : %s" % nat, flush=True)
    print("  E.164    : +%s" % phone, flush=True)
    print("  (Tiger activation id %s)" % act_id, flush=True)
    print("=======================================================", flush=True)
    print("[tiger] polling every %ss up to %smin -- trigger the OTP now." % (POLL, WINDOW // 60), flush=True)
    t0 = time.time(); last = None
    try:
        while time.time() - t0 < WINDOW:
            s = call(action="getStatus", id=act_id)
            if s.startswith("STATUS_OK"):
                code = s.split(":", 1)[1].strip()
                print("\n*** CODE RECEIVED after %.0fs: %s ***" % (time.time() - t0, code), flush=True)
                call(action="setStatus", id=act_id, status="6")  # finish (code good)
                return
            if s != last:
                print("  [%.0fs] tiger status: %s" % (time.time() - t0, s), flush=True)
                last = s
            time.sleep(POLL)
        print("\n[tiger] NO CODE after %smin -- cancelling/refunding." % (WINDOW // 60), flush=True)
    finally:
        try:
            print("[tiger] cancel ->", call(action="setStatus", id=act_id, status="8"), flush=True)
        except Exception as e:
            print("[tiger] cancel err:", e, flush=True)

if __name__ == "__main__":
    main()
