"""Client for the oh-my-otp.com SMS rental API (per api.md)."""
import json
import urllib.request
import urllib.error

import config

BASE = "https://dev.oh-my-otp.com"
API_KEY = config.load_api_key()


def _req(method, path, body=None, timeout=30):
    url = BASE + path
    data = json.dumps(body).encode() if body is not None else b""
    req = urllib.request.Request(url, data=data if method == "POST" else None, method=method,
                                 headers={"x-api-key": API_KEY, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode("utf-8", "replace"))
    except urllib.error.HTTPError as e:
        body_txt = e.read().decode("utf-8", "replace")
        try:
            return e.code, json.loads(body_txt)
        except Exception:
            return e.code, {"raw": body_txt}


def balance():
    return _req("POST", "/balance")


def sms_services():
    return _req("GET", "/smsservices")


def get_number(service):
    return _req("POST", "/getnumber", {"service": service})


def sms_code(phone_number):
    return _req("POST", "/smscode", {"phone_number": phone_number})


def cancel_sms(phone_number):
    return _req("POST", "/cancelsms", {"phone_number": phone_number})


if __name__ == "__main__":
    st, b = balance()
    print("balance:", st, b)
    st2, svcs = sms_services()
    print("services:", st2)
    if st2 == 200:
        walmart_ones = [s for s in svcs.get("services", []) if "walmart" in s.get("service", "").lower()]
        print("walmart-related services:", json.dumps(walmart_ones, indent=2))
