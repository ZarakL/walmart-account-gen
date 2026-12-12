"""PKCE (S256) generation — self-contained, no browser required.

Confirmed against the HAR: base64url(sha256(verifier)) == challenge seen in ssoOptions,
and verifier is echoed back via the walmart-identity-web-code-verifier cookie at
the verifyToken exchange.
"""
import os
import hashlib
import base64


def _b64url(b):
    return base64.urlsafe_b64encode(b).decode("ascii").rstrip("=")


def new_pkce():
    """Return (verifier, challenge). verifier -> cookie; challenge -> ssoOptions."""
    verifier = _b64url(os.urandom(32))          # 43-char base64url
    challenge = _b64url(hashlib.sha256(verifier.encode("ascii")).digest())
    return verifier, challenge


if __name__ == "__main__":
    # self-check against the captured pair
    seen_v = "5r0uCqgb6qoy6BX_wZzytDaFZMyq0dZEBRPXegYZlFk"
    seen_c = "ILmLgykzQqtnrCNTYFRHsqf8JV5KxfaFqQShyFP1lRw"
    calc = _b64url(hashlib.sha256(seen_v.encode()).digest())
    print("HAR pair match:", calc == seen_c)
    v, c = new_pkce()
    print("fresh verifier :", v, "(len", len(v), ")")
    print("fresh challenge:", c)
