from __future__ import annotations

import base64
import hashlib
import hmac


def sign(secret: str, body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("ascii")


def verify(secret: str, body: bytes, signature: str | None) -> bool:
    if signature is None:
        return False
    # compare_digest on bytes accepts any header text, and it takes the same time whatever
    # the mismatch, so the signature cannot be guessed byte by byte.
    return hmac.compare_digest(sign(secret, body).encode("utf-8"), signature.encode("utf-8"))
