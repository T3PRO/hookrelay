"""Signatures in the format of standardwebhooks.com, so receivers can use existing libraries.

The signature covers the id, the time and the exact bytes of the body. The time stops an attacker
from sending a recorded message again next week.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import secrets
import time
from collections.abc import Mapping, Sequence

PREFIX = "whsec_"
TOLERANCE = 300


class BadSignature(ValueError):
    """Do not trust this message."""


def new_secret() -> str:
    return PREFIX + base64.b64encode(secrets.token_bytes(32)).decode()


def _signature(secret: str, id: str, timestamp: str, body: bytes) -> str:
    key = base64.b64decode(secret.removeprefix(PREFIX))
    message = f"{id}.{timestamp}.".encode() + body
    return base64.b64encode(hmac.new(key, message, hashlib.sha256).digest()).decode()


def sign(secrets: Sequence[str], id: str, body: bytes, now: float | None = None) -> dict[str, str]:
    """The headers to send. With two secrets there are two signatures, so a secret can be replaced
    without losing a message."""
    timestamp = str(int(time.time() if now is None else now))
    return {
        "webhook-id": id,
        "webhook-timestamp": timestamp,
        "webhook-signature": " ".join(f"v1,{_signature(s, id, timestamp, body)}" for s in secrets),
    }


def verify(
    secrets: str | Sequence[str],
    headers: Mapping[str, str],
    body: bytes,
    now: float | None = None,
) -> str:
    """Check a message that you received. Returns its id: remember it, and skip it next time."""
    given = {name.lower(): value for name, value in headers.items()}
    try:
        id, timestamp = given["webhook-id"], given["webhook-timestamp"]
        signatures = given["webhook-signature"].split()
        age = (time.time() if now is None else now) - int(timestamp)
    except (KeyError, ValueError) as error:
        raise BadSignature("a header is missing or damaged") from error
    if abs(age) > TOLERANCE:
        raise BadSignature("the message is too old, or the clock is wrong")
    try:
        wanted = [
            _signature(secret, id, timestamp, body).encode()
            for secret in ([secrets] if isinstance(secrets, str) else secrets)
        ]
    except binascii.Error as error:
        raise ValueError("the secret is not valid") from error
    for signature in signatures:
        version, _, value = signature.partition(",")
        # compare_digest takes the same time for every wrong guess.
        if version == "v1" and any(hmac.compare_digest(value.encode(), w) for w in wanted):
            return id
    raise BadSignature("no signature fits")
