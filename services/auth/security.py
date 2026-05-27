"""Password hashing + JWT creation/verification.

Per the design doc we use passlib (bcrypt) for hashes and python-jose for
JWTs. Secret and expiry are env-configurable; do NOT ship a default secret
to production — the fallback here is explicitly for local dev.
"""
import os
from datetime import datetime, timedelta, timezone
from typing import List

from jose import JWTError, jwt
from passlib.context import CryptContext


JWT_SECRET = os.environ.get("AUTH_JWT_SECRET", "dev-secret-change-me")
JWT_ALGORITHM = os.environ.get("AUTH_JWT_ALG", "HS256")
JWT_EXPIRE_MINUTES = int(os.environ.get("AUTH_JWT_EXPIRE_MINUTES", "60"))

_pwd = CryptContext(schemes=["bcrypt"], deprecated="auto")


def hash_password(plain: str) -> str:
    return _pwd.hash(plain)


def verify_password(plain: str, hashed: str) -> bool:
    try:
        return _pwd.verify(plain, hashed)
    except Exception:
        # passlib can raise on malformed hashes; treat as "no match".
        return False


def create_access_token(
    subject: str, user_id: str, scopes: List[str] | None = None
) -> tuple[str, int]:
    """Return (token, expires_in_seconds).

    The token carries:
      - sub: username
      - uid: user UUID (so downstream services don't need to look it up)
      - scopes: coarse permission list
      - exp/iat: standard JWT claims
    """
    now = datetime.now(timezone.utc)
    expire = now + timedelta(minutes=JWT_EXPIRE_MINUTES)
    payload = {
        "sub": subject,
        "uid": user_id,
        "scopes": scopes or [],
        "iat": int(now.timestamp()),
        "exp": int(expire.timestamp()),
    }
    token = jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)
    return token, JWT_EXPIRE_MINUTES * 60


def decode_token(token: str) -> dict:
    """Raise JWTError on invalid/expired token. Caller is expected to turn
    that into a 401."""
    return jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])


__all__ = [
    "hash_password",
    "verify_password",
    "create_access_token",
    "decode_token",
    "JWTError",
]
