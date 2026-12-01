from __future__ import annotations

import hashlib
import re
import uuid

_REQUEST_ID_RE = re.compile(r"[A-Za-z0-9._-]{1,64}")
_IDEMPOTENCY_KEY_RE = re.compile(r"[A-Za-z0-9._:-]{1,128}")
_URL_CREDENTIALS_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://[^/:@\s]+):([^@\s]+)@")


def sanitize_request_id(raw_value: str | None) -> str:
    """Keep valid correlation IDs or mint a fresh UUIDv4."""
    if raw_value is not None and _REQUEST_ID_RE.fullmatch(raw_value):
        return raw_value
    return str(uuid.uuid4())


def is_valid_idempotency_key(value: str) -> bool:
    return _IDEMPOTENCY_KEY_RE.fullmatch(value) is not None


def contains_control_chars(value: str) -> bool:
    return any(ord(ch) < 32 or ord(ch) == 127 for ch in value)


def redact_url_credentials(text: str) -> str:
    """Mask user:password pairs inside connection URLs before logging."""
    return _URL_CREDENTIALS_RE.sub(r"\1:***@", text)


def advisory_lock_id(namespace: str, key: str) -> int:
    """Hash (namespace, key) to a signed 64-bit key for pg_advisory_xact_lock."""
    digest = hashlib.sha256(f"{namespace}:{key}".encode()).digest()
    return int.from_bytes(digest[:8], byteorder="big", signed=True)
