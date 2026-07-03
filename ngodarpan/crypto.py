"""AES-GCM helpers matching the NGO Darpan Angular client."""

from __future__ import annotations

import base64
import secrets

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

ENC_KEY = "B4m1Vd48d4c42c4dfdc0e19cg9e2GjDn"
SIGN_KEY = "H0k5Lz93a8t16q0gjex5m02ryjf1ToWu"


def gen_requid(length: int = 16) -> str:
    """16-char hex request id, same shape as the site's bn(16)."""
    return secrets.token_hex(length // 2)[:length]


def _aes_gcm_encrypt(plaintext: bytes, key: str, iv: bytes) -> bytes:
    return AESGCM(key.encode()).encrypt(iv, plaintext, None)


def _aes_gcm_decrypt(ciphertext: bytes, key: str, iv: bytes) -> bytes:
    return AESGCM(key.encode()).decrypt(iv, ciphertext, None)


def get_signature(sys_id: str, requid: str) -> str:
    """Build the `signature` header: base64(iv || AES-GCM(sysId###requid))."""
    iv = secrets.token_bytes(12)
    payload = f"{sys_id}###{requid}".encode()
    ct = _aes_gcm_encrypt(payload, SIGN_KEY, iv)
    return base64.b64encode(iv + ct).decode()


def decrypt_param(param_b64: str) -> str:
    """Decrypt AES-GCM field (captcha param, email, mobile, etc.)."""
    normalized = param_b64.replace("-", "+").replace("_", "/")
    pad = (-len(normalized)) % 4
    if pad:
        normalized += "=" * pad
    raw = base64.b64decode(normalized)
    iv, ct = raw[:12], raw[12:]
    return _aes_gcm_decrypt(ct, ENC_KEY, iv).decode()


def decrypt_field(value: str | None) -> str:
    """Decrypt an optional encrypted API field; return empty string if missing."""
    if not value or not value.strip():
        return ""
    try:
        return decrypt_param(value.strip())
    except Exception:
        return ""
