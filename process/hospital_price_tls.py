# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Verified TLS contexts for hospital price transparency downloads."""

from __future__ import annotations

import hashlib
import os
import re
import ssl
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlsplit

GODADDY_R1_G2_CROSS_CERT_SHA256 = "7BCB0F2F2D1031A6AF8D61BAA835D2835A3B8BCC26D94A3B048B1655FB81298C"
GODADDY_G2_INTERMEDIATE_SHA256 = "973A41276FFD01E027A2AAD49E34C37846D3E976FF6A620B6712E33832041AA6"
SECTIGO_OV_R36_INTERMEDIATE_SHA256 = "6542D176BED50F193C0CE297AE44ECD8A0A86BEC2EDE682769344059B4E78530"
GODADDY_R1_HOSTS_ENV = "HLTHPRT_HOSPITAL_GODADDY_R1_HOSTS"
DEFAULT_GODADDY_R1_HOSTS = frozenset({"apps.para-hcfs.com"})
_CERTS_DIR = Path(__file__).resolve().parent / "certs"
_CROSS_CERT_PATH = _CERTS_DIR / "godaddy_tls_root_r1_cross_g2.pem"
_BRIDGE_CERT_SPECS = (
    (_CROSS_CERT_PATH, GODADDY_R1_G2_CROSS_CERT_SHA256, "GoDaddy R1-to-G2 cross-certificate"),
    (
        _CERTS_DIR / "godaddy_secure_ca_g2.pem",
        GODADDY_G2_INTERMEDIATE_SHA256,
        "GoDaddy Secure CA G2 intermediate",
    ),
    (
        _CERTS_DIR / "sectigo_public_server_ov_r36.pem",
        SECTIGO_OV_R36_INTERMEDIATE_SHA256,
        "Sectigo Public Server OV R36 intermediate",
    ),
)
_MISSING_ISSUER_VERIFY_CODES = frozenset({19, 20, 21})


def _configured_godaddy_r1_hosts() -> frozenset[str]:
    raw_value = os.getenv(GODADDY_R1_HOSTS_ENV)
    if raw_value is None:
        return DEFAULT_GODADDY_R1_HOSTS
    return frozenset(host.strip().lower() for host in re.split(r"[, ]+", raw_value) if host.strip())


def _verified_bridge_cert_pems() -> str:
    verified_pems: list[str] = []
    for cert_path, expected_sha256, label in _BRIDGE_CERT_SPECS:
        pem = cert_path.read_text(encoding="ascii")
        der = ssl.PEM_cert_to_DER_cert(pem)
        actual_sha256 = hashlib.sha256(der).hexdigest().upper()
        if actual_sha256 != expected_sha256:
            raise RuntimeError(f"bundled {label} digest mismatch")
        verified_pems.append(pem)
    return "\n".join(verified_pems)


@lru_cache(maxsize=1)
def hospital_default_ssl_context() -> ssl.SSLContext:
    """Return the cached standard TLS verification context for hospital hosts."""

    return ssl.create_default_context()


@lru_cache(maxsize=1)
def hospital_godaddy_r1_ssl_context() -> ssl.SSLContext:
    """Return a strict context with SHA-256-pinned public CA intermediate bridges."""

    pem_bundle = _verified_bridge_cert_pems()
    context = ssl.create_default_context()
    # Disable partial-chain trust so bundled intermediates cannot anchor trust on their own.
    context.verify_flags &= ~ssl.VERIFY_X509_PARTIAL_CHAIN
    context.load_verify_locations(cadata=pem_bundle)
    return context


def hospital_ssl_context_for_url(url: str) -> ssl.SSLContext:
    """Select the verified TLS context for one hospital HTTPS hop."""

    parsed = urlsplit(str(url or "").strip())
    hostname = (parsed.hostname or "").lower()
    if parsed.scheme == "https" and hostname in _configured_godaddy_r1_hosts():
        return hospital_godaddy_r1_ssl_context()
    return hospital_default_ssl_context()


def _ssl_verification_error(exc: BaseException) -> ssl.SSLCertVerificationError | None:
    pending_errors: list[BaseException | None] = [exc]
    seen_ids: set[int] = set()
    while pending_errors:
        current = pending_errors.pop()
        if current is None or id(current) in seen_ids:
            continue
        seen_ids.add(id(current))
        if isinstance(current, ssl.SSLCertVerificationError) and hasattr(current, "verify_code"):
            return current
        pending_errors.extend(
            (
                getattr(current, "certificate_error", None),
                getattr(current, "os_error", None),
                current.__cause__,
                current.__context__,
            )
        )
    return None


def is_missing_issuer_tls_error(exc: BaseException) -> bool:
    """Return True when TLS verification failed solely due to an untrusted/missing issuer."""

    ssl_error = _ssl_verification_error(exc)
    return bool(ssl_error is not None and ssl_error.verify_code in _MISSING_ISSUER_VERIFY_CODES)


def fallback_ssl_context_for_tls_error(
    url: str,
    current_ssl: ssl.SSLContext | bool | None,
    exc: BaseException,
) -> ssl.SSLContext | None:
    """Return the strict GoDaddy R1-to-G2 context once for an unrecognized R1 issuer chain."""

    if urlsplit(str(url or "").strip()).scheme != "https":
        return None
    if not is_missing_issuer_tls_error(exc):
        return None
    godaddy_context = hospital_godaddy_r1_ssl_context()
    if current_ssl is godaddy_context:
        return None
    return godaddy_context
