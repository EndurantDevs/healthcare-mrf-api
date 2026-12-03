# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross and Blue Shield of Louisiana public FHIR transport helpers."""

from __future__ import annotations

from typing import Any

API_BASE = "https://gateway.api.lablue.com/ProviderDirectory"
SOURCE_ID = "pdfhir_298c025806d67f633c4b3ff8"
DOC_URL = "https://www.lablue.com/footer/third-party-apps"
RESOURCES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
PAGE_COUNT = 1000
REQUEST_TIMEOUT_SECONDS = 60
BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Blue Cross and Blue Shield of Louisiana Provider Directory base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def request_headers() -> dict[str, str]:
    """Return gateway-accepted browser headers for anonymous Louisiana Blue FHIR fetches."""
    return {"User-Agent": BROWSER_USER_AGENT}


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch anonymous FHIR JSON with browser User-Agent headers accepted by the gateway."""
    extra_headers = request_headers()
    pinned_session = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.get()
    active_session = (
        pinned_session
        if pinned_session is not None and not pinned_session.closed
        else directory._SOURCE_HTTP_SESSION.get()
    )
    if active_session is not None and not active_session.closed:
        return await directory._fetch_json_with_source_session(
            active_session,
            url,
            timeout=timeout,
            allow_redirects=True,
            extra_headers=extra_headers,
            allow_gzip=True,
        )
    return await directory._fetch_json_with_options(
        url,
        timeout=timeout,
        extra_headers=extra_headers,
        allow_gzip=True,
    )
