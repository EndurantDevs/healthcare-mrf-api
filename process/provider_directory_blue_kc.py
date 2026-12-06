# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross and Blue Shield of Kansas City (Blue KC) public FHIR transport helpers."""

from __future__ import annotations

from collections.abc import Collection
from typing import Any
from urllib.parse import parse_qsl, urlsplit

API_BASE = "https://bluekc.sapphirethreesixtyfive.com/fhir"
SOURCE_ID = "pdfhir_485830d0125840fbdc7af3ee"
DOC_URL = "https://www.bluekc.com/find-care/provider-directory/"
RESOURCES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
PAGE_COUNT = 50
REQUEST_TIMEOUT_SECONDS = 60
BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Blue KC public Plan-Net FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def request_headers() -> dict[str, str]:
    """Return gateway-accepted browser headers for anonymous Blue KC FHIR fetches."""
    return {"User-Agent": BROWSER_USER_AGENT}


def resolved_next_url(current_url: str, next_url: str, resource_types: Collection[str] = RESOURCES) -> str:
    """Validate same-collection HTTPS cursorMark continuation links on the canonical Blue KC base."""
    canonical_base = urlsplit(API_BASE)
    parsed_current = urlsplit(current_url)
    parsed_next = urlsplit(next_url)
    resource_prefix = f"{canonical_base.path.rstrip('/')}/"
    resource_type = (
        parsed_current.path.removeprefix(resource_prefix) if parsed_current.path.startswith(resource_prefix) else ""
    )
    cursor_values = [
        query_value
        for query_name, query_value in parse_qsl(parsed_next.query, keep_blank_values=True)
        if query_name == "cursorMark"
    ]
    is_valid_cursor = (
        parsed_next.scheme.lower() == "https"
        and parsed_next.netloc.lower() == canonical_base.netloc.lower()
        and parsed_next.path == parsed_current.path
        and not parsed_next.fragment
        and resource_type in resource_types
        and len(cursor_values) == 1
        and bool(cursor_values[0])
    )
    if is_valid_cursor:
        return next_url
    raise ValueError("untrusted_blue_kc_pagination_link")


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch gzipped anonymous FHIR JSON with browser User-Agent headers accepted by the gateway."""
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
