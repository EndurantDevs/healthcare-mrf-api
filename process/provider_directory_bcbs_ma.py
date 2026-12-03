# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross Blue Shield of Massachusetts public FHIR transport and cursor helpers."""

from __future__ import annotations

import asyncio
from collections.abc import Collection
from typing import Any
from urllib.parse import parse_qsl, urlsplit, urlunsplit

API_BASE = "https://openapi.bluecrossma.com/fhir/v1/provider"
PAGINATION_HOST = "myfindadoctor.bluecrossma.com"
SOURCE_ID = "pdfhir_ee449e5f2b35611be2110004"
DOC_URL = "https://developer.bluecrossma.com/interops-fhir"
RESOURCES = (
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
PAGE_COUNT = 50
REQUEST_TIMEOUT_SECONDS = 60
PROXY_424_COOLDOWN_SECONDS = 20.0
DIRECT_424_RETRY_DELAYS = (1.0, 2.0, 4.0)


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Blue Cross Blue Shield of Massachusetts public FHIR base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def is_retryable_status(directory: Any, source_record: dict[str, Any], status_code: int | None) -> bool:
    """Treat gateway HTTP 424 burst rejections as transient only for Blue Cross MA."""
    return status_code == 424 and is_source(directory, source_record)


def resolved_next_url(current_url: str, next_url: str, resource_types: Collection[str] = RESOURCES) -> str:
    """Rewrite Blue Cross MA pagination-host cursorMark links onto the canonical public base."""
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
        and not parsed_next.fragment
        and resource_type in resource_types
        and len(cursor_values) == 1
        and bool(cursor_values[0])
    )
    if is_valid_cursor:
        next_netloc = parsed_next.netloc.lower()
        if next_netloc == canonical_base.netloc.lower() and parsed_next.path == parsed_current.path:
            return next_url
        if next_netloc == PAGINATION_HOST and parsed_next.path == f"/fhir/{resource_type}":
            return urlunsplit(
                (canonical_base.scheme, canonical_base.netloc, parsed_current.path, parsed_next.query, "")
            )
    raise ValueError("untrusted_bcbs_ma_pagination_link")


async def _fetch_once(
    directory: Any,
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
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
            allow_gzip=True,
        )
    return await directory._fetch_json(url, timeout=timeout)


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch gzipped anonymous JSON with bounded direct retry on gateway HTTP 424."""
    total_elapsed_ms = 0
    fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int] = (None, None, "request_not_attempted", 0)
    for attempt in range(len(DIRECT_424_RETRY_DELAYS) + 1):
        fetch_result = await _fetch_once(directory, url, timeout=timeout)
        status_code, _payload, fetch_error, elapsed_ms = fetch_result
        total_elapsed_ms += elapsed_ms
        if not (fetch_error is None and is_retryable_status(directory, source_record, status_code)) or attempt >= len(
            DIRECT_424_RETRY_DELAYS
        ):
            return directory._source_fetch_result_with_elapsed(fetch_result, total_elapsed_ms)
        await asyncio.sleep(DIRECT_424_RETRY_DELAYS[attempt])
    return directory._source_fetch_result_with_elapsed(fetch_result, total_elapsed_ms)
