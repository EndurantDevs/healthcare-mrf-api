# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Blue Cross and Blue Shield of North Carolina public FHIR transport helpers."""

from __future__ import annotations

from typing import Any

API_BASE = "https://apiservices-ext.bcbsnc.com/fhir/prod/R4/providerdirectory"


def is_source(directory: Any, source_record: dict[str, Any]) -> bool:
    """Match only the canonical Blue Cross NC public Provider Directory base."""
    return (
        directory._canonical_base(source_record.get("canonical_api_base") or source_record.get("api_base")) == API_BASE
    )


def normalized_fetch_result(
    directory: Any,
    source_record: dict[str, Any],
    fetch_result: tuple[int | None, dict[str, Any] | None, str | None, int],
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Accept populated searchset HTTP 206 responses from the federated gateway."""
    status_code, response_payload, fetch_error, elapsed_ms = fetch_result
    if (
        status_code == 206
        and not fetch_error
        and is_source(directory, source_record)
        and isinstance(response_payload, dict)
        and response_payload.get("resourceType") == "Bundle"
        and response_payload.get("type") == "searchset"
        and bool(directory._bundle_entries(response_payload))
    ):
        return 200, response_payload, None, elapsed_ms
    return fetch_result


async def fetch_json(
    directory: Any,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
) -> tuple[int | None, dict[str, Any] | None, str | None, int]:
    """Fetch gzipped anonymous JSON and accept populated gateway HTTP 206 pages."""
    pinned_session = directory._SOURCE_HTTP_PINNED_ANONYMOUS_SESSION.get()
    active_session = (
        pinned_session
        if pinned_session is not None and not pinned_session.closed
        else directory._SOURCE_HTTP_SESSION.get()
    )
    if active_session is not None and not active_session.closed:
        fetch_result = await directory._fetch_json_with_source_session(
            active_session,
            url,
            timeout=timeout,
            allow_redirects=True,
            allow_gzip=True,
        )
    else:
        fetch_result = await directory._fetch_json(url, timeout=timeout)
    return normalized_fetch_result(directory, source_record, fetch_result)
