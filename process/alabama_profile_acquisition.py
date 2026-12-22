# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Bounded streaming ASP.NET CSV acquisition for the Alabama ALBME daily active roster."""

from __future__ import annotations

import asyncio
import csv
import hashlib
import io
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import aiohttp

from process.kentucky_profile_acquisition import _reject_symlinks
from process.massachusetts_profile_acquisition import write_new_json
from process.socrata_license_roster import (
    SocrataRosterConfig,
    is_html_document_bytes,
    read_bounded_response_bytes,
)

_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; HealthPortaPublicProfileImporter/1.0)"}
_TRANSIENT_HTTP_STATUSES = frozenset({408, 429})
_FETCH_MAX_ATTEMPTS = 3
_MAX_RETRY_DELAY_SECONDS = 30.0
MAX_FORM_HTML_BYTES = 2 * 1024 * 1024
SUBMIT_BUTTON_NAME = "ctl00$Content$btnSubmit"


class _TransientAlabamaFetchError(RuntimeError):
    """Signal a retryable HTTP failure during Alabama ALBME roster download."""

    def __init__(self, message: str, *, retry_after: str | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class _RosterFormParser(HTMLParser):
    """Extract hidden ASP.NET inputs scoped inside the roster form and verify submit control."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.hidden_fields_by_name: dict[str, str] = {}
        self.submit_value: str | None = None
        self.has_roster_form = False
        self._is_in_roster_form = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Capture hidden ASP.NET state fields and submit button inside the roster form."""
        lowered_tag = tag.lower()
        attrs_by_name = {key.lower(): (val or "") for key, val in attrs}
        if lowered_tag == "form":
            action = attrs_by_name.get("action", "").strip().lower()
            if not action or "roster.aspx" in action:
                self.has_roster_form = True
                self._is_in_roster_form = True
            return
        if lowered_tag != "input" or not self._is_in_roster_form:
            return
        input_name = attrs_by_name.get("name", "")
        input_type = attrs_by_name.get("type", "").lower()
        input_value = attrs_by_name.get("value", "")
        if not input_name:
            return
        if input_type == "hidden":
            self.hidden_fields_by_name[input_name] = input_value
        elif input_name == SUBMIT_BUTTON_NAME and input_type == "submit":
            self.submit_value = input_value or "Get Roster"

    def handle_endtag(self, tag: str) -> None:
        """Exit roster form scope when its closing form tag is reached."""
        if tag.lower() == "form" and self._is_in_roster_form:
            self._is_in_roster_form = False


def _decode_text_bytes(raw_bytes: bytes, *, error_prefix: str) -> str:
    """Decode UTF-8 (with BOM) or cp1252 text bytes after rejecting binary NUL bytes."""
    if b"\x00" in raw_bytes:
        raise ValueError(f"{error_prefix}_unrecognized_document")
    try:
        return raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return raw_bytes.decode("cp1252")


def _retry_delay_seconds(raw_retry_after: str | None, attempt: int) -> float:
    """Compute bounded retry delay honoring numeric or HTTP-date Retry-After headers."""
    floor_seconds = 0.5 * attempt
    if not raw_retry_after:
        return floor_seconds
    header_text = raw_retry_after.strip()
    if not header_text:
        return floor_seconds
    parsed_delay: float | None = None
    try:
        parsed_delay = float(header_text)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(header_text)
        except TypeError, ValueError:
            retry_at = None
        if retry_at is not None:
            if retry_at.tzinfo is None:
                retry_at = retry_at.replace(tzinfo=timezone.utc)
            parsed_delay = (retry_at - datetime.now(timezone.utc)).total_seconds()
    if parsed_delay is None:
        return floor_seconds
    return max(floor_seconds, min(parsed_delay, _MAX_RETRY_DELAY_SECONDS))


def extract_alabama_form_fields(html_text: str) -> dict[str, str]:
    """Parse ASP.NET hidden form fields and reject unrecognized or maintenance HTML."""
    parser = _RosterFormParser()
    parser.feed(html_text)
    parser.close()
    if not parser.has_roster_form or parser.submit_value is None or "__VIEWSTATE" not in parser.hidden_fields_by_name:
        raise ValueError("alabama_profile_unrecognized_document")
    return {
        **parser.hidden_fields_by_name,
        SUBMIT_BUTTON_NAME: parser.submit_value,
    }


def _is_transient_status(status: int) -> bool:
    return status in _TRANSIENT_HTTP_STATUSES or status >= 500


def _header_retry_after(response: Any) -> str | None:
    headers_by_name = getattr(response, "headers", None)
    if not headers_by_name:
        return None
    raw_val = headers_by_name.get("Retry-After") or headers_by_name.get("retry-after")
    return str(raw_val) if raw_val is not None else None


async def _fetch_form_once(
    session: aiohttp.ClientSession,
    url: str,
    *,
    error_prefix: str,
    max_bytes: int,
) -> str:
    async with session.get(url) as response:
        if response.status == 200:
            raw_bytes = await read_bounded_response_bytes(
                response,
                max_bytes=max_bytes,
                error_prefix=error_prefix,
            )
            return _decode_text_bytes(raw_bytes, error_prefix=error_prefix)
        if _is_transient_status(response.status):
            raise _TransientAlabamaFetchError(
                f"{error_prefix}_http_{response.status}",
                retry_after=_header_retry_after(response),
            )
        raise RuntimeError(f"{error_prefix}_http_failure:{response.status}")


async def _fetch_form_html(
    session: aiohttp.ClientSession,
    url: str,
    *,
    error_prefix: str,
    max_bytes: int | None = None,
) -> str:
    resolved_max_bytes = MAX_FORM_HTML_BYTES if max_bytes is None else max_bytes
    for attempt in range(1, _FETCH_MAX_ATTEMPTS + 1):
        try:
            return await _fetch_form_once(session, url, error_prefix=error_prefix, max_bytes=resolved_max_bytes)
        except (aiohttp.ClientError, TimeoutError, _TransientAlabamaFetchError) as error:
            if attempt >= _FETCH_MAX_ATTEMPTS:
                raise
            retry_after = error.retry_after if isinstance(error, _TransientAlabamaFetchError) else None
            await asyncio.sleep(_retry_delay_seconds(retry_after, attempt))
    raise RuntimeError(f"{error_prefix}_form_fetch_exhausted")


async def _post_roster_once(
    session: aiohttp.ClientSession,
    url: str,
    form_by_name: dict[str, str],
    post_headers_by_name: dict[str, str],
    *,
    error_prefix: str,
    max_bytes: int,
) -> bytes:
    async with session.post(url, data=form_by_name, headers=post_headers_by_name) as response:
        if response.status == 200:
            content_type = str(getattr(response, "headers", {}).get("Content-Type", "")).lower()
            raw_bytes = await read_bounded_response_bytes(response, max_bytes=max_bytes, error_prefix=error_prefix)
            if "text/html" in content_type or is_html_document_bytes(raw_bytes):
                raise ValueError(f"{error_prefix}_unrecognized_document")
            return raw_bytes
        if _is_transient_status(response.status):
            raise _TransientAlabamaFetchError(
                f"{error_prefix}_http_{response.status}",
                retry_after=_header_retry_after(response),
            )
        raise RuntimeError(f"{error_prefix}_http_failure:{response.status}")


async def _post_roster_csv(
    session: aiohttp.ClientSession,
    url: str,
    form_by_name: dict[str, str],
    *,
    error_prefix: str,
    max_bytes: int,
) -> bytes:
    post_headers_by_name = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Referer": url,
    }
    for attempt in range(1, _FETCH_MAX_ATTEMPTS + 1):
        try:
            return await _post_roster_once(
                session,
                url,
                form_by_name,
                post_headers_by_name,
                error_prefix=error_prefix,
                max_bytes=max_bytes,
            )
        except (aiohttp.ClientError, TimeoutError, _TransientAlabamaFetchError) as error:
            if attempt >= _FETCH_MAX_ATTEMPTS:
                raise
            retry_after = error.retry_after if isinstance(error, _TransientAlabamaFetchError) else None
            await asyncio.sleep(_retry_delay_seconds(retry_after, attempt))
    raise RuntimeError(f"{error_prefix}_csv_fetch_exhausted")


def _decode_alabama_csv(
    raw_bytes: bytes,
    *,
    error_prefix: str,
    required_columns: frozenset[str],
    max_rows: int,
) -> list[dict[str, str]]:
    if not raw_bytes:
        raise RuntimeError(f"{error_prefix}_csv_header_missing")
    if is_html_document_bytes(raw_bytes):
        raise ValueError(f"{error_prefix}_unrecognized_document")
    csv_text = _decode_text_bytes(raw_bytes, error_prefix=error_prefix)
    reader = csv.DictReader(io.StringIO(csv_text))
    if not reader.fieldnames:
        raise RuntimeError(f"{error_prefix}_csv_header_missing")
    if required_columns and not required_columns <= set(reader.fieldnames):
        raise RuntimeError(f"{error_prefix}_csv_header_invalid")
    decoded_rows: list[dict[str, str]] = []
    for csv_row in reader:
        decoded_rows.append(dict(csv_row))
        if len(decoded_rows) > max_rows:
            raise RuntimeError(f"{error_prefix}_row_limit_exceeded")
    if not decoded_rows:
        raise RuntimeError(f"{error_prefix}_empty_roster")
    return decoded_rows


async def acquire_alabama_roster_csv(
    directory: Path,
    config: SocrataRosterConfig,
    *,
    run_id: str,
    artifact_id: str,
    checkpoint: Callable[[], Awaitable[None]] | None = None,
) -> tuple[list[dict[str, str]], dict[str, Any]]:
    """Download, verify, retain, and decode the daily Alabama ALBME CSV roster."""
    _reject_symlinks(directory)
    timeout = aiohttp.ClientTimeout(total=180, connect=30, sock_read=90)
    async with aiohttp.ClientSession(timeout=timeout, headers=_HEADERS) as session:
        if checkpoint is not None:
            await checkpoint()
        form_html = await _fetch_form_html(
            session,
            config.dataset_url,
            error_prefix=config.error_prefix,
        )
        form_by_name = extract_alabama_form_fields(form_html)
        if checkpoint is not None:
            await checkpoint()
        raw_bytes = await _post_roster_csv(
            session,
            config.dataset_url,
            form_by_name,
            error_prefix=config.error_prefix,
            max_bytes=config.max_total_bytes,
        )
    roster_path = directory / "roster.csv"
    _reject_symlinks(roster_path)
    roster_path.write_bytes(raw_bytes)
    content_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    decoded_rows = _decode_alabama_csv(
        raw_bytes,
        error_prefix=config.error_prefix,
        required_columns=config.required_columns,
        max_rows=config.max_rows,
    )
    downloaded_at = datetime.now(timezone.utc).isoformat()
    evidence_by_field = {
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_url": config.dataset_url,
        "downloaded_at": downloaded_at,
        "content_sha256": content_sha256,
        "page_count": 1,
        "page_hashes": [content_sha256],
    }
    write_new_json(
        directory / "roster_meta.json",
        {
            "evidence": evidence_by_field,
            "input_row_count": len(decoded_rows),
            "total_bytes": len(raw_bytes),
        },
    )
    return decoded_rows, evidence_by_field
