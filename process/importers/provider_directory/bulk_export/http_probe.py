# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bulk export HTTP headers, validator probing, logging, and JSON transport helpers."""

from __future__ import annotations

import hashlib
import re
import urllib.parse
from typing import Any

import aiohttp

from process import provider_directory_bulk_parallel as bulk_parallel
from process.importers.provider_directory.bulk_export.manifest import _bulk_export_now_utc
from process.importers.provider_directory.bulk_export.security import (
    _bulk_export_output_request_options,
    _bulk_export_source_request_options,
    _bulk_output_expiration,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.pagination import BulkExportOutputValidator

__all__ = (
    "_assert_bulk_identity_encoding",
    "_bulk_capability_log_identity",
    "_bulk_content_length",
    "_bulk_export_log",
    "_bulk_export_log_url",
    "_bulk_http_get_json",
    "_bulk_http_probe_output",
    "_bulk_json_headers",
    "_bulk_ndjson_headers",
    "_bulk_output_validator",
    "_bulk_output_validator_from_probe",
    "_bulk_strong_etag",
    "_bulk_transport_error",
)


def _bulk_json_headers(*, prefer_async: bool = False) -> dict[str, str]:
    headers_by_name = {
        "Accept": "application/fhir+json, application/json;q=0.9, */*;q=0.1",
        "User-Agent": monolith_attr("USER_AGENT"),
    }
    if prefer_async:
        headers_by_name["Prefer"] = "respond-async"
    return headers_by_name


def _bulk_ndjson_headers() -> dict[str, str]:
    return {
        "Accept": "application/fhir+ndjson, application/ndjson;q=0.9, text/plain;q=0.5, */*;q=0.1",
        "Accept-Encoding": "identity",
        "User-Agent": monolith_attr("USER_AGENT"),
    }


def _bulk_strong_etag(headers: dict[str, str]) -> str:
    etag = monolith_attr("_clean_text")(headers.get("etag"))
    if not etag or etag.lower().startswith("w/"):
        raise ValueError("bulk_export_output_strong_etag_required")
    return etag


def _bulk_content_length(headers: dict[str, str]) -> int:
    raw_length = monolith_attr("_clean_text")(headers.get("content-length"))
    try:
        content_length = int(raw_length or "")
    except ValueError as exc:
        raise ValueError("bulk_export_output_content_length_invalid") from exc
    if content_length <= 0:
        raise ValueError("bulk_export_output_content_length_invalid")
    return content_length


def _assert_bulk_identity_encoding(headers: dict[str, str]) -> None:
    content_encoding = (monolith_attr("_clean_text")(headers.get("content-encoding")) or "identity").lower()
    if content_encoding != "identity":
        raise ValueError("bulk_export_output_content_encoding_unsupported")


def _bulk_output_validator(
    output_url: str,
    headers: dict[str, str],
) -> BulkExportOutputValidator:
    monolith_override("_assert_bulk_identity_encoding", _assert_bulk_identity_encoding)(headers)
    accept_ranges = {token.strip().lower() for token in str(headers.get("accept-ranges") or "").split(",")}
    if "bytes" not in accept_ranges:
        raise ValueError("bulk_export_output_byte_ranges_required")
    etag = monolith_override("_bulk_strong_etag", _bulk_strong_etag)(headers)
    output_expires_at = monolith_override("_bulk_output_expiration", _bulk_output_expiration)(output_url)
    if (
        output_expires_at is not None
        and output_expires_at <= monolith_override("_bulk_export_now_utc", _bulk_export_now_utc)()
    ):
        raise ValueError("bulk_export_output_url_expired")
    return monolith_override("BulkExportOutputValidator", BulkExportOutputValidator)(
        content_length_bytes=monolith_override("_bulk_content_length", _bulk_content_length)(headers),
        etag=etag,
        etag_hash=monolith_override("hashlib", hashlib).sha256(etag.encode("utf-8")).hexdigest(),
        output_expires_at=output_expires_at,
    )


def _bulk_output_validator_from_probe(
    output_url: str,
    headers: dict[str, str],
) -> BulkExportOutputValidator:
    if monolith_override("_bulk_content_length", _bulk_content_length)(headers) != 1:
        raise ValueError("bulk_export_output_content_range_invalid")
    content_range = monolith_attr("_clean_text")(headers.get("content-range")) or ""
    range_match = monolith_override("re", re).fullmatch(r"bytes 0-0/(\d+)", content_range)
    if not range_match or int(range_match.group(1)) <= 0:
        raise ValueError("bulk_export_output_content_range_invalid")
    validator_headers_by_name = {
        **headers,
        "accept-ranges": "bytes",
        "content-length": range_match.group(1),
    }
    return monolith_override("_bulk_output_validator", _bulk_output_validator)(output_url, validator_headers_by_name)


async def _bulk_http_probe_output(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    output_url: str,
    *,
    requires_access_token: bool | None,
    timeout: int,
    expected_etag: str | None,
) -> tuple[int | None, dict[str, str], str | None]:
    try:
        options = monolith_override("_bulk_export_output_request_options", _bulk_export_output_request_options)(
            source_record,
            output_url,
            requires_access_token=requires_access_token,
        )
        headers = monolith_override("_bulk_ndjson_headers", _bulk_ndjson_headers)()
        headers.update(options["headers"])
        headers["Range"] = "bytes=0-0"
        if expected_etag is not None:
            headers["If-Match"] = expected_etag
        fetch_url = monolith_attr("_url_with_query_params")(output_url, options["query_params"])
        async with monolith_override("bulk_parallel", bulk_parallel).request(
            monolith_module(),
            source_record,
            session,
            fetch_url,
            headers=headers,
            timeout=monolith_override("aiohttp", aiohttp).ClientTimeout(total=timeout),
            allow_redirects=False,
            ssl=monolith_attr("_ssl_context")(),
        ) as response:
            return (
                response.status,
                {str(header_name).lower(): str(header_value) for header_name, header_value in response.headers.items()},
                None,
            )
    except ValueError as exc:
        return None, {}, str(exc)
    except OSError as exc:
        if str(exc) == "bulk_export_non_public_dns_address":
            return None, {}, str(exc)
        return None, {}, monolith_override("_bulk_transport_error", _bulk_transport_error)(exc)
    except Exception as exc:
        if "bulk_export_non_public_dns_address" in str(exc):
            return None, {}, "bulk_export_non_public_dns_address"
        return None, {}, monolith_override("_bulk_transport_error", _bulk_transport_error)(exc)


def _bulk_export_log_url(url: str | None) -> str | None:
    text = monolith_attr("_clean_text")(url)
    if not text:
        return None
    parsed = monolith_override("urllib", urllib).parse.urlsplit(text)
    if not parsed.netloc:
        return parsed.path or text
    return monolith_override("urllib", urllib).parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path, "", ""))


def _bulk_capability_log_identity(url: str | None) -> str | None:
    capability_url = monolith_attr("_clean_text")(url)
    if not capability_url:
        return None
    parsed_url = monolith_override("urllib", urllib).parse.urlsplit(capability_url)
    capability_hash = monolith_override("hashlib", hashlib).sha256(capability_url.encode("utf-8")).hexdigest()[:16]
    hostname = (parsed_url.hostname or "").rstrip(".").lower()
    if not hostname:
        return f"relative:sha256:{capability_hash}"
    return f"{parsed_url.scheme.lower()}://{hostname}/<redacted>:sha256:{capability_hash}"


def _bulk_export_log(event: str, **details: Any) -> None:
    rendered = " ".join(f"{key}={value}" for key, value in details.items() if value is not None and value != "")
    suffix = f" {rendered}" if rendered else ""
    monolith_override("print", print)(f"Provider Directory bulk export {event}{suffix}", flush=True)


def _bulk_transport_error(exc: BaseException) -> str:
    error_name = (
        monolith_override("re", re)
        .sub(
            r"[^a-z0-9]+",
            "_",
            type(exc).__name__.lower(),
        )
        .strip("_")
    )
    return f"bulk_export_transport_{error_name or 'error'}"


async def _bulk_http_get_json(
    session: aiohttp.ClientSession,
    source_record: dict[str, Any],
    url: str,
    *,
    timeout: int,
    prefer_async: bool = False,
) -> tuple[int | None, dict[str, str], dict[str, Any] | None, str | None]:
    try:
        options = monolith_override("_bulk_export_source_request_options", _bulk_export_source_request_options)(
            source_record, url
        )
        headers = monolith_override("_bulk_json_headers", _bulk_json_headers)(prefer_async=prefer_async)
        headers.update(options["headers"])
        fetch_url = monolith_attr("_url_with_query_params")(url, options["query_params"])
        async with monolith_override("bulk_parallel", bulk_parallel).request(
            monolith_module(),
            source_record,
            session,
            fetch_url,
            export_start=prefer_async,
            headers=headers,
            timeout=monolith_override("aiohttp", aiohttp).ClientTimeout(total=timeout),
            allow_redirects=False,
            ssl=monolith_attr("_ssl_context")(),
        ) as response:
            body = await response.read()
            header_map = {
                str(header_name).lower(): str(header_value) for header_name, header_value in response.headers.items()
            }
            return response.status, header_map, monolith_attr("_decode_json_body")(body), None
    except ValueError as exc:
        return None, {}, None, str(exc)
    except OSError as exc:
        error_text = str(exc)
        if error_text == "bulk_export_non_public_dns_address":
            return None, {}, None, error_text
        return None, {}, None, monolith_override("_bulk_transport_error", _bulk_transport_error)(exc)
    except Exception as exc:
        if "bulk_export_non_public_dns_address" in str(exc):
            return None, {}, None, "bulk_export_non_public_dns_address"
        return None, {}, None, monolith_override("_bulk_transport_error", _bulk_transport_error)(exc)
