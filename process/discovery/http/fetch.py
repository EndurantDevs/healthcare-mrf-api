# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded HTTP GET/POST fetch helpers with browser-header fallback."""

from __future__ import annotations

import json
from typing import Any

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.http.json_io import (
    _decode_response_body,
    _json_values_from_zip_bytes,
    _loads_mrf_json_value,
    _query_filtered_toc_document,
    _read_query_matching_structures,
)
from process.discovery.http.session import (
    _BROWSER_FALLBACK_HTTP_STATUSES,
    BROWSER_FALLBACK_USER_AGENT,
    _assert_fetch_url_allowed,
    _request_ssl_kwargs,
    _tcp_connector,
)
from process.discovery.models import (
    HTTP_READ_TIMEOUT,
    HTTP_TOTAL_TIMEOUT,
    MAX_TOC_BYTES_DEFAULT,
    USER_AGENT,
    CrawlTarget,
)
from process.mrf_discovery_post_resolvers import post_discovery_text
from process.mrf_toc_spool import IncompleteToc


class _BrowserFallbackRequired(Exception):
    """Retry a public JSON URL with browser-compatible request headers."""


async def _read_text_response(
    response: aiohttp.ClientResponse,
    *,
    max_bytes: int,
    expect_json: bool,
    allow_browser_fallback: bool,
) -> tuple[bytes, str]:
    """Read and validate one bounded response body and its content type."""
    await discovery_override("_assert_fetch_url_allowed", _assert_fetch_url_allowed)(str(response.url))
    content_type = str(response.headers.get("Content-Type") or "").lower()
    fallback_statuses = discovery_override("_BROWSER_FALLBACK_HTTP_STATUSES", _BROWSER_FALLBACK_HTTP_STATUSES)
    if expect_json and allow_browser_fallback and response.status in fallback_statuses:
        raise _BrowserFallbackRequired()
    if expect_json and any(
        marker in content_type for marker in ("text/html", "application/xhtml", "application/pdf", "xml")
    ):
        if allow_browser_fallback:
            raise _BrowserFallbackRequired()
        raise ValueError(f"response content-type is not JSON: {content_type or 'unknown'}")
    chunks: list[bytes] = []
    total = 0
    async for chunk in response.content.iter_chunked(64 * 1024):
        total += len(chunk)
        if total > max_bytes:
            raise IncompleteToc(f"response exceeds {max_bytes} byte discovery limit")
        if expect_json and not chunks:
            prefix = chunk.lstrip()[:64].lower()
            if prefix.startswith((b"<!doctype", b"<html", b"<?xml")):
                if allow_browser_fallback:
                    raise _BrowserFallbackRequired()
                raise ValueError("response body is not JSON")
        chunks.append(chunk)
    return b"".join(chunks), response.charset or "utf-8"


async def _fetch_text_with_session(
    url: str,
    *,
    max_bytes: int,
    session: aiohttp.ClientSession,
    expect_json: bool,
) -> str:
    """Fetch bounded text with a supplied session and browser-header retry."""
    read_response = discovery_override("_read_text_response", _read_text_response)
    try:
        async with session.get(
            url, allow_redirects=True, **discovery_override("_request_ssl_kwargs", _request_ssl_kwargs)(url)
        ) as response:
            body, charset = await read_response(
                response,
                max_bytes=max_bytes,
                expect_json=expect_json,
                allow_browser_fallback=True,
            )
    except (
        aiohttp.ClientOSError,
        aiohttp.ServerDisconnectedError,
        _BrowserFallbackRequired,
    ):
        retry_headers_by_name = {
            "User-Agent": discovery_override("BROWSER_FALLBACK_USER_AGENT", BROWSER_FALLBACK_USER_AGENT),
            "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
            "Connection": "close",
        }
        retry_timeout = getattr(session, "timeout", None) or aiohttp.ClientTimeout(
            total=discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT),
            connect=15,
            sock_read=discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT),
        )
        retry_connector = discovery_override("_tcp_connector", _tcp_connector)(limit=0)
        async with aiohttp.ClientSession(
            headers=retry_headers_by_name,
            timeout=retry_timeout,
            connector=retry_connector,
            trust_env=False,
        ) as retry_session:
            async with retry_session.get(
                url, allow_redirects=True, **discovery_override("_request_ssl_kwargs", _request_ssl_kwargs)(url)
            ) as response:
                body, charset = await read_response(
                    response,
                    max_bytes=max_bytes,
                    expect_json=expect_json,
                    allow_browser_fallback=False,
                )
    return discovery_override("_decode_response_body", _decode_response_body)(
        body, charset=charset, max_bytes=max_bytes
    )


async def _fetch_text(
    url: str,
    *,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
    session: aiohttp.ClientSession | None = None,
    expect_json: bool = False,
) -> str:
    """Fetch text from a URL with bounded size and fallback handling."""
    await discovery_override("_assert_fetch_url_allowed", _assert_fetch_url_allowed)(url)
    if session is not None:
        return await discovery_override("_fetch_text_with_session", _fetch_text_with_session)(
            url,
            max_bytes=max_bytes,
            session=session,
            expect_json=expect_json,
        )
    timeout = aiohttp.ClientTimeout(
        total=discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT),
        connect=15,
        sock_read=discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT),
    )
    connector = discovery_override("_tcp_connector", _tcp_connector)(limit=0)
    async with aiohttp.ClientSession(
        headers={"User-Agent": discovery_override("USER_AGENT", USER_AGENT)},
        timeout=timeout,
        connector=connector,
        trust_env=False,
    ) as owned_session:
        return await discovery_override("_fetch_text", _fetch_text)(
            url, max_bytes=max_bytes, session=owned_session, expect_json=expect_json
        )


async def _fetch_bytes(
    url: str,
    *,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
    session: aiohttp.ClientSession | None = None,
) -> bytes:
    assert_allowed = discovery_override("_assert_fetch_url_allowed", _assert_fetch_url_allowed)
    await assert_allowed(url)
    if session is None:
        timeout = aiohttp.ClientTimeout(
            total=discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT),
            connect=15,
            sock_read=discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT),
        )
        connector = discovery_override("_tcp_connector", _tcp_connector)(limit=0)
        async with aiohttp.ClientSession(
            headers={"User-Agent": discovery_override("USER_AGENT", USER_AGENT)},
            timeout=timeout,
            connector=connector,
            trust_env=False,
        ) as owned_session:
            return await discovery_override("_fetch_bytes", _fetch_bytes)(
                url,
                max_bytes=max_bytes,
                session=owned_session,
            )
    ssl_kwargs = discovery_override("_request_ssl_kwargs", _request_ssl_kwargs)(url)
    async with session.get(url, allow_redirects=True, **ssl_kwargs) as resp:
        await assert_allowed(str(resp.url))
        chunks: list[bytes] = []
        total = 0
        async for chunk in resp.content.iter_chunked(64 * 1024):
            total += len(chunk)
            if total > max_bytes:
                raise IncompleteToc(f"response exceeds {max_bytes} byte discovery limit")
            chunks.append(chunk)
    return b"".join(chunks)


async def _fetch_json(
    url: str,
    *,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
    session: aiohttp.ClientSession | None = None,
) -> dict[str, Any]:
    data = await discovery_override("_fetch_json_value", _fetch_json_value)(url, max_bytes=max_bytes, session=session)
    if not isinstance(data, dict):
        raise ValueError("expected JSON object")
    return data


async def _fetch_query_filtered_toc(
    crawl_target: CrawlTarget,
    *,
    max_bytes: int,
    session: aiohttp.ClientSession | None = None,
) -> dict[str, Any]:
    """Stream a carrier-wide TOC and retain only target-query structures."""
    target_queries = discovery_attr("_source_payer_query_candidates")(crawl_target.source)
    if not target_queries:
        raise ValueError("target payer query is required for filtered TOC streaming")
    assert_allowed = discovery_override("_assert_fetch_url_allowed", _assert_fetch_url_allowed)
    await assert_allowed(crawl_target.url)
    if session is None:
        timeout = aiohttp.ClientTimeout(
            total=discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT),
            connect=15,
            sock_read=discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT),
        )
        connector = discovery_override("_tcp_connector", _tcp_connector)(limit=0)
        async with aiohttp.ClientSession(
            headers={"User-Agent": discovery_override("USER_AGENT", USER_AGENT)},
            timeout=timeout,
            connector=connector,
            trust_env=False,
        ) as owned_session:
            return await discovery_override("_fetch_query_filtered_toc", _fetch_query_filtered_toc)(
                crawl_target,
                max_bytes=max_bytes,
                session=owned_session,
            )

    ssl_kwargs = discovery_override("_request_ssl_kwargs", _request_ssl_kwargs)(crawl_target.url)
    async with session.get(crawl_target.url, allow_redirects=True, **ssl_kwargs) as response:
        await assert_allowed(str(response.url))
        matching_structures = await discovery_override(
            "_read_query_matching_structures", _read_query_matching_structures
        )(
            response,
            target_queries=target_queries,
            max_bytes=max_bytes,
        )
    return discovery_override("_query_filtered_toc_document", _query_filtered_toc_document)(
        dict(crawl_target.metadata or {}), matching_structures
    )


async def _post_form_json_value(
    url: str,
    form_fields: dict[str, Any],
    *,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
    session: aiohttp.ClientSession | None = None,
) -> Any:
    assert_allowed = discovery_override("_assert_fetch_url_allowed", _assert_fetch_url_allowed)
    await assert_allowed(url)
    if session is None:
        timeout = aiohttp.ClientTimeout(
            total=discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT),
            connect=15,
            sock_read=discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT),
        )
        connector = discovery_override("_tcp_connector", _tcp_connector)(limit=0)
        async with aiohttp.ClientSession(
            headers={"User-Agent": discovery_override("USER_AGENT", USER_AGENT)},
            timeout=timeout,
            connector=connector,
            trust_env=False,
        ) as owned_session:
            return await discovery_override("_post_form_json_value", _post_form_json_value)(
                url, form_fields, max_bytes=max_bytes, session=owned_session
            )
    chunks: list[bytes] = []
    total = 0
    ssl_kwargs = discovery_override("_request_ssl_kwargs", _request_ssl_kwargs)(url)
    async with session.post(
        url,
        data=form_fields,
        headers={
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "X-Requested-With": "XMLHttpRequest",
        },
        allow_redirects=True,
        **ssl_kwargs,
    ) as resp:
        await assert_allowed(str(resp.url))
        async for chunk in resp.content.iter_chunked(64 * 1024):
            total += len(chunk)
            if total > max_bytes:
                raise IncompleteToc(f"response exceeds {max_bytes} byte discovery limit")
            chunks.append(chunk)
        text = discovery_override("_decode_response_body", _decode_response_body)(
            b"".join(chunks), charset=resp.charset or "utf-8", max_bytes=max_bytes
        )
    return discovery_override("_loads_mrf_json_value", _loads_mrf_json_value)(text)


async def _fetch_json_value(
    url: str,
    *,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
    session: aiohttp.ClientSession | None = None,
) -> Any:
    text = await discovery_override("_fetch_text", _fetch_text)(
        url, max_bytes=max_bytes, session=session, expect_json=True
    )
    return discovery_override("_loads_mrf_json_value", _loads_mrf_json_value)(text)


async def _fetch_zip_json_values(
    url: str,
    *,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
    session: aiohttp.ClientSession | None = None,
) -> list[tuple[str, Any]]:
    body = await discovery_override("_fetch_bytes", _fetch_bytes)(url, max_bytes=max_bytes, session=session)
    return discovery_override("_json_values_from_zip_bytes", _json_values_from_zip_bytes)(body, max_bytes=max_bytes)


async def _post_json(
    url: str,
    payload: dict[str, Any],
    *,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
    session: aiohttp.ClientSession | None = None,
) -> dict[str, Any]:
    data = await discovery_override("_post_json_value", _post_json_value)(
        url, payload, max_bytes=max_bytes, session=session
    )
    if not isinstance(data, dict):
        raise ValueError("expected JSON object")
    return data


async def _post_json_value(
    url: str,
    request_payload: dict[str, Any],
    *,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
    session: aiohttp.ClientSession | None = None,
) -> Any:
    assert_allowed = discovery_override("_assert_fetch_url_allowed", _assert_fetch_url_allowed)
    await assert_allowed(url)
    if session is None:
        timeout = aiohttp.ClientTimeout(
            total=discovery_override("HTTP_TOTAL_TIMEOUT", HTTP_TOTAL_TIMEOUT),
            connect=15,
            sock_read=discovery_override("HTTP_READ_TIMEOUT", HTTP_READ_TIMEOUT),
        )
        connector = discovery_override("_tcp_connector", _tcp_connector)(limit=0)
        async with aiohttp.ClientSession(
            headers={"User-Agent": discovery_override("USER_AGENT", USER_AGENT)},
            timeout=timeout,
            connector=connector,
            trust_env=False,
        ) as owned_session:
            return await discovery_override("_post_json_value", _post_json_value)(
                url, request_payload, max_bytes=max_bytes, session=owned_session
            )
    ssl_kwargs = discovery_override("_request_ssl_kwargs", _request_ssl_kwargs)(url)
    async with session.post(url, json=request_payload, allow_redirects=True, **ssl_kwargs) as resp:
        await assert_allowed(str(resp.url))
        content_type = str(resp.headers.get("Content-Type") or "").lower()
        if any(marker in content_type for marker in ("text/html", "application/xhtml", "application/pdf", "xml")):
            raise ValueError(f"response content-type is not JSON: {content_type or 'unknown'}")
        chunks: list[bytes] = []
        total = 0
        async for chunk in resp.content.iter_chunked(64 * 1024):
            total += len(chunk)
            if total > max_bytes:
                raise IncompleteToc(f"response exceeds {max_bytes} byte discovery limit")
            if not chunks:
                prefix = chunk.lstrip()[:64].lower()
                if prefix.startswith((b"<!doctype", b"<html", b"<?xml")):
                    raise ValueError("response body is not JSON")
            chunks.append(chunk)
        charset = resp.charset or "utf-8"
    return json.loads(b"".join(chunks).decode(charset, errors="replace"))


async def _post_text(
    url: str,
    request_payload: str,
    *,
    headers: dict[str, str] | None = None,
    max_bytes: int = MAX_TOC_BYTES_DEFAULT,
    session: aiohttp.ClientSession | None = None,
    allow_redirects: bool = True,
) -> str:
    return await discovery_override("post_discovery_text", post_discovery_text)(
        url,
        request_payload,
        headers=headers,
        max_bytes=max_bytes,
        session=session,
        allow_redirects=allow_redirects,
    )
