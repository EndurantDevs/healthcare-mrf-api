# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""HTTP session setup, TLS policy, URL allowlist guards, and HEAD checks."""

from __future__ import annotations

import asyncio
import ipaddress
import os
import re
import socket
import ssl
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from functools import lru_cache
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from process.discovery.compat import discovery_logger, discovery_override
from process.discovery.models import USER_AGENT, _utc_now

BROWSER_FALLBACK_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
)
_BROWSER_FALLBACK_HTTP_STATUSES = {403, 406}
INCOMPLETE_TLS_CHAIN_HOSTS_ENV = "HLTHPRT_INCOMPLETE_TLS_CHAIN_HOSTS"
DEFAULT_INCOMPLETE_TLS_CHAIN_HOSTS = frozenset({"api.midlandschoice.com"})


@lru_cache(maxsize=1)
def _default_ssl_context() -> ssl.SSLContext:
    try:
        import certifi

        return ssl.create_default_context(cafile=certifi.where())
    except (ImportError, OSError, ssl.SSLError) as exc:
        discovery_logger().debug("falling back to system SSL context (%s)", type(exc).__name__)
        return ssl.create_default_context()


def _tcp_connector(
    limit: int,
    *,
    limit_per_host: int = 0,
) -> aiohttp.TCPConnector:
    return aiohttp.TCPConnector(
        limit=limit,
        limit_per_host=limit_per_host,
        family=socket.AF_INET,
        ttl_dns_cache=300,
        ssl=discovery_override("_default_ssl_context", _default_ssl_context)(),
    )


@asynccontextmanager
async def _discovery_http_session(
    *,
    existing_session: aiohttp.ClientSession | None,
    timeout: aiohttp.ClientTimeout,
    connector_limit: int,
    connector_limit_per_host: int = 0,
) -> AsyncGenerator[aiohttp.ClientSession]:
    """Yield a borrowed session or own one shared by the current operation."""
    if existing_session is not None:
        yield existing_session
        return
    connector = discovery_override("_tcp_connector", _tcp_connector)(
        limit=connector_limit,
        limit_per_host=connector_limit_per_host,
    )
    async with aiohttp.ClientSession(
        headers={"User-Agent": discovery_override("USER_AGENT", USER_AGENT)},
        timeout=timeout,
        connector=connector,
        trust_env=False,
    ) as owned_session:
        yield owned_session


def _incomplete_tls_chain_hosts() -> set[str]:
    raw = os.getenv(INCOMPLETE_TLS_CHAIN_HOSTS_ENV)
    if raw is None:
        return set(DEFAULT_INCOMPLETE_TLS_CHAIN_HOSTS)
    return {value.strip().lower() for value in re.split(r"[, ]+", raw) if value.strip()}


def _request_ssl_kwargs(url: str | None) -> dict[str, Any]:
    parsed = urlsplit(str(url or "").strip())
    host = (parsed.hostname or "").lower()
    if (
        parsed.scheme == "https"
        and host in discovery_override("_incomplete_tls_chain_hosts", _incomplete_tls_chain_hosts)()
    ):
        return {"ssl": False}
    return {}


def _assert_public_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> None:
    # not is_global also catches ranges the flag checks miss, e.g. CGNAT 100.64.0.0/10
    if (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
        or not ip.is_global
    ):
        raise ValueError(f"non-public IP address is not allowed: {ip}")


async def _assert_fetch_url_allowed(url: str) -> None:
    parsed = urlsplit(str(url or "").strip())
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("only http(s) URLs are allowed")
    if not parsed.hostname:
        raise ValueError("URL host is required")
    hostname = parsed.hostname.strip().lower()
    if hostname in {"localhost", "0.0.0.0"} or hostname.endswith(".local"):
        raise ValueError("local hosts are not allowed")
    try:
        ip = ipaddress.ip_address(hostname)
    except ValueError:
        ip = None
    assert_public_ip = discovery_override("_assert_public_ip", _assert_public_ip)
    if ip is not None:
        assert_public_ip(ip)
        return
    infos = await asyncio.to_thread(
        socket.getaddrinfo,
        hostname,
        parsed.port or (443 if parsed.scheme == "https" else 80),
        type=socket.SOCK_STREAM,
    )
    for info in infos:
        address = str(info[4][0])
        try:
            assert_public_ip(ipaddress.ip_address(address))
        except ValueError as exc:
            raise ValueError(f"URL resolves to a non-public address: {address}") from exc


async def _head_url(url: str, session: aiohttp.ClientSession | None = None) -> dict[str, Any]:
    checked_at = discovery_override("_utc_now", _utc_now)()
    try:
        await discovery_override("_assert_fetch_url_allowed", _assert_fetch_url_allowed)(url)
        if session is None:
            timeout = aiohttp.ClientTimeout(total=30, connect=10, sock_read=15)
            async with aiohttp.ClientSession(
                headers={"User-Agent": discovery_override("USER_AGENT", USER_AGENT)},
                timeout=timeout,
                trust_env=False,
            ) as owned_session:
                return await discovery_override("_head_url", _head_url)(url, owned_session)
        ssl_kwargs = discovery_override("_request_ssl_kwargs", _request_ssl_kwargs)(url)
        async with session.head(url, allow_redirects=True, **ssl_kwargs) as resp:
            await discovery_override("_assert_fetch_url_allowed", _assert_fetch_url_allowed)(str(resp.url))
            length = resp.headers.get("Content-Length")
            return {
                "status": "ok" if resp.status < 400 else "http_error",
                "http_status": resp.status,
                "etag": resp.headers.get("ETag"),
                "last_modified": resp.headers.get("Last-Modified"),
                "content_length": int(length) if length and length.isdigit() else None,
                "content_type": resp.headers.get("Content-Type"),
                "final_url": str(resp.url),
                "checked_at": checked_at,
            }
    except Exception as exc:
        return {"status": "failed", "error": str(exc), "checked_at": checked_at}


def _is_signed(url: str | None) -> bool:
    raw = str(url or "").lower()
    return any(
        token in raw
        for token in (
            "signature=",
            "x-amz-signature=",
            "sig=",
            "expires=",
            "x-goog-signature=",
        )
    )
