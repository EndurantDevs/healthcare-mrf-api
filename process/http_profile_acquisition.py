# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shared zero-custody cohort capture and polite resumable HTTP acquisition for state profiles."""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import time
from collections import defaultdict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiohttp

from process.kentucky_profile_acquisition import _reject_symlinks
from process.massachusetts_profile_acquisition import encoded_json, write_new_json
from process.provider_directory_projection_json import decoded_json_object
from process.socrata_license_roster import REGISTRY_COLUMNS

_TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})
_DEFAULT_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "User-Agent": "Mozilla/5.0 (compatible; HealthPortaPublicProfileImporter/1.0)",
}
_SAFE_FILE_TOKEN_RE = re.compile(r"[A-Za-z0-9._-]{1,64}")


class _TransientHttpProfileError(RuntimeError):
    """Signal a retryable upstream HTTP error while fetching a public profile."""

    def __init__(self, message: str, *, retry_after_seconds: float | None = None) -> None:
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds


@dataclass(frozen=True)
class HttpProfileAcquisitionConfig:
    """Static transport, retry, and cohort-filtering settings for one HTML state profile source."""

    source_key: str
    jurisdiction: str
    schema_version: str
    response_schema: str
    coverage_scope: str
    error_prefix: str
    allowed_groupings: frozenset[str]
    max_response_bytes: int = 1024 * 1024
    concurrency: int = 12
    concurrency_env: str = ""
    min_concurrency: int = 1
    max_concurrency: int = 24
    request_interval_seconds: float = 0.05
    max_attempts: int = 4
    retry_delays: tuple[float, ...] = (1.0, 3.0, 8.0)
    timeout_total_seconds: float = 30.0
    timeout_connect_seconds: float = 10.0
    timeout_sock_read_seconds: float = 20.0
    default_encoding: str = "utf-8"
    use_cookie_jar: bool = False
    isolate_worker_sessions: bool = False


HttpProfileFetcher = Callable[
    [aiohttp.ClientSession, Mapping[str, Any]],
    Awaitable[dict[str, Any]],
]


def resolve_http_concurrency(config: HttpProfileAcquisitionConfig) -> int:
    """Resolve bounded concurrency from the configured environment variable or default."""
    raw = os.environ.get(config.concurrency_env, "").strip() if config.concurrency_env else ""
    if not raw:
        return config.concurrency
    try:
        parsed = int(raw)
    except ValueError as exc:
        raise ValueError(f"{config.error_prefix}_concurrency_invalid") from exc
    if not (config.min_concurrency <= parsed <= config.max_concurrency):
        raise ValueError(f"{config.error_prefix}_concurrency_invalid")
    return parsed


def _response_filename(license_number: str, error_prefix: str) -> str:
    if not _SAFE_FILE_TOKEN_RE.fullmatch(license_number):
        raise ValueError(f"{error_prefix}_license_filename_invalid")
    return f"{license_number}.json"


def build_http_license_cohort(
    snapshot: Mapping[str, Any],
    *,
    config: HttpProfileAcquisitionConfig,
    normalize_license_fn: Callable[[Any], str | None],
) -> dict[str, Any]:
    """Build one deterministic deduplicated license cohort from a frozen state NPPES snapshot."""
    candidates_by_license: dict[str, dict[bytes, dict[str, Any]]] = defaultdict(dict)
    excluded_count = 0
    for registry_row in snapshot["registry_rows"]:
        if (
            registry_row.get("entity_type_code") != 1
            or registry_row.get("license_state") != config.jurisdiction
            or registry_row.get("taxonomy_grouping") not in config.allowed_groupings
        ):
            continue
        normalized = normalize_license_fn(registry_row.get("license_number"))
        if not normalized:
            excluded_count += 1
            continue
        candidate_by_field = {column: registry_row.get(column) for column in REGISTRY_COLUMNS}
        candidates_by_license[normalized][encoded_json(candidate_by_field)] = candidate_by_field
    roots = [
        {
            "license_number": license_number,
            "candidates": [candidates[key] for key in sorted(candidates)],
        }
        for license_number, candidates in sorted(candidates_by_license.items())
    ]
    return {
        "schema_version": f"{config.jurisdiction.lower()}-nppes-http-cohort/v1",
        "source_key": config.source_key,
        "jurisdiction": config.jurisdiction,
        "coverage_scope": config.coverage_scope,
        "snapshot_sha256": hashlib.sha256(encoded_json(snapshot)).hexdigest(),
        "excluded_candidate_rows": excluded_count,
        "roots": roots,
    }


def read_retained_json(path: Path, *, max_bytes: int, error_prefix: str) -> dict[str, Any]:
    """Read and validate one retained JSON artifact without following symlinks."""
    _reject_symlinks(path)
    if not path.is_file() or path.stat().st_size > max_bytes:
        raise ValueError(f"{error_prefix}_retained_file_invalid")
    return decoded_json_object(path.read_bytes())


def read_cached_http_response(
    path: Path,
    *,
    license_number: str,
    config: HttpProfileAcquisitionConfig,
) -> dict[str, Any] | None:
    """Return a verified cached HTTP response payload if present and intact."""
    if not path.exists():
        return None
    payload = read_retained_json(path, max_bytes=config.max_response_bytes * 4, error_prefix=config.error_prefix)
    body_text = payload.get("body_text")
    content_sha256 = payload.get("content_sha256")
    if (
        payload.get("schema_version") != config.response_schema
        or payload.get("license_number") != license_number
        or payload.get("status") != 200
        or not isinstance(body_text, str)
        or not isinstance(content_sha256, str)
    ):
        raise ValueError(f"{config.error_prefix}_retained_response_invalid")
    expected_sha256 = hashlib.sha256(body_text.encode("utf-8")).hexdigest()
    if expected_sha256 != content_sha256:
        raise ValueError(f"{config.error_prefix}_retained_response_changed")
    return payload


def _parse_retry_after(header_value: str | None) -> float | None:
    if not header_value:
        return None
    try:
        parsed = float(header_value.strip())
    except ValueError:
        return None
    return max(0.5, min(parsed, 60.0))


def decode_response_bytes(raw_bytes: bytes, content_type: str | None, default_encoding: str) -> str:
    """Decode raw HTTP bytes using declared charset or the source's default encoding."""
    charset_match = re.search(r"charset=([A-Za-z0-9._-]+)", content_type or "", re.IGNORECASE)
    encoding = charset_match.group(1) if charset_match else default_encoding
    try:
        return raw_bytes.decode(encoding)
    except LookupError, UnicodeDecodeError:
        return raw_bytes.decode(default_encoding, errors="replace")


def build_response_envelope(
    *,
    config: HttpProfileAcquisitionConfig,
    license_number: str,
    source_url: str,
    status: int,
    content_type: str | None,
    raw_bytes: bytes,
) -> dict[str, Any]:
    """Wrap one fetched HTTP payload with raw and decoded SHA-256 hashes (without run_id)."""
    if len(raw_bytes) > config.max_response_bytes:
        raise RuntimeError(f"{config.error_prefix}_response_too_large")
    body_text = decode_response_bytes(raw_bytes, content_type, config.default_encoding)
    return {
        "schema_version": config.response_schema,
        "license_number": license_number,
        "source_url": source_url,
        "downloaded_at": datetime.now(timezone.utc).isoformat(),
        "status": status,
        "content_type": str(content_type or ""),
        "raw_bytes_sha256": hashlib.sha256(raw_bytes).hexdigest(),
        "content_sha256": hashlib.sha256(body_text.encode("utf-8")).hexdigest(),
        "body_text": body_text,
    }


async def read_bounded_http_body(
    response: aiohttp.ClientResponse,
    config: HttpProfileAcquisitionConfig,
) -> bytes:
    """Read an HTTP response body in bounded chunks, rejecting payloads over max_response_bytes."""
    limit = config.max_response_bytes
    buffer = bytearray()
    async for chunk in response.content.iter_chunked(65_536):
        buffer.extend(chunk)
        if len(buffer) > limit:
            raise ValueError(f"{config.error_prefix}_response_too_large")
    return bytes(buffer)


def make_direct_get_fetcher(
    config: HttpProfileAcquisitionConfig,
    build_url_fn: Callable[[str], str],
) -> HttpProfileFetcher:
    """Build a direct stateless GET fetcher suitable for license-keyed profile endpoints."""

    async def _fetch(session: aiohttp.ClientSession, root: Mapping[str, Any]) -> dict[str, Any]:
        license_number = str(root["license_number"])
        url = build_url_fn(license_number)
        async with session.get(url) as response:
            if response.status in _TRANSIENT_HTTP_STATUSES:
                raise _TransientHttpProfileError(
                    f"{config.error_prefix}_http_{response.status}",
                    retry_after_seconds=_parse_retry_after(response.headers.get("Retry-After")),
                )
            if response.status != 200:
                raise RuntimeError(f"{config.error_prefix}_http_failure:{response.status}")
            raw_bytes = await read_bounded_http_body(response, config)
            return build_response_envelope(
                config=config,
                license_number=license_number,
                source_url=str(response.url),
                status=response.status,
                content_type=response.headers.get("Content-Type"),
                raw_bytes=raw_bytes,
            )

    return _fetch


class _RequestPacer:
    def __init__(self, interval_seconds: float) -> None:
        self._interval = max(0.0, interval_seconds)
        self._lock = asyncio.Lock()
        self._next_allowed = 0.0

    async def wait_turn(self) -> None:
        """Space outbound HTTP requests by the configured minimum interval."""
        if self._interval <= 0:
            return
        async with self._lock:
            now = time.monotonic()
            delay = self._next_allowed - now
            if delay > 0:
                await asyncio.sleep(delay)
                now = time.monotonic()
            self._next_allowed = now + self._interval


def create_http_session(config: HttpProfileAcquisitionConfig, concurrency: int) -> aiohttp.ClientSession:
    """Create one pooled aiohttp ClientSession respecting the source's cookie and timeout policy."""
    limit = 2 if config.isolate_worker_sessions else concurrency
    connector = aiohttp.TCPConnector(limit=limit, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(
        total=config.timeout_total_seconds,
        connect=config.timeout_connect_seconds,
        sock_read=config.timeout_sock_read_seconds,
    )
    cookie_jar = (
        aiohttp.CookieJar() if (config.use_cookie_jar or config.isolate_worker_sessions) else aiohttp.DummyCookieJar()
    )
    return aiohttp.ClientSession(
        connector=connector,
        timeout=timeout,
        headers=_DEFAULT_HEADERS,
        cookie_jar=cookie_jar,
        trust_env=False,
    )


async def _fetch_with_retries(
    session: aiohttp.ClientSession | None,
    root: Mapping[str, Any],
    *,
    config: HttpProfileAcquisitionConfig,
    fetcher: HttpProfileFetcher,
    pacer: _RequestPacer,
) -> dict[str, Any]:
    for attempt in range(1, config.max_attempts + 1):
        await pacer.wait_turn()
        try:
            if config.isolate_worker_sessions:
                async with create_http_session(config, 1) as isolated_session:
                    return await fetcher(isolated_session, root)
            if session is None:
                raise RuntimeError(f"{config.error_prefix}_missing_http_session")
            return await fetcher(session, root)
        except (aiohttp.ClientError, TimeoutError, _TransientHttpProfileError) as exc:
            if attempt >= config.max_attempts:
                raise
            delay = (
                exc.retry_after_seconds
                if isinstance(exc, _TransientHttpProfileError) and exc.retry_after_seconds is not None
                else config.retry_delays[min(attempt - 1, len(config.retry_delays) - 1)]
            )
            await asyncio.sleep(delay)
    raise RuntimeError(f"{config.error_prefix}_fetch_exhausted")


async def acquire_http_profile_chunk(
    roots_chunk: list[dict[str, Any]],
    profiles_dir: Path,
    *,
    config: HttpProfileAcquisitionConfig,
    session: aiohttp.ClientSession | None,
    fetcher: HttpProfileFetcher,
    semaphore: asyncio.Semaphore,
    pacer: _RequestPacer,
    retained_dir: Path | None = None,
) -> tuple[list[tuple[dict[str, Any], dict[str, Any]]], int, int]:
    """Acquire or reuse retained HTTP responses for one chunk of license roots."""
    _reject_symlinks(profiles_dir)
    profiles_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    reused_count = 0
    fetched_count = 0

    async def _one(root: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], bool]:
        license_number = str(root["license_number"])
        filename = _response_filename(license_number, config.error_prefix)
        target_path = profiles_dir / filename
        cached = read_cached_http_response(target_path, license_number=license_number, config=config)
        if cached is not None:
            return root, cached, True
        if retained_dir is not None:
            prior = read_cached_http_response(retained_dir / filename, license_number=license_number, config=config)
            if prior is not None:
                write_new_json(target_path, prior)
                return root, prior, True
        async with semaphore:
            envelope = await _fetch_with_retries(session, root, config=config, fetcher=fetcher, pacer=pacer)
        write_new_json(target_path, envelope)
        return root, envelope, False

    tasks = [asyncio.create_task(_one(root)) for root in roots_chunk]
    try:
        chunk_results = await asyncio.gather(*tasks)
    except BaseException:
        pending_tasks = [worker_task for worker_task in tasks if not worker_task.done()]
        for worker_task in pending_tasks:
            worker_task.cancel()
        if pending_tasks:
            await asyncio.gather(*pending_tasks, return_exceptions=True)
        raise
    pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for root, envelope, was_reused in chunk_results:
        pairs.append((root, envelope))
        if was_reused:
            reused_count += 1
        else:
            fetched_count += 1
    return pairs, fetched_count, reused_count
