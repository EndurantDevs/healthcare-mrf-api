# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Raw artifact download and JSON materialization helpers for PTG2."""

from __future__ import annotations

import asyncio
import concurrent.futures
import datetime
import gzip
import hashlib
import ipaddress
import itertools
import logging
import math
import os
import re
import sys
import tempfile
import threading
import time
import zipfile
import zlib
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Mapping
from urllib.parse import parse_qsl, unquote, urljoin, urlsplit

import aiohttp
from aiohttp.abc import AbstractResolver, ResolveResult
from curl_cffi import CurlECode, CurlHttpVersion, CurlOpt
from curl_cffi.requests import AsyncSession
from curl_cffi.requests.exceptions import RequestException
from yarl import URL

from process.formulary_fhir.async_safety import drain_operation
from process.hospital_price_transport import (
    active_hospital_download_policy,
    await_response_headers,
    parse_retry_after_seconds,
)
from process.ptg_parts.artifact_streams import logical_artifact_identity, stream_logical_artifact
from process.ptg_parts.artifacts import (
    PTG2ArtifactStore,
    _hash_existing_file_into,
    _is_strong_etag,
    _load_completed_ranges,
    _range_sidecar_path,
    _safe_url_suffix,
    _write_completed_ranges,
    choose_reusable_raw_artifact,
    ptg2_temp_parent,
    sha256_file,
)
from process.ptg_parts.canonical import canonicalize_url, semantic_hash
from process.ptg_parts.config import (
    PTG2_DEFAULT_DOWNLOAD_TASKS,
    PTG2_DOWNLOAD_TASKS_ENV,
    PTG2_KEEP_PARTIAL_ENV,
    PTG2_RANGE_DOWNLOADS_ENV,
    _download_progress_interval_bytes,
    _download_retry_count,
    _download_retry_delay_seconds,
    _env_bool,
    _env_int,
    _range_download_chunk_bytes,
    _range_download_min_bytes,
    _range_download_tasks,
)
from process.ptg_parts.domain import (
    PTG2_ARTIFACT_LOGICAL_JSON,
    PTG2_ARTIFACT_RAW,
    PTG2ArtifactStageObservation,
    PTG2DownloadedJob,
    PTG2HeadMetadata,
    PTG2LogicalArtifact,
    PTG2RawArtifact,
)
from process.ptg_parts.download_size_guard import (
    COMPRESSED_MAGIC_PEEK_BYTES,
    DownloadSizeGuard,
    UncompressedDownloadEscalationRequired,
    _DownloadSizeLimitError,
    is_identity_content_encoding,
)
from process.ptg_parts.frozen_rate_files import (
    FrozenRateFileMismatchError,
    validate_frozen_artifacts,
)
from process.ptg_parts.input_artifact_retention import (
    PTG2VerifiedArtifactStage,
    _capture_streamed_artifact_stage,
    async_named_artifact_lock,
    bind_artifact_lease,
    current_artifact_lease_id,
    protect_artifact_path,
    protect_artifact_prefix,
    protect_existing_artifact,
    publish_artifact_file,
    publish_verified_artifact_stage,
)
from process.ptg_parts.live_progress import (
    current_live_progress_context,
    reset_live_progress_context,
    set_live_progress_context,
    write_live_progress,
)
from process.ptg_parts.progress import _scale_stage_progress_pct
from process.ptg_parts.screen import _emit_screen_line
from process.url_security import (
    UnsafeUrlError,
    assert_public_ip,
    assert_safe_url,
    resolve_safe_url,
)

logger = logging.getLogger(__name__)

# Default streaming cap for control-triggered PTG downloads (bulk MRF artifacts can be
# very large, so this is generous; HLTHPRT_FETCH_MAX_BYTES tightens it per deployment).
PTG2_DEFAULT_MAX_BYTES = 64 * 1024 * 1024 * 1024
_REDIRECT_STATUSES = {301, 302, 303, 307, 308}
_MAX_REDIRECTS = 10
_GZIP_INTEGRITY_CHUNK_BYTES = 8 * 1024 * 1024
_SingleGetResult = tuple[
    Any,
    int,
    str | None,
    int | None,
    str | None,
    str | None,
    int | None,
    str | None,
    str | None,
]
_GZIP_REUSE_VALIDATE_MAX_BYTES_ENV = "HLTHPRT_PTG2_REUSE_GZIP_VALIDATE_MAX_BYTES"
_GZIP_VALIDATE_FRESH_ENV = "HLTHPRT_PTG2_VALIDATE_FRESH_GZIP"
INCOMPLETE_TLS_CHAIN_HOSTS_ENV = "HLTHPRT_INCOMPLETE_TLS_CHAIN_HOSTS"
DEFAULT_INCOMPLETE_TLS_CHAIN_HOSTS = frozenset(
    {
        "api.midlandschoice.com",
        "franciscanchildrens.org",
        "franciscans.childrenshospital.org",
        "www.alamedahealthsystem.org",
        "www.hhcsinc.org",
    }
)
_CONTENT_RANGE_PATTERN = re.compile(r"bytes\s+(\d+)-(\d+)/(\d+)$", re.IGNORECASE)
_ARTIFACT_FILENAME_QUERY_KEYS = frozenset({"file", "filename", "file_name", "name"})
_HTTP_USER_AGENT = "HealthPorta-MRF/1.0"
_BROWSER_CONNECT_TIMEOUT_SECONDS = 60
_BROWSER_READ_TIMEOUT_SECONDS = 600
_BROWSER_STREAM_LOW_SPEED_TIMEOUT_SECONDS = _BROWSER_CONNECT_TIMEOUT_SECONDS + _BROWSER_READ_TIMEOUT_SECONDS


class _PublicResolver(AbstractResolver):
    """Reject DNS-rebinding targets before aiohttp opens a connection."""

    def __init__(self) -> None:
        self._resolver = aiohttp.DefaultResolver()

    async def resolve(self, host: str, port: int = 0, family: int = 0) -> list[ResolveResult]:
        """Resolve a host and reject every non-public answer."""
        addresses = await self._resolver.resolve(host, port, family)
        for address in addresses:
            assert_public_ip(ipaddress.ip_address(address["host"]))
        return addresses

    async def close(self) -> None:
        """Close the delegated aiohttp resolver."""
        await self._resolver.close()


def _public_connector() -> aiohttp.TCPConnector:
    return aiohttp.TCPConnector(resolver=_PublicResolver())


def _download_session(
    timeout: aiohttp.ClientTimeout,
    user_agent: str | None = None,
) -> aiohttp.ClientSession:
    return aiohttp.ClientSession(
        timeout=timeout,
        connector=_public_connector(),
        headers={"User-Agent": user_agent or _HTTP_USER_AGENT},
        max_field_size=64 * 1024,
    )


def _user_agent_kwargs(user_agent: str | None) -> dict[str, str]:
    return {"user_agent": user_agent} if user_agent else {}


@dataclass
class RangeDownloadProgress:
    completed_bytes: int
    next_progress_bytes: int


class _UnsafeRangeResponseError(RuntimeError):
    pass


class _UnexpectedArtifactContainerError(RuntimeError):
    pass


@dataclass(frozen=True)
class PTG2ArtifactStageCounts:
    """Identity-only counters for completed raw and logical artifact stages."""

    artifacts_observed: int
    raw_artifacts_total: int
    raw_artifacts_reused: int
    raw_artifacts_unique: int
    raw_artifacts_duplicate_identities: int
    logical_artifacts_total: int
    logical_artifacts_reused: int
    logical_artifacts_unique: int
    logical_artifacts_duplicate_identities: int
    logical_artifacts_deferred_hashes: int

    @property
    def is_reuse_detected(self) -> bool:
        """Return whether any completed stage selected retained work."""

        return bool(self.raw_artifacts_reused or self.logical_artifacts_reused)


class PTG2ArtifactStageFreshnessError(RuntimeError):
    """Raised when a fresh artifact tracker observes repeated stage work."""

    def __init__(
        self,
        counts: PTG2ArtifactStageCounts,
        artifact_kind: str,
        reason: str,
    ):
        super().__init__(f"fresh PTG artifact stage repeated {artifact_kind} work: {reason}")
        self.counts = counts
        self.artifact_kind = artifact_kind
        self.reason = reason


class PTG2FreshArtifactStageTracker:
    """Collect safe stage proof with constant-time thread-safe updates."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._raw_total = 0
        self._raw_reused = 0
        self._raw_identities: set[str] = set()
        self._logical_total = 0
        self._logical_reused = 0
        self._logical_identities: set[str] = set()
        self._logical_deferred = 0

    def observe(self, observation: PTG2ArtifactStageObservation) -> None:
        """Record one completed stage and fail immediately on retained work."""

        self._validate_observation(observation)
        with self._lock:
            if observation.artifact_kind == PTG2_ARTIFACT_RAW:
                is_duplicate_identity = observation.identity_sha256 in self._raw_identities
                self._raw_total += 1
                self._raw_reused += int(observation.reused)
                self._raw_identities.add(observation.identity_sha256)
            else:
                is_duplicate_identity = observation.identity_sha256 in self._logical_identities
                self._logical_total += 1
                self._logical_reused += int(observation.reused)
                self._logical_identities.add(observation.identity_sha256)
                self._logical_deferred += int(observation.logical_hash_deferred)
            counts = self._snapshot_locked()
        if observation.reused or is_duplicate_identity:
            raise PTG2ArtifactStageFreshnessError(
                counts,
                observation.artifact_kind,
                "reused" if observation.reused else "duplicate_identity",
            )

    def snapshot(self) -> PTG2ArtifactStageCounts:
        """Return typed aggregate proof without exposing artifact identities."""

        with self._lock:
            return self._snapshot_locked()

    @staticmethod
    def _validate_observation(observation: PTG2ArtifactStageObservation) -> None:
        if observation.artifact_kind not in {
            PTG2_ARTIFACT_RAW,
            PTG2_ARTIFACT_LOGICAL_JSON,
        }:
            raise ValueError("PTG artifact stage kind is invalid")
        identity = observation.identity_sha256
        if (
            not isinstance(identity, str)
            or len(identity) != 64
            or any(character not in "0123456789abcdef" for character in identity)
        ):
            raise ValueError("PTG artifact stage identity must be canonical SHA-256")
        if type(observation.byte_count) is not int or observation.byte_count < 0:
            raise ValueError("PTG artifact stage byte count must be non-negative")
        if type(observation.reused) is not bool:
            raise ValueError("PTG artifact stage reused flag must be boolean")
        if type(observation.logical_hash_deferred) is not bool:
            raise ValueError("PTG artifact deferred-hash flag must be boolean")

    def _snapshot_locked(self) -> PTG2ArtifactStageCounts:
        raw_unique = len(self._raw_identities)
        logical_unique = len(self._logical_identities)
        return PTG2ArtifactStageCounts(
            artifacts_observed=self._raw_total,
            raw_artifacts_total=self._raw_total,
            raw_artifacts_reused=self._raw_reused,
            raw_artifacts_unique=raw_unique,
            raw_artifacts_duplicate_identities=max(self._raw_total - raw_unique, 0),
            logical_artifacts_total=self._logical_total,
            logical_artifacts_reused=self._logical_reused,
            logical_artifacts_unique=logical_unique,
            logical_artifacts_duplicate_identities=max(
                self._logical_total - logical_unique,
                0,
            ),
            logical_artifacts_deferred_hashes=self._logical_deferred,
        )


PTG2ArtifactStageObserver = Callable[[PTG2ArtifactStageObservation], None]


def _validate_content_range(
    response: aiohttp.ClientResponse,
    *,
    url: str,
    expected_start: int,
    expected_end: int,
    expected_total: int,
) -> None:
    content_range = (response.headers.get("Content-Range") or "").strip()
    match = _CONTENT_RANGE_PATTERN.fullmatch(content_range)
    actual = tuple(int(value) for value in match.groups()) if match else None
    expected = (expected_start, expected_end, expected_total)
    if actual != expected:
        raise _UnsafeRangeResponseError(
            f"Range download for {url} returned Content-Range {content_range!r}, "
            f"expected 'bytes {expected_start}-{expected_end}/{expected_total}'"
        )


def _validate_range_response(
    response: aiohttp.ClientResponse,
    *,
    url: str,
    expected_start: int,
    expected_end: int,
    expected_total: int,
    expected_etag: str,
    require_response_etag: bool = False,
) -> None:
    if response.status != 206:
        raise _UnsafeRangeResponseError(f"Range download not supported for {url}: status {response.status}")
    _validate_content_range(
        response,
        url=url,
        expected_start=expected_start,
        expected_end=expected_end,
        expected_total=expected_total,
    )
    response_etag = response.headers.get("ETag")
    etag_mismatch = (
        response_etag != expected_etag
        if require_response_etag
        else bool(response_etag and response_etag != expected_etag)
    )
    if etag_mismatch:
        raise _UnsafeRangeResponseError(
            f"Range download for {url} changed ETag from {expected_etag!r} to {response_etag!r}"
        )


def _reset_partial_download(path: Path) -> None:
    path.unlink(missing_ok=True)
    _range_sidecar_path(path).unlink(missing_ok=True)


def _validated_resume_offset(path: Path, *, total_bytes: int | None, etag: str | None) -> int:
    if not path.exists() or not total_bytes or not _is_strong_etag(etag):
        return 0
    completed_ranges = _load_completed_ranges(
        _range_sidecar_path(path),
        total_bytes=total_bytes,
        etag=etag,
    )
    size = path.stat().st_size
    if 0 < size < total_bytes and completed_ranges == {(0, size - 1)}:
        return size
    return 0


def _incomplete_tls_chain_hosts() -> set[str]:
    raw = os.getenv(INCOMPLETE_TLS_CHAIN_HOSTS_ENV)
    if raw is None:
        return set(DEFAULT_INCOMPLETE_TLS_CHAIN_HOSTS)
    return {value.strip().lower() for value in re.split(r"[, ]+", raw) if value.strip()}


def _request_ssl_kwargs(url: str | None) -> dict[str, object]:
    parsed = urlsplit(str(url or "").strip())
    host = (parsed.hostname or "").lower()
    if parsed.scheme == "https" and host in _incomplete_tls_chain_hosts():
        return {"ssl": False}
    return {}


def _artifact_name_candidates(url: str, path: str | Path) -> tuple[str, ...]:
    parsed_url = urlsplit(url)
    query_names = tuple(
        value
        for key, value in parse_qsl(parsed_url.query, keep_blank_values=False)
        if key.casefold() in _ARTIFACT_FILENAME_QUERY_KEYS
    )
    return (*query_names, parsed_url.path, str(path))


def _expected_artifact_container(url: str, path: str | Path) -> str | None:
    for artifact_name in _artifact_name_candidates(url, path):
        candidate_path = urlsplit(artifact_name).path or artifact_name
        suffixes = {suffix.lower() for suffix in Path(candidate_path).suffixes}
        if ".zip" in suffixes:
            return "zip"
        if ".gz" in suffixes:
            return "gzip"
    return None


def _is_expected_gzip_artifact(url: str, path: str | Path) -> bool:
    return _expected_artifact_container(url, path) == "gzip"


def _gzip_magic_error(url: str, path: str | Path) -> str | None:
    if not _is_expected_gzip_artifact(url, path):
        return None
    artifact_path = Path(path)
    try:
        with artifact_path.open("rb") as fp:
            magic = fp.read(2)
    except OSError as exc:
        return f"raw gzip artifact is not readable: {exc}"
    if magic != b"\x1f\x8b":
        return f"raw artifact for gzip URL does not have a gzip header: {artifact_path}"
    return None


def _gzip_reuse_validate_max_bytes() -> int:
    return _env_int(_GZIP_REUSE_VALIDATE_MAX_BYTES_ENV, 2 * 1024 * 1024 * 1024)


def _gzip_integrity_error(url: str, path: str | Path, *, max_bytes: int | None = None) -> str | None:
    magic_error = _gzip_magic_error(url, path)
    if magic_error:
        return magic_error
    if not _is_expected_gzip_artifact(url, path):
        return None
    artifact_path = Path(path)
    if max_bytes is not None and max_bytes >= 0:
        try:
            if artifact_path.stat().st_size > max_bytes:
                return None
        except OSError as exc:
            return f"raw gzip artifact is not readable: {exc}"
    try:
        with gzip.open(artifact_path, "rb") as fp:
            for chunk in iter(lambda: fp.read(_GZIP_INTEGRITY_CHUNK_BYTES), b""):
                if not chunk:
                    break
    except (EOFError, OSError, zlib.error) as exc:
        return f"raw gzip artifact failed integrity check: {exc}"
    return None


def _zip_container_error(url: str, path: str | Path) -> str | None:
    if _expected_artifact_container(url, path) != "zip":
        return None
    artifact_path = Path(path)
    try:
        with zipfile.ZipFile(artifact_path) as archive:
            if not any(not member.is_dir() for member in archive.infolist()):
                return f"raw ZIP artifact has no file members: {artifact_path}"
    except (OSError, zipfile.BadZipFile, zipfile.LargeZipFile) as exc:
        return f"raw artifact for ZIP reference is not a readable ZIP container: {exc}"
    return None


def _artifact_container_error(
    url: str,
    path: str | Path,
    *,
    validate_gzip_integrity: bool = False,
    gzip_max_bytes: int | None = None,
) -> str | None:
    container_kind = _expected_artifact_container(url, path)
    if container_kind == "gzip":
        if validate_gzip_integrity:
            return _gzip_integrity_error(url, path, max_bytes=gzip_max_bytes)
        return _gzip_magic_error(url, path)
    if container_kind == "zip":
        return _zip_container_error(url, path)
    return None


def _raise_for_unexpected_artifact_container(url: str, path: str | Path) -> None:
    container_error = _artifact_container_error(url, path)
    if container_error:
        raise _UnexpectedArtifactContainerError(container_error)


async def _assert_safe_url_for_policy(url: str, policy: Any | None) -> None:
    if policy is None:
        await assert_safe_url(url)
        return
    await asyncio.wait_for(assert_safe_url(url), timeout=policy.connect_timeout_seconds)


async def _resolve_safe_url_for_policy(url: str, policy: Any | None) -> tuple[str, int, tuple[str, ...]]:
    if policy is None:
        return await resolve_safe_url(url)
    return await asyncio.wait_for(resolve_safe_url(url), timeout=policy.connect_timeout_seconds)


async def _request_with_ssl_policy(
    session: aiohttp.ClientSession,
    method: str,
    request_url: URL | str,
    request_options_map: dict[str, Any],
    *,
    current_url: str,
    force_tls_verification: bool,
    policy: Any | None,
) -> aiohttp.ClientResponse:
    if policy is None:
        if force_tls_verification:
            request_options_map["ssl"] = True
        else:
            request_options_map.update(_request_ssl_kwargs(current_url))
        return await session.request(method, request_url, allow_redirects=False, **request_options_map)
    selected_ssl = policy.ssl_for_url(current_url)
    request_options_map["ssl"] = selected_ssl
    try:
        return await await_response_headers(
            session.request(method, request_url, allow_redirects=False, **request_options_map),
            policy.header_timeout_seconds,
        )
    except Exception as exc:
        fallback_ssl = policy.fallback_ssl_for_tls_error(current_url, selected_ssl, exc)
        if fallback_ssl is None:
            raise
        request_options_map["ssl"] = fallback_ssl
        return await await_response_headers(
            session.request(method, request_url, allow_redirects=False, **request_options_map),
            policy.header_timeout_seconds,
        )


async def _open_validated_request(
    session: aiohttp.ClientSession,
    method: str,
    url: str,
    *,
    validated_redirects: bool = True,
    force_tls_verification: bool = False,
    policy: Any | None = None,
    **kwargs,
) -> aiohttp.ClientResponse:
    current_url = str(url)
    current_method = method.upper()
    should_preserve_url_bytes = False
    active_policy = policy if policy is not None else active_hospital_download_policy()
    for _ in range(_MAX_REDIRECTS + 1):
        await _assert_safe_url_for_policy(current_url, active_policy)
        request_options_map = dict(kwargs)
        request_url = URL(current_url, encoded=True) if should_preserve_url_bytes else current_url
        response = await _request_with_ssl_policy(
            session,
            current_method,
            request_url,
            request_options_map,
            current_url=current_url,
            force_tls_verification=force_tls_verification,
            policy=active_policy,
        )
        if response.status not in _REDIRECT_STATUSES or not validated_redirects:
            try:
                await _assert_safe_url_for_policy(str(response.url), active_policy)
            except BaseException:
                response.release()
                raise
            return response
        location = response.headers.get("Location")
        response.release()
        if not location:
            raise RuntimeError(f"redirect target is missing for {current_url}")
        next_url = urljoin(str(response.url), location)
        await _assert_safe_url_for_policy(next_url, active_policy)
        current_url = next_url
        should_preserve_url_bytes = True
        if response.status == 303 and current_method != "HEAD":
            current_method = "GET"
            kwargs.pop("data", None)
            kwargs.pop("json", None)
    raise RuntimeError(f"too many redirects for {url}")


@asynccontextmanager
async def _validated_request(
    session: aiohttp.ClientSession,
    method: str,
    url: str,
    **kwargs,
):
    response = await _open_validated_request(session, method, url, **kwargs)
    try:
        yield response
    finally:
        response.release()


def _format_eta_seconds(seconds: float | None) -> str:
    if seconds is None or seconds < 0 or not math.isfinite(seconds):
        return "unknown"
    return f"{seconds:.0f}"


@dataclass(frozen=True)
class _DownloadProgressMetrics:
    elapsed: float
    mib_per_second: float
    percent: float
    eta_seconds: float
    total_text: str
    eta_text: str


def _download_progress_metrics(
    *,
    bytes_read: int,
    total_bytes: int | None,
    started_at: float,
) -> _DownloadProgressMetrics:
    elapsed = max(time.monotonic() - started_at, 0.0)
    mib_per_second = (bytes_read / (1024 * 1024)) / elapsed if elapsed > 0 else 0.0
    if total_bytes and total_bytes > 0:
        percent = min((bytes_read / total_bytes) * 100, 100.0)
        eta_seconds = (
            ((total_bytes - bytes_read) / (1024 * 1024)) / mib_per_second
            if mib_per_second > 0 and total_bytes > bytes_read
            else 0.0
        )
        return _DownloadProgressMetrics(
            elapsed,
            mib_per_second,
            percent,
            eta_seconds,
            str(total_bytes),
            _format_eta_seconds(eta_seconds),
        )
    return _DownloadProgressMetrics(
        elapsed,
        mib_per_second,
        0.0,
        0.0,
        "unknown",
        "unknown",
    )


def _publish_download_live_progress(
    *,
    url: str,
    bytes_read: int,
    total_bytes: int | None,
    metrics: _DownloadProgressMetrics,
    live_context: Mapping[str, Any],
) -> None:
    display_label = _download_progress_target(url, live_context)
    overall_pct = _scale_stage_progress_pct(
        metrics.percent,
        live_context.get("overall_progress_start_pct"),
        live_context.get("overall_progress_end_pct"),
    )
    held_run_pct = _coerce_download_float(live_context.get("run_progress_hold_pct"))
    pct = held_run_pct if held_run_pct is not None else overall_pct if overall_pct is not None else metrics.percent
    aggregate_stage_pct = 0.0 if held_run_pct is not None else metrics.percent
    phase_detail = (
        f"download {metrics.percent:.2f}% ({bytes_read / (1024**2):.1f} MiB/{(total_bytes or 0) / (1024**2):.1f} MiB)"
        if total_bytes and total_bytes > 0
        else f"downloaded {bytes_read / (1024**2):.1f} MiB"
    )
    write_live_progress(
        phase="download",
        stage_id=str(live_context.get("stage_id") or "download"),
        stage_ordinal=live_context.get("stage_ordinal") or 2,
        stage_pct=aggregate_stage_pct,
        unit="bytes",
        basis="compressed_bytes",
        denominator_state="known" if total_bytes else "unknown",
        done=bytes_read,
        total=total_bytes,
        work_done=bytes_read,
        work_total=total_bytes,
        pct=pct,
        phase_pct=metrics.percent,
        rate={"mib_s": metrics.mib_per_second},
        throughput={
            "unit": "mib_per_second",
            "value": metrics.mib_per_second,
        },
        eta_seconds=(metrics.eta_seconds if total_bytes and total_bytes > 0 else None),
        message=f"downloading {display_label}",
        detail=phase_detail,
        label=display_label,
        file_index=live_context.get("file_index"),
        file_count=live_context.get("file_count"),
        file_name=live_context.get("file_name"),
    )


def _emit_download_progress(
    *,
    url: str,
    bytes_read: int,
    total_bytes: int | None,
    started_at: float,
    done: bool,
) -> None:
    """Publish one weighted compressed-download progress observation."""

    metrics = _download_progress_metrics(
        bytes_read=bytes_read,
        total_bytes=total_bytes,
        started_at=started_at,
    )
    live_context = current_live_progress_context()
    display_target = _download_progress_target(url, live_context)
    target_field = "label" if live_context.get("private_source") else "url"
    line = (
        "PTG2_DOWNLOAD_PROGRESS"
        f"\t{target_field}={display_target}"
        f"\tbytes={bytes_read}"
        f"\ttotal_bytes={metrics.total_text}"
        f"\tpercent={metrics.percent:.2f}"
        f"\tmib_s={metrics.mib_per_second:.2f}"
        f"\telapsed_seconds={metrics.elapsed:.0f}"
        f"\teta_seconds={metrics.eta_text}"
        f"\tdone={'true' if done else 'false'}"
    )
    _emit_screen_line(line, stderr=True)
    logger.info(line)
    _publish_download_live_progress(
        url=url,
        bytes_read=bytes_read,
        total_bytes=total_bytes,
        metrics=metrics,
        live_context=live_context,
    )


def _coerce_download_float(value: Any) -> float | None:
    try:
        result = float(value)
    except TypeError, ValueError:
        return None
    return result if math.isfinite(result) else None


def _safe_download_label(url: str) -> str:
    parsed = urlsplit(str(url))
    if parsed.scheme and parsed.netloc:
        tail = parsed.path.rsplit("/", 1)[-1]
        return f"{parsed.netloc}/{tail}" if tail else parsed.netloc
    return str(url)[:128]


def _download_progress_target(
    url: str,
    live_context: Mapping[str, Any] | None = None,
) -> str:
    """Return a private opaque label or the ordinary safe URL label."""

    context = live_context if isinstance(live_context, Mapping) else current_live_progress_context()
    if context.get("private_source"):
        return str(context.get("file_name") or "frozen-part")[:128]
    return _safe_download_label(url)


def _download_retry_error_label(error: Exception) -> str:
    """Return an opaque private-source retry reason or the ordinary detail."""

    if current_live_progress_context().get("private_source"):
        return type(error).__name__
    return str(error)


async def _wait_before_download_retry(
    url: str,
    error: Exception,
    attempt: int,
    byte_count: int,
    *,
    delay_override: float | None = None,
) -> None:
    delay = delay_override if delay_override is not None else _download_retry_delay_seconds() * (2**attempt)
    message = (
        f"PTG2_DOWNLOAD_RETRY target={_download_progress_target(url)} "
        f"bytes={byte_count} "
        f"attempt={attempt + 1} next_attempt={attempt + 2} "
        f"delay_seconds={delay:.2f} "
        f"error={_download_retry_error_label(error)}"
    )
    _emit_screen_line(message, stderr=True)
    logger.debug(message)
    if delay > 0:
        await asyncio.sleep(delay)


def _progress_job_index(job: dict[str, Any]) -> int:
    try:
        return max(int(job.get("_ptg_progress_index") or 0), 0)
    except TypeError, ValueError:
        return 0


def _progress_job_total(job: dict[str, Any], default: int) -> int:
    try:
        return max(int(job.get("_ptg_progress_total") or default), 1)
    except TypeError, ValueError:
        return max(default, 1)


async def fetch_head_metadata(
    url: str,
    timeout_seconds: int = 30,
    user_agent: str | None = None,
) -> PTG2HeadMetadata:
    """Return safe HTTP HEAD metadata, tolerating unavailable HEAD requests."""
    policy = active_hospital_download_policy()
    await _assert_safe_url_for_policy(url, policy)
    timeout = (
        policy.head_timeout()
        if policy is not None
        else aiohttp.ClientTimeout(total=timeout_seconds, connect=min(timeout_seconds, 10))
    )
    try:
        async with _download_session(timeout, user_agent) as session:
            async with _validated_request(session, "HEAD", url, policy=policy) as response:
                response_headers_by_name = response.headers
                length = response_headers_by_name.get("Content-Length")
                return PTG2HeadMetadata(
                    url=str(response.url),
                    status=response.status,
                    etag=response_headers_by_name.get("ETag"),
                    content_length=int(length) if length and length.isdigit() else None,
                    last_modified=response_headers_by_name.get("Last-Modified"),
                    content_encoding=response_headers_by_name.get("Content-Encoding"),
                    content_type=response_headers_by_name.get("Content-Type"),
                    supports_head=response.status < 400,
                )
    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
        if policy is not None and policy.is_terminal_head_error(exc):
            _ensure_download_body_marker(exc, 0)
            raise
        return PTG2HeadMetadata(url=url, supports_head=False)


async def _parse_range_probe_response(
    response: aiohttp.ClientResponse,
    *,
    validator: str | None,
    bounded: bool,
    policy: Any | None,
) -> tuple[bool, int | None, str | None, str | None]:
    if response.status != 206:
        if policy is not None and policy.is_terminal_range_probe_status(response.status):
            response.raise_for_status()
        return False, None, None, None
    if not _is_identity_content_encoding(response.headers.get("Content-Encoding")):
        return False, None, None, None
    content_range = response.headers.get("Content-Range") or ""
    match = _CONTENT_RANGE_PATTERN.fullmatch(content_range.strip())
    if not match:
        return False, None, None, None
    range_start, range_end, range_total = int(match.group(1)), int(match.group(2)), int(match.group(3))
    probe_size = await _range_probe_size(response, bounded=bounded)
    if (range_start, range_end) != (0, 0) or probe_size != 1:
        return False, None, None, None
    response_etag = response.headers.get("ETag")
    if validator and response_etag and response_etag != validator:
        return False, None, None, None
    strong_validator = validator or (response_etag if _is_strong_etag(response_etag) else None)
    return True, range_total, strong_validator, str(response.url)


async def _probe_http_range_support(
    url: str,
    etag: str | None = None,
    user_agent: str | None = None,
    proxy_url: str | None = None,
) -> tuple[bool, int | None, str | None, str | None]:
    if proxy_url is not None and urlsplit(url).scheme != "https":
        raise UnsafeUrlError("proxied range transport requires HTTPS")
    policy = active_hospital_download_policy()
    await _assert_safe_url_for_policy(url, policy)
    timeout = (
        policy.probe_timeout() if policy is not None else aiohttp.ClientTimeout(total=60, connect=30, sock_read=30)
    )
    validator = etag if _is_strong_etag(etag) else None
    headers_by_name = {"Range": "bytes=0-0"}
    if validator:
        headers_by_name["If-Match"] = validator
    try:
        async with _download_session_for_transport(timeout, user_agent, proxy_url) as session:
            async with _validated_request(
                session,
                "GET",
                url,
                headers=headers_by_name,
                validated_redirects=proxy_url is None,
                force_tls_verification=proxy_url is not None,
                policy=policy,
                **_proxy_request_kwargs(proxy_url),
            ) as response:
                return await _parse_range_probe_response(
                    response,
                    validator=validator,
                    bounded=proxy_url is not None,
                    policy=policy,
                )
    except Exception as exc:
        if policy is not None and policy.is_terminal_range_probe_error(exc):
            _ensure_download_body_marker(exc, 0)
            raise
        return False, None, None, None


async def _read_range_magic_prefix_response(
    response: aiohttp.ClientResponse,
    *,
    url: str,
    etag: str,
    total_bytes: int,
    peek_end: int,
    require_response_etag: bool,
) -> tuple[bytes, str | None, str | None] | None:
    content_encoding = response.headers.get("Content-Encoding")
    if not _is_identity_content_encoding(content_encoding):
        raise _DownloadSizeLimitError(f"PTG2 max-bytes guard exceeded for {url}")
    _validate_range_response(
        response,
        url=url,
        expected_start=0,
        expected_end=peek_end,
        expected_total=total_bytes,
        expected_etag=etag,
        require_response_etag=require_response_etag,
    )
    expected_length = peek_end + 1
    prefix = bytearray()
    async for chunk in response.content.iter_chunked(expected_length + 1):
        if not chunk:
            continue
        prefix.extend(chunk)
        if len(prefix) > expected_length:
            return None
    if len(prefix) != expected_length:
        return None
    return bytes(prefix), content_encoding, response.headers.get("Content-Type")


async def _probe_range_magic_prefix(
    url: str,
    *,
    etag: str,
    total_bytes: int,
    user_agent: str | None = None,
    proxy_url: str | None = None,
) -> tuple[bytes, str | None, str | None] | None:
    """Read only the leading magic bytes of a range-capable object for compression checks."""

    if proxy_url is not None and urlsplit(url).scheme != "https":
        raise UnsafeUrlError("proxied range transport requires HTTPS")
    policy = active_hospital_download_policy()
    await _assert_safe_url_for_policy(url, policy)
    timeout = (
        policy.probe_timeout() if policy is not None else aiohttp.ClientTimeout(total=60, connect=30, sock_read=30)
    )
    peek_end = min(total_bytes - 1, COMPRESSED_MAGIC_PEEK_BYTES - 1)
    headers_by_name = {"Range": f"bytes=0-{peek_end}", "If-Match": etag}
    try:
        async with _download_session_for_transport(timeout, user_agent, proxy_url) as session:
            async with _validated_request(
                session,
                "GET",
                url,
                headers=headers_by_name,
                validated_redirects=proxy_url is None,
                force_tls_verification=proxy_url is not None,
                policy=policy,
                **_proxy_request_kwargs(proxy_url),
            ) as response:
                return await _read_range_magic_prefix_response(
                    response,
                    url=url,
                    etag=etag,
                    total_bytes=total_bytes,
                    peek_end=peek_end,
                    require_response_etag=proxy_url is not None,
                )
    except UnsafeUrlError, _DownloadSizeLimitError:
        raise
    except Exception as exc:
        if policy is not None and policy.is_terminal_range_probe_error(exc):
            _ensure_download_body_marker(exc, 0)
            raise
        return None


async def _range_probe_size(
    response: aiohttp.ClientResponse,
    *,
    bounded: bool,
) -> int:
    """Return the probe body size without draining an untrusted proxy response."""
    if not bounded:
        return len(await response.content.read())
    byte_count = 0
    async for chunk in response.content.iter_chunked(2):
        byte_count += len(chunk)
        if byte_count > 1:
            break
    return byte_count


@dataclass
class _RangeTransfer:
    received_bytes: int = 0
    counted_bytes: int = 0


@dataclass
class _RangeDownloadContext:
    url: str
    partial_path: Path
    total_bytes: int
    etag: str
    started_at: float
    sidecar_path: Path
    completed_ranges: set[tuple[int, int]]
    progress: RangeDownloadProgress
    lock: asyncio.Lock
    semaphore: asyncio.Semaphore
    response_body_started: bool = False
    policy: Any | None = None

    async def _record_chunk(self, chunk_bytes: int) -> None:
        async with self.lock:
            self.progress.completed_bytes += chunk_bytes
            if self.progress.completed_bytes < self.progress.next_progress_bytes:
                return
            _emit_download_progress(
                url=self.url,
                bytes_read=min(
                    self.progress.completed_bytes,
                    self.total_bytes,
                ),
                total_bytes=self.total_bytes,
                started_at=self.started_at,
                done=False,
            )
            interval = _download_progress_interval_bytes()
            while self.progress.completed_bytes >= self.progress.next_progress_bytes:
                self.progress.next_progress_bytes += interval

    async def _rollback_progress(self, counted_bytes: int) -> None:
        if not counted_bytes:
            return
        interval = _download_progress_interval_bytes()
        async with self.lock:
            self.progress.completed_bytes = max(
                0,
                self.progress.completed_bytes - counted_bytes,
            )
            while (
                self.progress.next_progress_bytes > interval
                and self.progress.completed_bytes < self.progress.next_progress_bytes - interval
            ):
                self.progress.next_progress_bytes -= interval

    async def _mark_completed(
        self,
        byte_range: tuple[int, int],
    ) -> None:
        async with self.lock:
            self.completed_ranges.add(byte_range)
            _write_completed_ranges(
                self.sidecar_path,
                total_bytes=self.total_bytes,
                etag=self.etag,
                completed=self.completed_ranges,
            )

    async def _stream_response(
        self,
        response: aiohttp.ClientResponse,
        *,
        start: int,
        end: int,
        transfer: _RangeTransfer,
    ) -> None:
        offset = start
        descriptor = os.open(self.partial_path, os.O_WRONLY)
        try:
            async for chunk in response.content.iter_chunked(1024 * 1024):
                if not chunk:
                    continue
                self.response_body_started = True
                if offset + len(chunk) - 1 > end:
                    raise _UnsafeRangeResponseError(f"Range download for {self.url} exceeded bytes {start}-{end}")
                os.pwrite(descriptor, chunk, offset)
                offset += len(chunk)
                transfer.received_bytes += len(chunk)
                transfer.counted_bytes += len(chunk)
                await self._record_chunk(len(chunk))
        finally:
            os.close(descriptor)

    async def _fetch_range(
        self,
        session: aiohttp.ClientSession,
        byte_range: tuple[int, int],
        *,
        request_options: Mapping[str, Any] | None = None,
        require_response_etag: bool = False,
    ) -> None:
        start, end = byte_range
        headers_by_name = {
            "Range": f"bytes={start}-{end}",
            "If-Match": self.etag,
        }
        transfer = _RangeTransfer()
        is_completed = False
        try:
            async with _validated_request(
                session,
                "GET",
                self.url,
                headers=headers_by_name,
                **dict(request_options or {}),
            ) as response:
                if require_response_etag and not _is_identity_content_encoding(
                    response.headers.get("Content-Encoding")
                ):
                    raise _UnsafeRangeResponseError(f"Range download for {self.url} returned encoded content")
                _validate_range_response(
                    response,
                    url=self.url,
                    expected_start=start,
                    expected_end=end,
                    expected_total=self.total_bytes,
                    expected_etag=self.etag,
                    require_response_etag=require_response_etag,
                )
                await self._stream_response(
                    response,
                    start=start,
                    end=end,
                    transfer=transfer,
                )
                expected_length = end - start + 1
                if transfer.received_bytes != expected_length:
                    raise RuntimeError(
                        f"Range download for {self.url} returned "
                        f"{transfer.received_bytes} bytes, expected "
                        f"{expected_length}"
                    )
                is_completed = True
                await self._mark_completed(byte_range)
        finally:
            if not is_completed:
                await self._rollback_progress(transfer.counted_bytes)

    async def _bounded_fetch(
        self,
        session: aiohttp.ClientSession,
        byte_range: tuple[int, int],
        *,
        request_options: Mapping[str, Any] | None = None,
        require_response_etag: bool = False,
    ) -> None:
        async with self.semaphore:
            retries = _download_retry_count()
            for attempt in range(retries + 1):
                try:
                    await self._fetch_range(
                        session,
                        byte_range,
                        request_options=request_options,
                        require_response_etag=require_response_etag,
                    )
                    return
                except Exception as exc:
                    delay = _range_retry_delay_seconds(self.policy, exc, attempt, retries)
                    if delay is None:
                        raise
                    message = (
                        f"PTG2_DOWNLOAD_RETRY url={self.url} "
                        f"range={byte_range[0]}-{byte_range[1]} "
                        f"attempt={attempt + 1} next_attempt={attempt + 2} "
                        f"delay_seconds={delay:.2f} error={exc}"
                    )
                    _emit_screen_line(message, stderr=True)
                    logger.debug(message)
                    if delay > 0:
                        await asyncio.sleep(delay)


def _range_retry_delay_seconds(policy: Any | None, exc: Exception, attempt: int, retries: int) -> float | None:
    if policy is not None:
        if isinstance(exc, (UnsafeUrlError, _UnsafeRangeResponseError, _DownloadSizeLimitError)):
            return None
        return policy.retry_delay_seconds(exc, attempt)
    if attempt >= retries:
        return None
    return _download_retry_delay_seconds() * (2**attempt)


def _range_task_limit(policy: Any | None) -> int:
    if policy is not None:
        return max(int(policy.range_download_tasks), 1)
    return _range_download_tasks()


def _prepare_range_download(
    *,
    url: str,
    partial_path: Path,
    total_bytes: int,
    etag: str | None,
    max_bytes: int | None,
    started_at: float,
) -> tuple[_RangeDownloadContext, list[tuple[int, int]]]:
    if not _is_strong_etag(etag):
        raise RuntimeError(f"Range download for {url} requires a strong ETag")
    if max_bytes is not None and total_bytes > max_bytes:
        raise _DownloadSizeLimitError(f"PTG2 max-bytes guard exceeded for {url}")
    chunk_size = _range_download_chunk_bytes()
    ranges = [(start, min(start + chunk_size - 1, total_bytes - 1)) for start in range(0, total_bytes, chunk_size)]
    sidecar_path = _range_sidecar_path(partial_path)
    completed_ranges = _load_completed_ranges(
        sidecar_path,
        total_bytes=total_bytes,
        etag=etag,
    )
    if partial_path.exists() and partial_path.stat().st_size > total_bytes:
        partial_path.unlink(missing_ok=True)
        sidecar_path.unlink(missing_ok=True)
        completed_ranges = set()
    partial_path.parent.mkdir(parents=True, exist_ok=True)
    with open(partial_path, "ab") as partial_file:
        partial_file.truncate(total_bytes)
    completed_bytes = sum(end - start + 1 for start, end in completed_ranges)
    next_progress_bytes = _download_progress_interval_bytes()
    while completed_bytes >= next_progress_bytes:
        next_progress_bytes += _download_progress_interval_bytes()
    policy = active_hospital_download_policy()
    context = _RangeDownloadContext(
        url=url,
        partial_path=partial_path,
        total_bytes=total_bytes,
        etag=str(etag),
        started_at=started_at,
        sidecar_path=sidecar_path,
        completed_ranges=completed_ranges,
        progress=RangeDownloadProgress(
            completed_bytes,
            next_progress_bytes,
        ),
        lock=asyncio.Lock(),
        semaphore=asyncio.Semaphore(_range_task_limit(policy)),
        policy=policy,
    )
    return context, [byte_range for byte_range in ranges if byte_range not in completed_ranges]


async def _run_range_download_tasks(
    context: _RangeDownloadContext,
    pending_ranges: list[tuple[int, int]],
    user_agent: str | None = None,
    proxy_url: str | None = None,
) -> None:
    if proxy_url is not None and urlsplit(context.url).scheme != "https":
        raise UnsafeUrlError("proxied range transport requires HTTPS")
    policy = context.policy
    timeout = (
        policy.range_timeout() if policy is not None else aiohttp.ClientTimeout(total=None, connect=60, sock_read=600)
    )
    request_options = _proxy_request_kwargs(proxy_url)
    if proxy_url:
        request_options["validated_redirects"] = False
        request_options["force_tls_verification"] = True
    if policy is not None:
        request_options["policy"] = policy
    async with _download_session_for_transport(timeout, user_agent, proxy_url) as session:
        range_tasks = [
            asyncio.create_task(
                context._bounded_fetch(
                    session,
                    byte_range,
                    request_options=request_options,
                    require_response_etag=proxy_url is not None,
                )
            )
            for byte_range in pending_ranges
        ]
        try:
            await asyncio.gather(*range_tasks)
        except BaseException as exc:
            for range_task in range_tasks:
                range_task.cancel()
            await asyncio.gather(*range_tasks, return_exceptions=True)
            _ensure_download_body_marker(exc, int(context.response_body_started))
            raise


async def _download_raw_artifact_ranges(
    *,
    url: str,
    partial_path: Path,
    total_bytes: int,
    etag: str | None,
    max_bytes: int | None,
    started_at: float,
    user_agent: str | None = None,
    proxy_url: str | None = None,
) -> None:
    """Download a raw artifact through bounded byte ranges."""

    context, pending_ranges = _prepare_range_download(
        url=url,
        partial_path=partial_path,
        total_bytes=total_bytes,
        etag=etag,
        max_bytes=max_bytes,
        started_at=started_at,
    )
    await _run_range_download_tasks(
        context,
        pending_ranges,
        user_agent,
        proxy_url,
    )
    context.sidecar_path.unlink(missing_ok=True)
    _emit_download_progress(
        url=url,
        bytes_read=total_bytes,
        total_bytes=total_bytes,
        started_at=started_at,
        done=False,
    )


@dataclass
class _SingleGetDownloadState:
    path: Path
    digest: Any
    byte_count: int
    total_bytes: int | None
    validator: str | None
    last_modified: str | None
    next_progress_bytes: int
    response_url: str | None = None
    response_status: int | None = None
    content_encoding: str | None = None
    content_type: str | None = None
    response_body_started: bool = False
    wire_content_length: int | None = None
    magic_prefix: bytearray = field(default_factory=bytearray)


@dataclass(frozen=True)
class _DownloadTransport:
    user_agent: str | None = None
    browser_profile: str | None = None
    proxy_url: str | None = None
    proxy_single_get_max_bytes: int | None = None
    retained_raw_pin: tuple[str, int] | None = None
    policy: Any | None = None
    follow_redirects: bool = False


def _is_identity_content_encoding(value: str | None) -> bool:
    return is_identity_content_encoding(value)


def _active_size_guard(
    max_bytes: int | None,
    policy: Any | None = None,
    *,
    cap_bytes: int | None = None,
) -> DownloadSizeGuard:
    resolved_policy = active_hospital_download_policy() if policy is None else policy
    guard = (
        resolved_policy.download_size_guard(max_bytes)
        if resolved_policy is not None and hasattr(resolved_policy, "download_size_guard")
        else DownloadSizeGuard(max_bytes)
    )
    return guard.clamp(cap_bytes)


def _append_magic_prefix(magic_prefix: bytearray, chunk: bytes) -> None:
    if len(magic_prefix) < COMPRESSED_MAGIC_PEEK_BYTES:
        missing = COMPRESSED_MAGIC_PEEK_BYTES - len(magic_prefix)
        magic_prefix.extend(chunk[:missing])


def _single_get_download_state(path: Path, head: PTG2HeadMetadata) -> _SingleGetDownloadState:
    total_bytes = head.content_length if _is_identity_content_encoding(head.content_encoding) else None
    validator = head.etag if _is_strong_etag(head.etag) else None
    resume_offset = _validated_resume_offset(
        path,
        total_bytes=total_bytes,
        etag=validator,
    )
    if resume_offset == 0:
        _reset_partial_download(path)
    digest = hashlib.sha256()
    byte_count = _hash_existing_file_into(path, digest) if resume_offset else 0
    magic_prefix = bytearray()
    if byte_count:
        with path.open("rb") as partial_fp:
            magic_prefix.extend(partial_fp.read(COMPRESSED_MAGIC_PEEK_BYTES))
    next_progress_bytes = _download_progress_interval_bytes()
    while byte_count >= next_progress_bytes:
        next_progress_bytes += _download_progress_interval_bytes()
    return _SingleGetDownloadState(
        path=path,
        digest=digest,
        byte_count=byte_count,
        total_bytes=total_bytes,
        validator=validator,
        last_modified=head.last_modified if resume_offset else None,
        next_progress_bytes=next_progress_bytes,
        magic_prefix=magic_prefix,
    )


def _can_resume_single_get_download(state: _SingleGetDownloadState) -> bool:
    return bool(
        state.byte_count
        and state.total_bytes
        and state.byte_count < state.total_bytes
        and _is_strong_etag(state.validator)
    )


def _prepare_single_get_response(
    response: aiohttp.ClientResponse,
    *,
    state: _SingleGetDownloadState,
    url: str,
    is_resume_request: bool,
) -> str:
    state.response_url = str(getattr(response, "url", None) or url)
    state.response_status = int(response.status)
    state.content_encoding = response.headers.get("Content-Encoding")
    state.content_type = response.headers.get("Content-Type")
    if is_resume_request:
        if not _is_identity_content_encoding(state.content_encoding):
            raise _UnsafeRangeResponseError(f"Resume download for {url} returned encoded content")
        if response.status != 206:
            raise _UnsafeRangeResponseError(f"Resume download not supported for {url}: status {response.status}")
        _validate_content_range(
            response,
            url=url,
            expected_start=state.byte_count,
            expected_end=int(state.total_bytes) - 1,
            expected_total=int(state.total_bytes),
        )
        returned_etag = response.headers.get("ETag")
        if returned_etag and returned_etag != state.validator:
            raise _UnsafeRangeResponseError(
                f"Resume download for {url} changed ETag from {state.validator!r} to {returned_etag!r}"
            )
        return "ab"

    if response.status == 206:
        raise _UnsafeRangeResponseError(f"Full download for {url} unexpectedly returned partial content")
    content_length = response.headers.get("Content-Length")
    state.wire_content_length = int(content_length) if content_length and content_length.isdigit() else None
    state.total_bytes = state.wire_content_length if _is_identity_content_encoding(state.content_encoding) else None
    returned_etag = response.headers.get("ETag")
    state.validator = returned_etag if _is_strong_etag(returned_etag) else None
    state.last_modified = response.headers.get("Last-Modified")
    state.digest = hashlib.sha256()
    state.byte_count = 0
    state.magic_prefix = bytearray()
    state.next_progress_bytes = _download_progress_interval_bytes()
    return "wb"


async def _stream_single_get_response(
    response: aiohttp.ClientResponse,
    *,
    state: _SingleGetDownloadState,
    url: str,
    file_mode: str,
    max_bytes: int | None,
    started_at: float,
) -> None:
    size_guard = _active_size_guard(max_bytes)
    declared_bytes = state.total_bytes if state.total_bytes is not None else state.wire_content_length
    size_guard.check_headers(
        url,
        total_bytes=declared_bytes,
        content_encoding=state.content_encoding,
        content_type=state.content_type,
    )
    with open(state.path, file_mode) as output_fp:
        async for chunk in response.content.iter_chunked(1024 * 1024):
            if not chunk:
                continue
            state.response_body_started = True
            _append_magic_prefix(state.magic_prefix, chunk)
            state.byte_count += len(chunk)
            size_guard.check_stream(
                url,
                byte_count=state.byte_count,
                total_bytes=declared_bytes,
                magic_prefix=bytes(state.magic_prefix),
                content_encoding=state.content_encoding,
                content_type=state.content_type,
            )
            state.digest.update(chunk)
            output_fp.write(chunk)
            if state.byte_count >= state.next_progress_bytes:
                _emit_download_progress(
                    url=url,
                    bytes_read=state.byte_count,
                    total_bytes=state.total_bytes,
                    started_at=started_at,
                    done=False,
                )
                while state.byte_count >= state.next_progress_bytes:
                    state.next_progress_bytes += _download_progress_interval_bytes()


async def _run_single_get_attempt(
    *,
    url: str,
    state: _SingleGetDownloadState,
    max_bytes: int | None,
    started_at: float,
    timeout: aiohttp.ClientTimeout,
    allow_resume: bool = True,
    user_agent: str | None = None,
) -> None:
    is_resume_request = allow_resume and _can_resume_single_get_download(state)
    request_headers_by_name = None
    if is_resume_request:
        request_headers_by_name = {
            "Range": f"bytes={state.byte_count}-",
            "If-Match": str(state.validator),
        }
    async with _download_session(timeout, user_agent) as session:
        async with _validated_request(session, "GET", url, headers=request_headers_by_name) as response:
            response.raise_for_status()
            file_mode = _prepare_single_get_response(
                response,
                state=state,
                url=url,
                is_resume_request=is_resume_request,
            )
            await _stream_single_get_response(
                response,
                state=state,
                url=url,
                file_mode=file_mode,
                max_bytes=max_bytes,
                started_at=started_at,
            )
    if state.total_bytes is not None and state.byte_count != state.total_bytes:
        raise RuntimeError(f"Download for {url} ended at {state.byte_count} bytes, expected {state.total_bytes}")
    _active_size_guard(max_bytes).check_complete_file(
        url,
        state.path,
        byte_count=state.byte_count,
        content_encoding=state.content_encoding,
        content_type=state.content_type,
    )
    _raise_for_unexpected_artifact_container(url, state.path)
    _range_sidecar_path(state.path).unlink(missing_ok=True)


def _preserve_single_get_partial(state: _SingleGetDownloadState, error: Exception) -> None:
    invalid_range = isinstance(error, _UnsafeRangeResponseError)
    rejected_validator = isinstance(error, aiohttp.ClientResponseError) and error.status in {412, 416}
    has_complete_prefix = bool(
        state.byte_count
        and state.total_bytes
        and state.byte_count < state.total_bytes
        and _is_strong_etag(state.validator)
        and state.path.exists()
        and state.path.stat().st_size == state.byte_count
    )
    if (
        has_complete_prefix
        and not invalid_range
        and not rejected_validator
        and not isinstance(error, _DownloadSizeLimitError)
    ):
        _write_completed_ranges(
            _range_sidecar_path(state.path),
            total_bytes=int(state.total_bytes),
            etag=state.validator,
            completed={(0, state.byte_count - 1)},
        )
        return
    _discard_single_get_partial(state)


def _discard_single_get_partial(state: _SingleGetDownloadState) -> None:
    _reset_partial_download(state.path)
    state.digest = hashlib.sha256()
    state.byte_count = 0
    state.total_bytes = None
    state.validator = None
    state.last_modified = None
    state.response_url = None
    state.response_status = None
    state.content_encoding = None
    state.content_type = None
    state.next_progress_bytes = _download_progress_interval_bytes()


def _annotate_single_get_failure(
    error: BaseException,
    state: _SingleGetDownloadState,
) -> None:
    setattr(error, "_ptg2_response_body_started", state.response_body_started)


def _prepare_single_get_failure(
    error: Exception,
    state: _SingleGetDownloadState,
    *,
    allow_resume: bool,
) -> None:
    _annotate_single_get_failure(error, state)
    if allow_resume:
        _preserve_single_get_partial(state, error)
    else:
        _discard_single_get_partial(state)


def _ensure_download_body_marker(
    error: BaseException,
    byte_count: int,
) -> None:
    if not hasattr(error, "_ptg2_response_body_started"):
        setattr(error, "_ptg2_response_body_started", bool(byte_count))


_CURL_PREBODY_RETRY_CODES = frozenset(
    {
        CurlECode.COULDNT_CONNECT,
        CurlECode.OPERATION_TIMEDOUT,
    }
)


def is_prebody_connect_or_timeout(error: BaseException) -> bool:
    """Return whether a source transport failed safely before its response body."""

    if getattr(error, "_ptg2_response_body_started", None) is not False:
        return False
    if isinstance(error, RequestException):
        return error.code in _CURL_PREBODY_RETRY_CODES
    return isinstance(error, aiohttp.ServerTimeoutError) or (
        isinstance(error, aiohttp.ClientConnectorError) and not isinstance(error, aiohttp.ClientSSLError)
    )


def _single_get_result(state: _SingleGetDownloadState) -> _SingleGetResult:
    return (
        state.digest,
        state.byte_count,
        state.validator,
        state.total_bytes,
        state.last_modified,
        state.response_url,
        state.response_status,
        state.content_encoding,
        state.content_type,
    )


class _BrowserDownloadStatusError(RuntimeError):
    """HTTP failure from the narrowly selected browser transport."""

    def __init__(
        self,
        status: int,
        *,
        retry_after: float | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        super().__init__(f"browser source download returned HTTP {status}")
        self.status = status
        self.retry_after = retry_after
        self.headers = {str(key).lower(): str(value) for key, value in headers.items()} if headers else {}


class _BrowserRedirectRequired(Exception):
    """Internal signal to follow one hop-validated HTTPS redirect."""

    def __init__(self, target_url: str) -> None:
        super().__init__(target_url)
        self.target_url = target_url


_BROWSER_FOLLOW_REDIRECTS: ContextVar[bool] = ContextVar("ptg2_browser_follow_redirects", default=False)


@contextmanager
def _browser_redirect_context(enabled: bool):
    token = _BROWSER_FOLLOW_REDIRECTS.set(enabled)
    try:
        yield
    finally:
        _BROWSER_FOLLOW_REDIRECTS.reset(token)


@dataclass(frozen=True)
class _BrowserHopSpec:
    max_bytes: int | None
    started_at: float
    browser_profile: str | None
    proxy_url: str | None
    user_agent: str | None
    policy: Any | None
    size_guard: DownloadSizeGuard


def _curl_resolve_target(hostname: str, port: int, addresses: tuple[str, ...]) -> str:
    pinned_addresses = ",".join(
        f"[{address}]" if ipaddress.ip_address(address).version == 6 else address for address in addresses
    )
    return f"{hostname}:{port}:{pinned_addresses}"


def _curl_transport_option_map(
    hostname: str,
    port: int,
    pinned_addresses: tuple[str, ...],
    max_bytes: int | None,
    proxy_url: str | None,
) -> dict[Any, Any]:
    option_map: dict[Any, Any] = {
        CurlOpt.RESOLVE: [_curl_resolve_target(hostname, port, pinned_addresses)],
        CurlOpt.NOPROXY: "" if proxy_url else "*",
    }
    if proxy_url:
        parsed_proxy = urlsplit(validated_http_proxy_url(proxy_url, allow_https=True))
        proxy_hostname = str(parsed_proxy.hostname)
        if ":" in proxy_hostname:
            proxy_hostname = f"[{proxy_hostname}]"
        option_map.update(
            {
                CurlOpt.PROXY: f"{parsed_proxy.scheme}://{proxy_hostname}:{parsed_proxy.port}",
                CurlOpt.PROXYUSERNAME: unquote(str(parsed_proxy.username)),
                CurlOpt.PROXYPASSWORD: unquote(str(parsed_proxy.password)),
            }
        )
    if max_bytes is not None:
        option_map[CurlOpt.MAXFILESIZE_LARGE] = max_bytes
    return option_map


def _curl_request_option_map(
    browser_profile: str | None,
    user_agent: str | None,
    policy: Any | None = None,
) -> dict[str, Any]:
    connect_timeout = policy.connect_timeout_seconds if policy is not None else _BROWSER_CONNECT_TIMEOUT_SECONDS
    option_map: dict[str, Any] = {
        "allow_redirects": False,
        "verify": True,
        "quote": False,
        "accept_encoding": "identity",
        "timeout": (connect_timeout, _BROWSER_READ_TIMEOUT_SECONDS),
    }
    if browser_profile:
        option_map.update(
            impersonate=browser_profile,
            http_version=CurlHttpVersion.V2_0,
        )
    else:
        option_map["headers"] = {"User-Agent": user_agent or _HTTP_USER_AGENT}
    return option_map


def _is_valid_proxy_credential(raw_credential: str | None, *, allow_percent_encoding: bool) -> bool:
    if not raw_credential:
        return False
    pattern = r"(?:[A-Za-z0-9._~-]|%[0-9A-Fa-f]{2}){1,128}" if allow_percent_encoding else r"[A-Za-z0-9._~-]{1,128}"
    if re.fullmatch(pattern, raw_credential) is None:
        return False
    decoded = unquote(raw_credential) if allow_percent_encoding else raw_credential
    return bool(decoded) and all(33 <= ord(character) <= 126 for character in decoded)


def validated_http_proxy_url(value: str, *, allow_https: bool = False) -> str:
    """Return one authenticated HTTP(S) proxy URL or fail closed."""

    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        raise RuntimeError("hospital egress proxy URL is invalid") from None
    allowed_schemes = {"http", "https"} if allow_https else {"http"}
    if (
        parsed.scheme not in allowed_schemes
        or parsed.hostname is None
        or port is None
        or not 1 <= port <= 65535
        or not _is_valid_proxy_credential(parsed.username, allow_percent_encoding=allow_https)
        or not _is_valid_proxy_credential(parsed.password, allow_percent_encoding=allow_https)
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise RuntimeError("hospital egress proxy must be an authenticated HTTP URL")
    return value


def _proxy_request_kwargs(proxy_url: str | None) -> dict[str, Any]:
    if proxy_url is None:
        return {}
    parsed = urlsplit(validated_http_proxy_url(proxy_url, allow_https=True))
    proxy_hostname = str(parsed.hostname)
    if ":" in proxy_hostname:
        proxy_hostname = f"[{proxy_hostname}]"
    return {
        "proxy": f"{parsed.scheme}://{proxy_hostname}:{parsed.port}",
        "proxy_auth": aiohttp.BasicAuth(unquote(str(parsed.username)), unquote(str(parsed.password))),
    }


def _download_session_for_transport(
    timeout: aiohttp.ClientTimeout,
    user_agent: str | None,
    proxy_url: str | None,
) -> aiohttp.ClientSession:
    if proxy_url is None:
        return _download_session(timeout, user_agent)
    return aiohttp.ClientSession(
        timeout=timeout,
        headers={
            "Accept-Encoding": "identity",
            "User-Agent": user_agent or _HTTP_USER_AGENT,
        },
        auto_decompress=False,
        max_field_size=64 * 1024,
    )


def _is_browser_response_url_match(request_url: str, response_url: str) -> bool:
    requested = urlsplit(request_url)
    returned = urlsplit(response_url)
    return returned == requested or (not requested.path and returned == requested._replace(path="/"))


def _prepare_browser_response(
    response: Any,
    *,
    state: _SingleGetDownloadState,
    url: str,
    pinned_addresses: tuple[str, ...],
    port: int,
    max_bytes: int | None,
    proxied: bool = False,
) -> None:
    status = int(response.status_code)
    state.response_url = str(response.url)
    state.response_status = status
    state.content_encoding = response.headers.get("Content-Encoding")
    state.content_type = response.headers.get("Content-Type")
    if response.redirect_count or not _is_browser_response_url_match(url, state.response_url):
        raise UnsafeUrlError("browser source redirects require separate validation")
    if not proxied:
        response_address = ipaddress.ip_address(str(response.primary_ip))
        if response_address not in {ipaddress.ip_address(address) for address in pinned_addresses}:
            raise UnsafeUrlError("browser source connected to an unpinned address")
        if int(response.primary_port) != port:
            raise UnsafeUrlError("browser source connected to an unpinned port")
        if int(response.http_version) != int(CurlHttpVersion.V2_0):
            raise RuntimeError("browser source download did not negotiate HTTP/2")
    elif int(response.http_version) not in {
        int(CurlHttpVersion.V1_1),
        int(CurlHttpVersion.V2_0),
    }:
        raise RuntimeError("proxied source download did not negotiate HTTP/1.1 or HTTP/2")
    if _BROWSER_FOLLOW_REDIRECTS.get() and status in _REDIRECT_STATUSES:
        location = str(response.headers.get("Location") or "").strip()
        if location:
            raise _BrowserRedirectRequired(urljoin(url, location))
    if status != 200:
        retry_after = parse_retry_after_seconds(response.headers.get("Retry-After"))
        response_headers = (
            {str(header_name).lower(): str(header_value) for header_name, header_value in response.headers.items()}
            if hasattr(response.headers, "items")
            else {}
        )
        raise _BrowserDownloadStatusError(status, retry_after=retry_after, headers=response_headers)
    content_length = response.headers.get("Content-Length")
    state.wire_content_length = int(content_length) if content_length and content_length.isdigit() else None
    state.total_bytes = state.wire_content_length if _is_identity_content_encoding(state.content_encoding) else None
    size_guard = DownloadSizeGuard(max_bytes) if proxied else _active_size_guard(max_bytes)
    size_guard.check_headers(
        url,
        total_bytes=state.total_bytes,
        content_encoding=state.content_encoding,
        content_type=state.content_type,
    )
    returned_etag = response.headers.get("ETag")
    state.validator = returned_etag if _is_strong_etag(returned_etag) else None
    state.last_modified = response.headers.get("Last-Modified")


async def _stream_browser_response(
    response: Any,
    *,
    state: _SingleGetDownloadState,
    url: str,
    max_bytes: int | None,
    started_at: float,
    proxied: bool = False,
) -> None:
    size_guard = DownloadSizeGuard(max_bytes) if proxied else _active_size_guard(max_bytes)
    with state.path.open("wb") as output:
        async for chunk in response.aiter_content():
            if not chunk:
                continue
            state.response_body_started = True
            _append_magic_prefix(state.magic_prefix, chunk)
            state.byte_count += len(chunk)
            size_guard.check_stream(
                url,
                byte_count=state.byte_count,
                total_bytes=state.total_bytes,
                magic_prefix=bytes(state.magic_prefix),
                content_encoding=state.content_encoding,
                content_type=state.content_type,
            )
            state.digest.update(chunk)
            output.write(chunk)
            if state.byte_count >= state.next_progress_bytes:
                _emit_download_progress(
                    url=url,
                    bytes_read=state.byte_count,
                    total_bytes=state.total_bytes,
                    started_at=started_at,
                    done=False,
                )
                while state.byte_count >= state.next_progress_bytes:
                    state.next_progress_bytes += _download_progress_interval_bytes()


async def _abort_browser_response(response: Any) -> None:
    quit_now = getattr(response, "quit_now", None)
    if quit_now is not None:
        quit_now.set()
    stream_task = getattr(response, "astream_task", None)
    if stream_task is not None:
        stream_task.cancel()
        await asyncio.gather(stream_task, return_exceptions=True)
        response.astream_task = None
    aclose_stream = getattr(response, "aclose", None)
    if callable(aclose_stream) and not getattr(response, "_stream_closed", False):
        await aclose_stream()


async def _consume_browser_response(
    response: Any,
    *,
    state: _SingleGetDownloadState,
    url: str,
    pinned_addresses: tuple[str, ...],
    port: int,
    max_bytes: int | None,
    started_at: float,
    proxied: bool = False,
) -> None:
    try:
        _prepare_browser_response(
            response,
            state=state,
            url=url,
            pinned_addresses=pinned_addresses,
            port=port,
            max_bytes=max_bytes,
            proxied=proxied,
        )
        await _stream_browser_response(
            response,
            state=state,
            url=url,
            max_bytes=max_bytes,
            started_at=started_at,
            proxied=proxied,
        )
    except BaseException:
        await _abort_browser_response(response)
        raise


def _finalize_browser_download(
    url: str,
    path: Path,
    state: _SingleGetDownloadState,
    size_guard: DownloadSizeGuard,
) -> _SingleGetResult:
    if state.total_bytes is not None and state.byte_count != state.total_bytes:
        raise RuntimeError(f"Download for {url} ended at {state.byte_count} bytes, expected {state.total_bytes}")
    size_guard.check_complete_file(
        url,
        path,
        byte_count=state.byte_count,
        content_encoding=state.content_encoding,
        content_type=state.content_type,
    )
    _raise_for_unexpected_artifact_container(url, path)
    return _single_get_result(state)


async def _stream_browser_hop(
    spec: _BrowserHopSpec,
    current_url: str,
    state: _SingleGetDownloadState,
) -> None:
    if urlsplit(current_url).scheme != "https":
        raise UnsafeUrlError("curl source transport requires HTTPS")
    hostname, port, addresses = await _resolve_safe_url_for_policy(current_url, spec.policy)
    pinned_addresses = tuple(sorted(addresses, key=lambda address: ipaddress.ip_address(address).version))
    curl_option_map = _curl_transport_option_map(
        hostname,
        port,
        pinned_addresses,
        spec.size_guard.curl_max_filesize(current_url),
        spec.proxy_url,
    )
    if spec.policy is not None:
        curl_option_map[CurlOpt.LOW_SPEED_LIMIT] = 1
        curl_option_map[CurlOpt.LOW_SPEED_TIME] = _BROWSER_STREAM_LOW_SPEED_TIMEOUT_SECONDS
    request_option_map = _curl_request_option_map(spec.browser_profile, spec.user_agent, spec.policy)
    async with AsyncSession(curl_options=curl_option_map) as session:
        async with session.stream("GET", current_url, **request_option_map) as response:
            await _consume_browser_response(
                response,
                state=state,
                url=current_url,
                pinned_addresses=pinned_addresses,
                port=port,
                max_bytes=spec.max_bytes,
                started_at=spec.started_at,
                proxied=bool(spec.proxy_url),
            )


async def _download_raw_artifact_browser_once(
    *,
    url: str,
    path: Path,
    head: PTG2HeadMetadata,
    max_bytes: int | None,
    started_at: float,
    browser_profile: str | None,
    proxy_url: str | None = None,
    user_agent: str | None = None,
) -> _SingleGetResult:
    """Stream one HTTPS artifact with a DNS-pinned curl transport."""
    policy = active_hospital_download_policy()
    size_guard = DownloadSizeGuard(max_bytes) if proxy_url else _active_size_guard(max_bytes, policy)
    hop_spec = _BrowserHopSpec(
        max_bytes=max_bytes,
        started_at=started_at,
        browser_profile=browser_profile,
        proxy_url=proxy_url,
        user_agent=user_agent,
        policy=policy,
        size_guard=size_guard,
    )
    _reset_partial_download(path)
    state = _single_get_download_state(path, head)
    current_url = url
    try:
        for _hop in range(_MAX_REDIRECTS + 1):
            try:
                await _stream_browser_hop(hop_spec, current_url, state)
                return _finalize_browser_download(current_url, path, state, size_guard)
            except _BrowserRedirectRequired as redirect:
                current_url = redirect.target_url
        raise RuntimeError(f"Too many redirects while downloading {url}")
    except BaseException as exc:
        _ensure_download_body_marker(exc, state.byte_count)
        setattr(exc, "_ptg2_downloaded_byte_count", state.byte_count)
        _reset_partial_download(path)
        raise


async def _download_raw_artifact_browser(
    *,
    url: str,
    path: Path,
    head: PTG2HeadMetadata,
    max_bytes: int | None,
    started_at: float,
    browser_profile: str | None,
    proxy_url: str | None = None,
    user_agent: str | None = None,
) -> _SingleGetResult:
    policy = active_hospital_download_policy()
    retries = _download_retry_count()
    for attempt in range(retries + 1):
        try:
            return await _download_raw_artifact_browser_once(
                url=url,
                path=path,
                head=head,
                max_bytes=max_bytes,
                started_at=started_at,
                browser_profile=browser_profile,
                proxy_url=proxy_url,
                user_agent=user_agent,
            )
        except UncompressedDownloadEscalationRequired, _DownloadSizeLimitError:
            raise
        except RequestException as exc:
            if exc.code == CurlECode.FILESIZE_EXCEEDED:
                raise _DownloadSizeLimitError(f"PTG2 max-bytes guard exceeded for {url}") from exc
            if proxy_url and not is_prebody_connect_or_timeout(exc):
                raise
            delay_override = _policy_retry_delay_or_raise(policy, exc, attempt, retries)
            await _wait_before_download_retry(
                url,
                exc,
                attempt,
                int(getattr(exc, "_ptg2_downloaded_byte_count", 0)),
                delay_override=delay_override,
            )
    raise RuntimeError(f"Browser download retries exhausted for {_download_progress_target(url)}")


def _policy_retry_delay_or_raise(policy: Any | None, exc: Exception, attempt: int, retries: int) -> float | None:
    if policy is not None:
        delay = policy.retry_delay_seconds(exc, attempt)
        if delay is None:
            raise exc
        return delay
    if attempt >= retries:
        raise exc
    return None


async def _download_raw_artifact_single_get(
    *,
    url: str,
    path: Path,
    head: PTG2HeadMetadata,
    max_bytes: int | None,
    started_at: float,
    allow_resume: bool = True,
    user_agent: str | None = None,
) -> _SingleGetResult:
    """Download one artifact with retry-safe exact response evidence."""

    if not allow_resume:
        _reset_partial_download(path)
    state = await drain_operation(
        asyncio.to_thread(_single_get_download_state, path, head),
        preserve_cancellation=True,
    )
    policy = active_hospital_download_policy()
    timeout = (
        policy.single_get_timeout()
        if policy is not None
        else aiohttp.ClientTimeout(total=None, connect=60, sock_read=600)
    )
    retries = _download_retry_count()
    for attempt in range(retries + 1):
        try:
            await _run_single_get_attempt(
                url=url,
                state=state,
                max_bytes=max_bytes,
                started_at=started_at,
                timeout=timeout,
                allow_resume=allow_resume,
                **_user_agent_kwargs(user_agent),
            )
            return _single_get_result(state)
        except UnsafeUrlError as exc:
            _annotate_single_get_failure(exc, state)
            raise
        except UncompressedDownloadEscalationRequired as exc:
            _reset_partial_download(state.path)
            _annotate_single_get_failure(exc, state)
            raise
        except _DownloadSizeLimitError as exc:
            _prepare_single_get_failure(exc, state, allow_resume=allow_resume)
            raise
        except Exception as exc:
            _prepare_single_get_failure(exc, state, allow_resume=allow_resume)
            delay_override = _policy_retry_delay_or_raise(policy, exc, attempt, retries)
            await _wait_before_download_retry(url, exc, attempt, state.byte_count, delay_override=delay_override)
    raise RuntimeError(f"Download retries exhausted for {_download_progress_target(url)}")


async def download_raw_artifact(
    url: str,
    store: PTG2ArtifactStore | None = None,
    reuse_raw_artifacts: bool = True,
    max_bytes: int | None = None,
    keep_partial_artifacts: bool | None = None,
    exact_get_evidence: bool = False,
    user_agent: str | None = None,
    browser_profile: str | None = None,
) -> PTG2RawArtifact:
    """Download or reuse one raw artifact under a URL-scoped cross-process lock."""

    return await _download_raw_request(
        url,
        store=store,
        reuse_raw_artifacts=reuse_raw_artifacts,
        max_bytes=max_bytes,
        keep_partial_artifacts=keep_partial_artifacts,
        exact_get_evidence=exact_get_evidence,
        transport=_DownloadTransport(
            user_agent=user_agent,
            browser_profile=browser_profile,
        ),
    )


async def download_raw_artifact_via_proxy(
    url: str,
    *,
    proxy_url: str,
    store: PTG2ArtifactStore,
    max_bytes: int,
    exact_get_evidence: bool = False,
    user_agent: str | None = None,
    browser_profile: str | None = None,
    single_get_max_bytes: int | None = None,
) -> PTG2RawArtifact:
    """Download one uncached artifact through an explicitly selected proxy."""

    proxy_url = validated_http_proxy_url(proxy_url)
    return await _download_raw_request(
        url,
        store=store,
        reuse_raw_artifacts=False,
        max_bytes=max_bytes,
        keep_partial_artifacts=False,
        exact_get_evidence=exact_get_evidence,
        transport=_DownloadTransport(
            user_agent=user_agent,
            browser_profile=browser_profile,
            proxy_url=proxy_url,
            proxy_single_get_max_bytes=single_get_max_bytes,
        ),
    )


async def download_via_proxy_pool(
    url: str,
    *,
    proxy_url: str,
    store: PTG2ArtifactStore,
    max_bytes: int,
    exact_get_evidence: bool = False,
    browser_profile: str | None = None,
) -> PTG2RawArtifact:
    """Download one uncached artifact via an authenticated HTTPS proxy pool slot."""

    validated_proxy_url = validated_http_proxy_url(proxy_url, allow_https=True)
    return await _download_raw_request(
        url,
        store=store,
        reuse_raw_artifacts=False,
        max_bytes=max_bytes,
        keep_partial_artifacts=False,
        exact_get_evidence=exact_get_evidence,
        transport=_DownloadTransport(
            browser_profile=browser_profile,
            proxy_url=validated_proxy_url,
            follow_redirects=True,
        ),
    )


async def _download_raw_request(
    url: str,
    *,
    store: PTG2ArtifactStore | None,
    reuse_raw_artifacts: bool,
    max_bytes: int | None,
    keep_partial_artifacts: bool | None,
    exact_get_evidence: bool = False,
    transport: _DownloadTransport | None = None,
) -> PTG2RawArtifact:
    """Share URL validation and locking with internally pinned frozen jobs."""
    store = store or PTG2ArtifactStore()
    active_policy = (
        transport.policy
        if transport is not None and transport.policy is not None
        else active_hospital_download_policy()
    )
    try:
        await _assert_safe_url_for_policy(url, active_policy)
        canonical_url = canonicalize_url(url)
        download_key = semantic_hash(canonical_url, domain="ptg2_retained_download_lock")
        async with async_named_artifact_lock(store, "download", download_key):
            return await _download_raw_artifact_locked(
                url,
                store=store,
                canonical_url=canonical_url,
                reuse_raw_artifacts=reuse_raw_artifacts,
                max_bytes=max_bytes,
                keep_partial_artifacts=keep_partial_artifacts,
                exact_get_evidence=exact_get_evidence,
                transport=transport,
            )
    except BaseException as exc:
        _ensure_download_body_marker(exc, 0)
        raise


def _publish_downloaded_raw_artifact(
    store: PTG2ArtifactStore,
    temporary_path: Path,
    *,
    raw_sha256: str,
    byte_count: int,
    reuse_raw_artifacts: bool,
    verified_stage: PTG2VerifiedArtifactStage | None = None,
) -> tuple[Path, str, int]:
    """Publish one raw stage, retaining exact legacy verification by default."""

    final_path = store.artifact_path(raw_sha256, kind=PTG2_ARTIFACT_RAW)
    if verified_stage is not None:
        final_path = publish_verified_artifact_stage(
            store,
            verified_stage,
            artifact_kind=PTG2_ARTIFACT_RAW,
        )
        return final_path, raw_sha256, byte_count
    publish_artifact_file(
        store,
        temporary_path,
        final_path,
        expected_sha256=raw_sha256,
    )
    actual_sha256, actual_size = sha256_file(final_path)
    if actual_sha256 != raw_sha256:
        raise RuntimeError(f"Checksum verification failed for {final_path}")
    return final_path, actual_sha256, actual_size


def _protect_reuse_candidates(
    store: PTG2ArtifactStore,
    candidates: list[dict[str, Any]],
) -> None:
    for candidate in candidates:
        reuse_uri = candidate.get("raw_storage_uri") or candidate.get("storage_uri")
        if not reuse_uri:
            continue
        try:
            protect_existing_artifact(store, store.path_from_uri(str(reuse_uri)))
        except ValueError:
            # A migrated external path is outside this collector's authority.
            continue


def _select_reuse_candidate(
    store: PTG2ArtifactStore,
    candidates: list[dict[str, Any]],
    head: PTG2HeadMetadata,
    retained_raw_pin: tuple[str, int] | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    if retained_raw_pin is not None:
        candidates = [
            candidate
            for candidate in candidates
            if candidate.get("raw_sha256") == retained_raw_pin[0]
            and candidate.get("content_length") == retained_raw_pin[1]
        ]
    elif head.status is None or not 200 <= head.status < 300:
        return None, None
    candidate, mode = choose_reusable_raw_artifact(
        candidates,
        head,
        store=store,
        reuse_policy="metadata_or_hash" if retained_raw_pin is not None else "metadata",
    )
    if candidate is None or mode is None:
        return None, None
    candidate_uri = candidate.get("raw_storage_uri") or candidate.get("storage_uri")
    candidate_path = store.path_from_uri(candidate_uri)
    try:
        is_protected = protect_existing_artifact(store, candidate_path)
    except ValueError:
        # Older manifests can point outside the managed root. They remain safe
        # to reuse only while the external path still exists.
        is_protected = candidate_path.exists()
    return (candidate, mode) if is_protected else (None, None)


def _record_corrupt_reuse_candidate(
    store: PTG2ArtifactStore,
    *,
    canonical_url: str,
    raw_uri: str,
    expected_sha256: str,
    actual_sha256: str,
    error: str | None = None,
) -> None:
    manifest_map = {
        "artifact_kind": PTG2_ARTIFACT_RAW,
        "canonical_url": canonical_url,
        "raw_storage_uri": raw_uri,
        "raw_sha256": expected_sha256,
        "status": "corrupt",
        "actual_sha256": actual_sha256,
    }
    if error:
        manifest_map["error"] = error
    store.record_manifest(manifest_map)


def _validate_reuse_candidate(
    url: str,
    *,
    store: PTG2ArtifactStore,
    canonical_url: str,
    candidate: dict[str, Any],
    retained_raw_pin: tuple[str, int] | None,
) -> tuple[tuple[str, Path, str, int] | None, bool]:
    raw_uri = candidate.get("raw_storage_uri") or candidate.get("storage_uri")
    raw_path = store.path_from_uri(raw_uri)
    expected = str(candidate["raw_sha256"]).lower()
    actual, byte_count = sha256_file(raw_path)
    if expected and actual != expected:
        _record_corrupt_reuse_candidate(
            store,
            canonical_url=canonical_url,
            raw_uri=raw_uri,
            expected_sha256=expected,
            actual_sha256=actual,
        )
        return None, True
    if retained_raw_pin is not None and (actual, byte_count) != retained_raw_pin:
        return None, False
    container_error = _artifact_container_error(
        url,
        raw_path,
        validate_gzip_integrity=True,
        gzip_max_bytes=_gzip_reuse_validate_max_bytes(),
    )
    if container_error:
        _record_corrupt_reuse_candidate(
            store,
            canonical_url=canonical_url,
            raw_uri=raw_uri,
            expected_sha256=expected or actual,
            actual_sha256=actual,
            error=container_error,
        )
        return None, True
    return (raw_uri, raw_path, actual, byte_count), False


def _try_reuse_raw_artifact(
    url: str,
    *,
    store: PTG2ArtifactStore,
    canonical_url: str,
    head: PTG2HeadMetadata,
    started_at: float,
    retained_raw_pin: tuple[str, int] | None = None,
) -> tuple[PTG2RawArtifact | None, bool]:
    """Return a verified reusable raw artifact when one matches head metadata."""
    candidates = store.find_candidates(canonical_url)
    _protect_reuse_candidates(store, candidates)
    candidate, mode = _select_reuse_candidate(store, candidates, head, retained_raw_pin)
    if candidate is None or mode is None:
        return None, False
    validated, is_corrupt = _validate_reuse_candidate(
        url,
        store=store,
        canonical_url=canonical_url,
        candidate=candidate,
        retained_raw_pin=retained_raw_pin,
    )
    if validated is None:
        return None, is_corrupt
    raw_uri, raw_path, actual, byte_count = validated
    _emit_download_progress(
        url=url,
        bytes_read=byte_count,
        total_bytes=head.content_length or byte_count,
        started_at=started_at,
        done=True,
    )
    return PTG2RawArtifact(
        original_url=url,
        canonical_url=canonical_url,
        raw_path=str(raw_path),
        raw_storage_uri=raw_uri,
        raw_sha256=actual,
        byte_count=byte_count,
        head=head,
        reused=True,
        verification_mode=mode,
        reused_from_source_file_version_id=candidate.get("source_file_version_id"),
    ), False


def _raw_download_paths(
    store: PTG2ArtifactStore,
    *,
    canonical_url: str,
    url: str,
    keep_partials: bool,
    reuse_raw_artifacts: bool,
) -> tuple[Path, Path, tempfile.TemporaryDirectory[str] | None]:
    partial_path = store.partial_path(canonical_url, suffix=_safe_url_suffix(url))
    private_stage_directory = None
    if keep_partials:
        temporary_path = partial_path
    elif not reuse_raw_artifacts:
        private_stage_directory = tempfile.TemporaryDirectory(
            prefix="ptg2-fresh-",
            dir=store.tmp_dir,
        )
        temporary_path = Path(private_stage_directory.name) / "artifact.part"
    else:
        temporary_path = store.tmp_dir / f"ptg2-{os.getpid()}-{datetime.datetime.now(datetime.UTC).timestamp()}.part"
    if keep_partials:
        protect_artifact_path(store, partial_path)
        protect_artifact_path(store, _range_sidecar_path(partial_path))
    return partial_path, temporary_path, private_stage_directory


def _download_local_raw_artifact(
    url: str,
    path: Path,
    *,
    head: PTG2HeadMetadata,
    max_bytes: int | None,
    started_at: float,
    digest: Any,
) -> _SingleGetResult:
    source_path = Path(urlsplit(url).path if str(url).startswith("file://") else url)
    total_bytes = source_path.stat().st_size if source_path.exists() else None
    size_guard = _active_size_guard(max_bytes)
    byte_count = 0
    magic_prefix = bytearray()
    progress_interval_bytes = _download_progress_interval_bytes()
    next_progress_bytes = progress_interval_bytes
    with source_path.open("rb") as source_file, path.open("wb") as output:
        for chunk in iter(lambda: source_file.read(1024 * 1024), b""):
            _append_magic_prefix(magic_prefix, chunk)
            byte_count += len(chunk)
            size_guard.check_stream(
                url,
                byte_count=byte_count,
                total_bytes=total_bytes,
                magic_prefix=bytes(magic_prefix),
                is_eof=total_bytes is not None and byte_count >= total_bytes,
            )
            digest.update(chunk)
            output.write(chunk)
            if byte_count >= next_progress_bytes:
                _emit_download_progress(
                    url=url,
                    bytes_read=byte_count,
                    total_bytes=total_bytes,
                    started_at=started_at,
                    done=False,
                )
                while byte_count >= next_progress_bytes:
                    next_progress_bytes += progress_interval_bytes
    size_guard.check_complete_file(url, path, byte_count=byte_count)
    _raise_for_unexpected_artifact_container(url, path)
    return (
        digest,
        byte_count,
        head.etag,
        total_bytes,
        head.last_modified,
        None,
        None,
        None,
        None,
    )


async def _probe_ranged_artifact_identity(
    url: str,
    *,
    head: PTG2HeadMetadata,
    exact_get_evidence: bool,
    user_agent: str | None,
    proxy_url: str | None = None,
) -> tuple[int, str] | None:
    """Return a validated range length and ETag when ranges are eligible."""
    range_total = head.content_length
    if (
        exact_get_evidence
        or not _env_bool(PTG2_RANGE_DOWNLOADS_ENV, True)
        or (proxy_url is None and (not range_total or range_total < _range_download_min_bytes()))
    ):
        return None
    head_etag = head.etag if _is_strong_etag(head.etag) else None
    proxy_kwargs = {"proxy_url": proxy_url} if proxy_url else {}
    range_supported, probed_total, probed_etag, _ = await _probe_http_range_support(
        url,
        head_etag,
        **_user_agent_kwargs(user_agent),
        **proxy_kwargs,
    )
    if (
        not range_supported
        or not probed_total
        or probed_total < _range_download_min_bytes()
        or not _is_strong_etag(probed_etag)
    ):
        return None
    return probed_total, str(probed_etag)


def _handle_ranged_download_failure(
    url: str,
    path: Path,
    exc: Exception,
    *,
    proxy_url: str | None,
    has_completed_range_download: bool,
    policy: Any | None,
) -> None:
    if proxy_url is not None or (policy is not None and policy.should_skip_range_fallback(exc)):
        if getattr(exc, "_ptg2_response_body_started", None) is None:
            _ensure_download_body_marker(exc, int(has_completed_range_download))
        _reset_partial_download(path)
        raise exc
    logger.warning("Falling back to a full PTG2 download after unsafe or failed ranges for %s: %s", url, exc)
    _reset_partial_download(path)


async def _resolve_ranged_max_bytes(
    url: str,
    *,
    head: PTG2HeadMetadata,
    size_guard: DownloadSizeGuard,
    probed_identity: tuple[int, str],
    user_agent: str | None,
    proxy_url: str | None,
) -> tuple[bool, int | None]:
    probed_total, probed_etag = probed_identity
    size_guard.check_headers(
        url,
        total_bytes=probed_total,
        content_encoding=head.content_encoding,
        content_type=head.content_type,
    )
    if size_guard.max_bytes is None or probed_total <= size_guard.max_bytes:
        return True, size_guard.max_bytes
    magic_probe = await _probe_range_magic_prefix(
        url,
        etag=probed_etag,
        total_bytes=probed_total,
        user_agent=user_agent,
        proxy_url=proxy_url,
    )
    if magic_probe is None:
        return False, None
    magic_prefix, probe_encoding, probe_type = magic_probe
    size_guard.check_stream(
        url,
        byte_count=len(magic_prefix),
        total_bytes=probed_total,
        magic_prefix=magic_prefix,
        content_encoding=probe_encoding or head.content_encoding,
        content_type=probe_type or head.content_type,
        is_eof=probed_total <= len(magic_prefix),
    )
    return True, size_guard.uncompressed_max_bytes


async def _finalize_ranged_download(
    path: Path,
    *,
    head: PTG2HeadMetadata,
    probed_total: int,
    probed_etag: str,
) -> _SingleGetResult:
    digest = hashlib.sha256()
    byte_count = await drain_operation(
        asyncio.to_thread(_hash_existing_file_into, path, digest),
        preserve_cancellation=True,
    )
    last_modified = head.last_modified if probed_etag == head.etag else None
    return (digest, byte_count, probed_etag, probed_total, last_modified, None, None, None, None)


async def _run_ranged_chunks(
    url: str,
    path: Path,
    *,
    probed_identity: tuple[int, str],
    range_max_bytes: int | None,
    started_at: float,
    user_agent: str | None,
    proxy_url: str | None,
) -> None:
    probed_total, probed_etag = probed_identity
    proxy_kwargs = {"proxy_url": proxy_url} if proxy_url else {}
    await _download_raw_artifact_ranges(
        url=url,
        partial_path=path,
        total_bytes=probed_total,
        etag=probed_etag,
        max_bytes=range_max_bytes,
        started_at=started_at,
        **_user_agent_kwargs(user_agent),
        **proxy_kwargs,
    )


async def _prepare_ranged_download_plan(
    url: str,
    *,
    head: PTG2HeadMetadata,
    max_bytes: int | None,
    exact_get_evidence: bool,
    user_agent: str | None,
    proxy_url: str | None,
) -> tuple[tuple[int, str], Any | None, DownloadSizeGuard, int | None] | None:
    probed_identity = await _probe_ranged_artifact_identity(
        url,
        head=head,
        exact_get_evidence=exact_get_evidence,
        user_agent=user_agent,
        proxy_url=proxy_url,
    )
    if probed_identity is None:
        return None
    policy = active_hospital_download_policy()
    size_guard = _active_size_guard(max_bytes, policy)
    is_eligible, range_max_bytes = await _resolve_ranged_max_bytes(
        url,
        head=head,
        size_guard=size_guard,
        probed_identity=probed_identity,
        user_agent=user_agent,
        proxy_url=proxy_url,
    )
    if not is_eligible:
        return None
    return probed_identity, policy, size_guard, range_max_bytes


async def _try_ranged_raw_artifact(
    url: str,
    path: Path,
    *,
    head: PTG2HeadMetadata,
    max_bytes: int | None,
    started_at: float,
    exact_get_evidence: bool,
    user_agent: str | None,
    proxy_url: str | None = None,
) -> _SingleGetResult | None:
    """Download a range-capable artifact or defer to the full-GET path."""
    ranged_plan = await _prepare_ranged_download_plan(
        url,
        head=head,
        max_bytes=max_bytes,
        exact_get_evidence=exact_get_evidence,
        user_agent=user_agent,
        proxy_url=proxy_url,
    )
    if ranged_plan is None:
        return None
    probed_identity, policy, size_guard, range_max_bytes = ranged_plan
    probed_total, probed_etag = probed_identity
    has_completed_range_download = False
    try:
        await _run_ranged_chunks(
            url,
            path,
            probed_identity=probed_identity,
            range_max_bytes=range_max_bytes,
            started_at=started_at,
            user_agent=user_agent,
            proxy_url=proxy_url,
        )
        has_completed_range_download = True
        size_guard.check_complete_file(
            url, path, byte_count=probed_total, content_encoding=head.content_encoding, content_type=head.content_type
        )
        _raise_for_unexpected_artifact_container(url, path)
    except UnsafeUrlError, _DownloadSizeLimitError, UncompressedDownloadEscalationRequired:
        _reset_partial_download(path)
        raise
    except Exception as exc:
        _handle_ranged_download_failure(
            url,
            path,
            exc,
            proxy_url=proxy_url,
            has_completed_range_download=has_completed_range_download,
            policy=policy,
        )
        return None
    return await _finalize_ranged_download(path, head=head, probed_total=probed_total, probed_etag=probed_etag)


def _browser_single_get_max_bytes(max_bytes: int | None, transport: _DownloadTransport) -> int | None:
    if transport.proxy_single_get_max_bytes is None:
        return max_bytes
    if max_bytes is None:
        return transport.proxy_single_get_max_bytes
    return min(transport.proxy_single_get_max_bytes, max_bytes)


async def _download_raw_to_path(
    url: str,
    path: Path,
    *,
    head: PTG2HeadMetadata,
    max_bytes: int | None,
    started_at: float,
    exact_get_evidence: bool,
    transport: _DownloadTransport,
    failure_digest: Any,
) -> _SingleGetResult:
    """Download one raw artifact to path via local, ranged, browser, or single-GET transport."""
    is_local = str(url).startswith("file://") or (
        not str(url).lower().startswith(("http://", "https://")) and Path(url).exists()
    )
    if is_local:
        return _download_local_raw_artifact(
            url, path, head=head, max_bytes=max_bytes, started_at=started_at, digest=failure_digest
        )
    if not transport.browser_profile:
        ranged = await _try_ranged_raw_artifact(
            url,
            path,
            head=head,
            max_bytes=max_bytes,
            started_at=started_at,
            exact_get_evidence=exact_get_evidence,
            user_agent=transport.user_agent,
            proxy_url=transport.proxy_url,
        )
        if ranged is not None:
            return ranged
    if transport.browser_profile or transport.proxy_url:
        with _browser_redirect_context(transport.follow_redirects):
            return await _download_raw_artifact_browser(
                url=url,
                path=path,
                head=head,
                max_bytes=_browser_single_get_max_bytes(max_bytes, transport),
                started_at=started_at,
                browser_profile=transport.browser_profile,
                proxy_url=transport.proxy_url,
                user_agent=transport.user_agent,
            )
    return await _download_raw_artifact_single_get(
        url=url,
        path=path,
        head=head,
        max_bytes=max_bytes,
        started_at=started_at,
        allow_resume=not exact_get_evidence,
        **_user_agent_kwargs(transport.user_agent),
    )


def _publish_raw_download(
    store: PTG2ArtifactStore,
    path: Path,
    *,
    download_result: _SingleGetResult,
    reuse_raw_artifacts: bool,
    private_stage_directory: tempfile.TemporaryDirectory[str] | None,
) -> tuple[Path, str, int]:
    digest, byte_count = download_result[:2]
    raw_sha = digest.hexdigest()
    if private_stage_directory is None:
        return _publish_downloaded_raw_artifact(
            store,
            path,
            raw_sha256=raw_sha,
            byte_count=byte_count,
            reuse_raw_artifacts=reuse_raw_artifacts,
        )
    with _capture_streamed_artifact_stage(
        store,
        path,
        streamed_sha256=raw_sha,
        streamed_byte_count=byte_count,
    ) as verified_stage:
        return _publish_downloaded_raw_artifact(
            store,
            path,
            raw_sha256=raw_sha,
            byte_count=byte_count,
            reuse_raw_artifacts=reuse_raw_artifacts,
            verified_stage=verified_stage,
        )


def _raw_artifact_from_download(
    url: str,
    canonical_url: str,
    store: PTG2ArtifactStore,
    head: PTG2HeadMetadata,
    download_result: _SingleGetResult,
    final_path: Path,
    actual_sha: str,
    actual_size: int,
) -> PTG2RawArtifact:
    _, _, etag, content_length, last_modified = download_result[:5]
    final_url = status = content_encoding = content_type = None
    if len(download_result) >= 9:
        final_url, status, content_encoding, content_type = download_result[5:9]
    raw_uri = store.storage_uri(final_path)
    store.record_manifest(
        {
            "artifact_kind": PTG2_ARTIFACT_RAW,
            "canonical_url": canonical_url,
            "original_url": url,
            "raw_storage_uri": raw_uri,
            "raw_sha256": actual_sha,
            "sha256": actual_sha,
            "content_length": content_length or actual_size,
            "byte_count": actual_size,
            "etag": etag,
            "last_modified": last_modified,
            "status": "available",
        }
    )
    verified_head = PTG2HeadMetadata(
        url=final_url or head.url,
        status=status if status is not None else head.status,
        etag=etag,
        content_length=content_length or actual_size,
        last_modified=last_modified,
        content_encoding=content_encoding or head.content_encoding,
        content_type=content_type or head.content_type,
        supports_head=head.supports_head,
    )
    return PTG2RawArtifact(
        original_url=url,
        canonical_url=canonical_url,
        raw_path=str(final_path),
        raw_storage_uri=raw_uri,
        raw_sha256=actual_sha,
        byte_count=actual_size,
        head=verified_head,
        reused=False,
        verification_mode="downloaded",
    )


def _record_partial_raw_artifact(
    store: PTG2ArtifactStore,
    *,
    url: str,
    canonical_url: str,
    temporary_path: Path,
    partial_path: Path,
    keep_partials: bool,
    digest: Any,
    error: BaseException,
) -> None:
    if temporary_path.exists() and keep_partials:
        try:
            store.record_manifest(
                {
                    "artifact_kind": "partial_raw",
                    "canonical_url": canonical_url,
                    "original_url": url,
                    "raw_storage_uri": store.storage_uri(partial_path),
                    "partial_sha256": digest.hexdigest(),
                    "byte_count": partial_path.stat().st_size,
                    "status": "partial",
                    "error": str(error),
                }
            )
        except Exception as preserve_error:
            logger.warning(
                "Failed to preserve partial PTG2 download %s: %s",
                temporary_path,
                preserve_error,
            )
    elif temporary_path.exists():
        temporary_path.unlink(missing_ok=True)


def _prepare_raw_download(
    store: PTG2ArtifactStore,
    *,
    canonical_url: str,
    url: str,
    reuse_raw_artifacts: bool,
    keep_partial_artifacts: bool | None,
) -> tuple[bool, Path, Path, tempfile.TemporaryDirectory[str] | None]:
    keep_partials = _env_bool(PTG2_KEEP_PARTIAL_ENV, True) if keep_partial_artifacts is None else keep_partial_artifacts
    partial_path, temporary_path, private_directory = _raw_download_paths(
        store,
        canonical_url=canonical_url,
        url=url,
        keep_partials=keep_partials,
        reuse_raw_artifacts=reuse_raw_artifacts,
    )
    return keep_partials, partial_path, temporary_path, private_directory


def _emit_download_started(
    url: str,
    head: PTG2HeadMetadata,
    started_at: float,
) -> None:
    _emit_download_progress(
        url=url,
        bytes_read=0,
        total_bytes=head.content_length,
        started_at=started_at,
        done=False,
    )


def _resolve_active_transport(transport: _DownloadTransport | None) -> _DownloadTransport:
    resolved = transport or _DownloadTransport()
    if resolved.policy is None:
        active_policy = active_hospital_download_policy()
        if active_policy is not None:
            return replace(resolved, policy=active_policy)
    return resolved


async def _download_head_metadata(
    url: str,
    transport: _DownloadTransport,
    *,
    exact_get_evidence: bool = False,
    max_bytes: int | None = None,
) -> PTG2HeadMetadata:
    if transport.proxy_url:
        return PTG2HeadMetadata(url=url, supports_head=False)
    if transport.policy is not None and transport.policy.should_skip_head(
        exact_get_evidence=exact_get_evidence,
        max_bytes=max_bytes,
        range_min_bytes=_range_download_min_bytes(),
    ):
        return PTG2HeadMetadata(url=url, supports_head=False)
    return await fetch_head_metadata(
        url,
        **_user_agent_kwargs(transport.user_agent),
    )


def _validate_and_publish_raw_download_sync(
    url: str,
    store: PTG2ArtifactStore,
    temporary_path: Path,
    download_result: _SingleGetResult,
    reuse_raw_artifacts: bool,
    private_directory: tempfile.TemporaryDirectory[str] | None,
    should_validate_gzip: bool,
) -> tuple[Path, str, int]:
    if should_validate_gzip:
        gzip_error = _gzip_integrity_error(url, temporary_path, max_bytes=None)
        if gzip_error:
            raise _UnexpectedArtifactContainerError(gzip_error)
    return _publish_raw_download(
        store,
        temporary_path,
        download_result=download_result,
        reuse_raw_artifacts=reuse_raw_artifacts,
        private_stage_directory=private_directory,
    )


async def _validate_and_publish_raw_download(
    url: str,
    store: PTG2ArtifactStore,
    temporary_path: Path,
    download_result: _SingleGetResult,
    reuse_raw_artifacts: bool,
    private_directory: tempfile.TemporaryDirectory[str] | None,
    started_at: float,
    should_validate_gzip: bool,
) -> tuple[Path, str, int]:
    final_path, actual_sha, actual_size = await drain_operation(
        asyncio.to_thread(
            _validate_and_publish_raw_download_sync,
            url,
            store,
            temporary_path,
            download_result,
            reuse_raw_artifacts,
            private_directory,
            should_validate_gzip,
        ),
        preserve_cancellation=True,
    )
    _emit_download_progress(
        url=url,
        bytes_read=actual_size,
        total_bytes=download_result[3] or actual_size,
        started_at=started_at,
        done=True,
    )
    return final_path, actual_sha, actual_size


@dataclass(frozen=True)
class _LockedDownloadContext:
    url: str
    canonical_url: str
    head: PTG2HeadMetadata
    reuse_raw_artifacts: bool
    max_bytes: int | None
    keep_partial_artifacts: bool | None
    exact_get_evidence: bool
    transport: _DownloadTransport
    started_at: float
    should_validate_gzip: bool


async def _execute_locked_raw_download(
    store: PTG2ArtifactStore,
    spec: _LockedDownloadContext,
) -> PTG2RawArtifact:
    keep_partials, partial_path, temporary_path, private_stage_directory = _prepare_raw_download(
        store,
        canonical_url=spec.canonical_url,
        url=spec.url,
        reuse_raw_artifacts=spec.reuse_raw_artifacts,
        keep_partial_artifacts=spec.keep_partial_artifacts,
    )
    failure_digest, downloaded_byte_count = hashlib.sha256(), 0
    _emit_download_started(spec.url, spec.head, spec.started_at)
    try:
        download_result = await _download_raw_to_path(
            spec.url,
            temporary_path,
            head=spec.head,
            max_bytes=spec.max_bytes,
            started_at=spec.started_at,
            exact_get_evidence=spec.exact_get_evidence,
            transport=spec.transport,
            failure_digest=failure_digest,
        )
        failure_digest, downloaded_byte_count = download_result[:2]
        final_path, actual_sha, actual_size = await _validate_and_publish_raw_download(
            spec.url,
            store,
            temporary_path,
            download_result,
            spec.reuse_raw_artifacts,
            private_stage_directory,
            spec.started_at,
            spec.should_validate_gzip,
        )
        return _raw_artifact_from_download(
            spec.url, spec.canonical_url, store, spec.head, download_result, final_path, actual_sha, actual_size
        )
    except BaseException as exc:
        _ensure_download_body_marker(exc, downloaded_byte_count)
        _record_partial_raw_artifact(
            store,
            url=spec.url,
            canonical_url=spec.canonical_url,
            temporary_path=temporary_path,
            partial_path=partial_path,
            keep_partials=keep_partials,
            digest=failure_digest,
            error=exc,
        )
        raise
    finally:
        if private_stage_directory is not None:
            private_stage_directory.cleanup()


async def _download_raw_artifact_locked(
    url: str,
    *,
    store: PTG2ArtifactStore,
    canonical_url: str,
    reuse_raw_artifacts: bool,
    max_bytes: int | None,
    keep_partial_artifacts: bool | None,
    exact_get_evidence: bool = False,
    transport: _DownloadTransport | None = None,
) -> PTG2RawArtifact:
    """Run one raw download after this canonical URL has been serialized."""
    transport = _resolve_active_transport(transport)
    head = await _download_head_metadata(url, transport, exact_get_evidence=exact_get_evidence, max_bytes=max_bytes)
    progress_started_at = time.monotonic()
    should_validate_downloaded_gzip = _env_bool(_GZIP_VALIDATE_FRESH_ENV, False)
    if reuse_raw_artifacts:
        reused, corrupt_candidate = await drain_operation(
            asyncio.to_thread(
                _try_reuse_raw_artifact,
                url,
                store=store,
                canonical_url=canonical_url,
                head=head,
                started_at=progress_started_at,
                retained_raw_pin=transport.retained_raw_pin,
            ),
            preserve_cancellation=True,
        )
        if reused is not None:
            return reused
        should_validate_downloaded_gzip |= corrupt_candidate
    return await _execute_locked_raw_download(
        store,
        _LockedDownloadContext(
            url=url,
            canonical_url=canonical_url,
            head=head,
            reuse_raw_artifacts=reuse_raw_artifacts,
            max_bytes=max_bytes,
            keep_partial_artifacts=keep_partial_artifacts,
            exact_get_evidence=exact_get_evidence,
            transport=transport,
            started_at=progress_started_at,
            should_validate_gzip=should_validate_downloaded_gzip,
        ),
    )


async def materialize_json_source(
    url: str,
    output_dir: str | Path,
    reuse_raw_artifacts: bool = True,
    max_bytes: int | None = None,
    materialize_logical: bool = True,
    keep_partial_artifacts: bool | None = None,
    artifact_stage_observer: PTG2ArtifactStageObserver | None = None,
) -> tuple[PTG2RawArtifact, PTG2LogicalArtifact]:
    """Download a source and return its raw and logical artifact identities."""
    raw_artifact = await download_raw_artifact(
        url,
        reuse_raw_artifacts=reuse_raw_artifacts,
        max_bytes=max_bytes,
        keep_partial_artifacts=keep_partial_artifacts,
    )
    _observe_raw_artifact_stage(artifact_stage_observer, raw_artifact)
    logical_artifact = (
        stream_logical_artifact(raw_artifact.raw_path, output_dir=output_dir)
        if materialize_logical or _should_materialize_logical_artifact(raw_artifact.raw_path)
        else logical_artifact_identity(
            raw_artifact.raw_path,
            raw_sha256=raw_artifact.raw_sha256,
            raw_byte_count=raw_artifact.byte_count,
            allow_deferred=True,
        )
    )
    _observe_logical_artifact_stage(
        artifact_stage_observer,
        logical_artifact,
    )
    return raw_artifact, logical_artifact


def _should_materialize_logical_artifact(raw_path: str | Path) -> bool:
    try:
        return zipfile.is_zipfile(raw_path)
    except OSError:
        return False


def _retained_logical_artifact_dir(store: PTG2ArtifactStore, raw_artifact: PTG2RawArtifact) -> Path:
    digest = raw_artifact.raw_sha256
    path = store.root / "logical" / digest[:2] / digest[2:4] / digest
    path.mkdir(parents=True, exist_ok=True)
    return path


def _reusable_logical_candidate(
    store: PTG2ArtifactStore,
    raw_artifact: PTG2RawArtifact,
    candidate_by_name: Mapping[str, Any],
) -> PTG2LogicalArtifact | None:
    logical_uri = candidate_by_name.get("logical_storage_uri") or candidate_by_name.get("storage_uri")
    logical_sha256 = str(candidate_by_name.get("logical_sha256") or "")
    if not logical_uri or re.fullmatch(r"[0-9a-f]{64}", logical_sha256) is None:
        return None
    logical_path = store.path_from_uri(str(logical_uri))
    try:
        expected_size = int(candidate_by_name.get("byte_count"))
        is_size_matching = logical_path.stat().st_size == expected_size
    except OSError, TypeError, ValueError:
        return None
    try:
        is_protected = is_size_matching and protect_existing_artifact(
            store,
            logical_path,
        )
    except ValueError:
        return None
    if not is_protected:
        return None
    actual_sha256, _actual_size = sha256_file(logical_path)
    if actual_sha256 != logical_sha256:
        store.record_manifest(
            {
                "artifact_kind": "logical_json",
                "raw_sha256": raw_artifact.raw_sha256,
                "logical_sha256": logical_sha256,
                "logical_storage_uri": store.storage_uri(logical_path),
                "status": "corrupt",
                "actual_sha256": actual_sha256,
            }
        )
        return None
    return PTG2LogicalArtifact(
        logical_path=str(logical_path),
        logical_sha256=logical_sha256,
        byte_count=expected_size,
        compression=candidate_by_name.get("compression"),
        member_name=candidate_by_name.get("member_name"),
        reused=True,
    )


def _materialize_retained_logical_artifact(
    store: PTG2ArtifactStore,
    raw_artifact: PTG2RawArtifact,
    logical_dir: Path,
    *,
    reuse_retained_logical_artifacts: bool,
) -> PTG2LogicalArtifact:
    with tempfile.TemporaryDirectory(
        prefix=f"logical-{raw_artifact.raw_sha256[:12]}-",
        dir=store.tmp_dir,
    ) as temporary_dir:
        staged_artifact = stream_logical_artifact(
            raw_artifact.raw_path,
            output_dir=temporary_dir,
        )
        final_path = logical_dir / f"{staged_artifact.logical_sha256}.json"
        if reuse_retained_logical_artifacts:
            publish_artifact_file(
                store,
                staged_artifact.logical_path,
                final_path,
                expected_sha256=staged_artifact.logical_sha256,
            )
        else:
            with _capture_streamed_artifact_stage(
                store,
                staged_artifact.logical_path,
                streamed_sha256=staged_artifact.logical_sha256,
                streamed_byte_count=staged_artifact.byte_count,
            ) as verified_stage:
                final_path = publish_verified_artifact_stage(
                    store,
                    verified_stage,
                    artifact_kind="logical",
                    suffix=".json",
                    namespace_sha256=raw_artifact.raw_sha256,
                )
    retained_artifact = replace(
        staged_artifact,
        logical_path=str(final_path),
        reused=False,
    )
    store.record_manifest(
        {
            "artifact_kind": "logical_json",
            "raw_sha256": raw_artifact.raw_sha256,
            "logical_sha256": retained_artifact.logical_sha256,
            "logical_storage_uri": store.storage_uri(final_path),
            "byte_count": retained_artifact.byte_count,
            "compression": retained_artifact.compression,
            "member_name": retained_artifact.member_name,
            "status": "available",
        }
    )
    return retained_artifact


async def _retained_logical_artifact(
    store: PTG2ArtifactStore,
    raw_artifact: PTG2RawArtifact,
    *,
    reuse_retained_logical_artifacts: bool = True,
) -> PTG2LogicalArtifact:
    """Expand or reuse the retained logical artifact for raw input."""
    logical_dir = _retained_logical_artifact_dir(store, raw_artifact)
    protect_artifact_prefix(store, logical_dir)
    async with async_named_artifact_lock(
        store,
        "logical",
        raw_artifact.raw_sha256,
    ):
        logical_candidates = (
            reversed(store.find_logical_candidates(raw_artifact.raw_sha256)) if reuse_retained_logical_artifacts else ()
        )
        for candidate_by_name in logical_candidates:
            reusable_artifact = await drain_operation(
                asyncio.to_thread(
                    _reusable_logical_candidate,
                    store,
                    raw_artifact,
                    candidate_by_name,
                ),
                preserve_cancellation=True,
            )
            if reusable_artifact is not None:
                return reusable_artifact
        return await drain_operation(
            asyncio.to_thread(
                _materialize_retained_logical_artifact,
                store,
                raw_artifact,
                logical_dir,
                reuse_retained_logical_artifacts=(reuse_retained_logical_artifacts),
            ),
            preserve_cancellation=True,
        )


def _materialize_json_source_from_facade():
    ptg_module = sys.modules.get("process.ptg")
    return getattr(ptg_module, "materialize_json_source", materialize_json_source)


def _observe_raw_artifact_stage(
    observer: PTG2ArtifactStageObserver | None,
    artifact: PTG2RawArtifact,
) -> None:
    if observer is None:
        return
    observer(
        PTG2ArtifactStageObservation(
            artifact_kind=PTG2_ARTIFACT_RAW,
            identity_sha256=artifact.raw_sha256,
            byte_count=artifact.byte_count,
            reused=artifact.reused,
        )
    )


def _observe_logical_artifact_stage(
    observer: PTG2ArtifactStageObserver | None,
    artifact: PTG2LogicalArtifact,
) -> None:
    if observer is None:
        return
    observer(
        PTG2ArtifactStageObservation(
            artifact_kind=PTG2_ARTIFACT_LOGICAL_JSON,
            identity_sha256=artifact.logical_sha256,
            byte_count=artifact.byte_count,
            reused=artifact.reused,
            logical_hash_deferred=artifact.logical_hash_deferred,
        )
    )


def _download_ptg_artifact_sync(job: dict[str, object], **kwargs) -> PTG2DownloadedJob:
    live_progress_context = kwargs.pop("live_progress_context", None)
    artifact_lease_id = kwargs.pop("artifact_lease_id", None)
    ptg_module = sys.modules.get("process.ptg")
    downloader = getattr(ptg_module, "_download_ptg_job_artifact_sync", _download_ptg_job_artifact_sync)
    with bind_artifact_lease(str(artifact_lease_id) if artifact_lease_id else None):
        if isinstance(live_progress_context, dict) and live_progress_context:
            token = set_live_progress_context(**live_progress_context)
            try:
                return downloader(job, **kwargs)
            finally:
                reset_live_progress_context(token)
        return downloader(job, **kwargs)


_download_ptg_job_artifact_sync_from_facade = _download_ptg_artifact_sync


def _download_failure(
    job: dict[str, Any],
    error: Exception,
) -> PTG2DownloadedJob:
    is_private_source = bool(job.get("_ptg_progress_private"))
    if not is_private_source and not isinstance(job.get("_frozen_rate_file"), dict):
        return PTG2DownloadedJob(job=job, error=str(error))
    safe_label = str(job.get("_ptg_progress_label") or "protected-source")[:128]
    return PTG2DownloadedJob(
        job=job,
        error=f"{safe_label} acquisition failed ({type(error).__name__})",
    )


async def _download_job_raw_artifact(
    job: dict[str, Any],
    store: PTG2ArtifactStore,
    reuse_raw_artifacts: bool,
    max_bytes: int | None,
    keep_partial_artifacts: bool | None,
) -> PTG2RawArtifact:
    """Carry validated frozen byte pins into the shared request path."""
    options_by_name = dict(
        store=store,
        reuse_raw_artifacts=reuse_raw_artifacts,
        max_bytes=max_bytes,
        keep_partial_artifacts=keep_partial_artifacts,
    )
    descriptor_by_field = job.get("_frozen_rate_file")
    if not isinstance(descriptor_by_field, dict):
        return await download_raw_artifact(job["url"], **options_by_name)
    # Frozen dispatch validates this descriptor. A transport flag alone does
    # not authorize replay of a completed cached artifact.
    raw_pin = (descriptor_by_field["raw_sha256"], descriptor_by_field["content_length"])
    return await _download_raw_request(
        job["url"],
        **options_by_name,
        exact_get_evidence=True,
        transport=_DownloadTransport(retained_raw_pin=raw_pin),
    )


async def _download_ptg_job_artifact(
    job: dict[str, Any],
    *,
    reuse_raw_artifacts: bool,
    max_bytes: int | None,
    keep_partial_artifacts: bool | None,
    artifact_stage_observer: PTG2ArtifactStageObserver | None = None,
) -> PTG2DownloadedJob:
    """Acquire and validate one job without leaking protected failures."""

    try:
        store = PTG2ArtifactStore()
        frozen_descriptor = job.get("_frozen_rate_file")
        raw_artifact = await _download_job_raw_artifact(
            job,
            store,
            reuse_raw_artifacts,
            max_bytes,
            keep_partial_artifacts,
        )
        _observe_raw_artifact_stage(artifact_stage_observer, raw_artifact)
        logical_artifact = (
            await _retained_logical_artifact(
                store,
                raw_artifact,
                reuse_retained_logical_artifacts=reuse_raw_artifacts,
            )
            if _should_materialize_logical_artifact(raw_artifact.raw_path)
            else logical_artifact_identity(
                raw_artifact.raw_path,
                raw_sha256=raw_artifact.raw_sha256,
                raw_byte_count=raw_artifact.byte_count,
                allow_deferred=True,
            )
        )
        if isinstance(frozen_descriptor, dict):
            validate_frozen_artifacts(
                frozen_descriptor,
                raw_artifact,
                logical_artifact,
            )
        _observe_logical_artifact_stage(
            artifact_stage_observer,
            logical_artifact,
        )
        return PTG2DownloadedJob(job=job, raw_artifact=raw_artifact, logical_artifact=logical_artifact)
    except PTG2ArtifactStageFreshnessError, FrozenRateFileMismatchError:
        raise
    except Exception as exc:
        return _download_failure(job, exc)


def _download_ptg_job_artifact_sync(
    job: dict[str, Any],
    *,
    reuse_raw_artifacts: bool,
    max_bytes: int | None,
    keep_partial_artifacts: bool | None,
    artifact_stage_observer: PTG2ArtifactStageObserver | None = None,
) -> PTG2DownloadedJob:
    return asyncio.run(
        _download_ptg_job_artifact(
            job,
            reuse_raw_artifacts=reuse_raw_artifacts,
            max_bytes=max_bytes,
            keep_partial_artifacts=keep_partial_artifacts,
            artifact_stage_observer=artifact_stage_observer,
        )
    )


@dataclass
class _DownloadQueueState:
    executor: concurrent.futures.ThreadPoolExecutor
    pending_tasks: set[asyncio.Future[PTG2DownloadedJob]]
    job_iterator: Any
    download_tasks: int
    base_live_progress_context: Mapping[str, Any]
    artifact_lease_id: str | None
    job_count: int
    scheduled_job_indexes: Any
    reuse_raw_artifacts: bool
    max_bytes: int | None
    keep_partial_artifacts: bool | None
    artifact_stage_observer: PTG2ArtifactStageObserver | None
    progress_start_pct: float
    progress_end_pct: float

    def _job_progress_context(
        self,
        job_by_name: Mapping[str, Any],
        scheduled_job_index: int,
    ) -> dict[str, Any]:
        job_index = (
            _progress_job_index(dict(job_by_name)) if "_ptg_progress_index" in job_by_name else scheduled_job_index
        )
        job_total = max(
            _progress_job_total(dict(job_by_name), self.job_count),
            1,
        )
        has_single_progress_span = self.job_count == 1 and self.progress_end_pct > self.progress_start_pct
        is_private_source = bool(job_by_name.get("_ptg_progress_private"))
        return {
            **self.base_live_progress_context,
            "overall_progress_start_pct": self.progress_start_pct,
            "overall_progress_end_pct": (
                self.progress_end_pct if has_single_progress_span else self.progress_start_pct
            ),
            "run_progress_hold_pct": (None if has_single_progress_span else self.progress_start_pct),
            "file_index": job_index + 1,
            "file_count": job_total,
            "file_name": (
                str(job_by_name.get("_ptg_progress_label") or "")
                if is_private_source
                else _safe_download_label(str(job_by_name.get("url") or ""))
            ),
            "private_source": is_private_source,
        }

    def schedule_more(self) -> None:
        """Start downloads up to the configured in-flight task limit."""

        while len(self.pending_tasks) < self.download_tasks:
            try:
                job_by_name = next(self.job_iterator)
            except StopIteration:
                return
            job_progress_context = self._job_progress_context(
                job_by_name,
                next(self.scheduled_job_indexes),
            )
            download_options_by_name = {
                "reuse_raw_artifacts": self.reuse_raw_artifacts,
                "max_bytes": self.max_bytes,
                "keep_partial_artifacts": self.keep_partial_artifacts,
                "live_progress_context": job_progress_context,
                "artifact_lease_id": self.artifact_lease_id,
            }
            if self.artifact_stage_observer is not None:
                download_options_by_name["artifact_stage_observer"] = self.artifact_stage_observer
            self.pending_tasks.add(
                asyncio.wrap_future(
                    self.executor.submit(
                        _download_ptg_job_artifact_sync_from_facade,
                        job_by_name,
                        **download_options_by_name,
                    )
                )
            )


async def _iter_downloaded_ptg_jobs(
    jobs: list[dict[str, Any]],
    *,
    reuse_raw_artifacts: bool,
    max_bytes: int | None,
    keep_partial_artifacts: bool | None,
    artifact_stage_observer: PTG2ArtifactStageObserver | None = None,
    progress_start_pct: float = 5.0,
    progress_end_pct: float = 20.0,
):
    """Yield PTG jobs after acquiring their retained artifacts."""
    download_tasks = max(_env_int(PTG2_DOWNLOAD_TASKS_ENV, PTG2_DEFAULT_DOWNLOAD_TASKS), 1)
    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=download_tasks,
        thread_name_prefix="ptg2-download",
    )
    queue_state = _DownloadQueueState(
        executor=executor,
        pending_tasks=set(),
        job_iterator=iter(jobs),
        download_tasks=download_tasks,
        base_live_progress_context=current_live_progress_context(),
        artifact_lease_id=current_artifact_lease_id(),
        job_count=max(len(jobs), 1),
        scheduled_job_indexes=itertools.count(),
        reuse_raw_artifacts=reuse_raw_artifacts,
        max_bytes=max_bytes,
        keep_partial_artifacts=keep_partial_artifacts,
        artifact_stage_observer=artifact_stage_observer,
        progress_start_pct=progress_start_pct,
        progress_end_pct=progress_end_pct,
    )
    queue_state.schedule_more()
    try:
        while queue_state.pending_tasks:
            done_tasks, queue_state.pending_tasks = await asyncio.wait(
                queue_state.pending_tasks,
                return_when=asyncio.FIRST_COMPLETED,
            )
            completed_downloads = [task.result() for task in done_tasks]
            queue_state.schedule_more()
            for downloaded in completed_downloads:
                yield downloaded
    finally:
        for task in queue_state.pending_tasks:
            task.cancel()
        if queue_state.pending_tasks:
            await asyncio.gather(
                *queue_state.pending_tasks,
                return_exceptions=True,
            )
        # Running thread-pool calls cannot be cancelled by their asyncio
        # wrappers. Wait for them before the import-level artifact lease is
        # released, otherwise GC could reclaim a file a worker still uses.
        await asyncio.to_thread(
            executor.shutdown,
            wait=True,
            cancel_futures=True,
        )
