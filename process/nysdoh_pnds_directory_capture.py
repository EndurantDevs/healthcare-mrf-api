# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Quarterly Socrata edition discovery, resumable ZIP download, and Deflate64 streaming capture."""

from __future__ import annotations

import asyncio
import csv
import gzip
import hashlib
import io
import os
import re
import shutil
import ssl
import subprocess
import tempfile
import threading
import zipfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlsplit

import aiohttp

from process.nysdoh_pnds_directory_contract import (
    ADAPTER_ID,
    ALLOWED_ARCHIVE_REDIRECT_HOSTS,
    ALLOWED_HOSTS,
    CATALOG_SEARCH_URL,
    COVERAGE_MODE,
    DOWNLOAD_CHUNK_BYTES,
    EMITTED_SELECTORS,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_ARCHIVE_BYTES,
    MAX_DOWNLOAD_ATTEMPTS,
    MAX_METADATA_BYTES,
    MAX_REDIRECTS,
    ORG_NAME,
    PREFIX,
    PUBLISHER_HOST,
    REQUEST_TIMEOUT_SECONDS,
    RESOURCE_TYPES,
    RETAINED_UNEMITTED_PLANS,
    SOURCE_ID,
    TRANSPORT,
    URN,
    USER_AGENT,
    NysdohPndsDirectoryError,
    PndsEdition,
    PndsNetworkSelector,
    PndsRetainedPlan,
    build_view_metadata_url,
    normalize_etag,
    parse_view_metadata,
    require,
    select_latest_catalog_view,
    select_zip_members,
    validated_url,
)
from process.nysdoh_pnds_directory_normalization import PndsAccumulator, PndsNormalizationSummary
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import retry_delay, strict_json
from process.vsp_directory_store import _directory

_CONTENT_RANGE_RE = re.compile(r"^bytes\s+(\d+)-(\d+)/(\d+)$")
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})
_HOLD_STATUSES = frozenset({401, 403})
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CANCEL_POLL_SECONDS = 0.25


def _atomic_file(path: Path, raw_bytes: bytes, *, immutable: bool = False) -> None:
    _directory(path.parent)
    fd, temporary = tempfile.mkstemp(prefix=".nysdoh-pnds-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(raw_bytes)
            output.flush()
            os.fsync(output.fileno())
            os.fchmod(output.fileno(), 0o640)
        if immutable:
            try:
                os.link(temporary, path)
            except FileExistsError:
                require(path.read_bytes() == raw_bytes, "nysdoh_pnds_retained_evidence_changed")
        else:
            os.replace(temporary, path)
        parent_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        Path(temporary).unlink(missing_ok=True)


def _file_sha256(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    total_bytes = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
            total_bytes += len(chunk)
    return total_bytes, digest.hexdigest()


def _selectors_digest(
    selectors: tuple[PndsNetworkSelector, ...],
    retained_plans: tuple[PndsRetainedPlan, ...],
) -> str:
    serialized = canonical_json(
        {
            "selectors": [
                [
                    entry.key,
                    entry.org_id,
                    entry.pndsid,
                    entry.plan_name,
                    entry.provider_indicator,
                    entry.ancillary_indicator,
                ]
                for entry in selectors
            ],
            "retained": [[entry.key, entry.pndsid, entry.plan_name] for entry in retained_plans],
        }
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def configured_root() -> Path:
    """Return the dedicated NYSDOH PNDS directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "nysdoh_pnds_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "nysdoh_pnds_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise NysdohPndsDirectoryError("nysdoh_pnds_artifact_root_invalid") from error


def _resolve_unzip_executable(explicit_executable: str | None) -> str:
    candidate = explicit_executable or shutil.which("unzip")
    require(bool(candidate), "nysdoh_pnds_unzip_missing")
    return str(candidate)


@dataclass(frozen=True)
class CompletedNysdohPndsCapture:
    """Immutable verified normalized output ready for isolated candidate COPY."""

    path: Path
    manifest_by_field: dict[str, Any]
    capture_id: str

    @property
    def proof(self) -> dict[str, Any]:
        """Return compact capture proof without provider details or secrets."""
        return self.manifest_by_field["proof"]

    @property
    def resource_counts(self) -> dict[str, int]:
        """Return exact normalized resource counts across all M5 families."""
        return self.proof["resource_counts"]

    def iter_resources(self):
        """Stream sorted M5 resources while verifying manifest and per-family NDJSON digests."""
        proof_map = {key: entry for key, entry in self.proof.items() if key != "capture_sha256"}
        manifest_map = {**self.manifest_by_field, "proof": proof_map}
        require(
            self.manifest_by_field.get("capture_id") == self.capture_id
            and self.manifest_by_field.get("source_id") == SOURCE_ID
            and self.manifest_by_field.get("adapter_id") == ADAPTER_ID,
            "nysdoh_pnds_capture_identity_changed",
        )
        expected_hash = hashlib.sha256(canonical_json(manifest_map).encode("utf-8")).hexdigest()
        require(expected_hash == self.proof.get("capture_sha256"), "nysdoh_pnds_capture_manifest_changed")
        require(set(self.resource_counts) == set(RESOURCE_TYPES), "nysdoh_pnds_normalized_families_invalid")
        previous_key: tuple[str, str] | None = None
        for family in sorted(RESOURCE_TYPES):
            descriptor = self.manifest_by_field["outputs"].get(family)
            if descriptor is None:
                require(self.resource_counts[family] == 0, "nysdoh_pnds_normalized_output_missing")
                continue
            file_hash = descriptor.get("sha256")
            require(
                type(file_hash) is str
                and _SHA256_RE.fullmatch(file_hash) is not None
                and descriptor.get("filename") == f"{family}-{file_hash}.ndjson",
                "nysdoh_pnds_normalized_output_invalid",
            )
            digest, streamed_count = hashlib.sha256(), 0
            with (self.path / "normalized" / descriptor["filename"]).open("rb") as stream:
                for line in stream:
                    digest.update(line)
                    resource_map = strict_json(line)
                    resource_key = (resource_map.get("resourceType"), resource_map.get("id"))
                    require(
                        resource_key[0] == family
                        and type(resource_key[1]) is str
                        and (previous_key is None or resource_key > previous_key),
                        "nysdoh_pnds_normalized_order_invalid",
                    )
                    previous_key = resource_key
                    streamed_count += 1
                    yield resource_map
            require(
                streamed_count == self.resource_counts[family] and digest.hexdigest() == file_hash,
                "nysdoh_pnds_normalized_output_changed",
            )


class NysdohPndsCaptureStore:
    """Source-wide lock, frozen quarterly edition state, archive resume, and immutable extracts."""

    def __init__(self, root: Path | str, root_run_id: str, *, selectors_sha256: str, require_retained: bool = False):
        require(type(root_run_id) is str and 0 < len(root_run_id) <= 256, "nysdoh_pnds_capture_identity_invalid")
        require(
            type(selectors_sha256) is str and _SHA256_RE.fullmatch(selectors_sha256) is not None,
            "nysdoh_pnds_capture_identity_invalid",
        )
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise NysdohPndsDirectoryError("nysdoh_pnds_artifact_root_invalid") from error
        self.root_run_id = root_run_id
        self.capture_id = hashlib.sha256(canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode()).hexdigest()
        self.path = self.root / self.capture_id
        self.archive_dir = self.path / "archive"
        self.extract_dir = self.path / "extract"
        self.normalized_dir = self.path / "normalized"
        self.archive_path = self.archive_dir / "source.zip"
        self.archive_part_path = self.archive_dir / "source.zip.part"
        self.selectors_sha256 = selectors_sha256
        self._require_retained = require_retained
        self._expected_identity = canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "source_id": SOURCE_ID,
                "root_run_id": root_run_id,
                "capture_id": self.capture_id,
                "selectors_sha256": selectors_sha256,
            }
        ).encode("utf-8")

    def acquire(self) -> None:
        """Acquire exclusive source lock and verify or persist immutable capture identity."""
        require(self._lock.try_acquire(blocking=False) is not None, "nysdoh_pnds_source_capture_already_active")
        try:
            identity_path = self.path / "identity.json"
            if self._require_retained:
                require(
                    identity_path.is_file() and identity_path.read_bytes() == self._expected_identity,
                    "nysdoh_pnds_retained_capture_required",
                )
            else:
                _atomic_file(identity_path, self._expected_identity, immutable=True)
            _directory(self.path)
        except Exception:
            self.release()
            raise

    def release(self) -> None:
        """Release the source-wide exclusive capture lock."""
        self._lock.release()

    def load_complete(self) -> dict[str, Any] | None:
        """Load immutable complete.json when this capture root already finished."""
        complete_path = self.path / "complete.json"
        return strict_json(complete_path.read_bytes()) if complete_path.is_file() else None

    def write_complete(self, manifest_by_field: dict[str, Any]) -> None:
        """Atomically persist immutable complete.json after all normalized NDJSON files are fsynced."""
        _atomic_file(self.path / "complete.json", canonical_json(manifest_by_field).encode("utf-8"), immutable=True)

    def load_edition(self) -> PndsEdition | None:
        """Load frozen Socrata edition metadata for this capture root, if already captured."""
        edition_path = self.path / "edition.json"
        return PndsEdition.from_dict(strict_json(edition_path.read_bytes())) if edition_path.is_file() else None

    def write_edition(self, edition: PndsEdition) -> None:
        """Freeze resolved Socrata view metadata immutably for the lifetime of this capture root."""
        _atomic_file(self.path / "edition.json", canonical_json(edition.to_dict()).encode("utf-8"), immutable=True)

    def load_verified_archive_receipt(self, edition: PndsEdition) -> dict[str, Any] | None:
        """Return verified archive receipt when source.zip matches frozen size and SHA-256."""
        receipt_path = self.archive_dir / "receipt.json"
        if not receipt_path.is_file() or not self.archive_path.is_file():
            return None
        receipt_map = strict_json(receipt_path.read_bytes())
        require(
            receipt_map.get("view_id") == edition.view_id
            and receipt_map.get("blob_id") == edition.blob_id
            and receipt_map.get("byte_count") == edition.blob_size
            and type(receipt_map.get("sha256")) is str
            and _SHA256_RE.fullmatch(receipt_map["sha256"]) is not None,
            "nysdoh_pnds_archive_receipt_invalid",
        )
        actual_size, actual_hash = _file_sha256(self.archive_path)
        require(
            actual_size == edition.blob_size and actual_hash == receipt_map["sha256"],
            "nysdoh_pnds_archive_digest_mismatch",
        )
        return receipt_map

    def commit_archive(self, edition: PndsEdition, *, byte_count: int, sha256: str, etag: str) -> dict[str, Any]:
        """Finalize downloaded .part file to immutable source.zip and record its verified receipt."""
        require(byte_count == edition.blob_size, "nysdoh_pnds_archive_size_mismatch")
        require(_SHA256_RE.fullmatch(sha256) is not None, "nysdoh_pnds_archive_receipt_invalid")
        os.chmod(self.archive_part_path, 0o640)
        os.replace(self.archive_part_path, self.archive_path)
        parent_fd = os.open(self.archive_dir, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
        receipt_map = {
            "view_id": edition.view_id,
            "blob_id": edition.blob_id,
            "blob_filename": edition.blob_filename,
            "byte_count": byte_count,
            "sha256": sha256,
            "etag": etag,
            "recorded_at": datetime.now(UTC).isoformat(),
        }
        _atomic_file(self.archive_dir / "receipt.json", canonical_json(receipt_map).encode("utf-8"), immutable=True)
        return receipt_map

    def load_verified_extract_receipt(self, edition: PndsEdition) -> dict[str, Any] | None:
        """Return verified extract receipt when retained filtered .csv.gz files are intact."""
        receipt_path = self.extract_dir / "receipt.json"
        if not receipt_path.is_file():
            return None
        receipt_map = strict_json(receipt_path.read_bytes())
        require(
            receipt_map.get("view_id") == edition.view_id
            and receipt_map.get("blob_id") == edition.blob_id
            and receipt_map.get("quarter_year") == edition.quarter_year,
            "nysdoh_pnds_extract_receipt_invalid",
        )
        for key in ("provider_extract", "ancillary_extract"):
            descriptor = receipt_map.get(key)
            if descriptor is None:
                require(key != "provider_extract", "nysdoh_pnds_extract_receipt_invalid")
                continue
            extract_file = self.extract_dir / descriptor["filename"]
            require(extract_file.is_file(), "nysdoh_pnds_extract_file_missing")
            actual_size, actual_hash = _file_sha256(extract_file)
            require(
                actual_size == descriptor["byte_count"] and actual_hash == descriptor["sha256"],
                "nysdoh_pnds_extract_digest_mismatch",
            )
        return receipt_map

    def write_extract_receipt(self, receipt_map: dict[str, Any]) -> None:
        """Persist immutable receipt describing the retained filtered CSV extracts."""
        _atomic_file(self.extract_dir / "receipt.json", canonical_json(receipt_map).encode("utf-8"), immutable=True)


def _redirect_etag_path(part_path: Path) -> Path:
    return part_path.with_name(f"{part_path.name}.etag")


def _load_redirect_etag(part_path: Path) -> str | None:
    etag_path = _redirect_etag_path(part_path)
    if not etag_path.is_file():
        return None
    return etag_path.read_text(encoding="utf-8").strip() or None


def _fsync_dir(directory: Path) -> None:
    parent_fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(parent_fd)
    finally:
        os.close(parent_fd)


def _save_redirect_etag(part_path: Path, etag: str | None) -> None:
    etag_path = _redirect_etag_path(part_path)
    if etag:
        _atomic_file(etag_path, etag.encode("utf-8"), immutable=False)
    else:
        etag_path.unlink(missing_ok=True)
        _fsync_dir(part_path.parent)


def _reset_partial_file(part_path: Path) -> None:
    part_path.unlink(missing_ok=True)
    _fsync_dir(part_path.parent)
    _save_redirect_etag(part_path, None)


def _select_write_mode(
    response,
    edition: PndsEdition,
    existing_size: int,
    *,
    is_resuming: bool,
    response_host: str = PUBLISHER_HOST,
    expected_redirect_etag: str | None = None,
) -> tuple[str, int, str]:
    response_etag = normalize_etag(response.headers.get("ETag"))
    if response_host in ALLOWED_HOSTS:
        if response_etag:
            require(response_etag == edition.blob_id, "nysdoh_pnds_archive_validator_changed")
    elif is_resuming and response.status == 206:
        require(
            expected_redirect_etag is not None and response_etag == expected_redirect_etag,
            "nysdoh_pnds_archive_validator_changed",
        )
    if is_resuming and response.status == 206:
        match = _CONTENT_RANGE_RE.fullmatch(response.headers.get("Content-Range", "").strip())
        if match is None:
            raise NysdohPndsDirectoryError("nysdoh_pnds_content_range_invalid")
        start_byte = int(match.group(1))
        end_byte = int(match.group(2))
        total_bytes = int(match.group(3))
        require(
            start_byte == existing_size and total_bytes == edition.blob_size and end_byte == edition.blob_size - 1,
            "nysdoh_pnds_content_range_invalid",
        )
        return "ab", existing_size, response_etag or edition.blob_id
    require(response.status == 200, "nysdoh_pnds_http_status_invalid")
    content_length = response.headers.get("Content-Length")
    if content_length is not None:
        require(
            content_length.isdigit() and int(content_length) == edition.blob_size, "nysdoh_pnds_archive_size_mismatch"
        )
    return "wb", 0, response_etag or edition.blob_id


class SocrataPndsHTTP:
    """Strict allow-listed HTTPS client with ranged resume and publisher-hold compliance."""

    def __init__(self, session: Any, proxy_binding=None, *, cancel_check=None):
        self._session = session
        self._proxy_binding = proxy_binding
        self._cancel_check = cancel_check
        self._ssl_context = ssl.create_default_context()
        self.origin_requests = 0
        self.bytes_downloaded = 0
        self._expected_redirect_etag: str | None = None

    def _request_options(self, url: str, headers_by_name: dict[str, str]) -> dict[str, Any]:
        options_map: dict[str, Any] = {
            "headers": {"User-Agent": USER_AGENT, **headers_by_name},
            "allow_redirects": False,
            "ssl": self._ssl_context,
            "timeout": aiohttp.ClientTimeout(total=None, sock_connect=30.0, sock_read=REQUEST_TIMEOUT_SECONDS),
        }
        if self._proxy_binding is not None:
            options_map.update(self._proxy_binding.select(url).request_options)
        return options_map

    async def _check_cancel(self) -> None:
        if self._cancel_check is not None:
            await self._cancel_check()

    async def _open_with_redirects(
        self, start_url: str, headers_by_name: dict[str, str], *, allow_archive_redirect: bool = False
    ) -> tuple[aiohttp.ClientResponse, str]:
        current_url = validated_url(start_url)
        current_host = (urlsplit(current_url).hostname or "").lower()
        for _ in range(MAX_REDIRECTS + 1):
            await self._check_cancel()
            self.origin_requests += 1
            response = await self._session.get(current_url, **self._request_options(current_url, headers_by_name))
            if response.status in _REDIRECT_STATUSES:
                location = response.headers.get("Location", "")
                response.release()
                require(bool(location), "nysdoh_pnds_redirect_missing_location")
                require(current_host not in ALLOWED_ARCHIVE_REDIRECT_HOSTS, "nysdoh_pnds_url_host_forbidden")
                current_url = validated_url(
                    urljoin(current_url, location), allow_archive_redirect=allow_archive_redirect
                )
                current_host = (urlsplit(current_url).hostname or "").lower()
                continue
            if response.status in _HOLD_STATUSES:
                response.release()
                raise NysdohPndsDirectoryError("nysdoh_pnds_publisher_hold")
            return response, current_host
        raise NysdohPndsDirectoryError("nysdoh_pnds_too_many_redirects")

    async def fetch_json(self, url: str) -> dict[str, Any]:
        """Fetch bounded strict JSON from an allow-listed Socrata endpoint."""
        for attempt in range(MAX_DOWNLOAD_ATTEMPTS):
            response, _ = await self._open_with_redirects(url, {"Accept": "application/json"})
            try:
                if response.status in _TRANSIENT_STATUSES and attempt + 1 < MAX_DOWNLOAD_ATTEMPTS:
                    delay = min(retry_delay(response.headers.get("Retry-After")), 60.0)
                    response.release()
                    await asyncio.sleep(delay)
                    continue
                require(response.status == 200, "nysdoh_pnds_http_status_invalid")
                chunks = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    await self._check_cancel()
                    chunks.extend(chunk)
                    require(len(chunks) <= MAX_METADATA_BYTES, "nysdoh_pnds_metadata_too_large")
                parsed = strict_json(bytes(chunks))
                require(isinstance(parsed, dict), "nysdoh_pnds_metadata_json_invalid")
                return parsed
            finally:
                response.release()
        raise NysdohPndsDirectoryError("nysdoh_pnds_http_retries_exhausted")

    async def fetch_latest_edition(self) -> PndsEdition:
        """Resolve the newest quarterly PNDS file view and freeze its metadata."""
        catalog_map = await self.fetch_json(CATALOG_SEARCH_URL)
        selected = select_latest_catalog_view(catalog_map)
        view_id = str(selected["view_id"])
        metadata_map = await self.fetch_json(build_view_metadata_url(view_id))
        return parse_view_metadata(metadata_map, expected_view_id=view_id)

    async def _write_response_body(
        self, response, edition: PndsEdition, part_path: Path, file_mode: str, start_offset: int, progress_callback
    ) -> int:
        written = start_offset
        with part_path.open(file_mode) as output:
            async for chunk in response.content.iter_chunked(DOWNLOAD_CHUNK_BYTES):
                await self._check_cancel()
                output.write(chunk)
                written += len(chunk)
                self.bytes_downloaded += len(chunk)
                require(written <= edition.blob_size <= MAX_ARCHIVE_BYTES, "nysdoh_pnds_archive_size_mismatch")
                if progress_callback is not None and written % (64 * 1024 * 1024) < len(chunk):
                    await _emit_progress(
                        progress_callback,
                        {
                            "phase": "download",
                            "view_id": edition.view_id,
                            "bytes_written": written,
                            "bytes_total": edition.blob_size,
                        },
                    )
            output.flush()
            os.fsync(output.fileno())
        return written

    async def _download_once(
        self, edition: PndsEdition, part_path: Path, existing_size: int, attempt: int, progress_callback
    ) -> tuple[bool, str]:
        headers_by_name = {"Accept-Encoding": "identity"}
        is_resuming = existing_size > 0
        if is_resuming:
            headers_by_name["Range"] = f"bytes={existing_size}-"
        response, response_host = await self._open_with_redirects(
            edition.download_url, headers_by_name, allow_archive_redirect=True
        )
        try:
            if response.status in _TRANSIENT_STATUSES and attempt + 1 < MAX_DOWNLOAD_ATTEMPTS:
                delay = min(retry_delay(response.headers.get("Retry-After")), 60.0)
                response.release()
                await asyncio.sleep(delay)
                return False, edition.blob_id
            if (
                response_host not in ALLOWED_HOSTS
                and is_resuming
                and response.status == 206
                and self._expected_redirect_etag is None
            ):
                _reset_partial_file(part_path)
                return False, edition.blob_id
            file_mode, start_offset, etag = _select_write_mode(
                response,
                edition,
                existing_size,
                is_resuming=is_resuming,
                response_host=response_host,
                expected_redirect_etag=self._expected_redirect_etag,
            )
            if file_mode == "wb":
                _reset_partial_file(part_path)
                self._expected_redirect_etag = (
                    None if response_host in ALLOWED_HOSTS else normalize_etag(response.headers.get("ETag"))
                )
                _save_redirect_etag(part_path, self._expected_redirect_etag)
            written = await self._write_response_body(
                response, edition, part_path, file_mode, start_offset, progress_callback
            )
            return written == edition.blob_size, etag
        finally:
            response.release()

    async def download_archive(
        self, edition: PndsEdition, part_path: Path, *, progress_callback=None
    ) -> tuple[int, str, str]:
        """Download the PNDS ZIP archive to part_path using ranged resume on matching validators."""
        _directory(part_path.parent)
        for attempt in range(MAX_DOWNLOAD_ATTEMPTS):
            existing_size = part_path.stat().st_size if part_path.is_file() else 0
            require(existing_size <= edition.blob_size, "nysdoh_pnds_partial_archive_oversized")
            if existing_size == edition.blob_size:
                _save_redirect_etag(part_path, None)
                total_size, hex_digest = _file_sha256(part_path)
                return total_size, hex_digest, edition.blob_id
            self._expected_redirect_etag = _load_redirect_etag(part_path) if existing_size > 0 else None
            if existing_size == 0:
                _save_redirect_etag(part_path, None)
            try:
                is_done, etag = await self._download_once(edition, part_path, existing_size, attempt, progress_callback)
            except aiohttp.ClientError, TimeoutError:
                if attempt + 1 < MAX_DOWNLOAD_ATTEMPTS:
                    await asyncio.sleep(min(2.0**attempt, 30.0))
                    continue
                raise NysdohPndsDirectoryError("nysdoh_pnds_download_failed") from None
            if is_done:
                _save_redirect_etag(part_path, None)
                total_size, hex_digest = _file_sha256(part_path)
                return total_size, hex_digest, etag
        raise NysdohPndsDirectoryError("nysdoh_pnds_http_retries_exhausted")


async def _emit_progress(callback, details: dict[str, Any]) -> None:
    if callback is None:
        return
    outcome = callback(details)
    if asyncio.iscoroutine(outcome):
        await outcome


def _read_zip_member_names(archive_path: Path) -> list[str]:
    try:
        with zipfile.ZipFile(archive_path, "r") as archive:
            return archive.namelist()
    except (zipfile.BadZipFile, OSError) as error:
        raise NysdohPndsDirectoryError("nysdoh_pnds_archive_invalid") from error


def _stream_member_via_unzip(
    unzip_executable: str,
    archive_path: Path,
    member_name: str,
    extract_gz_path: Path,
    ingest_fn,
    cancel_event: threading.Event,
) -> dict[str, Any]:
    _directory(extract_gz_path.parent)
    fd, temp_gz = tempfile.mkstemp(prefix=".nysdoh-extract-", dir=extract_gz_path.parent)
    os.close(fd)
    process = subprocess.Popen(
        [unzip_executable, "-p", str(archive_path), member_name], stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    assert process.stdout is not None and process.stderr is not None
    try:

        def _on_progress(_count: int) -> None:
            if cancel_event.is_set():
                process.kill()
                raise NysdohPndsDirectoryError("nysdoh_pnds_capture_canceled")

        with gzip.open(temp_gz, "wt", encoding="utf-8", newline="", compresslevel=1) as gz_out:
            text_stream = io.TextIOWrapper(process.stdout, encoding="utf-8-sig", newline="")
            try:
                ingest_fn(text_stream, extract_writer=csv.writer(gz_out), on_progress=_on_progress)
            finally:
                text_stream.detach()
        process.stderr.read()
        require(process.wait() == 0, "nysdoh_pnds_archive_extract_failed")
        os.chmod(temp_gz, 0o640)
        os.replace(temp_gz, extract_gz_path)
        parent_fd = os.open(extract_gz_path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
        byte_count, hex_digest = _file_sha256(extract_gz_path)
        return {"member": member_name, "filename": extract_gz_path.name, "byte_count": byte_count, "sha256": hex_digest}
    except Exception:
        if process.poll() is None:
            process.kill()
            process.wait()
        raise
    finally:
        Path(temp_gz).unlink(missing_ok=True)
        process.stdout.close()
        process.stderr.close()


@dataclass(frozen=True)
class NysdohPndsCaptureOptions:
    """Optional overrides for deterministic testing and local archive parity runs."""

    artifact_root: Path | str | None = None
    selectors: tuple[PndsNetworkSelector, ...] = EMITTED_SELECTORS
    retained_plans: tuple[PndsRetainedPlan, ...] = RETAINED_UNEMITTED_PLANS
    organization_npis: frozenset[str] = frozenset()
    session: Any = None
    http_client_factory: Any = SocrataPndsHTTP
    unzip_executable: str | None = None
    local_archive_path: Path | str | None = None
    local_edition: PndsEdition | None = None
    track_parity_sets: bool = False


@dataclass(frozen=True)
class _PreparedArchive:
    edition: PndsEdition
    archive_path: Path
    archive_receipt_map: dict[str, Any] | None
    existing_extract_map: dict[str, Any] | None
    origin_requests: int
    bytes_downloaded: int
    reused_archive: bool
    reused_extract: bool


def _ingest_existing_extracts(
    store: NysdohPndsCaptureStore, accumulator: PndsAccumulator, extract_receipt_map: dict[str, Any]
) -> None:
    prov_file = store.extract_dir / extract_receipt_map["provider_extract"]["filename"]
    with gzip.open(prov_file, "rt", encoding="utf-8", newline="") as prov_stream:
        accumulator.ingest_provider_stream(prov_stream)
    anc_desc = extract_receipt_map.get("ancillary_extract")
    if anc_desc is not None:
        with gzip.open(store.extract_dir / anc_desc["filename"], "rt", encoding="utf-8", newline="") as anc_stream:
            accumulator.ingest_ancillary_stream(anc_stream)


def _extract_archive_members(
    store: NysdohPndsCaptureStore,
    prepared: _PreparedArchive,
    accumulator: PndsAccumulator,
    unzip_executable: str,
    cancel_event: threading.Event,
    *,
    track_parity_sets: bool,
) -> dict[str, Any]:
    provider_member, ancillary_member = select_zip_members(_read_zip_member_names(prepared.archive_path))
    provider_desc = _stream_member_via_unzip(
        unzip_executable,
        prepared.archive_path,
        provider_member,
        store.extract_dir / "providers.csv.gz",
        accumulator.ingest_provider_stream,
        cancel_event,
    )
    ancillary_desc = None
    if ancillary_member is not None:
        ancillary_desc = _stream_member_via_unzip(
            unzip_executable,
            prepared.archive_path,
            ancillary_member,
            store.extract_dir / "ancillary.csv.gz",
            accumulator.ingest_ancillary_stream,
            cancel_event,
        )
    snapshot = accumulator.build_summary()
    require(snapshot.quarters_seen == (prepared.edition.quarter_year,), "nysdoh_pnds_quarter_mismatch")
    extract_receipt_map: dict[str, Any] = {
        "view_id": prepared.edition.view_id,
        "blob_id": prepared.edition.blob_id,
        "quarter_year": prepared.edition.quarter_year,
        "provider_rows_read": snapshot.provider_rows_read,
        "provider_rows_matched_plan": snapshot.provider_rows_matched_plan,
        "ancillary_rows_read": snapshot.ancillary_rows_read,
        "ancillary_rows_matched_plan": snapshot.ancillary_rows_matched_plan,
        "quarters_seen": list(snapshot.quarters_seen),
        "retained_unemitted_counts": snapshot.retained_unemitted_counts,
        "provider_extract": provider_desc,
        "ancillary_extract": ancillary_desc,
        "recorded_at": datetime.now(UTC).isoformat(),
    }
    if track_parity_sets:
        extract_receipt_map["plan_parity_counts"] = snapshot.plan_parity_counts
    store.write_extract_receipt(extract_receipt_map)
    return extract_receipt_map


def _extract_and_normalize_sync(
    store: NysdohPndsCaptureStore,
    prepared: _PreparedArchive,
    options: NysdohPndsCaptureOptions,
    unzip_executable: str,
    cancel_event: threading.Event,
) -> tuple[dict[str, dict], PndsNormalizationSummary, dict[str, Any]]:
    """Run Deflate64 extraction or retained extract replay and emit sorted NDJSON families."""
    accumulator = PndsAccumulator(
        prepared.edition,
        selectors=options.selectors,
        retained_plans=options.retained_plans,
        organization_npis=options.organization_npis,
        track_parity_sets=options.track_parity_sets,
    )
    if prepared.existing_extract_map is not None:
        _ingest_existing_extracts(store, accumulator, prepared.existing_extract_map)
        extract_receipt_map = prepared.existing_extract_map
    else:
        extract_receipt_map = _extract_archive_members(
            store, prepared, accumulator, unzip_executable, cancel_event, track_parity_sets=options.track_parity_sets
        )
    outputs_by_family, summary = accumulator.write_normalized_outputs(store.normalized_dir)
    require(summary.quarters_seen == (prepared.edition.quarter_year,), "nysdoh_pnds_quarter_mismatch")
    require(
        all(
            summary.counts_by_family[name] > 0
            for name in ("Location", "Organization", "Practitioner", "PractitionerRole")
        ),
        "nysdoh_pnds_capture_empty",
    )
    return outputs_by_family, summary, extract_receipt_map


async def _run_with_cancel_poll(check_cancel, worker_fn):
    cancel_event = threading.Event()
    worker_task = asyncio.create_task(asyncio.to_thread(worker_fn, cancel_event))
    try:
        while not worker_task.done():
            await check_cancel()
            await asyncio.wait({worker_task}, timeout=_CANCEL_POLL_SECONDS)
        return await worker_task
    except BaseException:
        cancel_event.set()
        if not worker_task.done():
            await asyncio.gather(worker_task, return_exceptions=True)
        raise


def _build_complete_manifest(
    store: NysdohPndsCaptureStore,
    prepared: _PreparedArchive,
    extract_receipt_map: dict[str, Any],
    outputs_by_family: dict[str, dict],
    summary: PndsNormalizationSummary,
) -> dict[str, Any]:
    """Build the immutable completion manifest and SHA-256 capture proof."""
    edition = prepared.edition
    proof_map: dict[str, Any] = {
        "adapter_id": ADAPTER_ID,
        "normalized_output_only": True,
        "edition": {
            "view_id": edition.view_id,
            "title": edition.title,
            "quarter_year": edition.quarter_year,
            "period_start": edition.period_start,
            "period_end": edition.period_end,
            "blob_id": edition.blob_id,
            "blob_size": edition.blob_size,
            "rows_updated_at": edition.rows_updated_at,
        },
        "archive_sha256": prepared.archive_receipt_map["sha256"] if prepared.archive_receipt_map is not None else None,
        "provider_extract_sha256": extract_receipt_map["provider_extract"]["sha256"],
        "ancillary_extract_sha256": extract_receipt_map["ancillary_extract"]["sha256"]
        if extract_receipt_map.get("ancillary_extract")
        else None,
        "provider_rows_read": extract_receipt_map["provider_rows_read"],
        "provider_rows_matched_plan": summary.provider_rows_matched_plan,
        "provider_rows_emitted": summary.provider_rows_emitted,
        "provider_rows_zero_indicator": summary.provider_rows_zero_indicator,
        "provider_rows_invalid_npi": summary.provider_rows_invalid_npi,
        "provider_rows_reclassified_org": summary.provider_rows_reclassified_org,
        "ancillary_rows_read": extract_receipt_map["ancillary_rows_read"],
        "ancillary_rows_matched_plan": summary.ancillary_rows_matched_plan,
        "ancillary_rows_emitted": summary.ancillary_rows_emitted,
        "ancillary_rows_zero_indicator": summary.ancillary_rows_zero_indicator,
        "ancillary_rows_invalid_npi": summary.ancillary_rows_invalid_npi,
        "dropped_npi_reasons": summary.dropped_npi_reasons,
        "retained_unemitted_counts": summary.retained_unemitted_counts,
        "selector_counts": summary.selector_counts,
        "resource_counts": summary.counts_by_family,
        "origin_requests": prepared.origin_requests,
        "bytes_downloaded": prepared.bytes_downloaded,
        "reused_archive": prepared.reused_archive,
        "reused_extract": prepared.reused_extract,
    }
    manifest_map: dict[str, Any] = {
        "capture_id": store.capture_id,
        "source_id": SOURCE_ID,
        "adapter_id": ADAPTER_ID,
        "root_run_id": store.root_run_id,
        "selectors_sha256": store.selectors_sha256,
        "outputs": outputs_by_family,
        "proof": proof_map,
    }
    capture_sha256 = hashlib.sha256(canonical_json(manifest_map).encode("utf-8")).hexdigest()
    return {**manifest_map, "proof": {**proof_map, "capture_sha256": capture_sha256}}


def _prepare_local_archive(
    store: NysdohPndsCaptureStore, options: NysdohPndsCaptureOptions, edition: PndsEdition | None
) -> _PreparedArchive:
    if options.local_edition is None or options.local_archive_path is None:
        raise NysdohPndsDirectoryError("nysdoh_pnds_edition_invalid")
    local_path = Path(options.local_archive_path)
    require(local_path.is_file(), "nysdoh_pnds_archive_invalid")
    if edition is None:
        edition = options.local_edition
        store.write_edition(edition)
    existing_extract_map = store.load_verified_extract_receipt(edition)
    actual_size, actual_hash = _file_sha256(local_path)
    require(actual_size == edition.blob_size, "nysdoh_pnds_archive_size_mismatch")
    archive_receipt_map = {
        "view_id": edition.view_id,
        "blob_id": edition.blob_id,
        "blob_filename": edition.blob_filename,
        "byte_count": actual_size,
        "sha256": actual_hash,
        "etag": edition.blob_id,
    }
    return _PreparedArchive(
        edition, local_path, archive_receipt_map, existing_extract_map, 0, 0, True, existing_extract_map is not None
    )


async def _ensure_edition_and_archive(
    *,
    store: NysdohPndsCaptureStore,
    proxy_binding,
    options: NysdohPndsCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> _PreparedArchive:
    """Reuse frozen edition/extract/archive when present, or discover and download fresh."""
    edition = store.load_edition()
    if options.local_archive_path is not None:
        return _prepare_local_archive(store, options, edition)
    if edition is not None:
        if existing_extract_map := store.load_verified_extract_receipt(edition):
            archive_receipt_map = store.load_verified_archive_receipt(edition)
            return _PreparedArchive(
                edition,
                store.archive_path,
                archive_receipt_map,
                existing_extract_map,
                0,
                0,
                archive_receipt_map is not None,
                True,
            )
        if archive_receipt_map := store.load_verified_archive_receipt(edition):
            return _PreparedArchive(edition, store.archive_path, archive_receipt_map, None, 0, 0, True, False)
    elif require_retained:
        raise NysdohPndsDirectoryError("nysdoh_pnds_retained_capture_required")

    owned_session = aiohttp.ClientSession() if options.session is None else None
    client_session = owned_session if owned_session is not None else options.session
    try:
        http_client = options.http_client_factory(client_session, proxy_binding, cancel_check=check_cancel)
        if edition is None:
            await _emit_progress(progress_callback, {"phase": "discover_edition"})
            edition = await http_client.fetch_latest_edition()
            store.write_edition(edition)
        byte_count, hex_digest, etag = await http_client.download_archive(
            edition, store.archive_part_path, progress_callback=progress_callback
        )
        archive_receipt_map = store.commit_archive(edition, byte_count=byte_count, sha256=hex_digest, etag=etag)
        return _PreparedArchive(
            edition,
            store.archive_path,
            archive_receipt_map,
            None,
            int(getattr(http_client, "origin_requests", 0)),
            int(getattr(http_client, "bytes_downloaded", 0)),
            False,
            False,
        )
    finally:
        if owned_session is not None:
            await owned_session.close()


async def capture_nysdoh_pnds_directory(
    *,
    root_run_id: str,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: NysdohPndsCaptureOptions | None = None,
) -> CompletedNysdohPndsCapture:
    """Resolve latest quarterly PNDS view, reuse retained state on retry, and stream-normalize via unzip -p."""

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = NysdohPndsCaptureOptions() if options is None else options
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = NysdohPndsCaptureStore(
        store_root,
        root_run_id,
        selectors_sha256=_selectors_digest(resolved.selectors, resolved.retained_plans),
        require_retained=require_retained,
    )
    store.acquire()
    try:
        if completed := store.load_complete():
            return CompletedNysdohPndsCapture(path=store.path, manifest_by_field=completed, capture_id=store.capture_id)
        prepared = await _ensure_edition_and_archive(
            store=store,
            proxy_binding=proxy_binding,
            options=resolved,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
            require_retained=require_retained,
        )
        unzip_executable = (
            "" if prepared.existing_extract_map is not None else _resolve_unzip_executable(resolved.unzip_executable)
        )
        await _emit_progress(
            progress_callback,
            {
                "phase": "extract_and_normalize",
                "view_id": prepared.edition.view_id,
                "quarter_year": prepared.edition.quarter_year,
            },
        )
        outputs_by_family, summary, extract_receipt_map = await _run_with_cancel_poll(
            check_cancel,
            lambda cancel_event: _extract_and_normalize_sync(store, prepared, resolved, unzip_executable, cancel_event),
        )
        manifest_by_field = _build_complete_manifest(store, prepared, extract_receipt_map, outputs_by_family, summary)
        store.write_complete(manifest_by_field)
        return CompletedNysdohPndsCapture(
            path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id
        )
    finally:
        store.release()
