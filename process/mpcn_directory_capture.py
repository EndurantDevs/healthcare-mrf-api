# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Direct HTTPS multi-network capture, retained retry reuse, and Stage 2 NPI resolution for MPCN."""

from __future__ import annotations

import asyncio
import gc
import gzip
import hashlib
import os
import re
import ssl
import tempfile
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import aiohttp

from process.medical_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.mpcn_directory_contract import (
    ADAPTER_ID,
    ALLOWED_HOSTS,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    HPN_ALL_OPTION_SENTINEL,
    HPN_HOSPITAL_INDEX_URL,
    HPN_HOST,
    HPN_MAX_CONCURRENCY,
    HPN_ORIGIN,
    HPN_OTHER_INDEX_URL,
    HPN_OTHER_SEARCH_URL,
    HPN_PHYSICIAN_INDEX_URL,
    HPN_PHYSICIAN_SEARCH_URL,
    HPN_REQUEST_TIMEOUT_SECONDS,
    MAX_FETCH_ATTEMPTS,
    MAX_HPN_RESPONSE_BYTES,
    MAX_MPCN_RESPONSE_BYTES,
    MIN_HPN_ENTRIES,
    MIN_MPCN_FULL_FACILITIES,
    MIN_MPCN_FULL_PRACTITIONERS,
    MPCN_JSON_SLICES,
    MPCN_REQUEST_TIMEOUT_SECONDS,
    NETWORK_SPECS,
    ORG_NAME,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    USER_AGENT,
    MpcnDirectoryError,
    MpcnJsonSliceSpec,
    MpcnParsedSnapshot,
    mpcn_providers_url,
    parse_hpn_hospital_links,
    parse_hpn_select_options,
    parse_mpcn_snapshot_bundle,
    require,
    validated_url,
)
from process.mpcn_directory_normalization import (
    MpcnNormalizationSummary,
    extract_roster_index,
    write_normalized_families,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import retry_delay, strict_json
from process.vsp_directory_store import _directory

_TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})
_HOLD_STATUSES = frozenset({401, 403})
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CHUNK_BYTES = 256 * 1024
_MAX_SNAPSHOT_BYTES = 512 * 1024 * 1024

__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "ORG_NAME",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "CompletedMpcnCapture",
    "MpcnCaptureOptions",
    "MpcnCaptureStore",
    "MpcnHTTPClient",
    "candidate_write_scope",
    "capture_mpcn_directory",
    "configured_root",
]


def _atomic_write_bytes(file_path: Path, raw_bytes: bytes, *, is_immutable: bool = False) -> None:
    _directory(file_path.parent)
    fd, temp_name = tempfile.mkstemp(prefix=".mpcn-", dir=file_path.parent)
    try:
        with os.fdopen(fd, "wb") as output_handle:
            output_handle.write(raw_bytes)
            output_handle.flush()
            os.fsync(output_handle.fileno())
            os.fchmod(output_handle.fileno(), 0o640)
        if is_immutable:
            try:
                os.link(temp_name, file_path)
            except FileExistsError:
                require(file_path.read_bytes() == raw_bytes, "mpcn_directory_retained_evidence_changed")
        else:
            os.replace(temp_name, file_path)
        parent_fd = os.open(file_path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        Path(temp_name).unlink(missing_ok=True)


def configured_root() -> Path:
    """Return the dedicated MPCN directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "mpcn_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "mpcn_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise MpcnDirectoryError("mpcn_directory_artifact_root_invalid") from error


@dataclass(frozen=True)
class CompletedMpcnCapture:
    """Immutable verified normalized M5 output ready for isolated candidate COPY."""

    path: Path
    manifest_by_field: dict[str, Any]
    capture_id: str

    @property
    def proof(self) -> dict[str, Any]:
        """Return a shallow copy of the verified completion manifest."""
        return dict(self.manifest_by_field)

    @property
    def resource_counts(self) -> dict[str, int]:
        """Return verified normalized resource counts keyed by FHIR resource family."""
        return dict(self.manifest_by_field["resource_counts"])

    def iter_resources(self):
        """Stream normalized resources in canonical (resourceType, id) order while verifying SHA-256."""
        outputs_by_family = self.manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "mpcn_directory_manifest_invalid",
        )
        normalized_dir = self.path / "normalized"
        for family in RESOURCE_TYPES:
            meta_by_field = outputs_by_family[family]
            expected_count = meta_by_field.get("count")
            expected_sha256 = meta_by_field.get("sha256")
            filename = meta_by_field.get("filename")
            require(
                type(expected_count) is int
                and expected_count >= 0
                and type(expected_sha256) is str
                and _SHA256_RE.fullmatch(expected_sha256) is not None
                and filename == f"{family}.ndjson.gz",
                "mpcn_directory_manifest_invalid",
            )
            family_path = normalized_dir / filename
            require(family_path.is_file(), "mpcn_directory_normalized_output_missing")
            actual_sha256 = hashlib.sha256()
            emitted_count = 0
            previous_id: str | None = None
            with gzip.open(family_path, "rb") as stream_handle:
                for line_bytes in stream_handle:
                    actual_sha256.update(line_bytes)
                    resource_map = strict_json(line_bytes.decode("utf-8"))
                    require(
                        type(resource_map) is dict
                        and resource_map.get("resourceType") == family
                        and type(resource_map.get("id")) is str,
                        "mpcn_directory_normalized_output_invalid",
                    )
                    resource_id = resource_map["id"]
                    require(
                        previous_id is None or previous_id < resource_id,
                        "mpcn_directory_normalized_order_invalid",
                    )
                    previous_id = resource_id
                    emitted_count += 1
                    yield resource_map
            require(
                emitted_count == expected_count and actual_sha256.hexdigest() == expected_sha256,
                "mpcn_directory_normalized_output_changed",
            )


class MpcnCaptureStore:
    """Source-wide file lock, retained raw snapshot verification, and normalized manifest store."""

    def __init__(self, root: Path | str, root_run_id: str, *, require_retained: bool = False):
        require(type(root_run_id) is str and 0 < len(root_run_id) <= 256, "mpcn_directory_capture_identity_invalid")
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise MpcnDirectoryError("mpcn_directory_artifact_root_invalid") from error
        self.root_run_id = root_run_id
        self.capture_id = hashlib.sha256(
            canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode("utf-8")
        ).hexdigest()
        self.path = self.root / self.capture_id
        self.raw_dir = self.path / "raw"
        self.normalized_dir = self.path / "normalized"
        self.raw_gz_path = self.raw_dir / "snapshot.json.gz"
        self.raw_receipt_path = self.raw_dir / "raw_receipt.json"
        self.complete_path = self.path / "complete.json"
        self._require_retained = require_retained

    def acquire_lock(self) -> None:
        """Hold the exclusive source-wide acquisition lock for this run."""
        require(self._lock.try_acquire(blocking=False) is not None, "mpcn_directory_capture_active")
        try:
            if self._require_retained:
                has_retained = self.complete_path.is_file() or (
                    self.raw_gz_path.is_file() and self.raw_receipt_path.is_file()
                )
                require(has_retained, "mpcn_directory_retained_capture_required")
            _directory(self.path)
        except Exception:
            self._lock.release()
            raise

    def release_lock(self) -> None:
        """Release the source-wide acquisition lock."""
        self._lock.release()

    def load_complete(self) -> dict[str, Any] | None:
        """Load and verify a completed normalized manifest if present on retry."""
        if not self.complete_path.is_file():
            return None
        manifest_by_field = strict_json(self.complete_path.read_text(encoding="utf-8"))
        require(
            type(manifest_by_field) is dict
            and manifest_by_field.get("adapter_id") == ADAPTER_ID
            and manifest_by_field.get("source_id") == SOURCE_ID
            and manifest_by_field.get("root_run_id") == self.root_run_id
            and manifest_by_field.get("capture_id") == self.capture_id
            and manifest_by_field.get("normalized_output_only") is True,
            "mpcn_directory_manifest_invalid",
        )
        outputs_by_family = manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "mpcn_directory_manifest_invalid",
        )
        for family in RESOURCE_TYPES:
            family_path = self.normalized_dir / f"{family}.ndjson.gz"
            require(family_path.is_file(), "mpcn_directory_normalized_output_missing")
        return manifest_by_field

    def load_verified_raw_snapshot(self) -> tuple[dict[str, Any], dict[str, Any]] | None:
        """Return previously captured raw snapshot JSON after verifying its SHA-256 receipt."""
        if not self.raw_receipt_path.is_file():
            return None
        require(self.raw_gz_path.is_file(), "mpcn_directory_raw_corrupted")
        receipt_by_field = strict_json(self.raw_receipt_path.read_text(encoding="utf-8"))
        expected_sha256 = receipt_by_field.get("raw_sha256") if type(receipt_by_field) is dict else None
        expected_bytes = receipt_by_field.get("raw_bytes") if type(receipt_by_field) is dict else None
        require(
            type(expected_sha256) is str
            and _SHA256_RE.fullmatch(expected_sha256) is not None
            and type(expected_bytes) is int
            and 0 < expected_bytes <= _MAX_SNAPSHOT_BYTES,
            "mpcn_directory_raw_receipt_invalid",
        )
        try:
            raw_bytes = gzip.decompress(self.raw_gz_path.read_bytes())
        except (OSError, EOFError, zlib.error) as error:
            raise MpcnDirectoryError("mpcn_directory_raw_corrupted") from error
        require(
            len(raw_bytes) == expected_bytes and hashlib.sha256(raw_bytes).hexdigest() == expected_sha256,
            "mpcn_directory_raw_digest_mismatch",
        )
        snapshot_by_key = strict_json(raw_bytes.decode("utf-8"))
        require(type(snapshot_by_key) is dict, "mpcn_directory_snapshot_invalid")
        return snapshot_by_key, receipt_by_field

    def commit_raw_snapshot(self, snapshot_by_key: dict[str, Any], *, origin_requests: int) -> dict[str, Any]:
        """Persist the validated multi-network snapshot gzipped alongside its SHA-256 receipt."""
        raw_bytes = canonical_json(snapshot_by_key).encode("utf-8")
        require(0 < len(raw_bytes) <= _MAX_SNAPSHOT_BYTES, "mpcn_directory_snapshot_too_large")
        raw_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        compressed = gzip.compress(raw_bytes, compresslevel=6, mtime=0)
        _atomic_write_bytes(self.raw_gz_path, compressed, is_immutable=self.raw_receipt_path.is_file())
        receipt_by_field = {
            "adapter_id": ADAPTER_ID,
            "source_id": SOURCE_ID,
            "root_run_id": self.root_run_id,
            "capture_id": self.capture_id,
            "endpoint_scope": ENDPOINT_SCOPE,
            "hpn_origin": HPN_ORIGIN,
            "raw_bytes": len(raw_bytes),
            "compressed_bytes": len(compressed),
            "raw_sha256": raw_sha256,
            "origin_requests": origin_requests,
            "captured_at": datetime.now(UTC).isoformat(),
        }
        _atomic_write_bytes(
            self.raw_receipt_path,
            (canonical_json(receipt_by_field) + "\n").encode("utf-8"),
            is_immutable=True,
        )
        return receipt_by_field

    def write_complete(self, manifest_by_field: dict[str, Any]) -> None:
        """Commit the verified completion manifest atomically."""
        _atomic_write_bytes(
            self.complete_path,
            (canonical_json(manifest_by_field) + "\n").encode("utf-8"),
        )


async def _emit_progress(progress_callback, event_by_field: dict[str, Any]) -> None:
    if progress_callback is None:
        return
    maybe_coro = progress_callback(event_by_field)
    if asyncio.iscoroutine(maybe_coro):
        await maybe_coro


async def _run_bounded_hpn_tasks(items, worker, semaphore: asyncio.Semaphore) -> list[dict[str, str]]:
    async def _guarded(item) -> dict[str, str]:
        async with semaphore:
            return await worker(item)

    tasks = [asyncio.create_task(_guarded(item)) for item in items]
    try:
        return list(await asyncio.gather(*tasks))
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


class MpcnHTTPClient:
    """Verified direct-HTTPS client for mpcn-ms.com JSON slices and firstchoicempcnhpn.com HTML pages."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        proxy_binding=None,
        *,
        cancel_check=None,
        hpn_concurrency: int = HPN_MAX_CONCURRENCY,
    ):
        self._session = session
        self._proxy_binding = proxy_binding
        self._cancel_check = cancel_check
        self._ssl_context = ssl.create_default_context()
        self._hpn_concurrency = max(1, hpn_concurrency)
        self.origin_requests = 0

    async def _check_cancel(self) -> None:
        if self._cancel_check is not None:
            await self._cancel_check()

    def _proxy_kwargs(self, request_url: str) -> dict[str, Any]:
        if self._proxy_binding is None:
            return {}
        proxy_url = self._proxy_binding.proxy_url(request_url)
        return {"proxy": proxy_url} if proxy_url else {}

    async def _read_bounded_body(self, response: aiohttp.ClientResponse, max_bytes: int) -> bytes:
        chunks: list[bytes] = []
        total_bytes = 0
        async for chunk in response.content.iter_chunked(_CHUNK_BYTES):
            await self._check_cancel()
            total_bytes += len(chunk)
            require(total_bytes <= max_bytes, "mpcn_directory_response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    async def _send_once(
        self,
        method: str,
        request_url: str,
        *,
        headers_by_name: dict[str, str],
        body_bytes: bytes | None,
        timeout_seconds: int,
        max_bytes: int,
    ) -> tuple[bytes | None, Exception | None]:
        timeout = aiohttp.ClientTimeout(total=timeout_seconds, sock_read=timeout_seconds)
        request_fn = self._session.post if method == "POST" else self._session.get
        request_kwargs_by_name: dict[str, Any] = {
            "headers": headers_by_name,
            "allow_redirects": False,
            "ssl": self._ssl_context,
            "timeout": timeout,
            **self._proxy_kwargs(request_url),
        }
        if method == "POST":
            request_kwargs_by_name["data"] = body_bytes if body_bytes is not None else b""
        try:
            async with request_fn(request_url, **request_kwargs_by_name) as response:
                status_code = response.status
                if status_code in _HOLD_STATUSES:
                    raise MpcnDirectoryError(f"mpcn_directory_publisher_hold:http_{status_code}")
                if status_code in _TRANSIENT_STATUSES:
                    return None, MpcnDirectoryError(f"mpcn_directory_http_{status_code}")
                if status_code != 200:
                    raise MpcnDirectoryError(f"mpcn_directory_http_{status_code}")
                return await self._read_bounded_body(response, max_bytes), None
        except aiohttp.ClientError, TimeoutError:
            return None, MpcnDirectoryError("mpcn_directory_transport_failed")

    async def _request_with_retries(
        self,
        method: str,
        raw_url: str,
        *,
        headers_by_name: dict[str, str],
        body_bytes: bytes | None = None,
        timeout_seconds: int,
        max_bytes: int,
    ) -> bytes:
        checked_url = validated_url(raw_url, allowed_hosts=ALLOWED_HOSTS)
        last_error: Exception | None = None
        for attempt in range(1, MAX_FETCH_ATTEMPTS + 1):
            await self._check_cancel()
            self.origin_requests += 1
            response_bytes, transient_error = await self._send_once(
                method,
                checked_url,
                headers_by_name=headers_by_name,
                body_bytes=body_bytes,
                timeout_seconds=timeout_seconds,
                max_bytes=max_bytes,
            )
            if response_bytes is not None:
                return response_bytes
            last_error = transient_error
            if attempt < MAX_FETCH_ATTEMPTS:
                await asyncio.sleep(retry_delay(attempt - 1))
        raise last_error or MpcnDirectoryError("mpcn_directory_transport_failed")

    async def fetch_mpcn_slice(self, slice_spec: MpcnJsonSliceSpec) -> str:
        """Fetch one full-network MPCN JSON slice with XHR headers and extended timeout."""
        slice_url = mpcn_providers_url(slice_spec.network_param, slice_spec.search_type)
        headers_by_name = {
            "User-Agent": USER_AGENT,
            "X-Requested-With": "XMLHttpRequest",
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Referer": f"{ENDPOINT_SCOPE}/",
        }
        raw_bytes = await self._request_with_retries(
            "GET",
            slice_url,
            headers_by_name=headers_by_name,
            timeout_seconds=MPCN_REQUEST_TIMEOUT_SECONDS,
            max_bytes=MAX_MPCN_RESPONSE_BYTES,
        )
        try:
            return raw_bytes.decode("utf-8")
        except UnicodeDecodeError as error:
            raise MpcnDirectoryError("mpcn_directory_response_not_json") from error

    async def fetch_hpn_get(self, raw_url: str) -> str:
        """Fetch one iso-8859-1 HTML page from firstchoicempcnhpn.com via GET."""
        checked_url = validated_url(raw_url, allowed_hosts=frozenset({HPN_HOST}))
        headers_by_name = {
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
            "Referer": f"{HPN_ORIGIN}/",
        }
        raw_bytes = await self._request_with_retries(
            "GET",
            checked_url,
            headers_by_name=headers_by_name,
            timeout_seconds=HPN_REQUEST_TIMEOUT_SECONDS,
            max_bytes=MAX_HPN_RESPONSE_BYTES,
        )
        return raw_bytes.decode("iso-8859-1", errors="replace")

    async def fetch_hpn_post(self, raw_url: str, form_by_field: dict[str, str]) -> str:
        """Submit one form-urlencoded iso-8859-1 search POST to firstchoicempcnhpn.com."""
        checked_url = validated_url(raw_url, allowed_hosts=frozenset({HPN_HOST}))
        headers_by_name = {
            "User-Agent": USER_AGENT,
            "Content-Type": "application/x-www-form-urlencoded",
            "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
            "Origin": HPN_ORIGIN,
            "Referer": f"{HPN_ORIGIN}/",
        }
        encoded_form = urlencode(form_by_field, encoding="iso-8859-1").encode("ascii")
        raw_bytes = await self._request_with_retries(
            "POST",
            checked_url,
            headers_by_name=headers_by_name,
            body_bytes=encoded_form,
            timeout_seconds=HPN_REQUEST_TIMEOUT_SECONDS,
            max_bytes=MAX_HPN_RESPONSE_BYTES,
        )
        return raw_bytes.decode("iso-8859-1", errors="replace")

    async def _fetch_hpn_physicians(self, semaphore: asyncio.Semaphore) -> list[dict[str, str]]:
        index_html = await self.fetch_hpn_get(HPN_PHYSICIAN_INDEX_URL)
        specialties = parse_hpn_select_options(index_html, "sp")

        async def _one_specialty(specialty: str) -> dict[str, str]:
            page_html = await self.fetch_hpn_post(HPN_PHYSICIAN_SEARCH_URL, {"sp": specialty})
            return {"specialty": specialty, "html": page_html}

        return await _run_bounded_hpn_tasks(specialties, _one_specialty, semaphore)

    async def _fetch_hpn_hospitals(self, semaphore: asyncio.Semaphore) -> list[dict[str, str]]:
        index_html = await self.fetch_hpn_get(HPN_HOSPITAL_INDEX_URL)
        hospital_links = parse_hpn_hospital_links(index_html)

        async def _one_link(link_url: str) -> dict[str, str]:
            page_html = await self.fetch_hpn_get(link_url)
            return {"url": link_url, "html": page_html}

        return await _run_bounded_hpn_tasks(hospital_links, _one_link, semaphore)

    async def _fetch_hpn_other(self, semaphore: asyncio.Semaphore) -> list[dict[str, str]]:
        index_html = await self.fetch_hpn_get(HPN_OTHER_INDEX_URL)
        cities = parse_hpn_select_options(index_html, "ci")

        async def _one_city(city: str) -> dict[str, str]:
            page_html = await self.fetch_hpn_post(
                HPN_OTHER_SEARCH_URL,
                {"ci": city, "sp": HPN_ALL_OPTION_SENTINEL},
            )
            return {"city": city, "html": page_html}

        return await _run_bounded_hpn_tasks(cities, _one_city, semaphore)

    async def fetch_full_snapshot(self, progress_callback=None) -> dict[str, Any]:
        """Acquire all four MPCN JSON slices and all three First Choice HPN directories."""
        mpcn_slices_by_name: dict[str, str] = {}
        for slice_spec in MPCN_JSON_SLICES:
            await _emit_progress(progress_callback, {"phase": "fetch_mpcn_slice", "slice": slice_spec.slice_name})
            mpcn_slices_by_name[slice_spec.slice_name] = await self.fetch_mpcn_slice(slice_spec)

        semaphore = asyncio.Semaphore(self._hpn_concurrency)
        await _emit_progress(progress_callback, {"phase": "fetch_hpn_physicians"})
        hpn_physicians = await self._fetch_hpn_physicians(semaphore)
        await _emit_progress(progress_callback, {"phase": "fetch_hpn_hospitals"})
        hpn_hospitals = await self._fetch_hpn_hospitals(semaphore)
        await _emit_progress(progress_callback, {"phase": "fetch_hpn_other"})
        hpn_other = await self._fetch_hpn_other(semaphore)

        return {
            "mpcn_slices": mpcn_slices_by_name,
            "hpn_physicians": hpn_physicians,
            "hpn_hospitals": hpn_hospitals,
            "hpn_other": hpn_other,
        }


@dataclass(frozen=True)
class MpcnCaptureOptions:
    """Optional dependency overrides for deterministic unit testing."""

    artifact_root: Path | None = None
    session: aiohttp.ClientSession | None = None
    http_client_factory: Any = MpcnHTTPClient
    min_full_practitioners: int = MIN_MPCN_FULL_PRACTITIONERS
    min_full_facilities: int = MIN_MPCN_FULL_FACILITIES
    min_hpn_entries: int = MIN_HPN_ENTRIES
    hpn_concurrency: int = HPN_MAX_CONCURRENCY
    npi_resolver: Any = None


async def _ensure_raw_snapshot(
    store: MpcnCaptureStore,
    *,
    proxy_binding,
    options: MpcnCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> tuple[dict[str, Any], dict[str, Any], bool]:
    if retained := store.load_verified_raw_snapshot():
        snapshot_by_key, receipt_by_field = retained
        return snapshot_by_key, receipt_by_field, True
    require(not require_retained, "mpcn_directory_retained_capture_required")

    owned_session = aiohttp.ClientSession() if options.session is None else None
    client_session = owned_session if owned_session is not None else options.session
    try:
        http_client = options.http_client_factory(
            client_session,
            proxy_binding,
            cancel_check=check_cancel,
            hpn_concurrency=options.hpn_concurrency,
        )
        snapshot_by_key = await http_client.fetch_full_snapshot(progress_callback=progress_callback)
        origin_requests = int(getattr(http_client, "origin_requests", 1))
    finally:
        if owned_session is not None:
            await owned_session.close()

    # Validate before persisting so incomplete payloads never poison retained storage.
    parse_mpcn_snapshot_bundle(
        snapshot_by_key,
        min_full_practitioners=options.min_full_practitioners,
        min_full_facilities=options.min_full_facilities,
        min_hpn_entries=options.min_hpn_entries,
    )
    receipt_by_field = store.commit_raw_snapshot(snapshot_by_key, origin_requests=origin_requests)
    return snapshot_by_key, receipt_by_field, False


async def _resolve_clinician_npis(
    directory,
    roster,
    *,
    options: MpcnCaptureOptions,
    check_cancel,
) -> dict[tuple[str, str], tuple[str | None, str]]:
    if not roster.clinician_entries:
        return {}
    if options.npi_resolver is not None:
        resolved_tuples = await options.npi_resolver(roster.offices_by_id, roster.clinician_entries)
        return {(office_id, provider_id): (npi, tier) for office_id, provider_id, npi, tier in resolved_tuples}

    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    reference_index = await load_reference_index_from_db(
        directory, roster.offices_by_id, roster.clinician_entries, keys_by_office, check_cancel
    )
    await check_cancel()
    resolved_tuples = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, reference_index
    )
    return {(office_id, provider_id): (npi, tier) for office_id, provider_id, npi, tier in resolved_tuples}


def _build_complete_manifest(
    store: MpcnCaptureStore,
    parsed_snapshot: MpcnParsedSnapshot,
    receipt_by_field: dict[str, Any],
    summary: MpcnNormalizationSummary,
    *,
    is_retained_reuse: bool,
) -> dict[str, Any]:
    capture_sha256 = hashlib.sha256(
        canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "raw_sha256": receipt_by_field["raw_sha256"],
                "outputs_by_family": {
                    family: {
                        "count": summary.outputs_by_family[family]["count"],
                        "sha256": summary.outputs_by_family[family]["sha256"],
                    }
                    for family in RESOURCE_TYPES
                },
            }
        ).encode("utf-8")
    ).hexdigest()
    return {
        "adapter_id": ADAPTER_ID,
        "source_id": SOURCE_ID,
        "root_run_id": store.root_run_id,
        "capture_id": store.capture_id,
        "normalized_output_only": True,
        "retained_raw_reused": is_retained_reuse,
        "origin_requests": 0 if is_retained_reuse else receipt_by_field["origin_requests"],
        "raw_bytes": receipt_by_field["raw_bytes"],
        "raw_sha256": receipt_by_field["raw_sha256"],
        "capture_sha256": capture_sha256,
        "networks_emitted": [spec.network_org_id for spec in NETWORK_SPECS],
        "slice_counts": parsed_snapshot.counts_by_slice,
        "distinct_states": len(parsed_snapshot.distinct_states),
        "malformed_postal_codes": parsed_snapshot.malformed_postal_count,
        "total_clinician_offices": summary.total_clinician_offices,
        "total_facilities": summary.total_facilities,
        "clinician_office_pairs": summary.clinician_office_pairs,
        "clinician_npi_fill": {
            "with_valid_npi": summary.clinician_offices_with_npi,
            "without_npi": summary.clinician_offices_without_npi,
        },
        "npi_resolution_by_tier": summary.npi_resolution_by_tier,
        "resource_counts": summary.resource_counts,
        "outputs_by_family": summary.outputs_by_family,
        "completed_at": datetime.now(UTC).isoformat(),
    }


async def _finalize_mpcn_capture(
    store: MpcnCaptureStore,
    directory,
    *,
    proxy_binding,
    resolved: MpcnCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> CompletedMpcnCapture:
    snapshot_by_key, receipt_by_field, is_retained_reuse = await _ensure_raw_snapshot(
        store,
        proxy_binding=proxy_binding,
        options=resolved,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
        require_retained=require_retained,
    )
    await check_cancel()
    parsed_snapshot = parse_mpcn_snapshot_bundle(
        snapshot_by_key,
        min_full_practitioners=resolved.min_full_practitioners,
        min_full_facilities=resolved.min_full_facilities,
        min_hpn_entries=resolved.min_hpn_entries,
    )
    del snapshot_by_key
    roster = extract_roster_index(parsed_snapshot)
    await _emit_progress(
        progress_callback,
        {
            "phase": "resolve_medical_npis",
            "total_clinician_offices": len(roster.offices_by_id),
            "total_facilities": len(roster.facilities_by_id),
            "clinician_office_pairs": roster.clinician_office_pairs,
        },
    )
    resolutions_by_pair = await _resolve_clinician_npis(directory, roster, options=resolved, check_cancel=check_cancel)
    await check_cancel()
    await _emit_progress(progress_callback, {"phase": "normalize_m5_resources"})
    summary = write_normalized_families(store.normalized_dir, roster, resolutions_by_pair)
    del roster, resolutions_by_pair
    gc.collect()
    manifest_by_field = _build_complete_manifest(
        store, parsed_snapshot, receipt_by_field, summary, is_retained_reuse=is_retained_reuse
    )
    store.write_complete(manifest_by_field)
    await _emit_progress(
        progress_callback,
        {
            "mpcn_npi_resolution": summary.npi_resolution_by_tier,
            "mpcn_resource_counts": summary.resource_counts,
        },
    )
    return CompletedMpcnCapture(path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id)


async def capture_mpcn_directory(
    *,
    directory,
    root_run_id: str,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: MpcnCaptureOptions | None = None,
) -> CompletedMpcnCapture:
    """Capture all three MPCN networks, resolve clinician NPIs, and stage M5 NDJSON."""

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = MpcnCaptureOptions() if options is None else options
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = MpcnCaptureStore(store_root, root_run_id, require_retained=require_retained)
    store.acquire_lock()
    try:
        if completed_manifest := store.load_complete():
            return CompletedMpcnCapture(
                path=store.path, manifest_by_field=completed_manifest, capture_id=store.capture_id
            )
        return await _finalize_mpcn_capture(
            store,
            directory,
            proxy_binding=proxy_binding,
            resolved=resolved,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
            require_retained=require_retained,
        )
    finally:
        store.release_lock()
