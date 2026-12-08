# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Direct HTTPS PDF capture, retained retry reuse, and Stage 2 NPI resolution for Parkview Signature Care."""

from __future__ import annotations

import asyncio
import gc
import gzip
import hashlib
import os
import re
import ssl
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import aiohttp

from process.medical_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.parkview_signature_care_directory_contract import (
    ADAPTER_ID,
    ALLOWED_HOSTS,
    COVERAGE_MODE,
    DIRECTORY_PAGE_URL,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_FETCH_ATTEMPTS,
    MAX_HTML_BYTES,
    MAX_PDF_BYTES,
    MIN_EXPECTED_STATES,
    ORG_NAME,
    PREFIX,
    REQUEST_TIMEOUT_SECONDS,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    USER_AGENT,
    ParkviewParsedDirectory,
    ParkviewSignatureCareDirectoryError,
    extract_pdf_url_from_directory_html,
    parse_directory_pdf,
    require,
    validated_url,
)
from process.parkview_signature_care_directory_normalization import (
    ParkviewNormalizationSummary,
    build_npi_resolution_inputs,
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
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_MAX_REDIRECTS = 3
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CHUNK_BYTES = 256 * 1024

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
    "CompletedParkviewCapture",
    "ParkviewCaptureOptions",
    "ParkviewCaptureStore",
    "ParkviewHTTPClient",
    "candidate_write_scope",
    "capture_parkview_signature_care_directory",
    "configured_root",
]


def _atomic_write_bytes(file_path: Path, raw_bytes: bytes, *, is_immutable: bool = False) -> None:
    _directory(file_path.parent)
    fd, temp_name = tempfile.mkstemp(prefix=".parkview-sigcare-", dir=file_path.parent)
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
                require(
                    file_path.read_bytes() == raw_bytes,
                    "parkview_signature_care_directory_retained_evidence_changed",
                )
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
    """Return the dedicated Parkview Signature Care directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "parkview_signature_care_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "parkview_signature_care_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise ParkviewSignatureCareDirectoryError("parkview_signature_care_directory_artifact_root_invalid") from error


@dataclass(frozen=True)
class CompletedParkviewCapture:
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
            "parkview_signature_care_directory_manifest_invalid",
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
                "parkview_signature_care_directory_manifest_invalid",
            )
            family_path = normalized_dir / filename
            require(family_path.is_file(), "parkview_signature_care_directory_normalized_output_missing")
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
                        "parkview_signature_care_directory_normalized_output_invalid",
                    )
                    resource_id = resource_map["id"]
                    require(
                        previous_id is None or previous_id < resource_id,
                        "parkview_signature_care_directory_normalized_order_invalid",
                    )
                    previous_id = resource_id
                    emitted_count += 1
                    yield resource_map
            require(
                emitted_count == expected_count and actual_sha256.hexdigest() == expected_sha256,
                "parkview_signature_care_directory_normalized_output_changed",
            )


class ParkviewCaptureStore:
    """Source-wide file lock, retained raw PDF verification, and normalized manifest store."""

    def __init__(self, root: Path | str, root_run_id: str, *, require_retained: bool = False):
        require(
            type(root_run_id) is str and 0 < len(root_run_id) <= 256,
            "parkview_signature_care_directory_capture_identity_invalid",
        )
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise ParkviewSignatureCareDirectoryError(
                "parkview_signature_care_directory_artifact_root_invalid"
            ) from error
        self.root_run_id = root_run_id
        self.capture_id = hashlib.sha256(
            canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode("utf-8")
        ).hexdigest()
        self.path = self.root / self.capture_id
        self.raw_dir = self.path / "raw"
        self.normalized_dir = self.path / "normalized"
        self.raw_pdf_path = self.raw_dir / "directory.pdf"
        self.raw_receipt_path = self.raw_dir / "raw_receipt.json"
        self.complete_path = self.path / "complete.json"
        self._require_retained = require_retained

    def acquire_lock(self) -> None:
        """Hold the exclusive source-wide acquisition lock for this run."""
        require(self._lock.try_acquire(blocking=False) is not None, "parkview_signature_care_directory_capture_active")
        try:
            if self._require_retained:
                has_retained = self.complete_path.is_file() or (
                    self.raw_pdf_path.is_file() and self.raw_receipt_path.is_file()
                )
                require(has_retained, "parkview_signature_care_directory_retained_capture_required")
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
            "parkview_signature_care_directory_manifest_invalid",
        )
        outputs_by_family = manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "parkview_signature_care_directory_manifest_invalid",
        )
        for family in RESOURCE_TYPES:
            family_path = self.normalized_dir / f"{family}.ndjson.gz"
            require(family_path.is_file(), "parkview_signature_care_directory_normalized_output_missing")
        return manifest_by_field

    def load_verified_raw_pdf(self) -> tuple[bytes, dict[str, Any]] | None:
        """Return previously captured raw PDF bytes after verifying their SHA-256 receipt."""
        if not self.raw_receipt_path.is_file():
            return None
        require(self.raw_pdf_path.is_file(), "parkview_signature_care_directory_raw_digest_mismatch")
        receipt_by_field = strict_json(self.raw_receipt_path.read_text(encoding="utf-8"))
        expected_sha256 = receipt_by_field.get("raw_sha256") if type(receipt_by_field) is dict else None
        expected_bytes = receipt_by_field.get("raw_bytes") if type(receipt_by_field) is dict else None
        require(
            type(expected_sha256) is str
            and _SHA256_RE.fullmatch(expected_sha256) is not None
            and type(expected_bytes) is int
            and 0 < expected_bytes <= MAX_PDF_BYTES,
            "parkview_signature_care_directory_raw_receipt_invalid",
        )
        raw_bytes = self.raw_pdf_path.read_bytes()
        require(
            len(raw_bytes) == expected_bytes and hashlib.sha256(raw_bytes).hexdigest() == expected_sha256,
            "parkview_signature_care_directory_raw_digest_mismatch",
        )
        return raw_bytes, receipt_by_field

    def commit_raw_pdf(self, raw_bytes: bytes, *, pdf_url: str, origin_requests: int) -> dict[str, Any]:
        """Persist the raw PDF alongside its immutable SHA-256 receipt."""
        raw_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        is_committed = self.raw_receipt_path.is_file()
        _atomic_write_bytes(self.raw_pdf_path, raw_bytes, is_immutable=is_committed)
        receipt_by_field = {
            "adapter_id": ADAPTER_ID,
            "source_id": SOURCE_ID,
            "root_run_id": self.root_run_id,
            "capture_id": self.capture_id,
            "directory_page_url": DIRECTORY_PAGE_URL,
            "pdf_url": pdf_url,
            "raw_bytes": len(raw_bytes),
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


class ParkviewHTTPClient:
    """Verified direct HTTPS client discovering and downloading the Parkview directory PDF."""

    def __init__(self, session: aiohttp.ClientSession, proxy_binding=None, *, cancel_check=None):
        self._session = session
        self._proxy_binding = proxy_binding
        self._cancel_check = cancel_check
        self._ssl_context = ssl.create_default_context()
        self.origin_requests = 0

    async def _check_cancel(self) -> None:
        if self._cancel_check is not None:
            await self._cancel_check()

    def _request_headers(self, accept_header: str) -> dict[str, str]:
        return {
            "User-Agent": USER_AGENT,
            "Accept": accept_header,
        }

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
            require(total_bytes <= max_bytes, "parkview_signature_care_directory_response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    async def _get_once(
        self,
        request_url: str,
        *,
        accept_header: str,
        max_bytes: int,
        timeout: aiohttp.ClientTimeout,
    ) -> tuple[bytes | None, str | None, Exception | None]:
        try:
            async with self._session.get(
                request_url,
                headers=self._request_headers(accept_header),
                allow_redirects=False,
                ssl=self._ssl_context,
                timeout=timeout,
                **self._proxy_kwargs(request_url),
            ) as response:
                status_code = response.status
                if status_code in _HOLD_STATUSES:
                    raise ParkviewSignatureCareDirectoryError(
                        f"parkview_signature_care_directory_publisher_hold:http_{status_code}"
                    )
                if status_code in _REDIRECT_STATUSES:
                    location_header = response.headers.get("Location") or ""
                    next_url = validated_url(urljoin(request_url, location_header), allowed_hosts=ALLOWED_HOSTS)
                    return None, next_url, None
                if status_code in _TRANSIENT_STATUSES:
                    return (
                        None,
                        None,
                        ParkviewSignatureCareDirectoryError(f"parkview_signature_care_directory_http_{status_code}"),
                    )
                if status_code != 200:
                    raise ParkviewSignatureCareDirectoryError(f"parkview_signature_care_directory_http_{status_code}")
                return await self._read_bounded_body(response, max_bytes), None, None
        except aiohttp.ClientError, TimeoutError:
            return None, None, ParkviewSignatureCareDirectoryError("parkview_signature_care_directory_transport_failed")

    async def _fetch_allowlisted_get(self, initial_url: str, *, accept_header: str, max_bytes: int) -> bytes:
        current_url = validated_url(initial_url, allowed_hosts=ALLOWED_HOSTS)
        timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS, sock_read=REQUEST_TIMEOUT_SECONDS)
        last_error: Exception | None = None

        for attempt in range(1, MAX_FETCH_ATTEMPTS + 1):
            hop_url = current_url
            for _hop in range(_MAX_REDIRECTS + 1):
                await self._check_cancel()
                self.origin_requests += 1
                body_bytes, next_url, transient_error = await self._get_once(
                    hop_url, accept_header=accept_header, max_bytes=max_bytes, timeout=timeout
                )
                if body_bytes is not None:
                    return body_bytes
                if next_url is not None:
                    hop_url = next_url
                    continue
                last_error = transient_error
                break
            else:
                raise ParkviewSignatureCareDirectoryError("parkview_signature_care_directory_redirect_limit_exceeded")
            if attempt < MAX_FETCH_ATTEMPTS:
                await asyncio.sleep(retry_delay(attempt - 1))

        raise last_error or ParkviewSignatureCareDirectoryError("parkview_signature_care_directory_transport_failed")

    async def fetch_directory_pdf(self) -> tuple[bytes, str]:
        """Discover the live PDF link on the Parkview directory page and download the PDF."""
        page_bytes = await self._fetch_allowlisted_get(
            DIRECTORY_PAGE_URL,
            accept_header="text/html,application/xhtml+xml,*/*;q=0.8",
            max_bytes=MAX_HTML_BYTES,
        )
        pdf_url = extract_pdf_url_from_directory_html(page_bytes.decode("utf-8", errors="replace"))
        pdf_bytes = await self._fetch_allowlisted_get(
            pdf_url,
            accept_header="application/pdf,*/*;q=0.8",
            max_bytes=MAX_PDF_BYTES,
        )
        require(pdf_bytes.startswith(b"%PDF-"), "parkview_signature_care_directory_pdf_invalid")
        return pdf_bytes, pdf_url


@dataclass(frozen=True)
class ParkviewCaptureOptions:
    """Optional dependency overrides for deterministic unit testing."""

    artifact_root: Path | None = None
    session: aiohttp.ClientSession | None = None
    http_client_factory: Any = ParkviewHTTPClient
    min_states: int = MIN_EXPECTED_STATES
    npi_resolver: Any = None


async def _emit_progress(progress_callback, event_by_field: dict[str, Any]) -> None:
    if progress_callback is None:
        return
    maybe_coro = progress_callback(event_by_field)
    if asyncio.iscoroutine(maybe_coro):
        await maybe_coro


async def _ensure_raw_pdf(
    store: ParkviewCaptureStore,
    *,
    proxy_binding,
    options: ParkviewCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> tuple[bytes, dict[str, Any], bool]:
    if retained := store.load_verified_raw_pdf():
        raw_bytes, receipt_by_field = retained
        return raw_bytes, receipt_by_field, True
    require(not require_retained, "parkview_signature_care_directory_retained_capture_required")

    await _emit_progress(progress_callback, {"phase": "fetch_directory_pdf"})
    owned_session = aiohttp.ClientSession() if options.session is None else None
    client_session = owned_session if owned_session is not None else options.session
    try:
        http_client = options.http_client_factory(client_session, proxy_binding, cancel_check=check_cancel)
        raw_bytes, pdf_url = await http_client.fetch_directory_pdf()
        origin_requests = int(getattr(http_client, "origin_requests", 2))
    finally:
        if owned_session is not None:
            await owned_session.close()

    parse_directory_pdf(raw_bytes, min_states=options.min_states)
    receipt_by_field = store.commit_raw_pdf(raw_bytes, pdf_url=pdf_url, origin_requests=origin_requests)
    return raw_bytes, receipt_by_field, False


async def _resolve_clinician_npis(
    directory,
    roster,
    *,
    options: ParkviewCaptureOptions,
    check_cancel,
) -> dict[tuple[str, str], tuple[str | None, str]]:
    if not roster.clinician_entries:
        return {}
    resolver_offices_by_id, resolver_entries, canonical_office_by_resolver_id = build_npi_resolution_inputs(roster)
    if options.npi_resolver is not None:
        resolved_tuples = await options.npi_resolver(resolver_offices_by_id, resolver_entries)
        return {
            (canonical_office_by_resolver_id[resolver_office_id], provider_id): (npi, tier)
            for resolver_office_id, provider_id, npi, tier in resolved_tuples
        }

    keys_by_office = compute_office_address_keys(resolver_offices_by_id)
    reference_index = await load_reference_index_from_db(
        directory, resolver_offices_by_id, resolver_entries, keys_by_office, check_cancel
    )
    await check_cancel()
    resolved_tuples = resolve_clinicians_from_reference_index(
        resolver_offices_by_id, resolver_entries, keys_by_office, reference_index
    )
    return {
        (canonical_office_by_resolver_id[resolver_office_id], provider_id): (npi, tier)
        for resolver_office_id, provider_id, npi, tier in resolved_tuples
    }


def _source_entry_counts(parsed_directory: ParkviewParsedDirectory) -> dict[str, int]:
    return {
        "page_count": parsed_directory.page_count,
        "specialty_abbreviations": len(parsed_directory.specialty_by_code),
        "hospitals": len(parsed_directory.hospitals),
        "epo_hospitals": parsed_directory.epo_hospital_count,
        "specialty_facilities": len(parsed_directory.specialty_facilities),
        "epo_specialty_facilities": parsed_directory.epo_facility_count,
        "clinician_locations": len(parsed_directory.clinician_locations),
        "unnamed_practice_locations": len(parsed_directory.unnamed_practice_locations),
        "distinct_clinicians": parsed_directory.distinct_clinician_count,
        "distinct_states": len(parsed_directory.distinct_states),
    }


def _build_complete_manifest(
    store: ParkviewCaptureStore,
    parsed_directory: ParkviewParsedDirectory,
    receipt_by_field: dict[str, Any],
    summary: ParkviewNormalizationSummary,
    *,
    is_retained_reuse: bool,
) -> dict[str, Any]:
    """Assemble the verified completion manifest with raw and per-family SHA-256 proofs."""
    proofs_by_family = {
        family: {
            "count": summary.outputs_by_family[family]["count"],
            "sha256": summary.outputs_by_family[family]["sha256"],
        }
        for family in RESOURCE_TYPES
    }
    capture_sha256 = hashlib.sha256(
        canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "raw_sha256": receipt_by_field["raw_sha256"],
                "outputs_by_family": proofs_by_family,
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
        "source_entry_counts": _source_entry_counts(parsed_directory),
        "total_offices": summary.total_offices,
        "facility_offices": summary.facility_office_count,
        "epo_facility_offices": summary.epo_facility_office_count,
        "practice_offices": summary.practice_office_count,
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


async def _finalize_parkview_capture(
    store: ParkviewCaptureStore,
    directory,
    *,
    proxy_binding,
    resolved: ParkviewCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> CompletedParkviewCapture:
    raw_bytes, receipt_by_field, is_retained_reuse = await _ensure_raw_pdf(
        store,
        proxy_binding=proxy_binding,
        options=resolved,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
        require_retained=require_retained,
    )
    await check_cancel()
    parsed_directory = parse_directory_pdf(raw_bytes, min_states=resolved.min_states)
    del raw_bytes
    roster = extract_roster_index(parsed_directory)
    await _emit_progress(
        progress_callback,
        {
            "phase": "resolve_medical_npis",
            "total_offices": len(roster.offices_by_id),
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
        store, parsed_directory, receipt_by_field, summary, is_retained_reuse=is_retained_reuse
    )
    store.write_complete(manifest_by_field)
    await _emit_progress(
        progress_callback,
        {
            "parkview_signature_care_npi_resolution": summary.npi_resolution_by_tier,
            "parkview_signature_care_resource_counts": summary.resource_counts,
        },
    )
    return CompletedParkviewCapture(path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id)


async def capture_parkview_signature_care_directory(
    *,
    directory,
    root_run_id: str,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: ParkviewCaptureOptions | None = None,
) -> CompletedParkviewCapture:
    """Capture the Parkview Signature Care PDF, resolve medical NPIs, and stage M5 NDJSON."""

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = ParkviewCaptureOptions() if options is None else options
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = ParkviewCaptureStore(store_root, root_run_id, require_retained=require_retained)
    store.acquire_lock()
    try:
        if completed_manifest := store.load_complete():
            return CompletedParkviewCapture(
                path=store.path, manifest_by_field=completed_manifest, capture_id=store.capture_id
            )
        return await _finalize_parkview_capture(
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
