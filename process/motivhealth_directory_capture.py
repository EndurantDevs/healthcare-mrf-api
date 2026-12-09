# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Direct HTTPS multi-network capture, pagination, retained retry reuse, and M5 staging for MotivHealth."""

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

import aiohttp

from process.motivhealth_directory_contract import (
    ADAPTER_ID,
    ALLOWED_HOSTS,
    ALPHABET_TERMS,
    COVERAGE_MODE,
    DEFAULT_PAGE_SIZE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    MAX_CONCURRENT_REQUESTS,
    MAX_FETCH_ATTEMPTS,
    MAX_PAGES_PER_TERM,
    MAX_RESPONSE_BYTES,
    MAX_SEARCH_WINDOW_RECORDS,
    MAX_SNAPSHOT_BYTES,
    NETWORK_SPECS,
    ORG_NAME,
    ORIGIN_URL,
    PREFIX,
    REFERER_URL,
    REQUEST_TIMEOUT_SECONDS,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    USER_AGENT,
    MotivHealthAddress,
    MotivHealthDirectoryError,
    MotivHealthFacilityEntry,
    MotivHealthNetworkSpec,
    MotivHealthParsedSnapshot,
    MotivHealthProviderEntry,
    facility_dedupe_key,
    facility_results_url,
    facility_specialties_url,
    parse_facility_results_page,
    parse_provider_results_page,
    parse_snapshot_document,
    parse_specialties_response,
    provider_dedupe_key,
    provider_results_url,
    provider_specialties_url,
    require,
    serialize_snapshot_document,
    validated_url,
)
from process.motivhealth_directory_normalization import (
    MotivHealthNormalizationSummary,
    write_normalized_families,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _directory

_TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})
_HOLD_STATUSES = frozenset({401, 403})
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
    "CompletedMotivHealthCapture",
    "MotivHealthCaptureOptions",
    "MotivHealthCaptureStore",
    "MotivHealthHTTPClient",
    "candidate_write_scope",
    "capture_motivhealth_directory",
    "configured_root",
]


def _atomic_write_bytes(file_path: Path, raw_bytes: bytes, *, is_immutable: bool = False) -> None:
    _directory(file_path.parent)
    fd, temp_name = tempfile.mkstemp(prefix=".motivhealth-", dir=file_path.parent)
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
                require(file_path.read_bytes() == raw_bytes, "motivhealth_directory_retained_evidence_changed")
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
    """Return the dedicated MotivHealth directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "motivhealth_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "motivhealth_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise MotivHealthDirectoryError("motivhealth_directory_artifact_root_invalid") from error


@dataclass(frozen=True)
class CompletedMotivHealthCapture:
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
            "motivhealth_directory_manifest_invalid",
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
                "motivhealth_directory_manifest_invalid",
            )
            family_path = normalized_dir / filename
            require(family_path.is_file(), "motivhealth_directory_normalized_output_missing")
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
                        "motivhealth_directory_normalized_output_invalid",
                    )
                    resource_id = resource_map["id"]
                    require(
                        previous_id is None or previous_id < resource_id,
                        "motivhealth_directory_normalized_order_invalid",
                    )
                    previous_id = resource_id
                    emitted_count += 1
                    yield resource_map
            require(
                emitted_count == expected_count and actual_sha256.hexdigest() == expected_sha256,
                "motivhealth_directory_normalized_output_changed",
            )


class MotivHealthCaptureStore:
    """Source-wide file lock, retained raw snapshot verification, and normalized manifest store."""

    def __init__(self, root: Path | str, root_run_id: str, *, require_retained: bool = False):
        require(
            type(root_run_id) is str and 0 < len(root_run_id) <= 256,
            "motivhealth_directory_capture_identity_invalid",
        )
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise MotivHealthDirectoryError("motivhealth_directory_artifact_root_invalid") from error
        self.root_run_id = root_run_id
        self.capture_id = hashlib.sha256(
            canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode("utf-8")
        ).hexdigest()
        self.path = self.root / self.capture_id
        self.raw_dir = self.path / "raw"
        self.normalized_dir = self.path / "normalized"
        self.raw_gz_path = self.raw_dir / "directory_snapshot.json.gz"
        self.raw_receipt_path = self.raw_dir / "raw_receipt.json"
        self.complete_path = self.path / "complete.json"
        self._require_retained = require_retained

    def acquire_lock(self) -> None:
        """Hold the exclusive source-wide acquisition lock for this run."""
        require(self._lock.try_acquire(blocking=False) is not None, "motivhealth_directory_capture_active")
        try:
            if self._require_retained:
                has_retained = self.complete_path.is_file() or (
                    self.raw_gz_path.is_file() and self.raw_receipt_path.is_file()
                )
                require(has_retained, "motivhealth_directory_retained_capture_required")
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
            "motivhealth_directory_manifest_invalid",
        )
        outputs_by_family = manifest_by_field.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "motivhealth_directory_manifest_invalid",
        )
        for family in RESOURCE_TYPES:
            family_path = self.normalized_dir / f"{family}.ndjson.gz"
            require(family_path.is_file(), "motivhealth_directory_normalized_output_missing")
        return manifest_by_field

    def load_verified_raw_bytes(self) -> tuple[bytes, dict[str, Any]] | None:
        """Return previously captured raw snapshot bytes after verifying their SHA-256 receipt."""
        if not self.raw_receipt_path.is_file():
            return None
        require(self.raw_gz_path.is_file(), "motivhealth_directory_raw_corrupted")
        receipt_by_field = strict_json(self.raw_receipt_path.read_text(encoding="utf-8"))
        expected_sha256 = receipt_by_field.get("raw_sha256") if type(receipt_by_field) is dict else None
        expected_bytes = receipt_by_field.get("raw_bytes") if type(receipt_by_field) is dict else None
        require(
            type(expected_sha256) is str
            and _SHA256_RE.fullmatch(expected_sha256) is not None
            and type(expected_bytes) is int
            and 0 < expected_bytes <= MAX_SNAPSHOT_BYTES,
            "motivhealth_directory_raw_receipt_invalid",
        )
        try:
            raw_bytes = gzip.decompress(self.raw_gz_path.read_bytes())
        except (OSError, EOFError, zlib.error) as error:
            raise MotivHealthDirectoryError("motivhealth_directory_raw_corrupted") from error
        require(
            len(raw_bytes) == expected_bytes and hashlib.sha256(raw_bytes).hexdigest() == expected_sha256,
            "motivhealth_directory_raw_digest_mismatch",
        )
        return raw_bytes, receipt_by_field

    def commit_raw_bytes(
        self,
        raw_bytes: bytes,
        *,
        origin_requests: int,
        network_codes: tuple[str, ...],
    ) -> dict[str, Any]:
        """Persist the deduplicated raw snapshot gzipped alongside its immutable SHA-256 receipt."""
        raw_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        compressed = gzip.compress(raw_bytes, compresslevel=6, mtime=0)
        is_raw_committed = self.raw_receipt_path.is_file()
        _atomic_write_bytes(self.raw_gz_path, compressed, is_immutable=is_raw_committed)
        receipt_by_field = {
            "adapter_id": ADAPTER_ID,
            "source_id": SOURCE_ID,
            "root_run_id": self.root_run_id,
            "capture_id": self.capture_id,
            "endpoint_scope": ENDPOINT_SCOPE,
            "network_codes": list(network_codes),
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


def _transient_retry_delay(attempt: int, retry_after_header: str | None) -> float:
    backoff_seconds = min(30.0, float(2 ** max(0, attempt - 1)))
    if retry_after_header is None:
        return backoff_seconds
    try:
        parsed_seconds = float(retry_after_header.strip())
    except ValueError:
        return backoff_seconds
    if 0.0 <= parsed_seconds <= 60.0:
        return max(1.0, parsed_seconds)
    return backoff_seconds


class MotivHealthHTTPClient:
    """Bounded-concurrency direct HTTPS client for MotivHealth provider and facility search APIs."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        proxy_binding=None,
        *,
        cancel_check=None,
        max_concurrency: int = MAX_CONCURRENT_REQUESTS,
    ):
        self._session = session
        self._proxy_binding = proxy_binding
        self._cancel_check = cancel_check
        self._ssl_context = ssl.create_default_context()
        self._semaphore = asyncio.Semaphore(max(1, max_concurrency))
        self.origin_requests = 0

    async def _check_cancel(self) -> None:
        if self._cancel_check is not None:
            await self._cancel_check()

    def _request_headers(self) -> dict[str, str]:
        return {
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
            "Origin": ORIGIN_URL,
            "Referer": REFERER_URL,
        }

    def _proxy_kwargs(self, target_url: str) -> dict[str, Any]:
        if self._proxy_binding is None:
            return {}
        proxy_url = self._proxy_binding.proxy_url(target_url)
        return {"proxy": proxy_url} if proxy_url else {}

    async def _read_bounded_body(self, response: aiohttp.ClientResponse) -> bytes:
        chunks: list[bytes] = []
        total_bytes = 0
        async for chunk in response.content.iter_chunked(_CHUNK_BYTES):
            await self._check_cancel()
            total_bytes += len(chunk)
            require(total_bytes <= MAX_RESPONSE_BYTES, "motivhealth_directory_response_too_large")
            chunks.append(chunk)
        return b"".join(chunks)

    async def _fetch_once(
        self, verified_url: str, timeout: aiohttp.ClientTimeout
    ) -> tuple[bytes | None, Exception | None, str | None]:
        try:
            async with self._session.get(
                verified_url,
                headers=self._request_headers(),
                allow_redirects=False,
                ssl=self._ssl_context,
                timeout=timeout,
                **self._proxy_kwargs(verified_url),
            ) as response:
                status_code = response.status
                if status_code in _HOLD_STATUSES:
                    raise MotivHealthDirectoryError(f"motivhealth_directory_publisher_hold:http_{status_code}")
                if status_code in _TRANSIENT_STATUSES:
                    return (
                        None,
                        MotivHealthDirectoryError(f"motivhealth_directory_http_{status_code}"),
                        response.headers.get("Retry-After"),
                    )
                if status_code != 200:
                    raise MotivHealthDirectoryError(f"motivhealth_directory_http_{status_code}")
                content_type = (response.headers.get("Content-Type") or "").lower()
                require("json" in content_type, "motivhealth_directory_response_not_json")
                return await self._read_bounded_body(response), None, None
        except aiohttp.ClientError, TimeoutError:
            return None, MotivHealthDirectoryError("motivhealth_directory_transport_failed"), None

    async def fetch_json_bytes(self, raw_url: str) -> bytes:
        """Fetch one validated MotivHealth JSON endpoint with adaptive retry on transient errors."""
        verified_url = validated_url(raw_url, allowed_hosts=ALLOWED_HOSTS)
        timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS, sock_read=REQUEST_TIMEOUT_SECONDS)
        last_error: Exception | None = None

        for attempt in range(1, MAX_FETCH_ATTEMPTS + 1):
            await self._check_cancel()
            async with self._semaphore:
                await self._check_cancel()
                self.origin_requests += 1
                body_bytes, transient_error, retry_after = await self._fetch_once(verified_url, timeout)
            if body_bytes is not None:
                return body_bytes
            last_error = transient_error
            if attempt < MAX_FETCH_ATTEMPTS:
                await asyncio.sleep(_transient_retry_delay(attempt, retry_after))

        raise last_error or MotivHealthDirectoryError("motivhealth_directory_transport_failed")


@dataclass(frozen=True)
class MotivHealthCaptureOptions:
    """Optional dependency overrides for deterministic unit testing and bounded live probes."""

    artifact_root: Path | None = None
    session: aiohttp.ClientSession | None = None
    http_client_factory: Any = MotivHealthHTTPClient
    network_specs: tuple[MotivHealthNetworkSpec, ...] = NETWORK_SPECS
    page_size: int = DEFAULT_PAGE_SIZE
    max_concurrency: int = MAX_CONCURRENT_REQUESTS
    alphabet_terms: tuple[str, ...] = ALPHABET_TERMS
    max_specialty_terms: int | None = None
    is_nonempty_per_network_required: bool = True


async def _emit_progress(progress_callback, event_by_field: dict[str, Any]) -> None:
    if progress_callback is None:
        return
    maybe_coro = progress_callback(event_by_field)
    if asyncio.iscoroutine(maybe_coro):
        await maybe_coro


def _merge_address(existing: MotivHealthAddress, incoming: MotivHealthAddress) -> MotivHealthAddress:
    has_existing_coords = existing.latitude is not None and existing.longitude is not None
    return MotivHealthAddress(
        street=existing.street or incoming.street,
        city=existing.city or incoming.city,
        state=existing.state or incoming.state,
        postal_code=existing.postal_code or incoming.postal_code,
        is_malformed_postal=existing.is_malformed_postal if existing.postal_code else incoming.is_malformed_postal,
        phone=existing.phone or incoming.phone,
        latitude=existing.latitude if has_existing_coords else incoming.latitude,
        longitude=existing.longitude if has_existing_coords else incoming.longitude,
    )


def _merge_optional_bool(existing: bool | None, incoming: bool | None) -> bool | None:
    if existing is True or incoming is True:
        return True
    if existing is not None:
        return existing
    return incoming


def _merge_provider_entry(
    existing: MotivHealthProviderEntry, incoming: MotivHealthProviderEntry
) -> MotivHealthProviderEntry:
    merged_specialties = tuple(
        sorted(set(existing.specialties) | set(incoming.specialties), key=lambda spec: (spec.name, spec.taxonomy_code))
    )
    merged_degrees = tuple(sorted(set(existing.degrees) | set(incoming.degrees)))
    merged_languages = tuple(sorted(set(existing.languages) | set(incoming.languages)))
    chosen_id = "" if existing.provider_id == "0" else existing.provider_id
    incoming_id = "" if incoming.provider_id == "0" else incoming.provider_id
    if not is_valid_npi(chosen_id) and is_valid_npi(incoming_id):
        chosen_id = incoming_id
    elif not chosen_id:
        chosen_id = incoming_id
    return MotivHealthProviderEntry(
        network_code=existing.network_code,
        provider_id=chosen_id,
        raw_name=existing.raw_name or incoming.raw_name,
        office_name=existing.office_name or incoming.office_name,
        address=_merge_address(existing.address, incoming.address),
        specialties=merged_specialties,
        degrees=merged_degrees,
        languages=merged_languages,
        gender=existing.gender or incoming.gender,
        accepting_new_patients=_merge_optional_bool(existing.accepting_new_patients, incoming.accepting_new_patients),
        is_primary_care=_merge_optional_bool(existing.is_primary_care, incoming.is_primary_care),
        is_telehealth=_merge_optional_bool(existing.is_telehealth, incoming.is_telehealth),
        is_board_certified=_merge_optional_bool(existing.is_board_certified, incoming.is_board_certified),
        is_ada_compliant=_merge_optional_bool(existing.is_ada_compliant, incoming.is_ada_compliant),
        county=existing.county or incoming.county,
    )


def _preferred_facility_id(existing_id: str, incoming_id: str) -> str:
    if is_valid_npi(existing_id):
        return existing_id
    if is_valid_npi(incoming_id):
        return incoming_id
    return existing_id or incoming_id


def _merge_facility_entry(
    existing: MotivHealthFacilityEntry, incoming: MotivHealthFacilityEntry
) -> MotivHealthFacilityEntry:
    merged_types = tuple(
        sorted(
            set(existing.facility_types) | set(incoming.facility_types),
            key=lambda spec: (spec.name, spec.taxonomy_code),
        )
    )
    return MotivHealthFacilityEntry(
        network_code=existing.network_code,
        facility_id=_preferred_facility_id(existing.facility_id, incoming.facility_id),
        name=existing.name or incoming.name,
        address=_merge_address(existing.address, incoming.address),
        facility_types=merged_types,
        accepting_new_patients=_merge_optional_bool(existing.accepting_new_patients, incoming.accepting_new_patients),
        is_ada_compliant=_merge_optional_bool(existing.is_ada_compliant, incoming.is_ada_compliant),
        county=existing.county or incoming.county,
    )


@dataclass(frozen=True)
class _SweepTerm:
    term: str
    can_subdivide: bool


def _build_sweep_terms(
    specialty_names: tuple[str, ...],
    alphabet_terms: tuple[str, ...],
    max_specialty_terms: int | None,
) -> tuple[_SweepTerm, ...]:
    selected_specialties = specialty_names[:max_specialty_terms] if max_specialty_terms is not None else specialty_names
    seen_folded_terms: set[str] = set()
    ordered_terms: list[_SweepTerm] = []
    for raw_term, is_supplemental in (
        *((term, False) for term in selected_specialties),
        *((term, True) for term in alphabet_terms),
    ):
        cleaned = raw_term.strip()
        folded = cleaned.casefold()
        if cleaned and folded not in seen_folded_terms:
            seen_folded_terms.add(folded)
            ordered_terms.append(_SweepTerm(term=cleaned, can_subdivide=is_supplemental and len(cleaned) == 1))
    return tuple(ordered_terms)


def _subdivision_terms(capped_terms: list[str], seen_folded_terms: set[str]) -> tuple[_SweepTerm, ...]:
    expanded_terms: list[_SweepTerm] = []
    for prefix in capped_terms:
        if len(prefix) != 1:
            continue
        folded_prefix = prefix.casefold()
        for suffix in ALPHABET_TERMS:
            if suffix.casefold() == folded_prefix:
                continue
            candidate = f"{prefix} {suffix}"
            folded = candidate.casefold()
            if folded not in seen_folded_terms:
                seen_folded_terms.add(folded)
                expanded_terms.append(_SweepTerm(term=candidate, can_subdivide=False))
    return tuple(expanded_terms)


def _is_next_page_beyond_search_window(page_num: int, requested_size: int, page_size: int) -> bool:
    effective_size = page_size if page_size > 0 else requested_size
    return (page_num + 1) * effective_size > MAX_SEARCH_WINDOW_RECORDS


def _validate_page_number(
    requested_page: int,
    returned_page: int | None,
    *,
    total_records: int,
    returned_count: int,
) -> None:
    if returned_page is None or returned_page == requested_page:
        return
    is_empty_first_page = requested_page == 1 and returned_page == 0 and total_records == 0 and returned_count == 0
    require(is_empty_first_page, "motivhealth_directory_page_mismatch")


def _has_more_pages(
    page_num: int,
    requested_size: int,
    *,
    returned_count: int,
    page_size: int,
    total_records: int,
    total_pages: int,
) -> bool:
    effective_size = page_size if page_size > 0 else requested_size
    has_more_records = page_num * effective_size < total_records
    has_more_total_pages = total_pages > 0 and page_num < total_pages
    if returned_count == 0:
        has_remaining_pages = (
            has_more_records
            or has_more_total_pages
            or total_records > (page_num - 1) * effective_size
            or (total_pages > 0 and page_num <= total_pages)
        )
        require(not has_remaining_pages, "motivhealth_directory_empty_page_truncated")
        return False
    return has_more_records or has_more_total_pages


async def _gather_fail_fast(coroutines: list[Any]) -> list[Any]:
    tasks = [asyncio.create_task(coro) for coro in coroutines]
    pending_set = set(tasks)
    try:
        while pending_set:
            done_set, pending_set = await asyncio.wait(pending_set, return_when=asyncio.FIRST_EXCEPTION)
            for task in done_set:
                if task.cancelled():
                    raise asyncio.CancelledError
                if (error := task.exception()) is not None:
                    raise error
        return [task.result() for task in tasks]
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def _fetch_provider_term_pages(
    http_client: Any,
    spec: MotivHealthNetworkSpec,
    search_term: str,
    *,
    page_size: int,
    can_subdivide: bool = False,
) -> tuple[list[MotivHealthProviderEntry], bool]:
    collected_entries: list[MotivHealthProviderEntry] = []
    for page_num in range(1, MAX_PAGES_PER_TERM + 1):
        request_url = provider_results_url(
            spec.network_code, spec.anchor_zip, search_term, page=page_num, count=page_size
        )
        page_bytes = await http_client.fetch_json_bytes(request_url)
        page_parsed = parse_provider_results_page(page_bytes, network_code=spec.network_code)
        _validate_page_number(
            page_num,
            page_parsed.page_number,
            total_records=page_parsed.total_records,
            returned_count=len(page_parsed.providers),
        )
        collected_entries.extend(page_parsed.providers)
        has_more = _has_more_pages(
            page_num,
            page_size,
            returned_count=len(page_parsed.providers),
            page_size=page_parsed.page_size,
            total_records=page_parsed.total_records,
            total_pages=page_parsed.total_pages,
        )
        if not has_more:
            return collected_entries, False
        if _is_next_page_beyond_search_window(page_num, page_size, page_parsed.page_size):
            require(can_subdivide, "motivhealth_directory_search_window_exceeded")
            return collected_entries, True
    raise MotivHealthDirectoryError("motivhealth_directory_page_limit_exceeded")


async def _fetch_facility_term_pages(
    http_client: Any,
    spec: MotivHealthNetworkSpec,
    search_term: str,
    *,
    page_size: int,
    can_subdivide: bool = False,
) -> tuple[list[MotivHealthFacilityEntry], bool]:
    collected_entries: list[MotivHealthFacilityEntry] = []
    for page_num in range(1, MAX_PAGES_PER_TERM + 1):
        request_url = facility_results_url(
            spec.network_code, spec.anchor_zip, search_term, page=page_num, count=page_size
        )
        page_bytes = await http_client.fetch_json_bytes(request_url)
        page_parsed = parse_facility_results_page(page_bytes, network_code=spec.network_code)
        _validate_page_number(
            page_num,
            page_parsed.page_number,
            total_records=page_parsed.total_records,
            returned_count=len(page_parsed.facilities),
        )
        collected_entries.extend(page_parsed.facilities)
        has_more = _has_more_pages(
            page_num,
            page_size,
            returned_count=len(page_parsed.facilities),
            page_size=page_parsed.page_size,
            total_records=page_parsed.total_records,
            total_pages=page_parsed.total_pages,
        )
        if not has_more:
            return collected_entries, False
        if _is_next_page_beyond_search_window(page_num, page_size, page_parsed.page_size):
            require(can_subdivide, "motivhealth_directory_search_window_exceeded")
            return collected_entries, True
    raise MotivHealthDirectoryError("motivhealth_directory_page_limit_exceeded")


async def _run_term_sweep(
    terms: tuple[_SweepTerm, ...],
    *,
    batch_width: int,
    check_cancel,
    fetch_term,
    merge_entries,
) -> list[str]:
    capped_terms: list[str] = []
    for start_idx in range(0, len(terms), batch_width):
        await check_cancel()
        term_slice = terms[start_idx : start_idx + batch_width]
        term_results = await _gather_fail_fast([fetch_term(sweep_term) for sweep_term in term_slice])
        for sweep_term, (batch_entries, is_window_capped) in zip(term_slice, term_results, strict=True):
            merge_entries(batch_entries)
            if is_window_capped:
                capped_terms.append(sweep_term.term)
    return capped_terms


async def _sweep_with_subdivision(
    terms: tuple[_SweepTerm, ...],
    *,
    batch_width: int,
    check_cancel,
    fetch_term,
    merge_entries,
) -> None:
    capped_terms = await _run_term_sweep(
        terms,
        batch_width=batch_width,
        check_cancel=check_cancel,
        fetch_term=fetch_term,
        merge_entries=merge_entries,
    )
    if not capped_terms:
        return
    follow_up_terms = _subdivision_terms(capped_terms, {sweep_term.term.casefold() for sweep_term in terms})
    require(bool(follow_up_terms), "motivhealth_directory_search_window_exceeded")
    child_capped_terms = await _run_term_sweep(
        follow_up_terms,
        batch_width=batch_width,
        check_cancel=check_cancel,
        fetch_term=fetch_term,
        merge_entries=merge_entries,
    )
    require(not child_capped_terms, "motivhealth_directory_search_window_exceeded")


def _upsert_provider_batch(
    providers_by_key: dict[str, MotivHealthProviderEntry], batch_entries: list[MotivHealthProviderEntry]
) -> None:
    for entry in batch_entries:
        dedupe_key = provider_dedupe_key(entry)
        existing = providers_by_key.get(dedupe_key)
        providers_by_key[dedupe_key] = entry if existing is None else _merge_provider_entry(existing, entry)


def _upsert_facility_batch(
    facilities_by_key: dict[str, MotivHealthFacilityEntry], batch_entries: list[MotivHealthFacilityEntry]
) -> None:
    for entry in batch_entries:
        dedupe_key = facility_dedupe_key(entry)
        existing = facilities_by_key.get(dedupe_key)
        facilities_by_key[dedupe_key] = entry if existing is None else _merge_facility_entry(existing, entry)


async def _sweep_network(
    http_client: Any,
    spec: MotivHealthNetworkSpec,
    *,
    options: MotivHealthCaptureOptions,
    check_cancel,
) -> tuple[dict[str, MotivHealthProviderEntry], dict[str, MotivHealthFacilityEntry], int, int]:
    """Enumerate all providers and facilities for one MotivHealth network with window subdivision."""
    await check_cancel()
    provider_spec_bytes, facility_spec_bytes = await _gather_fail_fast(
        [
            http_client.fetch_json_bytes(provider_specialties_url(spec.network_code)),
            http_client.fetch_json_bytes(facility_specialties_url(spec.network_code)),
        ]
    )
    provider_specialties = parse_specialties_response(provider_spec_bytes)
    facility_specialties = parse_specialties_response(facility_spec_bytes)

    provider_terms = _build_sweep_terms(provider_specialties, options.alphabet_terms, options.max_specialty_terms)
    facility_terms = _build_sweep_terms(facility_specialties, options.alphabet_terms, options.max_specialty_terms)
    providers_by_key: dict[str, MotivHealthProviderEntry] = {}
    facilities_by_key: dict[str, MotivHealthFacilityEntry] = {}
    batch_width = max(1, options.max_concurrency * 2)

    await _sweep_with_subdivision(
        provider_terms,
        batch_width=batch_width,
        check_cancel=check_cancel,
        fetch_term=lambda sweep_term: _fetch_provider_term_pages(
            http_client, spec, sweep_term.term, page_size=options.page_size, can_subdivide=sweep_term.can_subdivide
        ),
        merge_entries=lambda entries: _upsert_provider_batch(providers_by_key, entries),
    )
    await _sweep_with_subdivision(
        facility_terms,
        batch_width=batch_width,
        check_cancel=check_cancel,
        fetch_term=lambda sweep_term: _fetch_facility_term_pages(
            http_client, spec, sweep_term.term, page_size=options.page_size, can_subdivide=sweep_term.can_subdivide
        ),
        merge_entries=lambda entries: _upsert_facility_batch(facilities_by_key, entries),
    )
    return providers_by_key, facilities_by_key, len(provider_specialties), len(facility_specialties)


async def _fetch_all_networks_snapshot(
    *,
    proxy_binding,
    options: MotivHealthCaptureOptions,
    progress_callback,
    check_cancel,
) -> tuple[bytes, int, tuple[str, ...]]:
    owned_session = aiohttp.ClientSession() if options.session is None else None
    client_session = owned_session if owned_session is not None else options.session
    all_providers_by_key: dict[str, MotivHealthProviderEntry] = {}
    all_facilities_by_key: dict[str, MotivHealthFacilityEntry] = {}
    provider_spec_counts_by_net: dict[str, int] = {}
    facility_spec_counts_by_net: dict[str, int] = {}
    network_codes = tuple(spec.network_code for spec in options.network_specs)

    try:
        http_client = options.http_client_factory(
            client_session,
            proxy_binding,
            cancel_check=check_cancel,
            max_concurrency=options.max_concurrency,
        )
        for spec in options.network_specs:
            await _emit_progress(
                progress_callback,
                {"phase": "fetch_network", "network_code": spec.network_code, "network_name": spec.display_name},
            )
            net_providers_by_key, net_facilities_by_key, prov_spec_count, fac_spec_count = await _sweep_network(
                http_client, spec, options=options, check_cancel=check_cancel
            )
            all_providers_by_key.update(net_providers_by_key)
            all_facilities_by_key.update(net_facilities_by_key)
            provider_spec_counts_by_net[spec.network_code] = prov_spec_count
            facility_spec_counts_by_net[spec.network_code] = fac_spec_count
            await _emit_progress(
                progress_callback,
                {
                    "phase": "network_complete",
                    "network_code": spec.network_code,
                    "providers_captured": len(net_providers_by_key),
                    "facilities_captured": len(net_facilities_by_key),
                    "origin_requests": int(getattr(http_client, "origin_requests", 0)),
                },
            )
        origin_requests = int(getattr(http_client, "origin_requests", 0))
    finally:
        if owned_session is not None:
            await owned_session.close()

    ordered_providers = tuple(all_providers_by_key[key] for key in sorted(all_providers_by_key))
    ordered_facilities = tuple(all_facilities_by_key[key] for key in sorted(all_facilities_by_key))
    snapshot_bytes = serialize_snapshot_document(
        network_codes=network_codes,
        providers=ordered_providers,
        facilities=ordered_facilities,
        provider_specialty_counts_by_network=provider_spec_counts_by_net,
        facility_specialty_counts_by_network=facility_spec_counts_by_net,
    )
    return snapshot_bytes, origin_requests, network_codes


async def _ensure_raw_snapshot(
    store: MotivHealthCaptureStore,
    *,
    proxy_binding,
    options: MotivHealthCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> tuple[bytes, dict[str, Any], bool]:
    if retained := store.load_verified_raw_bytes():
        raw_bytes, receipt_by_field = retained
        return raw_bytes, receipt_by_field, True
    require(not require_retained, "motivhealth_directory_retained_capture_required")

    raw_bytes, origin_requests, network_codes = await _fetch_all_networks_snapshot(
        proxy_binding=proxy_binding,
        options=options,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
    )
    required_networks = frozenset(network_codes)
    parse_snapshot_document(
        raw_bytes,
        required_networks=required_networks,
        is_nonempty_per_network_required=options.is_nonempty_per_network_required,
    )
    receipt_by_field = store.commit_raw_bytes(raw_bytes, origin_requests=origin_requests, network_codes=network_codes)
    return raw_bytes, receipt_by_field, False


def _build_complete_manifest(
    store: MotivHealthCaptureStore,
    snapshot: MotivHealthParsedSnapshot,
    receipt_by_field: dict[str, Any],
    summary: MotivHealthNormalizationSummary,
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
        "network_codes": list(snapshot.network_codes),
        "networks_emitted": list(summary.networks_emitted),
        "source_entry_counts": {
            "provider_network_entries": len(snapshot.providers),
            "facility_network_entries": len(snapshot.facilities),
            "provider_specialties_by_network": dict(snapshot.provider_specialty_counts_by_network),
            "facility_specialties_by_network": dict(snapshot.facility_specialty_counts_by_network),
        },
        "npi_coverage": {
            "practitioners_with_npi": summary.practitioners_with_npi,
            "practitioners_without_npi": summary.practitioners_without_npi,
            "facilities_with_npi": summary.facilities_with_npi,
            "facilities_without_npi": summary.facilities_without_npi,
        },
        "resource_counts": summary.resource_counts,
        "outputs_by_family": summary.outputs_by_family,
        "completed_at": datetime.now(UTC).isoformat(),
    }


async def _finalize_motivhealth_capture(
    store: MotivHealthCaptureStore,
    *,
    proxy_binding,
    resolved: MotivHealthCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> CompletedMotivHealthCapture:
    raw_bytes, receipt_by_field, is_retained_reuse = await _ensure_raw_snapshot(
        store,
        proxy_binding=proxy_binding,
        options=resolved,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
        require_retained=require_retained,
    )
    await check_cancel()
    required_networks = frozenset(spec.network_code for spec in resolved.network_specs)
    snapshot = parse_snapshot_document(
        raw_bytes,
        required_networks=required_networks,
        is_nonempty_per_network_required=resolved.is_nonempty_per_network_required,
    )
    del raw_bytes
    await _emit_progress(progress_callback, {"phase": "normalize_m5_resources"})
    summary = write_normalized_families(store.normalized_dir, snapshot)
    gc.collect()
    manifest_by_field = _build_complete_manifest(
        store, snapshot, receipt_by_field, summary, is_retained_reuse=is_retained_reuse
    )
    store.write_complete(manifest_by_field)
    await _emit_progress(
        progress_callback,
        {"motivhealth_resource_counts": summary.resource_counts},
    )
    return CompletedMotivHealthCapture(
        path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id
    )


async def capture_motivhealth_directory(
    *,
    root_run_id: str,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: MotivHealthCaptureOptions | None = None,
) -> CompletedMotivHealthCapture:
    """Capture all first-party MotivHealth networks, persist raw snapshot, and stage M5 NDJSON."""

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = MotivHealthCaptureOptions() if options is None else options
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = MotivHealthCaptureStore(store_root, root_run_id, require_retained=require_retained)
    store.acquire_lock()
    try:
        if completed_manifest := store.load_complete():
            return CompletedMotivHealthCapture(
                path=store.path, manifest_by_field=completed_manifest, capture_id=store.capture_id
            )
        return await _finalize_motivhealth_capture(
            store,
            proxy_binding=proxy_binding,
            resolved=resolved,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
            require_retained=require_retained,
        )
    finally:
        store.release_lock()
