# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Direct-HTTPS acquisition, retained snapshot reuse, and M5 staging for Willamette Dental."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import inspect
import json
import os
import re
import ssl
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import aiohttp

from process.ameritas_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_rows_from_reference_index,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import retry_delay, strict_json
from process.vsp_directory_store import _directory
from process.willamette_dental_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    IS_FIRST_PARTY_OPERATOR,
    LOCATIONS_ROOT_URL,
    MAX_CONCURRENCY,
    MAX_FETCH_ATTEMPTS,
    MAX_PAGE_BYTES,
    MIN_EXPECTED_OFFICES,
    MIN_EXPECTED_PROVIDERS,
    MIN_EXPECTED_STATES,
    OFFICE_SITEMAP_URL,
    ORG_NAME,
    OWNER_ID,
    PREFIX,
    PROVIDER_SITEMAP_URL,
    REQUEST_TIMEOUT_SECONDS,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    USER_AGENT,
    WillametteDentalDirectoryError,
    WillametteOfficeMeta,
    parse_locations_root,
    parse_office_page,
    parse_provider_page,
    parse_sitemap_urls,
    require,
    validated_url,
)
from process.willamette_dental_directory_normalization import (
    WillametteNormalizationSummary,
    WillametteRosterRow,
    extract_roster_rows,
    to_ameritas_resolution_entries,
    write_normalized_families,
)

_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})
_HOLD_STATUSES = frozenset({401, 403})
_MAX_REDIRECTS = 5
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def _atomic_file(path: Path, raw_bytes: bytes, *, immutable: bool = False) -> None:
    _directory(path.parent)
    fd, temporary = tempfile.mkstemp(prefix=".wd-dir-", dir=path.parent)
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
                require(path.read_bytes() == raw_bytes, "willamette_dental_directory_retained_evidence_changed")
        else:
            os.replace(temporary, path)
        parent_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    finally:
        Path(temporary).unlink(missing_ok=True)


def configured_root() -> Path:
    """Return the dedicated Willamette Dental directory inside the persistent artifact volume."""
    configured = os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", "")
    require(bool(configured), "willamette_dental_directory_artifact_root_required")
    try:
        root = Path(configured).resolve()
        require(
            root.is_absolute() and root != Path("/") and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
            "willamette_dental_directory_artifact_root_invalid",
        )
        return _directory(root / SOURCE_ID)
    except PermissionError as error:
        raise WillametteDentalDirectoryError("willamette_dental_directory_artifact_root_invalid") from error


@dataclass(frozen=True)
class WillametteCaptureOptions:
    """Injectable options for bounded HTTP fetches, NPI resolution, and local testing."""

    artifact_root: Path | str | None = None
    http_client: Any = None
    npi_resolver: Callable[..., Any] | None = None
    min_offices: int = MIN_EXPECTED_OFFICES
    min_providers: int = MIN_EXPECTED_PROVIDERS
    min_states: int = MIN_EXPECTED_STATES
    max_concurrency: int = MAX_CONCURRENCY


@dataclass(frozen=True)
class CompletedWillametteCapture:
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
        """Stream sorted M5 resources while verifying manifest and per-family gzipped NDJSON digests."""
        require(
            self.manifest_by_field.get("capture_id") == self.capture_id
            and self.manifest_by_field.get("source_id") == SOURCE_ID
            and self.manifest_by_field.get("adapter_id") == ADAPTER_ID,
            "willamette_dental_directory_capture_identity_changed",
        )
        outputs_by_family = self.proof.get("outputs_by_family")
        require(
            type(outputs_by_family) is dict and set(outputs_by_family) == set(RESOURCE_TYPES),
            "willamette_dental_directory_normalized_families_invalid",
        )
        expected_capture_sha = _compute_capture_sha256(self.proof.get("raw_sha256", ""), outputs_by_family)
        require(
            expected_capture_sha == self.proof.get("capture_sha256"), "willamette_dental_directory_manifest_changed"
        )

        previous_key: tuple[str, str] | None = None
        for family in sorted(RESOURCE_TYPES):
            descriptor = outputs_by_family[family]
            file_hash = descriptor.get("sha256")
            file_name = descriptor.get("file")
            require(
                type(file_hash) is str
                and _SHA256_RE.fullmatch(file_hash) is not None
                and file_name == f"{family}.ndjson.gz",
                "willamette_dental_directory_normalized_output_invalid",
            )
            file_path = self.path / "normalized" / file_name
            require(file_path.is_file(), "willamette_dental_directory_normalized_output_missing")
            raw_bytes = file_path.read_bytes()
            require(
                hashlib.sha256(raw_bytes).hexdigest() == file_hash,
                "willamette_dental_directory_normalized_output_changed",
            )
            streamed_count = 0
            with gzip.open(file_path, "rb") as stream:
                for line in stream:
                    resource_map = strict_json(line)
                    resource_key = (resource_map.get("resourceType"), resource_map.get("id"))
                    require(
                        resource_key[0] == family
                        and type(resource_key[1]) is str
                        and (previous_key is None or resource_key > previous_key),
                        "willamette_dental_directory_normalized_order_invalid",
                    )
                    previous_key = resource_key
                    streamed_count += 1
                    yield resource_map
            require(
                streamed_count == self.resource_counts[family],
                "willamette_dental_directory_normalized_output_changed",
            )


class WillametteCaptureStore:
    """Source-wide lock, immutable raw snapshot persistence, and verified M5 staging."""

    def __init__(self, root: Path | str, root_run_id: str, *, require_retained: bool = False):
        require(
            type(root_run_id) is str and 0 < len(root_run_id) <= 256,
            "willamette_dental_directory_capture_identity_invalid",
        )
        try:
            self.root = _directory(Path(root))
            self._lock = PTG2ArtifactStore(self.root).named_lock(SOURCE_ID, "source-acquisition")
        except PermissionError as error:
            raise WillametteDentalDirectoryError("willamette_dental_directory_artifact_root_invalid") from error
        self.root_run_id = root_run_id
        self.capture_id = hashlib.sha256(canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode()).hexdigest()
        self.path = self.root / self.capture_id
        self.raw_path = self.path / "raw_snapshot.json.gz"
        self.receipt_path = self.path / "raw_receipt.json"
        self.normalized_dir = self.path / "normalized"
        self.complete_path = self.path / "complete.json"
        self._require_retained = require_retained
        self._expected_identity = canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "source_id": SOURCE_ID,
                "root_run_id": root_run_id,
                "capture_id": self.capture_id,
            }
        ).encode("utf-8")

    def acquire_lock(self) -> None:
        """Acquire exclusive source lock and verify or persist immutable capture identity."""
        require(self._lock.try_acquire(blocking=False) is not None, "willamette_dental_directory_capture_active")
        try:
            identity_path = self.path / "identity.json"
            if self._require_retained:
                require(
                    identity_path.is_file() and identity_path.read_bytes() == self._expected_identity,
                    "willamette_dental_directory_retained_capture_required",
                )
            else:
                _atomic_file(identity_path, self._expected_identity, immutable=True)
            _directory(self.path)
        except Exception:
            self.release_lock()
            raise

    def release_lock(self) -> None:
        """Release the source-wide exclusive capture lock."""
        self._lock.release()

    def load_complete(self) -> dict[str, Any] | None:
        """Load immutable complete.json when this capture root already finished."""
        return strict_json(self.complete_path.read_bytes()) if self.complete_path.is_file() else None

    def write_complete(self, manifest_by_field: dict[str, Any]) -> None:
        """Atomically persist immutable complete.json after all normalized NDJSON files are fsynced."""
        _atomic_file(self.complete_path, canonical_json(manifest_by_field).encode("utf-8"), immutable=True)

    def load_verified_raw(self) -> tuple[dict[str, Any], dict[str, Any]] | None:
        """Load verified retained raw snapshot and receipt without origin requests."""
        if not self.raw_path.is_file() or not self.receipt_path.is_file():
            return None
        receipt_map = strict_json(self.receipt_path.read_bytes())
        raw_bytes = self.raw_path.read_bytes()
        expected_sha = receipt_map.get("raw_sha256")
        require(
            type(expected_sha) is str
            and _SHA256_RE.fullmatch(expected_sha) is not None
            and receipt_map.get("raw_bytes") == len(raw_bytes)
            and hashlib.sha256(raw_bytes).hexdigest() == expected_sha,
            "willamette_dental_directory_raw_digest_mismatch",
        )
        snapshot = json.loads(gzip.decompress(raw_bytes).decode("utf-8"))
        require(
            type(snapshot) is dict and type(snapshot.get("offices")) is list, "willamette_dental_directory_raw_invalid"
        )
        return snapshot, receipt_map

    def write_raw(self, snapshot: dict[str, Any], origin_requests: int) -> dict[str, Any]:
        """Atomically persist immutable gzipped raw snapshot and receipt."""
        raw_bytes = gzip.compress(canonical_json(snapshot).encode("utf-8"), mtime=0)
        receipt_map = {
            "raw_sha256": hashlib.sha256(raw_bytes).hexdigest(),
            "raw_bytes": len(raw_bytes),
            "origin_requests": origin_requests,
            "captured_at": datetime.now(UTC).isoformat(),
        }
        _atomic_file(self.raw_path, raw_bytes, immutable=True)
        _atomic_file(self.receipt_path, canonical_json(receipt_map).encode("utf-8"), immutable=True)
        return receipt_map


class WillametteDirectoryHTTP:
    """Allow-listed HTTPS client with bounded page sizes, retries, and publisher-hold handling."""

    def __init__(self, session: Any, proxy_binding=None, *, cancel_check=None):
        self._session = session
        self._proxy_binding = proxy_binding
        self._cancel_check = cancel_check
        self._ssl_context = ssl.create_default_context()
        self.origin_requests = 0

    def _request_options(self, url: str) -> dict[str, Any]:
        options_map: dict[str, Any] = {
            "headers": {"User-Agent": USER_AGENT, "Accept": "text/html,application/xml;q=0.9,*/*;q=0.8"},
            "allow_redirects": False,
            "ssl": self._ssl_context,
            "timeout": aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS, sock_connect=15.0),
        }
        if self._proxy_binding is not None:
            options_map.update(self._proxy_binding.select(url).request_options)
        return options_map

    async def _check_cancel(self) -> None:
        if self._cancel_check is not None:
            await self._cancel_check()

    async def _read_bounded_text(self, response) -> str:
        chunks: list[bytes] = []
        total = 0
        async for chunk in response.content.iter_chunked(65536):
            total += len(chunk)
            require(total <= MAX_PAGE_BYTES, "willamette_dental_directory_page_too_large")
            chunks.append(chunk)
        return b"".join(chunks).decode("utf-8", errors="replace")

    async def _fetch_once(self, start_url: str, *, can_retry: bool) -> tuple[str | None, float]:
        current_url = validated_url(start_url)
        for _ in range(_MAX_REDIRECTS + 1):
            await self._check_cancel()
            self.origin_requests += 1
            async with self._session.get(current_url, **self._request_options(current_url)) as response:
                if response.status in _REDIRECT_STATUSES:
                    location = response.headers.get("Location", "")
                    require(bool(location), "willamette_dental_directory_redirect_invalid")
                    current_url = validated_url(urljoin(current_url, location))
                    continue
                if response.status in _HOLD_STATUSES:
                    raise WillametteDentalDirectoryError("willamette_dental_directory_publisher_hold")
                if response.status in _TRANSIENT_STATUSES and can_retry:
                    return None, min(15.0, retry_delay(response.headers.get("Retry-After")))
                require(response.status == 200, "willamette_dental_directory_http_failed")
                return await self._read_bounded_text(response), 0.0
        raise WillametteDentalDirectoryError("willamette_dental_directory_too_many_redirects")

    async def fetch_text(self, start_url: str) -> str:
        """Fetch an allow-listed Willamette Dental HTML or XML document with bounded retries."""
        for attempt in range(MAX_FETCH_ATTEMPTS):
            can_retry = attempt + 1 < MAX_FETCH_ATTEMPTS
            try:
                body, delay = await self._fetch_once(start_url, can_retry=can_retry)
                if body is not None:
                    return body
                await asyncio.sleep(delay)
            except (aiohttp.ClientError, TimeoutError) as error:
                if not can_retry:
                    raise WillametteDentalDirectoryError("willamette_dental_directory_http_failed") from error
                await asyncio.sleep(min(5.0, float(attempt + 1)))
        raise WillametteDentalDirectoryError("willamette_dental_directory_http_failed")


async def _emit_progress(progress_callback, payload: dict[str, Any]) -> None:
    if progress_callback is None:
        return
    result = progress_callback(payload)
    if inspect.isawaitable(result):
        await result


def _compute_capture_sha256(raw_sha256: str, outputs_by_family: dict[str, Any]) -> str:
    return hashlib.sha256(
        canonical_json(
            {
                "adapter_id": ADAPTER_ID,
                "raw_sha256": raw_sha256,
                "outputs_by_family": {
                    family: {
                        "count": outputs_by_family[family]["count"],
                        "sha256": outputs_by_family[family]["sha256"],
                    }
                    for family in RESOURCE_TYPES
                },
            }
        ).encode("utf-8")
    ).hexdigest()


async def _fetch_all_pages(
    http_client,
    urls: list[str],
    *,
    max_concurrency: int,
    check_cancel,
) -> dict[str, str]:
    semaphore = asyncio.Semaphore(max(1, max_concurrency))
    pages_by_url: dict[str, str] = {}

    async def _fetch_one(url: str) -> None:
        async with semaphore:
            await check_cancel()
            pages_by_url[url] = await http_client.fetch_text(url)

    async with asyncio.TaskGroup() as group:
        for url in urls:
            group.create_task(_fetch_one(url))
    return pages_by_url


def _serialize_office_record(office: WillametteOfficeMeta, office_html: str) -> dict[str, Any]:
    cards, hours = parse_office_page(office_html)
    return {
        "office_id": office.office_id,
        "slug": office.slug,
        "name": office.name,
        "url": office.url,
        "street": office.street,
        "city": office.city,
        "state": office.state,
        "postal_code": office.postal_code,
        "phone": office.phone,
        "latitude": office.latitude,
        "longitude": office.longitude,
        "hours": [{"day_code": hour.day_code, "opens": hour.opens, "closes": hour.closes} for hour in hours],
        "providers": [
            {
                "url": card.url,
                "slug": card.slug,
                "display_name": card.display_name,
                "specialty": card.specialty,
                "npi": card.npi,
                "languages": list(card.languages),
            }
            for card in cards
        ],
    }


def _validate_snapshot_completeness(
    offices_payload: list[dict[str, Any]],
    *,
    options: WillametteCaptureOptions,
) -> tuple[str, ...]:
    distinct_states = tuple(sorted({str(office["state"]) for office in offices_payload}))
    total_provider_cards = sum(len(office["providers"]) for office in offices_payload)
    require(len(offices_payload) >= options.min_offices, "willamette_dental_directory_incomplete_offices")
    require(len(distinct_states) >= options.min_states, "willamette_dental_directory_incomplete_states")
    require(total_provider_cards >= options.min_providers, "willamette_dental_directory_incomplete_providers")
    return distinct_states


async def _download_live_snapshot(
    http_client,
    *,
    options: WillametteCaptureOptions,
    progress_callback,
    check_cancel,
) -> dict[str, Any]:
    await _emit_progress(progress_callback, {"phase": "fetch_locations_root"})
    root_html = await http_client.fetch_text(LOCATIONS_ROOT_URL)
    offices = parse_locations_root(root_html)
    await check_cancel()

    office_sitemap_urls = parse_sitemap_urls(await http_client.fetch_text(OFFICE_SITEMAP_URL))
    provider_sitemap_urls = parse_sitemap_urls(await http_client.fetch_text(PROVIDER_SITEMAP_URL))
    await check_cancel()

    await _emit_progress(progress_callback, {"phase": "fetch_office_pages", "office_count": len(offices)})
    office_pages = await _fetch_all_pages(
        http_client,
        [office.url for office in offices],
        max_concurrency=options.max_concurrency,
        check_cancel=check_cancel,
    )
    office_records = [_serialize_office_record(office, office_pages[office.url]) for office in offices]
    distinct_states = _validate_snapshot_completeness(office_records, options=options)

    provider_urls = sorted({card["url"] for office in office_records for card in office["providers"]})
    await _emit_progress(progress_callback, {"phase": "fetch_provider_pages", "provider_count": len(provider_urls)})
    provider_pages = await _fetch_all_pages(
        http_client,
        provider_urls,
        max_concurrency=options.max_concurrency,
        check_cancel=check_cancel,
    )
    profiles_by_url: dict[str, dict[str, Any]] = {}
    for url in provider_urls:
        profile = parse_provider_page(url, provider_pages[url])
        profiles_by_url[url] = {
            "url": profile.url,
            "slug": profile.slug,
            "npi": profile.npi,
            "languages": list(profile.languages),
            "accepts_ohp": profile.accepts_ohp,
            "ohp_accepting_new_patients": profile.ohp_accepting_new_patients,
        }

    return {
        "adapter_id": ADAPTER_ID,
        "distinct_states": list(distinct_states),
        "sitemap_office_count": len(office_sitemap_urls),
        "sitemap_provider_count": len(provider_sitemap_urls),
        "offices": office_records,
        "profiles_by_url": profiles_by_url,
    }


async def _ensure_raw_snapshot(
    store: WillametteCaptureStore,
    *,
    proxy_binding,
    options: WillametteCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> tuple[dict[str, Any], dict[str, Any], bool]:
    if retained := store.load_verified_raw():
        snapshot, receipt = retained
        return snapshot, receipt, True
    require(not require_retained, "willamette_dental_directory_retained_capture_required")

    if options.http_client is not None:
        snapshot = await _download_live_snapshot(
            options.http_client,
            options=options,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
        )
        origin_requests = int(getattr(options.http_client, "origin_requests", 0))
    else:
        async with aiohttp.ClientSession() as session:
            http_client = WillametteDirectoryHTTP(session, proxy_binding, cancel_check=check_cancel)
            snapshot = await _download_live_snapshot(
                http_client,
                options=options,
                progress_callback=progress_callback,
                check_cancel=check_cancel,
            )
            origin_requests = http_client.origin_requests

    receipt = store.write_raw(snapshot, origin_requests)
    return snapshot, receipt, False


async def _resolve_dental_npis(
    directory,
    rows: tuple[WillametteRosterRow, ...],
    *,
    options: WillametteCaptureOptions,
    check_cancel,
) -> dict[int, tuple[str | None, str]]:
    if options.npi_resolver is not None:
        resolved = await options.npi_resolver(rows)
        return {int(row_idx): (npi, tier) for row_idx, npi, tier in resolved}

    entries = to_ameritas_resolution_entries(rows)
    keys_by_office = compute_office_address_keys(entries)
    reference_index = await load_reference_index_from_db(directory, entries, keys_by_office, check_cancel)
    await check_cancel()
    resolved_tuples = resolve_rows_from_reference_index(entries, keys_by_office, reference_index)
    return {int(ain): (npi, tier) for ain, npi, tier in resolved_tuples}


def _build_complete_manifest(
    store: WillametteCaptureStore,
    snapshot: dict[str, Any],
    receipt: dict[str, Any],
    summary: WillametteNormalizationSummary,
    *,
    is_retained_reuse: bool,
) -> dict[str, Any]:
    capture_sha256 = _compute_capture_sha256(receipt["raw_sha256"], summary.outputs_by_family)
    proof_by_field = {
        "adapter_id": ADAPTER_ID,
        "source_id": SOURCE_ID,
        "root_run_id": store.root_run_id,
        "capture_id": store.capture_id,
        "normalized_output_only": True,
        "retained_raw_reused": is_retained_reuse,
        "origin_requests": 0 if is_retained_reuse else receipt["origin_requests"],
        "raw_bytes": receipt["raw_bytes"],
        "raw_sha256": receipt["raw_sha256"],
        "capture_sha256": capture_sha256,
        "distinct_states": list(snapshot.get("distinct_states") or ()),
        "sitemap_office_count": int(snapshot.get("sitemap_office_count") or 0),
        "sitemap_provider_count": int(snapshot.get("sitemap_provider_count") or 0),
        "total_offices": summary.total_offices,
        "ohp_offices": summary.ohp_offices,
        "clinician_office_pairs": summary.clinician_office_pairs,
        "ohp_clinician_office_pairs": summary.ohp_clinician_office_pairs,
        "clinician_npi_fill": {
            "with_valid_npi": summary.clinician_offices_with_npi,
            "without_npi": summary.clinician_offices_without_npi,
        },
        "npi_resolution_by_tier": summary.npi_resolution_by_tier,
        "resource_counts": summary.resource_counts,
        "outputs_by_family": summary.outputs_by_family,
        "completed_at": datetime.now(UTC).isoformat(),
    }
    return {
        "adapter_id": ADAPTER_ID,
        "source_id": SOURCE_ID,
        "root_run_id": store.root_run_id,
        "capture_id": store.capture_id,
        "proof": proof_by_field,
    }


async def _finalize_willamette_capture(
    store: WillametteCaptureStore,
    directory,
    *,
    proxy_binding,
    options: WillametteCaptureOptions,
    progress_callback,
    check_cancel,
    require_retained: bool,
) -> CompletedWillametteCapture:
    snapshot, receipt, is_retained_reuse = await _ensure_raw_snapshot(
        store,
        proxy_binding=proxy_binding,
        options=options,
        progress_callback=progress_callback,
        check_cancel=check_cancel,
        require_retained=require_retained,
    )
    await check_cancel()
    roster_entries = extract_roster_rows(snapshot)
    await _emit_progress(
        progress_callback,
        {
            "phase": "resolve_dental_npis",
            "total_offices": len(snapshot["offices"]),
            "clinician_office_pairs": len(roster_entries),
        },
    )
    resolutions_by_row = await _resolve_dental_npis(
        directory, roster_entries, options=options, check_cancel=check_cancel
    )
    await check_cancel()
    await _emit_progress(progress_callback, {"phase": "normalize_m5_resources"})
    summary = write_normalized_families(store.normalized_dir, snapshot, roster_entries, resolutions_by_row)
    manifest_by_field = _build_complete_manifest(store, snapshot, receipt, summary, is_retained_reuse=is_retained_reuse)
    store.write_complete(manifest_by_field)
    await _emit_progress(
        progress_callback,
        {
            "willamette_dental_npi_resolution": summary.npi_resolution_by_tier,
            "willamette_dental_resource_counts": summary.resource_counts,
        },
    )
    return CompletedWillametteCapture(path=store.path, manifest_by_field=manifest_by_field, capture_id=store.capture_id)


async def capture_willamette_dental_directory(
    *,
    directory,
    root_run_id: str,
    proxy_binding=None,
    progress_callback=None,
    cancel_check=None,
    require_retained: bool = False,
    options: WillametteCaptureOptions | None = None,
) -> CompletedWillametteCapture:
    """Capture the Willamette Dental clinic and provider directory, resolve NPIs, and stage M5 NDJSON."""

    async def _default_cancel() -> None:
        return None

    check_cancel = _default_cancel if cancel_check is None else cancel_check
    resolved = WillametteCaptureOptions() if options is None else options
    store_root = configured_root() if resolved.artifact_root is None else Path(resolved.artifact_root)
    store = WillametteCaptureStore(store_root, root_run_id, require_retained=require_retained)
    store.acquire_lock()
    try:
        if completed_manifest := store.load_complete():
            return CompletedWillametteCapture(
                path=store.path, manifest_by_field=completed_manifest, capture_id=store.capture_id
            )
        return await _finalize_willamette_capture(
            store,
            directory,
            proxy_binding=proxy_binding,
            options=resolved,
            progress_callback=progress_callback,
            check_cancel=check_cancel,
            require_retained=require_retained,
        )
    finally:
        store.release_lock()


__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "IS_FIRST_PARTY_OPERATOR",
    "ORG_NAME",
    "OWNER_ID",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "CompletedWillametteCapture",
    "WillametteCaptureOptions",
    "WillametteCaptureStore",
    "WillametteDirectoryHTTP",
    "candidate_write_scope",
    "capture_willamette_dental_directory",
    "configured_root",
]
