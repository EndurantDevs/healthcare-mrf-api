# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Capture, reconcile, and retain the complete public Valenz Health provider directory."""

from __future__ import annotations

import asyncio
import hashlib
import os
import ssl
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlsplit

import aiohttp

from process.delta_dental_directory_http import _retry_boundary
from process.delta_dental_directory_worker import FinderAdmission
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.medical_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.valenz_health_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    JURISDICTIONS,
    NETWORKS_URL,
    ORG_NAME,
    OWNER_ID,
    PAGE_LIMIT,
    PREFIX,
    RESOURCE_TYPES,
    SEARCH_URL,
    SOURCE_ID,
    TRANSPORT,
    URN,
    parse_networks,
    parse_search_page,
    require,
    search_payload,
)
from process.valenz_health_directory_normalization import (
    NormalizedValenzDirectory,
    ValenzDirectoryRoster,
    count_tiers,
)
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json
from process.vsp_directory_store import _atomic, _directory

__all__ = [
    "ADAPTER_ID",
    "COVERAGE_MODE",
    "ENDPOINT_SCOPE",
    "ENTRY_ID",
    "ORG_NAME",
    "OWNER_ID",
    "PREFIX",
    "RESOURCE_TYPES",
    "SOURCE_ID",
    "TRANSPORT",
    "URN",
    "acquire_directory",
    "candidate_write_scope",
    "load_plan",
    "prepare_capture",
]

_USER_AGENT = "provider-directory-importer/1.0"
_MAX_DOCUMENT_BYTES = 64 * 1024 * 1024
_MAX_ATTEMPTS = 4
_MAX_REQUESTS = 500
_PROGRESS_INTERVAL = 10


class CapturePlan(NamedTuple):
    """Artifact root and request pacing shared with the destination admission guard."""

    root: Path
    requests_per_second: float = 1.0


class _RetryableFailure(SourceProxyError):
    """Transient origin or transport error eligible for another proxy route."""


def load_plan() -> CapturePlan:
    """Use persistent per-source storage so retries replay retained responses."""
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    root = configured.resolve()
    require(
        configured.is_absolute()
        and root != Path("/")
        and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
        "artifact_root_invalid",
    )
    return CapturePlan(_directory(root / SOURCE_ID))


def _digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


class _Requests:
    """Send verified proxy requests and stop the source on any publisher hold."""

    def __init__(self, plan: CapturePlan, binding, http, cancel_check):
        self._binding = binding
        self._http = http
        self.admission = FinderAdmission(plan, cancel_check)
        self.count = 0

    def _reserve(self) -> None:
        require(self.count < _MAX_REQUESTS, "request_budget_exhausted")
        self.count += 1

    def _select_route(self, url: str, tried_ids: set[str]):
        route = self._binding.select_random_https(url, frozenset(tried_ids))
        options = route.request_options
        trust = options.get("ssl")
        if not (
            urlsplit(options.get("proxy", "")).scheme == "https"
            and options.get("proxy_auth")
            and isinstance(trust, ssl.SSLContext)
            and trust.check_hostname
            and trust.verify_mode == ssl.CERT_REQUIRED
        ):
            raise SourceProxyError(f"{PREFIX}_authenticated_proxy_required")
        return route

    def _require_success(self, response, route, expected_statuses: frozenset[int]) -> None:
        if response.status in {401, 403, 429, 503}:
            is_transient = response.status in {429, 503}
            boundary = _retry_boundary(response.headers.get("Retry-After")) if is_transient else None
            self.admission.record_hold(boundary, is_transient)
            self._binding.defer(route.proxy_id, boundary)
            raise SourceProxyUnavailable(self.admission.boundary)
        if response.status in {500, 502, 504}:
            raise _RetryableFailure(f"{PREFIX}_http_{response.status}")
        require(response.status in expected_statuses, f"http_{response.status}")

    async def _send(self, url: str, payload: dict | None, route) -> bytes:
        method = "GET" if payload is None else "POST"
        expected_statuses = frozenset({200}) if payload is None else frozenset({200, 201})
        options_by_name = {"allow_redirects": False, **route.request_options}
        if payload is not None:
            options_by_name["json"] = payload
        try:
            async with self._http.request(method, url, **options_by_name) as response:
                self._require_success(response, route, expected_statuses)
                body = bytearray()
                async for chunk in response.content.iter_chunked(256 * 1024):
                    body.extend(chunk)
                    require(len(body) <= _MAX_DOCUMENT_BYTES, "document_too_large")
                return bytes(body)
        except aiohttp.ClientError, TimeoutError:
            raise _RetryableFailure(f"{PREFIX}_request_failed") from None

    async def fetch(self, url: str, payload: dict | None = None) -> bytes:
        """Fetch one JSON document, rotating transient failures across proxy routes."""
        tried_ids: set[str] = set()
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            await self.admission.check_egress()
            route = self._select_route(url, tried_ids)
            await self.admission.admit(self._reserve)
            try:
                return await self._send(url, payload, route)
            except _RetryableFailure:
                if attempt == _MAX_ATTEMPTS:
                    raise
                tried_ids.add(route.proxy_id)
                await asyncio.sleep(2**attempt)
        raise AssertionError("unreachable")


class ValenzHealthCapture:
    """Retained Valenz Health API documents and the reconciled national roster."""

    def __init__(self, path: Path, requests: _Requests, progress, cancel_check):
        self.path = path
        self._requests = requests
        self._progress = progress
        self._cancel_check = cancel_check
        self._digest_by_document: dict[str, str] = {}
        self.networks = ()
        self.roster = ValenzDirectoryRoster()
        self.resources: NormalizedValenzDirectory | None = None

    def iter_resources(self):
        """Stream prepared FHIR resources in candidate writer order."""
        require(self.resources is not None, "resources_not_prepared")
        assert self.resources is not None
        return self.resources.iter_resources()

    async def document(self, name: str, fetch, parse):
        """Parse a retained digest-verified document, or fetch and persist it once parsed."""
        await self._cancel_check()
        retained = next(self.path.glob(f"{name}.*"), None)
        content = await fetch() if retained is None else retained.read_bytes()
        digest = _digest(content)
        require(retained is None or retained.name == f"{name}.{digest}", "retained_document_changed")
        parsed = await asyncio.to_thread(parse, content)
        if retained is None:
            _atomic(self.path / f"{name}.{digest}", content, immutable=True)
        self._digest_by_document[name] = digest
        if len(self._digest_by_document) % _PROGRESS_INTERVAL == 0:
            await self._progress(self.counts())
        return parsed

    def counts(self) -> dict[str, int]:
        """Report capture progress without provider data."""
        return {"documents": len(self._digest_by_document), "origin_requests": self._requests.count}

    async def _fetch_state(self, state: str, known_network_ids: frozenset[str]) -> tuple[int, int]:
        """Capture one jurisdiction completely, paginating only if totalLength exceeds PAGE_LIMIT."""
        skip = 0
        page_index = 0
        stated_total_length: int | None = None
        stated_total_providers: int | None = None
        locations_seen = 0
        seen_provider_ids: set[str] = set()

        while True:
            doc_name = f"state-{state}" if page_index == 0 else f"state-{state}-p{page_index}"
            body = search_payload(state=state, skip=skip, limit=PAGE_LIMIT)
            page = await self.document(
                doc_name,
                lambda body=body: self._requests.fetch(SEARCH_URL, body),
                lambda content, st=state: parse_search_page(
                    content, fallback_state=st, known_network_ids=known_network_ids
                ),
            )
            if stated_total_length is None:
                stated_total_length = page.total_length
                stated_total_providers = page.total_providers
            else:
                require(
                    page.total_length == stated_total_length and page.total_providers == stated_total_providers,
                    f"state_total_changed:{state}:{page.total_length}:{stated_total_length}",
                )
            self.roster.add_providers(page.providers)
            locations_seen += page.locations_number
            seen_provider_ids.update(provider.provider_id for provider in page.providers)
            if locations_seen >= stated_total_length:
                break
            require(page.locations_number > 0, f"state_page_empty:{state}:{skip}:{stated_total_length}")
            skip += page.locations_number
            page_index += 1

        assert stated_total_length is not None and stated_total_providers is not None
        require(
            locations_seen == stated_total_length,
            f"state_locations_incomplete:{state}:{locations_seen}:{stated_total_length}",
        )
        require(
            len(seen_provider_ids) == stated_total_providers,
            f"state_providers_incomplete:{state}:{len(seen_provider_ids)}:{stated_total_providers}",
        )
        return stated_total_length, stated_total_providers

    async def read_rosters(self) -> dict:
        """Capture all active public networks across every US jurisdiction and verify completeness."""
        self.networks = await self.document(
            "networks",
            lambda: self._requests.fetch(NETWORKS_URL),
            parse_networks,
        )
        known_network_ids = frozenset(net.network_id for net in self.networks)
        national_body = search_payload(skip=0, limit=1, national=True)
        national_probe = await self.document(
            "national-count",
            lambda: self._requests.fetch(SEARCH_URL, national_body),
            lambda content: parse_search_page(content, known_network_ids=known_network_ids),
        )
        require(national_probe.total_length > 0, "national_total_empty")

        state_locations = 0
        nonzero_states = 0
        for state in JURISDICTIONS:
            loc_count, _prov_count = await self._fetch_state(state, known_network_ids)
            state_locations += loc_count
            if loc_count > 0:
                nonzero_states += 1

        require(
            state_locations == national_probe.total_length,
            f"national_locations_mismatch:{state_locations}:{national_probe.total_length}",
        )
        return {
            "networks": [
                {"network_id": net.network_id, "name": net.name, "last_changed_date": net.last_changed_date}
                for net in self.networks
            ],
            "national_total_locations": national_probe.total_length,
            "national_total_providers": national_probe.total_providers,
            "state_sum_locations": state_locations,
            "nonzero_jurisdictions": nonzero_states,
        }

    def proof(self, summary: dict) -> dict:
        """Summarize reconciled capture evidence stored with the dataset."""
        return {
            "adapter_id": ADAPTER_ID,
            "source_id": SOURCE_ID,
            "coverage_mode": COVERAGE_MODE,
            **summary,
            "raw_sha256": _digest(canonical_json(self._digest_by_document).encode()),
            **self.counts(),
        }


@asynccontextmanager
async def _open_requests(plan: CapturePlan, binding, cancel_check, pause):
    async with aiohttp.ClientSession(
        cookie_jar=aiohttp.DummyCookieJar(),
        headers={"User-Agent": _USER_AGENT},
        timeout=aiohttp.ClientTimeout(total=180, sock_connect=15),
        trust_env=False,
    ) as http:
        requests = _Requests(plan, binding, http, cancel_check)
        try:
            yield requests
        except Exception as error:
            if isinstance(error, SourceProxyUnavailable) and not requests.admission.held.is_set():
                await pause(error.retry_not_before, binding.cooldown_snapshot())
            await requests.admission.report_hold(binding, pause, access_error=f"{PREFIX}_access_denied")
            raise
        finally:
            requests.admission.flush_rate()


@asynccontextmanager
async def acquire_directory(plan, root_run_id, binding, *, cancel_check, progress, pause, require_retained=False):
    """Hold the source lock while capturing all jurisdictions and writing the candidate."""
    require(isinstance(root_run_id, str) and 0 < len(root_run_id) <= 256, "acquisition_root_invalid")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    require(lock.try_acquire() is not None, "capture_active")
    try:
        path = plan.root / _digest(canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode())
        require(path.is_dir() or not require_retained, "retained_capture_required")
        _directory(path)
        async with _open_requests(plan, binding, cancel_check, pause) as requests:
            capture = ValenzHealthCapture(path, requests, progress, cancel_check)
            summary = await capture.read_rosters()
        await progress({**capture.counts(), "valenz_health_summary": summary})
        yield capture, capture.proof(summary)
    finally:
        lock.release()


async def prepare_capture(directory, capture: ValenzHealthCapture, proof: dict, *, progress, cancel_check):
    """Resolve clinician NPIs via indexed office matching and prepare M5 resources."""
    roster = capture.roster
    entries = tuple(roster.clinician_entries())

    async def resolve():
        """Resolve once per acquisition so retries rebuild the exact same candidate."""
        address_keys = compute_office_address_keys(roster.offices_by_id)
        index = await load_reference_index_from_db(directory, roster.offices_by_id, entries, address_keys, cancel_check)
        await cancel_check()
        resolutions = resolve_clinicians_from_reference_index(roster.offices_by_id, entries, address_keys, index)
        return canonical_json([[npi, tier] for _office_id, _provider_id, npi, tier in resolutions]).encode()

    await cancel_check()
    resolutions = await capture.document("npi-resolutions", resolve, strict_json)
    require(len(resolutions) == len(entries), "retained_resolutions_changed")
    npi_by_clinician_office = {
        (office_id, provider_id): npi
        for (office_id, provider_id, *_rest), (npi, _tier) in zip(entries, resolutions, strict=True)
    }
    capture.resources = NormalizedValenzDirectory(
        roster,
        capture.networks,
        npi_by_clinician_office,
        org_name=ORG_NAME,
        urn=URN,
    )
    proof.update(
        resource_counts=capture.resources.resource_counts,
        clinician_offices=len(entries),
        clinician_offices_with_npi=capture.resources.clinician_offices_with_npi,
        practitioners_with_npi=capture.resources.practitioners_with_npi,
        npi_resolution_by_tier=count_tiers(resolutions),
    )
    await progress({"valenz_health_resource_counts": proof["resource_counts"]})
