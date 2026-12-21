# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Paginate, reconcile and retain the complete public Ohio PPO Connect provider directory."""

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
from process.ohio_health_choice_directory_normalization import DirectoryRoster, NormalizedDirectory, count_tiers
from process.ohio_ppo_connect_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    FACILITIES,
    NETWORKS,
    ORG_NAME,
    OWNER_ID,
    PAGE_SIZE,
    PRACTITIONERS,
    PREFIX,
    RESOURCE_TYPES,
    SEARCH_URL,
    SOURCE_ID,
    TRANSPORT,
    URN,
    page_fields,
    parse_form,
    parse_page,
    require,
)
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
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
_MAX_DOCUMENT_BYTES = 8 * 1024 * 1024
_MAX_ATTEMPTS = 4
_MAX_REQUESTS = 10_000
_PROGRESS_INTERVAL = 50


class CapturePlan(NamedTuple):
    """The artifact root and request pace shared with the destination admission guard."""

    root: Path
    requests_per_second: float = 1.0


class _RetryableFailure(SourceProxyError):
    """A request another route may complete."""


def load_plan():
    """Use persistent per-source storage, because a retry replays its retained documents."""
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    root = configured.resolve()
    require(
        configured.is_absolute()
        and root != Path("/")
        and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
        "artifact_root_invalid",
    )
    return CapturePlan(_directory(root / SOURCE_ID))


def _digest(content):
    return hashlib.sha256(content).hexdigest()


class _Requests:
    """Send one verified proxy request at a time and stop the source on any publisher hold."""

    def __init__(self, plan, binding, http, cancel_check):
        self._binding = binding
        self._http = http
        self.admission = FinderAdmission(plan, cancel_check)
        self.count = 0

    def _reserve(self):
        require(self.count < _MAX_REQUESTS, "request_budget_exhausted")
        self.count += 1

    def _select_route(self, url, tried_ids):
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

    def _require_success(self, response, route):
        if response.status in {401, 403, 429, 503}:
            is_transient = response.status in {429, 503}
            boundary = _retry_boundary(response.headers.get("Retry-After")) if is_transient else None
            self.admission.record_hold(boundary, is_transient)
            self._binding.defer(route.proxy_id, boundary)
            raise SourceProxyUnavailable(self.admission.boundary)
        if response.status in {500, 502, 504}:
            raise _RetryableFailure(f"{PREFIX}_http_{response.status}")
        require(response.status == 200, f"http_{response.status}")

    async def _send(self, url, form, route):
        method = "GET" if form is None else "POST"
        try:
            async with self._http.request(
                method, url, data=form, allow_redirects=False, **route.request_options
            ) as response:
                self._require_success(response, route)
                body = bytearray()
                async for chunk in response.content.iter_chunked(256 * 1024):
                    body.extend(chunk)
                    require(len(body) <= _MAX_DOCUMENT_BYTES, "document_too_large")
                return bytes(body)
        except aiohttp.ClientError, TimeoutError:
            raise _RetryableFailure(f"{PREFIX}_request_failed") from None

    async def fetch(self, url, form=None):
        """Read one document, moving transient failures to another route a few times."""
        tried_ids = set()
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            await self.admission.check_egress()
            route = self._select_route(url, tried_ids)
            await self.admission.admit(self._reserve)
            try:
                return await self._send(url, form, route)
            except _RetryableFailure:
                if attempt == _MAX_ATTEMPTS:
                    raise
                tried_ids.add(route.proxy_id)
                await asyncio.sleep(2**attempt)


class OhioPpoConnectCapture:
    """The retained search pages of one acquisition and the memberships they prove."""

    def __init__(self, path, requests, progress, cancel_check):
        self.path = path
        self._requests = requests
        self._progress = progress
        self._cancel_check = cancel_check
        self._digest_by_document = {}
        self._update_dates = set()
        self.roster = DirectoryRoster()
        self.resources = None

    def iter_resources(self):
        """Stream the resources prepared from the reconciled rosters."""
        return self.resources.iter_resources()

    async def document(self, name, fetch, parse):
        """Parse a document retained under its own digest, or fetch it and retain it once it parses."""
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

    def counts(self):
        """Report capture progress without provider data."""
        return {"documents": len(self._digest_by_document), "origin_requests": self._requests.count}

    async def _fetch_page(self, network, provider_type, offset, total=None):
        name = f"page-{network.network_id}-{provider_type}-{offset:06d}"
        fields = page_fields(network, provider_type, offset=offset, total=total)
        page = await self.document(
            name,
            lambda fields=fields: self._requests.fetch(SEARCH_URL, fields),
            lambda content, offset=offset: parse_page(content, expected_offset=offset),
        )
        self._update_dates.add(page.last_updated)
        require(len(self._update_dates) <= 1, "publisher_updated_during_capture")
        self.roster.add(network.network_id, provider_type, page.providers)
        return page

    async def _network_roster(self, network, provider_type):
        """Paginate every 30-row result page and verify exact completeness against stated total."""
        first_page = await self._fetch_page(network, provider_type, offset=0)
        stated_total = first_page.total
        rows_seen = len(first_page.providers)
        offset = PAGE_SIZE
        while offset < stated_total:
            page = await self._fetch_page(network, provider_type, offset=offset, total=stated_total)
            require(
                page.total == stated_total,
                f"roster_total_changed:{network.network_id}:{provider_type}:{page.total}:{stated_total}",
            )
            rows_seen += len(page.providers)
            offset += PAGE_SIZE
        require(
            rows_seen == stated_total,
            f"roster_incomplete:{network.network_id}:{provider_type}:{rows_seen}:{stated_total}",
        )
        return stated_total

    async def read_rosters(self):
        """Capture every covered network and return its published practitioner and facility totals."""
        menus = await self.document("form", lambda: self._requests.fetch(SEARCH_URL), parse_form)
        require(
            PRACTITIONERS in menus.provider_type_by_id and FACILITIES in menus.provider_type_by_id,
            "provider_type_menu_changed",
        )
        for network in NETWORKS:
            require(
                menus.network_by_id.get(network.network_id) == network.name,
                f"network_menu_changed:{network.network_id}",
            )
        network_summaries = []
        for network in NETWORKS:
            practitioner_rows = await self._network_roster(network, PRACTITIONERS)
            facility_rows = await self._network_roster(network, FACILITIES)
            network_summaries.append(
                {
                    "network_id": network.network_id,
                    "name": network.name,
                    "practitioner_rows": practitioner_rows,
                    "facility_rows": facility_rows,
                }
            )
        return network_summaries

    def proof(self, networks):
        """Summarize the reconciled evidence stored with the dataset."""
        return {
            "adapter_id": ADAPTER_ID,
            "source_id": SOURCE_ID,
            "coverage_mode": COVERAGE_MODE,
            "networks": networks,
            "publisher_update_dates": sorted(self._update_dates),
            "raw_sha256": _digest(canonical_json(self._digest_by_document).encode()),
            **self.counts(),
        }


@asynccontextmanager
async def _open_requests(plan, binding, cancel_check, pause):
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
    """Hold the source lock while one acquisition reads its rosters and its candidate is written."""
    require(isinstance(root_run_id, str) and 0 < len(root_run_id) <= 256, "acquisition_root_invalid")
    lock = PTG2ArtifactStore(plan.root).named_lock(SOURCE_ID, "source-acquisition")
    require(lock.try_acquire() is not None, "capture_active")
    try:
        path = plan.root / _digest(canonical_json([SOURCE_ID, ADAPTER_ID, root_run_id]).encode())
        require(path.is_dir() or not require_retained, "retained_capture_required")
        _directory(path)
        async with _open_requests(plan, binding, cancel_check, pause) as requests:
            capture = OhioPpoConnectCapture(path, requests, progress, cancel_check)
            networks = await capture.read_rosters()
        await progress({**capture.counts(), "ohio_ppo_connect_networks": networks})
        yield capture, capture.proof(networks)
    finally:
        lock.release()


async def prepare_capture(directory, capture, proof, *, progress, cancel_check):
    """Match published names to NPIs by office evidence and build the resources of this edition."""
    roster = capture.roster
    entries = tuple(roster.clinician_entries())

    async def resolve():
        """Resolve once per acquisition, so a retry rebuilds exactly the same candidate."""
        address_keys = compute_office_address_keys(roster.offices_by_id)
        index = await load_reference_index_from_db(directory, roster.offices_by_id, entries, address_keys, cancel_check)
        await cancel_check()
        resolutions = resolve_clinicians_from_reference_index(roster.offices_by_id, entries, address_keys, index)
        return canonical_json([[npi, tier] for _office_id, _clinician, npi, tier in resolutions]).encode()

    await cancel_check()
    resolutions = await capture.document("npi-resolutions", resolve, strict_json)
    require(len(resolutions) == len(entries), "retained_resolutions_changed")
    npi_by_clinician_office = {
        (office_id, clinician): npi
        for (office_id, clinician, *_entry), (npi, _tier) in zip(entries, resolutions, strict=True)
    }
    capture.resources = NormalizedDirectory(
        roster,
        npi_by_clinician_office,
        org_name=ORG_NAME,
        networks=NETWORKS,
        urn=URN,
    )
    proof.update(
        resource_counts=capture.resources.resource_counts,
        clinician_offices=len(entries),
        clinician_offices_with_npi=capture.resources.clinician_offices_with_npi,
        practitioners_with_npi=capture.resources.practitioners_with_npi,
        npi_resolution_by_tier=count_tiers(resolutions),
    )
    await progress({"ohio_ppo_connect_resource_counts": proof["resource_counts"]})
