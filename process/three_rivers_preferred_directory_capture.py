# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Capture the complete Three Rivers Preferred finder and prove it with two reconciled sweeps."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import os
import re
import tempfile
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import aiohttp

from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.three_rivers_preferred_directory_contract import (
    ADAPTER_ID,
    COVERAGE_MODE,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    ORG_NAME,
    OWNER_ID,
    PAGE_SIZE,
    PREFIX,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    Listing,
    ThreeRiversPreferredDirectoryError,
    parse_form,
    parse_listings,
    require,
    search_url,
    split_city_line,
)
from process.three_rivers_preferred_directory_normalization import directory_rows, normalize, resolve_npis
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import retry_delay, strict_json
from process.vsp_directory_store import _atomic, _directory

MAX_REQUESTS = 2000
_CONCURRENCY = 4
_REQUEST_INTERVAL_SECONDS = 0.4
_MAX_ATTEMPTS = 6
_MAX_DENIALS = 3
_MAX_PAGE_BYTES = 4 * 1024 * 1024
_PROGRESS_INTERVAL = 100
_TRANSIENT_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})

__all__ = (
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
)


@dataclass
class ThreeRiversPreferredCapture:
    """Retained listings, then the normalized resources built from them."""

    snapshot: dict
    evidence_path: Path
    resources: list = field(default_factory=list)

    def iter_resources(self):
        """Return the normalized resources in their fixed write order."""
        return iter(self.resources)


def load_plan():
    """Return the persistent artifact folder that holds captures for replay."""
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    root = configured.resolve()
    require(
        configured.is_absolute()
        and root != Path("/")
        and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
        "artifact_root_invalid",
    )
    return _directory(root / SOURCE_ID)


def _boundary(seconds):
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat()


class _Finder:
    """Read finder pages over the source proxy routes at one paced rate for the whole origin."""

    def __init__(self, session, binding, *, pause, progress, cancel_check):
        self.session, self.binding = session, binding
        self.pause, self.progress, self.cancel_check = pause, progress, cancel_check
        self.requests = self.denials = 0
        self._slots = asyncio.Semaphore(_CONCURRENCY)
        self._pacer = asyncio.Lock()
        self._not_before = 0.0

    async def _take_turn(self):
        async with self._pacer:
            await self.cancel_check()
            loop = asyncio.get_running_loop()
            while (wait := self._not_before - loop.time()) > 0:
                await asyncio.sleep(min(wait, 15.0))
                await self.cancel_check()
            self._not_before = loop.time() + _REQUEST_INTERVAL_SECONDS

    async def _hold_origin(self, boundary):
        """Stop every request until the given time and record why the run is waiting."""
        delay = (datetime.fromisoformat(boundary) - datetime.now(UTC)).total_seconds()
        self._not_before = max(self._not_before, asyncio.get_running_loop().time() + delay)
        await self.pause(boundary, self.binding.cooldown_snapshot())

    async def _exchange(self, url, selection):
        async with self.session.get(url, allow_redirects=False, **selection.request_options) as response:
            if response.status != 200:
                return response.status, response.headers.get("Retry-After")
            body = bytearray()
            async for chunk in response.content.iter_chunked(65536):
                body.extend(chunk)
                require(len(body) <= _MAX_PAGE_BYTES, "page_too_large")
            return 200, body.decode("utf-8")

    async def _defer(self, selection, status, retry_after):
        """Delay the whole origin when the publisher asks for it, otherwise only the failed route."""
        delay = 15.0
        if status in {429, 503}:
            delay = retry_delay(retry_after)
            await self._hold_origin(_boundary(delay))
        elif status in {401, 403}:
            self.denials += 1
            require(self.denials < _MAX_DENIALS, "access_denied")
            delay = 900.0
        else:
            require(status is None or status in _TRANSIENT_STATUSES, "response_status_invalid")
        self.binding.defer(selection.proxy_id, _boundary(delay))

    async def get(self, url):
        """Return one page, rotating routes on transport failures and honoring publisher delays."""
        cursor = hashlib.sha256(url.encode("utf-8")).hexdigest()[:32]
        async with self._slots:
            attempt = 0
            while attempt < _MAX_ATTEMPTS:
                await self._take_turn()
                try:
                    selection = self.binding.select(url, f"{cursor}:{attempt}")
                except SourceProxyUnavailable as unavailable:
                    if unavailable.retry_not_before is None:
                        raise
                    await self._hold_origin(unavailable.retry_not_before)
                    continue
                attempt += 1
                require(selection.request_options.get("proxy"), "proxy_required")
                self.requests += 1
                require(self.requests <= MAX_REQUESTS, "request_budget_exceeded")
                try:
                    status, content = await self._exchange(url, selection)
                except aiohttp.ClientError, TimeoutError:
                    status, content = None, None
                if status == 200:
                    if self.requests % _PROGRESS_INTERVAL == 0:
                        await self.progress({"phase": f"{PREFIX}_capture", "requests": self.requests})
                    return content
                await self._defer(selection, status, content)
        raise ThreeRiversPreferredDirectoryError(f"{PREFIX}_retry_exhausted")


async def _gather(coroutines):
    """Run bounded work together and surface the first failure itself."""
    try:
        async with asyncio.TaskGroup() as group:
            tasks = [group.create_task(coroutine) for coroutine in coroutines]
    except ExceptionGroup as failures:
        raise failures.exceptions[0] from None
    return [task.result() for task in tasks]


async def _read_listing(finder, specialties, city):
    """Read every page of one listing and match its rows to the declared total."""

    async def read_page(page):
        """Read one page as its declared total and rows."""
        return parse_listings(await finder.get(search_url(city, page)), specialties)

    total, listings = await read_page(1)
    require(total <= MAX_REQUESTS * PAGE_SIZE, "request_budget_exceeded")
    pages = await _gather(read_page(page) for page in range(2, -(-total // PAGE_SIZE) + 1))
    require(all(page_total == total for page_total, _rows in pages), "listing_changed")
    listings += [listing for _total, rows in pages for listing in rows]
    require(len(listings) == total, "listing_incomplete")
    return listings


def _reconciled(full_sweep, city_sweep, cities):
    """Require both sweeps to hold the same rows; only rows outside the city options may differ."""
    complete, by_city = set(full_sweep), set(city_sweep)
    options = {city.casefold() for city in cities}

    def is_city_option(listing):
        """Tell whether the city sweep was able to ask for this row."""
        place = split_city_line(listing.city_line)
        return place is not None and f"{place[1]} - {place[0]}".casefold() in options

    outside = complete - by_city
    require(complete and by_city <= complete and not any(map(is_city_option, outside)), "sweeps_differ")
    return sorted(complete), len(outside)


async def capture_listings(finder):
    """Sweep the whole network twice, unfiltered and by city, within one publisher release."""
    form = parse_form(await finder.get(search_url()))
    full_sweep = await _read_listing(finder, form.specialties, "")
    city_listings = await _gather(_read_listing(finder, form.specialties, city) for city in form.cities)
    city_sweep_rows = [listing for listings in city_listings for listing in listings]
    listings, outside_count = _reconciled(full_sweep, city_sweep_rows, form.cities)
    require(parse_form(await finder.get(search_url())) == form, "release_changed")
    return {
        "captured_at": datetime.now(UTC).isoformat(),
        "release": form.release,
        "notice": form.notice,
        "declared_rows": len(full_sweep),
        "city_options": len(form.cities),
        "city_sweep_rows": len(city_sweep_rows),
        "rows_outside_city_options": outside_count,
        "origin_requests": finder.requests,
        "listings": listings,
    }


def _write(path, payload):
    document_by_field = {
        "sha256": hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest(),
        "payload": payload,
    }
    _atomic(path, gzip.compress(canonical_json(document_by_field).encode("utf-8"), mtime=0), immutable=True)


def _read(path):
    document = strict_json(gzip.decompress(path.read_bytes()))
    digest = hashlib.sha256(canonical_json(document["payload"]).encode("utf-8")).hexdigest()
    require(document["sha256"] == digest, "retained_evidence_invalid")
    return document["payload"]


async def _download(binding, *, pause, progress, cancel_check):
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=60),
        headers={"Accept": "text/html", "User-Agent": "ProviderDirectoryImporter/1.0"},
        cookie_jar=aiohttp.DummyCookieJar(),
    ) as session:
        finder = _Finder(session, binding, pause=pause, progress=progress, cancel_check=cancel_check)
        return await capture_listings(finder)


@asynccontextmanager
async def acquire_directory(root, root_run_id, binding, *, cancel_check, progress, pause, require_retained=False):
    """Capture once per acquisition and replay the retained listings on a retry."""
    require(re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id or ""), "acquisition_root_invalid")
    if binding is None:
        raise SourceProxyError(f"{PREFIX}_authenticated_proxy_required")
    lock = PTG2ArtifactStore(root).named_lock(SOURCE_ID, "source-acquisition")
    require(lock.try_acquire(blocking=False), "capture_active")
    try:
        path = root / root_run_id / "listings.json.gz"
        is_retained = path.is_file()
        if not is_retained:
            require(not require_retained, "retained_capture_required")
            _write(path, await _download(binding, pause=pause, progress=progress, cancel_check=cancel_check))
        snapshot = _read(path)
        proof_by_field = {
            "adapter_id": ADAPTER_ID,
            "coverage_mode": COVERAGE_MODE,
            "normalized_output_only": True,
            "retained_raw_reused": is_retained,
            "unique_rows": len(snapshot["listings"]),
            **{key: fact for key, fact in snapshot.items() if key != "listings"},
        }
        yield ThreeRiversPreferredCapture(snapshot, path.with_name("identities.json.gz")), proof_by_field
    finally:
        lock.release()


async def prepare_capture(directory, capture, proof, *, progress, cancel_check):
    """Resolve clinician identities once, then normalize the retained listings."""
    rows = directory_rows(Listing(*listing) for listing in capture.snapshot["listings"])
    if not capture.evidence_path.is_file():
        _write(capture.evidence_path, await resolve_npis(directory, rows, cancel_check))
    capture.resources, facts = normalize(rows, _read(capture.evidence_path))
    unusable_count = len(capture.snapshot["listings"]) - len(rows)
    require(unusable_count * 100 <= len(rows), "addresses_incomplete")
    require(facts["resource_counts"].keys() == set(RESOURCE_TYPES), "resource_families_incomplete")
    proof.update(facts, rows_without_address=unusable_count)
    await progress({"phase": f"{PREFIX}_normalized", **facts})
