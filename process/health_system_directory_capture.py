# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read and retain every public provider page of one health system once per acquisition.

The contract argument is the source's contract module: its identity, page parser and failure codes.
"""

from __future__ import annotations

import asyncio
import gzip
import os
import re
import sqlite3
import ssl
import tempfile
from collections import Counter
from contextlib import asynccontextmanager, closing
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlsplit

import aiohttp

from process.delta_dental_directory_http import _retry_boundary
from process.delta_dental_directory_worker import FinderAdmission
from process.ext.source_http_proxy import SourceProxyError, SourceProxyUnavailable
from process.health_system_directory_normalization import normalize, parse_person_name
from process.medical_directory_npi_resolution import (
    compute_office_address_keys,
    load_reference_index_from_db,
    resolve_clinicians_from_reference_index,
)
from process.provider_roster_directory_normalization import _id
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_store import _directory

_USER_AGENT = "provider-directory-importer/1.0"
_MAX_PAGE_BYTES = 8 * 1024 * 1024
_MAX_ATTEMPTS = 4
_PROGRESS_INTERVAL = 100
# Samples of 300 pages from each source in 2026 had no page that stayed unreadable, at most 10% without
# an NPI or an office, and under 1% unusable offices.
_MIN_TOLERATED_PAGES = 5
_MIN_USED_PERCENT = 80
_MAX_UNUSABLE_OFFICE_PERCENT = 3


class CapturePlan(NamedTuple):
    """The artifact root and request pace shared with the destination admission guard."""

    root: Path
    requests_per_second: float = 1.0


class _RetryableFailure(SourceProxyError):
    """A request another route may complete."""


class _PageError(_RetryableFailure):
    """The publisher itself failed to serve this page."""


def load_plan(contract):
    """Use persistent per-source storage, because a retry continues from its retained pages."""
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    root = configured.resolve()
    contract.require(
        configured.is_absolute()
        and root != Path("/")
        and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
        "artifact_root_invalid",
    )
    return CapturePlan(_directory(root / contract.SOURCE_ID))


class _Requests:
    """Send one verified proxy request at a time and stop the source on any publisher refusal."""

    def __init__(self, contract, plan, binding, http, cancel_check):
        self._contract = contract
        self._binding = binding
        self._http = http
        self.admission = FinderAdmission(plan, cancel_check)
        self.count = 0

    def _reserve(self):
        self._contract.require(self.count < self._contract.MAX_PROVIDERS * 2, "request_budget_exhausted")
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
            raise SourceProxyError(f"{self._contract.PREFIX}_authenticated_proxy_required")
        return route

    def _require_answer(self, response, route):
        if response.status in {401, 403, 429, 503}:
            is_transient = response.status in {429, 503}
            boundary = _retry_boundary(response.headers.get("Retry-After")) if is_transient else None
            self.admission.record_hold(boundary, is_transient)
            self._binding.defer(route.proxy_id, boundary)
            raise SourceProxyUnavailable(self.admission.boundary)
        if response.status >= 500 or response.status in {408, 425}:
            raise _PageError(f"{self._contract.PREFIX}_http_{response.status}")

    async def _send(self, url, route):
        try:
            async with self._http.get(url, allow_redirects=False, **route.request_options) as response:
                self._require_answer(response, route)
                if response.status != 200:
                    return None
                body = bytearray()
                async for chunk in response.content.iter_chunked(256 * 1024):
                    body.extend(chunk)
                    self._contract.require(len(body) <= _MAX_PAGE_BYTES, "page_too_large")
                return bytes(body)
        except aiohttp.ClientError, TimeoutError:
            raise _RetryableFailure(f"{self._contract.PREFIX}_request_failed") from None

    async def fetch(self, url):
        """Return one page, or None when the publisher does not serve it. Failures move to another route first."""
        tried_ids = set()
        for attempt in range(1, _MAX_ATTEMPTS + 1):
            await self.admission.check_egress()
            route = self._select_route(url, tried_ids)
            await self.admission.admit(self._reserve)
            try:
                return await self._send(url, route)
            except _RetryableFailure as failure:
                if attempt == _MAX_ATTEMPTS:
                    if isinstance(failure, _PageError):
                        return None
                    raise
                tried_ids.add(route.proxy_id)
                await asyncio.sleep(2**attempt)


class ProviderPagesCapture:
    """The provider list of one acquisition with each raw page, so a parser fix can replay it."""

    def __init__(self, contract, connection):
        self._contract = contract
        self._connection = connection
        self.resources = ()
        with connection:
            connection.execute(
                "CREATE TABLE IF NOT EXISTS pages (slug TEXT PRIMARY KEY, is_read INTEGER NOT NULL DEFAULT 0, body BLOB)"
            )
            connection.execute(
                "CREATE TABLE IF NOT EXISTS npi_resolutions "
                "(slug TEXT NOT NULL, office TEXT NOT NULL, npi TEXT, tier TEXT NOT NULL, PRIMARY KEY (slug, office))"
            )

    def iter_resources(self):
        """Stream the resources built from the retained pages."""
        return iter(self.resources)

    def _page_total(self, condition):
        return self._connection.execute(f"SELECT count(*) FROM pages WHERE {condition}").fetchone()[0]

    def counts(self):
        """Report capture progress without provider data."""
        return {
            "pages_listed": self._page_total("true"),
            "pages_read": self._page_total("is_read"),
            "pages_unavailable": self._page_total("is_read AND body IS NULL"),
        }

    def require_available(self):
        """Stop early when the publisher answers with something other than provider pages."""
        counts = self.counts()
        is_tolerated = counts["pages_unavailable"] <= max(_MIN_TOLERATED_PAGES, counts["pages_read"] // 100)
        if not is_tolerated:
            # This can be an outage, so a retry asks for these pages again.
            with self._connection:
                self._connection.execute("UPDATE pages SET is_read = 0 WHERE body IS NULL")
        self._contract.require(is_tolerated, f"pages_unavailable:{counts['pages_unavailable']}")

    async def read_pages(self, requests, progress):
        """Read the provider list once, then every listed page that is still missing."""
        if not self._page_total("true"):
            slugs = self._contract.parse_sitemap(await requests.fetch(self._contract.SITEMAP_URL) or b"")
            with self._connection:
                self._connection.executemany("INSERT INTO pages (slug) VALUES (?)", ((slug,) for slug in slugs))
        pending = self._connection.execute("SELECT slug FROM pages WHERE NOT is_read ORDER BY slug").fetchall()
        for position, (slug,) in enumerate(pending, start=1):
            page = await requests.fetch(self._contract.provider_url(slug))
            body = gzip.compress(page, mtime=0) if page and self._contract.parse_profile(page) else None
            with self._connection:
                self._connection.execute("UPDATE pages SET is_read = 1, body = ? WHERE slug = ?", (body, slug))
            if body is None:
                self.require_available()
            if position % _PROGRESS_INTERVAL == 0:
                await progress({f"{self._contract.PREFIX}_{name}": count for name, count in self.counts().items()})

    async def profiles(self):
        """Parse the retained pages in a stable order, each with its page slug."""
        rows = self._connection.execute("SELECT slug, body FROM pages WHERE body IS NOT NULL ORDER BY slug").fetchall()
        pages = await asyncio.to_thread(
            lambda: [(slug, self._contract.parse_profile(gzip.decompress(body))) for slug, body in rows]
        )
        self._contract.require(all(profile for _slug, profile in pages), "retained_page_invalid")
        return pages

    async def npi_resolutions(self, entries, resolve):
        """Resolve once per acquisition, so a retry rebuilds exactly the same candidate."""
        rows = self._connection.execute("SELECT slug, office, npi, tier FROM npi_resolutions").fetchall()
        if not rows and entries:
            rows = await resolve()
            with self._connection:
                self._connection.executemany("INSERT INTO npi_resolutions VALUES (?, ?, ?, ?)", rows)
        expected_pairs = {(slug, office_id) for office_id, slug, *_entry in entries}
        self._contract.require(
            {(slug, office_id) for slug, office_id, *_row in rows} == expected_pairs, "retained_resolutions_changed"
        )
        return rows


@asynccontextmanager
async def _open_requests(contract, plan, binding, cancel_check, pause):
    async with aiohttp.ClientSession(
        cookie_jar=aiohttp.DummyCookieJar(),
        headers={"User-Agent": _USER_AGENT},
        timeout=aiohttp.ClientTimeout(total=60, sock_connect=15),
        trust_env=False,
    ) as http:
        requests = _Requests(contract, plan, binding, http, cancel_check)
        try:
            yield requests
        except Exception as error:
            if isinstance(error, SourceProxyUnavailable) and not requests.admission.held.is_set():
                await pause(error.retry_not_before, binding.cooldown_snapshot())
            await requests.admission.report_hold(binding, pause, access_error=f"{contract.PREFIX}_access_denied")
            raise
        finally:
            requests.admission.flush_rate()


@asynccontextmanager
async def acquire_directory(
    contract, plan, root_run_id, binding, *, cancel_check, progress, pause, require_retained=False
):
    """Hold the source lock while one acquisition reads its pages and its candidate is written."""
    contract.require(re.fullmatch(r"[A-Za-z0-9_-]{1,128}", root_run_id or ""), "acquisition_root_invalid")
    lock = PTG2ArtifactStore(plan.root).named_lock(contract.SOURCE_ID, "source-acquisition")
    contract.require(lock.try_acquire() is not None, "capture_active")
    try:
        path = plan.root / root_run_id / "pages.sqlite3"
        contract.require(path.is_file() or not require_retained, "retained_capture_required")
        _directory(path.parent)
        with closing(sqlite3.connect(path)) as connection:
            capture = ProviderPagesCapture(contract, connection)
            async with _open_requests(contract, plan, binding, cancel_check, pause) as requests:
                await capture.read_pages(requests, progress)
            yield (
                capture,
                {
                    "adapter_id": contract.ADAPTER_ID,
                    "source_id": contract.SOURCE_ID,
                    "coverage_mode": contract.COVERAGE_MODE,
                    "origin_requests": requests.count,
                    **capture.counts(),
                },
            )
    finally:
        lock.release()


def _resolver_input(pages):
    """Describe each office of every clinician whose page prints no usable NPI, for the shared NPPES resolver."""
    offices_by_id, entries = {}, []
    for slug, profile in pages:
        if profile.npi or not profile.name:
            continue
        name, _credentials = parse_person_name(profile.name)
        clinician_by_field = {
            "ProviderLastName": name.get("family", ""),
            "ProviderFirstName": " ".join(name.get("given", ())),
            "ProviderSex": profile.sex,
        }
        for office in profile.offices:
            office_id = _id("office", *office)
            fields = ("Address1", "Address2", "City", "State", "Zip", "ContactPhone")
            values = (office.street, office.suite, office.city, office.state, office.zip_code, office.phone)
            offices_by_id[office_id] = dict(zip(fields, values, strict=True))
            entries.append((office_id, slug, office.state, clinician_by_field))
    return offices_by_id, tuple(entries)


async def prepare_capture(contract, directory, capture, proof, *, progress, cancel_check):
    """Build the resources of this edition, or stop when the pages no longer hold what they used to."""
    await cancel_check()
    pages = await capture.profiles()
    offices_by_id, entries = _resolver_input(pages)

    async def resolve():
        """Match each office of these clinicians against NPPES and the served address table."""
        address_keys = compute_office_address_keys(offices_by_id)
        index = await load_reference_index_from_db(directory, offices_by_id, entries, address_keys, cancel_check)
        await cancel_check()
        resolutions = resolve_clinicians_from_reference_index(offices_by_id, entries, address_keys, index)
        return [(slug, office_id, npi, tier) for office_id, slug, npi, tier in resolutions]

    resolutions = await capture.npi_resolutions(entries, resolve)
    npis_by_slug = {}
    for slug, _office_id, npi, _tier in resolutions:
        npis_by_slug.setdefault(slug, set()).update(filter(None, [npi]))
    # Offices without evidence do not contradict a match; two different NPIs for one clinician do.
    npi_by_slug = {slug: min(npis) for slug, npis in npis_by_slug.items() if len(npis) == 1}
    listed_npis = {profile.npi for _slug, profile in pages if profile.npi}
    profiles = [profile._replace(npi=npi_by_slug.get(slug, profile.npi)) for slug, profile in pages]
    capture.resources, facts_by_name = normalize(contract, profiles)
    facts_by_name["profiles_npi_resolved"] = len(npi_by_slug)
    facts_by_name["npi_resolved_already_listed"] = sum(npi in listed_npis for npi in npi_by_slug.values())
    facts_by_name["npi_resolution_by_tier"] = dict(sorted(Counter(resolution[3] for resolution in resolutions).items()))
    contract.require(facts_by_name["profiles_used"] * 100 >= len(profiles) * _MIN_USED_PERCENT, "profiles_incomplete")
    contract.require(
        facts_by_name["unusable_offices"] * 100 <= facts_by_name["offices_listed"] * _MAX_UNUSABLE_OFFICE_PERCENT,
        "offices_incomplete",
    )
    proof.update(facts_by_name)
    await progress({f"{contract.PREFIX}_{name}": fact for name, fact in facts_by_name.items()})
