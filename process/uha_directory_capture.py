# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Capture University Health Alliance's Hawaii directory and match NPIs against its contracted list."""

import asyncio
import hashlib
import io
import json
import os
import re
import sqlite3
import tempfile
import zipfile
from collections import Counter
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime, timedelta
from itertools import batched
from pathlib import Path
from urllib.parse import urlencode

import aiohttp
import ijson

from process.apn_namci_directory_npi_resolution import (
    compute_office_address_keys,
    load_medical_reference_index_from_db,
    resolve_medical_clinicians_from_index,
)
from process.ext.source_http_proxy import SourceProxyUnavailable
from process.provider_directory_generic_source_policy import source_transaction as candidate_write_scope
from process.provider_directory_projection_fhir_values import is_valid_npi
from process.ptg_parts.artifacts import PTG2ArtifactStore
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import retry_delay, strict_json
from process.vsp_directory_store import _directory

SOURCE_ID = "university-health-alliance-directory"
ENTRY_ID = "university-health-alliance-provider-directory"
ORG_NAME = "University Health Alliance"
ADAPTER_ID = "university-health-alliance-directory-json-v1"
TRANSPORT = "university_health_alliance_directory_json"
ENDPOINT_SCOPE = "https://app.uhahealth.com"
URN = "university-health-alliance"
PREFIX = "uha_directory"
COVERAGE_MODE = "publisher_island_directory"
RESOURCE_TYPES = ("Location", "Organization", "OrganizationAffiliation", "Practitioner", "PractitionerRole")
NETWORK_NAME = "UHA Participating Providers"

__all__ = (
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
    "acquire_directory",
    "candidate_write_scope",
    "load_search_plan",
    "prepare_capture",
)

_ISLANDS = ("OAHU", "HAWAII", "MAUI", "KAUAI", "MOLOKAI", "LANAI")
_PAGE_SIZE = 50
_CONCURRENCY = 4
_ATTEMPTS = 8
_MAX_SWEEPS = 3
_MAX_REPEATED_NAMES = 100
_MAX_RESTARTS = 2
_MAX_JSON_BYTES = 4 * 1024 * 1024
_MAX_ARCHIVE_BYTES = 32 * 1024 * 1024
_MAX_MEMBER_BYTES = 256 * 1024 * 1024
# The publisher lists about 11,000 contracted NPIs. A short list would silently reject good matches.
_MIN_CONTRACTED_NPIS = 5_000
# Each accepted tier measured at least 99.5% precision on Hawaii clinicians with known NPIs.
_OFFICE_TIERS = frozenset({"tier_1a_address_key", "tier_1a_compound_last", "tier_1b_premise_key", "tier_2a_phone"})
# These tiers meet that precision only for NPIs on the publisher's contracted list.
_CONTRACTED_TIERS = frozenset({"tier_2b_zip5", "tier_3_state_unique"})

_INDEX_URL = re.compile(r"https?://app\.uhahealth\.com(/mrf/\d{4}-\d{2}-\d{2}_uha_index\.json)")
_RATES_URL = re.compile(r"https://app\.uhahealth\.com/mrf/\d{4}-\d{2}-\d{2}_uha_in-network-rates_[a-z0-9_]+\.zip")
_PROVIDER_ID = re.compile(r"[A-Z0-9_-]{4,40}")
_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
_PROVIDER_ID_SYSTEM = "urn:university-health-alliance:provider-id"
_PAYER_ID = "uha-payer"
_NETWORK_ID = "uha-participating-providers"


class _SnapshotChanged(ValueError):
    """The publisher replaced its daily snapshot between two captured pages."""


def require(condition, reason):
    """Reject invalid source data with a stable error that omits its contents."""
    if not condition:
        raise ValueError(f"{PREFIX}_{reason}")


def load_search_plan():
    """Return this source's private directory on the durable artifact volume."""
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    root = configured.resolve()
    require(
        configured.is_absolute()
        and root != Path("/")
        and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
        "artifact_root_invalid",
    )
    return _directory(root / SOURCE_ID)


class _Client:
    """Send paced requests to the one publisher origin through the source's proxy pool."""

    def __init__(self, session, binding, *, pause, cancel_check):
        self.session = session
        self.binding = binding
        self.pause = pause
        self.cancel_check = cancel_check
        self.requests = 0

    async def _wait(self, seconds):
        while seconds > 0:
            await self.cancel_check()
            await asyncio.sleep(min(15.0, seconds))
            seconds -= 15.0

    async def _route(self, url, attempt, excluded_ids):
        cursor_key = f"{hashlib.sha256(url.encode()).hexdigest()}:{attempt}"
        while True:
            try:
                return self.binding.select(url, cursor_key, exclude_ids=frozenset(excluded_ids))
            except SourceProxyUnavailable as error:
                boundary = error.retry_not_before or _boundary(60)
                await self.pause(boundary, self.binding.cooldown_snapshot())
                excluded_ids.clear()
                remaining = (datetime.fromisoformat(boundary) - datetime.now(UTC)).total_seconds()
                await self._wait(min(300.0, max(5.0, remaining)))

    async def get(self, url, *, limit, status=200):
        """Return one bounded response body and redirect target, with a new route for each retry."""
        excluded_ids = set()
        for attempt in range(_ATTEMPTS):
            await self.cancel_check()
            route = await self._route(url, attempt, excluded_ids)
            self.requests += 1
            try:
                async with self.session.get(url, allow_redirects=False, **route.request_options) as response:
                    if response.status == status:
                        return await _bounded(response.content, limit), response.headers.get("Location")
                    received, retry_after = response.status, response.headers.get("Retry-After")
            except aiohttp.ClientError, TimeoutError:
                received, retry_after = 0, None
            excluded_ids.add(route.proxy_id)
            if received in {401, 403, 429}:
                delay = retry_delay(retry_after)
                self.binding.defer(route.proxy_id, _boundary(delay))
                await self.pause(_boundary(delay), self.binding.cooldown_snapshot())
                await self._wait(min(delay, 15.0))
            else:
                require(received == 0 or received in {408, 425} or received >= 500, "response_status_invalid")
                await self._wait(min(30.0, 2.0**attempt))
        raise ValueError(f"{PREFIX}_retry_exhausted")


def _boundary(seconds):
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


async def _bounded(stream, limit):
    chunks, size = [], 0
    async for chunk in stream.iter_chunked(65536):
        size += len(chunk)
        require(size <= limit, "response_too_large")
        chunks.append(chunk)
    return b"".join(chunks)


async def _fetch_all(coroutines):
    """Finish one small batch, and cancel its other requests when one fails."""
    tasks = [asyncio.ensure_future(coroutine) for coroutine in coroutines]
    try:
        return await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def _text(value):
    return " ".join(value.replace("\0", " ").split()) if isinstance(value, str) else ""


def _labels(value):
    return sorted({label for part in _text(value).split("::") if (label := part.strip())})


def _provider_row(raw, island):
    """Keep the published provider-location fields that the import uses."""
    require(isinstance(raw, dict) and _text(raw.get("island")) == island, "provider_island_changed")
    row_by_field = {
        field: _text(raw.get(published_name))
        for field, published_name in (
            ("id", "provid"),
            ("credential", "profdesig"),
            ("name", "provfullname"),
            ("family", "lastname"),
            ("given", "firstname"),
            ("line1", "address1"),
            ("line2", "address2"),
            ("city", "phycity"),
            ("state", "phystate"),
            ("postal_code", "zip"),
            ("phone", "phone"),
            ("sex", "sex"),
        )
    }
    require(
        _PROVIDER_ID.fullmatch(row_by_field["id"])
        and row_by_field["name"]
        and (row_by_field["family"] or not row_by_field["given"]),
        "provider_identity_invalid",
    )
    return {
        **row_by_field,
        "accepting": _text(raw.get("accept")) == "Y",
        "primary_care": _text(raw.get("pcp")) == "Y",
        "specialties": _labels(raw.get("specs")),
        "languages": _labels(raw.get("languages")),
    }


def _directory_page(raw, island, number):
    """Return a page's declared total, snapshot date and rows, refusing the publisher's page-1 fallback."""
    body = strict_json(raw)
    paging, entries = (body.get("pagination"), body.get("providers")) if isinstance(body, dict) else (None, None)
    require(isinstance(paging, dict) and isinstance(entries, list), "page_invalid")
    total = paging.get("results")
    require(
        type(total) is int
        and total > 0
        and paging.get("limit") == _PAGE_SIZE
        and paging.get("pageCount") == -(-total // _PAGE_SIZE)
        and str(paging.get("currPage")) == str(number),
        "page_invalid",
    )
    require(len(entries) == min(_PAGE_SIZE, total - _PAGE_SIZE * (number - 1)), "page_rows_missing")
    rows = [_provider_row(entry, island) for entry in entries]
    return total, max(_text(entry.get("datestamp")) for entry in entries), rows


def _rates_files(raw):
    """Return the group plans and the distinct in-network files that the publisher's index lists."""
    index = strict_json(raw)
    structures = index.get("reporting_structure") if isinstance(index, dict) else None
    require(isinstance(structures, list) and structures, "rates_index_invalid")
    urls, plans = set(), set()
    for structure in structures:
        files = structure.get("in_network_files")
        require(isinstance(files, list) and files, "rates_index_invalid")
        urls.update(entry.get("location") for entry in files)
        plans.update(plan.get("plan_id") for plan in structure.get("reporting_plans") or ())
    require(all(isinstance(url, str) and _RATES_URL.fullmatch(url) for url in urls), "rates_url_invalid")
    require(all(isinstance(plan, str) and plan for plan in plans), "rates_index_invalid")
    return sorted(plans), sorted(urls)


def _contracted_npis(raw):
    """Read the contracted NPIs from one rates archive, and refuse any network other than the known one."""
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        members = archive.infolist()
        require(len(members) == 1 and members[0].file_size <= _MAX_MEMBER_BYTES, "rates_archive_invalid")
        npis = set()
        with archive.open(members[0]) as stream:
            for reference in ijson.items(stream, "provider_references.item"):
                groups = reference.get("provider_groups")
                require(reference.get("network_name") == [NETWORK_NAME], "network_scope_changed")
                require(isinstance(groups, list), "rates_provider_group_invalid")
                npis.update(str(npi) for group in groups for npi in group["npi"])
    return {npi for npi in npis if is_valid_npi(npi)}


class Capture:
    """Keep fetched pages, contracted NPIs, matches and projected resources in one private file."""

    def __init__(self, database):
        self.db = database
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS page (
                island TEXT, family TEXT, number INTEGER, total INTEGER NOT NULL, snapshot TEXT NOT NULL,
                PRIMARY KEY (island, family, number)
            );
            CREATE TABLE IF NOT EXISTS provider (
                island TEXT, family TEXT, number INTEGER, id TEXT, payload TEXT NOT NULL,
                PRIMARY KEY (island, family, number, id)
            );
            CREATE TABLE IF NOT EXISTS rates_file (url TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS contracted (npi TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS resource (
                family TEXT, id TEXT, payload TEXT NOT NULL, PRIMARY KEY (family, id)
            );
        """)

    def get(self, key):
        """Return one retained JSON value, or None before its step completes."""
        found = self.db.execute("SELECT value FROM metadata WHERE key = ?", (key,)).fetchone()
        return json.loads(found[0]) if found else None

    def put(self, key, value):
        """Retain one JSON value inside the caller's transaction."""
        self.db.execute("INSERT OR REPLACE INTO metadata VALUES (?, ?)", (key, canonical_json(value)))

    def add_page(self, island, family, number, page):
        """Retain one page, unless it belongs to a later publisher snapshot than the others."""
        total, snapshot, rows = page
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO page VALUES (?, ?, ?, ?, ?)", (island, family, number, total, snapshot)
            )
            changed = self.db.execute(
                """SELECT (SELECT count(DISTINCT total) FROM page WHERE island = ? AND family = ?) > 1
                       OR (SELECT count(DISTINCT snapshot) FROM page WHERE snapshot != '') > 1""",
                (island, family),
            ).fetchone()[0]
            if changed:
                raise _SnapshotChanged(f"{PREFIX}_snapshot_changed")
            self.db.executemany(
                "INSERT OR REPLACE INTO provider VALUES (?, ?, ?, ?, ?)",
                ((island, family, number, row["id"], canonical_json(row)) for row in rows),
            )

    def count(self, island):
        """Count an island's distinct provider locations."""
        return self.db.execute("SELECT count(DISTINCT id) FROM provider WHERE island = ?", (island,)).fetchone()[0]

    def repeated_names(self, island):
        """Return the family names of provider locations that the publisher showed on more than one page."""
        repeated = self.db.execute(
            "SELECT min(payload) FROM provider WHERE island = ? AND family = '' GROUP BY id HAVING count(*) > 1",
            (island,),
        )
        return sorted({json.loads(payload)["family"] for (payload,) in repeated} - {""})

    def rows(self):
        """Return each published provider location once, in stable order."""
        return [
            json.loads(raw) for (raw,) in self.db.execute("SELECT min(payload) FROM provider GROUP BY id ORDER BY id")
        ]

    def contracted(self):
        """Return every NPI on the publisher's contracted list."""
        return {npi for (npi,) in self.db.execute("SELECT npi FROM contracted")}

    def iter_resources(self):
        """Stream projected resources in stable family and identifier order."""
        for (payload,) in self.db.execute("SELECT payload FROM resource ORDER BY family, id"):
            yield json.loads(payload)


async def _capture_listing(capture, client, island, family, progress):
    """Fetch every page of one island, or of one family name on it, and return the publisher's total."""
    query = {"island[]": island} | ({"lastname": family} if family else {})

    async def fetch(number):
        """Fetch and validate one page of this listing."""
        url = f"{ENDPOINT_SCOPE}/ProviderSearch.php?{urlencode(query | {'page': number})}"
        raw, _ = await client.get(url, limit=_MAX_JSON_BYTES)
        return number, _directory_page(raw, island, number)

    number, first = await fetch(1)
    capture.add_page(island, family, number, first)
    total = first[0]
    fetched_numbers = {
        number
        for (number,) in capture.db.execute("SELECT number FROM page WHERE island = ? AND family = ?", (island, family))
    }
    pending_numbers = [number for number in range(1, -(-total // _PAGE_SIZE) + 1) if number not in fetched_numbers]
    for numbers in batched(pending_numbers, _CONCURRENCY):
        for number, page in await _fetch_all(fetch(number) for number in numbers):
            capture.add_page(island, family, number, page)
        await progress({"phase": "directory_pages", "island": island, "page": numbers[-1], "rows": total})
    return total


async def _capture_island(capture, client, island, progress):
    """Fetch one island until its distinct rows equal the publisher's total."""
    if capture.get(f"island:{island}"):
        return
    for _ in range(_MAX_SWEEPS):
        total = await _capture_listing(capture, client, island, "", progress)
        if capture.count(island) != total:
            # Rows with equal names change order between pages: one is shown twice and another is never shown.
            # A search for the repeated name returns the complete group.
            names = capture.repeated_names(island)
            require(len(names) <= _MAX_REPEATED_NAMES, "island_incomplete")
            for family in names:
                await _capture_listing(capture, client, island, family, progress)
        with capture.db:
            if capture.count(island) == total:
                capture.put(f"island:{island}", total)
                return
            capture.db.execute("DELETE FROM page WHERE island = ?", (island,))
            capture.db.execute("DELETE FROM provider WHERE island = ?", (island,))
    raise ValueError(f"{PREFIX}_island_incomplete")


async def _capture_directory(capture, client, progress):
    """Fetch all islands from one daily snapshot, and start again when the publisher replaces it."""
    for attempt in range(_MAX_RESTARTS + 1):
        try:
            for island in _ISLANDS:
                await _capture_island(capture, client, island, progress)
            return
        except _SnapshotChanged:
            with capture.db:
                capture.db.execute("DELETE FROM page")
                capture.db.execute("DELETE FROM provider")
                capture.db.execute("DELETE FROM metadata WHERE key LIKE 'island:%'")
            if attempt == _MAX_RESTARTS:
                raise


async def _capture_contracted(capture, client, progress):
    """Retain the contracted NPIs from every in-network file in the publisher's current index."""
    if capture.get("rates"):
        return
    _, location = await client.get(f"{ENDPOINT_SCOPE}/mrf/", limit=_MAX_JSON_BYTES, status=302)
    matched = _INDEX_URL.fullmatch(location or "")
    require(matched, "rates_index_url_invalid")
    index_raw, _ = await client.get(ENDPOINT_SCOPE + matched[1], limit=_MAX_JSON_BYTES)
    plans, urls = _rates_files(index_raw)
    fetched_urls = {url for (url,) in capture.db.execute("SELECT url FROM rates_file")}
    for batch in batched([url for url in urls if url not in fetched_urls], _CONCURRENCY):
        archives = await _fetch_all(client.get(url, limit=_MAX_ARCHIVE_BYTES) for url in batch)
        for url, (raw, _) in zip(batch, archives, strict=True):
            npis = await asyncio.to_thread(_contracted_npis, raw)
            with capture.db:
                capture.db.executemany("INSERT OR IGNORE INTO contracted VALUES (?)", ((npi,) for npi in npis))
                capture.db.execute("INSERT INTO rates_file VALUES (?)", (url,))
        await progress({"phase": "contracted_npis", "files": len(urls)})
    contracted_count = capture.db.execute("SELECT count(*) FROM contracted").fetchone()[0]
    require(contracted_count >= _MIN_CONTRACTED_NPIS, "contracted_list_short")
    with capture.db:
        capture.put(
            "rates",
            {"index": matched[1], "files": len(urls), "plan_ids": plans, "contracted_npis": contracted_count},
        )


@asynccontextmanager
async def acquire_directory(root, root_run_id, binding, *, cancel_check, progress, pause, require_retained=False):
    """Open or finish this run's capture without holding a PostgreSQL lock."""
    require(re.fullmatch(r"[A-Za-z0-9_-]{1,128}", str(root_run_id)), "capture_root_invalid")
    lock = PTG2ArtifactStore(root).named_lock(SOURCE_ID, "source-acquisition")
    require(lock.try_acquire() is not None, "capture_active")
    try:
        path = _directory(root / root_run_id) / "capture.sqlite3"
        require(path.is_file() or not require_retained, "retained_capture_required")
        with closing(sqlite3.connect(path)) as database:
            capture = Capture(database)
            timeout = aiohttp.ClientTimeout(total=180, sock_connect=25, sock_read=60)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                client = _Client(session, binding, pause=pause, cancel_check=cancel_check)
                await _capture_contracted(capture, client, progress)
                await _capture_directory(capture, client, progress)
            yield (
                capture,
                {
                    "adapter_id": ADAPTER_ID,
                    "normalized_output_only": True,
                    "rates": capture.get("rates"),
                    "rows_by_island": {island: capture.get(f"island:{island}") for island in _ISLANDS},
                    "origin_requests": client.requests,
                },
            )
    finally:
        lock.release()


async def _match_npis(directory, provider_rows, contracted, cancel_check):
    """Match clinicians to NPIs, keeping only tiers whose measured precision passes the gate."""
    offices_by_id, entries = {}, []
    for provider_row in provider_rows:
        if not provider_row["given"]:
            continue
        offices_by_id[provider_row["id"]] = {
            "Address1": provider_row["line1"],
            "Address2": provider_row["line2"],
            "City": provider_row["city"],
            "State": provider_row["state"],
            "Zip": provider_row["postal_code"],
            "ContactPhone": provider_row["phone"],
        }
        clinician_by_field = {
            "ProviderLastName": provider_row["family"],
            "ProviderFirstName": provider_row["given"],
            "ProviderSex": provider_row["sex"],
        }
        entries.append((provider_row["id"], provider_row["id"], provider_row["state"], clinician_by_field))
    keys_by_office = compute_office_address_keys(offices_by_id)
    index = await load_medical_reference_index_from_db(
        directory, offices_by_id, tuple(entries), keys_by_office, cancel_check
    )
    npi_by_id, tiers = {}, Counter()
    matches = await asyncio.to_thread(
        resolve_medical_clinicians_from_index, offices_by_id, tuple(entries), keys_by_office, index
    )
    for _, provider_id, npi, tier in matches:
        is_accepted = tier in _OFFICE_TIERS or (tier in _CONTRACTED_TIERS and npi in contracted)
        if npi and is_accepted:
            npi_by_id[provider_id] = npi
        tiers[tier if is_accepted or not npi else f"rejected_{tier}"] += 1
    # An unreadable NPI reference matches nobody and must not publish a directory without NPIs.
    require(len(npi_by_id) * 2 > len(entries), "npi_match_share_low")
    return npi_by_id, {"clinician_rows": len(entries), "matched_rows": len(npi_by_id), "tiers": dict(tiers)}


def _resource(family, resource_id, *, profile=None, **fields):
    return {
        "resourceType": family,
        "id": resource_id,
        "meta": {"profile": [f"{_PLAN_NET}StructureDefinition/plannet-{profile or family}"]},
        **{name: value for name, value in fields.items() if value not in (None, "", [], {})},
    }


def _ref(family, identifier):
    return {"reference": f"{family}/{identifier}"}


def _organization(resource_id, name, kind, **fields):
    return _resource(
        "Organization",
        resource_id,
        profile="Network" if kind == "ntwk" else None,
        active=True,
        name=name,
        type=[{"coding": [{"system": f"{_PLAN_NET}CodeSystem/OrgTypeCS", "code": kind}]}],
        **fields,
    )


def _location(row):
    address_by_field = {
        "line": [line for line in (row["line1"], row["line2"]) if line],
        "city": row["city"],
        "state": row["state"],
        "postalCode": row["postal_code"],
    }
    digest = hashlib.sha256(canonical_json([address_by_field, row["phone"]]).encode()).hexdigest()[:40]
    return _resource(
        "Location",
        f"uha-site-{digest}",
        status="active",
        address={name: value for name, value in address_by_field.items() if value},
        telecom=_telecom(row),
    )


def _telecom(row):
    return [{"system": "phone", "value": row["phone"]}] if row["phone"] else []


def _practitioner_role(row, practitioner_id, location_id):
    network = _ref("Organization", _NETWORK_ID)
    extensions = [{"url": f"{_PLAN_NET}StructureDefinition/network-reference", "valueReference": network}]
    if row["accepting"]:
        coding_by_field = {"system": f"{_PLAN_NET}CodeSystem/AcceptingPatientsCS", "code": "newpt"}
        extensions.append(
            {
                "url": f"{_PLAN_NET}StructureDefinition/newpatients",
                "extension": [
                    {"url": "acceptingPatients", "valueCodeableConcept": {"coding": [coding_by_field]}},
                    {"url": "fromNetwork", "valueReference": network},
                ],
            }
        )
    return _resource(
        "PractitionerRole",
        f"uha-role-{row['id'].lower()}",
        active=True,
        practitioner=_ref("Practitioner", practitioner_id),
        location=[_ref("Location", location_id)],
        extension=extensions,
        code=[{"text": "Primary Care Provider"}] if row["primary_care"] else [],
        specialty=[{"text": specialty} for specialty in row["specialties"]],
        telecom=_telecom(row),
    )


def _practitioner(resource_id, rows, npi):
    first = rows[0]
    identifiers = [{"system": _NPI_SYSTEM, "value": npi}] if npi else []
    identifiers += [{"system": _PROVIDER_ID_SYSTEM, "value": row["id"]} for row in rows]
    return _resource(
        "Practitioner",
        resource_id,
        active=True,
        identifier=identifiers,
        name=[{"family": first["family"], "given": first["given"].split()}],
        gender=next((gender for row in rows if (gender := {"M": "male", "F": "female"}.get(row["sex"]))), None),
        qualification=[{"code": {"text": text}} for text in sorted({row["credential"] for row in rows} - {""})],
        communication=[{"text": text} for text in sorted({text for row in rows for text in row["languages"]})],
    )


def _facility(row, location):
    facility_id = f"uha-facility-{row['id'].lower()}"
    yield _organization(
        facility_id,
        row["name"],
        "fac",
        identifier=[{"system": _PROVIDER_ID_SYSTEM, "value": row["id"]}],
        address=[address] if (address := location.get("address")) else [],
        telecom=_telecom(row),
    )
    yield _resource(
        "OrganizationAffiliation",
        f"uha-affiliation-{row['id'].lower()}",
        active=True,
        participatingOrganization=_ref("Organization", facility_id),
        network=[_ref("Organization", _NETWORK_ID)],
        location=[_ref("Location", location["id"])],
        specialty=[{"text": specialty} for specialty in row["specialties"]],
        telecom=_telecom(row),
    )


def build_resources(rows, npi_by_id):
    """Project published rows into Plan-Net resources under the one network the publisher names."""
    yield _organization(_PAYER_ID, ORG_NAME, "payer")
    yield _organization(
        _NETWORK_ID,
        NETWORK_NAME,
        "ntwk",
        identifier=[{"system": "urn:university-health-alliance:network-name", "value": NETWORK_NAME}],
        partOf=_ref("Organization", _PAYER_ID),
    )
    rows_by_practitioner = {}
    for row in rows:
        location = _location(row)
        yield location
        if not row["given"]:
            yield from _facility(row, location)
            continue
        npi = npi_by_id.get(row["id"])
        practitioner_id = f"uha-npi-{npi}" if npi else f"uha-provider-{row['id'].lower()}"
        rows_by_practitioner.setdefault((practitioner_id, npi), []).append(row)
        yield _practitioner_role(row, practitioner_id, location["id"])
    for (practitioner_id, npi), practitioner_rows in rows_by_practitioner.items():
        yield _practitioner(practitioner_id, practitioner_rows, npi)


async def prepare_capture(directory, capture, proof, *, progress, cancel_check):
    """Match NPIs and stage resources before the candidate COPY opens its transaction."""
    if not (staged_by_field := capture.get("staged")):
        rows = capture.rows()
        npi_by_id, matching = await _match_npis(directory, rows, capture.contracted(), cancel_check)
        with capture.db:
            capture.db.execute("DELETE FROM resource")
            # Rows at one site repeat its Location, so identical identifiers are ignored.
            capture.db.executemany(
                "INSERT OR IGNORE INTO resource VALUES (?, ?, ?)",
                (
                    (resource["resourceType"], resource["id"], canonical_json(resource))
                    for resource in build_resources(rows, npi_by_id)
                ),
            )
            count_by_family = dict(capture.db.execute("SELECT family, count(*) FROM resource GROUP BY family"))
            require(count_by_family.keys() == set(RESOURCE_TYPES), "resource_family_missing")
            staged_by_field = {"npi_matching": matching, "resource_counts": count_by_family}
            capture.put("staged", staged_by_field)
    proof.update(staged_by_field)
    await progress({"phase": "resources_staged", **staged_by_field})
