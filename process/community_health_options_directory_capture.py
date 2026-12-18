# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Capture the publisher's 2026 SHOP directory against CMS's reviewed plan roster."""

import asyncio
import csv
import hashlib
import inspect
import io
import json
import os
import re
import sqlite3
import tempfile
import zipfile
from contextlib import asynccontextmanager, closing
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp
import ijson

from process.provider_directory_projection_fhir_values import is_valid_npi
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

SOURCE_ID = "community-health-options-shop-2026"
ENTRY_ID = "community-health-options-shop-2026-provider-directory"
ORG_NAME = "Community Health Options SHOP 2026"
OWNER_ID = "community-health-options"
ADAPTER_ID = "community-health-options-shop-qhp-json-v1"
TRANSPORT = "community_health_options_shop_qhp_json"
ENDPOINT_SCOPE = "https://www.healthoptions.org"
_INDEX_URL = f"{ENDPOINT_SCOPE}/machinereadable/index.json"
URN = "community-health-options-shop"
PREFIX = "community_health_options_shop"
RESOURCE_TYPES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
COVERAGE_MODE = "2026_cms_shop_publisher_directory"
_CAPTURE_FORMAT_VERSION = 2
_PRIMARY_TIERS = frozenset({"STANDARD", "PREFERRED"})
_CMS_URL = "https://www.cms.gov/files/zip/mainesbepuf2026.zip"
_YEAR = 2026
_MAX_CAPTURE_BYTES = 4 * 1024**3
_PLAN_END = "2026-12-31"
_ISSUER = "33653"
_MARKET = "SHOP (Small Group)"
_NETWORK = "MEN002"
_PLAN_NET = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/"
_NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"


def require(condition, reason):
    """Reject invalid source data with a stable error that omits its contents."""
    if not condition:
        raise ValueError(f"{PREFIX}_{reason}")


def _publisher_urls(raw):
    require(isinstance(raw, list) and 0 < len(raw) <= 100, "publisher_index_invalid")
    for value in raw:
        require(isinstance(value, str), "publisher_url_invalid")
        url = urlsplit(value)
        require(
            url.scheme == "https"
            and url.netloc == "www.healthoptions.org"
            and not url.query
            and not url.fragment
            and re.fullmatch(r"/machinereadable/[A-Za-z0-9._-]+\.json", url.path),
            "publisher_url_invalid",
        )
    require(len(set(raw)) == len(raw), "duplicate_shard")
    return sorted(raw)


def _shop_plan_ids(raw):
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        matches = [item for item in archive.infolist() if re.fullmatch(r"MEPlans[0-9]+\.csv", item.filename)]
        require(len(matches) == 1 and matches[0].file_size <= 16 * 1024 * 1024, "cms_plan_archive_invalid")
        with io.TextIOWrapper(archive.open(matches[0]), encoding="utf-8-sig", newline="") as stream:
            rows = csv.DictReader(stream)
            require(
                {"BUSINESS YEAR", "ISSUER ID", "MARKET COVERAGE", "NETWORK ID", "STANDARD COMPONENT ID"}
                <= set(rows.fieldnames or ()),
                "cms_plan_columns_missing",
            )
            plans = set()
            for row in rows:
                if row["ISSUER ID"] != _ISSUER or row["MARKET COVERAGE"] != _MARKET:
                    continue
                identifier = row["STANDARD COMPONENT ID"]
                require(
                    row["BUSINESS YEAR"] == str(_YEAR)
                    and row["NETWORK ID"] == _NETWORK
                    and re.fullmatch(r"33653ME[0-9]{7}", identifier),
                    "cms_shop_scope_changed",
                )
                plans.add(identifier)
    require(bool(plans), "cms_shop_scope_empty")
    return plans


def _shop_plans(raw, eligible):
    require(isinstance(raw, list), "publisher_plans_invalid")
    plans_by_id = {}
    for row in raw:
        require(isinstance(row, dict), "publisher_plans_invalid")
        identifier = row.get("plan_id")
        if identifier not in eligible:
            continue
        years, name = row.get("years"), row.get("marketing_name")
        require(
            isinstance(years, list)
            and all(type(year) is int for year in years)
            and _YEAR in years
            and isinstance(name, str)
            and bool(name.strip())
            and identifier not in plans_by_id,
            "publisher_shop_plan_conflict",
        )
        networks = row.get("network")
        require(isinstance(networks, list) and bool(networks), "shop_plan_networks_missing")
        tiers = {_tier(entry.get("network_tier")) for entry in networks if isinstance(entry, dict)}
        require(len(tiers) == len(networks), "shop_plan_networks_invalid")
        plans_by_id[identifier] = (name.strip(), tiers, tuple(sorted(set(years))))
    require(plans_by_id.keys() == eligible, "publisher_shop_plan_missing")
    return plans_by_id


def _text(raw, field):
    value = raw.get(field)
    return " ".join(value.split()) if isinstance(value, str) else ""


def _id(kind, *values):
    digest = hashlib.sha256(canonical_json(values).encode()).hexdigest()[:40]
    return f"cho-{kind}-{digest}"


def _ref(resource, identifier):
    return {"reference": f"{resource}/{identifier}"}


def _tier_id(plan_id, tier):
    return f"cho-2026-{plan_id.lower()}-{tier.lower()}"


def _tier(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Z0-9][A-Z0-9-]{0,30}", value), "network_tier_invalid")
    return value


def _membership_edges(plans, eligible):
    require(isinstance(plans, list), "publisher_memberships_invalid")
    edges = set()
    for plan in plans:
        require(isinstance(plan, dict), "publisher_memberships_invalid")
        identifier = plan.get("plan_id")
        if identifier not in eligible:
            continue
        years = plan.get("years")
        require(isinstance(years, list) and all(type(year) is int for year in years), "membership_year_invalid")
        if _YEAR not in years:
            continue
        edges.add((identifier, _tier(plan.get("network_tier"))))
    return sorted(edges)


def _location(raw):
    require(isinstance(raw, dict), "publisher_address_invalid")
    address_by_field = {
        fhir: value
        for fhir, source in (("city", "city"), ("state", "state"), ("postalCode", "zip"))
        if (value := _text(raw, source))
    }
    lines = [text for field in ("address", "address_2") if (text := _text(raw, field))]
    if lines:
        address_by_field["line"] = lines
    if not address_by_field:
        return None
    phone = _text(raw, "phone")
    payload = {"resourceType": "Location", "id": _id("site", address_by_field, phone), "address": address_by_field}
    if phone:
        payload["telecom"] = [{"system": "phone", "value": phone}]
    return payload


def _directory_entity(provider, kind, locations):
    npi = str(provider.get("npi") or "").strip()
    name = _text(provider, "facility_name" if kind == "FACILITY" else "name")
    if kind == "INDIVIDUAL" and not name and isinstance(provider.get("name"), dict):
        individual_name = provider["name"]
        name = " ".join(part for field in ("first", "middle", "last") if (part := _text(individual_name, field)))
    has_valid_npi = is_valid_npi(npi)
    require(has_valid_npi or bool(name), "publisher_provider_identity_missing")
    identity = npi if has_valid_npi else (name, [location["id"] for location in locations])
    identifiers = [{"system": _NPI_SYSTEM, "value": npi}] if has_valid_npi else []
    if kind == "FACILITY":
        return {
            "resourceType": "Organization",
            "id": _id("facility", identity),
            "identifier": identifiers,
            **({"name": name} if name else {}),
        }
    return {
        "resourceType": "Practitioner",
        "id": _id("practitioner", identity),
        "identifier": identifiers,
        "name": [{"text": name}] if name else [],
    }


def _validated_provider_identity(provider):
    """Validate provider type, addresses, and entity identity before trusting its memberships."""
    kind = provider.get("type")
    require(kind in {"INDIVIDUAL", "FACILITY"}, "publisher_provider_type_invalid")
    raw_addresses = provider.get("addresses")
    require(isinstance(raw_addresses, list), "publisher_addresses_invalid")
    locations = [location for entry in raw_addresses if (location := _location(entry)) is not None]
    entity = _directory_entity(provider, kind, locations)
    return kind, locations, entity


def _other_year_declared_edges(provider, plans_by_id):
    """Record declared-tier memberships explicitly scoped to other years on multi-year plans."""
    plans = provider.get("plans")
    require(isinstance(plans, list), "publisher_memberships_invalid")
    edges = set()
    for plan in plans:
        require(isinstance(plan, dict), "publisher_memberships_invalid")
        identifier = plan.get("plan_id")
        if identifier not in plans_by_id:
            continue
        years = plan.get("years")
        require(isinstance(years, list) and all(type(year) is int for year in years), "membership_year_invalid")
        if _YEAR in years:
            continue
        _, declared_tiers, declared_years = plans_by_id[identifier]
        other_years = set(declared_years) - {_YEAR}
        matching_years = [year for year in years if year in other_years]
        if not matching_years:
            continue
        tier = _tier(plan.get("network_tier"))
        if tier not in declared_tiers:
            continue
        for year in matching_years:
            edges.add((identifier, tier, year))
    if edges:
        _validated_provider_identity(provider)
    return sorted(edges)


def _provider_resources(provider, edges):
    """Project one provider's listed tier memberships at its supplied locations."""
    kind, locations, entity = _validated_provider_identity(provider)
    yield entity
    membership_kind, provider_field = (
        ("OrganizationAffiliation", "participatingOrganization")
        if kind == "FACILITY"
        else ("PractitionerRole", "practitioner")
    )
    network_ids = [_tier_id(plan, tier) for plan, tier in edges]
    network_refs = [_ref("Organization", identifier) for identifier in network_ids]
    raw_specialties = provider.get("specialty")
    specialties = (
        sorted({specialty for specialty in raw_specialties if isinstance(specialty, str) and specialty})
        if isinstance(raw_specialties, list)
        else []
    )
    for location in locations or [None]:
        location_id = location["id"] if location else None
        if location:
            yield location
        yield {
            "resourceType": membership_kind,
            "id": _id("membership", membership_kind, entity["id"], location_id, network_ids, specialties),
            provider_field: _ref(entity["resourceType"], entity["id"]),
            "location": [_ref("Location", location_id)] if location_id else [],
            "network": network_refs,
            "period": {"end": _PLAN_END},
            "specialty": [{"text": specialty} for specialty in specialties],
        }


def _network_resource(identifier, label, tier):
    return {
        "resourceType": "Organization",
        "id": _tier_id(identifier, tier),
        "name": f"{label} / {tier} (2026 SHOP)",
        "meta": {"profile": [f"{_PLAN_NET}plannet-Network"]},
        "identifier": [
            {"system": "urn:cms:maine-sbe-network-id", "value": _NETWORK},
            {"system": "urn:cms:qhp-plan-id", "value": identifier},
            {"system": "urn:cms:qhp-network-tier", "value": tier},
        ],
        "type": [
            {
                "coding": [
                    {"system": "http://hl7.org/fhir/us/davinci-pdex-plan-net/CodeSystem/OrgTypeCS", "code": "ntwk"}
                ]
            }
        ],
        "partOf": _ref("Organization", OWNER_ID),
    }


class Capture:
    """Keep completed shards and deterministic projection in a private local spool."""

    def __init__(self, database):
        self.db = database
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS metadata (id INTEGER PRIMARY KEY CHECK(id = 1), value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS shard (url TEXT PRIMARY KEY, digest TEXT NOT NULL, scanned INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS membership (plan TEXT NOT NULL, tier TEXT NOT NULL, PRIMARY KEY(plan, tier));
            CREATE TABLE IF NOT EXISTS other_year_membership (
                plan TEXT NOT NULL, tier TEXT NOT NULL, year INTEGER NOT NULL, PRIMARY KEY(plan, tier, year)
            );
            CREATE TABLE IF NOT EXISTS resource (
                family TEXT NOT NULL, id TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(family, id)
            );
            CREATE TABLE IF NOT EXISTS completion (id INTEGER PRIMARY KEY CHECK(id = 1), proof TEXT NOT NULL);
        """)

    def bind(self, manifest):
        """Refuse to resume captured rows against changed upstream inputs."""
        serialized = canonical_json(manifest)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO metadata VALUES (1, ?)", (serialized,))
            actual = self.db.execute("SELECT value FROM metadata WHERE id = 1").fetchone()[0]
            require(actual == serialized, "capture_manifest_changed")

    def append(self, resources):
        """Stage projected resources within the caller's shard transaction."""
        self.db.executemany(
            "INSERT OR IGNORE INTO resource VALUES (?, ?, ?)",
            ((row["resourceType"], row["id"], canonical_json(row)) for row in resources),
        )

    def iter_resources(self):
        """Stream projected resources in stable family and identifier order."""
        for (payload,) in self.db.execute("SELECT payload FROM resource ORDER BY family, id"):
            yield json.loads(payload)

    def _reconcile_plan_tiers(self, plans_by_id, edges_by_plan):
        all_2026_tiers = {tier for tiers in edges_by_plan.values() for tier in tiers}
        other_years_by_edge = {}
        for plan, tier, year in self.db.execute(
            "SELECT plan, tier, year FROM other_year_membership ORDER BY plan, tier, year"
        ):
            other_years_by_edge.setdefault((plan, tier), []).append(year)
        other_year_only_by_plan = {}
        for identifier, tiers in edges_by_plan.items():
            _, declared_tiers, declared_years = plans_by_id[identifier]
            observed_tiers = set(tiers)
            require(
                bool(declared_tiers & observed_tiers) and (declared_tiers & _PRIMARY_TIERS) <= observed_tiers,
                "shop_plan_network_tier_membership_missing",
            )
            other_declared_years = set(declared_years) - {_YEAR}
            for missing_tier in sorted(declared_tiers - observed_tiers):
                supporting_years = [
                    year
                    for year in other_years_by_edge.get((identifier, missing_tier), ())
                    if year in other_declared_years
                ]
                require(
                    missing_tier not in all_2026_tiers and bool(supporting_years),
                    "shop_plan_network_tier_membership_missing",
                )
                other_year_only_by_plan.setdefault(identifier, {})[missing_tier] = supporting_years
        return other_year_only_by_plan

    def complete(self, plans, expected_shards):
        """Complete the capture only after every declared shard and plan tier is present."""
        shards = self.db.execute("SELECT url, digest, scanned FROM shard ORDER BY url").fetchall()
        require({shard_url for shard_url, _, _ in shards} == set(expected_shards), "capture_shards_incomplete")
        edges_by_plan = {plan: [] for plan in plans}
        for plan, tier in self.db.execute("SELECT plan, tier FROM membership ORDER BY plan, tier"):
            edges_by_plan[plan].append(tier)
        require(all(edges_by_plan.values()), "shop_plan_membership_missing")
        other_year_only_by_plan = self._reconcile_plan_tiers(plans, edges_by_plan)
        self.append([{"resourceType": "Organization", "id": OWNER_ID, "name": ORG_NAME}])
        for identifier, tiers in edges_by_plan.items():
            label = plans[identifier][0]
            self.append(_network_resource(identifier, label, tier) for tier in tiers)
            self.append(
                [
                    {
                        "resourceType": "InsurancePlan",
                        "id": f"cho-2026-{identifier.lower()}",
                        "identifier": [{"system": "urn:cms:qhp-plan-id", "value": identifier}],
                        "name": label,
                        "period": {"end": _PLAN_END},
                        "ownedBy": _ref("Organization", OWNER_ID),
                        "network": [_ref("Organization", _tier_id(identifier, tier)) for tier in tiers],
                    }
                ]
            )
        count_by_family = {
            **dict.fromkeys(RESOURCE_TYPES, 0),
            **dict(self.db.execute("SELECT family, count(*) FROM resource GROUP BY family")),
        }
        require(all(count_by_family[family] for family in RESOURCE_TYPES), "resource_family_missing")
        completion_by_field = {
            "adapter_id": ADAPTER_ID,
            "capture_format_version": _CAPTURE_FORMAT_VERSION,
            "normalized_output_only": True,
            "coverage_scope": COVERAGE_MODE,
            "plan_year": _YEAR,
            "market": _MARKET,
            "network_id": _NETWORK,
            "cms_plan_ids": sorted(plans),
            "tiers_by_plan": edges_by_plan,
            "declared_tiers_observed_only_in_other_years": other_year_only_by_plan,
            "source_shards": len(shards),
            "source_rows_scanned": sum(scanned_count for _, _, scanned_count in shards),
            "source_shards_digest": hashlib.sha256(canonical_json(shards).encode()).hexdigest(),
            "resource_counts": count_by_family,
        }
        self.db.execute("INSERT INTO completion VALUES (1, ?)", (canonical_json(completion_by_field),))
        return completion_by_field


class _HashedStream:
    def __init__(self, reader, limit):
        self.reader = reader
        self.limit = limit
        self.size = 0
        self.digest = hashlib.sha256()

    async def read(self, size):
        """Read and hash up to the configured response byte limit."""
        block = await self.reader.read(size)
        self.size += len(block)
        require(self.size <= self.limit, "publisher_body_exceeds_expected_size")
        self.digest.update(block)
        return block


async def _body(session, url, limit):
    async with session.get(url, allow_redirects=False) as response:
        require(response.status == 200, "metadata_download_failed")
        stream = _HashedStream(response.content, limit)
        chunks = []
        while block := await stream.read(65536):
            chunks.append(block)
        return b"".join(chunks)


async def _shard_state(session, urls):
    state_by_url = {}
    for url in urls:
        async with session.head(url, allow_redirects=False) as response:
            length = response.content_length
            etag = response.headers.get("ETag")
            modified = response.headers.get("Last-Modified")
            require(
                response.status == 200
                and response.content_type == "application/json"
                and isinstance(length, int)
                and 0 < length <= 512 * 1024 * 1024
                and (etag or modified),
                "publisher_shard_metadata_invalid",
            )
            state_by_url[url] = [length, etag, modified]
    require(sum(state[0] for state in state_by_url.values()) <= _MAX_CAPTURE_BYTES, "publisher_capture_size_exceeded")
    return state_by_url


async def _read_shard(capture, session, url, state, plans, cancel_check):
    length, etag, modified = state
    require_headers = {"If-Match": etag} if etag and not etag.startswith("W/") else {}
    if not require_headers and modified:
        require_headers["If-Unmodified-Since"] = modified
    async with session.get(url, headers=require_headers, allow_redirects=False) as response:
        require(
            response.status == 200
            and response.content_type == "application/json"
            and response.content_length in (None, length)
            and not response.headers.get("Content-Encoding")
            and [response.headers.get("ETag"), response.headers.get("Last-Modified")] == [etag, modified],
            "publisher_shard_changed",
        )
        stream = _HashedStream(response.content, length)
        scanned, resources, memberships, other_year_memberships = 0, [], set(), set()
        with capture.db:
            async for provider_row in ijson.items_async(stream, "item", use_float=True):
                require(isinstance(provider_row, dict), "publisher_provider_row_invalid")
                scanned += 1
                if edges := _membership_edges(provider_row.get("plans"), plans):
                    memberships.update(edges)
                    resources.extend(_provider_resources(provider_row, edges))
                if other_edges := _other_year_declared_edges(provider_row, plans):
                    other_year_memberships.update(other_edges)
                if scanned % 256 == 0:
                    capture.append(resources)
                    resources.clear()
                    await cancel_check()
            capture.append(resources)
            require(scanned > 0 and stream.size == length, "publisher_shard_incomplete")
            capture.db.executemany("INSERT OR IGNORE INTO membership VALUES (?, ?)", sorted(memberships))
            capture.db.executemany(
                "INSERT OR IGNORE INTO other_year_membership VALUES (?, ?, ?)", sorted(other_year_memberships)
            )
            capture.db.execute("INSERT INTO shard VALUES (?, ?, ?)", (url, stream.digest.hexdigest(), scanned))


async def _capture_publisher_shards(capture, session, progress, cancel_check):
    await cancel_check()
    index_raw, cms_raw = await asyncio.gather(
        _body(session, _INDEX_URL, 128 * 1024),
        _body(session, _CMS_URL, 16 * 1024 * 1024),
    )
    index = strict_json(index_raw)
    require(isinstance(index, dict), "publisher_index_invalid")
    plan_urls = _publisher_urls(index.get("plan_urls"))
    require(len(plan_urls) == 1, "publisher_plan_index_changed")
    urls = _publisher_urls(index.get("provider_urls"))
    plan_raw = await _body(session, plan_urls[0], 1024 * 1024)
    plans_by_id = _shop_plans(strict_json(plan_raw), _shop_plan_ids(cms_raw))
    state_by_url = await _shard_state(session, urls)
    capture.bind(
        {
            "capture_format_version": _CAPTURE_FORMAT_VERSION,
            "index_digest": hashlib.sha256(index_raw).hexdigest(),
            "plan_digest": hashlib.sha256(plan_raw).hexdigest(),
            "cms_digest": hashlib.sha256(cms_raw).hexdigest(),
            "shards": state_by_url,
        }
    )
    committed_urls = {url for (url,) in capture.db.execute("SELECT url FROM shard")}
    for position, url in enumerate(urls, 1):
        await cancel_check()
        if url not in committed_urls:
            await _read_shard(capture, session, url, state_by_url[url], plans_by_id, cancel_check)
        if progress is not None:
            event = progress({"phase": "capture_source_shards", "total": len(urls), "done": position})
            if inspect.isawaitable(event):
                await event
    require(await _shard_state(session, urls) == state_by_url, "publisher_shard_changed")
    require(await _body(session, _INDEX_URL, 128 * 1024) == index_raw, "publisher_index_changed")
    require(await _body(session, plan_urls[0], 1024 * 1024) == plan_raw, "publisher_plans_changed")
    return plans_by_id, urls


@asynccontextmanager
async def acquire_directory(root_run_id, *, progress, cancel_check, require_retained):
    """Open or finish this run's immutable, complete local capture before candidate writes."""
    require(
        re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", str(root_run_id)) and root_run_id not in {".", ".."},
        "capture_root_invalid",
    )
    configured = Path(os.environ.get("HLTHPRT_PROVIDER_DIRECTORY_ARTIFACT_ROOT", ""))
    root = configured.resolve()
    require(
        configured.is_absolute()
        and root != Path("/")
        and not root.is_relative_to(Path(tempfile.gettempdir()).resolve()),
        "artifact_root_invalid",
    )
    run_dir = root / SOURCE_ID / str(root_run_id)
    run_dir.mkdir(parents=True, exist_ok=True, mode=0o750)
    with closing(sqlite3.connect(run_dir / "capture.sqlite")) as database:
        capture = Capture(database)
        completed = database.execute("SELECT proof FROM completion WHERE id = 1").fetchone()
        if completed:
            proof = strict_json(completed[0])
            require(
                isinstance(proof, dict) and proof.get("capture_format_version") == _CAPTURE_FORMAT_VERSION,
                "capture_manifest_changed",
            )
            yield capture, proof
            return
        require(
            not require_retained or database.execute("SELECT 1 FROM metadata WHERE id = 1").fetchone(),
            "retained_capture_required",
        )
        async with aiohttp.ClientSession(
            headers={"Accept-Encoding": "identity"},
            auto_decompress=False,
            timeout=aiohttp.ClientTimeout(total=600, sock_connect=25, sock_read=90),
        ) as session:
            plans_by_id, urls = await _capture_publisher_shards(capture, session, progress, cancel_check)
        with database:
            proof = capture.complete(plans_by_id, urls)
        yield capture, proof
