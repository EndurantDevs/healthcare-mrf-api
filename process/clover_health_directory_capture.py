# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Capture one Clover Health FHIR collection from both Medicare Advantage contract indexes."""

import hashlib
import re
import sqlite3
from contextlib import asynccontextmanager
from itertools import batched

from process import provider_directory_publisher_shards as publisher
from process.vsp_directory_contract import canonical_json
from process.vsp_directory_http import strict_json

PREFIX = "clover_health"
CONTRACTS = ("H5141", "H8010")
RESOURCE_TYPES = (
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
)
_CAPTURE_VERSION = 1
_MAX_BUNDLE = 32 * 1024 * 1024
_FHIR_BASE = "https://www.cloverhealth.com/provider-directory/fhir"
_RELEASE = r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"
_ID = r"[A-Za-z0-9.-]{1,64}"
_PLAN_ID = "http://cms.gov/medicare/ma-plan-id"


def require(condition, reason):
    """Report only a stable error code when a publisher contract changes."""
    if not condition:
        raise ValueError(f"{PREFIX}_{reason}")


def _bundle_urls(adapter, indexes):
    """Pin one release, validate each sequence and collapse only identical shared URLs."""
    releases = set()
    by_url = {}
    shared_urls = None
    for contract in CONTRACTS:
        index = strict_json(indexes[contract])
        urls = index.get("provider_urls") if isinstance(index, dict) else None
        require(isinstance(urls, list) and 1 < len(urls) <= 100, "publisher_index_invalid")
        sequences_by_group = {"providers": [], contract: []}
        current_urls = set()
        pattern = re.compile(
            rf"{re.escape(adapter.ENDPOINT_SCOPE)}/({_RELEASE})/(providers|{contract})-([0-9]{{5}})\.json"
        )
        for url in urls:
            match = isinstance(url, str) and pattern.fullmatch(url)
            require(match, "publisher_url_invalid")
            release, group, number = match.groups()
            releases.add(release)
            sequences_by_group[group].append(int(number))
            if group == "providers":
                current_urls.add(url)
            by_url[url] = group
        for numbers in sequences_by_group.values():
            require(numbers and sorted(numbers) == list(range(1, len(numbers) + 1)), "publisher_sequence_invalid")
        require(shared_urls is None or shared_urls == current_urls, "shared_shards_changed")
        shared_urls = current_urls
    require(len(releases) == 1, "publisher_release_changed")
    return by_url


def _entry(entry, group):
    resource = entry.get("resource") if isinstance(entry, dict) else None
    require(isinstance(resource, dict), "bundle_entry_invalid")
    family, identifier = resource.get("resourceType"), resource.get("id")
    require(
        family in RESOURCE_TYPES
        and isinstance(identifier, str)
        and re.fullmatch(_ID, identifier)
        and entry.get("fullUrl") == f"{_FHIR_BASE}/{family}/{identifier}",
        "bundle_identity_invalid",
    )
    if group == "providers":
        require(family != "InsurancePlan", "provider_plan_unexpected")
    else:
        require(family in ("InsurancePlan", "Organization"), "contract_resource_unexpected")
    return resource


def _plan_code(resource, year, contract):
    identifiers = resource.get("identifier")
    require(isinstance(identifiers, list), "plan_identifier_invalid")
    codes = [item.get("value") for item in identifiers if isinstance(item, dict) and item.get("system") == _PLAN_ID]
    require(
        len(codes) == 1 and isinstance(codes[0], str) and re.fullmatch(rf"{contract}-[0-9]{{3}}-[0-9]{{3}}", codes[0]),
        "plan_identifier_invalid",
    )
    require(resource.get("period") == {"start": f"{year}-01-01", "end": f"{year}-12-31"}, "plan_year_changed")
    return codes[0]


def _provider_reference(resource):
    """Use only the publisher's direct provider reference for the relationship."""
    if resource["resourceType"] == "PractitionerRole":
        target, kind = resource.get("practitioner"), "Practitioner"
    else:
        target = resource.get("participatingOrganization", resource.get("organization"))
        kind = "Organization"
    reference = target.get("reference") if isinstance(target, dict) else None
    require(isinstance(reference, str) and re.fullmatch(rf"{kind}/{_ID}", reference), "provider_reference_invalid")
    return reference


def _active_network(resource):
    """Match only the publisher's active network Organizations."""
    return resource.get("active") is True and any(
        coding.get("code") == "ntwk"
        for kind in resource.get("type") or []
        if isinstance(kind, dict)
        for coding in kind.get("coding") or []
        if isinstance(coding, dict)
    )


class Capture(publisher.ShardCapture):
    """Reconcile native plan, practitioner and facility network references across files."""

    def __init__(self, database):
        super().__init__(database, require)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS network (family TEXT, reference TEXT, PRIMARY KEY(family, reference));
            CREATE TABLE IF NOT EXISTS plan (code TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS provider (family TEXT, id TEXT, PRIMARY KEY(family, id));
        """)

    def append(self, entries, year, group):
        """Write one bounded batch within the current shard transaction."""
        from process.provider_directory_fhir import _insurance_plan_network_references, _network_references, _references

        resources, plans, networks, providers = [], [], set(), set()
        for entry in entries:
            resource = _entry(entry, group)
            family = resource["resourceType"]
            if family in ("InsurancePlan", "PractitionerRole", "OrganizationAffiliation"):
                if family == "InsurancePlan":
                    references = _insurance_plan_network_references(resource)
                elif family == "OrganizationAffiliation":
                    references = _references(resource.get("network"))
                else:
                    references = _network_references(resource)
                require(
                    references and all(re.fullmatch(rf"Organization/{_ID}", ref) for ref in references),
                    "network_reference_invalid",
                )
                networks.update((family, ref) for ref in references)
                if family == "InsurancePlan":
                    plans.append((_plan_code(resource, year, group),))
                else:
                    providers.add(tuple(_provider_reference(resource).split("/")))
            elif family == "Organization" and _active_network(resource):
                networks.add((family, f"Organization/{resource['id']}"))
            resources.append((family, resource["id"], canonical_json(resource)))
        try:
            self.db.executemany("INSERT INTO resource VALUES (?, ?, ?)", resources)
            self.db.executemany("INSERT INTO plan VALUES (?)", plans)
        except sqlite3.IntegrityError:
            raise ValueError(f"{PREFIX}_duplicate_resource") from None
        self.db.executemany("INSERT OR IGNORE INTO network VALUES (?, ?)", networks)
        self.db.executemany("INSERT OR IGNORE INTO provider VALUES (?, ?)", providers)

    def complete(self, adapter, urls):
        """Reject missing files, unlinked contract networks or missing provider targets."""
        shards = self.db.execute("SELECT url, digest, scanned FROM shard ORDER BY url").fetchall()
        counts_by_family = dict(self.db.execute("SELECT family, count(*) FROM resource GROUP BY family"))
        require({shard[0] for shard in shards} == set(urls), "capture_files_incomplete")
        require(
            set(counts_by_family) == set(RESOURCE_TYPES)
            and sum(counts_by_family.values()) == sum(shard[2] for shard in shards),
            "capture_resources_incomplete",
        )
        plans = [code for (code,) in self.db.execute("SELECT code FROM plan ORDER BY code")]
        require({code.split("-")[0] for code in plans} == set(CONTRACTS), "contract_plans_missing")
        networks_by_family = {family: set() for family in RESOURCE_TYPES}
        for family, reference in self.db.execute("SELECT family, reference FROM network"):
            networks_by_family[family].add(reference)
        provider_networks = networks_by_family["PractitionerRole"] | networks_by_family["OrganizationAffiliation"]
        require(networks_by_family["InsurancePlan"] <= provider_networks, "plan_network_unlinked")
        require(provider_networks <= networks_by_family["Organization"], "network_target_missing")
        orphan = self.db.execute("""
            SELECT 1 FROM provider p LEFT JOIN resource r USING (family, id)
            WHERE r.id IS NULL LIMIT 1
        """).fetchone()
        require(orphan is None, "provider_target_missing")
        proof_by_field = {
            "adapter_id": adapter.ADAPTER_ID,
            "capture_format_version": _CAPTURE_VERSION,
            "source_id": adapter.SOURCE_ID,
            "resource_counts": counts_by_family,
            "plan_codes": plans,
            "plan_network_count": len(networks_by_family["InsurancePlan"]),
            "source_shards": len(shards),
            "source_shards_digest": hashlib.sha256(canonical_json(shards).encode()).hexdigest(),
        }
        self.db.execute("INSERT INTO completion VALUES (1, ?)", (canonical_json(proof_by_field),))
        return proof_by_field


async def _read_bundle(capture, session, url, state, year, group, cancel_check):
    async with publisher.open_shard(session, url, state, require) as stream:
        raw = await stream.read_all()
        require(stream.size == state[0], "publisher_shard_incomplete")
        bundle = strict_json(raw)
        require(
            isinstance(bundle, dict) and bundle.get("resourceType") == "Bundle" and bundle.get("type") == "collection",
            "publisher_bundle_invalid",
        )
        entries = bundle.get("entry")
        require(isinstance(entries, list) and entries, "bundle_entries_missing")
        with capture.db:
            for batch in batched(entries, 512):
                await cancel_check()
                capture.append(batch, year, group)
            capture.db.execute("INSERT INTO shard VALUES (?, ?, ?)", (url, stream.digest.hexdigest(), len(entries)))


async def _fetch(adapter, capture, session, progress, cancel_check):
    async def indexes():
        """Read both reviewed contract indexes as exact bytes."""
        return {
            contract: await publisher.body(
                session, f"{adapter.ENDPOINT_SCOPE}/{contract}/index.json", 128 * 1024, require
            )
            for contract in CONTRACTS
        }

    original = await indexes()
    by_url = _bundle_urls(adapter, original)
    states = await publisher.shard_state(session, by_url, require, max_bytes=_MAX_BUNDLE)
    capture.bind(
        {
            "capture_format_version": _CAPTURE_VERSION,
            "source_id": adapter.SOURCE_ID,
            "indexes": {contract: hashlib.sha256(raw).hexdigest() for contract, raw in original.items()},
            "shards": states,
        }
    )

    async def read_shard(url, state):
        """Parse a single collection within its declared year and group."""
        await _read_bundle(capture, session, url, state, adapter.year, by_url[url], cancel_check)

    await publisher.capture_shards(capture, session, states, read_shard, progress, cancel_check, max_bytes=_MAX_BUNDLE)
    require(await indexes() == original, "publisher_index_changed")
    return by_url


@asynccontextmanager
async def acquire_directory(adapter, root_run_id, *, progress, cancel_check, require_retained):
    """Finish and verify both indexes before exposing any candidate rows."""
    with publisher.retained_capture(
        adapter.SOURCE_ID, root_run_id, Capture, require, version=_CAPTURE_VERSION, require_retained=require_retained
    ) as (capture, proof):
        if proof is None:
            async with publisher.session() as session:
                urls = await _fetch(adapter, capture, session, progress, cancel_check)
            await cancel_check()
            with capture.db:
                proof = capture.complete(adapter, urls)
        require(
            proof.get("source_id") == adapter.SOURCE_ID and proof.get("adapter_id") == adapter.ADAPTER_ID,
            "capture_manifest_changed",
        )
        yield capture, proof
