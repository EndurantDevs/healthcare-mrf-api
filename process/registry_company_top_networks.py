# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic top office-backed network discovery for one company."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass

from db.plan_release_storage import storage_identifier
from db.registry_schema import registry_schema
from process.network_stats_contract import SUMMARY_TABLE
from process.registry_catalog_policy import RegistryOrganizationVisibility
from process.registry_effective_network_catalog import _catalog_coordinates
from process.registry_fhir_plan_tier import KIND as PLAN_TIER_KIND
from process.registry_network_catalog_read import (
    RegistryNetworkCatalogError,
    catalog_exclusions,
    catalog_integer,
    catalog_uuid,
)

MAX_TOP_NETWORKS_LIMIT = 50
_BENEFIT_DOMAINS = ("medical", "dental", "vision")
_ALLOWED_QUERY_KEYS = frozenset(
    {
        "company_id",
        "benefit_domain",
        "state",
        "exclude_medicare_medicaid",
        "limit",
        "network_generation",
    }
)
_STATE_CODE_RE = re.compile(r"^[A-Z0-9]{2,8}$")
_GOV_PROGRAM_RE = re.compile(
    r"(?:^|[^a-z])("
    r"medicare|medicaid|chip|dsnp|csnp|isnp|snp|medi-cal|masshealth|tenncare|"
    r"sooner\s*care|star\+plus|ltss|dual\s+special|dual\s+complete|community\s+plan|"
    r"medicaid\s+managed|managed\s+medicaid|qmb|slmb"
    r")(?:[^a-z]|$)",
    re.IGNORECASE,
)
_DENTAL_ONLY_RE = re.compile(r"(?:^|[^a-z])dental(?:[^a-z]|$)", re.IGNORECASE)
_VISION_ONLY_RE = re.compile(r"(?:^|[^a-z])vision(?:[^a-z]|$)", re.IGNORECASE)


@dataclass(frozen=True)
class CompanyTopNetworksQuery:
    """Validated query parameters for discovering one company's top office-backed networks."""

    company_id: str
    benefit_domain: str | None = "medical"
    states: tuple[str, ...] = ()
    exclude_medicare_medicaid: bool = True
    limit: int = MAX_TOP_NETWORKS_LIMIT
    generation_id: int | None = None

    def __post_init__(self) -> None:
        catalog_uuid(self.company_id)
        if self.benefit_domain is not None and (
            type(self.benefit_domain) is not str or self.benefit_domain not in _BENEFIT_DOMAINS
        ):
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
        if type(self.exclude_medicare_medicaid) is not bool:
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
        catalog_integer(self.limit, MAX_TOP_NETWORKS_LIMIT, minimum=1)
        if self.generation_id is not None:
            catalog_integer(self.generation_id, 9_223_372_036_854_775_807, minimum=1)
        if (
            type(self.states) is not tuple
            or len(self.states) > 60
            or len(set(self.states)) != len(self.states)
            or any(type(code) is not str or _STATE_CODE_RE.fullmatch(code) is None for code in self.states)
        ):
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")


@dataclass(frozen=True)
class TopNetworkCandidate:
    """Candidate metadata evaluated by top-network structural and domain eligibility rules."""

    display_name: str
    benefit_codes: tuple[str, ...]
    has_root_binding: bool
    office_npi_count: int
    has_stats: bool
    assertion_domains: frozenset[str]
    states: tuple[str, ...]


def parse_company_top_networks_query(document: dict) -> tuple[CompanyTopNetworksQuery, int | None]:
    """Parse and validate a POST query document for company top networks."""
    if type(document) is not dict or "company_id" not in document or set(document) - _ALLOWED_QUERY_KEYS:
        raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
    generation: int | None = None
    if "network_generation" in document:
        raw_gen = document["network_generation"]
        if type(raw_gen) is not str or re.fullmatch(r"[1-9][0-9]{0,18}", raw_gen) is None:
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
        generation = int(raw_gen)
    raw_states = document.get("state")
    states: tuple[str, ...] = ()
    if raw_states is not None:
        if type(raw_states) is str:
            tokens = [token.strip().upper() for token in raw_states.split(",") if token.strip()]
        elif type(raw_states) is list and all(type(state_entry) is str for state_entry in raw_states):
            tokens = [state_entry.strip().upper() for state_entry in raw_states]
        else:
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
        if not tokens or len(tokens) > 60 or len(set(tokens)) != len(tokens):
            raise RegistryNetworkCatalogError("registry_network_catalog_request_invalid")
        states = tuple(sorted(tokens))
    benefit_domain = document.get("benefit_domain", "medical")
    if benefit_domain == "":
        benefit_domain = None
    should_exclude_gov_default = benefit_domain in (None, "medical")
    should_exclude_gov = document.get("exclude_medicare_medicaid", should_exclude_gov_default)
    query = CompanyTopNetworksQuery(
        company_id=document["company_id"],
        benefit_domain=benefit_domain,
        states=states,
        exclude_medicare_medicaid=should_exclude_gov,
        limit=document.get("limit", MAX_TOP_NETWORKS_LIMIT),
        generation_id=generation,
    )
    return query, generation


def is_top_network_candidate_eligible(
    candidate: TopNetworkCandidate,
    query: CompanyTopNetworksQuery,
) -> bool:
    """Apply deterministic top-network structural, office-backed, benefit, and LOB filters."""
    if not candidate.has_root_binding:
        return False
    if candidate.has_stats and candidate.office_npi_count <= 0:
        return False
    if query.states and not set(query.states).intersection(candidate.states):
        return False
    normalized_codes = {str(code).lower() for code in candidate.benefit_codes if code}
    combined_domains = normalized_codes | {
        domain_code.lower() for domain_code in candidate.assertion_domains if domain_code
    }
    if query.benefit_domain == "medical":
        if combined_domains and "medical" not in combined_domains:
            return False
        if not combined_domains and (
            _DENTAL_ONLY_RE.search(candidate.display_name) or _VISION_ONLY_RE.search(candidate.display_name)
        ):
            return False
    elif query.benefit_domain in ("dental", "vision"):
        if combined_domains:
            if query.benefit_domain not in combined_domains:
                return False
        else:
            pattern = _DENTAL_ONLY_RE if query.benefit_domain == "dental" else _VISION_ONLY_RE
            if not pattern.search(candidate.display_name):
                return False
    return not (query.exclude_medicare_medicaid and _GOV_PROGRAM_RE.search(candidate.display_name))


async def _ensure_company_visible(
    connection,
    *,
    control: str,
    revision: int,
    company_id: str,
    coordinates,
) -> None:
    """Verify the target company exists and is active in either manual or FHIR catalog storage."""
    is_manual_company = await connection.fetchval(
        f"SELECT EXISTS("
        f"SELECT 1 FROM ONLY {control}.registry_approved_record "
        f"WHERE approved_revision=$1 AND record_kind='company' AND record_key=$2 "
        f"AND record_json->'archived'='false'::jsonb"
        f")",
        revision,
        company_id,
    )
    if is_manual_company:
        return
    if coordinates is None:
        raise RegistryNetworkCatalogError("registry_network_catalog_detail_denied")
    _, catalog_schema, metadata_generation, _ = coordinates
    is_fhir_company = await connection.fetchval(
        f"SELECT EXISTS("
        f"SELECT 1 FROM {catalog_schema}.registry_fhir_catalog_relationship "
        f"WHERE metadata_generation=$1 AND company_id=$2::uuid"
        f")",
        metadata_generation,
        company_id,
    )
    if not is_fhir_company:
        raise RegistryNetworkCatalogError("registry_network_catalog_detail_denied")


async def _load_company_linked_candidates(
    connection,
    *,
    control: str,
    revision: int,
    company_id: str,
    coordinates,
    excluded_ids: set[int],
) -> tuple[set[int], dict[int, set[str]], dict[int, set[str]]]:
    """Collect candidate network IDs and assertion metadata linked to a company."""
    manual_links_row = await connection.fetchrow(
        f"SELECT record_json FROM ONLY {control}.registry_approved_record "
        f"WHERE approved_revision=$1 AND record_kind='company_links' AND record_key=$2 "
        f"AND record_json->'archived'='false'::jsonb",
        revision,
        company_id,
    )
    candidate_ids: set[int] = set()
    assertion_domains_by_network: dict[int, set[str]] = {}
    suggested_plans_by_network: dict[int, set[str]] = {}
    if manual_links_row is not None:
        links_doc = manual_links_row["record_json"]
        if isinstance(links_doc, str):
            links_doc = json.loads(links_doc)
        for nid in links_doc.get("network_ids") or ():
            if type(nid) is int and nid > 0:
                candidate_ids.add(nid)
        for assertion in links_doc.get("network_assertions") or ():
            if not isinstance(assertion, dict):
                continue
            nid = assertion.get("network_id")
            if type(nid) is not int or nid <= 0:
                continue
            candidate_ids.add(nid)
            domain = assertion.get("benefit_domain")
            if isinstance(domain, str) and domain:
                assertion_domains_by_network.setdefault(nid, set()).add(domain.lower())
            for plan_id in assertion.get("benefit_plan_ids") or ():
                if isinstance(plan_id, str) and plan_id:
                    suggested_plans_by_network.setdefault(nid, set()).add(plan_id)

    if coordinates is not None:
        _, catalog_schema, metadata_generation, _ = coordinates
        fhir_rows = await connection.fetch(
            f"SELECT DISTINCT network_id FROM {catalog_schema}.registry_fhir_catalog_relationship "
            f"WHERE metadata_generation=$1 AND company_id=$2::uuid",
            metadata_generation,
            company_id,
        )
        for fhir_row in fhir_rows:
            candidate_ids.add(int(fhir_row["network_id"]))

    candidate_ids -= excluded_ids
    return candidate_ids, assertion_domains_by_network, suggested_plans_by_network


def _effective_active_networks_sql(control: str, catalog_schema: str) -> str:
    return (
        f"SELECT network_id, display_name, benefit_codes FROM ("
        f"  SELECT (m.record_json->>'network_id')::integer AS network_id, "
        f"    m.record_json->>'display_name' AS display_name, "
        f"    ARRAY(SELECT jsonb_array_elements_text("
        f"      CASE WHEN jsonb_typeof(m.record_json->'benefit_codes')='array' "
        f"      THEN m.record_json->'benefit_codes' ELSE '[]'::jsonb END"
        f"    )) AS benefit_codes, "
        f"    (m.record_json->>'archived')::boolean AS archived "
        f"  FROM ONLY {control}.registry_approved_record m "
        f"  WHERE m.approved_revision=$1 AND m.record_kind='network' "
        f"    AND m.record_key=ANY($2::text[]) "
        f"    AND jsonb_typeof(m.record_json->'network_id')='number' "
        f"    AND m.record_json->>'network_id'=m.record_key "
        f"    AND jsonb_typeof(m.record_json->'archived')='boolean' "
        f"  UNION ALL "
        f"  SELECT n.network_id, n.display_name, coalesce(n.benefit_codes, ARRAY[]::text[]), n.archived "
        f"  FROM ONLY {catalog_schema}.registry_fhir_catalog_network n "
        f"  WHERE n.metadata_generation=$3 AND n.network_id=ANY($4::integer[]) "
        f"    AND NOT EXISTS("
        f"      SELECT 1 FROM ONLY {control}.registry_approved_record m "
        f"      WHERE m.approved_revision=$1 AND m.record_kind='network' AND m.record_key=n.network_id::text"
        f"    )"
        f") effective WHERE NOT effective.archived"
    )


def _manual_active_networks_sql(control: str) -> str:
    return (
        f"SELECT (record_json->>'network_id')::integer AS network_id, "
        f"record_json->>'display_name' AS display_name, "
        f"ARRAY(SELECT jsonb_array_elements_text("
        f"  CASE WHEN jsonb_typeof(record_json->'benefit_codes')='array' "
        f"  THEN record_json->'benefit_codes' ELSE '[]'::jsonb END"
        f")) AS benefit_codes "
        f"FROM ONLY {control}.registry_approved_record "
        f"WHERE approved_revision=$1 AND record_kind='network' "
        f"AND record_key=ANY($2::text[]) AND record_json->'archived'='false'::jsonb"
    )


async def _load_active_network_metadata(
    connection,
    *,
    control: str,
    revision: int,
    ordered_ids: list[int],
    coordinates,
) -> dict[int, dict]:
    """Fetch active network names and benefit codes across manual and FHIR catalog tables."""
    id_strings = [str(nid) for nid in ordered_ids]
    if coordinates is not None:
        _, catalog_schema, metadata_generation, _ = coordinates
        network_rows = await connection.fetch(
            _effective_active_networks_sql(control, catalog_schema),
            revision,
            id_strings,
            metadata_generation,
            ordered_ids,
        )
    else:
        network_rows = await connection.fetch(
            _manual_active_networks_sql(control),
            revision,
            id_strings,
        )
    return {
        int(network_row["network_id"]): {
            "display_name": str(network_row["display_name"] or ""),
            "benefit_codes": list(network_row["benefit_codes"] or ()),
        }
        for network_row in network_rows
    }


async def _load_network_stats_by_id(connection, manifest, active_ids: list[int]) -> tuple[bool, dict[int, dict]]:
    """Load precomputed office-level stats for active networks when the stats schema exists."""
    has_stats = bool(manifest.compact_layout is not None and manifest.compact_layout.network_stats_schema)
    if not has_stats:
        return False, {}
    stats_rel = (
        storage_identifier(manifest.compact_layout.network_stats_schema) + "." + storage_identifier(SUMMARY_TABLE)
    )
    stats_rows = await connection.fetch(
        f"SELECT network_id, total_npi_count, office_npi_count, unique_location_count, state_count, states "
        f"FROM ONLY {stats_rel} WHERE network_id=ANY($1::integer[])",
        active_ids,
    )
    stats_by_id: dict[int, dict] = {}
    for stats_row in stats_rows:
        stats_by_id[int(stats_row["network_id"])] = {
            "total_npi_count": int(stats_row["total_npi_count"] or 0),
            "office_npi_count": int(stats_row["office_npi_count"] or 0),
            "unique_location_count": int(stats_row["unique_location_count"] or 0),
            "state_count": int(stats_row["state_count"] or 0),
            "states": list(stats_row["states"] or ()),
        }
    return True, stats_by_id


def _empty_top_networks_response(manifest, revision: int, query: CompanyTopNetworksQuery) -> dict:
    """Build an empty top-networks serving response with pinned generation metadata."""
    return {
        "generation": str(manifest.generation_id),
        "approved_custom_revision": str(revision),
        "company_id": query.company_id,
        "benefit_domain": query.benefit_domain,
        "total_candidates": 0,
        "items": [],
    }


def _rank_eligible_top_networks(
    *,
    active_by_id: dict[int, dict],
    root_ids: set[int],
    has_stats: bool,
    stats_by_id: dict[int, dict],
    assertion_domains_by_network: dict[int, set[str]],
    suggested_plans_by_network: dict[int, set[str]],
    query: CompanyTopNetworksQuery,
) -> list[dict]:
    """Filter active company networks and rank eligible entries by office NPI coverage."""
    eligible_entries: list[dict] = []
    for nid in sorted(active_by_id):
        meta_by_key = active_by_id[nid]
        stats_by_key = stats_by_id.get(nid, {})
        office_npi_count = int(stats_by_key.get("office_npi_count", 0))
        network_states = list(stats_by_key.get("states", ()))
        candidate = TopNetworkCandidate(
            display_name=meta_by_key["display_name"],
            benefit_codes=tuple(meta_by_key["benefit_codes"]),
            has_root_binding=(nid in root_ids),
            office_npi_count=office_npi_count,
            has_stats=has_stats,
            assertion_domains=frozenset(assertion_domains_by_network.get(nid, set())),
            states=tuple(network_states),
        )
        if not is_top_network_candidate_eligible(candidate, query):
            continue
        eligible_entries.append(
            {
                "network_id": nid,
                "display_name": meta_by_key["display_name"],
                "benefit_codes": sorted(set(meta_by_key["benefit_codes"])),
                "office_npi_count": office_npi_count,
                "total_npi_count": int(stats_by_key.get("total_npi_count", 0)),
                "unique_location_count": int(stats_by_key.get("unique_location_count", 0)),
                "state_count": int(stats_by_key.get("state_count", 0)),
                "states": network_states,
                "suggested_for_plan_ids": sorted(suggested_plans_by_network.get(nid, set())),
            }
        )
    eligible_entries.sort(
        key=lambda entry: (
            -entry["office_npi_count"],
            -entry["unique_location_count"],
            entry["network_id"],
        )
    )
    return eligible_entries


@dataclass(frozen=True)
class _CompanyTopNetworksContext:
    manifest: object
    control: str
    revision: int
    coordinates: object


async def _evaluate_active_company_networks(
    connection,
    ctx: _CompanyTopNetworksContext,
    active_by_id: dict[int, dict],
    assertion_domains_by_network: dict[int, set[str]],
    suggested_plans_by_network: dict[int, set[str]],
    query: CompanyTopNetworksQuery,
) -> list[dict]:
    """Load root bindings and stats for active company networks, then filter and rank them."""
    active_ids = sorted(active_by_id)
    root_ids = await _root_office_network_ids(
        connection,
        active_ids=active_ids,
        revision=ctx.revision,
        control=ctx.control,
        coordinates=ctx.coordinates,
    )
    has_stats, stats_by_id = await _load_network_stats_by_id(connection, ctx.manifest, active_ids)
    return _rank_eligible_top_networks(
        active_by_id=active_by_id,
        root_ids=root_ids,
        has_stats=has_stats,
        stats_by_id=stats_by_id,
        assertion_domains_by_network=assertion_domains_by_network,
        suggested_plans_by_network=suggested_plans_by_network,
        query=query,
    )


async def read_company_top_networks(
    connection,
    query: CompanyTopNetworksQuery,
    *,
    excluded_network_ids=(),
    organization_policy: RegistryOrganizationVisibility | None = None,
    control_schema: str | None = None,
    manifest=None,
) -> dict:
    """Read one visible company's top active office-backed canonical networks."""
    if manifest is None:
        raise RegistryNetworkCatalogError("registry_network_catalog_source_changed")
    excluded_ids = set(catalog_exclusions(excluded_network_ids))
    if organization_policy is not None and query.company_id in organization_policy.excluded_company_ids:
        raise RegistryNetworkCatalogError("registry_network_catalog_detail_denied")

    schema = control_schema or registry_schema()
    ctx = _CompanyTopNetworksContext(
        manifest=manifest,
        control=storage_identifier(schema),
        revision=manifest.approved_custom_revision,
        coordinates=await _catalog_coordinates(connection, manifest, schema),
    )
    await _ensure_company_visible(
        connection, control=ctx.control, revision=ctx.revision, company_id=query.company_id, coordinates=ctx.coordinates
    )
    candidate_ids, assertion_domains_by_network, suggested_plans_by_network = await _load_company_linked_candidates(
        connection,
        control=ctx.control,
        revision=ctx.revision,
        company_id=query.company_id,
        coordinates=ctx.coordinates,
        excluded_ids=excluded_ids,
    )
    if not candidate_ids:
        return _empty_top_networks_response(manifest, ctx.revision, query)
    active_by_id = await _load_active_network_metadata(
        connection,
        control=ctx.control,
        revision=ctx.revision,
        ordered_ids=sorted(candidate_ids),
        coordinates=ctx.coordinates,
    )
    if not active_by_id:
        return _empty_top_networks_response(manifest, ctx.revision, query)
    eligible_entries = await _evaluate_active_company_networks(
        connection, ctx, active_by_id, assertion_domains_by_network, suggested_plans_by_network, query
    )
    return {
        "generation": str(manifest.generation_id),
        "approved_custom_revision": str(ctx.revision),
        "company_id": query.company_id,
        "benefit_domain": query.benefit_domain,
        "total_candidates": len(eligible_entries),
        "items": eligible_entries[: query.limit],
    }


async def _root_office_network_ids(
    connection,
    *,
    active_ids: list[int],
    revision: int,
    control: str,
    coordinates,
) -> set[int]:
    """Return network IDs with at least one root office-backed binding or purely manual membership."""
    manual_rows = await connection.fetch(
        f"SELECT DISTINCT (record_json->>'network_id')::integer AS network_id, "
        f"record_json->>'source_system' AS source_system, "
        f"record_json->'source_scope_json' AS scope_json "
        f"FROM ONLY {control}.registry_approved_record "
        f"WHERE approved_revision=$1 AND record_kind='network_binding' "
        f"AND record_json->'archived'='false'::jsonb "
        f"AND (record_json->>'network_id')::integer = ANY($2::integer[])",
        revision,
        active_ids,
    )
    all_bound_ids: set[int] = set()
    root_ids: set[int] = set()
    for binding_row in manual_rows:
        nid = int(binding_row["network_id"])
        all_bound_ids.add(nid)
        if _is_root_office_binding(binding_row["source_system"], binding_row["scope_json"]):
            root_ids.add(nid)

    if coordinates is not None:
        _, catalog_schema, metadata_generation, _ = coordinates
        cat_rows = await connection.fetch(
            f"SELECT DISTINCT network_id, "
            f"document_json->>'source_system' AS source_system, "
            f"document_json->'source_scope' AS scope_json "
            f"FROM {catalog_schema}.registry_fhir_catalog_binding "
            f"WHERE metadata_generation=$1 AND network_id=ANY($2::integer[])",
            metadata_generation,
            active_ids,
        )
        for binding_row in cat_rows:
            nid = int(binding_row["network_id"])
            all_bound_ids.add(nid)
            if _is_root_office_binding(binding_row["source_system"], binding_row["scope_json"]):
                root_ids.add(nid)

    for nid in active_ids:
        if nid not in all_bound_ids:
            root_ids.add(nid)
    return root_ids


def _is_root_office_binding(source_system: str | None, scope_json) -> bool:
    if source_system == "ptg":
        return False
    parsed_by_key = scope_json
    if isinstance(parsed_by_key, str):
        try:
            parsed_by_key = json.loads(parsed_by_key)
        except ValueError:
            parsed_by_key = {}
    if isinstance(parsed_by_key, dict):
        if parsed_by_key.get("kind") == PLAN_TIER_KIND or "network_tier" in parsed_by_key:
            return False
        if "insurance_plan_id" in parsed_by_key:
            return False
    return True
