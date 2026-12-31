# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Replace legacy office associations with exact approved membership facts."""

import json
import re
from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy import text

from api.network_address_scope import (
    _network_scope_claim,
    _request_selector,
    canonical_network_read,
    current_network_address_scope,
    scoped_address_parameters,
    scoped_address_relation_sql,
)
from api.network_canonical_office_promotion import (
    bind_promoted_office_members,
    current_promoted_office_members,
)
from api.npi_address_alias_hydration import bind_merged_office_location_keys, current_merged_office_location_keys
from api.npi_address_site_collapse import (
    bind_merged_office_address_keys,
    current_merged_office_address_keys,
    rollup_merged_office_memberships,
)
from db.registry_schema import registry_schema
from process.network_address_projection import _identifier
from process.network_serving_read import PinnedNetworkServingManifest
from process.registry_effective_network_catalog import current_catalog_networks_sql
from process.registry_network_catalog_read import RegistryNetworkCatalogError, _closed_json

MAX_METADATA_BYTES = 32 * 1024 * 1024
MAX_MEMBERSHIP_FACTS = 100_000
_LEGACY_ASSOCIATIONS = {
    "aca_plan_array",
    "aca_network_array",
    "ptg_plan_array",
    "ptg_source_array",
    "group_plan_array",
    "plans_network_array",
    "canonical_network_ids",
    "source_record_ids",
    "phone_source_record_ids",
    "provider_directory_sources",
    "mrf_sources",
    "mrf_source_count",
    "network_refs",
    "insurance_plan_refs",
    "network_tier",
    "network_key_id",
    "plan_scope",
    "network_memberships",
}
_FACT_FIELDS = {"npi", "address_key", "network_id", "provider_system", "provider_id", "location_id", "evidence_id"}
_APPROVED_FACT_ROWS = """fact_rows AS MATERIALIZED (
 SELECT member.* FROM member_rows member
 JOIN {control}.registry_approved_record network ON network.approved_revision=:metadata_revision
 AND network.record_kind='network' AND network.record_key=member.network_id::text
 AND network.record_json->'archived'='false'::jsonb
 AND jsonb_typeof(network.record_json->'network_id')='number'
 AND network.record_json->>'network_id'=member.network_id::text
 LIMIT :metadata_fact_limit
)"""
# Probe the pinned catalogue once for this page's networks; joining the relation scans every catalogue network.
_PINNED_FACT_ROWS = """active_networks AS MATERIALIZED (
 SELECT network.network_id
 FROM (SELECT coalesce(array_agg(DISTINCT network_id),CAST('{{}}' AS integer[])) AS ids FROM member_rows) needed
 JOIN LATERAL (SELECT network_id,archived,approved_revision FROM {networks} selected
   WHERE selected.network_id=ANY(needed.ids) OFFSET 0) network
 ON network.approved_revision=:metadata_revision AND NOT network.archived
), fact_rows AS MATERIALIZED (
 SELECT member.* FROM member_rows member
 WHERE member.network_id IN (SELECT network_id FROM active_networks)
 LIMIT :metadata_fact_limit
)"""
_READ_SQL = """WITH requested_offices AS MATERIALIZED (
 SELECT * FROM unnest(CAST(:metadata_npis AS bigint[]),CAST(:metadata_address_keys AS uuid[]))
 AS requested(npi,address_key)
), offices AS MATERIALIZED (
 SELECT DISTINCT requested.npi,address.address_key,binding.provider_system,binding.provider_id,binding.location_id
 FROM requested_offices requested
 JOIN LATERAL (
  SELECT address.address_key,address.location_key,address.entity_type,address.entity_id
  FROM {addresses} address
  WHERE address.address_key=requested.address_key
    AND coalesce(address.npi,address.inferred_npi)=requested.npi
  OFFSET 0
 ) address ON true
 JOIN {candidate}.provider_location_binding binding
 ON binding.location_key=address.location_key
  AND binding.entity_type=address.entity_type
  AND binding.entity_id=address.entity_id
), member_rows AS MATERIALIZED (
 SELECT DISTINCT office.npi,office.address_key::text AS address_key,member.network_id,member.provider_system,
   member.provider_id,member.location_id::text AS location_id,member.evidence_id
 FROM offices office JOIN {candidate}.network_membership member
 ON member.provider_system=office.provider_system
  AND member.provider_id=office.provider_id
  AND member.location_id=office.location_id
 WHERE NOT member.network_id=ANY(CAST(:metadata_excluded AS integer[]))
 AND (CAST(:metadata_selected AS integer[]) IS NULL OR member.network_id=ANY(CAST(:metadata_selected AS integer[])))
), {fact_rows}, documents AS MATERIALIZED (SELECT to_jsonb(fact_rows) AS document FROM fact_rows), bounds AS (
 SELECT count(*)<=:metadata_max_facts AND
 coalesce(sum(octet_length(document::text)+2),0)+2<=:metadata_max_bytes AS bounded FROM documents
)
SELECT bounded,CASE WHEN bounded THEN
 (SELECT coalesce(jsonb_agg(document ORDER BY document::text),'[]'::jsonb)::text FROM documents)
 END AS facts_json FROM bounds"""

_FACTORED_READ_SQL = _READ_SQL.replace(
    """member_rows AS MATERIALIZED (
 SELECT DISTINCT office.npi,office.address_key::text AS address_key,member.network_id,member.provider_system,
   member.provider_id,member.location_id::text AS location_id,member.evidence_id
 FROM offices office JOIN {candidate}.network_membership member
 ON member.provider_system=office.provider_system
  AND member.provider_id=office.provider_id
  AND member.location_id=office.location_id
 WHERE NOT member.network_id=ANY(CAST(:metadata_excluded AS integer[]))
 AND (CAST(:metadata_selected AS integer[]) IS NULL OR member.network_id=ANY(CAST(:metadata_selected AS integer[])))
)""",
    """member_rows AS MATERIALIZED (
 SELECT DISTINCT office.npi,office.address_key::text AS address_key,net.network_id,member.provider_system,
   member.provider_id,member.location_id::text AS location_id,
   encode(sha256(convert_to(concat_ws(':','factored',member.network_set_id,net.network_id,
     member.provider_system,member.provider_id,member.location_id),'UTF8')),'hex') AS evidence_id
 FROM offices office
 JOIN ONLY {candidate}.network_office_membership member
 ON member.provider_system=office.provider_system
  AND member.provider_id=office.provider_id
  AND member.location_id=office.location_id
 JOIN ONLY {candidate}.network_set_dict nset ON nset.network_set_id=member.network_set_id
 CROSS JOIN LATERAL unnest(nset.network_ids) AS net(network_id)
 WHERE NOT net.network_id=ANY(CAST(:metadata_excluded AS integer[]))
 AND (CAST(:metadata_selected AS integer[]) IS NULL OR net.network_id=ANY(CAST(:metadata_selected AS integer[])))
)""",
    1,
)


def _with_location_key_scope(template_sql: str) -> str:
    """Restrict requested_offices membership expansion and preserve physical location_key provenance."""
    scoped = (
        template_sql.replace(
            "SELECT * FROM unnest(CAST(:metadata_npis AS bigint[]),CAST(:metadata_address_keys AS uuid[]))\n"
            " AS requested(npi,address_key)",
            "SELECT * FROM unnest(CAST(:metadata_npis AS bigint[]),CAST(:metadata_address_keys AS uuid[]),"
            "CAST(:metadata_location_keys AS text[]))\n"
            " AS requested(npi,address_key,location_key)",
            1,
        )
        .replace(
            "SELECT DISTINCT requested.npi,address.address_key,binding.provider_system,binding.provider_id,binding.location_id",
            "SELECT DISTINCT requested.npi,address.address_key,address.location_key,"
            "binding.provider_system,binding.provider_id,binding.location_id",
            1,
        )
        .replace(
            "AND coalesce(address.npi,address.inferred_npi)=requested.npi",
            "AND coalesce(address.npi,address.inferred_npi)=requested.npi\n"
            "    AND (requested.location_key IS NULL OR address.location_key=requested.location_key)",
            1,
        )
    )
    if "SELECT DISTINCT office.npi,office.address_key::text AS address_key,member.network_id," in scoped:
        return scoped.replace(
            "SELECT DISTINCT office.npi,office.address_key::text AS address_key,member.network_id,",
            "SELECT DISTINCT office.npi,office.address_key::text AS address_key,office.location_key,member.network_id,",
            1,
        )
    return scoped.replace(
        "SELECT DISTINCT office.npi,office.address_key::text AS address_key,net.network_id,",
        "SELECT DISTINCT office.npi,office.address_key::text AS address_key,office.location_key,net.network_id,",
        1,
    )


_LOCATION_SCOPED_READ_SQL = _with_location_key_scope(_READ_SQL)
_LOCATION_SCOPED_FACTORED_READ_SQL = _with_location_key_scope(_FACTORED_READ_SQL)


def _unavailable():
    return RegistryNetworkCatalogError("registry_network_catalog_source_unavailable")


def _addresses(detail_by_field):
    rows = detail_by_field.get("address_list", [])
    groups = detail_by_field.get("address_groups", [])
    if type(rows) is not list or type(groups) is not list:
        raise _unavailable()
    rows = list(rows)
    if "address_key" in detail_by_field:
        rows.append(detail_by_field)
    for group in groups:
        if type(group) is not dict or type(group.get("members")) is not list:
            raise _unavailable()
        rows.extend(group["members"])
    if any(type(row) is not dict for row in rows):
        raise _unavailable()
    return rows


def _address_key(address, *, selected):
    value = address.get("address_key")
    if value in (None, "") and not selected:
        return None
    try:
        parsed = value if isinstance(value, UUID) else UUID(value) if type(value) is str else None
    except ValueError:
        parsed = None
    if parsed is None or not parsed.int or type(value) is str and str(parsed) != value:
        raise _unavailable()
    return str(parsed)


def _bounded_text(value):
    return (
        type(value) is str
        and value.strip() == value
        and bool(value)
        and len(value.encode("utf-8")) <= 1024
        and not any(ord(character) < 32 or ord(character) == 127 for character in value)
    )


def _parse_membership_facts(document, office_keys, scope, include_evidence, *, expect_location_key: bool = False):
    if type(document) is not str or len(document.encode("utf-8")) > MAX_METADATA_BYTES:
        raise _unavailable()
    try:
        fact_rows = json.loads(document)
    except (ValueError, RecursionError) as error:
        raise _unavailable() from error
    if type(fact_rows) is not list or len(fact_rows) > MAX_MEMBERSHIP_FACTS:
        raise _unavailable()
    expected_fields = (_FACT_FIELDS | {"location_key"}) if expect_location_key else _FACT_FIELDS
    evidence_ids_by_office_and_membership = {}
    matched_locations: set[tuple[int, str, str]] = set()
    for fact_by_field in fact_rows:
        if type(fact_by_field) is not dict or set(fact_by_field) != expected_fields:
            raise _unavailable()
        network_id = fact_by_field["network_id"]
        npi = fact_by_field["npi"]
        address_key = _address_key(fact_by_field, selected=True)
        if (
            type(npi) is not int
            or not 0 <= npi <= 9999999999
            or (npi, address_key) not in office_keys
            or type(network_id) is not int
            or not 1 <= network_id <= 2147483647
            or network_id in (scope.excluded_network_ids or ())
            or scope.network_ids is not None
            and network_id not in scope.network_ids
            or fact_by_field["provider_system"] not in ("npi", "provider_directory", "manual")
            or not _bounded_text(fact_by_field["provider_id"])
            or not _bounded_text(fact_by_field["evidence_id"])
            or fact_by_field["provider_system"] == "npi"
            and fact_by_field["provider_id"] != f"{npi:010d}"
        ):
            raise _unavailable()
        if expect_location_key:
            loc_key = fact_by_field["location_key"]
            if not _bounded_text(loc_key):
                raise _unavailable()
            matched_locations.add((npi, address_key, loc_key))
        _address_key({"address_key": fact_by_field["location_id"]}, selected=True)
        membership_values = tuple(
            fact_by_field[field] for field in ("network_id", "provider_system", "provider_id", "location_id")
        )
        evidence_ids = evidence_ids_by_office_and_membership.setdefault((npi, address_key), {}).setdefault(
            membership_values, set()
        )
        evidence_ids.add(fact_by_field["evidence_id"])
    memberships_by_office = {
        office_key: [
            dict(zip(("network_id", "provider_system", "provider_id", "location_id"), membership_values, strict=True))
            | ({"evidence_ids": sorted(evidence_ids)} if include_evidence else {})
            for membership_values, evidence_ids in sorted(evidence_ids_by_membership.items())
        ]
        for office_key, evidence_ids_by_membership in evidence_ids_by_office_and_membership.items()
    }
    return memberships_by_office, (matched_locations if expect_location_key else None)


def _membership_map(document, office_keys, scope, include_evidence):
    memberships_by_office, _matched = _parse_membership_facts(document, office_keys, scope, include_evidence)
    return memberships_by_office


def _office_copies(provider_rows, scope):
    if len(provider_rows) > MAX_MEMBERSHIP_FACTS:
        raise RegistryNetworkCatalogError("registry_network_catalog_response_bounds")
    copies_by_office = {}
    address_count = 0
    for provider_by_field in provider_rows:
        if (
            type(provider_by_field) is not dict
            or type(provider_by_field.get("npi")) is not int
            or not 0 <= provider_by_field["npi"] <= 9999999999
        ):
            raise _unavailable()
        addresses = _addresses(provider_by_field)
        address_count += len(addresses)
        if address_count > MAX_MEMBERSHIP_FACTS:
            raise RegistryNetworkCatalogError("registry_network_catalog_response_bounds")
        for address in addresses:
            address_key = _address_key(
                address, selected=scope.network_ids is not None and scope.legacy_checksums is None
            )
            if address_key is not None:
                office_key = (provider_by_field["npi"], address_key)
                copies_by_office[office_key] = copies_by_office.get(office_key, 0) + 1
    return copies_by_office, address_count


def _membership_request_arrays(ordered_office_keys, allowed_location_keys_by_office):
    """Build parallel (npis, address_keys, location_keys_or_none) binds for membership reads."""
    if not allowed_location_keys_by_office:
        return [npi for npi, _ in ordered_office_keys], [ak for _, ak in ordered_office_keys], None
    req_npis = []
    req_aks = []
    req_lks = []
    for npi, address_key in ordered_office_keys:
        allowed_lks = allowed_location_keys_by_office.get((npi, address_key))
        if allowed_lks:
            for location_key in allowed_lks:
                req_npis.append(npi)
                req_aks.append(address_key)
                req_lks.append(location_key)
        else:
            req_npis.append(npi)
            req_aks.append(address_key)
            req_lks.append(None)
    return req_npis, req_aks, req_lks


def _membership_read_statement(manifest, scope, *, has_location_scope: bool) -> str:
    """Build the SQL query reading bounded membership facts for requested offices."""
    networks = current_catalog_networks_sql()
    fact_rows = (
        _PINNED_FACT_ROWS.format(networks=networks)
        if networks is not None
        else _APPROVED_FACT_ROWS.format(control=_identifier(registry_schema()))
    )
    office_columns = ("npi", "inferred_npi", "address_key", "location_key", "entity_type", "entity_id")
    if scope.legacy_checksums is not None:
        office_columns += ("plans_network_array",)
    if has_location_scope:
        read_template = (
            _LOCATION_SCOPED_FACTORED_READ_SQL if manifest.is_factored_membership else _LOCATION_SCOPED_READ_SQL
        )
    else:
        read_template = _FACTORED_READ_SQL if manifest.is_factored_membership else _READ_SQL
    return read_template.format(
        addresses=scoped_address_relation_sql(
            "mrf.entity_address_unified", location_lookup=True, columns=office_columns
        ),
        candidate=_identifier(manifest.schema_name),
        fact_rows=fact_rows,
    )


async def _read_memberships(
    session,
    manifest,
    copies_by_office,
    scope,
    include_evidence,
    *,
    allowed_location_keys_by_office=None,
    return_matched_locations: bool = False,
):
    """Query bounded membership facts and optionally return exact matched (npi, address_key, location_key) triples."""
    memberships_by_office = {}
    matched_locations: set[tuple[int, str, str]] | None = None
    if copies_by_office:
        ordered_office_keys = sorted(copies_by_office)
        req_npis, req_aks, req_lks = _membership_request_arrays(ordered_office_keys, allowed_location_keys_by_office)
        raw_params_by_name = {
            "metadata_npis": req_npis,
            "metadata_address_keys": req_aks,
            "metadata_revision": manifest.approved_custom_revision,
            "metadata_excluded": list(scope.excluded_network_ids or ()),
            "metadata_selected": (
                list(getattr(scope, "effective_standard_network_ids", scope.network_ids) or ())
                if scope.network_ids is not None
                else None
            ),
            "metadata_fact_limit": MAX_MEMBERSHIP_FACTS + 1,
            "metadata_max_facts": MAX_MEMBERSHIP_FACTS,
            "metadata_max_bytes": MAX_METADATA_BYTES,
        }
        if req_lks is not None:
            raw_params_by_name["metadata_location_keys"] = req_lks
        statement = _membership_read_statement(manifest, scope, has_location_scope=req_lks is not None)
        summary_by_field = (
            (await session.execute(text(statement), scoped_address_parameters(raw_params_by_name)))
            .mappings()
            .one_or_none()
        )
        if summary_by_field is None or summary_by_field["bounded"] is not True:
            raise RegistryNetworkCatalogError("registry_network_catalog_response_bounds")
        memberships_by_office, matched_locations = _parse_membership_facts(
            summary_by_field["facts_json"],
            copies_by_office,
            scope,
            include_evidence,
            expect_location_key=req_lks is not None,
        )
    if return_matched_locations:
        return memberships_by_office, matched_locations
    return memberships_by_office


def _append_unmatched_member_entries(
    unmatched_offices: list[tuple[int, str, str | None]],
    provider_npi: int,
    address_key: str,
    loc_key: str | None,
    *,
    member_keys: Sequence[str],
    memberships_by_office: Mapping[tuple[int, str], object],
    location_lookup: Mapping[tuple[int, str], Sequence[str]],
    matched_locations: set[tuple[int, str, str]] | None = None,
) -> None:
    for member_key in member_keys:
        member_locs = location_lookup.get((provider_npi, member_key))
        if member_locs and matched_locations is not None:
            for allowed_loc in member_locs:
                if (provider_npi, member_key, allowed_loc) not in matched_locations:
                    unmatched_offices.append((provider_npi, member_key, allowed_loc))
            continue
        if memberships_by_office.get((provider_npi, member_key)):
            continue
        if member_locs:
            unmatched_offices.extend((provider_npi, member_key, allowed_loc) for allowed_loc in member_locs)
        else:
            unmatched_offices.append((provider_npi, member_key, loc_key if member_key == address_key else None))


@dataclass(frozen=True)
class _OfficeVerificationState:
    merged_lookup: Mapping[tuple[int, str], Sequence[str]]
    promoted_lookup: Mapping[tuple[int, str], Sequence[str]]
    location_lookup: Mapping[tuple[int, str], Sequence[str]]
    memberships_by_office: Mapping[tuple[int, str], object]
    matched_locations: set[tuple[int, str, str]] | None


def _verify_office_memberships(
    provider_npi: int,
    address: Mapping[str, Any],
    *,
    is_selected: bool,
    state: _OfficeVerificationState,
    unmatched_offices: list[tuple[int, str, str | None]],
) -> None:
    address_key = _address_key(address, selected=is_selected)
    if address_key is None:
        return
    promoted_members = state.promoted_lookup.get((provider_npi, address_key))
    member_keys = (
        promoted_members if promoted_members else state.merged_lookup.get((provider_npi, address_key), (address_key,))
    )
    raw_loc = address.get("location_key")
    loc_key = raw_loc.strip() if isinstance(raw_loc, str) and raw_loc.strip() else None
    _append_unmatched_member_entries(
        unmatched_offices,
        provider_npi,
        address_key,
        loc_key,
        member_keys=member_keys,
        memberships_by_office=state.memberships_by_office,
        location_lookup=state.location_lookup,
        matched_locations=state.matched_locations,
    )


async def _verify_selected_po_metadata(
    session,
    scope,
    provider_rows,
    memberships_by_office,
    *,
    active_merged_by_office=None,
    allowed_location_keys_by_office=None,
    matched_locations=None,
):
    """Fail closed if any unmatched selected office (including collapsed aliases) or addressless PO provider lacks verified PO provenance."""
    unmatched_offices: list[tuple[int, str, str | None]] = []
    zero_address_npis: list[int] = []
    state = _OfficeVerificationState(
        merged_lookup=active_merged_by_office or {},
        promoted_lookup=current_promoted_office_members(),
        location_lookup=allowed_location_keys_by_office or {},
        memberships_by_office=memberships_by_office,
        matched_locations=matched_locations,
    )
    for provider_by_field in provider_rows:
        provider_npi = provider_by_field["npi"]
        addresses = _addresses(provider_by_field)
        if not addresses:
            zero_address_npis.append(provider_npi)
            continue
        for address in addresses:
            _verify_office_memberships(
                provider_npi,
                address,
                is_selected=True,
                state=state,
                unmatched_offices=unmatched_offices,
            )
    if unmatched_offices:
        if not getattr(scope, "has_provider_only", False):
            raise _unavailable()
        from api.network_provider_only_scope import has_verified_provider_only_offices

        if not await has_verified_provider_only_offices(session, scope, unmatched_offices):
            raise _unavailable()
    if zero_address_npis:
        remaining_zero_npis = list(zero_address_npis)
        if getattr(scope, "has_custom_networks", False):
            from api.custom_network_read_scope import fetch_custom_member_npis

            custom_members = await fetch_custom_member_npis(session, scope.custom_scope, remaining_zero_npis)
            remaining_zero_npis = [npi for npi in remaining_zero_npis if npi not in custom_members]
        if remaining_zero_npis and getattr(scope, "has_provider_only", False):
            from api.network_provider_only_scope import has_verified_zero_address_members

            if not await has_verified_zero_address_members(session, scope, remaining_zero_npis):
                raise _unavailable()


def _expand_non_promoted_office_keys(
    office_key: tuple[int, str],
    copies: int,
    merged_by_office: Mapping[tuple[int, str], Sequence[str]],
    expanded_copies_by_office: dict[tuple[int, str], int],
    active_merged_by_office: dict[tuple[int, str], tuple[str, ...]],
) -> None:
    provider_npi, winner_key = office_key
    expanded_copies_by_office[office_key] = copies
    raw_merged_keys = merged_by_office.get(office_key)
    if not raw_merged_keys or len(raw_merged_keys) <= 1:
        return
    validated_keys = tuple(
        dict.fromkeys(
            [winner_key] + [_address_key({"address_key": alias_key}, selected=True) for alias_key in raw_merged_keys]
        )
    )
    if len(validated_keys) <= 1:
        return
    active_merged_by_office[office_key] = validated_keys
    for alias_key in validated_keys[1:]:
        expanded_copies_by_office[(provider_npi, alias_key)] = expanded_copies_by_office.get(
            (provider_npi, alias_key), 1
        )


def _expanded_office_keys(copies_by_office, merged_by_office, promoted_by_office=None):
    promoted_lookup = promoted_by_office or {}
    if not merged_by_office and not promoted_lookup:
        if len(copies_by_office) > MAX_MEMBERSHIP_FACTS:
            raise RegistryNetworkCatalogError("registry_network_catalog_response_bounds")
        return copies_by_office, {}
    expanded_copies_by_office = {}
    active_merged_by_office = {}
    for office_key, copies in copies_by_office.items():
        provider_npi, winner_key = office_key
        promoted_members = promoted_lookup.get(office_key)
        if promoted_members:
            validated_members = tuple(
                dict.fromkeys(_address_key({"address_key": alias_key}, selected=True) for alias_key in promoted_members)
            )
            if not validated_members:
                raise _unavailable()
            active_merged_by_office[office_key] = tuple(dict.fromkeys([winner_key, *validated_members]))
            for alias_key in validated_members:
                expanded_copies_by_office[(provider_npi, alias_key)] = expanded_copies_by_office.get(
                    (provider_npi, alias_key), copies
                )
        else:
            _expand_non_promoted_office_keys(
                office_key, copies, merged_by_office, expanded_copies_by_office, active_merged_by_office
            )
        if len(expanded_copies_by_office) > MAX_MEMBERSHIP_FACTS:
            raise RegistryNetworkCatalogError("registry_network_catalog_response_bounds")
    return expanded_copies_by_office, active_merged_by_office


async def _read_standard_projected_memberships(
    session, manifest, query_copies_by_office, scope, *, include_evidence, allowed_location_keys_by_office
):
    is_custom_only = bool(getattr(scope, "is_custom_only", False))
    has_custom = bool(getattr(scope, "has_custom_networks", False) or getattr(scope, "has_unfiltered_custom", False))
    if is_custom_only or bool(getattr(scope, "is_standard_pure_provider_only", False) and has_custom):
        return {}, None
    if allowed_location_keys_by_office:
        return await _read_memberships(
            session,
            manifest,
            query_copies_by_office,
            scope,
            include_evidence,
            allowed_location_keys_by_office=allowed_location_keys_by_office,
            return_matched_locations=True,
        )
    return await _read_memberships(session, manifest, query_copies_by_office, scope, include_evidence), None


async def _merge_custom_projected_memberships(
    session, scope, query_copies_by_office, raw_memberships, *, include_evidence, location_match_state
):
    from api.custom_network_read_scope import fetch_custom_npi_memberships_map, merge_membership_maps

    allowed_location_keys_by_office, matched_locations = location_match_state
    custom_memberships = await fetch_custom_npi_memberships_map(
        session,
        scope.custom_scope,
        query_copies_by_office,
        include_evidence=include_evidence,
        unfiltered=bool(getattr(scope, "has_unfiltered_custom", False)),
    )
    if not custom_memberships:
        return raw_memberships
    merged_memberships = merge_membership_maps(raw_memberships, custom_memberships)
    if matched_locations is not None:
        for office_key in custom_memberships:
            for allowed_loc in (allowed_location_keys_by_office or {}).get(office_key, ()):
                matched_locations.add((*office_key, allowed_loc))
    return merged_memberships


async def _read_projected_memberships(
    session, manifest, provider_rows, copies_by_office, scope, *, include_evidence, merged_address_keys_by_office
):
    """Read verified membership facts for visible, merged, and promoted offices and roll them up."""
    merged_by_office = (
        merged_address_keys_by_office
        if merged_address_keys_by_office is not None
        else current_merged_office_address_keys()
    )
    allowed_location_keys_by_office = current_merged_office_location_keys() or None
    promoted_by_office = current_promoted_office_members() or None
    query_copies_by_office, active_merged_by_office = _expanded_office_keys(
        copies_by_office, merged_by_office, promoted_by_office
    )
    if getattr(scope, "is_pure_provider_only", False):
        if scope.network_ids is not None and scope.legacy_checksums is None:
            await _verify_selected_po_metadata(
                session,
                scope,
                provider_rows,
                {},
                active_merged_by_office=active_merged_by_office,
                allowed_location_keys_by_office=allowed_location_keys_by_office,
            )
        return {}
    raw_memberships, matched_locations = await _read_standard_projected_memberships(
        session,
        manifest,
        query_copies_by_office,
        scope,
        include_evidence=include_evidence,
        allowed_location_keys_by_office=allowed_location_keys_by_office,
    )
    if getattr(scope, "has_custom_networks", False) or getattr(scope, "has_unfiltered_custom", False):
        raw_memberships = await _merge_custom_projected_memberships(
            session,
            scope,
            query_copies_by_office,
            raw_memberships,
            include_evidence=include_evidence,
            location_match_state=(allowed_location_keys_by_office, matched_locations),
        )
    if scope.network_ids is not None and scope.legacy_checksums is None:
        await _verify_selected_po_metadata(
            session,
            scope,
            provider_rows,
            raw_memberships,
            active_merged_by_office=active_merged_by_office,
            allowed_location_keys_by_office=allowed_location_keys_by_office,
            matched_locations=matched_locations,
        )
    if not active_merged_by_office:
        return raw_memberships
    return rollup_merged_office_memberships(
        raw_memberships, copies_by_office, active_merged_by_office, include_evidence=include_evidence
    )


async def project_managed_collection_metadata(
    session,
    manifest,
    provider_rows,
    *,
    include_sources,
    include_evidence,
    merged_address_keys_by_office=None,
):
    """Use the caller's verified snapshot and row scope; never infer by address alone."""
    scope = current_network_address_scope()
    if (
        type(manifest) is not PinnedNetworkServingManifest
        or scope is None
        or scope.manifest != manifest
        or not session.in_transaction()
        or not scope.access_scope_sha256
        or type(provider_rows) is not list
        or type(include_sources) is not bool
        or type(include_evidence) is not bool
    ):
        raise _unavailable()
    copies_by_office, address_count = _office_copies(provider_rows, scope)
    memberships_by_office = await _read_projected_memberships(
        session,
        manifest,
        provider_rows,
        copies_by_office,
        scope,
        include_evidence=include_evidence,
        merged_address_keys_by_office=merged_address_keys_by_office,
    )
    membership_count = 0
    metadata_bytes = 2 + 4 * address_count
    for office_key, copies in copies_by_office.items():
        memberships = memberships_by_office.get(office_key, [])
        membership_count += copies * len(memberships)
        metadata_bytes += copies * (
            len(json.dumps(memberships, ensure_ascii=False, separators=(",", ":")).encode("utf-8")) - 2
        )
        if membership_count > MAX_MEMBERSHIP_FACTS or metadata_bytes > MAX_METADATA_BYTES:
            raise RegistryNetworkCatalogError("registry_network_catalog_response_bounds")
    projected_rows = deepcopy(provider_rows)
    for provider_by_field in projected_rows:
        addresses = _addresses(provider_by_field)
        for key in _LEGACY_ASSOCIATIONS:
            provider_by_field.pop(key, None)
        for address in addresses:
            for key in _LEGACY_ASSOCIATIONS:
                address.pop(key, None)
            address_key = _address_key(
                address, selected=scope.network_ids is not None and scope.legacy_checksums is None
            )
            address_memberships = memberships_by_office.get((provider_by_field["npi"], address_key), [])
            address["network_memberships"] = deepcopy(address_memberships)
    return projected_rows


async def project_managed_detail_metadata(
    session,
    manifest,
    npi,
    detail_by_field,
    *,
    include_sources,
    include_evidence,
    merged_address_keys_by_office=None,
):
    """Keep the detail contract while sharing the collection's exact office projection."""
    if (
        type(npi) is not str
        or re.fullmatch(r"[0-9]{10}", npi) is None
        or type(detail_by_field) is not dict
        or type(detail_by_field.get("npi")) is not int
        or detail_by_field["npi"] != int(npi)
    ):
        raise _unavailable()
    return (
        await project_managed_collection_metadata(
            session,
            manifest,
            [detail_by_field],
            include_sources=include_sources,
            include_evidence=include_evidence,
            merged_address_keys_by_office=merged_address_keys_by_office,
        )
    )[0]


def _collect_unfiltered_office_copies(provider_rows):
    copies_by_office = {}
    for provider_by_field in provider_rows:
        if type(provider_by_field) is not dict or type(provider_by_field.get("npi")) is not int:
            continue
        for address in _addresses(provider_by_field):
            address_key = _address_key(address, selected=False)
            if address_key is not None:
                office_key = (provider_by_field["npi"], address_key)
                copies_by_office[office_key] = copies_by_office.get(office_key, 0) + 1
    return copies_by_office


def _attach_unfiltered_custom_memberships(provider_rows, memberships_by_office):
    from api.custom_network_read_scope import merge_membership_maps

    projected_rows = deepcopy(provider_rows)
    for provider_by_field in projected_rows:
        if type(provider_by_field) is not dict or type(provider_by_field.get("npi")) is not int:
            continue
        provider_npi = provider_by_field["npi"]
        for address in _addresses(provider_by_field):
            address_key = _address_key(address, selected=False)
            if address_key is None:
                continue
            custom_entries = memberships_by_office.get((provider_npi, address_key))
            if not custom_entries:
                continue
            existing = address.get("network_memberships")
            if isinstance(existing, list) and existing:
                merged = merge_membership_maps(
                    {(provider_npi, address_key): existing},
                    {(provider_npi, address_key): custom_entries},
                )
                address["network_memberships"] = deepcopy(merged.get((provider_npi, address_key), []))
            else:
                address["network_memberships"] = deepcopy(custom_entries)
    return projected_rows


async def _project_unfiltered_custom_memberships(
    provider_rows,
    custom_scope,
    *,
    session,
    include_evidence=False,
    merged_address_keys_by_office=None,
):
    """Attach owning client's active custom-network memberships to unfiltered provider responses."""
    from api.custom_network_read_scope import fetch_custom_npi_memberships_map

    if session is None or type(provider_rows) is not list:
        return provider_rows
    copies_by_office = _collect_unfiltered_office_copies(provider_rows)
    if not copies_by_office:
        return provider_rows
    merged_by_office = (
        merged_address_keys_by_office
        if merged_address_keys_by_office is not None
        else current_merged_office_address_keys()
    )
    query_copies_by_office, active_merged_by_office = _expanded_office_keys(copies_by_office, merged_by_office)
    raw_memberships = await fetch_custom_npi_memberships_map(
        session,
        custom_scope,
        query_copies_by_office,
        include_evidence=include_evidence,
        unfiltered=True,
    )
    if not raw_memberships:
        return provider_rows
    memberships_by_office = (
        rollup_merged_office_memberships(
            raw_memberships, copies_by_office, active_merged_by_office, include_evidence=include_evidence
        )
        if active_merged_by_office
        else raw_memberships
    )
    return _attach_unfiltered_custom_memberships(provider_rows, memberships_by_office)


async def project_provider_network_metadata(
    provider_rows,
    *,
    session,
    include_sources=False,
    include_evidence=False,
    merged_address_keys_by_office=None,
):
    """Replace managed associations once for the complete returned page."""
    scope = current_network_address_scope()
    if scope is None or scope.access_scope_sha256 is None:
        from api.custom_network_read_scope import current_unfiltered_custom_scope

        unf_custom = current_unfiltered_custom_scope()
        if unf_custom is None:
            return provider_rows
        return await _project_unfiltered_custom_memberships(
            provider_rows,
            unf_custom,
            session=session,
            include_evidence=include_evidence,
            merged_address_keys_by_office=merged_address_keys_by_office,
        )
    try:
        return await project_managed_collection_metadata(
            session,
            scope.manifest,
            provider_rows,
            include_sources=include_sources,
            include_evidence=include_evidence,
            merged_address_keys_by_office=merged_address_keys_by_office,
        )
    except RegistryNetworkCatalogError as error:
        from sanic.exceptions import ServiceUnavailable

        raise ServiceUnavailable(
            "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
        ) from error


async def _read_unfiltered_custom_detail(request, npi, provider):
    from api.network_address_scope import _bind_unfiltered_custom_scope

    async with provider.provider_profile_read_snapshot(
        provider.db, provider._runtime_db_schema(), include_detail=True
    ) as session:
        prior = getattr(request.ctx, "sa_session", None)
        had_session = hasattr(request.ctx, "sa_session")
        request.ctx.sa_session = session
        try:
            async with _bind_unfiltered_custom_scope(request):
                http_response = await _project_direct_detail_response(request, npi, session)
                if hasattr(http_response, "headers"):
                    http_response.headers["Cache-Control"] = "private, no-store"
                return http_response
        finally:
            if had_session:
                request.ctx.sa_session = prior
            else:
                del request.ctx.sa_session


async def read_direct_detail_response(request, npi):
    """Keep direct detail and exact membership on the same active Reader."""
    from sanic.exceptions import SanicException

    from api.custom_network_read_scope import CUSTOM_CLIENT_ID_HEADER
    from api.endpoint import npi as provider

    scope = current_network_address_scope()
    if scope is not None:
        if scope.access_scope_sha256 is None:
            return await provider.read_npi_detail(request, npi)
        async with provider.provider_profile_read_snapshot(
            provider.db, provider._runtime_db_schema(), include_detail=True
        ) as session:
            return await _project_direct_detail_response(request, npi, session)
    try:
        selector = _request_selector(request, None)
        if selector is not None:
            _network_scope_claim(request, selector)
    except SanicException as refusal:
        refusal.headers = {**(refusal.headers or {}), "Cache-Control": "private, no-store"}
        raise
    if selector is None:
        headers = getattr(request, "headers", None)
        if headers is None or headers.get(CUSTOM_CLIENT_ID_HEADER) is None:
            return await provider.read_npi_detail(request, npi)
        return await _read_unfiltered_custom_detail(request, npi, provider)
    async with provider.provider_profile_read_snapshot(
        provider.db, provider._runtime_db_schema(), include_detail=True
    ) as session:
        prior = getattr(request.ctx, "sa_session", None)
        had_session = hasattr(request.ctx, "sa_session")
        request.ctx.sa_session = session
        try:
            return await _read_selected_direct_detail_response(request, npi, session=session)
        finally:
            if had_session:
                request.ctx.sa_session = prior
            else:
                del request.ctx.sa_session


@canonical_network_read
async def _read_selected_direct_detail_response(request, npi, *, session):
    """Resolve the canonical pin only after binding the authenticated Reader."""
    return await _project_direct_detail_response(request, npi, session)


async def _project_direct_detail_response(request, npi, session):
    """Project the complete native response before releasing its original Reader."""
    from sanic.exceptions import ServiceUnavailable

    from api.endpoint import npi as provider

    with bind_merged_office_address_keys(), bind_merged_office_location_keys(), bind_promoted_office_members():
        http_response = await provider.read_npi_detail(request, npi)
        scope = current_network_address_scope()
        from api.custom_network_read_scope import current_unfiltered_custom_scope

        has_unfiltered_custom = current_unfiltered_custom_scope() is not None
        if (
            (scope is None or scope.access_scope_sha256 is None) and not has_unfiltered_custom
        ) or http_response.status >= 400:
            return http_response
        try:
            detail_by_field = _closed_json(http_response.body, MAX_METADATA_BYTES)
            if (
                type(detail_by_field) is not dict
                or type(detail_by_field.get("npi")) is not int
                or detail_by_field["npi"] != int(npi)
            ):
                raise _unavailable()
            is_debug_enabled = provider._is_truthy_arg(request.args.get("debug"), default=False)
            projected_rows = await project_provider_network_metadata(
                [detail_by_field],
                session=session,
                include_sources=is_debug_enabled
                or provider._is_truthy_arg(request.args.get("include_sources"), default=False),
                include_evidence=is_debug_enabled
                or provider._is_truthy_arg(request.args.get("include_evidence"), default=False),
            )
            response_body = json.dumps(
                projected_rows[0], ensure_ascii=False, allow_nan=False, default=str, separators=(",", ":")
            ).encode("utf-8")
            if len(response_body) > MAX_METADATA_BYTES:
                raise _unavailable()
        except (ValueError, TypeError, UnicodeError) as error:
            raise ServiceUnavailable(
                "Canonical network data is unavailable.", headers={"Cache-Control": "private, no-store"}
            ) from error
        http_response.body = response_body
        if "Content-Length" in http_response.headers:
            http_response.headers["Content-Length"] = str(len(response_body))
        return http_response


async def attach_provider_source_details(addresses, *, include_sources, include_role_evidence=False, session=None):
    """Use approved snapshot associations for managed responses and retain legacy source reads."""
    if current_network_address_scope() is not None:
        return
    from api.endpoint import npi

    await npi._attach_provider_directory_source_details(
        addresses, include_role_evidence=include_role_evidence, session=session
    )
    if include_sources:
        await npi._attach_mrf_source_details(addresses, session=session)
