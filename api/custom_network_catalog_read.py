# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Catalog metadata, network stats, and provider-member read queries for custom networks (>1.5B)."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sanic.exceptions import Forbidden, NotFound, SanicException, ServiceUnavailable

from api.telehealth_filter import telehealth_modality_sql

if TYPE_CHECKING:
    from api.custom_network_read_scope import CustomNetworkReadScope, PinnedCustomNetwork


def _scope_module():
    from api import custom_network_read_scope

    return custom_network_read_scope


@dataclass(frozen=True, slots=True)
class CustomProvidersQuery:
    """Filter and pagination parameters for custom-network serving provider reads."""

    provider_id: str | None = None
    lat: float | None = None
    long: float | None = None
    radius_miles: float | None = None
    location_id: str | None = None
    min_address_sources: int = 0
    limit: int = 50
    offset: int = 0
    membership_level: str = "office"
    include_telehealth: bool = False


@dataclass(frozen=True, slots=True)
class _CustomStatsFormatOptions:
    include_states: bool
    include_specialties: bool
    include_state_specialties: bool
    allowed_states: set[str] | None


_MATCHED_CUSTOM_NETWORKS_SQL = """
        SELECT DISTINCT cn.network_id
          FROM custom_networks.custom_network AS cn
          JOIN custom_networks.custom_network_member AS m
            ON m.network_id = cn.network_id AND m.version = cn.active_version
         WHERE cn.network_id = ANY($1::integer[])
           AND cn.owner_client_id = $2
           AND NOT cn.archived
           AND cn.active_version IS NOT NULL
           AND m.npi = $3::bigint
         ORDER BY cn.network_id ASC
        """

_MATCHED_CUSTOM_OFFICE_NETWORKS_SQL_TEMPLATE = """
        SELECT DISTINCT cn.network_id
          FROM custom_networks.custom_network AS cn
          JOIN custom_networks.custom_network_member AS m
            ON m.network_id = cn.network_id AND m.version = cn.active_version
         WHERE cn.network_id = ANY($1::integer[])
           AND cn.owner_client_id = $2
           AND NOT cn.archived
           AND cn.active_version IS NOT NULL
           AND m.npi = $3::bigint
           AND (
               EXISTS (
                   SELECT 1
                     FROM custom_networks.custom_network_location AS l
                    WHERE l.network_id = cn.network_id
                      AND l.version = cn.active_version
                      AND l.npi = $3::bigint
               )
               OR (
                   cn.address_mode = 'db_plus_csv'
                   AND EXISTS (
                       SELECT 1
                         FROM {base_relation_sql} AS a
                        WHERE COALESCE(a.npi, a.inferred_npi) = $3::bigint
                          AND a.row_origin IN ('base', 'ptg_overlay')
                          AND a.type IN ('primary', 'secondary', 'practice', 'site'){shadow_clause}
                   )
               )
           )
         ORDER BY cn.network_id ASC
        """


def _matched_custom_office_networks_sql(manifest: Any = None) -> str:
    """Build office-membership SQL using the pinned manifest or validated runtime address schema."""
    from db.schema import resolve_target_schema
    from process.network_compact_layout import compact_identifier

    cn_scope = _scope_module()
    if manifest is not None and (
        getattr(manifest, "compact_layout", None) is not None or getattr(manifest, "schema_name", None) is not None
    ):
        base_schema, base_table, custom_schema, custom_table = cn_scope._manifest_base_relation(manifest)
    else:
        base_schema = resolve_target_schema(should_check_mismatch=False)
        base_table, custom_schema, custom_table = "entity_address_unified", None, None
    base_rel = f"ONLY {compact_identifier(base_schema)}.{compact_identifier(base_table)}"
    shadow_clause = (
        f"\n                          AND NOT EXISTS ("
        f"SELECT 1 FROM ONLY {compact_identifier(custom_schema)}.{compact_identifier(custom_table)} AS _sh "
        "WHERE _sh.location_key = a.location_key)"
        if custom_schema is not None and custom_table is not None
        else ""
    )
    return _MATCHED_CUSTOM_OFFICE_NETWORKS_SQL_TEMPLATE.format(
        base_relation_sql=base_rel,
        shadow_clause=shadow_clause,
    )


async def fetch_public_base_office_keys(
    session: Any,
    custom_scope: CustomNetworkReadScope,
    candidate_offices: Sequence[tuple[int, str]],
) -> set[tuple[int, str]]:
    """Return requested (npi, address_key) pairs present in the pinned public-base address relation."""
    if not candidate_offices:
        return set()
    cn_scope = _scope_module()
    npi_expr = custom_scope.effective_npi_expr("a")
    shadow_rel = custom_scope.custom_shadow_relation_sql
    shadow_clause = (
        f"\n           AND NOT EXISTS (SELECT 1 FROM {shadow_rel} AS _sh WHERE _sh.location_key = a.location_key)"
        if shadow_rel is not None
        else ""
    )
    base_rows = await cn_scope._fetch_all_rows(
        session,
        f"""
        SELECT DISTINCT sel.npi::bigint AS npi, sel.address_key::text AS address_key
          FROM UNNEST($1::bigint[], $2::uuid[]) AS sel(npi, address_key)
          JOIN {custom_scope.base_relation_sql} AS a
            ON {npi_expr} = sel.npi
           AND a.address_key = sel.address_key
         WHERE a.row_origin IN {cn_scope._PUBLIC_ROW_ORIGINS_SQL}
           AND a.type IN ('primary', 'secondary', 'practice', 'site'){shadow_clause}
        """,
        [int(office_npi) for office_npi, _ in candidate_offices],
        [str(office_ak) for _, office_ak in candidate_offices],
    )
    return {(int(base_row["npi"]), str(base_row["address_key"])) for base_row in base_rows}


async def verify_pinned_custom_versions_exist(
    driver: Any,
    custom_scope: CustomNetworkReadScope | None,
) -> None:
    """Raise HTTP 409 if any pinned custom network version was pruned before hydration completed."""
    if custom_scope is None:
        return
    active_nets = custom_scope.active_effective
    if not active_nets:
        return
    cn_scope = _scope_module()
    present_count = int(
        await cn_scope._fetch_one_val(
            driver,
            """
            SELECT COUNT(*)::integer
              FROM custom_networks.custom_network_version AS cv
              JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version)
                ON cv.network_id = sel.network_id AND cv.version = sel.version
            """,
            [net.network_id for net in active_nets],
            [net.version for net in active_nets],
        )
        or 0
    )
    if present_count != len(active_nets):
        raise SanicException(
            "Custom network version changed; restart request.",
            status_code=409,
            headers={"Cache-Control": "private, no-store"},
        )


async def matched_custom_network_ids_for_npi(
    driver: Any,
    client_id: str | None,
    npi: int,
    candidate_custom_ids: Sequence[int],
    *,
    require_owned: bool = False,
    office_only: bool = False,
    manifest: Any = None,
) -> list[int]:
    """Return sorted active custom network IDs owned by client_id where npi is a member."""
    cn_scope = _scope_module()
    network_ids = sorted({int(nid) for nid in candidate_custom_ids if int(nid) > cn_scope.STANDARD_NETWORK_ID_MAX})
    if not network_ids:
        return []
    if not client_id:
        if require_owned:
            raise Forbidden("Custom network reads require an authenticated client identity.")
        return []
    if not await cn_scope._is_custom_networks_readable(driver):
        if require_owned:
            raise ServiceUnavailable("Custom network data is unavailable.")
        return []
    if require_owned:
        owned_rows = await cn_scope._fetch_all_rows(
            driver,
            """
            SELECT network_id
              FROM custom_networks.custom_network
             WHERE network_id = ANY($1::integer[])
               AND owner_client_id = $2
               AND NOT archived
            """,
            network_ids,
            client_id,
        )
        if len(owned_rows) != len(network_ids):
            raise NotFound("Custom network was not found.")
    match_sql = _matched_custom_office_networks_sql(manifest) if office_only else _MATCHED_CUSTOM_NETWORKS_SQL
    matched_rows = await cn_scope._fetch_all_rows(driver, match_sql, network_ids, client_id, int(npi))
    return [int(matched_row["network_id"]) for matched_row in matched_rows]


def _build_custom_catalog_clauses(
    client_id: str,
    network_ids: Sequence[int] | None,
    search_query: str | None,
    archived: bool | None,
) -> tuple[list[str], list[Any]] | None:
    cn_scope = _scope_module()
    clauses = ["cn.owner_client_id = $1"]
    if archived is False:
        clauses.append("NOT cn.archived")
    elif archived is True:
        clauses.append("cn.archived")
    params: list[Any] = [client_id]
    if network_ids is not None:
        custom_ids = sorted({int(nid) for nid in network_ids if int(nid) > cn_scope.STANDARD_NETWORK_ID_MAX})
        if not custom_ids:
            return None
        params.append(custom_ids)
        clauses.append(f"cn.network_id = ANY(${len(params)}::integer[])")
    if search_query and search_query.strip():
        params.append(f"%{search_query.strip()}%")
        clauses.append(f"(cn.display_name ILIKE ${len(params)} OR cn.aliases::text ILIKE ${len(params)})")
    return clauses, params


def _format_custom_catalog_entry(catalog_row: Mapping[str, Any]) -> dict[str, Any]:
    raw_aliases = catalog_row.get("aliases")
    if isinstance(raw_aliases, str):
        try:
            raw_aliases = json.loads(raw_aliases)
        except ValueError:
            raw_aliases = []
    aliases = raw_aliases if isinstance(raw_aliases, list) else []
    deduped_aliases = list(dict.fromkeys(str(alias).strip() for alias in aliases if str(alias).strip()))[:100]
    return {
        "network_id": int(catalog_row["network_id"]),
        "display_name": str(catalog_row["display_name"]),
        "aliases": deduped_aliases,
        "archived": bool(catalog_row.get("archived", False)),
        "revision": int(catalog_row["active_version"]) if catalog_row.get("active_version") is not None else 0,
        "directory_available": True,
        "priceable": False,
        "benefit_codes": None,
        "companies": [],
        "source_bindings": [],
    }


async def fetch_custom_catalog_items(
    driver: Any,
    client_id: str | None,
    *,
    network_ids: Sequence[int] | None = None,
    search_query: str | None = None,
    archived: bool | None = False,
) -> list[dict[str, Any]]:
    """Return catalog-shaped metadata items for custom networks owned by client_id."""
    cn_scope = _scope_module()
    if not client_id or not await cn_scope._is_custom_networks_readable(driver):
        return []
    filter_spec = _build_custom_catalog_clauses(client_id, network_ids, search_query, archived)
    if filter_spec is None:
        return []
    clauses, params = filter_spec
    catalog_rows = await cn_scope._fetch_all_rows(
        driver,
        f"""
        SELECT cn.network_id,
               cn.display_name,
               cn.aliases,
               cn.address_mode,
               cn.active_version,
               cn.archived,
               COALESCE(cv.member_count, 0) AS member_count,
               COALESCE(cv.location_count, 0) AS location_count,
               COALESCE(cv.type1_count, 0) AS type1_count,
               COALESCE(cv.type2_count, 0) AS type2_count,
               cn.updated_at
          FROM custom_networks.custom_network AS cn
          LEFT JOIN custom_networks.custom_network_version AS cv
            ON cv.network_id = cn.network_id AND cv.version = cn.active_version
         WHERE {" AND ".join(clauses)}
         ORDER BY cn.network_id ASC
        """,
        *params,
    )
    return [_format_custom_catalog_entry(catalog_row) for catalog_row in catalog_rows]


def _canonical_utc_iso(raw_timestamp: Any) -> str | None:
    if raw_timestamp is None:
        return None
    if hasattr(raw_timestamp, "strftime"):
        if getattr(raw_timestamp, "tzinfo", None) is not None:
            raw_timestamp = raw_timestamp.astimezone(UTC)
        return raw_timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")
    text_val = str(raw_timestamp).strip()
    return text_val if text_val.endswith("Z") and len(text_val) >= 20 else None


def _is_fhir_state_match(stats_summary: Mapping[str, Any] | None, query: Any) -> bool:
    requested_states = tuple(getattr(query, "state", ()) or ())
    if not requested_states:
        return True
    if stats_summary is None:
        return False
    scope_field = "core_states" if getattr(query, "state_scope", "any") == "core" else "states"
    actual_states = set(stats_summary.get(scope_field) or ())
    if getattr(query, "state_mode", "any") == "all":
        return set(requested_states).issubset(actual_states)
    return bool(actual_states.intersection(requested_states))


async def format_custom_fhir_catalog_items(
    driver: Any,
    client_id: str | None,
    custom_items: Sequence[Mapping[str, Any]],
    query: Any,
    *,
    has_directory_manifest: bool,
) -> list[dict[str, Any]]:
    """Shape custom-network catalog entries into the exact fhir-plans-v1 wire schema."""
    if not custom_items:
        return []
    requested_states = tuple(getattr(query, "state", ()) or ())
    needs_stats = getattr(query, "include_stats", None) is True or bool(requested_states)
    summary_by_net: dict[int, dict[str, Any]] = {}
    if needs_stats:
        stats_entries = await fetch_custom_network_stats_items(
            driver, client_id, [int(entry["network_id"]) for entry in custom_items], include_states=False
        )
        summary_by_net = {int(entry["network_id"]): entry["summary"] for entry in stats_entries}
    rel_offset = int(getattr(query, "relationship_offset", 0))
    bind_offset = int(getattr(query, "binding_offset", 0))
    fhir_entries: list[dict[str, Any]] = []
    for entry in custom_items:
        nid = int(entry["network_id"])
        stats_summary = summary_by_net.get(nid)
        if not _is_fhir_state_match(stats_summary, query):
            continue
        fhir_entry: dict[str, Any] = {
            "network_id": nid,
            "display_name": entry["display_name"],
            "aliases": entry["aliases"],
            "archived": entry["archived"],
            "revision": entry["revision"],
            "directory_available": bool(has_directory_manifest),
            "priceable": False,
            "benefit_codes": None,
            "matching_relationships": {"total": 0, "offset": rel_offset, "limit": 5, "items": [], "next_offset": None},
            "source_bindings": {"total": 0, "offset": bind_offset, "limit": 5, "items": [], "next_offset": None},
        }
        if needs_stats:
            fhir_entry["network_stats"] = stats_summary
        fhir_entries.append(fhir_entry)
    return fhir_entries


async def _fetch_custom_state_stats_map(
    driver: Any,
    active_pairs: Sequence[tuple[int, int]],
) -> dict[int, list[Mapping[str, Any]]]:
    if not active_pairs:
        return {}
    state_rows = await _scope_module()._fetch_all_rows(
        driver,
        """
        SELECT l.network_id,
               UPPER(TRIM(l.state_code)) AS state_code,
               COUNT(DISTINCT l.npi)::integer AS office_npi_count,
               COUNT(DISTINCT CASE WHEN l.entity_type_code = 1 THEN l.npi END)::integer AS individual_npi_count,
               COUNT(DISTINCT CASE WHEN l.entity_type_code = 2 THEN l.npi END)::integer AS organization_npi_count,
               COUNT(DISTINCT l.address_key)::integer AS unique_address_count,
               COUNT(*)::integer AS unique_location_count,
               COUNT(DISTINCT l.zip5)::integer AS zip5_count
          FROM custom_networks.custom_network_location AS l
          JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version)
            ON l.network_id = sel.network_id AND l.version = sel.version
         WHERE l.state_code IS NOT NULL AND LENGTH(TRIM(l.state_code)) = 2
         GROUP BY l.network_id, UPPER(TRIM(l.state_code))
         ORDER BY l.network_id ASC, state_code ASC
        """,
        [pair[0] for pair in active_pairs],
        [pair[1] for pair in active_pairs],
    )
    state_rows_by_net: dict[int, list[Mapping[str, Any]]] = {}
    for state_row in state_rows:
        state_rows_by_net.setdefault(int(state_row["network_id"]), []).append(state_row)
    return state_rows_by_net


def _build_custom_state_breakdowns(
    net_states: Sequence[Mapping[str, Any]],
    allowed_states: set[str] | None,
) -> list[dict[str, Any]]:
    state_breakdowns: list[dict[str, Any]] = []
    for state_row in net_states:
        code = str(state_row["state_code"])
        if allowed_states is not None and code not in allowed_states:
            continue
        unique_locations = int(state_row["unique_location_count"] or 0)
        unique_addresses = min(int(state_row["unique_address_count"] or 0), unique_locations)
        state_breakdowns.append(
            {
                "state_code": code,
                "is_core_state": True,
                "office_npi_count": int(state_row["office_npi_count"] or 0),
                "individual_npi_count": int(state_row["individual_npi_count"] or 0),
                "organization_npi_count": int(state_row["organization_npi_count"] or 0),
                "unique_address_count": unique_addresses,
                "unique_location_count": unique_locations,
                "county_count": 0,
                "zip5_count": int(state_row["zip5_count"] or 0),
            }
        )
    return state_breakdowns


def _format_custom_stats_entry(
    stats_row: Mapping[str, Any],
    net_states: Sequence[Mapping[str, Any]],
    options: _CustomStatsFormatOptions,
) -> dict[str, Any]:
    nid = int(stats_row["network_id"])
    total_npis = int(stats_row["member_count"] or 0)
    type1 = min(int(stats_row["type1_count"] or 0), total_npis)
    type2 = min(int(stats_row["type2_count"] or 0), max(0, total_npis - type1))
    loc_count = int(stats_row["location_count"] or 0)
    raw_office_npis = stats_row.get("office_npi_count")
    office_npis = (
        min(max(0, int(raw_office_npis)), total_npis) if raw_office_npis is not None else min(total_npis, loc_count)
    )
    provider_only_npis = max(0, total_npis - office_npis)
    all_state_codes = sorted({str(sr["state_code"]) for sr in net_states if sr.get("state_code")})
    total_zips = sum(int(sr["zip5_count"] or 0) for sr in net_states)
    unique_addrs = min(loc_count, sum(int(sr["unique_address_count"] or 0) for sr in net_states) or loc_count)
    updated_iso = _canonical_utc_iso(stats_row.get("updated_at"))
    stats_entry: dict[str, Any] = {
        "network_id": nid,
        "summary": {
            "total_npi_count": total_npis,
            "office_npi_count": office_npis,
            "provider_only_npi_count": provider_only_npis,
            "individual_npi_count": type1,
            "organization_npi_count": type2,
            "unique_address_count": unique_addrs,
            "unique_location_count": loc_count,
            "state_count": len(all_state_codes),
            "states": all_state_codes,
            "core_state_count": len(all_state_codes),
            "core_states": all_state_codes,
            "county_count": 0,
            "zip5_count": total_zips,
            "last_updated_at": updated_iso,
            "last_update_check_at": updated_iso,
        },
    }
    if options.include_states:
        stats_entry["states_breakdown"] = _build_custom_state_breakdowns(net_states, options.allowed_states)
    if options.include_specialties:
        stats_entry["specialties"] = []
    if options.include_state_specialties:
        stats_entry["state_specialties"] = []
    return stats_entry


_CUSTOM_NETWORK_STATS_SQL = """
        SELECT cn.network_id,
               cn.active_version,
               cn.updated_at,
               COALESCE(cv.member_count, 0) AS member_count,
               COALESCE(cv.location_count, 0) AS location_count,
               COALESCE(cv.type1_count, 0) AS type1_count,
               COALESCE(cv.type2_count, 0) AS type2_count,
               COALESCE(loc_stats.office_npi_count, 0)::integer AS office_npi_count
          FROM custom_networks.custom_network AS cn
          LEFT JOIN custom_networks.custom_network_version AS cv
            ON cv.network_id = cn.network_id AND cv.version = cn.active_version
          LEFT JOIN LATERAL (
              SELECT COUNT(DISTINCT l.npi)::integer AS office_npi_count
                FROM custom_networks.custom_network_location AS l
               WHERE l.network_id = cn.network_id
                 AND l.version = cn.active_version
          ) AS loc_stats ON cn.active_version IS NOT NULL
         WHERE cn.network_id = ANY($1::integer[])
           AND cn.owner_client_id = $2
           AND NOT cn.archived
         ORDER BY cn.network_id ASC
        """


async def fetch_custom_network_stats_items(
    driver: Any,
    client_id: str | None,
    network_ids: Sequence[int],
    *,
    include_states: bool = True,
    include_specialties: bool = False,
    include_state_specialties: bool = False,
    state_codes: Sequence[str] = (),
) -> list[dict[str, Any]]:
    """Return stats-shaped summaries matching the serving catalog stats wire contract."""
    cn_scope = _scope_module()
    custom_ids = sorted({int(nid) for nid in network_ids if int(nid) > cn_scope.STANDARD_NETWORK_ID_MAX})
    if not custom_ids or not client_id or not await cn_scope._is_custom_networks_readable(driver):
        return []
    network_rows = await cn_scope._fetch_all_rows(driver, _CUSTOM_NETWORK_STATS_SQL, custom_ids, client_id)
    if not network_rows:
        return []
    active_pairs = [
        (int(net_row["network_id"]), int(net_row["active_version"]))
        for net_row in network_rows
        if net_row.get("active_version")
    ]
    state_rows_by_net = await _fetch_custom_state_stats_map(driver, active_pairs)
    allowed_states = {str(code).upper() for code in state_codes} if state_codes else None
    format_options = _CustomStatsFormatOptions(
        include_states=include_states,
        include_specialties=include_specialties,
        include_state_specialties=include_state_specialties,
        allowed_states=allowed_states,
    )
    return [
        _format_custom_stats_entry(net_row, state_rows_by_net.get(int(net_row["network_id"]), ()), format_options)
        for net_row in network_rows
    ]


_PROVIDER_LEVEL_COUNT_SQL = """
            SELECT COUNT(DISTINCT m.npi)::bigint
              FROM custom_networks.custom_network_member AS m
              JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version)
                ON m.network_id = sel.network_id AND m.version = sel.version
             WHERE ($3::bigint IS NULL OR m.npi = $3::bigint)
            """

_PROVIDER_LEVEL_PAGE_SQL = """
        WITH member_npis AS (
            SELECT m.npi,
                   ARRAY_AGG(m.network_id ORDER BY m.network_id ASC) AS matched_ids,
                   ARRAY_AGG(m.version ORDER BY m.network_id ASC) AS matched_versions
              FROM custom_networks.custom_network_member AS m
              JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version)
                ON m.network_id = sel.network_id AND m.version = sel.version
             WHERE ($3::bigint IS NULL OR m.npi = $3::bigint)
             GROUP BY m.npi
             ORDER BY lpad(m.npi::text, 10, '0') COLLATE "C" ASC
             LIMIT $4 OFFSET $5
        )
        SELECT mn.npi,
               mn.matched_ids,
               mn.matched_versions,
               COALESCE(
                   NULLIF(TRIM(d.provider_organization_name), ''),
                   NULLIF(TRIM(CONCAT_WS(' ', d.provider_first_name, d.provider_last_name)), '')
               ) AS display_name
          FROM member_npis AS mn
          LEFT JOIN mrf.npi AS d ON d.npi = mn.npi
         ORDER BY lpad(mn.npi::text, 10, '0') COLLATE "C" ASC
        """


async def _read_provider_level_custom_members(
    driver: Any,
    active_nets: Sequence[PinnedCustomNetwork],
    npi_filter: int | None,
    limit: int,
    offset: int,
) -> tuple[int, list[dict[str, Any]]]:
    cn_scope = _scope_module()
    params: list[Any] = [
        [net.network_id for net in active_nets],
        [net.version for net in active_nets],
        npi_filter,
        int(limit),
        int(offset),
    ]
    total = int(await cn_scope._fetch_one_val(driver, _PROVIDER_LEVEL_COUNT_SQL, params[0], params[1], params[2]) or 0)
    member_rows = await cn_scope._fetch_all_rows(driver, _PROVIDER_LEVEL_PAGE_SQL, *params)
    member_items = [_format_provider_level_member(member_row) for member_row in member_rows]
    return total, member_items


def _format_provider_level_member(member_row: Mapping[str, Any]) -> dict[str, Any]:
    provider_npi = int(member_row["npi"])
    matched_ids = list(member_row.get("matched_ids") or ())
    matched_vers = list(member_row.get("matched_versions") or ())
    memberships = [
        {
            "network_id": int(nid),
            "evidence_ids": [f"custom_network:{int(nid)}:v{int(ver)}:{provider_npi:010d}"],
        }
        for nid, ver in zip(matched_ids, matched_vers, strict=False)
    ]
    return {
        "provider_system": "npi",
        "provider_id": f"{provider_npi:010d}",
        "display_name": member_row["display_name"],
        "npi": provider_npi,
        "network_memberships": memberships,
    }


_CUSTOM_DB_OFFICE_BRANCH_SQL = """
            SELECT b.npi::bigint AS npi,
                   b.address_key::uuid AS address_key,
                   b.address_key::uuid AS location_id,
                   b.location_key::text AS location_key,
                   b.first_line::text AS first_line,
                   b.second_line::text AS second_line,
                   b.city_name::text AS city_name,
                   b.state_name::text AS state_name,
                   b.postal_code::text AS postal_code,
                   COALESCE(b.country_code, 'US')::text AS country_code,
                   CASE WHEN b.lat BETWEEN -90 AND 90 AND b.long BETWEEN -180 AND 180 THEN b.lat::double precision END AS lat,
                   CASE WHEN b.lat BETWEEN -90 AND 90 AND b.long BETWEEN -180 AND 180 THEN b.long::double precision END AS long,
                   0 AS _arm
              FROM {base_relation_sql} AS b
             WHERE b.row_origin IN {public_origins_sql}
               AND b.type IN ('primary', 'secondary', 'practice', 'site')
               AND ({modality_clause})
               AND b.npi IS NOT NULL
               AND b.address_key IS NOT NULL
               AND b.address_key <> '00000000-0000-0000-0000-000000000000'::uuid
               AND b.location_key ~ '^[0-9a-f]{{64}}$'{min_src_clause}{shadow_clause}
               AND ($1::bigint IS NULL OR b.npi = $1::bigint)
               AND ($3::double precision IS NULL OR (
                   b.lat BETWEEN -90 AND 90 AND b.long BETWEEN -180 AND 180
                   AND ST_DWithin(
                       Geography(ST_MakePoint(b.long::double precision, b.lat::double precision)),
                       Geography(ST_MakePoint($4::double precision, $3::double precision)),
                       $5::double precision * 1609.34
                   )
               ))
               AND EXISTS (
                   SELECT 1 FROM custom_networks.custom_network_member AS m
                   JOIN UNNEST(${db_ids_pos}::integer[], ${db_vers_pos}::integer[]) AS sel(network_id, version)
                     ON m.network_id = sel.network_id AND m.version = sel.version
                   WHERE m.npi = b.npi
               )
            """


def _custom_db_office_branch_sql(
    custom_scope: CustomNetworkReadScope,
    db_nets: Sequence[PinnedCustomNetwork],
    min_address_sources: int,
    query_params: list[Any],
    *,
    include_telehealth: bool = False,
) -> str:
    """Build the DB-backed custom-network office branch SQL with modality filtering."""
    db_ids_pos = len(query_params) + 1
    query_params.append([n.network_id for n in db_nets])
    db_vers_pos = len(query_params) + 1
    query_params.append([n.version for n in db_nets])
    min_src_clause = ""
    if int(min_address_sources or 0) > 0:
        min_src_pos = len(query_params) + 1
        query_params.append(int(min_address_sources))
        min_src_clause = f"\n               AND COALESCE(b.source_count, 0) >= ${min_src_pos}::integer"
    shadow_rel = custom_scope.custom_shadow_relation_sql
    shadow_clause = (
        f"\n               AND NOT EXISTS (SELECT 1 FROM {shadow_rel} AS _sh WHERE _sh.location_key = b.location_key)"
        if shadow_rel is not None
        else ""
    )
    modality_clause = telehealth_modality_sql(
        "b",
        include_telehealth=include_telehealth,
        physical_score_sql="b.confidence_score IS NULL OR b.confidence_score >= 45",
        has_telehealth_column=custom_scope.has_telehealth_only,
    )
    return _CUSTOM_DB_OFFICE_BRANCH_SQL.format(
        base_relation_sql=custom_scope.base_relation_sql,
        public_origins_sql=_scope_module()._PUBLIC_ROW_ORIGINS_SQL,
        modality_clause=modality_clause,
        min_src_clause=min_src_clause,
        shadow_clause=shadow_clause,
        db_ids_pos=db_ids_pos,
        db_vers_pos=db_vers_pos,
    )


def _custom_csv_office_branch_sql(
    loc_nets: Sequence[PinnedCustomNetwork],
    query_params: list[Any],
) -> str:
    loc_ids_pos = len(query_params) + 1
    query_params.append([n.network_id for n in loc_nets])
    loc_vers_pos = len(query_params) + 1
    query_params.append([n.version for n in loc_nets])
    return f"""
            SELECT l.npi::bigint AS npi,
                   l.address_key::uuid AS address_key,
                   l.location_id::uuid AS location_id,
                   l.location_key::text AS location_key,
                   l.first_line::text AS first_line,
                   l.second_line::text AS second_line,
                   l.city_name::text AS city_name,
                   l.state_code::text AS state_name,
                   CASE WHEN l.zip4 IS NOT NULL AND l.zip4 <> '' THEN l.zip5 || '-' || l.zip4 ELSE l.zip5 END::text AS postal_code,
                   'US'::text AS country_code,
                   l.lat::double precision AS lat,
                   l.long::double precision AS long,
                   1 AS _arm
              FROM custom_networks.custom_network_location AS l
              JOIN UNNEST(${loc_ids_pos}::integer[], ${loc_vers_pos}::integer[]) AS sel(network_id, version)
                ON l.network_id = sel.network_id AND l.version = sel.version
             WHERE ($1::bigint IS NULL OR l.npi = $1::bigint)
               AND ($3::double precision IS NULL OR ST_DWithin(
                   l.geog,
                   Geography(ST_MakePoint($4::double precision, $3::double precision)),
                   $5::double precision * 1609.34
               ))
            """


def _format_custom_office_providers(office_rows: Sequence[Mapping[str, Any]]) -> tuple[int, list[dict[str, Any]]]:
    if not office_rows:
        return 0, []
    total_count = int(office_rows[0]["total_count"] or 0)
    providers: list[dict[str, Any]] = []
    for office_row in office_rows:
        if office_row.get("npi") is None:
            continue
        provider_npi = int(office_row["npi"])
        locations = office_row["locations_json"]
        if isinstance(locations, str):
            locations = json.loads(locations)
        providers.append(
            {
                "provider_system": "npi",
                "provider_id": f"{provider_npi:010d}",
                "display_name": office_row["display_name"],
                "npi": provider_npi,
                "locations": list(locations or [])[:100],
            }
        )
    return total_count, providers


_OFFICE_LEVEL_PAGE_SQL = """
        WITH raw_offices AS (
            {union_sql}
        ), filtered_offices AS (
            SELECT DISTINCT ON (npi, address_key)
                   npi, address_key, location_id, location_key, first_line, second_line,
                   city_name, state_name, postal_code, country_code, lat, long
              FROM raw_offices
             WHERE ($2::uuid IS NULL OR location_id = $2::uuid)
             ORDER BY npi ASC, address_key ASC, _arm ASC, location_key ASC
        ), ranked_providers AS MATERIALIZED (
            SELECT npi
              FROM filtered_offices
             GROUP BY npi
        ), total_cte AS (
            SELECT COUNT(*)::bigint AS total_count
              FROM ranked_providers
        ), paged AS MATERIALIZED (
            SELECT npi
              FROM ranked_providers
             ORDER BY lpad(npi::text, 10, '0') COLLATE "C" ASC
             LIMIT $6 OFFSET $7
        ), paged_locations AS (
            SELECT fo.npi,
                   jsonb_agg(
                       jsonb_build_object(
                           'location_id', fo.location_id::text,
                           'location_key', fo.location_key,
                           'first_line', fo.first_line,
                           'second_line', fo.second_line,
                           'city_name', fo.city_name,
                           'state_name', fo.state_name,
                           'postal_code', fo.postal_code,
                           'country_code', fo.country_code,
                           'lat', fo.lat,
                           'long', fo.long
                       ) ORDER BY fo.location_id
                   ) AS locations_json
              FROM (
                  SELECT fo.*,
                         ROW_NUMBER() OVER (PARTITION BY fo.npi ORDER BY fo.location_id ASC) AS _rn
                    FROM filtered_offices AS fo
                    JOIN paged AS p ON p.npi = fo.npi
              ) AS fo
             WHERE fo._rn <= 100
             GROUP BY fo.npi
        )
        SELECT t.total_count,
               p.npi,
               COALESCE(
                   NULLIF(TRIM(d.provider_organization_name), ''),
                   NULLIF(TRIM(CONCAT_WS(' ', d.provider_first_name, d.provider_last_name)), '')
               ) AS display_name,
               COALESCE(pl.locations_json, '[]'::jsonb) AS locations_json
          FROM total_cte AS t
          LEFT JOIN paged AS p ON TRUE
          LEFT JOIN paged_locations AS pl ON pl.npi = p.npi
          LEFT JOIN mrf.npi AS d ON d.npi = p.npi
         ORDER BY lpad(p.npi::text, 10, '0') COLLATE "C" ASC NULLS LAST
        """


async def _read_office_level_custom_members(
    driver: Any,
    custom_scope: CustomNetworkReadScope,
    npi_filter: int | None,
    loc_uuid_filter: str | None,
    query: CustomProvidersQuery,
) -> tuple[int, list[dict[str, Any]]]:
    db_nets = custom_scope.db_plus_csv_networks
    loc_nets = () if int(query.min_address_sources or 0) > 1 else custom_scope.csv_location_networks
    query_params: list[Any] = [
        npi_filter,
        loc_uuid_filter,
        query.lat,
        query.long,
        query.radius_miles,
        int(query.limit),
        int(query.offset),
    ]
    branch_sqls: list[str] = []
    if db_nets:
        branch_sqls.append(
            _custom_db_office_branch_sql(
                custom_scope,
                db_nets,
                query.min_address_sources,
                query_params,
                include_telehealth=query.include_telehealth,
            )
        )
    if loc_nets:
        branch_sqls.append(_custom_csv_office_branch_sql(loc_nets, query_params))
    if not branch_sqls:
        return 0, []
    office_sql = _OFFICE_LEVEL_PAGE_SQL.format(union_sql=" UNION ALL ".join(branch_sqls))
    office_rows = await _scope_module()._fetch_all_rows(driver, office_sql, *query_params)
    return _format_custom_office_providers(office_rows)


def build_custom_identities_cte(
    custom_scope: CustomNetworkReadScope,
    query: CustomProvidersQuery,
) -> tuple[str, list[Any]] | None:
    """Build a SQL CTE fragment defining _custom_identities(npi) matching query filters."""
    active_nets = custom_scope.active_selected
    if not active_nets:
        return None
    if query.membership_level == "provider":
        cte_sql = """_custom_identities AS (
        SELECT DISTINCT m.npi
          FROM custom_networks.custom_network_member AS m
          JOIN UNNEST($1::integer[], $2::integer[]) AS sel(network_id, version)
            ON m.network_id = sel.network_id AND m.version = sel.version
    )"""
        return cte_sql, [[net.network_id for net in active_nets], [net.version for net in active_nets]]
    db_nets = custom_scope.db_plus_csv_networks
    loc_nets = () if int(query.min_address_sources or 0) > 1 else custom_scope.csv_location_networks
    loc_uuid_filter = str(UUID(query.location_id)) if query.location_id is not None else None
    query_params: list[Any] = [None, loc_uuid_filter, query.lat, query.long, query.radius_miles]
    branch_sqls: list[str] = []
    if db_nets:
        branch_sqls.append(
            _custom_db_office_branch_sql(
                custom_scope,
                db_nets,
                query.min_address_sources,
                query_params,
                include_telehealth=query.include_telehealth,
            )
        )
    if loc_nets:
        branch_sqls.append(_custom_csv_office_branch_sql(loc_nets, query_params))
    if not branch_sqls:
        return None
    union_sql = " UNION ALL ".join(branch_sqls)
    cte_sql = f"""_custom_raw_offices AS (
        {union_sql}
    ), _custom_identities AS (
        SELECT DISTINCT npi
          FROM _custom_raw_offices
         WHERE ($2::uuid IS NULL OR location_id = $2::uuid)
    )"""
    return cte_sql, query_params


async def read_custom_network_providers(
    driver: Any,
    custom_scope: CustomNetworkReadScope,
    query: CustomProvidersQuery | None = None,
) -> tuple[int, list[dict[str, Any]]]:
    """Read custom-network providers and locations for /registry/serving/providers."""
    active_nets = custom_scope.active_selected
    if not active_nets:
        return 0, []
    effective_query = query or CustomProvidersQuery()
    npi_filter: int | None = None
    if effective_query.provider_id is not None:
        if not re.fullmatch(r"[0-9]{10}", effective_query.provider_id):
            return 0, []
        npi_filter = int(effective_query.provider_id)
    loc_uuid_filter = str(UUID(effective_query.location_id)) if effective_query.location_id is not None else None
    if effective_query.membership_level == "provider":
        return await _read_provider_level_custom_members(
            driver, active_nets, npi_filter, effective_query.limit, effective_query.offset
        )
    return await _read_office_level_custom_members(driver, custom_scope, npi_filter, loc_uuid_filter, effective_query)


_MIXED_LIST_TOP_LIMIT_SQL = "(CAST(:limit AS bigint) + CAST(:start AS bigint))"
_MIXED_LIST_BLOCKED_FILTERS = (
    "address_key",
    "address_site_key",
    "npi",
    "plan_release_id",
    "plan_network",
    "procedure_codes_input",
    "medication_codes_input",
)
_MIXED_LIST_SEARCH_CLAUSE = re.compile(
    r"c\.type (?:IN \([^()]*\)|= 'primary')|state_name = :state|city_name = :city"
    r"|c\.taxonomy_array && (?:q\.int_codes|ARRAY\[:taxonomy_id\]::integer\[\])"
)


def _custom_mixed_standard_list_arm(
    scope: Any,
    filters: Mapping[str, Any],
    clauses: Sequence[str],
    schema_name: str,
    *,
    has_inferred_npi: bool,
    taxonomy_join: str,
) -> str:
    """Build the bounded top-(limit+start) standard-network arm for mixed list_providers."""
    from api.network_address_scope import scoped_address_relation_sql
    from process.network_compact_layout import compact_identifier

    clauses_sql = " AND ".join(f"({clause})" for clause in clauses) if clauses else "TRUE"
    join_sql = f" {taxonomy_join}" if taxonomy_join else ""
    npi_expr = "COALESCE(c.npi, c.inferred_npi)" if has_inferred_npi else "c.npi"
    layout = scope.manifest.compact_layout
    can_use_network_search = (
        layout is not None
        and layout.network_search is not None
        and not filters.get("zip_code")
        and bool(filters.get("state") or filters.get("city"))
        and all(_MIXED_LIST_SEARCH_CLAUSE.fullmatch(clause) for clause in clauses)
    )
    if can_use_network_search:
        search_rel = (
            compact_identifier(layout.network_search.schema_name)
            + "."
            + compact_identifier(layout.network_search.table_name)
        )
        return (
            f"SELECT DISTINCT COALESCE(c.npi, c.inferred_npi) AS npi "
            f"FROM ONLY {search_rel} AS c{join_sql} "
            "WHERE c.canonical_network_ids OPERATOR(public.&&) CAST(:_canonical_network_ids AS integer[]) "
            f"AND {clauses_sql} AND COALESCE(c.npi, c.inferred_npi) IS NOT NULL "
            f"ORDER BY npi LIMIT {_MIXED_LIST_TOP_LIMIT_SQL}"
        )
    lookup_kwargs = {"zip_lookup": True} if filters.get("zip_code") else {"location_lookup": True}
    indexed_std = scoped_address_relation_sql(f"{schema_name}.entity_address_unified", **lookup_kwargs)
    return (
        f"SELECT DISTINCT {npi_expr} AS npi "
        f"FROM {indexed_std} AS c{join_sql} "
        f"WHERE {clauses_sql} AND {npi_expr} IS NOT NULL "
        f"ORDER BY npi LIMIT {_MIXED_LIST_TOP_LIMIT_SQL}"
    )


def _custom_mixed_custom_list_arms(
    custom_scope: CustomNetworkReadScope,
    clauses_sql: str,
    *,
    npi_expr: str,
    join_sql: str,
) -> list[str]:
    scope_mod = _scope_module()
    arms: list[str] = []
    if custom_scope.db_plus_csv_networks:
        pub_rel = scope_mod.custom_public_base_address_relation_sql(custom_scope)
        probe_sql = scope_mod.custom_db_member_probe_sql(npi_expr=npi_expr)
        arms.append(
            f"SELECT DISTINCT {npi_expr} AS npi "
            f"FROM {pub_rel} AS c{join_sql} "
            f"WHERE {probe_sql} AND {clauses_sql} AND {npi_expr} IS NOT NULL "
            f"ORDER BY npi LIMIT {_MIXED_LIST_TOP_LIMIT_SQL}"
        )
    if custom_scope.csv_location_networks:
        csv_rel = scope_mod.custom_csv_projected_relation_sql()
        arms.append(
            f"SELECT DISTINCT c.npi AS npi "
            f"FROM {csv_rel} AS c{join_sql} "
            f"WHERE {clauses_sql} AND c.npi IS NOT NULL "
            f"ORDER BY npi LIMIT {_MIXED_LIST_TOP_LIMIT_SQL}"
        )
    return arms


def build_custom_mixed_list_plain_page(
    scope: Any,
    filters: Mapping[str, Any],
    clauses: Sequence[str],
    schema_name: str,
    *,
    taxonomy_page: Sequence[Any],
    address_source_spec: tuple[str | None, bool],
) -> tuple[str | None, str | None, Callable[[str], str], str] | None:
    """Build a bounded top-(limit+start) UNION page and indexed hydration for mixed custom list reads."""
    address_source, has_inferred_npi = address_source_spec
    if (
        address_source is None
        or not getattr(scope, "has_custom_networks", False)
        or getattr(scope, "has_provider_only", False)
        or not scope.is_compact_network_selection
        or not scope.manifest.supports_location_lookup
        or not getattr(scope, "standard_network_ids", None)
        or any(filters.get(name) for name in _MIXED_LIST_BLOCKED_FILTERS)
    ):
        return None
    from api.network_address_scope import scoped_address_relation_sql

    taxonomy_join, prior_keys = taxonomy_page[0], taxonomy_page[1]
    join_sql = f" {taxonomy_join}" if taxonomy_join else ""
    clauses_sql = " AND ".join(f"({clause})" for clause in clauses) if clauses else "TRUE"
    npi_expr = "COALESCE(c.npi, c.inferred_npi)" if has_inferred_npi else "c.npi"
    arms = [
        _custom_mixed_standard_list_arm(
            scope,
            filters,
            clauses,
            schema_name,
            has_inferred_npi=has_inferred_npi,
            taxonomy_join=taxonomy_join,
        ),
        *_custom_mixed_custom_list_arms(scope.custom_scope, clauses_sql, npi_expr=npi_expr, join_sql=join_sql),
    ]
    union_body = " UNION ".join(f"({arm})" for arm in arms)
    mixed_page_sql = f"SELECT npi FROM ({union_body}) AS _cn_mixed_page ORDER BY npi LIMIT :limit OFFSET :start"
    address_table_sql = address_source.split(" as c", 1)[0].strip()
    indexed_hydration_std = scoped_address_relation_sql(f"{schema_name}.entity_address_unified", location_lookup=True)
    indexed_hydration_rel = _scope_module().custom_list_address_relation_sql(
        scope, indexed_hydration_std, has_inferred_npi=has_inferred_npi
    )
    hydration_source = (
        address_source.replace(address_table_sql, indexed_hydration_rel, 1)
        if " as c" in address_source and address_table_sql
        else f"{indexed_hydration_rel} as c"
    )
    return prior_keys, None, lambda _page_sql: mixed_page_sql, hydration_source
