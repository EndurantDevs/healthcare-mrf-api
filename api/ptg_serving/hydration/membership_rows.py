# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Membership location and NPI row execution and finalization."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from api.ptg2_response import _is_request_flag_enabled
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.models import (
    PTG2_SCHEMA,
    _is_relation_available,
    _is_unified_address_table,
)
from api.ptg_serving.address.provenance import (
    _can_use_zcta_reverse_npi_scan,
    _execute_membership_location_sql,
    _hydrate_address_provenance,
    _membership_candidate_npi_sql,
    _membership_location_sql,
    _membership_npi_sql,
    _membership_zcta_npi_sql,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.membership_sql import _membership_location_query
from api.ptg_serving.hydration.membership_templates import _MembershipLocationQuery


async def _finalize_location_rows(
    session,
    query_context: _MembershipLocationQuery,
    args: dict[str, Any],
    location_rows: list[dict[str, Any]],
    *,
    candidate_npis: tuple[int, ...] | None,
    limit: int,
    stored_address_provenance_only: bool = False,
) -> list[dict[str, Any]] | None:
    """Validate lineage and preserve probe-exhaustion semantics."""

    raw_location_count = len(location_rows)
    raw_source_exhausted = next(
        (
            bool(location_row["_ptg_source_exhausted"])
            for location_row in location_rows
            if "_ptg_source_exhausted" in location_row
        ),
        None,
    )
    uses_unified_addresses = _is_unified_address_table(query_context.address_table)
    if stored_address_provenance_only and not uses_unified_addresses:
        return None
    include_response_evidence = (
        _is_request_flag_enabled(args.get("include_evidence"))
        or _is_request_flag_enabled(args.get("include_debug"))
        or _is_request_flag_enabled(args.get("include_details"))
    )
    if uses_unified_addresses:
        provenance_status = await serving_override("_hydrate_address_provenance", _hydrate_address_provenance)(
            session,
            location_rows,
            include_response_evidence=include_response_evidence,
            use_stored_only=stored_address_provenance_only,
        )
        if provenance_status != "available":
            return None
    else:
        for location_row in location_rows:
            location_row.pop("_geo_evidence_level", None)
            location_row.pop("_geo_evidence_source_id", None)
    if candidate_npis is None and raw_location_count > len(location_rows):
        source_exhausted = (
            raw_source_exhausted if raw_source_exhausted is not None else raw_location_count < max(int(limit), 1)
        )
        if location_rows:
            location_rows[0]["_ptg_source_exhausted"] = source_exhausted
        else:
            location_rows.append(
                {
                    "_ptg_probe_empty": True,
                    "_ptg_source_exhausted": source_exhausted,
                }
            )
    return location_rows


async def _membership_location_rows(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    *,
    candidate_npis: tuple[int, ...] | None,
    coarse_taxonomy_knn: bool = False,
    limit: int,
    offset: int = 0,
    stored_address_provenance_only: bool = False,
) -> list[dict[str, Any]] | None:
    """Read address candidates scoped to NPIs represented by the snapshot."""

    if candidate_npis == ():
        return []
    query_context = await serving_override("_membership_location_query", _membership_location_query)(
        session,
        serving_tables,
        args,
        candidate_npis=candidate_npis,
        coarse_taxonomy_knn=coarse_taxonomy_knn,
        limit=limit,
        offset=offset,
    )
    if query_context is None:
        return None
    location_sql = serving_override("_membership_location_sql", _membership_location_sql)(
        query_context,
        limit=limit,
        offset=offset,
        include_address_site_key=stored_address_provenance_only,
    )
    location_rows = await serving_override("_execute_membership_location_sql", _execute_membership_location_sql)(
        session,
        query_context,
        location_sql,
        offset=offset,
    )
    return await serving_override("_finalize_location_rows", _finalize_location_rows)(
        session,
        query_context,
        args,
        location_rows,
        candidate_npis=candidate_npis,
        limit=limit,
        stored_address_provenance_only=stored_address_provenance_only,
    )


def _select_npi_lookup_strategy(
    query_context: Any,
    *,
    candidate_npis: tuple[int, ...] | None,
    limit: int,
    offset: int,
) -> tuple[str | None, Any, bool]:
    """Choose the SQL template and execution context for a lightweight NPI lookup."""
    is_zcta_reverse = candidate_npis is None and offset == 0 and _can_use_zcta_reverse_npi_scan(query_context)
    is_candidate_semi_join = (
        candidate_npis is not None
        and offset == 0
        and query_context.address_filter_sql is not None
        and query_context.knn_order_sql is None
        and _is_unified_address_table(query_context.address_table)
        and query_context.address_assurance_sql != "TRUE"
    )
    if is_zcta_reverse:
        query_context.parameter_map["probe_limit_plus_one"] = max(int(limit), 1) + 1
        return _membership_zcta_npi_sql(query_context), replace(query_context, knn_order_sql=None), True
    if is_candidate_semi_join:
        return _membership_candidate_npi_sql(query_context), query_context, False
    if (
        query_context.address_filter_sql is None
        or query_context.knn_order_sql is not None
        or not _is_unified_address_table(query_context.address_table)
        or query_context.address_assurance_sql == "TRUE"
        or (candidate_npis is None and query_context.taxonomy_index_sql is not None)
    ):
        return None, query_context, False
    return _membership_npi_sql(query_context), query_context, False


def _empty_evidence_probe_rows(npi_rows: list[dict[str, Any]], *, limit: int) -> list[dict[str, Any]]:
    """Preserve exact source-exhausted semantics when entity_address_evidence is unavailable."""
    raw_source_exhausted = next(
        (bool(npi_row["_ptg_source_exhausted"]) for npi_row in npi_rows if "_ptg_source_exhausted" in npi_row),
        None,
    )
    is_exhausted = raw_source_exhausted if raw_source_exhausted is not None else len(npi_rows) < max(int(limit), 1)
    return [{"_ptg_probe_empty": True, "_ptg_source_exhausted": is_exhausted}]


async def _membership_npi_rows(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    *,
    candidate_npis: tuple[int, ...] | None,
    limit: int,
    offset: int = 0,
) -> list[dict[str, Any]] | None:
    """Read only source-assured NPIs for location eligibility checks."""
    if candidate_npis == ():
        return []
    query_context = await serving_override("_membership_location_query", _membership_location_query)(
        session,
        serving_tables,
        args,
        candidate_npis=candidate_npis,
        limit=limit,
        offset=offset,
    )
    if query_context is None:
        return None
    npi_sql, exec_context, is_zcta_reverse = _select_npi_lookup_strategy(
        query_context, candidate_npis=candidate_npis, limit=limit, offset=offset
    )
    if npi_sql is None:
        return await serving_override("_membership_location_rows", _membership_location_rows)(
            session,
            serving_tables,
            args,
            candidate_npis=candidate_npis,
            limit=limit,
            offset=offset,
        )
    npi_rows = await serving_override("_execute_membership_location_sql", _execute_membership_location_sql)(
        session, exec_context, npi_sql, offset=offset
    )
    if is_zcta_reverse and npi_rows and all(npi_row.get("npi") is None for npi_row in npi_rows):
        return []
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    if npi_rows and not await serving_override("_is_relation_available", _is_relation_available)(
        session, f"{schema}.entity_address_evidence"
    ):
        return _empty_evidence_probe_rows(npi_rows, limit=limit) if candidate_npis is None else []
    return npi_rows
