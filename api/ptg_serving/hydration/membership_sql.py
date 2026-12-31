# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Dynamic membership location query builders and KNN planning guards."""

from __future__ import annotations

from collections.abc import Mapping
from contextlib import nullcontext
from typing import Any

from sqlalchemy import text

from api.address_source_filter import (
    address_source_filter_sql,
    parse_min_address_sources,
)
from api.provider_demographic_filters import provider_sex_exists_sql
from api.provider_specialty_filters import (
    provider_specialty_taxonomy_semijoin_sql,
    resolve_provider_specialty_filter,
)
from api.ptg2_address_assurance_sql import resolve_zcta_relation_sql
from api.ptg2_address_policy import postal_box_address_sql
from api.ptg2_geo_policy import (
    provider_address_geo_references,
    provider_address_location_filter_sql,
)
from api.ptg2_serving_utils import (
    _normalize_zip5,
    _row_mapping,
)
from api.ptg2_serving_utils import has_location_filter as _has_location_filter
from api.ptg2_types import PTG2ServingTables
from api.ptg_serving.address.corroboration import _inferred_provider_taxonomy_rule
from api.ptg_serving.address.models import (
    PTG2_SCHEMA,
    _is_unified_address_table,
    _ptg2_address_zip5_sql,
)
from api.ptg_serving.compat import serving_override
from api.ptg_serving.hydration.enrichment import _manifest_provider_predicates
from api.ptg_serving.hydration.membership_templates import (
    _membership_address_assurance_sql,
    _membership_address_table_for_request,
    _membership_geo_sql,
    _membership_inferred_taxonomy_filters,
    _membership_knn_order_sql,
    _membership_location_parameters,
    _membership_taxonomy_index_sql,
    _MembershipLocationQuery,
    _ptg2_npi_scope_table,
    _uses_npi_search_taxonomy_projection,
)
from api.ptg_serving.manifests.scope import (
    _require_strict_shared_v3,
    _required_shared_snapshot_key,
)


def _membership_taxonomy_filters(
    args: dict[str, Any],
    parameter_map: dict[str, Any],
) -> list[str]:
    """Build provider predicates that must run before location limits."""
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    filter_clauses: list[str] = []
    provider_sex_predicate = serving_override("provider_sex_exists_sql", provider_sex_exists_sql)(
        "addr.npi",
        parameter_map,
        "membership_provider_sex",
        args.get("provider_sex_code"),
        schema=schema,
    )
    if provider_sex_predicate:
        filter_clauses.append(provider_sex_predicate)
    specialty_filter = serving_override("resolve_provider_specialty_filter", resolve_provider_specialty_filter)(args)
    if specialty_filter.active:
        filter_clauses.append(
            "addr.npi IN ("
            + provider_specialty_taxonomy_semijoin_sql(
                parameter_map,
                "membership_location_specialty",
                specialty_filter,
                schema=schema,
            )
            + ")"
        )
    filter_clauses.extend(_membership_inferred_taxonomy_filters(args, parameter_map))
    return filter_clauses


def _membership_spatial_filter_sql(
    request_arg_map: Mapping[str, Any],
    *,
    uses_unified_addresses: bool,
    address_zip5_sql: str,
    parameter_map: dict[str, Any],
) -> tuple[str | None, str] | None:
    """Build one coherent ZIP/radius predicate and distance projection."""

    geo_sql_parts = serving_override("_membership_geo_sql", _membership_geo_sql)(
        request_arg_map,
        uses_unified_addresses=uses_unified_addresses,
        parameter_map=parameter_map,
    )
    if geo_sql_parts is None:
        return None
    distance_sql, geo_clauses = geo_sql_parts
    zip5 = _normalize_zip5(request_arg_map.get("zip5") or request_arg_map.get("zip"))
    zip_clause = None
    if zip5:
        parameter_map["zip5"] = zip5
        zip_clause = f"{address_zip5_sql} = :zip5"
    if uses_unified_addresses and (zip_clause or geo_clauses):
        return (
            serving_override("provider_address_location_filter_sql", provider_address_location_filter_sql)(
                "addr",
                schema_name=serving_override("PTG2_SCHEMA", PTG2_SCHEMA),
                exact_zip_predicate=zip_clause,
                radius_predicates=geo_clauses,
            ),
            distance_sql,
        )
    if zip_clause:
        legacy_spatial_filter = f"({zip_clause} OR ({' AND '.join(geo_clauses)}))" if geo_clauses else zip_clause
        return legacy_spatial_filter, distance_sql
    return (" AND ".join(geo_clauses) or None), distance_sql


def _membership_filter_sql(
    args: dict[str, Any],
    *,
    candidate_npis: tuple[int, ...] | None,
    uses_unified_addresses: bool,
    address_zip5_sql: str,
    parameter_map: dict[str, Any],
    literal_service_address_types: bool = False,
    include_taxonomy_filters: bool = True,
) -> tuple[str, str] | None:
    """Build address filters with source-backed spatial coherence."""
    address_type_filter = (
        "addr.type IN ('primary', 'secondary', 'practice', 'site')"
        if literal_service_address_types
        else "addr.type = ANY(CAST(:address_types AS varchar[]))"
    )
    filter_clauses = ["addr.npi IS NOT NULL", address_type_filter]
    if candidate_npis is not None:
        if not candidate_npis:
            return None
        filter_clauses.append("addr.npi = ANY(CAST(:candidate_npis AS bigint[]))")
        parameter_map["candidate_npis"] = list(candidate_npis)
    if include_taxonomy_filters:
        filter_clauses.extend(
            serving_override("_membership_taxonomy_filters", _membership_taxonomy_filters)(args, parameter_map)
        )
    state_code = str(args.get("state") or "").strip().upper()
    city_name = str(args.get("city") or "").strip().upper()
    if state_code:
        filter_clauses.append("UPPER(COALESCE(addr.state_name, '')) = :state_value")
        parameter_map["state_value"] = state_code
    if city_name:
        filter_clauses.append("UPPER(COALESCE(addr.city_name, '')) = :city_value")
        parameter_map["city_value"] = city_name
    spatial_sql_parts = _membership_spatial_filter_sql(
        args,
        uses_unified_addresses=uses_unified_addresses,
        address_zip5_sql=address_zip5_sql,
        parameter_map=parameter_map,
    )
    if spatial_sql_parts is None:
        return None
    spatial_filter_sql, distance_sql = spatial_sql_parts
    if spatial_filter_sql:
        filter_clauses.append(spatial_filter_sql)
    elif uses_unified_addresses and _has_location_filter(
        args,
        include_npi=False,
    ):
        filter_clauses.append(f"NOT {postal_box_address_sql('addr')}")
    if args.get("npi") not in (None, "", "null"):
        try:
            parameter_map["provider_npi"] = int(args["npi"])
        except TypeError, ValueError:
            return None
        filter_clauses.append("addr.npi = :provider_npi")
    return " AND ".join(filter_clauses), distance_sql


def _membership_scope_projection_sql(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
) -> str:
    """Use the startup-attested NPI taxonomy GIN as coarse admission."""

    if not _uses_npi_search_taxonomy_projection():
        return "TRUE"
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    predicates = []
    specialty_filter = serving_override("resolve_provider_specialty_filter", resolve_provider_specialty_filter)(args)
    if specialty_filter.taxonomy_codes:
        parameter_map["membership_scope_specialty_taxonomy_codes"] = list(specialty_filter.taxonomy_codes)
        predicates.append(
            "scope_provider.search_taxonomy_codes && CAST(:membership_scope_specialty_taxonomy_codes AS varchar[])"
        )
    elif specialty_filter.classification:
        parameter_map["membership_scope_specialty_classification"] = specialty_filter.classification
        base_only_sql = (
            "AND NULLIF(BTRIM(COALESCE(scope_nucc.specialization, '')), '') IS NULL"
            if not specialty_filter.include_subspecialties
            else ""
        )
        predicates.append(
            "scope_provider.search_taxonomy_codes && ARRAY("
            f"SELECT scope_nucc.code FROM {schema}.nucc_taxonomy scope_nucc "
            "WHERE LOWER(COALESCE(scope_nucc.classification, '')) = "
            "LOWER(:membership_scope_specialty_classification) "
            f"{base_only_sql})"
        )
    inferred_rule = serving_override("_inferred_provider_taxonomy_rule", _inferred_provider_taxonomy_rule)(dict(args))
    if inferred_rule is not None:
        parameter_name = "membership_scope_inferred_taxonomy_codes"
        parameter_map[parameter_name] = list(inferred_rule.taxonomy_codes)
        predicates.append(f"scope_provider.search_taxonomy_codes && CAST(:{parameter_name} AS varchar[])")
    return " AND ".join(predicates) or "TRUE"


async def _membership_exact_scope_npis(
    session,
    serving_tables: PTG2ServingTables,
    args: Mapping[str, Any],
    *,
    limit: int,
) -> tuple[int, ...]:
    """Filter an authoritative snapshot scope in PostgreSQL under one hard cap."""

    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    query_parameters_by_name: dict[str, Any] = {
        "shared_snapshot_key": serving_override("_required_shared_snapshot_key", _required_shared_snapshot_key)(
            serving_tables
        ),
        "limit": max(int(limit), 1),
    }
    predicates = serving_override("_manifest_provider_predicates", _manifest_provider_predicates)(
        args,
        query_parameters_by_name,
        npi_sql="scope_npis.npi",
    )
    predicate_sql = " AND ".join(predicates)
    projection_sql = _membership_scope_projection_sql(args, query_parameters_by_name)
    exact_scope = await session.execute(
        text(
            f"""
            SELECT scope_npis.npi
            FROM {schema}.npi scope_provider
            JOIN {serving_override("_ptg2_npi_scope_table", _ptg2_npi_scope_table)(serving_tables)} scope_npis
              ON scope_npis.npi = scope_provider.npi
            WHERE scope_npis.snapshot_key = :shared_snapshot_key
              AND {projection_sql}
              {"AND " + predicate_sql if predicate_sql else ""}
            LIMIT :limit
            """
        ),
        query_parameters_by_name,
    )
    return tuple(
        sorted(
            int(npi_by_field["npi"])
            for npi_by_field in (_row_mapping(npi_record) for npi_record in exact_scope)
            if npi_by_field.get("npi") is not None
        )
    )


def _assemble_membership_location_query(
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    *,
    schema: str,
    address_table: str,
    parameter_map: dict[str, Any],
    knn_order_sql: str | None,
    filter_plan: tuple[tuple[str, str], str, str | None],
) -> _MembershipLocationQuery:
    uses_unified = _is_unified_address_table(address_table)
    (address_filter_sql, distance_sql), knn_prefilter_sql, taxonomy_index_sql = filter_plan
    parameter_map["shared_snapshot_key"] = serving_override(
        "_required_shared_snapshot_key", _required_shared_snapshot_key
    )(serving_tables)
    provider_clauses = [
        *serving_override("_membership_taxonomy_filters", _membership_taxonomy_filters)(dict(args), parameter_map),
        *(["addr.npi = :provider_npi"] if "provider_npi" in parameter_map else []),
    ]
    address_only_filter_sql = address_filter_sql
    for clause in provider_clauses:
        if clause and clause in address_only_filter_sql:
            address_only_filter_sql = address_only_filter_sql.replace(f" AND {clause}", "")
            address_only_filter_sql = address_only_filter_sql.replace(f"{clause} AND ", "")
    has_spatial_identity_coherence = bool(
        uses_unified
        and ("geo_min_lat" in parameter_map or "zip5" in parameter_map)
        and address_filter_sql is not None
        and "addr.type IN ('primary', 'secondary', 'practice', 'site')" in address_filter_sql
    )
    return _MembershipLocationQuery(
        address_table=address_table,
        npi_scope_table=serving_override("_ptg2_npi_scope_table", _ptg2_npi_scope_table)(serving_tables),
        filter_sql=f"npi_scope.snapshot_key = :shared_snapshot_key AND ({address_filter_sql})",
        parameter_map=parameter_map,
        distance_sql=distance_sql,
        knn_order_sql=knn_order_sql,
        address_assurance_sql=_membership_address_assurance_sql(args, uses_unified),
        address_filter_sql=address_filter_sql,
        taxonomy_index_sql=taxonomy_index_sql,
        knn_prefilter_sql=knn_prefilter_sql,
        provider_filter_sql=" AND ".join(provider_clauses) or "TRUE",
        zcta_relation_sql=resolve_zcta_relation_sql(schema, uses_unified=uses_unified, parameter_map=parameter_map),
        address_only_filter_sql=address_only_filter_sql,
        has_spatial_identity_coherence=has_spatial_identity_coherence,
    )


async def _membership_location_query(
    session,
    serving_tables: PTG2ServingTables,
    args: dict[str, Any],
    *,
    candidate_npis: tuple[int, ...] | None,
    coarse_taxonomy_knn: bool = False,
    limit: int,
    offset: int = 0,
) -> _MembershipLocationQuery | None:
    """Build one bounded address lookup against immutable snapshot membership."""
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    geo_ctx = (
        provider_address_geo_references(session, schema_name=schema, request_args=args)
        if callable(getattr(session, "scalar", None))
        else nullcontext()
    )
    async with geo_ctx:
        serving_override("_require_strict_shared_v3", _require_strict_shared_v3)(serving_tables)
        address_table = await serving_override(
            "_membership_address_table_for_request",
            _membership_address_table_for_request,
        )(session, args)
        if not address_table:
            return None
        uses_unified = _is_unified_address_table(address_table)
        parameter_map = _membership_location_parameters(uses_unified_addresses=uses_unified, limit=limit, offset=offset)
        knn_order_sql = _membership_knn_order_sql(
            args, candidate_npis=candidate_npis, uses_unified_addresses=uses_unified, offset=offset
        )
        filter_sql_parts, knn_prefilter_sql, taxonomy_index_sql = _membership_location_filter_plan(
            args,
            parameter_map,
            knn_order_sql,
            candidate_npis=candidate_npis,
            coarse_taxonomy_knn=coarse_taxonomy_knn,
            uses_unified_addresses=uses_unified,
        )
        if filter_sql_parts is None:
            return None
        return _assemble_membership_location_query(
            serving_tables,
            args,
            schema=schema,
            address_table=address_table,
            parameter_map=parameter_map,
            knn_order_sql=knn_order_sql,
            filter_plan=(filter_sql_parts, knn_prefilter_sql, taxonomy_index_sql),
        )


def _membership_knn_prefilter_sql(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
    knn_order_sql: str | None,
) -> str:
    """Render exact provider predicates before raw KNN limits."""
    return (
        " AND ".join(
            serving_override("_membership_taxonomy_filters", _membership_taxonomy_filters)(dict(args), parameter_map)
            if knn_order_sql is not None
            else ()
        )
        or "TRUE"
    )


def _membership_projection_knn_prefilter_sql(
    args: Mapping[str, Any], parameter_map: dict[str, Any], knn_order_sql: str | None
) -> str:
    """Render the attested taxonomy superset before broad raw KNN limits."""
    if knn_order_sql is None:
        return "TRUE"
    if not _uses_npi_search_taxonomy_projection():
        return _membership_knn_prefilter_sql(args, parameter_map, knn_order_sql)
    projection_sql = _membership_scope_projection_sql(args, parameter_map)
    if projection_sql == "TRUE":
        return _membership_knn_prefilter_sql(args, parameter_map, knn_order_sql)
    schema = serving_override("PTG2_SCHEMA", PTG2_SCHEMA)
    return (
        f"EXISTS (SELECT 1 FROM {schema}.npi scope_provider "
        f"WHERE scope_provider.npi = addr.npi AND ({projection_sql}) OFFSET 0)"
    )


def _membership_location_taxonomy_index_sql(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
    uses_unified_addresses: bool,
    include_taxonomy_filters: bool,
) -> str | None:
    """Use the unified taxonomy index only for spatial requests."""
    has_spatial_filter = (
        args.get("lat") not in (None, "", "null")
        or args.get("long") not in (None, "", "null")
        or bool(_normalize_zip5(args.get("zip5") or args.get("zip")))
    )
    if (
        not uses_unified_addresses
        or not include_taxonomy_filters
        or not has_spatial_filter
        or "candidate_npis" in parameter_map
    ):
        return None
    return _membership_taxonomy_index_sql(args, parameter_map)


def _membership_location_filter_plan(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
    knn_order_sql: str | None,
    *,
    candidate_npis: tuple[int, ...] | None,
    coarse_taxonomy_knn: bool,
    uses_unified_addresses: bool,
) -> tuple[tuple[str, str] | None, str, str | None]:
    """Choose the pre-limit and exact predicates for one location query."""

    uses_coarse_taxonomy_knn = bool(coarse_taxonomy_knn and knn_order_sql is not None)
    include_taxonomy_filters = bool(knn_order_sql is None or uses_coarse_taxonomy_knn)
    knn_prefilter_sql = (
        _membership_projection_knn_prefilter_sql(args, parameter_map, knn_order_sql)
        if uses_coarse_taxonomy_knn
        else _membership_knn_prefilter_sql(args, parameter_map, knn_order_sql)
    )
    filter_sql_parts = _membership_filter_sql(
        dict(args),
        candidate_npis=candidate_npis,
        uses_unified_addresses=uses_unified_addresses,
        address_zip5_sql=_ptg2_address_zip5_sql("addr", unified=uses_unified_addresses),
        parameter_map=parameter_map,
        literal_service_address_types=uses_unified_addresses,
        include_taxonomy_filters=include_taxonomy_filters,
    )
    taxonomy_index_sql = (
        None
        if knn_order_sql is not None or candidate_npis is not None
        else _membership_location_taxonomy_index_sql(
            args,
            parameter_map,
            uses_unified_addresses,
            include_taxonomy_filters,
        )
    )
    minimum_sources = parse_min_address_sources(args)
    if minimum_sources:
        source_predicate = address_source_filter_sql("addr", minimum_sources, has_source_count=uses_unified_addresses)
        parameter_map["min_address_sources"] = minimum_sources
        if filter_sql_parts is not None:
            filter_sql_parts = (f"({filter_sql_parts[0]}) AND ({source_predicate})", filter_sql_parts[1])
        if knn_order_sql is not None:
            knn_prefilter_sql = f"({knn_prefilter_sql}) AND ({source_predicate})"
    return filter_sql_parts, knn_prefilter_sql, taxonomy_index_sql
