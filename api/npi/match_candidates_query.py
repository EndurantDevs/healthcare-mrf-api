# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Query parameter validation and SQL assembly for /npi/match-candidates."""

from __future__ import annotations

import asyncio
import contextlib
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import sanic.exceptions
from sqlalchemy.sql import text

from api.address_score_filter import is_strict_address_score, parse_min_address_score_with_flag
from api.address_source_filter import address_source_filter_sql, parse_min_address_sources
from api.endpoint.npi_match_candidates_sql import (
    _match_geo_distance_expr,
    build_match_candidate_locations_sql,
    build_match_candidate_taxonomy_arms,
    build_match_candidate_taxonomy_filter_sql,
    build_matched_npis_address_from_sql,
)
from api.match_candidate_names import clinician_name_page_query, matching_clinician_npis
from api.match_candidate_parameters import (
    _entity_kind_from_code,
    _normalize_match_candidate_entity_type,
    _normalize_match_candidate_float,
    _normalize_match_candidate_limit,
    clinician_name_filter,
)
from api.network_address_scope import is_scoped_address_relation
from api.npi import npi_endpoint
from api.npi_address_score_helpers import (
    _list_address_score_filter_sql,
    _match_candidate_column_sql_for_unified,
    _non_overlapping_facility_ownership_sql,
    resolve_cached_table_columns,
)
from api.provider_directory_dataset_sql import current_geo_evidence_sql
from api.provider_directory_overlay_members import (
    MatchCandidateRunner,
    execute_match_candidates_with_overlay_fallback,
)
from api.provider_list_sql import (
    _address_phone_candidates_lateral_from,
    _address_phone_digits_filter,
    _address_site_key_filter,
    _build_address_phone_candidates_cte,
    _is_unified_address_table,
    _PhoneCandidatesOptions,
    _provider_list_address_type_clause,
    _sql_with_prefix_ctes,
)
from api.telehealth_filter import reject_include_telehealth_param, spatial_telehealth_exclusion_sql
from db.models import NPIData, NPIDataTaxonomy, NUCCTaxonomy


@dataclass(frozen=True, slots=True)
class _MatchLocatorContext:
    selected_locator: str | None
    selected_locator_name: str | None
    phone_candidates_cte: str | None
    address_from_sql: str
    phone_provider_directory_match: str
    phone_source_record_ids: str


def _normalize_match_candidate_term(raw_value: Any, *, param_name: str) -> str | None:
    return npi_endpoint()._normalize_text_filter(raw_value, param_name=param_name, max_length=128)


def _taxonomy_scope_tokens(raw_scope: Any) -> tuple[tuple[str, ...], tuple[str, ...]]:
    if raw_scope in (None, "", "null"):
        return (), ()
    exact_codes: list[str] = []
    prefixes: list[str] = []
    seen_tokens: set[str] = set()
    for raw_token in re.split(r"[,;]", str(raw_scope)):
        cleaned_token = raw_token.strip().upper()
        if not cleaned_token:
            continue
        is_prefix = cleaned_token.endswith("*")
        token = cleaned_token[:-1] if is_prefix else cleaned_token
        if not re.fullmatch(r"[A-Z0-9]{2,16}", token):
            raise sanic.exceptions.InvalidUsage("taxonomy_scope must contain NUCC codes or prefixes like 261Q*")
        dedupe_key = f"{token}*" if is_prefix else token
        if dedupe_key in seen_tokens:
            continue
        seen_tokens.add(dedupe_key)
        if is_prefix:
            prefixes.append(token)
        else:
            exact_codes.append(token)
    return tuple(exact_codes), tuple(prefixes)


def _parse_match_locator_params(args: Any) -> dict[str, Any]:
    ep = npi_endpoint()
    address_site_key = ep._normalize_uuid_key(args.get("address_site_key"), "address_site_key")
    address_key = ep._normalize_address_key(args.get("address_key"))
    latitude = _normalize_match_candidate_float(
        args.get("lat"),
        param_name="lat",
        minimum=-90.0,
        maximum=90.0,
    )
    longitude = _normalize_match_candidate_float(
        args.get("long"),
        param_name="long",
        minimum=-180.0,
        maximum=180.0,
    )
    if (latitude is None) != (longitude is None):
        raise sanic.exceptions.InvalidUsage("lat and long must be provided together")
    radius_miles = _normalize_match_candidate_float(
        args.get("radius_miles"),
        param_name="radius_miles",
        minimum=0.01,
        maximum=ep._MATCH_CANDIDATES_MAX_RADIUS_MILES,
    )
    if latitude is not None and radius_miles is None:
        radius_miles = ep._MATCH_CANDIDATES_DEFAULT_RADIUS_MILES
    phone_digits = ep._normalize_phone_digits(args.get("phone"))
    return {
        "address_site_key": address_site_key,
        "address_key": address_key,
        "lat": latitude,
        "long": longitude,
        "radius_miles": radius_miles,
        "phone_digits": phone_digits,
    }


def _parse_match_filter_params(args: Any) -> dict[str, Any]:
    ep = npi_endpoint()
    entity_type_code = _normalize_match_candidate_entity_type(
        args.get("entity_type_code"),
        args.get("entity_kind"),
    )
    clinician_name = clinician_name_filter(args, entity_type_code)
    if clinician_name is not None:
        entity_type_code = 1
    taxonomy_exact, taxonomy_prefixes = _taxonomy_scope_tokens(args.get("taxonomy_scope"))
    provider_type = _normalize_match_candidate_term(args.get("provider_type"), param_name="provider_type")
    specialty = _normalize_match_candidate_term(args.get("specialty"), param_name="specialty")
    if provider_type and specialty and provider_type.strip().lower() != specialty.strip().lower():
        raise sanic.exceptions.InvalidUsage("provider_type and specialty must match when both are provided")
    provider_type = provider_type or specialty
    include_subspecialties = ep._is_truthy_arg(args.get("include_subspecialties"), default=True)
    include_sources = ep._is_truthy_arg(args.get("include_sources"), default=False)
    include_evidence = ep._is_truthy_arg(args.get("include_evidence"), default=False)
    is_debug_requested = ep._is_truthy_arg(args.get("debug"), default=False)
    if is_debug_requested:
        include_sources = True
        include_evidence = True
    min_score, is_score_explicit = parse_min_address_score_with_flag(args)
    return {
        "clinician_name": clinician_name,
        "entity_type_code": entity_type_code,
        "entity_kind": _entity_kind_from_code(entity_type_code),
        "taxonomy_exact": taxonomy_exact,
        "taxonomy_prefixes": taxonomy_prefixes,
        "provider_type": provider_type,
        "include_subspecialties": include_subspecialties,
        "include_sources": include_sources,
        "include_evidence": include_evidence,
        "debug": is_debug_requested,
        "limit": _normalize_match_candidate_limit(args.get("limit")),
        "min_address_sources": parse_min_address_sources(args),
        "min_address_score": min_score,
        "min_address_score_explicit": is_score_explicit,
        "strict_address_score": is_strict_address_score(args),
    }


async def _resolve_match_specialty_filter(
    request: Any,
    provider_type: str | None,
    *,
    include_subspecialties: bool,
    request_session: Any,
) -> Any:
    if not provider_type:
        return None
    ep = npi_endpoint()
    resolved_session = request_session if request_session is not None else ep._request_session(request)
    if resolved_session is not None:
        await ep.ensure_specialty_resolution_cache(resolved_session)
    else:
        async with ep.db.acquire() as conn:
            await ep.ensure_specialty_resolution_cache(conn)
    specialty_filter = ep.resolve_provider_specialty_filter(
        {
            "specialty": provider_type,
            "include_subspecialties": include_subspecialties,
        }
    )
    if specialty_filter.unresolved_specialty:
        suggestion_note = ""
        if specialty_filter.suggested_specialties:
            suggestion_note = f" Suggestions: {', '.join(specialty_filter.suggested_specialties)}."
        raise sanic.exceptions.InvalidUsage(f"Unrecognized provider_type: {provider_type}.{suggestion_note}")
    return specialty_filter


async def _normalize_match_candidate_params(request: Any, *, request_session: Any = None) -> dict[str, Any]:
    """Validate and normalize provider candidate-match query parameters."""
    ep = npi_endpoint()
    args = request.args
    reject_include_telehealth_param(args, request=request)
    unknown_params = sorted(set(args.keys()) - ep.MATCH_CANDIDATE_QUERY_PARAMS)
    if unknown_params:
        raise sanic.exceptions.InvalidUsage(f"unknown query parameter(s): {', '.join(unknown_params)}")
    locator_params = _parse_match_locator_params(args)
    filter_params = _parse_match_filter_params(args)
    if not (
        locator_params["address_site_key"]
        or locator_params["address_key"]
        or locator_params["lat"] is not None
        or locator_params["phone_digits"]
    ):
        raise sanic.exceptions.InvalidUsage(
            "provide at least one locator: address_site_key, address_key, lat+long, or phone"
        )
    specialty_filter = await _resolve_match_specialty_filter(
        request,
        filter_params["provider_type"],
        include_subspecialties=filter_params["include_subspecialties"],
        request_session=request_session,
    )
    return {
        **locator_params,
        **filter_params,
        "specialty_filter": specialty_filter,
    }


def _match_candidate_column_sql(address_table_sql: str, *, has_inferred_npi: bool = True) -> dict[str, str]:
    return _match_candidate_column_sql_for_unified(
        _is_unified_address_table(address_table_sql),
        has_inferred_npi=has_inferred_npi,
    )


def _current_provider_directory_geo_evidence_sql(*, has_member_record_ids: bool = True) -> str:
    """Return exact current-overlay provenance for bounded geo candidates."""
    ep = npi_endpoint()
    return current_geo_evidence_sql(
        ep._schema_cache_key("provider_directory_source"),
        ep._schema_cache_key("provider_directory_endpoint_dataset"),
        ep._schema_cache_key("provider_directory_dataset_resource"),
        ep._schema_cache_key("provider_directory_address_overlay"),
        has_member_record_ids=has_member_record_ids,
    )


def _match_candidate_taxonomy_filter_sql(
    params: dict[str, Any],
    query_params: dict[str, Any],
    *,
    npi_sql: str = "cl.npi",
    use_taxonomy_array: bool = False,
    has_entity_type: bool = True,
) -> str:
    """Build taxonomy filter SQL using taxonomy_array on unified rows when enabled."""
    ep = npi_endpoint()
    return build_match_candidate_taxonomy_filter_sql(
        params,
        query_params,
        taxonomy_table_sql=ep._schema_cache_key(NPIDataTaxonomy.__tablename__),
        nucc_table_sql=ep._schema_cache_key(NUCCTaxonomy.__tablename__),
        npi_sql=npi_sql,
        use_taxonomy_array=use_taxonomy_array,
        has_entity_type=has_entity_type,
    )


def _match_address_predicates(
    params: Mapping[str, Any],
    address_table_sql: str,
    columns: Mapping[str, str],
    bound_parameter_map: dict[str, Any],
) -> tuple[list[str], int, int, bool]:
    is_unified_table = _is_unified_address_table(address_table_sql)
    has_inferred_npi = bool(params.get("_has_inferred_npi", True))
    has_entity_type = bool(params.get("_has_entity_type", True))
    has_telehealth_only = bool(params.get("_has_telehealth_only", is_unified_table))
    address_predicates = [
        _provider_list_address_type_clause(
            "a",
            address_table_sql,
            include_service_locations=True,
        ),
        f"{columns['provider_npi']} IS NOT NULL",
    ]
    if is_unified_table and has_telehealth_only:
        address_predicates.append(spatial_telehealth_exclusion_sql("a"))
    minimum_sources = int(params.get("min_address_sources", 0) or 0)
    if minimum_sources:
        address_predicates.append(address_source_filter_sql("a", minimum_sources, has_source_count=is_unified_table))
        bound_parameter_map["min_address_sources"] = minimum_sources
    min_score = int(params.get("min_address_score") or 0)
    is_score_explicit = bool(params.get("min_address_score_explicit", False))
    has_v5_scores = bool(params.get("_has_v5_address_scores", False))
    active_min_score = min_score if (min_score and (is_score_explicit or has_v5_scores)) else 0
    if active_min_score:
        address_predicates.append(
            _list_address_score_filter_sql(
                "a",
                active_min_score,
                {},
                has_score_column=is_unified_table,
                explicit=is_score_explicit,
                address_table_sql=address_table_sql if is_unified_table else None,
                has_entity_type=has_entity_type,
                has_inferred_npi=has_inferred_npi,
            )
        )
    elif is_unified_table and has_entity_type:
        address_predicates.append(
            _non_overlapping_facility_ownership_sql("a", address_table_sql, has_inferred_npi=has_inferred_npi)
        )
    return address_predicates, minimum_sources, active_min_score, is_score_explicit


def _build_phone_locator_context(
    params: Mapping[str, Any],
    address_table_sql: str,
    editions: Sequence[Any],
    bound_parameter_map: dict[str, Any],
    score_settings: tuple[int, int, bool],
) -> _MatchLocatorContext:
    ep = npi_endpoint()
    minimum_sources, active_min_score, is_score_explicit = score_settings
    has_entity_type = bool(params.get("_has_entity_type", True))
    has_inferred_npi = bool(params.get("_has_inferred_npi", True))
    has_telehealth_only = bool(params.get("_has_telehealth_only", _is_unified_address_table(address_table_sql)))
    has_overlay_telehealth_only = bool(params.get("_has_overlay_telehealth_only", False))
    phone_candidates_cte = _build_address_phone_candidates_cte(
        address_table_sql,
        _PhoneCandidatesOptions(
            editions=editions,
            min_address_sources=minimum_sources,
            min_address_score=active_min_score,
            min_address_score_explicit=is_score_explicit,
            is_bounded=not params.get("clinician_name"),
            has_member_record_ids=bool(params.get("_has_overlay_member_record_ids", True)),
            schema=ep._runtime_db_schema(),
            has_entity_type=has_entity_type,
            has_inferred_npi=has_inferred_npi,
            include_telehealth=False,
            has_telehealth_only=has_telehealth_only,
            has_overlay_telehealth_only=has_overlay_telehealth_only,
        ),
    )
    bound_parameter_map["candidate_limit"] = min(
        max(int(params["limit"]) * 8, 20),
        ep._MATCH_CANDIDATES_MAX_INTERNAL_ROWS,
    )
    address_from_sql = _address_phone_candidates_lateral_from(
        address_table_sql,
        "a",
        minimum_sources,
        active_min_score,
        is_score_explicit,
        has_entity_type=has_entity_type,
        has_inferred_npi=has_inferred_npi,
        has_telehealth_only=has_telehealth_only,
    )
    return _MatchLocatorContext(
        selected_locator="true",
        selected_locator_name="phone",
        phone_candidates_cte=phone_candidates_cte,
        address_from_sql=address_from_sql,
        phone_provider_directory_match="phone_match.provider_directory_matched",
        phone_source_record_ids="COALESCE(phone_evidence.source_record_ids, ARRAY[]::varchar[])",
    )


def _select_match_locator(
    params: Mapping[str, Any],
    address_table_sql: str,
    editions: Sequence[Any],
    bound_parameter_map: dict[str, Any],
    score_settings: tuple[int, int, bool],
) -> _MatchLocatorContext:
    locator_candidates: list[tuple[str, str | None]] = []
    if params.get("address_site_key"):
        bound_parameter_map["address_site_key"] = params["address_site_key"]
        locator_candidates.append(("address_site_key", _address_site_key_filter("a", address_table_sql)))
    if params.get("address_key"):
        bound_parameter_map["address_key"] = params["address_key"]
        locator_candidates.append(("address_key", "a.address_key = CAST(:address_key AS uuid)"))
    if params.get("phone_digits"):
        bound_parameter_map["phone_digits"] = params["phone_digits"]
        locator_candidates.append(("phone", _address_phone_digits_filter("a", address_table_sql)))
    selected_locator_name, selected_locator = next(
        ((name, sql) for name, sql in locator_candidates if sql),
        (None, None),
    )
    if (
        selected_locator_name == "phone"
        and _is_unified_address_table(address_table_sql)
        and not is_scoped_address_relation(address_table_sql)
    ):
        return _build_phone_locator_context(params, address_table_sql, editions, bound_parameter_map, score_settings)
    return _MatchLocatorContext(
        selected_locator=selected_locator,
        selected_locator_name=selected_locator_name,
        phone_candidates_cte=None,
        address_from_sql=f"FROM {address_table_sql} AS a",
        phone_provider_directory_match="false",
        phone_source_record_ids="ARRAY[]::varchar[]",
    )


def _match_geo_locator_predicates(
    params: Mapping[str, Any],
    *,
    is_unified_table: bool,
    geo_distance_expr: str,
    bound_parameter_map: dict[str, Any],
) -> list[str]:
    if params.get("lat") is None or params.get("long") is None:
        return []
    latitude = float(params["lat"])
    longitude = float(params["long"])
    radius = float(params["radius_miles"])
    lat_delta = radius / 69.0
    lon_delta = radius / max(1.0, 69.0 * abs(math.cos(math.radians(latitude))))
    bound_parameter_map.update(
        {
            "lat": latitude,
            "long": longitude,
            "radius_miles": radius,
            "radius_meters": radius * 1609.34,
            "lat_min": latitude - lat_delta,
            "lat_max": latitude + lat_delta,
            "long_min": longitude - lon_delta,
            "long_max": longitude + lon_delta,
        }
    )
    if is_unified_table:
        return [
            "a.lat IS NOT NULL AND a.long IS NOT NULL "
            "AND COALESCE(a.address_precision, '') <> 'city_zip' "
            "AND ST_DWithin("
            "Geography(ST_MakePoint((a.long)::double precision, (a.lat)::double precision)), "
            "Geography(ST_MakePoint(CAST(:long AS double precision), CAST(:lat AS double precision))), "
            "CAST(:radius_meters AS double precision))"
        ]
    return [
        "a.lat IS NOT NULL AND a.long IS NOT NULL "
        "AND a.lat BETWEEN CAST(:lat_min AS numeric) AND CAST(:lat_max AS numeric) "
        "AND a.long BETWEEN CAST(:long_min AS numeric) AND CAST(:long_max AS numeric) "
        f"AND ({geo_distance_expr}) <= :radius_miles"
    ]


def _match_select_columns_sql(
    params: Mapping[str, Any],
    address_table_sql: str,
    columns: Mapping[str, str],
    locator_ctx: _MatchLocatorContext,
    geo_distance_expr: str,
) -> str:
    is_unified_table = _is_unified_address_table(address_table_sql)
    address_site_match = (
        "a.premise_key = CAST(:address_site_key AS uuid)"
        if is_unified_table and params.get("address_site_key")
        else "false"
    )
    address_key_match = "a.address_key = CAST(:address_key AS uuid)" if params.get("address_key") else "false"
    phone_match = (
        "true"
        if locator_ctx.phone_candidates_cte
        else _address_phone_digits_filter("a", address_table_sql)
        if params.get("phone_digits")
        else "false"
    )
    return f"""{columns["provider_npi"]}::bigint AS npi,
                   a.type AS address_type, a.first_line, a.second_line, a.city_name, a.state_name,
                   a.postal_code, a.country_code, a.telephone_number, a.phone_number,
                   a.lat::double precision AS lat, a.long::double precision AS long,
                   a.address_key::text AS address_key,
                   {columns["premise_key"]} AS address_site_key, {columns["address_precision"]} AS address_precision,
                   {columns["address_sources"]} AS address_sources, {columns["source_record_ids"]} AS source_record_ids,
                   {locator_ctx.phone_source_record_ids} AS phone_source_record_ids,
                   {columns["source_count"]}::integer AS source_count,
                   {columns["independent_source_count"]}::integer AS independent_source_count,
                   {columns["multi_source_confirmed"]}::boolean AS multi_source_confirmed,
                   {columns["entity_name"]} AS entity_name, {columns["location_key"]} AS location_key,
                   {columns["updated_at"]} AS address_updated_at,
                   ({address_site_match})::boolean AS address_site_key_matched,
                   ({address_key_match})::boolean AS address_key_matched,
                   ({phone_match})::boolean AS phone_matched,
                   ({locator_ctx.phone_provider_directory_match})::boolean AS phone_provider_directory_matched,
                   ({geo_distance_expr}) AS geo_distance_miles,
                   n.entity_type_code, n.provider_organization_name, n.provider_other_organization_name,
                   n.provider_first_name, n.provider_last_name, n.provider_credential_text, n.do_business_as"""


def _match_taxonomy_arms(
    params: dict[str, Any],
    bound_parameter_map: dict[str, Any],
    *,
    selected_locator: str | None,
    provider_npi_sql: str,
    is_unified_table: bool,
    has_entity_type: bool,
) -> list[str]:
    ep = npi_endpoint()
    if selected_locator is not None:
        taxonomy_filter = _match_candidate_taxonomy_filter_sql(
            params,
            bound_parameter_map,
            npi_sql=provider_npi_sql,
            use_taxonomy_array=is_unified_table,
            has_entity_type=has_entity_type,
        )
        return [] if taxonomy_filter == "1=1" else [taxonomy_filter]
    return build_match_candidate_taxonomy_arms(
        params,
        bound_parameter_map,
        taxonomy_table_sql=ep._schema_cache_key(NPIDataTaxonomy.__tablename__),
        nucc_table_sql=ep._schema_cache_key(NUCCTaxonomy.__tablename__),
        npi_sql=provider_npi_sql,
        use_taxonomy_array=is_unified_table,
    )


def _assemble_match_candidate_statement(
    params: Mapping[str, Any],
    locator_ctx: _MatchLocatorContext,
    candidate_locations_body: str,
) -> Any:
    ep = npi_endpoint()
    taxonomy_table_sql = ep._schema_cache_key(NPIDataTaxonomy.__tablename__)
    nucc_table_sql = ep._schema_cache_key(NUCCTaxonomy.__tablename__)
    filtered_geo_source_count_order = (
        "" if params.get("lat") is not None and params.get("long") is not None else "f.source_count DESC NULLS LAST,"
    )
    return text(
        f"""
        {_sql_with_prefix_ctes(locator_ctx.phone_candidates_cte)}candidate_locations AS (
            {candidate_locations_body}
        )
        SELECT f.*,
               COALESCE(
                   (
                       SELECT json_agg(
                                  json_build_object(
                                      'taxonomy_code', t.healthcare_provider_taxonomy_code,
                                      'primary', UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y',
                                      'classification', nu.classification,
                                      'specialization', nu.specialization,
                                      'section', nu.section,
                                      'display_name', nu.display_name
                                  )
                                  ORDER BY (UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y') DESC,
                                           t.healthcare_provider_taxonomy_code
                              )
                         FROM {taxonomy_table_sql} AS t
                    LEFT JOIN {nucc_table_sql} AS nu
                           ON nu.code = t.healthcare_provider_taxonomy_code
                        WHERE t.npi = f.npi
                   ),
                   '[]'::json
               ) AS taxonomy_list
          FROM candidate_locations AS f
      ORDER BY f.address_site_key_matched DESC,
               f.address_key_matched DESC,
               f.phone_matched DESC,
               f.phone_provider_directory_matched DESC,
               f.geo_distance_miles ASC NULLS LAST,
               {filtered_geo_source_count_order}
               f.npi
         LIMIT :candidate_limit
        """
    )


def _match_name_page_statement(
    params: dict[str, Any],
    locator_ctx: _MatchLocatorContext,
    columns: Mapping[str, str],
    address_predicates: list[str],
    bound_parameter_map: dict[str, Any],
    *,
    npi_table_sql: str,
    is_unified_table: bool,
) -> Any:
    if params.get("entity_type_code") is not None:
        address_predicates.append(
            f"EXISTS (SELECT 1 FROM {npi_table_sql} AS nf "
            f"WHERE nf.npi = {columns['provider_npi']} AND nf.entity_type_code = :entity_type_code)"
        )
    taxonomy_filter = _match_candidate_taxonomy_filter_sql(
        params,
        bound_parameter_map,
        npi_sql=columns["provider_npi"],
        use_taxonomy_array=is_unified_table,
        has_entity_type=bool(params.get("_has_entity_type", True)),
    )
    if taxonomy_filter != "1=1":
        address_predicates.append(taxonomy_filter)
    return clinician_name_page_query(
        _sql_with_prefix_ctes(locator_ctx.phone_candidates_cte),
        locator_ctx.address_from_sql,
        columns["provider_npi"],
        address_predicates,
        npi_table_sql,
    )


def _match_candidate_address_from_sql(
    address_table_sql: str,
    locator_ctx: _MatchLocatorContext,
    address_predicates: list[str],
    bound_parameter_map: dict[str, Any],
    *,
    provider_npi_sql: str,
    matched_npis: Sequence[int] | None,
    is_unified_table: bool,
    has_inferred_npi: bool,
) -> str:
    if matched_npis is None:
        return locator_ctx.address_from_sql
    address_predicates.append(f"{provider_npi_sql} = ANY(CAST(:matched_npis AS bigint[]))")
    bound_parameter_map["matched_npis"] = list(matched_npis)
    if (
        is_unified_table
        and not is_scoped_address_relation(address_table_sql)
        and locator_ctx.phone_candidates_cte is None
    ):
        return build_matched_npis_address_from_sql(
            address_table_sql, address_predicates[0], has_inferred_npi=has_inferred_npi
        )
    return locator_ctx.address_from_sql


def _build_full_match_statement(
    params: dict[str, Any],
    address_table_sql: str,
    columns: Mapping[str, str],
    locator_ctx: _MatchLocatorContext,
    address_predicates: list[str],
    bound_parameter_map: dict[str, Any],
    *,
    matched_npis: Sequence[int] | None,
    geo_distance_expr: str,
) -> Any:
    ep = npi_endpoint()
    has_inferred_npi = bool(params.get("_has_inferred_npi", True))
    is_unified_table = _is_unified_address_table(address_table_sql)
    npi_table_sql = ep._schema_cache_key(NPIData.__tablename__)
    taxonomy_arms = _match_taxonomy_arms(
        params,
        bound_parameter_map,
        selected_locator=locator_ctx.selected_locator,
        provider_npi_sql=columns["provider_npi"],
        is_unified_table=is_unified_table,
        has_entity_type=bool(params.get("_has_entity_type", True)),
    )
    address_from_sql = _match_candidate_address_from_sql(
        address_table_sql,
        locator_ctx,
        address_predicates,
        bound_parameter_map,
        provider_npi_sql=columns["provider_npi"],
        matched_npis=matched_npis,
        is_unified_table=is_unified_table,
        has_inferred_npi=has_inferred_npi,
    )
    if params.get("entity_type_code") is not None:
        address_predicates.append("n.entity_type_code = :entity_type_code")
    geo_order = (
        "" if params.get("lat") is not None and params.get("long") is not None else "source_count DESC NULLS LAST,"
    )
    order_tail_sql = (
        "address_site_key_matched DESC, address_key_matched DESC, phone_matched DESC, "
        f"phone_provider_directory_matched DESC, geo_distance_miles ASC NULLS LAST, {geo_order} location_key"
    )
    candidate_locations_body = build_match_candidate_locations_sql(
        _match_select_columns_sql(params, address_table_sql, columns, locator_ctx, geo_distance_expr),
        f"{address_from_sql}\n              JOIN {npi_table_sql} AS n ON n.npi = {columns['provider_npi']}",
        address_predicates,
        taxonomy_arms,
        (columns["provider_npi"], order_tail_sql),
    )
    return _assemble_match_candidate_statement(params, locator_ctx, candidate_locations_body)


def _match_candidate_query(
    params: dict[str, Any],
    address_table_sql: str,
    editions: Sequence[Any] = (),
    *,
    name_page: bool = False,
    matched_npis: Sequence[int] | None = None,
) -> tuple[Any, dict[str, Any]]:
    """Build the bounded provider candidate query and its bound parameters."""
    ep = npi_endpoint()
    is_unified_table = _is_unified_address_table(address_table_sql)
    columns = _match_candidate_column_sql(
        address_table_sql, has_inferred_npi=bool(params.get("_has_inferred_npi", True))
    )
    bound_parameter_map: dict[str, Any] = {
        "limit": int(params["limit"]),
        "candidate_limit": min(max(int(params["limit"]) * 8, 100), ep._MATCH_CANDIDATES_MAX_INTERNAL_ROWS),
    }
    address_predicates, minimum_sources, active_min_score, is_score_explicit = _match_address_predicates(
        params, address_table_sql, columns, bound_parameter_map
    )
    locator_ctx = _select_match_locator(
        params, address_table_sql, editions, bound_parameter_map, (minimum_sources, active_min_score, is_score_explicit)
    )
    geo_distance_expr = _match_geo_distance_expr(params, use_postgis=is_unified_table)
    geo_predicates = _match_geo_locator_predicates(
        params,
        is_unified_table=is_unified_table,
        geo_distance_expr=geo_distance_expr,
        bound_parameter_map=bound_parameter_map,
    )
    locator_where = ([locator_ctx.selected_locator] if locator_ctx.selected_locator else []) or geo_predicates
    address_predicates.append(f"({' OR '.join(locator_where)})")
    if params.get("entity_type_code") is not None:
        bound_parameter_map["entity_type_code"] = params["entity_type_code"]
    if name_page:
        stmt = _match_name_page_statement(
            params,
            locator_ctx,
            columns,
            address_predicates,
            bound_parameter_map,
            npi_table_sql=ep._schema_cache_key(NPIData.__tablename__),
            is_unified_table=is_unified_table,
        )
        return stmt, bound_parameter_map
    stmt = _build_full_match_statement(
        params,
        address_table_sql,
        columns,
        locator_ctx,
        address_predicates,
        bound_parameter_map,
        matched_npis=matched_npis,
        geo_distance_expr=geo_distance_expr,
    )
    return stmt, bound_parameter_map


_MATCH_CANDIDATE_REQUIRED_COLUMNS = frozenset(
    {
        "npi",
        "type",
        "first_line",
        "postal_code",
        "telephone_number",
        "phone_number",
        "lat",
        "long",
        "address_key",
        "premise_key",
        "taxonomy_array",
    }
)


async def _fetch_match_candidate_rows(params: dict[str, Any], *, session: Any = None) -> list[dict[str, Any]]:
    ep = npi_endpoint()
    address_table_sql = await ep._address_serving_table_sql(set(_MATCH_CANDIDATE_REQUIRED_COLUMNS), session=session)
    params_by_name = params
    if _is_unified_address_table(address_table_sql):
        unified_columns = await ep._warm_unified_table_columns(True, session)
        params_by_name = {
            **params_by_name,
            "_has_v5_address_scores": params_by_name.get("_has_v5_address_scores", "global_logit" in unified_columns),
            "_has_entity_type": not unified_columns or "entity_type" in unified_columns,
            "_has_inferred_npi": not unified_columns or "inferred_npi" in unified_columns,
            "_has_telehealth_only": not unified_columns or "is_telehealth_only" in unified_columns,
        }
    editions = (
        await ep._named_directory_editions(session, ep._runtime_db_schema())
        if params_by_name.get("phone_digits") and session is not None
        else ()
    )
    overlay_cache_key = ep._schema_cache_key(ep.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE)
    match_runner = MatchCandidateRunner(
        overlay_cache_key=overlay_cache_key,
        fallback_columns=ep._cache_get(ep._TABLE_COLUMNS_CACHE, overlay_cache_key),
        resolve_columns=resolve_cached_table_columns,
        build_query=lambda query_params, **kw: ep._match_candidate_query(
            query_params, address_table_sql, editions, **kw
        ),
        match_clinicians=matching_clinician_npis,
        execute_query=ep._execute_match_candidate_query,
    )
    try:
        async with asyncio.timeout(max(0.1, ep._MATCH_CANDIDATES_TIMEOUT_SECONDS)):
            candidate_query_result, rules_by_npi = await execute_match_candidates_with_overlay_fallback(
                params_by_name, match_runner, session=session
            )
            if candidate_query_result is None:
                return []
    except TimeoutError, asyncio.CancelledError:
        await ep._rollback_match_candidate_session(session)
        raise
    candidate_rows = [dict(getattr(entry, "_mapping", entry)) for entry in candidate_query_result.all()]
    if rules_by_npi is not None:
        for named_candidate in candidate_rows:
            named_candidate["clinician_name_match"] = rules_by_npi[named_candidate["npi"]]
    return candidate_rows


async def _execute_match_candidate_query(query: Any, query_params: dict[str, Any], session: Any) -> Any:
    ep = npi_endpoint()
    if session is not None:
        await ep._execute_stmt(text("SET LOCAL jit = off"), session=session)
    return await ep._execute_stmt(query, session=session, params=query_params)


async def _rollback_match_candidate_session(session: Any) -> None:
    if session is None:
        return
    for method_name in ("rollback", "close"):
        method = getattr(session, method_name, None)
        if method is None:
            continue
        with contextlib.suppress(Exception, asyncio.CancelledError):
            outcome = method()
            if asyncio.iscoroutine(outcome):
                await asyncio.shield(outcome)
