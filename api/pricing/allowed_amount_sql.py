# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders and query parameter helpers for strict-V3 allowed-amount fallback searches."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from functools import cache
from typing import Any

import sanic.exceptions
from sqlalchemy import text

from api.address_source_filter import address_source_filter_sql, parse_min_address_sources
from api.code_systems import reported_procedure_code_system
from api.pricing.parsing import (
    as_float,
    is_boolean_arg_enabled,
    normalize_zip5,
    parse_int,
    row_to_dict,
)
from api.provider_demographic_filters import normalize_provider_sex_code
from api.provider_specialty_filters import (
    provider_specialty_taxonomy_exists_sql,
    resolve_provider_specialty_filter,
)
from api.ptg2_address_policy import (
    PTG2_UNIFIED_ADDRESS_COLUMNS,
    PTG_NO_DISPLAY_ADDRESS_FIELDS,
    address_display_rank_sql,
    postal_box_address_sql,
)
from api.ptg2_geo_policy import (
    is_provider_address_geo_capability_available,
    provider_address_location_filter_sql,
)
from api.ptg2_response import _normalize_filter_string_list
from api.ptg2_serving import (
    _is_unified_address_table,
    _provider_taxonomy_summary_lateral_sql,
    _ptg2_address_serving_table,
    _ptg2_address_zip5_sql,
    _ptg2_geo_assured_address_sql,
    _ptg2_geo_distance_miles_sql,
    _ptg2_geo_dwithin_sql,
    _ptg2_provider_name_sql,
)
from api.ptg2_serving_utils import ein_plan_id_variants
from api.ptg2_snapshot import current_network_snapshots_for_plan, current_source_snapshot_id_for_plan
from process.ptg_parts.allowed_amounts import PTG2_ALLOWED_AMOUNT_CONTRACT
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

DEFAULT_PTG2_SCHEMA = "mrf"
ALLOWED_AMOUNT_DETAIL_LIMIT = 25
ALLOWED_AMOUNT_EMPTY_LOCATION_SELECT_SQL = """
    NULL::varchar AS state,
    NULL::varchar AS city,
    NULL::varchar AS zip5,
    NULL::double precision AS distance_miles,
    NULL::text AS address_payload
"""
ALLOWED_AMOUNT_LOCATION_SELECT_SQL = """
    allowed_location.state,
    allowed_location.city,
    allowed_location.zip5,
    allowed_location.distance_miles,
    allowed_location.address_payload
"""
ALLOWED_AMOUNT_NETWORK_STATUS_IN_NETWORK = "in_network"
ALLOWED_AMOUNT_NETWORK_STATUS_NOT_CONFIRMED = "out_of_network_or_not_confirmed_in_network"
ALLOWED_AMOUNT_NETWORK_STATUS_MIXED = "mixed_network_status"
ALLOWED_AMOUNT_NETWORK_SEMANTICS_IN_NETWORK = "in_network_historical_allowed_amounts"
ALLOWED_AMOUNT_NETWORK_SEMANTICS_OUT_OF_NETWORK = "out_of_network_historical_allowed_amounts"
ALLOWED_AMOUNT_NETWORK_SEMANTICS_MIXED = "mixed_historical_allowed_amounts"
ALLOWED_AMOUNT_UNVERIFIED_LOCATION_FIELD_NAMES = frozenset(
    {
        *PTG_NO_DISPLAY_ADDRESS_FIELDS,
        "distance_bucket",
    }
)


@cache
def allowed_amount_current_snapshot_sql(ptg2_schema: str = DEFAULT_PTG2_SCHEMA) -> str:
    """Return the SQL query resolving published current allowed-amount snapshots."""

    return f"""
    SELECT DISTINCT
           allowed_index->>'source_key' AS source_key,
           snapshot.snapshot_id
      FROM {ptg2_schema}.ptg2_current_source_snapshot allowed_pointer
      JOIN {ptg2_schema}.ptg2_snapshot snapshot
        ON snapshot.snapshot_id = allowed_pointer.snapshot_id
      CROSS JOIN LATERAL (
           SELECT snapshot.manifest->'allowed_amount_index' AS allowed_index
      ) manifest_contract
      JOIN {ptg2_schema}.ptg2_allowed_amount_plan plan_coverage
        ON plan_coverage.snapshot_id = snapshot.snapshot_id
       AND plan_coverage.plan_id = ANY(CAST(:plan_ids AS text[]))
       AND (
            :market_type = ''
            OR COALESCE(plan_coverage.plan_market_type, '') = ''
            OR COALESCE(plan_coverage.plan_market_type, '') = :market_type
       )
     WHERE snapshot.status = 'published'
       AND json_typeof(allowed_index) = 'object'
       AND allowed_index->>'contract' = :allowed_contract
       AND allowed_index->>'arch_version' = 'postgres_binary_v3'
       AND allowed_index->>'storage' = 'postgresql'
       AND allowed_index->>'snapshot_scoped' = 'true'
       AND allowed_index->>'current_source_key' = allowed_pointer.source_key
       AND NULLIF(allowed_index->>'source_key', '') IS NOT NULL
       AND (
            :requested_source_key = ''
            OR LOWER(allowed_index->>'source_key') = :requested_source_key
            OR LOWER(allowed_pointer.source_key) = :requested_source_key
       )
     ORDER BY source_key, snapshot.snapshot_id
"""


_ALLOWED_AMOUNT_SCOPE_CTES_TEMPLATE = """
        current_snapshots AS MATERIALIZED (
            SELECT current_snapshot.snapshot_id,
                   current_snapshot.source_key,
                   current_snapshot.plan_id,
                   current_snapshot.plan_market_type
              FROM unnest(
                       CAST(:snapshot_ids AS text[]),
                       CAST(:source_keys AS text[]),
                       CAST(:plan_ids AS text[]),
                       CAST(:plan_market_types AS text[])
                   ) AS current_snapshot(
                       snapshot_id,
                       source_key,
                       plan_id,
                       plan_market_type
                   )
              JOIN {ptg2_schema}.ptg2_snapshot snapshot
                ON snapshot.snapshot_id = current_snapshot.snapshot_id
             WHERE snapshot.status = 'published'
               AND (
                    :allow_release_snapshot
                    OR EXISTS (
                        SELECT 1
                          FROM {ptg2_schema}.ptg2_current_source_snapshot allowed_pointer
                         WHERE allowed_pointer.snapshot_id = snapshot.snapshot_id
                           AND allowed_pointer.source_key
                               = snapshot.manifest
                                   ->'allowed_amount_index'->>'current_source_key'
                    )
               )
               AND snapshot.manifest->'allowed_amount_index'->>'contract'
                   = :allowed_contract
               AND snapshot.manifest->'allowed_amount_index'->>'arch_version'
                   = 'postgres_binary_v3'
               AND snapshot.manifest->'allowed_amount_index'->>'storage'
                   = 'postgresql'
               AND snapshot.manifest->'allowed_amount_index'->>'snapshot_scoped'
                   = 'true'
               AND LOWER(COALESCE(
                       snapshot.manifest
                           ->'allowed_amount_index'->>'source_key',
                       ''
                   )) = LOWER(current_snapshot.source_key)
        ),
        eligible_items AS MATERIALIZED (
            SELECT DISTINCT
                   allowed_item.snapshot_id,
                   current_snapshot.source_key,
                   snapshot.import_run_id,
                   allowed_item.allowed_item_hash,
                   plan_coverage.plan_id,
                   plan_coverage.plan_market_type,
                   allowed_item.billing_code_type,
                   allowed_item.billing_code,
                   allowed_item.name,
                   allowed_item.description
              FROM current_snapshots current_snapshot
              JOIN {ptg2_schema}.ptg2_snapshot snapshot
                ON snapshot.snapshot_id = current_snapshot.snapshot_id
              JOIN {ptg2_schema}.ptg2_allowed_amount_plan plan_coverage
                ON plan_coverage.snapshot_id = snapshot.snapshot_id
               AND plan_coverage.plan_id = current_snapshot.plan_id
               AND (
                    current_snapshot.plan_market_type = ''
                    OR COALESCE(plan_coverage.plan_market_type, '') = ''
                    OR COALESCE(plan_coverage.plan_market_type, '')
                       = current_snapshot.plan_market_type
               )
              JOIN {ptg2_schema}.ptg2_allowed_amount_item allowed_item
                ON allowed_item.snapshot_id = plan_coverage.snapshot_id
               AND allowed_item.file_id = plan_coverage.file_id
               AND allowed_item.billing_code = :code
               AND (
                    :code_system = ''
                    OR UPPER(COALESCE(allowed_item.billing_code_type, ''))
                       = :code_system
               )
             WHERE snapshot.status = 'published'
               AND snapshot.manifest->'allowed_amount_index'->>'contract'
                   = :allowed_contract
               AND snapshot.manifest->'allowed_amount_index'->>'arch_version'
                   = 'postgres_binary_v3'
               AND snapshot.manifest->'allowed_amount_index'->>'storage'
                   = 'postgresql'
               AND snapshot.manifest->'allowed_amount_index'->>'snapshot_scoped'
                   = 'true'
        ),
        matching_evidence AS MATERIALIZED (
            SELECT
                expanded.npi::bigint AS npi,
                eligible_item.snapshot_id,
                eligible_item.source_key,
                eligible_item.import_run_id,
                eligible_item.plan_id,
                eligible_item.plan_market_type,
                eligible_item.billing_code_type,
                eligible_item.billing_code,
                eligible_item.name,
                eligible_item.description,
                allowed_payment.tin_type,
                allowed_payment.tin_value,
                allowed_payment.service_code,
                allowed_payment.billing_class,
                allowed_payment.setting,
                allowed_payment.allowed_amount::double precision
                    AS allowed_amount,
                allowed_payment.billing_code_modifier,
                allowed_payment.network_status,
                allowed_payment.network_semantics,
                provider_payment.billed_charge::double precision
                    AS billed_charge
              FROM eligible_items eligible_item
              JOIN {ptg2_schema}.ptg2_allowed_amount_payment allowed_payment
                ON allowed_payment.snapshot_id = eligible_item.snapshot_id
               AND allowed_payment.allowed_item_hash
                   = eligible_item.allowed_item_hash
              JOIN {ptg2_schema}.ptg2_allowed_amount_provider_payment
                   provider_payment
                ON provider_payment.snapshot_id = allowed_payment.snapshot_id
               AND provider_payment.payment_hash
                   = allowed_payment.payment_hash
               AND (
                    CAST(:npi AS bigint) IS NULL
                    OR provider_payment.npi
                       @> ARRAY[CAST(:npi AS bigint)]
               )
              CROSS JOIN LATERAL unnest(provider_payment.npi)
                   AS expanded(npi)
             WHERE expanded.npi > 0
               AND (
                    CAST(:npi AS bigint) IS NULL
                    OR expanded.npi = CAST(:npi AS bigint)
               )
               AND (
                    NOT :has_service_codes
                    OR EXISTS (
                        SELECT 1
                          FROM unnest(
                               COALESCE(
                                   allowed_payment.service_code,
                                   ARRAY[]::varchar[]
                               )
                          ) service_code(value)
                         WHERE UPPER(BTRIM(service_code.value))
                               = ANY(CAST(:service_codes AS text[]))
                    )
               )
               AND (
                    NOT :has_modifier_codes
                    OR (
                        SELECT array_agg(
                                   DISTINCT UPPER(BTRIM(modifier.value))
                                   ORDER BY UPPER(BTRIM(modifier.value))
                               )
                          FROM unnest(
                               COALESCE(
                                   allowed_payment.billing_code_modifier,
                                   ARRAY[]::varchar[]
                               )
                          ) modifier(value)
                         WHERE NULLIF(BTRIM(modifier.value), '') IS NOT NULL
                    ) = CAST(:modifier_codes AS text[])
               )
        )
"""

_ALLOWED_AMOUNT_PAGE_SQL_TEMPLATE = """
    WITH {scope_ctes_sql},
    provider_rollup AS MATERIALIZED (
        SELECT
            evidence.npi,
            MIN(evidence.allowed_amount) AS allowed_amount_min,
            MAX(evidence.allowed_amount) AS allowed_amount_max,
            AVG(evidence.allowed_amount) AS allowed_amount_avg,
            MIN(evidence.billed_charge) AS billed_charge_min,
            MAX(evidence.billed_charge) AS billed_charge_max,
            COUNT(*)::bigint AS evidence_count,
            array_agg(DISTINCT evidence.network_status)
                AS network_statuses,
            array_agg(DISTINCT evidence.network_semantics)
                AS network_semantics_values,
            array_agg(DISTINCT evidence.source_key) AS source_keys,
            array_agg(DISTINCT evidence.snapshot_id) AS snapshot_ids,
            array_agg(DISTINCT evidence.import_run_id) AS import_run_ids
          FROM matching_evidence evidence
         GROUP BY evidence.npi
    ),
    filtered_providers AS MATERIALIZED (
        SELECT
            provider_rollup.*,
            __PROVIDER_NAME_SQL__ AS provider_name,
            npi_data.provider_sex_code,
            __LOCATION_SELECT_SQL__
          FROM provider_rollup
          LEFT JOIN {ptg2_schema}.npi npi_data
            ON npi_data.npi = provider_rollup.npi
          __LOCATION_JOIN_SQL__
         WHERE TRUE
               __LOCATION_REQUIRED_SQL__
               __PROVIDER_FILTER_SQL__
    ),
    provider_page AS MATERIALIZED (
        SELECT *
          FROM filtered_providers
         ORDER BY
               distance_miles ASC NULLS LAST,
               allowed_amount_min ASC NULLS LAST,
               provider_name ASC NULLS LAST,
               npi ASC
         LIMIT :limit
        OFFSET :offset
    ),
    result_summary AS (
        SELECT
            COUNT(DISTINCT filtered_provider.npi)::bigint AS total,
            array_agg(DISTINCT evidence.network_status)
                FILTER (WHERE evidence.npi IS NOT NULL)
                AS network_statuses,
            array_agg(DISTINCT evidence.network_semantics)
                FILTER (WHERE evidence.npi IS NOT NULL)
                AS network_semantics_values,
            COALESCE(
                jsonb_agg(
                    DISTINCT jsonb_build_object(
                        'source_key', evidence.source_key,
                        'snapshot_id', evidence.snapshot_id,
                        'plan_id', evidence.plan_id,
                        'plan_market_type', evidence.plan_market_type,
                        'source_file_import_id',
                            regexp_replace(
                                COALESCE(evidence.import_run_id, ''),
                                '^ptg2:',
                                ''
                            )
                    )
                ) FILTER (WHERE evidence.npi IS NOT NULL),
                '[]'::jsonb
            )::text AS source_rows_json
          FROM filtered_providers filtered_provider
          LEFT JOIN matching_evidence evidence
            ON evidence.npi = filtered_provider.npi
    )
    SELECT
        result_summary.total,
        result_summary.network_statuses AS result_network_statuses,
        result_summary.network_semantics_values
            AS result_network_semantics_values,
        result_summary.source_rows_json,
        provider_page.*,
        COALESCE(
            allowed_taxonomy.taxonomy_codes,
            ARRAY[]::varchar[]
        ) AS taxonomy_codes,
        COALESCE(
            allowed_taxonomy.specialties,
            ARRAY[]::varchar[]
        ) AS specialties,
        COALESCE(
            allowed_taxonomy.classifications,
            ARRAY[]::varchar[]
        ) AS classifications,
        COALESCE(
            allowed_taxonomy.specializations,
            ARRAY[]::varchar[]
        ) AS specializations,
        allowed_taxonomy.primary_specialty,
        allowed_taxonomy.primary_specialization
      FROM result_summary
      LEFT JOIN provider_page ON TRUE
      __TAXONOMY_SUMMARY_SQL__
     ORDER BY
           provider_page.distance_miles ASC NULLS LAST,
           provider_page.allowed_amount_min ASC NULLS LAST,
           provider_page.provider_name ASC NULLS LAST,
           provider_page.npi ASC
"""


@cache
def allowed_amount_scope_ctes_sql(ptg2_schema: str = DEFAULT_PTG2_SCHEMA) -> str:
    """Return the shared CTE block scoping allowed-amount evidence rows."""

    return _ALLOWED_AMOUNT_SCOPE_CTES_TEMPLATE.format(ptg2_schema=ptg2_schema)


@cache
def allowed_amount_page_sql_template(ptg2_schema: str = DEFAULT_PTG2_SCHEMA) -> str:
    """Return the provider page SQL template for allowed-amount searches."""

    scope_ctes_sql = allowed_amount_scope_ctes_sql(ptg2_schema)
    return _ALLOWED_AMOUNT_PAGE_SQL_TEMPLATE.format(ptg2_schema=ptg2_schema, scope_ctes_sql=scope_ctes_sql)


async def current_source_snapshot_pairs_for_plan(
    session: Any,
    plan_fields: dict[str, object],
    *,
    network_snapshots_fn: Callable[[Any, dict[str, object]], Awaitable[list[tuple[str, str]]]] = (
        current_network_snapshots_for_plan
    ),
    snapshot_id_fn: Callable[[Any, dict[str, object]], Awaitable[str | None]] = current_source_snapshot_id_for_plan,
) -> list[tuple[str, str]]:
    """Resolve current published source/snapshot pairs for a group-plan lookup."""

    try:
        snapshot_pairs = await network_snapshots_fn(session, plan_fields)
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception:
        snapshot_pairs = []
    if snapshot_pairs:
        return snapshot_pairs
    snapshot_id = await snapshot_id_fn(session, plan_fields)
    if not snapshot_id:
        return []
    source_key = str(plan_fields.get("source_key") or "").strip().lower()
    return [(source_key, str(snapshot_id))]


def allowed_amount_scope_from_args(
    args: Mapping[str, Any],
) -> tuple[str, str, str, int | None] | None:
    """Extract plan, procedure code, code system, and optional NPI scope from request args."""

    plan_id = str(args.get("plan_id") or args.get("plan_external_id") or "").strip()
    code = str(args.get("code") or "").strip()
    if not plan_id or not code:
        return None
    code_system = str(args.get("code_system") or reported_procedure_code_system(code) or "").strip().upper()
    npi_filter = parse_int(args.get("npi") or None, "npi", minimum=1)
    return plan_id, code, code_system, npi_filter


def supports_allowed_amount_fallback(args: Mapping[str, Any]) -> bool:
    """Return whether allowed evidence can preserve every requested predicate."""

    return not any(
        args.get(parameter_name) not in (None, "", "null")
        for parameter_name in (
            "rate",
            "negotiated_rate",
            "rate_tolerance",
            "negotiated_rate_tolerance",
        )
    )


async def current_allowed_amount_snapshots_for_plan(
    session: Any,
    args: Mapping[str, Any],
    *,
    plan_id: str,
    ptg2_schema: str = DEFAULT_PTG2_SCHEMA,
) -> list[dict[str, Any]]:
    """Resolve published allowed snapshots from their isolated current pointers."""

    query_parameter_map = {
        "allowed_contract": PTG2_ALLOWED_AMOUNT_CONTRACT,
        "market_type": str(args.get("plan_market_type") or args.get("market_type") or "").strip().lower(),
        "plan_ids": list(ein_plan_id_variants(plan_id)),
        "requested_source_key": str(args.get("source_key") or "").strip().lower(),
    }
    snapshot_result = await session.execute(
        text(allowed_amount_current_snapshot_sql(ptg2_schema)),
        query_parameter_map,
    )
    current_snapshots: list[dict[str, Any]] = []
    seen_snapshot_identities: set[tuple[str, str]] = set()
    for snapshot_row in snapshot_result:
        snapshot_by_field = row_to_dict(snapshot_row)
        source_key = str(snapshot_by_field.get("source_key") or "").strip().lower()
        snapshot_id = str(snapshot_by_field.get("snapshot_id") or "").strip()
        if not source_key or not snapshot_id:
            continue
        snapshot_identity = (source_key, snapshot_id)
        if snapshot_identity in seen_snapshot_identities:
            continue
        seen_snapshot_identities.add(snapshot_identity)
        current_snapshots.append(
            {
                "source_key": source_key,
                "snapshot_id": snapshot_id,
            }
        )
    return current_snapshots


def has_allowed_amount_address_filter(args: Mapping[str, Any]) -> bool:
    """Return True when the request includes any allowed-amount address or geo filter."""

    return any(
        args.get(parameter_name) not in (None, "", "null")
        for parameter_name in (
            "state",
            "city",
            "zip5",
            "zip",
            "lat",
            "long",
            "radius",
            "radius_miles",
        )
    )


async def allowed_amount_address_table(
    session: Any,
    args: Mapping[str, Any],
    *,
    ptg2_schema: str = DEFAULT_PTG2_SCHEMA,
    address_serving_table_fn: Callable[..., Awaitable[str | None]] = _ptg2_address_serving_table,
    geo_capability_fn: Callable[..., Awaitable[bool]] = is_provider_address_geo_capability_available,
) -> str | None:
    """Resolve the serving address relation required by an allowed-amount query."""

    from api.provider_allowed_amount_policy import allowed_address_relation, current_network_address_scope

    if current_network_address_scope() is not None:
        return allowed_address_relation(ptg2_schema)
    if not has_allowed_amount_address_filter(args) and not parse_min_address_sources(args):
        return None
    has_geo_filter = any(args.get(parameter_name) not in (None, "", "null") for parameter_name in ("lat", "long"))
    has_zip_filter = bool(normalize_zip5(args.get("zip5") or args.get("zip")))
    has_spatial_filter = has_geo_filter or has_zip_filter
    address_table = await address_serving_table_fn(
        session,
        PTG2_UNIFIED_ADDRESS_COLUMNS,
        require_legacy_available=True,
    )
    if not _is_unified_address_table(address_table):
        raise PTG2ManifestArtifactError("Allowed-amount location filtering requires unified source-backed addresses")
    if has_spatial_filter and not await geo_capability_fn(
        session,
        schema_name=ptg2_schema,
    ):
        raise PTG2ManifestArtifactError("Allowed-amount spatial filtering requires canonical ZIP geometry")
    return address_table


def allowed_amount_payment_filter_params(args: Mapping[str, Any]) -> dict[str, Any]:
    """Build normalized service-code and modifier parameters for allowed-amount SQL."""

    service_codes = _normalize_filter_string_list(
        args.get("pos") or args.get("place_of_service") or args.get("service_code"),
        code_system="POS",
    )
    modifier_codes = sorted(
        _normalize_filter_string_list(
            args.get("modifier") or args.get("modifiers") or args.get("billing_code_modifier"),
            upper=True,
        )
    )
    return {
        "has_service_codes": bool(service_codes),
        "service_codes": service_codes,
        "has_modifier_codes": bool(modifier_codes),
        "modifier_codes": modifier_codes,
    }


def allowed_amount_geo_sql(
    args: Mapping[str, Any],
    *,
    uses_unified_addresses: bool,
    parameter_map: dict[str, Any],
) -> tuple[str, list[str]]:
    """Return distance projection and geo predicates for allowed evidence."""

    has_geo_filter = all(args.get(parameter_name) not in (None, "", "null") for parameter_name in ("lat", "long"))
    if not has_geo_filter:
        return "NULL::double precision", []
    geo_latitude = as_float(args.get("lat"))
    geo_longitude = as_float(args.get("long"))
    if geo_latitude is None or geo_longitude is None:
        return "NULL::double precision", []
    geo_radius = as_float(args.get("radius_miles"))
    parameter_map.update(
        allowed_geo_lat=geo_latitude,
        allowed_geo_long=geo_longitude,
        allowed_geo_radius_miles=(geo_radius if geo_radius is not None else 10.0),
    )
    distance_sql = _ptg2_geo_distance_miles_sql(
        "addr.lat::float8",
        "addr.long::float8",
    ).replace(":geo_", ":allowed_geo_")
    if uses_unified_addresses:
        return distance_sql, [
            "addr.lat IS NOT NULL",
            "addr.long IS NOT NULL",
            "COALESCE(addr.address_precision, '') <> 'city_zip'",
            _ptg2_geo_dwithin_sql(
                "addr.lat",
                "addr.long",
            ).replace(":geo_", ":allowed_geo_"),
        ]
    return distance_sql, [f"{distance_sql} <= CAST(:allowed_geo_radius_miles AS double precision)"]


def allowed_amount_spatial_filter_sql(
    request_arg_map: Mapping[str, Any],
    *,
    uses_unified_addresses: bool,
    parameter_map: dict[str, Any],
    office_inputs: Any = None,
    ptg2_schema: str = DEFAULT_PTG2_SCHEMA,
) -> tuple[str, list[str]]:
    """Build spatial predicates shared by allowed-amount page and count SQL."""

    distance_sql, geo_predicates = allowed_amount_geo_sql(
        request_arg_map,
        uses_unified_addresses=uses_unified_addresses,
        parameter_map=parameter_map,
    )
    zip5 = normalize_zip5(request_arg_map.get("zip5") or request_arg_map.get("zip"))
    zip_predicate = None
    if zip5:
        parameter_map["allowed_zip5"] = zip5
        zip_sql = _ptg2_address_zip5_sql(
            "addr",
            unified=uses_unified_addresses,
        )
        zip_predicate = f"{zip_sql} = :allowed_zip5"
    if uses_unified_addresses and (zip_predicate or geo_predicates):
        if office_inputs is not None:
            from api.provider_allowed_amount_policy import allowed_spatial_predicate

            coherence_sql = allowed_spatial_predicate(office_inputs, ptg2_schema, zip_predicate, geo_predicates)
            return distance_sql, [coherence_sql] if coherence_sql else []
        coherence_sql = provider_address_location_filter_sql(
            "addr",
            schema_name=ptg2_schema,
            exact_zip_predicate=zip_predicate,
            radius_predicates=geo_predicates,
        )
        return distance_sql, [coherence_sql] if coherence_sql else []
    if zip_predicate:
        legacy_spatial_sql = (
            f"({zip_predicate} OR ({' AND '.join(geo_predicates)}))" if geo_predicates else zip_predicate
        )
        return distance_sql, [legacy_spatial_sql]
    return distance_sql, geo_predicates


def allowed_amount_location_join_sql(
    *,
    address_table: str,
    uses_unified_addresses: bool,
    address_predicates: list[str],
    address_rank_sql: str | None,
    distance_sql: str,
    reference_join_sql: str = "",
) -> str:
    """Build the lateral location join SQL for allowed-amount provider rollups."""

    from api.provider_allowed_amount_policy import allowed_location_join_sql

    return allowed_location_join_sql(
        address_table=address_table,
        zip5_sql=_ptg2_address_zip5_sql("addr", unified=uses_unified_addresses),
        address_predicates=address_predicates,
        address_rank_sql=address_rank_sql,
        distance_sql=distance_sql,
        reference_join_sql=reference_join_sql,
    )


def allowed_amount_office_npi_sql(args: Mapping[str, Any], uses_unified_addresses: bool) -> str:
    """Return the address NPI expression used to join unified or legacy office rows."""

    if uses_unified_addresses and parse_min_address_sources(args) and not has_allowed_amount_address_filter(args):
        return "COALESCE(addr.npi, addr.inferred_npi)"
    return "addr.npi"


def append_allowed_amount_text_filters(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
    address_predicates: list[str],
    *,
    uses_unified_addresses: bool = False,
) -> int:
    """Append state, city, and minimum-source predicates to allowed-amount address filters."""

    minimum_sources = parse_min_address_sources(args)
    if minimum_sources:
        address_predicates.append(
            address_source_filter_sql("addr", minimum_sources, has_source_count=uses_unified_addresses)
        )
        parameter_map["min_address_sources"] = minimum_sources
    state_code = str(args.get("state") or "").strip().upper()
    city_name = str(args.get("city") or "").strip().upper()
    if state_code:
        parameter_map["allowed_state"] = state_code
        address_predicates.append("UPPER(COALESCE(addr.state_name, '')) = :allowed_state")
    if city_name:
        parameter_map["allowed_city"] = city_name
        address_predicates.append("UPPER(COALESCE(addr.city_name, '')) = :allowed_city")
    return minimum_sources


def allowed_amount_location_sql(
    args: Mapping[str, Any],
    *,
    address_table: str | None,
    parameter_map: dict[str, Any],
    office_inputs: Any = None,
    ptg2_schema: str = DEFAULT_PTG2_SCHEMA,
) -> tuple[str, str, str]:
    """Build one indexed per-NPI address lookup and its required-match clause."""

    if not address_table:
        required_sql = "AND FALSE" if parse_min_address_sources(args) else ""
        return "", ALLOWED_AMOUNT_EMPTY_LOCATION_SELECT_SQL, required_sql
    uses_unified_addresses = office_inputs is not None or _is_unified_address_table(address_table)
    parameter_map["allowed_address_types"] = (
        ["practice", "primary", "secondary", "site"] if uses_unified_addresses else ["primary", "secondary"]
    )
    address_predicates = [
        f"{allowed_amount_office_npi_sql(args, uses_unified_addresses)} = provider_rollup.npi",
        "addr.type = ANY(CAST(:allowed_address_types AS varchar[]))",
    ]
    if uses_unified_addresses and has_allowed_amount_address_filter(args):
        if office_inputs is not None:
            from api.provider_allowed_amount_policy import allowed_geo_evidence

            address_predicates.append(allowed_geo_evidence(office_inputs, ptg2_schema))
        else:
            address_predicates.append(_ptg2_geo_assured_address_sql("addr"))
    minimum_sources = append_allowed_amount_text_filters(
        args,
        parameter_map,
        address_predicates,
        uses_unified_addresses=uses_unified_addresses,
    )
    distance_sql, spatial_predicates = allowed_amount_spatial_filter_sql(
        args,
        uses_unified_addresses=uses_unified_addresses,
        parameter_map=parameter_map,
        office_inputs=office_inputs,
        ptg2_schema=ptg2_schema,
    )
    if uses_unified_addresses and has_allowed_amount_address_filter(args) and not spatial_predicates:
        address_predicates.append(f"NOT {postal_box_address_sql('addr')}")
    address_predicates.extend(spatial_predicates)
    from api.provider_allowed_amount_policy import allowed_geo_joins

    join_sql = allowed_amount_location_join_sql(
        address_table=address_table,
        uses_unified_addresses=uses_unified_addresses,
        address_predicates=address_predicates,
        address_rank_sql=(None if has_allowed_amount_address_filter(args) else address_display_rank_sql("addr")),
        distance_sql=distance_sql,
        reference_join_sql=("\n" + allowed_geo_joins(office_inputs, ptg2_schema) if office_inputs is not None else ""),
    )
    required_sql = (
        "AND allowed_location.npi IS NOT NULL"
        if office_inputs is not None or has_allowed_amount_address_filter(args) or minimum_sources
        else ""
    )
    return join_sql, ALLOWED_AMOUNT_LOCATION_SELECT_SQL, required_sql


def allowed_amount_sex_filter_sql(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
) -> str:
    """Build the canonical provider-sex predicate for allowed evidence."""

    provider_sex_code = normalize_provider_sex_code(args.get("provider_sex_code"))
    if provider_sex_code is None:
        return ""
    parameter_map["allowed_provider_sex_code"] = provider_sex_code
    return "npi_data.provider_sex_code = :allowed_provider_sex_code"


def allowed_amount_base_provider_predicates(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
) -> list[str]:
    """Return the shared non-taxonomy provider predicates."""

    provider_sex_predicate = allowed_amount_sex_filter_sql(args, parameter_map)
    return [provider_sex_predicate] if provider_sex_predicate else []


def allowed_amount_provider_filter_sql(
    args: Mapping[str, Any],
    parameter_map: dict[str, Any],
    *,
    ptg2_schema: str = DEFAULT_PTG2_SCHEMA,
) -> str:
    """Build demographic and taxonomy predicates for allowed evidence."""

    predicates = allowed_amount_base_provider_predicates(args, parameter_map)
    specialty_filter = resolve_provider_specialty_filter(args)
    if specialty_filter.is_active:
        predicates.append(
            provider_specialty_taxonomy_exists_sql(
                "provider_rollup.npi",
                parameter_map,
                "allowed_amount_specialty",
                specialty_filter,
                schema=ptg2_schema,
            )
        )
    exact_taxonomy_by_field = {
        "classification": args.get("taxonomy_classification"),
        "specialization": args.get("taxonomy_specialization"),
        "section": args.get("taxonomy_section"),
    }
    exact_taxonomy_by_field = {
        field_name: str(field_value).strip()
        for field_name, field_value in exact_taxonomy_by_field.items()
        if str(field_value or "").strip()
    }
    if exact_taxonomy_by_field:
        exact_predicates = ["allowed_exact_taxonomy.npi = provider_rollup.npi"]
        if is_boolean_arg_enabled(args.get("primary_only"), "primary_only", default=True):
            exact_predicates.append(
                "UPPER(COALESCE(allowed_exact_taxonomy.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'"
            )
        for field_name, field_value in exact_taxonomy_by_field.items():
            parameter_name = f"allowed_taxonomy_{field_name}"
            parameter_map[parameter_name] = field_value
            exact_predicates.append(f"LOWER(COALESCE(allowed_nucc.{field_name}, '')) = LOWER(:{parameter_name})")
        predicates.append(
            f"""EXISTS (
                SELECT 1
                  FROM {ptg2_schema}.npi_taxonomy allowed_exact_taxonomy
                  JOIN {ptg2_schema}.nucc_taxonomy allowed_nucc
                    ON allowed_nucc.code = allowed_exact_taxonomy.healthcare_provider_taxonomy_code
                 WHERE {" AND ".join(exact_predicates)}
            )"""
        )
    return "".join(f"\n          AND {predicate}" for predicate in predicates)


def allowed_amount_page_sql(
    args: Mapping[str, Any],
    *,
    address_table: str | None,
    parameter_map: dict[str, Any],
    office_inputs: Any = None,
    ptg2_schema: str = DEFAULT_PTG2_SCHEMA,
) -> Any:
    """Build the exact provider page query after adding request parameters."""

    location_join_sql, location_select_sql, location_required_sql = allowed_amount_location_sql(
        args,
        address_table=address_table,
        parameter_map=parameter_map,
        office_inputs=office_inputs,
        ptg2_schema=ptg2_schema,
    )
    replacement_sql_by_marker = {
        "__PROVIDER_NAME_SQL__": _ptg2_provider_name_sql("npi_data"),
        "__LOCATION_SELECT_SQL__": location_select_sql,
        "__LOCATION_JOIN_SQL__": location_join_sql,
        "__LOCATION_REQUIRED_SQL__": location_required_sql,
        "__PROVIDER_FILTER_SQL__": allowed_amount_provider_filter_sql(
            args,
            parameter_map,
            ptg2_schema=ptg2_schema,
        ),
        "__TAXONOMY_SUMMARY_SQL__": _provider_taxonomy_summary_lateral_sql(
            "provider_page.npi",
            alias="allowed_taxonomy",
        ),
    }
    page_sql = allowed_amount_page_sql_template(ptg2_schema)
    for marker, replacement_sql in replacement_sql_by_marker.items():
        page_sql = page_sql.replace(marker, replacement_sql)
    if office_inputs is not None:
        for role in ("npi_taxonomy", "nucc_taxonomy", "npi"):
            for operation in ("FROM", "JOIN"):
                page_sql = page_sql.replace(
                    f"{operation} {ptg2_schema}.{role} ",
                    f"{operation} ONLY {office_inputs.relation(role)} ",
                )
    return text(page_sql)


def allowed_amount_detail_sql(ptg2_schema: str = DEFAULT_PTG2_SCHEMA) -> Any:
    """Build the allowed-amount detail query for the selected provider page."""

    from api.provider_allowed_amount_policy import allowed_detail_statement

    return allowed_detail_statement(allowed_amount_scope_ctes_sql(ptg2_schema))


def allowed_amount_query_params(
    args: Mapping[str, Any],
    pagination: Any,
    *,
    plan_id: str,
    code: str,
    code_system: str,
    npi: int | None,
    current_snapshots: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble SQL bind parameters for an allowed-amount page and detail query."""

    requested_market_type = str(args.get("plan_market_type") or args.get("market_type") or "").strip().lower()
    physical_binding_tuples: list[tuple[str, str, str, str]] = []
    seen_binding_tuples: set[tuple[str, str, str, str]] = set()
    for snapshot_by_field in current_snapshots:
        binding_plan_id = str(snapshot_by_field.get("plan_id") or plan_id).strip()
        binding_market_type = (
            str(
                snapshot_by_field.get(
                    "plan_market_type",
                    requested_market_type,
                )
                or ""
            )
            .strip()
            .lower()
        )
        for plan_id_variant in ein_plan_id_variants(binding_plan_id):
            binding_tuple = (
                str(snapshot_by_field["snapshot_id"]),
                str(snapshot_by_field["source_key"]),
                plan_id_variant,
                binding_market_type,
            )
            if binding_tuple in seen_binding_tuples:
                continue
            seen_binding_tuples.add(binding_tuple)
            physical_binding_tuples.append(binding_tuple)
    parameter_map: dict[str, Any] = {
        "allowed_contract": PTG2_ALLOWED_AMOUNT_CONTRACT,
        "snapshot_ids": [binding_tuple[0] for binding_tuple in physical_binding_tuples],
        "source_keys": [binding_tuple[1] for binding_tuple in physical_binding_tuples],
        "plan_ids": [binding_tuple[2] for binding_tuple in physical_binding_tuples],
        "plan_market_types": [binding_tuple[3] for binding_tuple in physical_binding_tuples],
        "allow_release_snapshot": bool(str(args.get("plan_release_id") or "").strip()),
        "code": code,
        "code_system": code_system,
        "npi": npi,
        "limit": max(int(getattr(pagination, "limit", 25) or 25), 1),
        "offset": max(int(getattr(pagination, "offset", 0) or 0), 0),
    }
    parameter_map.update(allowed_amount_payment_filter_params(args))
    return parameter_map


async def allowed_amount_detail_rows_for_page(
    session: Any,
    query_parameter_map: Mapping[str, Any],
    provider_rows: list[dict[str, Any]],
    *,
    ptg2_schema: str = DEFAULT_PTG2_SCHEMA,
) -> list[dict[str, Any]]:
    """Fetch bounded allowed-amount payment detail rows for the current provider page."""

    page_npis = [int(provider_by_field["npi"]) for provider_by_field in provider_rows]
    if not page_npis:
        return []
    detail_parameter_map = dict(query_parameter_map)
    detail_parameter_map.update(
        {
            "page_npis": page_npis,
            "detail_limit": ALLOWED_AMOUNT_DETAIL_LIMIT,
        }
    )
    detail_result = await session.execute(
        allowed_amount_detail_sql(ptg2_schema),
        detail_parameter_map,
    )
    return [row_to_dict(detail_by_field) for detail_by_field in detail_result]
