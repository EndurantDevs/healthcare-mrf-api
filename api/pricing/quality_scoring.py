# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Database loaders and live/estimated quality scoring helpers for pricing endpoints."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, NamedTuple

import sanic.exceptions
from sqlalchemy import and_, func, select, text

from api.network_read_execution import qualified_relation_sql
from api.pricing.parsing import (
    INT_PATTERN,
    INTERNAL_CODE_SYSTEM,
    QUALITY_BENCHMARK_MODE_ORDER,
    as_float,
    as_int,
    parse_specialty_key,
    row_to_dict,
)
from api.pricing.quality_profiles import (
    PROVIDER_QUALITY_DEFAULT_SVI,
    QUALITY_DOMAIN_TABLE_NAME,
    QUALITY_FEATURE_TABLE_NAME,
    QUALITY_PEER_TARGET_TABLE_NAME,
    QUALITY_QPP_TABLE_NAME,
    QUALITY_SCORE_TABLE_NAME,
    QUALITY_SVI_TABLE_NAME,
    build_quality_mode_payload,
    ci_payload,
    collect_peer_target_candidates,
    empty_domain_payloads_by_name,
    estimated_confidence_score,
    estimated_cost_level_from_rr,
    estimated_data_coverage_score,
    extract_peer_target_values,
    normalize_generic_taxonomy,
    normalize_provider_class,
    pick_first_from_lowered,
    score_from_risk_ratio,
    selected_geography_label,
)
from api.provider_quality_scoring import (
    LiveScoreRequest,
    ObservedQualityRequest,
    PrecomputedEstimateRequest,
    _is_missing_schema_object_error,
    _is_operational_db_error,
    _optional_query_savepoint,
    load_precomputed_estimated_mode_v3,
    load_provider_quality_observed_v3,
    min_peer_n_for_scope,
    score_live_candidates_v3,
)
from api.provider_quality_scoring_v41 import normalize_qpp_score_payload
from api.provider_quality_values import (
    as_bool,
    estimated_benchmark_modes_for_profile,
    estimated_quality_cohort_context,
    format_live_variant_payload,
    quality_peer_target_query_variants,
)
from api.reader_metadata_cache import (
    PeerTargetCacheContext,
    has_v3_precomputed_estimates_cached,
    is_peer_target_ready,
)
from db.models import (
    DoctorClinicianAddress,
    EntityAddressUnified,
    NPIAddress,
    NPIData,
    NPIDataTaxonomy,
    NUCCTaxonomy,
    PricingProvider,
    ProviderEnrichmentSummary,
)
from process.provider_quality_parts.scoring_math import evaluate_tier_v3, sanitize_svi_score


@dataclass(frozen=True)
class QualityScoringDeps:
    """Injected schema, table metadata, and lookup hooks for provider quality scoring."""

    schema: str
    table_columns_cache: dict[str, tuple[float, tuple[str, ...]]] | None
    is_table_available: Callable[[Any, str], Awaitable[bool]]
    table_columns: Callable[[Any, str], Awaitable[set[str]]]
    state_code_sql: Callable[[str], str]
    resolve_code_context: Callable[..., Awaitable[dict[str, Any]]]
    provider_table: Any
    provider_prescription_table: Any
    score_table_name: str = QUALITY_SCORE_TABLE_NAME
    domain_table_name: str = QUALITY_DOMAIN_TABLE_NAME
    feature_table_name: str = QUALITY_FEATURE_TABLE_NAME
    peer_target_table_name: str = QUALITY_PEER_TARGET_TABLE_NAME
    qpp_table_name: str = QUALITY_QPP_TABLE_NAME
    svi_table_name: str = QUALITY_SVI_TABLE_NAME
    load_precomputed_estimated_mode: Callable[..., Awaitable[dict[str, Any] | None]] | None = None
    has_populated_v3_precomputed_estimates: Callable[[Any, int], Awaitable[bool]] | None = None
    load_estimated_mode_with_fallback: Callable[..., Awaitable[dict[str, Any] | None]] | None = None
    load_provider_qpp_scores: Callable[..., Awaitable[dict[str, Any]]] | None = None
    load_provider_rx_totals: Callable[..., Awaitable[tuple[float, float]]] | None = None


class EstimatedQualityCohort(NamedTuple):
    """Peer-cohort query filters and parameters for one estimated benchmark mode."""

    mode: str
    taxonomy_code: str | None
    specialty_key: str | None
    feature_filters: tuple[str, ...]
    parameter_map: dict[str, Any]


class EstimatedQualityScore(NamedTuple):
    """Aggregate peer-cohort score row and peer count for an estimated benchmark mode."""

    row_by_field: dict[str, Any]
    peer_count: int


class EstimatedQualityIdentity(NamedTuple):
    """Normalized provider taxonomy, specialty, and class for estimated peer matching."""

    taxonomy_code: str | None
    specialty_key: str | None
    provider_class: str | None


def provider_quality_enrichment_cte(is_available: bool, *, schema: str) -> str:
    """Build the provider-enrichment CTE for quality profile loading."""

    if not is_available:
        return """
            provider_enrichment_choice AS (
                SELECT NULL::bigint AS npi,
                    FALSE::boolean AS has_any_enrollment,
                    FALSE::boolean AS has_hospital_enrollment,
                    FALSE::boolean AS has_hha_enrollment,
                    FALSE::boolean AS has_hospice_enrollment,
                    FALSE::boolean AS has_fqhc_enrollment,
                    FALSE::boolean AS has_rhc_enrollment,
                    FALSE::boolean AS has_snf_enrollment,
                    FALSE::boolean AS has_medicare_claims
                WHERE FALSE
            ),
        """
    return f"""
            provider_enrichment_choice AS (
                SELECT pe.npi::bigint AS npi,
                    COALESCE(pe.has_any_enrollment, FALSE)::boolean AS has_any_enrollment,
                    COALESCE(pe.has_hospital_enrollment, FALSE)::boolean AS has_hospital_enrollment,
                    COALESCE(pe.has_hha_enrollment, FALSE)::boolean AS has_hha_enrollment,
                    COALESCE(pe.has_hospice_enrollment, FALSE)::boolean AS has_hospice_enrollment,
                    COALESCE(pe.has_fqhc_enrollment, FALSE)::boolean AS has_fqhc_enrollment,
                    COALESCE(pe.has_rhc_enrollment, FALSE)::boolean AS has_rhc_enrollment,
                    COALESCE(pe.has_snf_enrollment, FALSE)::boolean AS has_snf_enrollment,
                    COALESCE(pe.has_medicare_claims, FALSE)::boolean AS has_medicare_claims
                FROM {schema}.{ProviderEnrichmentSummary.__tablename__} pe
                WHERE pe.npi = :npi
                LIMIT 1
            ),
        """


def provider_quality_taxonomy_cte(is_available: bool, *, schema: str) -> str:
    """Build the primary NPI taxonomy CTE for quality profile loading."""

    if not is_available:
        return """
            taxonomy_choice AS (
                SELECT NULL::varchar AS taxonomy_code
                WHERE FALSE
            ),
        """
    return f"""
            taxonomy_choice AS (
                SELECT UPPER(NULLIF(BTRIM(COALESCE(
                    t.healthcare_provider_taxonomy_code, '')), ''))::varchar AS taxonomy_code
                FROM {schema}.{NPIDataTaxonomy.__tablename__} t
                WHERE t.npi = :npi
                  AND NULLIF(BTRIM(COALESCE(
                      t.healthcare_provider_taxonomy_code, '')), '') IS NOT NULL
                ORDER BY CASE WHEN UPPER(COALESCE(
                    t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y'
                    THEN 0 ELSE 1 END, t.checksum
                LIMIT 1
            ),
        """


def provider_quality_doctor_address_cte(
    is_available: bool,
    *,
    schema: str,
    state_code_sql: Callable[[str], str],
) -> str:
    """Build the Doctor & Clinician address CTE for quality profile loading."""

    if not is_available:
        return """
            doctor_address_choice AS (
                SELECT NULL::varchar AS state_key, NULL::varchar AS zip5
                WHERE FALSE
            ),
        """
    return f"""
            doctor_address_choice AS (
                SELECT ({state_code_sql("d.state")})::varchar AS state_key,
                    NULLIF(LEFT(REGEXP_REPLACE(COALESCE(
                        d.zip_code, ''), '[^0-9]', '', 'g'), 5), '')::varchar AS zip5
                FROM {schema}.{DoctorClinicianAddress.__tablename__} d
                WHERE d.npi = :npi
                  AND (NULLIF(BTRIM(COALESCE(d.state, '')), '') IS NOT NULL
                    OR NULLIF(BTRIM(COALESCE(d.zip_code, '')), '') IS NOT NULL)
                ORDER BY CASE WHEN NULLIF(LEFT(REGEXP_REPLACE(COALESCE(
                    d.zip_code, ''), '[^0-9]', '', 'g'), 5), '') IS NOT NULL
                    AND NULLIF(BTRIM(COALESCE(d.state, '')), '') IS NOT NULL
                    THEN 0 ELSE 1 END, d.address_checksum
                LIMIT 1
            ),
        """


def provider_quality_unified_address_cte(
    is_available: bool,
    available_columns: set[str],
    *,
    schema: str,
    state_code_sql: Callable[[str], str],
) -> str:
    """Build the unified entity address CTE for quality profile loading."""

    if not is_available:
        return """
            unified_address_choice AS (
                SELECT NULL::varchar AS state_key, NULL::varchar AS zip5
                WHERE FALSE
            ),
        """
    confirmed_order_sql = (
        "CASE WHEN COALESCE(e.multi_source_confirmed, FALSE) THEN 0 ELSE 1 END,"
        if "multi_source_confirmed" in available_columns
        else ""
    )
    source_count_order_sql = "COALESCE(e.source_count, 0) DESC," if "source_count" in available_columns else ""
    checksum_order_sql = "e.checksum" if "checksum" in available_columns else "COALESCE(e.entity_id, 0)"
    return f"""
            unified_address_choice AS (
                SELECT ({state_code_sql("e.state_name")})::varchar AS state_key,
                    NULLIF(LEFT(REGEXP_REPLACE(COALESCE(
                        e.postal_code, ''), '[^0-9]', '', 'g'), 5), '')::varchar AS zip5
                FROM {schema}.{EntityAddressUnified.__tablename__} e
                WHERE COALESCE(e.npi, e.inferred_npi) = :npi
                  AND e.type IN ('practice', 'primary', 'secondary', 'site')
                  AND (NULLIF(BTRIM(COALESCE(e.state_name, '')), '') IS NOT NULL
                    OR NULLIF(BTRIM(COALESCE(e.postal_code, '')), '') IS NOT NULL)
                ORDER BY {confirmed_order_sql} {source_count_order_sql}
                    CASE e.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1
                        WHEN 'secondary' THEN 2 ELSE 3 END, {checksum_order_sql}
                LIMIT 1
            ),
        """


def provider_quality_npi_address_cte(
    is_available: bool,
    *,
    schema: str,
    state_code_sql: Callable[[str], str],
) -> str:
    """Build the NPI address fallback CTE for quality profile loading."""

    if not is_available:
        return """
            npi_address_choice AS (
                SELECT NULL::varchar AS state_key, NULL::varchar AS zip5
                WHERE FALSE
            )
        """
    return f"""
            npi_address_choice AS (
                SELECT ({state_code_sql("a.state_name")})::varchar AS state_key,
                    NULLIF(LEFT(REGEXP_REPLACE(COALESCE(
                        a.postal_code, ''), '[^0-9]', '', 'g'), 5), '')::varchar AS zip5
                FROM {schema}.{NPIAddress.__tablename__} a
                WHERE a.npi = :npi
                  AND a.type IN ('practice', 'primary', 'secondary')
                  AND (NULLIF(BTRIM(COALESCE(a.state_name, '')), '') IS NOT NULL
                    OR NULLIF(BTRIM(COALESCE(a.postal_code, '')), '') IS NOT NULL)
                ORDER BY CASE a.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1
                    WHEN 'secondary' THEN 2 ELSE 3 END, a.checksum
                LIMIT 1
            )
        """


def provider_quality_classification_cte(
    is_available: bool,
    available_columns: set[str],
    *,
    schema: str,
) -> str:
    """Build the NUCC taxonomy classification CTE for quality profile loading."""

    if not is_available or "classification" not in available_columns:
        return """
            taxonomy_classification_choice AS (
                SELECT NULL::varchar AS taxonomy_classification
                WHERE FALSE
            ),
        """
    return f"""
            taxonomy_classification_choice AS (
                SELECT LOWER(NULLIF(BTRIM(COALESCE(
                    nt.classification, '')), ''))::varchar AS taxonomy_classification
                FROM {schema}.{NUCCTaxonomy.__tablename__} nt
                JOIN taxonomy_choice tc
                  ON UPPER(BTRIM(COALESCE(nt.code, ''))) = tc.taxonomy_code
                LIMIT 1
            ),
        """


async def provider_quality_profile_ctes(
    session: Any,
    *,
    deps: QualityScoringDeps,
) -> tuple[str, str, str, str, str, str]:
    """Resolve optional table availability and build all six quality-profile CTE fragments."""

    is_taxonomy_available = await deps.is_table_available(session, NPIDataTaxonomy.__tablename__)
    is_nucc_available = await deps.is_table_available(session, NUCCTaxonomy.__tablename__)
    is_enrichment_available = await deps.is_table_available(session, ProviderEnrichmentSummary.__tablename__)
    is_doctor_available = await deps.is_table_available(session, DoctorClinicianAddress.__tablename__)
    is_unified_available = await deps.is_table_available(session, EntityAddressUnified.__tablename__)
    is_npi_address_available = await deps.is_table_available(session, NPIAddress.__tablename__)
    unified_columns = (
        await deps.table_columns(session, EntityAddressUnified.__tablename__) if is_unified_available else set()
    )
    nucc_columns = await deps.table_columns(session, NUCCTaxonomy.__tablename__) if is_nucc_available else set()
    return (
        provider_quality_taxonomy_cte(is_taxonomy_available, schema=deps.schema),
        provider_quality_enrichment_cte(is_enrichment_available, schema=deps.schema),
        provider_quality_classification_cte(is_nucc_available, nucc_columns, schema=deps.schema),
        provider_quality_doctor_address_cte(
            is_doctor_available,
            schema=deps.schema,
            state_code_sql=deps.state_code_sql,
        ),
        provider_quality_unified_address_cte(
            is_unified_available,
            unified_columns,
            schema=deps.schema,
            state_code_sql=deps.state_code_sql,
        ),
        provider_quality_npi_address_cte(
            is_npi_address_available,
            schema=deps.schema,
            state_code_sql=deps.state_code_sql,
        ),
    )


def _provider_quality_profile_template(schema: str, state_code_sql: Callable[[str], str]) -> str:
    return f"""
    WITH provider_choice AS (
        SELECT LOWER(NULLIF(BTRIM(COALESCE(
                p.provider_type, '')), ''))::varchar AS specialty_key,
            ({state_code_sql("p.state")})::varchar AS claims_state,
            NULLIF(BTRIM(COALESCE(p.zip5, '')), '')::varchar AS claims_zip5
        FROM {{provider_relation}} p
        WHERE p.npi = :npi {{provider_year_filter}}
        ORDER BY p.year DESC
        LIMIT 1
    ),
    {{taxonomy_cte}}
    {{enrichment_cte}}
    {{classification_cte}}
    {{doctor_address_cte}}
    {{unified_address_cte}}
    {{npi_address_cte}}
    SELECT nd.npi, pc.specialty_key, tc.taxonomy_code,
        tcc.taxonomy_classification,
        COALESCE(da.zip5, ua.zip5, na.zip5, pc.claims_zip5)::varchar AS zip5,
        COALESCE(da.state_key, ua.state_key, na.state_key,
            pc.claims_state)::varchar AS state_key,
        CASE
            WHEN COALESCE(nd.entity_type_code, 0) = 1 THEN 'clinician'
            WHEN COALESCE(pe.has_hospital_enrollment, FALSE)
              OR COALESCE(pe.has_hha_enrollment, FALSE)
              OR COALESCE(pe.has_hospice_enrollment, FALSE)
              OR COALESCE(pe.has_fqhc_enrollment, FALSE)
              OR COALESCE(pe.has_rhc_enrollment, FALSE)
              OR COALESCE(pe.has_snf_enrollment, FALSE) THEN 'facility'
            WHEN COALESCE(nd.entity_type_code, 0) = 2 THEN 'organization'
            ELSE 'unknown'
        END::varchar AS provider_class,
        CASE
            WHEN da.zip5 IS NOT NULL OR da.state_key IS NOT NULL
                THEN 'doctor_clinician_address'
            WHEN ua.zip5 IS NOT NULL OR ua.state_key IS NOT NULL
                THEN 'entity_address_unified'
            WHEN na.zip5 IS NOT NULL OR na.state_key IS NOT NULL
                THEN 'npi_address'
            WHEN pc.claims_zip5 IS NOT NULL OR pc.claims_state IS NOT NULL
                THEN 'claims_pricing'
            ELSE 'unknown'
        END::varchar AS location_source,
        COALESCE(pe.has_any_enrollment, FALSE)::boolean AS has_enrollment,
        COALESCE(pe.has_medicare_claims, FALSE)::boolean AS has_medicare_claims
    FROM {schema}.{NPIData.__tablename__} nd
    LEFT JOIN provider_choice pc ON TRUE
    LEFT JOIN taxonomy_choice tc ON TRUE
    LEFT JOIN taxonomy_classification_choice tcc ON TRUE
    LEFT JOIN provider_enrichment_choice pe ON TRUE
    LEFT JOIN doctor_address_choice da ON TRUE
    LEFT JOIN unified_address_choice ua ON TRUE
    LEFT JOIN npi_address_choice na ON TRUE
    WHERE nd.npi = :npi
    LIMIT 1
"""


def provider_quality_profile_query(
    year: int | None,
    ctes: tuple[str, str, str, str, str, str],
    *,
    deps: QualityScoringDeps,
    session: Any = None,
) -> str:
    """Assemble the complete SQL query selecting one provider's quality profile."""

    cte_names = (
        "taxonomy_cte",
        "enrichment_cte",
        "classification_cte",
        "doctor_address_cte",
        "unified_address_cte",
        "npi_address_cte",
    )
    provider_relation = f"{deps.schema}.{PricingProvider.__tablename__}"
    if getattr(session, "info", {}).get("api_reader_verified") is True:
        provider_relation = qualified_relation_sql(deps.schema, PricingProvider.__tablename__)
    template_sql = _provider_quality_profile_template(deps.schema, deps.state_code_sql)
    return template_sql.format(
        provider_relation=provider_relation,
        provider_year_filter="AND p.year = :year" if year is not None else "",
        **dict(zip(cte_names, ctes, strict=True)),
    )


def provider_quality_profile_from_row(npi: int, row_data: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize a raw database profile row into the provider quality profile dict."""

    return {
        "npi": npi,
        "specialty_key": parse_specialty_key(row_data.get("specialty_key")),
        "taxonomy_code": str(row_data.get("taxonomy_code") or "").strip().upper() or None,
        "taxonomy_classification": str(row_data.get("taxonomy_classification") or "").strip().lower() or None,
        "zip5": str(row_data.get("zip5") or "").strip()[:5] or None,
        "state_key": str(row_data.get("state_key") or "").strip().upper() or None,
        "provider_class": normalize_provider_class(row_data.get("provider_class")) or "unknown",
        "location_source": str(row_data.get("location_source") or "").strip() or "unknown",
        "has_enrollment": bool(as_bool(row_data.get("has_enrollment"))),
        "has_medicare_claims": bool(as_bool(row_data.get("has_medicare_claims"))),
    }


async def load_provider_quality_profile(
    session: Any,
    *,
    npi: int,
    year: int | None,
    deps: QualityScoringDeps,
) -> dict[str, Any] | None:
    """Load provider identity, location, taxonomy, and enrichment attributes."""

    ctes = await provider_quality_profile_ctes(session, deps=deps)
    profile_query_result = await session.execute(
        text(provider_quality_profile_query(year, ctes, deps=deps, session=session)),
        {"npi": npi, "year": year},
    )
    profile_row = profile_query_result.first()
    if profile_row is None:
        return None
    return provider_quality_profile_from_row(npi, row_to_dict(profile_row))


def estimated_quality_identity(
    profile: dict[str, Any],
    taxonomy_code_override: str | None,
    specialty_key_override: str | None,
) -> EstimatedQualityIdentity:
    """Normalize the provider identity used by estimated peer cohorts."""

    taxonomy_code = str(taxonomy_code_override or profile.get("taxonomy_code") or "").strip().upper() or None
    return EstimatedQualityIdentity(
        taxonomy_code=taxonomy_code,
        specialty_key=parse_specialty_key(
            specialty_key_override or profile.get("specialty_key") or profile.get("taxonomy_classification")
        ),
        provider_class=normalize_provider_class(profile.get("provider_class")),
    )


def estimated_quality_cohort(
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: EstimatedQualityIdentity,
) -> EstimatedQualityCohort | None:
    """Bind one estimated benchmark mode to its exact peer filters."""

    feature_filters: list[str] = []
    parameter_map: dict[str, Any] = {"year": year, "benchmark_mode": mode}
    if identity.provider_class not in {None, "unknown"}:
        feature_filters.append("COALESCE(LOWER(BTRIM(COALESCE(f.provider_class, ''))), 'unknown') = :provider_class")
        parameter_map["provider_class"] = identity.provider_class
    if identity.taxonomy_code:
        feature_filters.append("UPPER(BTRIM(COALESCE(f.taxonomy_code, ''))) = :taxonomy_code")
        parameter_map["taxonomy_code"] = identity.taxonomy_code
    elif identity.specialty_key:
        feature_filters.append("LOWER(BTRIM(COALESCE(f.specialty_key, ''))) = :specialty_key")
        parameter_map["specialty_key"] = identity.specialty_key
    else:
        return None
    if mode == "zip":
        feature_filters.append("f.zip5 = :zip5")
        parameter_map["zip5"] = profile.get("zip5")
    elif mode == "state":
        feature_filters.append("UPPER(BTRIM(COALESCE(f.state, ''))) = :state_key")
        parameter_map["state_key"] = profile.get("state_key")
    return EstimatedQualityCohort(
        mode=mode,
        taxonomy_code=identity.taxonomy_code,
        specialty_key=identity.specialty_key,
        feature_filters=tuple(feature_filters),
        parameter_map=parameter_map,
    )


async def load_estimated_score_row(
    session: Any,
    cohort: EstimatedQualityCohort,
    *,
    schema: str,
    score_table_name: str = QUALITY_SCORE_TABLE_NAME,
    feature_table_name: str = QUALITY_FEATURE_TABLE_NAME,
) -> EstimatedQualityScore | None:
    """Load the aggregate score row for one estimated peer cohort."""

    score_filters = [
        "s.year = :year",
        "s.benchmark_mode = :benchmark_mode",
        "COALESCE(LOWER(BTRIM(COALESCE(s.score_method, 'direct'))), 'direct') <> 'unavailable'",
    ]
    where_sql = " AND ".join([*score_filters, *cohort.feature_filters])
    score_result = await session.execute(
        text(
            f"""
            SELECT
                COUNT(*)::int AS peer_count,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.risk_ratio_point) AS risk_ratio_point,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.ci75_low) AS ci75_low,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.ci75_high) AS ci75_high,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.ci90_low) AS ci90_low,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.ci90_high) AS ci90_high,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY s.score_0_100) AS score_0_100
            FROM {schema}.{score_table_name} s
            JOIN {schema}.{feature_table_name} f
              ON f.npi = s.npi
             AND f.year = s.year
            WHERE {where_sql}
            """
        ),
        cohort.parameter_map,
    )
    score_row = score_result.first()
    if score_row is None:
        return None
    score_row_by_field = row_to_dict(score_row)
    peer_count = as_int(score_row_by_field.get("peer_count")) or 0
    min_peer_n = min_peer_n_for_scope(cohort.mode)
    if peer_count < min_peer_n:
        return None
    return EstimatedQualityScore(
        row_by_field=score_row_by_field,
        peer_count=peer_count,
    )


async def load_estimated_domain_payloads(
    session: Any,
    cohort: EstimatedQualityCohort,
    peer_count: int,
    *,
    schema: str,
    domain_table_name: str = QUALITY_DOMAIN_TABLE_NAME,
    feature_table_name: str = QUALITY_FEATURE_TABLE_NAME,
) -> dict[str, dict[str, Any]]:
    """Load per-domain medians for one estimated peer cohort."""

    domain_payloads_by_name = empty_domain_payloads_by_name()
    domain_result = await session.execute(
        text(
            f"""
            SELECT
                d.domain,
                COUNT(*)::int AS peer_count,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.risk_ratio) AS risk_ratio,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.score_0_100) AS score_0_100,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.ci75_low) AS ci75_low,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.ci75_high) AS ci75_high,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.ci90_low) AS ci90_low,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY d.ci90_high) AS ci90_high
            FROM {schema}.{domain_table_name} d
            JOIN {schema}.{feature_table_name} f
              ON f.npi = d.npi
             AND f.year = d.year
            WHERE d.year = :year
              AND d.benchmark_mode = :benchmark_mode
              AND {" AND ".join(cohort.feature_filters)}
            GROUP BY d.domain
            """
        ),
        cohort.parameter_map,
    )
    for domain_row in domain_result:
        domain_by_field = row_to_dict(domain_row)
        domain_name = str(domain_by_field.get("domain") or "").strip().lower()
        if domain_name not in domain_payloads_by_name:
            continue
        domain_payloads_by_name[domain_name] = {
            "risk_ratio_point": as_float(domain_by_field.get("risk_ratio")),
            "score_0_100": as_float(domain_by_field.get("score_0_100")),
            "evidence_n": float(as_int(domain_by_field.get("peer_count")) or peer_count),
            "ci_75": ci_payload(domain_by_field.get("ci75_low"), domain_by_field.get("ci75_high")),
            "ci_90": ci_payload(domain_by_field.get("ci90_low"), domain_by_field.get("ci90_high")),
        }
    return domain_payloads_by_name


def estimated_quality_score_map(
    profile: dict[str, Any],
    cohort: EstimatedQualityCohort,
    score: EstimatedQualityScore,
    domain_payloads_by_name: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Shape the stable public score fields for one estimated cohort."""

    score_row_by_field = score.row_by_field
    cost_risk_ratio = as_float(domain_payloads_by_name["cost"].get("risk_ratio_point"))
    confidence_0_100 = estimated_confidence_score(profile, score.peer_count)
    risk_ratio_point = as_float(score_row_by_field.get("risk_ratio_point"))
    ci75_high = as_float(score_row_by_field.get("ci75_high"))
    ci90_low = as_float(score_row_by_field.get("ci90_low"))
    return {
        "model_version": "v2.0_legacy",
        "benchmark_mode": cohort.mode,
        "tier": "acceptable",
        "borderline_status": False,
        "score_0_100": as_float(score_row_by_field.get("score_0_100")) or score_from_risk_ratio(risk_ratio_point),
        "estimated_cost_level": estimated_cost_level_from_rr(cost_risk_ratio),
        "score_method": "estimated",
        "confidence_0_100": confidence_0_100,
        "confidence_band": "low",
        "cost_source": "peer_estimated",
        "data_coverage_0_100": estimated_data_coverage_score(profile),
        "provider_class": profile.get("provider_class"),
        "location_source": profile.get("location_source"),
        "has_claims": False,
        "has_qpp": False,
        "has_rx": False,
        "has_enrollment": profile.get("has_enrollment"),
        "has_medicare_claims": profile.get("has_medicare_claims"),
        "risk_ratio_point": risk_ratio_point,
        "ci75_low": as_float(score_row_by_field.get("ci75_low")),
        "ci75_high": ci75_high,
        "ci90_low": ci90_low,
        "ci90_high": as_float(score_row_by_field.get("ci90_high")),
        "low_score_threshold_failed": False,
        "low_confidence_threshold_failed": False,
        "high_score_threshold_passed": False,
        "high_confidence_threshold_passed": False,
    }


def estimated_quality_cohort_payload(
    profile: dict[str, Any],
    cohort: EstimatedQualityCohort,
    peer_count: int,
) -> dict[str, Any]:
    """Shape the peer-cohort evidence for one estimated score."""

    return estimated_quality_cohort_context(profile, cohort, peer_count, selected_geography_label)


def peer_target_cache_context(deps: QualityScoringDeps) -> PeerTargetCacheContext:
    """Build the peer-target metadata cache context from active scoring dependencies."""

    return PeerTargetCacheContext(
        deps.schema,
        deps.peer_target_table_name,
        deps.is_table_available,
        deps.table_columns,
        deps.table_columns_cache,
    )


async def has_populated_v3_precomputed_estimates(
    session: Any,
    year: int,
    *,
    deps: QualityScoringDeps,
) -> bool:
    """Detect whether peer_target contains populated v3 precomputed quantiles for year (with TTL cache)."""

    return await has_v3_precomputed_estimates_cached(session, year, peer_target_cache_context(deps))


async def load_precomputed_estimated_mode(
    session: Any,
    *,
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: EstimatedQualityIdentity,
    model_version: str | None = None,
    schema: str,
    peer_target_table_name: str = QUALITY_PEER_TARGET_TABLE_NAME,
) -> dict[str, Any] | None:
    """O(1) lookup against precomputed predictive cohort quantiles on peer_target."""

    return await load_precomputed_estimated_mode_v3(
        session,
        PrecomputedEstimateRequest(
            schema=schema,
            peer_target_table=peer_target_table_name,
            profile_by_field=profile,
            year=year,
            mode=mode,
            specialty_key=identity.specialty_key,
            taxonomy_code=identity.taxonomy_code,
            provider_class=identity.provider_class,
            model_version=model_version,
        ),
        {
            "row_to_dict": row_to_dict,
            "selected_geo_label": selected_geography_label,
            "data_coverage": estimated_data_coverage_score,
            "build_mode_payload": build_quality_mode_payload,
        },
    )


async def load_estimated_mode_with_fallback(
    session: Any,
    *,
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: EstimatedQualityIdentity,
    has_v3_precomputed_estimates: bool = False,
    schema: str,
    deps: QualityScoringDeps | None = None,
) -> dict[str, Any] | None:
    """Resolve predictive quantiles for v3-published years, or legacy aggregates for pre-v3 years."""

    score_table_name = deps.score_table_name if deps is not None else QUALITY_SCORE_TABLE_NAME
    domain_table_name = deps.domain_table_name if deps is not None else QUALITY_DOMAIN_TABLE_NAME
    feature_table_name = deps.feature_table_name if deps is not None else QUALITY_FEATURE_TABLE_NAME
    peer_target_table_name = deps.peer_target_table_name if deps is not None else QUALITY_PEER_TARGET_TABLE_NAME
    if has_v3_precomputed_estimates:
        if deps is not None and deps.load_precomputed_estimated_mode is not None:
            return await deps.load_precomputed_estimated_mode(
                session, profile=profile, year=year, mode=mode, identity=identity
            )
        return await load_precomputed_estimated_mode(
            session,
            profile=profile,
            year=year,
            mode=mode,
            identity=identity,
            schema=schema,
            peer_target_table_name=peer_target_table_name,
        )
    cohort = estimated_quality_cohort(profile, year, mode, identity)
    if cohort is None:
        return None
    score = await load_estimated_score_row(
        session, cohort, schema=schema, score_table_name=score_table_name, feature_table_name=feature_table_name
    )
    if score is None:
        return None
    domain_payloads_by_name = await load_estimated_domain_payloads(
        session,
        cohort,
        score.peer_count,
        schema=schema,
        domain_table_name=domain_table_name,
        feature_table_name=feature_table_name,
    )
    return build_quality_mode_payload(
        estimated_quality_score_map(profile, cohort, score, domain_payloads_by_name),
        domain_payloads_by_name,
        cohort_context=estimated_quality_cohort_payload(profile, cohort, score.peer_count),
    )


async def _load_precomputed_mode_with_deps(
    session: Any,
    *,
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: EstimatedQualityIdentity,
    model_version: str | None,
    deps: QualityScoringDeps,
) -> dict[str, Any] | None:
    if deps.load_precomputed_estimated_mode is not None:
        return await deps.load_precomputed_estimated_mode(
            session,
            profile=profile,
            year=year,
            mode=mode,
            identity=identity,
            model_version=model_version,
        )
    return await load_precomputed_estimated_mode(
        session,
        profile=profile,
        year=year,
        mode=mode,
        identity=identity,
        model_version=model_version,
        schema=deps.schema,
        peer_target_table_name=deps.peer_target_table_name,
    )


async def _load_fallback_mode_with_deps(
    session: Any,
    *,
    profile: dict[str, Any],
    year: int,
    mode: str,
    identity: EstimatedQualityIdentity,
    deps: QualityScoringDeps,
) -> dict[str, Any] | None:
    if deps.load_estimated_mode_with_fallback is not None:
        return await deps.load_estimated_mode_with_fallback(
            session,
            profile=profile,
            year=year,
            mode=mode,
            identity=identity,
            has_v3_precomputed_estimates=False,
        )
    return await load_estimated_mode_with_fallback(
        session,
        profile=profile,
        year=year,
        mode=mode,
        identity=identity,
        has_v3_precomputed_estimates=False,
        schema=deps.schema,
        deps=deps,
    )


async def load_estimated_quality_modes(
    session: Any,
    *,
    profile: dict[str, Any],
    year: int,
    benchmark_mode: str | None = None,
    taxonomy_code_override: str | None = None,
    specialty_key_override: str | None = None,
    model_version: str | None = None,
    deps: QualityScoringDeps,
) -> dict[str, dict[str, Any] | None]:
    """Try O(1) precomputed peer_target lookup first, probing v3 existence only on a miss."""

    scores_by_benchmark_mode: dict[str, dict[str, Any] | None] = dict.fromkeys(QUALITY_BENCHMARK_MODE_ORDER)
    candidate_modes = estimated_benchmark_modes_for_profile(profile, benchmark_mode=benchmark_mode)
    if not candidate_modes:
        return scores_by_benchmark_mode
    identity = estimated_quality_identity(profile, taxonomy_code_override, specialty_key_override)
    is_peer_target_ready_now = await is_peer_target_ready(session, peer_target_cache_context(deps))
    if is_peer_target_ready_now:
        has_precomputed_hit = False
        for mode in candidate_modes:
            precomputed = await _load_precomputed_mode_with_deps(
                session,
                profile=profile,
                year=year,
                mode=mode,
                identity=identity,
                model_version=model_version,
                deps=deps,
            )
            if precomputed is not None:
                scores_by_benchmark_mode[mode] = precomputed
                has_precomputed_hit = True
        if has_precomputed_hit:
            return scores_by_benchmark_mode
        has_v3_precomputed = (
            await deps.has_populated_v3_precomputed_estimates(session, year)
            if deps.has_populated_v3_precomputed_estimates is not None
            else await has_populated_v3_precomputed_estimates(session, year, deps=deps)
        )
        if has_v3_precomputed:
            return scores_by_benchmark_mode
    for mode in candidate_modes:
        scores_by_benchmark_mode[mode] = await _load_fallback_mode_with_deps(
            session,
            profile=profile,
            year=year,
            mode=mode,
            identity=identity,
            deps=deps,
        )
    return scores_by_benchmark_mode


async def resolve_procedure_override_codes(
    session: Any,
    procedure_codes: list[str],
    procedure_code_system: str,
    *,
    resolve_code_context: Callable[..., Awaitable[dict[str, Any]]],
) -> set[str]:
    """Resolve user-supplied procedure override codes into internal quality scoring codes."""

    if not procedure_codes:
        return set()

    normalized_codes = [str(code or "").strip().upper() for code in procedure_codes if str(code or "").strip()]
    if not normalized_codes:
        return set()

    if procedure_code_system == INTERNAL_CODE_SYSTEM:
        direct_internal_codes = {str(int(code)) for code in normalized_codes if INT_PATTERN.fullmatch(code)}
        if direct_internal_codes:
            return direct_internal_codes

    resolved_codes: set[str] = set()
    for code in normalized_codes:
        try:
            code_context_by_field = await resolve_code_context(session, procedure_code_system, code, expand_codes=False)
        except sanic.exceptions.ServiceUnavailable:
            raise
        except Exception as error:
            if _is_operational_db_error(error):
                raise
            resolved_codes.add(f"unmapped:{code}")
            continue
        mapped_internal_codes = [
            str(internal_code) for internal_code in code_context_by_field.get("internal_codes", [])
        ]
        if mapped_internal_codes:
            resolved_codes.update(mapped_internal_codes)
        else:
            resolved_codes.add(f"unmapped:{code}")
    return resolved_codes


async def load_provider_qpp_scores(
    session: Any,
    *,
    npi: int,
    year: int,
    deps: QualityScoringDeps,
) -> dict[str, Any]:
    """Load QPP scores and optional v3 attribution metadata using legacy-compatible SELECT *."""

    if not await deps.is_table_available(session, deps.qpp_table_name):
        return {}
    try:
        async with _optional_query_savepoint(session):
            qpp_result = await session.execute(
                text(
                    f"""
                    SELECT *
                    FROM {deps.schema}.{deps.qpp_table_name}
                    WHERE npi = :npi AND year = :year
                    LIMIT 1
                    """
                ),
                {"npi": npi, "year": year},
            )
            qpp_row = qpp_result.first()
        if qpp_row is None:
            return {}
        return normalize_qpp_score_payload(row_to_dict(qpp_row), as_float=as_float, as_int=as_int)
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        return {}


async def load_provider_rx_totals(
    session: Any,
    *,
    npi: int,
    year: int,
    deps: QualityScoringDeps,
) -> tuple[float, float]:
    """Load total prescription claims and beneficiaries for one provider and year."""

    prescription_table = deps.provider_prescription_table
    if not await deps.is_table_available(session, prescription_table.name):
        return 0.0, 0.0
    try:
        async with _optional_query_savepoint(session):
            rx_result = await session.execute(
                select(
                    func.coalesce(func.sum(prescription_table.c.total_claims), 0.0).label("total_rx_claims"),
                    func.coalesce(func.sum(prescription_table.c.total_benes), 0.0).label("total_rx_beneficiaries"),
                ).where(
                    and_(
                        prescription_table.c.npi == npi,
                        prescription_table.c.year == year,
                    )
                ),
            )
            rx_row = rx_result.first()
        if rx_row is None:
            return 0.0, 0.0
        rx_by_field = row_to_dict(rx_row)
        return (
            as_float(rx_by_field.get("total_rx_claims")) or 0.0,
            as_float(rx_by_field.get("total_rx_beneficiaries")) or 0.0,
        )
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        return 0.0, 0.0


async def load_provider_svi(
    session: Any,
    *,
    zip5: str | None,
    year: int,
    deps: QualityScoringDeps,
) -> float:
    """Load the ZCTA social vulnerability index for a ZIP5 with neutral fallback."""

    if not zip5:
        return PROVIDER_QUALITY_DEFAULT_SVI
    if not await deps.is_table_available(session, deps.svi_table_name):
        return PROVIDER_QUALITY_DEFAULT_SVI
    try:
        async with _optional_query_savepoint(session):
            svi_result = await session.execute(
                text(
                    f"""
                    SELECT svi_overall
                    FROM {deps.schema}.{deps.svi_table_name}
                    WHERE zcta = :zcta
                    ORDER BY CASE WHEN year = :year THEN 0 ELSE 1 END, year DESC
                    LIMIT 1
                    """
                ),
                {"zcta": zip5, "year": year},
            )
            svi_value = svi_result.scalar()
        sanitized = sanitize_svi_score(svi_value)
        return sanitized if sanitized is not None else PROVIDER_QUALITY_DEFAULT_SVI
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        return PROVIDER_QUALITY_DEFAULT_SVI


async def load_provider_quality_observed(
    session: Any,
    *,
    npi: int,
    year: int,
    deps: QualityScoringDeps,
) -> dict[str, Any] | None:
    """Load observed v3.0 quality features and QPP metadata for a provider and year."""

    async def _qpp_loader(active_session: Any, *, npi: int, year: int) -> dict[str, Any]:
        if deps.load_provider_qpp_scores is not None:
            return await deps.load_provider_qpp_scores(active_session, npi=npi, year=year)
        return await load_provider_qpp_scores(active_session, npi=npi, year=year, deps=deps)

    async def _rx_loader(active_session: Any, *, npi: int, year: int) -> tuple[float, float]:
        if deps.load_provider_rx_totals is not None:
            return await deps.load_provider_rx_totals(active_session, npi=npi, year=year)
        return await load_provider_rx_totals(active_session, npi=npi, year=year, deps=deps)

    return await load_provider_quality_observed_v3(
        session,
        ObservedQualityRequest(
            schema=deps.schema,
            feature_table=deps.feature_table_name,
            provider_table=deps.provider_table,
            npi=npi,
            year=year,
            qpp_table=deps.qpp_table_name,
        ),
        {
            "is_table_available": deps.is_table_available,
            "load_qpp_scores": _qpp_loader,
            "load_rx_totals": _rx_loader,
            "row_to_dict": row_to_dict,
            "parse_specialty": parse_specialty_key,
            "as_bool": as_bool,
        },
    )


def quality_peer_target_query_context(
    *,
    year: int,
    benchmark_modes: list[str] | tuple[str, ...] | None = None,
    state_key: str | None = None,
    zip5: str | None = None,
    schema: str,
    peer_target_table_name: str = QUALITY_PEER_TARGET_TABLE_NAME,
) -> tuple[str, dict[str, Any], bool, bool]:
    """Build the SQL query and scope flags for loading quality peer targets."""

    normalized_modes = [
        mode for mode in (benchmark_modes or QUALITY_BENCHMARK_MODE_ORDER) if mode in QUALITY_BENCHMARK_MODE_ORDER
    ]
    if not normalized_modes:
        normalized_modes = list(QUALITY_BENCHMARK_MODE_ORDER)

    state_value = str(state_key or "").strip().upper() or None
    zip_value = str(zip5 or "").strip()[:5] or None
    is_state_enabled = state_value is not None and any(mode in {"zip", "state"} for mode in normalized_modes)
    is_zip_enabled = zip_value is not None and any(mode == "zip" for mode in normalized_modes)

    mode_placeholders = ", ".join(f":mode_{idx}" for idx, _ in enumerate(normalized_modes))
    parameter_map: dict[str, Any] = {"year": year}
    for idx, mode in enumerate(normalized_modes):
        parameter_map[f"mode_{idx}"] = mode

    parameter_map.update(
        {
            "state_key": state_value,
            "zip5": zip_value,
            "state_enabled": is_state_enabled,
            "zip_enabled": is_zip_enabled,
        }
    )

    select_sql = f"""
        SELECT *
        FROM {schema}.{peer_target_table_name}
        WHERE year = :year
          AND benchmark_mode IN ({mode_placeholders})
    """
    return select_sql, parameter_map, is_state_enabled, is_zip_enabled


async def load_quality_peer_targets(
    session: Any,
    *,
    year: int,
    benchmark_modes: list[str] | tuple[str, ...] | None = None,
    state_key: str | None = None,
    zip5: str | None = None,
    deps: QualityScoringDeps,
) -> list[dict[str, Any]]:
    """Load quality peer targets for the requested benchmark modes and geographic scopes."""

    if not await deps.is_table_available(session, deps.peer_target_table_name):
        return []
    select_sql, parameter_map, is_state_enabled, is_zip_enabled = quality_peer_target_query_context(
        year=year,
        benchmark_modes=benchmark_modes,
        state_key=state_key,
        zip5=zip5,
        schema=deps.schema,
        peer_target_table_name=deps.peer_target_table_name,
    )
    fast_query, scoped_fallback_query = quality_peer_target_query_variants(select_sql, is_state_enabled, is_zip_enabled)

    try:
        async with _optional_query_savepoint(session):
            peer_target_query_result = await session.execute(text(fast_query), parameter_map)
            peer_target_rows = [row_to_dict(peer_target_row) for peer_target_row in peer_target_query_result]
            if peer_target_rows:
                return peer_target_rows
            fallback_result = await session.execute(text(scoped_fallback_query), parameter_map)
            fallback_rows = [row_to_dict(peer_target_row) for peer_target_row in fallback_result]
            if fallback_rows:
                return fallback_rows
            fallback_result = await session.execute(text(select_sql), parameter_map)
            return [row_to_dict(peer_target_row) for peer_target_row in fallback_result]
    except sanic.exceptions.ServiceUnavailable:
        raise
    except Exception as error:
        if not _is_missing_schema_object_error(error):
            raise
        return []


def live_candidate_context(
    selected_candidate: dict[str, Any] | None,
    specialty_key: str | None,
    taxonomy_code: str | None,
    procedure_match_threshold: float,
) -> dict[str, Any]:
    """Build target values and cohort context metadata for one selected live peer candidate."""

    target_values_by_name: dict[str, float | None] = {
        "target_appropriateness": None,
        "target_rx_appropriateness": None,
        "target_effectiveness": None,
        "target_qpp_cost": None,
        "target_cost": None,
    }
    selected_specialty_key = specialty_key
    selected_taxonomy_code = taxonomy_code
    selected_procedure_bucket = None
    selected_peer_count = None
    selected_geography = None
    selected_cohort_level = None
    if selected_candidate is not None:
        payload_lower_by_key = selected_candidate["payload_lower"]
        target_values_by_name = extract_peer_target_values(payload_lower_by_key)
        selected_specialty_raw = pick_first_from_lowered(payload_lower_by_key, "specialty_key", "specialty")
        selected_taxonomy_raw = pick_first_from_lowered(payload_lower_by_key, "taxonomy_code", "taxonomy")
        selected_specialty_key = parse_specialty_key(selected_specialty_raw) or specialty_key
        selected_taxonomy_code = normalize_generic_taxonomy(selected_taxonomy_raw) or (
            None if str(selected_candidate.get("cohort_level") or "").upper() == "L2" else taxonomy_code
        )
        selected_procedure_bucket = selected_candidate.get("procedure_bucket")
        selected_peer_count = as_int(selected_candidate.get("peer_count"))
        selected_geography = selected_candidate.get("selected_geography")
        selected_cohort_level = selected_candidate.get("cohort_level")
    return {
        "target_values_by_name": target_values_by_name,
        "cohort_context": {
            "selected_geography": selected_geography,
            "selected_cohort_level": selected_cohort_level,
            "peer_count": selected_peer_count,
            "specialty_key": selected_specialty_key,
            "taxonomy_code": selected_taxonomy_code,
            "procedure_bucket": selected_procedure_bucket,
            "computed_live": True,
            "procedure_match_threshold": procedure_match_threshold,
        },
    }


def live_tier_evidence(overall_ratios: dict[str, float]) -> dict[str, Any]:
    """Evaluate v3 tier criteria for a live overall risk-ratio payload."""

    ci90_high = overall_ratios.get("ci90_high")
    if ci90_high is None:
        ci90_high = overall_ratios.get("ci75_high")
    confidence = overall_ratios.get("confidence_0_100")
    return evaluate_tier_v3(
        as_float(overall_ratios.get("risk_ratio_point")),
        as_float(overall_ratios.get("ci90_low")),
        as_float(ci90_high),
        as_float(confidence) if confidence is not None else 100.0,
    )


def live_score_method(has_claims: bool, has_qpp: bool, has_rx: bool) -> str:
    """Classify the live score method from available claims, QPP, and Rx signals."""

    if has_claims and has_qpp:
        return "direct"
    if has_claims or has_qpp or has_rx:
        return "mixed"
    return "unavailable"


def live_confidence_band(confidence_0_100: float) -> str:
    """Map a 0-100 confidence score to its public confidence band label."""

    if confidence_0_100 >= 80.0:
        return "high"
    if confidence_0_100 >= 55.0:
        return "medium"
    if confidence_0_100 > 0.0:
        return "low"
    return "none"


def build_live_mode_payload_for_candidate(
    *,
    benchmark_mode: str,
    observed_data: dict[str, Any],
    specialty_key: str | None,
    taxonomy_code: str | None,
    procedure_match_threshold: float,
    selected_candidate: dict[str, Any] | None,
    qpp_candidate: dict[str, Any] | None = None,
    model_version: str | None = None,
) -> dict[str, Any]:
    """Build a live quality-score payload for one explicit candidate."""

    candidate_list = [candidate for candidate in (selected_candidate, qpp_candidate) if candidate is not None]
    return score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode=benchmark_mode,
            observed_by_field=observed_data,
            candidates=candidate_list,
            specialty_key=specialty_key,
            taxonomy_code=taxonomy_code,
            procedure_match_threshold=procedure_match_threshold,
            build_candidate_context=live_candidate_context,
            build_mode_payload=build_quality_mode_payload,
            model_version=model_version,
        )
    )


def build_live_mode_payload(
    *,
    benchmark_mode: str,
    observed_data: dict[str, Any],
    peer_target_rows: list[dict[str, Any]],
    specialty_key: str | None,
    taxonomy_code: str | None,
    requested_procedure_codes: set[str],
    procedure_match_threshold: float,
    model_version: str | None = None,
) -> dict[str, Any]:
    """Select matching peer-target candidates and build a live quality-score mode payload."""

    effective_specialty = specialty_key or observed_data.get("feature_specialty_key")
    effective_taxonomy = taxonomy_code or observed_data.get("feature_taxonomy_code")
    candidates = collect_peer_target_candidates(
        peer_target_rows,
        benchmark_mode=benchmark_mode,
        state_key=observed_data.get("state_key"),
        zip5=observed_data.get("zip5"),
        specialty_key=effective_specialty,
        taxonomy_code=effective_taxonomy,
        requested_procedure_codes=requested_procedure_codes,
        provider_class=observed_data.get("provider_class"),
    )
    matching_candidates = [
        candidate
        for candidate in candidates
        if candidate["specialty_match"]
        and candidate["taxonomy_match"]
        and (not requested_procedure_codes or float(candidate["procedure_match_ratio"]) > 0.0)
        and float(candidate["procedure_match_ratio"]) >= procedure_match_threshold
    ]
    return score_live_candidates_v3(
        LiveScoreRequest(
            benchmark_mode=benchmark_mode,
            observed_by_field=observed_data,
            candidates=matching_candidates,
            specialty_key=effective_specialty,
            taxonomy_code=effective_taxonomy,
            procedure_match_threshold=procedure_match_threshold,
            build_candidate_context=live_candidate_context,
            build_mode_payload=build_quality_mode_payload,
            model_version=model_version,
        )
    )


def build_live_variant_payload(
    *,
    benchmark_mode: str,
    observed_data: dict[str, Any],
    specialty_key: str | None,
    taxonomy_code: str | None,
    procedure_match_threshold: float,
    candidate: dict[str, Any],
    model_version: str | None = None,
) -> dict[str, Any]:
    """Build a formatted live variant score entry for one peer-target candidate."""

    mode_payload_by_field = build_live_mode_payload_for_candidate(
        benchmark_mode=benchmark_mode,
        observed_data=observed_data,
        specialty_key=specialty_key,
        taxonomy_code=taxonomy_code,
        procedure_match_threshold=procedure_match_threshold,
        selected_candidate=candidate,
        model_version=model_version,
    )
    return format_live_variant_payload(benchmark_mode, mode_payload_by_field, candidate, as_float)
