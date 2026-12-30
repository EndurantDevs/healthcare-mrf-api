# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Ranked facility-to-NPI candidate materialization SQL builder."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from process.addresses.sql_templates import render_entity_address_sql

__all__ = (
    "FacilityCandidateSqlRequest",
    "build_facility_anchor_npi_candidate_sql",
)

_EMPTY_CANDIDATES_SQL = """
        SELECT
            NULL::varchar AS location_key,
            NULL::uuid AS address_key,
            NULL::varchar AS facility_anchor_id,
            NULL::varchar AS facility_type,
            NULL::varchar AS entity_name,
            NULL::varchar AS first_line,
            NULL::varchar AS city_name,
            NULL::varchar AS state_name,
            NULL::varchar AS postal_code,
            NULL::varchar AS telephone_number,
            NULL::bigint AS candidate_npi,
            NULL::varchar AS candidate_method,
            NULL::int AS candidate_priority,
            NULL::double precision AS match_confidence,
            NULL::jsonb AS evidence
         WHERE FALSE
    """


@dataclass(frozen=True)
class FacilityCandidateSqlRequest:
    """Parameters controlling facility-to-NPI candidate materialization SQL."""

    db_schema: str
    candidate_stage_table: str
    stage_table: str
    source_run_id_sql: str
    shard_filter_sql: str
    candidate_limit: int
    hospital_taxonomy_codes_sql: str
    candidate_options: Mapping[str, bool]


def _enabled_candidate_fragments(
    db_schema: str,
    hospital_taxonomy_codes_sql: str,
    options: Mapping[str, bool],
) -> list[str]:
    """Render each enabled facility candidate source fragment in priority order."""
    schema_tokens = {"DB_SCHEMA": db_schema}
    taxonomy_tokens = {"DB_SCHEMA": db_schema, "HOSPITAL_TAXONOMY_CODES_SQL": hospital_taxonomy_codes_sql}
    fragments: list[str] = []
    if options.get("include_hospital_enrollment", False):
        fragments.append(
            render_entity_address_sql("entity_address_facility_candidates_hospital_enrollment.sql", schema_tokens)
        )
    if options.get("include_npi_other_identifier", False):
        fragments.append(
            render_entity_address_sql("entity_address_facility_candidates_other_identifier.sql", schema_tokens)
        )
    if options.get("include_provider_additional_npi", False):
        fragments.append(
            render_entity_address_sql("entity_address_facility_candidates_additional_npi.sql", schema_tokens)
        )
    if options.get("include_fqhc_enrollment", False):
        fragments.append(
            render_entity_address_sql("entity_address_facility_candidates_fqhc_enrollment.sql", schema_tokens)
        )
    if options.get("include_npi_address_key", False) and options.get("include_npi_taxonomy", False):
        fragments.append(
            render_entity_address_sql("entity_address_facility_candidates_npi_address_key.sql", taxonomy_tokens)
        )
        if options.get("include_nucc_taxonomy", False):
            fragments.append(
                render_entity_address_sql("entity_address_facility_candidates_npi_clinic_center.sql", schema_tokens)
            )
    if options.get("include_npi_registry", False) and options.get("include_npi_taxonomy", False):
        fragments.append(
            render_entity_address_sql("entity_address_facility_candidates_npi_registry.sql", taxonomy_tokens)
        )
    if options.get("include_facility_anchor", False):
        fragments.append(
            render_entity_address_sql("entity_address_facility_candidates_facility_sibling.sql", schema_tokens)
        )
    return fragments


def build_facility_anchor_npi_candidate_sql(request: FacilityCandidateSqlRequest) -> str:
    """Build ranked facility-to-NPI candidate materialization INSERT SQL."""
    fragments = _enabled_candidate_fragments(
        request.db_schema,
        request.hospital_taxonomy_codes_sql,
        request.candidate_options,
    )
    candidate_sources_sql = "\n        UNION ALL\n".join(fragments) if fragments else _EMPTY_CANDIDATES_SQL
    return render_entity_address_sql(
        "entity_address_facility_candidates_insert.sql",
        {
            "DB_SCHEMA": request.db_schema,
            "CANDIDATE_STAGE_TABLE": request.candidate_stage_table,
            "STAGE_TABLE": request.stage_table,
            "SHARD_FILTER_SQL": request.shard_filter_sql,
            "CANDIDATE_SOURCES_SQL": candidate_sources_sql,
            "SOURCE_RUN_ID_SQL": request.source_run_id_sql,
            "CANDIDATE_LIMIT": str(max(1, request.candidate_limit)),
        },
    )
