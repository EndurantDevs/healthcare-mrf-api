# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Deterministic facility-to-NPI inference SQL builder backed by process/sql templates."""

from __future__ import annotations

from collections.abc import Mapping

from process.addresses.sql_templates import render_entity_address_sql

__all__ = ("build_inference_sql",)

_EMPTY_INFERENCE_CANDIDATES_SQL = """
        SELECT
            NULL::varchar AS entity_type,
            NULL::varchar AS entity_id,
            NULL::varchar AS type,
            NULL::bigint AS checksum,
            NULL::bigint AS candidate_npi,
            0::int AS candidate_npi_count
         WHERE FALSE
"""

_EMPTY_WINNER_SPEC_BY_GROUP: dict[str, tuple[tuple[str, str, int, str, str], ...]] = {
    "override": (
        ("facility_override_candidates", "facility_override_winners", 0, "1.0", "facility_anchor_npi_override"),
    ),
    "hospital_ccn": (("hospital_ccn_candidates", "hospital_ccn_winners", 1, "0.99", "hospital_ccn_match"),),
    "hospital_nppes": (
        (
            "hospital_nppes_name_address_candidates",
            "hospital_nppes_name_address_winners",
            5,
            "0.94",
            "hospital_nppes_name_address",
        ),
    ),
    "other_identifier": (
        (
            "hospital_other_identifier_candidates",
            "hospital_other_identifier_winners",
            3,
            "0.96",
            "hospital_nppes_other_identifier",
        ),
        (
            "fqhc_other_identifier_candidates",
            "fqhc_other_identifier_winners",
            15,
            "0.96",
            "fqhc_nppes_other_identifier",
        ),
    ),
    "fqhc_enrollment": (
        ("fqhc_exact_candidates", "fqhc_exact_winners", 20, "0.97", "fqhc_enrollment_exact_match"),
        ("fqhc_ccn_candidates", "fqhc_ccn_winners", 10, "0.965", "fqhc_ccn_match"),
        (
            "fqhc_parent_exact_candidates",
            "fqhc_parent_exact_winners",
            25,
            "0.94",
            "fqhc_parent_enrollment_exact_address",
        ),
        (
            "fqhc_parent_name_state_candidates",
            "fqhc_parent_name_state_winners",
            37,
            "0.91",
            "fqhc_parent_enrollment_name_state",
        ),
        ("fqhc_parent_address_candidates", "fqhc_parent_address_winners", 38, "0.90", "fqhc_parent_enrollment_address"),
        (
            "fqhc_enrollment_address_candidates",
            "fqhc_enrollment_address_winners",
            30,
            "0.955",
            "fqhc_enrollment_exact_address",
        ),
        (
            "fqhc_enrollment_phone_zip_candidates",
            "fqhc_enrollment_phone_zip_winners",
            35,
            "0.93",
            "fqhc_enrollment_phone_zip",
        ),
        (
            "fqhc_enrollment_phone_name_candidates",
            "fqhc_enrollment_phone_name_winners",
            36,
            "0.94",
            "fqhc_enrollment_phone_name",
        ),
    ),
    "fqhc_parent_nppes": (
        (
            "fqhc_parent_nppes_exact_primary_candidates",
            "fqhc_parent_nppes_exact_primary_winners",
            41,
            "0.885",
            "fqhc_parent_nppes_exact_address_primary",
        ),
        (
            "fqhc_parent_nppes_exact_all_candidates",
            "fqhc_parent_nppes_exact_all_winners",
            44,
            "0.865",
            "fqhc_parent_nppes_exact_address",
        ),
        (
            "fqhc_parent_nppes_name_state_primary_candidates",
            "fqhc_parent_nppes_name_state_primary_winners",
            42,
            "0.875",
            "fqhc_parent_nppes_name_state_primary",
        ),
        (
            "fqhc_parent_nppes_name_state_all_candidates",
            "fqhc_parent_nppes_name_state_all_winners",
            45,
            "0.86",
            "fqhc_parent_nppes_name_state",
        ),
        (
            "fqhc_parent_nppes_address_primary_candidates",
            "fqhc_parent_nppes_address_primary_winners",
            43,
            "0.87",
            "fqhc_parent_nppes_address_primary",
        ),
        (
            "fqhc_parent_nppes_address_all_candidates",
            "fqhc_parent_nppes_address_all_winners",
            46,
            "0.855",
            "fqhc_parent_nppes_address",
        ),
    ),
    "nppes_broad": (
        ("npi_fqhc_exact_address_candidates", "npi_fqhc_exact_address_winners", 40, "0.945", "npi_fqhc_exact_address"),
        ("npi_fqhc_phone_zip_candidates", "npi_fqhc_phone_zip_winners", 50, "0.90", "npi_fqhc_phone_zip"),
        (
            "npi_fqhc_clinic_phone_zip_candidates",
            "npi_fqhc_clinic_phone_zip_winners",
            52,
            "0.87",
            "npi_fqhc_clinic_phone_zip",
        ),
    ),
}


_PRIMARY_EXCLUSION_BY_WINNER_CTE: dict[str, str] = {
    "fqhc_parent_nppes_exact_all_winners": "fqhc_parent_nppes_exact_primary_candidates",
    "fqhc_parent_nppes_name_state_all_winners": "fqhc_parent_nppes_name_state_primary_candidates",
    "fqhc_parent_nppes_address_all_winners": "fqhc_parent_nppes_address_primary_candidates",
}


def _empty_candidate_group_sql(group_name: str) -> str:
    """Emit empty candidate and winner CTEs for a disabled inference group."""
    blocks: list[str] = []
    for candidate_cte, winner_cte, priority, confidence, method in _EMPTY_WINNER_SPEC_BY_GROUP[group_name]:
        blocks.append(f"    {candidate_cte} AS (\n{_EMPTY_INFERENCE_CANDIDATES_SQL}    )")
        primary_cte = _PRIMARY_EXCLUSION_BY_WINNER_CTE.get(winner_cte)
        if primary_cte is not None:
            from_clause = (
                f"          FROM {candidate_cte} AS all_candidates\n"
                "         WHERE candidate_npi_count = 1\n"
                "           AND NOT EXISTS (\n"
                "                SELECT 1\n"
                f"                  FROM {primary_cte} AS primary_candidates\n"
                "                 WHERE primary_candidates.entity_type = all_candidates.entity_type\n"
                "                   AND primary_candidates.entity_id = all_candidates.entity_id\n"
                "                   AND primary_candidates.type = all_candidates.type\n"
                "                   AND primary_candidates.checksum = all_candidates.checksum\n"
                "           )\n"
            )
        else:
            from_clause = f"          FROM {candidate_cte}\n         WHERE candidate_npi_count = 1\n"
        blocks.append(
            f"    {winner_cte} AS (\n"
            "        SELECT\n"
            "            entity_type,\n"
            "            entity_id,\n"
            "            type,\n"
            "            checksum,\n"
            "            candidate_npi,\n"
            f"            {priority}::int AS winner_priority,\n"
            f"            {confidence}::double precision AS winner_confidence,\n"
            f"            '{method}'::varchar AS winner_method\n"
            f"{from_clause}"
            "    )"
        )
    return ",\n".join(blocks)


_CONDITIONAL_GROUP_SPECS: tuple[tuple[str, str, str, str, bool], ...] = (
    ("OVERRIDE_CTES_SQL", "include_facility_override", "override", "entity_address_inference_override_ctes.sql", False),
    (
        "HOSPITAL_CCN_CTES_SQL",
        "include_hospital_enrollment",
        "hospital_ccn",
        "entity_address_inference_hospital_ccn_ctes.sql",
        False,
    ),
    (
        "HOSPITAL_NPPES_CTES_SQL",
        "include_nppes_name_inference",
        "hospital_nppes",
        "entity_address_inference_hospital_nppes_ctes.sql",
        True,
    ),
    (
        "OTHER_IDENTIFIER_CTES_SQL",
        "include_npi_other_identifier",
        "other_identifier",
        "entity_address_inference_other_identifier_ctes.sql",
        False,
    ),
    (
        "FQHC_ENROLLMENT_CTES_SQL",
        "include_fqhc_enrollment",
        "fqhc_enrollment",
        "entity_address_inference_fqhc_enrollment_ctes.sql",
        False,
    ),
    (
        "FQHC_PARENT_NPPES_CTES_SQL",
        "include_nppes_name_inference",
        "fqhc_parent_nppes",
        "entity_address_inference_fqhc_parent_nppes_ctes.sql",
        False,
    ),
    (
        "NPPES_BROAD_CTES_SQL",
        "include_nppes_broad_inference",
        "nppes_broad",
        "entity_address_inference_nppes_broad_ctes.sql",
        False,
    ),
)


def _render_conditional_group(
    is_enabled: bool,
    group_name: str,
    template_name: str,
    tokens: Mapping[str, str],
) -> str:
    """Render an enabled CTE group template or its empty placeholder CTEs."""
    if not is_enabled:
        return _empty_candidate_group_sql(group_name)
    return render_entity_address_sql(template_name, tokens).rstrip("\n")


def _fqhc_provider_npis_sql(db_schema: str, *, include_fqhc_enrollment: bool) -> str:
    """Build the FQHC enrollment NPI seed fragment for the fqhc_npis CTE."""
    if include_fqhc_enrollment:
        return (
            "\n        SELECT DISTINCT npi::bigint AS npi\n"
            f"          FROM {db_schema}.provider_enrollment_fqhc\n"
            "         WHERE npi IS NOT NULL\n        "
        )
    return "\n        SELECT NULL::bigint AS npi\n         WHERE FALSE\n        "


def _name_fallback_target_filter(db_schema: str, stage_table: str, *, include_name_fallback: bool) -> str:
    """Build the target-filter predicate for broad name-and-address fallback matching."""
    if not include_name_fallback:
        return " WHERE FALSE"
    return (
        "\n         WHERE npi IS NULL\n"
        "           AND inferred_npi IS NULL\n"
        "           AND entity_type <> 'npi'\n"
        "           AND COALESCE(entity_name, '') <> ''\n"
        "           AND NOT EXISTS (\n"
        "                SELECT 1\n"
        "                  FROM preselected_winners AS pw\n"
        f"                 WHERE pw.entity_type = {db_schema}.{stage_table}.entity_type\n"
        f"                   AND pw.entity_id = {db_schema}.{stage_table}.entity_id\n"
        f"                   AND pw.type = {db_schema}.{stage_table}.type\n"
        f"                   AND pw.checksum = {db_schema}.{stage_table}.checksum\n"
        "           )\n        "
    )


def build_inference_sql(
    db_schema: str,
    stage_table: str,
    *,
    inference_options: Mapping[str, bool],
    hospital_taxonomy_codes_sql: str,
) -> str:
    """Build the deterministic facility-to-NPI inference UPDATE statement."""
    schema_tokens = {"DB_SCHEMA": db_schema}
    taxonomy_tokens = {"DB_SCHEMA": db_schema, "HOSPITAL_TAXONOMY_CODES_SQL": hospital_taxonomy_codes_sql}
    tokens: dict[str, str] = {
        "DB_SCHEMA": db_schema,
        "STAGE_TABLE": stage_table,
        "HOSPITAL_TAXONOMY_CODES_SQL": hospital_taxonomy_codes_sql,
        "FQHC_PROVIDER_NPIS_SQL": _fqhc_provider_npis_sql(
            db_schema, include_fqhc_enrollment=bool(inference_options.get("include_fqhc_enrollment", False))
        ),
        "NAME_FALLBACK_TARGET_FILTER_SQL": _name_fallback_target_filter(
            db_schema,
            stage_table,
            include_name_fallback=bool(inference_options.get("include_name_fallback", False)),
        ),
    }
    for token_name, option_name, group_name, template_name, needs_taxonomy in _CONDITIONAL_GROUP_SPECS:
        tokens[token_name] = _render_conditional_group(
            bool(inference_options.get(option_name, False)),
            group_name,
            template_name,
            taxonomy_tokens if needs_taxonomy else schema_tokens,
        )
    return render_entity_address_sql("entity_address_inference_update.sql", tokens)
