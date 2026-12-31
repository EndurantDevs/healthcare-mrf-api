# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Source-table SELECT SQL builders for unified entity address staging."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass

from process.addresses.sql_templates import render_entity_address_sql
from process.telehealth_location_modality import (
    location_telehealth_only_sql,
    modality_blind_telehealth_sql,
    virtual_placeholder_line_sql,
)

__all__ = (
    "SourceSelectContext",
    "build_source_selects",
)

_EMPTY_FACILITY_CCN_CANDIDATES_SQL = """
                    SELECT
                        NULL::varchar AS facility_type,
                        NULL::varchar AS ccn_key,
                        NULL::bigint AS candidate_npi,
                        NULL::varchar AS candidate_method,
                        NULL::float8 AS confidence
                     WHERE FALSE
            """

_FACILITY_CCN_KEY_SQL = (
    "regexp_replace(UPPER(COALESCE(NULLIF(fa.medicare_ccn, ''), "
    "CASE WHEN fa.facility_type = 'Hospital' THEN fa.id ELSE NULL END, '')), "
    "'[^A-Z0-9]', '', 'g')"
)


@dataclass(frozen=True)
class SourceSelectContext:
    """Inputs and SQL expression callbacks used to assemble source SELECT queries."""

    db_schema: str
    available: Mapping[str, bool]
    base_address_version: str
    semantic_now_sql: str
    hospital_taxonomy_codes_sql: str
    is_address_canon_available: bool
    npi_entity_name_expr: Callable[[str], str]
    npi_entity_subtype_expr: Callable[[str], str]
    address_keyable_predicate: Callable[..., str]
    coordinate_from_text_pair_sql: Callable[..., str]
    provider_directory_scope_filter_sql: Callable[[str], str]
    provider_directory_plan_network_join_sql: Callable[[str, bool], str]


def _provider_directory_location_address_key_sql(available: Mapping[str, bool]) -> str:
    has_location = available.get("provider_directory_location", False)
    if not available.get("provider_directory_location.address_key", has_location):
        return "NULL::uuid"
    return """
        CASE
            WHEN loc.address_key ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
                THEN loc.address_key::uuid
            ELSE NULL::uuid
        END
        """


def _provider_directory_organization_address_key_sql(db_schema: str, *, is_address_canon_available: bool) -> str:
    if not is_address_canon_available:
        return "NULL::uuid"
    return (
        f"{db_schema}.addr_key_v1("
        "pd.first_line, pd.second_line, pd.city_name, "
        "pd.state_name, pd.postal_code, pd.country_code"
        ")"
    )


def _provider_directory_location_refs_sql(db_schema: str, available: Mapping[str, bool], alias: str) -> str:
    if available.get("provider_directory_healthcare_service", False):
        from process.provider_directory_location_fallback import unified_location_ref_sql

        return unified_location_ref_sql(db_schema, alias)
    return (
        "\n                  JOIN LATERAL jsonb_array_elements_text("
        f"\n                        COALESCE({alias}.location_refs::jsonb, '[]'::jsonb)"
        "\n                  ) AS location_ref(value) ON TRUE"
    )


def _source_address_key(available: Mapping[str, bool], table_name: str, alias: str) -> str:
    if available.get(f"{table_name}.address_key", available.get(table_name, False)):
        return f"{alias}.address_key::uuid"
    return "NULL::uuid"


def _npi_array_tokens(has_npi_address: bool) -> dict[str, str]:
    if has_npi_address:
        return {
            "TAXONOMY_ARRAY_SQL": "COALESCE(pa.taxonomy_array, ARRAY[0]::int[])::int[]",
            "PLANS_NETWORK_ARRAY_SQL": "COALESCE(pa.plans_network_array, ARRAY[0]::int[])::int[]",
            "PROCEDURES_ARRAY_SQL": "COALESCE(pa.procedures_array, ARRAY[0]::int[])::int[]",
            "MEDICATIONS_ARRAY_SQL": "COALESCE(pa.medications_array, ARRAY[0]::int[])::int[]",
        }
    return {
        "TAXONOMY_ARRAY_SQL": "ARRAY[0]::int[]",
        "PLANS_NETWORK_ARRAY_SQL": "ARRAY[0]::int[]",
        "PROCEDURES_ARRAY_SQL": "ARRAY[0]::int[]",
        "MEDICATIONS_ARRAY_SQL": "ARRAY[0]::int[]",
    }


def _lateral_primary_npi_join(db_schema: str, npi_column_expr: str, *, has_npi_address: bool) -> str:
    if not has_npi_address:
        return ""
    return (
        "LEFT JOIN LATERAL ("
        "SELECT pa.taxonomy_array, pa.plans_network_array, pa.procedures_array, pa.medications_array "
        f"FROM {db_schema}.npi_address AS pa WHERE pa.npi = {npi_column_expr} AND pa.type = 'primary' "
        "ORDER BY pa.checksum LIMIT 1) AS pa ON TRUE"
    )


def _provider_directory_pa_cte(db_schema: str, locations_cte_name: str, *, has_npi_address: bool) -> str:
    if not has_npi_address:
        return ""
    return f"""
            , provider_directory_primary_npi_address AS MATERIALIZED (
                SELECT DISTINCT ON (pa.npi)
                    pa.npi,
                    pa.taxonomy_array,
                    pa.plans_network_array,
                    pa.procedures_array,
                    pa.medications_array
                  FROM {db_schema}.npi_address AS pa
                  JOIN (
                        SELECT DISTINCT provider_npi
                          FROM {locations_cte_name}
                         WHERE provider_npi IS NOT NULL
                  ) AS provider_directory_npis
                    ON provider_directory_npis.provider_npi = pa.npi
                 WHERE pa.type = 'primary'
                 ORDER BY pa.npi, pa.checksum
            )
        """


_HOSPITAL_DIRECT_CCN_SPECS: tuple[tuple[str, str], ...] = (
    ("ccn", "hospital_pecos_ccn_unique"),
    ("cah_or_hospital_ccn", "hospital_pecos_cah_ccn_unique"),
)


def _normalized_ccn_key_expr(alias_and_column: str) -> str:
    return f"regexp_replace(UPPER(COALESCE({alias_and_column}, '')), '[^A-Z0-9]', '', 'g')::varchar"


def _hospital_ccn_direct_fragments(db_schema: str) -> list[str]:
    return [
        f"""
                    SELECT
                        'Hospital'::varchar AS facility_type,
                        {_normalized_ccn_key_expr(f"h.{ccn_column}")} AS ccn_key,
                        h.npi::bigint AS candidate_npi,
                        '{method_name}'::varchar AS candidate_method,
                        0.99::float8 AS confidence
                      FROM {db_schema}.provider_enrollment_hospital AS h
                     WHERE h.npi IS NOT NULL
                       AND COALESCE(h.{ccn_column}, '') <> ''
                    """
        for ccn_column, method_name in _HOSPITAL_DIRECT_CCN_SPECS
    ]


def _hospital_ccn_additional_fragments(db_schema: str) -> list[str]:
    return [
        f"""
                        SELECT
                            'Hospital'::varchar AS facility_type,
                            {_normalized_ccn_key_expr(f"h.{ccn_column}")} AS ccn_key,
                            a.additional_npi::bigint AS candidate_npi,
                            'hospital_pecos_additional_npi_unique'::varchar AS candidate_method,
                            0.975::float8 AS confidence
                          FROM {db_schema}.provider_enrollment_hospital AS h
                          JOIN {db_schema}.provider_enrollment_ffs_additional_npi AS a
                            ON a.enrollment_id = h.enrollment_id
                           AND a.additional_npi IS NOT NULL
                         WHERE COALESCE(h.{ccn_column}, '') <> ''
                        """
        for ccn_column, _ in _HOSPITAL_DIRECT_CCN_SPECS
    ]


def _fqhc_ccn_fragments(db_schema: str, *, has_additional_npi: bool) -> list[str]:
    fragments = [
        f"""
                SELECT
                    'FQHC'::varchar AS facility_type,
                    regexp_replace(UPPER(COALESCE(f.ccn, '')), '[^A-Z0-9]', '', 'g')::varchar AS ccn_key,
                    f.npi::bigint AS candidate_npi,
                    'fqhc_pecos_ccn_unique'::varchar AS candidate_method,
                    0.985::float8 AS confidence
                  FROM {db_schema}.provider_enrollment_fqhc AS f
                 WHERE f.npi IS NOT NULL
                   AND COALESCE(f.ccn, '') <> ''
                """,
    ]
    if has_additional_npi:
        fragments.append(
            f"""
                    SELECT
                        'FQHC'::varchar AS facility_type,
                        regexp_replace(UPPER(COALESCE(f.ccn, '')), '[^A-Z0-9]', '', 'g')::varchar AS ccn_key,
                        a.additional_npi::bigint AS candidate_npi,
                        'fqhc_pecos_additional_npi_unique'::varchar AS candidate_method,
                        0.97::float8 AS confidence
                      FROM {db_schema}.provider_enrollment_fqhc AS f
                      JOIN {db_schema}.provider_enrollment_ffs_additional_npi AS a
                        ON a.enrollment_id = f.enrollment_id
                       AND a.additional_npi IS NOT NULL
                     WHERE COALESCE(f.ccn, '') <> ''
                    """
        )
    return fragments


def _facility_ccn_candidates_sql(db_schema: str, available: Mapping[str, bool]) -> str:
    has_additional_npi = available.get("provider_enrollment_ffs_additional_npi", False)
    fragments: list[str] = []
    if available.get("provider_enrollment_hospital", False):
        fragments.extend(_hospital_ccn_direct_fragments(db_schema))
        if has_additional_npi:
            fragments.extend(_hospital_ccn_additional_fragments(db_schema))
    if available.get("provider_enrollment_fqhc", False):
        fragments.extend(_fqhc_ccn_fragments(db_schema, has_additional_npi=has_additional_npi))
    if not fragments:
        return _EMPTY_FACILITY_CCN_CANDIDATES_SQL
    return "\n                    UNION ALL\n".join(fragments)


def _facility_source_select(context: SourceSelectContext) -> str:
    if context.available.get("npi_taxonomy", False):
        facility_tax_cond = (
            "(c.facility_type = 'FQHC' AND nt.healthcare_provider_taxonomy_code = '261QF0400X')\n"
            "                                OR (c.facility_type = 'Hospital'\n"
            "                                    AND nt.healthcare_provider_taxonomy_code IN (\n"
            f"{context.hospital_taxonomy_codes_sql}\n"
            "                                ))"
        )
        taxonomy_ctes_sql = render_entity_address_sql(
            "entity_address_source_facility_taxonomy_ctes.sql",
            {"DB_SCHEMA": context.db_schema, "FACILITY_TAX_COND_SQL": facility_tax_cond},
        )
        ccn_relation = "facility_ccn_resolved_npi"
    else:
        taxonomy_ctes_sql = ""
        ccn_relation = "facility_ccn_unique_npi"
    return render_entity_address_sql(
        "entity_address_source_facility.sql",
        {
            "DB_SCHEMA": context.db_schema,
            "BASE_ADDRESS_VERSION": context.base_address_version,
            "SEMANTIC_NOW_SQL": context.semantic_now_sql,
            "FACILITY_CCN_CANDIDATES_SQL": _facility_ccn_candidates_sql(context.db_schema, context.available),
            "FACILITY_TAXONOMY_CTES_SQL": taxonomy_ctes_sql,
            "ADDRESS_KEY_SQL": _source_address_key(context.available, "facility_anchor", "fa"),
            "FACILITY_CCN_RELATION": ccn_relation,
            "CCN_KEY_SQL": _FACILITY_CCN_KEY_SQL,
        },
    )


def _common_npi_tokens(context: SourceSelectContext) -> dict[str, str]:
    has_npi = context.available.get("npi", False)
    return {
        "DB_SCHEMA": context.db_schema,
        "BASE_ADDRESS_VERSION": context.base_address_version,
        "SEMANTIC_NOW_SQL": context.semantic_now_sql,
        "ENTITY_NAME_SQL": context.npi_entity_name_expr("n") if has_npi else "NULL::varchar",
        "ENTITY_SUBTYPE_SQL": context.npi_entity_subtype_expr("n") if has_npi else "NULL::varchar",
    }


def _npi_address_source_select(context: SourceSelectContext) -> str:
    has_npi = context.available.get("npi", False)
    return render_entity_address_sql(
        "entity_address_source_npi_address.sql",
        {
            **_common_npi_tokens(context),
            "ADDRESS_KEY_SQL": _source_address_key(context.available, "npi_address", "a"),
            "NPI_JOIN_SQL": f"LEFT JOIN {context.db_schema}.npi AS n ON n.npi = a.npi" if has_npi else "",
            "IS_TELEHEALTH_ONLY_SQL": modality_blind_telehealth_sql(
                "a.first_line",
                "a.second_line",
                db_schema=context.db_schema,
                has_addr_canon_fn=context.is_address_canon_available,
            ),
        },
    )


def _doctors_source_select(context: SourceSelectContext) -> str:
    has_npi = context.available.get("npi", False)
    has_npi_address = context.available.get("npi_address", False)
    return render_entity_address_sql(
        "entity_address_source_doctors.sql",
        {
            **_common_npi_tokens(context),
            **_npi_array_tokens(has_npi_address),
            "ADDRESS_KEY_SQL": _source_address_key(context.available, "doctor_clinician_address", "d"),
            "NPI_JOIN_SQL": f"LEFT JOIN {context.db_schema}.npi AS n ON n.npi = d.npi" if has_npi else "",
            "PA_FROM_SQL": _lateral_primary_npi_join(context.db_schema, "d.npi", has_npi_address=has_npi_address),
            "IS_TELEHEALTH_ONLY_SQL": modality_blind_telehealth_sql(
                "d.address_line1",
                "d.address_line2",
                db_schema=context.db_schema,
                has_addr_canon_fn=context.is_address_canon_available,
            ),
        },
    )


def _ffs_source_select(context: SourceSelectContext) -> str:
    has_npi = context.available.get("npi", False)
    has_npi_address = context.available.get("npi_address", False)
    return render_entity_address_sql(
        "entity_address_source_ffs.sql",
        {
            **_common_npi_tokens(context),
            **_npi_array_tokens(has_npi_address),
            "ADDRESS_KEY_SQL": _source_address_key(context.available, "provider_enrollment_ffs_address", "fa"),
            "NPI_JOIN_SQL": f"LEFT JOIN {context.db_schema}.npi AS n ON n.npi = f.npi" if has_npi else "",
            "PA_FROM_SQL": _lateral_primary_npi_join(context.db_schema, "f.npi", has_npi_address=has_npi_address),
            "ADDRESS_PREDICATE_SQL": context.address_keyable_predicate(
                first_line="NULL", city="fa.city", state="fa.state", zip_code="fa.zip_code"
            ),
        },
    )


def _mrf_source_select(context: SourceSelectContext) -> str:
    has_npi = context.available.get("npi", False)
    has_npi_address = context.available.get("npi_address", False)
    return render_entity_address_sql(
        "entity_address_source_mrf.sql",
        {
            **_common_npi_tokens(context),
            **_npi_array_tokens(has_npi_address),
            "ADDRESS_KEY_SQL": _source_address_key(context.available, "mrf_address", "a"),
            "NPI_JOIN_SQL": f"LEFT JOIN {context.db_schema}.npi AS n ON n.npi = a.npi" if has_npi else "",
            "PA_FROM_SQL": _lateral_primary_npi_join(context.db_schema, "a.npi", has_npi_address=has_npi_address),
            "ADDRESS_PREDICATE_SQL": context.address_keyable_predicate(
                first_line="a.first_line",
                city="a.city_name",
                state="a.state_name",
                zip_code="a.postal_code",
                country="a.country_code",
            ),
            "IS_TELEHEALTH_ONLY_SQL": modality_blind_telehealth_sql(
                "a.first_line",
                "a.second_line",
                db_schema=context.db_schema,
                has_addr_canon_fn=context.is_address_canon_available,
            ),
        },
    )


def _provider_directory_location_tokens(context: SourceSelectContext, alias: str, cte_name: str) -> dict[str, str]:
    has_npi_address = context.available.get("npi_address", False)
    return {
        "DB_SCHEMA": context.db_schema,
        "BASE_ADDRESS_VERSION": context.base_address_version,
        **_npi_array_tokens(has_npi_address),
        "ADDRESS_KEY_SQL": _provider_directory_location_address_key_sql(context.available),
        "LOCATION_REFS_SQL": _provider_directory_location_refs_sql(context.db_schema, context.available, alias),
        "ADDRESS_PREDICATE_SQL": context.address_keyable_predicate(
            first_line="loc.first_line",
            city="loc.city_name",
            state="COALESCE(loc.state_name, loc.state_code)",
            zip_code="loc.postal_code",
            country="COALESCE(NULLIF(loc.country_code, ''), 'US')",
        ),
        "SCOPE_FILTER_SQL": context.provider_directory_scope_filter_sql(alias),
        "PA_CTE_SQL": _provider_directory_pa_cte(context.db_schema, cte_name, has_npi_address=has_npi_address),
        "LAT_SQL": context.coordinate_from_text_pair_sql("pd.latitude", "pd.longitude", "pd.country_code", axis="lat"),
        "LONG_SQL": context.coordinate_from_text_pair_sql(
            "pd.latitude", "pd.longitude", "pd.country_code", axis="long"
        ),
        "PA_FROM_SQL": (
            "LEFT JOIN provider_directory_primary_npi_address AS pa ON pa.npi = pd.provider_npi"
            if has_npi_address
            else ""
        ),
    }


def _provider_directory_organization_select(context: SourceSelectContext) -> str:
    has_npi_address = context.available.get("npi_address", False)
    return render_entity_address_sql(
        "entity_address_source_provider_directory_organization.sql",
        {
            "DB_SCHEMA": context.db_schema,
            "BASE_ADDRESS_VERSION": context.base_address_version,
            "SEMANTIC_NOW_SQL": context.semantic_now_sql,
            **_npi_array_tokens(has_npi_address),
            "SCOPE_FILTER_SQL": context.provider_directory_scope_filter_sql("organization"),
            "PA_CTE_SQL": _provider_directory_pa_cte(
                context.db_schema,
                "provider_directory_organization_addresses",
                has_npi_address=has_npi_address,
            ),
            "ADDRESS_KEY_SQL": _provider_directory_organization_address_key_sql(
                context.db_schema, is_address_canon_available=context.is_address_canon_available
            ),
            "PA_FROM_SQL": (
                "LEFT JOIN provider_directory_primary_npi_address AS pa ON pa.npi = pd.provider_npi"
                if has_npi_address
                else ""
            ),
            "ADDRESS_PREDICATE_SQL": context.address_keyable_predicate(
                first_line="pd.first_line",
                city="pd.city_name",
                state="pd.state_name",
                zip_code="pd.postal_code",
                country="pd.country_code",
            ),
            "IS_TELEHEALTH_ONLY_SQL": virtual_placeholder_line_sql("pd.first_line"),
        },
    )


def build_source_selects(context: SourceSelectContext) -> list[str]:
    """Assemble all enabled base source SELECT queries for unified entity addresses."""
    available = context.available
    selects: list[str] = []
    if available.get("npi_address", False):
        selects.append(_npi_address_source_select(context))
    if available.get("doctor_clinician_address", False):
        selects.append(_doctors_source_select(context))
    if available.get("provider_enrollment_ffs", False) and available.get("provider_enrollment_ffs_address", False):
        selects.append(_ffs_source_select(context))
    if available.get("facility_anchor", False):
        selects.append(_facility_source_select(context))
    if available.get("mrf_address", False):
        selects.append(_mrf_source_select(context))
    if (
        available.get("provider_directory_practitioner", False)
        and available.get("provider_directory_practitioner_role", False)
        and available.get("provider_directory_location", False)
    ):
        selects.append(
            render_entity_address_sql(
                "entity_address_source_provider_directory_practitioner.sql",
                {
                    **_provider_directory_location_tokens(context, "role", "provider_directory_practitioner_locations"),
                    "PLAN_NETWORK_JOIN_SQL": context.provider_directory_plan_network_join_sql("role", True),
                    "IS_TELEHEALTH_ONLY_SQL": location_telehealth_only_sql("loc", role_alias="role"),
                },
            )
        )
    if (
        available.get("provider_directory_organization", False)
        and available.get("provider_directory_organization_affiliation", False)
        and available.get("provider_directory_location", False)
    ):
        selects.append(
            render_entity_address_sql(
                "entity_address_source_provider_directory_affiliation.sql",
                {
                    **_provider_directory_location_tokens(
                        context, "affiliation", "provider_directory_organization_locations"
                    ),
                    "PLAN_NETWORK_JOIN_SQL": context.provider_directory_plan_network_join_sql("affiliation", False),
                    "IS_TELEHEALTH_ONLY_SQL": location_telehealth_only_sql("loc"),
                },
            )
        )
    if available.get("provider_directory_organization", False):
        selects.append(_provider_directory_organization_select(context))
    return selects
