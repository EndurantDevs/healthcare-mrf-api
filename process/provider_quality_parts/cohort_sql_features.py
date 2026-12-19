# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""QPP deduplication and Phase 1-3 feature SQL builders for provider-quality v3.0."""

from __future__ import annotations

from typing import Any

from db.models import (
    DoctorClinicianAddress,
    EntityAddressUnified,
    GeoZipLookup,
    NPIAddress,
    NPIData,
    NPIDataTaxonomy,
    NUCCTaxonomy,
    PricingProvider,
    PricingProviderProcedure,
    PricingProviderProcedureLocation,
    ProviderEnrichmentSummary,
)
from process.provider_quality_parts.cohort_sql_v41 import (
    _prior_year_universe_union_sql,
    _qpp_dedup_org_ctes_sql,
    _v41_cost_pool_ctes_sql,
    _v41_loc_cte_sql,
    _valid_qpp_cost_sql_v41,
    _valid_qpp_quality_sql_v41,
)
from process.provider_quality_parts.cohort_sql_v50 import v50_resolve_feature_orgs_sql
from process.provider_quality_parts.config import (
    PROVIDER_QUALITY_MIN_STATE_PEER_N,
    PROVIDER_QUALITY_NATIONAL_MIN_PEER_N,
    PROVIDER_QUALITY_YEAR_WINDOW,
)
from process.provider_quality_parts.lifecycle import _npi_shard_filter_sql
from process.provider_quality_parts.scoring_math import (
    FACILITY_OLS_COST_SLOPE_MAX_V4,
    FACILITY_OLS_COST_SLOPE_MIN_V4,
    FACILITY_OLS_MIN_N,
    FACILITY_OLS_MIN_VAR,
    FACILITY_OLS_SLOPE_MAX,
    FACILITY_OLS_SLOPE_MIN,
    FACILITY_SITE_LOG_SURCHARGE,
    FACILITY_SITE_MAX_MEAN_SHARE,
    FACILITY_SITE_MIN_MEAN_SHARE,
    HCC_APPROP_BETA,
    HCC_COST_BETA,
    HCC_RISK_MAX,
    HCC_RISK_MIN,
    QPP_APM_ZERO_FINAL_FLOOR,
)
from process.provider_quality_parts.sql_helpers import (
    _provider_class_case_sql,
    _state_code_sql,
)

# Restrict code-based drug fallback strictly to J-codes, drug Q-codes, and vaccine/IG CPTs
# (90281-90399, 90476-90759) so Psychiatry E&M codes (90785, 90791, 90792) are never excluded.
_NON_DRUG_FALLBACK_REGEX = (
    r"^(J[0-9]{4}|Q01[3-8][0-9]|Q20[0-9]{2}|Q51[0-9]{2}"
    r"|90(28[1-9]|29[0-9]|3[0-9]{2}|47[6-9]|4[89][0-9]|5[0-9]{2}|6[0-9]{2}|7[0-5][0-9]))$"
)


def _years_filter_sql(ctx: dict[str, Any], column_expr: str) -> str:
    raw_years = ctx.get("reporting_years") or PROVIDER_QUALITY_YEAR_WINDOW
    unique_years = sorted({int(year) for year in raw_years})
    years_csv = ", ".join(str(year) for year in unique_years)
    return f"{column_expr} IN ({years_csv})"


def _valid_qpp_quality_sql(
    quality_expr: str,
    attribution_expr: str,
    final_expr: str,
) -> str:
    """Return SQL predicate for a valid QPP quality_score in [0, 100] excluding APM 0-placeholders."""
    return (
        f"({quality_expr} IS NOT NULL"
        f" AND {quality_expr} <> 'NaN'::float8"
        f" AND {quality_expr} >= 0.0 AND {quality_expr} <= 100.0"
        f" AND NOT ({quality_expr} = 0.0"
        f" AND LOWER(COALESCE({attribution_expr}, '')) LIKE '%apm%'"
        f" AND COALESCE({final_expr}, 0.0) >= {QPP_APM_ZERO_FINAL_FLOOR}))"
    )


_QPP_TRACK_CASE = """
        CASE
            WHEN LOWER(BTRIM(COALESCE(r.source_track, ''))) LIKE '%apm%' THEN 'apm'
            WHEN LOWER(BTRIM(COALESCE(r.source_track, ''))) = 'individual'
              OR LOWER(BTRIM(COALESCE(r.source_track, ''))) LIKE '%individual%' THEN 'individual'
            WHEN LOWER(BTRIM(COALESCE(r.source_track, ''))) LIKE '%group%' THEN 'group'
            WHEN NULLIF(BTRIM(COALESCE(r.source_track, '')), '') IS NOT NULL
                THEN LOWER(BTRIM(r.source_track))
            ELSE 'unknown'
        END
    """

_QPP_DEDUP_INSERT_SQL_TEMPLATE = """
        INSERT INTO {schema}.{qpp_table} (
            npi,
            year,
            quality_score,
            cost_score,
            final_score,
            raw_json_text,
            source,
            updated_at,
            attribution_type,
            reporting_row_count,
            reporting_org_count,
            quality_score_spread{org_insert_cols}
        )
        WITH normalized AS (
            SELECT
                r.npi,
                r.year,
                ({track_case})::varchar(32) AS track,
                NULLIF(BTRIM(COALESCE(r.org_pac_id, '')), '')::varchar(64) AS raw_org_pac_id,
                CASE
                    WHEN NULLIF(BTRIM(COALESCE(r.org_pac_id, '')), '') IS NOT NULL
                        THEN BTRIM(r.org_pac_id)
                    ELSE 'unidentified:' || ROW_NUMBER() OVER (
                        PARTITION BY r.npi, r.year
                        ORDER BY
                            COALESCE(r.source_track, ''),
                            COALESCE(r.quality_score, -1.0),
                            COALESCE(r.final_score, -1.0),
                            COALESCE(r.cost_score, -1.0),
                            COALESCE(r.raw_json_text, '')
                    )::varchar
                END AS org_key,
                CASE
                    WHEN {quality_valid_pred}
                    THEN r.quality_score::float8
                    ELSE NULL
                END AS quality_valid,
                CASE
                    WHEN {cost_valid_pred}
                    THEN r.cost_score::float8
                    ELSE NULL
                END AS cost_valid,
                CASE
                    WHEN r.final_score IS NOT NULL
                     AND r.final_score <> 'NaN'::float8
                     AND r.final_score BETWEEN 0.0 AND 100.0
                    THEN r.final_score::float8
                    ELSE NULL
                END AS final_valid,
                r.raw_json_text,
                COALESCE(NULLIF(BTRIM(COALESCE(r.source, '')), ''), 'cms_qpp_ec_score')::varchar(128) AS source_name
            FROM {schema}.{raw_table} r
            WHERE r.npi IS NOT NULL
              AND r.year IS NOT NULL
              AND COALESCE(r.chunk_id, '') NOT LIKE '__attempt:%'
        ),
        npi_raw_summary AS (
            SELECT
                npi,
                year,
                COUNT(*)::int AS reporting_row_count,
                BOOL_OR(track = 'individual' AND quality_valid IS NOT NULL) AS has_individual_quality,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cost_valid)
                    FILTER (WHERE cost_valid IS NOT NULL) AS fallback_cost_score,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY final_valid)
                    FILTER (WHERE final_valid IS NOT NULL) AS fallback_final_score,
                MIN(source_name) AS source_name
            FROM normalized
            GROUP BY npi, year
        ),
        selected_quality_rows AS (
            SELECT
                n.npi,
                n.year,
                n.track,
                n.org_key,
                n.raw_org_pac_id,
                n.quality_valid,
                n.cost_valid,
                n.final_valid,
                n.raw_json_text
            FROM normalized n
            JOIN npi_raw_summary s
              ON s.npi = n.npi AND s.year = n.year
            WHERE n.quality_valid IS NOT NULL
              AND (NOT s.has_individual_quality OR n.track = 'individual')
        ),
        per_org AS (
            SELECT
                npi,
                year,
                org_key,
                MIN(raw_org_pac_id) AS raw_org_pac_id,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY quality_valid) AS org_quality_score,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cost_valid)
                    FILTER (WHERE cost_valid IS NOT NULL) AS org_cost_score,
                CASE
                    WHEN PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY quality_valid) = 0.0
                     AND BOOL_OR(track = 'apm')
                     AND NOT BOOL_OR(track IN ('individual', 'group'))
                     AND COALESCE(
                         PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY final_valid)
                             FILTER (WHERE final_valid IS NOT NULL),
                         0.0
                     ) >= {apm_floor}
                    THEN PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY final_valid)
                        FILTER (WHERE final_valid IS NOT NULL AND quality_valid = 0.0)
                    ELSE PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY final_valid)
                        FILTER (WHERE final_valid IS NOT NULL)
                END AS org_final_score,
                BOOL_OR(track = 'individual') AS is_individual_org,
                BOOL_OR(track = 'group') AS is_group_org,
                BOOL_OR(track = 'apm') AS is_apm_org,
                MIN(track) AS fallback_track
            FROM selected_quality_rows
            GROUP BY npi, year, org_key
        ),
        selected_agg AS (
            SELECT
                npi,
                year,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY org_quality_score) AS quality_score,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY org_cost_score)
                    FILTER (WHERE org_cost_score IS NOT NULL) AS cost_score,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY org_final_score)
                    FILTER (WHERE org_final_score IS NOT NULL) AS final_score,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY org_final_score)
                    FILTER (WHERE org_final_score IS NOT NULL AND org_quality_score = 0.0)
                    AS zero_quality_final_score,
                COUNT(*)::int AS reporting_org_count,
                CASE
                    WHEN COUNT(*) > 1
                    THEN (MAX(org_quality_score) - MIN(org_quality_score))::float8
                    ELSE 0.0::float8
                END AS quality_score_spread,
                CASE
                    WHEN BOOL_OR(is_individual_org) THEN 'individual'
                    WHEN BOOL_OR(is_group_org) THEN 'group'
                    WHEN BOOL_OR(is_apm_org) THEN 'apm'
                    ELSE MIN(fallback_track)
                END::varchar(32) AS attribution_type
            FROM per_org
            GROUP BY npi, year
        ),
        rep_raw_payload AS (
            SELECT DISTINCT ON (n.npi, n.year)
                n.npi,
                n.year,
                n.raw_json_text,
                n.track AS fallback_track,
                n.raw_org_pac_id AS rep_org_pac_id
            FROM normalized n
            ORDER BY
                n.npi,
                n.year,
                (n.quality_valid IS NOT NULL) DESC,
                CASE n.track WHEN 'individual' THEN 1 WHEN 'group' THEN 2 WHEN 'apm' THEN 3 ELSE 4 END ASC,
                COALESCE(n.quality_valid, -1.0) DESC,
                COALESCE(n.final_valid, -1.0) DESC,
                n.org_key ASC,
                COALESCE(n.cost_valid, -1.0) DESC,
                COALESCE(n.raw_json_text, '') ASC
        ){org_ctes_prefix}
        SELECT
            r.npi,
            r.year,
            sa.quality_score::float8,
            CASE
                WHEN sa.attribution_type = 'individual' THEN sa.cost_score
                ELSE COALESCE(sa.cost_score, r.fallback_cost_score)
            END::float8,
            CASE
                WHEN sa.quality_score IS NULL THEN r.fallback_final_score
                WHEN sa.attribution_type = 'apm'
                 AND sa.quality_score = 0.0
                 AND COALESCE(sa.final_score, 0.0) >= {apm_floor}
                THEN sa.zero_quality_final_score
                ELSE sa.final_score
            END::float8,
            rp.raw_json_text,
            r.source_name::varchar(128),
            NOW() AS updated_at,
            COALESCE(sa.attribution_type, rp.fallback_track, 'unknown')::varchar(32),
            r.reporting_row_count::int,
            COALESCE(sa.reporting_org_count, 0)::int,
            COALESCE(sa.quality_score_spread, 0.0)::float8{org_select_cols}
        FROM npi_raw_summary r
        LEFT JOIN selected_agg sa
          ON sa.npi = r.npi AND sa.year = r.year
        LEFT JOIN rep_raw_payload rp
          ON rp.npi = r.npi AND rp.year = r.year{org_joins};
    """


def _qpp_dedup_insert_sql(
    schema: str,
    raw_table: str,
    qpp_table: str,
    *,
    include_org_cols: bool = False,
    dac_group_site_exists: bool = False,
) -> str:
    """Render deterministic QPP deduplication INSERT SQL from raw staged rows."""
    if include_org_cols:
        org_ctes, org_joins, org_select_cols = _qpp_dedup_org_ctes_sql(schema, dac_group_site_exists)
        org_ctes_prefix = ",\n        " + org_ctes.rstrip(", \n")
        org_insert_cols = ",\n            org_pac_id,\n            org_member_count"
    else:
        org_ctes_prefix = ""
        org_joins = ""
        org_select_cols = ""
        org_insert_cols = ""
    return _QPP_DEDUP_INSERT_SQL_TEMPLATE.format(
        schema=schema,
        raw_table=raw_table,
        qpp_table=qpp_table,
        track_case=_QPP_TRACK_CASE,
        apm_floor=QPP_APM_ZERO_FINAL_FLOOR,
        quality_valid_pred=_valid_qpp_quality_sql_v41(
            "r.quality_score", f"({_QPP_TRACK_CASE})", "r.final_score", "r.cost_score"
        ),
        cost_valid_pred=_valid_qpp_cost_sql_v41("r.cost_score"),
        org_insert_cols=org_insert_cols,
        org_ctes_prefix=org_ctes_prefix,
        org_joins=org_joins,
        org_select_cols=org_select_cols,
    )


def _cohort_sql_deduplicate_qpp(
    schema: str,
    raw_table: str,
    qpp_table: str,
    *,
    include_org_cols: bool = False,
    dac_group_site_exists: bool = False,
) -> tuple[str, str]:
    """Return a 2-statement tuple to atomically canonicalize raw QPP rows without chunk-order bias."""
    return (
        f"TRUNCATE TABLE {schema}.{qpp_table}",
        _qpp_dedup_insert_sql(
            schema,
            raw_table,
            qpp_table,
            include_org_cols=include_org_cols,
            dac_group_site_exists=dac_group_site_exists,
        ),
    )


def _fast_zip5_expr(col_expr: str) -> str:
    return (
        f"CASE"
        f" WHEN {col_expr} ~ '^[0-9]{{5}}' THEN LEFT({col_expr}, 5)"
        f" ELSE CASE WHEN LENGTH(REGEXP_REPLACE(COALESCE({col_expr}, ''), '[^0-9]', '', 'g')) >= 5"
        f" THEN LEFT(REGEXP_REPLACE(COALESCE({col_expr}, ''), '[^0-9]', '', 'g'), 5)"
        f" ELSE NULL END END"
    )


_NPI_BASE_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p1_npi_base ON COMMIT DROP AS
        SELECT DISTINCT ON (n.npi)
            n.npi::bigint AS npi,
            n.entity_type_code::int AS entity_type_code
        FROM {schema}.{table_name} n
        JOIN pg_temp.pq_p1_active_npis a ON a.npi = n.npi
        ORDER BY n.npi;
    """

_EMPTY_NPI_BASE_TEMP_SQL = """
        CREATE TEMP TABLE pq_p1_npi_base ON COMMIT DROP AS
        SELECT NULL::bigint AS npi, NULL::int AS entity_type_code WHERE FALSE;
    """

_TAXONOMY_RANKED_CTE_TEMPLATE = """
        taxonomy_ranked AS (
            SELECT DISTINCT ON (t.npi)
                t.npi::bigint AS npi,
                NULLIF(UPPER(BTRIM(COALESCE(t.healthcare_provider_taxonomy_code, ''))), '') AS taxonomy_code
            FROM {schema}.{table_name} t
            JOIN pg_temp.pq_p1_active_npis a ON a.npi = t.npi
            WHERE NULLIF(BTRIM(COALESCE(t.healthcare_provider_taxonomy_code, '')), '') IS NOT NULL
            ORDER BY
                t.npi,
                (UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y') DESC,
                t.checksum ASC
        ),
        """

_NUCC_DEDUP_CTE_TEMPLATE = """
        nucc_dedup AS (
            SELECT DISTINCT ON (UPPER(BTRIM(u.code)))
                UPPER(BTRIM(u.code)) AS code_upper,
                {nucc_class_col} AS classification
            FROM {schema}.{table_name} u
            WHERE NULLIF(BTRIM(COALESCE(u.code, '')), '') IS NOT NULL
            ORDER BY UPPER(BTRIM(u.code)), {nucc_class_col} NULLS LAST
        ),
        """

_ENRICHMENT_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p1_enrichment ON COMMIT DROP AS
        SELECT DISTINCT ON (e.npi)
            e.npi::bigint AS npi,
            ({state_expr})::varchar AS state,
            COALESCE(e.has_any_enrollment, FALSE)::boolean AS has_enrollment,
            COALESCE(e.has_hospital_enrollment, FALSE)::boolean AS has_hospital_enrollment,
            COALESCE(e.has_hha_enrollment, FALSE)::boolean AS has_hha_enrollment,
            COALESCE(e.has_hospice_enrollment, FALSE)::boolean AS has_hospice_enrollment,
            COALESCE(e.has_fqhc_enrollment, FALSE)::boolean AS has_fqhc_enrollment,
            COALESCE(e.has_rhc_enrollment, FALSE)::boolean AS has_rhc_enrollment,
            COALESCE(e.has_snf_enrollment, FALSE)::boolean AS has_snf_enrollment
        FROM {schema}.{table_name} e
        JOIN pg_temp.pq_p1_active_npis a ON a.npi = e.npi
        ORDER BY e.npi;
    """

_EMPTY_ENRICHMENT_TEMP_SQL = """
        CREATE TEMP TABLE pq_p1_enrichment ON COMMIT DROP AS
        SELECT
            NULL::bigint AS npi, NULL::varchar AS state, FALSE::boolean AS has_enrollment,
            FALSE::boolean AS has_hospital_enrollment, FALSE::boolean AS has_hha_enrollment,
            FALSE::boolean AS has_hospice_enrollment, FALSE::boolean AS has_fqhc_enrollment,
            FALSE::boolean AS has_rhc_enrollment, FALSE::boolean AS has_snf_enrollment
        WHERE FALSE;
    """


def _phase1_temp_table_stmts(table_name: str, create_sql: str, *, add_pk: bool = True) -> tuple[str, ...]:
    """Return idempotent DROP, CREATE TEMP, optional PK, and ANALYZE statements."""
    stmts = [
        f"DROP TABLE IF EXISTS pg_temp.{table_name};",
        create_sql,
    ]
    if add_pk:
        stmts.append(f"ALTER TABLE pg_temp.{table_name} ADD PRIMARY KEY (npi);")
    stmts.append(f"ANALYZE pg_temp.{table_name};")
    return tuple(stmts)


def _phase1_identity_temp_statements(ctx: dict[str, Any]) -> tuple[str, ...]:
    """Materialize analyzed provider_universe, active_npis, npi_base, and enrichment temp tables."""
    schema = ctx["schema"]
    universe_sql = f"""
        CREATE TEMP TABLE pq_p1_provider_universe ON COMMIT DROP AS
        SELECT DISTINCT p.npi::bigint AS npi, p.year::int AS year
        FROM {schema}.{PricingProvider.__tablename__} p
        WHERE {_years_filter_sql(ctx, "p.year")}
          AND p.npi IS NOT NULL
        UNION
        SELECT DISTINCT q.npi::bigint AS npi, q.year::int AS year
        FROM {schema}.{ctx["qpp_table"]} q
        WHERE {_years_filter_sql(ctx, "q.year")}
          AND q.npi IS NOT NULL{_prior_year_universe_union_sql(ctx)};
    """
    active_sql = """
        CREATE TEMP TABLE pq_p1_active_npis ON COMMIT DROP AS
        SELECT DISTINCT npi::bigint AS npi
        FROM pg_temp.pq_p1_provider_universe;
    """
    npi_sql = (
        _NPI_BASE_TEMP_SQL_TEMPLATE.format(schema=schema, table_name=NPIData.__tablename__)
        if ctx["npi_table_exists"]
        else _EMPTY_NPI_BASE_TEMP_SQL
    )
    enrichment_sql = (
        _ENRICHMENT_TEMP_SQL_TEMPLATE.format(
            schema=schema,
            table_name=ProviderEnrichmentSummary.__tablename__,
            state_expr=_state_code_sql("e.primary_state"),
        )
        if ctx["provider_enrichment_exists"]
        else _EMPTY_ENRICHMENT_TEMP_SQL
    )
    return (
        "DROP TABLE IF EXISTS pg_temp.pq_p1_provider_universe;",
        universe_sql,
        "CREATE INDEX pq_p1_provider_universe_npi_idx ON pg_temp.pq_p1_provider_universe (npi);",
        "ANALYZE pg_temp.pq_p1_provider_universe;",
        *_phase1_temp_table_stmts("pq_p1_active_npis", active_sql),
        *_phase1_temp_table_stmts("pq_p1_npi_base", npi_sql),
        *_phase1_temp_table_stmts("pq_p1_enrichment", enrichment_sql),
    )


def _phase1_identity_ctes(ctx: dict[str, Any]) -> str:
    """Render Phase 1 taxonomy and NUCC CTEs backed by analyzed temp tables."""
    schema = ctx["schema"]
    taxonomy_cte = (
        _TAXONOMY_RANKED_CTE_TEMPLATE.format(schema=schema, table_name=NPIDataTaxonomy.__tablename__)
        if ctx["taxonomy_table_exists"]
        else "taxonomy_ranked AS (SELECT NULL::bigint AS npi, NULL::varchar AS taxonomy_code WHERE FALSE),"
    )
    if ctx["nucc_table_exists"]:
        nucc_class_col = (
            "NULLIF(BTRIM(COALESCE(u.classification, '')), '')" if ctx["nucc_has_classification"] else "NULL::varchar"
        )
        nucc_cte = _NUCC_DEDUP_CTE_TEMPLATE.format(
            schema=schema, table_name=NUCCTaxonomy.__tablename__, nucc_class_col=nucc_class_col
        )
    else:
        nucc_cte = "nucc_dedup AS (SELECT NULL::varchar AS code_upper, NULL::varchar AS classification WHERE FALSE),"
    return taxonomy_cte + nucc_cte


_DOCTOR_ADDR_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p1_doctor_addr ON COMMIT DROP AS
        SELECT DISTINCT ON (d.npi)
            d.npi::bigint AS npi,
            ({doc_state})::varchar AS state,
            ({doc_zip})::varchar AS zip5
        FROM {schema}.{table_name} d
        JOIN pg_temp.pq_p1_active_npis a ON a.npi = d.npi
        WHERE ({doc_zip}) IS NOT NULL
           OR ({doc_state}) IS NOT NULL
        ORDER BY
            d.npi,
            (({doc_zip}) IS NOT NULL) DESC,
            (({doc_state}) IS NOT NULL) DESC,
            d.updated_at DESC NULLS LAST,
            d.address_checksum ASC;
    """

_UNIFIED_ADDR_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p1_unified_addr ON COMMIT DROP AS
        SELECT DISTINCT ON (COALESCE(u.npi, u.inferred_npi))
            COALESCE(u.npi, u.inferred_npi)::bigint AS npi,
            ({uni_state})::varchar AS state,
            ({uni_zip})::varchar AS zip5
        FROM {schema}.{table_name} u
        JOIN pg_temp.pq_p1_need_ua a ON a.npi = COALESCE(u.npi, u.inferred_npi)
        WHERE u.type IN ('practice', 'primary', 'secondary', 'site')
          AND (({uni_zip}) IS NOT NULL OR ({uni_state}) IS NOT NULL)
        ORDER BY
            COALESCE(u.npi, u.inferred_npi),
            (({uni_zip}) IS NOT NULL) DESC,
            {confirmed_order}
            {source_count_order}
            CASE u.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 WHEN 'secondary' THEN 2 ELSE 3 END ASC,
            (({uni_state}) IS NOT NULL) DESC,
            {checksum_order};
    """

_NPI_ADDR_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE pq_p1_npi_addr ON COMMIT DROP AS
        SELECT DISTINCT ON (a.npi)
            a.npi::bigint AS npi,
            ({npi_state})::varchar AS state,
            ({npi_zip})::varchar AS zip5
        FROM {schema}.{table_name} a
        JOIN pg_temp.pq_p1_need_na act ON act.npi = a.npi
        WHERE a.type IN ('primary', 'practice', 'secondary')
          AND (({npi_zip}) IS NOT NULL OR ({npi_state}) IS NOT NULL)
        ORDER BY
            a.npi,
            CASE a.type WHEN 'practice' THEN 0 WHEN 'primary' THEN 1 WHEN 'secondary' THEN 2 ELSE 3 END ASC,
            (({npi_zip}) IS NOT NULL) DESC,
            (({npi_state}) IS NOT NULL) DESC,
            a.checksum ASC;
    """

_EMPTY_ADDR_TEMP_SQL_TEMPLATE = """
        CREATE TEMP TABLE {temp_table} ON COMMIT DROP AS
        SELECT NULL::bigint AS npi, NULL::varchar AS state, NULL::varchar AS zip5 WHERE FALSE;
    """


def _phase1_address_temp_statements(ctx: dict[str, Any]) -> tuple[str, ...]:
    """Cascade address resolution through analyzed temp tables to avoid scanning resolved NPIs."""
    schema = ctx["schema"]
    doctor_sql = (
        _DOCTOR_ADDR_TEMP_SQL_TEMPLATE.format(
            schema=schema,
            table_name=DoctorClinicianAddress.__tablename__,
            doc_state=_state_code_sql("d.state"),
            doc_zip=_fast_zip5_expr("d.zip_code"),
        )
        if ctx["doctor_clinician_exists"]
        else _EMPTY_ADDR_TEMP_SQL_TEMPLATE.format(temp_table="pq_p1_doctor_addr")
    )
    need_ua_sql = """
        CREATE TEMP TABLE pq_p1_need_ua ON COMMIT DROP AS
        SELECT a.npi::bigint AS npi
        FROM pg_temp.pq_p1_active_npis a
        LEFT JOIN pg_temp.pq_p1_doctor_addr da ON da.npi = a.npi
        WHERE da.zip5 IS NULL;
    """
    if ctx["unified_address_exists"]:
        unified_sql = _UNIFIED_ADDR_TEMP_SQL_TEMPLATE.format(
            schema=schema,
            table_name=EntityAddressUnified.__tablename__,
            uni_state=_state_code_sql("COALESCE(NULLIF(BTRIM(COALESCE(u.state_code, '')), ''), u.state_name)"),
            uni_zip=_fast_zip5_expr("COALESCE(NULLIF(BTRIM(COALESCE(u.zip5, '')), ''), u.postal_code)"),
            confirmed_order="COALESCE(u.multi_source_confirmed, FALSE) DESC,"
            if ctx["unified_address_has_multi_source_confirmed"]
            else "",
            source_count_order="COALESCE(u.source_count, 0) DESC," if ctx["unified_address_has_source_count"] else "",
            checksum_order="u.checksum ASC"
            if ctx["unified_address_has_checksum"]
            else "COALESCE(u.entity_id::text, '') ASC",
        )
    else:
        unified_sql = _EMPTY_ADDR_TEMP_SQL_TEMPLATE.format(temp_table="pq_p1_unified_addr")
    need_na_sql = """
        CREATE TEMP TABLE pq_p1_need_na ON COMMIT DROP AS
        SELECT a.npi::bigint AS npi
        FROM pg_temp.pq_p1_need_ua a
        LEFT JOIN pg_temp.pq_p1_unified_addr ua ON ua.npi = a.npi
        WHERE ua.zip5 IS NULL;
    """
    npi_addr_sql = (
        _NPI_ADDR_TEMP_SQL_TEMPLATE.format(
            schema=schema,
            table_name=NPIAddress.__tablename__,
            npi_state=_state_code_sql("a.state_name"),
            npi_zip=_fast_zip5_expr("a.postal_code"),
        )
        if ctx["npi_address_exists"]
        else _EMPTY_ADDR_TEMP_SQL_TEMPLATE.format(temp_table="pq_p1_npi_addr")
    )
    return (
        *_phase1_temp_table_stmts("pq_p1_doctor_addr", doctor_sql),
        *_phase1_temp_table_stmts("pq_p1_need_ua", need_ua_sql),
        *_phase1_temp_table_stmts("pq_p1_unified_addr", unified_sql),
        *_phase1_temp_table_stmts("pq_p1_need_na", need_na_sql),
        *_phase1_temp_table_stmts("pq_p1_npi_addr", npi_addr_sql),
    )


def _phase1_address_ctes(ctx: dict[str, Any]) -> str:
    """Render Phase 1 ZIP-to-state lookup CTE."""
    schema = ctx["schema"]
    if ctx.get("geo_zip_exists"):
        return f"""
        zip_state_lookup AS (
            SELECT DISTINCT ON (LEFT(BTRIM(z.zip_code), 5))
                LEFT(BTRIM(z.zip_code), 5)::varchar AS zip5,
                ({_state_code_sql("z.state")})::varchar AS state
            FROM {schema}.{GeoZipLookup.__tablename__} z
            WHERE z.zip_code IS NOT NULL
              AND LENGTH(BTRIM(z.zip_code)) >= 5
              AND ({_state_code_sql("z.state")}) IS NOT NULL
            ORDER BY LEFT(BTRIM(z.zip_code), 5), z.population DESC NULLS LAST
        ),
        """
    return "zip_state_lookup AS (SELECT NULL::varchar AS zip5, NULL::varchar AS state WHERE FALSE),"


_PROC_COUNTS_CTE_TEMPLATE = """
        procedure_counts AS (
            SELECT
                pp.npi,
                pp.year,
                COUNT(DISTINCT pp.procedure_code)::int AS procedure_count,
                SUM(GREATEST(COALESCE(pp.total_beneficiary_day_services, 0.0), 0.0))
                    FILTER (WHERE {pp_non_drug_cond})::float8 AS pp_day_services,
                SUM(GREATEST(COALESCE(pp.total_services, 0.0), 0.0))
                    FILTER (WHERE {pp_non_drug_cond})::float8 AS pp_total_services,
                COUNT(*) FILTER (WHERE NOT ({pp_non_drug_cond}))::int AS pp_drug_count,
                COUNT(*) FILTER (WHERE ({pp_non_drug_cond}))::int AS pp_non_drug_count
            FROM {schema}.{table_name} pp
            WHERE {years_filter_pp}
            GROUP BY pp.npi, pp.year
        ),
        """

_EMPTY_PROC_COUNTS_CTE = """
        procedure_counts AS (
            SELECT NULL::bigint AS npi, NULL::int AS year, 0::int AS procedure_count,
                   0.0::float8 AS pp_day_services, 0.0::float8 AS pp_total_services,
                   0::int AS pp_drug_count, 0::int AS pp_non_drug_count
            WHERE FALSE
        ),
        """

_PROC_OE_CTES_TEMPLATE = """
        provider_drug_lines AS (
            SELECT
                l.npi,
                l.year,
                COUNT(*) FILTER (WHERE NOT ({drug_cond}))::int AS drug_line_count,
                COUNT(*) FILTER (WHERE ({drug_cond}))::int AS non_drug_line_count,
                SUM(GREATEST(COALESCE(l.total_beneficiary_day_services::float8, 0.0), 0.0))
                    FILTER (
                        WHERE ({drug_cond})
                          AND l.total_beneficiary_day_services IS NOT NULL
                          AND l.total_beneficiary_day_services <> 'NaN'::float8
                          AND l.total_beneficiary_day_services < 'Infinity'::float8
                    )::float8 AS non_drug_day_services
            FROM {schema}.{table_name} l
            {proc_code_join}
            WHERE {years_filter_loc}
            GROUP BY l.npi, l.year
        ),
        provider_specialty_lookup AS (
            SELECT
                pu.npi,
                pu.year,
                COALESCE(
                    NULLIF(LOWER(BTRIM(COALESCE(p.provider_type, ''))), ''),
                    NULLIF(LOWER(BTRIM(COALESCE(u.classification, ''))), ''),
                    'unknown'
                )::varchar AS specialty
            FROM pg_temp.pq_p1_provider_universe pu
            LEFT JOIN {schema}.{provider_table} p ON p.npi = pu.npi AND p.year = pu.year
            LEFT JOIN taxonomy_ranked t ON t.npi = pu.npi
            LEFT JOIN nucc_dedup u ON u.code_upper = t.taxonomy_code
        ),
        non_drug_lines AS (
            SELECT
                l.npi,
                l.year,
                ({provider_class_expr})::varchar(32) AS provider_class,
                COALESCE(psl.specialty, 'unknown')::varchar AS specialty,
                l.procedure_code,
                CASE
                    WHEN UPPER(BTRIM(COALESCE(l.place_of_service, ''))) = 'F' THEN 'F'
                    WHEN UPPER(BTRIM(COALESCE(l.place_of_service, ''))) = 'O' THEN 'O'
                    ELSE 'U'
                END AS pos_key,
                NULLIF(UPPER(BTRIM(COALESCE(l.state, ''))), '') AS line_state,
                SUM(l.total_services::float8)::float8 AS line_services,
                SUM(GREATEST(COALESCE(l.total_beneficiary_day_services::float8, 0.0), 0.0))::float8 AS line_day_services,
                SUM(({amount_expr}))::float8 AS line_allowed,
                (SUM(({amount_expr})) / NULLIF(SUM(l.total_services::float8), 0.0))::float8 AS unit_allowed
            FROM {schema}.{table_name} l
            {proc_code_join}
            LEFT JOIN pg_temp.pq_p1_npi_base nb ON nb.npi = l.npi
            LEFT JOIN pg_temp.pq_p1_enrichment pe ON pe.npi = l.npi
            LEFT JOIN provider_specialty_lookup psl ON psl.npi = l.npi AND psl.year = l.year
            WHERE {years_filter_loc}
              AND ({drug_cond})
              AND l.total_services IS NOT NULL
              AND l.total_services <> 'NaN'::float8
              AND l.total_services > 0.0
              AND l.total_services < 'Infinity'::float8
              AND ({amount_expr}) IS NOT NULL
              AND ({amount_expr}) <> 'NaN'::float8
              AND ({amount_expr}) > 0.0
              AND ({amount_expr}) < 'Infinity'::float8
            GROUP BY
                l.npi,
                l.year,
                ({provider_class_expr}),
                COALESCE(psl.specialty, 'unknown'),
                l.procedure_code,
                CASE
                    WHEN UPPER(BTRIM(COALESCE(l.place_of_service, ''))) = 'F' THEN 'F'
                    WHEN UPPER(BTRIM(COALESCE(l.place_of_service, ''))) = 'O' THEN 'O'
                    ELSE 'U'
                END,
                NULLIF(UPPER(BTRIM(COALESCE(l.state, ''))), '')
        ),
        non_drug_nat_provider_lines AS (
            SELECT
                npi,
                year,
                provider_class,
                specialty,
                procedure_code,
                pos_key,
                (SUM(line_allowed) / NULLIF(SUM(line_services), 0.0))::float8 AS unit_allowed
            FROM non_drug_lines
            GROUP BY npi, year, provider_class, specialty, procedure_code, pos_key
        ),
        proc_pos_state_bench AS (
            SELECT
                year,
                provider_class,
                specialty,
                procedure_code,
                pos_key,
                line_state,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_allowed) AS bench_unit
            FROM non_drug_lines
            WHERE line_state IS NOT NULL
              AND specialty <> 'unknown'
              AND unit_allowed IS NOT NULL AND unit_allowed > 0.0
            GROUP BY year, provider_class, specialty, procedure_code, pos_key, line_state
            HAVING COUNT(*) >= {min_state_peer_n}
        ),
        proc_pos_nat_bench AS (
            SELECT
                year,
                provider_class,
                specialty,
                procedure_code,
                pos_key,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY unit_allowed) AS bench_unit
            FROM non_drug_nat_provider_lines
            WHERE specialty <> 'unknown'
              AND unit_allowed IS NOT NULL AND unit_allowed > 0.0
            GROUP BY year, provider_class, specialty, procedure_code, pos_key
            HAVING COUNT(*) >= {min_nat_peer_n}
        ),
        provider_proc_scored AS (
            SELECT
                nl.npi,
                nl.year,
                SUM(nl.line_allowed)::float8 AS total_non_drug_allowed,
                SUM(nl.line_services)::float8 AS total_non_drug_services,
                SUM(nl.line_day_services)::float8 AS non_drug_day_services,
                SUM(nl.line_services) FILTER (WHERE nl.pos_key = 'F')::float8 AS facility_services,
                SUM(nl.line_allowed) FILTER (WHERE COALESCE(sb.bench_unit, nb.bench_unit) > 0.0)::float8 AS matched_allowed,
                SUM(nl.line_services) FILTER (WHERE COALESCE(sb.bench_unit, nb.bench_unit) > 0.0)::float8 AS matched_services,
                SUM(nl.line_services * COALESCE(sb.bench_unit, nb.bench_unit))
                    FILTER (WHERE COALESCE(sb.bench_unit, nb.bench_unit) > 0.0)::float8 AS expected_allowed
            FROM non_drug_lines nl
            LEFT JOIN proc_pos_state_bench sb
              ON sb.year = nl.year
             AND sb.provider_class = nl.provider_class
             AND sb.specialty = nl.specialty
             AND sb.procedure_code = nl.procedure_code
             AND sb.pos_key = nl.pos_key
             AND sb.line_state = nl.line_state
            LEFT JOIN proc_pos_nat_bench nb
              ON nb.year = nl.year
             AND nb.provider_class = nl.provider_class
             AND nb.specialty = nl.specialty
             AND nb.procedure_code = nl.procedure_code
             AND nb.pos_key = nl.pos_key
            GROUP BY nl.npi, nl.year
        ),
        """

_EMPTY_PROC_OE_CTES = """
        provider_drug_lines AS (
            SELECT NULL::bigint AS npi, NULL::int AS year, 0::int AS drug_line_count,
                   0::int AS non_drug_line_count, NULL::float8 AS non_drug_day_services
            WHERE FALSE
        ),
        provider_proc_scored AS (
            SELECT
                NULL::bigint AS npi,
                NULL::int AS year,
                NULL::float8 AS total_non_drug_allowed,
                NULL::float8 AS total_non_drug_services,
                NULL::float8 AS non_drug_day_services,
                NULL::float8 AS facility_services,
                NULL::float8 AS matched_allowed,
                NULL::float8 AS matched_services,
                NULL::float8 AS expected_allowed
            WHERE FALSE
        ),
        """


def _phase1_non_drug_location_cond(ctx: dict[str, Any], has_proc_code: bool) -> tuple[str, bool]:
    """Return (non-drug SQL predicate, needs_proc_join) with short-circuit fallback to procedure table."""
    schema = ctx["schema"]
    has_drug_ind = bool(ctx.get("procedure_location_has_drug_ind"))
    has_loc_code = bool(ctx.get("procedure_location_has_reported_code"))
    if has_drug_ind and not has_loc_code and not has_proc_code:
        return "UPPER(BTRIM(COALESCE(l.drug_ind, ''))) <> 'Y'", False
    if has_drug_ind or has_loc_code:
        when_clauses: list[str] = []
        if has_drug_ind:
            when_clauses.append("WHEN UPPER(BTRIM(COALESCE(l.drug_ind, ''))) = 'N' THEN TRUE")
            when_clauses.append("WHEN NULLIF(BTRIM(COALESCE(l.drug_ind, '')), '') IS NOT NULL THEN FALSE")
        if has_loc_code:
            when_clauses.append(
                "WHEN NULLIF(UPPER(BTRIM(COALESCE(l.reported_code, ''))), '') IS NOT NULL"
                f" THEN UPPER(BTRIM(l.reported_code)) !~ '{_NON_DRUG_FALLBACK_REGEX}'"
            )
        if has_proc_code:
            fallback_sql = (
                "COALESCE((SELECT UPPER(BTRIM(COALESCE(pp.reported_code, '')))"
                f" FROM {schema}.{PricingProviderProcedure.__tablename__} pp"
                " WHERE pp.npi = l.npi AND pp.year = l.year AND pp.procedure_code = l.procedure_code"
                " ORDER BY pp.reported_code NULLS LAST LIMIT 1), '')"
                f" !~ '{_NON_DRUG_FALLBACK_REGEX}'"
            )
        else:
            fallback_sql = "TRUE"
        return f"CASE {' '.join(when_clauses)} ELSE ({fallback_sql}) END", False
    if has_proc_code:
        return f"UPPER(BTRIM(COALESCE(pp.reported_code, ''))) !~ '{_NON_DRUG_FALLBACK_REGEX}'", True
    return "TRUE", False


def _phase1_procedure_ctes(ctx: dict[str, Any]) -> str:
    """Render Phase 1 procedure-count and POS-separated O/E cost benchmark CTEs."""
    schema = ctx["schema"]
    has_proc_code = bool(ctx.get("procedure_table_exists") and ctx.get("procedure_table_has_reported_code"))
    pp_non_drug_cond = (
        f"UPPER(BTRIM(COALESCE(pp.reported_code, ''))) !~ '{_NON_DRUG_FALLBACK_REGEX}'" if has_proc_code else "TRUE"
    )
    proc_counts_cte = (
        _PROC_COUNTS_CTE_TEMPLATE.format(
            schema=schema,
            table_name=PricingProviderProcedure.__tablename__,
            years_filter_pp=_years_filter_sql(ctx, "pp.year"),
            pp_non_drug_cond=pp_non_drug_cond,
        )
        if ctx["procedure_table_exists"]
        else _EMPTY_PROC_COUNTS_CTE
    )
    if not (ctx["procedure_location_exists"] and ctx["procedure_location_has_metrics"]):
        return proc_counts_cte + _EMPTY_PROC_OE_CTES + _v41_loc_cte_sql(ctx, "TRUE", "0.0", "")
    drug_cond, needs_proc_join = _phase1_non_drug_location_cond(ctx, has_proc_code)
    proc_code_join = (
        f"LEFT JOIN {schema}.{PricingProviderProcedure.__tablename__} pp"
        " ON pp.npi = l.npi AND pp.year = l.year AND pp.procedure_code = l.procedure_code"
        if needs_proc_join
        else ""
    )
    amount_expr = (
        "COALESCE(NULLIF(l.total_standardized_amount::float8, 0.0), l.total_allowed_amount::float8)"
        if ctx.get("procedure_location_has_std_col")
        else "l.total_allowed_amount::float8"
    )
    proc_oe_ctes = _PROC_OE_CTES_TEMPLATE.format(
        schema=schema,
        table_name=PricingProviderProcedureLocation.__tablename__,
        provider_table=PricingProvider.__tablename__,
        proc_code_join=proc_code_join,
        provider_class_expr=_provider_class_case_sql("COALESCE(nb.entity_type_code, 0)", "pe"),
        years_filter_loc=_years_filter_sql(ctx, "l.year"),
        drug_cond=drug_cond,
        amount_expr=amount_expr,
        min_state_peer_n=PROVIDER_QUALITY_MIN_STATE_PEER_N,
        min_nat_peer_n=PROVIDER_QUALITY_NATIONAL_MIN_PEER_N,
    )
    v41_loc_cte = _v41_loc_cte_sql(ctx, drug_cond, amount_expr, proc_code_join)
    return proc_counts_cte + proc_oe_ctes + v41_loc_cte


_MED_ALLOWED_STD_TEMPLATE = """
            CASE
                WHEN p.med_tot_standardized_amount IS NOT NULL
                 AND p.med_tot_standardized_amount::float8 <> 'NaN'::float8
                THEN NULLIF(GREATEST(p.med_tot_standardized_amount::float8, 0.0), 0.0)
                WHEN p.med_tot_allowed_amount IS NOT NULL
                 AND p.med_tot_allowed_amount::float8 <> 'NaN'::float8
                THEN NULLIF(GREATEST(p.med_tot_allowed_amount::float8, 0.0), 0.0)
                {drug_fallback}
                WHEN {legacy_guard}
                 AND p.total_allowed_amount IS NOT NULL
                 AND p.total_allowed_amount::float8 <> 'NaN'::float8
                THEN NULLIF(GREATEST(p.total_allowed_amount::float8, 0.0), 0.0)
                ELSE NULL
            END::float8
        """

_MED_ALLOWED_NO_STD_TEMPLATE = """
            CASE
                WHEN p.med_tot_allowed_amount IS NOT NULL
                 AND p.med_tot_allowed_amount::float8 <> 'NaN'::float8
                THEN NULLIF(GREATEST(p.med_tot_allowed_amount::float8, 0.0), 0.0)
                {drug_fallback}
                WHEN {legacy_guard}
                 AND p.total_allowed_amount IS NOT NULL
                 AND p.total_allowed_amount::float8 <> 'NaN'::float8
                THEN NULLIF(GREATEST(p.total_allowed_amount::float8, 0.0), 0.0)
                ELSE NULL
            END::float8
        """

_EFF_BENES_MED_TEMPLATE = """
        CASE
            WHEN p.med_tot_benes IS NOT NULL AND p.med_tot_benes <> 'NaN'::float8
            THEN NULLIF(GREATEST(p.med_tot_benes::float8, 0.0), 0.0)
            WHEN {legacy_guard}
             AND p.total_beneficiaries IS NOT NULL AND p.total_beneficiaries <> 'NaN'::float8
            THEN NULLIF(GREATEST(p.total_beneficiaries::float8, 0.0), 0.0)
            ELSE NULL
        END::float8
        """

_EFF_DAY_SERVICES_MED_TEMPLATE = """
        COALESCE(
            NULLIF(GREATEST(pdl.non_drug_day_services, 0.0), 0.0),
            CASE
                WHEN p.med_tot_srvcs IS NOT NULL AND p.med_tot_srvcs <> 'NaN'::float8
                THEN NULLIF(GREATEST(p.med_tot_srvcs::float8, 0.0), 0.0)
                WHEN {legacy_guard} AND pc.pp_day_services IS NOT NULL AND pc.pp_day_services > 0.0
                THEN pc.pp_day_services
                ELSE NULL
            END
        )::float8
        """


def _legacy_provider_summary_guard(ctx: dict[str, Any]) -> str:
    """Gate legacy total_allowed/total_beneficiaries fallback so CMS <11 or drug-only rows never leak drugs."""
    not_drug_only = (
        "NOT (COALESCE(pdl.drug_line_count, 0) > 0 AND COALESCE(pdl.non_drug_line_count, 0) = 0)"
        " AND NOT (COALESCE(pc.pp_drug_count, 0) > 0 AND COALESCE(pc.pp_non_drug_count, 0) = 0)"
    )
    if not ctx.get("pricing_provider_has_med_cols"):
        return f"({not_drug_only})"
    checks = [
        not_drug_only,
        "p.med_tot_benes IS NULL",
        "p.med_tot_srvcs IS NULL",
        "p.med_tot_allowed_amount IS NULL",
        "p.bene_avg_risk_score IS NULL",
    ]
    if ctx.get("pricing_provider_has_std_col"):
        checks.append("p.med_tot_standardized_amount IS NULL")
    if ctx.get("pricing_provider_has_drug_col"):
        checks.append("p.drug_tot_allowed_amount IS NULL")
    if ctx.get("pricing_provider_has_age_col"):
        checks.append("p.bene_avg_age IS NULL")
    if ctx.get("pricing_provider_has_dual_col"):
        checks.append("p.bene_dual_count IS NULL")
    if ctx.get("pricing_provider_has_age_lt65_col"):
        checks.append("p.bene_age_lt65_count IS NULL")
    return "(" + " AND ".join(checks) + ")"


def _legacy_no_med_expressions(legacy_guard: str) -> tuple[str, str, str]:
    med_allowed_expr = (
        f"CASE WHEN {legacy_guard} AND p.total_allowed_amount IS NOT NULL"
        " AND p.total_allowed_amount::float8 <> 'NaN'::float8"
        " THEN NULLIF(GREATEST(p.total_allowed_amount::float8, 0.0), 0.0) ELSE NULL END::float8"
    )
    eff_benes_expr = (
        f"CASE WHEN {legacy_guard} AND p.total_beneficiaries IS NOT NULL"
        " AND p.total_beneficiaries <> 'NaN'::float8"
        " THEN NULLIF(GREATEST(p.total_beneficiaries::float8, 0.0), 0.0) ELSE NULL END::float8"
    )
    eff_day_services_expr = (
        f"CASE WHEN {legacy_guard} THEN COALESCE("
        "NULLIF(GREATEST(pdl.non_drug_day_services, 0.0), 0.0), "
        "NULLIF(GREATEST(pc.pp_day_services, 0.0), 0.0), "
        "NULLIF(GREATEST(p.total_services::float8, 0.0), 0.0)) ELSE NULL END::float8"
    )
    return med_allowed_expr, eff_benes_expr, eff_day_services_expr


def _phase1_medical_expressions(ctx: dict[str, Any]) -> dict[str, str]:
    """Build schema-adaptive SQL expressions for medical spend, benes, days, HCC, and dual share."""
    has_med = bool(ctx.get("pricing_provider_has_med_cols"))
    has_std = bool(ctx.get("pricing_provider_has_std_col"))
    has_drug = bool(ctx.get("pricing_provider_has_drug_col"))
    has_dual = bool(ctx.get("pricing_provider_has_dual_col"))
    legacy_guard = _legacy_provider_summary_guard(ctx)
    if has_med:
        drug_fallback = (
            "WHEN p.drug_tot_allowed_amount IS NOT NULL AND p.total_allowed_amount IS NOT NULL"
            " AND p.drug_tot_allowed_amount::float8 <> 'NaN'::float8"
            " AND p.total_allowed_amount::float8 <> 'NaN'::float8"
            " THEN NULLIF(GREATEST(p.total_allowed_amount::float8 - p.drug_tot_allowed_amount::float8, 0.0), 0.0)"
            if has_drug
            else ""
        )
        med_template = _MED_ALLOWED_STD_TEMPLATE if has_std else _MED_ALLOWED_NO_STD_TEMPLATE
        med_allowed_expr = med_template.format(drug_fallback=drug_fallback, legacy_guard=legacy_guard)
        eff_benes_expr = _EFF_BENES_MED_TEMPLATE.format(legacy_guard=legacy_guard)
        eff_day_services_expr = _EFF_DAY_SERVICES_MED_TEMPLATE.format(legacy_guard=legacy_guard)
    else:
        med_allowed_expr, eff_benes_expr, eff_day_services_expr = _legacy_no_med_expressions(legacy_guard)
    hcc_raw_expr = (
        f"CASE WHEN p.bene_avg_risk_score IS NOT NULL AND p.bene_avg_risk_score <> 'NaN'::float8"
        f" AND p.bene_avg_risk_score > 0.0 AND p.bene_avg_risk_score < 'Infinity'::float8"
        f" THEN LEAST({HCC_RISK_MAX}, GREATEST({HCC_RISK_MIN}, p.bene_avg_risk_score::float8))"
        f" ELSE NULL END"
        if has_med
        else "NULL::float8"
    )
    dual_share_expr = (
        "CASE WHEN p.bene_dual_count IS NOT NULL AND p.bene_dual_count <> 'NaN'::float8"
        " AND COALESCE(p.total_beneficiaries, 0.0) > 0.0"
        " THEN LEAST(1.0, GREATEST(0.0, p.bene_dual_count::float8 / p.total_beneficiaries::float8))"
        " ELSE NULL END"
        if has_dual
        else "NULL::float8"
    )
    return {
        "med_allowed_expr": med_allowed_expr,
        "eff_benes_expr": eff_benes_expr,
        "eff_day_services_expr": eff_day_services_expr,
        "hcc_raw_expr": hcc_raw_expr,
        "dual_share_expr": dual_share_expr,
    }


_PHASE1_BUILD_FEATURES_TEMPLATE = """
        INSERT INTO {schema}.{feature_table} ({feature_insert_cols_sql})
        WITH
        {identity_ctes}
        {address_ctes}
        {procedure_ctes}
        {v41_cost_pool_ctes}
        provider_base AS (
            SELECT
                pu.npi,
                pu.year,
                CASE
                    WHEN p.npi IS NOT NULL
                    THEN COALESCE(
                        NULLIF(LOWER(BTRIM(COALESCE(p.provider_type, ''))), ''),
                        NULLIF(LOWER(BTRIM(COALESCE(u.classification, ''))), ''),
                        'unknown'
                    )
                    ELSE COALESCE(
                        NULLIF(v41p.prev_specialty, ''),
                        NULLIF(LOWER(BTRIM(COALESCE(u.classification, ''))), ''),
                        'unknown'
                    )
                END AS specialty,
                COALESCE(NULLIF(LOWER(BTRIM(COALESCE(t.taxonomy_code, ''))), ''), 'unknown') AS taxonomy,
                COALESCE(NULLIF(LOWER(BTRIM(COALESCE(u.classification, ''))), ''), 'unknown') AS classification,
                ({provider_class_expr}) AS provider_class,
                CASE
                    WHEN da.zip5 IS NOT NULL THEN da.zip5
                    WHEN ua.zip5 IS NOT NULL THEN ua.zip5
                    WHEN na.zip5 IS NOT NULL THEN na.zip5
                    WHEN COALESCE(({p_zip}), v41p.prev_zip5) IS NOT NULL THEN COALESCE(({p_zip}), v41p.prev_zip5)
                    ELSE NULL
                END AS zip5,
                CASE
                    WHEN da.zip5 IS NOT NULL THEN COALESCE(da.state, zsl.state)
                    WHEN ua.zip5 IS NOT NULL THEN COALESCE(ua.state, zsl.state)
                    WHEN na.zip5 IS NOT NULL THEN COALESCE(na.state, zsl.state)
                    WHEN ({p_zip}) IS NOT NULL THEN COALESCE(({p_state}), zsl.state)
                    WHEN v41p.prev_zip5 IS NOT NULL THEN COALESCE(v41p.prev_state, zsl.state)
                    ELSE COALESCE(da.state, ua.state, na.state, ({p_state}), v41p.prev_state, pe.state)
                END AS state,
                CASE
                    WHEN da.zip5 IS NOT NULL THEN 'doctor_clinician_address'
                    WHEN ua.zip5 IS NOT NULL THEN 'entity_address_unified'
                    WHEN na.zip5 IS NOT NULL THEN 'npi_address'
                    WHEN COALESCE(({p_zip}), v41p.prev_zip5) IS NOT NULL THEN 'claims_pricing'
                    WHEN da.state IS NOT NULL THEN 'doctor_clinician_address'
                    WHEN ua.state IS NOT NULL THEN 'entity_address_unified'
                    WHEN na.state IS NOT NULL THEN 'npi_address'
                    WHEN COALESCE(({p_state}), v41p.prev_state) IS NOT NULL THEN 'claims_pricing'
                    WHEN pe.state IS NOT NULL THEN 'provider_enrichment'
                    WHEN p.npi IS NOT NULL OR v41p.pooled_cost_med_per_bene IS NOT NULL THEN 'claims_pricing'
                    ELSE 'qpp_only'
                END AS location_source,
                COALESCE(pe.has_enrollment, FALSE) AS has_enrollment,
                (p.npi IS NOT NULL OR v41p.pooled_cost_med_per_bene IS NOT NULL) AS has_medicare_claims,
                COALESCE(pc.procedure_count, 0)::int AS procedure_count,
                ({eff_benes_expr}) AS effective_bene_n,
                v41p.cost_effective_bene_n AS cost_effective_bene_n,
                v41p.pooled_cost_med_per_bene AS pooled_cost_med_per_bene,
                COALESCE(v41p.is_prior_year_carry_forward, FALSE)::boolean AS is_prior_year_carry_forward,
                ({med_allowed_expr}) AS med_allowed_total,
                ({eff_day_services_expr}) AS eff_day_services,
                ({hcc_raw_expr}) AS bene_avg_risk_score,
                ({dual_share_expr}) AS dual_eligible_share,
                ps.total_non_drug_allowed,
                ps.total_non_drug_services,
                ps.facility_services,
                ps.matched_allowed,
                ps.matched_services,
                ps.expected_allowed
            FROM pg_temp.pq_p1_provider_universe pu
            LEFT JOIN {schema}.{provider_table} p ON p.npi = pu.npi AND p.year = pu.year
            LEFT JOIN pg_temp.pq_p1_npi_base nb ON nb.npi = pu.npi
            LEFT JOIN taxonomy_ranked t ON t.npi = pu.npi
            LEFT JOIN nucc_dedup u ON u.code_upper = t.taxonomy_code
            LEFT JOIN pg_temp.pq_p1_enrichment pe ON pe.npi = pu.npi
            LEFT JOIN pg_temp.pq_p1_doctor_addr da ON da.npi = pu.npi
            LEFT JOIN pg_temp.pq_p1_unified_addr ua ON ua.npi = pu.npi
            LEFT JOIN pg_temp.pq_p1_npi_addr na ON na.npi = pu.npi
            LEFT JOIN v41_cost_pooled v41p ON v41p.npi = pu.npi AND v41p.year = pu.year
            LEFT JOIN zip_state_lookup zsl ON zsl.zip5 = COALESCE(da.zip5, ua.zip5, na.zip5, ({p_zip}), v41p.prev_zip5)
            LEFT JOIN procedure_counts pc ON pc.npi = pu.npi AND pc.year = pu.year
            LEFT JOIN provider_drug_lines pdl ON pdl.npi = pu.npi AND pdl.year = pu.year
            LEFT JOIN provider_proc_scored ps ON ps.npi = pu.npi AND ps.year = pu.year
        ),
        specialty_hcc_median AS (
            SELECT
                year,
                provider_class,
                specialty,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY bene_avg_risk_score) AS median_hcc
            FROM provider_base
            WHERE bene_avg_risk_score IS NOT NULL
            GROUP BY year, provider_class, specialty
        ),
        feature_raw AS (
            SELECT
                pb.npi,
                pb.year,
                pb.specialty,
                pb.taxonomy,
                pb.classification,
                'bucket:none'::varchar AS procedure_bucket,
                pb.state,
                pb.zip5,
                pb.provider_class,
                pb.location_source,
                pb.has_enrollment,
                pb.has_medicare_claims,
                pb.procedure_count,
                CASE
                    WHEN pb.matched_allowed > 0.0 AND pb.expected_allowed > 0.0
                    THEN (pb.matched_allowed / pb.expected_allowed)::float8
                    ELSE NULL
                END AS cost_proc_oe,
                CASE
                    WHEN pb.med_allowed_total > 0.0 AND pb.effective_bene_n > 0.0
                    THEN (
                        (pb.med_allowed_total / pb.effective_bene_n)
                        / POWER(
                            LEAST(
                                {hcc_risk_max},
                                GREATEST(
                                    {hcc_risk_min},
                                    COALESCE(pb.bene_avg_risk_score, hm.median_hcc, 1.0)
                                )
                            ),
                            {hcc_cost_beta}
                        )
                    )::float8
                    ELSE NULL
                END AS raw_cost_per_bene,
                CASE
                    WHEN pb.med_allowed_total > 0.0 AND pb.eff_day_services > 0.0
                    THEN (
                        (pb.med_allowed_total / pb.eff_day_services)
                        / POWER(
                            LEAST(
                                {hcc_risk_max},
                                GREATEST(
                                    {hcc_risk_min},
                                    COALESCE(pb.bene_avg_risk_score, hm.median_hcc, 1.0)
                                )
                            ),
                            {hcc_cost_beta}
                        )
                    )::float8
                    ELSE NULL
                END AS raw_cost_per_day,
                CASE
                    WHEN pb.total_non_drug_allowed > 0.0
                    THEN LEAST(1.0, GREATEST(0.0, COALESCE(pb.matched_allowed, 0.0) / pb.total_non_drug_allowed))::float8
                    ELSE NULL
                END AS cost_matched_allowed_share,
                CASE
                    WHEN pb.total_non_drug_services > 0.0
                    THEN LEAST(1.0, GREATEST(0.0, COALESCE(pb.matched_services, 0.0) / pb.total_non_drug_services))::float8
                    ELSE NULL
                END AS cost_matched_service_share,
                CASE
                    WHEN pb.med_allowed_total > 0.0 AND pb.total_non_drug_allowed IS NOT NULL
                    THEN LEAST(2.0, GREATEST(0.0, pb.total_non_drug_allowed / pb.med_allowed_total))::float8
                    ELSE NULL
                END AS cost_summary_coverage,
                CASE
                    WHEN pb.eff_day_services > 0.0 AND pb.effective_bene_n > 0.0
                    THEN (
                        (pb.eff_day_services / pb.effective_bene_n)
                        / POWER(
                            LEAST(
                                {hcc_risk_max},
                                GREATEST(
                                    {hcc_risk_min},
                                    COALESCE(pb.bene_avg_risk_score, hm.median_hcc, 1.0)
                                )
                            ),
                            {hcc_approp_beta}
                        )
                    )::float8
                    ELSE NULL
                END AS raw_util_day_rate,
                CASE
                    WHEN pb.eff_day_services > 0.0 AND pb.effective_bene_n > 0.0
                    THEN (pb.eff_day_services / pb.effective_bene_n)::float8
                    ELSE NULL
                END AS utilization_raw_day_rate,
                pb.effective_bene_n::float8 AS effective_bene_n,
                pb.cost_effective_bene_n::float8 AS cost_effective_bene_n,
                pb.pooled_cost_med_per_bene::float8 AS pooled_cost_med_per_bene,
                pb.is_prior_year_carry_forward::boolean AS is_prior_year_carry_forward,
                pb.bene_avg_risk_score::float8 AS bene_avg_risk_score,
                CASE
                    WHEN pb.total_non_drug_services > 0.0
                    THEN LEAST(1.0, GREATEST(0.0, COALESCE(pb.facility_services, 0.0) / pb.total_non_drug_services))::float8
                    ELSE NULL
                END AS facility_service_share,
                pb.dual_eligible_share::float8 AS dual_eligible_share
            FROM provider_base pb
            LEFT JOIN specialty_hcc_median hm
              ON hm.year = pb.year
             AND hm.provider_class = pb.provider_class
             AND hm.specialty = pb.specialty
        ),
        specialty_fac_ols AS (
            SELECT
                year,
                provider_class,
                specialty,
                {fac_ols_cost_day_sql},
                {fac_ols_cost_bene_sql},
                {fac_ols_util_sql}
            FROM feature_raw
            GROUP BY year, provider_class, specialty
        ),
        feature_rows AS (
            SELECT
                fr.npi,
                fr.year,
                fr.specialty,
                fr.taxonomy,
                fr.classification,
                fr.procedure_bucket,
                fr.state,
                fr.zip5,
                fr.provider_class,
                fr.location_source,
                fr.has_enrollment,
                fr.has_medicare_claims,
                fr.procedure_count,
                fr.cost_proc_oe,
                fr.pooled_cost_med_per_bene::float8 AS cost_med_per_bene,
                CASE
                    WHEN fr.raw_cost_per_day IS NULL
                      OR fr.raw_cost_per_day = 'NaN'::float8
                      OR fr.raw_cost_per_day = 'Infinity'::float8
                    THEN NULL
                    WHEN fr.facility_service_share IS NOT NULL
                      AND fr.facility_service_share <> 'NaN'::float8
                      AND fr.facility_service_share BETWEEN 0.0 AND 1.0
                      AND fo.mean_fac_cost_day IS NOT NULL
                      AND fo.beta_cost_day IS NOT NULL
                      AND fo.beta_cost_day <> 'NaN'::float8
                    THEN (fr.raw_cost_per_day * EXP(-fo.beta_cost_day * (fr.facility_service_share - fo.mean_fac_cost_day)))::float8
                    ELSE fr.raw_cost_per_day
                END AS cost_allowed_per_day,
                fr.cost_matched_allowed_share,
                fr.cost_matched_service_share,
                fr.cost_summary_coverage,
                CASE
                    WHEN fr.raw_util_day_rate IS NULL
                      OR fr.raw_util_day_rate = 'NaN'::float8
                      OR fr.raw_util_day_rate = 'Infinity'::float8
                    THEN NULL
                    WHEN fr.facility_service_share IS NOT NULL
                      AND fr.facility_service_share <> 'NaN'::float8
                      AND fr.facility_service_share BETWEEN 0.0 AND 1.0
                      AND fo.mean_fac_util IS NOT NULL
                      AND fo.beta_util IS NOT NULL
                      AND fo.beta_util <> 'NaN'::float8
                    THEN (fr.raw_util_day_rate * EXP(-fo.beta_util * (fr.facility_service_share - fo.mean_fac_util)))::float8
                    ELSE fr.raw_util_day_rate
                END AS utilization_day_rate,
                fr.utilization_raw_day_rate,
                fr.effective_bene_n,
                COALESCE(fr.cost_effective_bene_n, fr.effective_bene_n)::float8 AS cost_effective_bene_n,
                fr.bene_avg_risk_score,
                fr.facility_service_share,
                fr.dual_eligible_share,
                fr.is_prior_year_carry_forward,
                NULL::varchar(64) AS resolved_org_pac_id,
                NULL::varchar(64) AS resolved_aco_id,
                NULL::int AS resolved_org_member_count,
                NULL::varchar(32) AS org_link_source,
                'claims_pricing_v50'::varchar AS source,
                NOW() AS updated_at
            FROM feature_raw fr
            LEFT JOIN specialty_fac_ols fo
              ON fo.year = fr.year
             AND fo.provider_class = fr.provider_class
             AND fo.specialty = fr.specialty
        )
        SELECT
            {feature_select_cols_sql}
        FROM feature_rows f;
    """


def _fac_ols_metric_sql(metric_col: str, suffix: str) -> str:
    """Return finite-positive specialty facility-share OLS mean and clamped slope SQL expressions."""
    valid_pred = (
        f"{metric_col} > 0.0 AND {metric_col} <> 'NaN'::float8 AND {metric_col} < 'Infinity'::float8 "
        "AND facility_service_share IS NOT NULL AND facility_service_share <> 'NaN'::float8 "
        "AND facility_service_share BETWEEN 0.0 AND 1.0"
    )
    return (
        f"AVG(facility_service_share) FILTER (WHERE {valid_pred}) AS mean_fac_{suffix}, "
        f"CASE WHEN COUNT(*) FILTER (WHERE {valid_pred}) >= {FACILITY_OLS_MIN_N} "
        f"AND COALESCE(VAR_POP(facility_service_share) FILTER (WHERE {valid_pred}), 0.0) >= {FACILITY_OLS_MIN_VAR} "
        f"THEN LEAST({FACILITY_OLS_SLOPE_MAX}, GREATEST({FACILITY_OLS_SLOPE_MIN}, "
        f"(COVAR_POP(LN({metric_col}), facility_service_share) FILTER (WHERE {valid_pred})) "
        f"/ (VAR_POP(facility_service_share) FILTER (WHERE {valid_pred})))) "
        f"ELSE 0.0 END::float8 AS beta_{suffix}"
    )


def _fac_ols_cost_bene_sql() -> str:
    """Return v4.0 non-positive Part B facility OLS slope and gated institutional site-of-care proxy."""
    valid_pred = (
        "raw_cost_per_bene > 0.0 AND raw_cost_per_bene <> 'NaN'::float8 AND raw_cost_per_bene < 'Infinity'::float8 "
        "AND facility_service_share IS NOT NULL AND facility_service_share <> 'NaN'::float8 "
        "AND facility_service_share BETWEEN 0.0 AND 1.0"
    )
    return (
        f"AVG(facility_service_share) FILTER (WHERE {valid_pred}) AS mean_fac_cost_bene, "
        f"CASE WHEN COUNT(*) FILTER (WHERE {valid_pred}) >= {FACILITY_OLS_MIN_N} "
        f"AND COALESCE(VAR_POP(facility_service_share) FILTER (WHERE {valid_pred}), 0.0) >= {FACILITY_OLS_MIN_VAR} "
        f"THEN LEAST({FACILITY_OLS_COST_SLOPE_MAX_V4}, GREATEST({FACILITY_OLS_COST_SLOPE_MIN_V4}, "
        f"(COVAR_POP(LN(raw_cost_per_bene), facility_service_share) FILTER (WHERE {valid_pred})) "
        f"/ (VAR_POP(facility_service_share) FILTER (WHERE {valid_pred})))) "
        f"ELSE 0.0 END::float8 AS beta_cost_bene, "
        f"CASE WHEN provider_class = 'clinician' "
        f"AND COUNT(*) FILTER (WHERE {valid_pred}) >= {FACILITY_OLS_MIN_N} "
        f"AND COALESCE(VAR_POP(facility_service_share) FILTER (WHERE {valid_pred}), 0.0) >= {FACILITY_OLS_MIN_VAR} "
        f"AND AVG(facility_service_share) FILTER (WHERE {valid_pred}) "
        f"BETWEEN {FACILITY_SITE_MIN_MEAN_SHARE} AND {FACILITY_SITE_MAX_MEAN_SHARE} "
        f"THEN {FACILITY_SITE_LOG_SURCHARGE}::float8 "
        f"ELSE 0.0::float8 END AS gamma_site_cost_bene"
    )


def _cohort_sql_phase_1_build_features(ctx: dict[str, Any]) -> tuple[str, ...]:
    """Build v4.0 provider quality features with specialty-stratified O/E and site-of-care cost proxy."""
    med_exprs = _phase1_medical_expressions(ctx)
    insert_sql = _PHASE1_BUILD_FEATURES_TEMPLATE.format(
        schema=ctx["schema"],
        feature_table=ctx["feature_table"],
        feature_insert_cols_sql=ctx["feature_insert_cols_sql"],
        feature_select_cols_sql=ctx["feature_select_cols_sql"],
        provider_table=PricingProvider.__tablename__,
        identity_ctes=_phase1_identity_ctes(ctx),
        address_ctes=_phase1_address_ctes(ctx),
        procedure_ctes=_phase1_procedure_ctes(ctx),
        v41_cost_pool_ctes=_v41_cost_pool_ctes_sql(ctx),
        provider_class_expr=_provider_class_case_sql("COALESCE(nb.entity_type_code, 0)", "pe"),
        p_zip=_fast_zip5_expr("p.zip5"),
        p_state=_state_code_sql("p.state"),
        eff_benes_expr=med_exprs["eff_benes_expr"],
        med_allowed_expr=med_exprs["med_allowed_expr"],
        eff_day_services_expr=med_exprs["eff_day_services_expr"],
        hcc_raw_expr=med_exprs["hcc_raw_expr"],
        dual_share_expr=med_exprs["dual_share_expr"],
        hcc_risk_max=HCC_RISK_MAX,
        hcc_risk_min=HCC_RISK_MIN,
        hcc_cost_beta=HCC_COST_BETA,
        hcc_approp_beta=HCC_APPROP_BETA,
        fac_ols_cost_day_sql=_fac_ols_metric_sql("raw_cost_per_day", "cost_day"),
        fac_ols_cost_bene_sql=_fac_ols_cost_bene_sql(),
        fac_ols_util_sql=_fac_ols_metric_sql("raw_util_day_rate", "util"),
    )
    resolve_orgs_sql = v50_resolve_feature_orgs_sql(ctx)
    statements: list[str] = [
        *_phase1_identity_temp_statements(ctx),
        *_phase1_address_temp_statements(ctx),
        insert_sql,
    ]
    if resolve_orgs_sql:
        statements.append(resolve_orgs_sql)
    return tuple(statements)


def _cohort_sql_phase_2_lsh_shard(ctx: dict[str, Any]) -> str:
    """No-op v3.0 LSH shard retaining compatibility with the 8-table archive contract."""
    schema = ctx["schema"]
    lsh_table = ctx["lsh_table"]
    use_range = bool(ctx.get("use_npi_range_shard"))
    shard_pred = _npi_shard_filter_sql("npi", use_npi_range=use_range)
    return f"""
        DELETE FROM {schema}.{lsh_table}
        WHERE year = :year
          AND {shard_pred}
          AND FALSE;
    """


def _cohort_sql_phase_3_procedure_bucket(_ctx: dict[str, Any]) -> str | None:
    """Procedure LSH bucketing is retired in v3.0 (replaced by POS-separated procedure O/E)."""
    return None
