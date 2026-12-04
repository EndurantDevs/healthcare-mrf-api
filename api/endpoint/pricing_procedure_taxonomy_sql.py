# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SQL builders for procedure-taxonomy evidence serving queries."""

from __future__ import annotations

_QUALITY_PROCEDURE_TAXONOMY_EVIDENCE_TEMPLATE = """
WITH provider_totals AS (
    SELECT
        pp.npi,
        COALESCE(SUM(pp.total_services), 0) AS total_services,
        COALESCE(SUM(pp.total_beneficiaries), 0) AS total_beneficiaries
    FROM {procedure_relation} pp
    WHERE pp.year = :year
      AND pp.procedure_code = ANY(:internal_codes)
    GROUP BY pp.npi
),
base AS (
    SELECT
        pt.npi,
        pt.total_services,
        pt.total_beneficiaries,
        p.provider_type,
        UPPER(NULLIF(BTRIM(COALESCE(qf.taxonomy_code, '')), '')) AS taxonomy_code,
        CASE
            WHEN UPPER(NULLIF(BTRIM(COALESCE(qf.taxonomy_classification, '')), '')) IN ('UNKNOWN', 'NA', 'N/A')
            THEN NULL
            ELSE NULLIF(BTRIM(COALESCE(qf.taxonomy_classification, '')), '')
        END AS quality_classification
    FROM provider_totals pt
    JOIN {provider_relation} p
      ON p.npi = pt.npi
     AND p.year = :year
    JOIN {feature_relation} qf
      ON qf.npi = pt.npi
     AND qf.year = :year
    WHERE NULLIF(BTRIM(COALESCE(qf.taxonomy_code, '')), '') IS NOT NULL
      AND UPPER(NULLIF(BTRIM(COALESCE(qf.taxonomy_code, '')), '')) NOT IN ('UNKNOWN', 'NA', 'N/A')
),
grouped AS (
    SELECT
        b.taxonomy_code,
        b.quality_classification,
        COUNT(*)::int AS distinct_npis,
        COALESCE(SUM(b.total_services), 0)::float AS total_services,
        COALESCE(SUM(b.total_beneficiaries), 0)::float AS total_beneficiaries,
        ARRAY_REMOVE(ARRAY_AGG(DISTINCT NULLIF(BTRIM(COALESCE(b.provider_type, '')), '')), NULL)::varchar[] AS provider_types
    FROM base b
    GROUP BY
        b.taxonomy_code,
        b.quality_classification
),
enriched AS (
    SELECT
        g.taxonomy_code,
        COALESCE(g.quality_classification, nu.classification)::varchar AS classification,
        nu.specialization::varchar AS specialization,
        nu.display_name::varchar AS display_name,
        g.distinct_npis,
        g.total_services,
        g.total_beneficiaries,
        g.provider_types
    FROM grouped g
    LEFT JOIN {nucc_relation} nu
      ON UPPER(BTRIM(COALESCE(nu.code, ''))) = g.taxonomy_code
)
SELECT
    e.taxonomy_code,
    e.classification,
    e.specialization,
    e.display_name,
    SUM(e.distinct_npis)::int AS distinct_npis,
    COALESCE(SUM(e.total_services), 0)::float AS total_services,
    COALESCE(SUM(e.total_beneficiaries), 0)::float AS total_beneficiaries,
    COALESCE(
        (
            SELECT ARRAY_AGG(DISTINCT pt_item)
            FROM UNNEST(
                string_to_array(
                    STRING_AGG(NULLIF(array_to_string(e.provider_types, E'\\x1f'), ''), E'\\x1f'),
                    E'\\x1f'
                )
            ) AS pt_item
            WHERE pt_item <> ''
        ),
        ARRAY[]::varchar[]
    )::varchar[] AS provider_types
FROM enriched e
GROUP BY
    e.taxonomy_code,
    e.classification,
    e.specialization,
    e.display_name
ORDER BY
    SUM(e.distinct_npis) DESC,
    COALESCE(SUM(e.total_services), 0) DESC,
    e.taxonomy_code ASC
LIMIT :limit
"""

_LIVE_PROCEDURE_TAXONOMY_EVIDENCE_TEMPLATE = """
WITH provider_totals AS (
    SELECT
        pp.npi,
        COALESCE(SUM(pp.total_services), 0) AS total_services,
        COALESCE(SUM(pp.total_beneficiaries), 0) AS total_beneficiaries
    FROM {procedure_relation} pp
    WHERE pp.year = :year
      AND pp.procedure_code = ANY(:internal_codes)
    GROUP BY pp.npi
),
base AS (
    SELECT
        pt.npi,
        pt.total_services,
        pt.total_beneficiaries,
        p.provider_type,
        {quality_select_sql}
        nt.healthcare_provider_taxonomy_code AS nppes_taxonomy_code
    FROM provider_totals pt
    JOIN {provider_relation} p
      ON p.npi = pt.npi
     AND p.year = :year
    {quality_join_sql}
    LEFT JOIN LATERAL (
        SELECT t.healthcare_provider_taxonomy_code
        FROM {npi_taxonomy_relation} t
        WHERE {lateral_needs_nppes_sql}t.npi = pt.npi
          AND NULLIF(BTRIM(COALESCE(t.healthcare_provider_taxonomy_code, '')), '') IS NOT NULL
        ORDER BY
            CASE
                WHEN UPPER(COALESCE(t.healthcare_provider_primary_taxonomy_switch, '')) = 'Y' THEN 0
                ELSE 1
            END,
            t.checksum
        LIMIT 1
    ) nt ON TRUE
),
normalized AS (
    SELECT
        npi,
        total_services,
        total_beneficiaries,
        provider_type,
        COALESCE(
            NULLIF(
                CASE
                    WHEN UPPER(NULLIF(BTRIM(COALESCE(quality_taxonomy_code, '')), '')) IN ('UNKNOWN', 'NA', 'N/A')
                    THEN NULL
                    ELSE UPPER(NULLIF(BTRIM(COALESCE(quality_taxonomy_code, '')), ''))
                END,
                ''
            ),
            UPPER(NULLIF(BTRIM(COALESCE(nppes_taxonomy_code, '')), ''))
        ) AS taxonomy_code,
        CASE
            WHEN UPPER(NULLIF(BTRIM(COALESCE(quality_classification, '')), '')) IN ('UNKNOWN', 'NA', 'N/A')
            THEN NULL
            ELSE NULLIF(BTRIM(COALESCE(quality_classification, '')), '')
        END AS quality_classification
    FROM base
),
grouped AS (
    SELECT
        n.taxonomy_code,
        n.quality_classification,
        COUNT(*)::int AS distinct_npis,
        COALESCE(SUM(n.total_services), 0)::float AS total_services,
        COALESCE(SUM(n.total_beneficiaries), 0)::float AS total_beneficiaries,
        ARRAY_REMOVE(ARRAY_AGG(DISTINCT NULLIF(BTRIM(COALESCE(n.provider_type, '')), '')), NULL)::varchar[] AS provider_types
    FROM normalized n
    WHERE n.taxonomy_code IS NOT NULL
    GROUP BY
        n.taxonomy_code,
        n.quality_classification
),
enriched AS (
    SELECT
        g.taxonomy_code,
        COALESCE(g.quality_classification, nu.classification)::varchar AS classification,
        nu.specialization::varchar AS specialization,
        nu.display_name::varchar AS display_name,
        g.distinct_npis,
        g.total_services,
        g.total_beneficiaries,
        g.provider_types
    FROM grouped g
    LEFT JOIN {nucc_relation} nu
      ON UPPER(BTRIM(COALESCE(nu.code, ''))) = g.taxonomy_code
)
SELECT
    e.taxonomy_code,
    e.classification,
    e.specialization,
    e.display_name,
    SUM(e.distinct_npis)::int AS distinct_npis,
    COALESCE(SUM(e.total_services), 0)::float AS total_services,
    COALESCE(SUM(e.total_beneficiaries), 0)::float AS total_beneficiaries,
    COALESCE(
        (
            SELECT ARRAY_AGG(DISTINCT pt_item)
            FROM UNNEST(
                string_to_array(
                    STRING_AGG(NULLIF(array_to_string(e.provider_types, E'\\x1f'), ''), E'\\x1f'),
                    E'\\x1f'
                )
            ) AS pt_item
            WHERE pt_item <> ''
        ),
        ARRAY[]::varchar[]
    )::varchar[] AS provider_types
FROM enriched e
GROUP BY
    e.taxonomy_code,
    e.classification,
    e.specialization,
    e.display_name
ORDER BY
    SUM(e.distinct_npis) DESC,
    COALESCE(SUM(e.total_services), 0) DESC,
    e.taxonomy_code ASC
LIMIT :limit
"""

_PUBLISHED_PROCEDURE_TAXONOMY_SINGLE_SQL = """
SELECT *
FROM (
    SELECT signal.*,
           ROW_NUMBER() OVER (
               PARTITION BY evidence_source
               ORDER BY distinct_npis DESC, total_services DESC, taxonomy_code
           ) AS evidence_rank
    FROM {relation} AS signal
    WHERE year = :year AND procedure_code = :code AND setting_key = 'all'
      AND evidence_source IN ('quality_feature', 'quality_or_nppes')
) AS ranked
WHERE evidence_rank <= :limit
ORDER BY evidence_source, evidence_rank
"""


def build_quality_procedure_taxonomy_evidence_sql(
    *,
    procedure_relation: str,
    provider_relation: str,
    feature_relation: str,
    nucc_relation: str,
) -> str:
    """Format the quality-feature procedure taxonomy evidence query."""
    return _QUALITY_PROCEDURE_TAXONOMY_EVIDENCE_TEMPLATE.format(
        procedure_relation=procedure_relation,
        provider_relation=provider_relation,
        feature_relation=feature_relation,
        nucc_relation=nucc_relation,
    )


def build_live_procedure_taxonomy_evidence_sql(
    *,
    procedure_relation: str,
    provider_relation: str,
    feature_relation: str,
    npi_taxonomy_relation: str,
    nucc_relation: str,
    has_quality_feature: bool,
) -> str:
    """Format the live quality-plus-NPPES procedure taxonomy evidence query."""
    quality_join_sql = (
        f"LEFT JOIN {feature_relation} qf ON qf.npi = pt.npi AND qf.year = :year" if has_quality_feature else ""
    )
    quality_select_sql = (
        "qf.taxonomy_code AS quality_taxonomy_code,\n        qf.taxonomy_classification AS quality_classification,"
        if has_quality_feature
        else "NULL::varchar AS quality_taxonomy_code,\n        NULL::varchar AS quality_classification,"
    )
    lateral_needs_nppes_sql = (
        "(NULLIF(BTRIM(COALESCE(qf.taxonomy_code, '')), '') IS NULL "
        "OR UPPER(NULLIF(BTRIM(COALESCE(qf.taxonomy_code, '')), '')) IN ('UNKNOWN', 'NA', 'N/A')) AND "
        if has_quality_feature
        else ""
    )
    return _LIVE_PROCEDURE_TAXONOMY_EVIDENCE_TEMPLATE.format(
        procedure_relation=procedure_relation,
        provider_relation=provider_relation,
        quality_join_sql=quality_join_sql,
        quality_select_sql=quality_select_sql,
        npi_taxonomy_relation=npi_taxonomy_relation,
        lateral_needs_nppes_sql=lateral_needs_nppes_sql,
        nucc_relation=nucc_relation,
    )


def _published_procedure_taxonomy_query(relation: str, code: int, year: int, limit: int):
    """Build single-code SQL over the published procedure taxonomy serving view."""
    return (
        _PUBLISHED_PROCEDURE_TAXONOMY_SINGLE_SQL.format(relation=relation),
        {"year": year, "code": code, "limit": limit},
    )


def select_signal_evidence_rows(query_result, *, row_to_dict, item_builder, is_representative) -> list[dict]:
    """Select the representative quality signal group or fallback signal group."""
    evidence_by_source: dict[str, list[dict]] = {"quality_feature": [], "quality_or_nppes": []}
    for evidence_row in query_result:
        evidence_fields = row_to_dict(evidence_row)
        evidence_by_source[evidence_fields["evidence_source"]].append(item_builder(evidence_fields))
    quality_evidence = evidence_by_source["quality_feature"]
    if is_representative(quality_evidence):
        return quality_evidence
    return evidence_by_source["quality_or_nppes"]
