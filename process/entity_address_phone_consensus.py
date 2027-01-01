# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Set-based within-role phone consensus and cross-role phone reconciliation SQL."""

from __future__ import annotations

import re
import time
from typing import Any
from uuid import uuid4

_IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,62}", flags=re.ASCII)
_US_TOLL_FREE_AREA_CODES = "('800', '888', '877', '866', '855', '844', '833')"


def _checked_identifier(identifier_text: str, label: str) -> str:
    if not isinstance(identifier_text, str) or _IDENTIFIER_RE.fullmatch(identifier_text) is None:
        raise ValueError(f"Invalid SQL {label}: {identifier_text!r}")
    return identifier_text


def phone_voter_key_expr(source_col: str = "address_source", record_id_col: str = "source_record_id") -> str:
    """Return one independent voter identity per FHIR payer, unified CMS NPD, or non-FHIR source."""
    fhir_source_token = f"split_part(COALESCE({record_id_col}, ''), ':', 3)"
    return (
        "CASE "
        f"WHEN {source_col} = 'provider_directory_fhir' THEN "
        f"CASE WHEN {fhir_source_token} IN ('cms-npd', 'cms_npd') THEN 'cms_npd' "
        f"ELSE 'fhir:' || COALESCE(NULLIF({fhir_source_token}, ''), 'unknown') END "
        f"ELSE COALESCE(NULLIF({source_col}, ''), 'unknown') "
        "END"
    )


def contact_priority_expr(source_col: str = "address_source", record_id_col: str = "source_record_id") -> str:
    """Rank phone/fax tie-breakers without altering address source_priority."""
    fhir_source_token = f"split_part(COALESCE({record_id_col}, ''), ':', 3)"
    return (
        "CASE "
        f"WHEN {source_col} = 'nppes' THEN 0 "
        f"WHEN {source_col} = 'provider_directory_fhir' AND {fhir_source_token} NOT IN ('cms-npd', 'cms_npd') THEN 1 "
        f"WHEN {source_col} = 'cms_npd' OR ({source_col} = 'provider_directory_fhir' AND {fhir_source_token} IN ('cms-npd', 'cms_npd')) THEN 2 "
        f"WHEN {source_col} = 'cms_doctors' THEN 3 "
        f"WHEN {source_col} IN ('provider_enrollment_ffs', 'provider_enrollment_ffs_address') THEN 4 "
        f"WHEN {source_col} LIKE 'facility_anchor:%' THEN 5 "
        f"WHEN {source_col} = 'mrf' THEN 6 "
        "ELSE 9 END"
    )


def _atomic_contact_order_sql(digits_col: str, display_col: str, ext_col: str) -> str:
    priority_sql = contact_priority_expr("address_source", "source_record_id")
    return (
        f"({digits_col} IS NULL), "
        f"({display_col} IS NULL), "
        f"{priority_sql} ASC, "
        f"({ext_col} IS NULL), "
        f"LENGTH(COALESCE({display_col}, '')) DESC, "
        "updated_at DESC NULLS LAST, "
        "COALESCE(source_record_id, '') ASC, "
        f"COALESCE({digits_col}, '') ASC, "
        f"COALESCE({display_col}, '') ASC, "
        f"COALESCE({ext_col}, '') ASC"
    )


def aggregated_contact_columns_sql() -> str:
    """Build single-pass atomic phone consensus and atomic fax aggregate expressions."""
    phone_order = _atomic_contact_order_sql("phone_number", "telephone_number", "phone_extension")
    fax_order = _atomic_contact_order_sql("fax_number_digits", "fax_number", "fax_extension")
    voter_key = phone_voter_key_expr("address_source", "source_record_id")
    return f"""            (ARRAY_AGG(telephone_number ORDER BY {phone_order}))[1]::varchar AS prio_telephone_number,
            (ARRAY_AGG(phone_number ORDER BY {phone_order}))[1]::varchar AS prio_phone_number,
            (ARRAY_AGG(phone_extension ORDER BY {phone_order}))[1]::varchar AS prio_phone_extension,
            CASE WHEN MIN(phone_number) < MAX(phone_number) THEN
                ARRAY_AGG(DISTINCT phone_number || chr(31) || ({voter_key}))
                    FILTER (WHERE phone_number IS NOT NULL)
            END AS phone_voter_pairs,
            CASE WHEN MIN(phone_number) < MAX(phone_number) THEN
                ARRAY_AGG(
                    phone_number || chr(31) || COALESCE(phone_extension, '') || chr(31)
                    || replace(COALESCE(telephone_number, ''), chr(31), '')
                    || chr(31) || ({voter_key})
                    ORDER BY {phone_order}
                ) FILTER (WHERE phone_number IS NOT NULL)
            END AS ordered_phone_candidates,
            (ARRAY_AGG(fax_number ORDER BY {fax_order}))[1]::varchar AS fax_number,
            (ARRAY_AGG(fax_number_digits ORDER BY {fax_order}))[1]::varchar AS fax_number_digits,
            (ARRAY_AGG(fax_extension ORDER BY {fax_order}))[1]::varchar AS fax_extension,"""


def consensus_phone_select_columns_sql(alias: str = "aggregated") -> str:
    """Project consensus phone fields atomically, falling back to single-pass priority tuple."""
    return (
        f"CASE WHEN {alias}.phone_voter_pairs IS NOT NULL "
        f"THEN consensus_phone.telephone_number ELSE {alias}.prio_telephone_number END AS telephone_number,\n"
        f"        {alias}.fax_number AS fax_number,\n"
        f"        CASE WHEN {alias}.phone_voter_pairs IS NOT NULL "
        f"THEN consensus_phone.phone_number ELSE {alias}.prio_phone_number END AS phone_number,\n"
        f"        CASE WHEN {alias}.phone_voter_pairs IS NOT NULL "
        f"THEN consensus_phone.phone_extension ELSE {alias}.prio_phone_extension END AS phone_extension,\n"
        f"        {alias}.fax_number_digits AS fax_number_digits,\n"
        f"        {alias}.fax_extension AS fax_extension"
    )


def consensus_phone_lateral_join_sql(alias: str = "aggregated") -> str:
    """Resolve multi-phone conflicts only for groups where MIN(phone_number) < MAX(phone_number)."""
    return f"""
      LEFT JOIN LATERAL (
          WITH raw_pairs AS (
              SELECT
                  split_part(pair_token, chr(31), 1) AS phone_num,
                  split_part(pair_token, chr(31), 2) AS voter_key
                FROM unnest({alias}.phone_voter_pairs) AS u(pair_token)
          ),
          consistent_votes AS (
              SELECT voter_key, MIN(phone_num) AS phone_num
                FROM raw_pairs
               GROUP BY voter_key
              HAVING MIN(phone_num) = MAX(phone_num)
          ),
          vote_counts AS (
              SELECT phone_num, COUNT(*)::int AS voter_count
                FROM consistent_votes
               GROUP BY phone_num
          ),
          best_candidates AS (
              SELECT DISTINCT ON (split_part(cand.packed, chr(31), 1))
                  split_part(cand.packed, chr(31), 1) AS phone_num,
                  (cv.voter_key IS NOT NULL) AS has_consistent_voter,
                  cand.ord AS best_ord,
                  cand.packed
                FROM unnest({alias}.ordered_phone_candidates) WITH ORDINALITY AS cand(packed, ord)
                LEFT JOIN consistent_votes AS cv
                  ON cv.voter_key = split_part(cand.packed, chr(31), 4)
                 AND cv.phone_num = split_part(cand.packed, chr(31), 1)
               ORDER BY split_part(cand.packed, chr(31), 1), (cv.voter_key IS NOT NULL) DESC, cand.ord ASC
          )
          SELECT
              NULLIF(split_part(best.packed, chr(31), 3), '')::varchar AS telephone_number,
              best.phone_num::varchar AS phone_number,
              NULLIF(split_part(best.packed, chr(31), 2), '')::varchar AS phone_extension
            FROM best_candidates AS best
            LEFT JOIN vote_counts AS votes
              ON votes.phone_num = best.phone_num
           ORDER BY COALESCE(votes.voter_count, 0) DESC, best.has_consistent_voter DESC, best.best_ord ASC
           LIMIT 1
      ) AS consensus_phone ON ({alias}.phone_voter_pairs IS NOT NULL)"""


def same_provider_atomic_phone_grouped_sql() -> str:
    """Build atomic same-provider phone and fax aggregates ordered by valid digits then source_count."""
    phone_order = "ORDER BY (phone_number IS NULL), (telephone_number IS NULL), source_count DESC, updated_at DESC NULLS LAST, location_key"
    fax_order = "ORDER BY (fax_number_digits IS NULL), (fax_number IS NULL), source_count DESC, updated_at DESC NULLS LAST, location_key"
    return (
        f"(ARRAY_AGG(telephone_number {phone_order}) FILTER (WHERE telephone_number IS NOT NULL OR phone_number IS NOT NULL))[1]::varchar AS telephone_number,\n"
        f"            (ARRAY_AGG(phone_number {phone_order}) FILTER (WHERE telephone_number IS NOT NULL OR phone_number IS NOT NULL))[1]::varchar AS phone_number,\n"
        f"            (ARRAY_AGG(phone_extension {phone_order}) FILTER (WHERE telephone_number IS NOT NULL OR phone_number IS NOT NULL))[1]::varchar AS phone_extension,\n"
        f"            (ARRAY_AGG(fax_number {fax_order}) FILTER (WHERE fax_number IS NOT NULL OR fax_number_digits IS NOT NULL))[1]::varchar AS fax_number,\n"
        f"            (ARRAY_AGG(fax_number_digits {fax_order}) FILTER (WHERE fax_number IS NOT NULL OR fax_number_digits IS NOT NULL))[1]::varchar AS fax_number_digits,\n"
        f"            (ARRAY_AGG(fax_extension {fax_order}) FILTER (WHERE fax_number IS NOT NULL OR fax_number_digits IS NOT NULL))[1]::varchar AS fax_extension"
    )


def same_provider_contact_update_needed_sql() -> str:
    """Return atomic predicate deciding whether same-provider phone/fax backfill is needed."""
    return (
        "(target_row.phone_number IS NULL AND grouped_fields.phone_number IS NOT NULL)\n"
        "         OR (target_row.telephone_number IS NULL AND grouped_fields.telephone_number IS NOT NULL)\n"
        "         OR (target_row.phone_number = grouped_fields.phone_number AND target_row.phone_extension IS NULL AND grouped_fields.phone_extension IS NOT NULL)\n"
        "         OR (target_row.fax_number_digits IS NULL AND grouped_fields.fax_number_digits IS NOT NULL)\n"
        "         OR (target_row.fax_number IS NULL AND grouped_fields.fax_number IS NOT NULL)\n"
        "         OR (target_row.fax_number_digits = grouped_fields.fax_number_digits AND target_row.fax_extension IS NULL AND grouped_fields.fax_extension IS NOT NULL)"
    )


def same_provider_atomic_contact_expressions() -> dict[str, str]:
    """Return atomic SQL value expressions for same-provider phone/fax backfill."""
    return {
        "telephone_number": (
            "CASE WHEN target_row.phone_number IS NULL AND grouped_fields.phone_number IS NOT NULL "
            "THEN grouped_fields.telephone_number "
            "ELSE COALESCE(target_row.telephone_number, grouped_fields.telephone_number) END"
        ),
        "phone_number": "COALESCE(target_row.phone_number, grouped_fields.phone_number)",
        "phone_extension": (
            "CASE WHEN target_row.phone_number IS NULL AND grouped_fields.phone_number IS NOT NULL "
            "THEN grouped_fields.phone_extension "
            "WHEN target_row.phone_number = grouped_fields.phone_number "
            "THEN COALESCE(target_row.phone_extension, grouped_fields.phone_extension) "
            "ELSE target_row.phone_extension END"
        ),
        "fax_number": (
            "CASE WHEN target_row.fax_number_digits IS NULL AND grouped_fields.fax_number_digits IS NOT NULL "
            "THEN grouped_fields.fax_number "
            "ELSE COALESCE(target_row.fax_number, grouped_fields.fax_number) END"
        ),
        "fax_number_digits": "COALESCE(target_row.fax_number_digits, grouped_fields.fax_number_digits)",
        "fax_extension": (
            "CASE WHEN target_row.fax_number_digits IS NULL AND grouped_fields.fax_number_digits IS NOT NULL "
            "THEN grouped_fields.fax_extension "
            "WHEN target_row.fax_number_digits = grouped_fields.fax_number_digits "
            "THEN COALESCE(target_row.fax_extension, grouped_fields.fax_extension) "
            "ELSE target_row.fax_extension END"
        ),
    }


def valid_us_nanpa_phone_sql(phone_expr: str) -> str:
    """Validate structural US NANPA 10-digit numbering format without external extensions."""
    return (
        f"(length({phone_expr}) = 10"
        f" AND {phone_expr} ~ '^[2-9][0-8][0-9][2-9][0-9]{{6}}$'"
        f" AND substring({phone_expr} from 2 for 2) <> '11'"
        f" AND substring({phone_expr} from 5 for 2) <> '11'"
        f" AND left({phone_expr}, 3) NOT IN ('555', '900', '976')"
        f" AND left({phone_expr}, 2) NOT IN ('37', '96')"
        f" AND NOT (substring({phone_expr} from 4 for 3) = '555' AND substring({phone_expr} from 7 for 4) BETWEEN '0100' AND '0199')"
        f" AND {phone_expr} !~ '^([0-9])\\1{{9}}$'"
        f" AND right({phone_expr}, 7) NOT IN ('0000000', '1111111', '9999999', '1234567'))"
    )


def del1_array_sql(phone_expr: str) -> str:
    """Build the 10-element 1-deletion signature array whose overlap proves 10-digit LCS >= 9."""
    return (
        "ARRAY["
        f"substring({phone_expr}, 2), "
        f"left({phone_expr}, 1) || substring({phone_expr}, 3), "
        f"left({phone_expr}, 2) || substring({phone_expr}, 4), "
        f"left({phone_expr}, 3) || substring({phone_expr}, 5), "
        f"left({phone_expr}, 4) || substring({phone_expr}, 6), "
        f"left({phone_expr}, 5) || substring({phone_expr}, 7), "
        f"left({phone_expr}, 6) || substring({phone_expr}, 8), "
        f"left({phone_expr}, 7) || substring({phone_expr}, 9), "
        f"left({phone_expr}, 8) || substring({phone_expr}, 10), "
        f"left({phone_expr}, 9)"
        "]"
    )


def hamming_distance_10_sql(left_expr: str, right_expr: str) -> str:
    """Count differing digit positions between two 10-character phone strings."""
    terms = [
        f"(substring({left_expr} from {pos} for 1) <> substring({right_expr} from {pos} for 1))::int"
        for pos in range(1, 11)
    ]
    return f"({' + '.join(terms)})"


def _cross_role_donors_cte_sql(db_schema: str, stage_table: str) -> str:
    schema_id = _checked_identifier(db_schema, "schema")
    table_id = _checked_identifier(stage_table, "stage_table")
    return f"""
    practice_donors AS MATERIALIZED (
        SELECT DISTINCT ON (d.entity_type, d.entity_id, d.address_key)
            d.location_key AS donor_location_key,
            d.entity_type,
            d.entity_id,
            d.address_key,
            d.telephone_number,
            d.phone_number,
            d.phone_extension,
            d.fax_number_digits
          FROM {schema_id}.{table_id} AS d
         WHERE d.type = 'practice'
           AND COALESCE(d.row_origin, 'base') = 'base'
           AND d.address_key IS NOT NULL
           AND d.phone_number IS NOT NULL
           AND d.telephone_number IS NOT NULL
           AND COALESCE(d.country_code, 'US') = 'US'
           AND {valid_us_nanpa_phone_sql("d.phone_number")}
         ORDER BY d.entity_type, d.entity_id, d.address_key,
                  d.source_count DESC, d.updated_at DESC NULLS LAST, d.location_key ASC
    )"""


def _cross_role_shape_predicates_sql() -> tuple[str, str]:
    invalid_target_sql = (
        f"t.phone_number IS NOT NULL"
        f" AND left(d.phone_number, 3) NOT IN {_US_TOLL_FREE_AREA_CODES}"
        f" AND COALESCE(t.country_code, 'US') = 'US'"
        f" AND NOT {valid_us_nanpa_phone_sql('t.phone_number')}"
    )
    area_code_only_sql = (
        "NOT (right(t.phone_number, 7) = right(d.phone_number, 7)"
        " AND left(t.phone_number, 3) <> left(d.phone_number, 3))"
    )
    fax_swap_sql = (
        "d.fax_number_digits IS NOT NULL"
        " AND t.phone_number = d.fax_number_digits"
        " AND d.phone_number <> d.fax_number_digits"
        " AND (t.fax_number_digits IS NULL OR t.phone_number = t.fax_number_digits)"
        f" AND {area_code_only_sql}"
    )
    digit_shift_sql = (
        "length(t.phone_number) = 10"
        " AND left(t.phone_number, 6) <> left(d.phone_number, 6)"
        f" AND {del1_array_sql('t.phone_number')} && {del1_array_sql('d.phone_number')}"
        f" AND {hamming_distance_10_sql('t.phone_number', 'd.phone_number')} >= 3"
        f" AND {area_code_only_sql}"
        " AND NOT ("
        " t.fax_number_digits IS NOT NULL"
        " AND left(t.phone_number, 6) = left(t.fax_number_digits, 6)"
        " AND left(d.phone_number, 6) <> left(t.fax_number_digits, 6)"
        " )"
    )
    consensus_overwrite_sql = (
        f"t.phone_number IS NOT NULL"
        f" AND left(d.phone_number, 3) NOT IN {_US_TOLL_FREE_AREA_CODES}"
        f" AND (({fax_swap_sql}) OR ({digit_shift_sql}))"
    )
    return invalid_target_sql, consensus_overwrite_sql


def _cross_role_raw_votes_cte_sql(
    schema_id: str, raw_id: str, *, candidates_relation: str = "candidate_replacements"
) -> str:
    voter_expr = phone_voter_key_expr("r.address_source", "r.source_record_id")
    return f"""    donor_phone_votes AS MATERIALIZED (
        SELECT donor_location_key,
               donor_phone,
               COUNT(*)::int AS consistent_phone_voters,
               BOOL_OR(voter_key LIKE 'fhir:%' OR voter_key = 'cms_npd') AS has_directory_phone_voter
          FROM (
              SELECT r.location_key AS donor_location_key,
                     c.phone_number AS donor_phone,
                     {voter_expr} AS voter_key
                FROM (
                    SELECT DISTINCT donor_location_key, phone_number
                      FROM {candidates_relation}
                     WHERE is_invalid_target OR is_consensus_overwrite
                ) AS c
                JOIN {schema_id}.{raw_id} AS r
                  ON r.location_key = c.donor_location_key
                 AND r.phone_number IS NOT NULL
               GROUP BY r.location_key, c.phone_number, {voter_expr}
              HAVING MIN(r.phone_number) = MAX(r.phone_number)
                 AND MIN(r.phone_number) = c.phone_number
          ) AS agreed_voters
         GROUP BY donor_location_key, donor_phone
    )"""


def _cross_role_candidates_temp_sql(db_schema: str, stage_table: str, cand_table: str) -> str:
    """Materialize stage-only cross-role phone candidates before looking up raw voter evidence."""
    schema_id = _checked_identifier(db_schema, "schema")
    table_id = _checked_identifier(stage_table, "stage_table")
    cand_id = _checked_identifier(cand_table, "cand_table")
    invalid_target_sql, consensus_overwrite_sql = _cross_role_shape_predicates_sql()
    join_predicate = (
        "t.type IN ('primary', 'secondary')"
        " AND COALESCE(t.row_origin, 'base') = 'base'"
        " AND t.address_key IS NOT NULL"
        " AND t.entity_type = d.entity_type"
        " AND t.entity_id = d.entity_id"
        " AND t.address_key = d.address_key"
    )
    return f"""
    CREATE TEMP TABLE {cand_id} ON COMMIT DROP AS
    WITH {_cross_role_donors_cte_sql(schema_id, table_id)}
    SELECT t.ctid AS target_ctid,
           t.location_key,
           d.donor_location_key,
           d.telephone_number,
           d.phone_number,
           d.phone_extension,
           (t.phone_number IS NULL) AS is_null_target,
           ({invalid_target_sql}) AS is_invalid_target,
           ({consensus_overwrite_sql}) AS is_consensus_overwrite
      FROM {schema_id}.{table_id} AS t
      JOIN practice_donors AS d
        ON {join_predicate}
       AND t.phone_number IS DISTINCT FROM d.phone_number
     WHERE t.phone_number IS NULL OR ({invalid_target_sql}) OR ({consensus_overwrite_sql});
    """


def _cross_role_delta_from_candidates_sql(
    db_schema: str,
    cand_table: str,
    delta_table: str,
    *,
    raw_table: str | None = None,
) -> str:
    """Build ordered phone reconciliation delta from pre-materialized candidates."""
    schema_id = _checked_identifier(db_schema, "schema")
    cand_id = _checked_identifier(cand_table, "cand_table")
    delta_id = _checked_identifier(delta_table, "delta_table")
    if raw_table is None:
        return f"""
        CREATE TEMP TABLE {delta_id} ON COMMIT DROP AS
        SELECT c.target_ctid, c.location_key, c.telephone_number, c.phone_number, c.phone_extension
          FROM pg_temp.{cand_id} AS c
         WHERE c.is_null_target
         ORDER BY c.target_ctid;
        """
    raw_id = _checked_identifier(raw_table, "raw_table")
    votes_cte = _cross_role_raw_votes_cte_sql(schema_id, raw_id, candidates_relation=f"pg_temp.{cand_id}")
    return f"""
    CREATE TEMP TABLE {delta_id} ON COMMIT DROP AS
    WITH {votes_cte}
    SELECT c.target_ctid, c.location_key, c.telephone_number, c.phone_number, c.phone_extension
      FROM pg_temp.{cand_id} AS c
      LEFT JOIN donor_phone_votes AS v
        ON v.donor_location_key = c.donor_location_key AND v.donor_phone = c.phone_number
     WHERE c.is_null_target
        OR (c.is_invalid_target AND COALESCE(v.has_directory_phone_voter, false))
        OR (
            c.is_consensus_overwrite
            AND COALESCE(v.consistent_phone_voters, 0) >= 2
            AND COALESCE(v.has_directory_phone_voter, false)
        )
     ORDER BY c.target_ctid;
    """


def _cross_role_verified_replacements_cte_sql(
    db_schema: str,
    stage_table: str,
    *,
    raw_table: str | None = None,
) -> str:
    schema_id = _checked_identifier(db_schema, "schema")
    table_id = _checked_identifier(stage_table, "stage_table")
    invalid_target_sql, consensus_overwrite_sql = _cross_role_shape_predicates_sql()
    join_predicate = (
        "t.type IN ('primary', 'secondary')"
        " AND COALESCE(t.row_origin, 'base') = 'base'"
        " AND t.address_key IS NOT NULL"
        " AND t.entity_type = d.entity_type"
        " AND t.entity_id = d.entity_id"
        " AND t.address_key = d.address_key"
    )
    if raw_table is None:
        return f"""{_cross_role_donors_cte_sql(schema_id, table_id)},
    verified_replacements AS (
        SELECT t.ctid AS target_ctid, t.location_key, d.telephone_number, d.phone_number, d.phone_extension
          FROM {schema_id}.{table_id} AS t
          JOIN practice_donors AS d ON {join_predicate} AND t.phone_number IS NULL
    )"""
    raw_id = _checked_identifier(raw_table, "raw_table")
    return f"""{_cross_role_donors_cte_sql(schema_id, table_id)},
    candidate_replacements AS MATERIALIZED (
        SELECT t.ctid AS target_ctid,
               t.location_key,
               d.donor_location_key,
               d.telephone_number,
               d.phone_number,
               d.phone_extension,
               (t.phone_number IS NULL) AS is_null_target,
               ({invalid_target_sql}) AS is_invalid_target,
               ({consensus_overwrite_sql}) AS is_consensus_overwrite
          FROM {schema_id}.{table_id} AS t
          JOIN practice_donors AS d ON {join_predicate} AND t.phone_number IS DISTINCT FROM d.phone_number
         WHERE t.phone_number IS NULL OR ({invalid_target_sql}) OR ({consensus_overwrite_sql})
    ),
{_cross_role_raw_votes_cte_sql(schema_id, raw_id)},
    verified_replacements AS (
        SELECT c.target_ctid, c.location_key, c.telephone_number, c.phone_number, c.phone_extension
          FROM candidate_replacements AS c
          LEFT JOIN donor_phone_votes AS v
            ON v.donor_location_key = c.donor_location_key AND v.donor_phone = c.phone_number
         WHERE c.is_null_target
            OR (c.is_invalid_target AND COALESCE(v.has_directory_phone_voter, false))
            OR (
                c.is_consensus_overwrite
                AND COALESCE(v.consistent_phone_voters, 0) >= 2
                AND COALESCE(v.has_directory_phone_voter, false)
            )
    )"""


def cross_role_phone_reconciliation_sql(
    db_schema: str,
    stage_table: str,
    *,
    raw_table: str | None = None,
) -> str:
    """Repair missing, invalid, fax-swapped, or digit-shifted primary/secondary phones using phone-level consensus."""
    schema_id = _checked_identifier(db_schema, "schema")
    table_id = _checked_identifier(stage_table, "stage_table")
    return f"""
    WITH {_cross_role_verified_replacements_cte_sql(schema_id, table_id, raw_table=raw_table)}
    UPDATE {schema_id}.{table_id} AS t
       SET telephone_number = d.telephone_number,
           phone_number = d.phone_number,
           phone_extension = d.phone_extension
      FROM verified_replacements AS d
     WHERE t.ctid = d.target_ctid
       AND t.location_key = d.location_key;
    """


def cross_role_phone_delta_sql(
    db_schema: str,
    stage_table: str,
    delta_table: str,
    *,
    raw_table: str | None = None,
) -> str:
    """Materialize verified cross-role phone replacements into an ordered temp delta table for Tid Scan updates."""
    schema_id = _checked_identifier(db_schema, "schema")
    table_id = _checked_identifier(stage_table, "stage_table")
    delta_id = _checked_identifier(delta_table, "delta_table")
    return f"""
    CREATE TEMP TABLE {delta_id} ON COMMIT DROP AS
    WITH {_cross_role_verified_replacements_cte_sql(schema_id, table_id, raw_table=raw_table)}
    SELECT target_ctid,
           location_key,
           telephone_number,
           phone_number,
           phone_extension
      FROM verified_replacements
     ORDER BY target_ctid;
    """


async def _build_fast_cross_role_delta(
    raw_conn: Any,
    schema_id: str,
    table_id: str,
    delta_table: str,
    *,
    raw_table: str | None,
) -> int:
    """Materialize cross-role delta using an indexed raw lookup for narrow candidate sets."""
    if raw_table is None:
        await raw_conn.execute(cross_role_phone_delta_sql(schema_id, table_id, delta_table, raw_table=None))
        return int(await raw_conn.fetchval(f"SELECT COUNT(*) FROM pg_temp.{delta_table}") or 0)
    cand_table = f"phone_reconcile_cand_{uuid4().hex[:12]}"
    await raw_conn.execute(_cross_role_candidates_temp_sql(schema_id, table_id, cand_table))
    cand_counts = await raw_conn.fetchrow(
        f"""
        SELECT COUNT(*)::bigint AS total_rows,
               COUNT(*) FILTER (WHERE is_invalid_target OR is_consensus_overwrite)::bigint AS needs_raw_rows
          FROM pg_temp.{cand_table}
        """
    )
    if int(cand_counts["total_rows"] or 0) == 0:
        return 0
    await raw_conn.execute(f"ANALYZE pg_temp.{cand_table}")
    needs_raw = int(cand_counts["needs_raw_rows"] or 0) > 0
    if needs_raw:
        # Allow PostgreSQL to use the raw location_key B-tree index for only the distinct candidate donor keys.
        await raw_conn.execute("SET LOCAL enable_nestloop = on")
    await raw_conn.execute(
        _cross_role_delta_from_candidates_sql(
            schema_id, cand_table, delta_table, raw_table=raw_table if needs_raw else None
        )
    )
    return int(await raw_conn.fetchval(f"SELECT COUNT(*) FROM pg_temp.{delta_table}") or 0)


async def reconcile_stage_cross_role_phones(
    native: Any,
    db_schema: str,
    stage_table: str,
    *,
    raw_table: str | None = None,
    context: dict[str, Any],
    run_id: str | None = None,
) -> int:
    """Run set-based cross-role phone reconciliation on the isolated candidate stage table."""
    from process import entity_address_post_stage_fast as post_stage_fast

    fallback_sql = cross_role_phone_reconciliation_sql(db_schema, stage_table, raw_table=raw_table)
    if not post_stage_fast._can_use_fast_post_stage(native):
        updated_count = await native._run_sql_phase(
            fallback_sql,
            context=context,
            run_id=run_id,
            phase="entity-address-unified reconciling cross-role phones",
            unit="rows",
            done=0,
            total=1,
            message="reconciling cross-role phone typos and missing phones",
            emit_start=True,
            emit_done=True,
        )
        return int(updated_count or 0)
    started = time.monotonic()
    schema_id = _checked_identifier(db_schema, "schema")
    table_id = _checked_identifier(stage_table, "stage_table")
    delta_table = f"phone_reconcile_delta_{uuid4().hex[:12]}"
    async with native.db.acquire_driver() as raw_conn:
        async with raw_conn.transaction():
            await post_stage_fast._prepare_parallel_ctas_tx(raw_conn, schema_id, table_id)
            delta_rows = await _build_fast_cross_role_delta(
                raw_conn, schema_id, table_id, delta_table, raw_table=raw_table
            )
            if delta_rows == 0:
                native._record_phase_timing(
                    context, "entity-address-unified reconciling cross-role phones", time.monotonic() - started, 0
                )
                return 0
            update_sql = f"""
                UPDATE {schema_id}.{table_id} AS t
                   SET telephone_number = d.telephone_number,
                       phone_number = d.phone_number,
                       phone_extension = d.phone_extension
                  FROM pg_temp.{delta_table} AS d
                 WHERE t.ctid = d.target_ctid AND t.location_key = d.location_key
            """
            updated_rows = await post_stage_fast._apply_ordered_tid_update(
                raw_conn, delta_table, update_sql, delta_rows, label="Cross-role phone reconciliation"
            )
            native._record_phase_timing(
                context,
                "entity-address-unified reconciling cross-role phones",
                time.monotonic() - started,
                updated_rows,
            )
            return int(updated_rows or 0)
