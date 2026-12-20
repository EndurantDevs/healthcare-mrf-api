# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""SQL builders for reviewed, offline address aliases."""

from __future__ import annotations

import re

ADDRESS_ALIAS_TABLE = "address_alias_v1"
ADDRESS_ALIAS_STATE_TABLE = "address_alias_state_v1"
ADDRESS_ALIAS_RUN_TABLE = "address_alias_run_v1"
ADDRESS_ALIAS_CANDIDATE_TABLE = "address_alias_candidate_v1"
ADDRESS_ALIAS_ARTIFACT_STATE_TABLE = "address_alias_artifact_state_v1"
ADDRESS_ALIAS_SCHEMA_VERSION = 2
ADDRESS_ALIAS_RULESET_VERSION = 1
NUMERIC_GRID_ALIAS_KIND = "numeric_grid_direction_v1"
NUMERIC_GRID_ALIAS_RULESET_VERSION = 1
EVIDENCE_ADDRESS_MATCH_ALIAS_KIND = "evidence_gated_address_match_v1"
EVIDENCE_ADDRESS_MATCH_RULESET_VERSION = 1
NUMERIC_GRID_ALIAS_MODES = frozenset({"off", "shadow", "apply"})
ADDRESS_ALIAS_ADVISORY_LOCK_KEY = "address_numeric_grid_alias_v1"
EVIDENCE_MATCH_FN_SIGNATURE = (
    "addr_evidence_alias_match_v1(text,text,text,text,text,text,text,text,text,text,text,text,uuid)"
)
ALIAS_SCHEMA_CAPABILITIES_SQL = (
    "SELECT to_regprocedure(:fn_sig) IS NOT NULL AS has_match_fn, "
    "EXISTS (SELECT 1 FROM pg_catalog.pg_attribute WHERE attrelid = to_regclass(:alias_rel) "
    "AND attname = 'alias_kind' AND attnum > 0 AND NOT attisdropped) AS has_alias_kind;"
)
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def numeric_grid_alias_mode(value: str | None) -> str:
    """Validate and normalize one offline alias operation mode."""
    normalized = str(value or "off").strip().lower()
    if normalized not in NUMERIC_GRID_ALIAS_MODES:
        choices = ", ".join(sorted(NUMERIC_GRID_ALIAS_MODES))
        raise ValueError(f"mode must be one of: {choices}")
    return normalized


def alias_ruleset(alias_kind: str | None) -> int:
    """Return the supported ruleset for one closed alias policy."""
    normalized = str(alias_kind or "").strip()
    version_by_kind = {
        NUMERIC_GRID_ALIAS_KIND: NUMERIC_GRID_ALIAS_RULESET_VERSION,
        EVIDENCE_ADDRESS_MATCH_ALIAS_KIND: EVIDENCE_ADDRESS_MATCH_RULESET_VERSION,
    }
    try:
        return version_by_kind[normalized]
    except KeyError:
        raise ValueError(f"unsupported alias_kind: {normalized or '<empty>'}") from None


def _quote_ident(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"Invalid SQL identifier: {value!r}")
    return f'"{value}"'


def _relation(schema: str, table: str) -> str:
    return f"{_quote_ident(schema)}.{_quote_ident(table)}"


def active_alias_generation_sql(*, schema: str) -> str:
    """Read and validate the singleton alias generation."""
    state = _relation(schema, ADDRESS_ALIAS_STATE_TABLE)
    return f"""
        SELECT schema_version, active_ruleset_version, generation
        FROM {state}
        WHERE singleton = true;
    """


def alias_advisory_xact_lock_sql() -> str:
    """Serialize alias activation with derived-artifact cutovers."""
    return f"SELECT pg_advisory_xact_lock(hashtext('{ADDRESS_ALIAS_ADVISORY_LOCK_KEY}'));"


def numeric_grid_source_count_sql(*, schema: str, archive: str) -> str:
    """Count structurally incomplete grid sources in one optional pilot scope."""
    qschema = _quote_ident(schema)
    return f"""
        SELECT count(*)::bigint
        FROM {archive} AS source
        CROSS JOIN LATERAL (
            SELECT {qschema}.addr_numeric_grid_parts_v1(
                source.first_line,
                source.second_line
            ) AS parts
        ) AS parsed
        WHERE source.address_key IS NOT NULL
          AND source.identity_key IS NOT NULL
          AND COALESCE(source.precision, split_part(source.identity_key, '|', 8)) = 'street'
          AND source.merged_into IS NULL
          AND parsed.parts IS NOT NULL
          AND (
                (parsed.parts[2] = '' AND parsed.parts[4] <> '')
             OR (parsed.parts[2] <> '' AND parsed.parts[4] = '')
          )
          AND (
                CAST(:scope_state_code AS varchar) IS NULL
                OR source.state_code = CAST(:scope_state_code AS varchar)
          )
          AND (
                CAST(:scope_zip_prefix AS varchar) IS NULL
                OR source.zip5 LIKE CAST(:scope_zip_prefix AS varchar) || '%'
          );
    """


_NUMERIC_GRID_CANDIDATE_INSERT_TEMPLATE = """
        WITH parsed_archive AS MATERIALIZED (
            SELECT
                archived.address_key,
                archived.identity_key,
                COALESCE(archived.unit_norm, '') AS unit_norm,
                archived.state_code,
                archived.zip5,
                COALESCE(archived.country_code, 'US') AS country_code,
                COALESCE(archived.strict_source_bits, 0) AS strict_source_bits,
                bit_count(
                    (COALESCE(archived.strict_source_bits, 0)::bigint)::bit(64)
                )::smallint AS strict_source_count,
                {qschema}.addr_numeric_grid_parts_v1(
                    archived.first_line,
                    archived.second_line
                ) AS parts
            FROM {archive} AS archived
            WHERE archived.address_key IS NOT NULL
              AND archived.identity_key IS NOT NULL
              AND COALESCE(
                    archived.precision,
                    split_part(archived.identity_key, '|', 8)
                  ) = 'street'
              AND archived.merged_into IS NULL
        ), sources AS MATERIALIZED (
            SELECT parsed.*
            FROM parsed_archive AS parsed
            WHERE parsed.parts IS NOT NULL
              AND (
                    (parsed.parts[2] = '' AND parsed.parts[4] <> '')
                 OR (parsed.parts[2] <> '' AND parsed.parts[4] = '')
              )
              AND (
                    CAST(:scope_state_code AS varchar) IS NULL
                    OR parsed.state_code = CAST(:scope_state_code AS varchar)
              )
              AND (
                    CAST(:scope_zip_prefix AS varchar) IS NULL
                    OR parsed.zip5 LIKE CAST(:scope_zip_prefix AS varchar) || '%'
              )
              AND (
                    NOT EXISTS (
                        SELECT 1
                        FROM {aliases} AS active
                        WHERE active.source_address_key = parsed.address_key
                          AND active.revoked_at IS NULL
                    )
                    OR EXISTS (
                        SELECT 1
                        FROM {aliases} AS retried
                        WHERE retried.source_address_key = parsed.address_key
                          AND retried.shadow_run_id = CAST(:retry_shadow_run_id AS uuid)
                          AND retried.revoked_at IS NULL
                    )
              )
              AND NOT EXISTS (
                    SELECT 1
                    FROM {aliases} AS upstream
                    WHERE upstream.target_address_key = parsed.address_key
                      AND upstream.revoked_at IS NULL
              )
        ), targets AS MATERIALIZED (
            SELECT parsed.*
            FROM parsed_archive AS parsed
            WHERE parsed.parts IS NOT NULL
              AND parsed.parts[2] <> ''
              AND parsed.parts[4] <> ''
              AND NOT EXISTS (
                    SELECT 1
                    FROM {aliases} AS downstream
                    WHERE downstream.source_address_key = parsed.address_key
                      AND downstream.revoked_at IS NULL
              )
        ), structural_candidates AS MATERIALIZED (
            SELECT
                source.address_key AS source_address_key,
                source.identity_key AS source_identity_key,
                target.address_key AS target_address_key,
                target.identity_key AS target_identity_key,
                target.strict_source_bits AS target_strict_source_bits,
                target.strict_source_count AS target_strict_source_count
            FROM sources AS source
            JOIN targets AS target
              ON target.parts[1] = source.parts[1]
             AND target.parts[3] = source.parts[3]
             AND target.unit_norm = source.unit_norm
             AND target.state_code = source.state_code
             AND target.zip5 = source.zip5
             AND target.country_code = source.country_code
             AND target.address_key <> source.address_key
             AND (
                    (
                        source.parts[2] = ''
                        AND target.parts[2] <> ''
                        AND target.parts[4] = source.parts[4]
                    )
                 OR (
                        source.parts[4] = ''
                        AND target.parts[4] <> ''
                        AND target.parts[2] = source.parts[2]
                    )
             )
        ), target_counts AS MATERIALIZED (
            SELECT
                source_address_key,
                count(DISTINCT target_address_key)::integer AS candidate_count
            FROM structural_candidates
            GROUP BY source_address_key
        ), classified AS (
            SELECT
                candidate.*,
                counts.candidate_count,
                CASE
                    WHEN counts.candidate_count <> 1 THEN 'ambiguous'
                    WHEN candidate.target_strict_source_count < 2
                        THEN 'insufficient_provenance'
                    ELSE 'eligible'
                END::varchar AS decision
            FROM structural_candidates AS candidate
            JOIN target_counts AS counts USING (source_address_key)
        ), inserted AS (
            INSERT INTO {candidates} (
                run_id,
                source_address_key,
                source_identity_key,
                target_address_key,
                target_identity_key,
                candidate_count,
                target_strict_source_bits,
                target_strict_source_count,
                decision,
                review_status
            )
            SELECT
                CAST(:run_id AS uuid),
                source_address_key,
                source_identity_key,
                target_address_key,
                target_identity_key,
                candidate_count,
                target_strict_source_bits,
                target_strict_source_count,
                decision,
                CASE WHEN decision = 'eligible' THEN 'pending'
                     ELSE 'not_applicable' END
            FROM classified
            RETURNING 1
        )
        SELECT count(*)::bigint FROM inserted;
    """


def numeric_grid_candidate_insert_sql(
    *,
    schema: str,
    archive: str,
) -> str:
    """Persist all strict structural candidates for one repeatable-read shadow run."""
    return _NUMERIC_GRID_CANDIDATE_INSERT_TEMPLATE.format(
        qschema=_quote_ident(schema),
        archive=archive,
        aliases=_relation(schema, ADDRESS_ALIAS_TABLE),
        candidates=_relation(schema, ADDRESS_ALIAS_CANDIDATE_TABLE),
    )


def evidence_alias_revalidation_sql(
    *,
    schema: str,
    alias_name: str,
    source_alias: str,
    target_alias: str,
    has_evidence_alias_match: bool = True,
) -> str:
    """Return a SQL predicate revalidating staged raw source text against an approved evidence target."""
    if not has_evidence_alias_match:
        return f"({alias_name}.alias_kind IS DISTINCT FROM '{EVIDENCE_ADDRESS_MATCH_ALIAS_KIND}')"
    qschema = _quote_ident(schema)
    return (
        f"({alias_name}.alias_kind IS DISTINCT FROM '{EVIDENCE_ADDRESS_MATCH_ALIAS_KIND}' "
        f"OR EXISTS ("
        f"SELECT 1 FROM {qschema}.addr_evidence_alias_match_v1("
        f"{source_alias}.first_line, {source_alias}.second_line, {source_alias}.city_name, "
        f"{source_alias}.state_name, {source_alias}.postal_code, COALESCE({source_alias}.country_code, 'US'), "
        f"{target_alias}.first_line, {target_alias}.second_line, {target_alias}.city_name, "
        f"{target_alias}.state_name, {target_alias}.postal_code, COALESCE({target_alias}.country_code, 'US'), "
        f"{target_alias}.address_key"
        f")))"
    )


OVERLAY_ALIAS_VIOLATION_SQL = """
    WITH distinct_stage AS MATERIALIZED (
        SELECT DISTINCT
            stage_row.address_key AS source_address_key,
            stage_row.first_line,
            stage_row.second_line,
            stage_row.city_name,
            COALESCE(NULLIF(stage_row.state_name, ''), stage_row.state_code) AS norm_state,
            stage_row.postal_code,
            COALESCE(NULLIF(stage_row.country_code, ''), 'US') AS norm_country,
            active.target_address_key,
            active.source_identity_key,
            active.target_identity_key AS recorded_target_identity_key
          FROM {stage_ref} AS stage_row
          JOIN {aliases} AS active
            ON active.source_address_key = stage_row.address_key
           AND active.revoked_at IS NULL
    ), matching AS MATERIALIZED (
        SELECT
            staged.source_address_key,
            staged.target_address_key,
            staged.source_identity_key,
            staged.recorded_target_identity_key,
            {quoted_schema}.addr_identity_key_v1(
                staged.first_line,
                staged.second_line,
                staged.city_name,
                staged.norm_state,
                staged.postal_code,
                staged.norm_country
            ) AS staged_source_identity_key,
            target.identity_key AS current_target_identity_key,
            target.address_key AS current_target_address_key
          FROM distinct_stage AS staged
          LEFT JOIN {archive} AS target
            ON target.address_key = staged.target_address_key
           AND target.merged_into IS NULL
    ), violations AS (
        SELECT
            CASE
                WHEN source_identity_key IS DISTINCT FROM staged_source_identity_key
                    THEN 'source_identity_mismatch'
                WHEN current_target_address_key IS NULL
                    THEN 'missing_or_merged_target'
                WHEN recorded_target_identity_key IS DISTINCT FROM current_target_identity_key
                    THEN 'target_identity_mismatch'
                ELSE NULL
            END AS violation_kind,
            source_address_key,
            target_address_key
          FROM matching
        UNION ALL
        SELECT
            'multi_hop_alias',
            matching.source_address_key,
            matching.target_address_key
          FROM matching
          JOIN {aliases} AS downstream
            ON downstream.source_address_key = matching.target_address_key
           AND downstream.revoked_at IS NULL
    )
    SELECT *
      FROM violations
     WHERE violation_kind IS NOT NULL
     ORDER BY violation_kind, source_address_key
     LIMIT 1;
"""


def _evidence_reval_case_sql(*, schema: str, alias_name: str, source_alias: str, target_alias: str) -> str:
    qschema = _quote_ident(schema)
    return (
        f"CASE WHEN {alias_name}.alias_kind IS DISTINCT FROM '{EVIDENCE_ADDRESS_MATCH_ALIAS_KIND}' "
        f"THEN TRUE ELSE EXISTS (SELECT 1 FROM {qschema}.addr_evidence_alias_match_v1("
        f"{source_alias}.first_line, {source_alias}.second_line, {source_alias}.city_name, "
        f"{source_alias}.state_name, {source_alias}.postal_code, COALESCE({source_alias}.country_code, 'US'), "
        f"{target_alias}.first_line, {target_alias}.second_line, {target_alias}.city_name, "
        f"{target_alias}.state_name, {target_alias}.postal_code, COALESCE({target_alias}.country_code, 'US'), "
        f"{target_alias}.address_key)) END"
    )


_OVERLAY_ALIAS_REWRITE_NO_MATCH_TEMPLATE = """
            WITH active_targets AS MATERIALIZED (
                SELECT
                    active.source_address_key,
                    target.address_key,
                    target.premise_key,
                    target.lat,
                    target.long
                  FROM {aliases} AS active
                  JOIN {archive} AS target
                    ON target.address_key = active.target_address_key
                   AND target.merged_into IS NULL
                 WHERE active.revoked_at IS NULL
                   AND active.alias_kind <> '{evidence_kind}'
            )
            UPDATE {stage_ref} AS stage_row
               SET {assignments}
              FROM active_targets AS target
             WHERE target.source_address_key = stage_row.address_key;
            """

_OVERLAY_ALIAS_REWRITE_EVIDENCE_TEMPLATE = """
            WITH distinct_stage AS MATERIALIZED (
                SELECT
                    stage_row.address_key AS source_address_key,
                    stage_row.first_line,
                    stage_row.second_line,
                    stage_row.city_name,
                    stage_row.state_name,
                    stage_row.postal_code,
                    COALESCE(stage_row.country_code, 'US') AS country_code,
                    active.target_address_key,
                    active.alias_kind,
                    array_agg(stage_row.tableoid) AS row_tableoids,
                    array_agg(stage_row.ctid) AS row_tids
                  FROM {stage_ref} AS stage_row
                  JOIN {aliases} AS active
                    ON active.source_address_key = stage_row.address_key
                   AND active.revoked_at IS NULL
                 GROUP BY
                    stage_row.address_key,
                    stage_row.first_line,
                    stage_row.second_line,
                    stage_row.city_name,
                    stage_row.state_name,
                    stage_row.postal_code,
                    COALESCE(stage_row.country_code, 'US'),
                    active.target_address_key,
                    active.alias_kind
            ), validated_matches AS MATERIALIZED (
                SELECT
                    staged.source_address_key,
                    staged.row_tableoids,
                    staged.row_tids,
                    target.address_key,
                    target.premise_key,
                    target.lat,
                    target.long
                  FROM distinct_stage AS staged
                  JOIN {archive} AS target
                    ON target.address_key = staged.target_address_key
                   AND target.merged_into IS NULL
                 WHERE {reval}
            ), target_rows AS (
                SELECT
                    expanded.target_tableoid,
                    expanded.target_tid,
                    expanded.source_address_key,
                    expanded.address_key,
                    expanded.premise_key,
                    expanded.lat,
                    expanded.long
                  FROM (
                      SELECT
                          unnest(validated.row_tableoids) AS target_tableoid,
                          unnest(validated.row_tids) AS target_tid,
                          validated.source_address_key,
                          validated.address_key,
                          validated.premise_key,
                          validated.lat,
                          validated.long
                        FROM validated_matches AS validated
                  ) AS expanded
                 ORDER BY expanded.target_tableoid, expanded.target_tid
            )
            UPDATE {stage_ref} AS stage_row
               SET {assignments}
              FROM target_rows AS target
             WHERE stage_row.tableoid = target.target_tableoid
               AND stage_row.ctid = target.target_tid
               AND stage_row.address_key = target.source_address_key;
            """

_RESIDUAL_ALIAS_EVIDENCE_TEMPLATE = """
                WITH distinct_staged AS MATERIALIZED (
                    SELECT
                        staged.address_key AS source_address_key,
                        staged.first_line,
                        staged.second_line,
                        staged.city_name,
                        staged.state_name,
                        staged.postal_code,
                        COALESCE(staged.country_code, 'US') AS country_code,
                        active.target_address_key,
                        active.alias_kind,
                        count(*)::bigint AS row_count
                      FROM {stage_relation} AS staged
                      JOIN {aliases} AS active
                        ON active.source_address_key = staged.address_key
                       AND active.revoked_at IS NULL
                     GROUP BY
                        staged.address_key,
                        staged.first_line,
                        staged.second_line,
                        staged.city_name,
                        staged.state_name,
                        staged.postal_code,
                        COALESCE(staged.country_code, 'US'),
                        active.target_address_key,
                        active.alias_kind
                )
                SELECT COALESCE(SUM(staged.row_count), 0)::bigint
                  FROM distinct_staged AS staged
                  LEFT JOIN {archive_relation} AS target
                    ON target.address_key = staged.target_address_key
                   AND target.merged_into IS NULL
                 WHERE CASE
                           WHEN target.address_key IS NULL THEN TRUE
                           ELSE {reval}
                       END;
                """


def overlay_alias_rewrite_sql(
    *,
    schema: str,
    stage_ref: str,
    aliases: str,
    archive: str,
    assignments: str,
    has_evidence_match_fn: bool = True,
) -> str:
    """Build the provider-directory overlay UPDATE rewriting revalidated active aliases."""
    if not has_evidence_match_fn:
        return _OVERLAY_ALIAS_REWRITE_NO_MATCH_TEMPLATE.format(
            aliases=aliases,
            archive=archive,
            evidence_kind=EVIDENCE_ADDRESS_MATCH_ALIAS_KIND,
            stage_ref=stage_ref,
            assignments=assignments,
        )
    reval = _evidence_reval_case_sql(
        schema=schema,
        alias_name="staged",
        source_alias="staged",
        target_alias="target",
    )
    return _OVERLAY_ALIAS_REWRITE_EVIDENCE_TEMPLATE.format(
        aliases=aliases,
        stage_ref=stage_ref,
        archive=archive,
        reval=reval,
        assignments=assignments,
    )


def residual_alias_source_count_sql(
    *,
    schema: str,
    stage_relation: str,
    archive_relation: str,
    alias_relation: str | None = None,
    has_evidence_match_fn: bool = True,
    has_alias_kind: bool = False,
) -> str:
    """Count staged rows still carrying active alias source keys whose raw spellings revalidate."""
    aliases = alias_relation or _relation(schema, ADDRESS_ALIAS_TABLE)
    if not has_evidence_match_fn:
        kind_guard = (
            f"\n                 AND active.alias_kind <> '{EVIDENCE_ADDRESS_MATCH_ALIAS_KIND}'"
            if has_alias_kind
            else ""
        )
        return f"""
                SELECT count(*)
                FROM {stage_relation} AS staged
                JOIN {aliases} AS active
                  ON active.source_address_key = staged.address_key
                 AND active.revoked_at IS NULL{kind_guard};
                """
    reval = _evidence_reval_case_sql(
        schema=schema,
        alias_name="staged",
        source_alias="staged",
        target_alias="target",
    )
    return _RESIDUAL_ALIAS_EVIDENCE_TEMPLATE.format(
        aliases=aliases,
        stage_relation=stage_relation,
        archive_relation=archive_relation,
        reval=reval,
    )


async def has_evidence_alias_match_function(read_scalar_fn, db_obj, schema: str) -> bool:
    """Return True only when addr_evidence_alias_match_v1 exists in ``schema``."""
    sig = f"{schema}.addr_evidence_alias_match_v1({','.join(['text'] * 12 + ['uuid'])})"
    value = await read_scalar_fn(db_obj, "SELECT to_regprocedure(:signature);", signature=sig)
    return isinstance(value, str) and bool(value)


def raw_base_address_version_sql(
    schema: str,
    prefix: str,
    *,
    is_address_canon_available: bool,
) -> str:
    """Stamp ``base_address_version`` only when V9 canonical identity provenance is verified."""
    if not is_address_canon_available:
        return "NULL::varchar"
    return f"('{prefix}' || (SELECT generation::text FROM {schema}.{ADDRESS_ALIAS_STATE_TABLE} WHERE singleton = true))"


def unified_archive_alias_join_sql(
    *,
    schema: str,
    archive_table: str,
    computed_address_key: str,
    source_identity_key: str,
    should_trust_source_key: bool,
    is_address_canon_available: bool,
    has_evidence_alias_match: bool | None = None,
) -> str:
    """Build the lateral archive enrichment join with V9 identity and evidence-alias raw revalidation."""
    candidate_values = (
        f"(r.address_key, 0), ({computed_address_key}, 1)"
        if should_trust_source_key
        else f"({computed_address_key}, 0), (r.address_key, 1)"
    )
    allow_evidence_match = (
        is_address_canon_available if has_evidence_alias_match is None else bool(has_evidence_alias_match)
    )
    revalidation_sql = (
        f"AND {evidence_alias_revalidation_sql(schema=schema, alias_name='active_alias', source_alias='r', target_alias='alias_target')}"
        if allow_evidence_match
        else f"AND active_alias.alias_kind <> '{EVIDENCE_ADDRESS_MATCH_ALIAS_KIND}'"
    )
    unaliased_identity_guard = (
        f"AND {source_identity_key} IS NOT NULL AND archive_row.identity_key = {source_identity_key}"
    )
    return f"""
          LEFT JOIN LATERAL (
              SELECT archive_row.*,
                     (
                         (active_alias.source_address_key IS NOT NULL AND alias_target.address_key IS NOT NULL)
                         OR (
                             {computed_address_key} IS NOT NULL
                             AND {computed_address_key} IS DISTINCT FROM archive_row.address_key
                         )
                     ) AS address_is_aliased
                FROM (VALUES {candidate_values}) AS candidate(address_key, priority)
                LEFT JOIN {schema}.{ADDRESS_ALIAS_TABLE} AS active_alias
                  ON active_alias.source_address_key = candidate.address_key
                 AND active_alias.revoked_at IS NULL
                LEFT JOIN {schema}.{archive_table} AS alias_target
                  ON alias_target.address_key = active_alias.target_address_key
                 AND alias_target.merged_into IS NULL
                 AND active_alias.source_identity_key = {source_identity_key}
                 AND active_alias.target_identity_key = alias_target.identity_key
                 {revalidation_sql}
                JOIN {schema}.{archive_table} AS archive_row
                  ON archive_row.address_key = COALESCE(
                        alias_target.address_key,
                        candidate.address_key
                     )
                 AND archive_row.merged_into IS NULL
                 AND (alias_target.address_key IS NOT NULL OR (TRUE {unaliased_identity_guard}))
               WHERE candidate.address_key IS NOT NULL
            ORDER BY candidate.priority
               LIMIT 1
          ) a ON TRUE"""


def existing_address_aliases_sql(
    *,
    schema: str,
    keyed_table: str,
    archive: str,
    has_evidence_match_fn: bool = True,
) -> str:
    """Materialize every supported active alias matching strict staged keys."""
    aliases = _relation(schema, ADDRESS_ALIAS_TABLE)
    revalidated_expr = (
        f"(target.address_key IS NULL OR "
        f"{evidence_alias_revalidation_sql(schema=schema, alias_name='active', source_alias='keyed', target_alias='target')})"
        if has_evidence_match_fn
        else f"(active.alias_kind <> '{EVIDENCE_ADDRESS_MATCH_ALIAS_KIND}')"
    )
    return f"""
        CREATE TEMP TABLE address_existing_aliases ON COMMIT DROP AS
        SELECT
            keyed.rn,
            keyed.computed_address_key AS source_address_key,
            keyed.identity_key AS staged_source_identity_key,
            active.source_identity_key,
            target.address_key AS target_address_key,
            active.target_identity_key AS recorded_target_identity_key,
            target.identity_key AS target_identity_key,
            target.premise_key AS target_premise_key,
            target.line1_norm AS target_line1_norm,
            COALESCE(target.unit_norm, '') AS target_unit_norm,
            target.city_norm AS target_city_norm,
            target.state_code AS target_state_code,
            target.zip5 AS target_zip5,
            target.zip4 AS target_zip4,
            COALESCE(target.country_code, 'US') AS target_country_code,
            target.first_line AS target_first_line,
            target.second_line AS target_second_line,
            target.city_name AS target_city_name,
            target.state_name AS target_state_name,
            target.postal_code AS target_postal_code,
            {revalidated_expr} AS is_raw_revalidated
        FROM {keyed_table} AS keyed
        JOIN {aliases} AS active
          ON active.source_address_key = keyed.computed_address_key
         AND active.revoked_at IS NULL
        LEFT JOIN {archive} AS target
          ON target.address_key = active.target_address_key
         AND target.merged_into IS NULL;
    """


def existing_address_alias_violation_sql(*, schema: str) -> str:
    """Reject identity drift, missing targets, and multi-hop active aliases."""
    aliases = _relation(schema, ADDRESS_ALIAS_TABLE)
    return f"""
        WITH violations AS (
            SELECT
                CASE
                    WHEN existing.source_identity_key IS DISTINCT FROM
                         existing.staged_source_identity_key
                        THEN 'source_identity_mismatch'
                    WHEN existing.target_address_key IS NULL
                        THEN 'missing_or_merged_target'
                    WHEN existing.recorded_target_identity_key IS DISTINCT FROM
                         existing.target_identity_key
                        THEN 'target_identity_mismatch'
                    ELSE NULL
                END::text AS violation_kind,
                existing.source_address_key,
                existing.target_address_key
            FROM address_existing_aliases AS existing
            UNION ALL
            SELECT
                'multi_hop_alias'::text,
                existing.source_address_key,
                existing.target_address_key
            FROM address_existing_aliases AS existing
            JOIN {aliases} AS downstream
              ON downstream.source_address_key = existing.target_address_key
             AND downstream.revoked_at IS NULL
        )
        SELECT *
        FROM violations
        WHERE violation_kind IS NOT NULL
        ORDER BY violation_kind, source_address_key
        LIMIT 1;
    """


def update_existing_alias_keyed_rows_sql(*, keyed_table: str) -> str:
    """Change only effective keyed fields while retaining the strict computed key."""
    return f"""
        UPDATE {keyed_table} AS keyed
           SET address_key = aliases.target_address_key,
               identity_key = aliases.target_identity_key,
               premise_key = aliases.target_premise_key,
               line1_norm = aliases.target_line1_norm,
               unit_norm = aliases.target_unit_norm,
               city_norm = aliases.target_city_norm,
               state_code = aliases.target_state_code,
               zip5 = aliases.target_zip5,
               zip4 = aliases.target_zip4,
               country_code = aliases.target_country_code,
               first_line = aliases.target_first_line,
               second_line = aliases.target_second_line,
               city_name = aliases.target_city_name,
               state_name = aliases.target_state_name,
               postal_code = aliases.target_postal_code
          FROM address_existing_aliases AS aliases
         WHERE keyed.rn = aliases.rn
           AND aliases.is_raw_revalidated;
    """


def active_alias_conflict_sql(*, schema: str) -> str:
    """Find an active mapping that differs from an approved candidate."""
    aliases = _relation(schema, ADDRESS_ALIAS_TABLE)
    candidates = _relation(schema, ADDRESS_ALIAS_CANDIDATE_TABLE)
    return f"""
        SELECT
            candidate.source_address_key,
            active.target_address_key AS active_target_address_key,
            candidate.target_address_key AS candidate_target_address_key
        FROM {candidates} AS candidate
        JOIN {aliases} AS active
          ON active.source_address_key = candidate.source_address_key
         AND active.revoked_at IS NULL
        WHERE candidate.run_id = CAST(:apply_run_id AS uuid)
          AND candidate.decision = 'eligible'
          AND active.target_address_key <> candidate.target_address_key
        ORDER BY candidate.source_address_key
        LIMIT 1;
    """


def revoked_shadow_alias_sql(*, schema: str) -> str:
    """Find history that prevents a reviewed shadow from being resurrected."""
    aliases = _relation(schema, ADDRESS_ALIAS_TABLE)
    return f"""
        SELECT source_address_key, target_address_key
        FROM {aliases}
        WHERE shadow_run_id = CAST(:shadow_run_id AS uuid)
          AND revoked_at IS NOT NULL
        ORDER BY source_address_key
        LIMIT 1;
    """


def promote_reviewed_aliases_sql(*, schema: str) -> str:
    """Insert newly approved aliases and advance generation once if it changed."""
    aliases = _relation(schema, ADDRESS_ALIAS_TABLE)
    candidates = _relation(schema, ADDRESS_ALIAS_CANDIDATE_TABLE)
    return f"""
        WITH promoted AS (
            INSERT INTO {aliases} (
                source_address_key,
                source_identity_key,
                target_address_key,
                target_identity_key,
                alias_kind,
                ruleset_version,
                target_strict_source_bits,
                target_strict_source_count,
                candidate_count,
                shadow_run_id,
                apply_run_id,
                reviewed_candidate_digest
            )
            SELECT
                candidate.source_address_key,
                candidate.source_identity_key,
                candidate.target_address_key,
                candidate.target_identity_key,
                CAST(:alias_kind AS varchar),
                CAST(:ruleset_version AS smallint),
                candidate.target_strict_source_bits,
                candidate.target_strict_source_count,
                candidate.candidate_count,
                CAST(:shadow_run_id AS uuid),
                CAST(:apply_run_id AS uuid),
                CAST(:candidate_digest AS varchar)
            FROM {candidates} AS candidate
            JOIN {candidates} AS reviewed
              ON reviewed.run_id = CAST(:shadow_run_id AS uuid)
             AND reviewed.source_address_key = candidate.source_address_key
             AND reviewed.target_address_key = candidate.target_address_key
             AND reviewed.source_identity_key = candidate.source_identity_key
             AND reviewed.target_identity_key = candidate.target_identity_key
             AND reviewed.match_rule IS NOT DISTINCT FROM candidate.match_rule
             AND reviewed.match_classification IS NOT DISTINCT FROM
                 candidate.match_classification
             AND reviewed.evidence_npi IS NOT DISTINCT FROM candidate.evidence_npi
             AND reviewed.evidence_npi_count IS NOT DISTINCT FROM
                 candidate.evidence_npi_count
             AND reviewed.review_status = 'approved'
            WHERE candidate.run_id = CAST(:apply_run_id AS uuid)
              AND candidate.decision = 'eligible'
              AND NOT EXISTS (
                    SELECT 1
                    FROM {aliases} AS active
                    WHERE active.source_address_key = candidate.source_address_key
                      AND active.target_address_key = candidate.target_address_key
                      AND active.revoked_at IS NULL
            )
            RETURNING 1
        )
        SELECT count(*)::integer AS promoted_count FROM promoted;
    """
