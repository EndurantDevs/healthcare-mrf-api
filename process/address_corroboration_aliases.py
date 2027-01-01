# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Find spelling splits anchored by two non-mail stage rows for one exact office."""

from dataclasses import dataclass

from process import address_corroboration_v9 as v9
from process.address_corroboration_building_key import BUILDING_KEY_HOUSE_PATTERN, building_key_sql


@dataclass(frozen=True)
class AliasSqlConfig:
    """Physical sources available to this scoring candidate."""

    overlay_table: str | None = None
    has_overlay_premise_key: bool = True
    has_mrf_evidence: bool = False
    archive_table: str | None = None
    affected_group_table: str | None = None
    has_stage_second_line: bool = False
    has_overlay_second_line: bool = False
    has_mrf_second_line: bool = False
    has_stage_telehealth_only: bool = False
    has_overlay_telehealth_only: bool = False


def _spelling_keys(source: str) -> str:
    """Normalize each distinct spelling once, keeping the original office and premise."""
    joins: list[str] = []
    key = building_key_sql("first_line", "postal_code", second_line_expr="second_line", lateral_joins=joins)
    return f"SELECT npi, address_key, premise_key, {key} AS legacy_key FROM {source} " + " ".join(joins)


def _stage_candidates(
    schema: str,
    stage: str,
    scope: str,
    config: AliasSqlConfig,
    *,
    stage_relation: str | None = None,
) -> str:
    npi = "COALESCE(t.npi, t.inferred_npi)"
    second_line = "t.second_line::text" if config.has_stage_second_line else "NULL::text"
    not_mailbox = v9.payer_not_mailbox_sql(schema, "t.first_line", second_line)
    not_telehealth = " AND NOT COALESCE(t.is_telehealth_only, false)" if config.has_stage_telehealth_only else ""
    eligible = f"""t.entity_type = 'npi' AND {npi} IS NOT NULL AND t.address_key IS NOT NULL
              AND t.address_precision = 'street' AND LOWER(COALESCE(t.type, '')) <> 'mail'
              AND {not_mailbox}{not_telehealth}"""
    source_relation = stage_relation or f"{schema}.{stage}"
    return f"""
    variant_offices AS MATERIALIZED (
        SELECT {npi} AS npi, t.address_key,
               ARRAY_AGG(ROW(t.premise_key, t.first_line::text, {second_line},
                             COALESCE(NULLIF(t.zip5, ''), t.postal_code)::text)) AS spellings
        FROM {source_relation} AS t {scope}
        WHERE {eligible}
        GROUP BY {npi}, t.address_key
        HAVING MIN(COALESCE(t.first_line, '') || E'\\x1f' || COALESCE({second_line}, '') COLLATE "C")
            <> MAX(COALESCE(t.first_line, '') || E'\\x1f' || COALESCE({second_line}, '') COLLATE "C")
    ),
    stage_spellings AS MATERIALIZED (
        SELECT DISTINCT v.npi, v.address_key, s.premise_key, s.first_line, s.second_line, s.postal_code
        FROM variant_offices AS v
        CROSS JOIN LATERAL unnest(v.spellings) AS s(premise_key uuid, first_line text, second_line text, postal_code text)
    ),
    stage_keys AS MATERIALIZED (
        {_spelling_keys("stage_spellings")}
    ),
    offices AS MATERIALIZED (
        SELECT npi, address_key, MIN(premise_key::text)::uuid AS premise_key,
               ARRAY_AGG(DISTINCT legacy_key COLLATE "C" ORDER BY legacy_key COLLATE "C") AS members
        FROM stage_keys GROUP BY npi, address_key
        HAVING COUNT(DISTINCT legacy_key) > 1 AND COUNT(DISTINCT premise_key) <= 1
           AND BOOL_AND(COALESCE(legacy_key ~ '{BUILDING_KEY_HOUSE_PATTERN}', false))
           AND MIN(split_part(legacy_key, '|', 1)) = MAX(split_part(legacy_key, '|', 1))
           AND MIN(split_part(legacy_key, '|', 3)) = MAX(split_part(legacy_key, '|', 3))
    )"""


def _clinician_inputs(
    schema: str,
    stage: str,
    scope: str,
    config: AliasSqlConfig,
    *,
    stage_relation: str | None = None,
) -> str:
    # Group stage witnesses before the per-clinician proof so an unindexed candidate is scanned once.
    # IS TRUE keeps membership as a hashed subquery even when the planner estimates only one office.
    second_line = "t.second_line::text" if config.has_stage_second_line else "NULL::text"
    not_mailbox = v9.payer_not_mailbox_sql(schema, "t.first_line", second_line)
    not_telehealth = " AND NOT COALESCE(t.is_telehealth_only, false)" if config.has_stage_telehealth_only else ""
    source_relation = stage_relation or f"{schema}.{stage}"
    return f"""
    grouped_offices AS MATERIALIZED (
        SELECT npi, ARRAY_AGG(ROW(address_key, premise_key, members)) AS offices
        FROM offices GROUP BY npi
    ),
    stage_spelling_groups AS (
        SELECT COALESCE(t.npi, t.inferred_npi) AS npi,
               ARRAY_AGG(ROW(t.address_key, t.premise_key, t.first_line::text, {second_line},
                             COALESCE(NULLIF(t.zip5, ''), t.postal_code)::text)) AS spellings
        FROM {source_relation} AS t {scope}
        WHERE t.entity_type = 'npi' AND LOWER(COALESCE(t.type, '')) <> 'mail'
          AND {not_mailbox}{not_telehealth}
          AND (COALESCE(t.npi, t.inferred_npi) IN (SELECT npi FROM grouped_offices)) IS TRUE
        GROUP BY COALESCE(t.npi, t.inferred_npi) ORDER BY 1
    )"""


def _observation_rows(schema: str, config: AliasSqlConfig) -> str:
    # All non-mailbox observations can expose a conflicting office, including a stale source.
    rows = [
        """SELECT batch.npi, s.address_key, s.premise_key, s.first_line, s.second_line, s.postal_code
           FROM unnest(batch.spellings) AS s(address_key uuid, premise_key uuid, first_line text, second_line text, postal_code text)"""
    ]
    if config.overlay_table:
        premise = "f.premise_key" if config.has_overlay_premise_key else "NULL::uuid"
        ov_l2 = "f.second_line::text" if config.has_overlay_second_line else "NULL::text"
        ov_not_mailbox = v9.payer_not_mailbox_sql(schema, "f.first_line", ov_l2)
        ov_not_telehealth = (
            " AND NOT COALESCE(f.is_telehealth_only, false)" if config.has_overlay_telehealth_only else ""
        )
        rows.append(f"""
            SELECT n.npi, f.address_key, {premise}, f.first_line, {ov_l2}, f.postal_code
            FROM clinicians AS n JOIN {schema}.{config.overlay_table} AS f ON f.npi = n.npi
            WHERE {ov_not_mailbox}{ov_not_telehealth}""")
    if config.has_mrf_evidence:
        mrf_l2 = "m.second_line::text" if config.has_mrf_second_line else "NULL::text"
        mrf_not_mailbox = v9.payer_not_mailbox_sql(schema, "m.first_line", mrf_l2)
        rows.append(f"""
            SELECT n.npi, m.address_key, NULL::uuid, m.first_line, {mrf_l2}, m.postal_code
            FROM clinicians AS n JOIN {schema}.mrf_address_evidence AS m ON m.npi = n.npi
            WHERE LOWER(COALESCE(m.type,'')) <> 'mail' AND {mrf_not_mailbox}""")
    return " UNION ALL ".join(rows)


def _terminal_ctes(schema: str, archive_table: str | None) -> str:
    if archive_table is None:
        return "identities AS (SELECT address_key, address_key AS terminal_key, NULL::uuid AS premise_key FROM needed)"
    archive = f"{schema}.{archive_table}"
    # A cycle exhausts the UNION and a dangling redirect ends the join. Neither has a terminal key.
    return f"""
    archive_path(source_key, address_key, premise_key, merged_into) AS (
        SELECT n.address_key, a.address_key, a.premise_key, a.merged_into FROM needed AS n
        JOIN {archive} AS a ON a.address_key = n.address_key
        UNION
        SELECT p.source_key, a.address_key, a.premise_key, a.merged_into FROM archive_path AS p
        JOIN {archive} AS a ON a.address_key = p.merged_into
    ),
    identities AS MATERIALIZED (
        SELECT n.address_key, CASE WHEN COUNT(p.source_key) = 0 THEN n.address_key
                   ELSE MIN(p.address_key::text) FILTER (WHERE p.merged_into IS NULL)::uuid END AS terminal_key,
               MIN(p.premise_key::text) FILTER (WHERE p.merged_into IS NULL)::uuid AS premise_key
        FROM needed AS n LEFT JOIN archive_path AS p ON p.source_key = n.address_key GROUP BY n.address_key
    )"""


def _clinician_proof(schema: str, config: AliasSqlConfig) -> str:
    observations = _observation_rows(schema, config)
    identities = _terminal_ctes(schema, config.archive_table)
    return f"""
    WITH RECURSIVE claims AS MATERIALIZED (
        SELECT batch.npi, o.address_key, o.premise_key, o.members[1] COLLATE "C" AS building_key,
               unnest(o.members) COLLATE "C" AS legacy_key
        FROM unnest(batch.offices) AS o(address_key uuid, premise_key uuid, members varchar[])
    ),
    clinicians AS MATERIALIZED (SELECT batch.npi),
    spellings AS MATERIALIZED (
        SELECT DISTINCT npi, address_key, premise_key, first_line, second_line, postal_code FROM ({observations}) AS sources
    ),
    observations AS MATERIALIZED (
        {_spelling_keys("spellings")}
    ),
    matches AS MATERIALIZED (
        SELECT c.npi, c.address_key AS candidate_key, c.premise_key AS candidate_premise,
               o.address_key, o.premise_key
        FROM claims AS c JOIN observations AS o USING (npi, legacy_key)
    ),
    needed AS (SELECT candidate_key AS address_key FROM matches UNION SELECT address_key FROM matches WHERE address_key IS NOT NULL),
    {identities},
    accepted AS (
        SELECT m.npi, m.candidate_key
        FROM matches AS m
        JOIN identities AS target ON target.address_key = m.candidate_key
        LEFT JOIN identities AS source ON source.address_key = m.address_key
        GROUP BY m.npi, m.candidate_key
        HAVING BOOL_AND(COALESCE(
                source.terminal_key = target.terminal_key
                AND COALESCE(target.premise_key, m.candidate_premise) IS NOT NULL
                AND (m.candidate_premise IS NULL OR target.premise_key IS NULL OR m.candidate_premise = target.premise_key)
                AND (m.premise_key IS NULL OR m.premise_key = COALESCE(target.premise_key, m.candidate_premise)),
                false))
    ),
    contested AS (
        SELECT npi, legacy_key FROM claims GROUP BY npi, legacy_key HAVING COUNT(*) > 1
    )
    SELECT c.npi, c.legacy_key, c.building_key FROM claims AS c
    JOIN accepted AS a ON a.npi = c.npi AND a.candidate_key = c.address_key
    WHERE c.legacy_key <> c.building_key AND NOT EXISTS (
        SELECT 1 FROM claims AS sibling JOIN contested USING (npi, legacy_key)
        WHERE sibling.npi = c.npi AND sibling.address_key = c.address_key
    )
    """


def prefilter_candidate_npis_sql(
    schema: str,
    stage: str,
    config: AliasSqlConfig,
    scope: str,
    target_table: str,
) -> str:
    """Build a parallel-safe superset of clinician NPIs with multi-spelling offices."""
    npi = "COALESCE(t.npi, t.inferred_npi)"
    second_line = "t.second_line::text" if config.has_stage_second_line else "NULL::text"
    not_telehealth = " AND NOT COALESCE(t.is_telehealth_only, false)" if config.has_stage_telehealth_only else ""
    spelling_expr = f"COALESCE(t.first_line, '') || E'\\x1f' || COALESCE({second_line}, '') COLLATE \"C\""
    return f"""
    CREATE TEMP TABLE {target_table} ON COMMIT DROP AS
    SELECT DISTINCT npi
      FROM (
          SELECT {npi} AS npi, t.address_key
            FROM {schema}.{stage} AS t {scope}
           WHERE t.entity_type = 'npi'
             AND {npi} IS NOT NULL
             AND t.address_key IS NOT NULL
             AND t.address_precision = 'street'
             AND LOWER(COALESCE(t.type, '')) <> 'mail'{not_telehealth}
           GROUP BY {npi}, t.address_key
          HAVING MIN({spelling_expr}) <> MAX({spelling_expr})
      ) AS multi_spelling_offices
    """


def prefilter_stage_slice_sql(
    schema: str,
    stage: str,
    config: AliasSqlConfig,
    candidates_table: str,
    target_table: str,
) -> str:
    """Materialize only stage rows for candidate NPIs so recursive proof scans a tiny slice."""
    npi = "COALESCE(t.npi, t.inferred_npi)"
    extra_cols = ""
    if config.has_stage_second_line:
        extra_cols += ", t.second_line"
    if config.has_stage_telehealth_only:
        extra_cols += ", t.is_telehealth_only"
    return f"""
    CREATE TEMP TABLE {target_table} ON COMMIT DROP AS
    SELECT t.entity_type, t.npi, t.inferred_npi, t.address_key, t.premise_key,
           t.address_precision, t.type, t.first_line, t.zip5, t.postal_code{extra_cols}
      FROM {schema}.{stage} AS t
      JOIN pg_temp.{candidates_table} AS c
        ON c.npi = {npi}
     WHERE t.entity_type = 'npi'
       AND LOWER(COALESCE(t.type, '')) <> 'mail'
    """


def select_aliases(
    schema: str,
    stage: str,
    config: AliasSqlConfig,
    scope: str,
    *,
    stage_relation: str | None = None,
) -> str:
    """Compare every witness and conflicting claim for one clinician at a time."""
    candidates = _stage_candidates(schema, stage, scope, config, stage_relation=stage_relation)
    inputs = _clinician_inputs(schema, stage, scope, config, stage_relation=stage_relation)
    return f"""
    WITH {candidates}, {inputs}
    SELECT resolved.npi, resolved.legacy_key, resolved.building_key
    FROM (
        SELECT g.npi, g.offices, s.spellings FROM grouped_offices AS g JOIN stage_spelling_groups AS s USING (npi)
    ) AS batch
    CROSS JOIN LATERAL ({_clinician_proof(schema, config)}) AS resolved
    """
