# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Set-based preservation of unchanged NPPES address ``date_added`` timestamps."""

from __future__ import annotations

from dataclasses import dataclass

from db.models import db


@dataclass(frozen=True)
class PriorAddressDatePreserveOptions:
    """Schema capability flags for preserving unchanged NPPES address ``date_added`` values."""

    has_prior_address_key: bool = True
    has_staged_address_key: bool = True
    has_addr_canon_function: bool = False
    extra_prior_table: str | None = None
    has_extra_prior_address_key: bool = True
    has_raw_fields: bool = True
    has_extra_raw_fields: bool = True
    has_file_seq: bool = False
    has_extra_file_seq: bool = False
    has_country_code: bool = False
    has_extra_country_code: bool = False
    has_staged_country_code: bool = False
    canon_schema: str | None = None


@dataclass(frozen=True)
class _PriorTableSpec:
    table_name: str
    default_seq: int
    has_address_key: bool
    has_raw_fields: bool
    has_file_seq: bool
    has_country_code: bool


def _prior_table_specs(prior_table: str, options: PriorAddressDatePreserveOptions) -> tuple[_PriorTableSpec, ...]:
    primary = _PriorTableSpec(
        table_name=prior_table,
        default_seq=0,
        has_address_key=options.has_prior_address_key,
        has_raw_fields=options.has_raw_fields,
        has_file_seq=options.has_file_seq,
        has_country_code=options.has_country_code,
    )
    if not options.extra_prior_table:
        return (primary,)
    secondary = _PriorTableSpec(
        table_name=options.extra_prior_table,
        default_seq=1,
        has_address_key=options.has_extra_prior_address_key,
        has_raw_fields=options.has_extra_raw_fields,
        has_file_seq=options.has_extra_file_seq,
        has_country_code=options.has_extra_country_code,
    )
    return (primary, secondary)


def _prior_sources_cte_sql(db_schema: str, specs: tuple[_PriorTableSpec, ...]) -> str:
    """Build a single-pass UNION ALL CTE across live and intermediate historical address tables."""
    arms: list[str] = []
    for spec in specs:
        ak_expr = "address_key" if spec.has_address_key else "NULL::uuid"
        seq_expr = (
            f"COALESCE(file_seq, {spec.default_seq})::integer" if spec.has_file_seq else f"{spec.default_seq}::integer"
        )
        country_expr = "COALESCE(NULLIF(country_code, ''), 'US')" if spec.has_country_code else "'US'::text"
        if spec.has_raw_fields:
            raw_cols = (
                "first_line AS raw_l1, second_line AS raw_l2, city_name AS raw_city, "
                f"state_name AS raw_state, postal_code AS raw_zip, {country_expr} AS raw_country, "
                "UPPER(BTRIM(COALESCE(first_line, ''))) AS norm_l1, "
                "UPPER(BTRIM(COALESCE(second_line, ''))) AS norm_l2, "
                "UPPER(BTRIM(COALESCE(city_name, ''))) AS norm_city, "
                "UPPER(BTRIM(COALESCE(state_name, ''))) AS norm_state, "
                "UPPER(BTRIM(COALESCE(postal_code, ''))) AS norm_zip, "
                "true AS has_raw_fields"
            )
        else:
            raw_cols = (
                "''::text AS raw_l1, ''::text AS raw_l2, ''::text AS raw_city, "
                "''::text AS raw_state, ''::text AS raw_zip, 'US'::text AS raw_country, "
                "''::text AS norm_l1, ''::text AS norm_l2, ''::text AS norm_city, "
                "''::text AS norm_state, ''::text AS norm_zip, false AS has_raw_fields"
            )
        arms.append(
            f"SELECT npi, type, checksum, {ak_expr} AS address_key, {seq_expr} AS file_seq, {raw_cols}, date_added "
            f"FROM {db_schema}.{spec.table_name}"
        )
    return "prior_sources AS (\n        " + "\n        UNION ALL\n        ".join(arms) + "\n    )"


def _date_preserve_value_sql(prior_col: str = "p.prior_date_added") -> str:
    """Keep continuous unknown-origin NULLs from receiving a false new-date recency boost.

    Absence gaps (``checksum IS NULL`` markers) are excluded by ``match_gaps`` before this
    expression runs, so returning addresses keep their incoming ``staged.date_added``.
    """
    return (
        f"CASE WHEN {prior_col} IS NULL THEN NULL "
        f"WHEN s.date_added IS NULL THEN {prior_col} "
        f"ELSE LEAST(s.date_added, {prior_col}) END"
    )


def _exact_raw_match_sql(staged_alias: str, prior_alias: str) -> str:
    return (
        f"({prior_alias}.has_raw_fields AND "
        f"UPPER(BTRIM(COALESCE({staged_alias}.first_line, ''))) = {prior_alias}.norm_l1 "
        f"AND UPPER(BTRIM(COALESCE({staged_alias}.second_line, ''))) = {prior_alias}.norm_l2 "
        f"AND UPPER(BTRIM(COALESCE({staged_alias}.city_name, ''))) = {prior_alias}.norm_city "
        f"AND UPPER(BTRIM(COALESCE({staged_alias}.state_name, ''))) = {prior_alias}.norm_state "
        f"AND UPPER(BTRIM(COALESCE({staged_alias}.postal_code, ''))) = {prior_alias}.norm_zip)"
    )


def _gap_filtered_update_sql(
    db_schema: str,
    staged_table: str,
    matches_cte_name: str,
) -> str:
    preserved_expr = _date_preserve_value_sql("p.prior_date_added")
    return f"""
    match_seqs AS (
        SELECT staged_ctid, npi, type, file_seq
          FROM {matches_cte_name}
         GROUP BY staged_ctid, npi, type, file_seq
    ),
    match_gaps AS (
        SELECT
            ms.staged_ctid,
            MAX(ps.file_seq) AS last_gap_seq
          FROM (SELECT DISTINCT staged_ctid, npi, type FROM match_seqs) AS ms
          JOIN prior_seqs AS ps
            ON ps.npi = ms.npi
           AND ps.type = ms.type
          LEFT JOIN match_seqs AS hit
            ON hit.staged_ctid = ms.staged_ctid
           AND hit.file_seq = ps.file_seq
         WHERE hit.staged_ctid IS NULL
         GROUP BY ms.staged_ctid
    ),
    prior_resolved AS (
        SELECT
            m.staged_ctid,
            CASE WHEN bool_or(m.date_added IS NULL) THEN NULL ELSE MIN(m.date_added) END AS prior_date_added
          FROM {matches_cte_name} AS m
          LEFT JOIN match_gaps AS g
            ON g.staged_ctid = m.staged_ctid
         WHERE m.file_seq > COALESCE(g.last_gap_seq, -1)
         GROUP BY m.staged_ctid
    )
    UPDATE {db_schema}.{staged_table} AS s
       SET date_added = {preserved_expr}
      FROM prior_resolved AS p
     WHERE s.ctid = p.staged_ctid
       AND s.date_added IS DISTINCT FROM ({preserved_expr});
    """


def _preserve_exact_dates_sql(db_schema: str, staged_table: str, prior_cte: str) -> str:
    raw_match = _exact_raw_match_sql("s", "p")
    tail_sql = _gap_filtered_update_sql(db_schema, staged_table, "exact_matches")
    return f"""
    WITH {prior_cte},
    prior_seqs AS (
        SELECT npi, type, file_seq
          FROM prior_sources
         GROUP BY npi, type, file_seq
    ),
    exact_matches AS (
        SELECT
            s.ctid AS staged_ctid,
            s.npi,
            s.type,
            p.file_seq,
            p.date_added
          FROM {db_schema}.{staged_table} AS s
          JOIN prior_sources AS p
            ON p.npi = s.npi
           AND p.type = s.type
           AND p.checksum IS NOT NULL
           AND p.checksum = s.checksum
           AND {raw_match}
    ),{tail_sql}"""


def _canon_fn_matches_cte_sql(
    db_schema: str,
    staged_table: str,
    options: PriorAddressDatePreserveOptions,
) -> str:
    canon_schema = options.canon_schema or db_schema
    staged_country = "COALESCE(NULLIF(s.country_code, ''), 'US')" if options.has_staged_country_code else "'US'::text"
    return f"""
    staged_candidates AS (
        SELECT
            s.ctid AS staged_ctid, s.npi, s.type,
            {canon_schema}.addr_identity_key_v1(
                s.first_line, s.second_line, s.city_name, s.state_name, s.postal_code, {staged_country}
            ) AS canon_id
          FROM {db_schema}.{staged_table} AS s
          JOIN prior_seq_counts AS psc ON psc.npi = s.npi AND psc.type = s.type
          LEFT JOIN exact_hit_counts AS eh ON eh.staged_ctid = s.ctid
         WHERE COALESCE(eh.hit_cnt, 0) < psc.seq_cnt
    ),
    staged_street AS (
        SELECT staged_ctid, npi, type, canon_id
          FROM staged_candidates
         WHERE canon_id LIKE '%|street'
    ),
    prior_canon_eval AS (
        SELECT
            p.npi, p.type, p.file_seq, p.date_added,
            {canon_schema}.addr_identity_key_v1(
                p.raw_l1, p.raw_l2, p.raw_city, p.raw_state, p.raw_zip, p.raw_country
            ) AS canon_id
          FROM prior_sources AS p
          JOIN (SELECT DISTINCT npi, type FROM staged_street) AS keys ON keys.npi = p.npi AND keys.type = p.type
         WHERE p.checksum IS NOT NULL
           AND p.has_raw_fields
    ),
    canon_matches AS (
        SELECT s.staged_ctid, s.npi, s.type, p.file_seq, p.date_added
          FROM staged_street AS s
          JOIN prior_canon_eval AS p
            ON p.npi = s.npi AND p.type = s.type
           AND p.canon_id = s.canon_id
    )"""


def _preserve_canon_dates_sql(
    db_schema: str,
    staged_table: str,
    prior_cte: str,
    *,
    options: PriorAddressDatePreserveOptions,
) -> str:
    raw_match = _exact_raw_match_sql("s", "p")
    matches_cte = _canon_fn_matches_cte_sql(db_schema, staged_table, options)
    tail_sql = _gap_filtered_update_sql(db_schema, staged_table, "canon_matches")
    return f"""
    WITH {prior_cte},
    prior_seqs AS (
        SELECT npi, type, file_seq
          FROM prior_sources
         GROUP BY npi, type, file_seq
    ),
    prior_seq_counts AS (
        SELECT npi, type, COUNT(*) AS seq_cnt
          FROM prior_seqs
         GROUP BY npi, type
    ),
    exact_hit_counts AS (
        SELECT s.ctid AS staged_ctid, COUNT(DISTINCT p.file_seq) AS hit_cnt
          FROM {db_schema}.{staged_table} AS s
          JOIN prior_sources AS p
            ON p.npi = s.npi
           AND p.type = s.type
           AND p.checksum IS NOT NULL
           AND p.checksum = s.checksum
           AND {raw_match}
         GROUP BY s.ctid
    ),{matches_cte},{tail_sql}"""


def snapshot_prior_npi_addresses_sql(
    db_schema: str,
    snapshot_table: str,
    staged_addr_table: str,
    *,
    addr_types: tuple[str, ...],
    staged_npi_data_table: str | None = None,
) -> tuple[str, str | None]:
    """Build snapshot SQL for replaced staged addresses plus blank-type absence markers."""
    types_sql = ", ".join(f"'{addr_type}'" for addr_type in addr_types)
    existing_sql = (
        f"INSERT INTO {db_schema}.{snapshot_table} "
        "(npi, type, checksum, address_key, first_line, second_line, "
        "city_name, state_name, postal_code, country_code, file_seq, date_added) "
        "SELECT npi, type, checksum, address_key, first_line, second_line, "
        "city_name, state_name, postal_code, country_code, :file_seq, date_added "
        f"FROM {db_schema}.{staged_addr_table} "
        f"WHERE npi = ANY(:npis) AND type IN ({types_sql})"
    )
    if not staged_npi_data_table:
        return existing_sql, None
    values_sql = ", ".join(f"('{addr_type}'::varchar(32))" for addr_type in addr_types)
    absence_sql = (
        f"INSERT INTO {db_schema}.{snapshot_table} "
        "(npi, type, checksum, address_key, first_line, second_line, "
        "city_name, state_name, postal_code, country_code, file_seq, date_added) "
        "SELECT d.npi, t.type, NULL::bigint, NULL::uuid, NULL::text, NULL::text, "
        "NULL::text, NULL::text, NULL::text, NULL::text, :file_seq, NULL::date "
        f"FROM {db_schema}.{staged_npi_data_table} AS d "
        f"CROSS JOIN (VALUES {values_sql}) AS t(type) "
        "WHERE d.npi = ANY(:npis) "
        f"AND NOT EXISTS (SELECT 1 FROM {db_schema}.{staged_addr_table} AS a "
        "WHERE a.npi = d.npi AND a.type = t.type)"
    )
    return existing_sql, absence_sql


def preserve_unchanged_npi_address_dates_sql(
    db_schema: str,
    staged_table: str,
    prior_table: str,
    *,
    options: PriorAddressDatePreserveOptions | None = None,
) -> tuple[str, str | None]:
    """Build unified two-step SQL preserving prior NPPES ``date_added`` across historical inputs."""
    opts = options or PriorAddressDatePreserveOptions()
    prior_cte = _prior_sources_cte_sql(db_schema, _prior_table_specs(prior_table, opts))
    exact_sql = _preserve_exact_dates_sql(db_schema, staged_table, prior_cte)
    has_any_raw = opts.has_raw_fields or (bool(opts.extra_prior_table) and opts.has_extra_raw_fields)
    if not (opts.has_addr_canon_function and has_any_raw):
        return exact_sql, None
    canon_sql = _preserve_canon_dates_sql(db_schema, staged_table, prior_cte, options=opts)
    return exact_sql, canon_sql


async def _ensure_prior_snapshot_indexes(db_schema: str, snapshot_table: str) -> None:
    await db.status(
        f"CREATE INDEX IF NOT EXISTS {snapshot_table}_idx_exact "
        f"ON {db_schema}.{snapshot_table} (npi, type, checksum) WHERE checksum IS NOT NULL;"
    )
    await db.status(
        f"CREATE INDEX IF NOT EXISTS {snapshot_table}_idx_seq ON {db_schema}.{snapshot_table} (npi, type, file_seq);"
    )


async def _has_v9_addr_canon_functions(db_schema: str) -> bool:
    """Verify V9 canonical functions are installed and enforce Room/PMB/compound unit semantics."""
    has_identity_fn = bool(
        await db.scalar(
            "SELECT to_regprocedure(:sig) IS NOT NULL;",
            sig=f'"{db_schema}".addr_identity_key_v1(text,text,text,text,text,text)',
        )
    )
    has_unit_fn = bool(
        await db.scalar(
            "SELECT to_regprocedure(:sig) IS NOT NULL;",
            sig=f'"{db_schema}".addr_unit_norm_v1(text,text)',
        )
    )
    if not (has_identity_fn and has_unit_fn):
        return False
    return bool(
        await db.scalar(
            f"SELECT COALESCE({db_schema}.addr_unit_norm_v1('100 Main St', 'Room 405') = 'rm405', false) "
            f"AND COALESCE({db_schema}.addr_unit_norm_v1('100 Main St', 'PMB 18') = 'pmb18', false) "
            f"AND COALESCE({db_schema}.addr_unit_norm_v1('100 Main St', 'Building A, Suite 200') = 'bldga~ste200', false) "
            f"AND {db_schema}.addr_identity_key_v1('100 Main St', 'Room 405', 'Austin', 'TX', '78701', 'US') "
            f"IS DISTINCT FROM {db_schema}.addr_identity_key_v1('100 Main St', '', 'Austin', 'TX', '78701', 'US');"
        )
    )


async def _probe_table_caps(table_name: str | None, has_table_column_fn) -> tuple[bool, bool, bool, bool]:
    if not table_name:
        return False, False, False, False
    return (
        await has_table_column_fn(table_name, "address_key"),
        await has_table_column_fn(table_name, "first_line"),
        await has_table_column_fn(table_name, "file_seq"),
        await has_table_column_fn(table_name, "country_code"),
    )


async def _preserve_staged_npi_address_dates(
    db_schema: str,
    staged_table: str,
    prior_table: str,
    *,
    has_table_fn,
    has_table_column_fn,
    extra_prior_table: str | None = None,
) -> None:
    """Carry forward unchanged address first-seen dates across live and multifile sources."""
    live_ready = await has_table_fn(prior_table) and bool(
        await db.scalar(f"SELECT EXISTS (SELECT 1 FROM {db_schema}.{prior_table} LIMIT 1);")
    )
    extra_ready = bool(
        extra_prior_table
        and await has_table_fn(extra_prior_table)
        and await db.scalar(f"SELECT EXISTS (SELECT 1 FROM {db_schema}.{extra_prior_table} LIMIT 1);")
    )
    if not live_ready and not extra_ready:
        return
    if extra_ready and extra_prior_table:
        await _ensure_prior_snapshot_indexes(db_schema, extra_prior_table)
    primary_table = prior_table if live_ready else str(extra_prior_table)
    secondary_table = extra_prior_table if (live_ready and extra_ready) else None
    p_ak, p_raw, p_seq, p_cc = await _probe_table_caps(primary_table, has_table_column_fn)
    s_ak, s_raw, s_seq, s_cc = await _probe_table_caps(secondary_table, has_table_column_fn)
    has_staged_ak = await has_table_column_fn(staged_table, "address_key")
    has_staged_cc = await has_table_column_fn(staged_table, "country_code")
    has_canon_fn = await _has_v9_addr_canon_functions(db_schema)
    exact_sql, canon_sql = preserve_unchanged_npi_address_dates_sql(
        db_schema,
        staged_table,
        primary_table,
        options=PriorAddressDatePreserveOptions(
            has_prior_address_key=p_ak,
            has_staged_address_key=has_staged_ak,
            has_addr_canon_function=has_canon_fn,
            extra_prior_table=secondary_table,
            has_extra_prior_address_key=s_ak,
            has_raw_fields=p_raw,
            has_extra_raw_fields=s_raw,
            has_file_seq=p_seq,
            has_extra_file_seq=s_seq,
            has_country_code=p_cc,
            has_extra_country_code=s_cc,
            has_staged_country_code=has_staged_cc,
        ),
    )
    await db.status(exact_sql)
    if canon_sql is not None:
        await db.status(canon_sql)
