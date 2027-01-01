# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native Rust office-alias resolution over prefiltered PostgreSQL COPY observations."""

from __future__ import annotations

import asyncio
import logging
import tempfile
from pathlib import Path
from typing import Any
from uuid import uuid4

from process import address_corroboration_aliases as office_aliases
from process import address_corroboration_scoring as scoring

logger = logging.getLogger(__name__)


def _stage_observations_branch_sql(
    schema: str,
    stage: str,
    cand_table: str,
    config: office_aliases.AliasSqlConfig,
) -> str:
    npi = "COALESCE(t.npi, t.inferred_npi)"
    second_line = "t.second_line::text" if config.has_stage_second_line else "NULL::text"
    is_telehealth = "COALESCE(t.is_telehealth_only, false)" if config.has_stage_telehealth_only else "false"
    return f"""
        SELECT 's'::text AS source_kind,
               {npi}::bigint AS npi,
               t.address_key::uuid AS address_key,
               t.premise_key::uuid AS premise_key,
               t.first_line::text AS first_line,
               {second_line} AS second_line,
               COALESCE(NULLIF(t.zip5, ''), t.postal_code)::text AS postal_code,
               t.address_precision::text AS address_precision,
               t.type::text AS row_type,
               {is_telehealth}::boolean AS is_telehealth_only
          FROM {schema}.{stage} AS t
          JOIN pg_temp.{cand_table} AS c
            ON c.npi = {npi}
         WHERE t.entity_type = 'npi'
           AND LOWER(COALESCE(t.type, '')) <> 'mail'
    """


def _overlay_observations_branch_sql(
    schema: str,
    cand_table: str,
    config: office_aliases.AliasSqlConfig,
) -> str | None:
    if not config.overlay_table:
        return None
    premise = "f.premise_key::uuid" if config.has_overlay_premise_key else "NULL::uuid"
    second_line = "f.second_line::text" if config.has_overlay_second_line else "NULL::text"
    is_telehealth = "COALESCE(f.is_telehealth_only, false)" if config.has_overlay_telehealth_only else "false"
    return f"""
        SELECT 'f'::text AS source_kind,
               f.npi::bigint AS npi,
               f.address_key::uuid AS address_key,
               {premise} AS premise_key,
               f.first_line::text AS first_line,
               {second_line} AS second_line,
               f.postal_code::text AS postal_code,
               NULL::text AS address_precision,
               NULL::text AS row_type,
               {is_telehealth}::boolean AS is_telehealth_only
          FROM {schema}.{config.overlay_table} AS f
          JOIN pg_temp.{cand_table} AS c
            ON c.npi = f.npi
    """


def _mrf_observations_branch_sql(
    schema: str,
    cand_table: str,
    config: office_aliases.AliasSqlConfig,
) -> str | None:
    if not config.has_mrf_evidence:
        return None
    second_line = "m.second_line::text" if config.has_mrf_second_line else "NULL::text"
    return f"""
        SELECT 'm'::text AS source_kind,
               m.npi::bigint AS npi,
               m.address_key::uuid AS address_key,
               NULL::uuid AS premise_key,
               m.first_line::text AS first_line,
               {second_line} AS second_line,
               m.postal_code::text AS postal_code,
               NULL::text AS address_precision,
               m.type::text AS row_type,
               false::boolean AS is_telehealth_only
          FROM {schema}.mrf_address_evidence AS m
          JOIN pg_temp.{cand_table} AS c
            ON c.npi = m.npi
         WHERE LOWER(COALESCE(m.type, '')) <> 'mail'
    """


def build_observations_temp_table_sql(
    schema: str,
    stage: str,
    cand_table: str,
    obs_table: str,
    config: office_aliases.AliasSqlConfig,
) -> str:
    """Materialize raw regex-free candidate observations for Rust office-alias proof."""
    branches = [_stage_observations_branch_sql(schema, stage, cand_table, config)]
    overlay_sql = _overlay_observations_branch_sql(schema, cand_table, config)
    if overlay_sql is not None:
        branches.append(overlay_sql)
    mrf_sql = _mrf_observations_branch_sql(schema, cand_table, config)
    if mrf_sql is not None:
        branches.append(mrf_sql)
    return f"CREATE TEMP TABLE {obs_table} ON COMMIT DROP AS " + " UNION ALL ".join(branches)


def build_reachable_archive_sql(schema: str, archive_table: str, obs_table: str) -> str:
    """Export only archive rows reachable along merged_into chains from candidate observations."""
    return f"""
    WITH RECURSIVE seeds AS (
        SELECT DISTINCT address_key
          FROM pg_temp.{obs_table}
         WHERE address_key IS NOT NULL
    ),
    reachable(address_key, premise_key, merged_into) AS (
        SELECT a.address_key, a.premise_key, a.merged_into
          FROM seeds AS s
          JOIN {schema}.{archive_table} AS a
            ON a.address_key = s.address_key
        UNION
        SELECT a.address_key, a.premise_key, a.merged_into
          FROM reachable AS r
          JOIN {schema}.{archive_table} AS a
            ON a.address_key = r.merged_into
    )
    SELECT address_key, premise_key, merged_into
      FROM reachable
    """


def _count_non_empty_lines_sync(path: Path) -> int:
    with path.open("rb") as handle:
        return sum(1 for line in handle if line.strip())


async def _invoke_rust_alias_resolver(
    rust_binary: Path,
    observations_path: Path,
    archive_path: Path | None,
    output_path: Path,
) -> int:
    command_args = [
        str(rust_binary),
        "resolve-aliases",
        "--observations",
        str(observations_path),
        "--out",
        str(output_path),
    ]
    if archive_path is not None:
        command_args.extend(("--archive", str(archive_path)))
    proc = await asyncio.create_subprocess_exec(
        *command_args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _stdout_bytes, stderr_bytes = await proc.communicate()
    except BaseException:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        raise
    if proc.returncode != 0:
        err_text = stderr_bytes.decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"Rust office-alias resolver failed (rc={proc.returncode}): {err_text}")
    return await asyncio.to_thread(_count_non_empty_lines_sync, output_path)


async def export_and_resolve_office_aliases_rust(
    worker_conn: Any,
    db_schema: str,
    stage_table: str,
    alias_config: office_aliases.AliasSqlConfig,
    scope: str,
    *,
    rust_binary: Path,
    output_path: Path,
    parallel_workers: int = 4,
) -> int:
    """Prefilter candidate NPIs in SQL and run the regex-free alias proof in Rust."""
    scoring._validate_identifier(db_schema, "db_schema")
    scoring._validate_identifier(stage_table, "stage_table")
    suffix = uuid4().hex[:12]
    cand_table = f"alias_cand_npis_{suffix}"
    obs_table = f"alias_obs_{suffix}"
    clamped_workers = max(4, min(8, int(parallel_workers)))
    await worker_conn.execute("SET LOCAL work_mem = '512MB'")
    await worker_conn.execute("SET LOCAL jit = off")
    await worker_conn.execute(f"SET LOCAL max_parallel_workers_per_gather = {clamped_workers}")
    await worker_conn.execute(
        office_aliases.prefilter_candidate_npis_sql(db_schema, stage_table, alias_config, scope, cand_table)
    )
    cand_count = int(await worker_conn.fetchval(f"SELECT COUNT(*) FROM pg_temp.{cand_table}") or 0)
    if cand_count == 0:
        output_path.write_bytes(b"")
        return 0
    await worker_conn.execute(f"ANALYZE pg_temp.{cand_table}")
    await worker_conn.execute(
        build_observations_temp_table_sql(db_schema, stage_table, cand_table, obs_table, alias_config)
    )
    with tempfile.TemporaryDirectory(prefix="v14-aliases-", dir=output_path.parent) as scratch_dir:
        scratch = Path(scratch_dir)
        obs_path = scratch / "observations.tsv"
        await worker_conn.copy_from_query(
            f"SELECT source_kind, npi, address_key, premise_key, first_line, second_line, "
            f"postal_code, address_precision, row_type, is_telehealth_only FROM pg_temp.{obs_table}",
            output=str(obs_path),
            format="text",
        )
        archive_path: Path | None = None
        if alias_config.archive_table is not None:
            archive_path = scratch / "archive.tsv"
            await worker_conn.copy_from_query(
                build_reachable_archive_sql(db_schema, alias_config.archive_table, obs_table),
                output=str(archive_path),
                format="text",
            )
        return await _invoke_rust_alias_resolver(rust_binary, obs_path, archive_path, output_path)


async def run_prefiltered_alias_export(worker_conn: Any, job: Any) -> tuple[str, int]:
    """Run parallel-safe alias prefilter using Rust proof when available or SQL fallback."""
    plan = job.alias_prefilter
    assert plan is not None
    parallel_workers = max(4, min(8, int(job.parallel_workers)))
    if plan.rust_binary is not None:
        resolved_rows = await export_and_resolve_office_aliases_rust(
            worker_conn,
            plan.db_schema,
            plan.stage_table,
            plan.alias_config,
            plan.scope,
            rust_binary=plan.rust_binary,
            output_path=job.output_path,
            parallel_workers=parallel_workers,
        )
        return job.stream_name, resolved_rows
    suffix = uuid4().hex[:12]
    cand_table = f"alias_cand_npis_{suffix}"
    slice_table = f"alias_stage_slice_{suffix}"
    await worker_conn.execute("SET LOCAL work_mem = '512MB'")
    await worker_conn.execute("SET LOCAL jit = off")
    await worker_conn.execute(f"SET LOCAL max_parallel_workers_per_gather = {parallel_workers}")
    await worker_conn.execute(
        office_aliases.prefilter_candidate_npis_sql(
            plan.db_schema, plan.stage_table, plan.alias_config, plan.scope, cand_table
        )
    )
    cand_count = int(await worker_conn.fetchval(f"SELECT COUNT(*) FROM pg_temp.{cand_table}") or 0)
    if cand_count == 0:
        job.output_path.write_bytes(b"")
        return job.stream_name, 0
    await worker_conn.execute(f"ANALYZE pg_temp.{cand_table}")
    await worker_conn.execute(
        office_aliases.prefilter_stage_slice_sql(
            plan.db_schema, plan.stage_table, plan.alias_config, cand_table, slice_table
        )
    )
    await worker_conn.execute(f"ANALYZE pg_temp.{slice_table}")
    proof_query = office_aliases.select_aliases(
        plan.db_schema,
        plan.stage_table,
        plan.alias_config,
        "",
        stage_relation=f"pg_temp.{slice_table}",
    )
    status = await worker_conn.copy_from_query(proof_query, output=str(job.output_path), format="text")
    return job.stream_name, int(str(status or "").strip().split()[-1])
