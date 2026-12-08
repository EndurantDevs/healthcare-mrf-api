# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native COPY + Rust streaming orchestrator for V5 address corroboration scoring."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import tempfile
import uuid
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from db.connection import db
from process import address_corroboration_scoring as scoring

logger = logging.getLogger(__name__)

_SCORE_COLUMNS = (
    "location_key",
    "building_key",
    "distinct_payer_count",
    "distinct_fhir_payer_count",
    "distinct_mrf_only_payer_count",
    "fhir_payer_credit",
    "mrf_only_payer_credit",
    "is_hospital_facility",
    "min_payer_npi_location_count",
    "global_logit",
    "confidence_score",
    "confidence_tier",
)
_CREDIT_COLUMNS = ("npi", "building_key", "parent_key", "channel", "pos_logit")


@dataclass(frozen=True)
class RustScorerCommandConfig:
    """CLI inputs, outputs, and tuning options for ``address_corroboration_score``."""

    stage_path: Path
    work_dir: Path
    scores_out: Path
    fhir_path: Path | None = None
    fhir_sources_path: Path | None = None
    mrf_path: Path | None = None
    issuer_parents_path: Path | None = None
    hospitals_path: Path | None = None
    credits_out: Path | None = None
    stats_out: Path | None = None
    recent_cutoff: str | None = None
    shards: int = 64
    sample_mod: int = 100
    clone_min_pairs: int = 50
    em_iters: int = 4
    threads: int = 8


@dataclass(frozen=True)
class RustCorroborationConfig:
    """Schema availability and runtime knobs for Rust V5 corroboration execution."""

    has_overlay: bool
    has_source: bool
    has_dataset: bool
    has_eligible_column: bool
    has_overlay_premise: bool
    has_mrf_evidence: bool
    has_mrf_year: bool
    has_registry: bool
    has_hospital: bool
    has_credit_table: bool
    has_source_stats_table: bool
    overlay_table: str
    affected_group_table: str | None = None
    is_unlogged: bool = True
    shards: int = 64
    threads: int | None = None


@dataclass(frozen=True)
class _RustWorkPaths:
    stage_path: Path
    fhir_path: Path | None
    fhir_sources_path: Path | None
    mrf_path: Path | None
    issuer_parents_path: Path | None
    hospitals_path: Path | None
    scores_out: Path
    credits_out: Path | None
    stats_out: Path
    work_dir: Path


def _recent_cutoff_iso(reference: date | None = None) -> str:
    ref = reference or date.today()
    # 24-month lookback matching RECENT_PRIMARY_LOOKBACK_MONTHS.
    return (ref - timedelta(days=730)).isoformat()


def build_rust_scorer_command(binary: Path, config: RustScorerCommandConfig) -> list[str]:
    """Construct exact CLI arguments for ``address_corroboration_score``."""
    command_args = [
        str(binary),
        "--stage",
        str(config.stage_path),
        "--work-dir",
        str(config.work_dir),
        "--scores-out",
        str(config.scores_out),
        "--recent-cutoff",
        config.recent_cutoff or _recent_cutoff_iso(),
        "--shards",
        str(max(1, int(config.shards))),
        "--sample-mod",
        str(max(1, int(config.sample_mod))),
        "--clone-min-pairs",
        str(max(1, int(config.clone_min_pairs))),
        "--em-iters",
        str(max(1, int(config.em_iters))),
        "--threads",
        str(max(1, int(config.threads))),
    ]
    optional_flags = (
        ("--fhir", config.fhir_path),
        ("--fhir-sources", config.fhir_sources_path),
        ("--mrf", config.mrf_path),
        ("--issuer-parents", config.issuer_parents_path),
        ("--hospitals", config.hospitals_path),
        ("--credits-out", config.credits_out),
        ("--stats-out", config.stats_out),
    )
    for flag, path in optional_flags:
        if path is not None:
            command_args.extend((flag, str(path)))
    return command_args


async def _copy_query_to_file(raw_conn: Any, query: str, output_path: Path) -> None:
    await raw_conn.copy_from_query(query, output=str(output_path), format="text")


async def _copy_file_to_table(
    raw_conn: Any,
    db_schema: str,
    table_name: str,
    columns: tuple[str, ...],
    source_path: Path,
) -> None:
    if not source_path.is_file() or source_path.stat().st_size == 0:
        return
    await raw_conn.copy_to_table(
        table_name,
        schema_name=db_schema,
        columns=columns,
        source=str(source_path),
        format="text",
    )


async def _swap_credit_table(
    raw_conn: Any,
    db_schema: str,
    candidate_table: str,
    *,
    attempts: int = 15,
) -> None:
    """Atomically swap candidate credit table into ``npi_building_payer_credit`` under bounded lock."""
    old_table = f"{candidate_table[:55]}_prev"
    for attempt in range(attempts):
        try:
            async with raw_conn.transaction():
                await raw_conn.execute("SET LOCAL lock_timeout = '500ms'")
                await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{old_table}"')
                await raw_conn.execute(
                    f'ALTER TABLE IF EXISTS "{db_schema}"."npi_building_payer_credit" RENAME TO "{old_table}"'
                )
                await raw_conn.execute(
                    f'ALTER TABLE "{db_schema}"."{candidate_table}" RENAME TO "npi_building_payer_credit"'
                )
            break
        except Exception:
            if attempt + 1 >= attempts:
                raise
            await asyncio.sleep(min(0.5, 0.05 * (attempt + 1)))
    try:
        await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{old_table}"')
    except Exception:
        logger.warning("Failed to drop previous credit table %s.%s after swap", db_schema, old_table, exc_info=True)


async def _upsert_source_stats(raw_conn: Any, db_schema: str, stats_path: Path) -> dict[str, Any]:
    report_by_field = json.loads(stats_path.read_text(encoding="utf-8"))
    source_entries = report_by_field.get("sources") or []
    if not source_entries:
        return report_by_field
    stat_tuples = [
        (
            str(entry["channel"])[:1],
            str(entry["parent_key"])[:128],
            int(entry.get("n_npis") or 0),
            float(entry.get("avg_locs_per_npi") or 2.0),
            float(entry["p"]),
            float(entry["q"]),
            float(entry["llr_pos"]),
            float(entry["llr_neg"]),
        )
        for entry in source_entries
    ]
    async with raw_conn.transaction():
        await raw_conn.executemany(
            f"""
            INSERT INTO "{db_schema}"."address_corroboration_source_stats" (
                channel, parent_key, n_npis, avg_locs_per_npi,
                sensitivity_p, false_positive_q, llr_pos, llr_neg, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
            ON CONFLICT (channel, parent_key) DO UPDATE SET
                n_npis = EXCLUDED.n_npis,
                avg_locs_per_npi = EXCLUDED.avg_locs_per_npi,
                sensitivity_p = EXCLUDED.sensitivity_p,
                false_positive_q = EXCLUDED.false_positive_q,
                llr_pos = EXCLUDED.llr_pos,
                llr_neg = EXCLUDED.llr_neg,
                updated_at = now()
            """,
            stat_tuples,
        )
    return report_by_field


def _build_work_paths(temp_dir: Path, config: RustCorroborationConfig) -> _RustWorkPaths:
    return _RustWorkPaths(
        stage_path=temp_dir / "stage.tsv",
        fhir_path=(temp_dir / "fhir.tsv") if config.has_overlay else None,
        fhir_sources_path=(temp_dir / "fhir_sources.tsv") if (config.has_overlay and config.has_source) else None,
        mrf_path=(temp_dir / "mrf.tsv") if config.has_mrf_evidence else None,
        issuer_parents_path=(
            (temp_dir / "issuer_parents.tsv") if (config.has_mrf_evidence and config.has_registry) else None
        ),
        hospitals_path=(temp_dir / "hospitals.tsv") if config.has_hospital else None,
        scores_out=temp_dir / "scores.tsv",
        credits_out=(temp_dir / "credits.tsv") if config.has_credit_table else None,
        stats_out=temp_dir / "stats.json",
        work_dir=temp_dir / "shards",
    )


async def _export_corroboration_inputs(
    raw_conn: Any,
    db_schema: str,
    stage_table: str,
    config: RustCorroborationConfig,
    paths: _RustWorkPaths,
) -> None:
    export_specs: list[tuple[Path | None, str]] = [
        (
            paths.stage_path,
            scoring.copy_stage_export_sql(db_schema, stage_table, affected_group_table=config.affected_group_table),
        ),
        (
            paths.fhir_sources_path,
            scoring.copy_fhir_sources_export_sql(
                db_schema,
                has_dataset_table=config.has_dataset,
                has_eligible_column=config.has_eligible_column,
            ),
        ),
        (
            paths.fhir_path,
            scoring.copy_fhir_overlay_export_sql(
                db_schema,
                has_dataset_table=config.has_dataset,
                has_overlay_premise_key=config.has_overlay_premise,
                affected_group_table=config.affected_group_table,
                overlay_table=config.overlay_table,
            ),
        ),
        (paths.issuer_parents_path, scoring.copy_issuer_parents_export_sql(db_schema)),
        (
            paths.mrf_path,
            scoring.copy_mrf_evidence_export_sql(
                db_schema,
                has_year_column=config.has_mrf_year,
                affected_group_table=config.affected_group_table,
            ),
        ),
        (
            paths.hospitals_path,
            f"SELECT address_line_1, zip_code FROM {db_schema}.provider_enrollment_hospital "
            "WHERE NULLIF(BTRIM(COALESCE(address_line_1, '')), '') IS NOT NULL",
        ),
    ]
    for output_path, query in export_specs:
        if output_path is not None:
            await _copy_query_to_file(raw_conn, query, output_path)


async def _execute_rust_scorer(command_args: list[str]) -> None:
    proc = await asyncio.create_subprocess_exec(
        *command_args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _stdout, stderr_bytes = await proc.communicate()
    except BaseException:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        raise
    stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()
    if proc.returncode != 0:
        raise RuntimeError(f"Rust V5 corroboration scorer failed (rc={proc.returncode}): {stderr_text}")
    if stderr_text:
        logger.info("Rust V5 corroboration scorer: %s", stderr_text.splitlines()[-1])


async def _apply_scores_to_stage(
    raw_conn: Any,
    db_schema: str,
    stage_table: str,
    scores_out: Path,
    *,
    is_unlogged: bool,
) -> None:
    load_table = scoring.score_load_table_name(stage_table)
    await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{load_table}"')
    await raw_conn.execute(scoring.prepare_score_load_table_sql(db_schema, load_table, unlogged=is_unlogged))
    try:
        await _copy_file_to_table(raw_conn, db_schema, load_table, _SCORE_COLUMNS, scores_out)
        await raw_conn.execute(f'ANALYZE "{db_schema}"."{load_table}"')
        await raw_conn.execute(scoring.apply_score_load_table_sql(db_schema, stage_table, load_table))
    finally:
        await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{load_table}"')


async def _replace_partial_credits(
    raw_conn: Any,
    db_schema: str,
    affected_group_table: str,
    credits_out: Path,
) -> None:
    async with raw_conn.transaction():
        await raw_conn.execute(
            f"""
            DELETE FROM "{db_schema}"."npi_building_payer_credit" AS c
             USING "{db_schema}"."{affected_group_table}" AS aff
             WHERE aff.entity_npi IS NOT NULL
               AND c.npi = aff.entity_npi
            """
        )
        await _copy_file_to_table(raw_conn, db_schema, "npi_building_payer_credit", _CREDIT_COLUMNS, credits_out)


async def _swap_full_credits(
    raw_conn: Any,
    db_schema: str,
    stage_table: str,
    credits_out: Path,
) -> None:
    suffix = uuid.uuid4().hex[:10]
    credit_cand = f"{stage_table[:40]}_{suffix}_pcred"
    await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{credit_cand}"')
    await raw_conn.execute(
        f"""
        CREATE UNLOGGED TABLE "{db_schema}"."{credit_cand}" (
            npi bigint NOT NULL,
            building_key varchar(128) NOT NULL,
            parent_key varchar(128) NOT NULL,
            channel char(1) NOT NULL CHECK (channel IN ('f', 'm')),
            pos_logit real NOT NULL
        )
        """
    )
    try:
        await _copy_file_to_table(raw_conn, db_schema, credit_cand, _CREDIT_COLUMNS, credits_out)
        await raw_conn.execute(f'ALTER TABLE "{db_schema}"."{credit_cand}" SET LOGGED')
        await raw_conn.execute(
            f'ALTER TABLE "{db_schema}"."{credit_cand}" ADD PRIMARY KEY (npi, building_key, parent_key)'
        )
        await raw_conn.execute(
            f'CREATE INDEX "{credit_cand[:54]}_pidx" ON "{db_schema}"."{credit_cand}" (npi, parent_key)'
        )
        await raw_conn.execute(f'ANALYZE "{db_schema}"."{credit_cand}"')
        await _swap_credit_table(raw_conn, db_schema, credit_cand)
    except Exception:
        await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{credit_cand}"')
        raise


async def _load_corroboration_report(
    raw_conn: Any,
    db_schema: str,
    stats_out: Path,
    config: RustCorroborationConfig,
) -> dict[str, Any]:
    report_by_field: dict[str, Any] = {}
    if not stats_out.is_file():
        return report_by_field
    if config.has_source_stats_table and not config.affected_group_table:
        return await _upsert_source_stats(raw_conn, db_schema, stats_out)
    return json.loads(stats_out.read_text(encoding="utf-8"))


def _build_scorer_config(paths: _RustWorkPaths, config: RustCorroborationConfig) -> RustScorerCommandConfig:
    worker_threads = config.threads or max(1, min(16, int(os.getenv("HLTHPRT_ADDRESS_CORROBORATION_THREADS", "8"))))
    is_partial = bool(config.affected_group_table)
    sample_mod = 1 if is_partial else max(1, int(os.getenv("HLTHPRT_ADDRESS_CORROBORATION_SAMPLE_MOD", "100")))
    clone_min = 15 if is_partial else max(1, int(os.getenv("HLTHPRT_ADDRESS_CORROBORATION_CLONE_MIN_PAIRS", "50")))
    return RustScorerCommandConfig(
        stage_path=paths.stage_path,
        work_dir=paths.work_dir,
        scores_out=paths.scores_out,
        fhir_path=paths.fhir_path,
        fhir_sources_path=paths.fhir_sources_path,
        mrf_path=paths.mrf_path,
        issuer_parents_path=paths.issuer_parents_path,
        hospitals_path=paths.hospitals_path,
        credits_out=paths.credits_out,
        stats_out=paths.stats_out,
        shards=max(1, min(64, 8 if is_partial else config.shards)),
        sample_mod=sample_mod,
        clone_min_pairs=clone_min,
        threads=worker_threads,
    )


async def run_rust_payer_corroboration(
    binary: Path,
    db_schema: str,
    stage_table: str,
    config: RustCorroborationConfig,
) -> dict[str, Any]:
    """Stream tables via PostgreSQL COPY into the Rust V5 scorer and apply results."""
    base_temp_dir = os.getenv("HLTHPRT_ADDRESS_CORROBORATION_TMPDIR") or None
    with tempfile.TemporaryDirectory(prefix="v5-corrob-", dir=base_temp_dir) as temp_dir_str:
        paths = _build_work_paths(Path(temp_dir_str), config)
        async with db.acquire() as conn:
            export_conn = getattr(conn.raw_connection, "driver_connection", conn.raw_connection)
            await _export_corroboration_inputs(export_conn, db_schema, stage_table, config, paths)

        command_args = build_rust_scorer_command(binary, _build_scorer_config(paths, config))
        await _execute_rust_scorer(command_args)

        async with db.acquire() as conn:
            raw_conn = getattr(conn.raw_connection, "driver_connection", conn.raw_connection)
            await _apply_scores_to_stage(
                raw_conn, db_schema, stage_table, paths.scores_out, is_unlogged=config.is_unlogged
            )
            if paths.credits_out is not None and paths.credits_out.is_file():
                if config.affected_group_table:
                    await _replace_partial_credits(raw_conn, db_schema, config.affected_group_table, paths.credits_out)
                else:
                    await _swap_full_credits(raw_conn, db_schema, stage_table, paths.credits_out)
            return await _load_corroboration_report(raw_conn, db_schema, paths.stats_out, config)
