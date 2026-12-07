# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native COPY + Rust streaming orchestrator for V5 address corroboration scoring."""

from __future__ import annotations

import asyncio
from datetime import date, timedelta
import json
import logging
import os
from pathlib import Path
import tempfile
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


def _recent_cutoff_iso(reference: date | None = None) -> str:
    ref = reference or date.today()
    # 24-month lookback matching RECENT_PRIMARY_LOOKBACK_MONTHS.
    return (ref - timedelta(days=730)).isoformat()


def build_rust_scorer_command(
    binary: Path,
    *,
    stage_path: Path,
    work_dir: Path,
    scores_out: Path,
    fhir_path: Path | None = None,
    fhir_sources_path: Path | None = None,
    mrf_path: Path | None = None,
    issuer_parents_path: Path | None = None,
    hospitals_path: Path | None = None,
    credits_out: Path | None = None,
    stats_out: Path | None = None,
    recent_cutoff: str | None = None,
    shards: int = 64,
    sample_mod: int = 100,
    clone_min_pairs: int = 50,
    em_iters: int = 4,
    threads: int = 8,
) -> list[str]:
    """Construct exact CLI arguments for ``address_corroboration_score``."""
    cmd = [
        str(binary),
        "--stage",
        str(stage_path),
        "--work-dir",
        str(work_dir),
        "--scores-out",
        str(scores_out),
        "--recent-cutoff",
        recent_cutoff or _recent_cutoff_iso(),
        "--shards",
        str(max(1, int(shards))),
        "--sample-mod",
        str(max(1, int(sample_mod))),
        "--clone-min-pairs",
        str(max(1, int(clone_min_pairs))),
        "--em-iters",
        str(max(1, int(em_iters))),
        "--threads",
        str(max(1, int(threads))),
    ]
    optional_flags = (
        ("--fhir", fhir_path),
        ("--fhir-sources", fhir_sources_path),
        ("--mrf", mrf_path),
        ("--issuer-parents", issuer_parents_path),
        ("--hospitals", hospitals_path),
        ("--credits-out", credits_out),
        ("--stats-out", stats_out),
    )
    for flag, path in optional_flags:
        if path is not None:
            cmd.extend((flag, str(path)))
    return cmd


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
                    f'ALTER TABLE IF EXISTS "{db_schema}"."npi_building_payer_credit" '
                    f'RENAME TO "{old_table}"'
                )
                await raw_conn.execute(
                    f'ALTER TABLE "{db_schema}"."{candidate_table}" '
                    'RENAME TO "npi_building_payer_credit"'
                )
            await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{old_table}"')
            return
        except Exception:
            if attempt + 1 >= attempts:
                raise
            await asyncio.sleep(min(0.5, 0.05 * (attempt + 1)))


async def _upsert_source_stats(raw_conn: Any, db_schema: str, stats_path: Path) -> dict[str, Any]:
    report = json.loads(stats_path.read_text(encoding="utf-8"))
    sources = report.get("sources") or []
    if not sources:
        return report
    records = [
        (
            str(item["channel"])[:1],
            str(item["parent_key"])[:128],
            int(item.get("n_npis") or 0),
            float(item.get("avg_locs_per_npi") or 2.0),
            float(item["p"]),
            float(item["q"]),
            float(item["llr_pos"]),
            float(item["llr_neg"]),
        )
        for item in sources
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
            records,
        )
    return report


async def run_rust_payer_corroboration(
    binary: Path,
    db_schema: str,
    stage_table: str,
    *,
    has_overlay: bool,
    has_source: bool,
    has_dataset: bool,
    has_eligible_column: bool,
    has_overlay_premise: bool,
    has_mrf_evidence: bool,
    has_mrf_year: bool,
    has_registry: bool,
    has_hospital: bool,
    has_credit_table: bool,
    has_source_stats_table: bool,
    overlay_table: str,
    affected_group_table: str | None = None,
    unlogged: bool = True,
    shards: int = 64,
    threads: int | None = None,
) -> dict[str, Any]:
    """Stream tables via PostgreSQL COPY into the Rust V5 scorer and apply results."""
    worker_threads = threads or max(1, min(16, int(os.getenv("HLTHPRT_ADDRESS_CORROBORATION_THREADS", "8"))))
    sample_mod = 1 if affected_group_table else max(1, int(os.getenv("HLTHPRT_ADDRESS_CORROBORATION_SAMPLE_MOD", "100")))
    clone_min = 15 if affected_group_table else max(1, int(os.getenv("HLTHPRT_ADDRESS_CORROBORATION_CLONE_MIN_PAIRS", "50")))
    base_tmp = os.getenv("HLTHPRT_ADDRESS_CORROBORATION_TMPDIR") or None
    load_table = scoring.score_load_table_name(stage_table)
    credit_cand = f"{stage_table[:52]}_pcred_cand"

    with tempfile.TemporaryDirectory(prefix="v5-corrob-", dir=base_tmp) as tmp_str:
        tmp = Path(tmp_str)
        stage_path = tmp / "stage.tsv"
        fhir_path = (tmp / "fhir.tsv") if has_overlay else None
        fhir_sources_path = (tmp / "fhir_sources.tsv") if (has_overlay and has_source) else None
        mrf_path = (tmp / "mrf.tsv") if has_mrf_evidence else None
        issuer_parents_path = (tmp / "issuer_parents.tsv") if (has_mrf_evidence and has_registry) else None
        hospitals_path = (tmp / "hospitals.tsv") if has_hospital else None
        scores_out = tmp / "scores.tsv"
        credits_out = (tmp / "credits.tsv") if has_credit_table else None
        stats_out = tmp / "stats.json"
        work_dir = tmp / "shards"

        async with db.acquire() as conn:
            raw_conn = conn.raw_connection
            await _copy_query_to_file(
                raw_conn,
                scoring.copy_stage_export_sql(
                    db_schema, stage_table, affected_group_table=affected_group_table
                ),
                stage_path,
            )
            if fhir_sources_path is not None:
                await _copy_query_to_file(
                    raw_conn,
                    scoring.copy_fhir_sources_export_sql(
                        db_schema,
                        has_dataset_table=has_dataset,
                        has_eligible_column=has_eligible_column,
                    ),
                    fhir_sources_path,
                )
            if fhir_path is not None:
                await _copy_query_to_file(
                    raw_conn,
                    scoring.copy_fhir_overlay_export_sql(
                        db_schema,
                        has_dataset_table=has_dataset,
                        has_overlay_premise_key=has_overlay_premise,
                        affected_group_table=affected_group_table,
                        overlay_table=overlay_table,
                    ),
                    fhir_path,
                )
            if issuer_parents_path is not None:
                await _copy_query_to_file(
                    raw_conn,
                    scoring.copy_issuer_parents_export_sql(db_schema),
                    issuer_parents_path,
                )
            if mrf_path is not None:
                await _copy_query_to_file(
                    raw_conn,
                    scoring.copy_mrf_evidence_export_sql(
                        db_schema,
                        has_year_column=has_mrf_year,
                        affected_group_table=affected_group_table,
                    ),
                    mrf_path,
                )
            if hospitals_path is not None:
                await _copy_query_to_file(
                    raw_conn,
                    f"SELECT address_line_1, zip_code FROM {db_schema}.provider_enrollment_hospital "
                    "WHERE NULLIF(BTRIM(COALESCE(address_line_1, '')), '') IS NOT NULL",
                    hospitals_path,
                )

        cmd = build_rust_scorer_command(
            binary,
            stage_path=stage_path,
            work_dir=work_dir,
            scores_out=scores_out,
            fhir_path=fhir_path,
            fhir_sources_path=fhir_sources_path,
            mrf_path=mrf_path,
            issuer_parents_path=issuer_parents_path,
            hospitals_path=hospitals_path,
            credits_out=credits_out,
            stats_out=stats_out,
            shards=max(1, min(64, shards if not affected_group_table else 8)),
            sample_mod=sample_mod,
            clone_min_pairs=clone_min,
            threads=worker_threads,
        )
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _stdout, stderr_bytes = await proc.communicate()
        stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            raise RuntimeError(f"Rust V5 corroboration scorer failed (rc={proc.returncode}): {stderr_text}")
        if stderr_text:
            logger.info("Rust V5 corroboration scorer: %s", stderr_text.splitlines()[-1])

        async with db.acquire() as conn:
            raw_conn = conn.raw_connection
            await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{load_table}"')
            await raw_conn.execute(
                scoring.prepare_score_load_table_sql(db_schema, load_table, unlogged=unlogged)
            )
            try:
                await _copy_file_to_table(raw_conn, db_schema, load_table, _SCORE_COLUMNS, scores_out)
                await raw_conn.execute(f'ANALYZE "{db_schema}"."{load_table}"')
                await raw_conn.execute(scoring.apply_score_load_table_sql(db_schema, stage_table, load_table))
            finally:
                await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{load_table}"')

            if credits_out is not None and credits_out.is_file():
                if affected_group_table:
                    async with raw_conn.transaction():
                        await raw_conn.execute(
                            f"""
                            DELETE FROM "{db_schema}"."npi_building_payer_credit" AS c
                             USING "{db_schema}"."{affected_group_table}" AS aff
                             WHERE aff.entity_npi IS NOT NULL
                               AND c.npi = aff.entity_npi
                            """
                        )
                        await _copy_file_to_table(
                            raw_conn, db_schema, "npi_building_payer_credit", _CREDIT_COLUMNS, credits_out
                        )
                else:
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
                        await _copy_file_to_table(
                            raw_conn, db_schema, credit_cand, _CREDIT_COLUMNS, credits_out
                        )
                        await raw_conn.execute(f'ALTER TABLE "{db_schema}"."{credit_cand}" SET LOGGED')
                        await raw_conn.execute(
                            f'ALTER TABLE "{db_schema}"."{credit_cand}" '
                            "ADD PRIMARY KEY (npi, building_key, parent_key)"
                        )
                        await raw_conn.execute(
                            f'CREATE INDEX "{credit_cand[:52]}_pidx" '
                            f'ON "{db_schema}"."{credit_cand}" (npi, parent_key)'
                        )
                        await raw_conn.execute(f'ANALYZE "{db_schema}"."{credit_cand}"')
                        await _swap_credit_table(raw_conn, db_schema, credit_cand)
                    except Exception:
                        await raw_conn.execute(f'DROP TABLE IF EXISTS "{db_schema}"."{credit_cand}"')
                        raise

            report: dict[str, Any] = {}
            if stats_out.is_file():
                if has_source_stats_table and not affected_group_table:
                    report = await _upsert_source_stats(raw_conn, db_schema, stats_out)
                else:
                    report = json.loads(stats_out.read_text(encoding="utf-8"))
            return report
