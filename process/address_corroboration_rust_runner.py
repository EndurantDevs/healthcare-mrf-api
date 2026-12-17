# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native COPY + Rust streaming orchestrator for V5 address corroboration scoring."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import tempfile
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from db.connection import db
from process import address_corroboration_scoring as scoring
from process import entity_address_candidate_preparation as candidate_preparation
from process.ext.address_canon import CURRENT_ADDRESS_CANON_RULESET_VERSION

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
    "payer_positive_logits",
)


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
    aliases_path: Path | None = None
    credits_out: Path | None = None
    stats_out: Path | None = None
    recent_cutoff: str | None = None
    stale_primary_cutoff: str | None = None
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
    alias_query: str
    overlay_table: str
    affected_group_table: str | None = None
    has_entity_subtype: bool = False
    archive_table: str | None = None
    has_overlay_published_at: bool = False
    has_dataset_acquisition_root: bool = False
    has_stage_second_line: bool = False
    has_overlay_second_line: bool = False
    has_mrf_second_line: bool = False
    has_hospital_second_line: bool = False
    has_npi_registry_dates: bool = False
    shards: int = 64
    threads: int | None = None
    named_dataset_headers: tuple[scoring.EndpointDatasetHeader, ...] = ()


@dataclass(frozen=True)
class _RustWorkPaths:
    stage_path: Path
    fhir_path: Path | None
    fhir_sources_path: Path | None
    mrf_path: Path | None
    issuer_parents_path: Path | None
    hospitals_path: Path | None
    aliases_path: Path
    scores_out: Path
    stats_out: Path
    work_dir: Path


def _coerce_semantic_date(raw_as_of: Any) -> date | None:
    if isinstance(raw_as_of, datetime):
        return raw_as_of.date()
    if isinstance(raw_as_of, date):
        return raw_as_of
    if isinstance(raw_as_of, str) and raw_as_of.strip():
        return date.fromisoformat(raw_as_of.strip())
    return None


def _semantic_reference_date(reference: date | None = None) -> date:
    if reference is not None:
        return reference
    source_query_var = getattr(candidate_preparation, "_SOURCE_QUERY", None)
    if source_query_var is not None:
        source_query = source_query_var.get()
        if (resolved := _coerce_semantic_date(getattr(source_query, "semantic_as_of", None))) is not None:
            return resolved
    current_fn = getattr(candidate_preparation, "current", None)
    if callable(current_fn):
        inputs = current_fn()
        if (resolved := _coerce_semantic_date(getattr(inputs, "semantic_as_of", None))) is not None:
            return resolved
    semantic_date = getattr(candidate_preparation, "semantic_as_of_date", None)
    if callable(semantic_date):
        if (resolved := _coerce_semantic_date(semantic_date())) is not None:
            return resolved
    return datetime.now(UTC).date()


def _recent_cutoff_iso(reference: date | None = None) -> str:
    ref = _semantic_reference_date(reference)
    return scoring.subtract_calendar_months(ref, scoring.RECENT_PRIMARY_LOOKBACK_MONTHS).isoformat()


def _stale_primary_cutoff_iso(reference: date | None = None) -> str:
    ref = _semantic_reference_date(reference)
    return scoring.subtract_calendar_months(ref, scoring.STALE_PRIMARY_LOOKBACK_MONTHS).isoformat()


def build_rust_scorer_command(binary: Path, config: RustScorerCommandConfig) -> list[str]:
    """Construct exact CLI arguments for ``address_corroboration_score``."""
    ref = _semantic_reference_date()
    recent_cutoff = config.recent_cutoff or _recent_cutoff_iso(ref)
    stale_cutoff = config.stale_primary_cutoff or (
        scoring.subtract_calendar_months(date.fromisoformat(recent_cutoff), 36).isoformat()
        if config.recent_cutoff
        else _stale_primary_cutoff_iso(ref)
    )
    command_args = [
        str(binary),
        "--stage",
        str(config.stage_path),
        "--work-dir",
        str(config.work_dir),
        "--scores-out",
        str(config.scores_out),
        "--recent-cutoff",
        recent_cutoff,
        "--stale-primary-cutoff",
        stale_cutoff,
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
        ("--office-aliases", config.aliases_path),
        ("--stats-out", config.stats_out),
    )
    for flag, path in optional_flags:
        if path is not None:
            command_args.extend((flag, str(path)))
    return command_args


async def _copy_query_to_file(raw_conn: Any, query: str, output_path: Path) -> None:
    await raw_conn.copy_from_query(query, output=str(output_path), format="text")


async def _source_stats_column_set(database, db_schema: str) -> set[str]:
    column_rows = await database.all(
        """SELECT column_name FROM information_schema.columns
           WHERE table_schema=:schema AND table_name='address_corroboration_source_stats'""",
        schema=db_schema,
    )
    return {str(col_row[0]) for col_row in column_rows}


def _source_stats_extra_clauses(*, has_version_col: bool, has_v8_meta: bool) -> tuple[str, str, str]:
    extra_cols, extra_select, extra_update = "", "", ""
    if has_version_col:
        extra_cols += ", scoring_version"
        extra_select += ", scoring_version"
        extra_update += "scoring_version = EXCLUDED.scoring_version,\n            "
    if has_v8_meta:
        extra_cols += ", canonical_parent_key, covered_states, high_rho_peers"
        extra_select += (
            ", canonical_parent_key, "
            "CASE WHEN covered_states IS NULL THEN NULL::varchar(2)[] "
            "ELSE ARRAY(SELECT jsonb_array_elements_text(covered_states))::varchar(2)[] END, "
            "high_rho_peers"
        )
        extra_update += (
            "canonical_parent_key = EXCLUDED.canonical_parent_key,\n            "
            "covered_states = EXCLUDED.covered_states,\n            "
            "high_rho_peers = EXCLUDED.high_rho_peers,\n            "
        )
    return extra_cols, extra_select, extra_update


async def publish_context_source_stats(database, db_schema: str, context_by_key: dict) -> None:
    """Publish calibration weights from cutover context, clearing only on an authoritative full fit."""
    source_stats = context_by_key.get("payer_source_stats")
    is_fitted = context_by_key.get("payer_source_stats_fitted") is True
    if source_stats is not None and (source_stats or is_fitted):
        await publish_source_stats(database, db_schema, source_stats, clear_when_empty=is_fitted)


async def publish_source_stats(
    database,
    db_schema: str,
    entries: list[dict],
    *,
    clear_when_empty: bool = False,
) -> None:
    """Replace the full fit in the transaction that publishes its addresses."""
    if not entries:
        if clear_when_empty:
            await database.status(f'DELETE FROM "{db_schema}".address_corroboration_source_stats')
        return
    # Legacy fits are safe only on tables that do not label weights by version.
    version = entries[0].get("scoring_version")
    if any(entry.get("scoring_version") != version for entry in entries):
        raise ValueError("Mixed scoring versions in fitted weights")
    existing_columns = await _source_stats_column_set(database, db_schema)
    has_version_col = "scoring_version" in existing_columns
    has_v8_meta = {"canonical_parent_key", "covered_states", "high_rho_peers"}.issubset(existing_columns)
    if has_version_col and version is None:
        raise ValueError("Missing scoring version in fitted weights")
    filtered_entries = entries if has_v8_meta else [entry for entry in entries if not entry.get("canonical_parent_key")]
    if not filtered_entries:
        return
    extra_cols, extra_select, extra_update = _source_stats_extra_clauses(
        has_version_col=has_version_col, has_v8_meta=has_v8_meta
    )
    # An absent source uses the default reliability in Rust. Leaving its old
    # weight behind would give the next partial refresh a different model.
    await database.status(
        f"""
        WITH fitted AS (
          SELECT * FROM jsonb_to_recordset(CAST(:entries AS jsonb)) AS s(
            channel char(1), parent_key varchar(128), n_npis bigint, avg_locs_per_npi real,
            p real, q real, llr_pos real, llr_neg real, scoring_version smallint,
            canonical_parent_key varchar(128), covered_states jsonb, high_rho_peers jsonb
          )
        ), retired AS (
          DELETE FROM "{db_schema}".address_corroboration_source_stats old
           WHERE NOT EXISTS (SELECT FROM fitted f WHERE f.channel=old.channel AND f.parent_key=old.parent_key)
        )
        INSERT INTO "{db_schema}".address_corroboration_source_stats (
            channel, parent_key, n_npis, avg_locs_per_npi,
            sensitivity_p, false_positive_q, llr_pos, llr_neg, updated_at{extra_cols}
        )
        SELECT channel, parent_key, n_npis, avg_locs_per_npi, p, q, llr_pos, llr_neg, now(){extra_select}
          FROM fitted
        ON CONFLICT (channel, parent_key) DO UPDATE SET
            {extra_update}n_npis = EXCLUDED.n_npis,
            avg_locs_per_npi = EXCLUDED.avg_locs_per_npi,
            sensitivity_p = EXCLUDED.sensitivity_p,
            false_positive_q = EXCLUDED.false_positive_q,
            llr_pos = EXCLUDED.llr_pos,
            llr_neg = EXCLUDED.llr_neg,
            updated_at = EXCLUDED.updated_at
        """,
        entries=json.dumps(filtered_entries, allow_nan=False),
    )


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
        aliases_path=temp_dir / "aliases.tsv",
        scores_out=temp_dir / "scores.tsv",
        stats_out=temp_dir / "stats.json",
        work_dir=temp_dir / "shards",
    )


def _fhir_overlay_export_config(config: RustCorroborationConfig) -> scoring.FhirOverlayExportConfig:
    return scoring.FhirOverlayExportConfig(
        has_dataset_table=config.has_dataset,
        has_source_table=config.has_source,
        has_overlay_premise_key=config.has_overlay_premise,
        affected_group_table=config.affected_group_table,
        overlay_table=config.overlay_table,
        has_overlay_published_at=config.has_overlay_published_at,
        has_dataset_acquisition_root=config.has_dataset_acquisition_root,
        has_second_line_column=config.has_overlay_second_line,
        named_dataset_headers=config.named_dataset_headers,
    )


def _corroboration_export_specs(
    db_schema: str,
    stage_table: str,
    config: RustCorroborationConfig,
    paths: _RustWorkPaths,
) -> list[tuple[Path | None, str]]:
    """Build the ordered (output_path, SQL query) pairs exported for the Rust scorer."""
    return [
        (paths.aliases_path, config.alias_query),
        (
            paths.stage_path,
            scoring.copy_stage_export_sql(
                db_schema,
                stage_table,
                affected_group_table=config.affected_group_table,
                has_entity_subtype_column=config.has_entity_subtype,
                has_second_line_column=config.has_stage_second_line,
                has_npi_registry_dates=config.has_npi_registry_dates,
            ),
        ),
        (
            paths.fhir_sources_path,
            scoring.copy_fhir_sources_export_sql(
                db_schema,
                has_dataset_table=config.has_dataset,
                has_eligible_column=config.has_eligible_column,
                named_dataset_headers=config.named_dataset_headers,
            ),
        ),
        (paths.fhir_path, scoring.fhir_overlay_export_sql(db_schema, _fhir_overlay_export_config(config))),
        (paths.issuer_parents_path, scoring.copy_issuer_parents_export_sql(db_schema)),
        (
            paths.mrf_path,
            scoring.copy_mrf_evidence_export_sql(
                db_schema,
                has_year_column=config.has_mrf_year,
                affected_group_table=config.affected_group_table,
                archive_table=config.archive_table,
                has_second_line_column=config.has_mrf_second_line,
            ),
        ),
        (
            paths.hospitals_path,
            f"SELECT address_line_1, {'address_line_2' if config.has_hospital_second_line else 'NULL::text'}, zip_code "
            f"FROM {db_schema}.provider_enrollment_hospital "
            "WHERE NULLIF(BTRIM(COALESCE(address_line_1, '')), '') IS NOT NULL",
        ),
    ]


async def _export_corroboration_inputs(
    raw_conn: Any,
    db_schema: str,
    stage_table: str,
    config: RustCorroborationConfig,
    paths: _RustWorkPaths,
) -> None:
    """Export all corroboration input TSV files via PostgreSQL COPY."""
    for output_path, query in _corroboration_export_specs(db_schema, stage_table, config, paths):
        if output_path is not None:
            await _copy_query_to_file(raw_conn, query, output_path)


async def _execute_rust_scorer(command_args: list[str]) -> bytes:
    proc = await asyncio.create_subprocess_exec(
        *command_args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout_bytes, stderr_bytes = await proc.communicate()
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
    return stdout_bytes


async def _require_scorer_protocol(binary: Path) -> None:
    diagnostic = (
        f"{binary} must support address-corroboration/6. Rebuild the Rust scorer or set "
        f"{scoring.RUST_SCORER_BIN_ENV} to a compatible executable."
    )
    try:
        stdout = await asyncio.wait_for(_execute_rust_scorer([str(binary), "--protocol-version"]), timeout=5)
    except (OSError, RuntimeError, TimeoutError) as exc:
        raise RuntimeError(diagnostic) from exc
    if stdout != b"address-corroboration/6\n":
        raise RuntimeError(diagnostic)


def _require_scoring_version(report: dict[str, Any], binary: Path) -> None:
    """Refuse scores written by a scorer built for another formula, identity, or canon ruleset."""
    checks = (
        ("scoring_version", scoring.SCORING_VERSION),
        ("building_identity_version", scoring.BUILDING_IDENTITY_VERSION),
        ("canon_ruleset_version", CURRENT_ADDRESS_CANON_RULESET_VERSION),
    )
    for field_name, expected in checks:
        found = report.get(field_name)
        if found != expected:
            raise RuntimeError(
                f"{binary} wrote {field_name} {found}, expected {expected}. Rebuild the Rust scorer "
                f"or set {scoring.RUST_SCORER_BIN_ENV} to a compatible executable."
            )
    total_in = report.get("total_stage_rows_in")
    if total_in is not None:
        accounted = int(report.get("total_stage_rows", 0)) + int(report.get("stage_rows_skipped", 0))
        if accounted != int(total_in):
            raise RuntimeError(
                f"{binary} stage row accounting mismatch: {accounted} accounted != {total_in} input rows."
            )


async def _apply_scores_to_stage(
    raw_conn: Any,
    db_schema: str,
    stage_table: str,
    scores_out: Path,
    *,
    expected_rows: int,
) -> None:
    load_table = scoring.score_load_table_name(stage_table)
    async with raw_conn.transaction():
        await raw_conn.execute(scoring.prepare_score_load_table_sql("pg_temp", load_table))
        status = await raw_conn.copy_to_table(
            load_table, schema_name="pg_temp", columns=_SCORE_COLUMNS, source=str(scores_out), format="text"
        )
        if status != f"COPY {expected_rows}":
            raise RuntimeError(f"Corroboration score count differs: expected {expected_rows}, received {status}")
        await raw_conn.execute(f'ANALYZE pg_temp."{load_table}"')
        await raw_conn.execute(
            scoring.apply_score_load_table_sql(
                db_schema, stage_table, load_table, load_schema="pg_temp", has_payer_logits_column=True
            )
        )


def _build_scorer_config(paths: _RustWorkPaths, config: RustCorroborationConfig) -> RustScorerCommandConfig:
    worker_threads = config.threads or max(1, min(16, int(os.getenv("HLTHPRT_ADDRESS_CORROBORATION_THREADS", "8"))))
    is_partial = bool(config.affected_group_table)
    sample_mod = 1 if is_partial else max(1, int(os.getenv("HLTHPRT_ADDRESS_CORROBORATION_SAMPLE_MOD", "100")))
    clone_min = 15 if is_partial else max(1, int(os.getenv("HLTHPRT_ADDRESS_CORROBORATION_CLONE_MIN_PAIRS", "50")))
    ref = _semantic_reference_date()
    return RustScorerCommandConfig(
        stage_path=paths.stage_path,
        work_dir=paths.work_dir,
        scores_out=paths.scores_out,
        fhir_path=paths.fhir_path,
        fhir_sources_path=paths.fhir_sources_path,
        mrf_path=paths.mrf_path,
        issuer_parents_path=paths.issuer_parents_path,
        hospitals_path=paths.hospitals_path,
        aliases_path=paths.aliases_path,
        stats_out=paths.stats_out,
        recent_cutoff=_recent_cutoff_iso(ref),
        stale_primary_cutoff=_stale_primary_cutoff_iso(ref),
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
    *,
    database: Any | None = None,
) -> dict[str, Any]:
    """Score and update the caller's full candidate using its own database pool."""
    if database is None:
        database = db
    await _require_scorer_protocol(binary)
    base_temp_dir = os.getenv("HLTHPRT_ADDRESS_CORROBORATION_TMPDIR") or None
    with tempfile.TemporaryDirectory(prefix="v5-corrob-", dir=base_temp_dir) as temp_dir_str:
        paths = _build_work_paths(Path(temp_dir_str), config)
        async with database.acquire_driver() as export_conn:
            async with export_conn.transaction(isolation="repeatable_read", readonly=True):
                await export_conn.execute("SET LOCAL TIME ZONE 'UTC'")
                await _export_corroboration_inputs(export_conn, db_schema, stage_table, config, paths)

        command_args = build_rust_scorer_command(binary, _build_scorer_config(paths, config))
        await _execute_rust_scorer(command_args)

        report = json.loads(paths.stats_out.read_text(encoding="utf-8"))
        _require_scoring_version(report, binary)
        async with database.acquire_driver() as raw_conn:
            await _apply_scores_to_stage(
                raw_conn, db_schema, stage_table, paths.scores_out, expected_rows=report["total_stage_rows"]
            )
        return report
