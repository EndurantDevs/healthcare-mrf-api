# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native Rust streaming unified address materializer and ST_GeoHash cluster loader."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import os
import shutil
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from db.models import EntityAddressEvidence
from db.models import db as default_db
from db.plan_release_storage import storage_relation
from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import entity_address_archive_fill as archive_fill
from process import entity_address_batch as address_batches
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_post_stage_fast as post_stage_fast
from process.addresses.compat import unified_module, unified_override
from process.addresses.constants import DEFAULT_COMPACT_SOURCE_RECORD_IDS
from process.addresses.pipeline.evidence_fast import OverlappedEvidenceHandle, cancel_overlapped_evidence
from process.addresses.pipeline.state import PipelineRunState
from process.addresses.runtime import is_env_enabled, record_phase_timing
from process.addresses.staging.stage_indexes import create_stage_indexes, ensure_stage_primary_key
from process.ext import address_alias_sql
from process.ext import address_batch_stage as batch_stage
from process.ext.address_format import ADDRESS_FORMAT_FUNCTION, ADDRESS_FORMAT_SOURCE, ADDRESS_FORMAT_VERSION
from process.uhc_flex_practitioner_async_safety import drain_operation

logger = logging.getLogger(__name__)

_NON_PORTABLE_EXIT_CODE = 42
_ARCHIVE_GAPS_EXIT_CODE = 43
_DEFAULT_RUST_UNIFY_BUCKETS = 32
_DEFAULT_EXPORT_CONCURRENCY = 16
_DEFAULT_COPY_LOAD_WORKERS = 8
_DEFAULT_EVIDENCE_COPY_WORKERS = 6
_MIN_TMPDIR_FREE_BYTES = 100 * 1024 * 1024 * 1024
_LOCK_TIMEOUT = "30s"

_SOURCE_EXPORT_COLUMNS = tuple(
    (
        "entity_type entity_id npi inferred_npi inference_confidence inference_method "
        "entity_name entity_subtype type taxonomy_array plans_network_array "
        "procedures_array medications_array aca_plan_array aca_network_array "
        "ptg_plan_array ptg_source_array group_plan_array base_address_version "
        "first_line second_line city_name state_name postal_code country_code "
        "telephone_number fax_number lat long date_added place_id "
        "address_source source_record_id updated_at address_key is_telehealth_only"
    ).split()
)

STAGE_COPY_COLUMNS = tuple(
    (
        "entity_type entity_id npi inferred_npi inference_confidence inference_method "
        "entity_name entity_subtype location_key row_origin archive_identity_version "
        "address_precision premise_key zip5 state_code city_norm county_fips "
        "source_mask address_source_mask source_count independent_source_count "
        "multi_source_confirmed location_confidence_id confidence_score freshness_score "
        "address_sources source_record_ids aca_plan_array aca_network_array "
        "ptg_plan_array ptg_source_array group_plan_array base_address_version checksum "
        "type taxonomy_array plans_network_array procedures_array medications_array "
        "first_line second_line city_name state_name postal_code country_code "
        "telephone_number fax_number phone_number phone_extension fax_number_digits "
        "fax_extension formatted_address formatted_address_version formatted_address_source "
        "lat long date_added place_id address_key is_telehealth_only updated_at last_seen_at"
    ).split()
)

EVIDENCE_COPY_COLUMNS = tuple(
    (
        "evidence_id location_key address_key premise_key archive_identity_version "
        "entity_type entity_id npi tin source_id source_record_key source_run_id "
        "source_snapshot_id node_id plan_id network_id ptg_plan_id ptg_source_key "
        "ptg_snapshot_id market_type address_role_id location_confidence_id "
        "address_precision observed_at last_seen_at retired_at"
    ).split()
)

_ARCHIVE_GAP_COLUMNS = tuple(
    (
        "address_source first_line second_line city_name state_name "
        "postal_code country_code stored_key computed_key is_missing"
    ).split()
)


@dataclass(frozen=True)
class _SnapshotExportResult:
    archive_path: Path | None
    aliases_path: Path | None
    npi_dates_path: Path | None
    source_paths: tuple[Path, ...]
    freshness_cutoff: str
    alias_generation: int
    has_evidence_alias_match: bool


def is_rust_unified_pipeline_eligible(state: PipelineRunState) -> bool:
    """Return True when ordinary full build can stream directly through Rust unify."""
    native_mod = unified_module()
    if not post_stage_fast._can_use_fast_post_stage(native_mod):
        return False
    if not (state.is_address_canon_available and state.include_inline_source_evidence and state.source_selects):
        return False
    disqualifiers = (
        state.test_mode,
        state.partial_source_refresh,
        state.should_reuse_raw_stage,
        state.should_reuse_stage,
        state.should_keep_raw_stage,
        state.is_bounded_run,
    )
    if any(disqualifiers):
        return False
    return scoring.resolve_rust_scorer_binary() is not None


async def _has_npi_date_columns(coord_conn: Any, db_schema: str) -> bool:
    count = await coord_conn.fetchval(
        "SELECT COUNT(*) FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = 'npi' "
        "AND column_name IN ('last_update_date', 'certification_date')",
        db_schema,
    )
    return int(count or 0) == 2


async def _has_archive_raw_text_columns(coord_conn: Any, db_schema: str, archive_rel: str) -> bool:
    count = await coord_conn.fetchval(
        "SELECT COUNT(*) FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = $2 "
        "AND column_name IN ('first_line', 'second_line', 'city_name', 'state_name', 'postal_code')",
        db_schema,
        archive_rel,
    )
    return int(count or 0) == 5


def _archive_export_sql(db_schema: str, archive_rel: str) -> str:
    return (
        "SELECT address_key, "
        "CASE WHEN merged_into IS NULL THEN identity_key END, "
        "CASE WHEN merged_into IS NULL THEN premise_key END, "
        "CASE WHEN merged_into IS NULL THEN identity_version END, "
        "CASE WHEN merged_into IS NULL THEN precision END, "
        "CASE WHEN merged_into IS NULL THEN line1_norm END, "
        "CASE WHEN merged_into IS NULL THEN city_norm END, "
        "CASE WHEN merged_into IS NULL THEN state_code END, "
        "CASE WHEN merged_into IS NULL THEN zip5 END, "
        "CASE WHEN merged_into IS NULL THEN country_code END, "
        "CASE WHEN merged_into IS NULL THEN lat END, "
        "CASE WHEN merged_into IS NULL THEN long END, "
        "CASE WHEN merged_into IS NULL THEN place_id END, "
        "(merged_into IS NOT NULL) "
        f"FROM {db_schema}.{archive_rel}"
    )


async def _copy_snapshot_query(
    database: Any,
    semaphore: asyncio.Semaphore,
    snapshot_id: str,
    query: str,
    out_path: Path,
) -> int:
    async with semaphore:
        async with database.acquire_driver() as conn:
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                await conn.execute(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
                await conn.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
                await conn.execute("SET LOCAL TIME ZONE 'UTC'")
                await conn.execute("SET LOCAL work_mem = '512MB'")
                await conn.execute("SET LOCAL jit = off")
                status = await conn.copy_from_query(query, output=str(out_path), format="text")
                return parallel_io.parse_copy_count(status)


def _wrapped_source_query(select_sql: str) -> str:
    cols_sql = ", ".join(f"_src.{col}" for col in _SOURCE_EXPORT_COLUMNS)
    return f"SELECT {cols_sql} FROM ({select_sql.strip().rstrip(';')}) AS _src"


async def _plan_snapshot_export_jobs(
    coord_conn: Any,
    state: PipelineRunState,
    export_dir: Path,
) -> tuple[list[tuple[str, Path]], Path | None, Path | None, Path | None, tuple[Path, ...]]:
    db_schema = state.db_schema
    jobs: list[tuple[str, Path]] = []
    archive_path: Path | None = None
    archive_rel: str | None = None
    has_archive_raw_cols = False
    if state.available_relation_map.get("address_archive_v2", False):
        archive_rel = candidate_preparation.table_name("address_archive_v2")
        archive_path = export_dir / "archive.tsv"
        has_archive_raw_cols = await _has_archive_raw_text_columns(coord_conn, db_schema, archive_rel)
        jobs.append((_archive_export_sql(db_schema, archive_rel), archive_path))
    aliases_path: Path | None = None
    has_alias_table = bool(
        await coord_conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL",
            f"{db_schema}.{address_alias_sql.ADDRESS_ALIAS_TABLE}",
        )
    )
    if has_alias_table:
        aliases_path = export_dir / "aliases.tsv"
        alias_rel = f"{db_schema}.{address_alias_sql.ADDRESS_ALIAS_TABLE}"
        if archive_rel is not None and has_archive_raw_cols:
            alias_sql = (
                "SELECT active.source_address_key, active.source_identity_key, "
                "active.target_address_key, active.target_identity_key, COALESCE(active.alias_kind, ''), "
                "target.first_line, target.second_line, target.city_name, "
                "target.state_name, target.postal_code, COALESCE(target.country_code, 'US') "
                f"FROM {alias_rel} AS active "
                f"LEFT JOIN {db_schema}.{archive_rel} AS target "
                "ON target.address_key = active.target_address_key AND target.merged_into IS NULL "
                "WHERE active.revoked_at IS NULL"
            )
        else:
            alias_sql = (
                "SELECT source_address_key, source_identity_key, target_address_key, "
                f"target_identity_key, COALESCE(alias_kind, '') FROM {alias_rel} WHERE revoked_at IS NULL"
            )
        jobs.append((alias_sql, aliases_path))
    npi_dates_path: Path | None = None
    if state.available_relation_map.get("npi", False) and await _has_npi_date_columns(coord_conn, db_schema):
        npi_dates_path = export_dir / "npi_dates.tsv"
        jobs.append(
            (
                f"SELECT npi, to_char(GREATEST(last_update_date, certification_date)::date, 'YYYY-MM-DD') "
                f"FROM {db_schema}.npi WHERE last_update_date IS NOT NULL OR certification_date IS NOT NULL",
                npi_dates_path,
            )
        )
    source_paths: list[Path] = []
    for idx, select_sql in enumerate(state.source_selects):
        src_path = export_dir / f"source_{idx:02d}.tsv"
        source_paths.append(src_path)
        jobs.append((_wrapped_source_query(select_sql), src_path))
    return jobs, archive_path, aliases_path, npi_dates_path, tuple(source_paths)


async def _read_snapshot_alias_generation(coord_conn: Any, state: PipelineRunState) -> int:
    has_state_table = bool(
        await coord_conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL",
            f"{state.db_schema}.{address_alias_sql.ADDRESS_ALIAS_STATE_TABLE}",
        )
    )
    if has_state_table:
        alias_gen_val = await coord_conn.fetchval(
            f'SELECT generation FROM "{state.db_schema}"."{address_alias_sql.ADDRESS_ALIAS_STATE_TABLE}" '
            "WHERE singleton = true"
        )
        if alias_gen_val is not None:
            return int(alias_gen_val)
    return int(state.context.get("address_alias_generation") or 0)


async def _gather_or_drain(coroutines: list[Any]) -> list[Any]:
    worker_tasks = [asyncio.create_task(coro) for coro in coroutines]
    try:
        return list(await asyncio.gather(*worker_tasks))
    except BaseException:
        for worker_task in worker_tasks:
            if not worker_task.done():
                worker_task.cancel()
        await drain_operation(
            asyncio.gather(*worker_tasks, return_exceptions=True),
            preserve_cancellation=True,
        )
        raise


async def _export_unify_snapshot_inputs(
    database: Any,
    state: PipelineRunState,
    export_dir: Path,
) -> _SnapshotExportResult | None:
    """Export archive, aliases, NPI dates, and source SELECTs under one repeatable-read snapshot."""
    worker_budget = min(
        parallel_io._pool_worker_budget(database, _DEFAULT_EXPORT_CONCURRENCY),
        max(0, parallel_io._available_pool_connections(database) - 1),
    )
    if worker_budget < 1:
        return None
    async with database.acquire_driver() as coord_conn:
        async with coord_conn.transaction(isolation="repeatable_read", readonly=True):
            await parallel_io._set_coordinator_local_timeouts(coord_conn)
            await coord_conn.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
            await coord_conn.execute("SET LOCAL TIME ZONE 'UTC'")
            fn_sig = f'"{state.db_schema}".{address_alias_sql.EVIDENCE_MATCH_FN_SIGNATURE}'
            has_ev_match = bool(await coord_conn.fetchval("SELECT to_regprocedure($1) IS NOT NULL", fn_sig))
            cutoff_val = await coord_conn.fetchval(
                f"SELECT to_char(({candidate_preparation.semantic_now_sql()} - INTERVAL '12 months')::timestamp, "
                "'YYYY-MM-DD HH24:MI:SS.US')"
            )
            freshness_cutoff = str(cutoff_val or "1970-01-01 00:00:00")
            alias_generation = await _read_snapshot_alias_generation(coord_conn, state)
            snap_id = str(await coord_conn.fetchval("SELECT pg_export_snapshot()") or "")
            if not parallel_io._SNAPSHOT_ID_RE.fullmatch(snap_id):
                return None
            jobs, archive_path, aliases_path, npi_dates_path, source_paths = await _plan_snapshot_export_jobs(
                coord_conn, state, export_dir
            )
            semaphore = asyncio.Semaphore(min(worker_budget, len(jobs)))
            await _gather_or_drain(
                [_copy_snapshot_query(database, semaphore, snap_id, query, path) for query, path in jobs]
            )
            return _SnapshotExportResult(
                archive_path=archive_path,
                aliases_path=aliases_path,
                npi_dates_path=npi_dates_path,
                source_paths=source_paths,
                freshness_cutoff=freshness_cutoff,
                alias_generation=alias_generation,
                has_evidence_alias_match=has_ev_match,
            )


def _effective_cpu_threads() -> int:
    host_cpus = os.cpu_count() or 8
    limit_cpus: int | None = None
    try:
        raw = Path("/sys/fs/cgroup/cpu.max").read_text(encoding="utf-8").strip().split()
        if len(raw) == 2 and raw[0] != "max":
            quota, period = int(raw[0]), int(raw[1])
            if quota > 0 and period > 0:
                limit_cpus = max(1, math.ceil(quota / period))
    except OSError, ValueError:
        limit_cpus = None
    if limit_cpus is None:
        try:
            quota = int(Path("/sys/fs/cgroup/cpu/cpu.cfs_quota_us").read_text(encoding="utf-8").strip())
            period = int(Path("/sys/fs/cgroup/cpu/cpu.cfs_period_us").read_text(encoding="utf-8").strip())
            if quota > 0 and period > 0:
                limit_cpus = max(1, math.ceil(quota / period))
        except OSError, ValueError:
            limit_cpus = None
    effective = min(host_cpus, limit_cpus) if limit_cpus is not None else host_cpus
    return max(4, min(16, effective))


@dataclass(frozen=True)
class _UnifyRunOptions:
    compact_record_ids: bool
    prefer_computed_key: bool
    node_id: str | None
    archive_gaps_out: Path | None
    delete_inputs: bool


def _build_unify_command(
    binary: Path,
    exports: _SnapshotExportResult,
    state: PipelineRunState,
    workspace: _RustUnifyWorkspace,
    options: _UnifyRunOptions,
) -> list[str]:
    command_args = [
        str(binary),
        "unify",
        "--alias-generation",
        str(int(exports.alias_generation)),
        "--work-dir",
        str(workspace.work_dir),
        "--stage-out-dir",
        str(workspace.stage_dir),
        "--stats-out",
        str(workspace.stats_out),
        "--source-run-id",
        str(state.import_date),
        "--freshness-cutoff",
        exports.freshness_cutoff,
        "--buckets",
        str(_DEFAULT_RUST_UNIFY_BUCKETS),
        "--threads",
        str(_effective_cpu_threads()),
    ]
    if exports.archive_path is not None:
        command_args.extend(("--archive", str(exports.archive_path)))
    if exports.aliases_path is not None:
        command_args.extend(("--aliases", str(exports.aliases_path)))
    if exports.npi_dates_path is not None:
        command_args.extend(("--npi-dates", str(exports.npi_dates_path)))
    if workspace.evidence_dir is not None:
        command_args.extend(("--evidence-out-dir", str(workspace.evidence_dir)))
    if workspace.corrob_dir is not None:
        command_args.extend(("--corrob-stage-out-dir", str(workspace.corrob_dir)))
    if options.node_id:
        command_args.extend(("--node-id", options.node_id))
    if options.compact_record_ids:
        command_args.append("--compact-record-ids")
    if options.prefer_computed_key:
        command_args.append("--prefer-computed-key")
    if exports.has_evidence_alias_match:
        command_args.append("--enable-evidence-alias-match")
    if options.archive_gaps_out is not None:
        command_args.extend(("--archive-gaps-out", str(options.archive_gaps_out)))
    if options.delete_inputs:
        command_args.append("--delete-inputs")
    for src_path in exports.source_paths:
        command_args.extend(("--source", str(src_path)))
    return command_args


async def _run_rust_unify_subprocess(command_args: list[str]) -> int:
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
    if proc.returncode in (0, _NON_PORTABLE_EXIT_CODE, _ARCHIVE_GAPS_EXIT_CODE):
        return int(proc.returncode)
    err_text = stderr_bytes.decode("utf-8", errors="replace").strip()
    raise RuntimeError(f"Rust unified materializer failed (rc={proc.returncode}): {err_text}")


async def _copy_tsv_shards_to_table(
    database: Any,
    db_schema: str,
    table_name: str,
    columns: tuple[str, ...],
    shard_paths: list[Path],
    *,
    workers: int = _DEFAULT_COPY_LOAD_WORKERS,
) -> int:
    non_empty_paths = [path for path in shard_paths if path.exists() and path.stat().st_size > 0]
    if not non_empty_paths:
        return 0
    budget = max(1, min(workers, parallel_io._pool_worker_budget(database, workers), len(non_empty_paths)))
    semaphore = asyncio.Semaphore(budget)

    async def _copy_one(path: Path) -> int:
        async with semaphore:
            async with database.acquire_driver() as conn:
                async with conn.transaction():
                    await conn.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
                    await conn.execute("SET LOCAL synchronous_commit = off")
                    status = await conn.copy_to_table(
                        table_name,
                        schema_name=db_schema,
                        columns=columns,
                        source=str(path),
                        format="text",
                    )
                    return parallel_io.parse_copy_count(status)

    counts = await _gather_or_drain([_copy_one(path) for path in non_empty_paths])
    return sum(counts)


def _start_rust_evidence_copy_task(
    database: Any,
    state: PipelineRunState,
    evidence_stage_cls: Any,
    evidence_dir: Path,
    parent_cleanup_dir: Path,
    *,
    expected_rows: int,
) -> OverlappedEvidenceHandle:
    """Copy Rust-emitted evidence TSVs and index them in the background during corroboration."""
    release_event = asyncio.Event()
    release_event.set()
    evidence_table = evidence_stage_cls.__tablename__

    async def _load_and_index() -> int | None:
        try:
            async with database.acquire_driver() as trunc_conn:
                await trunc_conn.execute(f"TRUNCATE TABLE {state.db_schema}.{evidence_table}")
            ev_files = sorted(evidence_dir.glob("evidence_*.tsv"))
            copied_rows = await _copy_tsv_shards_to_table(
                database,
                state.db_schema,
                evidence_table,
                EVIDENCE_COPY_COLUMNS,
                ev_files,
                workers=_DEFAULT_EVIDENCE_COPY_WORKERS,
            )
            if copied_rows != expected_rows:
                raise RuntimeError(f"Rust evidence COPY mismatch: loaded {copied_rows}, expected {expected_rows}")
            await ensure_stage_primary_key(evidence_stage_cls, state.db_schema, context=state.context)
            await create_stage_indexes(evidence_stage_cls, state.db_schema, context=state.context)
            return copied_rows
        finally:
            shutil.rmtree(evidence_dir, ignore_errors=True)
            with contextlib.suppress(OSError):
                if not any(parent_cleanup_dir.iterdir()):
                    parent_cleanup_dir.rmdir()

    return OverlappedEvidenceHandle(
        task=asyncio.create_task(_load_and_index()),
        raw_read_done=release_event,
        evidence_stage_cls=evidence_stage_cls,
    )


def cleanup_rust_unified_corrob_shards(context: dict[str, Any]) -> None:
    """Delete only pre-exported corroboration shards while preserving active evidence files."""
    corrob_dir = context.pop("rust_unified_corrob_dir", None)
    if corrob_dir:
        shutil.rmtree(corrob_dir, ignore_errors=True)
    context.pop("rust_unified_corrob_stage_paths", None)
    context.pop("rust_unified_corrob_stage_rows", None)
    context.pop("rust_unified_corrob_has_npi_dates", None)


def cleanup_rust_unified_artifacts(context: dict[str, Any]) -> None:
    """Delete any retained Rust unified scratch directories once evidence loading is complete."""
    cleanup_rust_unified_corrob_shards(context)
    parent_dir = context.pop("rust_unified_parent_dir", None)
    if parent_dir:
        shutil.rmtree(parent_dir, ignore_errors=True)


async def cleanup_rust_unified_on_abort(context: dict[str, Any]) -> None:
    """Cancel any unclaimed background Rust evidence task and remove retained scratch directories."""
    unclaimed_handle = context.pop("rust_unified_evidence_handle", None)
    try:
        await cancel_overlapped_evidence(unclaimed_handle)
    finally:
        cleanup_rust_unified_artifacts(context)


@dataclass(frozen=True)
class _RustUnifyWorkspace:
    base_dir: Path
    export_dir: Path
    work_dir: Path
    stage_dir: Path
    evidence_dir: Path | None
    corrob_dir: Path
    gaps_path: Path
    stats_out: Path


def _select_workspace_parent() -> str | None:
    tmp_root = tempfile.gettempdir()
    try:
        tmp_free = shutil.disk_usage(tmp_root).free
    except OSError:
        return None
    if tmp_free >= _MIN_TMPDIR_FREE_BYTES:
        return None
    work_root = (os.getenv("HLTHPRT_WORKER_JOB_PVC_MOUNT_PATH") or "").strip()
    if work_root and os.path.isdir(work_root) and os.access(work_root, os.W_OK):
        try:
            if shutil.disk_usage(work_root).free > tmp_free:
                return work_root
        except OSError:
            return None
    return None


def _create_rust_unify_workspace(*, include_evidence: bool) -> _RustUnifyWorkspace:
    base_dir = Path(tempfile.mkdtemp(prefix="v14-rust-unify-", dir=_select_workspace_parent()))
    export_dir = base_dir / "exports"
    export_dir.mkdir(parents=True, exist_ok=True)
    return _RustUnifyWorkspace(
        base_dir=base_dir,
        export_dir=export_dir,
        work_dir=base_dir / "buckets",
        stage_dir=base_dir / "stage_out",
        evidence_dir=(base_dir / "evidence_out") if include_evidence else None,
        corrob_dir=base_dir / "corrob_stage_out",
        gaps_path=base_dir / "archive_gaps.tsv",
        stats_out=base_dir / "stats.json",
    )


def _can_fill_archive_gaps(state: PipelineRunState, exports: _SnapshotExportResult) -> bool:
    return (
        not archive_fill.is_stored_key_preferred()
        and exports.archive_path is not None
        and not address_batches._is_admitted_scope()
        and candidate_preparation.table_name(archive_fill.ARCHIVE_TABLE) == archive_fill.ARCHIVE_TABLE
    )


async def _fill_detected_archive_gaps(
    database: Any,
    state: PipelineRunState,
    gaps_path: Path,
    archive_path: Path,
) -> None:
    native_mod = unified_module()
    scratch_names: list[str] = []

    def _take_scratch() -> str:
        name = address_batches.scratch_name(native_mod, state.stage_table, "_archive_fill")
        scratch_names.append(name)
        return name

    gaps_table = _take_scratch()
    gaps_ref = storage_relation(state.db_schema, gaps_table)
    phase_options = {"context": state.context, "run_id": state.run_id, "phase": archive_fill.PHASE, "emit_start": True}
    try:
        async with database.acquire_driver() as conn:
            await conn.execute(
                f"CREATE UNLOGGED TABLE {gaps_ref} ("
                "address_source text, first_line text, second_line text, city_name text, state_name text, "
                "postal_code text, country_code text, stored_key uuid, computed_key uuid, is_missing boolean)"
            )
            await conn.copy_to_table(
                gaps_table,
                schema_name=state.db_schema,
                columns=_ARCHIVE_GAP_COLUMNS,
                source=str(gaps_path),
                format="text",
            )
            await conn.execute(f"ANALYZE {gaps_ref}")
        metrics = await archive_fill._fill(
            native_mod, state.db_schema, gaps_ref, _take_scratch, phase_options=phase_options
        )
        metrics["unchecked"] = 0
        state.context["address_archive_fill"] = metrics
        logger.info("EntityAddressUnified Rust archive fill: %s", metrics)
        archive_rel = candidate_preparation.table_name("address_archive_v2")
        async with database.acquire_driver() as conn:
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                await conn.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
                await conn.execute("SET LOCAL jit = off")
                await conn.copy_from_query(
                    _archive_export_sql(state.db_schema, archive_rel),
                    output=str(archive_path),
                    format="text",
                )
    finally:
        for name in scratch_names:
            await drain_operation(
                address_batches._drop_live(database, storage_relation(state.db_schema, name)),
                preserve_cancellation=True,
            )


async def _complete_pending_formatted_addresses(
    database: Any,
    db_schema: str,
    stage_table: str,
    *,
    expected_rows: int,
) -> int:
    columns_sql = ", ".join(batch_stage.ADDRESS_FIELDS)
    update_sql = (
        f"UPDATE {db_schema}.{stage_table} "
        f"SET formatted_address = {db_schema}.{ADDRESS_FORMAT_FUNCTION}({columns_sql}), "
        f"formatted_address_version = {ADDRESS_FORMAT_VERSION}, "
        f"formatted_address_source = '{ADDRESS_FORMAT_SOURCE}' "
        f"WHERE formatted_address_source = '{address_batches.PENDING_LABEL_SOURCE}'"
    )
    async with database.acquire_driver() as conn:
        async with conn.transaction():
            await conn.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
            await conn.execute("SET LOCAL max_parallel_workers_per_gather = 8")
            await conn.execute("SET LOCAL synchronous_commit = off")
            await conn.execute("SET LOCAL jit = off")
            updated = post_stage_fast._parse_update_count(await conn.execute(update_sql))
    if updated != expected_rows:
        raise RuntimeError(f"Rust pending formatted_address mismatch: updated {updated}, expected {expected_rows}")
    return updated


def _has_retained_rust_unify_artifacts(
    database: Any,
    state: PipelineRunState,
    stats: dict[str, Any],
    workspace: _RustUnifyWorkspace,
    *,
    loaded_rows: int,
    mark_compacted: bool,
    has_npi_dates: bool,
    evidence_stage_cls: Any,
) -> bool:
    state.raw_table = None
    state.context["rust_unified_streamed"] = True
    state.context["rust_unified_cross_role_phones_applied"] = True
    state.context["rust_unified_coordinates_finalized"] = True
    state.context["rust_unified_needs_cross_entity_same_provider"] = bool(stats.get("has_non_npi_provider_npi"))
    state.context["rust_unified_unformatted_rows"] = int(stats.get("unformatted_rows", 0))
    state.context["archive_coordinate_same_key_backfill_rows"] = int(stats.get("archive_same_key_coord_rows", 0))
    state.context["archive_coordinate_inherited_rows"] = int(stats.get("archive_inherited_coord_rows", 0))
    state.context["archive_coordinate_ambiguous_rows"] = int(stats.get("archive_ambiguous_coord_rows", 0))
    state.context["archive_coordinate_backfill_rows"] = (
        state.context["archive_coordinate_same_key_backfill_rows"] + state.context["archive_coordinate_inherited_rows"]
    )
    state.context["same_provider_address_backfill_rows"] = int(stats.get("same_provider_backfill_rows", 0))
    state.context["invalid_coordinate_clear_rows"] = int(stats.get("invalid_coord_clear_rows", 0))
    if mark_compacted:
        state.context["hot_row_source_record_ids_compacted"] = True
        state.context["hot_row_source_record_ids_compacted_rows"] = loaded_rows
    should_keep_base_dir = False
    corrob_files = tuple(
        sorted(
            shard_path
            for shard_path in workspace.corrob_dir.glob("corrob_stage_*.tsv")
            if shard_path.stat().st_size > 0
        )
    )
    if corrob_files:
        state.context["rust_unified_corrob_dir"] = str(workspace.corrob_dir)
        state.context["rust_unified_corrob_stage_paths"] = corrob_files
        state.context["rust_unified_corrob_stage_rows"] = int(stats.get("corrob_stage_rows", 0))
        state.context["rust_unified_corrob_has_npi_dates"] = has_npi_dates
        state.context["rust_unified_parent_dir"] = str(workspace.base_dir)
        should_keep_base_dir = True
    else:
        shutil.rmtree(workspace.corrob_dir, ignore_errors=True)
    if evidence_stage_cls is not None and workspace.evidence_dir is not None:
        state.context["rust_unified_evidence_handle"] = _start_rust_evidence_copy_task(
            database,
            state,
            evidence_stage_cls,
            workspace.evidence_dir,
            workspace.base_dir,
            expected_rows=int(stats.get("evidence_rows", 0)),
        )
        state.context["rust_unified_parent_dir"] = str(workspace.base_dir)
        should_keep_base_dir = True
    return should_keep_base_dir


async def _load_rust_stage_output(
    database: Any,
    state: PipelineRunState,
    stage_dir: Path,
    stats_out: Path,
) -> tuple[dict[str, Any], int]:
    stats = await asyncio.to_thread(lambda: json.loads(stats_out.read_text(encoding="utf-8")))
    violation = stats.get("alias_violation")
    if violation:
        raise RuntimeError(
            f"Address alias integrity violation ({violation['violation_kind']}): "
            f"source={violation['source_address_key']} target={violation['target_address_key']}"
        )
    async with database.acquire_driver() as trunc_conn:
        await trunc_conn.execute(f"TRUNCATE TABLE {state.db_schema}.{state.stage_table}")
    stage_files = sorted(stage_dir.glob("stage_*.tsv"))
    loaded_rows = await _copy_tsv_shards_to_table(
        database, state.db_schema, state.stage_table, STAGE_COPY_COLUMNS, stage_files
    )
    shutil.rmtree(stage_dir, ignore_errors=True)
    if loaded_rows != int(stats["stage_rows"]):
        raise RuntimeError(f"Rust stage COPY mismatch: loaded {loaded_rows}, expected {stats['stage_rows']}")
    unformatted_rows = int(stats.get("unformatted_rows") or 0)
    if unformatted_rows > 0:
        await _complete_pending_formatted_addresses(
            database, state.db_schema, state.stage_table, expected_rows=unformatted_rows
        )
    return stats, loaded_rows


async def _execute_rust_unify_with_gap_fill(
    database: Any,
    binary: Path,
    exports: _SnapshotExportResult,
    state: PipelineRunState,
    workspace: _RustUnifyWorkspace,
    *,
    fhir_only_ids: bool,
    node_id: str | None,
) -> int:
    should_prefer_computed = not archive_fill.is_stored_key_preferred()
    should_check_gaps = _can_fill_archive_gaps(state, exports)
    cmd = _build_unify_command(
        binary,
        exports,
        state,
        workspace,
        _UnifyRunOptions(
            compact_record_ids=fhir_only_ids,
            prefer_computed_key=should_prefer_computed,
            node_id=node_id,
            archive_gaps_out=workspace.gaps_path if should_check_gaps else None,
            delete_inputs=True,
        ),
    )
    exit_code = await _run_rust_unify_subprocess(cmd)
    if exit_code == _ARCHIVE_GAPS_EXIT_CODE and should_check_gaps and exports.archive_path is not None:
        shutil.rmtree(workspace.work_dir, ignore_errors=True)
        await _fill_detected_archive_gaps(database, state, workspace.gaps_path, exports.archive_path)
        retry_cmd = _build_unify_command(
            binary,
            exports,
            state,
            workspace,
            _UnifyRunOptions(
                compact_record_ids=fhir_only_ids,
                prefer_computed_key=should_prefer_computed,
                node_id=node_id,
                archive_gaps_out=None,
                delete_inputs=True,
            ),
        )
        return await _run_rust_unify_subprocess(retry_cmd)
    if exit_code == 0 and should_prefer_computed:
        state.context.setdefault(
            "address_archive_fill",
            {
                "missing": {},
                "inserted": {},
                "unchecked": 0,
                "still_missing": {},
                "failed_sources": [],
                "sql_keyed_sources": [],
                "coordinates_copied": 0,
            },
        )
    return exit_code


async def has_materialized_via_rust_streaming(state: PipelineRunState) -> bool:
    """Stream all sources through Rust unify directly into stage and evidence tables when eligible."""
    if not is_rust_unified_pipeline_eligible(state):
        return False
    binary = scoring.resolve_rust_scorer_binary()
    if binary is None or "unify-v2" not in await rust_runner.probe_rust_scorer_capabilities(binary):
        return False
    database = unified_override("db", default_db)
    started = time.monotonic()
    compact_env = bool(
        unified_override("_is_env_enabled", is_env_enabled)(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS",
            unified_override("DEFAULT_COMPACT_SOURCE_RECORD_IDS", DEFAULT_COMPACT_SOURCE_RECORD_IDS),
        )
    )
    mark_compacted = compact_env and state.should_aggregate_source_record_ids
    fhir_only_ids = (not state.should_aggregate_source_record_ids) or mark_compacted
    node_id = str(os.getenv("HLTHPRT_IMPORT_NODE_ID") or "").strip() or None
    evidence_stage_cls = (
        None if state.serving_only_refresh else state.support_stage_class_map.get(EntityAddressEvidence)
    )
    workspace = _create_rust_unify_workspace(include_evidence=evidence_stage_cls is not None)
    should_keep_base_dir = False
    try:
        exports = await _export_unify_snapshot_inputs(database, state, workspace.export_dir)
        if exports is None:
            return False
        exit_code = await _execute_rust_unify_with_gap_fill(
            database, binary, exports, state, workspace, fhir_only_ids=fhir_only_ids, node_id=node_id
        )
        shutil.rmtree(workspace.export_dir, ignore_errors=True)
        shutil.rmtree(workspace.work_dir, ignore_errors=True)
        if exit_code == _NON_PORTABLE_EXIT_CODE:
            logger.info("Rust streaming unified materializer detected non-portable rows; falling back to SQL.")
            return False
        stats, loaded_rows = await _load_rust_stage_output(database, state, workspace.stage_dir, workspace.stats_out)
        should_keep_base_dir = _has_retained_rust_unify_artifacts(
            database,
            state,
            stats,
            workspace,
            loaded_rows=loaded_rows,
            mark_compacted=mark_compacted,
            has_npi_dates=exports.npi_dates_path is not None,
            evidence_stage_cls=evidence_stage_cls,
        )
        record_phase_timing(
            state.context, "entity-address-unified rust streaming materialize", time.monotonic() - started, loaded_rows
        )
        return True
    finally:
        if not should_keep_base_dir:
            shutil.rmtree(workspace.base_dir, ignore_errors=True)
