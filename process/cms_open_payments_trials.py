# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed nationwide CMS Open Payments Research PI to ClinicalTrials.gov v2 importer."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

import click
from sqlalchemy import text

from db.models import (
    NPIData,
    ProviderProfileArtifact,
    ProviderProfileFact,
    ProviderProfileSourceRecord,
    db,
)
from process.cms_open_payments_trials_acquisition import (
    DEFAULT_MAX_PROGRAM_YEARS,
    OPEN_PAYMENTS_METASTORE_URL,
    acquire_open_payments_csvs,
    fetch_clinical_trials_batches,
)
from process.cms_open_payments_trials_rows import (
    AGENCY,
    CATEGORIES,
    COVERAGE_SCOPE,
    ERROR_PREFIX,
    IMPORTER,
    JURISDICTION,
    SCHEMA_VERSION,
    SOURCE_KEY,
    SOURCE_KIND,
    CsvStagingStats,
    FinalizedTrialsCohort,
    build_trial_record_and_facts,
    build_trials_artifact,
    cleanup_stage_db,
    fetch_candidate_npi_batch,
    fetch_staged_provider_batch,
    filter_stage_type1_npis,
    finalize_staged_cohort,
    select_candidate_nct_ids,
    stage_open_payments_csvs,
    store_verified_trials,
)
from process.cms_open_payments_trials_store import completion, store
from process.control_cancel import raise_if_cancelled
from process.florida_mqa_profile import _upsert_rows
from process.kentucky_profile_acquisition import _reject_symlinks
from process.live_progress import enqueue_live_progress
from process.massachusetts_profile import _hash, _now
from process.massachusetts_profile_acquisition import write_new_json
from process.provider_profile_source_store import ensure_tables

logger = logging.getLogger(__name__)
ARTIFACT_ROOT_ENV = "HLTHPRT_CMS_OPEN_PAYMENTS_TRIALS_ARTIFACT_ROOT"
DEFAULT_ARTIFACT_ROOT = "/work/cms-open-payments-trials"
PERSIST_BATCH_SIZE = 2_000
NPI_LOOKUP_BATCH_SIZE = 5_000
_BLOCKING_CANCEL_POLL_SECONDS = 1.0
_MAX_ALLOWED_PROGRAM_YEARS = 15
_MIN_PROGRAM_YEAR = 2013
_MAX_PROGRAM_YEAR = 2060
_RUN_ID_RE = re.compile(r"^[a-f0-9]{64}$")
_SCHEMA_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_ResultT = TypeVar("_ResultT")


@dataclass(frozen=True)
class TrialsRunParams:
    """Validated runtime parameters for one Open Payments Clinical Trials import attempt."""

    max_providers: int | None
    max_program_years: int
    program_years: tuple[int, ...] | None
    resume_from: str | None


@dataclass(frozen=True)
class TrialsRunPlan:
    """Prepared artifact directory, verified CT.gov cohort, and staging metrics."""

    directory: Path
    cohort: FinalizedTrialsCohort
    staging_stats: CsvStagingStats
    evidence_by_field: dict[str, Any]
    stage_metrics_by_name: dict[str, Any]


@dataclass(frozen=True)
class _ClaimedRunContext:
    run_id: str
    artifact_id: str
    directory: Path
    resume_dir: Path | None
    expected_current_run_id: str | None


def _artifact_root() -> Path:
    configured = os.environ.get(ARTIFACT_ROOT_ENV, DEFAULT_ARTIFACT_ROOT)
    if not configured.strip():
        raise ValueError(f"{ERROR_PREFIX}_artifact_root_invalid")
    root_path = Path(configured).absolute()
    _reject_symlinks(root_path)
    return root_path


def _parse_program_years(raw_years: Any) -> tuple[int, ...] | None:
    if raw_years is None:
        return None
    if not isinstance(raw_years, (list, tuple)) or not raw_years:
        raise ValueError(f"{ERROR_PREFIX}_program_years_invalid")
    parsed_years: list[int] = []
    for raw_year in raw_years:
        if type(raw_year) is not int or raw_year < _MIN_PROGRAM_YEAR or raw_year > _MAX_PROGRAM_YEAR:
            raise ValueError(f"{ERROR_PREFIX}_program_years_invalid")
        if raw_year not in parsed_years:
            parsed_years.append(raw_year)
    return tuple(sorted(parsed_years, reverse=True))


def parse_trials_run_params(task: Mapping[str, Any]) -> TrialsRunParams:
    """Validate managed run_id, preview limits, program year filters, and resume_from."""
    if not isinstance(task.get("run_id"), str) or not str(task["run_id"]).strip():
        raise ValueError(f"{ERROR_PREFIX}_managed_run_required")
    max_providers = task.get("max_providers")
    if max_providers is not None and (type(max_providers) is not int or max_providers <= 0):
        raise ValueError(f"{ERROR_PREFIX}_limit_invalid")
    max_program_years = task.get("max_program_years", DEFAULT_MAX_PROGRAM_YEARS)
    if type(max_program_years) is not int or max_program_years <= 0 or max_program_years > _MAX_ALLOWED_PROGRAM_YEARS:
        raise ValueError(f"{ERROR_PREFIX}_max_program_years_invalid")
    program_years = _parse_program_years(task.get("program_years"))
    resume_from = task.get("resume_from")
    if resume_from is not None:
        if not isinstance(resume_from, str) or _RUN_ID_RE.fullmatch(resume_from) is None:
            raise ValueError(f"{ERROR_PREFIX}_resume_from_invalid")
    return TrialsRunParams(
        max_providers=max_providers,
        max_program_years=max_program_years,
        program_years=program_years,
        resume_from=resume_from,
    )


def _emit_progress(task: Mapping[str, Any], phase: str, done: int, total: int) -> None:
    enqueue_live_progress(
        run_id=task["run_id"],
        importer=IMPORTER,
        status="running",
        phase=phase,
        unit="provider",
        done=done,
        total=total,
        pct=100 * done / total if total else 0,
        message=f"CMS Open Payments Clinical Trials: {phase} {done}/{total}",
    )


def _prepare_artifact_directory(artifact_root: Path, run_id: str) -> Path:
    artifact_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory = artifact_root / run_id
    _reject_symlinks(directory)
    directory.mkdir(mode=0o700, exist_ok=False)
    return directory


def _resolve_resume_directory(artifact_root: Path, resume_from: str | None) -> Path | None:
    if resume_from is None:
        return None
    resume_dir = artifact_root / resume_from
    _reject_symlinks(resume_dir)
    if not resume_dir.is_dir():
        raise ValueError(f"{ERROR_PREFIX}_resume_dir_missing")
    return resume_dir


def _npi_schema() -> str:
    schema = NPIData.__table__.schema or "mrf"
    if _SCHEMA_RE.fullmatch(schema) is None:
        raise RuntimeError(f"{ERROR_PREFIX}_schema_invalid")
    return schema


async def fetch_verified_type1_npis(candidate_npis: Sequence[int]) -> set[int]:
    """Query mrf.npi in bounded PK batches to retain only active/known Type-1 clinicians."""
    if not candidate_npis:
        return set()
    schema = _npi_schema()
    statement = text(
        f"""
        SELECT npi
          FROM {schema}.{NPIData.__tablename__}
         WHERE npi = ANY(CAST(:npis AS bigint[]))
           AND entity_type_code = 1
        """
    )
    verified_npis: set[int] = set()
    async with db.transaction() as session:
        if session is None:
            raise RuntimeError(f"{ERROR_PREFIX}_session_missing")
        for offset in range(0, len(candidate_npis), NPI_LOOKUP_BATCH_SIZE):
            batch_npis = [int(npi) for npi in candidate_npis[offset : offset + NPI_LOOKUP_BATCH_SIZE]]
            query_result = await session.execute(statement, {"npis": batch_npis})
            for row in query_result.all():
                verified_npis.add(int(row[0]))
    return verified_npis


def _initial_source_manifest(
    task: Mapping[str, Any],
    params: TrialsRunParams,
    *,
    expected_current_run_id: str | None,
) -> dict[str, Any]:
    return {
        "control_run_id": task["run_id"],
        "expected_current_run_id": expected_current_run_id,
        "max_providers": params.max_providers,
        "max_program_years": params.max_program_years,
        "program_years": list(params.program_years) if params.program_years is not None else None,
        "resume_from": params.resume_from,
        "categories": list(CATEGORIES),
        "acquisition_stage": "acquiring",
        "source": {
            "source_key": SOURCE_KEY,
            "source_kind": SOURCE_KIND,
            "jurisdiction": JURISDICTION,
            "agency": AGENCY,
            "source_url": OPEN_PAYMENTS_METASTORE_URL,
            "coverage_scope": COVERAGE_SCOPE,
        },
    }


def _source_manifest(
    task: Mapping[str, Any],
    params: TrialsRunParams,
    cohort: FinalizedTrialsCohort,
    staging_stats: CsvStagingStats,
    evidence_by_field: Mapping[str, Any],
    *,
    expected_current_run_id: str | None,
) -> dict[str, Any]:
    source_descriptor_by_field: dict[str, Any] = {
        "source_key": SOURCE_KEY,
        "source_kind": SOURCE_KIND,
        "jurisdiction": JURISDICTION,
        "agency": AGENCY,
        "source_url": evidence_by_field["source_url"],
        "coverage_scope": COVERAGE_SCOPE,
        "registry_generation": evidence_by_field["snapshot_sha256"],
        "program_years": list(evidence_by_field["program_years"]),
    }
    return {
        "control_run_id": task["run_id"],
        "expected_current_run_id": expected_current_run_id,
        "max_providers": params.max_providers,
        "resume_from": params.resume_from,
        "categories": list(CATEGORIES),
        "program_years": list(evidence_by_field["program_years"]),
        "snapshot_sha256": evidence_by_field["snapshot_sha256"],
        "snapshot_row_count": staging_stats.input_row_count,
        "cohort_sha256": cohort.cohort_sha256,
        "full_cohort_licenses": cohort.verified_provider_count,
        "requested_licenses": cohort.selected_provider_count,
        "source": source_descriptor_by_field,
    }


def _build_run_record(run_id: str, manifest_by_field: dict[str, Any]) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "source_key": SOURCE_KEY,
        "jurisdiction": JURISDICTION,
        "schema_version": SCHEMA_VERSION,
        "status": "running",
        "source_manifest": manifest_by_field,
        "metrics": {},
        "error": None,
        "started_at": _now(),
        "finished_at": None,
    }


async def _persist_batch(source_records: list[dict[str, Any]], retained_facts: list[dict[str, Any]]) -> None:
    async with db.transaction():
        await _upsert_rows(ProviderProfileSourceRecord, source_records, "record_id")
        if retained_facts:
            await _upsert_rows(ProviderProfileFact, retained_facts, "fact_id")


async def _poll_cancel_into_event(
    ctx: dict[str, Any],
    task: dict[str, Any],
    cancel_event: threading.Event,
    stop_event: asyncio.Event,
    *,
    poll_seconds: float,
) -> BaseException | None:
    while not stop_event.is_set():
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=poll_seconds)
            return None
        try:
            await raise_if_cancelled(ctx, task)
        except BaseException as cancel_error:
            cancel_event.set()
            return cancel_error
    return None


async def _run_blocking_cancellable(
    ctx: dict[str, Any],
    task: dict[str, Any],
    worker_fn: Callable[..., _ResultT],
    /,
    *args: Any,
    pass_cancel_event: bool = False,
    poll_seconds: float = _BLOCKING_CANCEL_POLL_SECONDS,
    **kwargs: Any,
) -> _ResultT:
    """Offload synchronous CSV/SQLite work to a worker thread while polling cooperative cancellation."""
    await raise_if_cancelled(ctx, task)
    cancel_event = threading.Event()
    stop_event = asyncio.Event()
    call_kwargs = {**kwargs, "cancel_event": cancel_event} if pass_cancel_event else kwargs
    monitor_task = asyncio.create_task(
        _poll_cancel_into_event(ctx, task, cancel_event, stop_event, poll_seconds=poll_seconds)
    )
    monitor_error: BaseException | None = None
    try:
        worker_output = await asyncio.to_thread(worker_fn, *args, **call_kwargs)
    except asyncio.CancelledError:
        cancel_event.set()
        raise
    finally:
        stop_event.set()
        with contextlib.suppress(asyncio.CancelledError):
            monitor_error = await monitor_task
    if monitor_error is not None:
        raise monitor_error
    return worker_output


async def _filter_stage_by_type1(stage_db_path: Path, ctx: dict[str, Any], task: dict[str, Any]) -> tuple[int, int]:
    verified_npis: list[int] = []
    after_npi: int | None = None
    while True:
        candidate_chunk = await _run_blocking_cancellable(
            ctx,
            task,
            fetch_candidate_npi_batch,
            stage_db_path,
            after_npi=after_npi,
            batch_size=NPI_LOOKUP_BATCH_SIZE,
        )
        if not candidate_chunk:
            break
        after_npi = candidate_chunk[-1]
        await raise_if_cancelled(ctx, task)
        matched_set = await fetch_verified_type1_npis(candidate_chunk)
        verified_npis.extend(sorted(matched_set))
    return await _run_blocking_cancellable(
        ctx,
        task,
        filter_stage_type1_npis,
        stage_db_path,
        verified_npis,
        pass_cancel_event=True,
    )


def _build_stage_metrics(
    staging_stats: CsvStagingStats,
    type1_counts: tuple[int, int],
    verified_link_counts: tuple[int, int],
    ctgov_metrics_by_name: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "input_rows": staging_stats.input_row_count,
        "rows_without_valid_nct": staging_stats.rows_without_valid_nct,
        "rows_without_valid_npi": staging_stats.rows_without_valid_npi,
        "invalid_npi_tokens": staging_stats.invalid_npi_tokens,
        "candidate_npis": staging_stats.candidate_npi_count,
        "type1_candidate_npis": type1_counts[0],
        "excluded_non_type1_npis": type1_counts[1],
        "verified_links": verified_link_counts[0],
        "pruned_unverified_links": verified_link_counts[1],
        **ctgov_metrics_by_name,
    }


async def _stage_and_verify_trials(
    directory: Path,
    csv_inputs: list[tuple[int, Path]],
    params: TrialsRunParams,
    resume_dir: Path | None,
    ctx: dict[str, Any],
    task: dict[str, Any],
) -> tuple[FinalizedTrialsCohort, CsvStagingStats, dict[str, Any]]:
    """Stage CSV rows into SQLite off the event loop, restrict to Type-1 NPIs, and enrich via CT.gov v2."""

    async def _checkpoint() -> None:
        await raise_if_cancelled(ctx, task)

    stage_db_path = directory / "cohort_stage.sqlite3"
    staging_stats = await _run_blocking_cancellable(
        ctx, task, stage_open_payments_csvs, csv_inputs, stage_db_path, pass_cancel_event=True
    )
    type1_counts = await _filter_stage_by_type1(stage_db_path, ctx, task)
    preview_cap = max(params.max_providers * 2, params.max_providers + 25) if params.max_providers is not None else None
    candidate_nct_ids = await _run_blocking_cancellable(
        ctx, task, select_candidate_nct_ids, stage_db_path, preview_provider_cap=preview_cap
    )
    resume_ctgov_dir = resume_dir / "ctgov_batches" if resume_dir is not None else None
    verified_trials_by_nct, ctgov_metrics_by_name = await fetch_clinical_trials_batches(
        candidate_nct_ids,
        cache_dir=directory / "ctgov_batches",
        resume_cache_dir=resume_ctgov_dir,
        checkpoint=_checkpoint,
    )
    verified_link_counts = await _run_blocking_cancellable(
        ctx, task, store_verified_trials, stage_db_path, verified_trials_by_nct, pass_cancel_event=True
    )
    cohort = await _run_blocking_cancellable(
        ctx, task, finalize_staged_cohort, stage_db_path, max_providers=params.max_providers, pass_cancel_event=True
    )
    stage_metrics_by_name = _build_stage_metrics(
        staging_stats, type1_counts, verified_link_counts, ctgov_metrics_by_name
    )
    return cohort, staging_stats, stage_metrics_by_name


async def _acquire_and_stage_plan(
    ctx: dict[str, Any],
    task: dict[str, Any],
    params: TrialsRunParams,
    run_by_field: dict[str, Any],
    run_context: _ClaimedRunContext,
) -> TrialsRunPlan:
    """Acquire CSVs, verify cohort in disk-backed SQLite, and persist the finalized run manifest."""

    async def _checkpoint() -> None:
        await raise_if_cancelled(ctx, task)

    acquired_files, evidence_by_field = await acquire_open_payments_csvs(
        run_context.directory,
        run_id=run_context.run_id,
        artifact_id=run_context.artifact_id,
        max_program_years=params.max_program_years,
        program_years=params.program_years,
        resume_dir=run_context.resume_dir,
        checkpoint=_checkpoint,
    )
    await raise_if_cancelled(ctx, task)
    csv_inputs = [(acquired_file.program_year, acquired_file.path) for acquired_file in acquired_files]
    cohort, staging_stats, stage_metrics_by_name = await _stage_and_verify_trials(
        run_context.directory,
        csv_inputs,
        params,
        run_context.resume_dir,
        ctx,
        task,
    )
    manifest_by_field = _source_manifest(
        task,
        params,
        cohort,
        staging_stats,
        evidence_by_field,
        expected_current_run_id=run_context.expected_current_run_id,
    )
    await store.finalize_manifest(run_context.run_id, manifest_by_field)
    run_by_field["source_manifest"] = manifest_by_field
    return TrialsRunPlan(
        directory=run_context.directory,
        cohort=cohort,
        staging_stats=staging_stats,
        evidence_by_field=evidence_by_field,
        stage_metrics_by_name=stage_metrics_by_name,
    )


async def _persist_staged_providers(
    ctx: dict[str, Any],
    task: dict[str, Any],
    plan: TrialsRunPlan,
) -> tuple[int, int, int]:
    total_records = plan.cohort.selected_provider_count
    processed_records = 0
    total_facts = 0
    capped_providers = 0
    after_npi: int | None = None
    while processed_records < total_records:
        remaining = total_records - processed_records
        chunk = await _run_blocking_cancellable(
            ctx,
            task,
            fetch_staged_provider_batch,
            plan.cohort.stage_db_path,
            after_npi=after_npi,
            batch_size=min(PERSIST_BATCH_SIZE, remaining),
        )
        if not chunk:
            break
        after_npi = int(chunk[-1]["npi"])
        source_records: list[dict[str, Any]] = []
        retained_facts: list[dict[str, Any]] = []
        for provider_entry in chunk:
            source_record_by_field, provider_facts = build_trial_record_and_facts(
                provider_entry,
                evidence_by_field=plan.evidence_by_field,
            )
            source_records.append(source_record_by_field)
            retained_facts.extend(provider_facts)
            if provider_entry["is_capped"]:
                capped_providers += 1
        processed_records += len(chunk)
        total_facts += len(retained_facts)
        await raise_if_cancelled(ctx, task)
        await _persist_batch(source_records, retained_facts)
        _emit_progress(task, "retaining", processed_records, total_records)
    return processed_records, total_facts, capped_providers


async def _run_claimed(
    ctx: dict[str, Any],
    task: dict[str, Any],
    run_by_field: dict[str, Any],
    plan: TrialsRunPlan,
) -> dict[str, Any]:
    processed_records, total_facts, capped_providers = await _persist_staged_providers(ctx, task, plan)
    metrics_by_name = {
        "acquisition_complete": True,
        "responses": processed_records,
        "facts": total_facts,
        "capped_providers": capped_providers,
        **plan.stage_metrics_by_name,
    }
    artifact_by_field = build_trials_artifact(
        run_id=run_by_field["run_id"],
        source_manifest=run_by_field["source_manifest"],
        evidence_by_field=plan.evidence_by_field,
        metrics_by_name=metrics_by_name,
    )
    write_new_json(plan.directory / "manifest.json", artifact_by_field["metadata_json"])
    await _upsert_rows(ProviderProfileArtifact, [artifact_by_field], "artifact_id")
    await raise_if_cancelled(ctx, task)
    await store.update_run(run_by_field["run_id"], {"status": "validating", "metrics": metrics_by_name})
    return await completion.complete_run(ctx, task, run_by_field, metrics_by_name)


async def _claim_trials_run(
    ctx: dict[str, Any],
    task: dict[str, Any],
    params: TrialsRunParams,
    artifact_root: Path,
) -> tuple[dict[str, Any], str, Path | None, str | None]:
    publication = await store.read_publication()
    expected_current_run_id = publication["current_run_id"] if publication else None
    if params.resume_from is not None:
        await store.read_resume_run(
            params.resume_from,
            max_providers=params.max_providers,
            expected_current_run_id=expected_current_run_id,
        )
    resume_dir = _resolve_resume_directory(artifact_root, params.resume_from)
    run_id = _hash([SOURCE_KEY, task["run_id"]])
    artifact_id = _hash([run_id, SOURCE_KEY])
    initial_manifest = _initial_source_manifest(
        task,
        params,
        expected_current_run_id=expected_current_run_id,
    )
    run_by_field = _build_run_record(run_id, initial_manifest)
    await raise_if_cancelled(ctx, task)
    await store.claim_run(run_by_field)
    return run_by_field, artifact_id, resume_dir, expected_current_run_id


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Claim run, acquire CMS Open Payments CSVs, verify with ClinicalTrials.gov v2, and publish atomically."""
    params = parse_trials_run_params(task)
    await raise_if_cancelled(ctx, task)
    artifact_root = _artifact_root()
    await ensure_tables()
    await completion.reconcile_failed_control_runs()
    run_by_field, artifact_id, resume_dir, expected_current_run_id = await _claim_trials_run(
        ctx,
        task,
        params,
        artifact_root,
    )
    directory: Path | None = None
    try:
        directory = _prepare_artifact_directory(artifact_root, run_by_field["run_id"])
        run_context = _ClaimedRunContext(
            run_id=run_by_field["run_id"],
            artifact_id=artifact_id,
            directory=directory,
            resume_dir=resume_dir,
            expected_current_run_id=expected_current_run_id,
        )
        plan = await _acquire_and_stage_plan(ctx, task, params, run_by_field, run_context)
        completed = await _run_claimed(ctx, task, run_by_field, plan)
    except BaseException as error:
        await store.mark_run_failed(run_by_field["run_id"], error, ctx=ctx)
        raise
    finally:
        if directory is not None:
            cleanup_stage_db(directory / "cohort_stage.sqlite3")
    if (ctx.get("context") or {}).get("control_run_handoff_committed") is True:
        return completed
    try:
        await store.retain_source_history(artifact_root)
    except Exception:
        logger.exception(
            "CMS Open Payments Clinical Trials retention failed after completed import %s",
            run_by_field["run_id"],
        )
    return completed


@click.command(help="Submit the CMS Open Payments Clinical Trials cohort through the managed import API.")
def cms_open_payments_trials_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("CMS Open Payments Clinical Trials imports require the managed import API.")
