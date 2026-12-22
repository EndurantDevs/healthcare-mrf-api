# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shared managed execution runner for resumable HTTP/HTML state board profile importers."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from db.models import (
    NPIData,
    NPIDataTaxonomy,
    NUCCTaxonomy,
    ProviderProfileArtifact,
    ProviderProfileFact,
    ProviderProfileSourceRecord,
    db,
)
from process.control_cancel import raise_if_cancelled
from process.florida_mqa_profile import _upsert_rows
from process.http_profile_acquisition import (
    HttpProfileAcquisitionConfig,
    HttpProfileFetcher,
    _RequestPacer,
    acquire_http_profile_chunk,
    build_http_license_cohort,
    create_http_session,
    read_retained_json,
    resolve_http_concurrency,
)
from process.kentucky_profile_acquisition import _reject_symlinks
from process.live_progress import enqueue_live_progress
from process.massachusetts_profile import _hash, _now, _selected_roots
from process.massachusetts_profile_acquisition import encoded_json, write_new_json
from process.provider_profile_source_completion import SourceProfileCompletion
from process.provider_profile_source_store import RUN_ID_PATTERN, ensure_tables
from process.socrata_license_roster import MAX_SNAPSHOT_BYTES, capture_state_npi_snapshot
from process.socrata_profile_runner import resolve_socrata_artifact_root
from process.socrata_profile_store import SocrataProfileStore

logger = logging.getLogger(__name__)
_DEFAULT_CHUNK_SIZE = 250


@dataclass(frozen=True)
class HttpRunParams:
    """Validated runtime parameters for one HTTP state-profile import attempt."""

    max_providers: int | None
    resume_from: str | None


@dataclass(frozen=True)
class HttpRunPlan:
    """Prepared artifact directory, frozen NPPES cohort, and optional prior cache for a run."""

    directory: Path
    retained_profiles_dir: Path | None
    selected_roots: list[dict[str, Any]]
    cohort: dict[str, Any]
    snapshot: dict[str, Any]


@dataclass(frozen=True)
class HttpProfileRunnerConfig:
    """Wiring contract connecting one HTML state board parser/binder to the shared runner."""

    importer: str
    source_key: str
    jurisdiction: str
    schema_version: str
    agency: str
    source_url: str
    coverage_scope: str
    categories: tuple[str, ...]
    error_prefix: str
    label: str
    artifact_root_env: str
    default_artifact_root: str
    acquisition_config: HttpProfileAcquisitionConfig
    store: SocrataProfileStore
    completion: SourceProfileCompletion
    normalize_license_fn: Callable[[Any], str | None]
    make_fetcher_fn: Callable[[], HttpProfileFetcher]
    bind_response_fn: Callable[..., tuple[dict[str, Any], list[dict[str, Any]]]]
    chunk_size: int = _DEFAULT_CHUNK_SIZE


def parse_http_run_params(task: Mapping[str, Any], error_prefix: str) -> HttpRunParams:
    """Validate managed run_id, optional max_providers limit, and optional resume_from run_id."""
    if not isinstance(task.get("run_id"), str) or not str(task["run_id"]).strip():
        raise ValueError(f"{error_prefix}_managed_run_required")
    max_providers = task.get("max_providers")
    if max_providers is not None and (type(max_providers) is not int or max_providers <= 0):
        raise ValueError(f"{error_prefix}_limit_invalid")
    resume_from = task.get("resume_from")
    if resume_from is not None and (not isinstance(resume_from, str) or not RUN_ID_PATTERN.fullmatch(resume_from)):
        raise ValueError(f"{error_prefix}_resume_id_invalid")
    return HttpRunParams(max_providers=max_providers, resume_from=resume_from)


def _emit_progress(
    config: HttpProfileRunnerConfig,
    task: dict[str, Any],
    phase: str,
    done: int,
    total: int,
) -> None:
    enqueue_live_progress(
        run_id=task["run_id"],
        importer=config.importer,
        status="running",
        phase=phase,
        unit="license",
        done=done,
        total=total,
        pct=100 * done / total if total else 0,
        message=f"{config.label} profiles: {phase} {done}/{total}",
    )


@dataclass(frozen=True)
class _HttpManifestInputs:
    snapshot_sha256: str
    snapshot_row_count: int
    cohort_sha256: str
    full_cohort_licenses: int
    requested_licenses: int
    expected_current_run_id: str | None


def _build_manifest(
    config: HttpProfileRunnerConfig,
    task: Mapping[str, Any],
    params: HttpRunParams,
    inputs: _HttpManifestInputs,
) -> dict[str, Any]:
    return {
        "control_run_id": task["run_id"],
        "expected_current_run_id": inputs.expected_current_run_id,
        "max_providers": params.max_providers,
        "resume_from": params.resume_from,
        "categories": list(config.categories),
        "snapshot_sha256": inputs.snapshot_sha256,
        "snapshot_row_count": inputs.snapshot_row_count,
        "cohort_sha256": inputs.cohort_sha256,
        "full_cohort_licenses": inputs.full_cohort_licenses,
        "requested_licenses": inputs.requested_licenses,
        "source": {
            "source_key": config.source_key,
            "source_kind": "state_regulator",
            "jurisdiction": config.jurisdiction,
            "agency": config.agency,
            "source_url": config.source_url,
            "coverage_scope": config.coverage_scope,
            "registry_generation": inputs.snapshot_sha256,
        },
    }


def _build_run_record(config: HttpProfileRunnerConfig, run_id: str, manifest: dict[str, Any]) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "source_key": config.source_key,
        "jurisdiction": config.jurisdiction,
        "schema_version": config.schema_version,
        "status": "running",
        "source_manifest": manifest,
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


def _load_resumed_inputs(
    config: HttpProfileRunnerConfig,
    artifact_root: Path,
    resume_from: str,
    previous_manifest: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, Any], Path]:
    prior_dir = artifact_root / resume_from
    _reject_symlinks(prior_dir)
    snapshot = read_retained_json(
        prior_dir / "snapshot.json",
        max_bytes=MAX_SNAPSHOT_BYTES,
        error_prefix=config.error_prefix,
    )
    cohort = read_retained_json(
        prior_dir / "cohort.json",
        max_bytes=MAX_SNAPSHOT_BYTES,
        error_prefix=config.error_prefix,
    )
    if _hash(snapshot) != previous_manifest["snapshot_sha256"] or _hash(cohort) != previous_manifest["cohort_sha256"]:
        raise ValueError(f"{config.error_prefix}_resume_cohort_changed")
    retained_profiles_dir = prior_dir / "profiles"
    _reject_symlinks(retained_profiles_dir)
    return snapshot, cohort, retained_profiles_dir


async def _capture_fresh_inputs(
    config: HttpProfileRunnerConfig,
    ctx: dict[str, Any],
    task: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    schemas = {model.__table__.schema or "mrf" for model in (NPIData, NPIDataTaxonomy, NUCCTaxonomy)}
    if len(schemas) != 1:
        raise ValueError(f"{config.error_prefix}_registry_schema_mismatch")

    async def _snapshot_progress(done: int, total: int) -> None:
        await raise_if_cancelled(ctx, task)
        _emit_progress(config, task, "registry snapshot", done, total)

    snapshot = await capture_state_npi_snapshot(config.jurisdiction, schemas.pop(), _snapshot_progress)
    cohort = build_http_license_cohort(
        snapshot,
        config=config.acquisition_config,
        normalize_license_fn=config.normalize_license_fn,
    )
    return snapshot, cohort


async def _prepare_run(
    config: HttpProfileRunnerConfig,
    ctx: dict[str, Any],
    task: dict[str, Any],
    params: HttpRunParams,
    artifact_root: Path,
) -> tuple[dict[str, Any], HttpRunPlan]:
    """Prepare the frozen NPPES cohort (fresh or resumed) and write run artifacts."""
    publication = await config.store.read_publication()
    expected_current_run_id = publication["current_run_id"] if publication else None
    retained_profiles_dir: Path | None = None
    if params.resume_from is not None:
        previous_run = await config.store.read_resume_run(
            params.resume_from,
            max_providers=params.max_providers,
            expected_current_run_id=expected_current_run_id,
        )
        snapshot, cohort, retained_profiles_dir = _load_resumed_inputs(
            config,
            artifact_root,
            params.resume_from,
            previous_run["source_manifest"],
        )
    else:
        snapshot, cohort = await _capture_fresh_inputs(config, ctx, task)
    selected_roots = _selected_roots(cohort, params.max_providers)
    run_id = _hash([config.source_key, task["run_id"]])
    artifact_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory = artifact_root / run_id
    _reject_symlinks(directory)
    directory.mkdir(mode=0o700, exist_ok=False)
    write_new_json(directory / "snapshot.json", snapshot)
    write_new_json(directory / "cohort.json", cohort)
    manifest = _build_manifest(
        config,
        task,
        params,
        _HttpManifestInputs(
            snapshot_sha256=_hash(snapshot),
            snapshot_row_count=snapshot["row_count"],
            cohort_sha256=_hash(cohort),
            full_cohort_licenses=len(cohort["roots"]),
            requested_licenses=len(selected_roots),
            expected_current_run_id=expected_current_run_id,
        ),
    )
    plan = HttpRunPlan(
        directory=directory,
        retained_profiles_dir=retained_profiles_dir,
        selected_roots=selected_roots,
        cohort=cohort,
        snapshot=snapshot,
    )
    return _build_run_record(config, run_id, manifest), plan


def _build_http_artifact_payload(
    config: HttpProfileRunnerConfig,
    run_id: str,
    source_manifest: Mapping[str, Any],
    metrics: Mapping[str, Any],
) -> dict[str, Any]:
    bundle_by_field = {
        "schema_version": config.schema_version,
        "run_id": run_id,
        "source_manifest": dict(source_manifest),
        "acquisition": dict(metrics),
    }
    encoded = encoded_json(bundle_by_field)
    return {
        "artifact_id": _hash([run_id, config.source_key]),
        "run_id": run_id,
        "source_key": config.source_key,
        "file_name": "manifest.json",
        "source_url": config.source_url,
        "category": "profile",
        "content_sha256": hashlib.sha256(encoded).hexdigest(),
        "content_bytes": len(encoded),
        "header": None,
        "downloaded_at": datetime.now(timezone.utc).replace(tzinfo=None),
        "metadata_json": bundle_by_field,
    }


def _bind_chunk_pairs(
    config: HttpProfileRunnerConfig,
    pairs: list[tuple[dict[str, Any], dict[str, Any]]],
    *,
    run_id: str,
    artifact_id: str,
    snapshot_sha256: str,
    chunk_start: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    source_records: list[dict[str, Any]] = []
    retained_facts: list[dict[str, Any]] = []
    for offset, (root, response_envelope) in enumerate(pairs):
        source_record, provider_facts = config.bind_response_fn(
            root,
            response_envelope,
            run_id=run_id,
            artifact_id=artifact_id,
            snapshot_sha256=snapshot_sha256,
            row_number=chunk_start + offset + 1,
        )
        source_records.append(source_record)
        retained_facts.extend(provider_facts)
    return source_records, retained_facts


async def _acquire_and_persist_chunks(
    config: HttpProfileRunnerConfig,
    ctx: dict[str, Any],
    task: dict[str, Any],
    run_by_field: dict[str, Any],
    plan: HttpRunPlan,
) -> dict[str, Any]:
    """Fetch or reuse profile HTML chunks concurrently and persist each chunk atomically."""
    run_id = run_by_field["run_id"]
    artifact_id = _hash([run_id, config.source_key])
    snapshot_sha256 = run_by_field["source_manifest"]["snapshot_sha256"]
    concurrency = resolve_http_concurrency(config.acquisition_config)
    semaphore = asyncio.Semaphore(concurrency)
    pacer = _RequestPacer(config.acquisition_config.request_interval_seconds)
    fetcher = config.make_fetcher_fn()
    total_roots = len(plan.selected_roots)
    totals_by_name = {"facts": 0, "fetched": 0, "reused": 0}
    session_ctx = (
        contextlib.nullcontext(None)
        if config.acquisition_config.isolate_worker_sessions
        else create_http_session(config.acquisition_config, concurrency)
    )
    async with session_ctx as session:
        for chunk_start in range(0, total_roots, config.chunk_size):
            await raise_if_cancelled(ctx, task)
            roots_chunk = plan.selected_roots[chunk_start : chunk_start + config.chunk_size]
            pairs, fetched_count, reused_count = await acquire_http_profile_chunk(
                roots_chunk,
                plan.directory / "profiles",
                config=config.acquisition_config,
                session=session,
                fetcher=fetcher,
                semaphore=semaphore,
                pacer=pacer,
                retained_dir=plan.retained_profiles_dir,
            )
            totals_by_name["fetched"] += fetched_count
            totals_by_name["reused"] += reused_count
            source_records, retained_facts = _bind_chunk_pairs(
                config,
                pairs,
                run_id=run_id,
                artifact_id=artifact_id,
                snapshot_sha256=snapshot_sha256,
                chunk_start=chunk_start,
            )
            totals_by_name["facts"] += len(retained_facts)
            await raise_if_cancelled(ctx, task)
            await _persist_batch(source_records, retained_facts)
            _emit_progress(config, task, "acquiring", chunk_start + len(roots_chunk), total_roots)
    return {
        "acquisition_complete": True,
        "responses": total_roots,
        "facts": totals_by_name["facts"],
        "fetched_responses": totals_by_name["fetched"],
        "reused_responses": totals_by_name["reused"],
    }


async def _run_claimed(
    config: HttpProfileRunnerConfig,
    ctx: dict[str, Any],
    task: dict[str, Any],
    run_by_field: dict[str, Any],
    plan: HttpRunPlan,
) -> dict[str, Any]:
    """Execute acquisition, write the manifest artifact, and run managed publication validation."""
    run_id = run_by_field["run_id"]
    metrics_by_name = await _acquire_and_persist_chunks(config, ctx, task, run_by_field, plan)
    artifact = _build_http_artifact_payload(config, run_id, run_by_field["source_manifest"], metrics_by_name)
    write_new_json(plan.directory / "manifest.json", artifact["metadata_json"])
    await _upsert_rows(ProviderProfileArtifact, [artifact], "artifact_id")
    await raise_if_cancelled(ctx, task)
    await config.store.update_run(run_id, {"status": "validating", "metrics": metrics_by_name})
    return await config.completion.complete_run(ctx, task, run_by_field, metrics_by_name)


async def run_http_profile_import(
    ctx: dict[str, Any],
    task: dict[str, Any],
    config: HttpProfileRunnerConfig,
) -> dict[str, Any]:
    """Acquire public HTTP state board profiles with chunked persistence and atomic publication."""
    params = parse_http_run_params(task, config.error_prefix)
    await raise_if_cancelled(ctx, task)
    artifact_root = resolve_socrata_artifact_root(
        config.artifact_root_env,
        config.default_artifact_root,
        config.error_prefix,
    )
    await ensure_tables()
    await config.completion.reconcile_failed_control_runs()
    run_by_field, plan = await _prepare_run(config, ctx, task, params, artifact_root)
    await raise_if_cancelled(ctx, task)
    await config.store.claim_run(run_by_field)
    try:
        completed = await _run_claimed(config, ctx, task, run_by_field, plan)
    except BaseException as error:
        await config.store.mark_run_failed(run_by_field["run_id"], error, ctx=ctx)
        raise
    if (ctx.get("context") or {}).get("control_run_handoff_committed") is True:
        return completed
    try:
        await config.store.retain_source_history(artifact_root)
    except Exception:
        logger.exception("%s profile retention failed after completed import %s", config.label, run_by_field["run_id"])
    return completed
