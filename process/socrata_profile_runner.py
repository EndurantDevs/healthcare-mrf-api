# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shared managed execution runner for CAPTCHA-free Socrata state board profile importers."""

from __future__ import annotations

import logging
import os
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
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
from process.kentucky_profile_acquisition import _reject_symlinks
from process.live_progress import enqueue_live_progress
from process.massachusetts_profile import _hash, _now
from process.massachusetts_profile_acquisition import write_new_json
from process.provider_profile_source_completion import SourceProfileCompletion
from process.provider_profile_source_store import ensure_tables
from process.socrata_license_roster import (
    SocrataRosterConfig,
    acquire_socrata_csv_pages,
    build_socrata_artifact_payload,
    capture_state_npi_snapshot,
)
from process.socrata_profile_store import SocrataProfileStore

logger = logging.getLogger(__name__)
_PERSIST_BATCH_SIZE = 500


@dataclass(frozen=True)
class SocrataRunParams:
    """Validated runtime parameters for one Socrata profile import attempt."""

    max_providers: int | None


@dataclass(frozen=True)
class SocrataRunPlan:
    """Prepared artifact directory, filtered roster cohort, and NPPES snapshot for a run."""

    directory: Path
    eligible_records: list[dict[str, Any]]
    full_cohort_records: list[dict[str, Any]]
    roster_evidence: dict[str, Any]
    snapshot: dict[str, Any]


@dataclass(frozen=True)
class SocrataRunnerConfig:
    """Wiring contract connecting one state's row parser/binder to the shared Socrata runner."""

    importer: str
    source_key: str
    jurisdiction: str
    schema_version: str
    agency: str
    roster_url: str
    coverage_scope: str
    categories: tuple[str, ...]
    error_prefix: str
    label: str
    artifact_root_env: str
    default_artifact_root: str
    socrata_config: SocrataRosterConfig
    store: SocrataProfileStore
    completion: SourceProfileCompletion
    parse_roster_fn: Callable[..., list[dict[str, Any]]]
    build_binding_context_fn: Callable[[dict[str, Any], list[dict[str, Any]]], Any]
    bind_provider_fn: Callable[..., tuple[dict[str, Any], list[dict[str, Any]]]]
    acquire_rows_fn: Callable[..., Awaitable[tuple[list[dict[str, str]], dict[str, Any]]]] | None = None
    persist_batch_size: int = _PERSIST_BATCH_SIZE


def parse_socrata_run_params(task: Mapping[str, Any], error_prefix: str) -> SocrataRunParams:
    """Validate managed run_id and optional max_providers preview limit."""
    if not isinstance(task.get("run_id"), str) or not str(task["run_id"]).strip():
        raise ValueError(f"{error_prefix}_managed_run_required")
    max_providers = task.get("max_providers")
    if max_providers is not None and (type(max_providers) is not int or max_providers <= 0):
        raise ValueError(f"{error_prefix}_limit_invalid")
    return SocrataRunParams(max_providers=max_providers)


def resolve_socrata_artifact_root(env_name: str, default_root: str, error_prefix: str) -> Path:
    """Resolve and symlink-check the artifact directory root for one Socrata importer."""
    configured = os.environ.get(env_name, default_root)
    if not configured.strip():
        raise ValueError(f"{error_prefix}_artifact_root_invalid")
    root_path = Path(configured).absolute()
    _reject_symlinks(root_path)
    return root_path


def _emit_progress(config: SocrataRunnerConfig, task: Mapping[str, Any], phase: str, done: int, total: int) -> None:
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
class _ManifestInputs:
    snapshot_sha256: str
    snapshot_row_count: int
    cohort_sha256: str
    full_cohort_licenses: int
    requested_licenses: int
    expected_current_run_id: str | None


def _source_manifest(
    config: SocrataRunnerConfig,
    task: Mapping[str, Any],
    params: SocrataRunParams,
    inputs: _ManifestInputs,
) -> dict[str, Any]:
    return {
        "control_run_id": task["run_id"],
        "expected_current_run_id": inputs.expected_current_run_id,
        "max_providers": params.max_providers,
        "resume_from": None,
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
            "source_url": config.roster_url,
            "coverage_scope": config.coverage_scope,
            "registry_generation": inputs.snapshot_sha256,
        },
    }


def _build_run_record(config: SocrataRunnerConfig, run_id: str, manifest: dict[str, Any]) -> dict[str, Any]:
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


def _prepare_artifact_directory(artifact_root: Path, run_id: str, snapshot: Mapping[str, Any]) -> Path:
    artifact_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory = artifact_root / run_id
    _reject_symlinks(directory)
    directory.mkdir(mode=0o700, exist_ok=False)
    write_new_json(directory / "snapshot.json", snapshot)
    return directory


async def _prepare_run(
    config: SocrataRunnerConfig,
    ctx: dict[str, Any],
    task: dict[str, Any],
    params: SocrataRunParams,
    artifact_root: Path,
) -> tuple[dict[str, Any], SocrataRunPlan]:
    """Capture the state NPPES snapshot, download Socrata CSV pages, and build the run plan."""
    publication = await config.store.read_publication()
    schemas = {model.__table__.schema or "mrf" for model in (NPIData, NPIDataTaxonomy, NUCCTaxonomy)}
    if len(schemas) != 1:
        raise ValueError(f"{config.error_prefix}_registry_schema_mismatch")

    async def _snapshot_progress(done: int, total: int) -> None:
        await raise_if_cancelled(ctx, task)
        _emit_progress(config, task, "registry snapshot", done, total)

    snapshot = await capture_state_npi_snapshot(config.jurisdiction, schemas.pop(), _snapshot_progress)
    snapshot_sha256 = _hash(snapshot)
    run_id = _hash([config.source_key, task["run_id"]])
    artifact_id = _hash([run_id, config.source_key])
    directory = _prepare_artifact_directory(artifact_root, run_id, snapshot)

    async def _checkpoint() -> None:
        await raise_if_cancelled(ctx, task)

    acquire_fn = config.acquire_rows_fn or acquire_socrata_csv_pages
    raw_rows, roster_evidence = await acquire_fn(
        directory,
        config.socrata_config,
        run_id=run_id,
        artifact_id=artifact_id,
        checkpoint=_checkpoint,
    )
    full_cohort_records = config.parse_roster_fn(raw_rows, evidence=roster_evidence)
    selected_records = (
        full_cohort_records[: params.max_providers] if params.max_providers is not None else full_cohort_records
    )
    manifest = _source_manifest(
        config,
        task,
        params,
        _ManifestInputs(
            snapshot_sha256=snapshot_sha256,
            snapshot_row_count=snapshot["row_count"],
            cohort_sha256=_hash([candidate["row_sha256"] for candidate in full_cohort_records]),
            full_cohort_licenses=len(full_cohort_records),
            requested_licenses=len(selected_records),
            expected_current_run_id=publication["current_run_id"] if publication else None,
        ),
    )
    plan = SocrataRunPlan(
        directory=directory,
        eligible_records=selected_records,
        full_cohort_records=full_cohort_records,
        roster_evidence=roster_evidence,
        snapshot=snapshot,
    )
    return _build_run_record(config, run_id, manifest), plan


async def _run_claimed(
    config: SocrataRunnerConfig,
    ctx: dict[str, Any],
    task: dict[str, Any],
    run_by_field: dict[str, Any],
    plan: SocrataRunPlan,
) -> dict[str, Any]:
    binding_context = config.build_binding_context_fn(plan.snapshot, plan.full_cohort_records)
    snapshot_sha256 = run_by_field["source_manifest"]["snapshot_sha256"]
    total_records = len(plan.eligible_records)
    total_facts = 0
    for batch_start in range(0, total_records, config.persist_batch_size):
        await raise_if_cancelled(ctx, task)
        chunk = plan.eligible_records[batch_start : batch_start + config.persist_batch_size]
        source_records: list[dict[str, Any]] = []
        retained_facts: list[dict[str, Any]] = []
        for offset, roster_entry in enumerate(chunk):
            source_record, provider_facts = config.bind_provider_fn(
                roster_entry,
                binding_context=binding_context,
                snapshot_sha256=snapshot_sha256,
                roster_evidence=plan.roster_evidence,
                row_number=batch_start + offset + 1,
            )
            source_records.append(source_record)
            retained_facts.extend(provider_facts)
        total_facts += len(retained_facts)
        await raise_if_cancelled(ctx, task)
        await _persist_batch(source_records, retained_facts)
        _emit_progress(config, task, "retaining", batch_start + len(chunk), total_records)
    metrics_by_name = {
        "acquisition_complete": True,
        "responses": total_records,
        "facts": total_facts,
        "page_count": plan.roster_evidence.get("page_count", 1),
    }
    artifact = build_socrata_artifact_payload(
        config=config.socrata_config,
        run_id=run_by_field["run_id"],
        source_manifest=run_by_field["source_manifest"],
        roster_evidence=plan.roster_evidence,
        metrics=metrics_by_name,
    )
    write_new_json(plan.directory / "manifest.json", artifact["metadata_json"])
    await _upsert_rows(ProviderProfileArtifact, [artifact], "artifact_id")
    await raise_if_cancelled(ctx, task)
    await config.store.update_run(run_by_field["run_id"], {"status": "validating", "metrics": metrics_by_name})
    return await config.completion.complete_run(ctx, task, run_by_field, metrics_by_name)


async def run_socrata_profile_import(
    ctx: dict[str, Any],
    task: dict[str, Any],
    config: SocrataRunnerConfig,
) -> dict[str, Any]:
    """Acquire one Socrata state board roster, bind to NPPES, and publish atomically."""
    params = parse_socrata_run_params(task, config.error_prefix)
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
