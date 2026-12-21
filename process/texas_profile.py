# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Texas Medical Board (TMB) physician and PIT profile importer."""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import click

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
from process.provider_profile_source_store import ensure_tables
from process.socrata_license_roster import (
    acquire_socrata_csv_pages,
    build_socrata_artifact_payload,
    capture_state_npi_snapshot,
    index_candidates_by_license,
)
from process.texas_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    ROSTER_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    TEXAS_SOCRATA_CONFIG,
    bind_texas_provider,
    normalize_tx_license,
    parse_texas_roster,
)
from process.texas_profile_store import CATEGORIES, IMPORTER, completion, store

logger = logging.getLogger(__name__)
_PERSIST_BATCH_SIZE = 500


@dataclass(frozen=True)
class _TexasRunParams:
    max_providers: int | None


@dataclass(frozen=True)
class _TexasRunPlan:
    directory: Path
    eligible_records: list[dict[str, Any]]
    roster_evidence: dict[str, Any]
    snapshot: dict[str, Any]


def _parse_params(task: dict[str, Any]) -> _TexasRunParams:
    if not isinstance(task.get("run_id"), str) or not task["run_id"].strip():
        raise ValueError("texas_profile_managed_run_required")
    max_providers = task.get("max_providers")
    if max_providers is not None and (type(max_providers) is not int or max_providers <= 0):
        raise ValueError("texas_profile_limit_invalid")
    return _TexasRunParams(max_providers=max_providers)


def _artifact_root() -> Path:
    configured = os.environ.get("HLTHPRT_TX_TMB_ARTIFACT_ROOT", "/work/texas-tmb")
    if not configured.strip():
        raise ValueError("texas_profile_artifact_root_invalid")
    path = Path(configured).absolute()
    _reject_symlinks(path)
    return path


def _progress(task: dict[str, Any], phase: str, done: int, total: int) -> None:
    enqueue_live_progress(
        run_id=task["run_id"],
        importer=IMPORTER,
        status="running",
        phase=phase,
        unit="license",
        done=done,
        total=total,
        pct=100 * done / total if total else 0,
        message=f"Texas profiles: {phase} {done}/{total}",
    )


def _source_manifest(
    task: dict[str, Any],
    params: _TexasRunParams,
    *,
    snapshot_sha256: str,
    snapshot_row_count: int,
    cohort_sha256: str,
    full_cohort_licenses: int,
    requested_licenses: int,
    expected_current_run_id: str | None,
) -> dict[str, Any]:
    return {
        "control_run_id": task["run_id"],
        "expected_current_run_id": expected_current_run_id,
        "max_providers": params.max_providers,
        "resume_from": None,
        "categories": list(CATEGORIES),
        "snapshot_sha256": snapshot_sha256,
        "snapshot_row_count": snapshot_row_count,
        "cohort_sha256": cohort_sha256,
        "full_cohort_licenses": full_cohort_licenses,
        "requested_licenses": requested_licenses,
        "source": {
            "source_key": SOURCE_KEY,
            "source_kind": "state_regulator",
            "jurisdiction": "TX",
            "agency": AGENCY,
            "source_url": ROSTER_URL,
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": snapshot_sha256,
        },
    }


async def _persist_batch(source_records: list[dict[str, Any]], retained_facts: list[dict[str, Any]]) -> None:
    async with db.transaction():
        await _upsert_rows(ProviderProfileSourceRecord, source_records, "record_id")
        if retained_facts:
            await _upsert_rows(ProviderProfileFact, retained_facts, "fact_id")


def _build_run_record(run_id: str, manifest: dict[str, Any]) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "source_key": SOURCE_KEY,
        "jurisdiction": "TX",
        "schema_version": SCHEMA_VERSION,
        "status": "running",
        "source_manifest": manifest,
        "metrics": {},
        "error": None,
        "started_at": _now(),
        "finished_at": None,
    }


async def _prepare_run(
    ctx: dict[str, Any],
    task: dict[str, Any],
    params: _TexasRunParams,
    artifact_root: Path,
) -> tuple[dict[str, Any], _TexasRunPlan]:
    publication = await store.read_publication()
    schemas = {model.__table__.schema or "mrf" for model in (NPIData, NPIDataTaxonomy, NUCCTaxonomy)}
    if len(schemas) != 1:
        raise ValueError("texas_profile_registry_schema_mismatch")

    async def _snapshot_progress(done: int, total: int) -> None:
        await raise_if_cancelled(ctx, task)
        _progress(task, "registry snapshot", done, total)

    snapshot = await capture_state_npi_snapshot("TX", schemas.pop(), _snapshot_progress)
    snapshot_sha256 = _hash(snapshot)
    run_id = _hash([SOURCE_KEY, task["run_id"]])
    artifact_id = _hash([run_id, SOURCE_KEY])
    artifact_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory = artifact_root / run_id
    _reject_symlinks(directory)
    directory.mkdir(mode=0o700, exist_ok=False)
    write_new_json(directory / "snapshot.json", snapshot)

    async def _checkpoint() -> None:
        await raise_if_cancelled(ctx, task)

    raw_rows, roster_evidence = await acquire_socrata_csv_pages(
        directory,
        TEXAS_SOCRATA_CONFIG,
        run_id=run_id,
        artifact_id=artifact_id,
        checkpoint=_checkpoint,
    )
    eligible_records = parse_texas_roster(raw_rows, evidence=roster_evidence)
    selected_records = (
        eligible_records[: params.max_providers] if params.max_providers is not None else eligible_records
    )
    manifest = _source_manifest(
        task,
        params,
        snapshot_sha256=snapshot_sha256,
        snapshot_row_count=snapshot["row_count"],
        cohort_sha256=_hash([candidate["row_sha256"] for candidate in eligible_records]),
        full_cohort_licenses=len(eligible_records),
        requested_licenses=len(selected_records),
        expected_current_run_id=publication["current_run_id"] if publication else None,
    )
    plan = _TexasRunPlan(
        directory=directory,
        eligible_records=selected_records,
        roster_evidence=roster_evidence,
        snapshot=snapshot,
    )
    return _build_run_record(run_id, manifest), plan


async def _run_claimed(
    ctx: dict[str, Any],
    task: dict[str, Any],
    run_by_field: dict[str, Any],
    plan: _TexasRunPlan,
) -> dict[str, Any]:
    candidates_by_license = index_candidates_by_license(plan.snapshot, normalize_tx_license)
    snapshot_sha256 = run_by_field["source_manifest"]["snapshot_sha256"]
    total_records = len(plan.eligible_records)
    total_facts = 0
    for batch_start in range(0, total_records, _PERSIST_BATCH_SIZE):
        await raise_if_cancelled(ctx, task)
        chunk = plan.eligible_records[batch_start : batch_start + _PERSIST_BATCH_SIZE]
        source_records: list[dict[str, Any]] = []
        retained_facts: list[dict[str, Any]] = []
        for offset, roster_record in enumerate(chunk):
            license_number = roster_record["identity"]["license_number"]
            source_record, facts = bind_texas_provider(
                roster_record,
                candidates=candidates_by_license.get(license_number, []),
                snapshot_sha256=snapshot_sha256,
                roster_evidence=plan.roster_evidence,
                row_number=batch_start + offset + 1,
            )
            source_records.append(source_record)
            retained_facts.extend(facts)
        total_facts += len(retained_facts)
        await raise_if_cancelled(ctx, task)
        await _persist_batch(source_records, retained_facts)
        _progress(task, "retaining", batch_start + len(chunk), total_records)
    metrics_by_name = {
        "acquisition_complete": True,
        "responses": total_records,
        "facts": total_facts,
        "page_count": plan.roster_evidence.get("page_count", 1),
    }
    artifact = build_socrata_artifact_payload(
        config=TEXAS_SOCRATA_CONFIG,
        run_id=run_by_field["run_id"],
        source_manifest=run_by_field["source_manifest"],
        roster_evidence=plan.roster_evidence,
        metrics=metrics_by_name,
    )
    write_new_json(plan.directory / "manifest.json", artifact["metadata_json"])
    await _upsert_rows(ProviderProfileArtifact, [artifact], "artifact_id")
    await raise_if_cancelled(ctx, task)
    await store.update_run(run_by_field["run_id"], {"status": "validating", "metrics": metrics_by_name})
    return await completion.complete_run(ctx, task, run_by_field, metrics_by_name)


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire active Texas TMB physician and PIT profiles, bind to NPPES, and publish atomically."""
    params = _parse_params(task)
    await raise_if_cancelled(ctx, task)
    artifact_root = _artifact_root()
    await ensure_tables()
    await completion.reconcile_failed_control_runs()
    run_by_field, plan = await _prepare_run(ctx, task, params, artifact_root)
    await raise_if_cancelled(ctx, task)
    await store.claim_run(run_by_field)
    try:
        completed = await _run_claimed(ctx, task, run_by_field, plan)
    except BaseException as error:
        await store.mark_run_failed(run_by_field["run_id"], error, ctx=ctx)
        raise
    if (ctx.get("context") or {}).get("control_run_handoff_committed") is True:
        return completed
    try:
        await store.retain_source_history(artifact_root)
    except Exception:
        logger.exception("Texas profile retention failed after completed import %s", run_by_field["run_id"])
    return completed


@click.command(help="Submit the Texas TMB physician profile cohort through the managed import API.")
def texas_tmb_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Texas profile imports require the managed import API.")
