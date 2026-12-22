# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed nationwide CMS Medicare Order and Referring profile importer."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import click

from db.models import ProviderProfileArtifact, ProviderProfileFact, ProviderProfileSourceRecord, db
from process.cms_order_referring_rows import (
    AGENCY,
    CATEGORIES,
    COVERAGE_SCOPE,
    ERROR_PREFIX,
    IMPORTER,
    JURISDICTION,
    SCHEMA_VERSION,
    SOURCE_KEY,
    SOURCE_KIND,
    StagedOrderReferringCohort,
    acquire_order_referring_csv,
    build_order_referring_artifact,
    build_order_referring_record_and_fact,
    iter_staged_cohort_batches,
    stage_order_referring_csv,
)
from process.cms_order_referring_store import completion, store
from process.control_cancel import raise_if_cancelled
from process.florida_mqa_profile import _upsert_rows
from process.kentucky_profile_acquisition import _reject_symlinks
from process.live_progress import enqueue_live_progress
from process.massachusetts_profile import _hash, _now
from process.massachusetts_profile_acquisition import write_new_json
from process.provider_profile_source_store import ensure_tables

logger = logging.getLogger(__name__)
ARTIFACT_ROOT_ENV = "HLTHPRT_CMS_ORDER_REFERRING_ARTIFACT_ROOT"
DEFAULT_ARTIFACT_ROOT = "/work/cms-order-referring"
PERSIST_BATCH_SIZE = 5_000


@dataclass(frozen=True)
class OrderReferringRunParams:
    """Validated runtime parameters for one CMS Order and Referring import attempt."""

    max_providers: int | None


@dataclass(frozen=True)
class OrderReferringRunPlan:
    """Prepared artifact directory, downloaded CSV metadata, and disk-staged provider cohort."""

    directory: Path
    selected_count: int
    cohort: StagedOrderReferringCohort
    evidence_by_field: dict[str, Any]


def _artifact_root() -> Path:
    configured = os.environ.get(ARTIFACT_ROOT_ENV, DEFAULT_ARTIFACT_ROOT)
    if not configured.strip():
        raise ValueError(f"{ERROR_PREFIX}_artifact_root_invalid")
    root_path = Path(configured).absolute()
    _reject_symlinks(root_path)
    return root_path


def parse_order_referring_params(task: Mapping[str, Any]) -> OrderReferringRunParams:
    """Validate managed run_id and optional max_providers preview limit."""
    if not isinstance(task.get("run_id"), str) or not str(task["run_id"]).strip():
        raise ValueError(f"{ERROR_PREFIX}_managed_run_required")
    max_providers = task.get("max_providers")
    if max_providers is not None and (type(max_providers) is not int or max_providers <= 0):
        raise ValueError(f"{ERROR_PREFIX}_limit_invalid")
    return OrderReferringRunParams(max_providers=max_providers)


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
        message=f"CMS Order & Referring: {phase} {done}/{total}",
    )


def _prepare_artifact_directory(artifact_root: Path, run_id: str) -> Path:
    artifact_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory = artifact_root / run_id
    _reject_symlinks(directory)
    directory.mkdir(mode=0o700, exist_ok=False)
    return directory


def _source_manifest(
    task: Mapping[str, Any],
    params: OrderReferringRunParams,
    cohort: StagedOrderReferringCohort,
    evidence_by_field: Mapping[str, Any],
    *,
    selected_count: int,
    expected_current_run_id: str | None,
) -> dict[str, Any]:
    source_descriptor_by_field: dict[str, Any] = {
        "source_key": SOURCE_KEY,
        "source_kind": SOURCE_KIND,
        "jurisdiction": JURISDICTION,
        "agency": AGENCY,
        "source_url": evidence_by_field["source_url"],
        "coverage_scope": COVERAGE_SCOPE,
        "registry_generation": evidence_by_field["content_sha256"],
    }
    if evidence_by_field.get("dataset_id"):
        source_descriptor_by_field["dataset_id"] = evidence_by_field["dataset_id"]
    if evidence_by_field.get("catalog_modified"):
        source_descriptor_by_field["catalog_modified"] = evidence_by_field["catalog_modified"]
    return {
        "control_run_id": task["run_id"],
        "expected_current_run_id": expected_current_run_id,
        "max_providers": params.max_providers,
        "resume_from": None,
        "categories": list(CATEGORIES),
        "snapshot_sha256": evidence_by_field["content_sha256"],
        "snapshot_row_count": cohort.input_row_count,
        "cohort_sha256": cohort.cohort_sha256,
        "full_cohort_licenses": cohort.unique_npi_count,
        "requested_licenses": selected_count,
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


async def _prepare_run(
    ctx: dict[str, Any],
    task: dict[str, Any],
    params: OrderReferringRunParams,
    artifact_root: Path,
) -> tuple[dict[str, Any], OrderReferringRunPlan]:
    publication = await store.read_publication()
    run_id = _hash([SOURCE_KEY, task["run_id"]])
    artifact_id = _hash([run_id, SOURCE_KEY])
    directory = _prepare_artifact_directory(artifact_root, run_id)

    async def _checkpoint() -> None:
        await raise_if_cancelled(ctx, task)

    csv_path, evidence_by_field = await acquire_order_referring_csv(
        directory,
        run_id=run_id,
        artifact_id=artifact_id,
        checkpoint=_checkpoint,
    )
    await raise_if_cancelled(ctx, task)
    cohort = stage_order_referring_csv(csv_path, directory / "cohort_stage.sqlite3")
    selected_count = (
        min(params.max_providers, cohort.unique_npi_count)
        if params.max_providers is not None
        else cohort.unique_npi_count
    )
    manifest_by_field = _source_manifest(
        task,
        params,
        cohort,
        evidence_by_field,
        selected_count=selected_count,
        expected_current_run_id=publication["current_run_id"] if publication else None,
    )
    plan = OrderReferringRunPlan(
        directory=directory,
        selected_count=selected_count,
        cohort=cohort,
        evidence_by_field=evidence_by_field,
    )
    return _build_run_record(run_id, manifest_by_field), plan


async def _run_claimed(
    ctx: dict[str, Any],
    task: dict[str, Any],
    run_by_field: dict[str, Any],
    plan: OrderReferringRunPlan,
) -> dict[str, Any]:
    total_records = plan.selected_count
    processed_records = 0
    total_facts = 0
    for chunk in iter_staged_cohort_batches(
        plan.cohort.stage_db_path,
        batch_size=PERSIST_BATCH_SIZE,
        limit=total_records,
    ):
        await raise_if_cancelled(ctx, task)
        source_records: list[dict[str, Any]] = []
        retained_facts: list[dict[str, Any]] = []
        for offset, provider_entry in enumerate(chunk):
            source_record_by_field, fact_by_field = build_order_referring_record_and_fact(
                provider_entry,
                evidence_by_field=plan.evidence_by_field,
                row_number=processed_records + offset + 1,
            )
            source_records.append(source_record_by_field)
            retained_facts.append(fact_by_field)
        processed_records += len(chunk)
        total_facts += len(retained_facts)
        await raise_if_cancelled(ctx, task)
        await _persist_batch(source_records, retained_facts)
        _emit_progress(task, "retaining", processed_records, total_records)
    metrics_by_name = {
        "acquisition_complete": True,
        "responses": processed_records,
        "facts": total_facts,
        "input_rows": plan.cohort.input_row_count,
        "invalid_npi_rows": plan.cohort.invalid_npi_rows,
        "duplicate_npi_rows": plan.cohort.duplicate_npi_rows,
    }
    artifact_by_field = build_order_referring_artifact(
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


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire CMS Order and Referring CSV, stage in bounded SQLite, and publish atomically."""
    params = parse_order_referring_params(task)
    await raise_if_cancelled(ctx, task)
    artifact_root = _artifact_root()
    await ensure_tables()
    await completion.reconcile_failed_control_runs()
    run_by_field, plan = await _prepare_run(ctx, task, params, artifact_root)
    try:
        await raise_if_cancelled(ctx, task)
        await store.claim_run(run_by_field)
        try:
            completed = await _run_claimed(ctx, task, run_by_field, plan)
        except BaseException as error:
            await store.mark_run_failed(run_by_field["run_id"], error, ctx=ctx)
            raise
    finally:
        plan.cohort.stage_db_path.unlink(missing_ok=True)
    if (ctx.get("context") or {}).get("control_run_handoff_committed") is True:
        return completed
    try:
        await store.retain_source_history(artifact_root)
    except Exception:
        logger.exception("CMS Order & Referring retention failed after completed import %s", run_by_field["run_id"])
    return completed


@click.command(help="Submit the CMS Order & Referring cohort through the managed import API.")
def cms_order_referring_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("CMS Order & Referring imports require the managed import API.")
