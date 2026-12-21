# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Managed Illinois IDFPR physician profile importer (Socrata roster + public profile tabs)."""

from __future__ import annotations

import asyncio
import copy
import logging
import os
from collections import defaultdict
from contextlib import AsyncExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import aiohttp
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
from process import illinois_profile_acquisition as acquisition
from process import illinois_profile_registry as registry
from process.control_cancel import raise_if_cancelled
from process.florida_mqa_profile import _upsert_rows
from process.illinois_profile_binding import (
    bind_illinois_provider,
    decide_registry_binding,
    normalize_il_license,
)
from process.illinois_profile_roster import build_roster_index
from process.illinois_profile_rows import SCHEMA_VERSION, SOURCE_KEY
from process.illinois_profile_store import CATEGORIES, COVERAGE_SCOPE, IMPORTER, completion, store
from process.illinois_profile_tabs import AGENCY
from process.kentucky_profile_acquisition import _reject_symlinks
from process.live_progress import enqueue_live_progress
from process.massachusetts_profile import _hash, _now
from process.massachusetts_profile_acquisition import write_new_json
from process.provider_profile_source_store import ensure_tables

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _RunParams:
    max_providers: int | None
    resume_from: str | None
    skip_profile_tabs: bool
    matched_only_tabs: bool = False


@dataclass(frozen=True)
class _RunPlan:
    directory: Path
    resume_dir: Path | None
    eligible_records: list[dict[str, Any]]
    roster_index: dict[str, Any]
    roster_evidence: dict[str, Any]
    snapshot: dict[str, Any]
    skip_profile_tabs: bool
    matched_only_tabs: bool = False
    tab_eligible_licenses: frozenset[str] | None = None


def _parse_params(task: dict[str, Any]) -> _RunParams:
    if not isinstance(task.get("run_id"), str) or not task["run_id"].strip():
        raise ValueError("illinois_profile_managed_run_required")
    max_providers = task.get("max_providers")
    if max_providers is not None and (type(max_providers) is not int or max_providers <= 0):
        raise ValueError("illinois_profile_limit_invalid")
    resume_from = task.get("resume_from")
    if resume_from is not None and (not isinstance(resume_from, str) or not resume_from.strip()):
        raise ValueError("illinois_profile_resume_invalid")
    return _RunParams(
        max_providers,
        resume_from,
        bool(task.get("skip_profile_tabs", False)),
        bool(task.get("matched_only_tabs", False)),
    )


def _artifact_root() -> Path:
    configured = os.environ.get("HLTHPRT_IL_IDFPR_ARTIFACT_ROOT", "/work/illinois-idfpr")
    if not configured.strip():
        raise ValueError("illinois_profile_artifact_root_invalid")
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
        message=f"Illinois profiles: {phase} {done}/{total}",
    )


def _source_manifest(
    task: dict[str, Any],
    params: _RunParams,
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
        "resume_from": params.resume_from,
        "categories": list(CATEGORIES),
        "snapshot_sha256": snapshot_sha256,
        "snapshot_row_count": snapshot_row_count,
        "cohort_sha256": cohort_sha256,
        "full_cohort_licenses": full_cohort_licenses,
        "requested_licenses": requested_licenses,
        "source": {
            "source_key": SOURCE_KEY,
            "source_kind": "state_regulator",
            "jurisdiction": "IL",
            "agency": AGENCY,
            "source_url": acquisition.ROSTER_URL,
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": snapshot_sha256,
        },
    }


async def _persist_batch(source_records: list[dict[str, Any]], retained_facts: list[dict[str, Any]]) -> None:
    async with db.transaction():
        await _upsert_rows(ProviderProfileSourceRecord, source_records, "record_id")
        if retained_facts:
            await _upsert_rows(ProviderProfileFact, retained_facts, "fact_id")


_TAB_FETCH_CONCURRENCY = 8


def _index_candidates_by_license(snapshot: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    candidates_by_license: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for registry_row in snapshot["registry_rows"]:
        lic = normalize_il_license(registry_row.get("license_number"))
        if lic:
            candidates_by_license[lic].append(registry_row)
    return candidates_by_license


def _dedupe_eligible_by_license(roster_records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Collapse duplicate Socrata rows for the same active 036 license into one canonical record."""
    merged_by_license: dict[str, dict[str, Any]] = {}
    for candidate in sorted(
        (rec for rec in roster_records if rec["status"] == "eligible"),
        key=lambda rec: (rec["identity"]["license_number"], rec["row_sha256"]),
    ):
        license_number = candidate["identity"]["license_number"]
        existing = merged_by_license.get(license_number)
        if existing is None:
            merged_by_license[license_number] = copy.deepcopy(candidate)
        else:
            existing["originals"].extend(copy.deepcopy(candidate["originals"]))
    return list(merged_by_license.values())


def _matched_tab_licenses(
    records: list[dict[str, Any]],
    candidates_by_license: dict[str, list[dict[str, Any]]],
    snapshot_sha256: str,
) -> frozenset[str]:
    matched_licenses: set[str] = set()
    for roster_record in records:
        identity = roster_record["identity"]
        license_number = identity["license_number"]
        decision = decide_registry_binding(
            identity,
            license_number,
            candidates_by_license.get(license_number, []),
            snapshot_sha256=snapshot_sha256,
        )
        if decision["npi"] is not None:
            matched_licenses.add(license_number)
    return frozenset(matched_licenses)


async def _capture_provider_tabs(
    session: aiohttp.ClientSession,
    plan: _RunPlan,
    roster_record: dict[str, Any],
    *,
    run_id: str,
    index: int,
) -> dict[str, tuple[str, dict[str, Any]]]:
    if plan.skip_profile_tabs:
        return {}
    license_number = roster_record["identity"]["license_number"]
    if plan.tab_eligible_licenses is not None and license_number not in plan.tab_eligible_licenses:
        return {}
    if plan.resume_dir is not None:
        reused_by_tab = acquisition.load_retained_tabs(plan.resume_dir / "tabs" / license_number)
        if reused_by_tab:
            return reused_by_tab
    return await acquisition.acquire_provider_tabs(
        session,
        plan.directory / "tabs" / license_number,
        license_number=license_number,
        raw_roster_row=roster_record["originals"][0]["raw_payload"],
        display_name=roster_record["identity"]["display_name"],
        run_id=run_id,
        artifact_id=plan.roster_evidence["artifact_id"],
        row_number=index,
    )


async def _fetch_chunk_tabs(
    ctx: dict[str, Any],
    task: dict[str, Any],
    session_pool: asyncio.Queue[aiohttp.ClientSession],
    plan: _RunPlan,
    chunk_items: list[tuple[int, dict[str, Any]]],
    *,
    run_id: str,
) -> list[dict[str, tuple[str, dict[str, Any]]]]:
    if plan.skip_profile_tabs:
        return [{} for _ in chunk_items]

    async def _bounded_capture(index: int, roster_record: dict[str, Any]) -> dict[str, tuple[str, dict[str, Any]]]:
        license_number = roster_record["identity"]["license_number"]
        if plan.tab_eligible_licenses is not None and license_number not in plan.tab_eligible_licenses:
            return {}
        session = await session_pool.get()
        try:
            await raise_if_cancelled(ctx, task)
            return await _capture_provider_tabs(session, plan, roster_record, run_id=run_id, index=index)
        finally:
            session_pool.put_nowait(session)

    return list(await asyncio.gather(*(_bounded_capture(idx, rec) for idx, rec in chunk_items)))


def _bind_chunk(
    chunk_items: list[tuple[int, dict[str, Any]]],
    chunk_captures: list[dict[str, tuple[str, dict[str, Any]]]],
    *,
    plan: _RunPlan,
    candidates_by_license: dict[str, list[dict[str, Any]]],
    snapshot_sha256: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    source_records: list[dict[str, Any]] = []
    retained_facts: list[dict[str, Any]] = []
    tabs_fetched = 0
    for (index, roster_record), captures_by_tab in zip(chunk_items, chunk_captures, strict=True):
        if captures_by_tab:
            tabs_fetched += 1
        license_number = roster_record["identity"]["license_number"]
        source_record, facts = bind_illinois_provider(
            roster_record,
            roster_index=plan.roster_index,
            candidates=candidates_by_license.get(license_number, []),
            snapshot_sha256=snapshot_sha256,
            roster_evidence=plan.roster_evidence,
            row_number=index,
            tab_captures=captures_by_tab,
        )
        source_records.append(source_record)
        retained_facts.extend(facts)
    return source_records, retained_facts, tabs_fetched


async def _open_session_pool(
    stack: AsyncExitStack,
    plan: _RunPlan,
) -> asyncio.Queue[aiohttp.ClientSession]:
    session_pool: asyncio.Queue[aiohttp.ClientSession] = asyncio.Queue()
    if plan.skip_profile_tabs:
        return session_pool
    timeout = aiohttp.ClientTimeout(total=60, connect=20, sock_read=30)
    for _ in range(_TAB_FETCH_CONCURRENCY):
        session_pool.put_nowait(
            await stack.enter_async_context(aiohttp.ClientSession(timeout=timeout, headers=acquisition._HEADERS))
        )
    return session_pool


async def _run_claimed(
    ctx: dict[str, Any],
    task: dict[str, Any],
    run_by_field: dict[str, Any],
    plan: _RunPlan,
) -> dict[str, Any]:
    """Acquire optional profile tabs, bind each physician, persist batches, and complete the run."""
    candidates_by_license = _index_candidates_by_license(plan.snapshot)
    snapshot_sha256 = run_by_field["source_manifest"]["snapshot_sha256"]
    total_facts = 0
    tabs_fetched = 0
    total_records = len(plan.eligible_records)
    async with AsyncExitStack() as stack:
        session_pool = await _open_session_pool(stack, plan)
        for batch_start in range(0, total_records, 250):
            await raise_if_cancelled(ctx, task)
            chunk_items = [
                (batch_start + offset + 1, rec)
                for offset, rec in enumerate(plan.eligible_records[batch_start : batch_start + 250])
            ]
            chunk_captures = await _fetch_chunk_tabs(
                ctx, task, session_pool, plan, chunk_items, run_id=run_by_field["run_id"]
            )
            source_records, retained_facts, chunk_tabs = _bind_chunk(
                chunk_items,
                chunk_captures,
                plan=plan,
                candidates_by_license=candidates_by_license,
                snapshot_sha256=snapshot_sha256,
            )
            tabs_fetched += chunk_tabs
            total_facts += len(retained_facts)
            await raise_if_cancelled(ctx, task)
            await _persist_batch(source_records, retained_facts)
            _progress(task, "retaining", batch_start + len(chunk_items), total_records)
    metrics_by_name = {
        "acquisition_complete": True,
        "responses": len(plan.eligible_records),
        "tabs_fetched": tabs_fetched,
        "facts": total_facts,
        "skip_profile_tabs": plan.skip_profile_tabs,
        "matched_only_tabs": plan.matched_only_tabs,
    }
    artifact = acquisition.artifact_payload(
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


def _build_run_record(
    run_id: str,
    manifest: dict[str, Any],
) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "source_key": SOURCE_KEY,
        "jurisdiction": "IL",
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
    params: _RunParams,
    artifact_root: Path,
) -> tuple[dict[str, Any], _RunPlan]:
    publication = await store.read_publication()
    schemas = {model.__table__.schema or "mrf" for model in (NPIData, NPIDataTaxonomy, NUCCTaxonomy)}
    if len(schemas) != 1:
        raise ValueError("illinois_profile_registry_schema_mismatch")

    async def _snapshot_progress(done: int, total: int) -> None:
        await raise_if_cancelled(ctx, task)
        _progress(task, "registry snapshot", done, total)

    snapshot = await registry.capture_registry_snapshot(schemas.pop(), _snapshot_progress)
    snapshot_sha256 = _hash(snapshot)
    run_id = _hash([SOURCE_KEY, task["run_id"]])
    artifact_id = _hash([run_id, SOURCE_KEY])
    artifact_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory = artifact_root / run_id
    _reject_symlinks(directory)
    directory.mkdir(mode=0o700, exist_ok=False)
    write_new_json(directory / "snapshot.json", snapshot)

    roster, roster_evidence = await acquisition.acquire_roster(directory, run_id=run_id, artifact_id=artifact_id)
    eligible_records = _dedupe_eligible_by_license(roster["records"])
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
    tab_eligible_licenses = (
        _matched_tab_licenses(selected_records, _index_candidates_by_license(snapshot), snapshot_sha256)
        if params.matched_only_tabs and not params.skip_profile_tabs
        else None
    )
    plan = _RunPlan(
        directory=directory,
        resume_dir=(artifact_root / params.resume_from) if params.resume_from else None,
        eligible_records=selected_records,
        roster_index=build_roster_index(roster),
        roster_evidence=roster_evidence,
        snapshot=snapshot,
        skip_profile_tabs=params.skip_profile_tabs,
        matched_only_tabs=params.matched_only_tabs,
        tab_eligible_licenses=tab_eligible_licenses,
    )
    return _build_run_record(run_id, manifest), plan


async def import_profiles(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
    """Acquire active Illinois physician profiles, bind deterministically to NPPES, and publish atomically."""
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
        logger.exception("Illinois profile retention failed after completed import %s", run_by_field["run_id"])
    return completed


@click.command(help="Submit the Illinois IDFPR physician profile cohort through the managed import API.")
def illinois_idfpr_profile() -> None:
    """Reject unmanaged execution; source runs require a managed control attempt."""
    raise click.UsageError("Illinois profile imports require the managed import API.")
