# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Support-table stage statement planning and bounded parallel population helpers."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from typing import Any

from db.models import (
    EntityAddressEvidence,
    EntityAddressMedicationBridge,
    EntityAddressNetworkBridge,
    EntityAddressPlanBridge,
    EntityAddressProcedureBridge,
    FacilityAnchorNPICandidate,
)
from db.models import db as default_db
from process import entity_address_batch as address_batches
from process import entity_address_preparation_admission as preparation_admission
from process.addresses.compat import unified_module, unified_override
from process.addresses.constants import (
    DEFAULT_BUILD_CODE_BRIDGES,
    DEFAULT_BUILD_FACILITY_CANDIDATES,
    DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_NPPES,
    DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_OTHER_IDENTIFIER,
    DEFAULT_FACILITY_CANDIDATE_SHARDS,
    DEFAULT_MEDICATION_BRIDGE_SHARDS,
    DEFAULT_PROCEDURE_BRIDGE_SHARDS,
    DEFAULT_SUPPORT_STAGE_CONCURRENCY,
    _SupportBridgeSpec,
    _SupportStageContext,
    _SupportStagePlan,
    _SupportStageStatement,
)
from process.addresses.pipeline import evidence_fast
from process.addresses.pipeline.support_sql import (
    copy_unaffected_bridge_rows_sql,
    evidence_from_raw_sql,
    evidence_from_stage_sql,
    facility_anchor_npi_candidate_sql,
    medication_bridge_sql,
    network_bridge_sql,
    plan_bridge_sql,
    procedure_bridge_sql,
    truncate_support_stage_sql,
)
from process.addresses.runtime import env_int, invoke_sql_phase, is_env_enabled
from process.live_progress import enqueue_live_progress as default_enqueue_live_progress


def support_stage_evidence_sql(context: _SupportStageContext) -> str:
    """Select either raw-table or stage-table evidence population SQL."""
    plan = context.plan
    if plan.raw_table:
        return evidence_from_raw_sql(
            context.db_schema,
            context.stage_table_map[EntityAddressEvidence],
            plan.raw_table,
            source_run_id=plan.source_run_id,
            node_id=plan.node_id,
        )
    return evidence_from_stage_sql(
        context.db_schema,
        context.stage_table_map[EntityAddressEvidence],
        context.stage_table,
        source_run_id=plan.source_run_id,
        node_id=plan.node_id,
        affected_group_table=(plan.affected_group_table if context.is_partial_support_patch else None),
    )


def support_bridge_specs(context: _SupportStageContext) -> list[_SupportBridgeSpec]:
    """Build ordered support bridge table population specs for the current run."""
    is_env_enabled_fn = unified_override("_is_env_enabled", is_env_enabled)
    build_code_bridges = unified_override("DEFAULT_BUILD_CODE_BRIDGES", DEFAULT_BUILD_CODE_BRIDGES)
    procedure_shards = unified_override("DEFAULT_PROCEDURE_BRIDGE_SHARDS", DEFAULT_PROCEDURE_BRIDGE_SHARDS)
    medication_shards = unified_override("DEFAULT_MEDICATION_BRIDGE_SHARDS", DEFAULT_MEDICATION_BRIDGE_SHARDS)
    specs = [
        _SupportBridgeSpec(
            EntityAddressPlanBridge,
            "plan bridge",
            ("location_key", "entity_type", "entity_id", "plan_id", "market_type"),
            plan_bridge_sql,
        )
    ]
    if (
        is_env_enabled_fn(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_CODE_BRIDGES",
            build_code_bridges,
        )
        or context.is_partial_bridge_reuse
    ):
        specs.extend(
            (
                _SupportBridgeSpec(
                    EntityAddressProcedureBridge,
                    "procedure bridge",
                    ("location_key", "npi", "code_system", "code"),
                    procedure_bridge_sql,
                    True,
                    procedure_shards,
                ),
                _SupportBridgeSpec(
                    EntityAddressMedicationBridge,
                    "medication bridge",
                    ("location_key", "npi", "code_system", "code"),
                    medication_bridge_sql,
                    True,
                    medication_shards,
                ),
            )
        )
    if context.plan.build_network_bridge:
        specs.insert(
            1,
            _SupportBridgeSpec(
                EntityAddressNetworkBridge,
                "network bridge",
                ("location_key", "entity_type", "entity_id", "network_id"),
                network_bridge_sql,
            ),
        )
    return specs


def should_build_facility_candidates(context: _SupportStageContext) -> bool:
    """Return whether facility-anchor NPI candidate generation should run."""
    is_env_enabled_fn = unified_override("_is_env_enabled", is_env_enabled)
    build_candidates = unified_override("DEFAULT_BUILD_FACILITY_CANDIDATES", DEFAULT_BUILD_FACILITY_CANDIDATES)
    available = context.available
    return (
        is_env_enabled_fn(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_BUILD_FACILITY_CANDIDATES",
            build_candidates,
        )
        and not context.is_partial_support_patch
        and FacilityAnchorNPICandidate in context.stage_table_map
        and available.get("facility_anchor", False)
        and available.get(
            "facility_anchor.medicare_ccn",
            available.get("facility_anchor", False),
        )
    )


def facility_candidate_options(context: _SupportStageContext) -> dict[str, bool]:
    """Resolve optional relation flags for facility-anchor NPI candidate SQL."""
    available = context.available
    include_nppes = unified_override(
        "DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_NPPES",
        DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_NPPES,
    )
    include_other_identifier = unified_override(
        "DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_OTHER_IDENTIFIER",
        DEFAULT_FACILITY_ANCHOR_NPI_CANDIDATE_INCLUDE_OTHER_IDENTIFIER,
    )
    return {
        "include_hospital_enrollment": available.get("provider_enrollment_hospital", False),
        "include_fqhc_enrollment": available.get("provider_enrollment_fqhc", False),
        "include_npi_address_key": (
            available.get("npi", False)
            and available.get("npi_address", False)
            and available.get("npi_address.address_key", available.get("npi_address", False))
            and available.get("npi_taxonomy", False)
        ),
        "include_npi_registry": (include_nppes and available.get("npi", False) and available.get("npi_address", False)),
        "include_npi_taxonomy": available.get("npi_taxonomy", False),
        "include_nucc_taxonomy": available.get("nucc_taxonomy", False),
        "include_npi_other_identifier": (include_other_identifier and available.get("npi_other_identifier", False)),
        "include_provider_additional_npi": available.get("provider_enrollment_ffs_additional_npi", False),
        "include_facility_anchor": available.get("facility_anchor", False),
    }


def facility_candidate_stage_statements(
    context: _SupportStageContext,
) -> list[_SupportStageStatement]:
    """Build sharded facility-anchor NPI candidate population statements."""
    if not should_build_facility_candidates(context):
        return []
    candidate_shards = unified_override("DEFAULT_FACILITY_CANDIDATE_SHARDS", DEFAULT_FACILITY_CANDIDATE_SHARDS)
    shard_count = max(1, candidate_shards)
    candidate_options_by_name = facility_candidate_options(context)
    statements: list[_SupportStageStatement] = []
    for shard in range(shard_count):
        label = "facility anchor npi candidate"
        if shard_count > 1:
            label = f"{label} shard {shard + 1}/{shard_count}"
        statements.append(
            _SupportStageStatement(
                label,
                facility_anchor_npi_candidate_sql(
                    context.db_schema,
                    context.stage_table_map[FacilityAnchorNPICandidate],
                    context.stage_table,
                    source_run_id=context.plan.source_run_id,
                    candidate_options_by_name=candidate_options_by_name,
                    candidate_shards=shard_count,
                    candidate_shard=shard,
                ),
            )
        )
    return statements


def support_bridge_stage_statements(
    context: _SupportStageContext,
    spec: _SupportBridgeSpec,
) -> list[_SupportStageStatement]:
    """Build reuse and sharded population statements for one bridge table."""
    statements: list[_SupportStageStatement] = []
    plan = context.plan
    if context.is_partial_bridge_reuse and plan.copy_unaffected_bridges and plan.affected_group_table:
        statements.append(
            _SupportStageStatement(
                f"reusing {spec.label}",
                copy_unaffected_bridge_rows_sql(
                    context.db_schema,
                    spec.model.__main_table__,
                    context.stage_table_map[spec.model],
                    spec.columns,
                    plan.affected_group_table,
                ),
            )
        )
    shard_count = max(1, spec.default_shards) if spec.supports_sharding else 1
    for shard in range(shard_count):
        label = spec.label
        if shard_count > 1:
            label = f"{label} shard {shard + 1}/{shard_count}"
        option_map: dict[str, Any] = {
            "affected_group_table": (plan.affected_group_table if context.is_partial_bridge_reuse else None)
        }
        if spec.supports_sharding:
            option_map.update({"bridge_shards": shard_count, "bridge_shard": shard})
        statements.append(
            _SupportStageStatement(
                label,
                spec.builder(
                    context.db_schema,
                    context.stage_table_map[spec.model],
                    context.stage_table,
                    **option_map,
                ),
            )
        )
    return statements


def support_stage_statements(
    db_schema: str,
    stage_table: str,
    stage_classes: dict[Any, Any],
    *,
    plan: _SupportStagePlan,
) -> list[_SupportStageStatement]:
    """Build the ordered support-table population plan."""
    is_partial_bridge_reuse = bool(plan.affected_group_table)
    context = _SupportStageContext(
        db_schema=db_schema,
        stage_table=stage_table,
        stage_table_map={model: stage_cls.__tablename__ for model, stage_cls in stage_classes.items()},
        plan=plan,
        available=plan.available or {},
        is_partial_bridge_reuse=is_partial_bridge_reuse,
        is_partial_support_patch=(is_partial_bridge_reuse and not plan.copy_unaffected_bridges),
    )
    statements = [
        _SupportStageStatement(
            "support tables",
            truncate_support_stage_sql(db_schema, context.stage_table_map),
            parallel=False,
        ),
    ]
    if EntityAddressEvidence in context.stage_table_map:
        statements.append(_SupportStageStatement("evidence", support_stage_evidence_sql(context)))
    statements.extend(facility_candidate_stage_statements(context))
    for spec in support_bridge_specs(context):
        if spec.model in context.stage_table_map:
            statements.extend(support_bridge_stage_statements(context, spec))
    return statements


def support_stage_sql(
    db_schema: str,
    stage_table: str,
    stage_classes: dict[Any, Any],
    *,
    plan: _SupportStagePlan,
) -> list[str]:
    """Return raw SQL strings for the ordered support-table population plan."""
    statements_fn = unified_override("_support_stage_statements", support_stage_statements)
    return [
        stage_statement.statement
        for stage_statement in statements_fn(
            db_schema,
            stage_table,
            stage_classes,
            plan=plan,
        )
    ]


@dataclass
class SupportStageProgress:
    phase_context: dict[str, Any]
    run_id: str | None
    concurrency: int
    total: int
    lock: asyncio.Lock
    completed_steps: int = 0


async def report_support_stage_progress(
    progress: SupportStageProgress,
    index: int,
    stage_statement: _SupportStageStatement,
    *,
    is_completed: bool,
) -> None:
    """Emit live progress before or after one support-table statement."""
    async with progress.lock:
        if is_completed:
            progress.completed_steps += 1
        if not progress.run_id:
            return
        action = "built" if is_completed else "building"
        concurrency = "" if is_completed else f" (concurrency {progress.concurrency})"
        enqueue_progress = unified_override("enqueue_live_progress", default_enqueue_live_progress)
        enqueue_progress(
            run_id=progress.run_id,
            importer="entity-address-unified",
            status="running",
            phase=f"entity-address-unified {action} {stage_statement.label}",
            unit="steps",
            done=progress.completed_steps,
            total=progress.total,
            pct=95 + (progress.completed_steps / max(progress.total, 1)) * 4,
            message=(f"{action} support table {index}/{progress.total}: {stage_statement.label}{concurrency}"),
        )


async def run_support_stage_item(
    progress: SupportStageProgress,
    index: int,
    stage_statement: _SupportStageStatement,
) -> None:
    await report_support_stage_progress(progress, index, stage_statement, is_completed=False)
    await invoke_sql_phase(
        stage_statement.statement,
        context=progress.phase_context,
        phase=f"entity-address-unified building {stage_statement.label}",
    )
    await report_support_stage_progress(progress, index, stage_statement, is_completed=True)


async def guarded_support_stage_item(
    semaphore: asyncio.Semaphore,
    progress: SupportStageProgress,
    index: int,
    stage_statement: _SupportStageStatement,
) -> None:
    async with semaphore:
        await run_support_stage_item(progress, index, stage_statement)


async def run_support_stage_batch(
    progress: SupportStageProgress,
    batch: list[tuple[int, _SupportStageStatement]],
) -> None:
    """Execute one contiguous batch of parallel-safe support statements."""
    if not batch:
        return
    if progress.concurrency <= 1 or len(batch) == 1:
        for index, stage_statement in batch:
            await run_support_stage_item(progress, index, stage_statement)
        return
    semaphore = asyncio.Semaphore(progress.concurrency)
    batch_outcomes = await address_batches.gather(
        *(guarded_support_stage_item(semaphore, progress, index, stage_statement) for index, stage_statement in batch),
        return_exceptions=True,
    )
    for outcome in batch_outcomes:
        if isinstance(outcome, BaseException):
            raise outcome


def _filter_prepopulated_evidence_statements(
    statements: list[_SupportStageStatement],
    db_schema: str,
    stage_classes: dict[Any, Any],
    *,
    skip_evidence: bool,
) -> list[_SupportStageStatement]:
    if not skip_evidence:
        return statements
    remaining_table_by_model = {
        model: stage_cls.__tablename__
        for model, stage_cls in stage_classes.items()
        if model is not EntityAddressEvidence
    }
    filtered_statements: list[_SupportStageStatement] = []
    for stmt in statements:
        if stmt.label == "evidence":
            continue
        if stmt.label == "support tables":
            if remaining_table_by_model:
                filtered_statements.append(
                    _SupportStageStatement(
                        "support tables",
                        truncate_support_stage_sql(db_schema, remaining_table_by_model),
                        parallel=False,
                    )
                )
            continue
        filtered_statements.append(stmt)
    return filtered_statements


_BRIDGE_LABEL_MODEL_MAP: dict[str, Any] = {
    "plan bridge": EntityAddressPlanBridge,
    "network bridge": EntityAddressNetworkBridge,
    "procedure bridge": EntityAddressProcedureBridge,
    "medication bridge": EntityAddressMedicationBridge,
}


async def _filter_empty_bridge_statements(
    database: Any,
    db_schema: str,
    stage_table: str,
    statements: list[_SupportStageStatement],
    *,
    is_partial: bool,
) -> list[_SupportStageStatement]:
    """Skip non-partial bridge INSERT scans when a cheap EXISTS probe proves the array is empty."""
    if is_partial or getattr(database, "engine", None) is None:
        return statements
    empty_models: set[Any] = set()
    probed_models: set[Any] = set()
    for stmt in statements:
        base_label = stmt.label.split(" shard ")[0]
        model = _BRIDGE_LABEL_MODEL_MAP.get(base_label)
        if model is None or model in probed_models:
            continue
        probed_models.add(model)
        probe_sql = evidence_fast.bridge_non_empty_probe_sql(db_schema, stage_table, model)
        if probe_sql is None:
            continue
        has_rows = bool(await preparation_admission.read_scalar(database, probe_sql))
        if not has_rows:
            empty_models.add(model)
    if not empty_models:
        return statements
    return [
        stmt for stmt in statements if _BRIDGE_LABEL_MODEL_MAP.get(stmt.label.split(" shard ")[0]) not in empty_models
    ]


async def _prepare_support_statements(
    db_schema: str,
    stage_table: str,
    stage_classes: dict[Any, Any],
    plan: _SupportStagePlan,
    phase_context: dict[str, Any],
    database: Any,
) -> list[_SupportStageStatement]:
    """Filter pre-populated evidence, run parallel evidence when eligible, and prune empty bridges."""
    statements_fn = unified_override("_support_stage_statements", support_stage_statements)
    is_evidence_prepopulated = bool(phase_context.get("evidence_stage_prepopulated"))
    statements = _filter_prepopulated_evidence_statements(
        statements_fn(db_schema, stage_table, stage_classes, plan=plan),
        db_schema,
        stage_classes,
        skip_evidence=is_evidence_prepopulated,
    )
    if not is_evidence_prepopulated and plan.raw_table and EntityAddressEvidence in stage_classes:
        parallel_evidence_rows = await evidence_fast.populate_evidence_parallel(
            unified_module(),
            evidence_fast.ParallelEvidencePlan(
                db_schema=db_schema,
                evidence_stage_table=stage_classes[EntityAddressEvidence].__tablename__,
                raw_table=plan.raw_table,
                source_run_id=plan.source_run_id,
                node_id=plan.node_id,
            ),
            context=phase_context,
        )
        if parallel_evidence_rows is not None:
            statements = _filter_prepopulated_evidence_statements(
                statements,
                db_schema,
                stage_classes,
                skip_evidence=True,
            )
    return await _filter_empty_bridge_statements(
        database,
        db_schema,
        stage_table,
        statements,
        is_partial=bool(plan.affected_group_table),
    )


async def populate_support_stage_tables(
    db_schema: str,
    stage_table: str,
    stage_classes: dict[Any, Any],
    *,
    plan: _SupportStagePlan,
    run_id: str | None = None,
    context: dict[str, Any] | None = None,
) -> dict[str, int]:
    """Populate support stages with bounded parallel execution."""
    phase_context = context if context is not None else {}
    env_int_fn = unified_override("_env_int", env_int)
    default_concurrency = unified_override("DEFAULT_SUPPORT_STAGE_CONCURRENCY", DEFAULT_SUPPORT_STAGE_CONCURRENCY)
    database = unified_override("db", default_db)
    statements = await _prepare_support_statements(db_schema, stage_table, stage_classes, plan, phase_context, database)
    support_concurrency = min(
        env_int_fn(
            "HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_CONCURRENCY",
            default_concurrency,
            minimum=1,
        ),
        max(1, sum(1 for statement in statements if statement.parallel)),
    )
    phase_context["support_stage_concurrency"] = support_concurrency
    progress = SupportStageProgress(
        phase_context,
        run_id,
        support_concurrency,
        len(statements),
        asyncio.Lock(),
    )
    parallel_items: list[tuple[int, _SupportStageStatement]] = []
    for index, stage_statement in enumerate(statements, start=1):
        if stage_statement.parallel:
            parallel_items.append((index, stage_statement))
            continue
        await run_support_stage_batch(progress, parallel_items)
        parallel_items = []
        await run_support_stage_item(progress, index, stage_statement)
    await run_support_stage_batch(progress, parallel_items)
    row_count_map: dict[str, int] = {}
    for model, stage_cls in stage_classes.items():
        if model is EntityAddressEvidence and phase_context.get("evidence_stage_prepopulated"):
            continue
        row_count_map[model.__tablename__] = int(
            await preparation_admission.read_scalar(
                database, f"SELECT COUNT(*) FROM {db_schema}.{stage_cls.__tablename__};"
            )
            or 0
        )
    return row_count_map


def support_stage_progress_label(statement: str) -> str:
    normalized = " ".join(statement.split())
    match = re.search(
        r"\b(?:INSERT\s+INTO|TRUNCATE\s+TABLE)\s+"
        r"(?:[A-Za-z_][A-Za-z0-9_]*\.)?([A-Za-z0-9_]+)",
        normalized,
        re.IGNORECASE,
    )
    if not match:
        return "support tables"
    table = re.sub(r"_\d{8}$", "", match.group(1))
    if table.startswith("entity_address_"):
        table = table[len("entity_address_") :]
    return table.replace("_", " ")
