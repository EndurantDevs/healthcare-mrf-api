# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Florida MQA projection composition, stage COPY loading, and atomic table swap."""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import AsyncIterator, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import MetaData, select, text

from db.models import ProviderProfileFact, ProviderProfileImportRun, ProviderProfileProjection, db
from process.live_progress import enqueue_live_progress
from process.provider_profile_live_progress import projection_batches

from .compat import florida_override
from .constants import FL_MQA_AGENCY, FL_MQA_SOURCE_KEY, PROFILE_SCHEMA_VERSION, STANDARD_CATEGORIES
from .guards import (
    _is_generation_newer,
    _publication_guard_reasons,
    _source_header_drift_guard_reasons,
    _source_ratio_guard_reasons,
    _source_validation_guard_reasons,
)
from .parsing import _address_display, _utcnow
from .storage import _copy_records


@dataclass(frozen=True)
class ProjectionSwapRequest:
    """Bundled options for staging, guarding, and rotating one projection generation."""

    run_id: str
    schema: str
    live_name: str
    stage_name: str
    old_name: str
    started_at: datetime
    completion_metrics: Mapping[str, Any]
    allow_volume_drop: bool
    min_first_publish_providers: int
    min_publish_ratio: float
    control_context: dict[str, Any] | None


@dataclass(frozen=True)
class LiveGenerationBaseline:
    """Snapshot of the currently published projection generation prior to swap."""

    current_provider_count: int
    previous_source_record_count: int | None
    previous_source_metrics: Mapping[str, Any]


def _profile_item(fact: Mapping[str, Any]) -> dict[str, Any]:
    effective_period_by_key = {
        field_name: field_value
        for field_name, field_value in (
            ("start", fact.get("effective_start")),
            ("end", fact.get("effective_end")),
        )
        if field_value
    }
    profile_item_by_key: dict[str, Any] = {
        "type": fact["fact_type"],
        "logical_fact_key": str(fact["logical_fact_key"]),
        "display": fact["display"],
        "value": fact["value_json"],
        "assertion_type": fact["assertion_type"],
        "verification_status": fact["verification_status"],
        "sensitive": bool(fact["sensitive"]),
        "public_default": bool(fact["public_default"]),
        "source_record_id": fact["source_record_id"],
        "source_record_ids": [fact["source_record_id"]],
        "source_kinds": ["state_regulator"],
        "assertions": [
            {
                "source_kind": "state_regulator",
                "assertion_type": fact["assertion_type"],
                "verification_status": fact["verification_status"],
            }
        ],
        "assertion_count": 1,
    }
    if effective_period_by_key:
        profile_item_by_key["effective_period"] = effective_period_by_key
    return profile_item_by_key


def _merge_profile_item(item: dict[str, Any], fact: Mapping[str, Any]) -> None:
    source_record_id = fact["source_record_id"]
    if source_record_id in item["source_record_ids"]:
        return
    item["source_record_ids"].append(source_record_id)
    item["source_record_ids"].sort()
    item["assertion_count"] = len(item["source_record_ids"])
    if fact["fact_type"] != "provider_address":
        return
    item["value"]["location_types"] = sorted(
        {
            *item["value"].get("location_types", []),
            *fact["value_json"].get("location_types", []),
        }
    )
    item["display"] = _address_display(item["value"])


def _group_profile_facts(
    facts: Iterable[Mapping[str, Any]],
) -> tuple[dict[str, dict[str, dict[str, Any]]], list[dict[str, Any]]]:
    grouped: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    evidence_items: list[dict[str, Any]] = []
    for fact in facts:
        logical_key = str(fact["logical_fact_key"])
        category_facts = grouped[fact["category"]]
        item = category_facts.get(logical_key)
        if item is None:
            category_facts[logical_key] = _profile_item(fact)
        else:
            _merge_profile_item(item, fact)
        source_json_by_field = fact["source_json"]
        if "source_key" not in source_json_by_field:
            raise KeyError("source_key")
        evidence_items.append(source_json_by_field)
    return grouped, evidence_items


def _profile_categories(
    grouped: Mapping[str, Mapping[str, dict[str, Any]]],
    loaded_categories: set[str],
) -> dict[str, Any]:
    categories_by_key: dict[str, Any] = {}
    for category in STANDARD_CATEGORIES:
        items = list(grouped.get(category, {}).values())
        categories_by_key[category] = {
            "availability": (
                "available" if items else "not_reported" if category in loaded_categories else "unavailable"
            ),
            "items": items,
        }
    return categories_by_key


def _projection(
    npi: int,
    generation_id: str,
    facts: Iterable[Mapping[str, Any]],
    loaded_categories: set[str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Compose the stable, categorized state-provider projection for one NPI."""
    grouped, evidence_items = florida_override("_group_profile_facts", _group_profile_facts)(facts)
    profile_by_key = {
        "schema_version": PROFILE_SCHEMA_VERSION,
        "npi": npi,
        "generation_id": generation_id,
        "categories": florida_override("_profile_categories", _profile_categories)(grouped, loaded_categories),
        "sources": [
            {
                "source_key": FL_MQA_SOURCE_KEY,
                "agency": FL_MQA_AGENCY,
                "jurisdiction": "FL",
                "source_kind": "state_regulator",
            }
        ],
        "important_context": [
            "Florida practitioner profile fields are generally self-reported unless an item says otherwise.",
            "An absent item does not prove that no event exists; publication horizons and reporting requirements vary.",
            "Administrative complaints are allegations and are not final disciplinary actions.",
        ],
    }
    serialized_evidence = sorted(
        {json.dumps(evidence_by_field, sort_keys=True) for evidence_by_field in evidence_items}
    )
    evidence_json_by_key = {
        "schema_version": PROFILE_SCHEMA_VERSION,
        "npi": npi,
        "generation_id": generation_id,
        "records": [json.loads(serialized_evidence_by_field) for serialized_evidence_by_field in serialized_evidence],
    }
    return profile_by_key, evidence_json_by_key


def _projection_rows_for_npis(
    npis: list[int],
    facts_by_npi: Mapping[int, list[dict[str, Any]]],
    run_id: str,
    loaded_categories: set[str],
    published_at: datetime,
) -> list[dict[str, Any]]:
    """Project one already bounded provider batch without changing its source order."""
    projection_fn = florida_override("_projection", _projection)
    projection_rows = []
    for npi in npis:
        profile, evidence = projection_fn(npi, run_id, facts_by_npi.get(npi, []), loaded_categories)
        projection_rows.append(
            {
                "npi": npi,
                "generation_id": run_id,
                "schema_version": PROFILE_SCHEMA_VERSION,
                "profile_json": profile,
                "evidence_json": evidence,
                "source_keys": [FL_MQA_SOURCE_KEY],
                "published_at": published_at,
            }
        )
    return projection_rows


async def _projection_row_batches(
    run_id: str,
    loaded_categories: set[str],
    published_at: datetime,
    *,
    npi_batch_size: int = 500,
) -> AsyncIterator[list[dict[str, Any]]]:
    """Build bounded projection batches from facts already persisted for this run."""
    database = florida_override("db", db)
    fact_model = florida_override("ProviderProfileFact", ProviderProfileFact)
    last_npi = 0
    while True:
        npi_rows = await database.all(
            select(fact_model.npi)
            .where(
                fact_model.run_id == run_id,
                fact_model.npi.is_not(None),
                fact_model.npi > last_npi,
            )
            .distinct()
            .order_by(fact_model.npi)
            .limit(npi_batch_size)
        )
        npis = [int(source_row._mapping["npi"]) for source_row in npi_rows]
        if not npis:
            return
        fact_rows = await database.all(
            select(fact_model.__table__)
            .where(
                fact_model.run_id == run_id,
                fact_model.npi.in_(npis),
            )
            .order_by(
                fact_model.npi,
                fact_model.category,
                fact_model.logical_fact_key,
            )
        )
        facts_by_npi: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for fact_row in fact_rows:
            fact_by_key = dict(fact_row._mapping)
            facts_by_npi[int(fact_by_key["npi"])].append(fact_by_key)
        yield florida_override("_projection_rows_for_npis", _projection_rows_for_npis)(
            npis, facts_by_npi, run_id, loaded_categories, published_at
        )
        last_npi = npis[-1]


async def _prepare_projection_stage(
    database: Any,
    request: ProjectionSwapRequest,
    projection_archive: Any,
    source_archive: Any,
) -> tuple[bool, dict[str, Any]]:
    async with database.transaction() as session:
        is_handoff_required = bool(await source_archive.is_native_handoff_required(session, request.schema))
        if is_handoff_required and request.control_context is None:
            raise RuntimeError("provider_profile_managed_publication_required")
        await database.status(f"DROP TABLE IF EXISTS {request.schema}.{request.stage_name};")
        await database.status(
            f"CREATE TABLE {request.schema}.{request.stage_name} "
            f"(LIKE {request.schema}.{request.live_name} INCLUDING CONSTRAINTS EXCLUDING DEFAULTS);"
        )
        stage_seal = await projection_archive.isolate_ordinary_projection(
            session,
            request.schema,
            request.stage_name,
        )
    return is_handoff_required, stage_seal


async def _copy_projection_batches(
    database: Any,
    request: ProjectionSwapRequest,
    stage_table: Any,
    row_batches: AsyncIterator[list[dict[str, Any]]],
    native: Any,
) -> int:
    progress_reporter = florida_override("enqueue_live_progress", enqueue_live_progress)
    copy_records_fn = florida_override("_copy_records", _copy_records)
    projection_batches_fn = florida_override("projection_batches", projection_batches)
    projection_model = florida_override("ProviderProfileProjection", ProviderProfileProjection)
    inserted_count = 0
    async for row_batch in row_batches:
        if not row_batch:
            continue
        for offset in range(0, len(row_batch), 5_000):
            columns, copy_records = copy_records_fn(stage_table, row_batch[offset : offset + 5_000])
            async with database.transaction() as session:
                if session is None:
                    raise RuntimeError("provider_profile_transaction_session_unavailable")
                await session.execute(text("SELECT pg_current_xact_id()"))
                await native.native_copy_record_batch(
                    session,
                    projection_model,
                    schema_name=request.schema,
                    table_name=request.stage_name,
                    columns=columns,
                    records=copy_records,
                )
            inserted_count += len(copy_records)
            projection_batches_fn(inserted_count, report=progress_reporter)
    if inserted_count == 0:
        raise RuntimeError("provider_profile_stage_empty")
    return inserted_count


async def _index_and_validate_stage(
    database: Any,
    request: ProjectionSwapRequest,
    stage_table: Any,
    inserted_count: int,
    native: Any,
) -> int:
    stage_model = type(
        "FloridaStageProjectionModel",
        (),
        {"__tablename__": request.stage_name, "__table__": stage_table},
    )
    async with database.transaction() as session:
        await native._create_model_indexes(
            session,
            native.ReferenceFamilySpec("florida-mqa-profile", (stage_model,)),
            request.schema,
            create_constraints=True,
        )
    stage_count = int(await database.scalar(text(f"SELECT count(*) FROM {request.schema}.{request.stage_name}")) or 0)
    distinct_npi_count = int(
        await database.scalar(text(f"SELECT count(DISTINCT npi) FROM {request.schema}.{request.stage_name}")) or 0
    )
    if stage_count != inserted_count or distinct_npi_count != stage_count:
        raise RuntimeError(
            "provider_profile_stage_validation_failed:"
            f"expected={inserted_count}:rows={stage_count}:"
            f"distinct_npis={distinct_npi_count}"
        )
    return stage_count


async def _handoff_projection_stage(
    database: Any,
    request: ProjectionSwapRequest,
    stage_seal: Mapping[str, Any],
    stage_count: int,
    source_archive: Any,
) -> tuple[dict[str, Any], dict[str, Any]]:
    from process.control_lifecycle import suppress_control_run_heartbeat_persistence

    if request.control_context is None:
        raise RuntimeError("provider_profile_managed_publication_required")
    control_run_id = request.control_context["context"]["control_run_id"]
    async with suppress_control_run_heartbeat_persistence(control_run_id):
        result_by_field = await source_archive.handoff_native_publication(
            database,
            request.control_context,
            importer_id="florida-mqa-profile",
            schema=request.schema,
            source_run_id=request.run_id,
            metrics=dict(request.completion_metrics),
            projection={**stage_seal, "row_count": stage_count},
        )
    return {"publication": "awaiting_protected_publisher", "published_rows": 0}, result_by_field


async def _load_live_generation_baseline(
    database: Any,
    request: ProjectionSwapRequest,
) -> LiveGenerationBaseline:
    current_generations = await database.all(
        text(
            f"""
            SELECT generation_id, count(*) AS provider_count
              FROM {request.schema}.{request.live_name} AS p
             GROUP BY generation_id
            """
        )
    )
    if len(current_generations) > 1:
        raise RuntimeError("provider_profile_live_generation_mixed")
    if not current_generations:
        return LiveGenerationBaseline(0, None, {})

    current_generation_id = str(current_generations[0]._mapping["generation_id"] or "")
    current_provider_count = int(current_generations[0]._mapping["provider_count"] or 0)
    import_run_model = florida_override("ProviderProfileImportRun", ProviderProfileImportRun)
    current_run = await database.first(
        select(
            import_run_model.started_at,
            import_run_model.metrics,
        ).where(import_run_model.run_id == current_generation_id)
    )
    current_started_at = current_run._mapping["started_at"] if current_run is not None else None
    previous_metrics = current_run._mapping["metrics"] if current_run is not None else None
    previous_source_record_count: int | None = None
    previous_source_metrics: Mapping[str, Any] = {}
    if isinstance(previous_metrics, Mapping):
        previous_source_records = previous_metrics.get("physical_source_records")
        if not isinstance(previous_source_records, int):
            previous_source_records = previous_metrics.get("source_records")
        if isinstance(previous_source_records, int):
            previous_source_record_count = previous_source_records
        prior = previous_metrics.get("source_metrics")
        if isinstance(prior, Mapping):
            previous_source_metrics = prior
    if florida_override("_is_generation_newer", _is_generation_newer)(
        current_started_at, current_generation_id, request.started_at, request.run_id
    ):
        raise RuntimeError("provider_profile_newer_generation_already_published")
    return LiveGenerationBaseline(
        current_provider_count=current_provider_count,
        previous_source_record_count=previous_source_record_count,
        previous_source_metrics=previous_source_metrics,
    )


def _evaluate_source_guards(
    request: ProjectionSwapRequest,
    baseline: LiveGenerationBaseline,
    publication_by_key: dict[str, Any],
) -> None:
    candidate_source_metrics = request.completion_metrics.get("source_metrics")
    if not isinstance(candidate_source_metrics, Mapping):
        candidate_source_metrics = {}
    source_validation_reasons = florida_override("_source_validation_guard_reasons", _source_validation_guard_reasons)(
        candidate_source_metrics,
        expected_source_keys=request.completion_metrics.get("selected_sources", ()),
    )
    source_ratio_reasons = florida_override("_source_ratio_guard_reasons", _source_ratio_guard_reasons)(
        candidate_source_metrics,
        baseline.previous_source_metrics,
        min_publish_ratio=request.min_publish_ratio,
    )
    source_header_reasons = florida_override("_source_header_drift_guard_reasons", _source_header_drift_guard_reasons)(
        candidate_source_metrics,
        baseline.previous_source_metrics,
    )
    publication_by_key["source_guard"] = {
        "allow_volume_drop": request.allow_volume_drop,
        "min_publish_ratio": request.min_publish_ratio,
        "validation_reasons": source_validation_reasons,
        "header_reasons": source_header_reasons,
        "ratio_reasons": source_ratio_reasons,
    }
    if source_validation_reasons or source_header_reasons:
        raise RuntimeError(
            "provider_profile_source_validation_guard:" + ",".join([*source_validation_reasons, *source_header_reasons])
        )
    if source_ratio_reasons and not request.allow_volume_drop:
        raise RuntimeError("provider_profile_source_volume_guard:" + ",".join(source_ratio_reasons))


def _evaluate_swap_guards(
    request: ProjectionSwapRequest,
    baseline: LiveGenerationBaseline,
    stage_count: int,
    publication_by_key: dict[str, Any],
) -> None:
    """Validate per-source and overall volume guards before table rotation."""
    _evaluate_source_guards(request, baseline, publication_by_key)
    candidate_physical_source_records = int(
        request.completion_metrics.get("physical_source_records")
        or request.completion_metrics.get("source_records")
        or 0
    )
    guard_reasons = florida_override("_publication_guard_reasons", _publication_guard_reasons)(
        candidate_provider_count=stage_count,
        candidate_source_record_count=candidate_physical_source_records,
        current_provider_count=baseline.current_provider_count,
        previous_source_record_count=baseline.previous_source_record_count,
        min_first_publish_providers=request.min_first_publish_providers,
        min_publish_ratio=request.min_publish_ratio,
    )
    publication_by_key["volume_guard"] = {
        "allow_volume_drop": request.allow_volume_drop,
        "candidate_providers": stage_count,
        "current_providers": baseline.current_provider_count,
        "source_record_counter_semantics": "physical_input",
        "candidate_source_records": candidate_physical_source_records,
        "previous_source_records": baseline.previous_source_record_count,
        "min_first_publish_providers": request.min_first_publish_providers,
        "min_publish_ratio": request.min_publish_ratio,
        "reasons": guard_reasons,
    }
    if guard_reasons and not request.allow_volume_drop:
        raise RuntimeError("provider_profile_publication_volume_guard:" + ",".join(guard_reasons))


async def _execute_table_swap(
    database: Any,
    session: Any,
    request: ProjectionSwapRequest,
    stage_seal: Mapping[str, Any],
    final_metrics_by_key: dict[str, Any],
    projection_archive: Any,
) -> None:
    utcnow_fn = florida_override("_utcnow", _utcnow)
    await projection_archive.preserve_ordinary_projection_access(session, request.schema, stage_seal)
    projection_tables = await database.all(
        text(
            """
            SELECT tablename
              FROM pg_catalog.pg_tables
             WHERE schemaname = :schema
               AND (
                    tablename = :live_name
                    OR tablename = :old_name
                    OR tablename LIKE :stage_pattern
               )
            """
        ),
        schema=request.schema,
        live_name=request.live_name,
        old_name=request.old_name,
        stage_pattern=f"{request.live_name}_%",
    )
    allowed_name = re.compile(rf"{re.escape(request.live_name)}(?:_old|_[a-f0-9]{{16}})?")
    for projection_table in projection_tables:
        table_name = str(projection_table._mapping["tablename"])
        if not allowed_name.fullmatch(table_name):
            continue
        # Older local/prototype tables used BIGSERIAL for the externally
        # supplied NPI key. A copied sequence default makes DROP old fail
        # after a LIKE-based swap, so remove it from every generation.
        await database.status(f"ALTER TABLE {request.schema}.{table_name} ALTER COLUMN npi DROP DEFAULT;")
    await database.status(f"DROP TABLE IF EXISTS {request.schema}.{request.old_name};")
    await database.status(f"ALTER TABLE IF EXISTS {request.schema}.{request.live_name} RENAME TO {request.old_name};")
    await database.status(f"ALTER TABLE {request.schema}.{request.stage_name} RENAME TO {request.live_name};")
    import_run_model = florida_override("ProviderProfileImportRun", ProviderProfileImportRun)
    await (
        database.update(import_run_model.__table__)
        .where(import_run_model.run_id == request.run_id)
        .values(
            status="completed",
            metrics=final_metrics_by_key,
            error=None,
            finished_at=utcnow_fn(),
        )
        .status()
    )


async def _commit_projection_swap(
    database: Any,
    request: ProjectionSwapRequest,
    stage_seal: Mapping[str, Any],
    stage_count: int,
    projection_archive: Any,
) -> tuple[dict[str, Any], dict[str, Any]]:
    publication_by_key: dict[str, Any] = {
        "stage_table": f"{request.schema}.{request.stage_name}",
        "published_table": f"{request.schema}.{request.live_name}",
        "rollback_table": f"{request.schema}.{request.old_name}",
        "published_rows": stage_count,
        "publication": "atomic_table_swap",
    }
    async with database.transaction() as session:
        await database.scalar(
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_name))"),
            lock_name=f"{request.schema}.{request.live_name}.publication",
        )
        baseline = await _load_live_generation_baseline(database, request)
        _evaluate_swap_guards(request, baseline, stage_count, publication_by_key)
        final_metrics_by_key = {
            **request.completion_metrics,
            "published_providers": stage_count,
            "publication": publication_by_key,
        }
        await _execute_table_swap(database, session, request, stage_seal, final_metrics_by_key, projection_archive)
    return publication_by_key, final_metrics_by_key


async def _publish_projection_swap(
    run_id: str,
    row_batches: AsyncIterator[list[dict[str, Any]]],
    *,
    started_at: datetime,
    completion_metrics: Mapping[str, Any],
    allow_volume_drop: bool,
    min_first_publish_providers: int,
    min_publish_ratio: float,
    control_context: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build and validate a complete generation, then atomically rotate it live."""
    from process import florida_projection_archive as projection_archive
    from process import reference_family_archive as native
    from process import source_profile_result_archive as source_archive

    database = florida_override("db", db)
    projection_model = florida_override("ProviderProfileProjection", ProviderProfileProjection)
    schema = projection_model.__table__.schema or "mrf"
    live_name = getattr(projection_model, "__tablename__", projection_model.__table__.name)
    stage_name = f"{live_name}_{run_id[:16]}"
    if not re.fullmatch(r"[a-z0-9_]+", stage_name):
        raise RuntimeError("provider_profile_stage_name_invalid")

    request = ProjectionSwapRequest(
        run_id=run_id,
        schema=schema,
        live_name=live_name,
        stage_name=stage_name,
        old_name=f"{live_name}_old",
        started_at=started_at,
        completion_metrics=completion_metrics,
        allow_volume_drop=allow_volume_drop,
        min_first_publish_providers=min_first_publish_providers,
        min_publish_ratio=min_publish_ratio,
        control_context=control_context,
    )
    is_handoff_required, stage_seal = await _prepare_projection_stage(
        database, request, projection_archive, source_archive
    )
    stage_table = projection_model.__table__.to_metadata(MetaData(), schema=schema, name=stage_name)
    inserted_count = await _copy_projection_batches(database, request, stage_table, row_batches, native)
    stage_count = await _index_and_validate_stage(database, request, stage_table, inserted_count, native)
    if is_handoff_required:
        return await _handoff_projection_stage(database, request, stage_seal, stage_count, source_archive)
    return await _commit_projection_swap(database, request, stage_seal, stage_count, projection_archive)
