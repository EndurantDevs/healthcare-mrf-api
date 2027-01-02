# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Lifecycle-fenced PTG2 persistence, full-rebuild freshness proof, and address refresh helpers."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sqlalchemy import cast, func, literal
from sqlalchemy.dialects.postgresql import JSONB

from db.connection import db
from db.models import PTG2ImportRun, PTG2PlanMonth, PTG2PriceSet, PTG2ServingRate, PTG2Snapshot
from process.ext.utils import push_objects
from process.ptg_parts.cigna_toc_dispatch import (
    COLLECTION_RUN_PROOF_FIELD,
    check_collection_run_identity,
    collection_run_source,
    require_collection_run_identity,
)
from process.ptg_parts.config import (
    PTG2_DEFAULT_COPY_UPSERT_ROWS,
    PTG2_DEFAULT_DIRECT_COPY_SERVING_RATE,
    PTG2_DEFAULT_STREAMING_DEDUPE,
)
from process.ptg_parts.copy_load import (
    _copy_ignore_ptg2_objects,
    _copy_insert_ptg2_objects,
    _copy_upsert_ptg2_objects,
)
from process.ptg_parts.domain import PTG2_STATUS_BUILDING, PTG2_STATUS_FAILED, PTG2_STATUS_PUBLISHED
from process.ptg_parts.ptg2_plan_catalog_outbox import (
    drain_immutable_plan_catalog_outbox,
    enqueue_immutable_plan_catalog,
)
from process.ptg_parts.ptg2_plan_months import upsert_plan_month_batches
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_v4_stale_metadata_fence import (
    StaleMetadataFenceError,
    guard_attempt_rows,
    has_stale_metadata_marker,
    is_stale_metadata_fence_error,
    lock_writable_snapshot,
    raise_stale_metadata_fence,
)
from process.ptg_parts.ptg2_v4_stale_metadata_types import PTG2_V4_STALE_METADATA_MARKER
from process.ptg_parts.source_pointers import _acquire_source_pointer_gc_lock
from process.ptg_pipeline.compat import ptg_logger, ptg_override

PTG2_AUTO_ADDRESS_REFRESH_ENABLED = False
PTG2_AUTO_ADDRESS_REFRESH_TEST_ENABLED = False
PTG2_AUTO_ADDRESS_REFRESH_LIMIT_PER_SOURCE = 0
PTG2_AUTO_ADDRESS_REFRESH_PUBLISH = True


def _row_mapping(row: Any) -> dict[str, Any]:
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(row, dict):
        return dict(row)
    return dict(row)


def _ptg2_auto_address_refresh_enabled(*, test_mode: bool) -> tuple[bool, str | None]:
    # PTG/TiC files do not carry authoritative provider locations. Address
    # refreshes are now owned by address-bearing sources and the unified address
    # importer, so PTG imports should not rebuild a synthetic pricing address layer by
    # default.
    if not ptg_override("PTG2_AUTO_ADDRESS_REFRESH_ENABLED", PTG2_AUTO_ADDRESS_REFRESH_ENABLED):
        return False, "disabled"
    if test_mode and not ptg_override("PTG2_AUTO_ADDRESS_REFRESH_TEST_ENABLED", PTG2_AUTO_ADDRESS_REFRESH_TEST_ENABLED):
        return False, "test-mode-disabled"
    return True, None


def _ptg2_auto_address_refresh_payload(
    *,
    source_key: str,
    snapshot_id: str,
    import_run_id: str,
    test_mode: bool,
) -> dict[str, Any]:
    params_by_name: dict[str, Any] = {
        "refresh_mode": "full",
        "trigger_source_key": source_key,
        "trigger_snapshot_id": snapshot_id,
        "publish": ptg_override("PTG2_AUTO_ADDRESS_REFRESH_PUBLISH", PTG2_AUTO_ADDRESS_REFRESH_PUBLISH),
    }
    if test_mode:
        params_by_name["test_mode"] = True
    configured_limit = ptg_override(
        "PTG2_AUTO_ADDRESS_REFRESH_LIMIT_PER_SOURCE",
        PTG2_AUTO_ADDRESS_REFRESH_LIMIT_PER_SOURCE,
    )
    limit_per_source = max(configured_limit, 0)
    if limit_per_source:
        params_by_name["limit_per_source"] = limit_per_source
    return {
        "run_id": None,
        "importer": "entity-address-unified",
        "params": params_by_name,
        "idempotency_key": f"entity-address-unified:{source_key}:{snapshot_id}",
        "triggered_by": "ptg_import",
        "schedule_id": None,
        "subscription_id": None,
        "import_id": f"entity-address-unified:{import_run_id}",
    }


async def _enqueue_address_refresh_after_import(
    *,
    source_key: str | None,
    snapshot_id: str,
    import_run_id: str,
    has_serving_files: bool,
    source_scoped_compact: bool,
    test_mode: bool,
) -> dict[str, Any]:
    if not has_serving_files:
        return {"status": "skipped", "reason": "no-serving-files"}
    if not source_scoped_compact:
        return {"status": "skipped", "reason": "not-source-scoped"}
    if not source_key:
        return {"status": "skipped", "reason": "missing-source-key"}
    enabled, reason = ptg_override("_ptg2_auto_address_refresh_enabled", _ptg2_auto_address_refresh_enabled)(
        test_mode=test_mode
    )
    if not enabled:
        return {"status": "skipped", "reason": reason}
    refresh_request = ptg_override("_ptg2_auto_address_refresh_payload", _ptg2_auto_address_refresh_payload)(
        source_key=source_key,
        snapshot_id=snapshot_id,
        import_run_id=import_run_id,
        test_mode=test_mode,
    )
    try:
        from api.control_imports import create_import_run

        run, created = await create_import_run(refresh_request)
        if not isinstance(run, Mapping):
            raise RuntimeError("pricing address refresh admission did not return a run mapping")
        return {
            "status": "queued" if created else "existing",
            "created": bool(created),
            "run_id": run.get("run_id"),
            "importer": run.get("importer") or refresh_request["importer"],
            "idempotency_key": refresh_request["idempotency_key"],
            "params": refresh_request["params"],
        }
    except Exception as exc:
        ptg_logger().exception(
            "Failed to enqueue pricing address refresh after PTG import %s",
            import_run_id,
        )
        return {
            "status": "enqueue_failed",
            "error": str(exc),
            "idempotency_key": refresh_request["idempotency_key"],
            "params": refresh_request["params"],
        }


class PTG2SnapshotInProgressConflict(RuntimeError):
    """Raised when another delivery owns a deterministic snapshot build."""


_SAFE_FULL_REBUILD_METRIC_KEYS = frozenset(
    {
        "full_rebuild",
        "artifacts_observed",
        "raw_artifacts_total",
        "raw_artifacts_reused",
        "raw_artifacts_unique",
        "raw_artifacts_duplicate_identities",
        "logical_artifacts_total",
        "logical_artifacts_reused",
        "logical_artifacts_unique",
        "logical_artifacts_duplicate_identities",
        "logical_artifacts_deferred_hashes",
        "shared_layout_reused",
        "shared_layout_reused_at_seal",
        "existing_snapshot_reused",
        "finalizer_block_source_copy_bytes",
        "finalizer_block_staged_copy_bytes",
        "finalizer_block_source_payload_bytes",
        "finalizer_block_staged_payload_bytes",
        "finalizer_block_reused_payload_bytes",
        "finalizer_block_durable_reused_payload_bytes",
        "finalizer_block_same_copy_reused_payload_bytes",
        "finalizer_block_row_count",
        "finalizer_block_staged_payload_row_count",
        "finalizer_block_reused_payload_row_count",
        "finalizer_block_durable_reused_row_count",
        "finalizer_block_same_copy_reused_row_count",
        "finalizer_block_unique_block_count",
        "finalizer_block_existing_block_count",
        "finalizer_block_new_block_count",
        "finalizer_block_duplicate_block_row_count",
    }
)
_BOOLEAN_FULL_REBUILD_METRIC_KEYS = frozenset(
    {
        "full_rebuild",
        "shared_layout_reused",
        "shared_layout_reused_at_seal",
        "existing_snapshot_reused",
    }
)
_COUNT_FULL_REBUILD_METRIC_KEYS = _SAFE_FULL_REBUILD_METRIC_KEYS - _BOOLEAN_FULL_REBUILD_METRIC_KEYS


class PTG2FullRebuildFreshnessError(RuntimeError):
    """Raised when a controlled rebuild encounters previously completed work."""

    def __init__(self, message: str, metrics_by_name: Mapping[str, Any]):
        super().__init__(message)
        self.metrics_by_name = _safe_full_rebuild_metrics(metrics_by_name)


def _safe_full_rebuild_metrics(
    metrics_by_name: Mapping[str, Any],
) -> dict[str, Any]:
    """Allowlist and type-check proof before it crosses the PTG boundary."""

    safe_metrics_by_name: dict[str, Any] = {}
    for metric_name, metric_value in metrics_by_name.items():
        if metric_name in _BOOLEAN_FULL_REBUILD_METRIC_KEYS and type(metric_value) is bool:
            safe_metrics_by_name[metric_name] = metric_value
        elif metric_name in _COUNT_FULL_REBUILD_METRIC_KEYS and type(metric_value) is int and metric_value >= 0:
            safe_metrics_by_name[metric_name] = metric_value
    return safe_metrics_by_name


def _attach_full_rebuild_failure_metrics(
    error: BaseException,
    metrics_by_name: Mapping[str, Any],
) -> None:
    """Attach safe runtime proof to an exception crossing the control boundary."""

    safe_metrics_by_name = _safe_full_rebuild_metrics(metrics_by_name)
    if safe_metrics_by_name:
        setattr(
            error,
            "ptg_full_rebuild_metrics_by_name",
            safe_metrics_by_name,
        )


def full_rebuild_failure_metrics(error: BaseException) -> dict[str, Any]:
    """Read safe runtime proof from a failed or canceled controlled rebuild."""

    metrics_by_name = getattr(
        error,
        "ptg_full_rebuild_metrics_by_name",
        {},
    )
    if not isinstance(metrics_by_name, Mapping):
        return {}
    return _safe_full_rebuild_metrics(metrics_by_name)


def _ptg2_snapshot_conflict_update_values(
    statement: Any,
    table: Any,
    *,
    incoming_status: str | None,
) -> dict[str, Any]:
    """Build snapshot upsert values while preserving a failed candidate manifest."""

    update_values_by_column = {
        column.name: getattr(statement.excluded, column.name) for column in table.c if column.name != "snapshot_id"
    }
    if incoming_status != PTG2_STATUS_FAILED:
        return update_values_by_column
    empty_jsonb = cast(literal("{}"), JSONB)
    existing_manifest = func.coalesce(cast(table.c.manifest, JSONB), empty_jsonb)
    failure_manifest = func.coalesce(
        cast(statement.excluded.manifest, JSONB),
        empty_jsonb,
    )
    update_values_by_column["manifest"] = cast(
        existing_manifest.op("||")(failure_manifest),
        table.c.manifest.type,
    )
    return update_values_by_column


def _has_stale_metadata_marker(json_column: Any) -> Any:
    """Build the SQL predicate protecting a reconciled metadata row."""

    empty_jsonb = cast(literal("{}"), JSONB)
    envelope = func.coalesce(cast(json_column, JSONB), empty_jsonb)
    return envelope.op("?")(PTG2_V4_STALE_METADATA_MARKER)


async def _store_fenced_snapshot_state(
    session: Any,
    statement: Any,
    table: Any,
    snapshot_attributes: dict[str, Any],
    *,
    is_snapshot_claim: bool,
) -> dict[str, Any]:
    """Store one snapshot state while its exact attempt remains writable."""

    database = ptg_override("db", db)
    guard_fn = ptg_override("guard_attempt_rows", guard_attempt_rows)
    schema_name = ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()
    await guard_fn(
        session,
        database,
        schema_name=schema_name,
        table_name=PTG2Snapshot.__tablename__,
        attempt_rows=[snapshot_attributes],
    )
    stored_row = await statement.first()
    await guard_fn(
        session,
        database,
        schema_name=schema_name,
        table_name=PTG2Snapshot.__tablename__,
        attempt_rows=[snapshot_attributes],
    )
    has_snapshot_claim = stored_row is not None
    if stored_row is None:
        stored_row = await (
            database.select(*table.c).where(table.c.snapshot_id == snapshot_attributes["snapshot_id"]).first()
        )
    snapshot_state = _row_mapping(stored_row)
    if is_snapshot_claim:
        snapshot_state["snapshot_claim_status"] = "acquired" if has_snapshot_claim else "existing"
    return snapshot_state


async def _push_ptg2_snapshot_preserving_publication(
    snapshot_attributes: dict[str, Any],
    *,
    initial_import_run_by_field: dict[str, Any] | None = None,
) -> dict[str, Any]:
    database = ptg_override("db", db)
    table = PTG2Snapshot.__table__
    statement = database.insert(table).values(snapshot_attributes)
    update_values_by_column = _ptg2_snapshot_conflict_update_values(
        statement,
        table,
        incoming_status=snapshot_attributes.get("status"),
    )
    is_snapshot_claim = snapshot_attributes.get("status") == PTG2_STATUS_BUILDING
    conflict_where = (
        table.c.status == PTG2_STATUS_FAILED
        if is_snapshot_claim
        else table.c.status.is_distinct_from(PTG2_STATUS_PUBLISHED)
    )
    conflict_where = conflict_where & ~_has_stale_metadata_marker(table.c.manifest)
    statement = statement.on_conflict_do_update(
        index_elements=["snapshot_id"],
        set_=update_values_by_column,
        where=conflict_where,
    ).returning(*table.c)

    async with database.transaction() as session:
        if is_snapshot_claim:
            initial_options = (
                initial_import_run_by_field.get("options") if isinstance(initial_import_run_by_field, dict) else {}
            )
            claim_source_key = str(
                (initial_options or {}).get("source_key") or f"snapshot_{snapshot_attributes['snapshot_id']}"
            )
            await ptg_override("_acquire_source_pointer_gc_lock", _acquire_source_pointer_gc_lock)(
                session,
                source_key=claim_source_key,
            )
        if initial_import_run_by_field is not None:
            await check_collection_run_identity(database, PTG2ImportRun.__table__, initial_import_run_by_field)
        snapshot_state = await ptg_override("_store_fenced_snapshot_state", _store_fenced_snapshot_state)(
            session,
            statement,
            table,
            snapshot_attributes,
            is_snapshot_claim=is_snapshot_claim,
        )
        should_initialize_attempt = initial_import_run_by_field is not None and (
            snapshot_state.get("snapshot_claim_status") == "acquired"
            or _is_exact_building_attempt_retry(
                snapshot_state,
                initial_import_run_by_field,
            )
        )
        if should_initialize_attempt and initial_import_run_by_field is not None:
            await ptg_override("_push_fenced_import_run", _push_fenced_import_run)(initial_import_run_by_field)
        return snapshot_state


def _is_exact_building_attempt_retry(
    snapshot_state: Mapping[str, Any],
    import_run_attributes: Mapping[str, Any],
) -> bool:
    """Recognize the deterministic attempt while its source lock is held."""

    return (
        snapshot_state.get("snapshot_claim_status") == "existing"
        and snapshot_state.get("status") == PTG2_STATUS_BUILDING
        and snapshot_state.get("import_run_id") == import_run_attributes.get("import_run_id")
    )


async def _push_fenced_import_run(
    import_run_attributes: dict[str, Any],
) -> dict[str, Any]:
    """Upsert one run unless metadata reconciliation fenced the attempt."""

    database = ptg_override("db", db)
    table = PTG2ImportRun.__table__
    statement = database.insert(table).values(import_run_attributes)
    update_values_by_column = {
        column.name: getattr(statement.excluded, column.name) for column in table.c if column.name != "import_run_id"
    }
    stored_options = func.coalesce(cast(table.c.options, JSONB), cast(literal("{}"), JSONB))
    stored_collection = stored_options.op("?")(COLLECTION_RUN_PROOF_FIELD)
    incoming_source = collection_run_source(import_run_attributes.get("options"))
    same_collection = (
        stored_collection & (stored_options["source_file_import_id"] == literal(incoming_source, type_=JSONB))
        if incoming_source is not None
        else ~stored_collection
    )
    statement = statement.on_conflict_do_update(
        index_elements=["import_run_id"],
        set_=update_values_by_column,
        where=~_has_stale_metadata_marker(table.c.report) & same_collection,
    ).returning(*table.c)
    async with database.transaction() as session:
        await ptg_override("guard_attempt_rows", guard_attempt_rows)(
            session,
            database,
            schema_name=ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)(),
            table_name=PTG2ImportRun.__tablename__,
            attempt_rows=[import_run_attributes],
        )
        stored_row = await statement.first()
        if stored_row is not None:
            return _row_mapping(stored_row)
        existing_row = await (
            database.select(*table.c).where(table.c.import_run_id == import_run_attributes["import_run_id"]).first()
        )
        existing_state = _row_mapping(existing_row)
        if has_stale_metadata_marker(existing_state.get("report")):
            raise StaleMetadataFenceError("PTG import run was metadata-reconciled")
        require_collection_run_identity(existing_state.get("options"), import_run_attributes.get("options"))
        return existing_state


async def _push_fenced_ptg2_plan_months(
    plan_month_entries: list[dict[str, Any]],
) -> None:
    """Upsert plan-month rows while holding every snapshot fence row."""

    database = ptg_override("db", db)
    write_plan_months = ptg_override("_write_fenced_ptg2_plan_months", _write_fenced_ptg2_plan_months)
    async with database.transaction() as session:
        await write_plan_months(
            session,
            plan_month_entries=plan_month_entries,
        )


async def _write_fenced_ptg2_plan_months(
    session: Any,
    *,
    plan_month_entries: list[dict[str, Any]],
) -> None:
    """Write source-local plan months in an existing bounded unit of work."""

    if not plan_month_entries:
        return
    database = ptg_override("db", db)
    schema_name = ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()
    lock_snapshot = ptg_override("lock_writable_snapshot", lock_writable_snapshot)
    snapshot_ids = sorted(
        {str(entry.get("snapshot_id") or "") for entry in plan_month_entries if entry.get("snapshot_id")}
    )
    for snapshot_id in snapshot_ids:
        await lock_snapshot(
            session,
            database,
            schema_name=schema_name,
            snapshot_id=snapshot_id,
        )
    await upsert_plan_month_batches(plan_month_entries)


async def _persist_plan_months_and_catalog_request(
    *,
    snapshot_id: str,
    plan_month_rows: list[dict[str, Any]],
    plan_rows: list[dict[str, Any]],
    alias_rows: list[dict[str, Any]],
) -> str:
    """Commit local plan scope and its replayable compatibility work together."""

    database = ptg_override("db", db)
    write_plan_months = ptg_override("_write_fenced_ptg2_plan_months", _write_fenced_ptg2_plan_months)
    async with database.transaction() as session:
        await write_plan_months(
            session,
            plan_month_entries=plan_month_rows,
        )
        request = await enqueue_immutable_plan_catalog(
            session,
            snapshot_id=snapshot_id,
            plan_rows=plan_rows,
            alias_rows=alias_rows,
        )
    drain = await drain_immutable_plan_catalog_outbox(
        max_requests=1,
        request_id=request.request_id,
    )
    if drain.persisted:
        return "persisted"
    return "deferred"


def _ptg2_model_schema_name(cls: Any) -> str:
    return (
        getattr(getattr(cls, "__table__", None), "schema", None)
        or ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()
    )


async def _push_fenced_ptg2_objects_direct(
    object_entries: list[dict[str, Any]],
    cls: Any,
    *,
    rewrite: bool,
) -> None:
    """Use the ordinary writer only while the exact attempt is writable."""

    database = ptg_override("db", db)
    push_fn = ptg_override("push_objects", push_objects)
    async with database.transaction() as session:
        await ptg_override("guard_attempt_rows", guard_attempt_rows)(
            session,
            database,
            schema_name=_ptg2_model_schema_name(cls),
            table_name=cls.__tablename__,
            attempt_rows=object_entries,
        )
        try:
            await push_fn(
                object_entries,
                cls,
                rewrite=rewrite,
                use_copy=False,
            )
        except TypeError as exc:
            if "use_copy" not in str(exc):
                raise
            await push_fn(object_entries, cls, rewrite=rewrite)


async def _has_completed_specialized_ptg2_write(
    object_entries: list[dict[str, Any]],
    cls: Any,
    *,
    rewrite: bool,
) -> bool:
    """Try enabled PTG COPY paths before the ordinary fenced writer."""

    if cls is PTG2PriceSet and ptg_override("PTG2_DEFAULT_STREAMING_DEDUPE", PTG2_DEFAULT_STREAMING_DEDUPE):
        try:
            await ptg_override("_copy_ignore_ptg2_objects", _copy_ignore_ptg2_objects)(object_entries, cls)
            return True
        except Exception as exc:
            if is_stale_metadata_fence_error(exc):
                raise_stale_metadata_fence(exc)
            ptg_logger().warning("PTG2 copy/ignore fallback for %s: %s", cls.__tablename__, exc)
    if cls is PTG2ServingRate and ptg_override(
        "PTG2_DEFAULT_DIRECT_COPY_SERVING_RATE", PTG2_DEFAULT_DIRECT_COPY_SERVING_RATE
    ):
        try:
            await ptg_override("_copy_insert_ptg2_objects", _copy_insert_ptg2_objects)(object_entries, cls)
            return True
        except Exception as exc:
            if is_stale_metadata_fence_error(exc):
                raise_stale_metadata_fence(exc)
            ptg_logger().warning("PTG2 direct COPY fallback for %s: %s", cls.__tablename__, exc)
    copy_upsert_rows = ptg_override("PTG2_DEFAULT_COPY_UPSERT_ROWS", PTG2_DEFAULT_COPY_UPSERT_ROWS)
    if rewrite and len(object_entries) >= max(copy_upsert_rows, 1):
        try:
            await ptg_override("_copy_upsert_ptg2_objects", _copy_upsert_ptg2_objects)(object_entries, cls)
            return True
        except Exception as exc:
            if is_stale_metadata_fence_error(exc):
                raise_stale_metadata_fence(exc)
            ptg_logger().warning("PTG2 copy/upsert fallback for %s: %s", cls.__tablename__, exc)
    return False


async def _push_ptg2_objects(
    object_entries: list[dict[str, Any]],
    cls: Any,
    rewrite: bool = True,
    initial_import_run_by_field: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Route PTG writes through their lifecycle-fenced storage path."""

    if object_entries and cls is PTG2Snapshot and rewrite:
        if len(object_entries) != 1:
            raise ValueError("PTG snapshot state writes must contain exactly one row")
        initial_run_kwargs = (
            {"initial_import_run_by_field": (initial_import_run_by_field)}
            if initial_import_run_by_field is not None
            else {}
        )
        return await ptg_override(
            "_push_ptg2_snapshot_preserving_publication", _push_ptg2_snapshot_preserving_publication
        )(
            object_entries[0],
            **initial_run_kwargs,
        )
    if object_entries and cls is PTG2ImportRun and rewrite:
        if len(object_entries) != 1:
            raise ValueError("PTG import-run writes must contain exactly one row")
        return await ptg_override("_push_fenced_import_run", _push_fenced_import_run)(object_entries[0])
    if object_entries and cls is PTG2PlanMonth and rewrite:
        await ptg_override("_push_fenced_ptg2_plan_months", _push_fenced_ptg2_plan_months)(object_entries)
        return None
    if object_entries and await _has_completed_specialized_ptg2_write(
        object_entries,
        cls,
        rewrite=rewrite,
    ):
        return None
    await ptg_override("_push_fenced_ptg2_objects_direct", _push_fenced_ptg2_objects_direct)(
        object_entries, cls, rewrite=rewrite
    )
    return None
