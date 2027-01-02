# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Published-snapshot manifest inspection, source pointer reconciliation, and allowed pointer cutover."""

from __future__ import annotations

import datetime
import json
from collections.abc import Mapping
from typing import Any

from db.connection import db
from process.ptg_parts.allowed_amounts import PTG2_ALLOWED_AMOUNT_CONTRACT
from process.ptg_parts.domain import PTG2_STATUS_PUBLISHED
from process.ptg_parts.progress import _utcnow
from process.ptg_parts.ptg2_legacy_global_projection_queue import (
    drain_legacy_global_projection_queue,
    mark_legacy_global_projection_dirty,
)
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.snapshot_cleanup import _missing_snapshot_serving_resources
from process.ptg_parts.source_pointers import (
    _acquire_source_pointer_gc_lock,
    _activate_ptg2_source_candidate_in_transaction,
    _allowed_source_pointer_key,
    _compare_and_swap_source_pointer,
    _current_source_snapshot_id,
    _publish_ptg2_source_pointers,
)
from process.ptg_pipeline.compat import ptg_override
from process.ptg_pipeline.job_identity import (
    _current_allowed_snapshot_id,
    _frozen_manifest_result_fields,
    _published_allowed_metrics,
)


def _published_snapshot_manifest(snapshot_attributes: dict[str, Any]) -> dict[str, Any]:
    manifest = snapshot_attributes.get("manifest")
    if isinstance(manifest, dict):
        return manifest
    if isinstance(manifest, str):
        try:
            parsed = json.loads(manifest)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _published_snapshot_serving_index(
    snapshot_attributes: dict[str, Any],
) -> dict[str, Any]:
    serving_index = ptg_override("_published_snapshot_manifest", _published_snapshot_manifest)(snapshot_attributes).get(
        "serving_index"
    )
    return dict(serving_index) if isinstance(serving_index, dict) else {}


async def _reconcile_already_published_snapshot(
    *,
    snapshot_attributes: dict[str, Any],
    snapshot_id: str,
    source_key: str,
    import_month: datetime.date,
) -> dict[str, Any]:
    """Repair every current pointer represented by a published manifest."""

    manifest = ptg_override("_published_snapshot_manifest", _published_snapshot_manifest)(snapshot_attributes)
    serving_index = ptg_override("_published_snapshot_serving_index", _published_snapshot_serving_index)(
        snapshot_attributes
    )
    pointer_reconciliation_by_field = await ptg_override(
        "_reconcile_serving_snapshot_pointer", _reconcile_serving_snapshot_pointer
    )(
        snapshot_attributes=snapshot_attributes,
        snapshot_id=snapshot_id,
        source_key=source_key,
        import_month=import_month,
        serving_index=serving_index,
    )

    allowed_amount_index = manifest.get("allowed_amount_index")
    if (
        isinstance(allowed_amount_index, Mapping)
        and allowed_amount_index.get("contract") == PTG2_ALLOWED_AMOUNT_CONTRACT
    ):
        allowed_previous_snapshot_id = allowed_amount_index.get("previous_snapshot_id")
        allowed_pointer_result = await ptg_override(
            "_reconcile_allowed_snapshot_pointer", _reconcile_allowed_snapshot_pointer
        )(
            source_key=source_key,
            snapshot_id=snapshot_id,
            previous_snapshot_id=(str(allowed_previous_snapshot_id) if allowed_previous_snapshot_id else None),
            import_month=import_month,
        )
        if pointer_reconciliation_by_field is None:
            return allowed_pointer_result
        pointer_reconciliation_by_field["allowed_amount_pointer"] = allowed_pointer_result
    if pointer_reconciliation_by_field is None:
        return {
            "status": "not_applicable",
            "reason": "snapshot has no current-source lifecycle",
        }
    return pointer_reconciliation_by_field


async def _reconcile_serving_snapshot_pointer(
    *,
    snapshot_attributes: dict[str, Any],
    snapshot_id: str,
    source_key: str,
    import_month: datetime.date,
    serving_index: Mapping[str, Any],
) -> dict[str, Any] | None:
    """Repair the negotiated serving pointer when the snapshot owns one."""

    if serving_index.get("storage") != "manifest_snapshot":
        return None
    previous_snapshot_id = snapshot_attributes.get("previous_snapshot_id")
    current_snapshot_id = await ptg_override("_current_source_snapshot_id", _current_source_snapshot_id)(source_key)
    allowed_current_ids = {
        snapshot_id,
        str(previous_snapshot_id) if previous_snapshot_id else None,
        None,
    }
    if current_snapshot_id not in allowed_current_ids:
        return {
            "status": "superseded",
            "source_key": source_key,
            "snapshot_id": snapshot_id,
            "current_snapshot_id": current_snapshot_id,
        }
    schema_name = ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()

    async def validate_serving_resources(_session: Any) -> None:
        """Reject published snapshots whose serving resources were cleaned."""
        missing_tables, missing_artifacts = await ptg_override(
            "_missing_snapshot_serving_resources", _missing_snapshot_serving_resources
        )(
            schema_name,
            snapshot_id,
            dict(serving_index),
        )
        if missing_tables or missing_artifacts:
            missing_resources = [*missing_tables, *missing_artifacts]
            raise RuntimeError("Published PTG snapshot serving resources are missing: " + ", ".join(missing_resources))

    return await ptg_override("_publish_ptg2_source_pointers", _publish_ptg2_source_pointers)(
        source_key=source_key,
        snapshot_id=snapshot_id,
        previous_snapshot_id=(str(previous_snapshot_id) if previous_snapshot_id else None),
        import_month=import_month,
        updated_at=ptg_override("_utcnow", _utcnow)(),
        snapshot_attributes=snapshot_attributes,
        locked_validator=validate_serving_resources,
    )


async def _publish_allowed_current_pointer(
    *,
    source_key: str,
    snapshot_id: str,
    previous_snapshot_id: str | None,
    import_month: datetime.date,
    updated_at: datetime.datetime,
) -> dict[str, Any]:
    """Advance the isolated allowed-evidence current pointer."""

    database = ptg_override("db", db)
    pointer_source_key = _allowed_source_pointer_key(source_key)
    schema_name = ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()
    async with database.transaction() as session:
        await ptg_override("_acquire_source_pointer_gc_lock", _acquire_source_pointer_gc_lock)(
            session,
            source_key=source_key,
        )
        await ptg_override("_compare_and_swap_source_pointer", _compare_and_swap_source_pointer)(
            session,
            schema_name=schema_name,
            source_key=pointer_source_key,
            snapshot_id=snapshot_id,
            previous_snapshot_id=previous_snapshot_id,
            import_month=import_month,
            updated_at=updated_at,
        )
    return {
        "status": "promoted",
        "source_key": pointer_source_key,
        "snapshot_id": snapshot_id,
        "previous_snapshot_id": previous_snapshot_id,
    }


async def _publish_mixed_candidate_current_pointers(
    *,
    source_key: str,
    snapshot_id: str,
    previous_snapshot_id: str | None,
    previous_allowed_snapshot_id: str | None,
    import_month: datetime.date,
    updated_at: datetime.datetime,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Atomically activate negotiated and allowed pointers for one candidate."""

    database = ptg_override("db", db)
    schema_name = ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)()
    async with database.transaction() as session:
        await ptg_override("_acquire_source_pointer_gc_lock", _acquire_source_pointer_gc_lock)(
            session,
            source_key=source_key,
        )
        negotiated_pointer_result = await ptg_override(
            "_activate_ptg2_source_candidate_in_transaction", _activate_ptg2_source_candidate_in_transaction
        )(
            session,
            schema_name=schema_name,
            source_key=source_key,
            snapshot_id=snapshot_id,
            expected_current_snapshot_id=previous_snapshot_id,
        )
        await ptg_override("mark_legacy_global_projection_dirty", mark_legacy_global_projection_dirty)(
            session,
            schema_name=schema_name,
            source_key=source_key,
        )
    projection_drain = await ptg_override("drain_legacy_global_projection_queue", drain_legacy_global_projection_queue)(
        max_requests=1,
        source_key=source_key,
    )
    global_pointer_status = "reconciled" if projection_drain.reconciled == 1 else "deferred"
    if "global_pointer" in negotiated_pointer_result:
        negotiated_pointer_result["global_pointer"] = global_pointer_status
    allowed_pointer_result = negotiated_pointer_result.get("allowed_amount_pointer")
    if not isinstance(allowed_pointer_result, dict):
        raise RuntimeError("mixed candidate activation did not publish its allowed pointer")
    expected_allowed_source_key = _allowed_source_pointer_key(source_key)
    if (
        allowed_pointer_result.get("source_key") != expected_allowed_source_key
        or allowed_pointer_result.get("snapshot_id") != snapshot_id
        or allowed_pointer_result.get("previous_snapshot_id") != previous_allowed_snapshot_id
    ):
        raise RuntimeError("mixed candidate activation returned an inconsistent allowed pointer")
    return negotiated_pointer_result, allowed_pointer_result


async def _reconcile_allowed_snapshot_pointer(
    *,
    source_key: str,
    snapshot_id: str,
    previous_snapshot_id: str | None,
    import_month: datetime.date,
) -> dict[str, Any]:
    """Repair an allowed current pointer for an idempotent published rerun."""

    current_snapshot_id = await ptg_override("_current_allowed_snapshot_id", _current_allowed_snapshot_id)(source_key)
    allowed_current_ids = {
        snapshot_id,
        previous_snapshot_id,
        None,
    }
    if current_snapshot_id not in allowed_current_ids:
        return {
            "status": "superseded",
            "source_key": _allowed_source_pointer_key(source_key),
            "snapshot_id": snapshot_id,
            "current_snapshot_id": current_snapshot_id,
        }
    return await ptg_override("_publish_allowed_current_pointer", _publish_allowed_current_pointer)(
        source_key=source_key,
        snapshot_id=snapshot_id,
        previous_snapshot_id=previous_snapshot_id,
        import_month=import_month,
        updated_at=ptg_override("_utcnow", _utcnow)(),
    )


def _already_published_result(
    *,
    snapshot_attributes: dict[str, Any],
    snapshot_id: str,
    import_run_id: str,
    source_key: str,
    import_month: datetime.date,
    pointer_reconciliation: dict[str, Any],
) -> dict[str, Any]:
    """Build an idempotent success result from one published snapshot."""

    manifest = _published_snapshot_manifest(snapshot_attributes)
    serving_index = manifest.get("serving_index")
    serving_index = serving_index if isinstance(serving_index, dict) else {}
    rate_count = manifest.get(
        "serving_rates",
        manifest.get(
            "rate_count",
            serving_index.get("serving_rates", serving_index.get("rate_count")),
        ),
    )
    allowed_amount_index = manifest.get("allowed_amount_index")
    allowed_amount_index = allowed_amount_index if isinstance(allowed_amount_index, dict) else {}
    allowed_metrics_by_name = _published_allowed_metrics(
        manifest,
        allowed_amount_index,
    )
    has_allowed_amount_snapshot = allowed_amount_index.get("contract") == PTG2_ALLOWED_AMOUNT_CONTRACT
    return {
        "status": "succeeded",
        "publish_status": "already_published",
        "already_published": True,
        "message": (
            "PTG allowed-amount snapshot is already published"
            if has_allowed_amount_snapshot
            else "PTG snapshot is already published; serving pointers were reconciled"
        ),
        "import_run_id": str(snapshot_attributes.get("import_run_id") or import_run_id),
        "snapshot_id": snapshot_id,
        "source_key": source_key,
        "import_month": import_month.isoformat(),
        "serving_rates": rate_count,
        "rate_count": rate_count,
        "arch_version": manifest.get("arch_version"),
        "activation_status": manifest.get("activation_status"),
        "snapshot_status": PTG2_STATUS_PUBLISHED,
        "source_file_versions": manifest.get("source_file_versions") or [],
        **_frozen_manifest_result_fields(manifest),
        **allowed_metrics_by_name,
        "address_refresh": manifest.get("address_refresh"),
        "pointer_reconciliation": pointer_reconciliation,
    }
