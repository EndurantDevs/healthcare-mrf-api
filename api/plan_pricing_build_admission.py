# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Admit one release pricing build against its working filesystem."""

import math
import os
import tempfile

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import insert, select, text, update
from sqlalchemy.exc import DBAPIError

from api.plan_pricing_projection_contract import FACTOR_CONTRACT, HEX_DIGEST, table
from api.plan_pricing_projection_factor_generation import COUNT_FIELDS, TABLES, identifier, registered_receipt
from api.plan_pricing_projection_factor_publisher import factor_operation_tag
from api.plan_pricing_projection_factor_storage import factor_schema
from db.models import ImportRun, db
from process.plan_pricing_admission import (
    is_reserved_pricing_run,
    require,
    require_pricing_admission,
    require_release_pricing_replay,
)
from process.plan_pricing_control import (
    CANCEL_FIELD,
    DELIVERY_FIELD,
    initial_delivery,
    pricing_generation_lock_key,
    require_pricing_replay,
)

MIN_FREE_SETTING = "HLTHPRT_PLAN_PRICING_MIN_FREE_BYTES"
_VALIDATE_REPLAY_FIELDS = frozenset({"idempotency_key", "params", "retry_of_run_id", "triggered_by"})


def is_factor_build(importer, params):
    """Identify the release contract whose Job needs a whole build's working space."""
    return importer == "plan-pricing-projection" and (params or {}).get("projection_contract") == FACTOR_CONTRACT


def require_factor_release(run):
    """Require the same release identity as the dedicated publisher before admission."""
    if is_factor_build(run["importer"], run.get("params")):
        require(is_reserved_pricing_run(run) and run.get("triggered_by") == "release", "worker_factor_release_required")


def _capacity_unavailable():
    return ServiceUnavailable("Pricing build capacity is temporarily unavailable.", headers={"Retry-After": "5"})


def require_factor_build_space(run):
    """Defer a new factor build until its working filesystem has calibrated free space."""
    if not is_factor_build(run.get("importer"), run.get("params")):
        return
    try:
        threshold = int(os.environ[MIN_FREE_SETTING])
        disk = os.statvfs(tempfile.gettempdir())
        has_headroom = 0 < threshold < disk.f_bavail * disk.f_frsize
    except KeyError, ValueError, OSError:
        has_headroom = False
    if not has_headroom:
        raise _capacity_unavailable()


async def _admit_in_transaction(run, active_statuses):
    """Use one serializable snapshot for the durable request, occupying run and new insert."""
    async with db.acquire() as connection:
        await connection.status(text("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"))
        if run.get("idempotency_key"):
            existing = await connection.first(
                select(ImportRun.__table__)
                .where(ImportRun.importer == run["importer"], ImportRun.idempotency_key == run["idempotency_key"])
                .limit(1)
            )
            if existing is not None:
                existing_by_field = dict(existing._mapping)
                require_pricing_replay(existing_by_field, run)
                return existing_by_field
        is_factor = is_factor_build(run["importer"], run.get("params"))
        if is_factor:
            factor_operation_tag(run["run_id"])
        occupied = await connection.first(
            select(ImportRun.__table__)
            .where(ImportRun.importer == run["importer"], ImportRun.status.in_(active_statuses))
            .order_by(ImportRun.created_at, ImportRun.run_id)
            .limit(1)
        )
        if occupied is not None:
            if is_factor:
                raise _capacity_unavailable()
            incumbent_by_field = dict(occupied._mapping)
            require_release_pricing_replay(incumbent_by_field, run)
            return incumbent_by_field
        require_factor_build_space(run)
        await connection.status(insert(ImportRun).values(**run))
    return None


async def admit_projection_build(run, active_statuses):
    """Re-read the committed slot if PostgreSQL detects concurrent admissions."""
    for _ in range(2):
        try:
            return await _admit_in_transaction(run, active_statuses)
        except DBAPIError as error:
            if getattr(error.orig, "sqlstate", None) != "40001":
                raise
    raise _capacity_unavailable()


def _is_valid_build_seconds(candidate: object) -> bool:
    return (
        not isinstance(candidate, bool)
        and isinstance(candidate, (int, float))
        and math.isfinite(candidate)
        and candidate >= 0
    )


def _validate_factor_replay_metrics_shape(metrics: dict, params: dict | None) -> None:
    """Validate complete V5 receipt shape, strict types, counts, and derived identity before retirement checks."""
    if metrics.get("contract") != FACTOR_CONTRACT or metrics.get("state") != "ready":
        raise ValueError("pricing_factor_receipt_mismatch")
    for digest_field in ("projection_id", "binding_manifest_digest", "provider_signature", "content_digest"):
        digest_value = metrics.get(digest_field)
        if not isinstance(digest_value, str) or not HEX_DIGEST.fullmatch(digest_value):
            raise ValueError("pricing_factor_receipt_mismatch")
    if (
        isinstance(params, dict)
        and isinstance(params.get("binding_manifest_digest"), str)
        and metrics["binding_manifest_digest"] != params["binding_manifest_digest"]
    ):
        raise ValueError("pricing_factor_receipt_mismatch")
    if identifier(metrics["binding_manifest_digest"], metrics["provider_signature"]) != metrics["projection_id"]:
        raise ValueError("pricing_factor_receipt_mismatch")
    if not _is_valid_build_seconds(metrics.get("build_seconds")):
        raise ValueError("pricing_factor_receipt_mismatch")
    counts_by_name: dict[str, int] = {}
    for count_field in COUNT_FIELDS:
        raw_count = metrics.get(count_field)
        if type(raw_count) is not int or not 0 <= raw_count < 2**63:
            raise ValueError("pricing_factor_receipt_mismatch")
        counts_by_name[count_field] = raw_count
    if (
        counts_by_name["priced_code_count"] > counts_by_name["source_code_count"]
        or bool(counts_by_name["rate_profile_count"]) != bool(counts_by_name["rate_occurrence_count"])
        or bool(counts_by_name["code_pack_count"]) != bool(counts_by_name["code_pack_stored_byte_count"])
        or counts_by_name["prewarm_shape_count"] > 768
        or (
            counts_by_name["prewarm_shape_count"]
            and not (counts_by_name["priced_code_count"] and counts_by_name["provider_cell_count"])
        )
    ):
        raise ValueError("pricing_factor_receipt_mismatch")


def _require_matching_registered_receipt(metrics: dict, registered_row: dict) -> str:
    """Validate receipt field types and semantic agreement; return 'exact' or 'duration_diff'."""
    try:
        expected_by_field = registered_receipt(registered_row)
    except KeyError, TypeError:
        raise ValueError("pricing_factor_receipt_mismatch") from None
    has_build_seconds_diff = False
    for field_name, expected_value in expected_by_field.items():
        actual_value = metrics.get(field_name)
        if field_name == "build_seconds":
            if not _is_valid_build_seconds(actual_value) or not _is_valid_build_seconds(expected_value):
                raise ValueError("pricing_factor_receipt_mismatch")
            if actual_value != expected_value:
                has_build_seconds_diff = True
            continue
        if type(actual_value) is not type(expected_value) or actual_value != expected_value:
            raise ValueError("pricing_factor_receipt_mismatch")
    return "duration_diff" if has_build_seconds_diff else "exact"


async def _require_complete_factor_storage(session, reused_schema: str) -> None:
    try:
        await session.execute(
            text(f'LOCK TABLE "{reused_schema}".plan_pricing_factor_code_pack IN ACCESS SHARE MODE NOWAIT')
        )
    except DBAPIError as error:
        sqlstate = getattr(error.orig, "sqlstate", None)
        if sqlstate in {"42P01", "3F000"}:
            raise ValueError("pricing_factor_storage_missing") from None
        if sqlstate == "55P03":
            raise _capacity_unavailable() from None
        raise
    table_refs = [f'"{reused_schema}".{name}' for name in TABLES]
    present_count = await session.scalar(
        text(
            "SELECT count(*) FROM unnest(CAST(:refs AS text[])) AS t(ref) WHERE pg_catalog.to_regclass(t.ref) IS NOT NULL"
        ),
        {"refs": table_refs},
    )
    if present_count != len(TABLES):
        raise ValueError("pricing_factor_storage_missing")


async def _has_replacement_factor_run(
    session,
    projection_id: str,
    registered_row: dict,
    run_id: str | None,
) -> bool:
    """Confirm a strictly newer succeeded rebuild run published the current registered generation."""
    from api.plan_pricing_projection_completion import REBUILT_SUCCESS_PHASE

    if not run_id:
        return False
    run_table = table("import_run")
    registered_seconds = float(registered_row["build_seconds"])
    registered_content_digest = registered_row.get("content_digest")
    run_entries = (
        (
            await session.execute(
                text(
                    f"SELECT run_id, finished_at, phase_detail, "
                    "metrics->>'build_seconds' AS build_seconds_text, "
                    "metrics->>'content_digest' AS content_digest "
                    f"FROM {run_table} "
                    "WHERE importer = 'plan-pricing-projection' AND status = 'succeeded' "
                    "AND (run_id = :run_id OR metrics->>'projection_id' = :projection_id)"
                ),
                {"projection_id": projection_id, "run_id": run_id},
            )
        )
        .mappings()
        .all()
    )
    replayed_row = next((entry for entry in run_entries if entry["run_id"] == run_id), None)
    if replayed_row is None or replayed_row["finished_at"] is None:
        return False
    replayed_at = replayed_row["finished_at"]
    for run_entry in run_entries:
        if run_entry["run_id"] == run_id or run_entry["phase_detail"] != REBUILT_SUCCESS_PHASE:
            continue
        if registered_content_digest and run_entry["content_digest"] != registered_content_digest:
            continue
        candidate_at = run_entry["finished_at"]
        if candidate_at is None or candidate_at <= replayed_at:
            continue
        raw_seconds = run_entry["build_seconds_text"]
        if raw_seconds is None:
            continue
        try:
            parsed_seconds = float(raw_seconds)
        except ValueError:
            continue
        if _is_valid_build_seconds(parsed_seconds) and parsed_seconds == registered_seconds:
            return True
    return False


async def _verify_and_refresh_factor_replay(session, projection_id: str, metrics: dict, run_id: str | None) -> None:
    from api import control_imports as control

    await session.execute(text("SET LOCAL lock_timeout = '500ms'"))
    registry_name = table("plan_pricing_factor_generation")
    has_registry = await session.scalar(
        text("SELECT pg_catalog.to_regclass(:registry_name) IS NOT NULL"),
        {"registry_name": registry_name},
    )
    if has_registry is not True:
        raise ValueError("pricing_factor_registry_missing")
    is_locked = await session.scalar(
        text("SELECT pg_catalog.pg_try_advisory_xact_lock_shared(pg_catalog.hashtextextended(:lock_key, 0))"),
        {"lock_key": pricing_generation_lock_key(projection_id)},
    )
    if is_locked is not True:
        raise _capacity_unavailable()
    registered_row = (
        (
            await session.execute(
                text(f"SELECT * FROM {registry_name} WHERE projection_id = :id"),
                {"id": projection_id},
            )
        )
        .mappings()
        .one_or_none()
    )
    if registered_row is None:
        raise ValueError("pricing_factor_generation_retired")
    if registered_row["state"] != "ready":
        raise ValueError("pricing_factor_generation_not_ready")
    registered_by_field = dict(registered_row)
    match_kind = _require_matching_registered_receipt(metrics, registered_by_field)
    await _require_complete_factor_storage(session, factor_schema(projection_id))
    if match_kind != "exact":
        is_replaced = await _has_replacement_factor_run(session, projection_id, registered_by_field, run_id)
        if is_replaced:
            raise ValueError("pricing_factor_generation_retired")
        raise ValueError("pricing_factor_receipt_mismatch")
    if run_id:
        updated = await session.execute(
            update(ImportRun)
            .where(ImportRun.run_id == run_id, ImportRun.status == "succeeded")
            .values(heartbeat_at=control.utc_now())
        )
        if updated.rowcount != 1:
            raise _capacity_unavailable()


async def require_live_factor_replay(run):
    """Refuse replaying a succeeded factor run whose generation was retired and refresh live lease timestamp."""
    if run.get("status") != "succeeded" or not is_factor_build(run.get("importer"), run.get("params")):
        return
    metrics = run.get("metrics") if isinstance(run.get("metrics"), dict) else {}
    projection_id = metrics.get("projection_id")
    if not isinstance(projection_id, str) or not HEX_DIGEST.fullmatch(projection_id):
        raise ValueError("pricing_factor_receipt_missing")
    _validate_factor_replay_metrics_shape(metrics, run.get("params") if isinstance(run.get("params"), dict) else None)
    try:
        async with db.transaction() as session:
            await _verify_and_refresh_factor_replay(session, projection_id, metrics, run.get("run_id"))
    except DBAPIError as error:
        sqlstate = getattr(error.orig, "sqlstate", None)
        if sqlstate == "55P03":
            raise _capacity_unavailable() from None
        raise


def _expected_replay_validation_request(payload_by_field: dict) -> dict:
    from api import control_imports as control

    if not isinstance(payload_by_field, dict) or set(payload_by_field) - _VALIDATE_REPLAY_FIELDS:
        raise ValueError("pricing_factor_replay_request_invalid")
    idempotency_key = payload_by_field.get("idempotency_key")
    params_by_field = payload_by_field.get("params")
    triggered_by = payload_by_field.get("triggered_by")
    retry_of_run_id = payload_by_field.get("retry_of_run_id")
    if (
        not isinstance(idempotency_key, str)
        or not idempotency_key.strip()
        or not isinstance(params_by_field, dict)
        or triggered_by != "release"
        or (retry_of_run_id is not None and (not isinstance(retry_of_run_id, str) or not retry_of_run_id.strip()))
        or not is_factor_build("plan-pricing-projection", params_by_field)
    ):
        raise ValueError("pricing_factor_replay_request_invalid")
    return {
        "engine": control.ENGINE_NAME,
        "node_id": os.getenv("HLTHPRT_IMPORT_NODE_ID"),
        "importer": "plan-pricing-projection",
        "idempotency_key": idempotency_key.strip(),
        "retry_of_run_id": retry_of_run_id.strip() if isinstance(retry_of_run_id, str) else None,
        "params": params_by_field,
        "triggered_by": "release",
    }


async def validate_existing_pricing_replay(run_id: str, payload_by_field: dict) -> dict | None:
    """Validate one already-succeeded V5 pricing run and refresh its heartbeat without creating work."""
    from api import control_imports as control

    expected_by_field = _expected_replay_validation_request(payload_by_field)
    durable_run = await control._read_control_run(run_id)
    if durable_run is None:
        return None
    existing_by_field = control.normalize_run(durable_run)
    require_pricing_replay(existing_by_field, expected_by_field)
    if existing_by_field.get("triggered_by") != "release":
        raise ValueError("pricing_factor_replay_request_invalid")
    metrics_by_field = existing_by_field.get("metrics") if isinstance(existing_by_field.get("metrics"), dict) else {}
    if metrics_by_field.get(CANCEL_FIELD) == existing_by_field.get("run_id"):
        raise ValueError("pricing_factor_run_canceled")
    if existing_by_field.get("status") != "succeeded":
        raise ValueError("pricing_factor_run_not_succeeded")
    await require_live_factor_replay(existing_by_field)
    refreshed_run = await control._read_control_run(run_id)
    return control.normalize_run(refreshed_run) if refreshed_run is not None else None


def has_pending_factor_delivery(run):
    """Recognize the original queued intent until its producer records an outcome."""
    return (
        run.get("status") == "queued"
        and is_factor_build(run.get("importer"), run.get("params"))
        and (run.get("metrics") or {}).get(DELIVERY_FIELD) == initial_delivery(run["run_id"])
    )


async def deliver_pending_factor_run(run):
    """Recover the originally admitted send, using its one durable row and canonical ARQ job ID."""
    from api import control_imports as control

    if not has_pending_factor_delivery(run):
        return run
    async with db.transaction() as session:
        result = await session.execute(
            select(ImportRun.__table__).where(ImportRun.run_id == run["run_id"]).with_for_update(skip_locked=True)
        )
        row = result.mappings().one_or_none()
        if row is None:
            # The observer already has the committed run while another controller delivers or cancels it.
            return control.normalize_run(run)
        current_by_field = dict(row)
        if not has_pending_factor_delivery(current_by_field) or current_by_field["phase_detail"] != "created":
            return control.normalize_run(current_by_field)
        require_factor_release(current_by_field)
        require_pricing_admission(current_by_field)
        delivered = await control._enqueue_selected_import(current_by_field)
        if (delivered.get("error") or {}).get("code") == "enqueue_failed":
            raise ServiceUnavailable("Pricing job delivery is pending.", headers={"Retry-After": "5"})
        acknowledged = await control._write_enqueue_result(
            current_by_field["run_id"], current_by_field["importer"], {**current_by_field, **delivered}
        )
    control.enqueue_status_event(acknowledged)
    control._write_run_live_progress(acknowledged, publish_event=False)
    return acknowledged
