# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Admit one release pricing build against its working filesystem."""

import os
import tempfile

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import insert, select, text, update
from sqlalchemy.exc import DBAPIError

from api.plan_pricing_projection_contract import FACTOR_CONTRACT, HEX_DIGEST, table
from api.plan_pricing_projection_factor_generation import registered_receipt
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
    DELIVERY_FIELD,
    initial_delivery,
    pricing_generation_lock_key,
    require_pricing_replay,
)

MIN_FREE_SETTING = "HLTHPRT_PLAN_PRICING_MIN_FREE_BYTES"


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


def _require_matching_registered_receipt(metrics: dict, registered_row: dict) -> None:
    try:
        expected_by_field = registered_receipt(registered_row)
    except KeyError, TypeError:
        raise ValueError("pricing_factor_generation_retired") from None
    for field_name, expected_value in expected_by_field.items():
        if field_name == "state":
            continue
        actual_value = metrics.get(field_name)
        if isinstance(actual_value, bool) != isinstance(expected_value, bool) or actual_value != expected_value:
            raise ValueError("pricing_factor_generation_retired")


async def _verify_and_refresh_factor_replay(session, projection_id: str, metrics: dict, run_id: str | None) -> None:
    from api import control_imports as control

    await session.execute(text("SET LOCAL lock_timeout = '500ms'"))
    is_locked = await session.scalar(
        text("SELECT pg_catalog.pg_try_advisory_xact_lock_shared(pg_catalog.hashtextextended(:lock_key, 0))"),
        {"lock_key": pricing_generation_lock_key(projection_id)},
    )
    if is_locked is not True:
        raise _capacity_unavailable()
    registered_row = (
        (
            await session.execute(
                text(
                    f"SELECT * FROM {table('plan_pricing_factor_generation')} "
                    "WHERE projection_id = :id AND state = 'ready'"
                ),
                {"id": projection_id},
            )
        )
        .mappings()
        .one_or_none()
    )
    if registered_row is None:
        raise ValueError("pricing_factor_generation_retired")
    _require_matching_registered_receipt(metrics, dict(registered_row))
    reused_schema = factor_schema(projection_id)
    await session.execute(
        text(f'LOCK TABLE "{reused_schema}".plan_pricing_factor_code_pack IN ACCESS SHARE MODE NOWAIT')
    )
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
    try:
        async with db.transaction() as session:
            await _verify_and_refresh_factor_replay(session, projection_id, metrics, run.get("run_id"))
    except DBAPIError as error:
        sqlstate = getattr(error.orig, "sqlstate", None)
        if sqlstate in {"42P01", "3F000"}:
            raise ValueError("pricing_factor_generation_retired") from None
        if sqlstate == "55P03":
            raise _capacity_unavailable() from None
        raise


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
