# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Admit one release pricing build against its working filesystem."""

import os
import tempfile

from sanic.exceptions import ServiceUnavailable
from sqlalchemy import insert, select, text
from sqlalchemy.exc import DBAPIError

from api.plan_pricing_projection_contract import FACTOR_CONTRACT
from api.plan_pricing_projection_factor_publisher import factor_operation_tag
from db.models import ImportRun, db
from process.plan_pricing_admission import (
    is_reserved_pricing_run,
    require,
    require_pricing_admission,
    require_release_pricing_replay,
)
from process.plan_pricing_control import DELIVERY_FIELD, initial_delivery, require_pricing_replay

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
