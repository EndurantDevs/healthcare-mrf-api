# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Order a completed candidate's commit against cancellation of its control run."""

from sqlalchemy import cast, func, literal, text, update
from sqlalchemy.dialects.postgresql import JSONB

from api.plan_pricing_projection_contract import FACTOR_CONTRACT, table
from api.plan_pricing_projection_factor_publisher import factor_transaction_active
from db.models import ImportRun, db
from process.control_cancel import _where_control_attempt
from process.plan_pricing_control import CANCEL_FIELD, PUBLISH_FIELD

_IMPORTER = "plan-pricing-projection"
REBUILT_COMMIT_PHASE = "committing rebuilt pricing generation"
REUSED_COMMIT_PHASE = "committing reused pricing generation"
REBUILT_SUCCESS_PHASE = "pricing factor generation published"
REUSED_SUCCESS_PHASE = "pricing factor generation reused"


def _commit_phase_detail(attempt: object) -> str:
    rebuilt_flag = attempt.get("_pricing_factor_rebuilt") if isinstance(attempt, dict) else None
    if rebuilt_flag is True:
        return REBUILT_COMMIT_PHASE
    if rebuilt_flag is False:
        return REUSED_COMMIT_PHASE
    return "committing pricing generation"


def _settled_phase_detail(prior_phase: object, *, is_succeeded: bool) -> str:
    if not is_succeeded:
        return "pricing publication failed"
    if prior_phase == REBUILT_COMMIT_PHASE:
        return REBUILT_SUCCESS_PHASE
    if prior_phase == REUSED_COMMIT_PHASE:
        return REUSED_SUCCESS_PHASE
    return "pricing publication succeeded"


async def prepare_factor_commit(context, receipt):
    """Reserve final publication only after the whole candidate has been validated."""
    run_id = context["control_run_id"]
    attempt = context["context"]
    statement = update(ImportRun).where(
        ImportRun.run_id == run_id,
        ImportRun.importer == _IMPORTER,
        ImportRun.triggered_by == "release",
        ImportRun.params["projection_contract"].as_string() == FACTOR_CONTRACT,
        ImportRun.status == "running",
        ImportRun.metrics[CANCEL_FIELD].as_string().is_(None),
        ImportRun.metrics[PUBLISH_FIELD].as_string().is_(None),
    )
    statement = _where_control_attempt(
        statement, attempt_id=attempt["_control_attempt_id"], attempt_started_at=attempt["_control_attempt_started_at"]
    )
    existing = func.coalesce(cast(ImportRun.metrics, JSONB), literal({}, type_=JSONB))
    async with db.transaction() as session:
        await session.execute(text("SET LOCAL lock_timeout='500ms'"))
        result = await session.execute(
            statement.values(
                status="finalizing",
                phase_detail=_commit_phase_detail(attempt),
                metrics=existing.op("||")(cast({PUBLISH_FIELD: receipt["projection_id"]}, JSONB)),
            )
        )
        if result.rowcount != 1:
            raise ValueError("pricing publication lost its active run")


def has_pending_factor_commit(run):
    """Identify a validated generation waiting for its publisher transaction to finish."""
    params = run.get("params") or {}
    return (
        run.get("importer") == _IMPORTER
        and run.get("triggered_by") == "release"
        and run.get("status") == "finalizing"
        and params.get("projection_contract") == FACTOR_CONTRACT
        and bool((run.get("metrics") or {}).get(PUBLISH_FIELD))
    )


def has_durable_factor_phase(run):
    """Keep the stored cancellation or commit phase visible while the transaction drains."""
    if run.get("importer") != _IMPORTER:
        return False
    from api.plan_pricing_projection_cancel import has_factor_cancel_fence

    return has_factor_cancel_fence(run) or has_pending_factor_commit(run)


async def settle_pending_pricing_run(public_run):
    """Observe a fenced pricing run identically on the status and exact-key routes."""
    if public_run.get("importer") == _IMPORTER:
        from api.plan_pricing_projection_cancel import finish_if_drained, has_factor_cancel_fence

        if has_factor_cancel_fence(public_run):
            return await finish_if_drained(public_run) or public_run
        if has_pending_factor_commit(public_run):
            return await settle_factor_commit(public_run) or public_run
    return None


async def settle_factor_commit(run):
    """Recover a lost commit response after the tagged publisher transaction drains."""
    from api import control_imports as control
    from api.plan_pricing_projection_factor_generation import registered_receipt

    run_id = run["run_id"]
    projection_id = run["metrics"][PUBLISH_FIELD]
    async with db.transaction() as session:
        if await factor_transaction_active(session, run_id):
            return None
        registered_generation = (
            (
                await session.execute(
                    text(f"""SELECT * FROM {table("plan_pricing_factor_generation")}
            WHERE projection_id=:id AND binding_manifest_digest=:digest"""),
                    {"id": projection_id, "digest": run["params"]["binding_manifest_digest"]},
                )
            )
            .mappings()
            .one_or_none()
        )
        receipt_by_field = registered_receipt(registered_generation) if registered_generation is not None else {}
        status = "succeeded" if registered_generation is not None else "failed"
        now = control.utc_now()
        metrics = cast(ImportRun.metrics, JSONB).op("-")(literal(PUBLISH_FIELD)).op("||")(cast(receipt_by_field, JSONB))
        updated = await session.execute(
            update(ImportRun)
            .where(
                ImportRun.run_id == run_id,
                ImportRun.status == "finalizing",
                ImportRun.metrics[PUBLISH_FIELD].as_string() == projection_id,
            )
            .values(
                status=status,
                phase_detail=_settled_phase_detail(
                    run.get("phase_detail"), is_succeeded=registered_generation is not None
                ),
                metrics=metrics,
                heartbeat_at=now,
                finished_at=now,
                progress={**(run.get("progress") or {}), "done": 1, "total": 1, "pct": 100, "message": status},
                error=None
                if registered_generation is not None
                else {"code": "import_failed", "message": "pricing publisher transaction rolled back"},
            )
        )
    current = control.normalize_run(await control._read_control_run(run_id))
    if updated.rowcount:
        control._write_run_live_progress(current, publish_event=False)
        control.enqueue_status_event(current)
    return current
