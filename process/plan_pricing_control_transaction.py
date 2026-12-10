# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Validate a persisted pricing run in the transaction that claims its worker."""

from contextlib import asynccontextmanager

from sqlalchemy import select, text

from db.models import ImportRun, db
from db.plan_release_storage import plan_release_schema, storage_relation
from process.plan_pricing_admission import require_pricing_admission, require_pricing_retry_lineage


async def _read_pricing_retry_parent(run_id):
    """Use durable request and terminal state without reconciling another run."""
    result = await db.execute(
        select(ImportRun.__table__).where(ImportRun.run_id == run_id, ImportRun.importer == "plan-pricing-projection")
    )
    return result.mappings().one_or_none()


async def admit_pricing_request(request):
    """Check release admission and durable ancestry before reuse or insertion."""
    require_pricing_admission(request)
    await require_pricing_retry_lineage(request, _read_pricing_retry_parent)


async def pricing_driver(session):
    """Use the physical connection belonging to this owned writer transaction."""
    await session.execute(text("SELECT 1"))
    connection = await session.connection()
    return (await connection.get_raw_connection()).driver_connection


@asynccontextmanager
async def pricing_worker_claim_transaction(control_task):
    """Read the actual persisted importer before its initial claim."""
    if not control_task.get("run_id"):
        yield
        return
    async with db.transaction() as session:
        driver = await pricing_driver(session)
        row = await driver.fetchrow(
            f"SELECT * FROM {storage_relation(plan_release_schema(), 'import_run')} WHERE run_id=$1 AND importer='plan-pricing-projection'",
            control_task["run_id"],
        )
        if row is not None:
            require_pricing_admission(dict(row))
        yield
