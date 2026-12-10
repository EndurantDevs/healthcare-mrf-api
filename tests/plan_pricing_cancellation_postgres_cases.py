# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Order a real database commit or rollback against an exact operator cancellation."""

import asyncio
import json
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker

from api import control_imports as control
from api import plan_pricing_projection_cancel as cancel
from api import plan_pricing_projection_completion as completion
from api import plan_pricing_projection_contract as contract
from api import plan_pricing_worker_policy as worker_policy
from api.plan_pricing_projection_factor_generation import COUNT_FIELDS, FACTOR_CONTRACT
from api.plan_pricing_projection_factor_publisher import factor_operation_tag, tag_factor_transaction
from db.models import ImportRun
from process import control_lifecycle
from process.plan_pricing_admission import WORK_LIMITS_SETTING
from process.plan_pricing_control import CANCEL_FIELD, PUBLISH_FIELD


@pytest.fixture
async def factor_control_database(migrated_v3_database, monkeypatch):
    schema = migrated_v3_database.schema
    mapped = migrated_v3_database.engine.execution_options(schema_translate_map={ImportRun.__table__.schema: schema})
    factory = async_sessionmaker(mapped, expire_on_commit=False)
    store = SimpleNamespace(transaction=factory.begin)
    for module in (completion, cancel):
        monkeypatch.setattr(module, "db", store)
    monkeypatch.setattr(completion, "table", lambda name: f'"{schema}"."{name}"')

    async def current(run_id):
        async with factory.begin() as s:
            return dict(
                (await s.execute(select(*ImportRun.__table__.c).where(ImportRun.run_id == run_id))).mappings().one()
            )

    monkeypatch.setattr(control, "_read_control_run", current)
    monkeypatch.setattr(control, "_write_run_live_progress", lambda *a, **k: None)
    monkeypatch.setattr(control, "enqueue_status_event", lambda *a, **k: None)
    path = Path(__file__).resolve().parents[1] / "alembic/versions/20261210220000_pricing_factor_graph.py"
    spec = spec_from_file_location("pricing_cancel_registry", path)
    migration = module_from_spec(spec)
    spec.loader.exec_module(migration)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)

    def install(sync):
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(sync)))
        migration.upgrade()
        ImportRun.__table__.create(sync)

    async with mapped.begin() as conn:
        await conn.exec_driver_sql(f'ALTER TABLE "{schema}".import_run RENAME TO original_fixture_runs')
        await conn.run_sync(install)
    return factory, current, schema


async def _running_projection(factory):
    run_id = "run_" + uuid4().hex
    params_by_name = {"projection_contract": FACTOR_CONTRACT, "binding_manifest_digest": "d" * 64}
    progress_by_name = {"attempt_id": run_id + ":one", "attempt_started_at": "2020-01-01T00:00:00Z"}
    control_context_by_name = {
        "control_run_id": run_id,
        "context": {
            "_control_attempt_id": progress_by_name["attempt_id"],
            "_control_attempt_started_at": progress_by_name["attempt_started_at"],
        },
    }
    async with factory.begin() as control_session:
        await control_session.execute(
            insert(ImportRun).values(
                run_id=run_id,
                engine="example",
                node_id="example",
                importer="plan-pricing-projection",
                idempotency_key="plan-pricing-projection:" + "a" * 64,
                triggered_by="release",
                status="running",
                params=params_by_name,
                progress=progress_by_name,
                metrics={},
            )
        )
    return run_id, control_context_by_name, params_by_name["binding_manifest_digest"]


def _bind_lifecycle_queries(factory, monkeypatch):
    async def execute_in_schema(statement):
        async with factory.begin() as s:
            return await s.execute(statement)

    async def persist_heartbeat(statement):
        result = await execute_in_schema(statement)
        return len(result.all())

    monkeypatch.setattr(control, "db", SimpleNamespace(execute=execute_in_schema))
    monkeypatch.setattr(control, "read_live_progress", lambda *_: None)
    monkeypatch.setattr(control_lifecycle, "_execute_control_run_update", persist_heartbeat)
    monkeypatch.setattr(control_lifecycle, "read_live_progress", lambda *_: None)


async def _stage_tagged_publication(publisher, schema, run_id, projection_id, binding_digest):
    counts = dict.fromkeys(COUNT_FIELDS, 0)
    await publisher.execute(text("SET LOCAL client_connection_check_interval=500"))
    await tag_factor_transaction(publisher, run_id)
    assert await publisher.scalar(text("SELECT current_setting('application_name')")) == factor_operation_tag(run_id)
    assert await publisher.scalar(
        text("SELECT current_setting('client_connection_check_interval')::interval = interval '500ms'")
    )
    await publisher.execute(
        text(f"""INSERT INTO "{schema}".plan_pricing_factor_generation VALUES
        (:id,:contract,'ready',:digest,'[]',repeat('1',64),repeat('2',64),CAST(:counts AS jsonb),1)"""),
        {
            "id": projection_id,
            "contract": FACTOR_CONTRACT,
            "digest": binding_digest,
            "counts": json.dumps(counts),
        },
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("winner", ["cancel", "commit", "rollback"])
async def test_factor_publication_and_operator_cancel_have_one_outcome(factor_control_database, winner, monkeypatch):
    """A canceled build cannot publish and a committed build retains its complete result."""
    factory, current, schema = factor_control_database
    run_id, control_context_by_name, binding_digest = await _running_projection(factory)
    _bind_lifecycle_queries(factory, monkeypatch)
    projection_id = uuid4().hex * 2
    async with factory() as publisher:
        await _stage_tagged_publication(publisher, schema, run_id, projection_id, binding_digest)
        if winner == "cancel":
            assert (await cancel._reserve(run_id))["metrics"][CANCEL_FIELD] == run_id
            with pytest.raises(ValueError, match="lost its active run"):
                await completion.prepare_factor_commit(control_context_by_name, {"projection_id": projection_id})
            await publisher.rollback()
            async with factory.begin() as reader:
                assert not await reader.scalar(
                    text(
                        f'SELECT EXISTS(SELECT 1 FROM "{schema}".plan_pricing_factor_generation WHERE projection_id=:id)'
                    ),
                    {"id": projection_id},
                )
            return
        await completion.prepare_factor_commit(control_context_by_name, {"projection_id": projection_id})
        pending = await current(run_id)
        assert pending["metrics"][PUBLISH_FIELD] == projection_id and await cancel._reserve(run_id) is None
        assert not await control_lifecycle._is_control_run_heartbeat_persisted(
            run_id,
            "project",
            attempt_id=control_context_by_name["context"]["_control_attempt_id"],
            attempt_started_at=control_context_by_name["context"]["_control_attempt_started_at"],
        )
        assert (
            await control.find_importer_run_by_idempotency_key(
                "plan-pricing-projection", "plan-pricing-projection:" + "a" * 64
            )
        )["status"] == "finalizing"
        if winner == "commit":
            await publisher.commit()
        else:
            await publisher.rollback()
    settled = await control.find_importer_run_by_idempotency_key(
        "plan-pricing-projection", "plan-pricing-projection:" + "a" * 64
    )
    assert settled["status"] == ("succeeded" if winner == "commit" else "failed")
    if winner == "commit":
        assert settled["metrics"]["projection_id"] == projection_id and settled["metrics"]["source_code_count"] == 0
    assert PUBLISH_FIELD not in settled["metrics"] and CANCEL_FIELD not in settled["metrics"]


@pytest.mark.asyncio
async def test_factor_cancellation_orders_concurrent_launch(factor_control_database, monkeypatch):
    """The committed cancellation can only precede or follow a complete worker launch."""
    factory, _, schema = factor_control_database
    run_id, _, _ = await _running_projection(factory)
    monkeypatch.setattr(worker_policy, "plan_release_schema", lambda: schema)
    monkeypatch.setenv(
        WORK_LIMITS_SETTING,
        json.dumps(
            dict.fromkeys(
                (
                    "code_membership_probes",
                    "code_member_cells",
                    "projection_membership_probes",
                    "projection_member_cells",
                ),
                100,
            )
        ),
    )
    async with factory.begin() as launching:
        # The normal guarded launcher has already begun its SQL transaction.
        await launching.scalar(text("SELECT 1"))
        native = await (await launching.connection()).get_raw_connection()
        assert native.driver_connection.is_in_transaction()
        assert (await worker_policy.admit_pricing_worker(native.driver_connection, run_id))[0] == run_id
        with pytest.raises(DBAPIError, match="lock timeout"):
            await cancel._reserve(run_id)
    assert (await cancel._reserve(run_id))["status"] == "canceling"
    async with factory.begin() as next_launch:
        native = await (await next_launch.connection()).get_raw_connection()
        with pytest.raises(ValueError, match="worker_factor_inactive"):
            await worker_policy.admit_pricing_worker(native.driver_connection, run_id)


@pytest.mark.asyncio
async def test_factor_cancel_retries_keep_proven_queue_cleanup(factor_control_database):
    """Retrying the same decision can recover separate queue and worker outages."""
    factory, current, _ = factor_control_database
    run_id, _, _ = await _running_projection(factory)
    await cancel._reserve(run_id)
    removal_by_field = {"redis": True, "removed": True}
    await cancel._record_signal(
        run_id, {"redis": True, "arq_cleanup": removal_by_field, "kubernetes": {"enabled": False}}
    )
    await cancel._record_signal(
        run_id,
        {"redis": False, "arq_cleanup": {"redis": True, "identity_unavailable": True}, "kubernetes": {"enabled": True}},
    )
    signal = (await current(run_id))["metrics"]["cancel_signal"]
    assert signal == {"redis": True, "arq_cleanup": removal_by_field, "kubernetes": {"enabled": True}}
    # A slow retry observed a Kubernetes error before the successful delivery committed.
    stale_signal_by_field = {"redis": False, "arq_cleanup": {"redis": False}, "kubernetes": {"enabled": False}}
    assert await cancel._record_signal(run_id, stale_signal_by_field) == signal
    assert (await current(run_id))["metrics"]["cancel_signal"] == signal
    conflict_by_field = {**signal, "kubernetes": {"enabled": False, "identity_mismatch": True}}
    assert await cancel._record_signal(run_id, conflict_by_field) == conflict_by_field
    assert await cancel._record_signal(run_id, stale_signal_by_field) == conflict_by_field
    assert not cancel._signal_confirmed((await current(run_id))["metrics"]["cancel_signal"])
    assert await cancel._record_signal(run_id, signal) == signal
    assert cancel._signal_confirmed((await current(run_id))["metrics"]["cancel_signal"])
    mismatch_by_field = {"redis": True, "identity_mismatch": True}
    await cancel._record_signal(run_id, {**signal, "arq_cleanup": mismatch_by_field})
    assert (await current(run_id))["metrics"]["cancel_signal"]["arq_cleanup"] == mismatch_by_field


@pytest.mark.asyncio
async def test_factor_cancel_retries_a_busy_signal_record(factor_control_database, monkeypatch):
    """Report durable intent under row contention, then record the delivered signals on the next read."""
    factory, current, _ = factor_control_database
    run_id, _, _ = await _running_projection(factory)
    await cancel._reserve(run_id)
    delivered_by_field = {
        "redis": False,
        "arq_cleanup": {"redis": False},
        "kubernetes": {"enabled": True, "deleted": 1},
    }

    async def signal(run):
        assert run["run_id"] == run_id
        return delivered_by_field

    monkeypatch.setattr(cancel, "_signal", signal)
    async with factory.begin() as writer:
        await writer.scalar(select(ImportRun.run_id).where(ImportRun.run_id == run_id).with_for_update())
        observed = await control.get_import_run(run_id)
        assert observed["status"] == "canceling" and observed["metrics"][CANCEL_FIELD] == run_id
        assert "cancel_signal" not in observed["metrics"]
    assert (await control.get_import_run(run_id))["metrics"]["cancel_signal"] == delivered_by_field
    assert (await current(run_id))["status"] == "canceling"


@pytest.mark.asyncio
async def test_factor_tag_is_visible_before_the_first_provider_lock(factor_control_database, monkeypatch):
    factory, _, schema = factor_control_database
    run_id = "run_" + uuid4().hex
    requested = asyncio.Event()

    async def lock_input(session):
        requested.set()
        await session.execute(text(f'LOCK TABLE "{schema}".plan_pricing_factor_generation IN ACCESS SHARE MODE'))

    async def start():
        async with factory.begin() as publisher:
            await contract.lock_provider_generation(publisher, factor_run_id=run_id)
            assert await publisher.scalar(text("SHOW transaction_isolation")) == "repeatable read"

    monkeypatch.setattr(contract, "_lock_provider_relations", lock_input)
    async with factory.begin() as blocker:
        await blocker.execute(text(f'LOCK TABLE "{schema}".plan_pricing_factor_generation IN ACCESS EXCLUSIVE MODE'))
        waiting = asyncio.create_task(start())
        await asyncio.wait_for(requested.wait(), 5)
        assert not waiting.done()
        assert await completion.factor_transaction_active(blocker, run_id)
    await asyncio.wait_for(waiting, 5)


@pytest.mark.asyncio
async def test_factor_cancel_publishes_committed_queued_intent_once(factor_control_database, monkeypatch):
    from unittest.mock import AsyncMock, Mock

    factory, current, _ = factor_control_database
    run_id, _, _ = await _running_projection(factory)
    async with factory.begin() as control_session:
        await control_session.execute(update(ImportRun).where(ImportRun.run_id == run_id).values(status="queued"))
    live = Mock()
    events = Mock()
    observe = AsyncMock(side_effect=current)
    monkeypatch.setattr(control, "get_import_run", observe)
    monkeypatch.setattr(control, "_write_run_live_progress", live)
    monkeypatch.setattr(control, "enqueue_status_event", events)
    monkeypatch.setattr(control, "read_live_progress", lambda *_: {"phase": "old running phase", "message": "old"})
    queued = await current(run_id)
    assert cancel.is_active_factor_run(queued)
    outcome = await cancel.request_factor_cancel(queued)
    assert cancel.has_factor_cancel_fence(outcome) and outcome["status"] == "canceling"
    event = events.call_args.args[0]
    assert event["status"] == "canceling" and event["phase_detail"] == "cancel requested"
    assert event["progress"]["phase"] == "cancel requested"
    assert live.call_args.args == (event,) and live.call_args.kwargs == {"publish_event": False}
    await cancel.request_factor_cancel(outcome)
    assert events.call_count == live.call_count == 1


@pytest.mark.asyncio
async def test_factor_publication_connects_to_the_selected_primary(migrated_v3_database, monkeypatch):
    from unittest.mock import AsyncMock

    from api import plan_pricing_projection_factor_publisher as publisher

    primary = migrated_v3_database.engine.url
    alternate = primary.set(host="unselected.invalid", database="unselected", port=1, query={"sslmode": "prefer"})
    monkeypatch.setattr(publisher, "db", SimpleNamespace(connect=AsyncMock(), engine=migrated_v3_database.engine))
    monkeypatch.setenv("HLTHPRT_PLAN_PRICING_PUBLICATION_DSN", alternate.render_as_string(hide_password=False))
    async with publisher.publication_transaction() as writer:
        assert (
            await writer.execute(text(f'SELECT 1 FROM "{migrated_v3_database.schema}".import_run LIMIT 0'))
        ).all() == []
