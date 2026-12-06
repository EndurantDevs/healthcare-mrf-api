# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise Ameritas through source catalog advertisement, worker admission, Stage 2 prepare, and COPY."""

from contextlib import asynccontextmanager
from functools import partial
from importlib import import_module
from sqlite3 import connect
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import provider_directory_source_worker as worker
from api import provider_directory_sources as catalog
from process import ameritas_directory_integration as ameritas
from process import provider_directory_source_proxy as proxy
from process import provider_directory_source_selection as selection

directory = import_module("process.provider_directory_fhir")


def test_ameritas_catalog_and_worker_admission(monkeypatch):
    source_by_field = ameritas.source_row(None)
    metadata_by_field = source_by_field["metadata_json"]
    assert metadata_by_field["provider_directory_coverage_mode"] == "first_party_dental_network_windows"
    assert "provider_directory_fully_enumerable_resources" not in metadata_by_field
    source_ids = [ameritas.SOURCE_ID]
    task_params_by_field = {
        "source_ids": source_ids,
        "provider_directory_endpoint_scope": ameritas.ENDPOINT_SCOPE,
        "probe": False,
        "import_resources": True,
    }
    monkeypatch.setattr(catalog, "has_fresh_source_route", lambda *_: False)
    assert all(
        entry_by_field["source_ids"] != source_ids
        for entry_by_field in catalog.provider_directory_source_catalog()["items"]
    )
    monkeypatch.setattr(
        catalog,
        "has_fresh_source_route",
        lambda sid, base: (sid, base) == (ameritas.SOURCE_ID, ameritas.ENDPOINT_SCOPE),
    )
    entries = [
        entry_by_field
        for entry_by_field in catalog.provider_directory_source_catalog()["items"]
        if entry_by_field["source_ids"] == source_ids
    ]
    assert len(entries) == 1
    assert entries[0]["runnable"] and entries[0]["resources"] == list(ameritas.RESOURCE_TYPES)
    assert selection.requested_directory_adapter(source_ids, None, None) is ameritas
    assert selection.search_directory_adapter(source_by_field) is ameritas
    assert directory._endpoint_dataset_expected_resources([source_by_field]) == ameritas.RESOURCE_TYPES

    disabled = SimpleNamespace(use_proxy=lambda *_: False)
    enabled = SimpleNamespace(use_proxy=lambda sid, base: (sid, base) == (ameritas.SOURCE_ID, ameritas.ENDPOINT_SCOPE))
    for route, policy in [(None, enabled), ({}, disabled)]:
        with pytest.raises(ValueError, match="worker_proxy_route_required"):
            worker._require_selected_directory_route(task_params_by_field, route, policy)
    worker._require_selected_directory_route(task_params_by_field, {}, enabled)


def _source_fixture():
    checkpoint = SimpleNamespace(
        dataset_id="candidate-ds",
        acquisition_root_run_id="root-1",
        retry_of_run_id=None,
        allow_initial_nomi_capture=False,
    )
    return {
        **ameritas.source_row(None),
        "_semantic_projection_as_of": "2026-11-29",
        "_endpoint_dataset_id": "candidate-ds",
        "_pagination_checkpoint_context": checkpoint,
        "_resource_hash_contract": "test-contract",
    }


@pytest.mark.asyncio
async def test_stage2_prepare_precedes_candidate_copy(monkeypatch):
    events = []
    resource_by_field = {"resourceType": "Organization", "id": "ameritas-network-classic-ppo", "name": "Classic (PPO)"}
    counts_by_family = {family: int(family == "Organization") for family in ameritas.RESOURCE_TYPES}
    retained = SimpleNamespace(iter_resources=lambda: iter([resource_by_field]))
    copied_db = connect(":memory:")
    copied_db.execute("CREATE TABLE resource(id TEXT)")

    @asynccontextmanager
    async def fake_acquire(_plan, root_id, _binding, *, require_retained, **_callbacks):
        events.append(("acquire", root_id, require_retained))
        yield (
            retained,
            {"selected_networks": ["classic-ppo"], "resource_counts": dict.fromkeys(ameritas.RESOURCE_TYPES, 0)},
        )

    async def fake_prepare(_dir, _cap, proof_by_field, *, progress, cancel_check):
        await cancel_check()
        events.append("prepare")
        proof_by_field["resource_counts"] = dict(counts_by_family)
        await progress({"prepared": True})

    @asynccontextmanager
    async def fake_write_scope(db):
        assert db is directory.db
        events.append("write_scope")
        with copied_db:
            yield

    async def copy_rows(_model, parsed_rows):
        events.append("copy")
        copied_db.execute("INSERT INTO resource VALUES (?)", (parsed_rows[0]["resource_id"],))
        return len(parsed_rows)

    monkeypatch.setattr(ameritas, "load_search_plan", lambda: object())
    monkeypatch.setattr(ameritas.capture, "acquire_directory", fake_acquire)
    monkeypatch.setattr(ameritas.capture, "prepare_capture", fake_prepare)
    monkeypatch.setattr(ameritas.capture, "candidate_write_scope", fake_write_scope)
    monkeypatch.setattr(
        proxy, "current_run", lambda: SimpleNamespace(bindings={ameritas.SOURCE_ID: object()}, credentials={})
    )

    run_import = partial(
        ameritas.import_group,
        directory,
        _source_fixture(),
        run_id="run-1",
        persist=AsyncMock(side_effect=copy_rows),
        progress_callback=AsyncMock(),
    )
    summary = await run_import(cancel_check=AsyncMock())
    assert events == [("acquire", "root-1", False), "prepare", "write_scope", "copy"]
    assert summary[0] == [ameritas.SOURCE_ID] and summary[2] == counts_by_family
    copied_db.close()


def _stopped_locator_fixture(*, status="acquiring", header_run_id="run_attempt_2"):
    """Build synthetic locator checkpoint and candidate header fixtures for crash recovery tests."""
    checkpoint = SimpleNamespace(
        source_ids=(ameritas.SOURCE_ID,),
        canonical_api_base=ameritas.ENDPOINT_SCOPE,
        acquisition_root_run_id="run_root_1",
        retry_of_run_id="run_attempt_3",
        owner_run_id="run_attempt_4",
        dataset_id="pdds_test_candidate",
    )
    binding_by_field = {
        "contract": "generic-source-detached-by-name-v1",
        "phase": "loading",
        "ordinal": 0,
        "resets": {"*": 0},
        "relationship_sha256": None,
        "admission": None,
        "auxiliary": None,
        "storage": {"catalog_schema": "mrf", "storage_schema": "fhir_synthetic_v1"},
        "tables": {
            "resource_input": {"schema": "fhir_synthetic_v1", "name": "pdgs_test_ri"},
            "witness_input": {"schema": "fhir_synthetic_v1", "name": "pdgs_test_wi"},
        },
        "identity": {
            "dataset_id": "pdds_test_candidate",
            "endpoint_id": "ep_test",
            "acquisition_root_run_id": "run_root_1",
            "metadata": {"source_ids": [ameritas.SOURCE_ID]},
        },
    }
    header_by_field = {
        "dataset_id": "pdds_test_candidate",
        "endpoint_id": "ep_test",
        "acquisition_root_run_id": "run_root_1",
        "import_run_id": header_run_id,
        "status": status,
        "is_current": False,
        "resource_count": 0,
        "published_at": None,
        "validated_at": None,
        "dataset_hash": None,
        "completion_proof_json": None,
        "completion_proof_sha256": None,
        "candidate_storage_json": binding_by_field,
        "publication_metadata_json": {"resource_hash_contract": "semantic_content_v4"},
    }
    return checkpoint, header_by_field


def _fake_session_factory(session_obj):
    """Wrap an async session mock in an async context manager matching SQLAlchemy session_factory."""

    @asynccontextmanager
    async def open_session():
        yield session_obj

    return open_session


def _prior_lineage_rows(*, active=False, broken_chain=False, attempt_2_status="failed", attempt_2_finished=True):
    """Build synthetic mrf.import_run rows for root-lineage verification tests."""
    return [
        {
            "run_id": "run_attempt_4",
            "status": "running",
            "finished_at": None,
            "retry_of_run_id": "run_attempt_3",
            "source_ids": [ameritas.SOURCE_ID],
        },
        {
            "run_id": "run_attempt_3",
            "status": "running" if active else "failed",
            "finished_at": None if active else "2026-11-30T01:00:00Z",
            "retry_of_run_id": "missing_parent" if broken_chain else "run_attempt_2",
            "source_ids": [ameritas.SOURCE_ID],
        },
        {
            "run_id": "run_attempt_2",
            "status": attempt_2_status,
            "finished_at": "2026-11-30T00:30:00Z" if attempt_2_finished else None,
            "retry_of_run_id": "run_root_1",
            "source_ids": [ameritas.SOURCE_ID],
        },
        {
            "run_id": "run_root_1",
            "status": "failed",
            "finished_at": "2026-11-30T00:10:00Z",
            "retry_of_run_id": None,
            "source_ids": [ameritas.SOURCE_ID],
        },
    ]


@pytest.mark.asyncio
async def test_reconcile_stopped_locator_candidate_guards(monkeypatch):
    """Reject reconciliation when lineage is missing, active, broken, or unrelated."""
    from contextlib import nullcontext

    from process import provider_directory_source_failure_control as failure_ctrl

    checkpoint, header_by_field = _stopped_locator_fixture()
    assert await failure_ctrl.reconcile_stopped_locator_candidate(directory, {}, "ds", "ep_test", checkpoint) == {}
    ready_by_field = {**header_by_field, "status": "failed", "import_run_id": "run_attempt_3"}
    assert (
        await failure_ctrl.reconcile_stopped_locator_candidate(
            directory, ready_by_field, "pdds_test_candidate", "ep_test", checkpoint
        )
        is ready_by_field
    )

    no_sf_dir = SimpleNamespace(db=SimpleNamespace(session_factory=None), _clean_text=directory._clean_text)
    assert (
        await failure_ctrl.reconcile_stopped_locator_candidate(
            no_sf_dir, header_by_field, "pdds_test_candidate", "ep_test", checkpoint
        )
        is header_by_field
    )

    fake_sess = SimpleNamespace(begin=lambda: nullcontext(), execute=AsyncMock())
    fake_dir = SimpleNamespace(
        db=SimpleNamespace(session_factory=_fake_session_factory(fake_sess)),
        _schema=lambda: "mrf",
        _clean_text=directory._clean_text,
    )
    monkeypatch.setattr("process.provider_directory_projection_stage._copy_driver", AsyncMock(return_value=object()))
    for run_rows in (
        _prior_lineage_rows(active=True),
        _prior_lineage_rows(broken_chain=True),
        _prior_lineage_rows(attempt_2_status="canceled", attempt_2_finished=False),
        _prior_lineage_rows(attempt_2_status="succeeded"),
    ):
        monkeypatch.setattr(failure_ctrl.storage, "_read_transition_runs", AsyncMock(return_value=run_rows))
        assert (
            await failure_ctrl.reconcile_stopped_locator_candidate(
                fake_dir, header_by_field, "pdds_test_candidate", "ep_test", checkpoint
            )
            is header_by_field
        )
    monkeypatch.setattr(failure_ctrl.storage, "_read_transition_runs", AsyncMock(return_value=_prior_lineage_rows()))
    alien_by_field = {**header_by_field, "import_run_id": "run_other"}
    assert (
        await failure_ctrl.reconcile_stopped_locator_candidate(
            fake_dir, alien_by_field, "pdds_test_candidate", "ep_test", checkpoint
        )
        is alien_by_field
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("ancestor_status", ["failed", "canceled"])
async def test_reconcile_stopped_locator_candidate_reclaims_crashed_ancestor(monkeypatch, ancestor_status):
    """Transition an interrupted failed or canceled ancestor locator header so retry selection succeeds."""
    from contextlib import nullcontext

    from process import provider_directory_source_failure_control as failure_ctrl

    checkpoint, header_by_field = _stopped_locator_fixture()
    reconciled_by_field = {**header_by_field, "status": "failed", "import_run_id": "run_attempt_3"}
    fake_sess = SimpleNamespace(begin=lambda: nullcontext(), execute=AsyncMock())
    monkeypatch.setattr(directory.db, "session_factory", _fake_session_factory(fake_sess))
    monkeypatch.setattr("process.provider_directory_projection_stage._copy_driver", AsyncMock(return_value=object()))
    monkeypatch.setattr(
        failure_ctrl.storage,
        "_read_transition_runs",
        AsyncMock(return_value=_prior_lineage_rows(attempt_2_status=ancestor_status)),
    )
    monkeypatch.setattr(failure_ctrl, "source_transaction", lambda _db: nullcontext())
    monkeypatch.setattr(failure_ctrl, "require_storage_schema", lambda *_args: None)
    monkeypatch.setattr(failure_ctrl.storage, "_validate_binding", lambda *_a, **_k: None)
    monkeypatch.setattr(failure_ctrl.storage, "_verify_tables", AsyncMock())
    monkeypatch.setattr(failure_ctrl, "_committed_resource_count", AsyncMock(return_value=0))

    conn_missing = SimpleNamespace(fetchrow=AsyncMock(return_value=None))
    pub_missing = SimpleNamespace(connection=conn_missing, policy=SimpleNamespace(schema="fhir_synthetic_v1"))
    monkeypatch.setattr(failure_ctrl, "bound_publisher", lambda: pub_missing)
    assert (
        await failure_ctrl.reconcile_stopped_locator_candidate(
            directory, header_by_field, "pdds_test_candidate", "ep_test", checkpoint
        )
        is header_by_field
    )

    conn_ok = SimpleNamespace(
        fetchrow=AsyncMock(return_value=header_by_field),
        execute=AsyncMock(return_value="UPDATE 1"),
    )
    pub_ok = SimpleNamespace(connection=conn_ok, policy=SimpleNamespace(schema="fhir_synthetic_v1"))
    monkeypatch.setattr(failure_ctrl, "bound_publisher", lambda: pub_ok)
    monkeypatch.setattr(directory, "_endpoint_dataset_state", AsyncMock(return_value=reconciled_by_field))
    monkeypatch.setattr(directory, "_checkpoint_candidate_dataset_id", AsyncMock(return_value=None))
    monkeypatch.setattr(directory, "_previous_endpoint_dataset_id", AsyncMock(return_value=None))
    profile = directory.EndpointDatasetVerificationProfile(is_twin_root_required=False)
    selected = await directory._select_resumable_endpoint_dataset_candidate(
        header_by_field,
        "pdds_test_candidate",
        "ep_test",
        ameritas.RESOURCE_TYPES,
        "run_root_1",
        "run_attempt_3",
        checkpoint,
        profile,
    )
    assert selected.repair_empty_orphan is True
    conn_ok.execute.assert_awaited_once()
