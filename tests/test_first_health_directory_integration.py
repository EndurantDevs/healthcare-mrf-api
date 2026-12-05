# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise First Health through catalog advertisement, worker admission, Stage 2 prepare, and COPY."""

from contextlib import asynccontextmanager
from functools import partial
from importlib import import_module
from sqlite3 import connect
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import provider_directory_source_worker as worker
from api import provider_directory_sources as catalog
from process import first_health_directory_integration as first_health
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_proxy as proxy
from process import provider_directory_source_selection as selection

directory = import_module("process.provider_directory_fhir")


def test_first_health_catalog_selection_and_worker_admission(monkeypatch):
    """Register First Health in catalog, selection, retry recovery, and proxy-required worker admission."""
    source_by_field = first_health.source_row(None)
    metadata_by_field = source_by_field["metadata_json"]
    assert metadata_by_field["provider_directory_coverage_mode"] == "first_party_first_health_all_networks_state_pages"
    assert "provider_directory_fully_enumerable_resources" not in metadata_by_field
    source_ids = [first_health.SOURCE_ID]
    task_params_by_field = {
        "source_ids": source_ids,
        "provider_directory_endpoint_scope": first_health.ENDPOINT_SCOPE,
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
        lambda sid, base: (sid, base) == (first_health.SOURCE_ID, first_health.ENDPOINT_SCOPE),
    )
    entries = [
        entry_by_field
        for entry_by_field in catalog.provider_directory_source_catalog()["items"]
        if entry_by_field["source_ids"] == source_ids
    ]
    assert len(entries) == 1
    assert entries[0]["runnable"] and entries[0]["resources"] == list(first_health.RESOURCE_TYPES)
    assert entries[0]["owner_id"] == "first-health"
    assert selection.requested_directory_adapter(source_ids, None, None) is first_health
    assert selection.search_directory_adapter(source_by_field) is first_health
    assert directory._endpoint_dataset_expected_resources([source_by_field]) == first_health.RESOURCE_TYPES

    retry_checkpoint = SimpleNamespace(
        source_ids=(first_health.SOURCE_ID,),
        canonical_api_base=first_health.ENDPOINT_SCOPE,
        retry_of_run_id="prev-run",
    )
    assert failure_control.retry_locator(retry_checkpoint) is first_health.capture

    disabled = SimpleNamespace(use_proxy=lambda *_: False)
    enabled = SimpleNamespace(
        use_proxy=lambda sid, base: (sid, base) == (first_health.SOURCE_ID, first_health.ENDPOINT_SCOPE)
    )
    for route, policy in [(None, enabled), ({}, disabled)]:
        with pytest.raises(ValueError, match="worker_proxy_route_required"):
            worker._require_selected_directory_route(task_params_by_field, route, policy)
    worker._require_selected_directory_route(task_params_by_field, {}, enabled)


def _source_fixture(*, retry_of_run_id=None):
    checkpoint = SimpleNamespace(
        dataset_id="candidate-ds",
        acquisition_root_run_id="root-1",
        retry_of_run_id=retry_of_run_id,
        allow_initial_nomi_capture=False,
    )
    return {
        **first_health.source_row(None),
        "_semantic_projection_as_of": "2026-12-05",
        "_endpoint_dataset_id": "candidate-ds",
        "_pagination_checkpoint_context": checkpoint,
        "_resource_hash_contract": "test-contract",
    }


def _install_fake_first_health_runtime(monkeypatch, events, counts_by_family, retained):
    @asynccontextmanager
    async def fake_acquire(_plan, root_id, _binding, *, require_retained, **_callbacks):
        events.append(("acquire", root_id, require_retained))
        yield retained, {"resource_counts": dict.fromkeys(first_health.RESOURCE_TYPES, 0)}

    async def fake_prepare(_dir, _cap, proof_by_field, *, progress, cancel_check):
        await cancel_check()
        events.append("prepare")
        proof_by_field["resource_counts"] = dict(counts_by_family)
        await progress({"prepared": True})

    @asynccontextmanager
    async def fake_scope(_db):
        events.append("scope_enter")
        yield
        events.append("scope_exit")

    monkeypatch.setattr(first_health.capture, "acquire_directory", fake_acquire)
    monkeypatch.setattr(first_health.capture, "prepare_capture", fake_prepare)
    monkeypatch.setattr(first_health.capture, "candidate_write_scope", fake_scope)
    monkeypatch.setattr(first_health, "load_search_plan", lambda: SimpleNamespace())
    proxy_scope = SimpleNamespace(
        bindings={first_health.SOURCE_ID: SimpleNamespace()},
        credentials={},
        record_destination_hold=lambda *_args: None,
    )
    monkeypatch.setattr(proxy, "current_run", lambda: proxy_scope)


@pytest.mark.asyncio
async def test_first_health_prepare_precedes_copy_and_honors_retry(monkeypatch):
    """Run acquire -> prepare_capture -> candidate_write_scope -> COPY and enforce require_retained on retry."""
    events = []
    resource_by_field = {
        "resourceType": "Organization",
        "id": "first-health-network-ppo",
        "name": "First Health PPO",
        "type": [{"coding": [{"code": "ntwk"}]}],
    }
    counts_by_family = {family: int(family == "Organization") for family in first_health.RESOURCE_TYPES}
    retained = SimpleNamespace(iter_resources=lambda: iter([resource_by_field]))
    copied_db = connect(":memory:")
    copied_db.execute("CREATE TABLE resource(id TEXT)")
    _install_fake_first_health_runtime(monkeypatch, events, counts_by_family, retained)

    async def fake_persist(_model, parsed_entries):
        events.append(("persist", len(parsed_entries)))
        return len(parsed_entries)

    async def fake_progress(event_by_key):
        events.append(("progress", event_by_key))

    fake_dir = SimpleNamespace(
        db=copied_db,
        FHIRAcquisitionContext=directory.FHIRAcquisitionContext,
        parse_fhir_resource=directory.parse_fhir_resource,
    )
    outcome = await first_health.import_group(
        fake_dir,
        _source_fixture(retry_of_run_id="prev-run"),
        run_id="run-2",
        persist=fake_persist,
        progress_callback=fake_progress,
        cancel_check=AsyncMock(return_value=None),
    )
    assert outcome[0] == [first_health.SOURCE_ID]
    assert outcome[2] == counts_by_family
    assert events == [
        ("acquire", "root-1", True),
        "prepare",
        ("progress", {"prepared": True}),
        "scope_enter",
        ("persist", 1),
        "scope_exit",
    ]
    assert first_health.endpoint_contract()["adapter"] == first_health.ADAPTER_ID
    assert partial(first_health.is_explicit_selection)([first_health.SOURCE_ID]) is True
