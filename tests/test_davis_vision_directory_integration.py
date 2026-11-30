# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise Davis Vision through catalog advertisement, worker admission, and COPY."""

from contextlib import asynccontextmanager, nullcontext
from functools import partial
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import provider_directory_source_worker as worker
from api import provider_directory_sources as catalog
from process import davis_vision_directory_integration as davis
from process import provider_directory_source_proxy as proxy
from process import provider_directory_source_selection as selection

directory = import_module("process.provider_directory_fhir")


def test_davis_vision_catalog_and_worker_admission(monkeypatch):
    """Register Davis Vision in catalog, selection, and proxy-required worker admission."""
    source_by_field = davis.source_row(None)
    metadata_by_field = source_by_field["metadata_json"]
    assert metadata_by_field["provider_directory_coverage_mode"] == "first_party_vision_state_windows"
    assert "provider_directory_fully_enumerable_resources" not in metadata_by_field
    source_ids = [davis.SOURCE_ID]
    task_params_by_field = {
        "source_ids": source_ids,
        "provider_directory_endpoint_scope": davis.ENDPOINT_SCOPE,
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
        lambda sid, base: (sid, base) == (davis.SOURCE_ID, davis.ENDPOINT_SCOPE),
    )
    entries = [
        entry_by_field
        for entry_by_field in catalog.provider_directory_source_catalog()["items"]
        if entry_by_field["source_ids"] == source_ids
    ]
    assert len(entries) == 1
    assert entries[0]["runnable"] and entries[0]["resources"] == list(davis.RESOURCE_TYPES)
    assert entries[0]["owner_id"] == "davis-vision"
    assert selection.requested_directory_adapter(source_ids, None, None) is davis
    assert selection.search_directory_adapter(source_by_field) is davis
    assert directory._endpoint_dataset_expected_resources([source_by_field]) == davis.RESOURCE_TYPES

    disabled = SimpleNamespace(use_proxy=lambda *_: False)
    enabled = SimpleNamespace(use_proxy=lambda sid, base: (sid, base) == (davis.SOURCE_ID, davis.ENDPOINT_SCOPE))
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
        **davis.source_row(None),
        "_semantic_projection_as_of": "2026-11-29",
        "_endpoint_dataset_id": "candidate-ds",
        "_pagination_checkpoint_context": checkpoint,
        "_resource_hash_contract": "test-contract",
    }


@pytest.mark.asyncio
async def test_import_group_persists_resources_and_passes_require_retained(monkeypatch):
    """Stream normalized resources through locator import_group and honor retry flag."""
    events = []
    net_org_by_field = {
        "resourceType": "Organization",
        "id": "davis-network-net-041",
        "name": "Davis Vision NET 041",
        "type": [{"coding": [{"code": "ntwk"}]}],
    }
    counts_by_family = {family: int(family == "Organization") for family in davis.RESOURCE_TYPES}
    retained = SimpleNamespace(iter_resources=lambda: iter([net_org_by_field]))
    written_rows = []

    @asynccontextmanager
    async def fake_acquire(_plan, root_id, _binding, *, require_retained, **_callbacks):
        events.append(("acquire", root_id, require_retained))
        yield retained, {"resource_counts": dict(counts_by_family)}

    async def copy_rows(_model, parsed_rows):
        written_rows.extend(parsed_rows)
        return len(parsed_rows)

    monkeypatch.setattr(davis, "load_search_plan", lambda: object())
    monkeypatch.setattr(davis.capture, "acquire_directory", fake_acquire)
    monkeypatch.setattr(davis.capture, "candidate_write_scope", lambda _db: nullcontext())
    monkeypatch.setattr(
        proxy, "current_run", lambda: SimpleNamespace(bindings={davis.SOURCE_ID: object()}, credentials={})
    )

    run_import = partial(
        davis.import_group,
        directory,
        _source_fixture(retry_of_run_id="prev-run"),
        run_id="run-2",
        persist=AsyncMock(side_effect=copy_rows),
        progress_callback=AsyncMock(),
    )
    summary = await run_import(cancel_check=AsyncMock())
    assert events == [("acquire", "root-1", True)]
    assert summary[0] == [davis.SOURCE_ID] and summary[2] == counts_by_family
    assert len(written_rows) == 1
