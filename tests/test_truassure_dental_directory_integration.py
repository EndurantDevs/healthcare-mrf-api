# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise TruAssure Dental through catalog advertisement, worker admission, Stage 2 prepare, and COPY."""

from contextlib import asynccontextmanager
from functools import partial
from importlib import import_module
from sqlite3 import connect
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from api import provider_directory_source_worker as worker
from api import provider_directory_sources as catalog
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_proxy as proxy
from process import provider_directory_source_selection as selection
from process import truassure_dental_directory_integration as truassure_dental

directory = import_module("process.provider_directory_fhir")


def test_truassure_dental_catalog_selection_and_worker_admission(monkeypatch):
    """Register TruAssure Dental in catalog, selection, retry recovery, and proxy-required worker admission."""
    source_by_field = truassure_dental.source_row(None)
    metadata_by_field = source_by_field["metadata_json"]
    assert metadata_by_field["provider_directory_coverage_mode"] == "first_party_dental_zcta_cover"
    assert "provider_directory_fully_enumerable_resources" not in metadata_by_field
    source_ids = [truassure_dental.SOURCE_ID]
    task_params_by_field = {
        "source_ids": source_ids,
        "provider_directory_endpoint_scope": truassure_dental.ENDPOINT_SCOPE,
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
        lambda sid, base: (sid, base) == (truassure_dental.SOURCE_ID, truassure_dental.ENDPOINT_SCOPE),
    )
    entries = [
        entry_by_field
        for entry_by_field in catalog.provider_directory_source_catalog()["items"]
        if entry_by_field["source_ids"] == source_ids
    ]
    assert len(entries) == 1
    assert entries[0]["runnable"] and entries[0]["resources"] == list(truassure_dental.RESOURCE_TYPES)
    assert entries[0]["owner_id"] == "truassure-dental"
    assert selection.requested_directory_adapter(source_ids, None, None) is truassure_dental
    assert selection.search_directory_adapter(source_by_field) is truassure_dental
    assert directory._endpoint_dataset_expected_resources([source_by_field]) == truassure_dental.RESOURCE_TYPES

    retry_checkpoint = SimpleNamespace(
        source_ids=(truassure_dental.SOURCE_ID,),
        canonical_api_base=truassure_dental.ENDPOINT_SCOPE,
        retry_of_run_id="prev-run",
    )
    assert failure_control.retry_locator(retry_checkpoint) is truassure_dental.capture

    disabled = SimpleNamespace(use_proxy=lambda *_: False)
    enabled = SimpleNamespace(
        use_proxy=lambda sid, base: (sid, base) == (truassure_dental.SOURCE_ID, truassure_dental.ENDPOINT_SCOPE)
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
        **truassure_dental.source_row(None),
        "_semantic_projection_as_of": "2026-12-03",
        "_endpoint_dataset_id": "candidate-ds",
        "_pagination_checkpoint_context": checkpoint,
        "_resource_hash_contract": "test-contract",
    }


@pytest.mark.asyncio
async def test_truassure_dental_prepare_precedes_copy_and_honors_retry(monkeypatch):
    """Run acquire -> prepare_capture -> candidate_write_scope -> COPY and enforce require_retained on retry."""
    events = []
    resource_by_field = {
        "resourceType": "Organization",
        "id": "truassure-dental-network-dentemax-plus",
        "name": "TruAssure DenteMax Plus",
        "type": [{"coding": [{"code": "ntwk"}]}],
    }
    counts_by_family = {family: int(family == "Organization") for family in truassure_dental.RESOURCE_TYPES}
    retained = SimpleNamespace(iter_resources=lambda: iter([resource_by_field]))
    copied_db = connect(":memory:")
    copied_db.execute("CREATE TABLE resource(id TEXT)")

    @asynccontextmanager
    async def fake_acquire(_plan, root_id, _binding, *, require_retained, **_callbacks):
        events.append(("acquire", root_id, require_retained))
        yield (
            retained,
            {"resource_counts": dict.fromkeys(truassure_dental.RESOURCE_TYPES, 0)},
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

    monkeypatch.setattr(truassure_dental, "load_search_plan", lambda: object())
    monkeypatch.setattr(truassure_dental.capture, "acquire_directory", fake_acquire)
    monkeypatch.setattr(truassure_dental.capture, "prepare_capture", fake_prepare)
    monkeypatch.setattr(truassure_dental.capture, "candidate_write_scope", fake_write_scope)
    monkeypatch.setattr(
        proxy, "current_run", lambda: SimpleNamespace(bindings={truassure_dental.SOURCE_ID: object()}, credentials={})
    )

    run_import = partial(
        truassure_dental.import_group,
        directory,
        _source_fixture(retry_of_run_id="prev-run"),
        run_id="run-2",
        persist=AsyncMock(side_effect=copy_rows),
        progress_callback=AsyncMock(),
    )
    summary = await run_import(cancel_check=AsyncMock())
    assert events == [("acquire", "root-1", True), "prepare", "write_scope", "copy"]
    assert summary[0] == [truassure_dental.SOURCE_ID] and summary[2] == counts_by_family
    copied_db.close()
