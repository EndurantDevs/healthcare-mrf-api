# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Integration and registration tests for the Beam Benefits provider directory source."""

from __future__ import annotations

import importlib
import json
from types import SimpleNamespace

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import beam_directory_capture as beam_capture
from process import beam_directory_integration as beam_directory
from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process.beam_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    ENTRY_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    BeamDirectoryError,
)

directory = importlib.import_module("process.provider_directory_fhir")


def _sample_completed_capture():
    sample_resources = [
        {
            "resourceType": "Location",
            "id": "beam-practice-1",
            "address": {"line": ["100 Main St"], "city": "Providence", "state": "RI", "postalCode": "02903"},
        },
        {"resourceType": "Organization", "id": "beam-network-8", "name": "Beam Benefits DenteMax"},
        {
            "resourceType": "Practitioner",
            "id": "beam-npi-1000000004",
            "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": "1000000004"}],
        },
        {
            "resourceType": "PractitionerRole",
            "id": "beam-role-1",
            "practitioner": {"reference": "Practitioner/beam-npi-1000000004"},
            "location": [{"reference": "Location/beam-practice-1"}],
            "extension": [
                {
                    "url": "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference",
                    "valueReference": {"reference": "Organization/beam-network-8"},
                }
            ],
        },
    ]
    counts_by_family = {
        "Location": 1,
        "Organization": 1,
        "OrganizationAffiliation": 0,
        "Practitioner": 1,
        "PractitionerRole": 1,
    }
    proof_map = {
        "adapter_id": ADAPTER_ID,
        "normalized_output_only": True,
        "resource_counts": counts_by_family,
        "max_radius_incomplete_zips_count": 0,
        "uncovered_queryable_zips_count": 0,
        "capture_sha256": "b" * 64,
    }

    class _FakeCompleted:
        resource_counts = counts_by_family
        proof = proof_map

        def iter_resources(self):
            return iter(sample_resources)

    return _FakeCompleted(), counts_by_family


def test_beam_directory_registration_and_selection():
    assert SOURCE_ID in source_selection.DIRECTORY_SOURCE_IDS
    assert TRANSPORT in source_selection.DIRECTORY_FETCH_MODES
    source_record = beam_directory.source_row("2026-11-29T00:00:00Z")
    assert beam_directory.is_source(source_record)
    assert source_selection.search_directory_adapter(source_record) is beam_directory
    assert source_selection.requires_verified_session(directory, source_record) is True
    assert source_selection.requested_directory_adapter([SOURCE_ID], None, None) is beam_directory

    checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id="run_parent_1",
    )
    assert failure_control.retry_locator(checkpoint) is beam_capture

    with pytest.raises(ValueError, match="beam_directory_single_source_required"):
        beam_directory.is_explicit_selection([SOURCE_ID, "other-source"])


def test_catalog_advertises_beam_without_coverage_warning_when_routed(monkeypatch):
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON", raising=False)
    baseline = provider_directory_source_catalog()
    assert not any(entry["entry_id"] == ENTRY_ID for entry in baseline["items"])

    routes = [
        {
            "root_run_id": None,
            "source_id": SOURCE_ID,
            "endpoint_scope": ENDPOINT_SCOPE,
            "image": "ghcr.io/example/worker@sha256:" + "a" * 64,
            "secret_name": "provider-directory-source-beam-test-v1",
            "allow_retained_retries": True,
        }
    ]
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_SOURCE_WORKER_ROUTES_JSON", json.dumps(routes))
    catalog = provider_directory_source_catalog()
    beam_items = [entry for entry in catalog["items"] if entry["entry_id"] == ENTRY_ID]
    assert len(beam_items) == 1
    entry = beam_items[0]
    assert entry["source_ids"] == [SOURCE_ID]
    assert entry["owner_id"] == "beam-benefits"
    assert entry["canonical_base"] == ENDPOINT_SCOPE
    assert entry["classification"] == "acquisition"
    assert entry["resource_profile"] == "M5"
    assert entry["resources"] == list(RESOURCE_TYPES)
    assert entry["runnable"] is True
    assert entry["profile_enabled"] is False
    assert "coverage_warning" not in entry


@pytest.mark.asyncio
async def test_import_group_persists_m5_resources_with_direct_transport(monkeypatch):
    """Verify Beam import_group persists M5 resources over direct HTTPS and rejects credentials."""
    source_record = beam_directory.source_row("2026-11-29T00:00:00Z")
    source_record["_endpoint_dataset_id"] = "ds_beam_1"
    source_record["_resource_hash_contract"] = "v1"
    source_record["_pagination_checkpoint_context"] = SimpleNamespace(
        acquisition_root_run_id="run_beam_root",
        dataset_id="ds_beam_1",
        retry_of_run_id=None,
    )
    completed, expected_by_family = _sample_completed_capture()

    async def fake_capture(**kwargs):
        assert kwargs["proxy_binding"] is None
        assert kwargs["require_retained"] is False
        return completed

    monkeypatch.setattr(beam_capture, "capture_beam_directory", fake_capture)
    fake_scope = SimpleNamespace(enabled=lambda _rec: False, credentials={}, expected_binding=None, bindings={})
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: fake_scope)
    monkeypatch.setattr(directory, "_credential_spec_for_source", lambda _rec: None)

    persisted_batches = []

    async def persist(model, rows):
        persisted_batches.append((model.__tablename__, len(rows)))
        return len(rows)

    async def noop():
        return None

    source_ids, diagnostics, written, errors, stats, _extra1, _extra2 = await beam_directory.import_group(
        directory,
        source_record,
        run_id="run_beam_1",
        persist=persist,
        progress_callback=None,
        cancel_check=noop,
    )
    assert source_ids == [SOURCE_ID]
    assert written == expected_by_family
    assert errors == {}
    assert sum(count for _tbl, count in persisted_batches) == 4
    assert all(diagnostics[family]["complete"] is True for family in RESOURCE_TYPES)
    assert stats["OrganizationAffiliation"]["sources_empty"] == 1

    bad_scope = SimpleNamespace(
        enabled=lambda _rec: False, credentials={SOURCE_ID: {"token": "x"}}, expected_binding=None, bindings={}
    )
    monkeypatch.setattr(directory.source_proxy, "current_run", lambda: bad_scope)
    with pytest.raises(BeamDirectoryError, match="beam_source_credentials_forbidden"):
        beam_directory._proxy(directory, source_record)

    incomplete_capture = SimpleNamespace(
        resource_counts=expected_by_family,
        proof={**completed.proof, "max_radius_incomplete_zips_count": 1},
    )
    with pytest.raises(BeamDirectoryError, match="beam_capture_proof_invalid"):
        beam_directory._capture_counts(incomplete_capture)


def test_beam_worker_route_allows_direct_https():
    """Allow direct-HTTPS Beam routes while still rejecting missing routes or probe mode."""
    from api import provider_directory_source_worker as worker

    task_params_by_name = {
        "source_ids": [SOURCE_ID],
        "provider_directory_endpoint_scope": ENDPOINT_SCOPE,
        "include_supplemental_catalogs": True,
        "full_refresh": True,
        "import_resources": True,
        "probe": False,
    }
    direct_policy = SimpleNamespace(use_proxy=lambda *_: False, has_enabled_sources=False)
    with pytest.raises(ValueError, match="beam_directory_worker_route_required"):
        worker._require_selected_directory_route(task_params_by_name, None, direct_policy)
    worker._require_selected_directory_route(task_params_by_name, {"source_id": SOURCE_ID}, direct_policy)
    with pytest.raises(ValueError, match="beam_directory_acquisition_mode_invalid"):
        worker._require_selected_directory_route(
            {**task_params_by_name, "probe": True}, {"source_id": SOURCE_ID}, direct_policy
        )


def _beam_run_record(run_id: str, *, root_run_id: str | None = None) -> dict:
    """Build a synthetic queued Beam worker run record for admission checks."""
    params_by_name = {
        "source_ids": [SOURCE_ID],
        "provider_directory_endpoint_scope": ENDPOINT_SCOPE,
        "include_supplemental_catalogs": True,
        "full_refresh": True,
        "import_resources": True,
        "probe": False,
    }
    if root_run_id is not None:
        params_by_name["retry_of_run_id"] = root_run_id
        params_by_name["provider_directory_pagination_root_run_id"] = root_run_id
    return {
        "run_id": run_id,
        "importer": "provider-directory-fhir",
        "status": "queued",
        "retry_of_run_id": root_run_id,
        "metrics": {
            "queue": "arq:ProviderDirectoryFHIR",
            "function": "control_single_job_start",
            "job_id": f"provider_directory_start_{run_id}",
        },
        "params": params_by_name,
    }


def test_beam_admit_launch_fresh_and_retry_without_proxy(monkeypatch):
    """Admit fresh and retained-retry Beam worker launches on direct HTTPS without proxy policy."""
    from api import provider_directory_source_worker as worker

    synthetic_image = "ghcr.io/example/worker@sha256:" + "a" * 64
    routes = [
        {
            "root_run_id": None,
            "source_id": SOURCE_ID,
            "endpoint_scope": ENDPOINT_SCOPE,
            "image": synthetic_image,
            "secret_name": "example-beam-source-v1",
            "allow_retained_retries": True,
        }
    ]
    monkeypatch.setenv(worker.ROUTES_ENV, json.dumps(routes))
    monkeypatch.delenv(worker.PROXY_POLICY_ENV, raising=False)
    fresh_run_id = "run_" + "1" * 32
    fresh_launch = worker.admit_fhir_source_worker_launch(_beam_run_record(fresh_run_id))
    assert (fresh_launch.image, fresh_launch.secret_name, fresh_launch.source_id, fresh_launch.endpoint_scope) == (
        synthetic_image,
        "example-beam-source-v1",
        SOURCE_ID,
        ENDPOINT_SCOPE,
    )
    assert fresh_launch.root_run_id == "" and fresh_launch.policy_revision == ""

    retry_run_id = "run_" + "2" * 32
    retry_launch = worker.admit_fhir_source_worker_launch(_beam_run_record(retry_run_id, root_run_id=fresh_run_id))
    assert (retry_launch.root_run_id, retry_launch.retry_of_run_id, retry_launch.secret_name) == (
        fresh_run_id,
        fresh_run_id,
        "example-beam-source-v1",
    )
