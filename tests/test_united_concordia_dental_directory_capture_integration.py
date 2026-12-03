# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Capture, pagination, SQLite resume, and integration wiring tests for United Concordia Dental."""

from __future__ import annotations

import asyncio
import hashlib
import importlib
import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from process import provider_directory_source_failure_control as failure_control
from process import provider_directory_source_selection as source_selection
from process import united_concordia_dental_directory_integration as ucci_directory
from process.united_concordia_dental_directory_capture import (
    UnitedConcordiaCaptureOptions,
    capture_united_concordia_directory,
)
from process.united_concordia_dental_directory_contract import (
    ADAPTER_ID,
    ENDPOINT_SCOPE,
    PAGE_SIZE,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    CountyPageQuery,
    UnitedConcordiaDirectoryError,
    counties_request_key,
)


def _sample_row(idx: int):
    return {
        "providerId": 200000 + idx,
        "businessSiteId": "001",
        "businessName": f"Dentist{idx}, Alex, DDS",
        "npi": None,
        "npiType": "1",
        "groupIndicator": "N",
        "gender": "M",
        "addressLine1": f"{100 + idx} Market St",
        "addressLine2": "",
        "city": "Pittsburgh",
        "state": "PA",
        "zipCode": "15222",
        "zipSuffix": "",
        "latitude": 40.44,
        "longitude": -79.99,
        "phoneNumbers": [{"areaCode": "412", "exchange": "555", "line": f"{1000 + idx:04d}"}],
        "faxNumbers": [],
        "specialties": ["025"],
        "acceptingPatients": "Y",
        "associations": [{"providerId": 800000, "businessSiteId": "001", "name": "Market Dental Clinic"}],
    }


class _StubHTTPClient:
    max_concurrency = 4
    pipeline_concurrency = 4

    def __init__(self, counties_by_state, pages_by_key):
        self._counties = counties_by_state
        self._pages = pages_by_key
        self.calls = []

    def transport_snapshot(self):
        return {"mode": "stub"}

    async def get_counties(self, state: str):
        self.calls.append(("counties", state))
        decoded = self._counties[state]
        raw = json.dumps(decoded).encode("utf-8")
        return (
            decoded,
            raw,
            {
                "request_key": counties_request_key(state),
                "request_kind": "counties",
                "network_key": "",
                "state": state,
                "county": "",
                "first_row": 0,
                "last_row": 0,
                "http_status": 200,
                "sha256": hashlib.sha256(raw).hexdigest(),
                "byte_count": len(raw),
                "observed_at": "2026-12-03T12:00:00+00:00",
            },
        )

    async def get_county_page(self, query: CountyPageQuery):
        self.calls.append(("results", query.network_key, query.state, query.county, query.first, query.last))
        decoded = self._pages[(query.network_key, query.state, query.county, query.first, query.last)]
        raw = json.dumps(decoded).encode("utf-8")
        return (
            decoded,
            raw,
            {
                "request_key": query.key(),
                "request_kind": "results",
                "network_key": query.network_key,
                "state": query.state,
                "county": query.county,
                "first_row": query.first,
                "last_row": query.last,
                "http_status": 200,
                "sha256": hashlib.sha256(raw).hexdigest(),
                "byte_count": len(raw),
                "observed_at": "2026-12-03T12:00:00+00:00",
            },
        )


def test_capture_handles_multi_page_county_and_zero_fetch_replay(tmp_path):
    total = PAGE_SIZE + 2
    page1_rows = [_sample_row(idx) for idx in range(PAGE_SIZE)]
    page2_rows = [_sample_row(idx) for idx in range(PAGE_SIZE, total)]
    pages_by_key = {
        ("898", "PA", "ALLEGHENY", 1, PAGE_SIZE): {"matchCount": total, "matches": page1_rows},
        ("898", "PA", "ALLEGHENY", PAGE_SIZE + 1, total): {"matchCount": total, "matches": page2_rows},
        ("898", "PA", "ADAMS", 1, PAGE_SIZE): {"matchCount": 0, "matches": []},
    }
    client = _StubHTTPClient({"PA": ["", "ALLEGHENY", "ADAMS"]}, pages_by_key)
    opts = UnitedConcordiaCaptureOptions(
        artifact_root=tmp_path,
        networks=("898",),
        jurisdictions=("PA",),
        http_client=client,
    )

    completed = asyncio.run(capture_united_concordia_directory(root_run_id="run-1", options=opts))
    assert completed.proof["total_rows_expected"] == total
    assert completed.proof["total_rows_captured"] == total
    assert completed.proof["extra_pages"] == 1
    assert completed.proof["county_slices_completed"] == 2
    assert completed.resource_counts["Practitioner"] == total
    assert completed.resource_counts["PractitionerRole"] == total
    assert len(list(completed.iter_resources())) == sum(completed.resource_counts.values())

    # Replay from complete.json makes zero HTTP calls
    replay_client = _StubHTTPClient({}, {})
    replayed = asyncio.run(
        capture_united_concordia_directory(
            root_run_id="run-1",
            require_retained=True,
            options=UnitedConcordiaCaptureOptions(
                artifact_root=tmp_path,
                networks=("898",),
                jurisdictions=("PA",),
                http_client=replay_client,
            ),
        )
    )
    assert replay_client.calls == []
    assert replayed.proof["capture_sha256"] == completed.proof["capture_sha256"]


def test_capture_rejects_total_mismatch_and_discards_inconsistent_slice(tmp_path):
    """Reject mid-slice matchCount drift and delete inconsistent cached pages so retry succeeds."""
    total = PAGE_SIZE + 2
    pages_by_key = {
        ("898", "PA", "ALLEGHENY", 1, PAGE_SIZE): {
            "matchCount": total,
            "matches": [_sample_row(idx) for idx in range(PAGE_SIZE)],
        },
        ("898", "PA", "ALLEGHENY", PAGE_SIZE + 1, total): {
            "matchCount": total + 5,
            "matches": [_sample_row(PAGE_SIZE), _sample_row(PAGE_SIZE + 1)],
        },
    }
    client = _StubHTTPClient({"PA": ["ALLEGHENY"]}, pages_by_key)
    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_county_total_changed"):
        asyncio.run(
            capture_united_concordia_directory(
                root_run_id="run-mismatch",
                options=UnitedConcordiaCaptureOptions(
                    artifact_root=tmp_path,
                    networks=("898",),
                    jurisdictions=("PA",),
                    http_client=client,
                ),
            )
        )
    # Retry with corrected consistent slice succeeds cleanly after deletion
    fixed_pages_by_key = {
        ("898", "PA", "ALLEGHENY", 1, PAGE_SIZE): {"matchCount": 1, "matches": [_sample_row(0)]},
    }
    retry_client = _StubHTTPClient({"PA": ["ALLEGHENY"]}, fixed_pages_by_key)
    recovered = asyncio.run(
        capture_united_concordia_directory(
            root_run_id="run-mismatch",
            require_retained=True,
            options=UnitedConcordiaCaptureOptions(
                artifact_root=tmp_path,
                networks=("898",),
                jurisdictions=("PA",),
                http_client=retry_client,
            ),
        )
    )
    assert recovered.proof["total_rows_captured"] == 1


def test_capture_rejects_short_page_without_retaining(tmp_path):
    """Do not retain pages that fail exact window completeness checks."""
    bad_pages_by_key = {
        ("898", "PA", "ALLEGHENY", 1, PAGE_SIZE): {"matchCount": 2, "matches": [_sample_row(0)]},
    }
    with pytest.raises(UnitedConcordiaDirectoryError, match="ucci_dental_county_rows_incomplete"):
        asyncio.run(
            capture_united_concordia_directory(
                root_run_id="run-short",
                options=UnitedConcordiaCaptureOptions(
                    artifact_root=tmp_path,
                    networks=("898",),
                    jurisdictions=("PA",),
                    http_client=_StubHTTPClient({"PA": ["ALLEGHENY"]}, bad_pages_by_key),
                ),
            )
        )
    good_pages_by_key = {
        ("898", "PA", "ALLEGHENY", 1, PAGE_SIZE): {"matchCount": 1, "matches": [_sample_row(0)]},
    }
    recovered = asyncio.run(
        capture_united_concordia_directory(
            root_run_id="run-short",
            require_retained=True,
            options=UnitedConcordiaCaptureOptions(
                artifact_root=tmp_path,
                networks=("898",),
                jurisdictions=("PA",),
                http_client=_StubHTTPClient({"PA": ["ALLEGHENY"]}, good_pages_by_key),
            ),
        )
    )
    assert recovered.proof["total_rows_captured"] == 1


def test_source_selection_and_failure_control_wire_united_concordia():
    assert SOURCE_ID in source_selection.DIRECTORY_SOURCE_IDS
    assert TRANSPORT in source_selection.DIRECTORY_FETCH_MODES
    record = ucci_directory.source_row("2026-12-03T12:00:00+00:00")
    assert source_selection.search_directory_adapter(record) is ucci_directory
    assert ucci_directory.endpoint_contract()["transport"] == TRANSPORT

    class _Checkpoint:
        source_ids = (SOURCE_ID,)
        canonical_api_base = ENDPOINT_SCOPE
        retry_of_run_id = "run_parent"
        acquisition_root_run_id = "run_parent"
        owner_run_id = "run_retry"

    assert failure_control.retry_locator(_Checkpoint()) is ucci_directory.capture
    failed_header_by_field = {
        "acquisition_root_run_id": "run_parent",
        "import_run_id": "run_parent",
        "status": "failed",
        "is_current": False,
        "resource_count": 0,
        "published_at": None,
        "validated_at": None,
        "dataset_hash": None,
        "completion_proof_json": None,
        "completion_proof_sha256": None,
        "publication_metadata_json": {"error": "ucci_dental_artifact_root_invalid"},
    }
    assert failure_control.allows_initial_nomi_capture(failed_header_by_field, _Checkpoint()) is True


def _sample_task_params():
    return {
        "source_ids": [SOURCE_ID],
        "provider_directory_endpoint_scope": ENDPOINT_SCOPE,
        "include_supplemental_catalogs": True,
        "full_refresh": True,
        "import_resources": True,
        "probe": False,
    }


def test_ucci_worker_route_and_proxy_admission(monkeypatch):
    from api import provider_directory_source_worker as worker

    assert ucci_directory.REQUIRES_PROXY is True
    task_params_by_name = _sample_task_params()
    direct_policy = SimpleNamespace(use_proxy=lambda *_: False, has_enabled_sources=False)
    proxied_policy = SimpleNamespace(use_proxy=lambda sid, ep: sid == SOURCE_ID and ep == ENDPOINT_SCOPE)
    with pytest.raises(ValueError, match="united_concordia_dental_directory_worker_proxy_route_required"):
        worker._require_selected_directory_route(task_params_by_name, None, proxied_policy)
    with pytest.raises(ValueError, match="united_concordia_dental_directory_worker_proxy_route_required"):
        worker._require_selected_directory_route(task_params_by_name, {"source_id": SOURCE_ID}, direct_policy)
    worker._require_selected_directory_route(task_params_by_name, {"source_id": SOURCE_ID}, proxied_policy)

    synthetic_image = "ghcr.io/example/worker@sha256:" + "d" * 64
    routes = [
        {
            "root_run_id": None,
            "source_id": SOURCE_ID,
            "endpoint_scope": ENDPOINT_SCOPE,
            "image": synthetic_image,
            "secret_name": "example-ucci-source-v1",
            "allow_retained_retries": True,
        }
    ]
    proxy_policy_by_field = {
        "version": 1,
        "revision": "source-proxy-policy-v1",
        "sources": [{"source_id": SOURCE_ID, "endpoint_scope": ENDPOINT_SCOPE, "use_proxy": True}],
    }
    monkeypatch.setenv(worker.ROUTES_ENV, json.dumps(routes))
    monkeypatch.setenv(worker.PROXY_POLICY_ENV, json.dumps(proxy_policy_by_field))
    monkeypatch.setenv(worker.PROXY_POOL_REVISION_ENV, "source-proxy-pool-v2")
    monkeypatch.setenv(worker.PROXY_POOL_SECRET_ENV, "example-source-proxy-pool")
    run_id = "run_" + "2" * 32
    admitted = worker.admit_fhir_source_worker_launch(
        {
            "run_id": run_id,
            "importer": "provider-directory-fhir",
            "status": "queued",
            "retry_of_run_id": None,
            "metrics": {
                "queue": "arq:ProviderDirectoryFHIR",
                "function": "control_single_job_start",
                "job_id": f"provider_directory_start_{run_id}",
            },
            "params": task_params_by_name,
        }
    )
    assert (admitted.image, admitted.secret_name, admitted.source_id, admitted.endpoint_scope) == (
        synthetic_image,
        "example-ucci-source-v1",
        SOURCE_ID,
        ENDPOINT_SCOPE,
    )
    assert ucci_directory.endpoint_contract() == {
        "adapter": ADAPTER_ID,
        "transport": TRANSPORT,
        "resources": list(RESOURCE_TYPES),
    }


def _mock_directory(fake_binding):
    directory_mod = importlib.import_module("process.provider_directory_fhir")

    scope = SimpleNamespace(
        enabled=lambda _record: True,
        credentials={},
        expected_binding=None,
        bindings={SOURCE_ID: fake_binding},
        record_destination_hold=lambda *_args: None,
    )
    return SimpleNamespace(
        db=None,
        source_proxy=SimpleNamespace(current_run=lambda: scope),
        _credential_spec_for_source=lambda _record: None,
        FHIRAcquisitionContext=directory_mod.FHIRAcquisitionContext,
        parse_fhir_resource=directory_mod.parse_fhir_resource,
    )


def _expected_model_counts(directory_mod, written):
    return {
        directory_mod.ProviderDirectoryLocation: written["Location"],
        directory_mod.ProviderDirectoryOrganization: written["Organization"],
        directory_mod.ProviderDirectoryOrganizationAffiliation: written["OrganizationAffiliation"],
        directory_mod.ProviderDirectoryPractitioner: written["Practitioner"],
        directory_mod.ProviderDirectoryPractitionerRole: written["PractitionerRole"],
    }


def test_import_group_persists_m5_resources_with_proxy_transport(monkeypatch, tmp_path):
    """Stream normalized M5 resources through the real FHIR parser and assert per-model counts."""
    directory_mod = importlib.import_module("process.provider_directory_fhir")
    run_id = "run_" + "e" * 32
    pages_by_key = {("898", "PA", "ALLEGHENY", 1, PAGE_SIZE): {"matchCount": 1, "matches": [_sample_row(0)]}}
    completed = asyncio.run(
        capture_united_concordia_directory(
            root_run_id=run_id,
            options=UnitedConcordiaCaptureOptions(
                artifact_root=tmp_path,
                networks=("898",),
                jurisdictions=("PA",),
                http_client=_StubHTTPClient({"PA": ["ALLEGHENY"]}, pages_by_key),
            ),
        )
    )
    captured_proxies = []

    async def fake_capture(**kwargs):
        captured_proxies.append(kwargs.get("proxy_binding"))
        return completed

    monkeypatch.setattr(ucci_directory.capture, "capture_united_concordia_directory", fake_capture)
    source_by_field = {
        **ucci_directory.source_row(datetime.now(UTC)),
        "_pagination_checkpoint_context": SimpleNamespace(
            acquisition_root_run_id=run_id, dataset_id="dataset_1", retry_of_run_id=None
        ),
        "_endpoint_dataset_id": "dataset_1",
        "_resource_hash_contract": "canonical_v2",
    }
    persisted_by_model = {}

    async def persist(model, parsed_batch):
        persisted_by_model.setdefault(model, []).extend(parsed_batch)
        return len(parsed_batch)

    async def noop_cancel():
        return None

    fake_binding = SimpleNamespace(select=lambda *_args, **_kw: None)
    source_ids, diagnostics, written, *_rest = asyncio.run(
        ucci_directory.import_group(
            _mock_directory(fake_binding),
            source_by_field,
            run_id=run_id,
            persist=persist,
            progress_callback=None,
            cancel_check=noop_cancel,
        )
    )
    assert captured_proxies == [fake_binding]
    assert source_ids == [SOURCE_ID]
    assert written == completed.resource_counts
    assert all(diagnostics[family]["complete"] is True for family in RESOURCE_TYPES)
    actual_count_by_model = {model: len(parsed_items) for model, parsed_items in persisted_by_model.items()}
    assert actual_count_by_model == _expected_model_counts(directory_mod, written)


_COMPACT_TABLE_SUFFIXES = (
    ("resource_input", "ri"),
    ("witness_input", "wi"),
    ("resource_aliases", "ra"),
    ("resource_body_blocks", "rb"),
    ("resource_shared_bodies", "sb"),
    ("resource_shared_body_index", "si"),
    ("resource_reference_sets", "rs"),
    ("resource_reference_tokens", "rt"),
)


def _compact_v2_binding_and_header(compact_payload, source_storage, schema, identity_by_field, tables_by_kind):
    """Build synthetic failed compact-v2 binding and header dictionaries."""
    binding_by_field = {
        "contract": source_storage.NAMED_COMPACT_CONTRACT,
        "payload_format": compact_payload.COMPACT_V2_FORMAT,
        "identity": identity_by_field,
        "phase": "loading",
        "ordinal": 0,
        "resets": {"*": 0},
        "tables": tables_by_kind,
        "auxiliary": None,
        "relationship_sha256": None,
        "storage": {"catalog_schema": "mrf", "storage_schema": schema},
        "admission": None,
    }
    header_by_field = {
        "endpoint_id": identity_by_field["endpoint_id"],
        "acquisition_root_run_id": identity_by_field["acquisition_root_run_id"],
        "import_run_id": identity_by_field["acquisition_root_run_id"],
        "status": "failed",
        "is_current": False,
        "resource_count": 0,
        "published_at": None,
        "validated_at": None,
        "dataset_hash": None,
        "completion_proof_json": None,
        "completion_proof_sha256": None,
        "candidate_storage_json": binding_by_field,
    }
    return binding_by_field, header_by_field


def _compact_v2_retry_fixture(compact_payload, source_storage):
    """Build a synthetic failed compact-v2 locator candidate fixture."""
    schema = "fhir_example_compact_v1"
    dataset_id, endpoint_id, root_run_id = "pdds_" + "a" * 64, "b" * 64, "run_" + "1" * 32
    checkpoint = SimpleNamespace(
        source_ids=(SOURCE_ID,),
        canonical_api_base=ENDPOINT_SCOPE,
        retry_of_run_id=root_run_id,
        acquisition_root_run_id=root_run_id,
        owner_run_id="run_" + "2" * 32,
    )
    candidate = SimpleNamespace(
        dataset_id=dataset_id,
        endpoint_id=endpoint_id,
        acquisition_root_run_id=root_run_id,
        selected_resources=RESOURCE_TYPES,
        expected_resources=RESOURCE_TYPES,
        source_ids=(SOURCE_ID,),
        checkpoint_context=checkpoint,
    )
    identity_by_field = {
        "dataset_id": dataset_id,
        "endpoint_id": endpoint_id,
        "acquisition_root_run_id": root_run_id,
        "metadata": {"source_ids": [SOURCE_ID]},
    }
    tables_by_kind = {
        kind: {"schema": schema, "name": f"pdgs_{'c' * 32}_{suffix}"} for kind, suffix in _COMPACT_TABLE_SUFFIXES
    }
    binding_by_field, header_by_field = _compact_v2_binding_and_header(
        compact_payload, source_storage, schema, identity_by_field, tables_by_kind
    )
    return SimpleNamespace(
        schema=schema,
        candidate=candidate,
        identity_by_field=identity_by_field,
        tables_by_kind=tables_by_kind,
        binding_by_field=binding_by_field,
        header_by_field=header_by_field,
    )


def _wire_compact_v2_storage(monkeypatch, source_storage, fixture, executed_statements):
    """Patch isolated owner transaction and validation hooks for compact-v2 unit tests."""
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    from process.provider_directory_source_storage_binding import CompactV2FHIRSourceStorage

    async def fake_execute(sql, *args):
        executed_statements.append((sql, args))
        return "UPDATE 1"

    fake_conn = SimpleNamespace(
        fetchrow=AsyncMock(return_value=fixture.header_by_field),
        fetchval=AsyncMock(return_value=False),
        execute=AsyncMock(side_effect=fake_execute),
    )
    fake_policy = SimpleNamespace(schema=fixture.schema)
    fake_isolated = CompactV2FHIRSourceStorage(catalog_schema="mrf", storage_schema=fixture.schema)
    fake_publisher = SimpleNamespace(connection=fake_conn, policy=fake_policy, storage_binding=fake_isolated)

    @asynccontextmanager
    async def fake_owner_tx(_db):
        yield fake_publisher

    monkeypatch.setattr(source_storage, "source_owner_transaction", fake_owner_tx)
    monkeypatch.setattr(source_storage, "candidate_identity", lambda *_args: fixture.identity_by_field)
    monkeypatch.setattr(source_storage, "_require_candidate_storage", lambda *_args: fake_isolated)
    monkeypatch.setattr(source_storage, "_validate_binding", lambda *_args, **_kw: None)
    monkeypatch.setattr(source_storage, "_verify_tables", AsyncMock())
    monkeypatch.setattr(source_storage, "_verify_transition_inputs", AsyncMock())
    return SimpleNamespace(db=object()), fake_conn, fake_policy


@pytest.mark.asyncio
async def test_compact_v2_failed_locator_retry_proves_empty_storage(monkeypatch):
    """Allow empty-orphan and stopped-binding checks on compact-v2 named locator storage."""
    from unittest.mock import AsyncMock

    from process import provider_directory_compact_payload as compact_payload
    from process import provider_directory_generic_source_storage as source_storage

    fixture = _compact_v2_retry_fixture(compact_payload, source_storage)
    fake_dir, fake_conn, fake_policy = _wire_compact_v2_storage(monkeypatch, source_storage, fixture, [])
    monkeypatch.setattr(failure_control, "_committed_resource_count", AsyncMock(return_value=0))

    assert await source_storage.has_empty_named_root_storage(fake_dir, fixture.candidate, fixture.header_by_field)
    assert await source_storage.has_reclaimable_failed_locator_storage(
        fake_dir, fixture.candidate, fixture.header_by_field
    )
    assert (
        await failure_control._validated_stopped_locator_binding(
            fake_conn,
            fake_policy,
            fixture.binding_by_field,
            fixture.candidate.dataset_id,
            fixture.candidate.endpoint_id,
            fixture.candidate.acquisition_root_run_id,
        )
        == 0
    )


@pytest.mark.asyncio
async def test_compact_v2_failed_locator_retry_reclaims_heaps(monkeypatch):
    """Drop old compact-v2 heaps and recreate compact-v2 inputs when reclaiming a failed locator."""
    from unittest.mock import AsyncMock

    from process import provider_directory_compact_payload as compact_payload
    from process import provider_directory_compact_source_storage as compact_storage
    from process import provider_directory_generic_source_storage as source_storage

    fixture = _compact_v2_retry_fixture(compact_payload, source_storage)
    executed_statements = []
    fake_dir, fake_conn, fake_policy = _wire_compact_v2_storage(
        monkeypatch, source_storage, fixture, executed_statements
    )
    fresh_tables_by_kind = {
        kind: {"schema": fixture.schema, "name": table_info["name"].replace("c" * 32, "d" * 32)}
        for kind, table_info in fixture.tables_by_kind.items()
    }
    fresh_binding_by_field = {**fixture.binding_by_field, "tables": fresh_tables_by_kind}
    create_compact = AsyncMock(return_value=fresh_tables_by_kind)
    store_mock = AsyncMock()
    monkeypatch.setattr(compact_storage, "require_source_identity", lambda *_args, **_kw: None)
    monkeypatch.setattr(compact_storage, "create_inputs", create_compact)
    monkeypatch.setattr(source_storage, "_new_source_binding", lambda *_args, **_kw: fresh_binding_by_field)
    monkeypatch.setattr(source_storage, "_store", store_mock)

    assert await source_storage.reclaim_failed_locator_storage(fake_dir, fixture.candidate) == fresh_binding_by_field
    create_compact.assert_awaited_once_with(fake_conn, fake_policy, payload_format=compact_payload.COMPACT_V2_FORMAT)
    drop_statements = [sql for sql, _args in executed_statements if sql.startswith("DROP TABLE ")]
    assert len(drop_statements) == len(fixture.tables_by_kind)
    store_mock.assert_awaited_once_with(
        fake_conn, fake_policy, fixture.identity_by_field, fixture.binding_by_field, fresh_binding_by_field
    )
