# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise roster intake through the existing normalized candidate writer."""

import hashlib
import json
from contextlib import asynccontextmanager
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from process import provider_directory_source_failure_control as failure_control
from process import provider_roster_directory_integration as integration
from process.provider_directory_resource_hash import SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT

_ADAPTER = integration.ROSTER_ADAPTERS[0]
_CSV = (
    "network_id,provider_type,npi,site_id,first_name,last_name,organization_name,"
    "address_line1,address_line2,city,state,postal_code,effective_start,effective_end\n"
    "standard,practitioner,1234567893,site-one,Ada,Example,,10 First St,,Example,KS,55555,2027-01-01,2027-12-31\n"
    "plus,practitioner,1234567893,site-one,Ada,Example,,10 First St,,Example,KS,55555,2027-01-01,2027-12-31\n"
    "standard,facility,1234567802,site-two,,,Example Clinic,20 Second St,,Example,KS,55555,,\n"
).encode()


def _mounted_roster(source_dir, *, roster=_CSV, **overrides):
    manifest_by_field = {
        "version": 1,
        "source_id": _ADAPTER.SOURCE_ID,
        "snapshot_date": "2026-12-10",
        "roster_sha256": hashlib.sha256(roster).hexdigest(),
        "row_count": 3,
        "provider_site_count": 2,
        "networks": {"standard": {"name": "Standard", "row_count": 2}, "plus": {"name": "Plus", "row_count": 1}},
        **overrides,
    }
    (source_dir / integration.MANIFEST_NAME).write_text(json.dumps(manifest_by_field), encoding="utf-8")
    (source_dir / integration.ROSTER_NAME).write_bytes(roster)


def _manifest_digest(directory):
    return hashlib.sha256((directory / integration.MANIFEST_NAME).read_bytes()).hexdigest()


def _authorize_manifests(monkeypatch, *directories):
    monkeypatch.setenv(
        integration.RELEASES_ENV,
        json.dumps({_ADAPTER.SOURCE_ID: [_manifest_digest(directory) for directory in directories]}),
    )


@pytest.fixture
def roster_fixture(tmp_path, monkeypatch):
    incoming, retained = tmp_path / "incoming", tmp_path / "retained"
    publisher_input = incoming / _ADAPTER.SOURCE_ID
    publisher_input.mkdir(parents=True)
    _mounted_roster(publisher_input)
    _authorize_manifests(monkeypatch, publisher_input)
    monkeypatch.setenv(integration.INPUT_ROOT_ENV, str(incoming))
    monkeypatch.setenv(integration.ARTIFACT_ROOT_ENV, str(retained))
    monkeypatch.setattr(integration.source_policy, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(integration.source_policy, "current_source_storage_binding", object)

    @asynccontextmanager
    async def source_transaction(_database):
        yield

    monkeypatch.setattr(integration.source_policy, "source_transaction", source_transaction)
    source_record = _ADAPTER.source_row(None)
    checkpoint = SimpleNamespace(acquisition_root_run_id="roster-run", dataset_id="candidate", retry_of_run_id=None)
    source_record.update(
        _pagination_checkpoint_context=checkpoint,
        _endpoint_dataset_id=checkpoint.dataset_id,
        _resource_hash_contract=SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
        _semantic_projection_as_of="2027-01-01",
    )
    transport = SimpleNamespace(enabled=lambda _: False, bindings={}, expected_binding=None, credentials={})
    directory = SimpleNamespace(
        db=object(),
        source_proxy=SimpleNamespace(current_run=lambda: transport),
        _credential_spec_for_source=lambda _: None,
        FHIRAcquisitionContext=SimpleNamespace,
        parse_fhir_resource=lambda _, resource, **kwargs: (resource["resourceType"], resource),
    )
    persist = AsyncMock(side_effect=lambda _, rows: len(rows))

    async def run():
        return await _ADAPTER.import_group(
            directory,
            source_record,
            run_id="run",
            persist=persist,
            progress_callback=AsyncMock(),
            cancel_check=AsyncMock(),
        )

    return SimpleNamespace(
        incoming=publisher_input,
        retained=retained,
        run=run,
        checkpoint=checkpoint,
        persist=persist,
        directory=directory,
    )


@pytest.mark.asyncio
async def test_exact_membership_and_retained_retry(roster_fixture):
    initial = await roster_fixture.run()
    roles = next(
        rows
        for family, rows in (call.args for call in roster_fixture.persist.await_args_list)
        if family == "PractitionerRole"
    )
    assert len(roles) == 2
    assert roles[0]["location"] == roles[1]["location"]
    assert roles[0]["extension"] != roles[1]["extension"]
    assert roles[0]["period"] == {"start": "2027-01-01", "end": "2027-12-31"}
    assert initial[2] == {
        "Location": 2,
        "Organization": 4,
        "OrganizationAffiliation": 1,
        "Practitioner": 1,
        "PractitionerRole": 2,
    }
    initial_writes = list(roster_fixture.persist.await_args_list)
    _mounted_roster(roster_fixture.incoming, roster=b"later release", snapshot_date="2027-02-01")
    roster_fixture.persist.reset_mock()
    roster_fixture.checkpoint.retry_of_run_id = "run"
    assert await roster_fixture.run() == initial
    assert roster_fixture.persist.await_args_list == initial_writes


@pytest.mark.parametrize("provider_site_count", [0, 1])
@pytest.mark.asyncio
async def test_siteless_roster_must_declare_no_sites(roster_fixture, monkeypatch, provider_site_count):
    roster = (
        b"network_id,provider_type,npi,site_id,first_name,last_name,address_line1,city,state,postal_code\n"
        b"standard,practitioner,1234567893,,Ada,Example,,,,\n"
    )
    network_by_id = {"standard": {"name": "Standard", "row_count": 1}}
    _mounted_roster(
        roster_fixture.incoming,
        roster=roster,
        row_count=1,
        provider_site_count=provider_site_count,
        networks=network_by_id,
    )
    _authorize_manifests(monkeypatch, roster_fixture.incoming)
    if provider_site_count:
        with pytest.raises(integration.ProviderRosterDirectoryError, match="counts_changed"):
            await roster_fixture.run()
        roster_fixture.persist.assert_not_awaited()
        return
    assert (await roster_fixture.run())[2] == {
        "Location": 0,
        "Organization": 2,
        "OrganizationAffiliation": 0,
        "Practitioner": 1,
        "PractitionerRole": 1,
    }


@pytest.mark.asyncio
async def test_retained_retry_rejects_tampering_and_missing_bytes(roster_fixture):
    await roster_fixture.run()
    roster_fixture.persist.reset_mock()
    roster_fixture.checkpoint.retry_of_run_id = "run"
    retained_roster = next(roster_fixture.retained.rglob(integration.ROSTER_NAME))
    retained_roster.write_bytes(_CSV.replace(b"10 First St", b"30 Third St"))
    with pytest.raises(integration.ProviderRosterDirectoryError, match="roster_digest_changed"):
        await roster_fixture.run()
    roster_fixture.checkpoint.acquisition_root_run_id = "missing-root"
    with pytest.raises(integration.ProviderRosterDirectoryError, match="retained_capture_required"):
        await roster_fixture.run()
    roster_fixture.persist.assert_not_awaited()


@pytest.mark.parametrize("case", ["source", "digest", "counts", "period-header", "duplicates"])
@pytest.mark.asyncio
async def test_bad_rosters_fail_before_candidate_copy(roster_fixture, monkeypatch, case):
    manifest_overrides, roster = {}, _CSV
    if case == "source":
        manifest_overrides["source_id"] = integration.ROSTER_ADAPTERS[1].SOURCE_ID
    elif case == "digest":
        manifest_overrides["roster_sha256"] = "0" * 64
    elif case == "counts":
        manifest_overrides["provider_site_count"] = 3
    elif case == "period-header":
        roster = roster.replace(b",effective_end", b"")
    else:
        roster = roster.replace(b"\nplus,practitioner", b"\nstandard,practitioner")
    _mounted_roster(roster_fixture.incoming, roster=roster, **manifest_overrides)
    _authorize_manifests(monkeypatch, roster_fixture.incoming)
    with pytest.raises(ValueError, match="provider_roster_"):
        await roster_fixture.run()
    roster_fixture.persist.assert_not_awaited()


@pytest.mark.asyncio
async def test_only_isolated_candidate_can_be_written(roster_fixture, monkeypatch):
    monkeypatch.setattr(integration.source_policy, "current_source_storage_binding", lambda: None)
    with pytest.raises(integration.ProviderRosterDirectoryError, match="isolated_candidate_required"):
        await roster_fixture.run()
    roster_fixture.persist.assert_not_awaited()


def test_adapters_select_exact_sources_even_with_shared_transport():
    for adapter in integration.ROSTER_ADAPTERS:
        row = adapter.source_row(None)
        assert [candidate for candidate in integration.ROSTER_ADAPTERS if candidate.is_source(row)] == [adapter]
        assert adapter.is_explicit_selection([adapter.SOURCE_ID])
        row["canonical_api_base"] = "https://example.com"
        with pytest.raises(ValueError, match="source_identity_changed"):
            adapter.is_source(row)


@pytest.mark.asyncio
async def test_named_roster_retry_reconciles_and_reclaims_stopped_candidate(monkeypatch):
    directory = import_module("process.provider_directory_fhir")
    checkpoint = SimpleNamespace(
        source_ids=(_ADAPTER.SOURCE_ID,),
        canonical_api_base=_ADAPTER.ENDPOINT_SCOPE,
        acquisition_root_run_id="roster-root",
        retry_of_run_id="roster-root",
        owner_run_id="roster-retry",
    )
    header_by_field = {
        "endpoint_id": "endpoint",
        "acquisition_root_run_id": checkpoint.acquisition_root_run_id,
        "import_run_id": checkpoint.retry_of_run_id,
        "status": "acquiring",
        "is_current": False,
        "resource_count": 480_000,
        "publication_metadata_json": {"resource_hash_contract": SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT},
    }
    failed_header_by_field = {**header_by_field, "status": "failed"}
    reconcile = AsyncMock(return_value=True)
    verify = AsyncMock(return_value=True)
    reclaim = AsyncMock()
    monkeypatch.setattr(failure_control, "_read_failed_locator_ancestors", AsyncMock(return_value=("roster-root",)))
    monkeypatch.setattr(failure_control, "_has_marked_stopped_locator_header", reconcile)
    monkeypatch.setattr(failure_control.storage, "has_reclaimable_failed_locator_storage", verify)
    monkeypatch.setattr(failure_control.storage, "reclaim_failed_locator_storage", reclaim)
    monkeypatch.setattr(directory, "_endpoint_dataset_state", AsyncMock(return_value=failed_header_by_field))
    monkeypatch.setattr(directory, "_checkpoint_candidate_dataset_id", AsyncMock(return_value=None))
    monkeypatch.setattr(directory, "_previous_endpoint_dataset_id", AsyncMock(return_value=None))
    profile = directory.EndpointDatasetVerificationProfile(is_twin_root_required=False)
    selected = await directory._select_resumable_endpoint_dataset_candidate(
        header_by_field,
        "candidate",
        header_by_field["endpoint_id"],
        _ADAPTER.RESOURCE_TYPES,
        checkpoint.acquisition_root_run_id,
        checkpoint.retry_of_run_id,
        checkpoint,
        profile,
    )
    assert selected.repair_empty_orphan
    reconcile.assert_awaited_once_with(directory, "candidate", "endpoint", checkpoint, ("roster-root",))

    checkpoint.allow_initial_nomi_capture = selected.allow_initial_nomi_capture
    candidate = SimpleNamespace(
        repair_empty_orphan=selected.repair_empty_orphan,
        selected_resources=_ADAPTER.RESOURCE_TYPES,
        expected_resources=_ADAPTER.RESOURCE_TYPES,
        checkpoint_context=checkpoint,
    )
    check_identity = Mock()
    monkeypatch.setattr(directory, "_assert_empty_orphan_candidate_identity", check_identity)
    assert await failure_control.has_verified_empty_orphan(directory, failed_header_by_field, candidate)
    check_identity.assert_called_once_with(
        failed_header_by_field, candidate, expected_status=directory.ENDPOINT_DATASET_FAILED
    )
    verify.assert_awaited_once_with(directory, candidate, failed_header_by_field)
    reclaim.assert_awaited_once_with(directory, candidate)


@pytest.mark.asyncio
async def test_mounted_roster_uses_the_canonical_fhir_parser(roster_fixture):
    directory = import_module("process.provider_directory_fhir")
    roster_fixture.directory.parse_fhir_resource = directory.parse_fhir_resource
    roster_fixture.directory.FHIRAcquisitionContext = directory.FHIRAcquisitionContext
    await roster_fixture.run()
    by_model = {model.__name__: rows for model, rows in (call.args for call in roster_fixture.persist.await_args_list)}
    roles = by_model["ProviderDirectoryPractitionerRole"]
    assert all(role["period_start"] == "2027-01-01" and role["period_end"] == "2027-12-31" for role in roles)
    assert roles[0]["practitioner_ref"] == roles[1]["practitioner_ref"] == "Practitioner/npi-1234567893"
    assert roles[0]["location_refs"] == roles[1]["location_refs"]
    assert len({ref for role in roles for ref in role["network_refs"]}) == 2
    facility = by_model["ProviderDirectoryOrganizationAffiliation"][0]
    assert facility["participating_organization_ref"] == "Organization/npi-1234567802"
    assert len(facility["network_refs"]) == len(facility["location_refs"]) == 1


@pytest.mark.asyncio
async def test_new_and_retained_manifests_must_remain_authorized(roster_fixture, monkeypatch):
    old_snapshot = _manifest_digest(roster_fixture.incoming)
    initial = await roster_fixture.run()
    roster_fixture.persist.reset_mock()
    _mounted_roster(roster_fixture.incoming, snapshot_date="2027-01-02")
    new_snapshot = _manifest_digest(roster_fixture.incoming)
    roster_fixture.checkpoint.acquisition_root_run_id = "new-release"
    with pytest.raises(integration.ProviderRosterDirectoryError, match="release_manifest_unauthorized"):
        await roster_fixture.run()
    roster_fixture.persist.assert_not_awaited()

    roster_fixture.checkpoint.acquisition_root_run_id = "roster-run"
    roster_fixture.checkpoint.retry_of_run_id = "run"
    _authorize_manifests(monkeypatch, roster_fixture.incoming)
    with pytest.raises(integration.ProviderRosterDirectoryError, match="release_manifest_unauthorized"):
        await roster_fixture.run()
    roster_fixture.persist.assert_not_awaited()
    monkeypatch.setenv(integration.RELEASES_ENV, json.dumps({_ADAPTER.SOURCE_ID: [new_snapshot, old_snapshot]}))
    assert await roster_fixture.run() == initial

    roster_fixture.persist.reset_mock()
    roster_fixture.checkpoint.acquisition_root_run_id = "new-release"
    roster_fixture.checkpoint.retry_of_run_id = None
    _mounted_roster(roster_fixture.incoming)
    with pytest.raises(integration.ProviderRosterDirectoryError, match="release_manifest_unauthorized"):
        await roster_fixture.run()
    roster_fixture.persist.assert_not_awaited()


@pytest.mark.parametrize("value", [None, "{}", "[]", '{"sentara-roster-directory":["BAD"]}'])
@pytest.mark.asyncio
async def test_missing_or_malformed_release_authorization_refuses_acquisition(roster_fixture, monkeypatch, value):
    if value is None:
        monkeypatch.delenv(integration.RELEASES_ENV)
    else:
        monkeypatch.setenv(integration.RELEASES_ENV, value)
    with pytest.raises(integration.ProviderRosterDirectoryError, match="release_allowlist_"):
        await roster_fixture.run()
    roster_fixture.persist.assert_not_awaited()
