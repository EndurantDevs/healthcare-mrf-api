# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify Excellus BlueCross BlueShield full A6 registration and legacy snapshot guards."""

import copy
import importlib
import json
from pathlib import Path

import pytest

from process import provider_directory_excellus as excellus
from process import provider_directory_network_traversal as network_traversal
from scripts import generate_provider_directory_support_docs as generator

importer = importlib.import_module("process.provider_directory_fhir")


ROOT = Path(__file__).resolve().parents[1]
BASE = "https://fhir.excellusbcbs.com/fhir/api"
ENTRY_ID = "excellus-provider-directory"


def _source():
    seeds = json.loads((ROOT / "specs/provider_directory_supplemental_sources.json").read_text())
    matches = [seed for seed in seeds if seed["id"] == ENTRY_ID]
    assert len(matches) == 1
    return importer._source_row_from_seed(matches[0])


def _legacy_snapshot_source():
    row = copy.deepcopy(_source())
    row["metadata_json"] = {
        **row["metadata_json"],
        "provider_directory_network_snapshot": dict(network_traversal.CONFIG),
        "provider_directory_coverage_mode": "network_institutional_snapshot",
        "provider_directory_pagination_same_collection": True,
        "provider_directory_fully_enumerable_resources": [],
    }
    return row


def _select(source, requested):
    return importer._select_resource_import_sources(
        [source],
        valid_source_ids={source["source_id"]},
        open_only=True,
        include_auth_required=False,
        requested_resource_types=requested,
    )


def test_excellus_registration_is_full_a6_profile_acquisition():
    source = _source()
    manifest = generator.load_manifest(generator.DEFAULT_MANIFEST)
    entry = next(entry for entry in manifest["entries"] if entry["entry_id"] == ENTRY_ID)
    assert source["source_id"] == excellus.SOURCE_ID
    assert source["canonical_api_base"] == entry["canonical_base"] == BASE
    assert entry["source_ids"] == [source["source_id"]]
    assert entry["classification"] == "acquisition"
    assert entry["resource_profile"] == "A6"
    assert entry["resources"] == list(excellus.RESOURCES)
    metadata = source["metadata_json"]
    assert metadata["provider_directory_acquisition_enabled"] is True
    assert metadata["provider_directory_coverage_mode"] == "full"
    assert metadata["provider_directory_fully_enumerable_resources"] == list(excellus.RESOURCES)
    assert metadata["provider_directory_resource_fetch_order"] == list(excellus.FETCH_ORDER)
    assert metadata["provider_directory_resource_scan_concurrency"] == 1
    assert "provider_directory_network_snapshot" not in metadata
    assert excellus.is_source(importer, source) is True
    assert network_traversal.is_registered_origin(source) is False
    assert sorted(importer._endpoint_dataset_selected_resources([source], list(importer.DEFAULT_RESOURCES))) == list(
        excellus.RESOURCES
    )
    selected, metrics = _select(source, list(excellus.RESOURCES))
    assert selected == [source]
    assert metrics["source_import_sources_selected"] == 1
    verification = json.loads((ROOT / "specs/provider_directory_endpoint_verification.json").read_text())
    assert verification["entries"][ENTRY_ID]["proof_state"] == "not_recorded"


def test_normal_catalog_exposes_excellus_as_profile_enabled_a6():
    from api.provider_directory_sources import provider_directory_source_catalog

    item = next(item for item in provider_directory_source_catalog()["items"] if item["entry_id"] == ENTRY_ID)
    assert item["runnable"] is True
    assert item["profile_enabled"] is True
    assert item["resource_profile"] == "A6"
    assert item["supported_resources"] == item["resources"] == list(excellus.RESOURCES)
    assert "coverage_warning" not in item


@pytest.mark.parametrize(
    "named,requested",
    [
        (False, None),
        (False, ["Organization", "OrganizationAffiliation"]),
        (True, None),
        (True, ["Organization"]),
        (True, ["Practitioner"]),
    ],
)
def test_legacy_snapshot_source_keeps_broad_and_wrong_resource_guards(monkeypatch, named, requested):
    source = _legacy_snapshot_source()
    assert excellus.is_source(importer, source) is False
    assert network_traversal.is_registered_origin(source) is True
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: named)
    selected, metrics = _select(source, requested)
    assert selected == []
    assert metrics["source_import_skipped_blocked_source"] == 1


def test_legacy_snapshot_retirement_sql_and_endpoint_upgrade():
    source = _source()
    legacy = _legacy_snapshot_source()
    assert importer._resource_endpoint_signature(source) != importer._resource_endpoint_signature(legacy)
    metadata_sql = excellus.retired_metadata_sql(
        "target.metadata_json::jsonb", "excluded.metadata_json::jsonb", "OTHER"
    )
    assert "provider_directory_network_snapshot" in metadata_sql
    assert "provider_directory_pagination_same_collection" in metadata_sql
    assert "provider_directory_coverage_mode" in metadata_sql
    endpoint_sql = excellus.retired_endpoint_sql("target", "excluded", "DEFAULT_EP")
    assert 'excluded."endpoint_id"' in endpoint_sql
