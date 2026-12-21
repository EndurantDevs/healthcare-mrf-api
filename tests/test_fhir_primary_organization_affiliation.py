# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Primary-organization OrganizationAffiliation fallback allowlist and capture reuse policy."""

from __future__ import annotations

import json
from copy import deepcopy
from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest

from process import network_fhir_typed_source as typed_source
from process import registry_imported_source_reuse as reuse
from process.clover_health_directory_integration import CLOVER_ADAPTERS
from process.network_fhir_source_witness_contract import digest, source_origin
from process.network_fhir_typed_contract import (
    AFFILIATION_SUBJECT_POLICY,
    PRIMARY_ORGANIZATION_AFFILIATION_SOURCE_IDS,
    ROLE_NPI_POLICY,
    TypedFHIRGraphError,
    graph_document,
    uses_primary_organization_affiliation,
    validate_graph_document,
)
from tests.test_registry_imported_source_preparation import refresh_receipt
from tests.test_registry_typed_source_recipe import _recipe

_PROFILE_SOURCES_PATH = Path(__file__).resolve().parents[1] / "specs" / "provider_directory_profile_sources.json"

_EXPECTED_ENTRIES_BY_SOURCE_ID = {
    "clover-health-2026": "clover-health-2026-provider-directory",
    "clover-health-2027": "clover-health-2027-provider-directory",
    "pdfhir_1eed5b7129942590a5c9b5cb": "advanced-health",
    "pdfhir_d09f9fa3d4c8e3ecee8c907b": "anthem-provider-directory",
    "pdfhir_298c025806d67f633c4b3ff8": "bcbs-louisiana",
    "pdfhir_ee449e5f2b35611be2110004": "bcbs-massachusetts",
    "pdfhir_c8ddf7fb760b7e5b87e592c3": "bcbs-north-carolina",
    "pdfhir_485830d0125840fbdc7af3ee": "blue-kc",
    "pdfhir_d6444ea96f09f221567e10b6": "blue-shield-ca",
    "pdfhir_5c4da9c19d969edfdebc9ce1": "capital-blue-cross-chip",
    "pdfhir_a756316e811afc3e5c1b9330": "capital-blue-cross-medicare",
    "pdfhir_dbbe76d4162343a681ef8f4f": "communitycare-ok-commercial",
    "pdfhir_d38e59588eed5cbec316a79e": "communitycare-ok-marketplace",
    "pdfhir_eb2c57e06146a8b4b3ed4edd": "communitycare-ok-medicare",
    "pdfhir_8ee2865f928f1d67b8a86090": "contra-costa",
    "pdfhir_287210a4716c9d90be9b1e3d": "essence-healthcare",
    "pdfhir_dcb52e671b18d291de4e7c8e": "globalhealth",
    "pdfhir_3adba7f987062cfaa732e8e5": "hamaspik",
    "pdfhir_dbb43447f924f1262efe89d8": "healthteam-advantage",
    "pdfhir_9d5948bff9bc1873bf31c7b6": "highmark-hmny",
    "pdfhir_00a3d35311756763d420b0d6": "humana",
    "pdfhir_dd4d8d4cf1e5dd3e609ae0b3": "independence-provider-directory",
    "pdfhir_00acc07f058fe59d9130639a": "mcs",
    "pdfhir_fe28faee8697d32d26fb5851": "mmm-medicare-advantage",
    "pdfhir_268b82b02ce9e6079f1b66df": "mmm-multihealth-medicaid",
    "pdfhir_b754385efb92555b6aa885ca": "priority-health",
    "pdfhir_a34623fe8b4e8c49c0bb2029": "providence-health-plan",
    "pdfhir_e3d82f2cd0a10ab4463dbdda": "simpra-advantage",
    "pdfhir_c8297209210c66b95b33e10e": "south-country",
    "pdfhir_08822e1bf5263f3dd5a3d4ce": "the-health-plan",
    "pdfhir_9325d6c3f98788e9cf8a99bc": "uphp-dsnp",
    "pdfhir_f69ca89ba9bac422fdccbd52": "viva-health",
    "pdfhir_a028e800fc0fab7709cddd4f": "zing-health",
}

_EXCLUDED_SOURCE_IDS = (
    "pdfhir_3d8542d6efd2a20aeaaa5bd1",  # upmc (payer-only organization_ref)
    "pdfhir_75511676b61b2bddb6f94322",  # michigan (zero networked primary-only affiliations)
    "pdfhir_72257bf04f7fb816c0ad6fb9",  # wyoming (zero networked primary-only affiliations)
    "pdfhir_other_source",
)


def _profile_entries_by_source_id():
    spec_data = json.loads(_PROFILE_SOURCES_PATH.read_text(encoding="utf-8"))
    entry_by_source_id = {}

    def _visit(node):
        if isinstance(node, dict):
            if "source_id" in node and "entry_id" in node:
                entry_by_source_id[node["source_id"]] = node["entry_id"]
            for value in node.values():
                _visit(value)
        elif isinstance(node, list):
            for value in node:
                _visit(value)

    _visit(spec_data)
    return entry_by_source_id


def _rehashed_capture(capture_by_field):
    unsigned_by_field = {key: value for key, value in capture_by_field.items() if key != "capture_sha256"}
    return {**unsigned_by_field, "capture_sha256": digest(unsigned_by_field)}


def _witness_affiliation_row(resource_id, payload_by_field):
    return {
        "resource_type": "OrganizationAffiliation",
        "resource_id": resource_id,
        "payload_hash": "b" * 64,
        "payload_json": json.dumps(payload_by_field),
        "site_id": None,
    }


def _rebound_recipe(source_id, *, policy_value=None):
    recipe = _recipe()
    original_graph = recipe.source_pin.capture["graph"]
    origin = replace(
        source_origin(original_graph["origin"]),
        source_id=source_id,
        source_aliases=(source_id,),
    )
    descriptor = deepcopy(recipe.source_pin.catalog_descriptor)
    descriptor["coordinates"]["source_id"] = source_id
    descriptor["source_aliases"] = [source_id]
    refresh_receipt(descriptor)
    graph = graph_document(
        origin,
        original_graph["membership_as_of"],
        original_graph["counts"],
        affiliation_subject_policy=policy_value,
        address_ruleset=original_graph["address_ruleset"],
    )
    capture_id = str(
        reuse._imported_capture_identity(descriptor, graph["membership_as_of"], reuse._declared_graph_policy(graph))
    )
    schema_name = "registry_fhir_typed_" + capture_id.replace("-", "")
    capture = _rehashed_capture(
        {
            **deepcopy(recipe.source_pin.capture),
            "capture_id": capture_id,
            "schema_name": schema_name,
            "tables": {
                kind: {"schema": schema_name, "name": table_info["name"]}
                for kind, table_info in recipe.source_pin.capture["tables"].items()
            },
            "graph": graph,
            "catalog_descriptor": descriptor,
        }
    )
    rebound = replace(
        recipe,
        source_pin=replace(
            recipe.source_pin,
            capture=capture,
            anchor=replace(recipe.source_pin.anchor, capture_id=capture_id),
            catalog_descriptor=descriptor,
        ),
        binding_coordinates=replace(recipe.binding_coordinates, source_id=source_id),
    )
    return rebound, descriptor, capture


def test_primary_organization_affiliation_allowlist_matches_verified_spec_entries():
    assert PRIMARY_ORGANIZATION_AFFILIATION_SOURCE_IDS == frozenset(_EXPECTED_ENTRIES_BY_SOURCE_ID)
    spec_entries = _profile_entries_by_source_id() | {
        adapter.SOURCE_ID: adapter.ENTRY_ID for adapter in CLOVER_ADAPTERS
    }
    for source_id, expected_entry_id in _EXPECTED_ENTRIES_BY_SOURCE_ID.items():
        assert uses_primary_organization_affiliation(source_id) is True
        assert spec_entries[source_id] == expected_entry_id
    for excluded_id in _EXCLUDED_SOURCE_IDS:
        assert uses_primary_organization_affiliation(excluded_id) is False
    assert uses_primary_organization_affiliation(None) is False
    assert uses_primary_organization_affiliation(123) is False


def test_affiliation_subject_policy_document_validation():
    original_graph = _recipe().source_pin.capture["graph"]
    assert "affiliation_subject_policy" not in original_graph
    assert validate_graph_document(original_graph) == original_graph

    origin = source_origin(original_graph["origin"])
    upgraded_graph = graph_document(
        origin,
        original_graph["membership_as_of"],
        original_graph["counts"],
        affiliation_subject_policy=AFFILIATION_SUBJECT_POLICY,
    )
    assert upgraded_graph["affiliation_subject_policy"] == AFFILIATION_SUBJECT_POLICY
    assert validate_graph_document(upgraded_graph) == upgraded_graph

    combined_graph = graph_document(
        origin,
        original_graph["membership_as_of"],
        original_graph["counts"],
        role_npi_policy=ROLE_NPI_POLICY,
        affiliation_subject_policy=AFFILIATION_SUBJECT_POLICY,
    )
    assert validate_graph_document(combined_graph) == combined_graph

    with pytest.raises(TypedFHIRGraphError):
        validate_graph_document({**upgraded_graph, "affiliation_subject_policy": None})
    with pytest.raises(TypedFHIRGraphError):
        validate_graph_document({**upgraded_graph, "affiliation_subject_policy": "unknown"})


@pytest.mark.parametrize(
    "source_id",
    [
        "pdfhir_d6444ea96f09f221567e10b6",  # blue-shield-ca
        "pdfhir_00a3d35311756763d420b0d6",  # humana
        "pdfhir_8ee2865f928f1d67b8a86090",  # contra-costa
        "pdfhir_ee449e5f2b35611be2110004",  # bcbs-massachusetts
    ],
)
def test_affiliation_subject_policy_invalidates_legacy_capture_and_preserves_history(source_id):
    legacy_recipe, descriptor, legacy_capture = _rebound_recipe(source_id, policy_value=None)
    assert reuse.has_imported_capture_policy_date(legacy_capture) is True
    assert reuse.is_compatible_typed_recipe(legacy_recipe, descriptor, None) is False

    upgraded_recipe, _, upgraded_capture = _rebound_recipe(source_id, policy_value=AFFILIATION_SUBJECT_POLICY)
    expected_id = str(reuse.imported_source_capture_id(descriptor, upgraded_capture["graph"]["membership_as_of"]))
    assert upgraded_capture["capture_id"] == expected_id
    assert upgraded_capture["capture_id"] != legacy_capture["capture_id"]
    assert reuse.has_imported_capture_policy_date(upgraded_capture) is True
    assert reuse.is_compatible_typed_recipe(upgraded_recipe, descriptor, None) is True


def test_unaffected_source_rejects_stamped_capture_and_reuses_unstamped():
    recipe = _recipe()
    descriptor = recipe.source_pin.catalog_descriptor
    source_id = descriptor["coordinates"]["source_id"]
    assert uses_primary_organization_affiliation(source_id) is False
    assert "affiliation_subject_policy" not in reuse.graph_policy(source_id)
    assert reuse.is_compatible_typed_recipe(recipe, descriptor, None) is True

    stamped_recipe, stamped_descriptor, stamped_capture = _rebound_recipe(
        source_id, policy_value=AFFILIATION_SUBJECT_POLICY
    )
    assert reuse.has_imported_capture_policy_date(stamped_capture) is True
    assert reuse.is_compatible_typed_recipe(stamped_recipe, stamped_descriptor, None) is False


def test_raw_projection_primary_org_fallback_handles_relative_absolute_and_mixed_refs():
    base = "https://example.test/fhir"
    as_of = date(2026, 12, 1)
    org_id_64 = "0123456789abcdef" * 4
    abs_row = _witness_affiliation_row(
        "aff-abs",
        {
            "active": True,
            "organization_ref": f"{base}/Organization/{org_id_64}",
            "network_refs": [f"{base}/Organization/net-1"],
            "location_refs": [],
        },
    )
    strict_cells, strict_checks = typed_source._raw_projection(abs_row, base, as_of, use_primary_org_fallback=False)
    fallback_cells, fallback_checks = typed_source._raw_projection(abs_row, base, as_of, use_primary_org_fallback=True)
    assert strict_cells[5] is None
    assert strict_checks[3] is None
    assert fallback_cells[5] == f"{base}/Organization/{org_id_64}"
    assert fallback_checks[3] == org_id_64
    assert fallback_checks[4] == ["net-1"]
    assert fallback_checks[6] is True

    mixed_row = _witness_affiliation_row(
        "aff-mixed",
        {
            "active": True,
            "organization_ref": "Organization/parent-org",
            "participating_organization_ref": "Organization/member-org",
            "network_refs": ["Organization/net-1"],
            "location_refs": [],
        },
    )
    mixed_cells, _ = typed_source._raw_projection(mixed_row, base, as_of, use_primary_org_fallback=True)
    assert mixed_cells[5] == "Organization/member-org"

    empty_participant_row = _witness_affiliation_row(
        "aff-empty",
        {
            "active": True,
            "organization_ref": "Organization/provider-org",
            "participating_organization_ref": "",
            "network_refs": ["Organization/net-1"],
            "location_refs": [],
        },
    )
    empty_cells, _ = typed_source._raw_projection(empty_participant_row, base, as_of, use_primary_org_fallback=True)
    assert empty_cells[5] == "Organization/provider-org"
