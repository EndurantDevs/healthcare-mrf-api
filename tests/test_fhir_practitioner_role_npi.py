# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PractitionerRole NPI selection ignores organization-labeled NPIs across ingest and typed graph."""

from __future__ import annotations

import importlib
import json
from copy import deepcopy
from dataclasses import asdict, replace
from datetime import date

import pytest

from process import network_fhir_typed_source as typed_source
from process import registry_imported_source_reuse as reuse
from process.network_fhir_source_witness_contract import digest, source_origin
from process.network_fhir_typed_contract import (
    AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID,
    ROLE_NPI_POLICY,
    TypedFHIRGraphError,
    graph_document,
    uses_role_npi_policy,
    validate_graph_document,
)
from process.provider_directory_identifier_policy import explicit_npi
from tests.test_registry_imported_source_preparation import refresh_receipt
from tests.test_registry_typed_source_recipe import _recipe

importer = importlib.import_module("process.provider_directory_fhir")

_ORG_NPI_IDENTIFIER = {
    "system": "http://hl7.org/fhir/sid/us-npi",
    "type": {
        "coding": [
            {
                "system": "https://terminology.hl7.org/2.1.0/CodeSystem-v2-0203.html",
                "code": "NPI",
                "display": "National Provider Identifier",
            }
        ],
        "text": "Organization National Provider Identifier",
    },
    "value": "1000000004",
}

_PRAC_NPI_IDENTIFIER = {
    "system": "http://hl7.org/fhir/sid/us-npi",
    "type": {
        "coding": [
            {
                "system": "https://terminology.hl7.org/2.1.0/CodeSystem-v2-0203.html",
                "code": "NPI",
                "display": "National Provider Identifier",
            }
        ],
        "text": "Practitioner National Provider Identifier",
    },
    "value": "1234567893",
}

_NORMALIZED_ORG_NPI = {
    "system": "http://hl7.org/fhir/sid/us-npi",
    "value": "1000000004",
    "type_codes": [{"code": "NPI", "text": "Organization National Provider Identifier"}],
}

_NORMALIZED_PRAC_NPI = {
    "system": "http://hl7.org/fhir/sid/us-npi",
    "value": "1234567893",
    "type_codes": [{"code": "NPI", "text": "Practitioner National Provider Identifier"}],
}

_INVALID_NORMALIZED_PRAC_NPI = {
    "system": "http://hl7.org/fhir/sid/us-npi",
    "value": "1234567890",
    "type_codes": [{"code": "NPI", "text": "Practitioner National Provider Identifier"}],
}


def _witness_resource_row(resource_type, resource_id, payload_by_field):
    return {
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": "a" * 64,
        "payload_json": json.dumps(payload_by_field),
        "site_id": None,
    }


def _rehashed_capture(capture_by_field):
    unsigned_by_field = {
        field_name: field_value
        for field_name, field_value in capture_by_field.items()
        if field_name != "capture_sha256"
    }
    return {**capture_by_field, "capture_sha256": digest(unsigned_by_field)}


def test_practitioner_role_explicit_npi_skips_organization_labeled_npi():
    dual_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-dual",
        "practitioner": {"reference": "Practitioner/prac-1"},
        "identifier": [_ORG_NPI_IDENTIFIER, _PRAC_NPI_IDENTIFIER],
    }
    assert explicit_npi(dual_role_by_field) == 1234567893
    _, parsed_role = importer.parse_fhir_resource("synthetic-source", dual_role_by_field)
    assert parsed_role["npi"] == 1234567893

    ordered_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-order",
        "identifier": [
            {"system": "http://hl7.org/fhir/sid/us-npi", "value": "1000000491"},
            _PRAC_NPI_IDENTIFIER,
        ],
    }
    assert explicit_npi(ordered_role_by_field) == 1234567893

    org_only_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-org-only",
        "practitioner": {"reference": "Practitioner/prac-1"},
        "identifier": [_ORG_NPI_IDENTIFIER],
    }
    assert explicit_npi(org_only_role_by_field) is None
    _, parsed_org_only = importer.parse_fhir_resource("synthetic-source", org_only_role_by_field)
    assert parsed_org_only["npi"] is None

    organization_by_field = {
        "resourceType": "Organization",
        "id": "org-1",
        "identifier": [_ORG_NPI_IDENTIFIER],
    }
    assert explicit_npi(organization_by_field) == 1000000004
    _, parsed_org = importer.parse_fhir_resource("synthetic-source", organization_by_field)
    assert parsed_org["npi"] == 1000000004


def test_practitioner_role_repeated_identical_unlabeled_npis_remain_stable():
    repeated_role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "role-repeat",
        "identifier": [
            {"system": "http://hl7.org/fhir/sid/us-npi", "value": "1234567893", "period": {"start": "2024-01-01"}},
            {"system": "http://hl7.org/fhir/sid/us-npi", "value": "1234567893", "period": {"start": "2025-01-01"}},
        ],
    }
    assert explicit_npi(repeated_role_by_field) == 1234567893


def test_raw_projection_resolves_legacy_practitioner_role_npi_from_normalized_identifiers():
    """Verify raw replay projection extracts Practitioner NPI only when role_npi_policy is enabled."""
    base = "https://example.test/fhir"
    as_of = date(2026, 11, 1)
    dual_row_by_field = _witness_resource_row(
        "PractitionerRole",
        "role-dual",
        {
            "npi": 1000000004,
            "active": True,
            "practitioner_ref": "Practitioner/prac-1",
            "identifiers": [_NORMALIZED_ORG_NPI, _NORMALIZED_PRAC_NPI],
        },
    )
    legacy_cells, legacy_checks = typed_source._raw_projection(dual_row_by_field, base, as_of)
    assert legacy_cells[3] == "1000000004" and legacy_checks[7] is True

    dual_cells, dual_checks = typed_source._raw_projection(dual_row_by_field, base, as_of, has_role_npi_policy=True)
    assert dual_cells[3] == "1234567893" and dual_checks[7] is True

    org_only_cells, org_only_checks = typed_source._raw_projection(
        _witness_resource_row(
            "PractitionerRole",
            "role-org-only",
            {
                "npi": 1000000004,
                "active": True,
                "practitioner_ref": "Practitioner/prac-1",
                "identifiers": [_NORMALIZED_ORG_NPI],
            },
        ),
        base,
        as_of,
        has_role_npi_policy=True,
    )
    assert org_only_cells[3] is None and org_only_checks[7] is False

    aff_cells, aff_checks = typed_source._raw_projection(
        _witness_resource_row(
            "OrganizationAffiliation",
            "aff-1",
            {
                "npi": 1000000004,
                "active": True,
                "participating_organization_ref": "Organization/org-1",
                "identifiers": [_NORMALIZED_ORG_NPI],
            },
        ),
        base,
        as_of,
        has_role_npi_policy=True,
    )
    assert aff_cells[3] == "1000000004" and aff_checks[7] is True


def test_raw_projection_skips_invalid_check_digit_practitioner_role_identifiers():
    """Verify raw replay projection ignores check-digit-invalid PractitionerRole identifiers."""
    base = "https://example.test/fhir"
    as_of = date(2026, 11, 1)
    invalid_first_cells, invalid_first_checks = typed_source._raw_projection(
        _witness_resource_row(
            "PractitionerRole",
            "role-invalid-first",
            {
                "npi": 1000000004,
                "active": True,
                "practitioner_ref": "Practitioner/prac-1",
                "identifiers": [_INVALID_NORMALIZED_PRAC_NPI, _NORMALIZED_PRAC_NPI],
            },
        ),
        base,
        as_of,
        has_role_npi_policy=True,
    )
    assert invalid_first_cells[3] == "1234567893" and invalid_first_checks[7] is True

    invalid_fallback_cells, invalid_fallback_checks = typed_source._raw_projection(
        _witness_resource_row(
            "PractitionerRole",
            "role-invalid-fallback",
            {
                "npi": 1234567893,
                "active": True,
                "practitioner_ref": "Practitioner/prac-1",
                "identifiers": [_INVALID_NORMALIZED_PRAC_NPI],
            },
        ),
        base,
        as_of,
        has_role_npi_policy=True,
    )
    assert invalid_fallback_cells[3] == "1234567893" and invalid_fallback_checks[7] is True

    org_and_invalid_prac_cells, org_and_invalid_prac_checks = typed_source._raw_projection(
        _witness_resource_row(
            "PractitionerRole",
            "role-org-invalid-prac",
            {
                "npi": 1000000004,
                "active": True,
                "practitioner_ref": "Practitioner/prac-1",
                "identifiers": [_NORMALIZED_ORG_NPI, _INVALID_NORMALIZED_PRAC_NPI],
            },
        ),
        base,
        as_of,
        has_role_npi_policy=True,
    )
    assert org_and_invalid_prac_cells[3] is None and org_and_invalid_prac_checks[7] is False


def test_role_npi_policy_document_validation_and_source_scope():
    seed_source = importer._source_row_from_seed(importer._aetna_provider_directory_data_seed_rows()[0])
    assert seed_source["source_id"] == AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID
    assert uses_role_npi_policy(AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID)
    assert not uses_role_npi_policy("pdfhir_other_source")

    original_graph = _recipe().source_pin.capture["graph"]
    assert "role_npi_policy" not in original_graph
    assert validate_graph_document(original_graph) == original_graph

    affected_origin = replace(
        source_origin(original_graph["origin"]),
        source_id=AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID,
        source_aliases=(AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID,),
    )
    legacy_graph = graph_document(affected_origin, original_graph["membership_as_of"], original_graph["counts"])
    upgraded_graph = graph_document(
        affected_origin,
        original_graph["membership_as_of"],
        original_graph["counts"],
        role_npi_policy=ROLE_NPI_POLICY,
    )
    assert validate_graph_document(legacy_graph) == legacy_graph
    assert validate_graph_document(upgraded_graph) == upgraded_graph
    assert upgraded_graph["role_npi_policy"] == ROLE_NPI_POLICY
    with pytest.raises(TypedFHIRGraphError):
        validate_graph_document({**upgraded_graph, "role_npi_policy": None})
    with pytest.raises(TypedFHIRGraphError):
        validate_graph_document({**upgraded_graph, "role_npi_policy": "unknown"})


def test_role_npi_policy_invalidates_only_registered_legacy_source_and_preserves_history():
    """Verify role_npi_policy invalidates legacy captures for affected sources and keeps new captures reusable."""
    recipe = _recipe()
    original_graph = recipe.source_pin.capture["graph"]
    affected_origin = replace(
        source_origin(original_graph["origin"]),
        source_id=AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID,
        source_aliases=(AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID,),
    )
    affected_descriptor = deepcopy(recipe.source_pin.catalog_descriptor)
    affected_descriptor["coordinates"]["source_id"] = AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID
    affected_descriptor["source_aliases"] = [AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID]
    refresh_receipt(affected_descriptor)

    affected_coordinates = replace(recipe.binding_coordinates, source_id=AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID)
    legacy_graph = graph_document(
        affected_origin,
        original_graph["membership_as_of"],
        original_graph["counts"],
        address_ruleset=original_graph["address_ruleset"],
    )
    legacy_capture = _rehashed_capture(
        {**deepcopy(recipe.source_pin.capture), "graph": legacy_graph, "catalog_descriptor": affected_descriptor}
    )
    legacy_recipe = replace(
        recipe,
        source_pin=replace(recipe.source_pin, capture=legacy_capture, catalog_descriptor=affected_descriptor),
        binding_coordinates=affected_coordinates,
    )
    assert not reuse.is_compatible_typed_recipe(legacy_recipe, affected_descriptor, None)

    upgraded_graph = deepcopy(legacy_graph)
    upgraded_graph["role_npi_policy"] = ROLE_NPI_POLICY
    new_capture_id = str(reuse.imported_source_capture_id(affected_descriptor, upgraded_graph["membership_as_of"]))
    new_schema_name = "registry_fhir_typed_" + new_capture_id.replace("-", "")
    upgraded_capture = _rehashed_capture(
        {
            **legacy_capture,
            "capture_id": new_capture_id,
            "schema_name": new_schema_name,
            "tables": {
                kind: {"schema": new_schema_name, "name": table_info["name"]}
                for kind, table_info in legacy_capture["tables"].items()
            },
            "graph": upgraded_graph,
        }
    )
    assert reuse.has_imported_capture_policy_date(upgraded_capture)
    upgraded_recipe = replace(
        recipe,
        source_pin=replace(
            recipe.source_pin,
            capture=upgraded_capture,
            anchor=replace(recipe.source_pin.anchor, capture_id=new_capture_id),
            catalog_descriptor=affected_descriptor,
        ),
        binding_coordinates=affected_coordinates,
    )
    assert reuse.is_compatible_typed_recipe(upgraded_recipe, affected_descriptor, None)
    assert asdict(affected_origin)["source_id"] == AETNA_PROVIDER_DIRECTORY_DATA_SOURCE_ID


def test_legacy_non_aetna_capture_reuses_and_replays_without_role_npi_policy():
    """Verify unstamped non-Aetna captures remain reusable and preserve legacy top-level role NPI."""
    recipe = _recipe()
    descriptor = recipe.source_pin.catalog_descriptor
    source_id = descriptor["coordinates"]["source_id"]
    assert not uses_role_npi_policy(source_id)
    assert "role_npi_policy" not in reuse.graph_policy(source_id)
    assert "role_npi_policy" not in recipe.source_pin.capture["graph"]
    assert reuse.is_compatible_typed_recipe(recipe, descriptor, None)

    legacy_cells, legacy_checks = typed_source._raw_projection(
        _witness_resource_row(
            "PractitionerRole",
            "role-legacy-other",
            {
                "npi": 1000000004,
                "active": True,
                "practitioner_ref": "Practitioner/prac-1",
                "identifiers": [_NORMALIZED_ORG_NPI, _NORMALIZED_PRAC_NPI],
            },
        ),
        "https://example.test/fhir",
        date(2026, 11, 1),
        has_role_npi_policy=False,
    )
    assert legacy_cells[3] == "1000000004" and legacy_checks[7] is True
