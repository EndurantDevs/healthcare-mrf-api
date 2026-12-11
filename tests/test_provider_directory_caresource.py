# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""CareSource role networks, which the publisher sends only in the new-patients extension."""

from __future__ import annotations

import importlib

import pytest

from api.provider_directory_sources import provider_directory_source_catalog
from process import provider_directory_caresource as caresource

directory = importlib.import_module("process.provider_directory_fhir")
NEW_PATIENTS_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/newpatients"


def _new_patients(code, network_id):
    return {
        "url": NEW_PATIENTS_URL,
        "extension": [
            {"url": "acceptingPatients", "valueCodeableConcept": {"coding": [{"code": code}]}},
            {"url": "fromNetwork", "valueReference": {"reference": f"Organization/{network_id}"}},
        ],
    }


def test_source_id_matches_the_source_catalog():
    entry = next(row for row in provider_directory_source_catalog()["items"] if row["entry_id"] == "caresource")
    assert entry["source_ids"] == [caresource.SOURCE_ID]
    assert entry["canonical_base"] == directory.CARESOURCE_PROVIDER_DIRECTORY_BASE


@pytest.mark.parametrize(
    ("source_id", "expected_networks"),
    [
        (caresource.SOURCE_ID, ["Organization/network-1", "Organization/network-2"]),
        ("pdfhir_other", []),
    ],
)
def test_role_joins_every_new_patients_network_even_when_it_is_closed(source_id, expected_networks):
    role_by_field = {
        "resourceType": "PractitionerRole",
        "id": "synthetic-role-1",
        "active": True,
        "extension": [
            _new_patients("newpt", "network-1"),
            _new_patients("nopt", "network-2"),
            _new_patients("nopt", "network-1"),
        ],
    }
    _model, parsed_by_field = directory.parse_fhir_resource(source_id, role_by_field)
    assert (parsed_by_field["network_refs"] or []) == expected_networks
    assert [entry["code"] for entry in parsed_by_field["accepting_patients"]] == ["newpt", "nopt", "nopt"]
    assert len(role_by_field["extension"]) == 3
