# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Beam Benefits M5 FHIR normalization."""

from __future__ import annotations

import importlib

import pytest

from process.beam_directory_contract import RESOURCE_TYPES, SOURCE_ID, TRANSPORT, BeamDirectoryError
from process.beam_directory_normalization import normalize_beam_practices

directory = importlib.import_module("process.provider_directory_fhir")


def _ap(ap_id, *, npi, name, network, **overrides):
    first_name, last_name = name
    network_id, network_name = network
    return {
        "data": {
            "id": ap_id,
            "type": "access_point",
            "attributes": {
                "individual_npi": npi,
                "first_name": first_name,
                "last_name": last_name,
                "gender": overrides.get("gender", "F"),
                "accepting_new_patients": overrides.get("accepting", True),
                "specialities": overrides.get("specs", ["General Practitioner"]),
                "languages": overrides.get("langs", ["English"]),
                "network_id": network_id,
                "network_name": network_name,
                "network_source": overrides.get("net_source", "beam"),
            },
        }
    }


def _sample_inputs():
    practice_id = "a" * 64
    practices_by_id = {
        practice_id: {
            "practice_name": "Harbor Dental Group",
            "handicap_accessible": True,
            "address": {
                "line_1": "200 Harbor Way",
                "line_2": "Suite 300",
                "city": "Providence",
                "state": "RI",
                "zip": "02903",
                "phone": "4015550100",
                "fax": "4015550101",
                "lat": "41.82",
                "lng": "-71.41",
            },
        }
    }
    access_points_by_practice = {
        practice_id: {
            "ap-1": _ap(
                "ap-1",
                npi="1000000004",
                name=("Jordan", "Lee"),
                network=(8, "DenteMax"),
                accepting=True,
                gender="F",
                specs=["General Practitioner"],
                langs=["English", "Spanish"],
            ),
            "ap-2": _ap(
                "ap-2",
                npi="1000000004",
                name=("Jordan", "Lee"),
                network=(9, "DBP"),
                accepting=False,
                gender="",
                specs=["Pediatric"],
                langs=["English"],
            ),
            "ap-3": _ap("ap-3", npi=None, name=("Taylor", "Kim"), network=(1, "Connection Dental"), gender="U"),
            "ap-4": _ap("ap-4", npi="1000000012", name=("Morgan", "Ray"), network=(205, "Regional Plus"), gender="M"),
            "ap-oon": _ap("ap-oon", npi="1000000020", name=("Out", "Net"), network=(99, "Out-of-network")),
            "ap-other": _ap(
                "ap-other", npi="1000000038", name=("Other", "Src"), network=(8, "DenteMax"), net_source="partner"
            ),
        }
    }
    return practices_by_id, access_points_by_practice


def test_normalize_multi_network_practice_and_exclusions():
    """Verify multi-network deduplication, OON exclusion, dynamic networks, and NPI fallbacks."""
    practices_by_id, access_points_by_practice = _sample_inputs()
    bundle = normalize_beam_practices(practices_by_id, access_points_by_practice)
    assert set(bundle.counts_by_family) == set(RESOURCE_TYPES)
    assert bundle.counts_by_family == {
        "Location": 1,
        "Organization": 4,
        "OrganizationAffiliation": 0,
        "Practitioner": 3,
        "PractitionerRole": 3,
    }
    assert bundle.stats["oon_access_points_skipped"] == 1
    assert bundle.stats["non_beam_network_source_skipped"] == 1
    assert bundle.stats["npi_missing"] == 1
    assert bundle.stats["npi_valid"] == 3

    orgs_by_id = {org["id"]: org for org in bundle.resources_by_family["Organization"]}
    assert set(orgs_by_id) == {"beam-network-1", "beam-network-8", "beam-network-9", "beam-network-205"}
    assert orgs_by_id["beam-network-8"]["name"] == "Beam Benefits DenteMax"
    assert orgs_by_id["beam-network-205"]["name"] == "Beam Benefits Regional Plus"

    pracs_by_id = {prac["id"]: prac for prac in bundle.resources_by_family["Practitioner"]}
    assert set(pracs_by_id) == {"beam-npi-1000000004", "beam-npi-1000000012", "beam-ap-ap-3"}
    assert pracs_by_id["beam-npi-1000000004"]["gender"] == "female"
    assert [entry["text"] for entry in pracs_by_id["beam-npi-1000000004"]["communication"]] == ["English", "Spanish"]

    roles_by_ref = {role["practitioner"]["reference"]: role for role in bundle.resources_by_family["PractitionerRole"]}
    multi_role = roles_by_ref["Practitioner/beam-npi-1000000004"]
    net_refs = [
        ext["valueReference"]["reference"]
        for ext in multi_role["extension"]
        if ext["url"].endswith("/network-reference")
    ]
    assert net_refs == ["Organization/beam-network-8", "Organization/beam-network-9"]


def test_normalized_resources_parse_through_fhir_parser():
    """Verify every normalized M5 resource parses cleanly through parse_fhir_resource."""
    practices_by_id, access_points_by_practice = _sample_inputs()
    bundle = normalize_beam_practices(practices_by_id, access_points_by_practice)
    acquisition = directory.FHIRAcquisitionContext(fetch_mode=TRANSPORT)
    for family in RESOURCE_TYPES:
        for resource in bundle.resources_by_family[family]:
            model, parsed = directory.parse_fhir_resource(
                SOURCE_ID,
                resource,
                resource_url=f"urn:beam:normalized:{family}:{resource['id']}",
                acquisition=acquisition,
                run_id="run_unit_beam",
            )
            assert model is not None
            assert parsed["resource_id"] == resource["id"]
            if (
                family == "PractitionerRole"
                and resource["practitioner"]["reference"] == "Practitioner/beam-npi-1000000004"
            ):
                assert len(parsed["accepting_patients"]) == 2


def _partial_address_inputs():
    practice_no_city = "b" * 64
    practice_zip_only = "c" * 64
    practices_by_id = {
        practice_no_city: {
            "practice_name": "Cedar Ridge Dental",
            "address": {"line_1": "410 Pine St", "line_2": "", "city": "", "state": "CO", "zip": "80027"},
        },
        practice_zip_only: {
            "practice_name": "Valley Family Dental",
            "address": {"line_1": "900 Oak Blvd", "city": "", "state": "", "zip": "84048", "lat": "0.0", "lng": "0.0"},
        },
    }
    access_points_by_practice = {
        practice_no_city: {
            "ap-partial-1": _ap("ap-partial-1", npi="1000000046", name=("Alex", "Rivera"), network=(8, "DenteMax")),
        },
        practice_zip_only: {
            "ap-partial-2": _ap("ap-partial-2", npi="1000000053", name=("Casey", "Morgan"), network=(9, "DBP")),
        },
    }
    return practice_no_city, practice_zip_only, practices_by_id, access_points_by_practice


def test_normalize_accepts_partial_practice_addresses():
    """Verify partial practice addresses with street or postal fields normalize and parse cleanly."""
    practice_no_city, practice_zip_only, practices_by_id, access_points_by_practice = _partial_address_inputs()
    bundle = normalize_beam_practices(practices_by_id, access_points_by_practice)
    locations_by_practice = {loc["identifier"][0]["value"]: loc for loc in bundle.resources_by_family["Location"]}
    assert locations_by_practice[practice_no_city]["address"] == {
        "line": ["410 Pine St"],
        "state": "CO",
        "postalCode": "80027",
    }
    assert locations_by_practice[practice_zip_only]["address"] == {"line": ["900 Oak Blvd"], "postalCode": "84048"}
    assert "position" not in locations_by_practice[practice_zip_only]

    acquisition = directory.FHIRAcquisitionContext(fetch_mode=TRANSPORT)
    for location in bundle.resources_by_family["Location"]:
        model, parsed = directory.parse_fhir_resource(
            SOURCE_ID,
            location,
            resource_url=f"urn:beam:normalized:Location:{location['id']}",
            acquisition=acquisition,
            run_id="run_unit_beam_partial",
        )
        assert model is not None
        assert parsed["resource_id"] == location["id"]


def test_normalize_rejects_empty_practice_address():
    """Verify practice records with no meaningful address fields are rejected."""
    empty_practice = "d" * 64
    with pytest.raises(BeamDirectoryError, match="beam_normalization_address_invalid"):
        normalize_beam_practices(
            {empty_practice: {"practice_name": "No Address Clinic", "address": {"city": "", "state": "", "zip": ""}}},
            {
                empty_practice: {
                    "ap-empty": _ap("ap-empty", npi="1000000061", name=("Sam", "Patel"), network=(8, "DenteMax"))
                }
            },
        )
