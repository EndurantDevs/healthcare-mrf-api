# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Beam Benefits M5 FHIR normalization."""

from __future__ import annotations

import importlib

from process.beam_directory_contract import RESOURCE_TYPES, SOURCE_ID, TRANSPORT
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
