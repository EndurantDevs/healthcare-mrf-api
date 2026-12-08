# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Community Eye Care (CEC) M5 FHIR normalization and parser compatibility."""

from __future__ import annotations

import gzip
import importlib
import json
from datetime import date

from process.cec_vision_directory_contract import (
    NETWORK_DISPLAY_NAME,
    NETWORK_ORG_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    parse_providersearch_document,
)
from process.cec_vision_directory_normalization import (
    extract_roster_index,
    iter_normalized_resources,
    write_normalized_families,
)

directory = importlib.import_module("process.provider_directory_fhir")

_SAMPLE_ENTRIES = [
    {
        "firstName": "Alice",
        "middleName": "M.",
        "lastName": "Vision",
        "suffix": "Jr.",
        "degreeType": "OD",
        "retailChain": False,
        "limitedBenefit": False,
        "onlineProvider": False,
        "practices": [
            {
                "practiceName": "Triad Eye Clinic",
                "streetAddress1": "100 Elm St",
                "streetAddress2": "Ste 10",
                "streetCity": "Greensboro",
                "streetState": "NC",
                "streetZip": "27401",
                "phone": "3365550101",
                "url": "www.triadeye.example.com",
                "optical": True,
                "distance": 0,
            }
        ],
    },
    {
        "firstName": "Alice",
        "middleName": "M.",
        "lastName": "Vision",
        "suffix": "Jr.",
        "degreeType": "OD",
        "retailChain": False,
        "limitedBenefit": False,
        "onlineProvider": False,
        "practices": [
            {
                "practiceName": "Charlotte Optical Clinic",
                "streetAddress1": "200 Tryon St",
                "streetAddress2": "",
                "streetCity": "Charlotte",
                "streetState": "NC",
                "streetZip": "28202",
                "phone": "7045550102",
                "url": "",
                "optical": False,
                "distance": 0,
            }
        ],
    },
    {
        "firstName": "Marcus",
        "middleName": None,
        "lastName": "Retina",
        "suffix": None,
        "degreeType": "MD",
        "retailChain": False,
        "limitedBenefit": False,
        "onlineProvider": False,
        "practices": [
            {
                "practiceName": "Triad Eye Clinic",
                "streetAddress1": "100 Elm St",
                "streetAddress2": "Ste 10",
                "streetCity": "Greensboro",
                "streetState": "NC",
                "streetZip": "27401",
                "phone": "3365550101",
                "url": "www.triadeye.example.com",
                "optical": True,
                "distance": 0,
            }
        ],
    },
    {
        "firstName": "National Optical Chain",
        "middleName": "",
        "lastName": "Optical Only",
        "suffix": "",
        "degreeType": "",
        "retailChain": True,
        "limitedBenefit": True,
        "onlineProvider": False,
        "practices": [
            {
                "practiceName": "National Optical Store",
                "streetAddress1": "500 Retail Pkwy",
                "streetAddress2": None,
                "streetCity": "Houston",
                "streetState": "TX",
                "streetZip": " 7704",
                "phone": "7135550199",
                "url": None,
                "optical": True,
                "distance": 0,
            }
        ],
    },
]


def _sample_cec_payload() -> bytes:
    """Return synthetic CEC providersearch JSON covering clinicians and retail chains."""
    return json.dumps(_SAMPLE_ENTRIES).encode("utf-8")


def _sample_resolutions(roster) -> dict[tuple[str, str], tuple[str | None, str]]:
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]] = {}
    for office_id, provider_id, _state, clinician_map in roster.clinician_entries:
        if clinician_map["LastName"] == "Vision":
            resolutions_by_pair[(office_id, provider_id)] = ("1234567893", "tier_1a_address_key")
        else:
            resolutions_by_pair[(office_id, provider_id)] = (None, "unmatched")
    return resolutions_by_pair


def test_extract_roster_index_deduplicates_offices_and_merges_clinician_groups():
    """Deduplicate repeated office records and unify split clinician practice-group rows."""
    parsed = parse_providersearch_document(_sample_cec_payload(), min_jurisdictions=2)
    roster = extract_roster_index(parsed)
    assert len(roster.offices_by_id) == 3
    assert roster.offices_with_clinicians == 2
    assert roster.retail_only_offices == 1
    assert roster.clinician_office_pairs == 3
    alice_ids = {pid for _oid, pid, _st, cmap in roster.clinician_entries if cmap["LastName"] == "Vision"}
    assert len(alice_ids) == 1


def test_normalization_emits_valid_sorted_m5_resources(tmp_path):
    """Verify M5 family counts, canonical ordering, network identity, and NPI merging."""
    parsed = parse_providersearch_document(_sample_cec_payload(), min_jurisdictions=2)
    roster = extract_roster_index(parsed)
    resolutions_by_pair = _sample_resolutions(roster)

    summary = write_normalized_families(tmp_path / "normalized", roster, resolutions_by_pair)
    assert summary.resource_counts == {
        "Location": 3,
        "Organization": 4,
        "OrganizationAffiliation": 3,
        "Practitioner": 2,
        "PractitionerRole": 3,
    }
    assert summary.clinician_offices_with_npi == 2
    assert summary.clinician_offices_without_npi == 1
    assert summary.npi_resolution_by_tier == {"tier_1a_address_key": 2, "unmatched": 1}

    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items() if npi}
    resources = list(iter_normalized_resources(roster, npi_by_pair))
    keys = [(entry["resourceType"], entry["id"]) for entry in resources]
    assert keys == sorted(keys)

    orgs_by_id = {entry["id"]: entry for entry in resources if entry["resourceType"] == "Organization"}
    assert orgs_by_id[NETWORK_ORG_ID]["name"] == NETWORK_DISPLAY_NAME

    pracs_by_id = {entry["id"]: entry for entry in resources if entry["resourceType"] == "Practitioner"}
    assert pracs_by_id["cec-vision-npi-1234567893"]["name"] == [
        {"family": "Vision", "given": ["Alice", "M"], "suffix": ["Jr"]}
    ]


def test_normalized_ndjson_parses_through_fhir_parser(tmp_path):
    """Confirm every emitted M5 NDJSON resource parses cleanly through parse_fhir_resource."""
    parsed = parse_providersearch_document(_sample_cec_payload(), min_jurisdictions=2)
    roster = extract_roster_index(parsed)
    summary = write_normalized_families(tmp_path / "normalized", roster, _sample_resolutions(roster))
    acquisition = directory.FHIRAcquisitionContext(
        fetch_mode=TRANSPORT,
        semantic_projection_as_of=date(2026, 12, 8),
    )
    parsed_count = 0
    for family in RESOURCE_TYPES:
        gz_path = tmp_path / "normalized" / f"{family}.ndjson.gz"
        with gzip.open(gz_path, "rt", encoding="utf-8") as handle:
            for line in handle:
                resource_map = json.loads(line)
                model, parsed_row = directory.parse_fhir_resource(
                    SOURCE_ID,
                    resource_map,
                    resource_url=f"urn:cec-vision:normalized:{family}:{resource_map['id']}",
                    acquisition=acquisition,
                    run_id="test-run",
                )
                assert model is not None and parsed_row is not None
                parsed_count += 1
    assert parsed_count == sum(summary.resource_counts.values())
