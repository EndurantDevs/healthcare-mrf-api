# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for MPCN multi-network Plan-Net M5 FHIR normalization and parser compatibility."""

from __future__ import annotations

import gzip
import importlib
import json
import os
from datetime import date

import pytest

from process import mpcn_directory_normalization as mpcn_norm
from process.mpcn_directory_contract import (
    HPN_HOSPITAL_INDEX_URL,
    NETWORK_ANCILLARY_ID,
    NETWORK_FULL_ID,
    NETWORK_HPN_ID,
    PAYER_ORG_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    parse_mpcn_snapshot_bundle,
)
from process.mpcn_directory_normalization import (
    extract_roster_index,
    iter_normalized_resources,
    write_normalized_families,
)

directory = importlib.import_module("process.provider_directory_fhir")

_HPN_PHYSICIAN_HTML = """
<html><body><table>
<tr>
  <td></td>
  <td><font size=+1><B>Aja&nbsp;Abai, MD</B></font><BR>
    &nbsp;&nbsp;969 Lakeland Dr<br>&nbsp;&nbsp;Jackson, MS&nbsp;&nbsp;39216<br>
    <a href='directions.asp?adr=969+Lakeland+Dr&street=969+Lakeland+Dr&city=Jackson&state=MS&zip=39216&nam=Aja%26nbsp%3BAbai%2C+MD'>Driving Directions</a>
  </td>
  <td>Ph: <B>601-200-4644</B><BR>Internal Medicine<br></td>
</tr>
</table></body></html>
"""

_HPN_HOSPITAL_HTML = """
<html><body><table>
<tr>
  <td></td>
  <td><font size=+1><B>Choctaw Regional Medical Center</B></font><BR>
    &nbsp;&nbsp;8613 Highway 12<br>&nbsp;&nbsp;Ackerman, MS&nbsp;&nbsp;39735<br>
    <a href='directions.asp?adr=8613+Highway+12&street=8613+Highway+12&city=Ackerman&state=MS&zip=39735&nam=Choctaw Regional Medical Center'>Driving Directions</a>
  </td>
  <td>Ph: <B>662-285-4400</B><BR></td>
</tr>
</table></body></html>
"""

_HPN_OTHER_HTML = """
<html><body><table>
<tr>
  <td><font size=+1><B>360 Total Rehab</B></font><BR>
    &nbsp;&nbsp;78 Hospital Rd<br>&nbsp;&nbsp;Macon, MS&nbsp;&nbsp;39341<br>
    <a href='directions.asp?adr=78+Hospital+Rd&street=78+Hospital+Rd&city=Macon&state=MS&zip=39341&nam=360 Total Rehab'>Driving Directions</a>
  </td>
  <td>Ph: <B>662-726-4231</B><br><BR>Outpatient Therapy Services</td>
</tr>
</table></body></html>
"""


_SAMPLE_FULL_PRACTITIONERS = [
    {
        "id": 38336,
        "reference": "Abai, Aja , MD",
        "medicalGroup": "St. Dominic Medical Associates",
        "address": "969 Lakeland Dr",
        "city": "Jackson",
        "state": "MS",
        "zip": "39216",
        "phone": "6012004644",
        "specialtyId": "Internal Medicine",
        "specialtyId2": None,
        "pracCategory": "Physician (MD,DO)",
    },
    {
        "id": 40504,
        "reference": "Talton, Madison Cochie, AGACNP-BC",
        "medicalGroup": "Select Specialty - Cardiology",
        "address": "5903 Ridgewood Rd",
        "city": "Jackson",
        "state": "MS",
        "zip": "39211",
        "phone": "8888152005",
        "specialtyId": "Family Nurse Practitioner",
        "specialtyId2": None,
        "pracCategory": None,
    },
    {
        "id": 77001,
        "reference": "Fast Pace Health",
        "medicalGroup": "Fast Pace Health",
        "address": "100 Clinic Way",
        "city": "Tupelo",
        "state": "MS",
        "zip": "38801",
        "phone": "6625550100",
        "specialtyId": "Urgent Care",
        "specialtyId2": None,
        "pracCategory": "ANCILLARY",
    },
]

_SAMPLE_FULL_FACILITIES = [
    {
        "id": 2321,
        "reference": "360 Total Rehab",
        "medicalGroup": "360 Total Rehab",
        "address": "78 Hospital Rd",
        "city": "Macon",
        "state": "MS",
        "zip": "39341",
        "phone": "6627264231",
        "specialtyId": "Physical Therapy, Rehab Services",
        "specialtyId2": None,
        "pracCategory": "ANCILLARY",
    },
    {
        "id": 9100,
        "reference": "Choctaw Regional Medical Center",
        "medicalGroup": "Choctaw Regional Medical Center",
        "address": "8613 Highway 12",
        "city": "Ackerman",
        "state": "MS",
        "zip": "39735",
        "phone": "6622854400",
        "specialtyId": "Hospital",
        "specialtyId2": None,
        "pracCategory": "HOSPITAL",
    },
]


def sample_mpcn_snapshot_map() -> dict[str, object]:
    """Return a synthetic multi-network MPCN + HPN snapshot covering clinicians, hospitals, and ancillary."""
    return {
        "mpcn_slices": {
            "full_practitioners": json.dumps(_SAMPLE_FULL_PRACTITIONERS),
            "full_facilities": json.dumps(_SAMPLE_FULL_FACILITIES),
            "ancillary_practitioners": json.dumps(_SAMPLE_FULL_PRACTITIONERS[:1]),
            "ancillary_facilities": json.dumps(_SAMPLE_FULL_FACILITIES[:1]),
        },
        "hpn_physicians": [{"specialty": "Internal Medicine", "html": _HPN_PHYSICIAN_HTML}],
        "hpn_hospitals": [{"url": HPN_HOSPITAL_INDEX_URL, "html": _HPN_HOSPITAL_HTML}],
        "hpn_other": [{"city": "Macon", "html": _HPN_OTHER_HTML}],
    }


def _sample_resolutions_by_pair(roster) -> dict[tuple[str, str], tuple[str | None, str]]:
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]] = {}
    for office_id, provider_id, _state, clinician_map in roster.clinician_entries:
        if clinician_map["Family"] == "Abai":
            resolutions_by_pair[(office_id, provider_id)] = ("1234567893", "tier_1a_address_key")
        else:
            resolutions_by_pair[(office_id, provider_id)] = (None, "unmatched")
    return resolutions_by_pair


def test_extract_roster_separates_facilities_and_unifies_multi_network_clinicians():
    parsed = parse_mpcn_snapshot_bundle(
        sample_mpcn_snapshot_map(), min_full_practitioners=1, min_full_facilities=1, min_hpn_entries=1
    )
    roster = extract_roster_index(parsed)
    assert len(roster.offices_by_id) == 2
    assert len(roster.facilities_by_id) == 3
    assert roster.clinician_office_pairs == 2

    abai_entries = [cmap for _oid, _pid, _st, cmap in roster.clinician_entries if cmap["Family"] == "Abai"]
    assert len(abai_entries) == 1
    assert abai_entries[0]["NetworkOrgIds"] == {NETWORK_FULL_ID, NETWORK_ANCILLARY_ID, NETWORK_HPN_ID}

    talton_entries = [cmap for _oid, _pid, _st, cmap in roster.clinician_entries if cmap["Family"] == "Talton"]
    assert len(talton_entries) == 1
    assert talton_entries[0]["Credentials"] == {"AGACNP-BC"}

    fac_by_name = {fac_map["FacilityName"]: fac_map for fac_map in roster.facilities_by_id.values()}
    assert fac_by_name["Choctaw Regional Medical Center"]["NetworkOrgIds"] == {NETWORK_FULL_ID, NETWORK_HPN_ID}
    assert fac_by_name["360 Total Rehab"]["NetworkOrgIds"] == {NETWORK_FULL_ID, NETWORK_ANCILLARY_ID, NETWORK_HPN_ID}
    assert fac_by_name["Fast Pace Health"]["NetworkOrgIds"] == {NETWORK_FULL_ID}


def _assert_hospital_affiliation_networks(resources, orgs_by_id) -> None:
    hosp_org = next(org for org in orgs_by_id.values() if org.get("name") == "Choctaw Regional Medical Center")
    hosp_aff = next(
        aff
        for aff in resources
        if aff["resourceType"] == "OrganizationAffiliation"
        and aff["participatingOrganization"]["reference"] == f"Organization/{hosp_org['id']}"
    )
    assert {ref["reference"] for ref in hosp_aff["network"]} == {
        f"Organization/{NETWORK_FULL_ID}",
        f"Organization/{NETWORK_HPN_ID}",
    }


def test_normalization_emits_three_networks_sorted_m5_and_accurate_affiliations(tmp_path):
    parsed = parse_mpcn_snapshot_bundle(
        sample_mpcn_snapshot_map(), min_full_practitioners=1, min_full_facilities=1, min_hpn_entries=1
    )
    roster = extract_roster_index(parsed)
    resolutions_by_pair = _sample_resolutions_by_pair(roster)
    summary = write_normalized_families(tmp_path / "normalized", roster, resolutions_by_pair)

    assert summary.resource_counts == {
        "Location": 5,
        "Organization": 9,
        "OrganizationAffiliation": 5,
        "Practitioner": 2,
        "PractitionerRole": 2,
    }
    assert summary.clinician_offices_with_npi == 1
    assert summary.clinician_offices_without_npi == 1

    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items() if npi}
    resources = list(iter_normalized_resources(roster, npi_by_pair))
    keys = [(entry["resourceType"], entry["id"]) for entry in resources]
    assert keys == sorted(keys)

    orgs_by_id = {entry["id"]: entry for entry in resources if entry["resourceType"] == "Organization"}
    assert orgs_by_id[PAYER_ORG_ID]["name"] == "Mississippi Physicians Care Network (MPCN)"
    for net_id in (NETWORK_FULL_ID, NETWORK_ANCILLARY_ID, NETWORK_HPN_ID):
        assert orgs_by_id[net_id]["partOf"] == {"reference": f"Organization/{PAYER_ORG_ID}"}

    pracs_by_id = {entry["id"]: entry for entry in resources if entry["resourceType"] == "Practitioner"}
    assert pracs_by_id["mpcn-npi-1234567893"]["name"] == [{"family": "Abai", "given": ["Aja"]}]

    roles_by_prac = {
        entry["practitioner"]["reference"]: entry for entry in resources if entry["resourceType"] == "PractitionerRole"
    }
    abai_role = roles_by_prac["Practitioner/mpcn-npi-1234567893"]
    assert {ext["valueReference"]["reference"] for ext in abai_role["extension"]} == {
        f"Organization/{NETWORK_FULL_ID}",
        f"Organization/{NETWORK_ANCILLARY_ID}",
        f"Organization/{NETWORK_HPN_ID}",
    }
    assert any(
        coding["system"] == "http://nucc.org/provider-taxonomy" and coding["code"] == "207R00000X"
        for concept in abai_role["specialty"]
        for coding in concept["coding"]
    )
    _assert_hospital_affiliation_networks(resources, orgs_by_id)


def test_normalized_ndjson_parses_through_fhir_parser(monkeypatch, tmp_path):
    monkeypatch.setattr(directory, "FHIR_FETCH_MODES", set(directory.FHIR_FETCH_MODES) | {TRANSPORT})
    parsed = parse_mpcn_snapshot_bundle(
        sample_mpcn_snapshot_map(), min_full_practitioners=1, min_full_facilities=1, min_hpn_entries=1
    )
    roster = extract_roster_index(parsed)
    summary = write_normalized_families(tmp_path / "normalized", roster, _sample_resolutions_by_pair(roster))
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
                model, parsed_entity = directory.parse_fhir_resource(
                    SOURCE_ID,
                    resource_map,
                    resource_url=f"urn:mpcn:normalized:{family}:{resource_map['id']}",
                    acquisition=acquisition,
                    run_id="test-run",
                )
                assert model is not None and parsed_entity is not None
                parsed_count += 1
    assert parsed_count == sum(summary.resource_counts.values())


def test_clinician_identity_preserves_middle_names_while_deduplicating_across_networks():
    snapshot = sample_mpcn_snapshot_map()
    full_pracs = json.loads(snapshot["mpcn_slices"]["full_practitioners"])
    jane_anne_map = {
        "id": 88001,
        "reference": "Smith, Jane Anne, MD",
        "medicalGroup": "Jackson Clinic",
        "address": "100 Main St",
        "city": "Jackson",
        "state": "MS",
        "zip": "39216",
        "phone": "6015551111",
        "specialtyId": "Internal Medicine",
        "specialtyId2": None,
        "pracCategory": "Physician (MD,DO)",
    }
    jane_alice_map = {
        **jane_anne_map,
        "id": 88002,
        "reference": "Smith, Jane Alice, MD",
    }
    full_pracs.extend([jane_anne_map, jane_alice_map])
    snapshot["mpcn_slices"]["full_practitioners"] = json.dumps(full_pracs)
    snapshot["mpcn_slices"]["ancillary_practitioners"] = json.dumps([jane_anne_map])
    snapshot["hpn_physicians"].append(
        {
            "specialty": "Internal Medicine",
            "html": """
            <html><body><table><tr>
              <td><font size=+1><B>Jane Anne&nbsp;Smith, MD</B></font><BR>
                <a href='directions.asp?street=100+Main+St&city=Jackson&state=MS&zip=39216&nam=Jane+Anne+Smith'>Dir</a>
              </td>
              <td>Ph: <B>601-555-1111</B><BR>Internal Medicine<br></td>
            </tr></table></body></html>
            """,
        }
    )

    parsed = parse_mpcn_snapshot_bundle(snapshot, min_full_practitioners=1, min_full_facilities=1, min_hpn_entries=1)
    roster = extract_roster_index(parsed)
    smiths = [(pid, cmap) for _oid, pid, _st, cmap in roster.clinician_entries if cmap["Family"] == "Smith"]
    assert len(smiths) == 2
    assert smiths[0][0] != smiths[1][0]
    by_given = {tuple(cmap["GivenTokens"]): cmap for _pid, cmap in smiths}
    assert by_given[("Jane", "Anne")]["NetworkOrgIds"] == {NETWORK_FULL_ID, NETWORK_ANCILLARY_ID, NETWORK_HPN_ID}
    assert by_given[("Jane", "Alice")]["NetworkOrgIds"] == {NETWORK_FULL_ID}


def test_write_normalized_families_cleans_up_temp_files_on_replace_failure(monkeypatch, tmp_path):
    parsed = parse_mpcn_snapshot_bundle(
        sample_mpcn_snapshot_map(), min_full_practitioners=1, min_full_facilities=1, min_hpn_entries=1
    )
    roster = extract_roster_index(parsed)
    out_dir = tmp_path / "normalized"

    real_replace = os.replace
    replace_attempts: list[int] = []

    def _failing_replace(src, dst):
        replace_attempts.append(1)
        if len(replace_attempts) == 2:
            raise OSError("disk full")
        return real_replace(src, dst)

    monkeypatch.setattr(mpcn_norm.os, "replace", _failing_replace)
    with pytest.raises(OSError, match="disk full"):
        write_normalized_families(out_dir, roster, _sample_resolutions_by_pair(roster))

    leftover_temps = [path for path in out_dir.iterdir() if path.name.startswith(".")]
    assert leftover_temps == []
