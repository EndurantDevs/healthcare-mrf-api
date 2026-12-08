# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Parkview Signature Care multi-network Plan-Net M5 FHIR normalization."""

from __future__ import annotations

import gzip
import importlib
import itertools
import json
import os
from datetime import date

import pytest

from process import parkview_signature_care_directory_normalization as normalization
from process.medical_directory_npi_resolution import empty_reference_index, resolve_clinicians_from_reference_index
from process.parkview_signature_care_directory_contract import (
    EPO_NETWORK_ORG_ID,
    PAYER_ORG_ID,
    PPO_NETWORK_ORG_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    ParkviewClinicianLocation,
    ParkviewParsedDirectory,
    parse_directory_pdf,
)
from process.parkview_signature_care_directory_normalization import (
    build_npi_resolution_inputs,
    extract_roster_index,
    iter_normalized_resources,
    write_normalized_families,
)
from tests.test_parkview_signature_care_directory_contract import sample_parkview_pdf_bytes

directory = importlib.import_module("process.provider_directory_fhir")


def _sample_resolutions(roster) -> dict[tuple[str, str], tuple[str | None, str]]:
    resolutions_by_pair: dict[tuple[str, str], tuple[str | None, str]] = {}
    for office_id, provider_id, _state, clinician_map in roster.clinician_entries:
        if clinician_map["FamilyName"] == "Smith":
            resolutions_by_pair[(office_id, provider_id)] = ("1234567893", "tier_1a_address_key")
        else:
            resolutions_by_pair[(office_id, provider_id)] = (None, "unmatched")
    return resolutions_by_pair


def _emitted_sample_resources():
    parsed = parse_directory_pdf(sample_parkview_pdf_bytes(), min_states=2)
    roster = extract_roster_index(parsed)
    resolutions_by_pair = _sample_resolutions(roster)
    npi_by_pair = {pair: npi for pair, (npi, _tier) in resolutions_by_pair.items() if npi}
    return roster, list(iter_normalized_resources(roster, npi_by_pair))


def test_multi_network_facility_segregation():
    """Verify PPO-only vs EPO-flagged facilities and payer/network partOf links."""
    roster, emitted_resources = _emitted_sample_resources()
    assert roster.facility_office_count == 4
    assert roster.epo_facility_office_count == 2
    assert roster.practice_office_count == 4
    assert roster.clinician_office_pairs == 3

    keys = [(resource_map["resourceType"], resource_map["id"]) for resource_map in emitted_resources]
    assert keys == sorted(keys)
    assert len(keys) == len(set(keys))

    orgs_by_id = {
        resource_map["id"]: resource_map
        for resource_map in emitted_resources
        if resource_map["resourceType"] == "Organization"
    }
    assert PAYER_ORG_ID in orgs_by_id
    assert orgs_by_id[PPO_NETWORK_ORG_ID]["partOf"]["reference"] == f"Organization/{PAYER_ORG_ID}"
    assert orgs_by_id[EPO_NETWORK_ORG_ID]["partOf"]["reference"] == f"Organization/{PAYER_ORG_ID}"

    affiliations = [
        resource_map for resource_map in emitted_resources if resource_map["resourceType"] == "OrganizationAffiliation"
    ]
    networks_by_org_name = {
        orgs_by_id[aff["participatingOrganization"]["reference"].split("/", 1)[1]]["name"]: sorted(
            net["reference"] for net in aff["network"]
        )
        for aff in affiliations
    }
    both_networks = [f"Organization/{EPO_NETWORK_ORG_ID}", f"Organization/{PPO_NETWORK_ORG_ID}"]
    assert networks_by_org_name["Parkview Regional Medical Center"] == both_networks
    assert networks_by_org_name["Akron General Medical Center"] == [f"Organization/{PPO_NETWORK_ORG_ID}"]
    assert networks_by_org_name["Parkview FirstCare Walk-In"] == both_networks
    assert networks_by_org_name["Ohio Urgent Clinic"] == [f"Organization/{PPO_NETWORK_ORG_ID}"]
    assert networks_by_org_name["The Cleveland Clinic Foundation"] == both_networks


def test_clinician_roles_networks_nucc_and_newpatients():
    """Verify clinicians link to both networks with NUCC codings and nopt/newpt extensions."""
    roster, emitted_resources = _emitted_sample_resources()
    smith_ids = {pid for _oid, pid, _st, cmap in roster.clinician_entries if cmap["FamilyName"] == "Smith"}
    assert len(smith_ids) == 1

    orgs_by_id = {
        resource_map["id"]: resource_map
        for resource_map in emitted_resources
        if resource_map["resourceType"] == "Organization"
    }
    practitioners = [
        resource_map for resource_map in emitted_resources if resource_map["resourceType"] == "Practitioner"
    ]
    assert len(practitioners) == 2
    assert any(prac["id"] == "parkview-signature-care-npi-1234567893" for prac in practitioners)

    roles = [resource_map for resource_map in emitted_resources if resource_map["resourceType"] == "PractitionerRole"]
    assert len(roles) == 3
    accept_codes_by_org: dict[str, set[str]] = {}
    for role in roles:
        org_name = orgs_by_id[role["organization"]["reference"].split("/", 1)[1]]["name"]
        net_refs = sorted(
            ext["valueReference"]["reference"] for ext in role["extension"] if ext["url"].endswith("/network-reference")
        )
        assert net_refs == [f"Organization/{EPO_NETWORK_ORG_ID}", f"Organization/{PPO_NETWORK_ORG_ID}"]
        accept_codes_by_org[org_name] = {
            sub["valueCodeableConcept"]["coding"][0]["code"]
            for ext in role["extension"]
            if ext["url"].endswith("/newpatients")
            for sub in ext["extension"]
            if sub["url"] == "acceptingPatients"
        }
        nucc_codes = {
            coding["code"]
            for spec in role["specialty"]
            for coding in spec["coding"]
            if coding["system"] == "http://nucc.org/provider-taxonomy"
        }
        assert len(nucc_codes) >= 1

    assert accept_codes_by_org["Parkview Physicians Group"] == {"nopt"}
    assert accept_codes_by_org["Parkview Heart Institute"] == {"newpt"}
    assert accept_codes_by_org["Toledo Medical Group"] == {"newpt"}


def test_write_normalized_families_matches_fhir_parser(monkeypatch, tmp_path):
    """Verify every normalized M5 resource parses cleanly through provider_directory_fhir."""
    monkeypatch.setattr(directory, "FHIR_FETCH_MODES", directory.FHIR_FETCH_MODES | {TRANSPORT})
    parsed = parse_directory_pdf(sample_parkview_pdf_bytes(), min_states=2)
    roster = extract_roster_index(parsed)
    summary = write_normalized_families(tmp_path / "normalized", roster, _sample_resolutions(roster))

    assert set(summary.resource_counts) == set(RESOURCE_TYPES)
    assert summary.clinician_offices_with_npi == 2
    assert summary.clinician_offices_without_npi == 1

    acquisition = directory.FHIRAcquisitionContext(
        fetch_mode=TRANSPORT,
        semantic_projection_as_of=date(2026, 12, 8),
    )
    parsed_total = 0
    for family in RESOURCE_TYPES:
        family_path = tmp_path / "normalized" / f"{family}.ndjson.gz"
        with gzip.open(family_path, "rt", encoding="utf-8") as stream_handle:
            for line in stream_handle:
                resource_map = json.loads(line)
                model, parsed_row = directory.parse_fhir_resource(
                    SOURCE_ID,
                    resource_map,
                    resource_url=f"urn:parkview-signature-care:normalized:{family}:{resource_map['id']}",
                    acquisition=acquisition,
                    run_id="run-test",
                )
                assert model is not None
                assert parsed_row is not None
                parsed_total += 1
    assert parsed_total == sum(summary.resource_counts.values())


def _shared_practice_location(clinician_name: str, specialty_code: str, phone: str) -> ParkviewClinicianLocation:
    return ParkviewClinicianLocation(
        clinician_name=clinician_name,
        specialty_codes=(specialty_code,),
        practice_name="Parkview Physicians Group",
        street_address="11108 Parkview Circle Dr",
        city="Fort Wayne",
        state="IN",
        postal_code="46845",
        county="Allen",
        phone=phone,
        is_not_accepting_new_patients=False,
        is_age_restricted=False,
        is_no_parkview_inpatient=False,
        is_primary_location=True,
    )


def _zip_candidate(npi: str, last_name: str, first_name: str, middle_name: str, sex: str, phone: str) -> dict:
    return {
        "npi": npi,
        "provider_last_name": last_name,
        "provider_first_name": first_name,
        "provider_middle_name": middle_name,
        "provider_other_last_name": None,
        "provider_other_first_name": None,
        "provider_other_middle_name": None,
        "provider_sex_code": sex,
        "phones": (phone,),
    }


def test_clinician_row_phone_forwarding_for_zip_tier_npi_resolution():
    """Verify each clinician at a shared practice forwards their own phone to ZIP-tier NPI resolution."""
    parsed = ParkviewParsedDirectory(
        specialty_by_code={"CARD": "Cardiovascular Disease", "FMP": "Family Medicine"},
        hospitals=(),
        specialty_facilities=(),
        clinician_locations=(
            _shared_practice_location("Smith, Jane A", "CARD", "(260) 266-5700"),
            _shared_practice_location("Jones, Alex B", "FMP", "(260) 266-9999"),
            _shared_practice_location("Brown, Pat C", "FMP", ""),
        ),
        unnamed_practice_locations=(),
        epo_hospital_count=0,
        epo_facility_count=0,
        distinct_clinician_count=3,
        distinct_states=("IN",),
        page_count=1,
    )
    roster = extract_roster_index(parsed)
    assert roster.practice_office_count == 1

    resolver_offices_by_id, resolver_entries, canonical_by_resolver = build_npi_resolution_inputs(roster)
    phones_by_family = {
        cmap["FamilyName"]: resolver_offices_by_id[resolver_oid]["ContactPhone"]
        for resolver_oid, _pid, _st, cmap in resolver_entries
    }
    assert phones_by_family == {"Smith": "(260) 266-5700", "Jones": "(260) 266-9999", "Brown": ""}

    reference_index = empty_reference_index()
    reference_index["cands_by_zip_last"][("46845", "SMITH")].append(
        _zip_candidate("1234567893", "SMITH", "JANE", "A", "F", "2602665700")
    )
    reference_index["cands_by_zip_last"][("46845", "JONES")].extend(
        [
            _zip_candidate("1111111112", "JONES", "ALEX", "B", "M", "2602665700"),
            _zip_candidate("2222222226", "JONES", "ALEX", "B", "M", "2602669999"),
        ]
    )
    reference_index["cands_by_zip_last"][("46845", "BROWN")].extend(
        [
            _zip_candidate("3333333334", "BROWN", "PAT", "C", "F", "2602665700"),
            _zip_candidate("4444444442", "BROWN", "PAT", "C", "F", "2602661111"),
        ]
    )
    keys_by_office = {resolver_oid: (None, None) for resolver_oid in resolver_offices_by_id}
    resolved_tuples = resolve_clinicians_from_reference_index(
        resolver_offices_by_id, resolver_entries, keys_by_office, reference_index
    )
    family_by_pair = {(oid, pid): cmap["FamilyName"] for oid, pid, _st, cmap in roster.clinician_entries}
    resolved_by_family = {
        family_by_pair[(canonical_by_resolver[resolver_oid], pid)]: (npi, tier)
        for resolver_oid, pid, npi, tier in resolved_tuples
    }
    assert resolved_by_family["Smith"] == ("1234567893", "tier_2a_phone")
    assert resolved_by_family["Jones"] == ("2222222226", "tier_2a_phone")
    assert resolved_by_family["Brown"] == (None, "ambiguous")


def test_write_normalized_families_cleans_up_temps_on_failure(monkeypatch, tmp_path):
    """Verify temp files are cleaned up when opening a later family or replacing a committed file fails."""
    parsed = parse_directory_pdf(sample_parkview_pdf_bytes(), min_states=2)
    roster = extract_roster_index(parsed)
    resolutions = _sample_resolutions(roster)

    open_fail_dir = tmp_path / "open-fail"
    real_gzip = normalization.gzip.GzipFile
    open_counter = itertools.count(1)

    def _flaky_gzip(*args, **kwargs):
        if next(open_counter) == 3:
            raise OSError("simulated gzip open failure")
        return real_gzip(*args, **kwargs)

    monkeypatch.setattr(normalization.gzip, "GzipFile", _flaky_gzip)
    with pytest.raises(OSError, match="simulated gzip open failure"):
        write_normalized_families(open_fail_dir, roster, resolutions)
    assert list(open_fail_dir.iterdir()) == []

    monkeypatch.setattr(normalization.gzip, "GzipFile", real_gzip)
    replace_fail_dir = tmp_path / "replace-fail"
    real_replace = os.replace
    replace_counter = itertools.count(1)

    def _flaky_replace(src, dst):
        if next(replace_counter) == 2:
            raise OSError("simulated replace failure")
        return real_replace(src, dst)

    monkeypatch.setattr(normalization.os, "replace", _flaky_replace)
    with pytest.raises(OSError, match="simulated replace failure"):
        write_normalized_families(replace_fail_dir, roster, resolutions)
    leftover_temps = [entry.name for entry in replace_fail_dir.iterdir() if entry.name.startswith(".")]
    assert leftover_temps == []
