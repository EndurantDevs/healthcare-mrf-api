# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Zelis multi-network M5 normalization and medical+dental NPI resolution."""

from __future__ import annotations

import importlib
import os
import tempfile
from datetime import date
from pathlib import Path

import pytest

from process.zelis_directory_contract import NETWORK_SPECS, PAYER_ORG_ID, SOURCE_ID, TRANSPORT, URN
from process.zelis_directory_normalization import (
    extract_roster_index,
    iter_normalized_resources,
    write_normalized_families,
)
from process.zelis_directory_npi_resolution import (
    _query_address_candidates,
    _query_state_candidates,
    compute_office_address_keys,
    empty_reference_index,
    resolve_clinicians_from_reference_index,
)

directory = importlib.import_module("process.provider_directory_fhir")


def _sample_physician_map() -> dict[str, str]:
    return {
        "providername": "ALICE CARTER, MD",
        "providerfirstname": "ALICE",
        "providerlastname": "CARTER",
        "provideraddress": "250 OAK ST",
        "providercity": "DENVER",
        "providerstate": "CO",
        "providerzip": "80202",
        "providerphone": "(303) 555-0142",
        "providertype": "Internal Medicine",
        "providergender": "F",
        "providerlanguages": "English; Spanish",
        "provideracceptnewpatients": "Y",
        "providertelemedicine": "Y",
        "providerlicensenumber": "CO-MD-991",
        "providercertifications": "ABIM",
        "providergroupaffilications": "Mile High Clinic",
        "providerhospitalaffilications": "Denver Metro Hospital",
        "providercounty": "DENVER",
        "providerlatitude": "39.7392",
        "providerlongitude": "-104.9903",
        "provideremail": "clinic@example.org",
    }


def _sample_dentist_map() -> dict[str, str]:
    return {
        "providername": "ROBERT CHEN, DDS",
        "providerfirstname": "ROBERT",
        "providerlastname": "CHEN",
        "provideraddress": "500 ELM AVE",
        "providercity": "BOULDER",
        "providerstate": "CO",
        "providerzip": "80302",
        "providerphone": "(303) 555-0199",
        "providertype": "General Dentistry",
        "providergender": "M",
        "providerlanguages": "English",
        "provideracceptnewpatients": "N",
        "providertelemedicine": "N",
        "providerlicensenumber": "CO-DDS-55",
        "providercertifications": "",
        "providergroupaffilications": "Boulder Family Dental",
        "providerhospitalaffilications": "",
        "providercounty": "BOULDER",
        "providerlatitude": "40.0150",
        "providerlongitude": "-105.2705",
        "provideremail": "",
    }


def _sample_hospital_map() -> dict[str, str]:
    return {
        "providername": "DENVER METRO HOSPITAL",
        "providerfirstname": "",
        "providerlastname": "",
        "provideraddress": "900 HOSPITAL WAY",
        "providercity": "DENVER",
        "providerstate": "CO",
        "providerzip": "80203",
        "providerphone": "(303) 555-0100",
        "providertype": "General Acute Care Hospital",
        "providergender": "",
        "providerlanguages": "",
        "provideracceptnewpatients": "",
        "providertelemedicine": "",
        "providerlicensenumber": "",
        "providercertifications": "",
        "providergroupaffilications": "",
        "providerhospitalaffilications": "",
        "providercounty": "DENVER",
        "providerlatitude": "39.7310",
        "providerlongitude": "-104.9820",
        "provideremail": "",
    }


def _sample_zelis_raw_entries() -> list[tuple[str, str, str, dict[str, str]]]:
    """Return sample physician, dentist, and hospital entries across multiple Zelis networks."""
    physician_map = _sample_physician_map()
    dentist_map = _sample_dentist_map()
    hospital_map = _sample_hospital_map()
    return [
        ("4most-medical", "physician", "CO", physician_map),
        ("ppoplus", "physician", "CO", physician_map),
        ("4most-dental", "dentist", "CO", dentist_map),
        ("maverest-dental", "dentist", "CO", dentist_map),
        ("4most-medical", "hospital", "CO", hospital_map),
    ]


def _parse_and_group_resources(resources: list[dict]) -> dict[str, list[dict]]:
    by_family: dict[str, list[dict]] = {}
    acquisition = directory.FHIRAcquisitionContext(fetch_mode=TRANSPORT, semantic_projection_as_of=date(2026, 4, 1))
    for resource_map in resources:
        by_family.setdefault(resource_map["resourceType"], []).append(resource_map)
        model, parsed = directory.parse_fhir_resource(
            SOURCE_ID,
            resource_map,
            resource_url=f"urn:{URN}:normalized:{resource_map['resourceType']}:{resource_map['id']}",
            acquisition=acquisition,
            run_id="test-run",
        )
        assert model is not None and parsed is not None
    return by_family


def _role_network_refs(role_map: dict) -> list[str]:
    return [
        ext["valueReference"]["reference"] for ext in role_map["extension"] if ext["url"].endswith("/network-reference")
    ]


def _role_accepting_by_network(role_map: dict) -> dict[str, str]:
    return {
        next(nested["valueReference"]["reference"] for nested in ext["extension"] if nested["url"] == "fromNetwork"): (
            next(
                nested["valueCodeableConcept"]["coding"][0]["code"]
                for nested in ext["extension"]
                if nested["url"] == "acceptingPatients"
            )
        )
        for ext in role_map["extension"]
        if ext["url"].endswith("/newpatients")
    }


def test_multi_network_dedup_and_m5_fhir_parsing() -> None:
    """Verify multi-network clinician deduplication, 12 network orgs, and Plan-Net parsing."""
    roster = extract_roster_index(_sample_zelis_raw_entries())
    assert len(roster.offices_by_id) == 3
    assert len(roster.clinician_entries) == 2

    npi_by_pair = {
        (office_id, provider_id): "1234567893"
        for office_id, provider_id, _state, cmap in roster.clinician_entries
        if cmap["ProviderLastName"] == "CARTER"
    }
    resources = list(iter_normalized_resources(roster, npi_by_pair))
    ordered_keys = [(entry["resourceType"], entry["id"]) for entry in resources]
    assert ordered_keys == sorted(ordered_keys)

    by_family = _parse_and_group_resources(resources)
    org_by_id = {org["id"]: org for org in by_family["Organization"]}
    assert PAYER_ORG_ID in org_by_id
    assert len(org_by_id) == 1 + 12 + 3
    for spec in NETWORK_SPECS:
        assert org_by_id[spec.network_org_id]["partOf"] == {"reference": f"Organization/{PAYER_ORG_ID}"}
        assert org_by_id[spec.network_org_id]["name"] == spec.display_name

    prac_by_id = {prac["id"]: prac for prac in by_family["Practitioner"]}
    assert len(prac_by_id) == 2
    assert "zelis-npi-1234567893" in prac_by_id
    assert prac_by_id["zelis-npi-1234567893"]["gender"] == "female"
    assert sum(pid.startswith("zelis-prac-") for pid in prac_by_id) == 1

    roles = by_family["PractitionerRole"]
    assert len(roles) == 2
    carter_role = next(
        role for role in roles if role["practitioner"]["reference"] == "Practitioner/zelis-npi-1234567893"
    )
    chen_role = next(role for role in roles if role["practitioner"]["reference"] != "Practitioner/zelis-npi-1234567893")
    assert _role_network_refs(carter_role) == [
        "Organization/zelis-network-4most-medical",
        "Organization/zelis-network-ppoplus",
    ]
    assert _role_network_refs(chen_role) == [
        "Organization/zelis-network-4most-dental",
        "Organization/zelis-network-maverest-dental",
    ]
    assert any(ext["url"].endswith("/newpatients") for ext in carter_role["extension"])
    assert any(ext["url"].endswith("/delivery-method") for ext in carter_role["extension"])
    assert _role_accepting_by_network(chen_role) == {
        "Organization/zelis-network-4most-dental": "nopt",
        "Organization/zelis-network-maverest-dental": "nopt",
    }

    hospital_loc = next(loc for loc in by_family["Location"] if loc["name"] == "DENVER METRO HOSPITAL")
    assert hospital_loc["position"] == {"latitude": 39.731, "longitude": -104.982}
    assert hospital_loc["address"]["district"] == "DENVER"
    assert len(by_family["OrganizationAffiliation"]) == 3


def _nppes_candidate_map(
    npi: str, last: str, first: str, sex: str, taxonomy: str, cred: str, *, zips: list[str] | None = None
) -> dict:
    candidate_map = {
        "npi": npi,
        "provider_last_name": last,
        "provider_first_name": first,
        "provider_middle_name": "",
        "provider_other_last_name": None,
        "provider_other_first_name": None,
        "provider_other_middle_name": None,
        "provider_sex_code": sex,
        "search_taxonomy_codes": [taxonomy],
        "provider_credential_text": cred,
    }
    if zips is not None:
        candidate_map["zips"] = zips
        candidate_map["phones"] = []
    return candidate_map


def test_medical_and_dental_npi_resolution_and_ambiguity_veto() -> None:
    """Verify general medical Type 1 and dental Type 1 NPI resolution and ambiguity protection."""
    roster = extract_roster_index(_sample_zelis_raw_entries())
    keys_by_office = compute_office_address_keys(roster.offices_by_id)

    carter_office_id, carter_pid, _, _ = next(
        entry for entry in roster.clinician_entries if entry[3]["ProviderLastName"] == "CARTER"
    )
    chen_office_id, chen_pid, _, _ = next(
        entry for entry in roster.clinician_entries if entry[3]["ProviderLastName"] == "CHEN"
    )
    carter_ak, _ = keys_by_office[carter_office_id]

    ref_index = empty_reference_index()
    ref_index["cands_by_ak"][carter_ak].append(
        _nppes_candidate_map("1234567893", "CARTER", "ALICE", "F", "207R00000X", "MD")
    )
    ref_index["cands_by_state_last"][("CO", "CHEN")].extend(
        [
            _nppes_candidate_map("1003000126", "CHEN", "ROBERT", "M", "207Q00000X", "MD", zips=["80302"]),
            _nppes_candidate_map("1992999876", "CHEN", "ROBERT", "M", "1223G0001X", "DDS", zips=["80302"]),
        ]
    )

    resolutions = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    by_pair = {(oid, pid): (npi, tier) for oid, pid, npi, tier in resolutions}
    assert by_pair[(carter_office_id, carter_pid)] == ("1234567893", "tier_1a_address_key")
    assert by_pair[(chen_office_id, chen_pid)] == ("1992999876", "tier_2b_zip5")

    ref_index["cands_by_state_last"][("CO", "CHEN")].append(
        _nppes_candidate_map("1114025225", "CHEN", "ROBERT", "M", "122300000X", "DMD", zips=["80302"])
    )
    ambig_resolutions = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    ambig_by_pair = {(oid, pid): (npi, tier) for oid, pid, npi, tier in ambig_resolutions}
    assert ambig_by_pair[(chen_office_id, chen_pid)] == (None, "ambiguous")


def test_effective_state_office_id_and_unresolved_practitioner_scoping() -> None:
    """Verify partition fallback state enters office ID and unresolved clinicians stay office-scoped."""
    blank_state_facility_map = {**_sample_hospital_map(), "providerstate": ""}
    jane_office_a_map = {
        **_sample_physician_map(),
        "providername": "JANE SMITH, MD",
        "providerfirstname": "JANE",
        "providerlastname": "SMITH",
        "provideraddress": "100 ALPHA ST",
        "providerlicensenumber": "CO-MD-1111",
    }
    jane_office_b_map = {
        **_sample_physician_map(),
        "providername": "JANE SMITH, MD",
        "providerfirstname": "JANE",
        "providerlastname": "SMITH",
        "provideraddress": "200 BETA ST",
        "providerlicensenumber": "CO-MD-2222",
    }
    roster = extract_roster_index(
        [
            ("4most-medical", "hospital", "OR", blank_state_facility_map),
            ("ppoplus", "hospital", "WA", blank_state_facility_map),
            ("4most-medical", "physician", "CO", jane_office_a_map),
            ("4most-medical", "physician", "CO", jane_office_b_map),
        ]
    )
    resources = list(iter_normalized_resources(roster, {}))
    hospital_locs = [
        entry for entry in resources if entry["resourceType"] == "Location" and entry["name"] == "DENVER METRO HOSPITAL"
    ]
    assert sorted(loc["address"]["state"] for loc in hospital_locs) == ["OR", "WA"]
    assert len({loc["id"] for loc in hospital_locs}) == 2

    pracs = [entry for entry in resources if entry["resourceType"] == "Practitioner"]
    assert len(pracs) == 2
    assert len({prac["id"] for prac in pracs}) == 2
    license_lists = [
        [ident["value"] for ident in prac["identifier"] if ident["system"] == "urn:zelis:license"] for prac in pracs
    ]
    assert sorted(license_lists) == [["CO-MD-1111"], ["CO-MD-2222"]]

    shared_npi_by_pair = {(oid, pid): "1234567893" for oid, pid, _st, _c in roster.clinician_entries}
    merged_pracs = [
        entry
        for entry in iter_normalized_resources(roster, shared_npi_by_pair)
        if entry["resourceType"] == "Practitioner"
    ]
    assert [prac["id"] for prac in merged_pracs] == ["zelis-npi-1234567893"]


def test_writer_cleanup_on_open_and_replace_failures(tmp_path: Path, monkeypatch) -> None:
    """Verify partial temp gzip files are cleaned up when opening or replacing a family fails."""
    roster = extract_roster_index(_sample_zelis_raw_entries())
    open_dir = tmp_path / "open-fail"
    real_mkstemp = tempfile.mkstemp
    mkstemp_by_key = {"count": 0}

    def _failing_mkstemp(*args, **kwargs):
        mkstemp_by_key["count"] += 1
        if mkstemp_by_key["count"] == 2:
            raise OSError("disk full on second family")
        return real_mkstemp(*args, **kwargs)

    monkeypatch.setattr(tempfile, "mkstemp", _failing_mkstemp)
    with pytest.raises(OSError, match="disk full on second family"):
        write_normalized_families(open_dir, roster, {})
    assert list(open_dir.iterdir()) == []

    monkeypatch.setattr(tempfile, "mkstemp", real_mkstemp)
    replace_dir = tmp_path / "replace-fail"
    monkeypatch.setattr(os, "replace", lambda _src, _dst: (_ for _ in ()).throw(OSError("replace failed")))
    with pytest.raises(OSError, match="replace failed"):
        write_normalized_families(replace_dir, roster, {})
    assert list(replace_dir.iterdir()) == []


def _middle_name_and_license_roster():
    jane_marie_map = {
        **_sample_physician_map(),
        "providername": "JANE MARIE SMITH, MD",
        "providerfirstname": "JANE MARIE",
        "providerlastname": "SMITH",
        "providerlicensenumber": "CO-MD-7777",
    }
    jane_anne_map = {
        **_sample_physician_map(),
        "providername": "JANE ANNE SMITH, MD",
        "providerfirstname": "JANE ANNE",
        "providerlastname": "SMITH",
        "providerlicensenumber": "CO-MD-8888",
    }
    dental_jane_map = {
        **_sample_dentist_map(),
        "providername": "JANE MARIE SMITH, DDS",
        "providerfirstname": "JANE MARIE",
        "providerlastname": "SMITH",
        "provideraddress": "700 PINE AVE",
        "providerlicensenumber": "CO-DDS-4444",
    }
    sibling_jane_map = {**jane_marie_map, "provideraddress": "800 CEDAR AVE"}
    return extract_roster_index(
        [
            ("4most-medical", "physician", "CO", jane_marie_map),
            ("4most-medical", "physician", "CO", jane_anne_map),
            ("4most-dental", "dentist", "CO", dental_jane_map),
            ("4most-medical", "physician", "CO", sibling_jane_map),
        ]
    )


@pytest.mark.asyncio
async def test_middle_name_office_cache_and_license_scoped_propagation() -> None:
    """Verify middle-name cache separation and evidence-gated cross-office NPI propagation."""
    roster = _middle_name_and_license_roster()
    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    anne_entry = next(entry for entry in roster.clinician_entries if entry[3]["ProviderMiddleName"] == "ANNE")
    shared_office_id = anne_entry[0]
    marie_entry = next(
        entry
        for entry in roster.clinician_entries
        if entry[0] == shared_office_id and entry[3]["ProviderMiddleName"] == "MARIE"
    )
    dental_entry = next(entry for entry in roster.clinician_entries if entry[3]["IsDental"])
    sibling_entry = next(
        entry
        for entry in roster.clinician_entries
        if entry[3]["ProviderMiddleName"] == "MARIE" and not entry[3]["IsDental"] and entry[0] != shared_office_id
    )
    ak_shared = keys_by_office[shared_office_id][0]

    class _MockAddressDriver:
        async def fetch(self, sql: str, *_args):
            if "entity_address_unified" in sql and "address_key" in sql:
                return [{"k": ak_shared, "npi": "1234567893"}, {"k": ak_shared, "npi": "1003000126"}]
            if "n.npi = ANY" in sql:
                return [
                    {
                        **_nppes_candidate_map("1234567893", "SMITH", "JANE", "F", "207R00000X", "MD"),
                        "provider_middle_name": "MARIE",
                    },
                    {
                        **_nppes_candidate_map("1003000126", "SMITH", "JANE", "F", "207R00000X", "MD"),
                        "provider_middle_name": "ANNE",
                    },
                ]
            return []

    async def _noop_cancel() -> None:
        return None

    ref_index = empty_reference_index()
    await _query_address_candidates(
        _MockAddressDriver(), ("public", False), roster.clinician_entries, keys_by_office, ref_index, _noop_cancel
    )
    resolutions = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    by_pair = {(oid, pid): (npi, tier) for oid, pid, npi, tier in resolutions}
    assert by_pair[(marie_entry[0], marie_entry[1])] == ("1234567893", "tier_1a_address_key")
    assert by_pair[(anne_entry[0], anne_entry[1])] == ("1003000126", "tier_1a_address_key")
    assert by_pair[(sibling_entry[0], sibling_entry[1])] == ("1234567893", "tier_4_license_anchor")
    assert by_pair[(dental_entry[0], dental_entry[1])] == (None, "unmatched")


class _MockZipStateDriver:
    def __init__(self, zip_candidates: list[dict]):
        self._zip_candidates = zip_candidates
        self.zip_queries: list[tuple[str, list[str], list[str]]] = []

    async def fetch(self, sql: str, *args):
        if "u.zip5 = ANY" in sql:
            self.zip_queries.append((args[0], list(args[1]), list(args[2])))
            return self._zip_candidates
        return []


@pytest.mark.asyncio
async def test_compound_surname_zip_candidate_query_and_ambiguity_veto() -> None:
    """Verify ZIP-scoped token query fetches compound surnames and preserves ambiguity veto."""
    anne_smith_map = {
        **_sample_physician_map(),
        "providername": "ANNE SMITH, MD",
        "providerfirstname": "ANNE",
        "providerlastname": "SMITH",
        "providerzip": "80202",
    }
    roster = extract_roster_index([("4most-medical", "physician", "CO", anne_smith_map)])
    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    office_id, provider_id, _st, _clin = roster.clinician_entries[0]
    compound_candidates = [
        {
            **_nppes_candidate_map("1234567893", "SMITH-JONES", "ANNE", "F", "207R00000X", "MD", zips=["80202"]),
            "st": "CO",
        }
    ]

    async def _noop_cancel() -> None:
        return None

    driver = _MockZipStateDriver(compound_candidates)
    ref_index = empty_reference_index()
    await _query_state_candidates(
        driver, "public", roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index, _noop_cancel
    )
    assert driver.zip_queries == [("CO", ["80202"], ["SMITH"])]
    resolved = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    assert resolved == [(office_id, provider_id, "1234567893", "tier_2b_compound_zip5")]

    second_cand_map = {
        **_nppes_candidate_map("1003000126", "SMITH-TAYLOR", "ANNE", "F", "207R00000X", "MD", zips=["80202"]),
        "st": "CO",
    }
    ambig_index = empty_reference_index()
    await _query_state_candidates(
        _MockZipStateDriver([*compound_candidates, second_cand_map]),
        "public",
        roster.offices_by_id,
        roster.clinician_entries,
        keys_by_office,
        ambig_index,
        _noop_cancel,
    )
    ambig_resolved = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ambig_index
    )
    assert ambig_resolved == [(office_id, provider_id, None, "ambiguous")]


def test_coordinates_per_network_newpatients_and_suffix_separation() -> None:
    """Verify coordinate pair recovery, per-network newpatients flags, and suffix separation."""
    partial_coord_map = {**_sample_physician_map(), "providerlongitude": "", "provideracceptnewpatients": "Y"}
    complete_coord_map = {**_sample_physician_map(), "provideracceptnewpatients": "N"}
    later_coord_map = {**_sample_physician_map(), "providerlatitude": "40.1", "providerlongitude": "-105.1"}
    john_jr_map = {
        **_sample_physician_map(),
        "providername": "JOHN SMITH JR, MD",
        "providerfirstname": "JOHN",
        "providerlastname": "SMITH JR",
        "providerlicensenumber": "CO-MD-1001",
    }
    john_sr_map = {
        **_sample_physician_map(),
        "providername": "JOHN SMITH SR, MD",
        "providerfirstname": "JOHN",
        "providerlastname": "SMITH SR",
        "providerlicensenumber": "CO-MD-1002",
    }
    roster = extract_roster_index(
        [
            ("4most-medical", "physician", "CO", partial_coord_map),
            ("ppoplus", "physician", "CO", complete_coord_map),
            ("hfn-20-ppo", "physician", "CO", later_coord_map),
            ("4most-medical", "physician", "CO", john_jr_map),
            ("ppoplus", "physician", "CO", john_jr_map),
            ("4most-medical", "physician", "CO", john_sr_map),
        ]
    )
    assert len(roster.clinician_entries) == 3
    by_family = _parse_and_group_resources(list(iter_normalized_resources(roster, {})))
    loc = by_family["Location"][0]
    assert loc["position"] == {"latitude": 39.7392, "longitude": -104.9903}

    carter_prac = next(prac for prac in by_family["Practitioner"] if prac["name"][0]["family"] == "CARTER")
    carter_role = next(
        role
        for role in by_family["PractitionerRole"]
        if role["practitioner"]["reference"] == f"Practitioner/{carter_prac['id']}"
    )
    accepting_by_net = _role_accepting_by_network(carter_role)
    assert accepting_by_net["Organization/zelis-network-4most-medical"] == "newpt"
    assert accepting_by_net["Organization/zelis-network-ppoplus"] == "nopt"


@pytest.mark.asyncio
async def test_accented_surname_sql_lookup_preserves_unicode_equivalence() -> None:
    """Verify state SQL surname filter preserves NFC accented characters like GARCÍA."""
    garcia_map = {
        **_sample_physician_map(),
        "providername": "ANA GARCÍA, MD",
        "providerfirstname": "ANA",
        "providerlastname": "GARCÍA",
        "providerzip": "80202",
    }
    roster = extract_roster_index([("4most-medical", "physician", "CO", garcia_map)])
    keys_by_office = compute_office_address_keys(roster.offices_by_id)
    office_id, provider_id, _st, _clin = roster.clinician_entries[0]
    captured_sqls: list[str] = []
    captured_surnames: list[list[str]] = []

    class _MockUnicodeDriver:
        async def fetch(self, sql: str, *args):
            if "u.zip5 = ANY" not in sql:
                captured_sqls.append(sql)
                captured_surnames.append(list(args[1]))
                return [
                    {
                        **_nppes_candidate_map("1234567893", "GARCÍA", "ANA", "F", "207R00000X", "MD", zips=["80302"]),
                        "st": "CO",
                    }
                ]
            return []

    async def _noop_cancel() -> None:
        return None

    ref_index = empty_reference_index()
    await _query_state_candidates(
        _MockUnicodeDriver(),
        "public",
        roster.offices_by_id,
        roster.clinician_entries,
        keys_by_office,
        ref_index,
        _noop_cancel,
    )
    assert captured_surnames == [["GARCÍA"]]
    assert "normalize(upper(coalesce(n.provider_last_name" in captured_sqls[0]
    assert "normalize(upper(coalesce(n.provider_other_last_name" in captured_sqls[0]
    resolved = resolve_clinicians_from_reference_index(
        roster.offices_by_id, roster.clinician_entries, keys_by_office, ref_index
    )
    assert resolved == [(office_id, provider_id, "1234567893", "tier_3_state_unique")]
