# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Trilogy multi-network deduplication, medical NPI resolution, and Plan-Net M5 output."""

from __future__ import annotations

import gzip
import hashlib
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from process import trilogy_directory_npi_resolution as npi_res
from process.trilogy_directory_contract import (
    NETWORK_SPECS,
    PAYER_ORG_ID,
    RESOURCE_TYPES,
    TrilogyProviderEntry,
)
from process.trilogy_directory_normalization import (
    extract_roster_index,
    iter_normalized_resources,
    write_normalized_families,
)


def _make_entry(**overrides) -> TrilogyProviderEntry:
    defaults_by_field = {
        "owner_id": "1",
        "query_type": "medical-provider",
        "first_select": "physicians",
        "second_select": "Cardiology",
        "p_id": "101",
        "provider_id": "PRV-001",
        "first_name": "Elena",
        "middle_name": "M",
        "last_name": "Vance",
        "display_name": "Elena Vance MD",
        "facility_name": "",
        "group_affiliation": "Lakeside Heart Clinic",
        "medical_title": "MD",
        "address": "100 Main St",
        "city": "Milwaukee",
        "state": "WI",
        "postal_code": "53202",
        "county_name": "Milwaukee",
        "provider_status": "Active",
        "phone": "(414) 555-0100",
        "email": "heart@lakeside.example.org",
        "website_url": "https://lakeside.example.org",
        "npi_number": "1234567893",
        "gender": "F",
        "accepting_new_patients": True,
        "is_board_certified": True,
        "provider_category": "Physician",
        "primary_language": "English",
        "secondary_language": "Spanish",
        "specialties": ("Cardiology",),
        "latitude": 43.0389,
        "longitude": -87.9065,
        "effective_date": "2024-01-01",
        "termination_date": "",
    }
    defaults_by_field.update(overrides)
    return TrilogyProviderEntry(**defaults_by_field)


def _sample_clinician_entries() -> list[TrilogyProviderEntry]:
    return [
        _make_entry(owner_id="1", second_select="Cardiology", specialties=("Cardiology",), accepting_new_patients=True),
        _make_entry(
            owner_id="7",
            second_select="Internal Medicine",
            specialties=("Internal Medicine",),
            accepting_new_patients=False,
        ),
        _make_entry(
            owner_id="8",
            p_id="102",
            provider_id="PRV-002",
            first_name="Marcus",
            middle_name="J",
            last_name="Cole",
            display_name="Marcus Cole DO",
            medical_title="DO",
            npi_number="",
            gender="M",
            second_select="Family Medicine",
            specialties=("Family Medicine",),
            accepting_new_patients=True,
            is_board_certified=False,
            secondary_language="",
        ),
        _make_entry(
            owner_id="6",
            p_id="103",
            provider_id="PRV-003",
            first_name="Priya",
            middle_name="",
            last_name="Patel",
            display_name="Priya Patel NP",
            medical_title="NP",
            group_affiliation="Northside Care Center",
            address="400 River Rd",
            city="Madison",
            state="WI",
            postal_code="53703",
            phone="(608) 555-0199",
            email="",
            website_url="",
            npi_number="",
            gender="F",
            second_select="Orthopedic Surgery",
            specialties=("Orthopedic Surgery",),
            accepting_new_patients=None,
            is_board_certified=False,
            latitude=None,
            longitude=None,
        ),
    ]


def _sample_facility_and_inactive_entries() -> list[TrilogyProviderEntry]:
    fac_common_by_field = {
        "query_type": "medical-facility",
        "first_select": "facility",
        "p_id": "201",
        "provider_id": "FAC-001",
        "first_name": "",
        "middle_name": "",
        "last_name": "",
        "display_name": "Lakeside Regional Hospital",
        "facility_name": "Lakeside Regional Hospital",
        "group_affiliation": "",
        "medical_title": "",
        "address": "500 Harbor Blvd",
        "city": "Milwaukee",
        "state": "WI",
        "postal_code": "53204",
        "phone": "(414) 555-0500",
        "email": "info@lakeside-hosp.example.org",
        "npi_number": "1245319599",
        "gender": "",
        "accepting_new_patients": None,
        "is_board_certified": False,
    }
    return [
        _make_entry(
            **fac_common_by_field,
            owner_id="1",
            second_select="General Acute Care Hospital",
            specialties=("General Acute Care Hospital",),
        ),
        _make_entry(
            **fac_common_by_field,
            owner_id="6",
            second_select="Urgent Care Clinic",
            specialties=("Urgent Care Clinic",),
        ),
        _make_entry(
            owner_id="1",
            p_id="999",
            provider_id="PRV-INACTIVE",
            first_name="Retired",
            last_name="Doctor",
            provider_status="Terminated",
        ),
    ]


def sample_trilogy_entries() -> list[TrilogyProviderEntry]:
    """Build deterministic multi-network, multi-specialty clinician and facility entries."""
    return [*_sample_clinician_entries(), *_sample_facility_and_inactive_entries()]


def _load_verified_family_resources(normalized_dir, summary) -> dict[str, list[dict]]:
    resources_by_family: dict[str, list[dict]] = {}
    for family in RESOURCE_TYPES:
        meta_by_field = summary.outputs_by_family[family]
        gz_path = normalized_dir / meta_by_field["filename"]
        raw_ndjson = gzip.decompress(gz_path.read_bytes())
        assert hashlib.sha256(raw_ndjson).hexdigest() == meta_by_field["sha256"]
        parsed_list = [json.loads(line) for line in raw_ndjson.decode("utf-8").splitlines() if line]
        assert len(parsed_list) == meta_by_field["count"]
        ids = [entry["id"] for entry in parsed_list]
        assert ids == sorted(ids) and len(ids) == len(set(ids))
        resources_by_family[family] = parsed_list
    return resources_by_family


def _assert_multinetwork_m5_semantics(resources_by_family: dict[str, list[dict]]) -> None:
    orgs_by_id = {org["id"]: org for org in resources_by_family["Organization"]}
    assert orgs_by_id[PAYER_ORG_ID]["type"][0]["coding"][0]["code"] == "payer"
    for spec in NETWORK_SPECS:
        net_org = orgs_by_id[spec.network_org_id]
        assert net_org["type"][0]["coding"][0]["code"] == "ntwk"
        assert net_org["partOf"]["reference"] == f"Organization/{PAYER_ORG_ID}"
    assert len([org for org in orgs_by_id.values() if org["type"][0]["coding"][0]["code"] == "prov"]) == 3

    pracs_by_id = {prac["id"]: prac for prac in resources_by_family["Practitioner"]}
    assert "trilogy-npi-1234567893" in pracs_by_id and "trilogy-npi-1245319599" in pracs_by_id
    assert len([pid for pid in pracs_by_id if pid.startswith("trilogy-prac-")]) == 1

    roles_by_prac = {role["practitioner"]["reference"]: role for role in resources_by_family["PractitionerRole"]}
    vance_role = roles_by_prac["Practitioner/trilogy-npi-1234567893"]
    net_refs = [
        ext["valueReference"]["reference"]
        for ext in vance_role["extension"]
        if ext["url"].endswith("/network-reference")
    ]
    assert net_refs == ["Organization/trilogy-network-everpointe", "Organization/trilogy-network-health"]
    newpt_by_net = {
        ext["extension"][1]["valueReference"]["reference"]: ext["extension"][0]["valueCodeableConcept"]["coding"][0][
            "code"
        ]
        for ext in vance_role["extension"]
        if ext["url"].endswith("/newpatients")
    }
    assert newpt_by_net == {
        "Organization/trilogy-network-everpointe": "nopt",
        "Organization/trilogy-network-health": "newpt",
    }
    vance_specs = {spec_obj["text"] for spec_obj in vance_role["specialty"]}
    assert {"Cardiovascular Disease", "Internal Medicine"} <= vance_specs

    hosp_affs = [
        aff
        for aff in resources_by_family["OrganizationAffiliation"]
        if any(spec_obj["text"] == "General Acute Care Hospital" for spec_obj in aff.get("specialty", []))
    ]
    assert len(hosp_affs) == 1
    assert [ref["reference"] for ref in hosp_affs[0]["network"]] == [
        "Organization/trilogy-network-health",
        "Organization/trilogy-network-works",
    ]


def test_multinetwork_deduplication_and_m5_output_order_sha256(tmp_path):
    roster = extract_roster_index(sample_trilogy_entries())
    assert roster.raw_entries_seen == 7 and roster.inactive_entries_skipped == 1
    assert len(roster.offices_by_id) == 3 and roster.clinician_office_pairs == 3
    assert len(roster.unresolved_clinician_entries) == 2

    resolutions_by_pair = {
        (office_id, provider_key): (
            ("1245319599", "tier_1a_address_key") if cmap["ProviderLastName"] == "Cole" else (None, "unmatched")
        )
        for office_id, provider_key, _state, cmap in roster.unresolved_clinician_entries
    }
    summary = write_normalized_families(tmp_path / "normalized", roster, resolutions_by_pair)
    assert summary.total_offices == 3 and summary.facility_only_offices == 1
    assert summary.clinician_offices_with_npi == 2 and summary.clinician_offices_without_npi == 1
    assert summary.npi_resolution_by_tier == {"source_npi": 1, "tier_1a_address_key": 1, "unmatched": 1}
    assert set(summary.networks_observed) == {spec.network_org_id for spec in NETWORK_SPECS}

    resources_by_family = _load_verified_family_resources(tmp_path / "normalized", summary)
    _assert_multinetwork_m5_semantics(resources_by_family)


def _npi_tier_fixture_inputs() -> tuple[dict, dict, tuple]:
    offices_by_id = {
        "off-1": {
            "Address1": "100 Main St",
            "Address2": "",
            "City": "Milwaukee",
            "State": "WI",
            "Zip": "53202",
            "ContactPhone": "(414) 555-0100",
        },
        "off-2": {
            "Address1": "200 Oak St",
            "Address2": "",
            "City": "Milwaukee",
            "State": "WI",
            "Zip": "53203",
            "ContactPhone": "(414) 555-0200",
        },
        "off-3": {
            "Address1": "300 Pine St",
            "Address2": "",
            "City": "Madison",
            "State": "WI",
            "Zip": "53703",
            "ContactPhone": "(608) 555-0300",
        },
    }
    keys_by_office = {"off-1": ("ak-1", "pk-1"), "off-2": ("ak-2", "pk-2"), "off-3": ("ak-3", "pk-3")}
    clinician_entries = (
        (
            "off-1",
            "p1",
            "WI",
            {
                "ProviderFirstName": "Marcus",
                "ProviderMiddleName": "J",
                "ProviderLastName": "Cole MD",
                "ProviderSex": "M",
            },
        ),
        (
            "off-2",
            "p1",
            "WI",
            {"ProviderFirstName": "Marcus", "ProviderMiddleName": "J", "ProviderLastName": "Cole", "ProviderSex": "M"},
        ),
        (
            "off-3",
            "p2",
            "WI",
            {"ProviderFirstName": "Sarah", "ProviderMiddleName": "", "ProviderLastName": "Lin", "ProviderSex": "F"},
        ),
    )
    return offices_by_id, keys_by_office, clinician_entries


def test_medical_npi_resolution_tiers_and_ambiguity_guards():
    offices_by_id, keys_by_office, clinician_entries = _npi_tier_fixture_inputs()
    ref_index = npi_res.empty_reference_index()
    ref_index["cands_by_ak"]["ak-1"].append(
        {
            "npi": "1245319599",
            "provider_last_name": "COLE",
            "provider_first_name": "MARCUS",
            "provider_middle_name": "JAMES",
            "provider_other_last_name": None,
            "provider_other_first_name": None,
            "provider_other_middle_name": None,
            "provider_sex_code": "M",
        }
    )
    ref_index["cands_by_state_last"][("WI", "LIN")].append(
        {
            "npi": "1234567893",
            "provider_last_name": "LIN",
            "provider_first_name": "SARAH",
            "provider_middle_name": None,
            "provider_other_last_name": None,
            "provider_other_first_name": None,
            "provider_other_middle_name": None,
            "provider_sex_code": "F",
            "zips": ["53703"],
            "phones": ["6085550300"],
        }
    )
    resolved = npi_res.resolve_clinicians_from_reference_index(
        offices_by_id, clinician_entries, keys_by_office, ref_index
    )
    assert resolved == [
        ("off-1", "p1", "1245319599", "tier_1a_address_key"),
        ("off-2", "p1", "1245319599", "tier_4_provider_id"),
        ("off-3", "p2", "1234567893", "tier_2a_phone"),
    ]


class _FakeReadonlyDriver:
    def __init__(self, executed_queries: list[str]):
        self._executed_queries = executed_queries
        self._scalar_val = 1

    async def fetchval(self, sql, *_args):
        self._executed_queries.append(sql)
        return self._scalar_val

    async def fetch(self, sql, *_args):
        self._executed_queries.append(sql)
        if "address_alias_v1" in sql:
            return []
        if '"address_key" = ANY' in sql:
            return [{"k": "ak-1", "npi": "1245319599"}]
        if "n.npi = ANY($1::bigint[])" in sql:
            return [
                {
                    "npi": "1245319599",
                    "provider_last_name": "COLE",
                    "provider_first_name": "MARCUS",
                    "provider_middle_name": "J",
                    "provider_other_last_name": None,
                    "provider_other_first_name": None,
                    "provider_other_middle_name": None,
                    "provider_sex_code": "M",
                }
            ]
        return []


@pytest.mark.asyncio
async def test_load_reference_index_from_db_queries_general_medical_type1_readonly(monkeypatch):
    executed_queries: list[str] = []

    @asynccontextmanager
    async def _fake_readonly_tx(_db, isolation="read committed"):
        assert isolation == "read committed"
        yield SimpleNamespace()

    async def _fake_copy_driver(_session):
        return _FakeReadonlyDriver(executed_queries)

    async def _cancel():
        return None

    monkeypatch.setattr(npi_res, "_FACTORY", SimpleNamespace(get=lambda: object()))
    monkeypatch.setattr(npi_res, "source_readonly_transaction", _fake_readonly_tx)
    monkeypatch.setattr(npi_res, "_copy_driver", _fake_copy_driver)

    offices_by_id = {
        "off-1": {
            "Address1": "100 Main St",
            "Address2": "",
            "City": "Milwaukee",
            "State": "WI",
            "Zip": "53202",
            "ContactPhone": "",
        }
    }
    clinician_entries = (
        (
            "off-1",
            "p1",
            "WI",
            {"ProviderFirstName": "Marcus", "ProviderMiddleName": "J", "ProviderLastName": "Cole", "ProviderSex": "M"},
        ),
    )
    keys_by_office = {"off-1": ("ak-1", "pk-1")}
    directory = SimpleNamespace(db=object(), _schema=lambda: "public")

    ref_index = await npi_res.load_reference_index_from_db(
        directory, offices_by_id, clinician_entries, keys_by_office, _cancel
    )
    assert len(ref_index["cands_by_ak"]["ak-1"]) == 1
    npi_queries = [sql for sql in executed_queries if "n.entity_type_code = 1" in sql]
    assert npi_queries
    assert all("152W" not in sql and "207W" not in sql for sql in npi_queries)


def test_iter_normalized_resources_strict_global_order():
    roster = extract_roster_index(sample_trilogy_entries())
    emitted_resources = list(iter_normalized_resources(roster, {}))
    order_keys = [(res["resourceType"], res["id"]) for res in emitted_resources]
    assert order_keys == sorted(order_keys)
    assert len(order_keys) == len(set(order_keys))
