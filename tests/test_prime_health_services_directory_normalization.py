# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for SQLite multi-network deduplication and Plan-Net M5 normalization in Prime Health."""

from __future__ import annotations

import gzip
import hashlib
import importlib
import json
import os
import sqlite3
from datetime import date
from pathlib import Path

import pytest

from process import prime_health_services_directory_normalization as phs_norm
from process.prime_health_services_directory_contract import (
    NETWORK_SPECS,
    PAYER_ORG_ID,
    RESOURCE_TYPES,
    SOURCE_ID,
    TRANSPORT,
    URN,
    PrimeHealthProviderEntry,
    PrimeHealthSearchCircle,
    PrimeHealthZipPoint,
)
from process.prime_health_services_directory_normalization import write_normalized_families_from_db
from process.prime_health_services_directory_store import PrimeHealthCaptureDB

directory = importlib.import_module("process.provider_directory_fhir")

_SAMPLE_PHYSICIAN = PrimeHealthProviderEntry(
    location_id=43205958,
    provider_type="Physician",
    facility_name="KENTOF, GIL P, DC",
    groups=("DR GIL CENTER",),
    tax_ids=("621500483",),
    npis=("1114054905",),
    address1="222 WATSON GLN",
    address2="STE 100",
    city="FRANKLIN",
    state="TN",
    postal_code="37064",
    county="Williamson",
    phone="(615) 794-0800",
    fax="(615) 794-0801",
    latitude=35.9250637,
    longitude=-86.8688899,
    taxonomy_type="Physicians",
    type_classification="Medical Practitioners",
    specialization="Chiropractor",
    is_preferred=False,
)
_SAMPLE_PHYSICIAN_ALT_SPEC = PrimeHealthProviderEntry(
    location_id=43205958,
    provider_type="Physician",
    facility_name="KENTOF, GIL P, DC",
    groups=("DR GIL CENTER",),
    tax_ids=("621500483",),
    npis=("1114054905",),
    address1="222 WATSON GLN",
    address2="STE 100",
    city="FRANKLIN",
    state="TN",
    postal_code="37064",
    county="Williamson",
    phone="(615) 794-0800",
    fax="(615) 794-0801",
    latitude=35.9250637,
    longitude=-86.8688899,
    taxonomy_type="Physicians",
    type_classification="Medical Practitioners",
    specialization="Physical Therapy",
    is_preferred=False,
)
_SAMPLE_HOSPITAL = PrimeHealthProviderEntry(
    location_id=26079427,
    provider_type="Hospital",
    facility_name="Straub Medical Center",
    groups=("Straub Clinic & Hospital",),
    tax_ids=("912151670",),
    npis=("1457306508", "1720031701"),
    address1="888 S KING ST",
    address2="",
    city="HONOLULU",
    state="HI",
    postal_code="96813",
    county="Honolulu",
    phone="(808) 522-4000",
    fax="",
    latitude=21.3025625,
    longitude=-157.8502118,
    taxonomy_type="Ambulatory Facilities",
    type_classification="Ambulatory Surgery Center",
    specialization="",
    is_preferred=True,
)
_SAMPLE_TX_PHYSICIAN = PrimeHealthProviderEntry(
    location_id=50123456,
    provider_type="Physician",
    facility_name="ALVAREZ, MARIA E",
    groups=("AUSTIN FAMILY CLINIC",),
    tax_ids=("741109643",),
    npis=("1801950670",),
    address1="1500 RED RIVER ST",
    address2="",
    city="AUSTIN",
    state="TX",
    postal_code="78701",
    county="Travis",
    phone="(512) 324-7000",
    fax="",
    latitude=30.2762967,
    longitude=-97.734125,
    taxonomy_type="Physicians",
    type_classification="Medical Practitioners",
    specialization="Family Medicine",
    is_preferred=False,
)


def _seed_multi_network_db(connection: sqlite3.Connection) -> PrimeHealthCaptureDB:
    capture_db = PrimeHealthCaptureDB(connection, '{"v":1}', is_fresh=True)
    tn_point = PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689)
    tx_point = PrimeHealthZipPoint("78701", "Austin", "TX", 30.2711, -97.7437)
    circles = [
        PrimeHealthSearchCircle(
            circle_id=f"{spec.slug}|r100|{tx_point.zip_code if spec.slug == 'T' else tn_point.zip_code}",
            network_slug=spec.slug,
            center=tx_point if spec.slug == "T" else tn_point,
            radius_miles=100,
            cover_radius_miles=90.0,
            member_zips=(tx_point.zip_code,) if spec.slug == "T" else (tn_point.zip_code,),
        )
        for spec in NETWORK_SPECS
    ]
    capture_db.init_circles_if_empty(circles)
    entries_by_slug = {
        "B": (_SAMPLE_PHYSICIAN, _SAMPLE_PHYSICIAN_ALT_SPEC, _SAMPLE_HOSPITAL, _SAMPLE_TX_PHYSICIAN),
        "L": (_SAMPLE_PHYSICIAN,),
        "W": (_SAMPLE_PHYSICIAN, _SAMPLE_HOSPITAL),
        "C": (_SAMPLE_PHYSICIAN,),
        "T": (_SAMPLE_TX_PHYSICIAN,),
        "PON": (_SAMPLE_PHYSICIAN, _SAMPLE_HOSPITAL),
    }
    for circle in circles:
        capture_db.record_circle_completed(
            circle.circle_id,
            circle.network_slug,
            entries_by_slug[circle.network_slug],
            response_sha256=hashlib.sha256(circle.circle_id.encode("utf-8")).hexdigest(),
        )
    return capture_db


def _read_verified_families(normalized_dir: Path, outputs_by_family: dict[str, dict[str, object]]) -> dict[str, list]:
    resources_by_family: dict[str, list] = {}
    for family in RESOURCE_TYPES:
        meta_by_field = outputs_by_family[family]
        gz_path = normalized_dir / str(meta_by_field["filename"])
        digest = hashlib.sha256()
        family_entries: list[dict[str, object]] = []
        previous_id: str | None = None
        with gzip.open(gz_path, "rb") as stream_handle:
            for line_bytes in stream_handle:
                digest.update(line_bytes)
                parsed = json.loads(line_bytes.decode("utf-8"))
                assert previous_id is None or previous_id < parsed["id"]
                previous_id = parsed["id"]
                family_entries.append(parsed)
        assert len(family_entries) == meta_by_field["count"]
        assert digest.hexdigest() == meta_by_field["sha256"]
        resources_by_family[family] = family_entries
    return resources_by_family


def test_sqlite_store_deduplicates_locations_and_emits_orgs_and_locations(tmp_path):
    """Verify locationId deduplication, six-network organizations, TIN/NPI boundaries, and Location position."""
    conn = sqlite3.connect(":memory:")
    capture_db = _seed_multi_network_db(conn)
    coverage_by_field = capture_db.coverage_summary()
    assert coverage_by_field["is_complete"] is True
    assert coverage_by_field["distinct_locations"] == 3
    assert coverage_by_field["locations_by_network"]["B"] == 3
    assert coverage_by_field["locations_by_network"]["T"] == 1
    assert coverage_by_field["locations_by_network"]["PON"] == 2

    normalized_dir = tmp_path / "normalized"
    summary = write_normalized_families_from_db(normalized_dir, capture_db)
    assert summary.providers_seen == 3
    assert summary.physician_rows == 2
    assert summary.facility_rows == 1
    assert summary.practitioners_with_npi == 2
    assert summary.facilities_with_npi == 1

    remaining_tables = {
        found[0] for found in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    assert all(not name.startswith("_phs_stage_") for name in remaining_tables)

    resources_by_family = _read_verified_families(normalized_dir, summary.outputs_by_family)
    org_by_id = {org["id"]: org for org in resources_by_family["Organization"]}
    assert len(org_by_id) == 10
    assert PAYER_ORG_ID in org_by_id
    for spec in NETWORK_SPECS:
        assert org_by_id[spec.network_org_id]["partOf"] == {"reference": f"Organization/{PAYER_ORG_ID}"}

    hospital_org = next(org for org in org_by_id.values() if org.get("name") == "Straub Medical Center")
    hospital_npis = [
        ident["value"] for ident in hospital_org["identifier"] if ident["system"] == "http://hl7.org/fhir/sid/us-npi"
    ]
    assert hospital_npis == ["1457306508", "1720031701"]

    dr_gil_org = next(org for org in org_by_id.values() if org.get("name") == "DR GIL CENTER")
    assert all(ident["system"] != "http://hl7.org/fhir/sid/us-npi" for ident in dr_gil_org["identifier"])
    assert any(ident["value"] == "621500483" for ident in dr_gil_org["identifier"])

    assert len(resources_by_family["Location"]) == 3
    for loc_map in resources_by_family["Location"]:
        assert isinstance(loc_map["position"]["latitude"], float)
        assert isinstance(loc_map["position"]["longitude"], float)


def test_multi_network_affiliations_roles_specialties_and_fhir_parser(monkeypatch, tmp_path):
    """Verify multi-network affiliations, multi-specialty PractitionerRoles, and canonical FHIR parsing."""
    monkeypatch.setattr(directory, "FHIR_FETCH_MODES", frozenset(directory.FHIR_FETCH_MODES) | {TRANSPORT})
    capture_db = _seed_multi_network_db(sqlite3.connect(":memory:"))
    summary = write_normalized_families_from_db(tmp_path / "normalized", capture_db)
    resources_by_family = _read_verified_families(tmp_path / "normalized", summary.outputs_by_family)

    hospital_org = next(
        org for org in resources_by_family["Organization"] if org.get("name") == "Straub Medical Center"
    )
    hospital_aff = next(
        aff
        for aff in resources_by_family["OrganizationAffiliation"]
        if aff["participatingOrganization"]["reference"] == f"Organization/{hospital_org['id']}"
    )
    assert [net["reference"] for net in hospital_aff["network"]] == [
        "Organization/prime-health-group-health-ppo",
        "Organization/prime-health-pon",
        "Organization/prime-health-workers-comp-ppo",
    ]
    kentof_role = next(
        role
        for role in resources_by_family["PractitionerRole"]
        if role["practitioner"]["reference"] == "Practitioner/phs-npi-1114054905"
    )
    kentof_networks = [
        ext["valueReference"]["reference"]
        for ext in kentof_role["extension"]
        if ext["url"].endswith("network-reference")
    ]
    assert kentof_networks == [
        "Organization/prime-health-auto-ppo",
        "Organization/prime-health-group-health-l-ppo",
        "Organization/prime-health-group-health-ppo",
        "Organization/prime-health-pon",
        "Organization/prime-health-workers-comp-ppo",
    ]
    specialty_codes = {
        (coding["system"], coding["code"]) for concept in kentof_role["specialty"] for coding in concept["coding"]
    }
    assert {
        ("http://nucc.org/provider-taxonomy", "111N00000X"),
        ("http://nucc.org/provider-taxonomy", "225100000X"),
        ("urn:prime-health-services:specialty", "Chiropractor"),
        ("urn:prime-health-services:specialty", "Physical Therapy"),
    }.issubset(specialty_codes)

    acquisition = directory.FHIRAcquisitionContext(fetch_mode=TRANSPORT, semantic_projection_as_of=date(2026, 12, 8))
    for family in RESOURCE_TYPES:
        for resource_map in resources_by_family[family]:
            model, parsed_entity = directory.parse_fhir_resource(
                SOURCE_ID,
                resource_map,
                resource_url=f"urn:{URN}:normalized:{family}:{resource_map['id']}",
                acquisition=acquisition,
                run_id="run-phs-norm-test",
            )
            assert model is not None and parsed_entity is not None


def _make_entry(
    location_id: int,
    *,
    provider_type: str = "Hospital",
    facility_name: str = "Metro Surgery Center",
    groups: tuple[str, ...] = ("Metro Health",),
    npis: tuple[str, ...] = ("1720031701",),
    address1: str = "100 MAIN ST",
    latitude: float | None = 35.92,
    longitude: float | None = -86.86,
) -> PrimeHealthProviderEntry:
    return PrimeHealthProviderEntry(
        location_id=location_id,
        provider_type=provider_type,
        facility_name=facility_name,
        groups=groups,
        tax_ids=("912151670",),
        npis=npis,
        address1=address1,
        address2="",
        city="FRANKLIN",
        state="TN",
        postal_code="37067",
        county="Williamson",
        phone="(615) 555-0100",
        fax="",
        latitude=latitude,
        longitude=longitude,
        taxonomy_type="Ambulatory Facilities",
        type_classification="Ambulatory Surgery Center",
        specialization="Urgent Care",
        is_preferred=False,
    )


def test_store_valid_npi_union_atomic_coords_and_pending_limit():
    """Verify valid NPI union, atomic lat/lon pairing, and bounded pending_circles/has_pending_circles."""
    conn = sqlite3.connect(":memory:")
    capture_db = PrimeHealthCaptureDB(conn, "plan-v1", is_fresh=True)
    center = PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689)
    circles = [
        PrimeHealthSearchCircle(f"{slug}|r100|37067", slug, center, 100, 90.0, ("37067",)) for slug in ("B", "L", "W")
    ]
    capture_db.init_circles_if_empty(circles)

    assert capture_db.has_pending_circles() is True
    assert len(capture_db.pending_circles(limit=2)) == 2
    assert capture_db.pending_circles(limit=0) == []

    capture_db.record_circle_completed(
        "B|r100|37067",
        "B",
        (
            _make_entry(7001, npis=("1234567890",)),
            _make_entry(7002, latitude=35.9, longitude=None),
            _make_entry(7003, latitude=35.9, longitude=None),
            _make_entry(7004, latitude=0.0, longitude=0.0),
        ),
        response_sha256=hashlib.sha256(b"b").hexdigest(),
    )
    capture_db.record_circle_completed(
        "L|r100|37067",
        "L",
        (
            _make_entry(7001, npis=("1114054905", "1114054905")),
            _make_entry(7002, latitude=None, longitude=-86.8),
            _make_entry(7003, latitude=36.1, longitude=-86.7),
            _make_entry(7004, latitude=30.2, longitude=-97.7),
        ),
        response_sha256=hashlib.sha256(b"l").hexdigest(),
    )
    capture_db.record_circle_completed(
        "W|r100|37067",
        "W",
        (_make_entry(7001, npis=("1720031701", "1114054905", "1234567890")),),
        response_sha256=hashlib.sha256(b"w").hexdigest(),
    )

    assert capture_db.has_pending_circles() is False
    assert capture_db.pending_circles(limit=2) == []

    providers_by_loc = {
        provider_map["location_id"]: provider_map for provider_map, _slugs in capture_db.iter_provider_records()
    }
    assert providers_by_loc[7001]["npis"] == ("1114054905", "1720031701")
    assert (providers_by_loc[7002]["latitude"], providers_by_loc[7002]["longitude"]) == (None, None)
    assert (providers_by_loc[7003]["latitude"], providers_by_loc[7003]["longitude"]) == (36.1, -86.7)
    assert (providers_by_loc[7004]["latitude"], providers_by_loc[7004]["longitude"]) == (30.2, -97.7)


def test_per_office_organization_affiliation_avoids_cross_multiplication(tmp_path):
    """Keep facility Organizations deduplicated while emitting per-office OrganizationAffiliations."""
    conn = sqlite3.connect(":memory:")
    capture_db = PrimeHealthCaptureDB(conn, "plan-v2", is_fresh=True)
    center = PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689)
    circles = [
        PrimeHealthSearchCircle("B|r100|37067", "B", center, 100, 90.0, ("37067",)),
        PrimeHealthSearchCircle("W|r100|37067", "W", center, 100, 90.0, ("37067",)),
    ]
    capture_db.init_circles_if_empty(circles)

    office_a = _make_entry(8001, address1="100 MAIN ST")
    office_b = _make_entry(8002, address1="200 OAK AVE")
    office_c = _make_entry(8003, address1="300 ELM BLVD")
    capture_db.record_circle_completed(
        "B|r100|37067", "B", (office_a, office_c), response_sha256=hashlib.sha256(b"office-b").hexdigest()
    )
    capture_db.record_circle_completed(
        "W|r100|37067", "W", (office_b, office_c), response_sha256=hashlib.sha256(b"office-w").hexdigest()
    )

    normalized_dir = tmp_path / "normalized"
    summary = write_normalized_families_from_db(normalized_dir, capture_db)
    resources_by_family = _read_verified_families(normalized_dir, summary.outputs_by_family)
    facility_orgs = [org for org in resources_by_family["Organization"] if org.get("name") == "Metro Surgery Center"]
    assert len(facility_orgs) == 1
    facility_org_id = facility_orgs[0]["id"]

    loc_addr_by_ref = {f"Location/{loc['id']}": loc["address"]["line"][0] for loc in resources_by_family["Location"]}
    facility_affs = [
        aff
        for aff in resources_by_family["OrganizationAffiliation"]
        if aff["participatingOrganization"]["reference"] == f"Organization/{facility_org_id}"
    ]
    assert len(facility_affs) == 3
    networks_by_address = {
        loc_addr_by_ref[aff["location"][0]["reference"]]: [net["reference"] for net in aff["network"]]
        for aff in facility_affs
    }
    assert networks_by_address == {
        "100 MAIN ST": ["Organization/prime-health-group-health-ppo"],
        "200 OAK AVE": ["Organization/prime-health-workers-comp-ppo"],
        "300 ELM BLVD": [
            "Organization/prime-health-group-health-ppo",
            "Organization/prime-health-workers-comp-ppo",
        ],
    }


def test_nameless_physician_row_never_attaches_npi_to_facility(tmp_path):
    """Classify Physician rows by providerType so missing facilityName never leaks NPI onto a facility Org."""
    conn = sqlite3.connect(":memory:")
    capture_db = PrimeHealthCaptureDB(conn, "plan-v3", is_fresh=True)
    center = PrimeHealthZipPoint("37067", "Franklin", "TN", 35.9251, -86.8689)
    capture_db.init_circles_if_empty([PrimeHealthSearchCircle("B|r100|37067", "B", center, 100, 90.0, ("37067",))])
    nameless_physician = _make_entry(
        8004,
        provider_type="Physician",
        facility_name="",
        groups=("ORPHAN PRACTICE",),
        npis=("1114054905",),
        address1="400 CLINIC WAY",
    )
    capture_db.record_circle_completed(
        "B|r100|37067", "B", (nameless_physician,), response_sha256=hashlib.sha256(b"orphan").hexdigest()
    )

    normalized_dir = tmp_path / "normalized"
    summary = write_normalized_families_from_db(normalized_dir, capture_db)
    assert summary.physician_rows == 1
    assert summary.facility_rows == 0
    resources_by_family = _read_verified_families(normalized_dir, summary.outputs_by_family)
    orphan_orgs = [org for org in resources_by_family["Organization"] if org.get("name") == "ORPHAN PRACTICE"]
    assert len(orphan_orgs) == 1
    assert orphan_orgs[0]["type"][0]["coding"][0]["code"] == "prvgrp"
    assert all(ident["system"] != "http://hl7.org/fhir/sid/us-npi" for ident in orphan_orgs[0].get("identifier", ()))
    assert resources_by_family["Practitioner"] == []


def test_write_normalized_families_cleans_up_temp_files_on_replace_failure(monkeypatch, tmp_path):
    """Ensure leftover temp files are cleaned up when os.replace fails mid-commit."""
    capture_db = _seed_multi_network_db(sqlite3.connect(":memory:"))
    normalized_dir = tmp_path / "normalized"
    real_replace = os.replace
    replace_attempts: list[int] = []

    def _fail_second_replace(src, dst):
        replace_attempts.append(1)
        if len(replace_attempts) == 2:
            raise OSError("simulated_replace_failure")
        return real_replace(src, dst)

    monkeypatch.setattr(phs_norm.os, "replace", _fail_second_replace)
    with pytest.raises(OSError, match="simulated_replace_failure"):
        write_normalized_families_from_db(normalized_dir, capture_db)

    leftover_temps = [path for path in normalized_dir.iterdir() if path.name.startswith(".")]
    assert leftover_temps == []
