# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for NYSDOH PNDS streaming normalization using synthetic fixtures only."""

from __future__ import annotations

import csv
import io
import json

import pytest

from process.nysdoh_pnds_directory_contract import (
    ANCILLARY_SERVICE_COLUMNS,
    EMITTED_SELECTORS,
    PROVIDER_LANGUAGE_COLUMNS,
    RETAINED_UNEMITTED_PLANS,
    NysdohPndsDirectoryError,
    PndsEdition,
)
from process.nysdoh_pnds_directory_normalization import PndsAccumulator

SYNTHETIC_EDITION = PndsEdition(
    view_id="test-26q2",
    title="Provider Network Data: 2026 Quarter 2",
    quarter_year="Quarter 2 2026",
    year=2026,
    quarter=2,
    period_start="2026-04-01",
    period_end="2026-06-30",
    blob_id="11111111-2222-3333-4444-555555555555",
    blob_filename="synthetic-q2-2026.zip",
    blob_size=1024,
    rows_updated_at=1789150851,
    view_last_modified=1789152575,
    download_url="https://health.data.ny.gov/api/views/test-26q2/files/11111111-2222-3333-4444-555555555555?filename=synthetic-q2-2026.zip",
)

PROVIDER_HEADERS = [
    "LastName",
    "FirstName",
    "NationalProviderID",
    "SiteName",
    "RoomOrSuite ",
    "StreetAddress",
    "City",
    "State",
    "ZipCode",
    "Latitude",
    "Longitude",
    "AreaCode",
    "PhoneNumber",
    "WheelChairAccessibility",
    "TelehealthIndicator",
    "ProviderType",
    "PrimarySpecialty",
    "SecondarySpecialty",
    "ProviderGender",
    *PROVIDER_LANGUAGE_COLUMNS,
    "CommercialProviderIndicator",
    "MedicaidProviderIndicator",
    "ChildHealthPlusProviderIndicator",
    "HARPIndicator",
    "MedicaidAdvantageIndicator",
    "PartialCAPSIndicator",
    "MAPIndicator",
    "HIVSNPIndicator",
    "BHPPlusIndicator",
    "NonMCOMedicalIndicator1",
    "NonMCODentalIndicator1",
    "NYSOHMedicalNetwork1Indicator",
    "NYSOHMedicalNetwork2Indicator",
    "NYSOHMedicalNetwork3Indicator",
    "NYSOHMedicalNetwork4Indicator",
    "SiteNPI",
    "PlanName",
    "PNDSID",
    "QuarterYear",
]

ANCILLARY_HEADERS = [
    "SiteName",
    "RoomNo",
    "StreetAddres",
    "City",
    "State",
    "Zip",
    "Latitude",
    "Longitude",
    "AreaCode",
    "PhoneNumber",
    "DesignatedService",
    "NPI",
    "LicenseNumber",
    "PFI",
    "CommercialProviderIndicator",
    "MedicaidProviderIndicator",
    "CHPIndicator",
    "HARPIndicator",
    "MedicaidAdvantageIndicator",
    "PartialCAPSIndicator",
    "MAPIndicator",
    "HIVSNPIndicator",
    "NYSOHEPPlusAdultVisionDentalIndicator",
    "CommercialNon-MCOMedicalIndicator1",
    "NYSoHMedicalNetworkIndicator1",
    "NYSoHMedicalNetworkIndicator2",
    "NYSoHMedicalNetworkIndicator3",
    "NYSoHMedicalNetworkIndicator4",
    *ANCILLARY_SERVICE_COLUMNS,
    "PlanName",
    "ProviderNetworkDataSystemID",
    "QuarterYear",
]


def make_provider_csv(row_overrides: list[dict[str, str]]) -> str:
    """Render a synthetic OpenDataProviders CSV matching publisher trailing-space quirks."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(PROVIDER_HEADERS)
    defaults_by_header = {header: "0" if "Indicator" in header else "" for header in PROVIDER_HEADERS}
    defaults_by_header.update(
        {
            "LastName": "Example",
            "FirstName": "Alice",
            "SiteName": "Sample Practice",
            "RoomOrSuite ": "",
            "StreetAddress": "100 Main St",
            "City": "Albany",
            "State": "NY",
            "ZipCode": "12207",
            "Latitude": "42.652580",
            "Longitude": "-73.756232",
            "AreaCode": "518",
            "PhoneNumber": "5550100",
            "WheelChairAccessibility": "1",
            "TelehealthIndicator": "9",
            "ProviderType": "8",
            "PrimarySpecialty": "800",
            "SecondarySpecialty": "999",
            "ProviderGender": "2",
            "Language1": "ENG",
            "Language2": "999",
            "SiteNPI": "9999999999",
            "QuarterYear": "Quarter 2 2026",
        }
    )
    for override in row_overrides:
        entry_by_header = {**defaults_by_header, **override}
        writer.writerow([entry_by_header[header] for header in PROVIDER_HEADERS])
    return buf.getvalue()


def make_ancillary_csv(row_overrides: list[dict[str, str]]) -> str:
    """Render a synthetic OpenDataAncillary CSV with publisher 'StreetAddres' column."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(ANCILLARY_HEADERS)
    defaults_by_header = {header: "0" if "Indicator" in header else "" for header in ANCILLARY_HEADERS}
    for svc_col in ANCILLARY_SERVICE_COLUMNS:
        defaults_by_header[svc_col] = "000"
    defaults_by_header.update(
        {
            "SiteName": "Riverfront Hospital Example",
            "RoomNo": "NA",
            "StreetAddres": "250 River Rd",
            "City": "Albany",
            "State": "NY",
            "Zip": "12207",
            "Latitude": "42.650000",
            "Longitude": "-73.750000",
            "AreaCode": "518",
            "PhoneNumber": "5550200",
            "DesignatedService": "101",
            "LicenseNumber": "LIC-900",
            "PFI": "1234",
            "QuarterYear": "Quarter 2 2026",
        }
    )
    for override in row_overrides:
        entry_by_header = {**defaults_by_header, **override}
        writer.writerow([entry_by_header[header] for header in ANCILLARY_HEADERS])
    return buf.getvalue()


def _load_ndjson(base_dir, outputs_by_family):
    loaded_by_family = {}
    for family, descriptor in outputs_by_family.items():
        lines = (base_dir / descriptor["filename"]).read_text(encoding="utf-8").splitlines()
        loaded_by_family[family] = [json.loads(line) for line in lines]
    return loaded_by_family


def _sample_provider_overrides() -> list[dict[str, str]]:
    pdp = "Met Life/ Metropolitian Life Insurance Company: PDP Plus"
    dhmo = "Met Life/ Metropolitian Life Insurance Company: DHMO"
    hip = "Health Insurance Plan of Greater New York, Inc."
    return [
        {
            "NationalProviderID": "1000000004",
            "PNDSID": "65",
            "PlanName": pdp,
            "NonMCODentalIndicator1": "1",
            "SiteNPI": "2000000002",
            "PrimarySpecialty": "800",
            "Language1": "ENG",
            "Language2": "SPA",
        },
        {
            "NationalProviderID": "1000000004",
            "PNDSID": "0192",
            "PlanName": dhmo,
            "NonMCODentalIndicator1": "1",
            "PrimarySpecialty": "804",
            "TelehealthIndicator": "1",
        },
        {
            "NationalProviderID": "1000000004",
            "StreetAddress": "200 Oak Ave",
            "RoomOrSuite ": "Suite 4B",
            "PNDSID": "0065",
            "PlanName": pdp,
            "NonMCODentalIndicator1": "1",
        },
        {"NationalProviderID": "1000000012", "PNDSID": "0192", "PlanName": pdp, "NonMCODentalIndicator1": "1"},
        {
            "NationalProviderID": "1000000020",
            "PNDSID": "0262",
            "PlanName": "Metropolitan Life Insurance Company",
            "NonMCODentalIndicator1": "0",
        },
        {"NationalProviderID": "1000000038", "PNDSID": "0050", "PlanName": hip},
        {"NationalProviderID": "9999999999", "PNDSID": "0192", "PlanName": dhmo, "NonMCODentalIndicator1": "1"},
        {"NationalProviderID": "1000000005", "PNDSID": "0050", "PlanName": hip, "CommercialProviderIndicator": "1"},
        {"NationalProviderID": "3000000000", "PNDSID": "0050", "PlanName": hip, "CommercialProviderIndicator": "1"},
        {
            "NationalProviderID": "1000000046",
            "SiteName": "Group Dental Center Example",
            "PNDSID": "0065",
            "PlanName": pdp,
            "NonMCODentalIndicator1": "1",
        },
        {
            "NationalProviderID": "1000000053",
            "PNDSID": "0999",
            "PlanName": "Unselected Payer Example",
            "CommercialProviderIndicator": "1",
        },
    ]


def _sample_ancillary_overrides() -> list[dict[str, str]]:
    hip = "Health Insurance Plan of Greater New York, Inc."
    return [
        {
            "NPI": "2000000010",
            "ProviderNetworkDataSystemID": "0050",
            "PlanName": hip,
            "CommercialProviderIndicator": "1",
            "CommercialNon-MCOMedicalIndicator1": "1",
            "Service1": "201",
        },
        {
            "NPI": "9999999999",
            "ProviderNetworkDataSystemID": "0050",
            "PlanName": hip,
            "CommercialProviderIndicator": "1",
        },
    ]


def test_triple_rule_unemitted_0262_npi_validation_and_role_merging(tmp_path):
    """Enforce exact triple matching, 0262 exclusion, NPI filtering, SiteNPI separation, and role deduplication."""
    acc = PndsAccumulator(
        SYNTHETIC_EDITION,
        selectors=EMITTED_SELECTORS,
        retained_plans=RETAINED_UNEMITTED_PLANS,
        organization_npis=frozenset({"1000000046"}),
        track_parity_sets=True,
    )
    acc.ingest_provider_stream(io.StringIO(make_provider_csv(_sample_provider_overrides())))
    acc.ingest_ancillary_stream(io.StringIO(make_ancillary_csv(_sample_ancillary_overrides())))
    outputs_by_family, summary = acc.write_normalized_outputs(tmp_path)
    resources_by_family = _load_ndjson(tmp_path, outputs_by_family)

    assert (summary.provider_rows_read, summary.provider_rows_zero_indicator, summary.provider_rows_invalid_npi) == (
        11,
        1,
        3,
    )
    assert (
        summary.provider_rows_reclassified_org,
        summary.ancillary_rows_read,
        summary.ancillary_rows_invalid_npi,
    ) == (1, 2, 1)
    assert summary.dropped_npi_reasons == {
        "ancillary_placeholder_repeated": 1,
        "provider_luhn_checksum": 1,
        "provider_out_of_range": 1,
        "provider_placeholder_repeated": 1,
    }
    assert summary.retained_unemitted_counts == {
        "metlife-0262-unresolved": {"rows": 1, "valid_npi_rows": 1, "invalid_npi_rows": 0}
    }
    assert [entry["id"] for entry in resources_by_family["Practitioner"]] == ["nysdoh-pnds-npi-1000000004"]
    assert resources_by_family["Practitioner"][0]["gender"] == "female"
    assert [comm["text"] for comm in resources_by_family["Practitioner"][0]["communication"]] == ["ENG", "SPA"]
    _assert_roles_locations_and_orgs(resources_by_family)
    assert summary.plan_parity_counts["0262"]["rows"] == 1


def _assert_roles_locations_and_orgs(resources_by_family: dict) -> None:
    roles = resources_by_family["PractitionerRole"]
    assert len(roles) == 2
    net_refs_per_role = sorted(
        sorted(
            ext["valueReference"]["reference"] for ext in role["extension"] if ext["url"].endswith("/network-reference")
        )
        for role in roles
    )
    assert net_refs_per_role == [
        ["Organization/nysdoh-pnds-net-metlife-dhmo", "Organization/nysdoh-pnds-net-metlife-pdp-plus"],
        ["Organization/nysdoh-pnds-net-metlife-pdp-plus"],
    ]
    assert all(role["period"] == {"start": "2026-04-01", "end": "2026-06-30"} for role in roles)
    site_npis = [
        ident["value"]
        for loc in resources_by_family["Location"]
        for ident in loc.get("identifier", [])
        if ident["system"] == "urn:nysdoh:pnds:site-npi"
    ]
    assert site_npis == ["2000000002"]
    assert {org["id"] for org in resources_by_family["Organization"]} == {
        "nysdoh-pnds-net-metlife-pdp-plus",
        "nysdoh-pnds-net-metlife-dhmo",
        "nysdoh-pnds-net-emblemhealth-hip-commercial-mco",
        "nysdoh-pnds-net-emblemhealth-hip-non-mco-med-1",
        "nysdoh-pnds-org-npi-1000000046",
        "nysdoh-pnds-org-npi-2000000010",
    }
    assert len(resources_by_family["OrganizationAffiliation"]) == 2


def test_mixed_or_mismatched_quarter_fails_closed():
    """Reject any retained row whose QuarterYear disagrees with the frozen view edition."""
    mismatched_csv = make_provider_csv(
        [
            {
                "NationalProviderID": "1000000004",
                "PNDSID": "0065",
                "PlanName": "Met Life/ Metropolitian Life Insurance Company: PDP Plus",
                "NonMCODentalIndicator1": "1",
                "QuarterYear": "Quarter 1 2026",
            }
        ]
    )
    acc = PndsAccumulator(SYNTHETIC_EDITION)
    with pytest.raises(NysdohPndsDirectoryError, match="quarter_mismatch"):
        acc.ingest_provider_stream(io.StringIO(mismatched_csv))


def test_bad_csv_field_count_fails_closed():
    """Reject truncated or ragged CSV lines instead of silently dropping columns."""
    good_csv = make_provider_csv([])
    ragged_csv = good_csv + "only,two,fields\n"
    acc = PndsAccumulator(SYNTHETIC_EDITION)
    with pytest.raises(NysdohPndsDirectoryError, match="field_count_invalid"):
        acc.ingest_provider_stream(io.StringIO(ragged_csv))
