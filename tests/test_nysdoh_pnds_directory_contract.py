# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for NYSDOH PNDS publisher contracts, selectors, and Socrata edition rules."""

from __future__ import annotations

import pytest

from process.nysdoh_pnds_directory_contract import (
    EMITTED_SELECTORS,
    RETAINED_UNEMITTED_PLANS,
    NysdohPndsDirectoryError,
    PndsEdition,
    PndsNetworkSelector,
    PndsRetainedPlan,
    format_phone,
    normalize_address_key,
    normalize_etag,
    normalize_pndsid,
    parse_csv_quarter_year,
    parse_view_metadata,
    parse_view_title_quarter,
    quarter_date_bounds,
    resolve_ancillary_street_column,
    select_latest_catalog_view,
    select_zip_members,
    validate_selector_table,
    validated_url,
)


def test_default_selector_table_invariants():
    """Verify full-triple uniqueness, FHIR ID bounds, and separation of retained-unemitted plans."""
    validate_selector_table(EMITTED_SELECTORS, RETAINED_UNEMITTED_PLANS)
    assert len(EMITTED_SELECTORS) == 32
    assert {plan.pndsid for plan in RETAINED_UNEMITTED_PLANS} == {"0262"}
    payer_groups = {selector.payer_group for selector in EMITTED_SELECTORS}
    assert payer_groups == {
        "emblemhealth",
        "healthfirst-ny",
        "metroplus-ny",
        "metlife-dental",
        "wellfleet-magnacare",
    }
    metlife_by_key = {sel.key: sel for sel in EMITTED_SELECTORS if sel.payer_group == "metlife-dental"}
    assert metlife_by_key["metlife-pdp-plus"].pndsid == "0065"
    assert metlife_by_key["metlife-pdp-plus"].plan_name == "Met Life/ Metropolitian Life Insurance Company: PDP Plus"
    assert metlife_by_key["metlife-dhmo"].pndsid == "0192"
    assert metlife_by_key["metlife-dhmo"].plan_name == "Met Life/ Metropolitian Life Insurance Company: DHMO"
    assert all(len(sel.org_id) <= 64 for sel in EMITTED_SELECTORS)


def test_validate_selector_table_rejects_overlap_and_duplicates():
    """Reject duplicate triples and overlap between emitted selectors and retained plans."""
    sample = PndsNetworkSelector(
        key="example-a",
        org_id="nysdoh-pnds-net-example-a",
        payer_group="example",
        display_name="Example A",
        pndsid="0099",
        plan_name="Example Plan",
        provider_indicator="CommercialProviderIndicator",
    )
    duplicate_triple = PndsNetworkSelector(
        key="example-b",
        org_id="nysdoh-pnds-net-example-b",
        payer_group="example",
        display_name="Example B",
        pndsid="0099",
        plan_name="Example Plan",
        provider_indicator="CommercialProviderIndicator",
    )
    with pytest.raises(NysdohPndsDirectoryError, match="duplicate_triple"):
        validate_selector_table((sample, duplicate_triple), ())

    overlapping_retained = PndsRetainedPlan(
        key="example-retained",
        pndsid="0099",
        plan_name="Example Plan",
        reason="unmapped",
    )
    with pytest.raises(NysdohPndsDirectoryError, match="retained_overlap"):
        validate_selector_table((sample,), (overlapping_retained,))


def test_url_allowlist_rejects_non_https_and_foreign_hosts():
    """Allow only clean HTTPS URLs on api.us.socrata.com and health.data.ny.gov."""
    assert validated_url("https://health.data.ny.gov/api/views/abcd-1234.json").startswith("https://")
    assert validated_url("https://api.us.socrata.com/api/catalog/v1?q=test").startswith("https://")
    for bad_url in (
        "http://health.data.ny.gov/api/views/abcd-1234.json",
        "https://example.org/file.zip",
        "https://user:pass@health.data.ny.gov/file.zip",
        "https://health.data.ny.gov/api/../secret",
        "https://health.data.ny.gov/file.zip#frag",
        "https://health.data.ny.gov:8443/file.zip",
    ):
        with pytest.raises(NysdohPndsDirectoryError):
            validated_url(bad_url)


def _catalog_entry(view_id: str, name: str, asset_type: str, updated_at: str, domain: str) -> dict[str, object]:
    return {
        "resource": {"id": view_id, "name": name, "type": asset_type, "updatedAt": updated_at},
        "metadata": {"domain": domain},
    }


def test_catalog_selection_and_view_metadata_ignore_stale_description():
    """Pick the newest unambiguous quarter and ignore stale prose inside Socrata description."""
    catalog_map = {
        "results": [
            _catalog_entry(
                "aaaa-1111",
                "Provider Network Data: 2026 Quarter 1",
                "file",
                "2026-09-11T18:48:35.000Z",
                "health.data.ny.gov",
            ),
            _catalog_entry(
                "bbbb-2222",
                "Provider Network Data: 2026 Quarter 3",
                "file",
                "2026-12-01T12:00:00.000Z",
                "health.data.ny.gov",
            ),
            _catalog_entry(
                "cccc-3333",
                "Provider Network Data: 2027 Quarter 1",
                "dataset",
                "2027-01-01T00:00:00.000Z",
                "health.data.ny.gov",
            ),
            _catalog_entry(
                "dddd-4444",
                "Provider Network Data: 2027 Quarter 2",
                "file",
                "2027-02-01T00:00:00.000Z",
                "other.example.gov",
            ),
        ]
    }
    selected = select_latest_catalog_view(catalog_map)
    assert selected["view_id"] == "bbbb-2222"
    assert selected["quarter_year"] == "Quarter 3 2026"

    metadata_map = {
        "id": "bbbb-2222",
        "name": "Provider Network Data: 2026 Quarter 3",
        "assetType": "file",
        "viewType": "blobby",
        "description": "Participating providers from April through June 2024 (stale description).",
        "blobId": "11111111-2222-3333-4444-555555555555",
        "blobFilename": "NYSDOH_PNDS_OpenData_Q3-2026.zip",
        "blobFileSize": 123456,
        "rowsUpdatedAt": 1796126400,
        "viewLastModified": 1796126500,
    }
    edition = parse_view_metadata(metadata_map, expected_view_id="bbbb-2222")
    assert edition.quarter_year == "Quarter 3 2026"
    assert (edition.period_start, edition.period_end) == ("2026-07-01", "2026-09-30")
    assert PndsEdition.from_dict(edition.to_dict()) == edition


def test_catalog_selection_rejects_ambiguous_same_quarter():
    """Fail closed when two distinct file views claim the exact same latest quarter."""
    ambiguous_map = {
        "results": [
            {"resource": {"id": "aaaa-1111", "name": "Provider Network Data: 2026 Quarter 2", "type": "file"}},
            {"resource": {"id": "bbbb-2222", "name": "Provider Network Data: 2026 Quarter 2", "type": "file"}},
        ]
    }
    with pytest.raises(NysdohPndsDirectoryError, match="ambiguous_latest_view"):
        select_latest_catalog_view(ambiguous_map)


def test_quarters_etag_members_and_formatting_helpers():
    """Verify quarter parsing, weak gzip ETag stripping, ZIP member checks, and field formatters."""
    assert parse_view_title_quarter("Provider Network Data: 2026 Quarter 2") == (2026, 2, "Quarter 2 2026")
    assert parse_csv_quarter_year("Quarter 2 2026") == (2026, 2, "Quarter 2 2026")
    assert quarter_date_bounds(2026, 1) == ("2026-01-01", "2026-03-31")
    assert quarter_date_bounds(2024, 1) == ("2024-01-01", "2024-03-31")
    assert quarter_date_bounds(2026, 4) == ("2026-10-01", "2026-12-31")
    assert normalize_pndsid("65") == "0065"
    assert normalize_pndsid(" 0192 ") == "0192"
    assert normalize_etag('W/"368250e8-4c2b-43b7-b93b-a2a5d1f414a5--gzip"') == "368250e8-4c2b-43b7-b93b-a2a5d1f414a5"
    assert normalize_etag('"368250e8-4c2b-43b7-b93b-a2a5d1f414a5"') == "368250e8-4c2b-43b7-b93b-a2a5d1f414a5"
    assert select_zip_members(["OpenDataAncillary-q2-2026.csv", "OpenDataProviders-q2-2026.csv"]) == (
        "OpenDataProviders-q2-2026.csv",
        "OpenDataAncillary-q2-2026.csv",
    )
    assert select_zip_members(["OpenDataProviders-q2-2026.csv"]) == ("OpenDataProviders-q2-2026.csv", None)
    with pytest.raises(NysdohPndsDirectoryError, match="member_unsafe"):
        select_zip_members(["../OpenDataProviders-q2-2026.csv"])
    with pytest.raises(NysdohPndsDirectoryError, match="provider_member_missing"):
        select_zip_members(["OpenDataAncillary-q2-2026.csv"])
    assert resolve_ancillary_street_column(["StreetAddres", "City"]) == "StreetAddres"
    assert resolve_ancillary_street_column(["StreetAddress", "City"]) == "StreetAddress"
    assert normalize_address_key("NA", " 100  Main St ", "Albany", "ny", "12207-1234") == (
        "",
        "100 MAIN ST",
        "ALBANY",
        "NY",
        "12207",
    )
    assert format_phone("518", "555-0142") == "(518) 555-0142"
    assert format_phone("999", "9999999") == ""


def test_validated_url_archive_redirect_allowlist():
    """Permit Socrata presigned blob-storage redirects only for archive /files/ paths."""
    blob_url = (
        "https://sa-core-blob-storage-us-east-1-fedramp-prod.s3-fips.us-east-1.amazonaws.com"
        "/files/_00000000-0000-0000-0000-000000000001/blob?X-Amz-Algorithm=AWS4-HMAC-SHA256"
    )
    with pytest.raises(NysdohPndsDirectoryError, match="url_host_forbidden"):
        validated_url(blob_url)
    assert validated_url(blob_url, allow_archive_redirect=True) == blob_url
    bad_path = "https://sa-core-blob-storage-us-east-1-fedramp-prod.s3-fips.us-east-1.amazonaws.com/other/blob"
    with pytest.raises(NysdohPndsDirectoryError, match="url_path_invalid"):
        validated_url(bad_path, allow_archive_redirect=True)
    other_bucket = "https://other-bucket.s3-fips.us-east-1.amazonaws.com/files/blob"
    with pytest.raises(NysdohPndsDirectoryError, match="url_host_forbidden"):
        validated_url(other_bucket, allow_archive_redirect=True)
