# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for Willamette Dental directory HTML/GeoJSON contract parsing."""

from __future__ import annotations

import json

import pytest

from process.willamette_dental_directory_contract import (
    WillametteDentalDirectoryError,
    parse_locations_root,
    parse_office_page,
    parse_provider_page,
    parse_sitemap_urls,
    split_languages,
    split_office_address,
    validated_url,
)


def _make_root_html(features: list[dict]) -> str:
    payload = {"app_offices": {"type": "FeatureCollection", "features": features}}
    return f"<html><body><script>var APPVars = {json.dumps(payload)};</script></body></html>"


def test_validated_url_enforces_https_and_host_allowlist():
    assert validated_url("https://locations.willamettedental.com/office/sample/") == (
        "https://locations.willamettedental.com/office/sample/"
    )
    for bad in (
        "http://locations.willamettedental.com/office/sample/",
        "https://evil.example/office/sample/",
        "https://user:pass@locations.willamettedental.com/office/sample/",
        "https://locations.willamettedental.com/office/sample/#frag",
    ):
        with pytest.raises(WillametteDentalDirectoryError, match="willamette_dental_directory_url_invalid"):
            validated_url(bad)


def test_split_office_address_handles_usa_suffix_and_embedded_city_zip():
    assert split_office_address("100 Main Road #101, Silverdale, WA 98383, USA", "Silverdale", "WA", "98383") == (
        "100 Main Road #101",
        "Silverdale",
        "WA",
        "98383",
    )
    assert split_office_address("200 Ferry Road, Durham, OR 97224", "Portland", "OR", "97224") == (
        "200 Ferry Road",
        "Durham",
        "OR",
        "97224",
    )
    assert split_office_address("300 Riley Road, Suite 12, Bend, OR 97703", "Bend", "OR", "97701") == (
        "300 Riley Road, Suite 12",
        "Bend",
        "OR",
        "97703",
    )


def test_parse_locations_root_extracts_sorted_offices():
    root_html = _make_root_html(
        [
            {
                "type": "Feature",
                "properties": {
                    "id": 201,
                    "name": "Example WA",
                    "address": "100 Cedar Ave, Suite 10, Tacoma, WA 98402",
                    "city": "Tacoma",
                    "state": "WA",
                    "zip": "98402",
                    "phone": "1.855.433.6825",
                    "url": "https://locations.willamettedental.com/office/example-wa/",
                },
                "geometry": {"type": "Point", "coordinates": [-122.4443, 47.2529]},
            },
            {
                "type": "Feature",
                "properties": {
                    "id": 102,
                    "name": "Example ID",
                    "address": "200 Pine St, Boise, ID 83702",
                    "city": "Boise",
                    "state": "ID",
                    "zip": "83702",
                    "phone": "855-433-6825",
                    "url": "https://locations.willamettedental.com/office/example-id/",
                },
                "geometry": {"type": "Point", "coordinates": [-116.2023, 43.6150]},
            },
        ]
    )
    offices = parse_locations_root(root_html)
    assert [office.office_id for office in offices] == ["102", "201"]
    assert offices[0].street == "200 Pine St"
    assert offices[0].phone == "(855) 433-6825"
    assert offices[0].latitude == pytest.approx(43.6150)
    assert offices[0].longitude == pytest.approx(-116.2023)


def test_parse_locations_root_rejects_missing_appvars():
    with pytest.raises(WillametteDentalDirectoryError, match="willamette_dental_directory_appvars_missing"):
        parse_locations_root("<html><body>No data</body></html>")


def test_parse_sitemap_urls_validates_and_sorts():
    xml = """<?xml version="1.0" encoding="UTF-8"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://locations.willamettedental.com/office/b/</loc></url>
      <url><loc>https://locations.willamettedental.com/office/a/</loc></url>
    </urlset>"""
    assert parse_sitemap_urls(xml) == (
        "https://locations.willamettedental.com/office/a/",
        "https://locations.willamettedental.com/office/b/",
    )


def test_parse_office_page_extracts_providers_and_hours():
    office_html = """
    <script type="application/ld+json">
    {
      "@context": "https://schema.org",
      "@type": "LocalBusiness",
      "openingHoursSpecification": [
        {"@type": "OpeningHoursSpecification", "dayOfWeek": "Monday", "opens": "07:00", "closes": "17:30"},
        {"@type": "OpeningHoursSpecification", "dayOfWeek": "Tuesday", "opens": "07:00", "closes": "17:30"}
      ]
    }
    </script>
    <section id="office-providers" class="providers">
      <div class="provider">
        <h3 class="provider__name">
          <a href="https://locations.willamettedental.com/provider/100-cedar-jane-doe/">Jane Q Doe, DDS, MSD</a>
        </h3>
        <div class="provider__job-title"><p>Orthodontist</p></div>
        <div class="provider__ratings" data-id="1000000004"></div>
        <div class="provider__languages"><p>Languages Spoken:</p><span>English, Spanish</span></div>
      </div>
      <div class="provider">
        <h3 class="provider__name">
          <a href="https://locations.willamettedental.com/provider/100-cedar-john-smith/">Dr. John Smith</a>
        </h3>
        <div class="provider__job-title"><p>General Dentist</p></div>
      </div>
    </section>
    """
    cards, hours = parse_office_page(office_html)
    assert len(cards) == 2
    assert cards[0].display_name == "Jane Q Doe, DDS, MSD"
    assert cards[0].specialty == "Orthodontist"
    assert cards[0].npi == "1000000004"
    assert cards[0].languages == ("English", "Spanish")
    assert cards[1].display_name == "Dr. John Smith"
    assert cards[1].npi == ""
    assert [(hour.day_code, hour.opens, hour.closes) for hour in hours] == [
        ("mon", "07:00:00", "17:30:00"),
        ("tue", "07:00:00", "17:30:00"),
    ]


def test_parse_provider_page_extracts_ohp_languages_and_npi():
    open_html = """
    <div data-id="1000000012"></div>
    <h2>Medicaid</h2>
    <ul>
      <li>Accepts Oregon Health Plan</li>
      <li>Open to New Pediatric and Adult Oregon Health Plan Patients</li>
    </ul>
    <h2>Languages Spoken</h2>
    <ul><li>English, Vietnamese</li><li>Spanish</li></ul>
    """
    profile = parse_provider_page("https://locations.willamettedental.com/provider/sample-open/", open_html)
    assert profile.npi == "1000000012"
    assert profile.accepts_ohp is True
    assert profile.ohp_accepting_new_patients is True
    assert profile.languages == ("English", "Spanish", "Vietnamese")

    closed_html = """
    <h2>Medicaid</h2>
    <ul>
      <li>Accepts Oregon Health Plan</li>
      <li>Closed to New Pediatric and Adult Oregon Health Plan Patients</li>
    </ul>
    """
    closed = parse_provider_page("https://locations.willamettedental.com/provider/sample-closed/", closed_html)
    assert closed.accepts_ohp is True
    assert closed.ohp_accepting_new_patients is False
    assert split_languages(["English, French", "english"]) == ("English", "French")
