# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the built-in CMS PUF catalog and JSON file override validation."""

from __future__ import annotations

import json

import pytest

from process import cms_puf_catalog


def test_default_cms_puf_catalog_has_expected_version_and_public_urls(monkeypatch):
    monkeypatch.delenv(cms_puf_catalog.CMS_PUF_CATALOG_FILE_ENV, raising=False)

    catalog_by_section = cms_puf_catalog.load_cms_puf_catalog()
    assert cms_puf_catalog.CMS_PUF_CATALOG_VERSION == "2026-2027-v1"
    assert set(catalog_by_section) == set(cms_puf_catalog.CMS_PUF_CATALOG_SECTIONS)
    assert len(catalog_by_section["mrf"]) == 3
    assert len(catalog_by_section["plan_attributes"]) == 2
    assert len(catalog_by_section["state_plan_attributes"]) == 21
    assert len(catalog_by_section["price_plan"]) == 2
    assert len(catalog_by_section["benefits"]) == 2
    assert len(catalog_by_section["rate_review"]) == 2
    assert len(catalog_by_section["plan_transparency"]) == 2
    assert all(url.startswith("https://") for url in catalog_by_section["mrf"])
    for section in cms_puf_catalog.CMS_PUF_CATALOG_SECTIONS - {"mrf"}:
        assert all(entry["url"].startswith("https://") for entry in catalog_by_section[section])

    # Returned structures are defensive copies and cannot mutate module defaults.
    catalog_by_section["mrf"].clear()
    catalog_by_section["plan_attributes"][0]["url"] = "https://mutated.example/archive.zip"
    fresh_catalog = cms_puf_catalog.load_cms_puf_catalog()
    assert len(fresh_catalog["mrf"]) == 3
    assert fresh_catalog["plan_attributes"][0]["url"].startswith("https://download.cms.gov/")


def test_cms_puf_catalog_file_override_merges_partial_sections(monkeypatch, tmp_path):
    override_path = tmp_path / "catalog.json"
    override_path.write_text(
        json.dumps(
            {
                "mrf": ["https://override.example/mrf-2027.zip"],
                "plan_transparency": [],
                "rate_review": [{"year": 2027, "url": "https://override.example/urr-2027.zip"}],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv(cms_puf_catalog.CMS_PUF_CATALOG_FILE_ENV, str(override_path))

    assert cms_puf_catalog.cms_puf_mrf_urls() == ["https://override.example/mrf-2027.zip"]
    assert cms_puf_catalog.cms_puf_entries("plan_transparency") == []
    assert cms_puf_catalog.cms_puf_entries("rate_review") == [
        {"year": "2027", "url": "https://override.example/urr-2027.zip"}
    ]
    assert len(cms_puf_catalog.cms_puf_entries("state_plan_attributes")) == 21


@pytest.mark.parametrize(
    ("raw_text", "expected_pattern"),
    [
        ("{not valid json", "Invalid JSON"),
        ("[]", "must be a JSON object"),
        ('{"unexpected": []}', "Unknown CMS PUF catalog section"),
        ('{"mrf": []}', "non-empty list"),
        ('{"mrf": ["http://insecure.example/mrf.zip"]}', "non-empty https:// URLs"),
        ('{"mrf": ["https://"]}', "non-empty https:// URLs"),
        ('{"mrf": ["https://bad url.example/mrf.zip"]}', "invalid URL"),
        ('{"plan_attributes": "not-a-list"}', "must be a JSON list"),
        ('{"plan_attributes": ["not-an-object"]}', "must be JSON objects"),
        ('{"plan_attributes": [{"year": "2027", "url": "https://example.com/a.zip", "extra": 1}]}', "unknown entry"),
        ('{"plan_attributes": [{"year": true, "url": "https://example.com/a.zip"}]}', "4-digit year"),
        ('{"plan_attributes": [{"year": "26", "url": "https://example.com/a.zip"}]}', "invalid year"),
        ('{"plan_attributes": [{"year": "2027", "url": "ftp://example.com/a.zip"}]}', "non-empty https:// URLs"),
    ],
)
def test_cms_puf_catalog_file_override_fails_closed(monkeypatch, tmp_path, raw_text, expected_pattern):
    override_path = tmp_path / "bad-catalog.json"
    override_path.write_text(raw_text, encoding="utf-8")
    monkeypatch.setenv(cms_puf_catalog.CMS_PUF_CATALOG_FILE_ENV, str(override_path))

    with pytest.raises(ValueError, match=expected_pattern):
        cms_puf_catalog.load_cms_puf_catalog()


def test_cms_puf_catalog_missing_or_non_utf8_file_fails_closed(monkeypatch, tmp_path):
    monkeypatch.setenv(cms_puf_catalog.CMS_PUF_CATALOG_FILE_ENV, str(tmp_path / "missing.json"))
    with pytest.raises(ValueError, match="Could not read CMS PUF catalog override file"):
        cms_puf_catalog.load_cms_puf_catalog()

    non_utf8_path = tmp_path / "binary.json"
    non_utf8_path.write_bytes(b"\xff\xfe\x00")
    monkeypatch.setenv(cms_puf_catalog.CMS_PUF_CATALOG_FILE_ENV, str(non_utf8_path))
    with pytest.raises(ValueError, match="Could not read CMS PUF catalog override file"):
        cms_puf_catalog.load_cms_puf_catalog()
