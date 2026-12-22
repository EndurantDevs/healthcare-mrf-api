# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and pipeline tests for the Kansas KSBHA physician profile importer."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from datetime import datetime
from typing import Any

import click
import pytest

import process
from api import control_imports, control_workers
from api.provider_profile import compose_provider_profile
from api.provider_profile_states import (
    KANSAS_SOURCE_KEY,
    STATE_SOURCE_KEYS,
    _state_projection,
    merge_state_profile_projection,
)
from process import control_lifecycle
from process import kansas_profile as ks_profile
from process import source_profile_result_archive as archive
from process.http_profile_acquisition import _TransientHttpProfileError, build_response_envelope
from process.kansas_profile_parser import parse_ks_profile_html, parse_ks_search_results
from process.kansas_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    KANSAS_ACQUISITION_CONFIG,
    PORTAL_URL,
    SCHEMA_VERSION,
    _ks_query_variants,
    bind_kansas_provider,
    make_ks_profile_fetcher,
    normalize_ks_physician_license,
)
from process.kansas_profile_store import CATEGORIES

SYNTHETIC_NPI = 1000000004
SYNTHETIC_SNAPSHOT_SHA = "f" * 64
SYNTHETIC_RESULTS_URL = "https://www.kansas.gov/ssrv-ksbhada/results.html;jsessionid=SYNTH123"
SYNTHETIC_NOT_FOUND_HTML = (
    "<!DOCTYPE html><html><body><div id='agency-content'>"
    "<h1>KSBHA Licensee &amp; Registrant Profile Search</h1>"
    "<h2 class='alt'>Search Results</h2><p>No Licensees found</p>"
    "</div></body></html>"
)


class _ChunkedContent:
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = list(chunks)

    async def iter_chunked(self, _chunk_size: int) -> AsyncIterator[bytes]:
        for piece in self._chunks:
            yield piece


class _FakeHttpResponse:
    def __init__(
        self,
        status: int,
        url: str,
        body: bytes,
        *,
        content_type: str = "text/html; charset=utf-8",
        retry_after: str | None = None,
    ) -> None:
        self.status = status
        self.url = url
        self.headers = {"Content-Type": content_type}
        if retry_after is not None:
            self.headers["Retry-After"] = retry_after
        self.content = _ChunkedContent([body])

    async def __aenter__(self) -> _FakeHttpResponse:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None


class _FakeKsSession:
    def __init__(
        self,
        post_responses: list[_FakeHttpResponse],
        get_responses: list[_FakeHttpResponse],
    ) -> None:
        self._post_responses = list(post_responses)
        self._get_responses = list(get_responses)
        self.posted_forms: list[dict[str, str]] = []
        self.get_urls: list[str] = []

    def post(self, _url: str, *, data: dict[str, str]) -> _FakeHttpResponse:
        self.posted_forms.append(dict(data))
        return self._post_responses.pop(0)

    def get(self, url: str) -> _FakeHttpResponse:
        self.get_urls.append(url)
        return self._get_responses.pop(0)


_DEFAULT_KS_FIELDS_BY_NAME: dict[str, str] = {
    "profile_name": "Alex V. Example Jr.",
    "license_number": "04-99901",
    "profession": "Medical Doctor (MD)",
    "license_type": "Active",
    "license_status": "Current",
    "cancellation_date": "",
    "address_html": "200 Synthetic St<br>Wichita, KS 67202",
    "other_licenses_html": "<p>None Reported</p>",
    "ksbha_actions_html": "<p>None Reported</p>",
    "facility_actions_html": "<p>None Reported</p>",
    "other_actions_html": "<p>None Reported</p>",
}


def _synthetic_ks_detail_html(**overrides_by_name: str) -> str:
    fields_by_name = {**_DEFAULT_KS_FIELDS_BY_NAME, **overrides_by_name}
    return (
        "<!DOCTYPE html><html><body><div id='agency-content' class='box'>"
        "<div class='infobox append-bottom'>"
        f"<h3>Profile for {fields_by_name['profile_name']}</h3>"
        "<div class='column span-6 colborder'>"
        "<h4>Personal Information</h4>"
        f"<p><strong>Profession:</strong> {fields_by_name['profession']}</p>"
        f"<p><strong>Address:</strong><br>{fields_by_name['address_html']}</p>"
        "<p><strong>Phone:</strong> (316) 555-0100<br><strong>Fax:</strong> </p>"
        "<p><strong>Year of Birth:</strong> 1975</p>"
        "<ul><li><strong>School Name:</strong> Synthetic University School of Medicine</li>"
        "<li><strong>Degree Date:</strong> 05/20/2008</li></ul></div>"
        "<div class='column span-8 colborder'><h4>License Information</h4><ul>"
        f"<li><strong>License Number:</strong> {fields_by_name['license_number']}</li>"
        f"<li><strong>License Type:</strong> {fields_by_name['license_type']}</li>"
        f"<li><strong>License Status:</strong> {fields_by_name['license_status']}</li>"
        f"<li><strong>License Cancellation Date:</strong> {fields_by_name['cancellation_date']}</li>"
        "<li><strong>Original License Date:</strong> 07/01/2011</li>"
        "<li><strong>Last Renewal Date:</strong> 06/15/2026</li>"
        "<li><strong>Date This Status:</strong> 07/01/2011</li></ul></div>"
        "<div class='column span-6 last'><h4>Practice Specialty</h4>"
        "<p class='notice'>Specialties and board certifications are for <acronym>MD</acronym>s and "
        "<acronym>DO</acronym>s only and are self-reported.</p>"
        "<ul><li><strong>Family Medicine</strong></li></ul></div><hr></div>"
        f"<div class='infobox'><h3>Other <acronym>KSBHA</acronym> Licenses</h3>{fields_by_name['other_licenses_html']}</div>"
        f"<div class='infobox'><h3><acronym>KSBHA</acronym> Actions</h3>{fields_by_name['ksbha_actions_html']}</div>"
        f"<div class='infobox'><h3>Health Care Facility Privilege Actions</h3>{fields_by_name['facility_actions_html']}</div>"
        "<div class='infobox'><h3>Other Public License Actions, <acronym>DEA</acronym> Actions, "
        f"Criminal Actions, or Miscellaneous Information</h3>{fields_by_name['other_actions_html']}</div>"
        "<div class='infobox'><h3>Statement from Licensee or Registrant</h3><p>None Reported</p></div>"
        "</div></body></html>"
    )


def _ks_candidate(**changes: Any) -> dict[str, Any]:
    base_by_field: dict[str, Any] = {
        "npi": SYNTHETIC_NPI,
        "taxonomy_occurrence_checksum": 1,
        "license_number": "04-099901",
        "license_state": "KS",
        "taxonomy": "207Q00000X",
        "primary_taxonomy_switch": "Y",
        "joined_npi": SYNTHETIC_NPI,
        "entity_type_code": 1,
        "first_name": "ALEX",
        "middle_name": "V",
        "last_name": "EXAMPLE",
        "suffix": "JR",
        "joined_taxonomy_code": "207Q00000X",
        "taxonomy_grouping": "Allopathic & Osteopathic Physicians",
    }
    return {**base_by_field, **changes}


def test_ks_license_normalization() -> None:
    """Verify Kansas 04/05 license canonicalization and leading-zero query fallback variants."""
    assert normalize_ks_physician_license("04-99901") == "04-99901"
    assert normalize_ks_physician_license("04-099901") == "04-99901"
    assert normalize_ks_physician_license("0499901") == "04-99901"
    assert normalize_ks_physician_license("05-45000") == "05-45000"
    assert normalize_ks_physician_license("04-123456") == "04-123456"
    assert normalize_ks_physician_license("KS 4-99901") == "04-99901"
    assert normalize_ks_physician_license("04-09123") == "04-09123"
    assert _ks_query_variants("04-99901") == ["04-99901"]
    assert _ks_query_variants("04-09123") == ["04-09123", "04-9123"]
    assert normalize_ks_physician_license("04-00000") is None
    assert normalize_ks_physician_license("11-12345") is None
    assert normalize_ks_physician_license("99901") is None
    assert normalize_ks_physician_license(None) is None


def test_ks_parser_and_withheld_actions() -> None:
    """Verify KSBHA parsing ignores disclaimers/birth year and withholds all regulatory actions."""
    clean_parsed = parse_ks_profile_html(
        _synthetic_ks_detail_html(other_licenses_html="<ul><li>04-99902 Active Temporary Permit</li></ul>")
    )
    assert clean_parsed["found"] is True
    assert clean_parsed["header"]["license_number"] == "04-99901"
    assert clean_parsed["header"]["full_name_tokens"] == ["Alex", "V", "Example"]
    assert clean_parsed["header"]["suffix"] == "JR"
    assert clean_parsed["specialties"] == [{"text": "Family Medicine"}]
    assert clean_parsed["education"] == [
        {
            "institution": "Synthetic University School of Medicine",
            "degree_date": "2008-05-20",
            "graduation_year": 2008,
        }
    ]
    assert clean_parsed["other_ksbha_licenses"] == [{"summary": "04-99902 Active Temporary Permit"}]
    assert clean_parsed["regulatory_actions"] == []

    action_html = _synthetic_ks_detail_html(
        other_licenses_html="<div class='inner'><ul><li>04-99902 Active Temporary Permit</li></ul></div>",
        ksbha_actions_html="<div class='inner'><p>Consent Order 2024-001</p></div><div class='note'><p>Amended 2025</p></div>",
        facility_actions_html="<p>Hospital privilege restriction 2024</p>",
        other_actions_html="<p>Out-of-state board order 2023</p>",
    )
    action_parsed = parse_ks_profile_html(action_html)
    assert action_parsed["other_ksbha_licenses"] == [{"summary": "04-99902 Active Temporary Permit"}]
    assert len(action_parsed["regulatory_actions"]) == 3
    assert "Amended 2025" in action_parsed["regulatory_actions"][0]["summary"]

    with pytest.raises(ValueError, match="kansas_profile_unrecognized_document"):
        parse_ks_profile_html("<html><body>Maintenance outage</body></html>")


def test_ks_active_expiration_date_public() -> None:
    """Verify active Current licenses with future License Cancellation Date emit full public facts."""
    root_by_field = {"license_number": "04-99901", "candidates": [_ks_candidate()]}
    active_env = build_response_envelope(
        config=KANSAS_ACQUISITION_CONFIG,
        license_number="04-99901",
        source_url="https://www.kansas.gov/ssrv-ksbhada/details.html?id=12",
        status=200,
        content_type="text/html; charset=utf-8",
        raw_bytes=_synthetic_ks_detail_html(
            license_type="Active",
            license_status="Current",
            cancellation_date="07/31/2027",
        ).encode("utf-8"),
    )
    _, active_facts = bind_kansas_provider(
        root_by_field,
        active_env,
        run_id="r" * 32,
        artifact_id="a" * 32,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        row_number=1,
    )
    categories = {fact["category"] for fact in active_facts if fact["public_default"]}
    assert categories == {"licenses", "education", "specialties", "locations"}
    lic_fact = next(fact for fact in active_facts if fact["category"] == "licenses")
    assert lic_fact["value_json"]["expiration_date"] == "2027-07-31"
    assert lic_fact["effective_end"] == "2027-07-31"
    assert "cancellation_date" not in lic_fact["value_json"]


def test_ks_suppression_and_po_box() -> None:
    """Verify cancelled/previous/blank statuses suppress public facts and PO Boxes are stripped."""
    root_by_field = {"license_number": "04-99901", "candidates": [_ks_candidate()]}
    for kwargs_by_name in (
        {
            "license_status": "Previous",
            "license_type": "Cancelled - Failure to Renew",
            "cancellation_date": "07/31/2024",
        },
        {"license_status": "Previous", "license_type": "Cancelled - Deceased", "cancellation_date": "01/01/2025"},
        {"license_status": "Current", "license_type": "Cancelled - Failure to Renew"},
        {"license_status": "Pending", "license_type": "Active"},
        {"license_status": ""},
    ):
        env = build_response_envelope(
            config=KANSAS_ACQUISITION_CONFIG,
            license_number="04-99901",
            source_url="https://www.kansas.gov/ssrv-ksbhada/details.html?id=10",
            status=200,
            content_type="text/html; charset=utf-8",
            raw_bytes=_synthetic_ks_detail_html(**kwargs_by_name).encode("utf-8"),
        )
        _, suppressed_facts = bind_kansas_provider(
            root_by_field,
            env,
            run_id="r" * 32,
            artifact_id="a" * 32,
            snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
            row_number=1,
        )
        assert [fact for fact in suppressed_facts if fact["public_default"]] == []

    po_env = build_response_envelope(
        config=KANSAS_ACQUISITION_CONFIG,
        license_number="04-99901",
        source_url="https://www.kansas.gov/ssrv-ksbhada/details.html?id=11",
        status=200,
        content_type="text/html; charset=utf-8",
        raw_bytes=_synthetic_ks_detail_html(address_html="P.O. Box 555<br>Wichita, KS 67202").encode("utf-8"),
    )
    _, po_facts = bind_kansas_provider(
        root_by_field,
        po_env,
        run_id="r" * 32,
        artifact_id="a" * 32,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        row_number=1,
    )
    assert [fact for fact in po_facts if fact["category"] == "locations"] == []
    assert all("1975" not in str(fact["value_json"]) for fact in po_facts)


@pytest.mark.asyncio
async def test_ks_fetcher_prefix_filter_and_retry() -> None:
    """Verify KSBHA fetcher exact-matches prefix results, falls back on leading zeros, and retries."""
    prefix_results_html = (
        "<!DOCTYPE html><html><body><h2>Search Results</h2><table class='tablesorter'><tbody>"
        "<tr><td><a href='/ssrv-ksbhada/details.html?id=501'>Wrong One</a></td>"
        "<td>MEDICAL DOCTOR (MD)</td><td>04-091230</td><td>Wichita, KS</td><td>Current</td></tr>"
        "<tr><td><a href='/ssrv-ksbhada/details.html?id=502'>Alex Example</a></td>"
        "<td>MEDICAL DOCTOR (MD)</td><td>04-09123</td><td>Wichita, KS</td><td>Current</td></tr>"
        "</tbody></table></body></html>"
    )
    assert len(parse_ks_search_results(prefix_results_html)) == 2
    fetcher = make_ks_profile_fetcher()
    root_by_field = {"license_number": "04-09123", "candidates": [_ks_candidate(license_number="04-09123")]}
    cp1252_detail = _synthetic_ks_detail_html(
        profile_name="René V. Example Jr.",
        license_number="04-09123",
    ).encode("cp1252")
    session_fallback: Any = _FakeKsSession(
        post_responses=[
            _FakeHttpResponse(200, SYNTHETIC_RESULTS_URL, b"\xef\xbb\xbf" + SYNTHETIC_NOT_FOUND_HTML.encode("utf-8")),
            _FakeHttpResponse(200, SYNTHETIC_RESULTS_URL, prefix_results_html.encode("utf-8")),
        ],
        get_responses=[
            _FakeHttpResponse(200, "https://www.kansas.gov/ssrv-ksbhada/details.html?id=502", cp1252_detail)
        ],
    )
    envelope = await fetcher(session_fallback, root_by_field)
    assert [form["licenseNumber"] for form in session_fallback.posted_forms] == ["04-09123", "04-9123"]
    assert session_fallback.get_urls == ["https://www.kansas.gov/ssrv-ksbhada/details.html?id=502"]
    assert "René" in envelope["body_text"]

    session_nf: Any = _FakeKsSession(
        post_responses=[_FakeHttpResponse(200, SYNTHETIC_RESULTS_URL, SYNTHETIC_NOT_FOUND_HTML.encode("utf-8"))],
        get_responses=[],
    )
    nf_env = await fetcher(session_nf, {"license_number": "04-99901", "candidates": [_ks_candidate()]})
    assert "<!-- ks_profile_not_found -->" in nf_env["body_text"]

    session_503: Any = _FakeKsSession(
        post_responses=[_FakeHttpResponse(503, PORTAL_URL, b"", retry_after="4")],
        get_responses=[],
    )
    with pytest.raises(_TransientHttpProfileError) as exc_info:
        await fetcher(session_503, {"license_number": "04-99901", "candidates": [_ks_candidate()]})
    assert exc_info.value.retry_after_seconds == 4.0

    session_nul: Any = _FakeKsSession(
        post_responses=[_FakeHttpResponse(200, SYNTHETIC_RESULTS_URL, b"<html>\x00bad</html>")],
        get_responses=[],
    )
    with pytest.raises(ValueError, match="kansas_profile_unrecognized_document"):
        await fetcher(session_nul, {"license_number": "04-99901", "candidates": [_ks_candidate()]})


def _ks_projection_rows(run_id: str, facts: list[dict[str, Any]]) -> list[Mapping[str, Any]]:
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SNAPSHOT_SHA,
        "source": {
            "source_key": KANSAS_SOURCE_KEY,
            "source_kind": "state_regulator",
            "agency": AGENCY,
            "jurisdiction": "KS",
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SNAPSHOT_SHA,
        },
    }
    return [
        {
            **fact,
            "publication_source_key": KANSAS_SOURCE_KEY,
            "generation_id": run_id,
            "source_published_at": datetime(2026, 12, 22),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "KS",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]


def test_ks_bind_and_projection() -> None:
    """Verify Kansas fact emission and API state projection merge."""
    run_id = "r" * 32
    detail_html = _synthetic_ks_detail_html(
        other_licenses_html="<ul><li>04-99902 Active Temporary Permit</li></ul>",
        ksbha_actions_html="<p>Public Censure 2024</p>",
    )
    envelope = build_response_envelope(
        config=KANSAS_ACQUISITION_CONFIG,
        license_number="04-99901",
        source_url="https://www.kansas.gov/ssrv-ksbhada/details.html?id=99",
        status=200,
        content_type="text/html; charset=utf-8",
        raw_bytes=detail_html.encode("utf-8"),
    )
    source_record, facts = bind_kansas_provider(
        {"license_number": "04-99901", "candidates": [_ks_candidate()]},
        envelope,
        run_id=run_id,
        artifact_id="a" * 32,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        row_number=1,
    )
    assert source_record["matched_npi"] == SYNTHETIC_NPI
    assert source_record["match_status"] == "deterministic"
    edu_facts = [fact for fact in facts if fact["category"] == "education"]
    assert len(edu_facts) == 1
    assert edu_facts[0]["value_json"]["institution"] == "Synthetic University School of Medicine"
    assert "school_name" not in edu_facts[0]["value_json"]
    reg_facts = [fact for fact in facts if fact["category"] == "regulatory_actions"]
    assert len(reg_facts) == 1
    assert reg_facts[0]["sensitive"] is True
    assert reg_facts[0]["public_default"] is False
    state_proj = _state_projection(SYNTHETIC_NPI, _ks_projection_rows(run_id, facts), source_key=KANSAS_SOURCE_KEY)
    assert state_proj is not None
    merged = merge_state_profile_projection(SYNTHETIC_NPI, None, state_proj)
    assert merged is not None
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=merged, fhir_profile=None)
    assert composed is not None
    assert len(composed["categories"]["licenses"]["items"]) == 2
    assert len(composed["categories"]["education"]["items"]) == 1
    assert len(composed["categories"]["specialties"]["items"]) == 1
    assert len(composed["categories"]["locations"]["items"]) == 1
    assert composed["categories"].get("regulatory_actions", {}).get("items", []) == []


def test_ks_registry_wiring() -> None:
    """Verify Kansas control-plane, worker, lifecycle, archive, and CLI wiring."""
    assert KANSAS_SOURCE_KEY in STATE_SOURCE_KEYS
    assert "kansas-ksbha-profile" in control_imports._PROFILE_SOURCES
    assert "kansas-ksbha-profile" in control_imports._SINGLE_JOB_ADAPTERS
    assert "kansas-ksbha-profile" in control_imports._CANCELABLE_IMPORTERS
    assert any(spec.queue == "arq:KansasKSBHAProfile" for spec in control_workers._START_WORKERS)
    assert process.KansasKSBHAProfile.max_jobs == 1
    assert control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.kansas_profile"] == "kansas-ksbha-profile"
    assert archive.SOURCES["kansas-ksbha-profile"] == ("kansas-ksbha", SCHEMA_VERSION, "KS")
    assert ks_profile.kansas_ksbha_profile.callback is not None
    with pytest.raises(click.UsageError):
        ks_profile.kansas_ksbha_profile.callback()
