# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for the New Jersey NJHCP physician profile pipeline."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from typing import Any

import pytest

from api.provider_profile_states import NEW_JERSEY_SOURCE_KEY, _state_projection
from process.http_profile_acquisition import (
    _TransientHttpProfileError,
    build_http_license_cohort,
    build_response_envelope,
)
from process.massachusetts_profile import _hash
from process.new_jersey_profile_parser import parse_nj_profile_html, parse_nj_search_results
from process.new_jersey_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    DISPATCH_URL,
    NEW_JERSEY_ACQUISITION_CONFIG,
    PORTAL_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    _search_queries_for_root,
    bind_new_jersey_provider,
    make_nj_profile_fetcher,
    normalize_nj_physician_license,
)
from process.new_jersey_profile_store import CATEGORIES
from process.provider_profile_source_store import _now

_SYNTHETIC_NJ_SEARCH_HTML = """
<table><tbody>
<tr>
  <td><a href="javascript:document.frmMain.PhysicianID.value=151099001;document.frmMain.submit();">PATEL, ANITA</a></td>
  <td>25MA09900100</td>
</tr>
</tbody></table>
"""

_SYNTHETIC_NJ_PROFILE_HTML = """
<html><body>
<div class="page-title">Patel, Anita, III, M.D.</div>
<ul>
  <li><a href="#"><span>Medical School</span></a>
    <div class="content"><p><strong>GARDEN STATE MEDICAL COLLEGE (2008)</strong></p>
      <div class="alert"><p><strong>Note:</strong> Credentialing disclaimer.</p></div>
    </div>
  </li>
  <li><a href="#">Graduate Medical Education</a>
    <div class="content"><table><tbody>
      <tr><td>Newark Teaching Hospital</td><td>&nbsp;</td><td>06-30-2011</td><td>&nbsp;</td><td>INTERNAL MEDICINE</td></tr>
    </tbody></table></div>
  </li>
  <li><a href="#">Board Certifications</a>
    <div class="content"><h6>Last update 07-04-2023</h6><table><tbody>
      <tr><td>*AM BRD OF Internal Medicine</td><td>&nbsp;</td><td>05-31-2023</td><td>&nbsp;</td><td>Not Provided</td></tr>
    </tbody></table></div>
  </li>
  <li><a href="#">Self-Reported Board Certifications</a>
    <div class="content"><table><tbody>
      <tr><td>Geriatric Medicine</td><td>&nbsp;</td><td>01-01-2020</td><td>&nbsp;</td><td>12-31-2030</td></tr>
    </tbody></table></div>
  </li>
  <li><a href="#">Field of Medicine</a>
    <div class="content"><h6>Last update 01-10-2024</h6><p>INTERNAL MEDICINE</p></div>
  </li>
  <li><a href="#">Languages Other than English, Spoken by Practitioner</a>
    <div class="content"><h6>Last update Hindi</h6><table>
      <tbody><tr><td><p><strong>Hindi</strong></p></td></tr></tbody>
      <tbody><tr><td><p><strong>Spanish</strong></p></td></tr></tbody>
    </table></div>
  </li>
  <li><a href="#">Hospital Privileges</a>
    <div class="content"><table><tbody><tr><td>Hudson Regional Medical Center</td></tr></tbody></table></div>
  </li>
  <li><a href="#">Medical School Faculty Appointments (within the most recent 10 years)</a>
    <div class="content"><table><tbody><tr><td>Rutgers Synthetic Medical School</td></tr></tbody></table></div>
  </li>
  <li><a href="#">New Jersey Disciplinary Actions (within the most recent 10 years)</a>
    <div class="content"><table><tbody><tr><td>Consent Order</td><td>05-06-2022</td></tr></tbody></table></div>
  </li>
</ul>
<div class="right-rail">
  <div class="content details">
    <div class="details-left"><p><strong>NPI Number:</strong></p></div>
    <div class="details-right"><p>1234567893</p></div>
  </div>
  <div class="content details">
    <div class="details-left"><p><strong>NJ License Number:</strong></p></div>
    <div class="details-right"><p>25MA09900100</p></div>
  </div>
  <div class="content details">
    <div class="details-left"><p><strong>Initial License Date:</strong></p></div>
    <div class="details-right"><p>2011</p></div>
  </div>
  <div class="content details">
    <div class="details-left"><p><strong>Date of First NJ Licensure:</strong></p></div>
    <div class="details-right"><p>2012</p></div>
  </div>
  <div class="content details">
    <div class="details-left"><p><strong>License Status:</strong></p></div>
    <div class="details-right"><p>Active</p></div>
  </div>
</div>
</body></html>
"""


def _nj_registry_row(npi: int, license_number: str, **overrides: Any) -> dict[str, Any]:
    return {
        "npi": npi,
        "taxonomy_occurrence_checksum": int(overrides.pop("checksum", 1)),
        "license_number": license_number,
        "license_state": "NJ",
        "taxonomy": "207R00000X",
        "primary_taxonomy_switch": "Y",
        "joined_npi": npi,
        "entity_type_code": 1,
        "first_name": str(overrides.pop("first_name", "ANITA")),
        "middle_name": str(overrides.pop("middle_name", "")),
        "last_name": str(overrides.pop("last_name", "PATEL")),
        "suffix": "",
        "joined_taxonomy_code": "207R00000X",
        "taxonomy_grouping": str(overrides.pop("grouping", "Allopathic & Osteopathic Physicians")),
    }


def _envelope(license_number: str, html_text: str) -> dict[str, Any]:
    return build_response_envelope(
        config=NEW_JERSEY_ACQUISITION_CONFIG,
        license_number=license_number,
        source_url=DISPATCH_URL,
        status=200,
        content_type="text/html; charset=utf-8",
        raw_bytes=html_text.encode("utf-8"),
    )


def test_normalize_nj_physician_licenses_and_search_results() -> None:
    """Normalize 12-char and shortened NJ MD/DO licenses and parse search result rows."""
    assert normalize_nj_physician_license("25MA09900100") == "25MA09900100"
    assert normalize_nj_physician_license("MA099001") == "25MA09900100"
    assert normalize_nj_physician_license("MA99002") == "25MA09900200"
    assert normalize_nj_physician_license("25MB09900300") == "25MB09900300"
    assert normalize_nj_physician_license("25NJ00060700") is None
    rows = parse_nj_search_results(_SYNTHETIC_NJ_SEARCH_HTML)
    assert rows == [{"physician_id": "151099001", "display_name": "PATEL, ANITA", "license_number": "25MA09900100"}]


def test_parse_nj_profile_html_sections() -> None:
    """Parse NJHCP accordion sections, stripping ABMS stars and Last update language headers."""
    parsed = parse_nj_profile_html(_SYNTHETIC_NJ_PROFILE_HTML)
    assert parsed["found"] is True
    assert parsed["header"]["npi"] == 1234567893
    assert parsed["header"]["license_number"] == "25MA09900100"
    assert parsed["education"] == [{"school_name": "GARDEN STATE MEDICAL COLLEGE", "graduation_year": 2008}]
    assert parsed["training"][0]["institution"] == "Newark Teaching Hospital"
    assert parsed["certifications"][0]["name"] == "AM BRD OF Internal Medicine"
    assert parsed["certifications"][0]["abms_member_marker"] is True
    assert parsed["languages"] == ["Hindi", "Spanish"]
    assert len(parsed["privileges"]) == 1
    assert len(parsed["academic_appointments"]) == 1
    assert len(parsed["regulatory_actions"]) == 1


def test_bind_new_jersey_provider_direct_npi_and_projection() -> None:
    """Bind an NJ profile using direct NPI verification and withhold disciplinary actions."""
    snapshot_by_field = {"row_count": 1, "registry_rows": [_nj_registry_row(1234567893, "MA099001")]}
    snapshot_sha = _hash(snapshot_by_field)
    cohort = build_http_license_cohort(
        snapshot_by_field,
        config=NEW_JERSEY_ACQUISITION_CONFIG,
        normalize_license_fn=normalize_nj_physician_license,
    )
    rec, facts = bind_new_jersey_provider(
        cohort["roots"][0],
        _envelope("25MA09900100", _SYNTHETIC_NJ_PROFILE_HTML),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256=snapshot_sha,
        row_number=1,
    )
    assert rec["matched_npi"] == 1234567893
    assert rec["match_evidence"]["registry_binding"]["method"] == "nj_direct_npi_verified_name"
    education_fact = next(fact for fact in facts if fact["category"] == "education")
    assert education_fact["value_json"]["institution"] == "GARDEN STATE MEDICAL COLLEGE"
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": snapshot_sha,
        "source": {
            "source_key": SOURCE_KEY,
            "source_kind": "state_regulator",
            "jurisdiction": "NJ",
            "agency": AGENCY,
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": snapshot_sha,
        },
    }
    fact_rows: list[Mapping[str, Any]] = [
        {
            **fact,
            "publication_source_key": NEW_JERSEY_SOURCE_KEY,
            "generation_id": "a" * 64,
            "source_published_at": _now(),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "NJ",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]
    projection = _state_projection(1234567893, fact_rows, source_key=NEW_JERSEY_SOURCE_KEY)
    assert projection is not None
    assert len(projection["categories"]["languages"]["items"]) == 2
    assert len(projection["categories"]["certifications"]["items"]) == 2
    assert projection["categories"]["regulatory_actions"]["items"] == []


def test_bind_new_jersey_provider_holds_npi_mismatch_and_suppresses_suspended() -> None:
    """Hold profiles whose reported NPI falls outside the cohort and suppress suspended licenses."""
    root_by_field = {
        "license_number": "25MA09900100",
        "candidates": [_nj_registry_row(1234567893, "25MA09900100")],
    }
    wrong_npi_html = _SYNTHETIC_NJ_PROFILE_HTML.replace("1234567893", "1245319599")
    rec_mm, facts_mm = bind_new_jersey_provider(
        root_by_field,
        _envelope("25MA09900100", wrong_npi_html),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256="e" * 64,
        row_number=1,
    )
    assert rec_mm["normalized_payload"]["visibility"] == "held"
    assert facts_mm == []

    suspended_html = _SYNTHETIC_NJ_PROFILE_HTML.replace(">Active<", ">Suspended<")
    rec_susp, facts_susp = bind_new_jersey_provider(
        root_by_field,
        _envelope("25MA09900100", suspended_html),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256="e" * 64,
        row_number=2,
    )
    assert rec_susp["matched_npi"] == 1234567893
    assert all(fact["category"] == "regulatory_actions" and fact["public_default"] is False for fact in facts_susp)


class _FakeStreamBody:
    def __init__(self, raw_bytes: bytes) -> None:
        self._raw_bytes = raw_bytes

    async def iter_chunked(self, _chunk_size: int) -> AsyncIterator[bytes]:
        if self._raw_bytes:
            yield self._raw_bytes


class _FakeNjResponse:
    def __init__(self, status: int, body: bytes, *, url: str = DISPATCH_URL) -> None:
        self.status = status
        self.url = url
        self.headers = {"Content-Type": "text/html; charset=utf-8"}
        self.content = _FakeStreamBody(body)

    async def __aenter__(self) -> _FakeNjResponse:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None


class _FakeNjSession:
    def __init__(self, get_responses: list[_FakeNjResponse], post_responses: list[_FakeNjResponse]) -> None:
        self._get_responses = list(get_responses)
        self._post_responses = list(post_responses)
        self.posted_forms: list[dict[str, str]] = []

    def get(self, _url: str) -> _FakeNjResponse:
        return self._get_responses.pop(0)

    def post(self, _url: str, *, data: Mapping[str, str]) -> _FakeNjResponse:
        self.posted_forms.append(dict(data))
        return self._post_responses.pop(0)


_SYNTHETIC_NJ_JDBC_500 = (
    b"<html><body><h1>HTTP Status 500</h1>"
    b"<pre>ActionException: DisplayPhysicianResultsAction: "
    b"PhysicianRepository.retrievePhysicainSearchResults: Result set after last row</pre>"
    b"</body></html>"
)


def test_nj_search_query_suffixes() -> None:
    """Emit suffix-stripped fallback search pairs while keeping total queries bounded to 4."""
    root_by_field = {
        "license_number": "25MA99900001",
        "candidates": [
            {"first_name": "TEST", "last_name": "DOE, JR."},
            {"first_name": "TEST", "last_name": "DOE III"},
            {"first_name": "ALEX", "last_name": "EXAMPLE, M.D."},
            {"first_name": "SAM", "last_name": "SAMPLE, DO"},
        ],
    }
    queries = _search_queries_for_root(root_by_field)
    assert queries == [
        ("TEST", "DOE, JR."),
        ("TEST", "DOE III"),
        ("ALEX", "EXAMPLE, M.D."),
        ("SAM", "SAMPLE, DO"),
    ]

    single_root_by_field = {
        "license_number": "25MA99900001",
        "candidates": [{"first_name": "TEST", "last_name": "DOE, JR."}],
    }
    assert _search_queries_for_root(single_root_by_field) == [("TEST", "DOE, JR."), ("TEST", "DOE")]

    multi_suffix_root_by_field = {
        "license_number": "25MA99900001",
        "candidates": [{"first_name": "TEST", "last_name": "DOE, SR., MD"}],
    }
    assert _search_queries_for_root(multi_suffix_root_by_field) == [("TEST", "DOE, SR., MD"), ("TEST", "DOE")]

    exact_after_suffix_by_field = {
        "license_number": "25MA99900001",
        "candidates": [
            {"first_name": "TEST", "last_name": "DOE JR"},
            {"first_name": "TEST", "last_name": "DOE"},
            {"first_name": "TEST", "last_name": "SMITH"},
            {"first_name": "TEST", "last_name": "JONES"},
            {"first_name": "TEST", "last_name": "BROWN"},
        ],
    }
    assert _search_queries_for_root(exact_after_suffix_by_field) == [
        ("TEST", "DOE JR"),
        ("TEST", "DOE"),
        ("TEST", "SMITH"),
        ("TEST", "JONES"),
    ]


@pytest.mark.asyncio
async def test_nj_jdbc_500_fallback() -> None:
    """Treat NJHCP's deterministic JDBC row-join 500 as unretrievable and fall back to suffix-stripped query."""
    fetcher: Any = make_nj_profile_fetcher()
    root_by_field = {
        "license_number": "25MA99900001",
        "candidates": [{"first_name": "TEST", "last_name": "DOE, JR."}],
    }

    # Case 1: All search queries hit deterministic JDBC 500 -> clean not_found envelope with diagnostic comment
    all_jdbc_session = _FakeNjSession(
        [_FakeNjResponse(200, b"<html>welcome</html>", url=PORTAL_URL)],
        [_FakeNjResponse(500, _SYNTHETIC_NJ_JDBC_500), _FakeNjResponse(500, _SYNTHETIC_NJ_JDBC_500)],
    )
    envelope = await fetcher(all_jdbc_session, root_by_field)
    assert envelope["status"] == 200
    assert "<!-- nj_profile_not_found -->" in envelope["body_text"]
    assert "<!-- nj_profile_portal_row_error:result_set_after_last_row -->" in envelope["body_text"]
    assert parse_nj_profile_html(envelope["body_text"])["found"] is False

    # Case 2: First query hits JDBC 500, suffix-stripped fallback succeeds and fetches detail page
    fallback_search_html = (
        '<table><tbody><tr><td><a href="javascript:document.frmMain.PhysicianID.value=99900001;">DOE, TEST</a></td>'
        "<td>25MA99900001</td></tr></tbody></table>"
    ).encode("utf-8")
    detail_html = _SYNTHETIC_NJ_PROFILE_HTML.replace("25MA09900100", "25MA99900001").encode("utf-8")
    fallback_session = _FakeNjSession(
        [_FakeNjResponse(200, b"<html>welcome</html>", url=PORTAL_URL)],
        [
            _FakeNjResponse(500, _SYNTHETIC_NJ_JDBC_500),
            _FakeNjResponse(200, fallback_search_html),
            _FakeNjResponse(200, detail_html),
        ],
    )
    recovered = await fetcher(fallback_session, root_by_field)
    assert fallback_session.posted_forms[0]["lname"] == "DOE, JR."
    assert fallback_session.posted_forms[1]["lname"] == "DOE"
    assert fallback_session.posted_forms[2]["PhysicianID"] == "99900001"
    assert parse_nj_profile_html(recovered["body_text"])["found"] is True


@pytest.mark.asyncio
async def test_nj_other_500_transient() -> None:
    """Keep generic search HTTP 500s and detail-page HTTP 500s transient for normal retry backoff."""
    fetcher: Any = make_nj_profile_fetcher()
    root_by_field = {
        "license_number": "25MA99900001",
        "candidates": [{"first_name": "TEST", "last_name": "DOE"}],
    }

    generic_500_session = _FakeNjSession(
        [_FakeNjResponse(200, b"<html>welcome</html>", url=PORTAL_URL)],
        [_FakeNjResponse(500, b"<html><body>Database connection pool exhausted</body></html>")],
    )
    with pytest.raises(_TransientHttpProfileError, match="new_jersey_profile_http_500"):
        await fetcher(generic_500_session, root_by_field)

    search_hit_html = (
        '<table><tbody><tr><td><a href="javascript:document.frmMain.PhysicianID.value=99900001;">DOE, TEST</a></td>'
        "<td>25MA99900001</td></tr></tbody></table>"
    ).encode("utf-8")
    detail_500_session = _FakeNjSession(
        [_FakeNjResponse(200, b"<html>welcome</html>", url=PORTAL_URL)],
        [_FakeNjResponse(200, search_hit_html), _FakeNjResponse(500, _SYNTHETIC_NJ_JDBC_500)],
    )
    with pytest.raises(_TransientHttpProfileError, match="new_jersey_profile_http_500"):
        await fetcher(detail_500_session, root_by_field)

    oversized_500_body = b"x" * (NEW_JERSEY_ACQUISITION_CONFIG.max_response_bytes + 1)
    oversized_500_session = _FakeNjSession(
        [_FakeNjResponse(200, b"<html>welcome</html>", url=PORTAL_URL)],
        [_FakeNjResponse(500, oversized_500_body)],
    )
    with pytest.raises(_TransientHttpProfileError, match="new_jersey_profile_http_500"):
        await fetcher(oversized_500_session, root_by_field)
