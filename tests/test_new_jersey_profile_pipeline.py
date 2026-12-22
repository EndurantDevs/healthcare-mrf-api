# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for the New Jersey NJHCP physician profile pipeline."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from api.provider_profile_states import NEW_JERSEY_SOURCE_KEY, _state_projection
from process.http_profile_acquisition import build_http_license_cohort, build_response_envelope
from process.massachusetts_profile import _hash
from process.new_jersey_profile_parser import parse_nj_profile_html, parse_nj_search_results
from process.new_jersey_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    DISPATCH_URL,
    NEW_JERSEY_ACQUISITION_CONFIG,
    SCHEMA_VERSION,
    SOURCE_KEY,
    bind_new_jersey_provider,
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
