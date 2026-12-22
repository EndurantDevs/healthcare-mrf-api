# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for the Maryland MBP physician profile pipeline."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from api.provider_profile_states import MARYLAND_SOURCE_KEY, _state_projection
from process.http_profile_acquisition import build_http_license_cohort, build_response_envelope
from process.maryland_profile_parser import parse_md_profile_html
from process.maryland_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    MARYLAND_ACQUISITION_CONFIG,
    PORTAL_URL,
    SCHEMA_VERSION,
    SOURCE_KEY,
    _extract_hidden_field,
    bind_maryland_provider,
    normalize_md_physician_license,
)
from process.maryland_profile_store import CATEGORIES
from process.massachusetts_profile import _hash
from process.provider_profile_source_store import _now

_SYNTHETIC_MD_HTML = """
<html><body>
<span id="Date_Extr">12/21/2026</span>
<span class="value" id="Lic_no">D0099001</span>
<span id="Name">Dr. Jordan Ellis Brooks, Jr. M.D.</span>
<span id="Lic_Type">Physician-Medical Doctor</span>
<span id="Lic_Status">Active</span>
<span id="Org_Lic_Date">06/27/2010</span>
<span id="Expiration_Date">09/30/2028</span>
<span id="Privacy_Flag_LP">Traditional</span>
<span id="Prim_Prac">Chesapeake Health Center<br>100 Harbor Drive<br>Suite 200<br>Baltimore, MD 21201</span>
<span id="Public_Address">PO Box 1000<br>Baltimore, MD 21201</span>
<span id="Edu"><span>Chesapeake Medical University</span><BR>Graduation Year: 2006</span>
<a id="PGT">Postgraduate Training Program</a>
<table><tbody>
  <tr><td>Chesapeake Hospital, Baltimore, MD</td><td>Neurophysiology [General}</td></tr>
</tbody></table>
<a id="SBC">Specialty Board Certification</a>
<table><tbody>
  <tr><td>Internal Medicine</td></tr>
</tbody></table>
<a id="SDPA">Self-Designated Practice Area</a>
<table><tbody>
  <tr><td>Physical Medicine and Rehabilitation</td></tr>
</tbody></table>
<a id="HP">Maryland Hospital Privilege</a>
<table><tbody>
  <tr><td>Harbor General Hospital</td></tr>
</tbody></table>
<div id="Panel_OtherStates"><a id="ML">Medical Licenses Held in Other States</a>
<table><tbody>
  <tr><td>District of Columbia</td></tr>
  <tr><td>Virginia</td></tr>
</tbody></table></div>
<a id="DA">Known Disciplinary Actions</a>
<table><tbody>
  <tr><td>2022-05-01</td><td>Consent Order</td></tr>
</tbody></table>
<a id="PC">Pending Charges</a>
<div>No Pending Charges</div>
</body></html>
"""


def _md_registry_row(npi: int, license_number: str, **overrides: Any) -> dict[str, Any]:
    return {
        "npi": npi,
        "taxonomy_occurrence_checksum": int(overrides.pop("checksum", 1)),
        "license_number": license_number,
        "license_state": "MD",
        "taxonomy": "208100000X",
        "primary_taxonomy_switch": "Y",
        "joined_npi": npi,
        "entity_type_code": 1,
        "first_name": str(overrides.pop("first_name", "JORDAN")),
        "middle_name": str(overrides.pop("middle_name", "ELLIS")),
        "last_name": str(overrides.pop("last_name", "BROOKS")),
        "suffix": "",
        "joined_taxonomy_code": "208100000X",
        "taxonomy_grouping": str(overrides.pop("grouping", "Allopathic & Osteopathic Physicians")),
    }


def _envelope(license_number: str, html_text: str) -> dict[str, Any]:
    return build_response_envelope(
        config=MARYLAND_ACQUISITION_CONFIG,
        license_number=license_number,
        source_url=PORTAL_URL,
        status=200,
        content_type="text/html; charset=cp1252",
        raw_bytes=html_text.encode("cp1252"),
    )


def test_normalize_md_physician_licenses() -> None:
    """Pad MD [DHXT] physician licenses to canonical 8-character keys and read order-independent inputs."""
    assert normalize_md_physician_license("D99001") == "D0099001"
    assert normalize_md_physician_license("D0099001") == "D0099001"
    assert normalize_md_physician_license("MD H1234") == "H0001234"
    assert normalize_md_physician_license("C0012345") is None
    assert normalize_md_physician_license("D0000000") is None
    assert _extract_hidden_field('<input type="hidden" value="tok123" name="__VIEWSTATE" />', "__VIEWSTATE") == "tok123"


def test_parse_md_profile_html_sections_and_bracket_repair() -> None:
    """Parse Maryland MBP span IDs and tables while repairing mismatched bracket typos."""
    parsed = parse_md_profile_html(_SYNTHETIC_MD_HTML)
    assert parsed["found"] is True
    assert parsed["header"]["license_number"] == "D0099001"
    assert parsed["header"]["full_name_tokens"] == ["Jordan", "Ellis", "Brooks"]
    assert parsed["header"]["suffix"] == "Jr"
    assert parsed["education"] == [{"school_name": "Chesapeake Medical University", "graduation_year": 2006}]
    assert parsed["training"][0]["specialty"] == "Neurophysiology [General]"
    assert parsed["training"][0]["bracket_typo_repaired"] is True
    assert parsed["certifications"][0]["name"] == "Internal Medicine"
    assert parsed["privileges"] == [{"name": "Harbor General Hospital"}]
    assert parsed["other_state_licenses"] == ["District of Columbia", "Virginia"]
    assert len(parsed["regulatory_actions"]) == 1


def test_bind_maryland_provider_emits_facts_and_projection_hides_actions() -> None:
    """Bind a Maryland profile, flag bracket repair, and verify state projection hides actions."""
    snapshot_by_field = {"row_count": 1, "registry_rows": [_md_registry_row(1234567893, "D99001")]}
    snapshot_sha = _hash(snapshot_by_field)
    cohort = build_http_license_cohort(
        snapshot_by_field,
        config=MARYLAND_ACQUISITION_CONFIG,
        normalize_license_fn=normalize_md_physician_license,
    )
    rec, facts = bind_maryland_provider(
        cohort["roots"][0],
        _envelope("D0099001", _SYNTHETIC_MD_HTML),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256=snapshot_sha,
        row_number=1,
    )
    assert rec["matched_npi"] == 1234567893
    education_fact = next(fact for fact in facts if fact["category"] == "education")
    assert education_fact["value_json"]["institution"] == "Chesapeake Medical University"
    training_fact = next(fact for fact in facts if fact["category"] == "training")
    assert training_fact["source_json"]["quality_flags"] == ["source_bracket_typo_repaired"]
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": snapshot_sha,
        "source": {
            "source_key": SOURCE_KEY,
            "source_kind": "state_regulator",
            "jurisdiction": "MD",
            "agency": AGENCY,
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": snapshot_sha,
        },
    }
    fact_rows: list[Mapping[str, Any]] = [
        {
            **fact,
            "publication_source_key": MARYLAND_SOURCE_KEY,
            "generation_id": "a" * 64,
            "source_published_at": _now(),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "MD",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]
    projection = _state_projection(1234567893, fact_rows, source_key=MARYLAND_SOURCE_KEY)
    assert projection is not None
    assert len(projection["categories"]["licenses"]["items"]) == 3
    assert len(projection["categories"]["locations"]["items"]) == 1
    assert projection["categories"]["regulatory_actions"]["items"] == []
