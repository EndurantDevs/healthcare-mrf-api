# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for the complete Illinois IDFPR profile pipeline, tabs, binding, and serving composition."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import datetime
from html import escape

import process
from api import control_imports, control_workers
from api.provider_profile import compose_provider_profile
from api.provider_profile_states import (
    ILLINOIS_SOURCE_KEY,
    STATE_SOURCE_KEYS,
    _state_projection,
    merge_state_profile_projection,
)
from process import control_lifecycle
from process import source_profile_result_archive as archive
from process.illinois_profile import _dedupe_eligible_by_license, _index_candidates_by_license
from process.illinois_profile_binding import bind_illinois_provider, decide_registry_binding, normalize_il_license
from process.illinois_profile_roster import (
    PHYSICIAN_DESCRIPTION,
    build_roster_index,
    match_profile,
    match_profile_indexed,
    parse_roster,
)
from process.illinois_profile_rows import PREFIX, SCHEMA_VERSION
from process.illinois_profile_store import CATEGORIES, COVERAGE_SCOPE
from process.illinois_profile_tabs import AGENCY, extract_certification_tab, extract_practice_tab
from tests.test_illinois_profile_rows import IDENTITY as EDU_IDENTITY
from tests.test_illinois_profile_rows import evidence_for, profile_html, span

SYNTHETIC_NPI = 1000000004
SYNTHETIC_SNAPSHOT_SHA = "b" * 64


def _roster_evidence() -> dict[str, str]:
    return {
        "run_id": "synthetic-il-run",
        "artifact_id": "synthetic-il-artifact",
        "source_url": "https://data.illinois.gov/resource/pzzh-kp68.csv?$limit=25",
        "downloaded_at": "2026-12-20T00:00:00+00:00",
        "content_sha256": "a" * 64,
    }


def _roster_row(**changes) -> dict[str, str]:
    return {
        "license_type": "MEDICAL BOARD",
        "description": PHYSICIAN_DESCRIPTION,
        "license_number": "036000007",
        "license_status": "ACTIVE",
        "business": "N",
        "first_name": "ALEX",
        "middle": "MORGAN",
        "last_name": "EXAMPLE",
        "title": "MD",
        "prefix": "",
        "suffix": "",
        "original_issue_date": "04/28/2001",
        "effective_date": "06/01/2026",
        "expiration_date": "07/31/2029",
        "city": "CHICAGO",
        "state": "IL",
        **changes,
    }


def _registry_candidate(**changes) -> dict:
    return {
        "npi": SYNTHETIC_NPI,
        "taxonomy_occurrence_checksum": 101,
        "license_number": "036000007",
        "license_state": "IL",
        "taxonomy": "207R00000X",
        "primary_taxonomy_switch": "Y",
        "joined_npi": SYNTHETIC_NPI,
        "entity_type_code": 1,
        "first_name": "Alex",
        "middle_name": "Morgan",
        "last_name": "Example",
        "suffix": "",
        "joined_taxonomy_code": "207R00000X",
        "taxonomy_grouping": "Allopathic & Osteopathic Physicians",
        **changes,
    }


def _tab1_html(languages: str = "Spanish, French, None reported", hospital: str = "Example Medical Center") -> str:
    header = (
        span("repProfileHeader_ctl00_ctl00_FormattedContactName", EDU_IDENTITY["display_name"])
        + span("repProfileHeader_ctl00_ctl00_FirstEffectiveDate", EDU_IDENTITY["original_issue_date"])
        + span("repProfileHeader_ctl00_ctl00_LicenseStatus", EDU_IDENTITY["license_status"])
        + span("repProfileHeader_ctl00_ctl00_ExpirationDate", EDU_IDENTITY["expiration_date"])
    )
    return f"""<html><body><form id="aspnetForm" method="post" action="ProfileDetails.aspx">
      <div id="{PREFIX}repProfileHeader_ctl00_ctl00_divProfileHeader">{header}</div>
      <a class="profile_tabs_selected" href="javascript:__doPostBack('ctl00$ctl00$MainContent$MainContentContainer$ProfileMenu','1')">Practice Info</a>
      <div id="{PREFIX}divSection1">{span("repSection1_ctl00_ctl00_LanguagesSpoken", languages)}</div>
      <div id="{PREFIX}divSection3">{span("repSection3_ctl00_ctl00_Hospital", hospital)}{span("repSection3_ctl00_ctl00_HospitalLocation", "Chicago, IL")}</div>
    </form></body></html>"""


def _tab4_html(
    board: str = "American Board of Internal Medicine", specialty: str = "Internal Medicine", year: str = "2018"
) -> str:
    header = (
        span("repProfileHeader_ctl00_ctl00_FormattedContactName", EDU_IDENTITY["display_name"])
        + span("repProfileHeader_ctl00_ctl00_FirstEffectiveDate", EDU_IDENTITY["original_issue_date"])
        + span("repProfileHeader_ctl00_ctl00_LicenseStatus", EDU_IDENTITY["license_status"])
        + span("repProfileHeader_ctl00_ctl00_ExpirationDate", EDU_IDENTITY["expiration_date"])
    )
    return f"""<html><body><form id="aspnetForm" method="post" action="ProfileDetails.aspx">
      <div id="{PREFIX}repProfileHeader_ctl00_ctl00_divProfileHeader">{header}</div>
      <a class="profile_tabs_selected" href="javascript:__doPostBack('ctl00$ctl00$MainContent$MainContentContainer$ProfileMenu','4')">Specialty Certification</a>
      <div id="{PREFIX}divSection1">{span("repSection1_ctl00_ctl00_BoardName", board)}{span("repSection1_ctl00_ctl00_Specialty", specialty)}{span("repSection1_ctl00_ctl00_CertificationYear", year)}</div>
    </form></body></html>"""


def test_indexed_roster_matches_and_ignores_historical_non_036_deceased():
    """Verify O(1) indexed roster parity and historical DECEASED non-036 isolation."""
    active_row = _roster_row()
    deceased_legacy = _roster_row(license_number="9900001", license_status="DECEASED", original_issue_date="04/28/2001")
    roster = parse_roster([active_row, deceased_legacy], evidence=_roster_evidence())
    roster_index = build_roster_index(roster)
    matched = match_profile_indexed(EDU_IDENTITY, roster_index)
    assert matched["status"] == "matched"
    assert matched["license_number"] == "036000007"
    # Verify exact parity against match_profile on clean active roster.
    clean_roster = parse_roster([active_row], evidence=_roster_evidence())
    assert (
        match_profile_indexed(EDU_IDENTITY, build_roster_index(clean_roster))["license_number"]
        == match_profile(EDU_IDENTITY, clean_roster)["license_number"]
    )


def test_tab1_and_tab4_extractors_parse_languages_privileges_and_certifications():
    """Verify strict HTML parsing for Practice Info (Tab 1) and Specialty Certification (Tab 4)."""
    tab1 = extract_practice_tab(_tab1_html())
    assert [item["language"] for item in tab1["languages"]] == ["Spanish", "French"]
    assert tab1["privileges"][0]["institution"] == "Example Medical Center"
    assert tab1["privileges"][0]["location"] == "Chicago, IL"

    tab4 = extract_certification_tab(_tab4_html())
    assert tab4["certifications"][0]["certifying_board"] == "American Board of Internal Medicine"
    assert tab4["certifications"][0]["specialty"] == "Internal Medicine"
    assert tab4["certifications"][0]["certification_year"] == 2018


def _build_projection_rows(run_id: str, facts: list[dict]) -> list[Mapping]:
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SNAPSHOT_SHA,
        "source": {
            "source_key": ILLINOIS_SOURCE_KEY,
            "source_kind": "state_regulator",
            "agency": AGENCY,
            "jurisdiction": "IL",
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SNAPSHOT_SHA,
        },
    }
    return [
        {
            **fact,
            "publication_source_key": ILLINOIS_SOURCE_KEY,
            "generation_id": run_id,
            "source_published_at": datetime(2026, 12, 20, 0, 0, 0),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "IL",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]


def test_bind_illinois_provider_and_compose_serving_profile():
    """Verify end-to-end binding across roster + tabs 1/3/4 and composition into public provider profile."""
    roster_ev = _roster_evidence()
    roster = parse_roster([_roster_row()], evidence=roster_ev)
    edu_html, tab1_html, tab4_html = profile_html(), _tab1_html(), _tab4_html()
    edu_evidence_by_field = {
        **evidence_for(edu_html),
        "run_id": roster_ev["run_id"],
        "artifact_id": roster_ev["artifact_id"],
    }
    tab1_evidence_by_field = {**edu_evidence_by_field, "content_sha256": hashlib.sha256(tab1_html.encode()).hexdigest()}
    tab4_evidence_by_field = {**edu_evidence_by_field, "content_sha256": hashlib.sha256(tab4_html.encode()).hexdigest()}

    bound_record, facts = bind_illinois_provider(
        roster["records"][0],
        roster_index=build_roster_index(roster),
        candidates=[_registry_candidate()],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=roster_ev,
        row_number=1,
        tab_captures={
            "tab1": (tab1_html, tab1_evidence_by_field),
            "tab3": (edu_html, edu_evidence_by_field),
            "tab4": (tab4_html, tab4_evidence_by_field),
        },
    )
    assert bound_record["match_status"] == "deterministic"
    assert bound_record["matched_npi"] == SYNTHETIC_NPI
    category_names = {fact["category"] for fact in facts}
    assert category_names == {"licenses", "education", "training", "languages", "privileges", "certifications"}
    assert all(fact["npi"] == SYNTHETIC_NPI for fact in facts)

    projection = _state_projection(
        SYNTHETIC_NPI, _build_projection_rows(roster_ev["run_id"], facts), source_key=ILLINOIS_SOURCE_KEY
    )
    assert projection is not None
    merged = merge_state_profile_projection(SYNTHETIC_NPI, None, projection)
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=merged, fhir_profile=None)
    assert composed is not None
    assert [lang_item["display"] for lang_item in composed["categories"]["languages"]["items"]] == [
        "French (fr)",
        "Spanish (es)",
    ]
    for category_name in ("privileges", "certifications", "education", "training", "licenses"):
        assert len(composed["categories"][category_name]["items"]) == 1


def test_illinois_control_and_worker_registration():
    """Verify control-plane, worker-spec, lifecycle, archive, and serving registrations."""
    assert "illinois-idfpr-profile" in control_imports._PROFILE_SOURCES
    assert "illinois-idfpr-profile" in control_imports._SINGLE_JOB_ADAPTERS
    assert "illinois-idfpr-profile" in control_imports._CANCELABLE_IMPORTERS
    assert control_imports._importer_family("illinois-idfpr-profile") == "provider"
    assert any(spec.queue == "arq:IllinoisIDFPRProfile" for spec in control_workers._START_WORKERS)
    assert process.IllinoisIDFPRProfile.max_jobs == 1
    assert control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.illinois_profile"] == "illinois-idfpr-profile"
    assert archive.SOURCES["illinois-idfpr-profile"] == ("illinois-idfpr", SCHEMA_VERSION, "IL")
    assert ILLINOIS_SOURCE_KEY in STATE_SOURCE_KEYS
    assert escape("x") == "x"


def test_illinois_license_normalization_and_valid_binding():
    """Verify IL 036 license normalization, middle-name compatibility, and Type-2 filtering."""
    assert normalize_il_license("036-000007") == "036000007"
    assert normalize_il_license("036.000007") == "036000007"
    assert normalize_il_license("36000007") == "036000007"
    assert normalize_il_license("36-000007") == "036000007"
    assert normalize_il_license("125000007") is None

    roster_by_field = {"first_name": "ALEX MORGAN", "middle": "", "last_name": "EXAMPLE", "suffix": "MD"}
    candidates = [
        _registry_candidate(license_number="036-000007", first_name="Alex", middle_name="M", suffix=""),
        _registry_candidate(
            license_number="036-000007",
            taxonomy_occurrence_checksum=102,
            first_name="Alex",
            middle_name="",
            taxonomy="390200000X",
            joined_taxonomy_code="390200000X",
            taxonomy_grouping="Student, Health Care",
        ),
        _registry_candidate(
            npi=1000000012,
            joined_npi=1000000012,
            entity_type_code=2,
            first_name=None,
            middle_name=None,
            last_name=None,
        ),
    ]
    decision = decide_registry_binding(roster_by_field, "036000007", candidates, snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA)
    assert decision["status"] == "deterministic"
    assert decision["npi"] == SYNTHETIC_NPI


def test_illinois_binding_rejects_conflicts_and_non_physicians():
    """Verify conflicting middle tokens, non-physician taxonomies, and org-only rows do not bind."""
    roster_by_field = {"first_name": "ALEX MORGAN", "middle": "", "last_name": "EXAMPLE", "suffix": "MD"}
    conflict = decide_registry_binding(
        roster_by_field,
        "036000007",
        [_registry_candidate(first_name="Alex", middle_name="R")],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
    )
    assert conflict["status"] == "identity_conflict"

    multi_middle_conflict = decide_registry_binding(
        {"first_name": "ALEX", "middle": "MORGAN R", "last_name": "EXAMPLE", "suffix": "MD"},
        "036000007",
        [_registry_candidate(first_name="Alex", middle_name="Morgan T")],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
    )
    assert multi_middle_conflict["status"] == "identity_conflict"

    non_md = decide_registry_binding(
        roster_by_field,
        "036000007",
        [_registry_candidate(taxonomy_grouping="Other Service Providers")],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
    )
    assert non_md["status"] == "identity_conflict"

    org_only = decide_registry_binding(
        roster_by_field,
        "036000007",
        [_registry_candidate(entity_type_code=2, first_name=None, last_name=None)],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
    )
    assert org_only["status"] == "unmatched"


def test_illinois_roster_dedup_and_normalized_candidate_index():
    """Verify duplicate Socrata rows per 036 license collapse cleanly and index normalizes hyphenated licenses."""
    row_a = _roster_row(lastmodifieddate="06/01/2026")
    row_b = _roster_row(lastmodifieddate="06/02/2026")
    roster = parse_roster([row_a, row_b], evidence=_roster_evidence())
    assert len(roster["records"]) == 2
    deduped = _dedupe_eligible_by_license(roster["records"])
    assert len(deduped) == 1
    assert len(deduped[0]["originals"]) == 2

    indexed = _index_candidates_by_license({"registry_rows": [_registry_candidate(license_number="036-000007")]})
    assert "036000007" in indexed
    assert len(indexed["036000007"]) == 1


def test_bind_illinois_provider_isolates_tab_parse_error():
    """Verify an unrecognized header span on Tab 3 records parse_error without dropping Tab 1/4 or license facts."""
    roster_ev = _roster_evidence()
    roster = parse_roster([_roster_row()], evidence=roster_ev)
    tab1_html, tab4_html = _tab1_html(), _tab4_html()
    bad_tab3_html = "<html><body><form><table><tr><td>malformed</td></tr></table></form></body></html>"
    base_evidence_by_field = {
        **evidence_for(bad_tab3_html),
        "run_id": roster_ev["run_id"],
        "artifact_id": roster_ev["artifact_id"],
    }
    tab1_evidence_by_field = {
        **base_evidence_by_field,
        "content_sha256": hashlib.sha256(tab1_html.encode()).hexdigest(),
    }
    tab4_evidence_by_field = {
        **base_evidence_by_field,
        "content_sha256": hashlib.sha256(tab4_html.encode()).hexdigest(),
    }

    bound_record, facts = bind_illinois_provider(
        roster["records"][0],
        roster_index=build_roster_index(roster),
        candidates=[_registry_candidate()],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=roster_ev,
        row_number=1,
        tab_captures={
            "tab1": (tab1_html, tab1_evidence_by_field),
            "tab3": (bad_tab3_html, base_evidence_by_field),
            "tab4": (tab4_html, tab4_evidence_by_field),
        },
    )
    assert bound_record["match_status"] == "deterministic"
    assert bound_record["match_evidence"]["tab_bridges"]["tab3"]["status"] == "parse_error"
    assert {fact["category"] for fact in facts} == {"licenses", "languages", "privileges", "certifications"}
