# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for the complete Illinois IDFPR profile pipeline, tabs, binding, and serving composition."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Mapping
from datetime import datetime
from html import escape
from pathlib import Path
from typing import Any, cast

import pytest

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
from process import illinois_profile as il_profile
from process import source_profile_result_archive as archive
from process.illinois_profile import _dedupe_eligible_by_license, _index_candidates_by_license, _matched_tab_licenses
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


def test_tab1_filters_noisy_language_and_retired_hospital_placeholders():
    """Verify Illinois Tab 1 drops non-language answers and retired hospital notices while fixing casing."""
    tab1 = extract_practice_tab(
        _tab1_html(
            languages="No, English Only, sPANISH, ASL, AMERICAN SIGN LANGUAGE (ASL), Spanish - no other languages",
            hospital="Retired from active practice",
        )
    )
    assert [item["language"] for item in tab1["languages"]] == [
        "Spanish",
        "American Sign Language",
        "American Sign Language (ASL)",
        "Spanish - no other languages",
    ]
    assert tab1["privileges"] == []


def _matched_tabs_plan(tmp_path: Path) -> tuple[il_profile._RunPlan, list[tuple[int, dict[str, Any]]]]:
    roster_ev = _roster_evidence()
    roster = parse_roster(
        [
            _roster_row(license_number="036000007"),
            _roster_row(license_number="036000008", first_name="JORDAN", last_name="SAMPLE"),
            _roster_row(license_number="036000009", first_name="TAYLOR", last_name="UNMATCHED"),
        ],
        evidence=roster_ev,
    )
    eligible_records = _dedupe_eligible_by_license(roster["records"])
    candidates_by_license = _index_candidates_by_license(
        {
            "registry_rows": [
                _registry_candidate(license_number="036000007"),
                _registry_candidate(
                    npi=1000000012,
                    joined_npi=1000000012,
                    license_number="036000008",
                    first_name="Jordan",
                    middle_name="Morgan",
                    last_name="Sample",
                ),
            ]
        }
    )
    eligible_licenses = _matched_tab_licenses(eligible_records, candidates_by_license, SYNTHETIC_SNAPSHOT_SHA)
    assert eligible_licenses == frozenset({"036000007", "036000008"})
    plan = il_profile._RunPlan(
        directory=tmp_path,
        resume_dir=None,
        eligible_records=eligible_records,
        roster_index=build_roster_index(roster),
        roster_evidence=roster_ev,
        snapshot={"registry_rows": []},
        skip_profile_tabs=False,
        matched_only_tabs=True,
        tab_eligible_licenses=eligible_licenses,
    )
    return plan, [(idx + 1, rec) for idx, rec in enumerate(eligible_records)]


@pytest.mark.asyncio
async def test_fetch_chunk_tabs_isolates_sessions_and_respects_matched_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    """Verify concurrent tab fetches never share one session simultaneously and matched_only_tabs skips unmatched."""
    plan, chunk_items = _matched_tabs_plan(tmp_path)
    active_sessions: set[str] = set()
    captured_licenses: list[str] = []

    async def _fake_acquire(session: Any, destination: Path, **kwargs: Any) -> dict[str, tuple[str, dict[str, Any]]]:
        del destination
        assert session not in active_sessions
        active_sessions.add(session)
        try:
            await asyncio.sleep(0.01)
            captured_licenses.append(kwargs["license_number"])
            return {"tab1": ("<html></html>", {"session": session})}
        finally:
            active_sessions.remove(session)

    async def _noop_cancel(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(il_profile.acquisition, "acquire_provider_tabs", _fake_acquire)
    monkeypatch.setattr(il_profile, "raise_if_cancelled", _noop_cancel)

    session_pool: asyncio.Queue[Any] = asyncio.Queue()
    session_pool.put_nowait("session-1")
    session_pool.put_nowait("session-2")
    captured_tabs = await il_profile._fetch_chunk_tabs(
        {}, {"run_id": "test-run"}, session_pool, plan, chunk_items, run_id="r1"
    )
    assert sorted(captured_licenses) == ["036000007", "036000008"]
    assert captured_tabs[0] and captured_tabs[1]
    assert captured_tabs[2] == {}
    assert session_pool.qsize() == 2


class _FakeHttpResponse:
    def __init__(self, status: int, text: str = "", url: str = "https://example.invalid/profile") -> None:
        self.status = status
        self._text = text
        self.url = url

    async def __aenter__(self) -> _FakeHttpResponse:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    async def text(self, **_kwargs: Any) -> str:
        return self._text


class _FakeCookieJar:
    def __init__(self) -> None:
        self.clears = 0

    def clear(self) -> None:
        self.clears += 1


class _FakeStatusSession:
    def __init__(self, statuses: list[int]) -> None:
        self._statuses = list(statuses)
        self.calls = 0
        self.cookie_jar = _FakeCookieJar()

    def get(self, url: str, **_kwargs: Any) -> _FakeHttpResponse:
        self.calls += 1
        return _FakeHttpResponse(self._statuses.pop(0), url=url)


@pytest.mark.asyncio
async def test_fetch_provider_tabs_retries_503_and_stops_on_404(monkeypatch: pytest.MonkeyPatch):
    """Verify transient 503 responses retry up to the bound while ordinary 404 responses do not retry."""

    async def _fast_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr(il_profile.acquisition.asyncio, "sleep", _fast_sleep)

    transient_session = _FakeStatusSession([503, 503, 503])
    assert (
        await il_profile.acquisition._fetch_provider_tabs_with_retry(
            cast(Any, transient_session),
            first_name="ALEX",
            last_name="EXAMPLE",
            city="CHICAGO",
            target_display_name="ALEX EXAMPLE",
            target_issue_date_mdy="04/28/2001",
        )
        is None
    )
    assert transient_session.calls == il_profile.acquisition.TAB_FETCH_MAX_ATTEMPTS
    assert transient_session.cookie_jar.clears == il_profile.acquisition.TAB_FETCH_MAX_ATTEMPTS

    not_found_session = _FakeStatusSession([404])
    assert (
        await il_profile.acquisition._fetch_provider_tabs_with_retry(
            cast(Any, not_found_session),
            first_name="ALEX",
            last_name="EXAMPLE",
            city="CHICAGO",
            target_display_name="ALEX EXAMPLE",
            target_issue_date_mdy="04/28/2001",
        )
        is None
    )
    assert not_found_session.calls == 1
