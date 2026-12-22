# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and pipeline tests for the Alabama ALBME physician profile importer."""

from __future__ import annotations

from collections.abc import AsyncIterator, Mapping
from dataclasses import replace
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import click
import pytest

import process
from api import control_imports, control_workers
from api.provider_profile import compose_provider_profile
from api.provider_profile_states import (
    ALABAMA_SOURCE_KEY,
    STATE_SOURCE_KEYS,
    _state_projection,
    merge_state_profile_projection,
)
from process import alabama_profile as al_profile
from process import alabama_profile_acquisition as al_acq
from process import control_lifecycle
from process import socrata_profile_runner as runner
from process import source_profile_result_archive as archive
from process.alabama_profile_rows import (
    AGENCY,
    ALABAMA_ROSTER_CONFIG,
    COVERAGE_SCOPE,
    SCHEMA_VERSION,
    bind_alabama_provider,
    build_al_canonical_license,
    build_alabama_binding_context,
    normalize_al_bare_digits,
    normalize_al_typed_license,
    parse_alabama_roster,
)
from process.alabama_profile_store import CATEGORIES

SYNTHETIC_NPI = 1000000004
SYNTHETIC_ALT_NPI = 1000000012
SYNTHETIC_SNAPSHOT_SHA = "c" * 64
SYNTHETIC_FORM_HTML = (
    '<!DOCTYPE html><html><body><form method="post" action="./roster.aspx" id="Form1">'
    '<input type="hidden" name="__VIEWSTATE" value="synthetic-state" />'
    '<input type="hidden" name="__EVENTVALIDATION" value="synthetic-val" />'
    '<input type="submit" name="ctl00$Content$btnSubmit" value="Get Roster" />'
    "</form></body></html>"
)


class _StreamingContent:
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = list(chunks)
        self.chunks_read = 0

    async def iter_chunked(self, _chunk_size: int) -> AsyncIterator[bytes]:
        for piece in self._chunks:
            self.chunks_read += 1
            yield piece


class _FakeStreamResponse:
    def __init__(
        self,
        status: int,
        chunks: list[bytes],
        *,
        content_type: str = "text/csv",
        retry_after: str | None = None,
    ) -> None:
        self.status = status
        self.headers = {"Content-Type": content_type}
        if retry_after is not None:
            self.headers["Retry-After"] = retry_after
        self.content = _StreamingContent(chunks)

    async def __aenter__(self) -> _FakeStreamResponse:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None


class _FakeAlabamaSession:
    def __init__(
        self,
        get_responses: list[_FakeStreamResponse],
        post_responses: list[_FakeStreamResponse],
    ) -> None:
        self._get_responses = list(get_responses)
        self._post_responses = list(post_responses)
        self.posted_forms: list[dict[str, str]] = []

    async def __aenter__(self) -> _FakeAlabamaSession:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    def get(self, _url: str) -> _FakeStreamResponse:
        return self._get_responses.pop(0)

    def post(self, _url: str, *, data: dict[str, str], headers: dict[str, str]) -> _FakeStreamResponse:
        del headers
        self.posted_forms.append(dict(data))
        return self._post_responses.pop(0)


def _roster_evidence() -> dict[str, Any]:
    return {
        "run_id": "synthetic-al-run",
        "artifact_id": "synthetic-al-artifact",
        "source_url": "https://dashboard.albme.gov/Verification/roster.aspx",
        "downloaded_at": "2026-12-21T00:00:00+00:00",
        "content_sha256": "a" * 64,
        "page_count": 1,
        "page_hashes": ["a" * 64],
    }


def _al_row(**changes: Any) -> dict[str, str]:
    base_by_field = {
        "LAST NAME": "EXAMPLE",
        "MIDDLE NAME": "MORGAN",
        "FIRST NAME": "ALEX",
        "SUFFIX": "",
        "LICENSE TYPE": "MD",
        "LICENSE SUBTYPE": "FULL UNRESTRICTED MD",
        "SUPERVISING PHYSICIAN": "",
        "CRNP/CNM": "",
        "LICENSE SUFFIX": "",
        "LICENSE STATUS": "ACTIVE",
        "LICENSE NUMBER": "12345",
        "ISSUE DATE": "07/15/2018",
        "EXPIRATION DATE": "12/31/2027",
        "PUBLIC ACTIONS?": "NO",
        "MEDICAL SCHOOL": "EXAMPLE UNIVERSITY SCHOOL OF MEDICINE",
        "MEDICAL SCHOOL ASSOCIATED DATE": "05/20/2014",
        "SPECIALTY/TYPE OF PRACTICE": "INTERNAL MEDICINE",
        "SCHEDULES": "",
    }
    return {**base_by_field, **{key: str(val) for key, val in changes.items()}}


def _al_candidate(**changes: Any) -> dict[str, Any]:
    return {
        "npi": SYNTHETIC_NPI,
        "taxonomy_occurrence_checksum": 401,
        "license_number": "MD.12345",
        "license_state": "AL",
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


def _al_projection_rows(run_id: str, facts: list[dict[str, Any]]) -> list[Mapping[str, Any]]:
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SNAPSHOT_SHA,
        "source": {
            "source_key": ALABAMA_SOURCE_KEY,
            "source_kind": "state_regulator",
            "agency": AGENCY,
            "jurisdiction": "AL",
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SNAPSHOT_SHA,
        },
    }
    return [
        {
            **fact,
            "publication_source_key": ALABAMA_SOURCE_KEY,
            "generation_id": run_id,
            "source_published_at": datetime(2026, 12, 21, 0, 0, 0),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "AL",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]


def test_normalize_al_licenses_and_bare_digits():
    """Verify AL typed license normalization across MD, DO, Limited suffixes, and bare digits."""
    assert build_al_canonical_license("MD", "012345", "") == "MD.12345"
    assert build_al_canonical_license("DO", "4567", "") == "DO.4567"
    assert build_al_canonical_license("L", "8910", "R") == "L.8910R"
    assert build_al_canonical_license("PA", "1234", "") is None
    assert build_al_canonical_license("MD", "0", "") is None

    assert normalize_al_typed_license("MD.12345") == "MD.12345"
    assert normalize_al_typed_license("M.D. 012345") == "MD.12345"
    assert normalize_al_typed_license("DO-4567") == "DO.4567"
    assert normalize_al_typed_license("D.O.4567") == "DO.4567"
    assert normalize_al_typed_license("L.8910R") == "L.8910R"
    assert normalize_al_typed_license("AL MD 12345") == "MD.12345"
    assert normalize_al_typed_license("12345") is None

    assert normalize_al_bare_digits("012345") == "12345"
    assert normalize_al_bare_digits("4567") == "4567"
    assert normalize_al_bare_digits("0") is None
    assert normalize_al_bare_digits("9") is None


def test_parse_alabama_roster_filters_types_and_never_defaults_empty_status():
    """Verify AL parser retains active MD/DO/L rows and rejects empty, revoked, or PA rows."""
    raw_rows = [
        _al_row(**{"LICENSE TYPE": "MD", "LICENSE NUMBER": "12345", "LICENSE STATUS": "ACTIVE"}),
        _al_row(**{"LICENSE TYPE": "DO", "LICENSE NUMBER": "4567", "LICENSE STATUS": "ACTIVE - PROBATION"}),
        _al_row(**{"LICENSE TYPE": "L", "LICENSE NUMBER": "8910", "LICENSE SUFFIX": "R", "LICENSE STATUS": "ACTIVE"}),
        _al_row(**{"LICENSE TYPE": "MD", "LICENSE NUMBER": "22222", "LICENSE STATUS": ""}),
        _al_row(**{"LICENSE TYPE": "MD", "LICENSE NUMBER": "33333", "LICENSE STATUS": "REVOKED"}),
        _al_row(**{"LICENSE TYPE": "PA", "LICENSE NUMBER": "44444", "LICENSE STATUS": "ACTIVE"}),
    ]
    parsed = parse_alabama_roster(raw_rows, evidence=_roster_evidence())
    assert [entry["identity"]["license_number"] for entry in parsed] == ["DO.4567", "L.8910R", "MD.12345"]


def _cms_education_projection_by_field() -> dict[str, Any]:
    return {
        "profile": {
            "schema_version": "provider-profile/v1",
            "npi": SYNTHETIC_NPI,
            "sources": [{"source_key": "cms-doctors", "source_kind": "federal_cms"}],
            "categories": {
                "education": {
                    "availability": "available",
                    "items": [
                        {
                            "type": "education_history",
                            "display": "Example University School of Medicine — 2014",
                            "value": {"institution": "Example University School of Medicine", "graduation_year": 2014},
                            "sensitive": False,
                            "public_default": True,
                            "source_kinds": ["federal_cms"],
                            "source_ids": ["cms-doctors"],
                            "source_record_ids": ["cms-doctors:synthetic-1"],
                            "assertion_type": "cms_reported",
                            "verification_status": "cms_published",
                        }
                    ],
                }
            },
            "important_context": [],
        }
    }


def test_bind_al_education_and_actions():
    """Verify AL education uses institution for corroboration and withholds disciplinary flags."""
    evidence = _roster_evidence()
    parsed = parse_alabama_roster(
        [
            _al_row(
                **{
                    "LAST NAME": "EXAMPLE JR.",
                    "SUFFIX": "JR.",
                    "LICENSE STATUS": "ACTIVE - PROBATION",
                    "PUBLIC ACTIONS?": "YES",
                    "MEDICAL SCHOOL": "EXAMPLE UNIVERSITY SCHOOL OF MEDICINE",
                    "MEDICAL SCHOOL ASSOCIATED DATE": "05/20/2014",
                    "SPECIALTY/TYPE OF PRACTICE": "INTERNAL MEDICINE",
                }
            )
        ],
        evidence=evidence,
    )
    context = build_alabama_binding_context(
        {"registry_rows": [_al_candidate(last_name="Example", suffix="Jr.")]}, parsed
    )
    source_record, facts = bind_alabama_provider(
        parsed[0],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert source_record["match_status"] == "deterministic"
    assert source_record["matched_npi"] == SYNTHETIC_NPI
    assert {fact["category"] for fact in facts} == {"licenses", "education", "specialties", "regulatory_actions"}
    license_fact = next(fact for fact in facts if fact["category"] == "licenses")
    assert license_fact["value_json"]["status"] == "ACTIVE"
    assert "probation" not in license_fact["display"].casefold()
    education_fact = next(fact for fact in facts if fact["category"] == "education")
    assert education_fact["value_json"]["institution"] == "EXAMPLE UNIVERSITY SCHOOL OF MEDICINE"
    assert "school_name" not in education_fact["value_json"]
    assert education_fact["value_json"]["graduation_date"] == "2014-05-20"
    assert education_fact["value_json"]["graduation_year"] == 2014
    specialty_fact = next(fact for fact in facts if fact["category"] == "specialties")
    assert specialty_fact["value_json"] == {"text": "INTERNAL MEDICINE"}
    assert specialty_fact["verification_status"] == "not_independently_verified"
    action_fact = next(fact for fact in facts if fact["category"] == "regulatory_actions")
    assert action_fact["sensitive"] is True and action_fact["public_default"] is False

    projection = _state_projection(
        SYNTHETIC_NPI, _al_projection_rows(evidence["run_id"], facts), source_key=ALABAMA_SOURCE_KEY
    )
    assert projection is not None
    merged = merge_state_profile_projection(SYNTHETIC_NPI, _cms_education_projection_by_field(), projection)
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=merged, fhir_profile=None)
    assert composed is not None
    assert composed["categories"]["education"]["items"][0]["corroborated_fields"] == [
        "institution",
        "graduation_year",
    ]
    assert "probation" not in str(composed).casefold()
    assert composed["categories"].get("regulatory_actions", {}).get("items", []) == []


def test_bind_al_tier2_bare_digits():
    """Verify unique bare digits bind, colliding bare digits hold, and 2-digit dates are not guessed."""
    evidence = _roster_evidence()
    parsed = parse_alabama_roster(
        [
            _al_row(**{"LICENSE TYPE": "MD", "LICENSE NUMBER": "23456", "MEDICAL SCHOOL ASSOCIATED DATE": "8/78-5/82"}),
            _al_row(**{"LICENSE TYPE": "MD", "LICENSE NUMBER": "5555", "FIRST NAME": "Pat", "LAST NAME": "Collision"}),
            _al_row(**{"LICENSE TYPE": "DO", "LICENSE NUMBER": "5555", "FIRST NAME": "Sam", "LAST NAME": "Other"}),
        ],
        evidence=evidence,
    )
    candidates = [
        _al_candidate(license_number="23456"),
        _al_candidate(
            npi=SYNTHETIC_ALT_NPI,
            joined_npi=SYNTHETIC_ALT_NPI,
            license_number="5555",
            first_name="Pat",
            middle_name="Morgan",
            last_name="Collision",
        ),
    ]
    context = build_alabama_binding_context({"registry_rows": candidates}, parsed)
    by_lic = {entry["identity"]["license_number"]: entry for entry in parsed}

    md_rec, md_facts = bind_alabama_provider(
        by_lic["MD.23456"],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert md_rec["match_status"] == "deterministic"
    assert md_rec["match_evidence"]["registry_binding"]["method"] == "al_bare_digit_unique_name"
    edu_fact = next(fact for fact in md_facts if fact["category"] == "education")
    assert edu_fact["value_json"] == {"institution": "EXAMPLE UNIVERSITY SCHOOL OF MEDICINE"}

    colliding_rec, _ = bind_alabama_provider(
        by_lic["MD.5555"],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=2,
    )
    assert colliding_rec["match_status"] == "unmatched"


def test_bind_al_limited_resident_grouping():
    """Verify Alabama Limited (L) licenses bind against Student, Health Care taxonomy rows."""
    evidence = _roster_evidence()
    parsed = parse_alabama_roster(
        [
            _al_row(
                **{
                    "LICENSE TYPE": "L",
                    "LICENSE NUMBER": "8910",
                    "LICENSE SUFFIX": "R",
                    "LICENSE SUBTYPE": "LIMITED MD",
                    "FIRST NAME": "Taylor",
                    "MIDDLE NAME": "",
                    "LAST NAME": "Resident",
                }
            )
        ],
        evidence=evidence,
    )
    limited_candidate = _al_candidate(
        npi=SYNTHETIC_ALT_NPI,
        joined_npi=SYNTHETIC_ALT_NPI,
        license_number="L.8910R",
        first_name="Taylor",
        middle_name="",
        last_name="Resident",
        taxonomy="390200000X",
        joined_taxonomy_code="390200000X",
        taxonomy_grouping="Student, Health Care",
    )
    context = build_alabama_binding_context({"registry_rows": [limited_candidate]}, parsed)
    lim_rec, _ = bind_alabama_provider(
        parsed[0],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert lim_rec["match_status"] == "deterministic"
    assert lim_rec["matched_npi"] == SYNTHETIC_ALT_NPI


@pytest.mark.asyncio
async def test_acquire_alabama_roster_streaming(tmp_path: Path, monkeypatch):
    """Verify valid Alabama form+CSV acquisition and bounded chunked streaming enforcement."""
    csv_header = ",".join(sorted(ALABAMA_ROSTER_CONFIG.required_columns))
    csv_values = ",".join(
        [
            "12/31/2027",
            "ALEX",
            "07/15/2018",
            "EXAMPLE",
            "12345",
            "ACTIVE",
            "MD",
            "EXAMPLE UNIVERSITY SCHOOL OF MEDICINE",
            "05/20/2014",
            "NO",
            "INTERNAL MEDICINE",
        ]
    )
    csv_bytes = f"{csv_header}\n{csv_values}\n".encode()
    valid_session = _FakeAlabamaSession(
        [_FakeStreamResponse(200, [SYNTHETIC_FORM_HTML.encode()], content_type="text/html")],
        [_FakeStreamResponse(200, [csv_bytes[:40], csv_bytes[40:]], content_type="application/vnd.ms-excel")],
    )
    monkeypatch.setattr(al_acq.aiohttp, "ClientSession", lambda **kwargs: valid_session)
    ok_dir = tmp_path / "ok"
    ok_dir.mkdir()
    acquired_rows, evidence_by_field = await al_acq.acquire_alabama_roster_csv(
        ok_dir,
        ALABAMA_ROSTER_CONFIG,
        run_id="run-al-ok",
        artifact_id="art-al-ok",
    )
    assert len(acquired_rows) == 1
    assert valid_session.posted_forms[0]["ctl00$Content$btnSubmit"] == "Get Roster"
    assert evidence_by_field["page_count"] == 1

    oversized_dir = tmp_path / "oversized"
    oversized_dir.mkdir()
    oversized_stream = _FakeStreamResponse(
        200,
        [b"A" * 64, b"B" * 64, b"C" * 64],
        content_type="application/vnd.ms-excel",
    )
    oversized_session = _FakeAlabamaSession(
        [_FakeStreamResponse(200, [SYNTHETIC_FORM_HTML.encode()], content_type="text/html")],
        [oversized_stream],
    )
    monkeypatch.setattr(al_acq.aiohttp, "ClientSession", lambda **kwargs: oversized_session)
    tight_config = replace(ALABAMA_ROSTER_CONFIG, max_total_bytes=100)
    with pytest.raises(RuntimeError, match="alabama_profile_size_invalid"):
        await al_acq.acquire_alabama_roster_csv(
            oversized_dir,
            tight_config,
            run_id="run-al-big",
            artifact_id="art-al-big",
        )
    assert oversized_stream.content.chunks_read == 2


@pytest.mark.asyncio
async def test_acquire_alabama_rejects_error_html(tmp_path: Path, monkeypatch):
    """Verify Alabama acquisition raises unrecognized_document on maintenance or HTML error pages."""
    maint_dir = tmp_path / "maint"
    maint_dir.mkdir()
    maintenance_session = _FakeAlabamaSession(
        [_FakeStreamResponse(200, [b"<html><body>Scheduled Maintenance</body></html>"], content_type="text/html")],
        [],
    )
    monkeypatch.setattr(al_acq.aiohttp, "ClientSession", lambda **kwargs: maintenance_session)
    with pytest.raises(ValueError, match="alabama_profile_unrecognized_document"):
        await al_acq.acquire_alabama_roster_csv(
            maint_dir,
            ALABAMA_ROSTER_CONFIG,
            run_id="run-al-maint",
            artifact_id="art-al-maint",
        )

    post_html_dir = tmp_path / "post_html"
    post_html_dir.mkdir()
    post_html_session = _FakeAlabamaSession(
        [_FakeStreamResponse(200, [SYNTHETIC_FORM_HTML.encode()], content_type="text/html")],
        [_FakeStreamResponse(200, [b"<!DOCTYPE html><html><body>Error</body></html>"], content_type="text/html")],
    )
    monkeypatch.setattr(al_acq.aiohttp, "ClientSession", lambda **kwargs: post_html_session)
    with pytest.raises(ValueError, match="alabama_profile_unrecognized_document"):
        await al_acq.acquire_alabama_roster_csv(
            post_html_dir,
            ALABAMA_ROSTER_CONFIG,
            run_id="run-al-post-html",
            artifact_id="art-al-post-html",
        )


def test_alabama_control_worker_archive_and_cli_registration():
    """Verify AL control-plane, worker-spec, lifecycle, archive, serving, and CLI wiring."""
    assert "alabama-albme-profile" in control_imports._PROFILE_SOURCES
    assert "alabama-albme-profile" in control_imports._SINGLE_JOB_ADAPTERS
    assert "alabama-albme-profile" in control_imports._CANCELABLE_IMPORTERS
    assert control_imports._importer_family("alabama-albme-profile") == "provider"
    assert any(spec.queue == "arq:AlabamaALBMEProfile" for spec in control_workers._START_WORKERS)
    assert process.AlabamaALBMEProfile.max_jobs == 1
    assert control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.alabama_profile"] == "alabama-albme-profile"
    assert archive.SOURCES["alabama-albme-profile"] == ("alabama-albme", SCHEMA_VERSION, "AL")
    assert ALABAMA_SOURCE_KEY in STATE_SOURCE_KEYS
    assert al_profile.alabama_albme_profile.callback is not None
    with pytest.raises(click.UsageError):
        al_profile.alabama_albme_profile.callback()


async def _noop_async(*_args, **_kwargs) -> None:
    return None


async def _return_none_async(*_args, **_kwargs) -> None:
    return None


@pytest.mark.asyncio
async def test_alabama_import_profiles_orchestrates_end_to_end(tmp_path: Path, monkeypatch):
    """Verify Alabama import_profiles stages records, facts, and manifest through shared runner."""
    monkeypatch.setenv("HLTHPRT_AL_ALBME_ARTIFACT_ROOT", str(tmp_path))
    monkeypatch.setattr(runner, "ensure_tables", _noop_async)
    monkeypatch.setattr(al_profile.store, "read_publication", _return_none_async)
    monkeypatch.setattr(al_profile.store, "claim_run", _noop_async)
    monkeypatch.setattr(al_profile.store, "update_run", _noop_async)
    monkeypatch.setattr(al_profile.store, "retain_source_history", _noop_async)
    monkeypatch.setattr(runner, "_emit_progress", lambda *args, **kwargs: None)

    captured_batches: list[tuple[int, int]] = []

    async def _fake_snapshot(state_code: str, schema: str, progress) -> dict[str, Any]:
        assert state_code == "AL"
        await progress(1, 1)
        return {
            "schema_version": "al-nppes-retained-snapshot/v1",
            "coverage_scope": "all_current_literal_al_license_occurrences",
            "source_schema": schema,
            "source_state": "AL",
            "row_count": 1,
            "registry_rows": [_al_candidate()],
        }

    async def _fake_acquire(directory: Path, config, *, run_id: str, artifact_id: str, checkpoint=None):
        del directory, config
        if checkpoint is not None:
            await checkpoint()
        return [_al_row()], {**_roster_evidence(), "run_id": run_id, "artifact_id": artifact_id}

    async def _fake_persist(source_records: list[dict[str, Any]], retained_facts: list[dict[str, Any]]) -> None:
        captured_batches.append((len(source_records), len(retained_facts)))

    async def _fake_complete(ctx, task, run_by_field, metrics_by_name) -> dict[str, Any]:
        del ctx, task
        return {"run_id": run_by_field["run_id"], "status": "completed", "metrics": metrics_by_name}

    monkeypatch.setattr(runner, "capture_state_npi_snapshot", _fake_snapshot)
    monkeypatch.setattr(runner, "_persist_batch", _fake_persist)
    monkeypatch.setattr(runner, "_upsert_rows", _noop_async)
    monkeypatch.setattr(
        al_profile,
        "RUNNER_CONFIG",
        replace(
            al_profile.RUNNER_CONFIG,
            acquire_rows_fn=_fake_acquire,
            completion=SimpleNamespace(reconcile_failed_control_runs=_noop_async, complete_run=_fake_complete),
        ),
    )

    completed = await al_profile.import_profiles({}, {"run_id": "run_al_test", "max_providers": 1})
    assert completed["status"] == "completed"
    assert completed["metrics"]["responses"] == 1
    assert completed["metrics"]["facts"] == 3
    assert captured_batches == [(1, 3)]


def test_al_prefixed_and_retired_collision():
    """Verify explicit prefixed match ignores other-NPI bare rows and retired raw rows block bare fallback."""
    evidence = _roster_evidence()
    parsed = parse_alabama_roster(
        [
            _al_row(**{"LICENSE TYPE": "MD", "LICENSE NUMBER": "12345", "FIRST NAME": "ALEX", "LAST NAME": "EXAMPLE"}),
            _al_row(**{"LICENSE TYPE": "MD", "LICENSE NUMBER": "3500", "LICENSE STATUS": "INACTIVE"}),
            _al_row(**{"LICENSE TYPE": "DO", "LICENSE NUMBER": "3500", "FIRST NAME": "PAT", "LAST NAME": "ACTIVE"}),
        ],
        evidence=evidence,
    )
    candidates = [
        _al_candidate(npi=SYNTHETIC_NPI, joined_npi=SYNTHETIC_NPI, license_number="MD.12345"),
        _al_candidate(
            npi=SYNTHETIC_NPI, joined_npi=SYNTHETIC_NPI, taxonomy_occurrence_checksum=402, license_number="12345"
        ),
        _al_candidate(
            npi=SYNTHETIC_ALT_NPI,
            joined_npi=SYNTHETIC_ALT_NPI,
            license_number="12345",
            first_name="Other",
            last_name="Person",
        ),
        _al_candidate(
            npi=SYNTHETIC_ALT_NPI,
            joined_npi=SYNTHETIC_ALT_NPI,
            taxonomy_occurrence_checksum=403,
            license_number="3500",
            first_name="Pat",
            middle_name="Morgan",
            last_name="Active",
        ),
    ]
    context = build_alabama_binding_context({"registry_rows": candidates}, parsed)
    by_lic = {entry["identity"]["license_number"]: entry for entry in parsed}

    md_rec, _ = bind_alabama_provider(
        by_lic["MD.12345"],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert md_rec["match_status"] == "deterministic"
    assert md_rec["matched_npi"] == SYNTHETIC_NPI

    do_rec, _ = bind_alabama_provider(
        by_lic["DO.3500"],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=2,
    )
    assert do_rec["match_status"] == "unmatched"


def test_al_multi_occurrence_and_placeholder_schools():
    """Verify multi-occurrence conditional flag order independence and placeholder school skipping."""
    evidence = _roster_evidence()
    parsed = parse_alabama_roster(
        [
            _al_row(
                **{
                    "LICENSE NUMBER": "44556",
                    "LICENSE STATUS": "ACTIVE",
                    "MEDICAL SCHOOL": "Not Available",
                }
            ),
            _al_row(
                **{
                    "LICENSE NUMBER": "44556",
                    "LICENSE STATUS": "ACTIVE - PROBATION",
                    "MEDICAL SCHOOL": "EXAMPLE UNIVERSITY SCHOOL OF MEDICINE",
                }
            ),
            _al_row(
                **{
                    "LICENSE NUMBER": "44557",
                    "LICENSE STATUS": "ACTIVE",
                    "MEDICAL SCHOOL": "Unspecified",
                    "SPECIALTY/TYPE OF PRACTICE": "Not Applicable",
                }
            ),
        ],
        evidence=evidence,
    )
    context = build_alabama_binding_context({"registry_rows": []}, parsed)
    by_lic = {entry["identity"]["license_number"]: entry for entry in parsed}

    _, multi_facts = bind_alabama_provider(
        by_lic["MD.44556"],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    lic_fact = next(fact for fact in multi_facts if fact["category"] == "licenses")
    assert lic_fact["value_json"]["status"] == "ACTIVE"
    assert "conditional_status_sanitized" in lic_fact["source_json"]["quality_flags"]
    edu_fact = next(fact for fact in multi_facts if fact["category"] == "education")
    assert edu_fact["value_json"]["institution"] == "EXAMPLE UNIVERSITY SCHOOL OF MEDICINE"

    _, placeholder_facts = bind_alabama_provider(
        by_lic["MD.44557"],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=2,
    )
    assert [fact["category"] for fact in placeholder_facts] == ["licenses"]


def test_al_form_scoping_and_encoding():
    """Verify form hidden-field scoping, cp1252/BOM decoding, and NUL byte rejection."""
    scoped_html = (
        '<form action="/search"><input type="hidden" name="decoy" value="bad" /></form>'
        '<form action=""><input type="hidden" name="__VIEWSTATE" value="real-state" />'
        '<input type="submit" name="ctl00$Content$btnSubmit" value="Get Roster" /></form>'
    )
    fields_by_name = al_acq.extract_alabama_form_fields(scoped_html)
    assert fields_by_name["__VIEWSTATE"] == "real-state"
    assert "decoy" not in fields_by_name

    assert al_acq._decode_text_bytes(b"\xef\xbb\xbfLAST NAME\n", error_prefix="alabama_profile") == "LAST NAME\n"
    assert al_acq._decode_text_bytes(b"REN\xc9 SCHOOL\n", error_prefix="alabama_profile") == "RENÉ SCHOOL\n"
    with pytest.raises(ValueError, match="alabama_profile_unrecognized_document"):
        al_acq._decode_text_bytes(b"MD\x0012345", error_prefix="alabama_profile")


@pytest.mark.asyncio
async def test_al_retry_after_and_form_bounds(tmp_path: Path, monkeypatch):
    """Verify Retry-After delay clamping (numeric and HTTP-date) and bounded 2 MiB form reads."""
    assert al_acq._retry_delay_seconds("5", 1) == 5.0
    assert al_acq._retry_delay_seconds("120", 1) == 30.0
    assert al_acq._retry_delay_seconds("0.1", 2) == 1.0
    assert al_acq._retry_delay_seconds("Thu, 01 Jan 2099 00:00:00 GMT", 1) == 30.0

    sleeps: list[float] = []

    async def _record_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(al_acq.asyncio, "sleep", _record_sleep)
    csv_header = ",".join(sorted(ALABAMA_ROSTER_CONFIG.required_columns))
    csv_line = "12/31/2027,ALEX,07/15/2018,EXAMPLE,12345,ACTIVE,MD,REN\xc9 SCHOOL,05/20/2014,NO,INTERNAL MEDICINE"
    cp1252_csv = f"{csv_header}\n{csv_line}\n".encode("cp1252")
    retry_session = _FakeAlabamaSession(
        [
            _FakeStreamResponse(429, [b"slow down"], content_type="text/plain", retry_after="4"),
            _FakeStreamResponse(200, [SYNTHETIC_FORM_HTML.encode()], content_type="text/html"),
        ],
        [
            _FakeStreamResponse(503, [b"busy"], content_type="text/plain", retry_after="7"),
            _FakeStreamResponse(200, [cp1252_csv], content_type="application/vnd.ms-excel"),
        ],
    )
    monkeypatch.setattr(al_acq.aiohttp, "ClientSession", lambda **kwargs: retry_session)
    retry_dir = tmp_path / "retry"
    retry_dir.mkdir()
    acquired_rows, _ = await al_acq.acquire_alabama_roster_csv(
        retry_dir,
        ALABAMA_ROSTER_CONFIG,
        run_id="run-al-retry",
        artifact_id="art-al-retry",
    )
    assert sleeps == [4.0, 7.0]
    assert acquired_rows[0]["MEDICAL SCHOOL"] == "RENÉ SCHOOL"

    oversized_dir = tmp_path / "oversized_form"
    oversized_dir.mkdir()
    oversized_form = _FakeStreamResponse(200, [b"X" * 64, b"Y" * 64, b"Z" * 64], content_type="text/html")
    monkeypatch.setattr(al_acq, "MAX_FORM_HTML_BYTES", 100)
    monkeypatch.setattr(al_acq.aiohttp, "ClientSession", lambda **kwargs: _FakeAlabamaSession([oversized_form], []))
    with pytest.raises(RuntimeError, match="alabama_profile_size_invalid"):
        await al_acq.acquire_alabama_roster_csv(
            oversized_dir,
            ALABAMA_ROSTER_CONFIG,
            run_id="run-al-form-big",
            artifact_id="art-al-form-big",
        )
    assert oversized_form.content.chunks_read == 2
