# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Verify NYPP subcertifications, transient retries, non-fatal NYSED fallback, and resume_from."""

from __future__ import annotations

import copy
import hashlib
import json

import aiohttp

from process import new_york_profile as worker
from process import new_york_profile_resilience as resilience
from process import new_york_profile_rows as rows
from tests.test_new_york_nysed_profile import SourceResponse as NysedResponse
from tests.test_new_york_nysed_profile import SourceSession as NysedSession
from tests.test_new_york_profile_acquisition import SourceResponse as NyppResponse
from tests.test_new_york_profile_acquisition import SourceSession as NyppSession
from tests.test_new_york_profile_managed import (
    TASK,
    _cases,
    _witness_rows,
)
from tests.test_new_york_profile_managed import managed_case as managed_case
from tests.test_new_york_profile_rows import EVIDENCE, LICENSE, PHYSICIAN_ID, RESPONSE


def test_parse_education_extracts_board_subcertifications():
    """Optional boardSubcertifications map into certifications without altering required sections."""
    profile_by_field: dict = copy.deepcopy(RESPONSE)
    data_by_field = profile_by_field["data"]
    assert isinstance(data_by_field, dict)
    data_by_field["boardSubcertifications"] = [
        {
            "subspecialtyDescription": "Sports Medicine",
            "subcertificationDate": "2020-07-01",
            "expirationDate": "",
            "statusCode": "A",
            "informationDate": "2025-01-15",
        },
        {"subspecialtyDescription": "   ", "subcertificationDate": "", "expirationDate": "", "statusCode": ""},
    ]
    body = json.dumps(profile_by_field).encode("utf-8")
    evidence_by_field = {**EVIDENCE, "content_sha256": hashlib.sha256(body).hexdigest()}
    _, facts = rows.parse_education(body, license_number=LICENSE, physician_id=PHYSICIAN_ID, evidence=evidence_by_field)
    subcert_facts = [fact for fact in facts if fact["value_json"].get("certification_level") == "subcertification"]
    assert len(subcert_facts) == 1
    assert subcert_facts[0]["category"] == "certifications"
    assert subcert_facts[0]["fact_type"] == "board_certification"
    assert subcert_facts[0]["value_json"]["specialty"] == "Sports Medicine"
    assert subcert_facts[0]["value_json"]["certification_date"] == "2020-07-01"
    assert subcert_facts[0]["source_json"]["source_path"] == "data.boardSubcertifications[0]"


async def test_persistent_nysed_504_falls_back_to_strict_binding_without_aborting(managed_case, monkeypatch):
    """A persistent NYSED 504 records unavailable support and completes the cohort cleanly."""
    monkeypatch.setattr(resilience, "NYSED_RETRY_DELAYS", (0,))
    state = managed_case([{"license": "111111"}])
    # Replace the NYSED session with two 504 HTML responses (initial + 1 retry).
    nysed_504 = NysedResponse(
        raw=b"<html>NYSED Service Unavailable</html>",
        status=504,
        headers=[("Content-Type", "text/html")],
    )
    state.pending.pop()
    state.pending.append(NysedSession(nysed_504))
    state.pending.append(NysedSession(copy.deepcopy(nysed_504)))

    completed = await worker.import_profiles({}, TASK)
    assert completed["published"] is True
    assert completed["acquired_profiles"] == 1
    assert completed["unavailable_nysed_supports"] == 1
    bundle = json.loads((state.directory / "manifest.json").read_bytes())
    support = bundle["acquisition"]["nysed_support"]["111111"]
    assert support["receipt"]["outcome"] == "unavailable"
    assert support["receipt"]["reason"] == resilience.NYSED_UNAVAILABLE_REASON
    assert support["source_identity"] is None
    records = _witness_rows(state, "records")
    assert records[0]["matched_npi"] == 1000000004
    assert records[0]["match_evidence"]["registry_binding"]["method"] == "exact_ny_license_name_components"


async def test_nypp_transient_504_retries_and_succeeds(managed_case, monkeypatch):
    """Transient NYPP 504 recovers on retry without failing the managed cohort."""
    monkeypatch.setattr(resilience, "NYPP_RETRY_DELAYS", (0,))
    state = managed_case([{"license": "111111"}])
    nysed_session = state.pending.pop()
    ok_nypp_session = state.pending.pop()
    failing_nypp_session = NyppSession(
        [NyppResponse(body=b"<html>Gateway Timeout</html>", status=504, content_type="text/html")],
        state.directory / "profiles" / "111111",
    )
    state.pending.append(failing_nypp_session)
    state.pending.append(ok_nypp_session)
    state.pending.append(nysed_session)

    completed = await worker.import_profiles({}, TASK)
    assert completed["published"] is True
    assert completed["acquired_profiles"] == 1


async def test_nysed_transient_client_error_retries_and_falls_back(managed_case, monkeypatch):
    """Transient aiohttp.ClientOSError exhausts retries and falls back to unavailable support."""
    monkeypatch.setattr(resilience, "NYSED_RETRY_DELAYS", (0,))
    state = managed_case([{"license": "111111"}])
    state.pending.pop()
    state.pending.append(NysedSession(aiohttp.ClientOSError("Synthetic DNS/connect failure")))
    state.pending.append(NysedSession(aiohttp.ClientOSError("Synthetic DNS/connect failure")))

    completed = await worker.import_profiles({}, TASK)
    assert completed["published"] is True
    assert completed["unavailable_nysed_supports"] == 1


async def test_resume_from_reuses_retained_captures_without_http(managed_case):
    """Resuming from a prior retained run directory skips HTTP for already-captured licenses."""
    first_cases = _cases()[:2]
    first_state = managed_case(first_cases)
    first_completed = await worker.import_profiles({}, TASK)
    assert first_completed["published"] is True
    prior_run_id = first_state.run["run_id"]
    artifact_root = first_state.directory.parent

    # Build a second run resuming from prior_run_id with zero HTTP sessions queued!
    second_task_by_field = {**TASK, "run_id": "synthetic-control-resume", "resume_from": prior_run_id}
    second_state = managed_case([])
    second_state.writes.clear()
    second_state.directory = artifact_root / worker._hash([worker.SOURCE_KEY, second_task_by_field["run_id"]])
    second_state.pending.clear()
    second_completed = await worker.import_profiles({}, second_task_by_field)
    assert second_completed["published"] is True
    assert second_completed["responses"] == len(first_cases)
    assert second_completed["acquired_profiles"] == first_completed["acquired_profiles"]
    assert not second_state.failed


async def test_empty_education_stub_completes_managed_cohort_and_resumes_without_http(managed_case):
    """An empty zeroed NYPP education stub is held cleanly in managed runs and reused on resume_from."""
    from tests.test_new_york_profile_acquisition import _empty_stub_response, _search

    first_cases = _cases()[:2]
    first_state = managed_case(first_cases)
    # Replace the second license's NYPP session with singleton search + zeroed empty education stub.
    first_state.pending.pop()  # drop second NYSED session (unused when held)
    first_state.pending.pop()  # drop second NYPP session
    second_license = first_cases[1]["license"]
    stub_payload = _empty_stub_response(physician_id="9000002")
    first_state.pending.append(
        NyppSession(
            [
                NyppResponse(_search(physicianID="9000002")),
                NyppResponse(stub_payload),
            ],
            first_state.directory / "profiles" / second_license,
        )
    )

    first_completed = await worker.import_profiles({}, TASK)
    assert first_completed["published"] is True
    assert first_completed["acquired_profiles"] == 1
    assert first_completed["held_attempts"] == 1
    prior_run_id = first_state.run["run_id"]
    artifact_root = first_state.directory.parent

    resume_task_by_field = {**TASK, "run_id": "synthetic-control-resume-stub", "resume_from": prior_run_id}
    resume_state = managed_case([])
    resume_state.writes.clear()
    resume_state.directory = artifact_root / worker._hash([worker.SOURCE_KEY, resume_task_by_field["run_id"]])
    resume_state.pending.clear()
    resume_completed = await worker.import_profiles({}, resume_task_by_field)
    assert resume_completed["published"] is True
    assert resume_completed["acquired_profiles"] == 1
    assert resume_completed["held_attempts"] == 1
    assert not resume_state.failed
