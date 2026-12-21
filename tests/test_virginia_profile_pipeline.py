# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit tests for the Virginia Board of Medicine physician profile pipeline."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import replace
from types import SimpleNamespace
from typing import Any

import pytest

from api.provider_profile_states import VIRGINIA_SOURCE_KEY, _state_projection
from process import http_profile_runner, virginia_profile
from process.http_profile_acquisition import (
    _RequestPacer,
    _response_filename,
    acquire_http_profile_chunk,
    build_http_license_cohort,
    build_response_envelope,
    read_bounded_http_body,
    read_cached_http_response,
)
from process.massachusetts_profile import _hash
from process.massachusetts_profile_acquisition import write_new_json
from process.provider_profile_source_store import _now
from process.virginia_profile_parser import parse_va_profile_html
from process.virginia_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    SCHEMA_VERSION,
    SOURCE_KEY,
    SOURCE_URL,
    VIRGINIA_ACQUISITION_CONFIG,
    bind_virginia_provider,
    normalize_va_physician_license,
)
from process.virginia_profile_store import CATEGORIES
from process.virginia_profile_store import store as virginia_store

_SYNTHETIC_VA_HTML = """
<html><body>
<H1>Morgan Lee Carter, MD</H1>
<td>LICENSE # <b>0101234567</b></td>
<td>Issue Date: <b>9/11/2018</b><br>Expiration Date: <b>5/31/2028</b><br>Status: <b>Current Active</b></td>
<div id="resbox"><div id="restitle">Primary Practice Address<div id="subtext">Last Updated 5/30/2026</div></div>
<li>Non-English Languages spoken in Office<br>Spanish<BR>French<BR>Telephone Interpretation<BR></li>
</div>
<div id="resbox"><div id="restitle">Years in Active Clinical Practice<br><div id="subtext">Last Updated 5/30/2026</div></div>
Years in Active Clinical Practice Inside US/Canada: <b>12</b><br>
Years in Active Clinical Practice Outside US/Canada: <b>&lt;1 year</b><br>
</div>
<div id="resbox"><div id="restitle">Virginia Hospital Affiliations<br><div id="subtext">Last Updated 5/30/2026</div></div>
Valley Memorial Hospital<br>Valley Memorial Hospital<br>
</div>
<div id="resbox"><div id="restitle">Hospital Affiliations in States Other Than Virginia<br><div id="subtext">Last Updated 5/30/2026</div></div>
Capital Regional Center<br>
</div>
<div id="resbox"><div id="restitle">Medical, Osteopathic, or Podiatric School<br><div id="subtext">Last Updated 5/30/2026</div></div>
Grad School: Mid-Atlantic Medical College - Norfolk VA<br>
Year Completed: 2012
</div>
<div id="resbox"><div id="restitle">Medical, Osteopathic, or Podiatric Post Grad School<br><div id="subtext">Last Updated 5/30/2026</div></div>
Internal Medicine<br>Harbor University Hospital<br>Baltimore,
Maryland
USA<br>Year Residency
Completed: 2015<br><br>
Cardiology<br>Metro Heart Institute<br>Richmond, Virginia USA<br>Year Fellowship Completed: 2018<br><br>
</div>
<div id="resbox"><div id="restitle">Board Certification <div id="subtext">Recognized by ABMS<br>Last Updated 5/30/2026</div></div>
Internal Medicine<br>Year of Initial Certifications:<b> 2015</b><br>Current Certification Expires:<b> 2027</b><br><br>
Cardiovascular Disease<br>Year of Initial Certifications:<b> 2018</b><br>Current Certification Expires:<b> indefinite</b><br><br>
</div>
<div id="resbox"><div id="restitle">Self-Designated Practice Areas<br><div id="subtext">Last Updated 5/30/2026</div></div>
Cardiology<br>Internal Medicine<br>
</div>
<div id="resbox"><div id="restitle">Academic Appointments<br><div id="subtext">Last Updated 5/30/2026</div></div>
Mid-Atlantic Medical College<br>Rank:<b> Associate Professor</b><br>Years:<b> 2019-2026</b><br><br>
</div>
<div id="resbox"><div id="restitle">Publications <div id="notetext">(up to ten)</div><div id="subtext">Last Updated 5/30/2026</div></div>
<i>Outcomes in Outpatient Cardiology</i><br>Synthetic Journal<br><b>Volume:</b> 12<br><b>Date: </b> 01 2025<br><br>
</div>
<div id="resbox"><div id="restitle">Virginia Board of Medicine Notices and Orders<div id="notetext">Verified</div></div>
Consent Order entered 2024-03-01<br>
</div>
<div id="resbox"><div id="restitle">Paid Claims in the last ten years<div id="subtext">Last Updated 5/30/2026</div></div>
The licensee has reported the following paid claims in the past ten years:<br>
None Reported<br>
</div>
</body></html>
"""

_SYNTHETIC_NOT_FOUND_HTML = """
<html><body>
<H2>Practitioner Profile - Virginia Board of Medicine</H2>
LICENSE # &nbsp; Status:
Practitioner has not provided information.
</body></html>
"""


def _va_registry_row(npi: int, license_number: str, **overrides: Any) -> dict[str, Any]:
    return {
        "npi": npi,
        "taxonomy_occurrence_checksum": int(overrides.pop("checksum", 1)),
        "license_number": license_number,
        "license_state": "VA",
        "taxonomy": "207RC0000X",
        "primary_taxonomy_switch": "Y",
        "joined_npi": npi,
        "entity_type_code": 1,
        "first_name": str(overrides.pop("first_name", "MORGAN")),
        "middle_name": str(overrides.pop("middle_name", "LEE")),
        "last_name": str(overrides.pop("last_name", "CARTER")),
        "suffix": "",
        "joined_taxonomy_code": "207RC0000X",
        "taxonomy_grouping": str(overrides.pop("grouping", "Allopathic & Osteopathic Physicians")),
    }


def _envelope(license_number: str, html_bytes: bytes) -> dict[str, Any]:
    return build_response_envelope(
        config=VIRGINIA_ACQUISITION_CONFIG,
        license_number=license_number,
        source_url=f"{SOURCE_URL}?License_no={license_number}",
        status=200,
        content_type="text/html",
        raw_bytes=html_bytes,
    )


def test_normalize_va_physician_license_restricts_to_md_and_do() -> None:
    """Accept only Virginia 0101 (MD) and 0102 (DO) 10-digit physician licenses."""
    assert normalize_va_physician_license("0101234567") == "0101234567"
    assert normalize_va_physician_license("101234567") == "0101234567"
    assert normalize_va_physician_license("VA 0102-999002") == "0102999002"
    assert normalize_va_physician_license("0116023725") is None
    assert normalize_va_physician_license("0024123456") is None


def test_parse_va_profile_html_sections() -> None:
    """Parse all Virginia profile sections while omitting office translation languages."""
    parsed = parse_va_profile_html(_SYNTHETIC_VA_HTML)
    assert parsed["found"] is True
    assert parsed["header"]["header_license"] == "0101234567"
    assert parsed["header"]["issue_date"] == "2018-09-11"
    assert parsed["header"]["expiration_date"] == "2028-05-31"
    assert parsed["education"] == [
        {"school_name": "Mid-Atlantic Medical College - Norfolk VA", "graduation_year": 2012, "as_of": "2026-05-30"}
    ]
    assert len(parsed["training"]) == 2
    assert parsed["training"][0]["program_type"] == "residency"
    assert parsed["training"][1]["program_type"] == "fellowship"
    assert len(parsed["certifications"]) == 2
    assert len(parsed["privileges"]) == 3
    assert len(parsed["professional_experience"]) == 2
    assert parsed["professional_experience"][1]["years"] == "<1 year"
    assert len(parsed["academic_appointments"]) == 1
    assert len(parsed["publications"]) == 1
    assert len(parsed["regulatory_actions"]) == 1
    assert "languages" not in parsed


def test_bind_virginia_provider_emits_deduped_facts() -> None:
    """Bind a valid Virginia MD profile, collapse duplicate privileges, and withhold notices."""
    snapshot_by_field = {"row_count": 1, "registry_rows": [_va_registry_row(1234567893, "0101234567")]}
    cohort = build_http_license_cohort(
        snapshot_by_field,
        config=VIRGINIA_ACQUISITION_CONFIG,
        normalize_license_fn=normalize_va_physician_license,
    )
    rec, facts = bind_virginia_provider(
        cohort["roots"][0],
        _envelope("0101234567", _SYNTHETIC_VA_HTML.encode("cp1252")),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256=_hash(snapshot_by_field),
        row_number=1,
    )
    assert rec["matched_npi"] == 1234567893
    assert rec["normalized_payload"]["visibility"] == "public"
    facts_by_category: dict[str, list[dict[str, Any]]] = {}
    for fact in facts:
        facts_by_category.setdefault(fact["category"], []).append(fact)
    assert len(facts_by_category["licenses"]) == 1
    assert len(facts_by_category["education"]) == 1
    assert facts_by_category["education"][0]["value_json"]["institution"] == (
        "Mid-Atlantic Medical College - Norfolk VA"
    )
    assert len(facts_by_category["training"]) == 2
    assert len(facts_by_category["certifications"]) == 2
    assert len(facts_by_category["privileges"]) == 2
    assert len(facts_by_category["specialties"]) == 2
    assert len(facts_by_category["professional_experience"]) == 2
    assert len(facts_by_category["academic_appointments"]) == 1
    assert len(facts_by_category["publications"]) == 1
    assert facts_by_category["regulatory_actions"][0]["sensitive"] is True
    assert facts_by_category["regulatory_actions"][0]["public_default"] is False


def test_virginia_state_projection_withholds_regulatory_actions() -> None:
    """Ensure Virginia state projection exposes training and certs while hiding notices."""
    snapshot_by_field = {"row_count": 1, "registry_rows": [_va_registry_row(1234567893, "0101234567")]}
    snapshot_sha = _hash(snapshot_by_field)
    cohort = build_http_license_cohort(
        snapshot_by_field,
        config=VIRGINIA_ACQUISITION_CONFIG,
        normalize_license_fn=normalize_va_physician_license,
    )
    _, facts = bind_virginia_provider(
        cohort["roots"][0],
        _envelope("0101234567", _SYNTHETIC_VA_HTML.encode("cp1252")),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256=snapshot_sha,
        row_number=1,
    )
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": snapshot_sha,
        "source": {
            "source_key": SOURCE_KEY,
            "source_kind": "state_regulator",
            "jurisdiction": "VA",
            "agency": AGENCY,
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": snapshot_sha,
        },
    }
    fact_rows: list[Mapping[str, Any]] = [
        {
            **fact,
            "publication_source_key": VIRGINIA_SOURCE_KEY,
            "generation_id": "a" * 64,
            "source_published_at": _now(),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "VA",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]
    projection = _state_projection(1234567893, fact_rows, source_key=VIRGINIA_SOURCE_KEY)
    assert projection is not None
    assert projection["categories"]["regulatory_actions"]["items"] == []
    assert len(projection["categories"]["training"]["items"]) == 2
    assert len(projection["categories"]["certifications"]["items"]) == 2


def test_bind_virginia_provider_handles_not_found_mismatch_and_suspended_suppression() -> None:
    """Hold header mismatches, keep not-found records empty, and suppress suspended licenses."""
    root_by_field = {
        "license_number": "0101234567",
        "candidates": [_va_registry_row(1234567893, "0101234567")],
    }
    rec_nf, facts_nf = bind_virginia_provider(
        root_by_field,
        _envelope("0101234567", _SYNTHETIC_NOT_FOUND_HTML.encode("cp1252")),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256="e" * 64,
        row_number=1,
    )
    assert rec_nf["normalized_payload"]["visibility"] == "not_found"
    assert facts_nf == []

    mismatch_html = _SYNTHETIC_VA_HTML.replace("0101234567", "0101999999")
    rec_mm, facts_mm = bind_virginia_provider(
        root_by_field,
        _envelope("0101234567", mismatch_html.encode("cp1252")),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256="e" * 64,
        row_number=2,
    )
    assert rec_mm["normalized_payload"]["visibility"] == "held"
    assert rec_mm["match_status"] == "identity_conflict"
    assert facts_mm == []

    suspended_html = _SYNTHETIC_VA_HTML.replace("Current Active", "Suspended")
    rec_susp, facts_susp = bind_virginia_provider(
        root_by_field,
        _envelope("0101234567", suspended_html.encode("cp1252")),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256="e" * 64,
        row_number=3,
    )
    assert rec_susp["matched_npi"] == 1234567893
    assert all(fact["category"] == "regulatory_actions" and fact["public_default"] is False for fact in facts_susp)

    missing_status_html = _SYNTHETIC_VA_HTML.replace("Current Active", "")
    rec_missing_status, facts_missing_status = bind_virginia_provider(
        root_by_field,
        _envelope("0101234567", missing_status_html.encode("cp1252")),
        run_id="a" * 64,
        artifact_id="b" * 64,
        snapshot_sha256="e" * 64,
        row_number=4,
    )
    assert rec_missing_status["matched_npi"] == 1234567893
    assert all(fact["category"] != "licenses" for fact in facts_missing_status)

    with pytest.raises(ValueError, match="virginia_profile_unrecognized_document"):
        parse_va_profile_html("<html><body><h1>Service Temporarily Unavailable</h1></body></html>")


def test_cp1252_decoding_and_cached_response_hash_verification(tmp_path) -> None:
    """Decode Windows-1252 bytes cleanly and verify cached response SHA-256 digests."""
    html_bytes = "<html><body><H1>Ren\xe9e O\x92Connor, MD</H1></body></html>".encode("latin1")
    env = _envelope("0101234567", html_bytes)
    assert "Renée" in env["body_text"]
    cache_path = tmp_path / "0101234567.json"
    write_new_json(cache_path, env)
    loaded = read_cached_http_response(cache_path, license_number="0101234567", config=VIRGINIA_ACQUISITION_CONFIG)
    assert loaded == env


@pytest.mark.asyncio
async def test_virginia_runner_end_to_end_and_resume_reuse(monkeypatch, tmp_path) -> None:
    """Verify HTTP runner persists facts on fresh runs and reuses disk cache on resume."""
    persisted_records: list[dict[str, Any]] = []
    fetch_calls: list[str] = []
    snapshot_by_field = {"row_count": 1, "registry_rows": [_va_registry_row(1234567893, "0101234567")]}

    async def fake_capture(state_code, schema, progress):
        await progress(1, 1)
        return snapshot_by_field

    async def fake_fetcher(session, root):
        fetch_calls.append(root["license_number"])
        return _envelope(root["license_number"], _SYNTHETIC_VA_HTML.encode("cp1252"))

    async def fake_upsert(model, rows, key):
        if model.__name__ == "ProviderProfileSourceRecord":
            persisted_records.extend(rows)

    async def fake_noop(*args, **kwargs):
        return None

    async def fake_complete(ctx, task, run_row, metrics):
        return {"published": False, "run_id": run_row["run_id"], **metrics}

    monkeypatch.setenv("HLTHPRT_VA_BOM_ARTIFACT_ROOT", str(tmp_path / "va"))
    monkeypatch.setattr(http_profile_runner, "ensure_tables", fake_noop)
    monkeypatch.setattr(http_profile_runner, "capture_state_npi_snapshot", fake_capture)
    monkeypatch.setattr(http_profile_runner, "_upsert_rows", fake_upsert)
    monkeypatch.setattr(http_profile_runner, "enqueue_live_progress", lambda **kw: None)
    for attr in ("read_publication", "claim_run", "update_run", "retain_source_history"):
        monkeypatch.setattr(virginia_store, attr, fake_noop)
    fake_completion = SimpleNamespace(reconcile_failed_control_runs=fake_noop, complete_run=fake_complete)
    runner_cfg = replace(
        virginia_profile.RUNNER_CONFIG, completion=fake_completion, make_fetcher_fn=lambda: fake_fetcher
    )
    monkeypatch.setattr(virginia_profile, "RUNNER_CONFIG", runner_cfg)

    first = await virginia_profile.import_profiles({}, {"run_id": "ctrl-va-1", "max_providers": 5})
    assert first["fetched_responses"] == 1 and first["reused_responses"] == 0
    assert persisted_records[0]["matched_npi"] == 1234567893

    cohort = build_http_license_cohort(
        snapshot_by_field, config=VIRGINIA_ACQUISITION_CONFIG, normalize_license_fn=normalize_va_physician_license
    )

    async def fake_read_resume(run_id, *, max_providers, expected_current_run_id):
        return {
            "run_id": run_id,
            "source_manifest": {"snapshot_sha256": _hash(snapshot_by_field), "cohort_sha256": _hash(cohort)},
        }

    monkeypatch.setattr(virginia_store, "read_resume_run", fake_read_resume)
    resumed = await virginia_profile.import_profiles(
        {}, {"run_id": "ctrl-va-2", "max_providers": 5, "resume_from": first["run_id"]}
    )
    assert resumed["fetched_responses"] == 0 and resumed["reused_responses"] == 1
    assert len(fetch_calls) == 1


@pytest.mark.asyncio
async def test_bounded_body_and_chunk_cancels_siblings_on_failure(tmp_path) -> None:
    """Reject oversized bodies early and cancel unfinished siblings on chunk failure."""
    counts_by_name = {"chunks_read": 0}

    class _FakeContent:
        async def iter_chunked(self, size: int):
            for _ in range(10):
                counts_by_name["chunks_read"] += 1
                yield b"x" * 100

    small_cfg = replace(VIRGINIA_ACQUISITION_CONFIG, max_response_bytes=150)
    fake_response: Any = SimpleNamespace(content=_FakeContent())
    with pytest.raises(ValueError, match="virginia_profile_response_too_large"):
        await read_bounded_http_body(fake_response, small_cfg)
    assert counts_by_name["chunks_read"] == 2

    cancel_events: list[str] = []
    sibling_started = asyncio.Event()
    first_cache_path = (
        tmp_path / "profiles" / _response_filename("0101000001", VIRGINIA_ACQUISITION_CONFIG.error_prefix)
    )

    async def mixed_fetcher(session, root):
        lic = root["license_number"]
        if lic == "0101000001":
            return _envelope(lic, _SYNTHETIC_VA_HTML.encode("cp1252"))
        if lic == "0101000002":
            sibling_started.set()
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                cancel_events.append(lic)
                raise
        await sibling_started.wait()
        while not first_cache_path.exists():
            await asyncio.sleep(0.005)
        raise RuntimeError("boom")

    roots = [{"license_number": lic} for lic in ("0101000001", "0101000002", "0101000003")]
    fake_session: Any = SimpleNamespace()
    with pytest.raises(RuntimeError, match="boom"):
        await acquire_http_profile_chunk(
            roots,
            tmp_path / "profiles",
            config=VIRGINIA_ACQUISITION_CONFIG,
            session=fake_session,
            fetcher=mixed_fetcher,
            semaphore=asyncio.Semaphore(4),
            pacer=_RequestPacer(0.0),
        )
    assert cancel_events == ["0101000002"]
    assert first_cache_path.exists()
