# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and pipeline tests for the Delaware DPR Socrata physician profile importer."""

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
    DELAWARE_SOURCE_KEY,
    STATE_SOURCE_KEYS,
    _state_projection,
    merge_state_profile_projection,
)
from process import control_lifecycle
from process import delaware_profile as de_profile
from process import socrata_license_roster as socrata
from process import socrata_profile_runner as runner
from process import source_profile_result_archive as archive
from process.delaware_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    DELAWARE_SOCRATA_CONFIG,
    SCHEMA_VERSION,
    bind_delaware_provider,
    build_delaware_binding_context,
    normalize_de_license,
    parse_delaware_roster,
)
from process.delaware_profile_store import CATEGORIES

SYNTHETIC_NPI = 1000000004
SYNTHETIC_TRAINEE_NPI = 1000000012
SYNTHETIC_SNAPSHOT_SHA = "b" * 64


class _StreamingContent:
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = list(chunks)
        self.chunks_read = 0

    async def iter_chunked(self, _chunk_size: int) -> AsyncIterator[bytes]:
        for piece in self._chunks:
            self.chunks_read += 1
            yield piece


class _FakeSocrataStreamResponse:
    def __init__(self, status: int, chunks: list[bytes]) -> None:
        self.status = status
        self.content = _StreamingContent(chunks)

    async def __aenter__(self) -> _FakeSocrataStreamResponse:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None


class _FakeSocrataSession:
    def __init__(self, responses: list[_FakeSocrataStreamResponse]) -> None:
        self._responses = list(responses)
        self.requested_urls: list[str] = []

    async def __aenter__(self) -> _FakeSocrataSession:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    def get(self, url: str) -> _FakeSocrataStreamResponse:
        self.requested_urls.append(url)
        return self._responses.pop(0)


def _roster_evidence() -> dict[str, Any]:
    return {
        "run_id": "synthetic-de-run",
        "artifact_id": "synthetic-de-artifact",
        "source_url": "https://data.delaware.gov/resource/pjnv-eaih.csv?$limit=50000&$offset=0",
        "downloaded_at": "2026-12-21T00:00:00+00:00",
        "content_sha256": "d" * 64,
        "page_count": 1,
        "page_hashes": ["d" * 64],
    }


def _de_row(**changes: Any) -> dict[str, str]:
    base_by_field = {
        "last_name": "Example",
        "first_name": "Alex",
        "combined_name": "Alex Example",
        "license_no": "C1-0001234",
        "profession_id": "Medical Practice",
        "license_type": "Physician M.D.",
        "city": "Wilmington",
        "state": "DE",
        "zip_code": "19801",
        "country": "United States",
        "issue_date": "2018-07-01T00:00:00.000",
        "expiration_date": "2027-03-31T00:00:00.000",
        "disciplinary_action": "N",
        "license_status": "Active",
        "count": "1",
    }
    return {**base_by_field, **{key: str(val) for key, val in changes.items()}}


def _de_candidate(**changes: Any) -> dict[str, Any]:
    return {
        "npi": SYNTHETIC_NPI,
        "taxonomy_occurrence_checksum": 501,
        "license_number": "C10001234",
        "license_state": "DE",
        "taxonomy": "207R00000X",
        "primary_taxonomy_switch": "Y",
        "joined_npi": SYNTHETIC_NPI,
        "entity_type_code": 1,
        "first_name": "Alex",
        "middle_name": "",
        "last_name": "Example",
        "suffix": "",
        "joined_taxonomy_code": "207R00000X",
        "taxonomy_grouping": "Allopathic & Osteopathic Physicians",
        **changes,
    }


def _de_projection_rows(run_id: str, facts: list[dict[str, Any]]) -> list[Mapping[str, Any]]:
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SNAPSHOT_SHA,
        "source": {
            "source_key": DELAWARE_SOURCE_KEY,
            "source_kind": "state_regulator",
            "agency": AGENCY,
            "jurisdiction": "DE",
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SNAPSHOT_SHA,
        },
    }
    return [
        {
            **fact,
            "publication_source_key": DELAWARE_SOURCE_KEY,
            "generation_id": run_id,
            "source_published_at": datetime(2026, 12, 21, 0, 0, 0),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "DE",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]


def test_normalize_de_license_across_hyphenated_compact_and_alphanumeric_forms():
    """Verify DE normalization handles hyphenated, unhyphenated, C12 telehealth, and alphanumeric codes."""
    assert normalize_de_license("C1-0001234") == "C1-0001234"
    assert normalize_de_license("C1-12345") == "C1-0012345"
    assert normalize_de_license("C1-00001234") == "C1-0001234"
    assert normalize_de_license("C10001234") == "C1-0001234"
    assert normalize_de_license("c2-0004567") == "C2-0004567"
    assert normalize_de_license("c24567") == "C2-0004567"
    assert normalize_de_license("C7-0008910") == "C7-0008910"
    assert normalize_de_license("C12-0000123") == "C12-0000123"
    assert normalize_de_license("C120000123") == "C12-0000123"
    assert normalize_de_license("CN-0000456") == "CN-0000456"
    assert normalize_de_license("C1-0D12345") == "C1-0D12345"
    assert normalize_de_license("C10D12345") == "C1-0D12345"
    assert normalize_de_license("C1-0T12345") == "C1-0T12345"
    assert normalize_de_license("C1-0000000") is None
    assert normalize_de_license("C10000000") is None
    assert normalize_de_license("RN-0001234") is None
    assert normalize_de_license(None) is None


def test_parse_delaware_roster_filters_scope_and_rejects_empty_or_expired_status():
    """Verify DE parser retains Medical Practice MD/DO/ACGME rows and never defaults empty status."""
    raw_rows = [
        _de_row(license_no="C1-0001234", license_type="Physician M.D.", license_status="active"),
        _de_row(license_no="C2-0004567", license_type="Physician D.O.", license_status="PROBATION"),
        _de_row(license_no="C7-0008910", license_type="ACGME Training", license_status="Active"),
        _de_row(license_no="C1-0002222", license_type="Physician M.D.", license_status=""),
        _de_row(license_no="C1-0003333", license_type="Physician M.D.", license_status="Expired"),
        _de_row(license_no="C5-0004444", license_type="Physician Assistant", license_status="Active"),
        _de_row(license_no="C1-0005555", profession_id="Nursing", license_status="Active"),
    ]
    parsed = parse_delaware_roster(raw_rows, evidence=_roster_evidence())
    assert [entry["identity"]["license_number"] for entry in parsed] == [
        "C1-0001234",
        "C2-0004567",
        "C7-0008910",
    ]


def test_bind_de_compact_nppes_suffix_stripping_and_disciplinary_withholding():
    """Verify compact NPPES C1 binding, suffix stripping, and withheld disciplinary actions."""
    evidence = _roster_evidence()
    parsed = parse_delaware_roster(
        [
            _de_row(
                last_name="Example III, DO",
                first_name="Alex",
                license_no="C1-0001234",
                disciplinary_action="Y",
            )
        ],
        evidence=evidence,
    )
    candidate = _de_candidate(license_number="C10001234", last_name="Example", suffix="III")
    context = build_delaware_binding_context({"registry_rows": [candidate]}, parsed)
    source_record, facts = bind_delaware_provider(
        parsed[0],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert source_record["match_status"] == "deterministic"
    assert source_record["matched_npi"] == SYNTHETIC_NPI
    assert {fact["category"] for fact in facts} == {"licenses", "locations", "regulatory_actions"}
    action_fact = next(fact for fact in facts if fact["category"] == "regulatory_actions")
    assert action_fact["sensitive"] is True
    assert action_fact["public_default"] is False

    projection = _state_projection(
        SYNTHETIC_NPI, _de_projection_rows(evidence["run_id"], facts), source_key=DELAWARE_SOURCE_KEY
    )
    assert projection is not None
    merged = merge_state_profile_projection(SYNTHETIC_NPI, None, projection)
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=merged, fhir_profile=None)
    assert composed is not None
    assert len(composed["categories"]["licenses"]["items"]) == 1
    assert len(composed["categories"]["locations"]["items"]) == 1
    assert composed["categories"].get("regulatory_actions", {}).get("items", []) == []


def test_bind_de_probation_suppresses_public_facts_and_acgme_uses_student_grouping():
    """Verify DE Probation emits only withheld action and ACGME Training matches Student grouping."""
    evidence = _roster_evidence()
    parsed = parse_delaware_roster(
        [
            _de_row(license_no="C1-0001234", license_status="Probation"),
            _de_row(
                license_no="C7-0008910",
                license_type="ACGME Training",
                first_name="Taylor",
                last_name="Resident",
                license_status="Active",
            ),
        ],
        evidence=evidence,
    )
    trainee_candidate = _de_candidate(
        npi=SYNTHETIC_TRAINEE_NPI,
        joined_npi=SYNTHETIC_TRAINEE_NPI,
        license_number="C7-0008910",
        first_name="Taylor",
        last_name="Resident",
        taxonomy="390200000X",
        joined_taxonomy_code="390200000X",
        taxonomy_grouping="Student, Health Care",
    )
    context = build_delaware_binding_context({"registry_rows": [_de_candidate(), trainee_candidate]}, parsed)

    probation_rec, probation_facts = bind_delaware_provider(
        parsed[0],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert probation_rec["match_status"] == "deterministic"
    assert [fact["category"] for fact in probation_facts] == ["regulatory_actions"]
    assert probation_facts[0]["sensitive"] is True
    assert probation_facts[0]["public_default"] is False
    assert (
        _state_projection(
            SYNTHETIC_NPI, _de_projection_rows(evidence["run_id"], probation_facts), source_key=DELAWARE_SOURCE_KEY
        )
        is None
    )

    trainee_rec, trainee_facts = bind_delaware_provider(
        parsed[1],
        binding_context=context,
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=2,
    )
    assert trainee_rec["match_status"] == "deterministic"
    assert trainee_rec["matched_npi"] == SYNTHETIC_TRAINEE_NPI
    assert {fact["category"] for fact in trainee_facts} == {"licenses", "locations"}


@pytest.mark.asyncio
async def test_socrata_streaming_bounds_and_unrecognized_html_rejection(tmp_path: Path, monkeypatch):
    """Verify deterministic , :id paging, bounded chunk streaming, and HTML maintenance rejection."""
    assert DELAWARE_SOCRATA_CONFIG.order_by.endswith(", :id")
    html_dir = tmp_path / "html"
    html_dir.mkdir()
    html_session = _FakeSocrataSession(
        [_FakeSocrataStreamResponse(200, [b"<!DOCTYPE html><html><body>Maintenance</body></html>"])]
    )
    monkeypatch.setattr(socrata.aiohttp, "ClientSession", lambda **kwargs: html_session)
    with pytest.raises(ValueError, match="delaware_profile_unrecognized_document"):
        await socrata.acquire_socrata_csv_pages(
            html_dir,
            DELAWARE_SOCRATA_CONFIG,
            run_id="run-de-html",
            artifact_id="art-de-html",
        )

    big_dir = tmp_path / "big"
    big_dir.mkdir()
    oversized_response = _FakeSocrataStreamResponse(200, [b"A" * 64, b"B" * 64, b"C" * 64])
    monkeypatch.setattr(socrata.aiohttp, "ClientSession", lambda **kwargs: _FakeSocrataSession([oversized_response]))
    tight_config = replace(DELAWARE_SOCRATA_CONFIG, max_total_bytes=100)
    with pytest.raises(RuntimeError, match="delaware_profile_size_invalid"):
        await socrata.acquire_socrata_csv_pages(
            big_dir,
            tight_config,
            run_id="run-de-big",
            artifact_id="art-de-big",
        )
    assert oversized_response.content.chunks_read == 2


def test_delaware_control_worker_archive_and_cli_registration():
    """Verify DE control-plane, worker-spec, lifecycle, archive, serving, and CLI wiring."""
    assert "delaware-dpr-profile" in control_imports._PROFILE_SOURCES
    assert "delaware-dpr-profile" in control_imports._SINGLE_JOB_ADAPTERS
    assert "delaware-dpr-profile" in control_imports._CANCELABLE_IMPORTERS
    assert control_imports._importer_family("delaware-dpr-profile") == "provider"
    assert any(spec.queue == "arq:DelawareDPRProfile" for spec in control_workers._START_WORKERS)
    assert process.DelawareDPRProfile.max_jobs == 1
    assert control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.delaware_profile"] == "delaware-dpr-profile"
    assert archive.SOURCES["delaware-dpr-profile"] == ("delaware-dpr", SCHEMA_VERSION, "DE")
    assert DELAWARE_SOURCE_KEY in STATE_SOURCE_KEYS
    assert "Physician M.D." in DELAWARE_SOCRATA_CONFIG.where_clause
    assert de_profile.delaware_dpr_profile.callback is not None
    with pytest.raises(click.UsageError):
        de_profile.delaware_dpr_profile.callback()


async def _noop_async(*_args, **_kwargs) -> None:
    return None


async def _return_none_async(*_args, **_kwargs) -> None:
    return None


@pytest.mark.asyncio
async def test_delaware_import_profiles_orchestrates_end_to_end(tmp_path: Path, monkeypatch):
    """Verify Delaware import_profiles stages records, facts, and manifest through shared runner."""
    monkeypatch.setenv("HLTHPRT_DE_DPR_ARTIFACT_ROOT", str(tmp_path))
    monkeypatch.setattr(runner, "ensure_tables", _noop_async)
    monkeypatch.setattr(de_profile.store, "read_publication", _return_none_async)
    monkeypatch.setattr(de_profile.store, "claim_run", _noop_async)
    monkeypatch.setattr(de_profile.store, "update_run", _noop_async)
    monkeypatch.setattr(de_profile.store, "retain_source_history", _noop_async)
    monkeypatch.setattr(runner, "_emit_progress", lambda *args, **kwargs: None)

    captured_batches: list[tuple[int, int]] = []

    async def _fake_snapshot(state_code: str, schema: str, progress) -> dict[str, Any]:
        assert state_code == "DE"
        await progress(1, 1)
        return {
            "schema_version": "de-nppes-retained-snapshot/v1",
            "coverage_scope": "all_current_literal_de_license_occurrences",
            "source_schema": schema,
            "source_state": "DE",
            "row_count": 1,
            "registry_rows": [_de_candidate()],
        }

    async def _fake_acquire(directory: Path, config, *, run_id: str, artifact_id: str, checkpoint=None):
        del directory, config
        if checkpoint is not None:
            await checkpoint()
        return [_de_row()], {**_roster_evidence(), "run_id": run_id, "artifact_id": artifact_id}

    async def _fake_persist(source_records: list[dict[str, Any]], retained_facts: list[dict[str, Any]]) -> None:
        captured_batches.append((len(source_records), len(retained_facts)))

    async def _fake_complete(ctx, task, run_by_field, metrics_by_name) -> dict[str, Any]:
        del ctx, task
        return {"run_id": run_by_field["run_id"], "status": "completed", "metrics": metrics_by_name}

    monkeypatch.setattr(runner, "capture_state_npi_snapshot", _fake_snapshot)
    monkeypatch.setattr(runner, "acquire_socrata_csv_pages", _fake_acquire)
    monkeypatch.setattr(runner, "_persist_batch", _fake_persist)
    monkeypatch.setattr(runner, "_upsert_rows", _noop_async)
    monkeypatch.setattr(
        de_profile,
        "RUNNER_CONFIG",
        replace(
            de_profile.RUNNER_CONFIG,
            completion=SimpleNamespace(reconcile_failed_control_runs=_noop_async, complete_run=_fake_complete),
        ),
    )

    completed = await de_profile.import_profiles({}, {"run_id": "run_de_test", "max_providers": 1})
    assert completed["status"] == "completed"
    assert completed["metrics"]["responses"] == 1
    assert completed["metrics"]["facts"] == 2
    assert captured_batches == [(1, 2)]


def test_name_suffix_and_bom_html_guards():
    """Verify JOHN V initial, NGUYEN DO compound surname, comma/dotted DO, and BOM/comment HTML detection."""
    assert socrata.split_name_and_suffix("JOHN V", is_first_name=True) == ("JOHN V", "")
    assert socrata.split_name_and_suffix("ALEX DO", is_first_name=True) == ("ALEX DO", "")
    assert socrata.split_name_and_suffix("ALEX JR.", is_first_name=True) == ("ALEX", "JR")
    assert socrata.split_name_and_suffix("NGUYEN DO") == ("NGUYEN DO", "")
    assert socrata.split_name_and_suffix("EXAMPLE, DO") == ("EXAMPLE", "")
    assert socrata.split_name_and_suffix("EXAMPLE D.O.") == ("EXAMPLE", "")
    assert socrata.split_name_and_suffix("EXAMPLE III, DO") == ("EXAMPLE", "III")
    assert socrata.split_name_and_suffix("EXAMPLE V") == ("EXAMPLE", "V")

    assert socrata.is_html_document_bytes(b"\xef\xbb\xbf<!-- notice --><html><body>Down</body></html>")
    assert socrata.is_html_document_bytes(b"\xef\xbb\xbf  <!DOCTYPE html><body>Error</body>")
    assert not socrata.is_html_document_bytes(b"\xef\xbb\xbflicense_no,first_name\nC1-0001234,Alex\n")
