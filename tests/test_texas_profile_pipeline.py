# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and pipeline tests for the reusable Socrata roster adapter and Texas TMB importer."""

from __future__ import annotations

from collections.abc import Mapping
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
    STATE_SOURCE_KEYS,
    TEXAS_SOURCE_KEY,
    _state_projection,
    merge_state_profile_projection,
)
from process import control_lifecycle
from process import socrata_license_roster as socrata
from process import source_profile_result_archive as archive
from process import texas_profile as tx_profile
from process.texas_profile_rows import (
    AGENCY,
    COVERAGE_SCOPE,
    SCHEMA_VERSION,
    TEXAS_SOCRATA_CONFIG,
    bind_texas_provider,
    normalize_tx_license,
    parse_texas_roster,
)
from process.texas_profile_store import CATEGORIES

SYNTHETIC_NPI = 1000000004
SYNTHETIC_PIT_NPI = 1000000012
SYNTHETIC_SNAPSHOT_SHA = "c" * 64


def _roster_evidence() -> dict[str, Any]:
    return {
        "run_id": "synthetic-tx-run",
        "artifact_id": "synthetic-tx-artifact",
        "source_url": "https://data.texas.gov/resource/tm3v-pfq9.csv?$limit=50000&$offset=0",
        "downloaded_at": "2026-12-21T00:00:00+00:00",
        "content_sha256": "a" * 64,
        "page_count": 1,
        "page_hashes": ["a" * 64],
    }


def _tx_row(**changes: Any) -> dict[str, str]:
    base_by_field = {
        "license_type": "Physician License",
        "first_name": "ALEX MORGAN",
        "last_name": "EXAMPLE",
        "suffix": "JR",
        "year_of_birth": "1982",
        "license_number": "C2589",
        "license_issue_date": "2010-08-06T00:00:00.000",
        "license_expiration_date": "2028-11-30T00:00:00.000",
        "registration_status": "ACTIVE",
        "registration_status_date": "2025-12-01T00:00:00.000",
        "disciplinary_status": "NONE",
        "disciplinary_status_date": "",
        "license_status": "NONE",
        "license_status_date": "",
        "degree": "MD",
        "specialties": "",
        "practice_address": "100 EXAMPLE WAY STE 200",
        "practice_city": "AUSTIN",
        "practice_state": "TX",
        "practice_zip": "78701",
        "currently_licensed": "Y",
        "current_board_action_date": "",
        "current_board_action_description": "",
    }
    return {**base_by_field, **{key: str(val) for key, val in changes.items()}}


def _tx_candidate(**changes: Any) -> dict[str, Any]:
    return {
        "npi": SYNTHETIC_NPI,
        "taxonomy_occurrence_checksum": 101,
        "license_number": "C2589",
        "license_state": "TX",
        "taxonomy": "207R00000X",
        "primary_taxonomy_switch": "Y",
        "joined_npi": SYNTHETIC_NPI,
        "entity_type_code": 1,
        "first_name": "Alex",
        "middle_name": "Morgan",
        "last_name": "Example",
        "suffix": "Jr.",
        "joined_taxonomy_code": "207R00000X",
        "taxonomy_grouping": "Allopathic & Osteopathic Physicians",
        **changes,
    }


class _FakeResponse:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    async def __aenter__(self) -> _FakeResponse:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    async def read(self) -> bytes:
        return self._body


class _FakeSession:
    def __init__(self, responses: list[tuple[int, bytes]]) -> None:
        self._responses = list(responses)
        self.requested_urls: list[str] = []

    async def __aenter__(self) -> _FakeSession:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    def get(self, url: str) -> _FakeResponse:
        self.requested_urls.append(url)
        status, body = self._responses.pop(0)
        return _FakeResponse(status, body)


def test_normalize_tx_license_and_state_query_validation():
    """Verify Texas license normalization and Socrata NPPES query validation."""
    assert normalize_tx_license("c-2589") == "C2589"
    assert normalize_tx_license(" bp10067700 ") == "BP10067700"
    assert normalize_tx_license("12") is None
    assert normalize_tx_license("bad/lic") is None
    assert normalize_tx_license(None) is None

    query = socrata.state_npi_capture_query("TX", "mrf")
    assert 'FROM "mrf".npi_taxonomy t' in query
    assert "WHERE t.provider_license_number_state_code = 'TX'" in query
    mixed_query = socrata.state_npi_capture_query("TX", "HealthData")
    assert 'FROM "HealthData".npi_taxonomy t' in mixed_query
    with pytest.raises(ValueError, match="socrata_registry_state_invalid"):
        socrata.state_npi_capture_query("TEXAS", "mrf")
    with pytest.raises(ValueError, match="socrata_registry_schema_invalid"):
        socrata.state_npi_capture_query("TX", "mrf;drop")


@pytest.mark.asyncio
async def test_acquire_socrata_csv_pages_paginates_and_retries_transient_http(tmp_path: Path, monkeypatch):
    """Verify deterministic multi-page Socrata CSV acquisition with transient retry recovery."""
    page1_csv = b"license_number,first_name,last_name\nC0001,ALEX,ONE\nC0002,ALEX,TWO\n"
    page2_csv = b"license_number,first_name,last_name\nC0003,ALEX,THREE\n"
    fake_session = _FakeSession([(503, b"busy"), (200, page1_csv), (200, page2_csv)])
    monkeypatch.setattr(socrata.aiohttp, "ClientSession", lambda **kwargs: fake_session)
    config = socrata.SocrataRosterConfig(
        source_key="texas-tmb",
        schema_version=SCHEMA_VERSION,
        jurisdiction="TX",
        agency=AGENCY,
        error_prefix="texas_profile",
        dataset_url="https://data.texas.gov/resource/tm3v-pfq9.csv",
        where_clause="currently_licensed='Y'",
        order_by="license_number",
        page_size=2,
    )
    checkpoints: list[int] = []

    async def _checkpoint() -> None:
        checkpoints.append(1)

    acquired_rows, roster_evidence = await socrata.acquire_socrata_csv_pages(
        tmp_path,
        config,
        run_id="run-1",
        artifact_id="art-1",
        checkpoint=_checkpoint,
    )
    assert [acquired_row["license_number"] for acquired_row in acquired_rows] == ["C0001", "C0002", "C0003"]
    assert roster_evidence["page_count"] == 2
    assert len(checkpoints) == 2
    assert (tmp_path / "roster_page_0000.csv").is_file()
    assert (tmp_path / "roster_page_0001.csv").is_file()
    assert (tmp_path / "roster_meta.json").is_file()
    assert "%24offset=0" in fake_session.requested_urls[0]
    assert "%24offset=2" in fake_session.requested_urls[2]


@pytest.mark.asyncio
async def test_acquire_socrata_csv_pages_validates_every_page_header(tmp_path: Path, monkeypatch):
    """Verify valid header-only terminal pages finish cleanly while corrupted pages fail."""
    page1_csv = b"license_number,first_name,last_name\nC0001,ALEX,ONE\nC0002,ALEX,TWO\n"
    terminal_header_csv = b"license_number,first_name,last_name\n"
    config = socrata.SocrataRosterConfig(
        source_key="texas-tmb",
        schema_version=SCHEMA_VERSION,
        jurisdiction="TX",
        agency=AGENCY,
        error_prefix="texas_profile",
        dataset_url="https://data.texas.gov/resource/tm3v-pfq9.csv",
        where_clause="currently_licensed='Y'",
        order_by="license_number",
        required_columns=frozenset({"license_number", "first_name", "last_name"}),
        page_size=2,
    )
    ok_dir = tmp_path / "ok"
    ok_dir.mkdir()
    monkeypatch.setattr(
        socrata.aiohttp, "ClientSession", lambda **kwargs: _FakeSession([(200, page1_csv), (200, terminal_header_csv)])
    )
    acquired_rows, roster_evidence = await socrata.acquire_socrata_csv_pages(
        ok_dir, config, run_id="run-ok", artifact_id="art-ok"
    )
    assert [acquired_row["license_number"] for acquired_row in acquired_rows] == ["C0001", "C0002"]
    assert roster_evidence["page_count"] == 2

    bad_dir = tmp_path / "bad"
    bad_dir.mkdir()
    monkeypatch.setattr(
        socrata.aiohttp,
        "ClientSession",
        lambda **kwargs: _FakeSession([(200, page1_csv), (200, b"upstream unavailable\n")]),
    )
    with pytest.raises(RuntimeError, match="texas_profile_csv_header_invalid"):
        await socrata.acquire_socrata_csv_pages(bad_dir, config, run_id="run-bad", artifact_id="art-bad")


def test_parse_texas_roster_filters_and_deduplicates_licenses():
    """Verify eligible active physician/PIT filtering and deterministic duplicate collapse."""
    rows = [
        _tx_row(license_number="C2589"),
        _tx_row(license_number="c-2589", practice_city="DALLAS"),
        _tx_row(license_number="BP10000004", license_type="Physician-in-Training Permit", degree="PIT"),
        _tx_row(license_number="C9999", currently_licensed="N"),
        _tx_row(license_number="AC0001", license_type="Acupuncturist License", degree="AC"),
    ]
    parsed = parse_texas_roster(rows, evidence=_roster_evidence())
    assert [record["identity"]["license_number"] for record in parsed] == ["BP10000004", "C2589"]
    assert len(parsed[1]["originals"]) == 2
    assert parsed[1]["identity"]["first_name"] == "ALEX"
    assert parsed[1]["identity"]["middle"] == "MORGAN"


def _tx_projection_rows(run_id: str, facts: list[dict[str, Any]]) -> list[Mapping[str, Any]]:
    manifest_by_field = {
        "categories": list(CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SNAPSHOT_SHA,
        "source": {
            "source_key": TEXAS_SOURCE_KEY,
            "source_kind": "state_regulator",
            "agency": AGENCY,
            "jurisdiction": "TX",
            "coverage_scope": COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SNAPSHOT_SHA,
        },
    }
    return [
        {
            **fact,
            "publication_source_key": TEXAS_SOURCE_KEY,
            "generation_id": run_id,
            "source_published_at": datetime(2026, 12, 21, 0, 0, 0),
            "run_status": "completed",
            "run_schema_version": SCHEMA_VERSION,
            "run_jurisdiction": "TX",
            "source_manifest": manifest_by_field,
        }
        for fact in facts
    ]


def test_bind_texas_md_emits_public_facts_and_withholds_sensitive_actions():
    """Verify MD binding, sensitive disciplinary action isolation, and serving composition."""
    roster_evidence = _roster_evidence()
    md_record = parse_texas_roster(
        [
            _tx_row(
                disciplinary_status="SEE PREVIOUS ORDER",
                disciplinary_status_date="03/21/2025",
                current_board_action_date="03/21/2025",
                current_board_action_description="Synthetic board order termination notice.",
            )
        ],
        evidence=roster_evidence,
    )[0]

    md_source_record, md_facts = bind_texas_provider(
        md_record,
        candidates=[_tx_candidate()],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=roster_evidence,
        row_number=1,
    )
    assert md_source_record["match_status"] == "deterministic"
    assert md_source_record["matched_npi"] == SYNTHETIC_NPI
    assert {fact["category"] for fact in md_facts} == {"licenses", "locations", "regulatory_actions"}
    action_fact = next(fact for fact in md_facts if fact["category"] == "regulatory_actions")
    assert action_fact["sensitive"] is True
    assert action_fact["public_default"] is False
    assert all(fact["category"] != "demographics" for fact in md_facts)

    projection = _state_projection(
        SYNTHETIC_NPI, _tx_projection_rows(roster_evidence["run_id"], md_facts), source_key=TEXAS_SOURCE_KEY
    )
    assert projection is not None
    merged = merge_state_profile_projection(SYNTHETIC_NPI, None, projection)
    composed = compose_provider_profile(SYNTHETIC_NPI, state_projection=merged, fhir_profile=None)
    assert composed is not None
    assert len(composed["categories"]["licenses"]["items"]) == 1
    assert "C2589" in composed["categories"]["licenses"]["items"][0]["display"]
    assert len(composed["categories"]["locations"]["items"]) == 1
    assert "AUSTIN" in composed["categories"]["locations"]["items"][0]["display"]
    assert composed["categories"].get("regulatory_actions", {}).get("items", []) == []


def test_bind_texas_pit_allows_student_taxonomy_grouping():
    """Verify Physician-in-Training permits bind cleanly against Student, Health Care taxonomy."""
    roster_evidence = _roster_evidence()
    pit_record = parse_texas_roster(
        [
            _tx_row(
                license_number="BP10000004",
                license_type="Physician-in-Training Permit",
                degree="PIT",
                first_name="TAYLOR",
                last_name="RESIDENT",
                suffix="",
                practice_address="",
                practice_city="",
            )
        ],
        evidence=roster_evidence,
    )[0]
    pit_candidate = _tx_candidate(
        npi=SYNTHETIC_PIT_NPI,
        joined_npi=SYNTHETIC_PIT_NPI,
        license_number="BP10000004",
        first_name="Taylor",
        middle_name="",
        last_name="Resident",
        suffix="",
        taxonomy="390200000X",
        joined_taxonomy_code="390200000X",
        taxonomy_grouping="Student, Health Care",
    )
    pit_source_record, pit_facts = bind_texas_provider(
        pit_record,
        candidates=[pit_candidate],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=roster_evidence,
        row_number=2,
    )
    assert pit_source_record["match_status"] == "deterministic"
    assert pit_source_record["matched_npi"] == SYNTHETIC_PIT_NPI
    assert [fact["category"] for fact in pit_facts] == ["licenses"]


def test_texas_binding_rejects_suffix_conflict_and_ambiguous_npis():
    """Verify suffix mismatches and multi-NPI ties never bind deterministically."""
    evidence = _roster_evidence()
    md_record = parse_texas_roster([_tx_row()], evidence=evidence)[0]

    conflict_rec, _ = bind_texas_provider(
        md_record,
        candidates=[_tx_candidate(suffix="Sr.")],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert conflict_rec["match_status"] == "identity_conflict"
    assert conflict_rec["matched_npi"] is None

    ambiguous_rec, _ = bind_texas_provider(
        md_record,
        candidates=[_tx_candidate(), _tx_candidate(npi=SYNTHETIC_PIT_NPI, joined_npi=SYNTHETIC_PIT_NPI)],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=2,
    )
    assert ambiguous_rec["match_status"] == "ambiguous"
    assert ambiguous_rec["matched_npi"] is None


def test_texas_binding_ignores_cross_board_non_physician_license_collisions():
    """Verify unrelated non-physician boards sharing a license number do not block physician binding."""
    evidence = _roster_evidence()
    md_record = parse_texas_roster([_tx_row(license_number="48893")], evidence=evidence)[0]
    physician_candidate = _tx_candidate(license_number="48893")
    pharmacist_candidate = _tx_candidate(
        npi=SYNTHETIC_PIT_NPI,
        joined_npi=SYNTHETIC_PIT_NPI,
        license_number="48893",
        first_name="Jordan",
        middle_name="",
        last_name="Unrelated",
        suffix="",
        taxonomy="183500000X",
        joined_taxonomy_code="183500000X",
        taxonomy_grouping="Pharmacy Service Providers",
    )
    matched_rec, _ = bind_texas_provider(
        md_record,
        candidates=[pharmacist_candidate, physician_candidate],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=1,
    )
    assert matched_rec["match_status"] == "deterministic"
    assert matched_rec["matched_npi"] == SYNTHETIC_NPI

    only_pharmacist_rec, _ = bind_texas_provider(
        md_record,
        candidates=[pharmacist_candidate],
        snapshot_sha256=SYNTHETIC_SNAPSHOT_SHA,
        roster_evidence=evidence,
        row_number=2,
    )
    assert only_pharmacist_rec["match_status"] == "unmatched"
    assert only_pharmacist_rec["matched_npi"] is None


def test_texas_control_worker_archive_and_cli_registration():
    """Verify control-plane, worker-spec, lifecycle, archive, serving, and CLI wiring."""
    assert "texas-tmb-profile" in control_imports._PROFILE_SOURCES
    assert "texas-tmb-profile" in control_imports._SINGLE_JOB_ADAPTERS
    assert "texas-tmb-profile" in control_imports._CANCELABLE_IMPORTERS
    assert control_imports._importer_family("texas-tmb-profile") == "provider"
    assert any(spec.queue == "arq:TexasTMBProfile" for spec in control_workers._START_WORKERS)
    assert process.TexasTMBProfile.max_jobs == 1
    assert control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.texas_profile"] == "texas-tmb-profile"
    assert archive.SOURCES["texas-tmb-profile"] == ("texas-tmb", SCHEMA_VERSION, "TX")
    assert TEXAS_SOURCE_KEY in STATE_SOURCE_KEYS
    assert "currently_licensed='Y'" in TEXAS_SOCRATA_CONFIG.where_clause
    assert tx_profile.texas_tmb_profile.callback is not None
    with pytest.raises(click.UsageError):
        tx_profile.texas_tmb_profile.callback()


def _install_texas_import_fakes(
    monkeypatch,
    tmp_path: Path,
) -> tuple[list[tuple[int, int]], list[dict[str, Any]]]:
    monkeypatch.setenv("HLTHPRT_TX_TMB_ARTIFACT_ROOT", str(tmp_path))
    monkeypatch.setattr(tx_profile, "ensure_tables", _noop_async)
    monkeypatch.setattr(tx_profile.store, "read_publication", _return_none_async)
    monkeypatch.setattr(tx_profile.store, "claim_run", _noop_async)
    monkeypatch.setattr(tx_profile.store, "update_run", _noop_async)
    monkeypatch.setattr(tx_profile.store, "retain_source_history", _noop_async)
    monkeypatch.setattr(tx_profile, "_progress", lambda *args, **kwargs: None)

    captured_batches: list[tuple[int, int]] = []
    captured_artifacts: list[dict[str, Any]] = []

    async def _fake_snapshot(state_code: str, schema: str, progress) -> dict[str, Any]:
        assert state_code == "TX"
        await progress(1, 1)
        return {
            "schema_version": "tx-nppes-retained-snapshot/v1",
            "coverage_scope": "all_current_literal_tx_license_occurrences",
            "source_schema": schema,
            "source_state": "TX",
            "row_count": 1,
            "registry_rows": [_tx_candidate()],
        }

    async def _fake_acquire(directory: Path, config, *, run_id: str, artifact_id: str, checkpoint=None):
        del directory, config
        if checkpoint is not None:
            await checkpoint()
        return [_tx_row()], {**_roster_evidence(), "run_id": run_id, "artifact_id": artifact_id}

    async def _fake_persist(source_records: list[dict[str, Any]], retained_facts: list[dict[str, Any]]) -> None:
        captured_batches.append((len(source_records), len(retained_facts)))

    async def _fake_upsert(model, artifact_rows: list[dict[str, Any]], conflict_col: str) -> None:
        del model, conflict_col
        captured_artifacts.extend(artifact_rows)

    async def _fake_complete(ctx, task, run_by_field, metrics_by_name) -> dict[str, Any]:
        del ctx, task
        tx_profile.store._manifest(run_by_field)
        return {"run_id": run_by_field["run_id"], "metrics": metrics_by_name}

    monkeypatch.setattr(tx_profile, "capture_state_npi_snapshot", _fake_snapshot)
    monkeypatch.setattr(tx_profile, "acquire_socrata_csv_pages", _fake_acquire)
    monkeypatch.setattr(tx_profile, "_persist_batch", _fake_persist)
    monkeypatch.setattr(tx_profile, "_upsert_rows", _fake_upsert)
    monkeypatch.setattr(
        tx_profile,
        "completion",
        SimpleNamespace(reconcile_failed_control_runs=_noop_async, complete_run=_fake_complete),
    )
    return captured_batches, captured_artifacts


@pytest.mark.asyncio
async def test_texas_managed_import_profiles_orchestration(tmp_path: Path, monkeypatch):
    """Verify managed Texas import_profiles orchestration and manifest validation."""
    captured_batches, captured_artifacts = _install_texas_import_fakes(monkeypatch, tmp_path)
    import_result = await tx_profile.import_profiles({}, {"run_id": "ctrl-tx-1", "max_providers": 1})
    assert import_result["metrics"]["responses"] == 1
    assert import_result["metrics"]["facts"] == 2
    assert captured_batches == [(1, 2)]
    assert len(captured_artifacts) == 1


def test_texas_store_publication_volume_floor():
    """Verify Texas publication volume floor blocks under-populated initial publications."""
    with pytest.raises(RuntimeError, match="texas_profile_first_publication_too_small"):
        tx_profile.store._publication_volume(
            {"retained_source_records": 10, "matched_public_providers": 5, "received_profiles": 10}, None
        )
    tx_profile.store._publication_volume(
        {"retained_source_records": 100_000, "matched_public_providers": 80_000, "received_profiles": 100_000}, None
    )


async def _noop_async(*args: Any, **kwargs: Any) -> None:
    del args, kwargs


async def _return_none_async(*args: Any, **kwargs: Any) -> None:
    del args, kwargs
    return None
