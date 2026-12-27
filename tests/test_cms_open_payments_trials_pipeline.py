# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit and pipeline tests for CMS Open Payments Research PI to ClinicalTrials.gov v2."""

from __future__ import annotations

import asyncio
import hashlib
import json
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import click
import pytest
from sqlalchemy.exc import DBAPIError

import process
from api import control_imports, control_workers
from api import provider_profile as profile_api
from api import provider_profile_cms_open_payments_trials as trials_api
from api.endpoint import npi as npi_api
from process import cms_open_payments_trials as trials_importer
from process import cms_open_payments_trials_acquisition as trials_acq
from process import cms_open_payments_trials_rows as trials_rows
from process import cms_open_payments_trials_store as trials_store
from process import cms_order_referring_rows as order_rows
from process import control_lifecycle
from process import provider_profile_source_store as shared_store
from process import source_profile_result_archive as archive
from process.control_cancel import ImportCancelledError
from tests import source_profile_archive_support as archive_support
from tests.provider_profile_snapshot_test_support import (
    stub_provider_profile_snapshot as stub_provider_profile_snapshot,
)

SYNTHETIC_NPI_A = 1234567893
SYNTHETIC_NPI_B = 1679576722
SYNTHETIC_NPI_C = 1245319599
SYNTHETIC_ORG_NPI = 1003000126
INVALID_LUHN_NPI = "1234567890"
SYNTHETIC_SHA = "a" * 64
SYNTHETIC_RUN_ID = "b" * 64


class _FakeChunkContent:
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks

    async def iter_chunked(self, _size: int):
        for chunk in self._chunks:
            yield chunk


class _FakeStreamResponse:
    def __init__(self, chunks: list[bytes]) -> None:
        self._content = _FakeChunkContent(chunks)

    @property
    def content(self) -> _FakeChunkContent:
        return self._content


class _FakeHttpResp:
    def __init__(self, status: int, body: bytes, headers: dict[str, str] | None = None) -> None:
        self.status = status
        self.headers = headers or {}
        self._content = _FakeChunkContent([body])

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    @property
    def content(self) -> _FakeChunkContent:
        return self._content


def _sample_metastore_items() -> list[dict[str, Any]]:
    return [
        {
            "title": "2025 General Payment Data",
            "identifier": "gen-2025",
            "modified": "2026-06-30",
            "distribution": [{"downloadURL": "https://download.cms.gov/openpayments/OP_DTL_GNRL_PGYR2025.csv"}],
        },
        {
            "title": "2025 Research Payment Data",
            "identifier": "rsrch-2025",
            "modified": "2026-06-30",
            "distribution": [
                {"downloadURL": "https://download.cms.gov/openpayments/readme.pdf"},
                {"downloadURL": "https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2025_P06302026.csv"},
            ],
        },
        {
            "title": "2024 Research Payment Data",
            "identifier": "rsrch-2024",
            "modified": "2026-06-30",
            "distribution": [
                {"downloadURL": "https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2024_P06302026.csv"}
            ],
        },
        {
            "title": "2023 Research Payment Data",
            "identifier": "rsrch-2023",
            "modified": "2026-06-30",
            "distribution": [
                {"downloadURL": "https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2023_P06302026.csv"}
            ],
        },
        {
            "title": "2022 Research Payment Data",
            "identifier": "rsrch-2022",
            "modified": "2026-06-30",
            "distribution": [
                {"downloadURL": "https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2022_P06302026.csv"}
            ],
        },
    ]


def _sample_research_csv_2025() -> str:
    header = (
        "Record_ID,Covered_Recipient_Type,Covered_Recipient_NPI,"
        "Principal_Investigator_1_NPI,Principal_Investigator_2_NPI,Principal_Investigator_3_NPI,"
        "Principal_Investigator_4_NPI,Principal_Investigator_5_NPI,"
        "Total_Amount_of_Payment_USDollars,Form_of_Payment_or_Transfer_of_Value,"
        "Name_of_Study,ClinicalTrials_Gov_Identifier,Program_Year\n"
    )
    csv_rows = [
        (
            f"90001,Covered Recipient Teaching Hospital,{SYNTHETIC_ORG_NPI},"
            f"{SYNTHETIC_NPI_A},{SYNTHETIC_NPI_A},{SYNTHETIC_NPI_B},,,"
            "987654.32,Cash or cash equivalent,Synthetic Cardiology Study,NCT99900001,2025\n"
        ),
        (
            f"90002,Covered Recipient Physician,{SYNTHETIC_NPI_C},,,,,,"
            "54321.10,In-kind items,Synthetic Oncology Study,nct99900002,2025\n"
        ),
        (
            f"90003,Covered Recipient Teaching Hospital,{SYNTHETIC_ORG_NPI},,,,,,"
            "111111.00,Cash,Hospital Only Study,NCT99900003,2025\n"
        ),
        (f"90004,Non-covered Recipient Entity,,{SYNTHETIC_ORG_NPI},,,,,22222.00,Cash,Org PI Study,NCT99900001,2025\n"),
        (f"90005,Covered Recipient Physician,,{SYNTHETIC_NPI_A},,,,,1000.00,Cash,Zero NCT Study,NCT00000000,2025\n"),
        (f"90006,Covered Recipient Physician,,{SYNTHETIC_NPI_A},,,,,1000.00,Cash,Free Text Study Only,,2025\n"),
        (
            f"90007,Covered Recipient Physician,{SYNTHETIC_NPI_B},{INVALID_LUHN_NPI},,,,,"
            "1000.00,Cash,Invalid PI Study,NCT99900004,2025\n"
        ),
        (f"90008,Covered Recipient Physician,,{SYNTHETIC_NPI_A},,,,,1000.00,Cash,Typo NCT Study,NCT99999999,2025\n"),
    ]
    return header + "".join(csv_rows)


def _sample_ctgov_study(
    nct_id: str,
    *,
    brief_title: str = "Synthetic Clinical Trial",
    status: str = "RECRUITING",
    phases: list[str] | None = None,
    start_date: str = "2024-03",
    conditions: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "protocolSection": {
            "identificationModule": {
                "nctId": nct_id,
                "briefTitle": brief_title,
                "officialTitle": f"Official {brief_title}",
            },
            "statusModule": {
                "overallStatus": status,
                "startDateStruct": {"date": start_date},
                "primaryCompletionDateStruct": {"date": "2027-06"},
                "completionDateStruct": {"date": "2028-01"},
                "lastUpdatePostDateStruct": {"date": "2026-09-15"},
            },
            "sponsorCollaboratorsModule": {"leadSponsor": {"name": "Synthetic Research Institute"}},
            "conditionsModule": {"conditions": conditions if conditions is not None else ["Hypertension"]},
            "designModule": {
                "studyType": "INTERVENTIONAL",
                "phases": phases if phases is not None else ["PHASE3"],
            },
        }
    }


def _build_projection_row(
    run_id: str,
    fact_by_field: dict[str, Any],
    *,
    source_key: str = trials_rows.SOURCE_KEY,
    schema_version: str = trials_rows.SCHEMA_VERSION,
    manifest_by_field: dict[str, Any] | None = None,
) -> dict[str, Any]:
    default_manifest_by_field = {
        "categories": list(trials_rows.CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SHA,
        "program_years": [2025, 2024],
        "source": {
            "source_key": trials_rows.SOURCE_KEY,
            "source_kind": trials_rows.SOURCE_KIND,
            "agency": trials_rows.AGENCY,
            "jurisdiction": trials_rows.JURISDICTION,
            "coverage_scope": trials_rows.COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SHA,
            "program_years": [2025, 2024],
        },
    }
    return {
        **fact_by_field,
        "publication_source_key": source_key,
        "generation_id": run_id,
        "source_published_at": datetime(2026, 12, 22, 0, 0, 0),
        "run_status": "completed",
        "run_schema_version": schema_version,
        "run_jurisdiction": trials_rows.JURISDICTION,
        "source_manifest": manifest_by_field or default_manifest_by_field,
    }


def _sample_evidence_by_field() -> dict[str, Any]:
    return {
        "run_id": SYNTHETIC_RUN_ID,
        "artifact_id": "c" * 64,
        "snapshot_sha256": SYNTHETIC_SHA,
        "published_at": datetime(2026, 12, 22, 0, 0, 0),
    }


def _sample_order_referring_projection_row() -> dict[str, Any]:
    order_by_field = {
        "npi": SYNTHETIC_NPI_A,
        "npi_str": str(SYNTHETIC_NPI_A),
        "flags_by_program": {
            "medicare_part_b": True,
            "durable_medical_equipment": True,
            "home_health_agency": False,
            "power_mobility_devices": False,
            "hospice": True,
        },
        "has_conflict": False,
        "row_count": 1,
        "rows": [{"row_number": 1, "raw_fields": {"PARTB": "Y", "DME": "Y", "HHA": "N", "PMD": "N", "HOSPICE": "Y"}}],
    }
    order_evidence_by_field = {
        "run_id": "d" * 64,
        "artifact_id": "e" * 64,
        "content_sha256": SYNTHETIC_SHA,
        "source_url": "https://data.cms.gov/sites/default/files/synth/OrderReferring.csv",
        "dataset_id": "https://data.cms.gov/data-api/v1/dataset/synth/data-viewer",
        "catalog_modified": "2026-12-11",
        "temporal_start": "2026-11-29",
        "temporal_end": "2026-12-05",
        "published_at": datetime(2026, 12, 22, 0, 0, 0),
    }
    _, order_fact = order_rows.build_order_referring_record_and_fact(
        order_by_field,
        evidence_by_field=order_evidence_by_field,
        row_number=1,
    )
    order_manifest_by_field = {
        "categories": list(order_rows.CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SHA,
        "source": {
            "source_key": order_rows.SOURCE_KEY,
            "source_kind": order_rows.SOURCE_KIND,
            "agency": order_rows.AGENCY,
            "jurisdiction": order_rows.JURISDICTION,
            "coverage_scope": order_rows.COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SHA,
        },
    }
    return _build_projection_row(
        "d" * 64,
        order_fact,
        source_key=order_rows.SOURCE_KEY,
        schema_version=order_rows.SCHEMA_VERSION,
        manifest_by_field=order_manifest_by_field,
    )


def _sample_batched_cms_rows() -> list[dict[str, Any]]:
    study_active = trials_rows.normalize_ctgov_study(
        _sample_ctgov_study("NCT99900001", brief_title="Active Trial", status="RECRUITING")
    )
    study_done = trials_rows.normalize_ctgov_study(
        _sample_ctgov_study("NCT99900002", brief_title="Completed Trial", status="COMPLETED")
    )
    assert study_active is not None and study_done is not None
    provider_by_field = {
        "npi": SYNTHETIC_NPI_A,
        "npi_str": str(SYNTHETIC_NPI_A),
        "total_verified_trials": 2,
        "is_capped": False,
        "trials": [
            {
                "nct_id": "NCT99900002",
                "min_year": 2024,
                "max_year": 2024,
                "program_years": [2024],
                "cms_row_count": 1,
                "trial": study_done,
            },
            {
                "nct_id": "NCT99900001",
                "min_year": 2025,
                "max_year": 2025,
                "program_years": [2025],
                "cms_row_count": 2,
                "trial": study_active,
            },
        ],
    }
    _, trial_facts = trials_rows.build_trial_record_and_facts(
        provider_by_field,
        evidence_by_field=_sample_evidence_by_field(),
    )
    return [
        _sample_order_referring_projection_row(),
        _build_projection_row(SYNTHETIC_RUN_ID, trial_facts[0]),
        _build_projection_row(SYNTHETIC_RUN_ID, trial_facts[1]),
    ]


def test_resolve_open_payments_datasets_selects_newest_and_explicit_years():
    """Select Research Payment Data CSVs newest-first and honor max_program_years or explicit years."""
    latest_two = trials_acq.resolve_open_payments_datasets(_sample_metastore_items(), max_program_years=2)
    assert [entry.program_year for entry in latest_two] == [2025, 2024]
    assert all("OP_DTL_RSRCH_" in entry.download_url for entry in latest_two)

    explicit = trials_acq.resolve_open_payments_datasets(_sample_metastore_items(), program_years=[2022, 2025])
    assert [entry.program_year for entry in explicit] == [2025, 2022]

    with pytest.raises(ValueError, match="program_year_missing:2019"):
        trials_acq.resolve_open_payments_datasets(_sample_metastore_items(), program_years=[2019])

    with pytest.raises(ValueError, match="catalog_dataset_missing"):
        trials_acq.resolve_open_payments_datasets([])


@pytest.mark.asyncio
async def test_bounded_csv_streaming_enforces_limits_rejects_html_and_resumes(tmp_path: Path):
    """Enforce max_bytes, HTML rejection, throttled checkpoints, and SHA-verified CSV resume."""
    checkpoint_events: list[int] = []

    async def _record_checkpoint() -> None:
        checkpoint_events.append(1)

    csv_path = tmp_path / "op_dtl_rsrch_2025.csv"
    digest, total_bytes = await trials_acq._stream_bounded_csv_file(
        _FakeStreamResponse([b"a" * 10 for _ in range(10)]),
        csv_path,
        max_bytes=200,
        checkpoint=_record_checkpoint,
        checkpoint_bytes=40,
        checkpoint_seconds=60.0,
    )
    assert len(digest) == 64 and total_bytes == 100
    assert len(checkpoint_events) == 2

    with pytest.raises(RuntimeError, match="unexpected_html_response"):
        await trials_acq._stream_bounded_csv_file(
            _FakeStreamResponse([b"\xef\xbb\xbf<!DOCTYPE html><html>blocked</html>"]),
            tmp_path / "blocked.csv",
            max_bytes=1024,
        )

    with pytest.raises(RuntimeError, match="size_limit_exceeded"):
        await trials_acq._stream_bounded_csv_file(
            _FakeStreamResponse([b"x" * 20, b"y" * 20]),
            tmp_path / "oversize.csv",
            max_bytes=25,
        )

    entry = trials_acq.OpenPaymentsDatasetEntry(
        program_year=2025,
        title="2025 Research Payment Data",
        identifier="rsrch-2025",
        modified="2026-06-30",
        download_url="https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2025.csv",
    )
    (tmp_path / "op_dtl_rsrch_2025.meta.json").write_text(
        json.dumps(
            {
                "download_url": entry.download_url,
                "identifier": entry.identifier,
                "modified": entry.modified,
                "content_sha256": digest,
            }
        ),
        encoding="utf-8",
    )
    resumed = trials_acq._try_resume_csv(tmp_path, entry)
    assert resumed is not None and resumed.is_resumed is True and resumed.content_sha256 == digest


def test_try_resume_csv_rejects_modified_or_identifier_mismatch(tmp_path: Path):
    """Reject cached CSV reuse when catalog modified timestamp or identifier changed."""
    csv_bytes = b"header\nrow\n"
    digest = hashlib.sha256(csv_bytes).hexdigest()
    (tmp_path / "op_dtl_rsrch_2025.csv").write_bytes(csv_bytes)
    entry = trials_acq.OpenPaymentsDatasetEntry(
        program_year=2025,
        title="2025 Research Payment Data",
        identifier="rsrch-2025",
        modified="2026-06-30",
        download_url="https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2025.csv",
    )
    (tmp_path / "op_dtl_rsrch_2025.meta.json").write_text(
        json.dumps(
            {
                "download_url": entry.download_url,
                "identifier": entry.identifier,
                "modified": entry.modified,
                "content_sha256": digest,
            }
        ),
        encoding="utf-8",
    )
    changed_modified = trials_acq.OpenPaymentsDatasetEntry(
        program_year=entry.program_year,
        title=entry.title,
        identifier=entry.identifier,
        modified="2026-07-15",
        download_url=entry.download_url,
    )
    changed_identifier = trials_acq.OpenPaymentsDatasetEntry(
        program_year=entry.program_year,
        title=entry.title,
        identifier="rsrch-2025-v2",
        modified=entry.modified,
        download_url=entry.download_url,
    )
    assert trials_acq._try_resume_csv(tmp_path, changed_modified) is None
    assert trials_acq._try_resume_csv(tmp_path, changed_identifier) is None


@pytest.mark.asyncio
async def test_resume_csv_redownloads_when_catalog_modified_changes(monkeypatch, tmp_path: Path):
    """Re-download when CMS updates modified in place on the same download URL."""
    resume_dir = tmp_path / "prior_run"
    resume_dir.mkdir()
    stale_bytes = b"stale-csv-bytes"
    stale_sha = hashlib.sha256(stale_bytes).hexdigest()
    (resume_dir / "op_dtl_rsrch_2025.csv").write_bytes(stale_bytes)
    (resume_dir / "op_dtl_rsrch_2025.meta.json").write_text(
        json.dumps(
            {
                "program_year": 2025,
                "identifier": "rsrch-2025",
                "modified": "2026-06-30",
                "download_url": "https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2025_P06302026.csv",
                "content_sha256": stale_sha,
                "content_bytes": len(stale_bytes),
            }
        ),
        encoding="utf-8",
    )
    fresh_bytes = _sample_research_csv_2025().encode("utf-8")
    updated_items = _sample_metastore_items()
    updated_items[1]["modified"] = "2026-08-01"
    metastore_bytes = json.dumps(updated_items).encode("utf-8")
    csv_requests = [0]

    class _UpdatedCatalogSession:
        def __init__(self, **_kwargs) -> None:
            self.closed = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            self.closed = True

        def get(self, url: str, **_kwargs):
            if "metastore" in url:
                return _FakeHttpResp(200, metastore_bytes)
            csv_requests[0] += 1
            return _FakeHttpResp(200, fresh_bytes)

    monkeypatch.setattr(trials_acq.aiohttp, "ClientSession", _UpdatedCatalogSession)
    new_run_dir = tmp_path / "new_run"
    new_run_dir.mkdir()
    acquired_files, _ = await trials_acq.acquire_open_payments_csvs(
        new_run_dir,
        run_id=SYNTHETIC_RUN_ID,
        artifact_id="c" * 64,
        max_program_years=1,
        resume_dir=resume_dir,
    )
    assert csv_requests[0] == 1
    assert len(acquired_files) == 1
    assert acquired_files[0].is_resumed is False
    assert acquired_files[0].modified == "2026-08-01"
    assert acquired_files[0].content_bytes == len(fresh_bytes)


def _stage_verified_sample_db(tmp_path: Path) -> tuple[Path, trials_rows.CsvStagingStats]:
    csv_path = tmp_path / "op_dtl_rsrch_2025.csv"
    stage_db_path = tmp_path / "cohort_stage.sqlite3"
    csv_path.write_text(_sample_research_csv_2025(), encoding="utf-8")
    stats = trials_rows.stage_open_payments_csvs([(2025, csv_path)], stage_db_path)
    return stage_db_path, stats


def test_staging_enforces_zero_dollar_type1_and_fail_closed_nct(tmp_path: Path):
    """Stream CSV into SQLite, filter Type-1 NPIs, and prune unverified NCTs fail-closed."""
    stage_db_path, stats = _stage_verified_sample_db(tmp_path)
    assert stats.input_row_count == 8
    assert stats.rows_without_valid_nct == 2
    assert stats.rows_without_valid_npi == 2
    assert stats.invalid_npi_tokens == 1
    assert stats.candidate_npi_count == 4

    remaining, excluded = trials_rows.filter_stage_type1_npis(
        stage_db_path,
        [SYNTHETIC_NPI_A, SYNTHETIC_NPI_B, SYNTHETIC_NPI_C],
    )
    assert remaining == 3 and excluded == 1
    assert trials_rows.select_candidate_nct_ids(stage_db_path) == ["NCT99900001", "NCT99900002", "NCT99999999"]

    study_a = trials_rows.normalize_ctgov_study(
        _sample_ctgov_study("NCT99900001", brief_title="Cardiology Trial", phases=["PHASE2", "NA"])
    )
    study_b = trials_rows.normalize_ctgov_study(
        _sample_ctgov_study(
            "NCT99900002",
            brief_title="Oncology Trial",
            status="COMPLETED",
            phases=["PHASE1", "PHASE2"],
            conditions=[f"Condition {i}" for i in range(15)],
        )
    )
    assert study_a is not None and study_b is not None
    assert study_a["phases"] == ["PHASE2"]
    assert len(study_b["conditions"]) == 10

    verified_links, pruned_links = trials_rows.store_verified_trials(
        stage_db_path,
        {"NCT99900001": study_a, "NCT99900002": study_b},
    )
    assert verified_links == 3 and pruned_links == 1
    cohort = trials_rows.finalize_staged_cohort(stage_db_path)
    assert cohort.verified_provider_count == 3 and cohort.selected_provider_count == 3


def test_trial_fact_builder_omits_all_payment_dollar_fields(tmp_path: Path):
    """Ensure zero Open Payments dollar amounts or transfer fields appear in records or facts."""
    stage_db_path, _ = _stage_verified_sample_db(tmp_path)
    trials_rows.filter_stage_type1_npis(stage_db_path, [SYNTHETIC_NPI_A, SYNTHETIC_NPI_B, SYNTHETIC_NPI_C])
    study_a = trials_rows.normalize_ctgov_study(_sample_ctgov_study("NCT99900001", brief_title="Cardiology Trial"))
    study_b = trials_rows.normalize_ctgov_study(_sample_ctgov_study("NCT99900002", brief_title="Oncology Trial"))
    assert study_a is not None and study_b is not None
    trials_rows.store_verified_trials(stage_db_path, {"NCT99900001": study_a, "NCT99900002": study_b})

    entries = [entry for batch in trials_rows.iter_staged_provider_batches(stage_db_path) for entry in batch]
    assert [entry["npi"] for entry in entries] == sorted([SYNTHETIC_NPI_A, SYNTHETIC_NPI_B, SYNTHETIC_NPI_C])

    serialized_outputs: list[str] = []
    for entry in entries:
        source_record_by_field, facts = trials_rows.build_trial_record_and_facts(
            entry,
            evidence_by_field=_sample_evidence_by_field(),
        )
        serialized_outputs.append(json.dumps(source_record_by_field, default=str))
        serialized_outputs.append(json.dumps(facts, default=str))
        for fact in facts:
            assert fact["value_json"]["clinicaltrials_verified"] is True
            assert fact["value_json"]["url"].startswith("https://clinicaltrials.gov/study/NCT")
            assert fact["sensitive"] is False and fact["public_default"] is True
    combined_json = "\n".join(serialized_outputs)
    for forbidden_token in ("987654", "54321", "USDollars", "payment_amount", "Cash or cash equivalent", "90001"):
        assert forbidden_token not in combined_json


def test_per_provider_trial_sorting_and_top_50_cap(tmp_path: Path):
    """Sort active recruiting trials ahead of completed/terminated trials and cap at 50 per provider."""
    header = (
        "Covered_Recipient_Type,Covered_Recipient_NPI,"
        "Principal_Investigator_1_NPI,Principal_Investigator_2_NPI,Principal_Investigator_3_NPI,"
        "Principal_Investigator_4_NPI,Principal_Investigator_5_NPI,"
        "ClinicalTrials_Gov_Identifier,Program_Year\n"
    )
    csv_lines = [header]
    studies_by_nct: dict[str, dict[str, Any]] = {}
    for idx in range(55):
        nct_id = f"NCT9990{idx:04d}"
        csv_lines.append(f"Covered Recipient Physician,,{SYNTHETIC_NPI_A},,,,,{nct_id},2025\n")
        status = (
            "RECRUITING"
            if idx == 54
            else "ACTIVE_NOT_RECRUITING"
            if idx == 53
            else "TERMINATED"
            if idx < 5
            else "COMPLETED"
        )
        normalized = trials_rows.normalize_ctgov_study(
            _sample_ctgov_study(nct_id, brief_title=f"Study {idx}", status=status, phases=["PHASE3"])
        )
        assert normalized is not None
        studies_by_nct[nct_id] = normalized

    csv_path = tmp_path / "op_dtl_rsrch_2025.csv"
    stage_db_path = tmp_path / "cohort_stage.sqlite3"
    csv_path.write_text("".join(csv_lines), encoding="utf-8")
    trials_rows.stage_open_payments_csvs([(2025, csv_path)], stage_db_path)
    trials_rows.filter_stage_type1_npis(stage_db_path, [SYNTHETIC_NPI_A])
    trials_rows.store_verified_trials(stage_db_path, studies_by_nct)

    entries = [entry for batch in trials_rows.iter_staged_provider_batches(stage_db_path) for entry in batch]
    provider_entry = entries[0]
    assert provider_entry["total_verified_trials"] == 55 and provider_entry["is_capped"] is True
    assert len(provider_entry["trials"]) == trials_rows.MAX_TRIALS_PER_PROVIDER == 50
    assert provider_entry["trials"][0]["nct_id"] == "NCT99900054"
    assert provider_entry["trials"][1]["nct_id"] == "NCT99900053"
    assert "NCT99900000" not in {trial_entry["nct_id"] for trial_entry in provider_entry["trials"]}

    source_record_by_field, facts = trials_rows.build_trial_record_and_facts(
        provider_entry,
        evidence_by_field=_sample_evidence_by_field(),
    )
    assert source_record_by_field["normalized_payload"]["capped"] is True
    assert len(facts) == 50
    assert all(fact["source_json"]["quality_flags"] == ["provider_trial_list_capped_top_50"] for fact in facts)
    assert facts[0]["display"] == "NCT99900054 — Study 54 (Phase 3, Recruiting)"


def _make_fake_ctgov_session(request_params_list: list[dict[str, str]]):
    attempts = [0]

    class _FakeCtgovSession:
        def __init__(self, **_kwargs) -> None:
            self.closed = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            self.closed = True

        def get(self, _url: str, params: dict[str, str]):
            request_params_list.append(dict(params))
            attempts[0] += 1
            if attempts[0] == 1:
                return _FakeHttpResp(429, b"{}", headers={"Retry-After": "0.01"})
            if "pageToken" not in params:
                payload = {
                    "studies": [
                        _sample_ctgov_study("NCT99900001", brief_title="First Study"),
                        _sample_ctgov_study("NCT88800001", brief_title="Alias Study Outside Batch"),
                    ],
                    "nextPageToken": "page-2-token",
                }
                return _FakeHttpResp(200, json.dumps(payload).encode("utf-8"))
            payload = {"studies": [_sample_ctgov_study("NCT99900002", brief_title="Second Study")]}
            return _FakeHttpResp(200, json.dumps(payload).encode("utf-8"))

    return _FakeCtgovSession


@pytest.mark.asyncio
async def test_ctgov_batched_fetch_follows_next_page_token_retries_and_resumes(monkeypatch, tmp_path: Path):
    """Follow nextPageToken so alias matches never truncate batches, retry 429, and resume from cache."""
    request_params_list: list[dict[str, str]] = []
    monkeypatch.setattr(trials_acq.aiohttp, "ClientSession", _make_fake_ctgov_session(request_params_list))
    cache_dir = tmp_path / "ctgov_batches"
    verified_by_nct, metrics_by_name = await trials_acq.fetch_clinical_trials_batches(
        ["NCT99900001", "NCT99900002", "NCT99900099"],
        cache_dir=cache_dir,
        batch_size=50,
        concurrency=1,
        request_interval_seconds=0.0,
    )
    assert set(verified_by_nct) == {"NCT99900001", "NCT99900002"}
    assert "NCT88800001" not in verified_by_nct
    assert metrics_by_name["verified_nct_ids"] == 2
    assert metrics_by_name["unverified_nct_ids"] == 1
    assert metrics_by_name["ctgov_pages_fetched"] == 2
    assert len(request_params_list) == 3

    request_params_list.clear()
    resumed_by_nct, resumed_metrics = await trials_acq.fetch_clinical_trials_batches(
        ["NCT99900001", "NCT99900002", "NCT99900099"],
        cache_dir=tmp_path / "ctgov_batches_resumed",
        resume_cache_dir=cache_dir,
        batch_size=50,
        concurrency=1,
        request_interval_seconds=0.0,
    )
    assert set(resumed_by_nct) == {"NCT99900001", "NCT99900002"}
    assert resumed_metrics["ctgov_cached_batches"] == 1
    assert len(request_params_list) == 0


@pytest.mark.asyncio
async def test_batched_cms_fact_reader_loads_order_and_trials_in_one_query(monkeypatch):
    """Load cms-order-referring and cms-open-payments-trials in a single indexed SQL query."""
    executed_queries: list[tuple[str, dict[str, Any]]] = []
    joined_rows = _sample_batched_cms_rows()

    class _FakeSession:
        async def execute(self, statement, params=None):
            executed_queries.append((str(statement), dict(params or {})))
            return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: joined_rows))

    @asynccontextmanager
    async def transaction():
        yield _FakeSession()

    monkeypatch.setattr(trials_api, "db", SimpleNamespace(transaction=transaction))
    projections = await trials_api.fetch_cms_fact_profile_projections(SYNTHETIC_NPI_A)
    assert len(executed_queries) == 1
    assert type(executed_queries[0][1]["npi"]) is int
    assert executed_queries[0][1]["source_keys"] == ["cms-order-referring", "cms-open-payments-trials"]
    assert [proj["source"]["source_key"] for proj in projections] == [
        "cms-order-referring",
        "cms-open-payments-trials",
    ]
    trial_items = projections[1]["categories"]["clinical_trials"]["items"]
    assert [trial_item["value"]["nct_id"] for trial_item in trial_items] == ["NCT99900001", "NCT99900002"]


@pytest.mark.asyncio
@pytest.mark.parametrize("sqlstate", ["42P01", "3F000", "42501"])
async def test_missing_or_denied_trials_tables_return_empty(monkeypatch, sqlstate):
    """Gracefully return None/[] when provider_profile_* tables are absent or unreadable."""

    class _MissingSession:
        async def execute(self, statement, params=None):
            del params
            orig = type("PgError", (Exception,), {"sqlstate": sqlstate})()
            raise DBAPIError(str(statement), {}, orig)

    @asynccontextmanager
    async def transaction():
        yield _MissingSession()

    monkeypatch.setattr(trials_api, "db", SimpleNamespace(transaction=transaction))
    assert await trials_api.fetch_cms_open_payments_trials_projection(SYNTHETIC_NPI_A) is None
    assert await trials_api.fetch_cms_fact_profile_projections(SYNTHETIC_NPI_A) == []


def _sample_merged_trials_projection() -> dict[str, Any]:
    study = trials_rows.normalize_ctgov_study(_sample_ctgov_study("NCT99900001", brief_title="Endpoint Study"))
    assert study is not None
    provider_by_field = {
        "npi": SYNTHETIC_NPI_A,
        "npi_str": str(SYNTHETIC_NPI_A),
        "total_verified_trials": 1,
        "is_capped": False,
        "trials": [
            {
                "nct_id": "NCT99900001",
                "min_year": 2025,
                "max_year": 2025,
                "program_years": [2025],
                "cms_row_count": 3,
                "trial": study,
            }
        ],
    }
    _, facts = trials_rows.build_trial_record_and_facts(
        provider_by_field,
        evidence_by_field=_sample_evidence_by_field(),
    )
    trial_proj = trials_api.cms_open_payments_trials_projection(
        SYNTHETIC_NPI_A,
        [_build_projection_row(SYNTHETIC_RUN_ID, facts[0])],
    )
    assert trial_proj is not None
    merged = profile_api.merge_state_profile_projection(SYNTHETIC_NPI_A, None, trial_proj)
    assert merged is not None
    return merged


@pytest.mark.asyncio
async def test_profile_endpoint_serves_clinical_trials_and_stable_generation(monkeypatch):
    """Verify /api/v1/npi/id/<npi>/profile projects clinical_trials with stable generation_id."""
    merged = _sample_merged_trials_projection()
    full_profile = profile_api.compose_provider_profile(SYNTHETIC_NPI_A, state_projection=merged, fhir_profile=None)
    paged_profile = profile_api.compose_provider_profile(
        SYNTHETIC_NPI_A,
        state_projection=merged,
        fhir_profile=None,
        requested_categories=["clinical_trials"],
        page_category="clinical_trials",
        page_limit=1,
        page_offset=0,
    )
    assert full_profile is not None and paged_profile is not None
    assert full_profile["generation_id"] == paged_profile["generation_id"]
    assert trials_api.IMPORTANT_CONTEXT in full_profile["important_context"]

    monkeypatch.setattr(npi_api, "fetch_provider_profile_projection", AsyncMock(return_value=merged))
    monkeypatch.setattr(npi_api, "_fetch_provider_directory_profile_map", AsyncMock(return_value={}))
    handler: Any = npi_api.get_provider_profile

    lean_body_by_field = json.loads((await handler(SimpleNamespace(args={}), str(SYNTHETIC_NPI_A))).body)
    lean_profile_by_field = lean_body_by_field["provider_profile"]
    assert lean_profile_by_field["composer_version"] == "provider-profile-composer/v16"
    assert "provider_profile_evidence" not in lean_body_by_field
    assert "sources" not in lean_profile_by_field
    lean_trial_item = lean_profile_by_field["categories"]["clinical_trials"]["items"][0]
    assert {"type", "display", "value"} <= set(lean_trial_item)
    assert "assertions" not in lean_trial_item and "source_ids" not in lean_trial_item

    sources_body_by_field = json.loads(
        (await handler(SimpleNamespace(args={"include_sources": "true"}), str(SYNTHETIC_NPI_A))).body
    )
    assert "provider_profile_evidence" not in sources_body_by_field
    assert "sources" in sources_body_by_field["provider_profile"]
    assert "assertions" in sources_body_by_field["provider_profile"]["categories"]["clinical_trials"]["items"][0]

    evidence_body_by_field = json.loads(
        (
            await handler(
                SimpleNamespace(args={"category": "clinical_trials", "include_evidence": "true"}),
                str(SYNTHETIC_NPI_A),
            )
        ).body
    )
    assert evidence_body_by_field["provider_profile"]["categories"]["clinical_trials"]["total"] == 1
    assert "sources" in evidence_body_by_field["provider_profile"]
    assert "assertions" in evidence_body_by_field["provider_profile"]["categories"]["clinical_trials"]["items"][0]
    assert (
        len(evidence_body_by_field["provider_profile_evidence"]["sources"]["cms-open-payments-trials"]["records"]) == 1
    )
    assert (
        lean_profile_by_field["generation_id"]
        == sources_body_by_field["provider_profile"]["generation_id"]
        == evidence_body_by_field["provider_profile"]["generation_id"]
    )


def _stub_store_and_completion(monkeypatch) -> None:
    monkeypatch.setattr(trials_importer, "ensure_tables", AsyncMock())
    monkeypatch.setattr(trials_importer, "raise_if_cancelled", AsyncMock())
    monkeypatch.setattr(trials_importer, "enqueue_live_progress", lambda **_kw: None)
    monkeypatch.setattr(trials_importer, "_upsert_rows", AsyncMock())
    monkeypatch.setattr(trials_importer.store, "read_publication", AsyncMock(return_value=None))
    monkeypatch.setattr(trials_importer.store, "claim_run", AsyncMock())
    monkeypatch.setattr(trials_importer.store, "finalize_manifest", AsyncMock())
    monkeypatch.setattr(trials_importer.store, "mark_run_failed", AsyncMock())
    monkeypatch.setattr(trials_importer.store, "update_run", AsyncMock())
    monkeypatch.setattr(trials_importer.store, "retain_source_history", AsyncMock())
    monkeypatch.setattr(
        trials_importer,
        "completion",
        SimpleNamespace(
            reconcile_failed_control_runs=AsyncMock(),
            complete_run=AsyncMock(side_effect=lambda _c, _t, _r, metrics: metrics),
        ),
    )


def _stub_import_profiles_dependencies(
    monkeypatch,
    tmp_path: Path,
    persisted_records: list[dict[str, Any]],
    persisted_facts: list[dict[str, Any]],
) -> Path:
    csv_path = tmp_path / "op_dtl_rsrch_2025.csv"
    csv_path.write_text(_sample_research_csv_2025(), encoding="utf-8")
    acquired_files = [
        trials_acq.AcquiredCsvFile(
            program_year=2025,
            path=csv_path,
            download_url="https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2025.csv",
            identifier="rsrch-2025",
            modified="2026-06-30",
            content_sha256=SYNTHETIC_SHA,
            content_bytes=csv_path.stat().st_size,
            is_resumed=False,
        )
    ]
    study_a = trials_rows.normalize_ctgov_study(_sample_ctgov_study("NCT99900001", brief_title="Cardiology Trial"))
    study_b = trials_rows.normalize_ctgov_study(_sample_ctgov_study("NCT99900002", brief_title="Oncology Trial"))
    assert study_a is not None and study_b is not None

    async def _fake_acquire(_dir, *, run_id, artifact_id, **_kwargs):
        return acquired_files, {
            "run_id": run_id,
            "artifact_id": artifact_id,
            "source_url": trials_acq.OPEN_PAYMENTS_METASTORE_URL,
            "snapshot_sha256": SYNTHETIC_SHA,
            "total_content_bytes": csv_path.stat().st_size,
            "program_years": [2025],
            "datasets": [],
            "published_at": datetime(2026, 12, 22, 0, 0, 0),
        }

    async def _fake_persist(records, facts):
        persisted_records.extend(records)
        persisted_facts.extend(facts)

    artifact_root = tmp_path / "artifacts" / trials_importer.ARTIFACT_SUBDIR
    monkeypatch.setenv("HLTHPRT_WORK_ROOT", str(tmp_path / "artifacts"))
    _stub_store_and_completion(monkeypatch)
    monkeypatch.setattr(trials_importer, "acquire_open_payments_csvs", _fake_acquire)
    monkeypatch.setattr(
        trials_importer,
        "fetch_verified_type1_npis",
        AsyncMock(return_value={SYNTHETIC_NPI_A, SYNTHETIC_NPI_B, SYNTHETIC_NPI_C}),
    )
    monkeypatch.setattr(
        trials_importer,
        "fetch_clinical_trials_batches",
        AsyncMock(return_value=({"NCT99900001": study_a, "NCT99900002": study_b}, {"verified_nct_ids": 2})),
    )
    monkeypatch.setattr(trials_importer, "_persist_batch", _fake_persist)
    return artifact_root


@pytest.mark.asyncio
async def test_import_profiles_cleans_stage_db_and_respects_preview_cap(monkeypatch, tmp_path: Path):
    """Run orchestrated import_profiles with max_providers=1, verifying cleanup and manifest output."""
    persisted_records: list[dict[str, Any]] = []
    persisted_facts: list[dict[str, Any]] = []
    artifact_root = _stub_import_profiles_dependencies(monkeypatch, tmp_path, persisted_records, persisted_facts)
    completed = await trials_importer.import_profiles({}, {"run_id": "ctrl-preview-1", "max_providers": 1})
    assert completed["responses"] == 1
    assert len(persisted_records) == 1
    assert len(persisted_facts) >= 1
    run_dirs = [path for path in artifact_root.iterdir() if path.is_dir()]
    assert len(run_dirs) == 1
    assert (run_dirs[0] / "manifest.json").is_file()
    assert not (run_dirs[0] / "cohort_stage.sqlite3").exists()


def test_store_manifest_single_pass_sql_and_volume_guards():
    """Validate store manifest, single-pass retained_counts SQL, multi-fact acceptance, and volume guards."""
    valid_run_by_field = {
        "source_manifest": {
            "control_run_id": "ctrl-trials-1",
            "expected_current_run_id": None,
            "max_providers": None,
            "resume_from": None,
            "categories": ["clinical_trials"],
            "program_years": [2025, 2024],
            "snapshot_sha256": SYNTHETIC_SHA,
            "snapshot_row_count": 500_000,
            "cohort_sha256": "c" * 64,
            "full_cohort_licenses": 25_000,
            "requested_licenses": 25_000,
            "source": {
                "source_key": trials_rows.SOURCE_KEY,
                "source_kind": trials_rows.SOURCE_KIND,
                "jurisdiction": trials_rows.JURISDICTION,
                "agency": trials_rows.AGENCY,
                "coverage_scope": trials_rows.COVERAGE_SCOPE,
                "registry_generation": SYNTHETIC_SHA,
            },
        }
    }
    assert trials_store.store._manifest(valid_run_by_field) == valid_run_by_field["source_manifest"]
    sql_text = str(trials_store.store._retained_counts_statement("mrf"))
    assert "AS duplicate_npis" in sql_text
    assert "AS invalid_bundle_records" in sql_text
    assert "AS invalid_bundle_artifacts" in sql_text

    completed = trials_store.store._completion_metrics(
        valid_run_by_field,
        {"acquisition_complete": True, "responses": 25_000, "facts": 75_000},
        {
            "retained_source_records": 25_000,
            "received_profiles": 25_000,
            "retained_facts": 75_000,
            "matched_public_providers": 25_000,
            "portfolio_only_public_providers": 0,
            "invalid_source_records": 0,
            "invalid_facts": 0,
            "foreign_artifacts": 0,
            "invalid_bundle_artifacts": 0,
            "invalid_bundle_records": 0,
            "duplicate_npis": 0,
        },
    )
    assert completed["retained_facts"] == 75_000

    with pytest.raises(RuntimeError, match="first_publication_too_small"):
        trials_store.store._publication_volume(
            {"retained_source_records": 100, "matched_public_providers": 100, "received_profiles": 100},
            None,
        )


def test_control_worker_archive_us_scope_and_cli_registration():
    """Verify full wiring and non-colliding US archive metadata between cms-order-referring and trials."""
    assert "cms-open-payments-trials" in control_imports._PROFILE_SOURCES
    assert "cms-open-payments-trials" in control_imports._SINGLE_JOB_ADAPTERS
    assert "cms-open-payments-trials" in control_imports._CANCELABLE_IMPORTERS
    assert control_imports._importer_family("cms-open-payments-trials") == "provider"
    assert any(spec.queue == "arq:CMSOpenPaymentsTrials" for spec in control_workers._START_WORKERS)
    assert process.CMSOpenPaymentsTrials.max_jobs == 1
    assert (
        control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.cms_open_payments_trials"]
        == "cms-open-payments-trials"
    )
    assert archive.SOURCES["cms-open-payments-trials"] == (
        "cms-open-payments-trials",
        trials_rows.SCHEMA_VERSION,
        "US",
    )
    assert archive.source_kind_for("cms-open-payments-trials") == "cms_open_payments_clinical_trials"
    order_seed_run = archive_support.retained_run("cms-order-referring")
    trials_seed_run = archive_support.retained_run("cms-open-payments-trials")
    assert order_seed_run["source_manifest"]["categories"] == ["prescribing_authorizations"]
    assert trials_seed_run["source_manifest"]["categories"] == ["clinical_trials"]
    assert trials_importer.cms_open_payments_trials_profile.callback is not None
    with pytest.raises(click.UsageError):
        trials_importer.cms_open_payments_trials_profile.callback()


def test_parse_trials_run_params_validates_inputs():
    """Validate run_id, max_providers, max_program_years, program_years, and resume_from."""
    parsed = trials_importer.parse_trials_run_params(
        {
            "run_id": "ctrl-1",
            "max_providers": 25,
            "max_program_years": 3,
            "program_years": [2024, 2025],
            "resume_from": hashlib.sha256(b"prev").hexdigest(),
        }
    )
    assert parsed.max_providers == 25
    assert parsed.max_program_years == 3
    assert parsed.program_years == (2025, 2024)
    assert parsed.resume_from is not None

    with pytest.raises(ValueError, match="resume_from_invalid"):
        trials_importer.parse_trials_run_params({"run_id": "ctrl-1", "resume_from": "../escape"})


@pytest.mark.asyncio
async def test_claim_trials_run_enforces_resume_fence_before_acquisition(monkeypatch, tmp_path: Path):
    """Verify _claim_trials_run calls store.read_resume_run and store.claim_run before acquisition."""
    prior_run_id = hashlib.sha256(b"failed-prior").hexdigest()
    artifact_root = tmp_path / "artifacts"
    (artifact_root / prior_run_id).mkdir(parents=True)
    read_resume_mock = AsyncMock(return_value={"run_id": prior_run_id})
    claim_run_mock = AsyncMock()
    monkeypatch.setattr(trials_importer, "raise_if_cancelled", AsyncMock())
    monkeypatch.setattr(trials_importer.store, "read_publication", AsyncMock(return_value={"current_run_id": "f" * 64}))
    monkeypatch.setattr(trials_importer.store, "read_resume_run", read_resume_mock)
    monkeypatch.setattr(trials_importer.store, "claim_run", claim_run_mock)
    params = trials_importer.parse_trials_run_params(
        {"run_id": "ctrl-resume-1", "max_providers": 25, "resume_from": prior_run_id}
    )
    run_by_field, _, resume_dir, expected_current = await trials_importer._claim_trials_run(
        {},
        {"run_id": "ctrl-resume-1"},
        params,
        artifact_root,
    )
    read_resume_mock.assert_awaited_once_with(
        prior_run_id,
        max_providers=25,
        expected_current_run_id="f" * 64,
    )
    claim_run_mock.assert_awaited_once_with(run_by_field)
    assert run_by_field["source_manifest"]["acquisition_stage"] == "acquiring"
    assert resume_dir == artifact_root / prior_run_id
    assert expected_current == "f" * 64


def _make_cached_csv_acquirer(events: list[str]):
    async def _acquire_into_run_dir(run_dir: Path, *, run_id: str, artifact_id: str, **_kwargs):
        events.append("acquire")
        csv_path = run_dir / "op_dtl_rsrch_2025.csv"
        csv_text = _sample_research_csv_2025()
        csv_path.write_text(csv_text, encoding="utf-8")
        csv_sha = hashlib.sha256(csv_text.encode("utf-8")).hexdigest()
        (run_dir / "op_dtl_rsrch_2025.meta.json").write_text(
            json.dumps(
                {
                    "program_year": 2025,
                    "identifier": "rsrch-2025",
                    "modified": "2026-06-30",
                    "download_url": "https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2025.csv",
                    "content_sha256": csv_sha,
                    "content_bytes": len(csv_text.encode("utf-8")),
                }
            ),
            encoding="utf-8",
        )
        acquired_files = [
            trials_acq.AcquiredCsvFile(
                program_year=2025,
                path=csv_path,
                download_url="https://download.cms.gov/openpayments/OP_DTL_RSRCH_PGYR2025.csv",
                identifier="rsrch-2025",
                modified="2026-06-30",
                content_sha256=csv_sha,
                content_bytes=len(csv_text.encode("utf-8")),
                is_resumed=False,
            )
        ]
        return acquired_files, {
            "run_id": run_id,
            "artifact_id": artifact_id,
            "source_url": trials_acq.OPEN_PAYMENTS_METASTORE_URL,
            "snapshot_sha256": csv_sha,
            "total_content_bytes": len(csv_text.encode("utf-8")),
            "program_years": [2025],
            "datasets": [],
            "published_at": datetime(2026, 12, 22, 0, 0, 0),
        }

    return _acquire_into_run_dir


def _make_failing_ctgov_fetcher(events: list[str]):
    async def _failing_ctgov(_ncts, *, cache_dir: Path, **_kwargs):
        events.append("ctgov")
        cache_dir.mkdir(parents=True, exist_ok=True)
        (cache_dir / "batch_0000.json").write_text(json.dumps({"studies_by_nct": {}}), encoding="utf-8")
        stage_base = cache_dir.parent / "cohort_stage.sqlite3"
        Path(f"{stage_base}-wal").write_bytes(b"wal")
        Path(f"{stage_base}-shm").write_bytes(b"shm")
        raise RuntimeError("synthetic_ctgov_outage")

    return _failing_ctgov


@pytest.mark.asyncio
async def test_import_profiles_marks_failed_and_keeps_cache_on_ctgov_error(monkeypatch, tmp_path: Path):
    """Claim before acquisition; on CT.gov failure mark run failed, unlink stage DB, and keep resume caches."""
    artifact_root = tmp_path / "artifacts" / trials_importer.ARTIFACT_SUBDIR
    monkeypatch.setenv("HLTHPRT_WORK_ROOT", str(tmp_path / "artifacts"))
    _stub_store_and_completion(monkeypatch)
    events: list[str] = []

    async def _record_claim(_run_row: dict[str, Any]) -> None:
        events.append("claim_run")

    async def _record_fail(_run_id: str, _error: BaseException, *, ctx=None) -> None:
        del ctx
        events.append("mark_run_failed")

    monkeypatch.setattr(trials_importer.store, "claim_run", AsyncMock(side_effect=_record_claim))
    monkeypatch.setattr(trials_importer.store, "mark_run_failed", AsyncMock(side_effect=_record_fail))
    monkeypatch.setattr(trials_importer, "acquire_open_payments_csvs", _make_cached_csv_acquirer(events))
    monkeypatch.setattr(
        trials_importer,
        "fetch_verified_type1_npis",
        AsyncMock(return_value={SYNTHETIC_NPI_A, SYNTHETIC_NPI_B, SYNTHETIC_NPI_C}),
    )
    monkeypatch.setattr(trials_importer, "fetch_clinical_trials_batches", _make_failing_ctgov_fetcher(events))

    with pytest.raises(RuntimeError, match="synthetic_ctgov_outage"):
        await trials_importer.import_profiles({}, {"run_id": "ctrl-ctgov-fail-1"})

    assert events == ["claim_run", "acquire", "ctgov", "mark_run_failed"]
    run_dirs = [path for path in artifact_root.iterdir() if path.is_dir()]
    assert len(run_dirs) == 1
    run_dir = run_dirs[0]
    assert not (run_dir / "cohort_stage.sqlite3").exists()
    assert not (run_dir / "cohort_stage.sqlite3-wal").exists()
    assert not (run_dir / "cohort_stage.sqlite3-shm").exists()
    assert (run_dir / "op_dtl_rsrch_2025.csv").is_file()
    assert (run_dir / "op_dtl_rsrch_2025.meta.json").is_file()
    assert (run_dir / "ctgov_batches" / "batch_0000.json").is_file()


def _stub_store_tx_env(
    monkeypatch,
    runs_by_id: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    claimed_rows: list[dict[str, Any]] = []
    updated_manifests: list[dict[str, Any]] = []

    @asynccontextmanager
    async def _fake_tx():
        yield None

    class _FakeUpdate:
        def where(self, *_args):
            return self

        def values(self, **kwargs):
            updated_manifests.append(kwargs["source_manifest"])
            return self

        async def status(self):
            return None

    async def _fake_read_run(_self, run_id: str) -> dict[str, Any]:
        return runs_by_id[run_id]

    monkeypatch.setattr(
        shared_store,
        "db",
        SimpleNamespace(
            transaction=_fake_tx,
            scalar=AsyncMock(return_value=None),
            update=lambda _table: _FakeUpdate(),
        ),
    )
    monkeypatch.setattr(shared_store, "_claim_import_run", AsyncMock(side_effect=claimed_rows.append))
    monkeypatch.setattr(trials_store.CmsOpenPaymentsTrialsStore, "_lock_source", AsyncMock())
    monkeypatch.setattr(trials_store.CmsOpenPaymentsTrialsStore, "_expected_publication", AsyncMock(return_value=None))
    monkeypatch.setattr(trials_store.CmsOpenPaymentsTrialsStore, "_read_run", _fake_read_run)
    return claimed_rows, updated_manifests


def _sample_lifecycle_runs(
    failed_run_id: str,
    resuming_run_id: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    initial_manifest = trials_importer._initial_source_manifest(
        {"run_id": "ctrl-failed-1"},
        trials_importer.parse_trials_run_params({"run_id": "ctrl-failed-1", "max_providers": 25}),
        expected_current_run_id=None,
    )
    failed_run_by_field = {
        "run_id": failed_run_id,
        "source_key": trials_rows.SOURCE_KEY,
        "jurisdiction": trials_rows.JURISDICTION,
        "schema_version": trials_rows.SCHEMA_VERSION,
        "status": "failed",
        "source_manifest": initial_manifest,
        "finished_at": shared_store._now() - timedelta(minutes=5),
    }
    resuming_manifest = trials_importer._initial_source_manifest(
        {"run_id": "ctrl-resume-2"},
        trials_importer.parse_trials_run_params(
            {"run_id": "ctrl-resume-2", "max_providers": 25, "resume_from": failed_run_id}
        ),
        expected_current_run_id=None,
    )
    resuming_run_by_field = {
        "run_id": resuming_run_id,
        "source_key": trials_rows.SOURCE_KEY,
        "jurisdiction": trials_rows.JURISDICTION,
        "schema_version": trials_rows.SCHEMA_VERSION,
        "status": "running",
        "source_manifest": resuming_manifest,
    }
    finalized_manifest_by_field = {
        "control_run_id": "ctrl-resume-2",
        "expected_current_run_id": None,
        "max_providers": 25,
        "resume_from": failed_run_id,
        "categories": ["clinical_trials"],
        "snapshot_sha256": SYNTHETIC_SHA,
        "snapshot_row_count": 100,
        "cohort_sha256": "c" * 64,
        "full_cohort_licenses": 50,
        "requested_licenses": 25,
        "source": {
            "source_key": trials_rows.SOURCE_KEY,
            "source_kind": trials_rows.SOURCE_KIND,
            "jurisdiction": trials_rows.JURISDICTION,
            "agency": trials_rows.AGENCY,
            "coverage_scope": trials_rows.COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SHA,
        },
    }
    return failed_run_by_field, resuming_run_by_field, finalized_manifest_by_field


@pytest.mark.asyncio
async def test_store_claim_resume_and_finalize_manifest_lifecycle(monkeypatch):
    """Accept failed acquiring runs for resume, reject unfinalized _manifest, and fence finalize_manifest."""
    failed_run_id = "1" * 64
    resuming_run_id = "2" * 64
    failed_run_by_field, resuming_run_by_field, finalized_manifest_by_field = _sample_lifecycle_runs(
        failed_run_id, resuming_run_id
    )
    with pytest.raises(ValueError, match="manifest_invalid"):
        trials_store.store._manifest(failed_run_by_field)
    assert trials_store.store._claim_manifest(failed_run_by_field) == failed_run_by_field["source_manifest"]

    claimed_rows, updated_manifests = _stub_store_tx_env(
        monkeypatch,
        {failed_run_id: failed_run_by_field, resuming_run_id: resuming_run_by_field},
    )
    resumed_candidate = await trials_store.store.read_resume_run(
        failed_run_id, max_providers=25, expected_current_run_id=None
    )
    assert resumed_candidate["run_id"] == failed_run_id
    await trials_store.store.claim_run(resuming_run_by_field)
    assert len(claimed_rows) == 1

    await trials_store.store.finalize_manifest(resuming_run_id, finalized_manifest_by_field)
    assert updated_manifests == [finalized_manifest_by_field]

    tampered_manifest_by_field = {**finalized_manifest_by_field, "max_providers": None, "requested_licenses": 50}
    with pytest.raises(RuntimeError, match="manifest_scope_changed"):
        await trials_store.store.finalize_manifest(resuming_run_id, tampered_manifest_by_field)


@pytest.mark.asyncio
async def test_blocking_staging_runs_off_event_loop_and_aborts_on_cooperative_cancel(monkeypatch, tmp_path: Path):
    """Offload staging off the asyncio loop and abort promptly when cooperative cancellation triggers."""
    csv_path = tmp_path / "op_dtl_rsrch_2025.csv"
    stage_db_path = tmp_path / "cohort_stage.sqlite3"
    csv_path.write_text(_sample_research_csv_2025(), encoding="utf-8")
    preset_cancel = threading.Event()
    preset_cancel.set()
    with pytest.raises(ImportCancelledError):
        trials_rows.stage_open_payments_csvs(
            [(2025, csv_path)],
            stage_db_path,
            cancel_event=preset_cancel,
            cancel_check_interval=1,
        )

    poll_calls = [0]

    async def _cancel_on_second_poll(_ctx, _task) -> None:
        poll_calls[0] += 1
        if poll_calls[0] >= 2:
            raise ImportCancelledError("synthetic cancel")

    monkeypatch.setattr(trials_importer, "raise_if_cancelled", _cancel_on_second_poll)
    heartbeat_ticks = [0]
    stop_heartbeat = asyncio.Event()

    async def _heartbeat() -> None:
        while not stop_heartbeat.is_set():
            heartbeat_ticks[0] += 1
            await asyncio.sleep(0.005)

    def _cancellable_worker(*, cancel_event: threading.Event) -> str:
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            trials_rows._raise_if_cancel_event(cancel_event)
            time.sleep(0.005)
        return "finished"

    heartbeat_task = asyncio.create_task(_heartbeat())
    try:
        with pytest.raises(ImportCancelledError):
            await trials_importer._run_blocking_cancellable(
                {},
                {"run_id": "ctrl-cancel-1"},
                _cancellable_worker,
                pass_cancel_event=True,
                poll_seconds=0.02,
            )
    finally:
        stop_heartbeat.set()
        await heartbeat_task
    assert heartbeat_ticks[0] >= 2
    assert poll_calls[0] >= 2


class _DroppingStreamResp:
    status = 200
    headers: dict[str, str] = {}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    @property
    def content(self):
        class _FailStream:
            async def iter_chunked(self, _size: int):
                yield b"partial,"
                raise trials_acq.aiohttp.ClientError("synthetic drop")

        return _FailStream()


@pytest.mark.asyncio
async def test_acquire_open_payments_csvs_retries_transient_http_and_stream_errors(monkeypatch, tmp_path: Path):
    """Retry 408/503 and mid-stream ClientError up to 3 attempts across metastore and CSV downloads."""
    metastore_attempts = [0]
    csv_attempts = [0]
    sample_csv_bytes = _sample_research_csv_2025().encode("utf-8")
    metastore_bytes = json.dumps(_sample_metastore_items()).encode("utf-8")

    captured_session_headers: list[dict[str, str]] = []

    class _RetryingSession:
        def __init__(self, **kwargs) -> None:
            self.closed = False
            captured_session_headers.append(dict(kwargs.get("headers") or {}))

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            self.closed = True

        def get(self, url: str, **_kwargs):
            if "metastore" in url:
                metastore_attempts[0] += 1
                if metastore_attempts[0] == 1:
                    return _FakeHttpResp(503, b"", headers={"Retry-After": "0.01"})
                return _FakeHttpResp(200, metastore_bytes)
            csv_attempts[0] += 1
            if csv_attempts[0] == 1:
                return _FakeHttpResp(408, b"", headers={"Retry-After": "0.01"})
            if csv_attempts[0] == 2:
                return _DroppingStreamResp()
            return _FakeHttpResp(200, sample_csv_bytes)

    monkeypatch.setattr(trials_acq.aiohttp, "ClientSession", _RetryingSession)
    monkeypatch.setattr(trials_acq.asyncio, "sleep", AsyncMock())
    acquired_files, evidence_by_field = await trials_acq.acquire_open_payments_csvs(
        tmp_path,
        run_id=SYNTHETIC_RUN_ID,
        artifact_id="c" * 64,
        max_program_years=1,
    )
    assert captured_session_headers == [{"Accept": "application/json"}]
    assert metastore_attempts[0] == 2
    assert csv_attempts[0] == 3
    assert len(acquired_files) == 1
    assert acquired_files[0].program_year == 2025
    assert acquired_files[0].content_bytes == len(sample_csv_bytes)
    assert evidence_by_field["program_years"] == [2025]
