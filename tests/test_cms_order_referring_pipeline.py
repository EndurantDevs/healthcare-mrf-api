# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Unit, streaming, SQLite staging, store, projection, and pipeline tests for CMS Order and Referring."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import datetime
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
from api import provider_profile_cms_order_referring as order_api
from api import provider_profile_cms_utilization as util_api
from api.endpoint import npi as npi_api
from process import cms_order_referring as order_importer
from process import cms_order_referring_rows as order_rows
from process import cms_order_referring_store as order_store
from process import control_lifecycle
from process import source_profile_result_archive as archive
from tests.provider_profile_snapshot_test_support import (
    stub_provider_profile_snapshot as stub_provider_profile_snapshot,
)

SYNTHETIC_NPI_A = 1234567893
SYNTHETIC_NPI_B = 1679576722
SYNTHETIC_NPI_C = 1245319599
INVALID_LUHN_NPI = "1234567890"
SYNTHETIC_SHA = "a" * 64


def _sample_catalog() -> dict[str, Any]:
    return {
        "dataset": [
            {
                "identifier": "https://data.cms.gov/data-api/v1/dataset/older-uuid/data-viewer",
                "title": "Order and Referring : 2026-11-01",
                "modified": "2026-11-01",
                "landingPage": {
                    "accessURL": "https://data.cms.gov/provider-characteristics/medicare-provider-supplier-enrollment/order-and-referring",
                },
                "distribution": [
                    {
                        "mediaType": "text/csv",
                        "format": "CSV",
                        "modified": "2026-11-01",
                        "downloadURL": "https://data.cms.gov/sites/default/files/2026-11/older/OrderReferring_20261031.csv",
                    }
                ],
            },
            {
                "identifier": "https://data.cms.gov/data-api/v1/dataset/latest-uuid/data-viewer",
                "title": "Order and Referring : 2026-12-11",
                "modified": "2026-12-11",
                "landingPage": {
                    "accessURL": "https://data.cms.gov/provider-characteristics/medicare-provider-supplier-enrollment/order-and-referring",
                },
                "distribution": [
                    {
                        "title": "Data Dictionary CSV",
                        "mediaType": "text/csv",
                        "format": "CSV",
                        "downloadURL": "https://data.cms.gov/sites/default/files/2026-12/latest/DataDictionary.csv",
                    },
                    {
                        "title": "Order and Referring : 2026-12-11",
                        "mediaType": "text/csv",
                        "format": "CSV",
                        "modified": "2026-12-11",
                        "temporal": [{"startDate": "2026-11-29", "endDate": "2026-12-05"}],
                        "downloadURL": "https://data.cms.gov/sites/default/files/2026-12/latest/OrderReferring_20261210.csv",
                    },
                ],
            },
            {
                "identifier": "https://data.cms.gov/data-api/v1/dataset/unrelated-uuid/data-viewer",
                "title": "Unrelated CMS Dataset",
                "modified": "2026-12-20",
                "distribution": [
                    {
                        "mediaType": "text/csv",
                        "downloadURL": "https://data.cms.gov/sites/default/files/2026-12/other/Other.csv",
                    }
                ],
            },
        ]
    }


def _sample_evidence(run_id: str = "a" * 64, artifact_id: str = "b" * 64) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "artifact_id": artifact_id,
        "source_url": "https://data.cms.gov/sites/default/files/2026-12/latest/OrderReferring_20261210.csv",
        "catalog_url": order_rows.CATALOG_URL,
        "dataset_id": "https://data.cms.gov/data-api/v1/dataset/latest-uuid/data-viewer",
        "dataset_title": "Order and Referring : 2026-12-11",
        "catalog_modified": "2026-12-11",
        "temporal_start": "2026-11-29",
        "temporal_end": "2026-12-05",
        "downloaded_at": "2026-12-21T00:00:00+00:00",
        "content_sha256": SYNTHETIC_SHA,
        "content_bytes": 512,
    }


def _sample_csv_text(*, hospice_header: str = "HOSPICE") -> str:
    return (
        f"NPI,LAST_NAME,FIRST_NAME,PARTB,DME,HHA,PMD,{hospice_header}\n"
        f"{SYNTHETIC_NPI_A},EXAMPLE,ALEX,Y,Y,Y,N,Y\n"
        f"{SYNTHETIC_NPI_B},SAMPLE,TAYLOR,N,N,N,N,N\n"
        f"{SYNTHETIC_NPI_C},SYNTHETIC,JORDAN,N,Y,,N,N\n"
        f"{SYNTHETIC_NPI_C},SYNTHETIC,JORDAN,Y,Y,N,N,N\n"
        f"{INVALID_LUHN_NPI},INVALID,CHECKDIGIT,Y,Y,Y,Y,Y\n"
        "NOTANPI,MALFORMED,ROW,Y,N,N,N,N\n"
    )


def _stage_and_read_entries(
    tmp_path: Path, csv_text: str
) -> tuple[order_rows.StagedOrderReferringCohort, list[dict[str, Any]]]:
    csv_path = tmp_path / "order_referring.csv"
    stage_db_path = tmp_path / "cohort_stage.sqlite3"
    csv_path.write_text(csv_text, encoding="utf-8")
    cohort = order_rows.stage_order_referring_csv(csv_path, stage_db_path)
    entries: list[dict[str, Any]] = []
    for batch in order_rows.iter_staged_cohort_batches(stage_db_path, batch_size=2):
        entries.extend(batch)
    return cohort, entries


def _projection_rows(run_id: str, fact_by_field: dict[str, Any]) -> list[dict[str, Any]]:
    manifest_by_field = {
        "categories": list(order_rows.CATEGORIES),
        "snapshot_sha256": SYNTHETIC_SHA,
        "source": {
            "source_key": order_rows.SOURCE_KEY,
            "source_kind": order_rows.SOURCE_KIND,
            "agency": order_rows.AGENCY,
            "jurisdiction": order_rows.JURISDICTION,
            "coverage_scope": order_rows.COVERAGE_SCOPE,
            "registry_generation": SYNTHETIC_SHA,
            "dataset_id": "https://data.cms.gov/data-api/v1/dataset/latest-uuid/data-viewer",
            "catalog_modified": "2026-12-11",
        },
    }
    return [
        {
            **fact_by_field,
            "publication_source_key": order_rows.SOURCE_KEY,
            "generation_id": run_id,
            "source_published_at": datetime(2026, 12, 21, 0, 0, 0),
            "run_status": "completed",
            "run_schema_version": order_rows.SCHEMA_VERSION,
            "run_jurisdiction": order_rows.JURISDICTION,
            "source_manifest": manifest_by_field,
        }
    ]


def test_resolve_order_referring_catalog_selects_latest_release_over_dictionary():
    """Select the newest OrderReferring CSV distribution and skip data-dictionary CSVs."""
    resolved = order_rows.resolve_order_referring_catalog_entry(_sample_catalog())
    assert resolved.title == "Order and Referring : 2026-12-11"
    assert resolved.modified == "2026-12-11"
    assert resolved.temporal_start == "2026-11-29"
    assert resolved.temporal_end == "2026-12-05"
    assert resolved.download_url.endswith("OrderReferring_20261210.csv")

    with pytest.raises(ValueError, match="catalog_dataset_missing"):
        order_rows.resolve_order_referring_catalog_entry({"dataset": []})

    bad_scheme_by_field = {
        "dataset": [
            {
                "title": "Order and Referring : 2026-12-11",
                "distribution": [{"mediaType": "text/csv", "downloadURL": "http://insecure.example/or.csv"}],
            }
        ]
    }
    with pytest.raises(ValueError, match="download_url_invalid"):
        order_rows.resolve_order_referring_catalog_entry(bad_scheme_by_field)


@pytest.mark.asyncio
async def test_bounded_streaming_helpers_enforce_max_bytes_and_throttle_checkpoints(tmp_path: Path):
    """Streaming helpers enforce max_bytes while reading chunks and throttle checkpoint frequency."""

    class _FakeContent:
        def __init__(self, chunks: list[bytes]) -> None:
            self._chunks = chunks

        async def iter_chunked(self, _size: int):
            for chunk in self._chunks:
                yield chunk

    class _FakeResponse:
        def __init__(self, chunks: list[bytes]) -> None:
            self._content = _FakeContent(chunks)

        @property
        def content(self) -> _FakeContent:
            return self._content

    assert await order_rows._stream_bounded_bytes(_FakeResponse([b"abc", b"def"]), max_bytes=6) == b"abcdef"
    with pytest.raises(RuntimeError, match="size_limit_exceeded"):
        await order_rows._stream_bounded_bytes(_FakeResponse([b"1234", b"5678"]), max_bytes=5)

    checkpoint_events: list[int] = []

    async def _count_checkpoint() -> None:
        checkpoint_events.append(1)

    out_path = tmp_path / "order_referring.csv"
    chunks = [b"x" * 10 for _ in range(10)]
    digest, byte_count = await order_rows._stream_bounded_to_file(
        _FakeResponse(chunks),
        out_path,
        max_bytes=200,
        checkpoint=_count_checkpoint,
        checkpoint_bytes=40,
        checkpoint_seconds=60.0,
    )
    assert len(digest) == 64 and byte_count == 100
    assert len(checkpoint_events) == 2

    oversize_file = tmp_path / "oversize.csv"
    with pytest.raises(RuntimeError, match="size_limit_exceeded"):
        await order_rows._stream_bounded_to_file(
            _FakeResponse([b"x" * 10, b"y" * 10]),
            oversize_file,
            max_bytes=15,
        )


@pytest.mark.parametrize("hospice_header", ["HOSPICE", "HOS"])
def test_stage_order_referring_csv_validates_luhn_deduplicates_and_accepts_hos_alias(tmp_path: Path, hospice_header):
    """Stage CSV in SQLite, skip invalid Luhn NPIs, accept HOSPICE/HOS, and merge duplicate NPIs."""
    cohort, entries = _stage_and_read_entries(tmp_path, _sample_csv_text(hospice_header=hospice_header))
    assert cohort.input_row_count == 6
    assert cohort.invalid_npi_rows == 2
    assert cohort.duplicate_npi_rows == 1
    assert cohort.unique_npi_count == 3
    assert [entry["npi"] for entry in entries] == sorted([SYNTHETIC_NPI_A, SYNTHETIC_NPI_B, SYNTHETIC_NPI_C])

    entries_by_npi = {entry["npi"]: entry for entry in entries}
    assert entries_by_npi[SYNTHETIC_NPI_A]["flags_by_program"] == {
        "medicare_part_b": True,
        "durable_medical_equipment": True,
        "home_health_agency": True,
        "power_mobility_devices": False,
        "hospice": True,
    }
    assert entries_by_npi[SYNTHETIC_NPI_B]["flags_by_program"] == {
        "medicare_part_b": False,
        "durable_medical_equipment": False,
        "home_health_agency": False,
        "power_mobility_devices": False,
        "hospice": False,
    }
    merged_c = entries_by_npi[SYNTHETIC_NPI_C]
    assert merged_c["flags_by_program"] == {
        "medicare_part_b": True,
        "durable_medical_equipment": True,
        "home_health_agency": False,
        "power_mobility_devices": False,
        "hospice": False,
    }
    assert merged_c["quality_flags"] == ["duplicate_npi_flag_conflict"]
    assert len(merged_c["rows"]) == 2


def test_stage_order_referring_csv_rejects_bad_headers_and_preserves_blank_flags(tmp_path: Path):
    """Never fabricate boolean flags for blank CSV cells and fail fast on missing headers."""
    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("NPI,LAST_NAME,FIRST_NAME\n1234567893,EXAMPLE,ALEX\n", encoding="utf-8")
    with pytest.raises(RuntimeError, match="csv_header_invalid"):
        order_rows.stage_order_referring_csv(bad_csv, tmp_path / "bad.sqlite3")

    _, blank_entries = _stage_and_read_entries(
        tmp_path,
        f"NPI,LAST_NAME,FIRST_NAME,PARTB,DME,HHA,PMD,HOSPICE\n{SYNTHETIC_NPI_A},EXAMPLE,ALEX,Y,,N,,\n",
    )
    assert blank_entries[0]["flags_by_program"] == {
        "medicare_part_b": True,
        "durable_medical_equipment": None,
        "home_health_agency": False,
        "power_mobility_devices": None,
        "hospice": None,
    }


def test_order_referring_record_and_fact_shapes_including_duplicate_raw_evidence(tmp_path: Path):
    """Preserve single-row raw_fields and all duplicate raw rows in evidence for multi-row NPIs."""
    _, entries = _stage_and_read_entries(tmp_path, _sample_csv_text())
    entries_by_npi = {entry["npi"]: entry for entry in entries}
    evidence = _sample_evidence()

    source_rec, fact_by_field = order_rows.build_order_referring_record_and_fact(
        entries_by_npi[SYNTHETIC_NPI_A],
        evidence_by_field=evidence,
        row_number=1,
    )
    assert source_rec["matched_npi"] == SYNTHETIC_NPI_A
    assert source_rec["match_status"] == "deterministic"
    assert fact_by_field["category"] == "prescribing_authorizations"
    assert fact_by_field["fact_type"] == "cms_order_and_referring_eligibility"
    assert fact_by_field["display"] == "Medicare order & referring eligible: Part B, DME, HHA, Hospice"
    assert fact_by_field["source_json"]["raw_fields"] == {
        "PARTB": "Y",
        "DME": "Y",
        "HHA": "Y",
        "PMD": "N",
        "HOSPICE": "Y",
    }

    _, all_n_fact = order_rows.build_order_referring_record_and_fact(
        entries_by_npi[SYNTHETIC_NPI_B],
        evidence_by_field=evidence,
        row_number=2,
    )
    assert "no active Part B, DME, HHA, PMD, or Hospice flags" in all_n_fact["display"]
    assert all_n_fact["value_json"]["eligible_programs"] == []

    _, dup_fact = order_rows.build_order_referring_record_and_fact(
        entries_by_npi[SYNTHETIC_NPI_C],
        evidence_by_field=evidence,
        row_number=3,
    )
    dup_raw_rows = dup_fact["source_json"]["raw_fields"]["rows"]
    assert len(dup_raw_rows) == 2
    assert [raw_entry["PARTB"] for raw_entry in dup_raw_rows] == ["N", "Y"]
    assert dup_fact["source_json"]["quality_flags"] == ["duplicate_npi_flag_conflict"]


def _sample_util_projection(npi: int) -> dict[str, Any] | None:
    return util_api.cms_utilization_projection(
        npi,
        [
            {
                "year": 2026,
                "measure_cd": "Skin biopsy",
                "count_display": "1-10",
                "prf_rate": None,
                "source": "cms_n0yb-util",
                "updated_at": datetime(2026, 10, 2, 20, 21, 4),
            }
        ],
    )


def test_order_referring_and_utilization_compose_cleanly(tmp_path: Path):
    """Compose CMS Order & Referring and CMS Utilization together with intact provenance and generation_id."""
    _, entries = _stage_and_read_entries(tmp_path, _sample_csv_text())
    entry_a = next(entry for entry in entries if entry["npi"] == SYNTHETIC_NPI_A)
    evidence = _sample_evidence()
    _, fact_by_field = order_rows.build_order_referring_record_and_fact(
        entry_a, evidence_by_field=evidence, row_number=1
    )

    order_proj = order_api.cms_order_referring_projection(
        SYNTHETIC_NPI_A,
        _projection_rows(evidence["run_id"], fact_by_field),
    )
    assert order_proj is not None
    merged = profile_api.merge_state_profile_projection(
        SYNTHETIC_NPI_A,
        None,
        _sample_util_projection(SYNTHETIC_NPI_A),
    )
    merged = profile_api.merge_state_profile_projection(SYNTHETIC_NPI_A, merged, order_proj)
    composed = profile_api.compose_provider_profile(SYNTHETIC_NPI_A, state_projection=merged, fhir_profile=None)
    assert composed is not None

    auth_items = composed["categories"]["prescribing_authorizations"]["items"]
    assert len(auth_items) == 1
    assert auth_items[0]["type"] == "cms_order_and_referring_eligibility"
    assert auth_items[0]["source_kinds"] == ["cms_order_referring"]
    assert auth_items[0]["value"]["medicare_part_b"] is True
    assert auth_items[0]["value"]["power_mobility_devices"] is False
    assert composed["categories"]["services"]["total"] == 1
    assert order_api.IMPORTANT_CONTEXT in composed["important_context"]
    assert util_api.IMPORTANT_CONTEXT in composed["important_context"]
    assert set(composed["source_generations"]) == {"cms-doctors-utilization", "cms-order-referring"}

    paged = profile_api.compose_provider_profile(
        SYNTHETIC_NPI_A,
        state_projection=merged,
        fhir_profile=None,
        requested_categories=["prescribing_authorizations"],
        page_category="prescribing_authorizations",
        page_limit=5,
        page_offset=0,
    )
    assert paged is not None and paged["generation_id"] == composed["generation_id"]
    evidence_payload = profile_api.compose_provider_profile_evidence(
        state_projection=merged,
        fhir_evidence=None,
        provider_profile=composed,
    )
    assert evidence_payload is not None
    assert len(evidence_payload["sources"]["cms-order-referring"]["records"]) == 1
    assert len(evidence_payload["sources"]["cms-doctors-utilization"]["records"]) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("sqlstate", ["42P01", "3F000", "42501"])
async def test_missing_or_denied_order_referring_tables_return_none(monkeypatch, sqlstate):
    """Gracefully return None when provider_profile_* tables are absent or unreadable."""

    class _MissingSession:
        async def execute(self, statement, params=None):
            del params
            orig = type("PgError", (Exception,), {"sqlstate": sqlstate})()
            raise DBAPIError(str(statement), {}, orig)

    @asynccontextmanager
    async def transaction():
        yield _MissingSession()

    monkeypatch.setattr(order_api, "db", SimpleNamespace(transaction=transaction))
    assert await order_api.fetch_cms_order_referring_projection(SYNTHETIC_NPI_A) is None


def test_order_referring_store_manifest_and_single_pass_counts_sql():
    """Validate manifest rules and consolidated single-pass retained_counts SQL."""
    valid_run_by_field = {
        "source_manifest": {
            "control_run_id": "ctrl-order-1",
            "expected_current_run_id": None,
            "max_providers": None,
            "resume_from": None,
            "categories": ["prescribing_authorizations"],
            "snapshot_sha256": SYNTHETIC_SHA,
            "snapshot_row_count": 2_000_000,
            "cohort_sha256": "b" * 64,
            "full_cohort_licenses": 1_500_000,
            "requested_licenses": 1_500_000,
            "source": {
                "source_key": order_rows.SOURCE_KEY,
                "source_kind": order_rows.SOURCE_KIND,
                "jurisdiction": order_rows.JURISDICTION,
                "agency": order_rows.AGENCY,
                "coverage_scope": order_rows.COVERAGE_SCOPE,
                "registry_generation": SYNTHETIC_SHA,
            },
        }
    }
    assert order_store.store._manifest(valid_run_by_field) == valid_run_by_field["source_manifest"]

    bad_source = json.loads(json.dumps(valid_run_by_field))
    bad_source["source_manifest"]["source"]["source_kind"] = "state_regulator"
    with pytest.raises(ValueError, match="manifest_source_invalid"):
        order_store.store._manifest(bad_source)

    sql_text = str(order_store.store._retained_counts_statement("mrf"))
    assert "AS duplicate_npis" in sql_text
    assert "AS invalid_bundle_records" in sql_text
    assert "AS invalid_bundle_artifacts" in sql_text


def test_order_referring_store_publication_volume_guards():
    """Reject too-small first publications and steep volume drops vs incumbent."""
    with pytest.raises(RuntimeError, match="first_publication_too_small"):
        order_store.store._publication_volume(
            {"retained_source_records": 500, "matched_public_providers": 500, "received_profiles": 500},
            None,
        )

    incumbent_by_metric = {
        "retained_source_records": 2_000_000,
        "matched_public_providers": 2_000_000,
        "received_profiles": 2_000_000,
    }
    order_store.store._publication_volume(
        {
            "retained_source_records": 1_800_000,
            "matched_public_providers": 1_800_000,
            "received_profiles": 1_800_000,
        },
        incumbent_by_metric,
    )
    with pytest.raises(RuntimeError, match="publication_volume_drop:retained_source_records"):
        order_store.store._publication_volume(
            {
                "retained_source_records": 1_500_000,
                "matched_public_providers": 1_800_000,
                "received_profiles": 1_800_000,
            },
            incumbent_by_metric,
        )


def test_order_referring_control_worker_archive_and_cli_registration():
    """Verify CMS Order & Referring control-plane, worker-spec, lifecycle, archive, and CLI wiring."""
    assert "cms-order-referring" in control_imports._PROFILE_SOURCES
    assert "cms-order-referring" in control_imports._SINGLE_JOB_ADAPTERS
    assert "cms-order-referring" in control_imports._CANCELABLE_IMPORTERS
    assert control_imports._importer_family("cms-order-referring") == "provider"
    assert any(spec.queue == "arq:CMSOrderReferring" for spec in control_workers._START_WORKERS)
    assert process.CMSOrderReferring.max_jobs == 1
    assert control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE["process.cms_order_referring"] == "cms-order-referring"
    assert archive.SOURCES["cms-order-referring"] == ("cms-order-referring", order_rows.SCHEMA_VERSION, "US")
    assert archive.source_kind_for("cms-order-referring") == "cms_order_referring"
    assert order_importer.cms_order_referring_profile.callback is not None
    with pytest.raises(click.UsageError):
        order_importer.cms_order_referring_profile.callback()


async def _noop_async(*_args, **_kwargs) -> None:
    return None


async def _return_none_async(*_args, **_kwargs) -> None:
    return None


@pytest.mark.asyncio
async def test_order_referring_import_profiles_streams_batches_and_cleans_stage_db(tmp_path: Path, monkeypatch):
    """Verify import_profiles streams bounded SQLite batches, persists records/facts, and removes scratch DB."""
    monkeypatch.setenv(order_importer.ARTIFACT_ROOT_ENV, str(tmp_path))
    monkeypatch.setattr(order_importer, "ensure_tables", _noop_async)
    monkeypatch.setattr(order_importer.store, "read_publication", _return_none_async)
    monkeypatch.setattr(order_importer.store, "claim_run", _noop_async)
    monkeypatch.setattr(order_importer.store, "update_run", _noop_async)
    monkeypatch.setattr(order_importer.store, "retain_source_history", _noop_async)
    monkeypatch.setattr(order_importer, "_emit_progress", lambda *args, **kwargs: None)
    monkeypatch.setattr(order_importer, "PERSIST_BATCH_SIZE", 1)

    captured_batches: list[tuple[int, int]] = []
    stage_directories: list[Path] = []

    async def _fake_acquire(directory: Path, *, run_id: str, artifact_id: str, checkpoint=None):
        stage_directories.append(directory)
        if checkpoint is not None:
            await checkpoint()
        csv_path = directory / "order_referring.csv"
        csv_path.write_text(_sample_csv_text(), encoding="utf-8")
        return csv_path, _sample_evidence(run_id=run_id, artifact_id=artifact_id)

    async def _fake_persist(source_records: list[dict[str, Any]], retained_facts: list[dict[str, Any]]) -> None:
        captured_batches.append((len(source_records), len(retained_facts)))

    async def _fake_complete(ctx, task, run_by_field, metrics_by_name) -> dict[str, Any]:
        del ctx, task
        return {"run_id": run_by_field["run_id"], "status": "completed", "metrics": metrics_by_name}

    monkeypatch.setattr(order_importer, "acquire_order_referring_csv", _fake_acquire)
    monkeypatch.setattr(order_importer, "_persist_batch", _fake_persist)
    monkeypatch.setattr(order_importer, "_upsert_rows", _noop_async)
    monkeypatch.setattr(
        order_importer,
        "completion",
        SimpleNamespace(reconcile_failed_control_runs=_noop_async, complete_run=_fake_complete),
    )

    completed = await order_importer.import_profiles({}, {"run_id": "run_cms_or_test", "max_providers": 2})
    assert completed["status"] == "completed"
    assert completed["metrics"]["responses"] == 2
    assert completed["metrics"]["facts"] == 2
    assert completed["metrics"]["input_rows"] == 6
    assert completed["metrics"]["invalid_npi_rows"] == 2
    assert completed["metrics"]["duplicate_npi_rows"] == 1
    assert captured_batches == [(1, 1), (1, 1)]
    assert not (stage_directories[0] / "cohort_stage.sqlite3").exists()


@pytest.mark.asyncio
async def test_profile_endpoint_serves_cms_order_referring_facts(monkeypatch):
    """Verify /api/v1/npi/id/<npi>/profile serves CMS Order & Referring facts with evidence."""
    evidence = _sample_evidence()
    _, fact_by_field = order_rows.build_order_referring_record_and_fact(
        {
            "npi": SYNTHETIC_NPI_A,
            "flags_by_program": {
                "medicare_part_b": True,
                "durable_medical_equipment": True,
                "home_health_agency": False,
                "power_mobility_devices": False,
                "hospice": True,
            },
            "quality_flags": [],
            "rows": [
                {
                    "row_number": 1,
                    "raw_fields": {
                        "NPI": str(SYNTHETIC_NPI_A),
                        "PARTB": "Y",
                        "DME": "Y",
                        "HHA": "N",
                        "PMD": "N",
                        "HOSPICE": "Y",
                    },
                }
            ],
        },
        evidence_by_field=evidence,
        row_number=1,
    )
    order_proj = order_api.cms_order_referring_projection(
        SYNTHETIC_NPI_A,
        _projection_rows(evidence["run_id"], fact_by_field),
    )
    merged = profile_api.merge_state_profile_projection(SYNTHETIC_NPI_A, None, order_proj)
    monkeypatch.setattr(npi_api, "fetch_provider_profile_projection", AsyncMock(return_value=merged))
    monkeypatch.setattr(npi_api, "_fetch_provider_directory_profile_map", AsyncMock(return_value={}))
    request = SimpleNamespace(args={"category": "prescribing_authorizations", "limit": "5", "include_evidence": "true"})
    handler: Any = npi_api.get_provider_profile
    response = await handler(request, str(SYNTHETIC_NPI_A))
    body = json.loads(response.body)
    assert response.status == 200
    assert body["provider_profile"]["categories"]["prescribing_authorizations"]["total"] == 1
    assert len(body["provider_profile_evidence"]["sources"]["cms-order-referring"]["records"]) == 1
