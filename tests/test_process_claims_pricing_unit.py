# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import csv
import os
import sys
import tempfile
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

MODULE_PATH = Path(__file__).resolve().parents[1] / "process" / "claims_pricing.py"
MODULE_SPEC = spec_from_file_location("claims_pricing_unit", MODULE_PATH)
claims_pricing = module_from_spec(MODULE_SPEC)
assert MODULE_SPEC and MODULE_SPEC.loader
sys.modules["claims_pricing_unit"] = claims_pricing
MODULE_SPEC.loader.exec_module(claims_pricing)

_find_dataset = claims_pricing._find_dataset
_resolve_sources = claims_pricing._resolve_sources
_row_allowed_for_test = claims_pricing._row_allowed_for_test
_row_value = claims_pricing._row_value
_normalize_state = claims_pricing._normalize_state
_normalize_zip5 = claims_pricing._normalize_zip5
_normalize_state_fips = claims_pricing._normalize_state_fips
_normalize_service_code = claims_pricing._normalize_service_code
_detect_code_system = claims_pricing._detect_code_system
_provider_key = claims_pricing._provider_key
_location_key = claims_pricing._location_key
_is_environment_enabled = claims_pricing._is_environment_enabled
_select_csv_distribution = claims_pricing._select_csv_distribution
_download_sources = claims_pricing._download_sources
_download_source_file = claims_pricing._download_source_file
_split_source_into_chunks = claims_pricing._split_source_into_chunks
_push_objects_with_retry = claims_pricing._push_objects_with_retry
CLAIMS_YEAR_WINDOW = claims_pricing.CLAIMS_YEAR_WINDOW


def test_find_dataset_normalizes_landing_page():
    catalog_map = {
        "dataset": [
            {
                "landingPage": "https://data.cms.gov/x/y/data",
                "title": "dataset-1",
                "distribution": [],
            }
        ]
    }

    result = _find_dataset(catalog_map, "https://data.cms.gov/x/y")
    assert result["title"] == "dataset-1"


def test_find_dataset_pools_yearly_entries_with_document_landing_page():
    def entry(year: int) -> dict:
        return {
            "landingPage": {"@type": "Document", "accessURL": "https://data.cms.gov/x/y"},
            "title": f"dataset : {year}",
            "distribution": [{"downloadURL": f"https://example.com/file_D{year % 100}.csv", "format": "CSV"}],
        }

    catalog_map = {"dataset": [entry(2023), entry(2024), {"landingPage": "https://data.cms.gov/x/z"}]}

    result = _find_dataset(catalog_map, "https://data.cms.gov/x/y")
    assert [item["downloadURL"] for item in result["distribution"]] == [
        "https://example.com/file_D23.csv",
        "https://example.com/file_D24.csv",
    ]


def test_select_csv_distribution_prefers_latest_reporting_year():
    dataset_map = {
        "title": "demo",
        "distribution": [
            {"downloadURL": "https://example.com/file_DY21.csv", "mediaType": "text/csv", "modified": "2025-01-01"},
            {"downloadURL": "https://example.com/file_DY23.csv", "mediaType": "text/csv", "modified": "2024-01-01"},
            {"downloadURL": "https://example.com/file_DY22.csv", "mediaType": "text/csv", "modified": "2026-01-01"},
        ],
    }

    selected = _select_csv_distribution(dataset_map)
    assert selected["downloadURL"].endswith("DY23.csv")


def test_resolve_sources_extracts_urls_and_years():
    catalog_map = {
        "dataset": [
            {
                "landingPage": "https://data.cms.gov/provider-summary-by-type-of-service/medicare-physician-other-practitioners/medicare-physician-other-practitioners-by-provider",
                "title": "providers",
                "distribution": [
                    {"downloadURL": "https://example.com/providers_DY21.csv", "mediaType": "text/csv"},
                    {"downloadURL": "https://example.com/providers_DY22.csv", "mediaType": "text/csv"},
                    {"downloadURL": "https://example.com/providers_DY23.csv", "mediaType": "text/csv"},
                ],
            },
            {
                "landingPage": "https://data.cms.gov/provider-summary-by-type-of-service/medicare-physician-other-practitioners/medicare-physician-other-practitioners-by-provider-and-service",
                "title": "provider_service",
                "distribution": [
                    {"downloadURL": "https://example.com/provider_service_DY21.csv", "mediaType": "text/csv"},
                    {"downloadURL": "https://example.com/provider_service_DY22.csv", "mediaType": "text/csv"},
                    {"downloadURL": "https://example.com/provider_service_DY23.csv", "mediaType": "text/csv"},
                ],
            },
            {
                "landingPage": "https://data.cms.gov/provider-summary-by-type-of-service/medicare-physician-other-practitioners/medicare-physician-other-practitioners-by-geography-and-service",
                "title": "geo_service",
                "distribution": [
                    {"downloadURL": "https://example.com/geo_service_DY21.csv", "mediaType": "text/csv"},
                    {"downloadURL": "https://example.com/geo_service_DY22.csv", "mediaType": "text/csv"},
                    {"downloadURL": "https://example.com/geo_service_DY23.csv", "mediaType": "text/csv"},
                ],
            },
        ]
    }

    resolved = _resolve_sources(catalog_map)
    assert [entry["reporting_year"] for entry in resolved["provider"]] == list(CLAIMS_YEAR_WINDOW)
    assert resolved["provider_service"][0]["url"].startswith("https://example.com/")
    assert resolved["geo_service"][-1]["dataset_title"] == "geo_service"


def test_row_allowed_for_test_is_deterministic_sparse_sample():
    hits = [idx for idx in range(1, 50) if _row_allowed_for_test(idx)]
    assert hits == [11, 22, 33, 44]


def test_row_value_supports_multiple_header_variants():
    row_map = {"Prscrbr_NPI": "12345"}
    assert _row_value(row_map, "PRSCRBR_NPI", "Prscrbr_NPI") == "12345"


def test_normalize_state_and_zip5_helpers():
    assert claims_pricing._to_str(" Los\x00 Angeles ") == "Los Angeles"
    assert claims_pricing._to_str("\x00") is None

    assert _normalize_state("in") == "IN"
    assert _normalize_state(" IN ") == "IN"
    assert _normalize_state("Jill") is None
    assert _normalize_state(None) is None

    assert _normalize_zip5("47501") == "47501"
    assert _normalize_zip5("47501-1234") == "47501"
    assert _normalize_zip5("FNP-C") is None
    assert _normalize_zip5(None) is None

    assert _normalize_state_fips("18") == "18"
    assert _normalize_state_fips("018") == "18"
    assert _normalize_state_fips("18.0") == "18"
    assert _normalize_state_fips("US-18") == "18"
    assert _normalize_state_fips("12345") is None
    assert _normalize_state_fips(None) is None


def test_normalize_service_code_filters_invalid_and_recovers_embedded_code():
    assert _normalize_service_code("99213") == "99213"
    assert _normalize_service_code(" j1030 ") == "J1030"
    assert _normalize_service_code("0124A") == "0124A"
    assert _normalize_service_code("0241u") == "0241U"
    assert _normalize_service_code("Code: J1030 (Injection)") == "J1030"
    assert _normalize_service_code("ESTABLISHED PATIENT OFFICE OR OTHER OUTPATIENT VISIT") is None
    assert _normalize_service_code("Y") is None
    assert _normalize_service_code(None) is None


def test_detect_code_system_distinguishes_cpt_cdt_and_hcpcs():
    assert _detect_code_system("99213") == "CPT"
    assert _detect_code_system("D0120") == "CDT"
    assert _detect_code_system("J1030") == "HCPCS"


@pytest.mark.asyncio
async def test_materialize_code_rows_marks_source_observed_cdt(monkeypatch):
    database_calls = []

    async def fake_status(sql, **params):
        database_calls.append((sql, params))
        return 1

    monkeypatch.setattr(claims_pricing.db, "status", fake_status)

    class_by_name = {"PricingProcedure": SimpleNamespace(__tablename__="pricing_procedure_stage")}
    await claims_pricing._materialize_code_and_crosswalk_rows(class_by_name, "mrf")

    sql_text = "\n".join(sql for sql, _params in database_calls)
    assert "THEN 'CDT'" in sql_text
    assert "source_attribution" in sql_text
    assert "WHERE src.primary_system IN ('CPT', 'CDT')" in sql_text
    assert all(
        params.get("source_attribution") == claims_pricing.SOURCE_OBSERVED_PROCEDURE_ATTRIBUTION
        for _sql, params in database_calls
    )


def test_location_key_uses_bigint_safe_hash_and_includes_pos():
    key = _location_key(1003000126, 2023, 12345, "Boston", "MA", "02118", key_extra="11")
    changed_pos = _location_key(1003000126, 2023, 12345, "Boston", "MA", "02118", key_extra="22")

    assert isinstance(key, int)
    assert -(2**63) <= key < 2**63
    assert key == _location_key(1003000126, 2023, 12345, "Boston", "MA", "02118", key_extra="11")
    assert key != changed_pos


def test_provider_key_uses_bigint_safe_hash():
    key = _provider_key(1003000126, 2023)

    assert isinstance(key, int)
    assert -(2**63) <= key < 2**63
    assert key == _provider_key(1003000126, 2023)
    assert key != _provider_key(1003000126, 2022)


def test_env_bool_parsing(monkeypatch):
    monkeypatch.delenv("HLTHPRT_FAKE_BOOL", raising=False)
    assert _is_environment_enabled("HLTHPRT_FAKE_BOOL", default=True) is True
    monkeypatch.setenv("HLTHPRT_FAKE_BOOL", "false")
    assert _is_environment_enabled("HLTHPRT_FAKE_BOOL", default=True) is False
    monkeypatch.setenv("HLTHPRT_FAKE_BOOL", "YES")
    assert _is_environment_enabled("HLTHPRT_FAKE_BOOL", default=False) is True


@pytest.mark.asyncio
async def test_download_sources_uses_partial_download_in_test_mode(monkeypatch):
    call_count_by_kind = {"head": 0, "full": 0}

    async def fake_head(url, path, max_bytes):
        call_count_by_kind["head"] += 1
        assert max_bytes == claims_pricing.TEST_MAX_DOWNLOAD_BYTES
        with open(path, "wb") as handle:
            handle.write(b"header1,header2\n")

    async def fake_full(url, path):
        call_count_by_kind["full"] += 1
        raise AssertionError("download_it_and_save must not be called in --test mode")

    monkeypatch.setattr(claims_pricing, "_download_csv_head", fake_head)
    monkeypatch.setattr(claims_pricing, "download_it_and_save", fake_full)

    source_by_kind = {"provider": {"url": "https://example.com/providers.csv"}}
    with tempfile.TemporaryDirectory() as tmpdir:
        result = await _download_sources(source_by_kind, tmpdir, test_mode=True)
        assert os.path.exists(result["provider"])
    assert call_count_by_kind["head"] == 1
    assert call_count_by_kind["full"] == 0


@pytest.mark.asyncio
async def test_download_sources_uses_full_download_in_non_test_mode(monkeypatch):
    call_count_by_kind = {"head": 0, "full": 0}

    async def fake_head(url, path, max_bytes):
        call_count_by_kind["head"] += 1
        raise AssertionError("_download_csv_head must not be called in non-test mode")

    async def fake_full(url, path):
        call_count_by_kind["full"] += 1
        with open(path, "wb") as handle:
            handle.write(b"header1,header2\n")

    monkeypatch.setattr(claims_pricing, "_download_csv_head", fake_head)
    monkeypatch.setattr(claims_pricing, "download_it_and_save", fake_full)

    source_by_kind = {"provider": {"url": "https://example.com/providers.csv"}}
    with tempfile.TemporaryDirectory() as tmpdir:
        result = await _download_sources(source_by_kind, tmpdir, test_mode=False)
        assert os.path.exists(result["provider"])
    assert call_count_by_kind["head"] == 0
    assert call_count_by_kind["full"] == 1


@pytest.mark.asyncio
async def test_download_source_file_creates_missing_directory(monkeypatch):
    call_count_by_kind = {"full": 0}

    async def fake_full(url, path):
        call_count_by_kind["full"] += 1
        with open(path, "wb") as handle:
            handle.write(b"col\n")

    monkeypatch.setattr(claims_pricing, "download_it_and_save", fake_full)
    with tempfile.TemporaryDirectory() as tmpdir:
        nested_dir = Path(tmpdir) / "a" / "b" / "c"
        output_path = await _download_source_file(
            "provider",
            {"url": "https://example.com/providers.csv"},
            str(nested_dir),
            test_mode=False,
        )
        assert Path(output_path).exists()
    assert call_count_by_kind["full"] == 1


@pytest.mark.asyncio
async def test_main_enqueues_claims_start(monkeypatch):
    fake_pool = SimpleNamespace(enqueue_job=AsyncMock())
    monkeypatch.setattr(claims_pricing, "create_pool", AsyncMock(return_value=fake_pool))

    result = await claims_pricing.main(test_mode=True, import_id="dev1")

    assert result["ok"] is True
    assert result["queued"] is True
    fake_pool.enqueue_job.assert_awaited_once()
    enqueue_call = fake_pool.enqueue_job.await_args
    assert enqueue_call.args[0] == "claims_pricing_start"
    assert enqueue_call.kwargs["_queue_name"] == claims_pricing.CLAIMS_QUEUE_NAME
    assert enqueue_call.kwargs["_job_id"].startswith("claims_start_")
    assert enqueue_call.args[1]["test_mode"] is True
    assert enqueue_call.args[1]["import_id"] == "dev1"


@pytest.mark.asyncio
async def test_finish_main_enqueues_finalize(monkeypatch):
    fake_pool = SimpleNamespace(enqueue_job=AsyncMock())
    monkeypatch.setattr(claims_pricing, "create_pool", AsyncMock(return_value=fake_pool))

    result = await claims_pricing.finish_main(import_id="dev1", run_id="run_a", test_mode=True)

    assert result["ok"] is True
    assert result["queued"] is True
    assert result["run_id"] == "run_a"
    assert result["import_id"] == "dev1"
    assert result["stage_suffix"]
    fake_pool.enqueue_job.assert_awaited_once()
    enqueue_call = fake_pool.enqueue_job.await_args
    assert enqueue_call.args[0] == "claims_pricing_finalize"
    assert enqueue_call.kwargs["_queue_name"] == claims_pricing.CLAIMS_FINISH_QUEUE_NAME
    assert enqueue_call.kwargs["_job_id"].startswith("claims_finalize_run_a_")
    assert enqueue_call.args[1]["test_mode"] is True


@pytest.mark.asyncio
async def test_split_provider_service_chunks_partition_by_npi(monkeypatch):
    """Every row of one NPI lands in the same chunk."""
    monkeypatch.setattr(claims_pricing, "CLAIMS_CHUNK_TARGET_BYTES", 64)
    monkeypatch.setattr(claims_pricing, "CLAIMS_PROVIDER_DRUG_MAX_BUCKETS", 8)

    with tempfile.TemporaryDirectory() as tmpdir:
        source_path = Path(tmpdir) / "provider_service.csv"
        chunks_dir = Path(tmpdir) / "chunks"
        source_path.write_text(
            "Rndrng_NPI,HCPCS_Cd,HCPCS_Desc,Rndrng_Prvdr_City,Rndrng_Prvdr_State_Abrvtn\n"
            "1000000001,99213,A,X,CA\n"
            "1000000002,99214,B,X,CA\n"
            "1000000001,99215,C,Y,CA\n"
            "1000000003,G0008,D,Z,NY\n",
            encoding="utf-8",
        )

        chunks = await _split_source_into_chunks(
            dataset_key="provider_service",
            source_path=str(source_path),
            chunks_dir=chunks_dir,
            test_mode=False,
        )
        assert chunks

        chunk_path_by_npi = {}
        for chunk in chunks:
            with open(chunk["chunk_path"], "r", encoding="utf-8-sig", newline="") as handle:
                reader = csv.DictReader(handle)
                for provider_service_row in reader:
                    npi = provider_service_row["Rndrng_NPI"]
                    expected_chunk_path = chunk_path_by_npi.setdefault(
                        npi,
                        chunk["chunk_path"],
                    )
                    assert expected_chunk_path == chunk["chunk_path"]

        assert "1000000001" in chunk_path_by_npi
        assert "1000000002" in chunk_path_by_npi
        assert "1000000003" in chunk_path_by_npi


@pytest.mark.asyncio
async def test_split_provider_service_chunks_ignores_overflow_fields(monkeypatch):
    monkeypatch.setattr(claims_pricing, "CLAIMS_CHUNK_TARGET_BYTES", 64)
    monkeypatch.setattr(claims_pricing, "CLAIMS_PROVIDER_DRUG_MAX_BUCKETS", 4)

    with tempfile.TemporaryDirectory() as tmpdir:
        source_path = Path(tmpdir) / "provider_service.csv"
        chunks_dir = Path(tmpdir) / "chunks"
        source_path.write_text(
            "Rndrng_NPI,HCPCS_Cd,HCPCS_Desc,Rndrng_Prvdr_City,Rndrng_Prvdr_State_Abrvtn\n"
            "1000000001,99213,Office visit,Los Angeles,CA,unexpected-overflow\n"
            "1000000002,99214,Office visit,Chicago,IL\n",
            encoding="utf-8",
        )

        chunks = await _split_source_into_chunks(
            dataset_key="provider_service",
            source_path=str(source_path),
            chunks_dir=chunks_dir,
            test_mode=False,
        )

        assert chunks
        for chunk in chunks:
            with open(chunk["chunk_path"], "r", encoding="utf-8-sig", newline="") as handle:
                reader = csv.DictReader(handle)
                assert reader.fieldnames == [
                    "Rndrng_NPI",
                    "HCPCS_Cd",
                    "HCPCS_Desc",
                    "Rndrng_Prvdr_City",
                    "Rndrng_Prvdr_State_Abrvtn",
                ]
                for provider_service_row in reader:
                    assert None not in provider_service_row


@pytest.mark.asyncio
async def test_external_sort_reads_accented_text_exactly(tmp_path):
    """Accented names in a file longer than one read chunk must not repeat or shift any characters."""
    csv_lines = ["Rndrng_NPI,Rndrng_Prvdr_Last_Org_Name,HCPCS_Cd"]
    csv_lines.extend(f"{1000000000 + number},Clínica Señor {number:04d},99213" for number in range(5000))
    source_path = tmp_path / "provider_service.csv"
    source_path.write_text("\n".join(csv_lines) + "\n", encoding="utf-8")

    sorted_path = await claims_pricing._external_sort_csv_by_npi(str(source_path), str(tmp_path))

    assert Path(sorted_path).read_text(encoding="utf-8").splitlines() == csv_lines


@pytest.mark.asyncio
async def test_push_objects_with_retry_retries_deadlock(monkeypatch):
    attempt_count_by_status = {"count": 0}

    async def fake_push(*_args, **_kwargs):
        attempt_count_by_status["count"] += 1
        if attempt_count_by_status["count"] < 3:
            raise RuntimeError("deadlock detected")
        return None

    monkeypatch.setattr(claims_pricing, "push_objects", fake_push)
    monkeypatch.setattr(claims_pricing, "CLAIMS_DB_DEADLOCK_RETRIES", 4)
    monkeypatch.setattr(claims_pricing.asyncio, "sleep", AsyncMock())

    await _push_objects_with_retry([{"provider_key": 1}], SimpleNamespace(__tablename__="pricing_provider"))
    assert attempt_count_by_status["count"] == 3


def test_claims_pricing_test_cap_task_overrides_validate_and_reject_prod():
    assert claims_pricing.TEST_PROVIDER_ROW_LIMIT == 5000
    assert claims_pricing.TEST_PROVIDER_SERVICE_ROW_LIMIT == 10000
    assert claims_pricing.TEST_GEO_SERVICE_ROW_LIMIT == 2000
    assert claims_pricing.TEST_MAX_DOWNLOAD_BYTES == 25 * 1024 * 1024

    with pytest.raises(ValueError, match="requires? test_mode=True"):
        claims_pricing._claims_run_identity({"test_mode": False, "test_max_download_bytes": 1024})
    with pytest.raises(ValueError, match="requires? test_mode=True"):
        claims_pricing._claims_run_identity({"test_mode": False, "test_row_limits": {"provider": 10}})
    with pytest.raises(ValueError, match="Unknown claims pricing test_row_limits dataset key"):
        claims_pricing._claims_run_identity({"test_mode": True, "test_row_limits": {"invalid": 10}})

    run_identity = claims_pricing._claims_run_identity(
        {
            "test_mode": True,
            "test_row_limits": {"provider": 50, "provider_service": 75},
            "test_max_download_bytes": 4096,
        }
    )
    assert run_identity.test_row_limits == {"provider": 50, "provider_service": 75}
    assert run_identity.test_max_download_bytes == 4096


@pytest.mark.asyncio
async def test_claims_pricing_finalize_refuses_live_schema_in_test_mode(monkeypatch):
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    publish_mock = AsyncMock()
    monkeypatch.setattr(claims_pricing, "_materialize_and_publish_claims", publish_mock)
    finalize_spec = claims_pricing._ClaimsFinalizeSpec("imp", "run-test", True, "mrf", "stage_test", 1)

    with pytest.raises(RuntimeError, match="Refusing to publish test-mode claims-pricing run into live schema"):
        await claims_pricing._finish_claims_tables(SimpleNamespace(), finalize_spec, {"test_mode": True})
    publish_mock.assert_not_awaited()

    non_live_spec = claims_pricing._ClaimsFinalizeSpec("imp", "run-test", True, "mrf_sandbox", "stage_test", 1)
    claims_pricing._require_safe_claims_publish_target(non_live_spec, {"test_mode": True})
