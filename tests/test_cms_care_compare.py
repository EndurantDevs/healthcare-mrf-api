# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Focused unit tests for CMS Care Compare migration, catalog parsing, freshness check, and API routes."""

from __future__ import annotations

import asyncio
import datetime as dt
import importlib.util
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import meteorjson as orjson
import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory

from api import care_compare_serving
from api.endpoint import care_compare as care_compare_endpoint
from process.cms_care_compare_catalog import (
    CARE_COMPARE_DATASET_SPECS,
    ResolvedDatasetSource,
    classify_condition_group,
    detect_changed_datasets,
    normalize_ccn,
    normalize_performance_tier,
    parse_asc_quality_row,
    parse_dialysis_row,
    parse_home_health_row,
    parse_hospital_general_row,
    parse_hospital_measure_row,
    parse_nursing_home_row,
    resolve_datasets_from_catalog,
)
from process.cms_star_ratings import (
    _ingest_downloaded_datasets,
    process_cms_star_ratings_data,
    publish_cms_star_ratings_generation,
)

ROOT = Path(__file__).resolve().parents[1]
MIGRATION_PATH = ROOT / "alembic" / "versions" / "20261217150000_cms_care_compare_ratings_and_outcomes.py"


def _load_migration():
    spec = importlib.util.spec_from_file_location("migration_cms_care_compare", MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_migration_is_single_head_with_no_foreign_keys_and_bounded_downgrade(monkeypatch):
    """Verify the Care Compare migration is single-head, FK-free, trigger-free, and bounded on downgrade."""
    mod = _load_migration()
    assert mod.revision == "20261217150000_cms_care_compare_ratings_and_outcomes"
    assert mod.down_revision == "20261217120000_replay_address_canon_v9_and_evidence_match_v2"

    script = ScriptDirectory.from_config(Config(str(ROOT / "alembic.ini")))
    assert script.get_heads() == ["20261226120000_fhir_formulary_named_edition_pointer"]

    executed_statements: list[str] = []
    fake_op = SimpleNamespace(
        get_context=lambda: SimpleNamespace(as_sql=True),
        execute=lambda stmt: executed_statements.append(str(stmt)),
    )
    monkeypatch.setattr(mod, "op", fake_op)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    mod.upgrade()
    mod.downgrade()

    joined = "\n".join(executed_statements)
    for table in mod._ALL_TABLES:
        assert f'CREATE TABLE "mrf"."{table}"' in joined
        assert f'DROP TABLE IF EXISTS "mrf"."{table}" RESTRICT' in joined
    assert "FOREIGN KEY" not in joined.upper()
    assert "REFERENCES " not in joined.upper()
    assert "CREATE TRIGGER" not in joined.upper()
    assert "SET LOCAL lock_timeout = '500ms'" in joined


def test_catalog_resolution_and_monthly_freshness_detection():
    """Verify dataset ID resolution, monthly change detection, and title fallback on ID rotation."""
    catalog_by_key = {
        "dataset": [
            {
                "identifier": spec.default_dataset_id,
                "title": (
                    "Home Health Care - Patient Survey (HHCAHPS) 2025Q2 to 2026Q1"
                    if spec.dataset_key == "home_health_hhcahps"
                    else spec.title_exact[0].title()
                ),
                "modified": "2026-10-26",
                "distribution": [{"downloadURL": f"https://data.cms.gov/provider-data/files/{spec.dataset_key}.csv"}],
            }
            for spec in CARE_COMPARE_DATASET_SPECS
        ]
    }
    resolved_by_key = resolve_datasets_from_catalog(catalog_by_key)
    assert set(resolved_by_key) == {spec.dataset_key for spec in CARE_COMPARE_DATASET_SPECS}
    assert resolved_by_key["asc_quality"].dataset_id == "4jcv-atw7"
    assert resolved_by_key["hospital_outpatient_imaging"].dataset_id == "wkfw-kthe"
    assert resolved_by_key["home_health_hhcahps"].dataset_id == "ccn4-8vby"

    stored_by_key = {
        key: {
            "dataset_id": src.dataset_id,
            "download_url": src.download_url,
            "catalog_modified": src.catalog_modified,
            "http_etag": None,
            "http_last_modified": None,
        }
        for key, src in resolved_by_key.items()
    }
    assert detect_changed_datasets(resolved_by_key, stored_by_key) == []

    stored_by_key["hospital_complications_deaths"]["catalog_modified"] = "2026-07-01"
    assert detect_changed_datasets(resolved_by_key, stored_by_key) == ["hospital_complications_deaths"]

    rotated_catalog_map = {
        "dataset": [
            {
                "identifier": "zzzz-9999" if ds["identifier"] == "ccn4-8vby" else ds["identifier"],
                "title": ds["title"],
                "modified": ds["modified"],
                "distribution": ds["distribution"],
            }
            for ds in catalog_by_key["dataset"]
        ]
    }
    resolved_rotated = resolve_datasets_from_catalog(rotated_catalog_map)
    assert resolved_rotated["home_health_hhcahps"].dataset_id == "zzzz-9999"


def test_catalog_resolution_explicit_overrides_and_retired_env_ignored(monkeypatch):
    """Explicit ID and download URL overrides work; explicit ID disables title fallback; retired env vars are ignored."""
    catalog_by_key = {
        "dataset": [
            {
                "identifier": "custom-1234" if spec.dataset_key == "hospital_general" else spec.default_dataset_id,
                "title": (
                    "Home Health Care - Patient Survey (HHCAHPS) 2025Q2 to 2026Q1"
                    if spec.dataset_key == "home_health_hhcahps"
                    else spec.title_exact[0].title()
                ),
                "modified": "2026-10-26",
                "distribution": [{"downloadURL": f"https://data.cms.gov/provider-data/files/{spec.dataset_key}.csv"}],
            }
            for spec in CARE_COMPARE_DATASET_SPECS
        ]
    }
    monkeypatch.setenv("HLTHPRT_CMS_CC_HOSPITAL_GENERAL_URL", "https://ignored.example/hospital.csv")
    monkeypatch.setenv("HLTHPRT_CMS_CC_ASC_QUALITY_ID", "ignored-id")

    resolved_by_key = resolve_datasets_from_catalog(
        catalog_by_key,
        dataset_id_overrides={"hospital_general": "custom-1234"},
        download_url_overrides={"asc_quality": "https://override.example/asc.csv"},
    )
    assert resolved_by_key["hospital_general"].dataset_id == "custom-1234"
    assert resolved_by_key["hospital_general"].download_url == (
        "https://data.cms.gov/provider-data/files/hospital_general.csv"
    )
    assert resolved_by_key["asc_quality"].dataset_id == "4jcv-atw7"
    assert resolved_by_key["asc_quality"].download_url == "https://override.example/asc.csv"

    with pytest.raises(ValueError, match="hospital_general"):
        resolve_datasets_from_catalog(
            catalog_by_key,
            dataset_id_overrides={"hospital_general": "missing-9999"},
        )


def test_hospital_general_parser():
    """Verify Hospital General Information star rating and measure group parsing."""
    now = dt.datetime(2026, 12, 17, 15, 0, tzinfo=dt.UTC)
    hosp = parse_hospital_general_row(
        {
            "Facility ID": "10001",
            "Facility Name": "SOUTHEAST HEALTH MEDICAL CENTER",
            "Address": "1108 ROSS CLARK CIRCLE",
            "City/Town": "DOTHAN",
            "State": "AL",
            "ZIP Code": "36301",
            "County/Parish": "HOUSTON",
            "Telephone Number": "(334) 793-8701",
            "Hospital Type": "Acute Care Hospitals",
            "Hospital Ownership": "Government - Hospital District or Authority",
            "Emergency Services": "Yes",
            "Meets criteria for birthing friendly designation": "Y",
            "Hospital overall rating": "4",
            "MORT Group Measure Count": "8",
            "Count of Facility MORT Measures": "8",
            "Count of MORT Measures Better": "1",
            "Count of MORT Measures No Different": "7",
            "Count of MORT Measures Worse": "0",
        },
        dataset_id="xubh-q36u",
        source_modified="2026-10-26",
        import_id="20261217",
        now=now,
    )
    assert hosp is not None
    assert hosp["medicare_ccn"] == "010001"
    assert hosp["overall_star_rating"] == Decimal("4.0")
    assert hosp["emergency_services"] is True
    assert hosp["birthing_friendly"] is True
    assert hosp["rating_details"]["measure_groups"]["mortality"]["better"] == 1


def test_snf_parser():
    """Verify Nursing Home / SNF star rating parser."""
    now = dt.datetime(2026, 12, 17, 15, 0, tzinfo=dt.UTC)
    snf = parse_nursing_home_row(
        {
            "CMS Certification Number (CCN)": "015009",
            "Provider Name": "BURNS NURSING HOME, INC.",
            "Provider Address": "701 MONROE STREET NW",
            "City/Town": "RUSSELLVILLE",
            "State": "AL",
            "ZIP Code": "35653",
            "Overall Rating": "2",
            "Health Inspection Rating": "2",
            "Staffing Rating": "4",
            "QM Rating": "4",
            "Long-Stay QM Rating": "5",
            "Short-Stay QM Rating": "3",
            "Number of Certified Beds": "57",
            "Abuse Icon": "N",
            "Number of Fines": "0",
            "Latitude": "34.5149",
            "Longitude": "-87.736",
        },
        dataset_id="4pq5-n9py",
        source_modified="2026-11-01",
        import_id="20261217",
        now=now,
    )
    assert snf is not None
    assert snf["overall_star_rating"] == Decimal("2.0")
    assert snf["staffing_star_rating"] == Decimal("4.0")
    assert snf["long_stay_qm_star_rating"] == Decimal("5.0")
    assert snf["certified_beds"] == 57


def test_home_health_and_dialysis_parsers():
    """Verify Home Health half-star ratings and Dialysis wide-to-long outcome parsing."""
    now = dt.datetime(2026, 12, 17, 15, 0, tzinfo=dt.UTC)
    hh, hh_measures = parse_home_health_row(
        {
            "State": "AK",
            "CMS Certification Number (CCN)": "027001",
            "Provider Name": "ANCHORAGE HOME HEALTH",
            "Address": "4001 DALE STREET",
            "City/Town": "ANCHORAGE",
            "ZIP Code": "99508",
            "Quality of patient care star rating": "3.5",
            "Offers Nursing Care Services": "Yes",
            "DTC Denominator": "1,192",
            "DTC Risk-Standardized Rate": "90.31",
            "DTC Risk-Standardized Rate (Lower Limit)": "87.32",
            "DTC Risk-Standardized Rate (Upper Limit)": "92.62",
            "DTC Performance Categorization": "Better Than National Rate",
        },
        dataset_id="6jpm-sxkc",
        source_modified="2026-09-21",
        import_id="20261217",
        now=now,
    )
    assert hh is not None
    assert hh["overall_star_rating"] == Decimal("3.5")
    assert len(hh_measures) == 1
    assert hh_measures[0]["performance_tier"] == "better"
    assert hh_measures[0]["denominator"] == 1192

    dfc, dfc_measures = parse_dialysis_row(
        {
            "CMS Certification Number (CCN)": "012306",
            "Facility Name": "CHILDRENS HOSPITAL DIALYSIS",
            "Five Star": "5",
            "Address Line 1": "1600 7TH AVENUE SOUTH",
            "City/Town": "BIRMINGHAM",
            "State": "AL",
            "ZIP Code": "35233",
            "# of Dialysis Stations": "7",
            "SMR Date": "01Jan2022-31Dec2025",
            "Patient Survival Category Text": "Better than Expected",
            "Mortality Rate (Facility)": "12.4",
            "Number of Patients included in survival summary": "70",
            "Mortality Rate: Lower Confidence Limit (2.5%)": "5.1",
            "Mortality Rate: Upper Confidence Limit (97.5%)": "24.2",
        },
        dataset_id="23ew-n7w9",
        source_modified="2026-10-22",
        import_id="20261217",
        now=now,
    )
    assert dfc is not None
    assert dfc["overall_star_rating"] == Decimal("5.0")
    assert dfc["certified_beds"] == 7
    smr = next(entry for entry in dfc_measures if entry["measure_id"] == "DFC_SMR")
    assert smr["performance_tier"] == "better"
    assert smr["start_date"] == dt.date(2022, 1, 1)
    assert smr["end_date"] == dt.date(2025, 12, 31)


def test_hospital_outcomes_and_imaging_parsers():
    """Verify hospital complications, outpatient imaging, and condition/tier normalization."""
    now = dt.datetime(2026, 12, 17, 15, 0, tzinfo=dt.UTC)
    comp = parse_hospital_measure_row(
        {
            "Facility ID": "010001",
            "Measure ID": "COMP_HIP_KNEE",
            "Measure Name": "Rate of complications for hip/knee replacement patients",
            "Compared to National": "Better than the National Rate",
            "Denominator": "150",
            "Score": "2.1",
            "Lower Estimate": "1.4",
            "Higher Estimate": "3.0",
            "Start Date": "04/01/2023",
            "End Date": "03/31/2025",
        },
        measure_domain="complications_deaths",
        dataset_id="ynj2-r877",
        now=now,
    )
    assert comp is not None
    assert comp["condition_group"] == "hip_knee"
    assert comp["performance_tier"] == "better"
    assert comp["score_numeric"] == pytest.approx(2.1)

    op10 = parse_hospital_measure_row(
        {
            "Facility ID": "010001",
            "Measure ID": "OP-10",
            "Measure Name": "Abdomen CT Use of Contrast Material",
            "Score": "6.4",
            "Start Date": "07/01/2024",
            "End Date": "06/30/2025",
        },
        measure_domain="outpatient_imaging",
        dataset_id="wkfw-kthe",
        now=now,
    )
    assert op10 is not None
    assert op10["condition_group"] == "imaging"
    assert op10["score_numeric"] == pytest.approx(6.4)
    assert normalize_ccn("10001") == "010001"
    assert normalize_performance_tier("Worse Than the National Rate") == "worse"
    assert normalize_performance_tier("No Different Than the National Rate") == "same"
    assert classify_condition_group("READM_30_CABG", "CABG readmission") == "cabg"
    assert classify_condition_group("SEP_1", "Severe Sepsis and Septic Shock") == "sepsis"
    assert classify_condition_group("MORT_30_STK", "Death rate for stroke patients") == "stroke"


def test_asc_quality_parser_with_direct_npi():
    """Verify ASC wide-to-long unpivoting and direct NPI extraction."""
    now = dt.datetime(2026, 12, 17, 15, 0, tzinfo=dt.UTC)
    asc, asc_measures = parse_asc_quality_row(
        {
            "Facility Name": "NORTHBAY SURGERY CENTER",
            "Facility ID": "05C0001831",
            "NPI": "1003015843",
            "City/Town": "VACAVILLE",
            "State": "CA",
            "ZIP Code": "95687",
            "Year": "2025",
            "ASC-9 Rate*": "92",
            "ASC-9 Footnote": "",
            "ASC-11 Rate*": "96.5",
            "ASC-11 Footnote": "",
            "ASC-12 Total Cases": "1269",
            "ASC-12 Performance Category": "Better Than the National Rate",
            "ASC-12 RSHV Rate": "8.4",
            "ASC-12 Interval Lower Limit": "6.1",
            "ASC-12 Interval Upper Limit": "11.2",
        },
        dataset_id="4jcv-atw7",
        source_modified="2026-10-27",
        import_id="20261217",
        now=now,
    )
    assert asc is not None
    assert asc["source_npi"] == 1003015843
    assert asc["medicare_ccn"] == "05C0001831"
    by_mid = {entry["measure_id"]: entry for entry in asc_measures}
    assert by_mid["ASC-9"]["condition_group"] == "colonoscopy"
    assert by_mid["ASC-11"]["condition_group"] == "cataract"
    assert by_mid["ASC-12"]["performance_tier"] == "better"
    assert by_mid["ASC-12"]["denominator"] == 1269


def test_ingest_downloaded_datasets_rolls_up_counts_and_merges_hcahps(tmp_path):
    """Verify multi-dataset ingestion merges HCAHPS stars and rolls up better/same/worse counts."""
    now = dt.datetime(2026, 12, 17, 15, 0, tzinfo=dt.UTC)
    hosp_csv = tmp_path / "hospital_general.csv"
    hosp_csv.write_text(
        "Facility ID,Facility Name,Address,City/Town,State,ZIP Code,Hospital overall rating\n"
        "010001,GENERAL HOSPITAL,100 MAIN ST,DOTHAN,AL,36301,5\n",
        encoding="utf-8",
    )
    hcahps_csv = tmp_path / "hospital_hcahps.csv"
    hcahps_csv.write_text(
        "Facility ID,Facility Name,HCAHPS Measure ID,HCAHPS Question,Patient Survey Star Rating,"
        "Number of Completed Surveys,Survey Response Rate Percent,Start Date,End Date\n"
        "010001,GENERAL HOSPITAL,H_STAR_RATING,Summary star rating,4,1500,22,01/01/2025,12/31/2025\n",
        encoding="utf-8",
    )
    comp_csv = tmp_path / "hospital_complications_deaths.csv"
    comp_csv.write_text(
        "Facility ID,Facility Name,Measure ID,Measure Name,Compared to National,Denominator,"
        "Score,Lower Estimate,Higher Estimate,Start Date,End Date\n"
        "010001,GENERAL HOSPITAL,COMP_HIP_KNEE,Hip/Knee complications,Better than the National Rate,"
        "200,2.0,1.2,3.1,04/01/2023,03/31/2025\n"
        "010001,GENERAL HOSPITAL,MORT_30_AMI,AMI mortality,No Different than the National Rate,"
        "120,12.1,9.5,14.8,07/01/2022,06/30/2025\n",
        encoding="utf-8",
    )
    downloaded_by_key = {
        "hospital_general": (
            ResolvedDatasetSource(
                "hospital_general", "xubh-q36u", "Hospital General Information", "2026-10-26", "https://example/h.csv"
            ),
            hosp_csv,
            "a" * 64,
        ),
        "hospital_hcahps": (
            ResolvedDatasetSource("hospital_hcahps", "dgck-syfz", "HCAHPS", "2026-10-19", "https://example/hc.csv"),
            hcahps_csv,
            "b" * 64,
        ),
        "hospital_complications_deaths": (
            ResolvedDatasetSource(
                "hospital_complications_deaths", "ynj2-r877", "Complications", "2026-11-20", "https://example/c.csv"
            ),
            comp_csv,
            "c" * 64,
        ),
    }
    facilities, measures, states = _ingest_downloaded_datasets(
        downloaded_by_key, import_id="20261217", now=now, test_mode=False, test_row_limit=100
    )
    assert len(facilities) == 1
    fac = facilities[0]
    assert fac["overall_star_rating"] == Decimal("5.0")
    assert fac["patient_experience_star_rating"] == Decimal("4.0")
    assert fac["survey_completed_count"] == 1500
    assert (fac["measures_total"], fac["measures_better"], fac["measures_same"], fac["measures_worse"]) == (3, 1, 1, 0)
    assert len(measures) == 3
    assert len(states) == 3


def test_monthly_freshness_check_skips_download_and_swap_when_unchanged(monkeypatch):
    """Verify the monthly freshness check skips downloads and table swaps when all 11 datasets match."""
    resolved_by_key = {
        spec.dataset_key: ResolvedDatasetSource(
            dataset_key=spec.dataset_key,
            dataset_id=spec.default_dataset_id,
            dataset_title=spec.dataset_key,
            catalog_modified="2026-11-01",
            download_url=f"https://example/{spec.dataset_key}.csv",
            http_etag='"etag-1"',
        )
        for spec in CARE_COMPARE_DATASET_SPECS
    }
    stored_by_key = {
        key: {
            "dataset_id": src.dataset_id,
            "download_url": src.download_url,
            "catalog_modified": src.catalog_modified,
            "http_etag": src.http_etag,
            "http_last_modified": None,
        }
        for key, src in resolved_by_key.items()
    }
    touched = AsyncMock()
    marked = AsyncMock()
    download_called = AsyncMock(side_effect=AssertionError("download must not run when unchanged"))

    monkeypatch.setattr("process.cms_star_ratings.ensure_database", AsyncMock())
    monkeypatch.setattr(
        "process.cms_star_ratings.fetch_resolved_care_compare_sources", AsyncMock(return_value=resolved_by_key)
    )
    monkeypatch.setattr(
        "process.cms_star_ratings._load_live_source_state", AsyncMock(return_value=(stored_by_key, 5000))
    )
    monkeypatch.setattr("process.cms_star_ratings._touch_source_state_checked_at", touched)
    monkeypatch.setattr("process.cms_star_ratings._download_csv_streaming", download_called)
    monkeypatch.setattr("process.cms_star_ratings.mark_control_run", marked)
    monkeypatch.setattr("process.cms_star_ratings.raise_if_cancelled", AsyncMock())

    worker_ctx_by_key = {
        "import_date": "20261217",
        "context": {"start": dt.datetime.now(dt.UTC), "control_run_id": "run-123"},
    }
    check_summary = asyncio.run(process_cms_star_ratings_data(worker_ctx_by_key, {}))
    assert check_summary["skipped_unchanged"] is True
    assert touched.await_count == 1
    assert download_called.await_count == 0

    asyncio.run(publish_cms_star_ratings_generation(worker_ctx_by_key))
    assert marked.await_count == 1
    assert marked.await_args.kwargs["metrics"]["skipped_unchanged"] is True


def test_care_compare_api_endpoints_validation_and_responses(monkeypatch):
    """Verify Care Compare HTTP handlers enforce parameter validation and serialize JSON responses."""

    class _Req:
        def __init__(self, args: dict[str, str]):
            self.args = args
            self.ctx = SimpleNamespace(sa_session=object())

    resp_bad = asyncio.run(care_compare_endpoint.search_facilities(_Req({"unknown": "1"})))
    assert resp_bad.status == 400
    assert orjson.loads(resp_bad.body)["error"]["code"] == "care_compare_invalid_request"

    search_mock = AsyncMock(
        return_value={"total": 1, "limit": 25, "offset": 0, "has_more": False, "items": [{"medicare_ccn": "010001"}]}
    )
    monkeypatch.setattr(care_compare_endpoint, "search_care_compare_facilities", search_mock)
    resp_ok = asyncio.run(
        care_compare_endpoint.search_facilities(_Req({"facility_type": "hospital", "state": "AL", "min_stars": "4"}))
    )
    assert resp_ok.status == 200
    assert orjson.loads(resp_ok.body)["items"][0]["medicare_ccn"] == "010001"

    monkeypatch.setattr(care_compare_serving, "_require_care_compare_tables", AsyncMock())
    assert asyncio.run(care_compare_endpoint.get_by_npi(_Req({}), "12345")).status == 400

    monkeypatch.setattr(
        care_compare_endpoint,
        "get_care_compare_facility_detail",
        AsyncMock(side_effect=care_compare_serving.CareCompareNotFoundError("missing")),
    )
    resp_404 = asyncio.run(care_compare_endpoint.get_facility_detail(_Req({}), "999999"))
    assert resp_404.status == 404
    assert orjson.loads(resp_404.body)["error"]["code"] == "care_compare_not_found"

    compare_mock = AsyncMock(
        return_value={
            "query": {"code_type": "CPT", "code": "27447", "condition": "hip_knee"},
            "summary": {"hospitals_evaluated": 1, "hospitals_with_prices": 1, "returned": 1},
            "items": [{"hospital_id": "hospital-000001", "medicare_ccn": "010001"}],
        }
    )
    monkeypatch.setattr(care_compare_endpoint, "compare_hospital_prices_and_quality", compare_mock)
    resp_cmp = asyncio.run(
        care_compare_endpoint.compare_prices_and_quality(_Req({"code_type": "CPT", "code": "27447"}))
    )
    assert resp_cmp.status == 200
    assert orjson.loads(resp_cmp.body)["query"]["condition"] == "hip_knee"


class _MappingResult:
    def __init__(self, rows: list[dict[str, object]]):
        self._rows = rows

    def mappings(self):
        return self

    def all(self):
        return list(self._rows)


class _CompareFakeSession:
    def __init__(self, responses: list[list[dict[str, object]]]):
        self._responses = list(responses)
        self.queries: list[tuple[str, dict[str, object]]] = []

    async def execute(self, stmt, params=None):
        self.queries.append((str(stmt), dict(params or {})))
        return _MappingResult(self._responses.pop(0) if self._responses else [])


class _FakeNativeSelective:
    def hospital_price_selector_sha256(self, kind: str, code_type: str, code: str) -> bytes:
        assert (kind, code_type, code) == ("code", "CPT", "27447")
        return b"\x11" * 32

    def hospital_price_decode_selector_page(self, payload, kind, code_type, code, ranges, limit):
        assert payload == b"sel-payload"
        assert (kind, code_type, code, limit) == ("code", "CPT", "27447", 64)
        return {"found": True, "refs": [12, 15]}

    def hospital_price_decode_selected_service_block(self, payload, bounds, charge_keys):
        assert payload == b"svc-payload"
        assert bounds == (10, 5, 10, 8)
        assert charge_keys == [12, 15]
        return [
            {
                "codes": [{"code_type": "CPT", "code": "27447"}],
                "charges": [
                    {"charge_key": 12, "gross_charge": 25000.0, "discounted_cash": 14000.0, "minimum": 9500.0},
                    {"charge_key": 15, "maximum": 21000.0},
                ],
            },
            {
                "codes": [{"code_type": "CPT", "code": "99999"}],
                "charges": [{"charge_key": 12, "discounted_cash": 1.0}],
            },
        ]


class _FakeNativeFallback:
    def hospital_price_selector_sha256(self, kind: str, code_type: str, code: str) -> bytes:
        return b"\x22" * 32

    def hospital_price_decode_selector_page(self, payload, kind, code_type, code, ranges, limit):
        if payload == b"miss":
            return {"found": False, "refs": [99]}
        if payload == b"full":
            return {"found": True, "refs": list(range(64))}
        return {"found": True, "refs": [4]}

    def hospital_price_decode_service_block(self, payload):
        return [
            {
                "codes": [{"code_type": "CPT", "code": "27447"}],
                "charges": [
                    {"charge_key": 3, "discounted_cash": 999.0},
                    {"charge_key": 4, "discounted_cash": 12500.0, "minimum": 8200.0},
                ],
            }
        ]


def _sample_compare_candidates() -> list[dict[str, object]]:
    return [
        {
            "medicare_ccn": "030119",
            "facility_name": "BROKEN BLOCK HOSPITAL",
            "city": "GILBERT",
            "state": "AZ",
            "zip_code": "85297",
            "overall_star_rating": 5.0,
            "measures_total": 10,
            "measures_better": 4,
            "measures_same": 6,
            "measures_worse": 0,
            "hospital_id": "hospital-000001",
            "match_method": "mrf_header_npi_unique",
            "match_confidence": 0.99,
            "version_id": "v-bad",
        },
        {
            "medicare_ccn": "030024",
            "facility_name": "HEALTHY BLOCK HOSPITAL",
            "city": "PHOENIX",
            "state": "AZ",
            "zip_code": "85013",
            "overall_star_rating": 4.0,
            "measures_total": 8,
            "measures_better": 3,
            "measures_same": 5,
            "measures_worse": 0,
            "hospital_id": "hospital-000002",
            "match_method": "mrf_header_npi_unique",
            "match_confidence": 0.99,
            "version_id": "v-good",
        },
    ]


def test_compare_reads_packed_data_blocks(monkeypatch):
    """Compare price decoding must query hospital_price_packed_root and hospital_price_data_block."""
    monkeypatch.setattr(care_compare_serving, "_NATIVE", _FakeNativeSelective())
    session = _CompareFakeSession(
        [
            [{"payload": b"sel-payload", "page_index": 0, "page_count": 1}],
            [
                {
                    "block_ordinal": 2,
                    "logical_first": 10,
                    "logical_count": 5,
                    "secondary_first": 10,
                    "secondary_count": 8,
                    "payload": b"svc-payload",
                }
            ],
        ]
    )
    summary = asyncio.run(care_compare_serving._read_version_code_prices(session, "mrf", "v1", "CPT", "27447"))
    assert summary == {
        "gross_charge": 25000.0,
        "discounted_cash": 14000.0,
        "min_negotiated": 9500.0,
        "max_negotiated": 21000.0,
    }
    sel_sql, svc_sql = session.queries[0][0], session.queries[1][0]
    assert "hospital_price_selector_page" not in sel_sql
    assert '"mrf"."hospital_price_packed_root"' in sel_sql
    assert "block.block_kind = 3" in sel_sql
    assert "candidate.block_kind = 1" in svc_sql


def test_compare_fallback_and_selector_bounds(monkeypatch):
    """Compare decoding must support full-block fallback, reject invalid refs, and cap at 64 keys."""
    monkeypatch.setattr(care_compare_serving, "_NATIVE", _FakeNativeFallback())
    assert care_compare_serving._selector_page_refs({"found": True, "refs": "bad"}, 64) == []
    miss_session = _CompareFakeSession([[{"payload": b"miss", "page_index": 0, "page_count": 1}]])
    assert (
        asyncio.run(care_compare_serving._read_version_code_prices(miss_session, "mrf", "v1", "CPT", "27447")) is None
    )
    full_session = _CompareFakeSession(
        [
            [
                {"payload": b"full", "page_index": 0, "page_count": 2},
                {"payload": b"full", "page_index": 1, "page_count": 2},
            ]
        ]
    )
    assert (
        len(asyncio.run(care_compare_serving._find_charge_keys_for_code(full_session, "mrf", "v1", "CPT", "27447")))
        == 64
    )
    hit_session = _CompareFakeSession(
        [
            [{"payload": b"hit", "page_index": 0, "page_count": 1}],
            [
                {
                    "block_ordinal": 0,
                    "logical_first": 0,
                    "logical_count": 1,
                    "secondary_first": 0,
                    "secondary_count": 5,
                    "payload": b"svc",
                }
            ],
        ]
    )
    summary = asyncio.run(care_compare_serving._read_version_code_prices(hit_session, "mrf", "v1", "CPT", "27447"))
    assert summary == {
        "gross_charge": None,
        "discounted_cash": 12500.0,
        "min_negotiated": 8200.0,
        "max_negotiated": None,
    }


def test_compare_requires_packed_tables(monkeypatch):
    """Compare must raise CareCompareUnavailableError when packed price tables are absent."""
    monkeypatch.setattr(care_compare_serving, "_NATIVE", _FakeNativeFallback())
    monkeypatch.setattr(care_compare_serving, "_require_care_compare_tables", AsyncMock())

    async def _has_table_without_packed_root(_session, _schema, table):
        return table != "hospital_price_packed_root"

    monkeypatch.setattr(care_compare_serving, "_has_table", _has_table_without_packed_root)
    with pytest.raises(care_compare_serving.CareCompareUnavailableError):
        asyncio.run(
            care_compare_serving.compare_hospital_prices_and_quality(
                _CompareFakeSession([]), {"code_type": "CPT", "code": "27447"}
            )
        )


def test_compare_skips_corrupt_decode(monkeypatch):
    """Compare must stream bounded packed candidates and isolate per-hospital decode errors."""
    monkeypatch.setattr(care_compare_serving, "_NATIVE", _FakeNativeFallback())
    monkeypatch.setattr(care_compare_serving, "_require_care_compare_tables", AsyncMock())
    monkeypatch.setattr(care_compare_serving, "_has_table", AsyncMock(return_value=True))
    session = _CompareFakeSession([_sample_compare_candidates(), []])

    async def _fake_read_prices(_session, _schema, version_id, _code_type, _code):
        if version_id == "v-bad":
            raise ValueError("corrupt packed payload")
        return {
            "gross_charge": 20000.0,
            "discounted_cash": 11000.0,
            "min_negotiated": 8500.0,
            "max_negotiated": 15000.0,
        }

    monkeypatch.setattr(care_compare_serving, "_read_version_code_prices", _fake_read_prices)
    compare_payload = asyncio.run(
        care_compare_serving.compare_hospital_prices_and_quality(
            session, {"code_type": "CPT", "code": "27447", "state": "AZ", "limit": "5"}
        )
    )
    cand_sql, cand_params = session.queries[0]
    assert "hospital_price_selector_page" not in cand_sql
    assert "ordered_links AS MATERIALIZED" in cand_sql
    assert "hospital_price_packed_root" in cand_sql
    assert cand_params["max_candidates"] == 80
    assert compare_payload["summary"]["hospitals_evaluated"] == 2
    assert compare_payload["summary"]["hospitals_with_prices"] == 1
    assert compare_payload["items"][0]["hospital_id"] == "hospital-000002"
