# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for pre-aggregated hospital pricing analytics and endpoints."""

from __future__ import annotations

import contextlib
import importlib.util
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from alembic.config import Config
from alembic.script import ScriptDirectory
from sanic import Sanic

from api import hospital_pricing_analytics_serving as serving
from api import serving_epochs
from api.endpoint import hospital_prices as endpoint
from db.models import HospitalPricingProcedureSummary, HospitalPricingReportSummary
from process import hospital_pricing_analytics as analytics
from process import hospital_pricing_benchmarks as benchmarks
from process import hospital_pricing_catalog as catalog
from process import hospital_pricing_metros as metros
from process import hospital_pricing_quality as quality

ROOT = Path(__file__).resolve().parents[1]
MIGRATION_PATH = ROOT / "alembic" / "versions" / "20261217130000_hospital_pricing_analytics_summary.py"


class _FakeMappings:
    def __init__(self, entries):
        self._entries = list(entries)

    def first(self):
        return self._entries[0] if self._entries else None

    def all(self):
        return list(self._entries)


class _FakeResult:
    def __init__(self, *, scalar_val=None, entries=()):
        self._scalar = scalar_val
        self._entries = list(entries)

    def scalar(self):
        return self._scalar

    def scalar_one(self):
        return self._scalar

    def mappings(self):
        return _FakeMappings(self._entries)


class _FakeSession:
    def __init__(self, *, available_relations: set[str], handler_by_fragment: list[tuple[str, object]]):
        self.available_relations = set(available_relations)
        self.handler_by_fragment = list(handler_by_fragment)
        self.executed_calls: list[tuple[str, object]] = []
        self.commits = 0
        self.tx_active = False

    def get_bind(self):
        return self

    def in_transaction(self):
        return self.tx_active

    @contextlib.asynccontextmanager
    async def begin(self):
        self.tx_active = True
        try:
            yield self
        finally:
            self.tx_active = False

    async def commit(self):
        self.commits += 1

    async def execute(self, statement, params=None):
        sql_text = str(statement)
        self.executed_calls.append((sql_text, params))
        if "to_regclass(:rel)" in sql_text and isinstance(params, dict):
            rel_name = params["rel"]
            normalized = rel_name.replace('"', "")
            is_present = rel_name in self.available_relations or normalized in self.available_relations
            return _FakeResult(scalar_val=is_present)
        for fragment, entries in self.handler_by_fragment:
            if fragment in sql_text:
                resolved = entries(sql_text, params) if callable(entries) else entries
                return _FakeResult(entries=resolved)
        return _FakeResult(entries=[])


def _load_migration_module():
    spec = importlib.util.spec_from_file_location("migration_hospital_pricing_analytics", MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_migration_sql_grants_mirroring_and_lock_timeout(monkeypatch):
    module = _load_migration_module()
    assert module.revision == "20261217130000_hospital_pricing_analytics_summary"
    assert module.down_revision == "20261217120000_provider_quality_v31_calibration_and_partial_idx"

    script = ScriptDirectory.from_config(Config(str(ROOT / "alembic.ini")))
    assert script.get_heads() == ["20261219120000_provider_quality_v50_episodes_and_affiliations"]

    executed_statements: list[str] = []
    fake_op = SimpleNamespace(
        get_context=lambda: SimpleNamespace(as_sql=True),
        execute=lambda stmt: executed_statements.append(str(stmt)),
    )
    monkeypatch.setattr(module, "op", fake_op)
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", "mrf")
    module.upgrade()
    module.downgrade()

    combined = "\n".join(executed_statements)
    upper_sql = combined.upper()
    assert 'CREATE TABLE "mrf"."hospital_pricing_report_summary"' in combined
    assert 'CREATE TABLE "mrf"."hospital_pricing_procedure_summary"' in combined
    assert 'CREATE TABLE "mrf"."hospital_price_' not in combined
    assert "GRANT %s ON TABLE" in combined
    assert "SET LOCAL lock_timeout = '500ms'" in combined
    for forbidden in ("FOREIGN KEY", "TRIGGER", "CREATE FUNCTION", "CREATE VIEW", "MATERIALIZED VIEW"):
        assert forbidden not in upper_sql

    grant_stmts = module._build_grant_statements("mrf", [("api_ro", "SELECT", False)])
    assert grant_stmts == [
        'GRANT SELECT ON TABLE "mrf"."hospital_pricing_report_summary", '
        '"mrf"."hospital_pricing_procedure_summary" TO "api_ro";'
    ]


def test_models_registered_with_clean_names_and_zero_foreign_keys():
    for model in (HospitalPricingReportSummary, HospitalPricingProcedureSummary):
        table_name = model.__table__.name
        assert not table_name.startswith("hospital_price_")
        assert len(model.__table__.foreign_keys) == 0


def test_curated_catalog_plausibility_professional_exclusion_and_paired_rows():
    assert len(catalog.CURATED_SHOPPABLE_PROCEDURES) == 18
    assert catalog.CURATED_PROCEDURE_BY_CODE["70553"].min_price_usd == 100.0
    assert catalog.CURATED_PROCEDURE_BY_CODE["27447"].min_price_usd == 1000.0
    assert catalog.CURATED_PROCEDURE_BY_CODE["27447"].preferred_setting == "inpatient"
    assert catalog.CURATED_PROCEDURE_BY_CODE["80053"].min_price_usd == 5.0
    assert catalog.CURATED_PROCEDURE_BY_CODE["71046"].min_price_usd == 15.0
    assert catalog.CURATED_PROCEDURE_BY_CODE["71260"].min_price_usd == 50.0

    # Professional-only charges must be excluded completely.
    prof_only = catalog.select_version_observation(
        [{"setting": "outpatient", "billing_class": "professional", "gross_charge": "2000", "discounted_cash": "900"}],
        min_price_usd=100.0,
    )
    assert prof_only is None

    # Unpaired rows must NOT synthesize a cross-row gross/cash ratio.
    unpaired = catalog.select_version_observation(
        [
            {"setting": "outpatient", "billing_class": "facility", "gross_charge": "4000", "discounted_cash": None},
            {"setting": "outpatient", "billing_class": "facility", "gross_charge": None, "discounted_cash": "1000"},
        ],
        min_price_usd=100.0,
    )
    assert unpaired is not None
    assert unpaired.gross_charge == 4000.0
    assert unpaired.discounted_cash == 1000.0
    assert unpaired.paired_gross_to_cash_ratio() is None

    # Below-floor sentinel ($15) for MRI must be rejected; same-row ratio kept.
    selected = catalog.select_version_observation(
        [
            {"setting": "outpatient", "billing_class": "facility", "gross_charge": "15", "discounted_cash": "5"},
            {
                "setting": "outpatient",
                "billing_class": "facility",
                "gross_charge": "3000",
                "discounted_cash": "1200",
                "minimum": "900",
                "maximum": "1800",
            },
        ],
        min_price_usd=100.0,
    )
    assert selected is not None
    assert selected.paired_gross_to_cash_ratio() == 2.5
    assert selected.paired_cash_beats_max_share() == 1.0


def test_top_25_metros_fips_completeness_and_address_parsing():
    assert len(metros.TOP_25_METROS) == 25
    expected_cbsas = {
        "35620",
        "31080",
        "16980",
        "19100",
        "26420",
        "47900",
        "37980",
        "12060",
        "33100",
        "38060",
        "14460",
        "40140",
        "41860",
        "19820",
        "42660",
        "33460",
        "41740",
        "45300",
        "19740",
        "12580",
        "41180",
        "36740",
        "16740",
        "41700",
        "38900",
    }
    assert set(metros.METRO_BY_CBSA) == expected_cbsas
    all_fips = [fips for metro in metros.TOP_25_METROS for fips in metro.county_fips_codes]
    assert len(all_fips) == len(set(all_fips))
    assert all(len(fips) == 5 and fips.isdigit() for fips in all_fips)
    assert metros.cbsa_for_county_fips("6037") == "31080"
    assert metros.cbsa_for_county_fips("36061") == "35620"
    assert metros.cbsa_for_county_fips("00000") is None
    # OMB Bulletin 23-01: Pike County PA (42103) left NY CBSA 35620; Kenosha County WI (55059) left Chicago CBSA 16980.
    assert metros.cbsa_for_county_fips("42103") is None
    assert metros.cbsa_for_county_fips("55059") is None
    assert metros.METRO_BY_CBSA["35620"].states == ("NY", "NJ")
    assert metros.METRO_BY_CBSA["16980"].states == ("IL", "IN")

    assert metros.extract_address_zip_and_state("550 First Ave, New York, NY 10016-6402") == ("10016", "NY")
    assert metros.extract_address_zip_and_state("12345 Main Street") == (None, None)
    assert metros.extract_address_zip_and_state("400 Congress Ave, Austin, TX") == (None, "TX")


def _synthetic_geo_bindings() -> list[dict]:
    return [
        {
            "hospital_id": "hospital-000001",
            "version_id": "1" * 64,
            "payer_charge_count": 100,
            "source_format": "json",
            "fact_block_count": 2,
            "hospital_address": "100 Medical Center Dr, Los Angeles, CA 90095",
            "license_states": ["CA"],
        },
        {
            "hospital_id": "hospital-000002",
            "version_id": "2" * 64,
            "payer_charge_count": 200,
            "source_format": "csv-tall",
            "fact_block_count": 4,
            "hospital_address": None,
            "license_states": ["NY"],
        },
        {
            "hospital_id": "hospital-000003",
            "version_id": "3" * 64,
            "payer_charge_count": 50,
            "source_format": "csv-wide",
            "fact_block_count": 1,
            "hospital_address": None,
            "license_states": ["TX"],
        },
        {
            "hospital_id": "hospital-000004",
            "version_id": "4" * 64,
            "payer_charge_count": 50,
            "source_format": "csv-wide",
            "fact_block_count": 1,
            "hospital_address": None,
            "license_states": ["AL", "GA", "TN"],
        },
    ]


@pytest.mark.asyncio
async def test_resolve_hospital_geographies_three_tier_and_multistate_guard(monkeypatch):
    monkeypatch.setattr(metros, "hospital_hpt_registry_groups", lambda: ())
    npi_addr_entries = [
        {"npi": 1234567890, "zip5": "10016", "state_name": "New York", "state_code": "NY", "county_fips": None}
    ]
    session = _FakeSession(
        available_relations={
            "mrf.hospital_price_current",
            "mrf.geo_zip_lookup",
            "mrf.hospital_price_hospital_npi",
            "mrf.entity_address_unified",
        },
        handler_by_fragment=[
            ("hospital_price_current", _synthetic_geo_bindings()),
            (
                "geo_zip_lookup",
                [
                    {"zip_code": "90095", "state": "CA", "county_code": "6037"},
                    {"zip_code": "10016", "state": "NY", "county_code": "36061"},
                ],
            ),
            (
                "hospital_price_hospital_npi",
                [{"hospital_id": "hospital-000002", "version_id": "2" * 64, "npi": "1234567890"}],
            ),
            ("entity_address_unified", npi_addr_entries),
        ],
    )
    resolved = await metros.resolve_hospital_geographies(session, "mrf")
    by_id = {profile.hospital_id: profile for profile in resolved}
    assert by_id["hospital-000001"].cbsa_code == "31080"
    assert by_id["hospital-000002"].cbsa_code == "35620"
    assert by_id["hospital-000003"].state == "TX"
    # Ambiguous multi-state license list must NOT default to alphabetically-first AL.
    assert by_id["hospital-000004"].state is None


def _synthetic_alias_and_npi_bindings() -> list[dict]:
    return [
        {
            "hospital_id": "hospital-000010",
            "version_id": "a" * 64,
            "last_success_at": datetime(2026, 12, 1, tzinfo=timezone.utc),
            "payer_charge_count": 50,
            "source_format": "json",
            "has_packed_root": True,
            "fact_block_count": 1,
            "hospital_address": "100 Old St, New York, NY 10016",
            "license_states": ["NY"],
        },
        {
            "hospital_id": "hospital-000011",
            "version_id": "b" * 64,
            "last_success_at": datetime(2026, 12, 15, tzinfo=timezone.utc),
            "payer_charge_count": 50,
            "source_format": "json",
            "has_packed_root": True,
            "fact_block_count": 1,
            "hospital_address": "200 New St, Austin, TX",
            "license_states": ["TX"],
        },
        {
            "hospital_id": "hospital-000012",
            "version_id": "c" * 64,
            "last_success_at": datetime(2026, 12, 15, tzinfo=timezone.utc),
            "payer_charge_count": 50,
            "source_format": "json",
            "has_packed_root": True,
            "fact_block_count": 1,
            "hospital_address": "300 Clinic Way, Dallas, TX",
            "license_states": ["TX"],
        },
    ]


@pytest.mark.asyncio
async def test_geo_prefers_latest_success_and_blocks_cross_state_npi_override(monkeypatch):
    monkeypatch.setattr(
        metros,
        "hospital_hpt_registry_groups",
        lambda: (({"hospital_id": "hospital-000010"}, {"hospital_id": "hospital-000011"}),),
    )
    npi_links = [
        {"hospital_id": "hospital-000011", "version_id": "b" * 64, "npi": "1111111111"},
        {"hospital_id": "hospital-000012", "version_id": "c" * 64, "npi": "1111111111"},
        {"hospital_id": "hospital-000012", "version_id": "c" * 64, "npi": "2222222222"},
    ]
    npi_addresses = [
        {"npi": 1111111111, "zip5": "10016", "state_name": "New York", "state_code": "NY", "county_fips": "36061"},
        {"npi": 2222222222, "zip5": "75201", "state_name": "Texas", "state_code": "TX", "county_fips": "48113"},
    ]
    session = _FakeSession(
        available_relations={
            "mrf.hospital_price_current",
            "mrf.geo_zip_lookup",
            "mrf.hospital_price_hospital_npi",
            "mrf.entity_address_unified",
        },
        handler_by_fragment=[
            ("hospital_price_current", _synthetic_alias_and_npi_bindings()),
            ("hospital_price_hospital_npi", npi_links),
            ("entity_address_unified", npi_addresses),
        ],
    )
    resolved = await metros.resolve_hospital_geographies(session, "mrf")
    by_id = {profile.hospital_id: profile for profile in resolved}
    assert by_id["hospital-000010"].version_id == "b" * 64
    assert by_id["hospital-000010"].state == "TX"
    assert by_id["hospital-000010"].cbsa_code is None
    assert by_id["hospital-000012"].state == "TX"
    assert by_id["hospital-000012"].cbsa_code == "19100"


@pytest.mark.asyncio
async def test_geo_fails_closed_when_packed_root_is_missing(monkeypatch):
    monkeypatch.setattr(metros, "hospital_hpt_registry_groups", lambda: ())
    missing_root_session = _FakeSession(
        available_relations={"mrf.hospital_price_current"},
        handler_by_fragment=[
            (
                "hospital_price_current",
                [
                    {
                        "hospital_id": "hospital-000099",
                        "version_id": "9" * 64,
                        "last_success_at": datetime(2026, 12, 15, tzinfo=timezone.utc),
                        "payer_charge_count": 250,
                        "source_format": "json",
                        "has_packed_root": False,
                        "fact_block_count": 0,
                        "hospital_address": "100 Main St, Dallas, TX 75201",
                        "license_states": ["TX"],
                    }
                ],
            )
        ],
    )
    with pytest.raises(catalog.HospitalPricingSourceUnavailableError, match="missing packed root"):
        await metros.resolve_hospital_geographies(missing_root_session, "mrf")


def test_benchmarks_metro_dispersion_and_minimum_sample_thresholds():
    profiles = [
        metros.HospitalGeoProfile("hospital-000001", "v1", "json", 100, 1, "NY", "36061", "35620"),
        metros.HospitalGeoProfile("hospital-000002", "v1", "json", 100, 1, "NY", "36061", "35620"),
        metros.HospitalGeoProfile("hospital-000003", "v2", "json", 100, 1, "NY", "36047", "35620"),
        metros.HospitalGeoProfile("hospital-000004", "v3", "json", 100, 1, "NY", "36081", "35620"),
        metros.HospitalGeoProfile("hospital-000005", "v4", "json", 100, 1, "TX", "48201", "26420"),
    ]
    obs_by_code = {
        ("CPT", "70553"): {
            "v1": catalog.PriceObservation(4000.0, 1000.0, 800.0, 2200.0),
            "v2": catalog.PriceObservation(6000.0, 2000.0, 1500.0, 3500.0),
            "v3": catalog.PriceObservation(9000.0, 3000.0, 2000.0, 2500.0),
            "v4": catalog.PriceObservation(2000.0, 800.0, 600.0, 1400.0),
        },
        ("CPT", "99284"): {
            "v1": catalog.PriceObservation(3000.0, 1500.0, 1000.0, 2000.0),
            "v2": catalog.PriceObservation(4500.0, 1800.0, 1200.0, 2200.0),
        },
    }
    bench_by_field, nat_cash_by_cpt = benchmarks.assemble_benchmarks_report(
        profiles, obs_by_code, source_epoch="ep-1", computed_at="2026-12-17T12:00:00Z"
    )
    proc_by_code = {entry["code"]: entry for entry in bench_by_field["procedures"]}
    assert proc_by_code["70553"]["cash_p10"] is not None
    assert proc_by_code["70553"]["gross_to_cash_ratio"] is not None
    # Only 2 observations for 99284 -> medians, p10/p90/spread, and paired ratios must ALL be None.
    assert proc_by_code["99284"]["gross_median"] is None
    assert proc_by_code["99284"]["cash_median"] is None
    assert proc_by_code["99284"]["cash_p10"] is None
    assert proc_by_code["99284"]["gross_to_cash_ratio"] is None
    assert proc_by_code["99284"]["cash_beats_max_share"] is None
    # TX has only 1 hospital -> small-cell state procedure cash medians AND paired state ratios suppressed.
    state_by_code = {entry["state"]: entry for entry in bench_by_field["states"]}
    assert state_by_code["TX"]["brain_mri_cash"] is None
    assert state_by_code["TX"]["median_gross_to_cash_ratio"] is None
    assert state_by_code["TX"]["cash_beats_max_share"] is None
    assert state_by_code["NY"]["brain_mri_cash"] == 2000.0
    assert [entry["state"] for entry in bench_by_field["state_by_procedure"]["70553"]] == ["NY"]

    metro_by_field = benchmarks.assemble_metro_dispersion_report(
        profiles, obs_by_code, nat_cash_by_cpt, source_epoch="ep-1", computed_at="2026-12-17T12:00:00Z"
    )
    ny_metro = next(entry for entry in metro_by_field["metros"] if entry["cbsa_code"] == "35620")
    assert ny_metro["hospitals_priced"] == 3
    assert ny_metro["brain_mri_median"] == 2000.0


def test_per_field_small_cell_and_observation_weighted_national_markup():
    # Per-field >= 3 check: 3 hospitals have gross, only 2 have cash -> gross_median kept, cash_median suppressed.
    partial_stats = catalog.summarize_price_observations(
        [
            catalog.PriceObservation(3000.0, 1000.0, 800.0, 2000.0),
            catalog.PriceObservation(4000.0, 1200.0, 900.0, None),
            catalog.PriceObservation(5000.0, None, None, None),
        ]
    )
    assert partial_stats["gross_median"] == 4000.0
    assert partial_stats["cash_median"] is None
    assert partial_stats["min_negotiated_median"] is None
    assert partial_stats["max_negotiated_median"] is None

    # One hospital pricing 4 procedures must NOT unlock state/national paired ratios (< 3 distinct hospitals).
    solo_profiles = [metros.HospitalGeoProfile("hospital-000001", "v1", "json", 100, 1, "TX", "48201", "26420")]
    solo_obs_by_code = {
        ("CPT", code): {"v1": catalog.PriceObservation(4000.0, 1000.0, 800.0, 2000.0)}
        for code in ("70553", "72148", "73721", "99284")
    }
    solo_report, _ = benchmarks.assemble_benchmarks_report(
        solo_profiles, solo_obs_by_code, source_epoch="ep-solo", computed_at="2026-12-17T12:00:00Z"
    )
    assert solo_report["summary"]["median_gross_to_cash_markup"] is None
    assert solo_report["summary"]["overall_cash_beats_max_share"] is None
    assert solo_report["states"][0]["median_gross_to_cash_ratio"] is None
    assert solo_report["states"][0]["cash_beats_max_share"] is None

    # Observation-weighted national markup: 7 obs at ratio 2.0, 3 obs at 5.0, 3 obs at 6.0.
    # Unweighted median of procedure medians (2.0, 5.0, 6.0) would be 5.0; pooled observation median is 2.0.
    weighted_profiles = [
        metros.HospitalGeoProfile(f"hospital-{idx:06d}", f"v{idx}", "json", 100, 1, "NY", "36061", "35620")
        for idx in range(1, 8)
    ]
    weighted_obs_by_code = {
        ("CPT", "70553"): {f"v{idx}": catalog.PriceObservation(2000.0, 1000.0, 800.0, 1500.0) for idx in range(1, 8)},
        ("CPT", "72148"): {f"v{idx}": catalog.PriceObservation(5000.0, 1000.0, 800.0, 1500.0) for idx in range(1, 4)},
        ("CPT", "99284"): {f"v{idx}": catalog.PriceObservation(6000.0, 1000.0, 800.0, 1500.0) for idx in range(1, 4)},
    }
    weighted_report, _ = benchmarks.assemble_benchmarks_report(
        weighted_profiles, weighted_obs_by_code, source_epoch="ep-wt", computed_at="2026-12-17T12:00:00Z"
    )
    assert weighted_report["summary"]["median_gross_to_cash_markup"] == 2.0


def _synthetic_quality_blocks() -> dict[bytes, list[dict]]:
    return {
        b"v1-blk": [
            {
                "plan_name": "PPO",
                "negotiated_dollar": "500.00",
                "negotiated_percentage": None,
                "negotiated_algorithm": None,
                "estimated_amount": None,
                "methodology": "fee schedule",
                "median_amount": "520.00",
                "percentile_10": "400.00",
                "percentile_90": "650.00",
                "allowed_count": "25",
            },
            {
                "plan_name": None,
                "negotiated_dollar": "0.00",
                "negotiated_percentage": "65.0",
                "negotiated_algorithm": None,
                "estimated_amount": "450.00",
                "methodology": "percent of total billed charges",
                "median_amount": None,
                "percentile_10": None,
                "percentile_90": None,
                "allowed_count": None,
            },
        ],
        b"v2-blk": [
            {
                "plan_name": "HMO",
                "negotiated_dollar": "800.00",
                "negotiated_percentage": None,
                "negotiated_algorithm": None,
                "estimated_amount": None,
                "methodology": "case rate",
                "median_amount": None,
                "percentile_10": "700.00",
                "percentile_90": "900.00",
                "allowed_count": "12",
            }
        ],
    }


@pytest.mark.asyncio
async def test_hash_stratified_rate_quality_weighting_and_smooth_score():
    ord_a = quality.stratified_fact_block_ordinals("ver-alpha", 100, 8)
    assert len(ord_a) == 8 and len(set(ord_a)) == 8
    assert ord_a == quality.stratified_fact_block_ordinals("ver-alpha", 100, 8)
    assert quality.stratified_fact_block_ordinals("ver-alpha", 5, 8) == (0, 1, 2, 3, 4)

    profiles = [
        metros.HospitalGeoProfile("hospital-000001", "v1", "json", 1000, 10, "CA", "06037", "31080"),
        metros.HospitalGeoProfile("hospital-000002", "v2", "csv-tall", 3000, 1, "NY", "36061", "35620"),
    ]
    blocks_by_payload = _synthetic_quality_blocks()
    fake_native = SimpleNamespace(hospital_price_decode_fact_block=lambda raw: blocks_by_payload[raw])

    def serve_quality_blocks(_sql, params):
        return [
            {
                "version_id": ver_id,
                "block_ordinal": ordinal,
                "payload": b"v1-blk" if ver_id == "v1" else b"v2-blk",
            }
            for ver_id, ordinal in zip(params["version_ids"], params["block_ordinals"], strict=True)
        ]

    session = _FakeSession(
        available_relations={"mrf.hospital_price_data_block"},
        handler_by_fragment=[("hospital_price_data_block", serve_quality_blocks)],
    )
    report_by_field = await quality.compute_rate_quality_report(
        session,
        "mrf",
        profiles,
        native_module=fake_native,
        source_epoch="ep-qual",
        computed_at="2026-12-17T12:00:00Z",
        max_blocks_per_version=8,
    )
    assert report_by_field["sampling"]["mode"] == "stratified_population_weighted"
    # "0.00" negotiated_dollar must NOT count as actionable_dollar.
    assert report_by_field["summary"]["actionable_dollar_share"] == 0.875
    assert report_by_field["summary"]["percentage_only_share"] == 0.125
    assert quality.normalize_methodology("Fee Schedule") == "fee schedule"
    assert quality.normalize_methodology("Custom Hospital XYZ Contract") == "other"
    assert quality.normalize_methodology("   ") == "unspecified"
    assert quality.normalize_methodology(None) == "unspecified"

    state_by_code = {entry["state"]: entry for entry in report_by_field["states"]}
    # CA: 0.45*0.5 + 0.25*0.5 + 0.30*0.5 = 0.50 -> 50.0
    assert state_by_code["CA"]["quality_score"] == 50.0
    assert state_by_code["NY"]["quality_score"] == 100.0


def _synthetic_stratum_facts() -> tuple[dict, dict]:
    dollar_fact_by_field = {
        "plan_name": "PPO",
        "negotiated_dollar": "500.00",
        "negotiated_percentage": None,
        "negotiated_algorithm": None,
        "estimated_amount": None,
        "methodology": "fee schedule",
        "median_amount": None,
        "percentile_10": "400.00",
        "percentile_90": "600.00",
        "allowed_count": "10",
    }
    pct_fact_by_field = {
        "plan_name": "PPO",
        "negotiated_dollar": None,
        "negotiated_percentage": "65.0",
        "negotiated_algorithm": None,
        "estimated_amount": None,
        "methodology": "percent of total billed charges",
        "median_amount": None,
        "percentile_10": None,
        "percentile_90": None,
        "allowed_count": None,
    }
    return dollar_fact_by_field, pct_fact_by_field


@pytest.mark.asyncio
async def test_unequal_stratum_horvitz_thompson_zero_bias_and_missing_block_fail_closed():
    # 12 equal-sized blocks / 8 strata -> strata sizes [1, 2, 1, 2, 1, 2, 1, 2].
    # Size-1 strata (blocks 0, 3, 6, 9) are 100% dollar; size-2 strata are 0% dollar.
    # True share = 4 / 12 = 0.3333; unweighted block average would be biased at 4 / 8 = 0.5000.
    size_one_blocks = {0, 3, 6, 9}
    dollar_fact_by_field, pct_fact_by_field = _synthetic_stratum_facts()
    profiles = [metros.HospitalGeoProfile("hospital-000001", "v12", "json", 120, 12, "CA", "06037", "31080")]
    fake_native = SimpleNamespace(
        hospital_price_decode_fact_block=lambda raw: (
            ([dollar_fact_by_field] * 10) if raw == b"D" else ([pct_fact_by_field] * 10)
        )
    )
    session = _FakeSession(
        available_relations={"mrf.hospital_price_data_block"},
        handler_by_fragment=[
            (
                "hospital_price_data_block",
                lambda _sql, params: [
                    {
                        "version_id": ver_id,
                        "block_ordinal": ordinal,
                        "payload": b"D" if ordinal in size_one_blocks else b"P",
                    }
                    for ver_id, ordinal in zip(params["version_ids"], params["block_ordinals"], strict=True)
                ],
            )
        ],
    )
    report_by_field = await quality.compute_rate_quality_report(
        session,
        "mrf",
        profiles,
        native_module=fake_native,
        source_epoch="ep-ht",
        computed_at="2026-12-17T12:00:00Z",
        max_blocks_per_version=8,
    )
    assert report_by_field["summary"]["actionable_dollar_share"] == 0.3333
    assert report_by_field["summary"]["percentage_only_share"] == 0.6667

    missing_block_session = _FakeSession(
        available_relations={"mrf.hospital_price_data_block"},
        handler_by_fragment=[("hospital_price_data_block", [])],
    )
    with pytest.raises(catalog.HospitalPricingSourceUnavailableError, match="missing from packed storage"):
        await quality.compute_rate_quality_report(
            missing_block_session,
            "mrf",
            profiles,
            native_module=fake_native,
            source_epoch="ep-ht",
            computed_at="2026-12-17T12:00:00Z",
            max_blocks_per_version=8,
        )


@pytest.mark.asyncio
async def test_selector_pagination_handles_truncation_and_pricing_procedure_extra_codes():
    target_proc = catalog.CURATED_PROCEDURE_BY_CODE["70553"]

    def paged_decode(_raw, _kind, _ct, _cd, ranges, _limit):
        start = ranges[0][0]
        if start == 0:
            return {"found": True, "refs": [1, 2], "truncated": True}
        return {"found": True, "refs": [5], "truncated": False}

    fake_native = SimpleNamespace(
        hospital_price_selector_sha256=lambda _k, ct, cd: f"{ct}:{cd}".encode().ljust(32, b"\x00"),
        hospital_price_decode_selector_page=paged_decode,
        hospital_price_decode_selected_service_block=lambda _raw, _bounds, keys: [
            {
                "codes": [{"code_type": "CPT", "code": "70553"}],
                "charges": [
                    {
                        "charge_key": ck,
                        "setting": "outpatient",
                        "billing_class": "facility",
                        "gross_charge": str(3000 + ck * 100),
                        "discounted_cash": str(1000 + ck * 100),
                        "minimum": "900.00",
                        "maximum": "2500.00",
                    }
                    for ck in keys
                ],
            }
        ],
    )
    session = _FakeSession(
        available_relations={"mrf.pricing_procedure"},
        handler_by_fragment=[
            ("block_kind = 3", [{"version_id": "v1", "key_ordinal": 1, "page_index": 0, "payload": b"sel"}]),
            (
                "block_kind = 1",
                [
                    {
                        "version_id": "v1",
                        "block_ordinal": 0,
                        "logical_first": 0,
                        "logical_count": 1,
                        "secondary_first": 0,
                        "secondary_count": 10,
                        "payload": b"svc",
                    }
                ],
            ),
            ("pricing_procedure", [{"code_text": "70553"}, {"code_text": "G0439"}, {"code_text": "99214"}]),
        ],
    )
    obs_by_code = await benchmarks.fetch_procedure_observations(
        session, "mrf", ["v1"], (target_proc,), native_module=fake_native
    )
    # Charge keys [1, 2, 5] -> discounted_cash [1100, 1200, 1500] -> median 1200.0.
    assert obs_by_code[("CPT", "70553")]["v1"].discounted_cash == 1200.0
    extra = await benchmarks.fetch_extra_claims_codes(session, "mrf", 2)
    assert [(proc.code_type, proc.code) for proc in extra] == [("HCPCS", "G0439"), ("CPT", "99214")]


@pytest.mark.asyncio
async def test_refresh_fail_closed_advisory_lock_and_stale_rejection(monkeypatch):
    fake_native = SimpleNamespace(
        hospital_price_selector_sha256=lambda *_a: b"\x00" * 32,
        hospital_price_decode_selector_page=lambda *_a: {},
        hospital_price_decode_service_block=lambda *_a: [],
        hospital_price_decode_fact_block=lambda *_a: [],
    )
    # Fail closed when hospital_price_current is unreadable.
    unreadable_session = _FakeSession(available_relations=set(), handler_by_fragment=[])
    with pytest.raises(RuntimeError, match="hospital_price_current is unavailable"):
        await analytics.refresh_hospital_pricing_analytics(
            unreadable_session, db_schema="mrf", native_module=fake_native
        )

    # Reject persisting a stale or equal-timestamp snapshot when a newer computed_at already exists.
    snapshot_dt = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
    stale_session = _FakeSession(
        available_relations=set(),
        handler_by_fragment=[
            ("max(computed_at)", [{"latest_computed_at": snapshot_dt, "latest_updated_at": snapshot_dt}]),
        ],
    )
    with pytest.raises(catalog.HospitalPricingSourceUnavailableError, match="newer snapshot is already persisted"):
        await analytics.persist_hospital_pricing_analytics(
            stale_session,
            reports_by_key={analytics.REPORT_BENCHMARKS_KEY: {"schema_version": 1}},
            procedure_summary_rows=[],
            source_epoch="ep-old",
            computed_at=snapshot_dt,
            db_schema="mrf",
        )
    executed_sql = "\n".join(sql for sql, _params in stale_session.executed_calls)
    assert "pg_advisory_xact_lock" in executed_sql
    assert "INSERT INTO" not in executed_sql


@pytest.mark.asyncio
async def test_serving_atomic_snapshot_epoch_matches_serving_epochs_and_caches():
    serving.clear_hospital_pricing_analytics_cache()
    empty_session = _FakeSession(available_relations=set(), handler_by_fragment=[])
    empty_bench, empty_epoch = await serving.read_pricing_report_with_epoch(
        empty_session, analytics.REPORT_BENCHMARKS_KEY
    )
    assert empty_bench["materialized"] is False
    assert empty_bench["source_epoch"] == "unmaterialized"
    assert empty_epoch == "unmaterialized"

    ts_one = "2026-12-17T12:00:00.000000Z"
    ts_two = "2026-12-17T12:05:00.000000Z"
    expected_epoch_one = serving_epochs.hospital_pricing_analytics_epoch_digest(3, ts_one)
    assert expected_epoch_one == serving_epochs._digest("hospital_pricing_analytics", {"reports": [3, ts_one]})
    epoch_state_by_key = {"max_updated_at": ts_one}
    persisted_by_field = {
        "schema_version": 1,
        "materialized": True,
        "source_epoch": "b" * 16,
        "computed_at": "2026-12-17T12:00:00Z",
        "summary": {"hospitals_evaluated": 12},
        "procedures": [],
        "states": [],
        "state_by_procedure": {},
    }
    serving.clear_hospital_pricing_analytics_cache()
    live_session = _FakeSession(
        available_relations={"mrf.hospital_pricing_report_summary"},
        handler_by_fragment=[
            (
                "count(*)::bigint AS report_count",
                lambda _sql, _params: [{"report_count": 3, "max_updated_at": epoch_state_by_key["max_updated_at"]}],
            ),
            (
                "WHERE report_key = :report_key",
                [
                    {
                        "payload_json": json.dumps(persisted_by_field),
                        "source_epoch": "b" * 16,
                        "computed_at": datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc),
                    }
                ],
            ),
        ],
    )
    first, first_epoch = await serving.read_pricing_report_with_epoch(live_session, analytics.REPORT_BENCHMARKS_KEY)
    second, second_epoch = await serving.read_pricing_report_with_epoch(live_session, analytics.REPORT_BENCHMARKS_KEY)
    assert first == second == persisted_by_field
    assert first_epoch == second_epoch == expected_epoch_one
    # First miss ran REPEATABLE READ + epoch query + payload query; second hit skipped payload query.
    assert sum(1 for sql, _p in live_session.executed_calls if "REPEATABLE READ, READ ONLY" in sql) == 2
    assert sum(1 for sql, _p in live_session.executed_calls if "WHERE report_key = :report_key" in sql) == 1
    epoch_state_by_key["max_updated_at"] = ts_two
    _third, third_epoch = await serving.read_pricing_report_with_epoch(live_session, analytics.REPORT_BENCHMARKS_KEY)
    assert third_epoch == serving_epochs.hospital_pricing_analytics_epoch_digest(3, ts_two)
    assert sum(1 for sql, _p in live_session.executed_calls if "WHERE report_key = :report_key" in sql) == 2
    serving.clear_hospital_pricing_analytics_cache()


def _synthetic_procedure_scope_rows() -> list[dict]:
    computed = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
    return [
        {
            "scope_type": "national",
            "scope_code": "US",
            "hospitals_priced": 500,
            "gross_median": Decimal("4200.00"),
            "gross_p10": Decimal("1800.00"),
            "gross_p90": Decimal("8900.00"),
            "cash_median": Decimal("1450.00"),
            "cash_p10": Decimal("650.00"),
            "cash_p90": Decimal("3200.00"),
            "min_negotiated_median": Decimal("900.00"),
            "max_negotiated_median": Decimal("2800.00"),
            "cash_beats_max_share": Decimal("0.8125"),
            "gross_to_cash_ratio": Decimal("2.90"),
            "source_epoch": "epoch-http",
            "computed_at": computed,
        },
        {
            "scope_type": "state",
            "scope_code": "NY",
            "hospitals_priced": 42,
            "gross_median": Decimal("5100.00"),
            "gross_p10": Decimal("2100.00"),
            "gross_p90": Decimal("9400.00"),
            "cash_median": Decimal("1800.00"),
            "cash_p10": Decimal("850.00"),
            "cash_p90": Decimal("3900.00"),
            "min_negotiated_median": Decimal("1100.00"),
            "max_negotiated_median": Decimal("3300.00"),
            "cash_beats_max_share": Decimal("0.7800"),
            "gross_to_cash_ratio": Decimal("2.83"),
            "source_epoch": "epoch-http",
            "computed_at": computed,
        },
    ]


@pytest.mark.asyncio
async def test_analytics_http_endpoints_validation_and_auth():
    serving.clear_hospital_pricing_analytics_cache()
    app = Sanic("test-hospital-pricing-analytics-http")
    app.blueprint(endpoint.blueprint)

    ts_utc = "2026-12-17T12:00:00.000000Z"
    expected_epoch = serving_epochs.hospital_pricing_analytics_epoch_digest(3, ts_utc)
    session = _FakeSession(
        available_relations={"mrf.hospital_pricing_report_summary", "mrf.hospital_pricing_procedure_summary"},
        handler_by_fragment=[
            ("count(*)::bigint AS report_count", [{"report_count": 3, "max_updated_at": ts_utc}]),
            ("hospital_pricing_procedure_summary", _synthetic_procedure_scope_rows()),
        ],
    )

    @app.on_request
    async def attach_session(request):
        request.ctx.sa_session = session

    for route in (
        "/v1/hospital-prices/analytics/benchmarks",
        "/v1/hospital-prices/analytics/metro-dispersion",
        "/v1/hospital-prices/analytics/rate-quality",
    ):
        _, ok_resp = await app.asgi_client.get(route)
        assert ok_resp.status == 200
        assert ok_resp.json["materialized"] is False
        assert "x-healthporta-analytics-epoch" not in ok_resp.headers
        _, bad_resp = await app.asgi_client.get(f"{route}?unexpected=1")
        assert bad_resp.status == 400
        assert bad_resp.json["error"]["code"] == "hospital_price_invalid_request"

    _, proc_resp = await app.asgi_client.get("/v1/hospital-prices/analytics/procedures?code=70553&state=NY")
    assert proc_resp.status == 200
    assert proc_resp.json["available"] is True
    assert proc_resp.headers["x-healthporta-analytics-epoch"] == expected_epoch
    assert proc_resp.json["national"]["cash_median"] == 1450.0
    assert proc_resp.json["state"]["scope_code"] == "NY"

    for invalid_qs in ("", "code=12", "code=70553&code_type=ICD", "code=70553&state=ZZ", "code=70553&extra=1"):
        _, err_resp = await app.asgi_client.get(f"/v1/hospital-prices/analytics/procedures?{invalid_qs}")
        assert err_resp.status == 400
        assert set(err_resp.json) == {"error"}
        assert set(err_resp.json["error"]) == {"code", "message"}


@pytest.mark.asyncio
async def test_analytics_materialized_report_routes_attach_epoch_header():
    serving.clear_hospital_pricing_analytics_cache()
    app = Sanic("test-hospital-pricing-analytics-header")
    app.blueprint(endpoint.blueprint)

    ts_utc = "2026-12-17T12:00:00.000000Z"
    expected_epoch = serving_epochs.hospital_pricing_analytics_epoch_digest(3, ts_utc)
    computed = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
    session = _FakeSession(
        available_relations={"mrf.hospital_pricing_report_summary"},
        handler_by_fragment=[
            ("count(*)::bigint AS report_count", [{"report_count": 3, "max_updated_at": ts_utc}]),
            (
                "WHERE report_key = :report_key",
                [
                    {
                        "payload_json": {
                            "schema_version": 1,
                            "materialized": True,
                            "source_epoch": "src-epoch-1",
                            "computed_at": "2026-12-17T12:00:00Z",
                            "summary": {},
                        },
                        "source_epoch": "src-epoch-1",
                        "computed_at": computed,
                    }
                ],
            ),
        ],
    )

    @app.on_request
    async def attach_session(request):
        request.ctx.sa_session = session

    for route in (
        "/v1/hospital-prices/analytics/benchmarks",
        "/v1/hospital-prices/analytics/metro-dispersion",
        "/v1/hospital-prices/analytics/rate-quality",
    ):
        _, ok_resp = await app.asgi_client.get(route)
        assert ok_resp.status == 200
        assert ok_resp.json["materialized"] is True
        assert ok_resp.headers["x-healthporta-analytics-epoch"] == expected_epoch


@pytest.mark.asyncio
async def test_analytics_refresh_endpoint_requires_auth_and_commits(monkeypatch):
    app = Sanic("test-hospital-pricing-analytics-refresh")
    app.blueprint(endpoint.blueprint)
    session = _FakeSession(available_relations=set(), handler_by_fragment=[])

    @app.on_request
    async def attach_session(request):
        request.ctx.sa_session = session

    async def fake_refresh(_session, *, max_fact_blocks_per_version, extra_top_claims_codes):
        return {
            "status": "ok",
            "source_epoch": "epoch-99",
            "computed_at": "2026-12-17T12:00:00Z",
            "reports_updated": 3,
            "procedure_rows_updated": 18 + extra_top_claims_codes + (0 if max_fact_blocks_per_version >= 0 else 1),
        }

    monkeypatch.setattr(endpoint, "refresh_hospital_pricing_analytics", fake_refresh)
    monkeypatch.setenv("HLTHPRT_REGISTRY_CONTROL_API_TOKEN", "analytics-test-token")

    _, denied = await app.asgi_client.post("/v1/hospital-prices/analytics/refresh")
    assert denied.status == 403

    _, bad_body = await app.asgi_client.post(
        "/v1/hospital-prices/analytics/refresh",
        headers={"Authorization": "Bearer analytics-test-token"},
        json={"unknown_option": 1},
    )
    assert bad_body.status == 400
    assert bad_body.json["error"]["code"] == "hospital_price_invalid_request"

    _, ok = await app.asgi_client.post(
        "/v1/hospital-prices/analytics/refresh",
        headers={"Authorization": "Bearer analytics-test-token"},
    )
    assert ok.status == 200
    assert ok.json["status"] == "ok"
    assert ok.json["reports_updated"] == 3
    assert ok.headers["cache-control"] == "private, no-store"
    assert session.commits == 1


@pytest.mark.asyncio
async def test_refresh_endpoint_returns_503_on_unavailable_source(monkeypatch):
    app = Sanic("test-hospital-pricing-analytics-refresh-503")
    app.blueprint(endpoint.blueprint)
    session = _FakeSession(available_relations=set(), handler_by_fragment=[])

    @app.on_request
    async def attach_session(request):
        request.ctx.sa_session = session

    async def fail_refresh(_session, **_kwargs):
        raise catalog.HospitalPricingSourceUnavailableError("missing packed root")

    monkeypatch.setattr(endpoint, "refresh_hospital_pricing_analytics", fail_refresh)
    monkeypatch.setenv("HLTHPRT_REGISTRY_CONTROL_API_TOKEN", "analytics-test-token")

    _, resp = await app.asgi_client.post(
        "/v1/hospital-prices/analytics/refresh",
        headers={"Authorization": "Bearer analytics-test-token"},
    )
    assert resp.status == 503
    assert resp.json["error"]["code"] == "hospital_price_serving_unavailable"
    assert session.commits == 0


@pytest.mark.asyncio
async def test_compute_stamps_snapshot_start_time_not_post_scan_time(monkeypatch):
    t_start = datetime(2026, 12, 17, 10, 0, 0, tzinfo=timezone.utc)
    t_after_scan = datetime(2026, 12, 17, 10, 5, 0, tzinfo=timezone.utc)
    clock_state_by_key = {"now": t_start}

    class _FakeClock:
        @classmethod
        def now(cls, _tz=None):
            return clock_state_by_key["now"]

    async def fake_resolve(_session, _schema):
        clock_state_by_key["now"] = t_after_scan
        return [metros.HospitalGeoProfile("hospital-000001", "v1", "json", 0, 0, "NY", "36061", "35620")]

    async def fake_epoch(_session, _schema):
        return "ep-snap"

    async def fake_extra(_session, _schema, _limit):
        return ()

    async def fake_obs(_session, _schema, _vids, _procs, **_kwargs):
        return {}

    monkeypatch.setattr(analytics, "datetime", _FakeClock)
    monkeypatch.setattr(analytics, "resolve_hospital_geographies", fake_resolve)
    monkeypatch.setattr(analytics, "_read_hospital_publication_epoch", fake_epoch)
    monkeypatch.setattr(analytics, "fetch_extra_claims_codes", fake_extra)
    monkeypatch.setattr(analytics, "fetch_procedure_observations", fake_obs)
    fake_native = SimpleNamespace(
        hospital_price_selector_sha256=lambda *_a: b"\x00" * 32,
        hospital_price_decode_selector_page=lambda *_a: {},
        hospital_price_decode_service_block=lambda *_a: [],
        hospital_price_decode_fact_block=lambda *_a: [],
    )
    session = _FakeSession(available_relations=set(), handler_by_fragment=[])
    reports_by_key, _proc_rows, _epoch, computed_at = await analytics.compute_hospital_pricing_analytics(
        session, db_schema="mrf", native_module=fake_native
    )
    assert computed_at == "2026-12-17T10:00:00Z"
    assert reports_by_key[analytics.REPORT_RATE_QUALITY_KEY]["sampling"]["mode"] != "full_census"
    assert reports_by_key[analytics.REPORT_BENCHMARKS_KEY]["computed_at"] == "2026-12-17T10:00:00Z"


def test_openapi_documents_all_hospital_pricing_analytics_routes_and_schemas():
    document = yaml.safe_load((ROOT / "doc" / "openapi.yaml").read_text(encoding="utf-8"))
    paths = document["paths"]
    for route_path in (
        "/hospital-prices/analytics/benchmarks",
        "/hospital-prices/analytics/metro-dispersion",
        "/hospital-prices/analytics/rate-quality",
        "/hospital-prices/analytics/procedures",
    ):
        assert "get" in paths[route_path]
        assert "X-HealthPorta-Analytics-Epoch" in paths[route_path]["get"]["responses"]["200"]["headers"]
    assert "post" in paths["/hospital-prices/analytics/refresh"]
    schemas = document["components"]["schemas"]
    assert "hospital_pricing_analytics" in schemas["ServingEpochsResponse"]["properties"]["epochs"]["required"]
    assert schemas["HospitalPricingProcedureScopeSummary"]["nullable"] is True
    proc_props = schemas["HospitalPricingProcedureSummaryResponse"]["properties"]
    assert proc_props["national"] == {"$ref": "#/components/schemas/HospitalPricingProcedureScopeSummary"}
    assert proc_props["state"] == {"$ref": "#/components/schemas/HospitalPricingProcedureScopeSummary"}
    for schema_name in (
        "HospitalPriceErrorResponse",
        "HospitalPricingBenchmarksResponse",
        "HospitalPricingMetroDispersionResponse",
        "HospitalPricingRateQualityResponse",
        "HospitalPricingProcedureScopeSummary",
        "HospitalPricingProcedureSummaryResponse",
        "HospitalPricingAnalyticsRefreshResponse",
    ):
        assert schemas[schema_name]["additionalProperties"] is False


def _chunked_service_block_fixture():
    service_blocks = [
        {
            "version_id": "v1",
            "block_ordinal": 0,
            "logical_first": 0,
            "logical_count": 1,
            "secondary_first": 10,
            "secondary_count": 5,
            "payload": b"blk0",
        }
    ]
    fake_native = SimpleNamespace(
        hospital_price_decode_selected_service_block=lambda _raw, _bounds, keys: [
            {
                "codes": [{"code_type": "CPT", "code": "70553"}],
                "charges": [
                    {
                        "charge_key": ck,
                        "setting": "outpatient",
                        "billing_class": "facility",
                        "modifier_codes": [],
                        "gross_charge": str(1000 + ck * 100),
                        "discounted_cash": str(500 + ck * 50),
                        "additional_generic_notes": "trimmed",
                    }
                    for ck in keys
                ],
            }
        ]
    )
    return service_blocks, fake_native


def test_chunked_collect_matches_single_shot_across_shared_block():
    """Verify chunked service-block decoding matches single-shot extraction and releases buffers."""
    service_blocks, fake_native = _chunked_service_block_fixture()
    charge_keys_by_ver_code = {"v1": {("CPT", "70553"): {10, 11, 12, 13}}}
    proc = catalog.CURATED_PROCEDURE_BY_KEY[("CPT", "70553")]
    single_shot = benchmarks._extract_batch_observations(
        fake_native, service_blocks, charge_keys_by_ver_code, {("CPT", "70553"): proc}
    )

    chunked_by_ver_code: dict[tuple[str, tuple[str, str]], list[dict[str, object]]] = {}
    first_blocks = list(service_blocks)
    benchmarks._collect_chunk_charges(
        fake_native,
        first_blocks,
        charge_keys_by_ver_code,
        chunked_by_ver_code,
        chunk_pairs=[("v1", 10), ("v1", 11)],
        clear_blocks=True,
    )
    second_blocks = list(service_blocks)
    benchmarks._collect_chunk_charges(
        fake_native,
        second_blocks,
        charge_keys_by_ver_code,
        chunked_by_ver_code,
        chunk_pairs=[("v1", 12), ("v1", 13)],
        clear_blocks=True,
    )
    assert first_blocks == [] and second_blocks == []
    assert [chg["charge_key"] for chg in chunked_by_ver_code[("v1", ("CPT", "70553"))]] == [10, 11, 12, 13]
    assert all("additional_generic_notes" not in chg for chg in chunked_by_ver_code[("v1", ("CPT", "70553"))])
    keys_by_ver_code = {"v1": {("CPT", "70553"): {10, 11, 12, 13}}}
    chunked_obs = benchmarks._select_batch_observations(
        chunked_by_ver_code,
        {("CPT", "70553"): proc},
        clear_input=True,
        charge_keys_by_ver_code=keys_by_ver_code,
    )
    assert chunked_by_ver_code == {} and keys_by_ver_code == {}
    assert chunked_obs == single_shot


@pytest.mark.asyncio
async def test_multi_campus_shared_mrfs_emit_both_unique_and_canonical_hospital_counts():
    """Verify summaries report both deduplicated MRF counts and canonical hospital campus counts."""
    profiles = [
        metros.HospitalGeoProfile("h1", "v-shared", "json", 0, 0, "NY", "36061", "35620"),
        metros.HospitalGeoProfile("h2", "v-shared", "json", 0, 0, "NY", "36061", "35620"),
        metros.HospitalGeoProfile("h3", "v-solo-1", "json", 0, 0, "NY", "36061", "35620"),
        metros.HospitalGeoProfile("h4", "v-solo-2", "json", 0, 0, "NY", "36061", "35620"),
        metros.HospitalGeoProfile("h5", "v-shared", "json", 0, 0, "IL", "17031", "16980"),
        metros.HospitalGeoProfile("h6", "v-unpriced", "json", 0, 0, "IL", "17031", "16980"),
        metros.HospitalGeoProfile("h7", "v-shared", "json", 0, 0, "MT", "30013", None),
    ]
    obs_by_code = {
        ("CPT", "70553"): {
            "v-shared": catalog.PriceObservation(
                gross_charge=4000.0, discounted_cash=2000.0, minimum=1200.0, maximum=3000.0
            ),
            "v-solo-1": catalog.PriceObservation(
                gross_charge=5000.0, discounted_cash=2500.0, minimum=1500.0, maximum=3500.0
            ),
            "v-solo-2": catalog.PriceObservation(
                gross_charge=6000.0, discounted_cash=3000.0, minimum=1800.0, maximum=4000.0
            ),
        }
    }
    bench_report, nat_cash = benchmarks.assemble_benchmarks_report(
        profiles, obs_by_code, source_epoch="ep-multi", computed_at="2026-12-17T12:00:00Z"
    )
    assert bench_report["summary"]["hospitals_evaluated"] == 4
    assert bench_report["summary"]["canonical_hospitals"] == 7

    metro_report = benchmarks.assemble_metro_dispersion_report(
        profiles, obs_by_code, nat_cash, source_epoch="ep-multi", computed_at="2026-12-17T12:00:00Z"
    )
    # Priced CBSAs include NY (h1-h4 across 3 MRFs) and IL (h5 on v-shared); unpriced h6 and rural h7 are excluded.
    assert metro_report["summary"]["metros_covered"] == 2
    assert metro_report["summary"]["hospitals_in_metros"] == 3
    assert metro_report["summary"]["canonical_hospitals_in_metros"] == 5

    rq_doc = await quality.compute_rate_quality_report(
        None,
        "mrf",
        profiles,
        native_module=None,
        source_epoch="ep-multi",
        computed_at="2026-12-17T12:00:00Z",
    )
    assert rq_doc["summary"]["hospitals_published"] == 4
    assert rq_doc["summary"]["canonical_hospitals"] == 7
