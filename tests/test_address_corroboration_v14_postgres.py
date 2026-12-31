# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V14 address corroboration tests: Route A/B captivity, parity, partial refresh, LOO, and migration."""

from __future__ import annotations

import importlib
import importlib.util
import io
import json
import os
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import create_async_engine

from db.models.system import ProviderDirectorySource
from process import address_corroboration_phase as corr_phase
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import address_corroboration_v14 as v14
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_native_publication as native_pub
from process import network_geo_search_delta as geo_delta
from process import network_geo_search_loo as geo_loo
from process import network_geo_search_loo_native as geo_loo_native
from process import network_geo_search_parallel as geo_parallel
from process import network_phase_transactions as phases
from process import provider_directory_incremental_baseline as dir_baseline
from process import provider_directory_locator_integration as locator_int
from process.network_compact_layout import CompactAddressRelation
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_premise_postgres import _install_v9_canon_functions
from tests.test_address_corroboration_v11_postgres import (
    _assert_exact_table_pair_parity,
    _assert_v11_row_parity,
    _cleanup_v11_schema,
    _dsn,
)

_PINNED_AS_OF = date(2026, 10, 1)


def _uuid(seed: int) -> UUID:
    return UUID(int=seed)


def _require_rust_binary() -> Path:
    binary = scoring.resolve_rust_scorer_binary()
    if binary is None:
        if os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V11_POSTGRES_REQUIRED") == "1":
            pytest.fail("V14 PostgreSQL CI job requires compiled address_corroboration_score binary")
        pytest.skip("requires compiled address_corroboration_score binary")
    return binary


def _pool_factory(pg_dsn: str):
    @asynccontextmanager
    async def open_pool(max_workers: int = 4):
        pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=max(1, int(max_workers)))
        try:
            yield pool
        finally:
            await pool.close()

    return open_pool


def test_v14_beta_05_lower_and_route_b_filters():
    """Verify exact 54-step beta_05_lower and Route B captive, HQ, replicated-roster, and few-clinic guards."""
    assert v14.beta_05_lower_py(0, 10) == 0.0
    assert v14.beta_05_lower_py(1, 10) == 0.0
    assert v14.beta_05_lower_py(10, 10) == pytest.approx(0.05 ** (1.0 / 9.0), abs=1e-12)
    elb_mid = v14.beta_05_lower_py(26, 30)
    assert 0.70 < elb_mid < 0.72
    assert v14.beta_05_lower_py(28, 30) > elb_mid

    # Multi-clinic captive hospital passes with kappa = 1.0.
    captive = v14.evaluate_route_b_candidate_py(30, 28, 3, 8, 10, 200)
    assert captive is not None and captive.kappa_bldg == pytest.approx(1.0, abs=1e-6)

    # Unanchored HQ dump (n_anchored = 0) rejected.
    assert v14.evaluate_route_b_candidate_py(50, 50, 0, 0, 0, 500) is None

    # Replicated-roster attack: same 30 NPIs across buildings -> U_fs=30, A_pool=30, recall=8/30 < 0.70 -> rejected.
    assert v14.evaluate_route_b_candidate_py(30, 30, 0, 8, 30, 30) is None

    # Few-clinic state (n=15, U_fs=20 -> 15*4 > 20): high recall (5/6 >= 0.70) and anc_rate (5/15 >= 0.15) -> passes.
    few_ok = v14.evaluate_route_b_candidate_py(15, 14, 1, 5, 6, 20)
    assert few_ok is not None and few_ok.kappa_bldg == pytest.approx(1.0, abs=1e-6)

    # Few-clinic state with anc_rate = 2/15 = 0.133 < 0.15 -> rejected.
    assert v14.evaluate_route_b_candidate_py(15, 15, 0, 2, 2, 20) is None


def _assert_v14_oracle_anchors() -> None:
    camp_flags = v14.detect_campus_anchors_v14_py(
        [
            v14.PyV14CampusBuilding(True, True, 1.0, "CA", (37.7900, -122.4000), frozenset({"FAM_CAP"})),
            v14.PyV14CampusBuilding(False, True, 1.0, "CA", (37.7920, -122.4000), frozenset({"FAM_CAP", "FAM_B"})),
            v14.PyV14CampusBuilding(False, True, 1.0, "CA", (37.7920, -122.4000), frozenset({"FAM_OTHER"})),
        ]
    )
    assert camp_flags == [False, True, False]
    anc_geos: list[tuple[float, float]] = []
    anc_flags = [False, False]
    anc_states: list[str] = []
    v14.extend_anchor_geos_v14_py(
        [
            v14.PyV14RelocBuilding(1.0, "TX", (30.26, -97.74)),
            v14.PyV14RelocBuilding(1.0, "NY", (40.75, -73.98)),
        ],
        is_organization=False,
        has_recent_registry=False,
        has_any_recent_pri=False,
        primary_license_states=("TX",),
        anchor_geos=anc_geos,
        is_anchor_flags=anc_flags,
        anchor_states=anc_states,
    )
    assert anc_flags == [True, False] and anc_states == ["TX"] and len(anc_geos) == 1


def _assert_v14_oracle_merge() -> None:
    merged = v14.merge_office_v14_py(
        v14.PyOfficeMergeInput(
            v13_pre_suite=-0.50,
            v13_row_logit=-0.50,
            v13_pivotal=None,
            v13_eff_anchored=False,
            v13_complete_debits={"CAPTIVE_P": 0.40, "OPEN_P": 0.0},
            v14_pre_suite=0.363965,
            v14_row_logit=0.363965,
            v14_pivotal=None,
            v14_eff_anchored=False,
            v14_is_camp=False,
            v14_loo_logits={"CAPTIVE_P": -0.20, "OPEN_P": 0.363965},
            captivity=v14.PyV14BuildingCaptivity(1.0, 1.0, "CAPTIVE_P"),
        )
    )
    assert merged.is_v14_adopted and merged.final_score == 59 and merged.unmatched_score == 38
    assert merged.parent_debits["OPEN_P"] >= 0.86
    assert merged.parent_debits["CAPTIVE_P"] < merged.parent_debits["OPEN_P"]
    indirect = v14.merge_office_v14_py(
        v14.PyOfficeMergeInput(
            v13_pre_suite=-0.50,
            v13_row_logit=-0.50,
            v13_pivotal=None,
            v13_eff_anchored=False,
            v13_complete_debits={},
            v14_pre_suite=0.20,
            v14_row_logit=0.20,
            v14_pivotal=None,
            v14_eff_anchored=False,
            v14_is_camp=False,
            v14_loo_logits={},
            captivity=v14.PyV14BuildingCaptivity(),
        )
    )
    assert indirect.is_v14_adopted and indirect.unmatched_score == 38 and indirect.parent_debits == {}


def test_v14_python_oracle_captive_and_loo():
    """Verify Route A closed vs open separation, Route B sensitivity gate, campus/reloc, and parent-scoped LOO."""
    k_closed, a_closed = v14.compute_payer_captivity_py(
        v14.PyPayerCaptivityInput(True, True, 2, 50, 0.75, 0.0, True, 0.05)
    )
    assert k_closed == pytest.approx(1.0) and a_closed == pytest.approx(1.0)
    k_open, a_open = v14.compute_payer_captivity_py(
        v14.PyPayerCaptivityInput(True, True, 2, 500, 0.75, 0.0, True, 1.50)
    )
    assert k_open == 0.0 and a_open == pytest.approx(0.85)
    k_low, a_low = v14.compute_payer_captivity_py(v14.PyPayerCaptivityInput(True, True, 1, 100, 0.40, 1.0, False, None))
    assert k_low == 0.0 and a_low == 0.0
    revoked = v14.revoke_stale_docs_v14_py(
        [
            v14.PyV14StaleDocBuilding(True, False, (30.26, -97.74), "TX", 1, alpha_b=1.0),
            v14.PyV14StaleDocBuilding(False, True, (40.75, -73.98), "NY", 2, alpha_b=0.0),
        ],
        has_recent_registry_12m=True,
        primary_license_states=("TX",),
    )
    assert revoked == [False, True]
    _assert_v14_oracle_anchors()
    _assert_v14_oracle_merge()


_V14_PARITY_DDL = """
    CREATE SCHEMA {schema};
    CREATE TABLE {schema}.npi (
        npi bigint PRIMARY KEY, last_update_date date, certification_date date
    );
    CREATE TABLE {schema}.npi_taxonomy (
        npi bigint NOT NULL,
        healthcare_provider_taxonomy_code varchar(16),
        healthcare_provider_primary_taxonomy_switch varchar(4),
        provider_license_number_state_code varchar(4)
    );
    CREATE TABLE {schema}.offices (
        location_key text, npi bigint, inferred_npi bigint, entity_type text, entity_subtype text,
        first_line text, zip5 text, postal_code text, premise_key uuid, address_key uuid, type text,
        address_source_mask int, date_added date, state_name text, state_code text, lat float8, long float8,
        address_precision text, building_key text, distinct_payer_count int, distinct_fhir_payer_count int,
        distinct_mrf_only_payer_count int, fhir_payer_credit numeric, mrf_only_payer_credit numeric,
        is_hospital_facility boolean, min_payer_npi_location_count int, global_logit real,
        confidence_score smallint, confidence_tier smallint, payer_positive_logits jsonb
    );
    CREATE TABLE {schema}.offices_sql (LIKE {schema}.offices INCLUDING ALL);
    CREATE TABLE {schema}.offices_partial (LIKE {schema}.offices INCLUDING ALL);
    CREATE TABLE {schema}.offices_partial_rust (LIKE {schema}.offices INCLUDING ALL);
    CREATE TABLE {schema}.affected_npis (entity_npi bigint);
    CREATE TABLE {schema}.address_corroboration_source_stats (
        channel char(1) NOT NULL, parent_key varchar(128) NOT NULL, n_npis bigint NOT NULL DEFAULT 0,
        avg_locs_per_npi real NOT NULL DEFAULT 2.0, sensitivity_p real NOT NULL, false_positive_q real NOT NULL,
        llr_pos real NOT NULL, llr_neg real NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(),
        scoring_version smallint, canonical_parent_key varchar(128),
        covered_states varchar(2)[], high_rho_peers jsonb, source_avg_other_families real,
        PRIMARY KEY (channel, parent_key)
    );
    CREATE TABLE {schema}.address_corroboration_captive_buildings (
        scoring_version smallint NOT NULL,
        building_key varchar(128) NOT NULL,
        family_key varchar(128) NOT NULL,
        state_code varchar(2) NOT NULL DEFAULT '',
        n_family_npis integer NOT NULL,
        n_solo_npis integer NOT NULL,
        avg_other_families real NOT NULL,
        n_anchored integer NOT NULL,
        enrichment_ratio real NOT NULL,
        kappa_bldg real NOT NULL,
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (scoring_version, building_key, family_key)
    );
    CREATE TABLE {schema}.provider_directory_source (
        source_id text PRIMARY KEY, org_name text, api_base text,
        canonical_api_base text, corroboration_eligible boolean DEFAULT true,
        is_first_party_operator boolean NOT NULL DEFAULT false
    );
    CREATE TABLE {schema}.provider_directory_address_overlay (
        npi bigint, first_line text, postal_code text, source_id text,
        last_seen_run_id text, premise_key uuid, address_key uuid
    );
"""


async def _create_v14_parity_tables(pg_conn, schema: str) -> None:
    """Create isolated PG18 schema with V14 source_stats, captive_buildings, and operator sources."""
    await pg_conn.execute(_V14_PARITY_DDL.format(schema=schema))
    feed_specs = [
        *((f"p{i}", f"Open Plan {i}", f"https://open{i}.example.org/fhir", False) for i in range(6)),
        ("p_uninf", "Noisy Plan", "https://noisy.example.org/fhir", False),
        ("src_dpc", "Closed Clinic Direct", "https://closed-clinic.example.org/fhir", True),
        ("src_open_hs", "Open Health System", "https://open-health.example.org/fhir", True),
        ("src_cap_hosp", "Captive System A", "https://captive-sys.example.org/fhir", False),
    ]
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_source "
        "(source_id, org_name, api_base, is_first_party_operator) VALUES ($1, $2, $3, $4)",
        feed_specs,
    )
    await _install_v9_canon_functions(pg_conn, schema)


def _v14_calibration_cohort() -> tuple[list[tuple], list[tuple], list[tuple]]:
    """Generate synthetic calibration cohorts for open plans, DPC, open health system, and captive hospital."""
    offices: list[tuple] = []
    overlays: list[tuple] = []
    npi_dates: list[tuple] = []
    # 36 open calibration NPIs across TX/CA/NY so p0..p5 learn high p, low q, and p_uninf learns llr_pos == 0.
    for idx in range(1, 37):
        st, zip_code, lat, lon = (
            ("TX", "78701", 30.26, -97.74),
            ("CA", "94105", 37.79, -122.40),
            ("NY", "10110", 40.75, -73.98),
        )[idx % 3]
        p_id, n_id = _uuid(10000 + idx), _uuid(20000 + idx)
        offices.append(
            (
                f"cal-{idx}-p",
                idx,
                "individual",
                f"{idx} Main St",
                zip_code,
                p_id,
                "primary",
                5,
                date(2024, 1, 1),
                st,
                lat,
                lon,
            )
        )
        offices.append(
            (
                f"cal-{idx}-n",
                idx,
                "individual",
                f"{idx} Noise Ln",
                zip_code,
                n_id,
                "practice",
                0,
                None,
                st,
                lat + 0.02,
                lon + 0.02,
            )
        )
        for p_idx in range(6):
            if (idx + p_idx) % 5 != 0:
                overlays.append((idx, f"{idx} Main St", zip_code, f"p{p_idx}", p_id))
            if (idx + p_idx) % 9 == 0:
                overlays.append((idx, f"{idx} Noise Ln", zip_code, f"p{p_idx}", n_id))
        overlays.append((idx, f"{idx} Main St", zip_code, "p_uninf", p_id))
        overlays.append((idx, f"{idx} Noise Ln", zip_code, "p_uninf", n_id))
        if idx <= 18:
            overlays.append((idx, f"{idx} Main St", zip_code, "src_open_hs", p_id))
        npi_dates.append((idx, date(2024, 1, 1), date(2024, 1, 1)))
    return offices, overlays, npi_dates


def _v14_office(
    key: str,
    npi: int,
    addr: tuple[str, str, str],
    flags: tuple[str, int, date | None],
    geo: tuple[str, float, float],
) -> tuple:
    """Build one synthetic offices table tuple for V14 parity tests."""
    return (key, npi, "individual", *addr, *flags, *geo)


def _v14_captive_dpc_and_hosp() -> tuple[list[tuple], list[tuple], list[tuple]]:
    """Generate Route A DPC cohort and Route B captive hospital cohort."""
    offices: list[tuple] = []
    overlays: list[tuple] = []
    npi_dates: list[tuple] = []
    d25 = date(2025, 1, 1)
    for idx in range(1, 17):
        npi, c_id, mask = 1000 + idx, _uuid(30000 + idx), (5 if idx <= 12 else 0)
        line = f"{100 + idx} Direct Way"
        flags = ("primary" if mask else "practice", mask, d25 if mask else None)
        offices.append(_v14_office(f"dpc-{idx}", npi, (line, "78701", c_id), flags, ("TX", 30.27, -97.74)))
        overlays.append((npi, line, "78701", "src_dpc", c_id))
        npi_dates.append((npi, d25, d25))
    for idx in range(1, 19):
        npi, h_id, mask = 2000 + idx, _uuid(40000 + idx), (5 if idx <= 6 else 0)
        flags = ("primary" if mask else "practice", mask, d25 if mask else None)
        offices.append(
            _v14_office(f"cap-hosp-{idx}", npi, ("500 Captive Med Ctr", "94105", h_id), flags, ("CA", 37.79, -122.40))
        )
        overlays.append((npi, "500 Captive Med Ctr", "94105", "src_cap_hosp", h_id))
        npi_dates.append((npi, d25, d25))
    return offices, overlays, npi_dates


def _v14_captive_cohorts() -> tuple[list[tuple], list[tuple], list[tuple]]:
    """Generate Route A DPC cohort, Route B captive hospital + spread clinics, and rejected HQ dump."""
    offices, overlays, npi_dates = _v14_captive_dpc_and_hosp()
    d25 = date(2025, 1, 1)
    for idx in range(1, 81):
        npi, s_id, line = 3000 + idx, _uuid(50000 + idx), f"{idx} Valley Clinic Rd"
        offices.append(
            _v14_office(f"cap-spr-{idx}", npi, (line, "94105", s_id), ("primary", 5, d25), ("CA", 37.75, -122.45))
        )
        overlays.append((npi, line, "94105", "src_cap_hosp", s_id))
        npi_dates.append((npi, d25, d25))
    for idx in range(1, 16):
        npi, q_id = 4000 + idx, _uuid(60000 + idx)
        offices.append(
            _v14_office(
                f"cap-hq-{idx}", npi, ("900 Corp HQ Blvd", "94105", q_id), ("practice", 0, None), ("CA", 37.78, -122.42)
            )
        )
        overlays.append((npi, "900 Corp HQ Blvd", "94105", "src_cap_hosp", q_id))
        npi_dates.append((npi, d25, d25))
    return offices, overlays, npi_dates


def _v14_spotlight_reloc_open() -> tuple[list[tuple], list[tuple], list[tuple], list[tuple]]:
    """Build relocation, stale-doc, and open-network spotlight NPIs (9504 and 9505)."""
    d20, d25 = date(2020, 1, 1), date(2025, 1, 1)
    offices = [
        _v14_office(
            "sp-9504-oldpri",
            9504,
            ("910 Old Remote Ave", "10110", _uuid(95041)),
            ("primary", 1, d20),
            ("NY", 40.75, -73.98),
        ),
        _v14_office(
            "sp-9504-cap",
            9504,
            ("810 Direct Reloc Rd", "78701", _uuid(95042)),
            ("practice", 0, None),
            ("TX", 30.26, -97.74),
        ),
        _v14_office(
            "sp-9504-zero",
            9504,
            ("812 Zero Payer St", "78701", _uuid(95043)),
            ("practice", 16, None),
            ("TX", 30.261, -97.741),
        ),
        _v14_office(
            "sp-9505-open", 9505, ("300 Standard St", "78701", _uuid(95051)), ("primary", 5, d25), ("TX", 30.26, -97.74)
        ),
    ]
    overlays = [
        (9504, "810 Direct Reloc Rd", "78701", "src_dpc", _uuid(95042)),
        *((9505, "300 Standard St", "78701", sid, _uuid(95051)) for sid in ("p0", "p1", "p2")),
    ]
    npi_dates = [(9504, d20, d20), (9505, d25, d25)]
    tax_rows = [(9504, "207R00000X", "Y", "TX"), (9505, "207R00000X", "Y", "TX")]
    return offices, overlays, npi_dates, tax_rows


def _v14_spotlight_offices(d24: date, d25: date) -> list[tuple]:
    """Build spotlight office rows for NPIs 9501..9503."""
    office_specs = [
        (
            "sp-9501-dpc",
            9501,
            ("880 Solo Direct Rd", "78701", _uuid(95011)),
            ("practice", 0, None),
            ("TX", 30.27, -97.74),
        ),
        (
            "sp-9501-pri",
            9501,
            ("10 Old Practice Ave", "78701", _uuid(95012)),
            ("primary", 1, d24),
            ("TX", 30.28, -97.75),
        ),
        (
            "sp-9502-hosp",
            9502,
            ("500 Captive Med Ctr", "94105", _uuid(95021)),
            ("practice", 0, None),
            ("CA", 37.79, -122.40),
        ),
        (
            "sp-9502-anc",
            9502,
            ("502 Captive Annex", "94105", _uuid(95022)),
            ("primary", 1, d25),
            ("CA", 37.792, -122.40),
        ),
        (
            "sp-9503-hs",
            9503,
            ("700 Open System Way", "78701", _uuid(95031)),
            ("practice", 0, None),
            ("TX", 30.26, -97.74),
        ),
        (
            "sp-9503-pri",
            9503,
            ("705 Other Clinic Rd", "78701", _uuid(95032)),
            ("primary", 1, d25),
            ("TX", 30.26, -97.74),
        ),
    ]
    return [_v14_office(*spec) for spec in office_specs]


def _v14_spotlight_cohort() -> tuple[list[tuple], list[tuple], list[tuple], list[tuple]]:
    """Spotlight NPIs 9501..9505 exercising Route A, Route B + campus + uninf LOO, open HS, and reloc/stale-doc."""
    d24, d25 = date(2024, 1, 1), date(2025, 1, 1)
    offices = _v14_spotlight_offices(d24, d25)
    overlays: list[tuple] = [
        (9501, "880 Solo Direct Rd", "78701", "src_dpc", _uuid(95011)),
        *((9501, "10 Old Practice Ave", "78701", sid, _uuid(95012)) for sid in ("p0", "p1", "p2", "p3")),
        (9502, "500 Captive Med Ctr", "94105", "src_cap_hosp", _uuid(95021)),
        (9502, "500 Captive Med Ctr", "94105", "p_uninf", _uuid(95021)),
        (9502, "502 Captive Annex", "94105", "src_cap_hosp", _uuid(95022)),
        (9503, "700 Open System Way", "78701", "src_open_hs", _uuid(95031)),
        *((9503, "705 Other Clinic Rd", "78701", sid, _uuid(95032)) for sid in ("p0", "p1", "p2", "p3", "p4")),
    ]
    npi_dates: list[tuple] = [(9501, d24, d24), (9502, d25, d25), (9503, d25, d25)]
    tax_rows: list[tuple] = [
        (9501, "207R00000X", "Y", "TX"),
        (9502, "207R00000X", "Y", "CA"),
        (9503, "207R00000X", "Y", "TX"),
    ]
    reloc_off, reloc_ov, reloc_dt, reloc_tax = _v14_spotlight_reloc_open()
    return [*offices, *reloc_off], [*overlays, *reloc_ov], [*npi_dates, *reloc_dt], [*tax_rows, *reloc_tax]


async def _seed_v14_parity_schema(pg_conn, schema: str) -> None:
    """Seed all calibration, Route A/B captive, HQ dump, and spotlight cohorts into four stage tables."""
    await _create_v14_parity_tables(pg_conn, schema)
    cal_off, cal_ov, cal_dt = _v14_calibration_cohort()
    cap_off, cap_ov, cap_dt = _v14_captive_cohorts()
    spot_off, spot_ov, spot_dt, spot_tax = _v14_spotlight_cohort()
    all_offices = [*cal_off, *cap_off, *spot_off]
    all_overlays = [*cal_ov, *cap_ov, *spot_ov]
    all_dates = [*cal_dt, *cap_dt, *spot_dt]
    insert_office = """INSERT INTO {tbl} (
        location_key, npi, entity_type, entity_subtype, first_line, zip5, address_key,
        type, address_source_mask, date_added, state_code, lat, long, address_precision
    ) VALUES ($1, $2, 'npi', $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 'street')"""
    for tbl in ("offices", "offices_sql", "offices_partial", "offices_partial_rust"):
        await pg_conn.executemany(insert_office.format(tbl=f"{schema}.{tbl}"), all_offices)
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_address_overlay "
        "(npi, first_line, postal_code, source_id, address_key) VALUES ($1, $2, $3, $4, $5)",
        all_overlays,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.npi (npi, last_update_date, certification_date) VALUES ($1, $2, $3)",
        all_dates,
    )
    await pg_conn.executemany(f"INSERT INTO {schema}.npi_taxonomy VALUES ($1, $2, $3, $4)", spot_tax)
    await pg_conn.executemany(
        f"INSERT INTO {schema}.affected_npis VALUES ($1)",
        [(9501,), (9502,), (9503,), (9504,), (9505,)],
    )


async def _run_v14_quad_engine_builds(monkeypatch, native, writer, schema: str) -> tuple[list[dict], list[dict]]:
    """Run full Rust, full PG18 SQL, partial PG18 SQL, and pinned partial Rust builds on V14."""
    avail_by_table = {"provider_directory_address_overlay": True, "provider_directory_source": True}
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", True)
    full_ctx_by_key: dict = {}
    await native._run_payer_corroboration_phase(
        schema,
        "offices",
        context=full_ctx_by_key,
        affected_group_table=None,
        available=avail_by_table,
        is_address_canon_available=False,
        run_id=None,
    )
    stats_entries = full_ctx_by_key["payer_source_stats"]
    captive_entries = full_ctx_by_key["payer_captive_buildings"]
    assert full_ctx_by_key["payer_captive_buildings_fitted"] is True
    async with writer.transaction():
        await rust_runner.publish_source_stats(writer, schema, stats_entries)
        await rust_runner.publish_captive_buildings(writer, schema, captive_entries, clear_when_empty=True)
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", False)
    for stage_table, affected in (("offices_sql", None), ("offices_partial", "affected_npis")):
        await native._run_payer_corroboration_phase(
            schema,
            stage_table,
            context={},
            affected_group_table=affected,
            available=avail_by_table,
            is_address_canon_available=False,
            run_id=None,
        )
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", True)
    partial_ctx_by_key: dict = {}
    await native._run_payer_corroboration_phase(
        schema,
        "offices_partial_rust",
        context=partial_ctx_by_key,
        affected_group_table="affected_npis",
        available=avail_by_table,
        is_address_canon_available=False,
        run_id=None,
    )
    assert "payer_captive_buildings" not in partial_ctx_by_key
    return stats_entries, captive_entries


def _assert_v14_behavioral_contracts(
    stats_entries: list[dict],
    captive_entries: list[dict],
    spot_by_key: dict[str, dict],
) -> None:
    """Assert V14 stats calibration, Route B discovery/HQ rejection, and spotlight scores/LOO."""
    assert all(entry["scoring_version"] == 14 for entry in stats_entries)
    stats_by_parent = {entry["parent_key"]: entry for entry in stats_entries if entry["channel"] == "f"}
    assert stats_by_parent["HOST:closed-clinic.example.org"]["source_avg_other_families"] < 0.20
    assert stats_by_parent["HOST:open-health.example.org"]["source_avg_other_families"] >= 1.10

    captive_keys = {entry["building_key"] for entry in captive_entries}
    assert any(key.startswith("500|") and key.endswith("|94105") for key in captive_keys)
    assert not any(key.startswith("900|") for key in captive_keys)

    # 9501: Route A closed DPC 1-payer clinic uplifted (assignment-only <= 59) with _unmatched_score.
    dpc_entry = spot_by_key["sp-9501-dpc"]
    dpc_logits = json.loads(dpc_entry["payer_positive_logits"])
    assert 45 <= dpc_entry["confidence_score"] <= 59
    assert isinstance(dpc_logits.get("_unmatched_score"), int)
    assert dpc_logits["_unmatched_score"] < dpc_entry["confidence_score"]

    # 9502: Route B captive hospital + uninformative open payer -> uninf payer receives non-zero debit stripping uplift!
    hosp_entry = spot_by_key["sp-9502-hosp"]
    hosp_logits = json.loads(hosp_entry["payer_positive_logits"])
    assert hosp_entry["confidence_score"] >= 45
    assert hosp_logits.get("HOST:noisy.example.org", 0.0) > 0.0
    assert isinstance(hosp_logits.get("_unmatched_score"), int)

    # 9503: Open health system stays below closed DPC uplift due to source_avg_other_families >= 1.10.
    assert spot_by_key["sp-9503-hs"]["confidence_score"] < dpc_entry["confidence_score"]

    # 9504: License-backed captive relocation anchor indirectly uplifts zero-payer TX PECOS row -> _unmatched_score!
    zero_entry = spot_by_key["sp-9504-zero"]
    zero_logits = json.loads(zero_entry["payer_positive_logits"])
    assert zero_entry["distinct_payer_count"] == 0
    assert isinstance(zero_logits.get("_unmatched_score"), int)
    assert zero_logits["_unmatched_score"] < zero_entry["confidence_score"]
    assert "_anchored" not in zero_logits and "_complete_debit" not in zero_logits

    # 9505: Zero-captivity open-network NPI has no _unmatched_score (100% V13 fast path).
    open_logits = json.loads(spot_by_key["sp-9505-open"]["payer_positive_logits"])
    assert "_unmatched_score" not in open_logits


@pytest.mark.asyncio
@pytest.mark.parametrize("sample_mod", [1, 100])
async def test_v14_quad_engine_rust_pinned_sql_exact_parity_postgres(monkeypatch, sample_mod):
    """Verify V14 full Rust, full PG18 SQL, partial PG18 SQL, and pinned partial Rust match bit-for-bit."""
    _require_rust_binary()
    dsn, schema = _dsn(), f"v14_parity_{sample_mod}_{uuid4().hex[:8]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    monkeypatch.setattr(rust_runner, "_DEFAULT_SAMPLE_MOD", sample_mod)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _seed_v14_parity_schema(pg_conn, schema)
        stats_entries, captive_entries = await _run_v14_quad_engine_builds(monkeypatch, native, writer, schema)
        rust_by_key = {
            entry["location_key"]: entry
            for entry in await pg_conn.fetch(f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices")
        }
        sql_by_key = {
            entry["location_key"]: entry
            for entry in await pg_conn.fetch(f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_sql")
        }
        _assert_v11_row_parity(rust_by_key, sql_by_key, "v14_sql_all")
        spot_rust = {loc_key: entry for loc_key, entry in rust_by_key.items() if loc_key.startswith("sp-")}
        spot_part_sql = {
            entry["location_key"]: entry
            for entry in await pg_conn.fetch(
                f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_partial WHERE location_key LIKE 'sp-%'"
            )
        }
        spot_part_rust = {
            entry["location_key"]: entry
            for entry in await pg_conn.fetch(
                f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_partial_rust WHERE location_key LIKE 'sp-%'"
            )
        }
        _assert_v14_behavioral_contracts(stats_entries, captive_entries, spot_rust)
        _assert_v11_row_parity(spot_rust, spot_part_sql, "v14_partial_sql")
        _assert_v11_row_parity(spot_rust, spot_part_rust, "v14_partial_rust")
        await _assert_exact_table_pair_parity(pg_conn, schema, "offices", "offices_sql")
        await _assert_exact_table_pair_parity(pg_conn, schema, "offices_partial", "offices_partial_rust")
    finally:
        await _cleanup_v11_schema(pg_conn, writer, schema)


async def _assert_v14_handoff_round_trip(pg_conn, writer, schema: str, sample_captive_rows: list[dict]) -> None:
    await pg_conn.execute(
        f"CREATE TABLE {schema}.import_run ("
        "run_id text PRIMARY KEY, importer text, status text, phase_detail text, "
        "metrics json, progress json, heartbeat_at timestamptz, finished_at timestamptz, error json)"
    )
    await pg_conn.execute(
        f"INSERT INTO {schema}.import_run (run_id, importer, status, metrics, progress) VALUES ("
        "'run-v14-1', 'entity-address-unified', 'running', '{}'::json, "
        '\'{"attempt_id": "att-1", "attempt_started_at": "2026-12-31T00:00:00Z"}\'::json)'
    )
    handoff_dict = {
        "schema_name": schema,
        "run_id": "run-v14-1",
        "attempt_id": "att-1",
        "attempt_started_at": "2026-12-31T00:00:00Z",
    }
    async with writer.transaction() as session:
        await native_pub._write_handoff(
            session,
            handoff_dict,
            payer_source_stats=[],
            payer_source_stats_fitted=True,
            payer_captive_buildings=sample_captive_rows,
            payer_captive_buildings_fitted=True,
        )
    stored_metrics = json.loads(
        await pg_conn.fetchval(f"SELECT metrics::text FROM {schema}.import_run WHERE run_id = 'run-v14-1'")
    )
    assert stored_metrics["payer_captive_buildings"] == sample_captive_rows
    assert stored_metrics["payer_captive_buildings_fitted"] is True


@pytest.mark.asyncio
async def test_v14_captive_buildings_empty_cleanup_mvcc_and_handoff_postgres(tmp_path):
    """Verify authoritative empty cleanup, partial fail-closed guard, MVCC snapshot, and native handoff."""
    dsn, schema = _dsn(), f"v14_cap_pub_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _create_v14_parity_tables(pg_conn, schema)
        sample_captive_rows = [
            {
                "scoring_version": 14,
                "building_key": "500|CAPTIVE|94105",
                "family_key": "HOST:captive-sys.example.org",
                "state_code": "CA",
                "n_family_npis": 20,
                "n_solo_npis": 19,
                "avg_other_families": 0.05,
                "n_anchored": 6,
                "enrichment_ratio": 4.2,
                "kappa_bldg": 1.0,
            }
        ]
        with pytest.raises(RuntimeError, match="Partial refresh must never publish"):
            await rust_runner.publish_context_source_stats(
                writer,
                schema,
                {"refresh_mode": "provider-directory-partial", "payer_captive_buildings": sample_captive_rows},
            )
        await pg_conn.execute(
            f"INSERT INTO {schema}.address_corroboration_captive_buildings "
            "(scoring_version, building_key, family_key, state_code, n_family_npis, n_solo_npis, "
            "avg_other_families, n_anchored, enrichment_ratio, kappa_bldg) "
            "VALUES (13, '1|OLD|94105', 'HOST:old.example', 'CA', 10, 10, 0.0, 3, 3.5, 1.0)"
        )
        async with writer.transaction():
            await rust_runner.publish_captive_buildings(writer, schema, sample_captive_rows, clear_when_empty=True)
        published_versions = sorted(
            int(entry["scoring_version"])
            for entry in await pg_conn.fetch(
                f"SELECT scoring_version FROM {schema}.address_corroboration_captive_buildings"
            )
        )
        assert published_versions == [13, 14]
        async with writer.transaction():
            await rust_runner.publish_captive_buildings(writer, schema, [], clear_when_empty=True)
        rem_versions = [
            int(entry["scoring_version"])
            for entry in await pg_conn.fetch(
                f"SELECT scoring_version FROM {schema}.address_corroboration_captive_buildings"
            )
        ]
        assert rem_versions == [13]
        await _assert_v14_handoff_round_trip(pg_conn, writer, schema, sample_captive_rows)
    finally:
        await _cleanup_v11_schema(pg_conn, writer, schema)


async def _setup_v14_loo_tables(pg_conn, schema: str) -> tuple[str, str]:
    await pg_conn.execute(f'CREATE SCHEMA "{schema}"')
    staged = f'"{schema}".network_geo_search_staged'
    await pg_conn.execute(
        f"""CREATE UNLOGGED TABLE {staged} (
            location_key text NOT NULL,
            canonical_network_ids integer[] NOT NULL,
            confidence_score integer,
            address_precision text,
            _loo_npi bigint,
            _loo_inferred_npi bigint,
            _loo_type text,
            _loo_address_source_mask bigint,
            _loo_global_logit real,
            _loo_building_key varchar(128),
            _loo_distinct_payer_count integer,
            _loo_payer_positive_logits jsonb
        ) WITH (autovacuum_enabled = false)"""
    )
    seed_rows = [
        # Captive parent (net 10 -> CAPTIVE_A) keeps score 60 > _unmatched_score=32; unmapped net 99 drops to 32!
        (
            "lk_cap_mix",
            [10, 99],
            72,
            "street",
            1.0,
            2,
            '{"CAPTIVE_A": 0.58, "_complete_debit": 1, "_unmatched_score": 32}',
        ),
        # Zero-payer indirect uplift: no mapped parent credits, all networks drop to _unmatched_score=35!
        ("lk_zero_indirect", [99, 100], 62, "street", 0.5, 0, '{"_unmatched_score": 35}'),
        # Precision clamps on _unmatched_score: city_zip -> min(10), unknown -> 0.
        ("lk_city_clamp", [99], 60, "city_zip", 0.5, 0, '{"_unmatched_score": 35}'),
        ("lk_unk_clamp", [99], 60, "unknown", 0.5, 0, '{"_unmatched_score": 35}'),
        # _unmatched_score >= confidence_score with no matched credits -> sparse omission (not emitted).
        ("lk_no_drop", [99], 30, "street", -0.8, 0, '{"_unmatched_score": 35}'),
    ]
    await pg_conn.executemany(
        f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, address_precision, "
        "_loo_type, _loo_address_source_mask, _loo_global_logit, _loo_building_key, "
        "_loo_distinct_payer_count, _loo_payer_positive_logits) "
        "VALUES ($1, $2, $3, $4, 'practice', 0, $5::real, 'bk_1', $6, $7::jsonb)",
        seed_rows,
    )
    geo_tbl = f'"{schema}".geo_update'
    addr_tbl = f'"{schema}".addr_update'
    await pg_conn.execute(
        f"CREATE TABLE {geo_tbl} AS SELECT location_key, canonical_network_ids, address_precision, "
        "confidence_score::smallint, array_fill(confidence_score::smallint, ARRAY[cardinality(canonical_network_ids)]) "
        f"AS network_scores, confidence_score::smallint AS max_network_score FROM {staged}; "
        f"CREATE TABLE {addr_tbl} AS SELECT location_key, 1::bigint AS npi, NULL::bigint AS inferred_npi, "
        "_loo_type AS type, _loo_address_source_mask AS address_source_mask, _loo_global_logit AS global_logit, "
        "_loo_building_key AS building_key, _loo_distinct_payer_count AS distinct_payer_count, "
        f"_loo_payer_positive_logits AS payer_positive_logits FROM {staged};"
    )
    return staged, geo_tbl


async def _fetch_loo_map(pg_conn, table_sql: str) -> dict[str, tuple[list[int], int]]:
    return {
        entry["location_key"]: (list(entry["network_scores"]), int(entry["max_network_score"]))
        for entry in await pg_conn.fetch(f"SELECT location_key, network_scores, max_network_score FROM {table_sql}")
    }


async def _assert_empty_map_loo(
    monkeypatch, pg_conn, schema: str, staged: str, fake_layout, pool_factory, real_build
) -> None:
    empty_plan = geo_loo._LooScorePlan(None, {}, {}, True)
    monkeypatch.setattr(geo_loo, "_resolve_loo_score_plan", AsyncMock(return_value=empty_plan))
    monkeypatch.setattr(geo_parallel, "build_native_loo_lookup", lambda _p: None)
    async with phases.phased_transaction(pg_conn, isolation="repeatable_read"):
        _, empty_sql_tbl = await geo_parallel.compute_parallel_loo_scores(
            pg_conn, schema, staged, fake_layout, control_schema=None, pool_factory=pool_factory
        )
    empty_sql_map = await _fetch_loo_map(pg_conn, empty_sql_tbl)
    assert empty_sql_map["lk_cap_mix"] == ([32, 32], 32)
    assert empty_sql_map["lk_zero_indirect"] == ([35, 35], 35)
    assert "lk_no_drop" not in empty_sql_map
    if geo_loo_native._native_loo_lookup_cls() is not None:
        monkeypatch.setattr(geo_parallel, "build_native_loo_lookup", real_build)
        async with phases.phased_transaction(pg_conn, isolation="repeatable_read"):
            _, empty_native_tbl = await geo_parallel.compute_parallel_loo_scores(
                pg_conn, schema, staged, fake_layout, control_schema=None, pool_factory=pool_factory
            )
        assert await _fetch_loo_map(pg_conn, empty_native_tbl) == empty_sql_map
    mat_layout = SimpleNamespace(base=CompactAddressRelation(schema, "addr_update"), custom=None)
    mat_tbl = await geo_loo._materialize_inline_loo_scores_table(
        pg_conn, schema, staged, mat_layout, empty_plan, has_carried_loo=True
    )
    assert await _fetch_loo_map(pg_conn, mat_tbl) == empty_sql_map


@pytest.mark.asyncio
async def test_v14_loo_non_leakage_all_paths_postgres(monkeypatch):
    """Verify _unmatched_score non-leakage across native Rust, parallel SQL, inline SQL, and empty parent maps."""
    raw_dsn = _dsn().replace("postgresql+asyncpg://", "postgresql://", 1)
    schema = f"v14_loo_{uuid4().hex[:10]}"
    pg_conn = await asyncpg.connect(raw_dsn)
    try:
        staged, geo_tbl = await _setup_v14_loo_tables(pg_conn, schema)
        fake_layout = SimpleNamespace(base=None, custom=None)
        pool_factory = _pool_factory(raw_dsn)
        monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
        mapped_plan = geo_loo._LooScorePlan(None, {"CAPTIVE_A": (10,)}, {}, True)
        assert geo_delta.serialize_loo_plan_summary(mapped_plan)["v"] == 2
        assert (
            geo_delta.validate_loo_plan_summary(
                {"v": 1, "has_plan": False, "has_inline_logits": False, "direct": [], "fallback": []}
            )
            is None
        )
        monkeypatch.setattr(geo_loo, "_resolve_loo_score_plan", AsyncMock(return_value=mapped_plan))
        real_build = geo_parallel.build_native_loo_lookup
        monkeypatch.setattr(geo_parallel, "build_native_loo_lookup", lambda _p: None)
        async with phases.phased_transaction(pg_conn, isolation="repeatable_read"):
            _, sql_tbl = await geo_parallel.compute_parallel_loo_scores(
                pg_conn, schema, staged, fake_layout, control_schema=None, pool_factory=pool_factory
            )
        sql_map = await _fetch_loo_map(pg_conn, sql_tbl)
        assert sql_map["lk_cap_mix"] == ([60, 32], 60)
        assert sql_map["lk_zero_indirect"] == ([35, 35], 35)
        assert sql_map["lk_city_clamp"] == ([10], 10)
        assert sql_map["lk_unk_clamp"] == ([0], 0)
        assert "lk_no_drop" not in sql_map
        if geo_loo_native._native_loo_lookup_cls() is not None:
            monkeypatch.setattr(geo_parallel, "build_native_loo_lookup", real_build)
            async with phases.phased_transaction(pg_conn, isolation="repeatable_read"):
                _, native_tbl = await geo_parallel.compute_parallel_loo_scores(
                    pg_conn, schema, staged, fake_layout, control_schema=None, pool_factory=pool_factory
                )
            assert await _fetch_loo_map(pg_conn, native_tbl) == sql_map
        await pg_conn.execute(
            geo_loo.network_loo_scores_update_sql(
                geo_tbl,
                f'"{schema}".addr_update',
                None,
                "network_parent_map(network_id, parent_key) AS (VALUES (10, 'CAPTIVE_A'))",
                has_inline_logits=True,
            )
        )
        upd_map = await _fetch_loo_map(pg_conn, geo_tbl)
        for loc_key, expected_val in sql_map.items():
            assert upd_map[loc_key] == expected_val
        assert upd_map["lk_no_drop"] == ([30], 30)
        await _assert_empty_map_loo(monkeypatch, pg_conn, schema, staged, fake_layout, pool_factory, real_build)
    finally:
        await pg_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await pg_conn.close()


async def _seed_v14_migration_schema(engine, schema: str, reader_role: str) -> None:
    async with engine.begin() as conn:
        await conn.execute(sa.text(f"CREATE SCHEMA {schema}"))
        await conn.execute(sa.text(f"CREATE ROLE {reader_role} NOLOGIN"))
        await conn.execute(sa.text(f"GRANT USAGE ON SCHEMA {schema} TO {reader_role}"))
        await conn.execute(
            sa.text(
                f"CREATE TABLE {schema}.address_corroboration_source_stats ("
                "channel char(1) NOT NULL, parent_key varchar(128) NOT NULL, PRIMARY KEY (channel, parent_key))"
            )
        )
        await conn.execute(sa.text(f"GRANT SELECT ON {schema}.address_corroboration_source_stats TO {reader_role}"))
        await conn.execute(
            sa.text(
                f"CREATE TABLE {schema}.provider_directory_source (source_id text PRIMARY KEY, metadata_json jsonb)"
            )
        )
        await conn.execute(
            sa.text(
                f"INSERT INTO {schema}.provider_directory_source (source_id, metadata_json) VALUES "
                "('m1', '{\"provider_directory_coverage_mode\": \"health_system_wp_directory\"}'), "
                "('m2', '{\"provider_directory_coverage_mode\": \"health_system_provider_sitemap\"}'), "
                "('m3', '{\"provider_directory_coverage_mode\": \"first_party_dental_group_directory\"}'), "
                "('m4', '{\"provider_directory_coverage_mode\": \"wisconsin_individual_dental_associates_directory\"}'), "
                "('m5', '{\"provider_directory_coverage_mode\": \"first_party_payer_directory\"}')"
            )
        )


def _assert_first_party_adapters() -> None:
    adapter_mods = (
        "process.primary_health_partners_directory_contract",
        "process.primary_health_partners_directory_capture",
        "process.trinity_health_michigan_directory_contract",
        "process.trinity_health_michigan_directory_capture",
        "process.henry_ford_directory_contract",
        "process.henry_ford_directory_capture",
        "process.willamette_dental_directory_contract",
        "process.willamette_dental_directory_capture",
        "process.careplus_dental_directory_contract",
        "process.careplus_dental_directory_capture",
    )
    for mod_name in adapter_mods:
        assert getattr(importlib.import_module(mod_name), "IS_FIRST_PARTY_OPERATOR", False) is True
    first_party_adapter = importlib.import_module("process.primary_health_partners_directory_capture")
    sample_row = locator_int.source_row(first_party_adapter, None)
    assert sample_row["is_first_party_operator"] is True
    assert "is_first_party_operator" not in sample_row["metadata_json"]
    assert locator_int.is_source(first_party_adapter, sample_row) is True


@pytest.mark.asyncio
async def test_v14_alembic_migration_and_first_party_adapters_postgres(monkeypatch):
    """Verify V14 Alembic upgrade/backfill/downgrade and first-party adapter IS_FIRST_PARTY_OPERATOR flags."""
    mig_path = (
        Path(__file__).resolve().parents[1]
        / "alembic"
        / "versions"
        / "20261231020000_address_corroboration_v14_captive.py"
    )
    spec = importlib.util.spec_from_file_location("mig_v14_captive", mig_path)
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    async_dsn = _dsn()
    if not async_dsn.startswith("postgresql+asyncpg://"):
        async_dsn = async_dsn.replace("postgresql://", "postgresql+asyncpg://", 1)
    schema = f"v14_mig_{uuid4().hex[:10]}"
    reader_role = f"v14_rdr_{uuid4().hex[:8]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
    monkeypatch.setenv("DB_SCHEMA", schema)
    engine = create_async_engine(async_dsn)
    try:
        await _seed_v14_migration_schema(engine, schema, reader_role)
        async with engine.connect() as conn:
            await conn.run_sync(lambda sync_c: _run_migration_fn(migration, sync_c, "upgrade"))
            await conn.commit()
        async with engine.connect() as check_conn:
            flags_by_id = dict(
                (
                    await check_conn.execute(
                        sa.text(f"SELECT source_id, is_first_party_operator FROM {schema}.provider_directory_source")
                    )
                ).fetchall()
            )
            assert flags_by_id == {"m1": True, "m2": True, "m3": True, "m4": True, "m5": False}
            has_reader_grant = (
                await check_conn.execute(
                    sa.text(
                        f"SELECT has_table_privilege('{reader_role}', '{schema}.address_corroboration_captive_buildings', 'SELECT')"
                    )
                )
            ).scalar()
            assert has_reader_grant is True
        async with engine.connect() as conn:
            await conn.run_sync(lambda sync_c: _run_migration_fn(migration, sync_c, "downgrade"))
            await conn.commit()
        async with engine.connect() as check_conn:
            assert (
                await check_conn.execute(
                    sa.text(f"SELECT to_regclass('{schema}.address_corroboration_captive_buildings')")
                )
            ).scalar() is None
    finally:
        async with engine.begin() as conn:
            await conn.execute(sa.text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
            await conn.execute(sa.text(f"DROP ROLE IF EXISTS {reader_role}"))
        await engine.dispose()
    _assert_first_party_adapters()


def _run_migration_fn(migration, sync_conn, fn_name: str) -> None:
    prev_op = migration.op
    migration.op = Operations(MigrationContext.configure(sync_conn))
    try:
        getattr(migration, fn_name)()
    finally:
        migration.op = prev_op


@pytest.mark.asyncio
async def test_v14_parent_and_f32_debit():
    """Verify corporate-parent disambiguation (Python == SQL) and direct f32 debit rounding parity."""
    assert v14.ceil_conservative_debit_6_py(0.1234567, 0.2500008) == 0.250001
    cases = [
        ("Primary Health Partners", "https://primary-healthpartners.com/providers", "HOST:primary-healthpartners.com"),
        ("Primary Health Partners", "", "ORG:PRIMARY_HEALTH_PARTNERS"),
        ("HealthPartners", "https://www.healthpartners.com/care", "HEALTHPARTNERS"),
    ]
    pg_conn = await asyncpg.connect(_dsn().replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        for org_name, api_base, expected_key in cases:
            py_key = scoring.normalize_payer_parent_key(org_name, api_base, None)
            sql_key = await pg_conn.fetchval(f"SELECT {scoring.payer_parent_key_sql('$1', '$2')}", org_name, api_base)
            assert py_key == expected_key
            assert sql_key == expected_key
    finally:
        await pg_conn.close()


async def _seed_med_anchor_rows(pg_conn, schema: str) -> None:
    await pg_conn.execute(
        f"INSERT INTO {schema}.provider_directory_source (source_id, org_name, is_first_party_operator) "
        "VALUES ('fp_med', 'Captive Med Group', true)"
    )
    offices = [
        ("m-pri", 9801, "10 Main St", "73102", _uuid(98011), "primary", 1, date(2020, 1, 1), "OK", 35.46, -97.51),
        ("m-doc", 9801, "20 Clinic Dr", "73102", _uuid(98012), "practice", 4, date(2025, 6, 1), "OK", 36.75, -95.95),
        ("m-far", 9801, "30 Ungeo Rd", "73102", _uuid(98013), "practice", 0, None, "TX", None, None),
        ("r-pri", 9802, "10 Old St", "10001", _uuid(98021), "primary", 1, date(2020, 1, 1), "NY", None, None),
        ("r-new", 9802, "50 New Way", "73102", _uuid(98022), "practice", 0, None, "OK", 35.46, -97.51),
        ("r-stray", 9802, "60 Stray Ln", "73102", _uuid(98023), "practice", 0, None, "TX", None, None),
        ("p-doc", 9803, "70 Doc Ave", "73102", _uuid(98031), "practice", 4, date(2025, 6, 1), "OK", 35.46, -97.51),
        ("p-pec", 9803, "80 Pecos Way", "73102", _uuid(98032), "practice", 16, date(2025, 6, 1), "OK", 36.75, -95.95),
    ]
    overlays = [
        (9801, "20 Clinic Dr", "73102", "fp_med", _uuid(98012)),
        (9802, "50 New Way", "73102", "fp_med", _uuid(98022)),
        (9803, "80 Pecos Way", "73102", "fp_med", _uuid(98032)),
    ]
    for idx in range(1, 13):
        cal_npi, cal_ak = 9700 + idx, _uuid(97000 + idx)
        offices.append(
            (
                f"c-{idx}",
                cal_npi,
                f"{idx} Med Way",
                "73102",
                cal_ak,
                "primary",
                5,
                date(2025, 1, 1),
                "OK",
                35.46,
                -97.51,
            )
        )
        overlays.append((cal_npi, f"{idx} Med Way", "73102", "fp_med", cal_ak))
    for tbl in ("offices", "offices_sql"):
        await pg_conn.executemany(
            f"INSERT INTO {schema}.{tbl} (location_key, npi, entity_type, entity_subtype, first_line, zip5, "
            "address_key, type, address_source_mask, date_added, state_code, lat, long, address_precision) "
            "VALUES ($1,$2,'npi','individual',$3,$4,$5,$6,$7,$8,$9,$10,$11,'street')",
            offices,
        )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.npi (npi, last_update_date, certification_date) VALUES ($1,$2,$3)",
        [(9801, date(2020, 1, 1), date(2020, 1, 1)), (9802, date(2020, 1, 1), date(2020, 1, 1))],
    )
    await pg_conn.execute(
        f"INSERT INTO {schema}.npi_taxonomy "
        "(npi, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch, "
        "provider_license_number_state_code) VALUES (9802, '207R00000X', 'Y', 'OK')"
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_address_overlay "
        "(npi, first_line, postal_code, source_id, address_key) VALUES ($1,$2,$3,$4,$5)",
        overlays,
    )


@pytest.mark.asyncio
async def test_v14_med_anchor_and_reloc_state(monkeypatch):
    """Verify 1-payer captive cms_doctors distance anchor and pre-relocation anchor-state parity."""
    _require_rust_binary()
    dsn, schema = _dsn(), f"v14_medanc_{uuid4().hex[:8]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "1")
    monkeypatch.setattr(rust_runner, "_DEFAULT_SAMPLE_MOD", 1)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _create_v14_parity_tables(pg_conn, schema)
        await _seed_med_anchor_rows(pg_conn, schema)
        await _assert_v14_pair_parity(monkeypatch, native, writer, pg_conn, schema)
    finally:
        await _cleanup_v11_schema(pg_conn, writer, schema)


async def _assert_v14_pair_parity(monkeypatch, native, writer, pg_conn, schema: str) -> None:
    avail = {"provider_directory_address_overlay": True, "provider_directory_source": True}
    ctx_by_key: dict = {}
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", True)
    await native._run_payer_corroboration_phase(
        schema,
        "offices",
        context=ctx_by_key,
        affected_group_table=None,
        available=avail,
        is_address_canon_available=False,
        run_id=None,
    )
    async with writer.transaction():
        await rust_runner.publish_source_stats(writer, schema, ctx_by_key["payer_source_stats"], clear_when_empty=True)
        await rust_runner.publish_captive_buildings(
            writer, schema, ctx_by_key["payer_captive_buildings"], clear_when_empty=True
        )
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", False)
    await native._run_payer_corroboration_phase(
        schema,
        "offices_sql",
        context={},
        affected_group_table=None,
        available=avail,
        is_address_canon_available=False,
        run_id=None,
    )
    rust_by_key = {
        row["location_key"]: row
        for row in await pg_conn.fetch(f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices")
    }
    sql_by_key = {
        row["location_key"]: row
        for row in await pg_conn.fetch(f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_sql")
    }
    _assert_v11_row_parity(rust_by_key, sql_by_key, "v14_med_anchor_sql")
    assert rust_by_key["m-doc"]["confidence_score"] >= 80
    assert rust_by_key["p-pec"]["confidence_score"] >= 75
    py_cands = [
        v14.PyV14DistanceAnchor(False, True, False, 1, 0.0, (35.46, -97.51)),
        v14.PyV14DistanceAnchor(False, False, True, 1, 0.80, (36.75, -95.95)),
    ]
    _, py_flags = v14.select_distance_anchors_v14_py(py_cands, drop_stale_pri=False)
    assert py_flags == [True, True]


@pytest.mark.asyncio
async def test_v14_malformed_unmatched_loo_postgres(monkeypatch):
    """Verify malformed _unmatched_score triggers fail-closed 0 in SQL and native-to-SQL fallback."""
    raw_dsn = _dsn().replace("postgresql+asyncpg://", "postgresql://", 1)
    schema = f"v14_bad_unm_{uuid4().hex[:8]}"
    pg_conn = await asyncpg.connect(raw_dsn)
    pool_factory = _pool_factory(raw_dsn)
    try:
        staged = f'"{schema}".network_geo_search_staged'
        await pg_conn.execute(f"""
            CREATE SCHEMA "{schema}";
            CREATE UNLOGGED TABLE {staged} (
                location_key text NOT NULL, canonical_network_ids integer[] NOT NULL,
                confidence_score integer, address_precision text, _loo_npi bigint,
                _loo_inferred_npi bigint, _loo_type text, _loo_address_source_mask bigint,
                _loo_global_logit real, _loo_building_key varchar(128),
                _loo_distinct_payer_count integer, _loo_payer_positive_logits jsonb
            );
        """)
        malformed_rows = [
            ("bad_null", '{"_unmatched_score": null}'),
            ("bad_bool", '{"_unmatched_score": true}'),
            ("bad_float", '{"_unmatched_score": 35.5}'),
            ("bad_high", '{"_unmatched_score": 150}'),
            ("bad_neg", '{"_unmatched_score": -5}'),
            ("bad_str", '{"_unmatched_score": "35"}'),
            ("good_val", '{"_unmatched_score": 27}'),
        ]
        await pg_conn.executemany(
            f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, address_precision, "
            "_loo_type, _loo_address_source_mask, _loo_global_logit, _loo_building_key, "
            "_loo_distinct_payer_count, _loo_payer_positive_logits) "
            "VALUES ($1, ARRAY[20], 75, 'street', 'practice', 0, 1.5::real, 'b1', 0, $2::jsonb)",
            malformed_rows,
        )
        fake_layout = SimpleNamespace(base=None, custom=None)
        mapped_plan = geo_loo._LooScorePlan(None, {"CAPTIVE_A": (10,)}, {}, True)
        monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
        monkeypatch.setattr(geo_loo, "_resolve_loo_score_plan", AsyncMock(return_value=mapped_plan))
        expected = {
            "bad_null": ([0], 0),
            "bad_bool": ([0], 0),
            "bad_float": ([0], 0),
            "bad_high": ([0], 0),
            "bad_neg": ([0], 0),
            "bad_str": ([0], 0),
            "good_val": ([27], 27),
        }
        async with phases.phased_transaction(pg_conn, isolation="repeatable_read"):
            _, out_tbl = await geo_parallel.compute_parallel_loo_scores(
                pg_conn, schema, staged, fake_layout, control_schema=None, pool_factory=pool_factory
            )
        assert await _fetch_loo_map(pg_conn, out_tbl) == expected
    finally:
        await pg_conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await pg_conn.close()


@pytest.mark.asyncio
async def test_v14_unmigrated_source_and_gates():
    """Verify unmigrated ProviderDirectorySource single-row INSERT and V14 fail-closed gates."""
    model_cols = [column.name for column in ProviderDirectorySource.__table__.columns]
    assert "corroboration_eligible" not in model_cols
    assert "is_first_party_operator" not in model_cols
    stmt = pg_insert(ProviderDirectorySource.__table__).values([{"source_id": "s1", "org_name": "Clinic A"}])
    compiled_sql = str(stmt.compile())
    assert "corroboration_eligible" not in compiled_sql
    assert "is_first_party_operator" not in compiled_sql
    dsn, schema = _dsn(), f"v14_unmig_{uuid4().hex[:8]}"
    writer = database_for_dsn(dsn)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await pg_conn.execute(
            f"CREATE SCHEMA {schema}; "
            f"CREATE TABLE {schema}.provider_directory_source (source_id text PRIMARY KEY, org_name text)"
        )
        await pg_conn.execute(
            f"INSERT INTO {schema}.provider_directory_source (source_id, org_name) VALUES ('s1', 'Clinic A')"
        )
        # Optional flag sync is a no-op when optional columns are absent on an unmigrated schema.
        await dir_baseline.sync_provider_directory_source_flags(
            writer, schema, [{"source_id": "s1", "corroboration_eligible": False, "is_first_party_operator": True}]
        )
        with pytest.raises(ValueError, match="uuid:"):
            rust_runner._validate_captive_publish_entries(
                [
                    {
                        "scoring_version": 14,
                        "building_key": "uuid:abc",
                        "family_key": "ORG:X",
                        "state_code": "OK",
                        "n_family_npis": 10,
                        "n_solo_npis": 10,
                        "avg_other_families": 0.0,
                        "n_anchored": 2,
                        "enrichment_ratio": 5.0,
                        "kappa_bldg": 0.85,
                    }
                ]
            )
        with pytest.raises(RuntimeError, match="captive_buildings"):
            corr_phase._record_rust_corroboration_stats(
                corr_phase.PayerCorroborationRequest(schema, "offices", {}, None, {}, None),
                SimpleNamespace(has_source_stats_table=True),
                {"scoring_version": 14, "sources": []},
                None,
            )
    finally:
        await _cleanup_v11_schema(pg_conn, writer, schema)


def _capture_v14_offline_sql() -> str:
    mig_path = (
        Path(__file__).resolve().parents[1]
        / "alembic"
        / "versions"
        / "20261231020000_address_corroboration_v14_captive.py"
    )
    spec = importlib.util.spec_from_file_location("mig_v14_offline", mig_path)
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    buf = io.StringIO()
    off_ctx = MigrationContext.configure(
        url="postgresql://localhost/db",
        opts={"as_sql": True, "output_buffer": buf},
    )
    prev_op = migration.op
    migration.op = Operations(off_ctx)
    try:
        migration.upgrade()
    finally:
        migration.op = prev_op
    return buf.getvalue()


@pytest.mark.asyncio
async def test_v14_offline_migration_postgres(monkeypatch):
    """Verify V14 offline Alembic SQL guards missing tables, preserves lock_timeout, and grants SELECT."""
    schema = f"v14_off_{uuid4().hex[:8]}"
    reader_role = f"v14_offr_{uuid4().hex[:8]}"
    monkeypatch.setenv("HLTHPRT_DB_SCHEMA", schema)
    monkeypatch.setenv("DB_SCHEMA", schema)
    offline_sql = _capture_v14_offline_sql()
    assert "current_setting('lock_timeout')" in offline_sql
    pg_conn = await asyncpg.connect(_dsn().replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await pg_conn.execute(f"""
            CREATE SCHEMA {schema};
            CREATE ROLE {reader_role} NOLOGIN;
            GRANT USAGE ON SCHEMA {schema} TO {reader_role};
            CREATE TABLE {schema}.address_corroboration_source_stats (
                channel char(1) NOT NULL, parent_key varchar(128) NOT NULL, PRIMARY KEY (channel, parent_key)
            );
            GRANT SELECT ON {schema}.address_corroboration_source_stats TO {reader_role};
        """)
        await pg_conn.execute("SET lock_timeout = '4321ms'")
        await pg_conn.execute(f"BEGIN;\n{offline_sql}\nCOMMIT;")
        assert await pg_conn.fetchval("SHOW lock_timeout") == "4321ms"
        assert await pg_conn.fetchval(
            f"SELECT has_table_privilege('{reader_role}', '{schema}.address_corroboration_captive_buildings', 'SELECT')"
        )
        await pg_conn.execute(
            f"CREATE TABLE {schema}.provider_directory_source (source_id text PRIMARY KEY, metadata_json jsonb); "
            f"INSERT INTO {schema}.provider_directory_source VALUES "
            "('m1', '{\"provider_directory_coverage_mode\": \"health_system_wp_directory\"}'), "
            "('m5', '{\"provider_directory_coverage_mode\": \"first_party_payer_directory\"}');"
        )
        await pg_conn.execute(f"BEGIN;\n{offline_sql}\nCOMMIT;")
        flags_by_id = dict(
            await pg_conn.fetch(f"SELECT source_id, is_first_party_operator FROM {schema}.provider_directory_source")
        )
        assert flags_by_id == {"m1": True, "m5": False}
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.execute(f"DROP ROLE IF EXISTS {reader_role}")
        await pg_conn.close()


@pytest.mark.asyncio
async def test_v14_atomic_handoff_and_unmigrated():
    """Verify atomic V14 handoff rejection, missing-stats parity, and typed unmigrated source projection."""
    half_contexts = [
        {"payer_source_stats": [], "payer_source_stats_fitted": True, "payer_captive_buildings": None},
        {
            "payer_source_stats": [],
            "payer_source_stats_fitted": True,
            "payer_captive_buildings": [],
            "payer_captive_buildings_fitted": False,
        },
        {"payer_source_stats": None, "payer_captive_buildings": [], "payer_captive_buildings_fitted": True},
    ]
    mock_db = SimpleNamespace(status=AsyncMock(), all=AsyncMock())
    for bad_ctx in half_contexts:
        with pytest.raises(RuntimeError, match="Incomplete V14 calibration handoff"):
            await rust_runner.publish_context_source_stats(mock_db, "mrf", bad_ctx)
        with pytest.raises(RuntimeError, match="incomplete V14 calibration handoff"):
            native_pub._resolve_handoff_calibration(bad_ctx)
    mock_db.status.assert_not_awaited()
    assert native_pub._resolve_handoff_calibration({"payer_source_stats": []}) == (None, False, None, False)
    assert native_pub._resolve_handoff_calibration(
        {
            "payer_source_stats": [],
            "payer_source_stats_fitted": True,
            "payer_captive_buildings": [],
            "payer_captive_buildings_fitted": True,
        }
    ) == ([], True, [], True)
    req = corr_phase.PayerCorroborationRequest("mrf", "offices", {}, None, {}, None)
    uncal_avail = SimpleNamespace(
        source_stats_exists=False,
        captive_buildings_exists=False,
        has_source_stats_table=False,
        has_captive_buildings_table=False,
    )
    assert await corr_phase._load_phase_snapshots(req, SimpleNamespace(), uncal_avail, "/bin/true") == (None, None)
    part_req = corr_phase.PayerCorroborationRequest("mrf", "offices", {}, "aff_npis", {}, None)
    assert await corr_phase._load_phase_snapshots(part_req, SimpleNamespace(), uncal_avail, "/bin/true") == ("[]", "[]")
    part_mig = SimpleNamespace(
        source_stats_exists=True, has_source_stats_avg_other_col=False, captive_buildings_exists=False
    )
    with pytest.raises(RuntimeError, match="source_avg_other_families"):
        await corr_phase._load_phase_snapshots(req, SimpleNamespace(), part_mig, "/bin/true")
