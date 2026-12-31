# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Synthetic V8 address corroboration unit, parity, LOO, and PostgreSQL tests."""

from __future__ import annotations

import importlib
import importlib.util
import json
import math
import os
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from process import address_corroboration_building_key_sql as building_key_sql
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import network_geo_search_loo as loo
from process.network_compact_layout import CompactAddressRelation
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_premise_postgres import _install_v9_canon_functions

_MIGRATION_PATH = (
    Path(__file__).resolve().parents[1]
    / "alembic"
    / "versions"
    / "20261213010000_address_corroboration_v8_calibration.py"
)

_V3_KEY_CASES: tuple[tuple[str, str, str | None, str | None], ...] = (
    ("100 OAK RD STE 200 E", "01001-1234", None, "100|OAK|01001"),
    ("200 E Stop 11 Rd Ste 30", "01002", None, "200|STOP|01002"),
    ("40 Tower Ct", "01002", None, "40|TOWER|01002"),
    ("300A North Maple Street", "01003", None, "300|MAPLE|01003"),
    ("400b Harbor Place Blvd", "01003", None, "400|HBR|01003"),
    ("W1000 County Rd AA", "01004", None, "W1000|CR_AA|01004"),
    ("W100N2000 Summit Ct", "01004", None, "W100N2000|SUMMIT|01004"),
    ("123-45 Queens Blvd", "01005", None, "123-45|QUEENS|01005"),
    ("123 - 45A Queens Blvd Ste 2", "01005", None, "123-45|QUEENS|01005"),
    ("123-45 Maple St", "01005", None, "123-45|MAPLE|01005"),
    ("100 North Ave", "01006", None, "100|N|01006"),
    ("100 South Ave", "01006", None, "100|S|01006"),
    ("500 W North Ave # 10", "01006", None, "500|N|01006"),
    ("600 Southwest Freeway", "01007", None, "600|SW|01007"),
    ("600 SW Fwy Ste 20", "01007", None, "600|SW|01007"),
    ("700 S East Street", "01007", None, "700|E|01007"),
    ("800 W Spring St", "01008", None, "800|SPG|01008"),
    ("900 W St Jude's Dr Ste 10", "01008", None, "900|ST_JUDES|01008"),
    ("900 Saint Judes Dr", "01008", None, "900|ST_JUDES|01008"),
    ("910 Saint Clair Sq Ct", "01008", None, "910|ST_CLAIR|01008"),
    ("910 St Clair Ct", "01008", None, "910|ST_CLAIR|01008"),
    ("1100 S Center Rd Ste 2", "01009", None, "1100|CTR|01009"),
    ("1100 S Ctr Rd", "01009", None, "1100|CTR|01009"),
    ("1200 Highway 50 NE", "01009", None, "1200|HWY_50|01009"),
    ("1300 Route 20", "01009", None, "1300|RT_20|01009"),
    ("0045 Main St", "01001", None, "45|MAIN|01001"),
    ("123 STE 4", "01001", "FALLBACK-1", "uuid:fallback-1"),
    ("PO BOX 123", "01001", "ABC-DEF", "uuid:abc-def"),
)


def _uuid(seed: int) -> UUID:
    return UUID(int=seed)


def _dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        pytest.skip("requires a PostgreSQL test DSN")
    return dsn


def test_v8_building_key_and_corporate_parent_rules():
    """Verify V3 building key normalization and V8 corporate-parent refinements."""
    for first_line, postal, fallback, expected in _V3_KEY_CASES:
        assert scoring.normalize_building_key(first_line, postal, fallback) == expected
    assert scoring.normalize_payer_parent_key("Community Health Options", None, None) == "ORG:COMMUNITY_HEALTH_OPTIONS"
    assert scoring.normalize_payer_parent_key("Health Options, Inc.", None, None) == "FLORIDA_BLUE"
    assert scoring.normalize_payer_parent_key("Health Options Inc", None, None) == "FLORIDA_BLUE"
    assert scoring.normalize_payer_parent_key("Oscar Garden State Insurance Corporation", None, None) == "OSCAR_HEALTH"
    assert scoring.normalize_payer_parent_key("Community Health Choice, Inc.", None, None) == "COMMUNITY_HEALTH_CHOICE"
    assert (
        scoring.normalize_payer_parent_key(
            "Regional Plan", "https://providerdirectory.communityhealthchoice.org/fhir", None
        )
        == "COMMUNITY_HEALTH_CHOICE"
    )


def test_v8_python_reference_anchors_and_high_rho():
    """Verify PECOS anchor weighting, high-rho discounting, and regional silence skipping."""
    rel = scoring.SourceReliability(p=0.82, q=0.20, avg_locs_per_npi=2.0, n_npis=500)
    no_anchor = scoring.score_address_corroboration(fhir_parent_n_locs={})
    pecos_only = scoring.score_address_corroboration(
        fhir_parent_n_locs={}, anchor=scoring.AnchorEvidence(has_pecos_ffs=True)
    )
    cms_only = scoring.score_address_corroboration(
        fhir_parent_n_locs={}, anchor=scoring.AnchorEvidence(has_cms_doctors=True)
    )
    cms_plus_pecos = scoring.score_address_corroboration(
        fhir_parent_n_locs={}, anchor=scoring.AnchorEvidence(has_cms_doctors=True, has_pecos_ffs=True)
    )
    assert pecos_only.global_logit == pytest.approx(scoring.V5_LOGIT_BIAS + scoring.W_PECOS_FFS, abs=1e-4)
    assert pecos_only.global_logit > no_anchor.global_logit + 2.0
    assert cms_plus_pecos.global_logit == pytest.approx(cms_only.global_logit + scoring.W_PECOS_FFS_CO_BONUS, abs=1e-4)

    indep = scoring.score_address_corroboration(
        fhir_parent_n_locs={"P1": 1, "P2": 1},
        options=scoring.CorroborationScoreOptions(fhir_reliability={"P1": rel, "P2": rel}),
    )
    corr = scoring.score_address_corroboration(
        fhir_parent_n_locs={"P1": 1, "P2": 1},
        options=scoring.CorroborationScoreOptions(
            fhir_reliability={"P1": rel, "P2": rel},
            high_rho_peers_by_channel={("f", "P1"): ("P2",), ("f", "P2"): ("P1",)},
        ),
    )
    assert indep.global_logit - corr.global_logit == pytest.approx(
        2.0 * rel.llr_pos * (1.0 - 1.0 / math.sqrt(2.0)), abs=1e-4
    )
    mi_absent = scoring.score_address_corroboration(
        fhir_parent_n_locs={},
        options=scoring.CorroborationScoreOptions(
            npi_all_fhir_parents={"MI_PLAN"},
            fhir_reliability={"MI_PLAN": rel},
            covered_states_by_channel={("f", "MI_PLAN"): ("MI",)},
            building_state="MI",
        ),
    )
    fl_absent = scoring.score_address_corroboration(
        fhir_parent_n_locs={},
        options=scoring.CorroborationScoreOptions(
            npi_all_fhir_parents={"MI_PLAN"},
            fhir_reliability={"MI_PLAN": rel},
            covered_states_by_channel={("f", "MI_PLAN"): ("MI",)},
            building_state="FL",
        ),
    )
    assert fl_absent.global_logit - mi_absent.global_logit == pytest.approx(-rel.llr_neg, abs=1e-4)


def test_v8_bounded_absence_llr_and_multistate_regional_silence():
    """Verify bounded tempered absence LLR and multi-state footprint silence skipping."""
    rel = scoring.SourceReliability(p=0.82, q=0.20, avg_locs_per_npi=2.0, n_npis=500)
    multi_state_cov = ("CA", "CO", "DC", "GA", "MD", "OR", "VA", "WA")
    multi_out = scoring.score_address_corroboration(
        fhir_parent_n_locs={},
        options=scoring.CorroborationScoreOptions(
            npi_all_fhir_parents={"REG_8"},
            fhir_reliability={"REG_8": rel},
            covered_states_by_channel={("f", "REG_8"): multi_state_cov},
            building_state="FL",
        ),
    )
    multi_in = scoring.score_address_corroboration(
        fhir_parent_n_locs={},
        options=scoring.CorroborationScoreOptions(
            npi_all_fhir_parents={"REG_8"},
            fhir_reliability={"REG_8": rel},
            covered_states_by_channel={("f", "REG_8"): multi_state_cov},
            building_state="CA",
        ),
    )
    assert multi_out.global_logit - multi_in.global_logit == pytest.approx(-rel.llr_neg, abs=1e-4)
    present_out = scoring.score_address_corroboration(
        fhir_parent_n_locs={"REG_8": 1},
        options=scoring.CorroborationScoreOptions(
            fhir_reliability={"REG_8": rel},
            covered_states_by_channel={("f", "REG_8"): multi_state_cov},
            building_state="FL",
        ),
    )
    assert present_out.global_logit == pytest.approx(scoring.V5_LOGIT_BIAS + rel.llr_pos, abs=1e-4)

    high_p_rel = scoring.SourceReliability(p=0.92, q=0.20, avg_locs_per_npi=2.0, n_npis=500)
    cap_p_rel = scoring.SourceReliability(p=0.80, q=0.20, avg_locs_per_npi=2.0, n_npis=500)
    assert high_p_rel.llr_pos > cap_p_rel.llr_pos
    assert high_p_rel.llr_neg == pytest.approx(cap_p_rel.llr_neg, abs=1e-12)
    assert high_p_rel.llr_neg == pytest.approx(
        scoring.ABSENCE_LLR_TEMPER * math.log((1.0 - scoring.ABSENCE_SENSITIVITY_CAP) / (1.0 - 0.20)),
        abs=1e-12,
    )


def test_v8_python_reference_fanout_escape_and_loo():
    """Verify extreme fan-out damping, org exemption, 3exact95 escape, and capped LOO."""
    rel = scoring.SourceReliability(p=0.82, q=0.20, avg_locs_per_npi=2.0, n_npis=500)
    ind_spray = scoring.score_address_corroboration(
        fhir_parent_n_locs={"P1": 20}, options=scoring.CorroborationScoreOptions(fhir_reliability={"P1": rel})
    )
    org_spray = scoring.score_address_corroboration(
        fhir_parent_n_locs={"P1": 20},
        anchor=scoring.AnchorEvidence(is_organization=True),
        options=scoring.CorroborationScoreOptions(fhir_reliability={"P1": rel}),
    )
    assert org_spray.global_logit - ind_spray.global_logit == pytest.approx(
        rel.llr_pos * (1.0 - (15.0 / 20.0) ** 0.25), abs=1e-4
    )
    ind_dump = scoring.score_address_corroboration(
        fhir_parent_n_locs={"P1": 200}, options=scoring.CorroborationScoreOptions(fhir_reliability={"P1": rel})
    )
    assert ind_dump.global_logit == pytest.approx(scoring.V5_LOGIT_BIAS + rel.llr_pos * (25.0 / 200.0), abs=1e-4)
    assert ind_dump.score < 45
    assert scoring.cap_below_best_office(
        4.5, 7.0, exact_anchor=False, payer_count=3, strongest_vote=1.4, exact_office_payer_count=3
    ) == pytest.approx(4.5)
    assert scoring.cap_below_best_office(
        4.5, 7.0, exact_anchor=False, payer_count=3, strongest_vote=1.4, exact_office_payer_count=2
    ) == pytest.approx(scoring.BELOW_DEFAULT_LOGIT)
    assert scoring.compute_loo_logit(scoring.BELOW_DEFAULT_LOGIT, 0.50, uncapped_raw_logit=1.80) == pytest.approx(
        scoring.BELOW_DEFAULT_LOGIT
    )
    assert scoring.compute_loo_logit(scoring.BELOW_DEFAULT_LOGIT, 2.50, uncapped_raw_logit=1.80) == pytest.approx(-0.70)


def test_fhir_overlay_templates_exclude_non_clinical_addresses():
    """Verify FHIR overlay templates exclude billing, home, old, and postal addresses."""
    fhir_mod = importlib.import_module("process.provider_directory_fhir")
    for template_name in ("organization_address", "practitioner_address"):
        sql = fhir_mod.ADDRESS_OVERLAY_COMPONENT_INSERT_TEMPLATES[template_name]
        assert "NOT IN ('billing', 'home', 'old')" in sql
        assert "<> 'postal'" in sql
        assert "source_id = 'cms-npd'" in sql


def test_prepare_payer_evidence_v2_preserves_address_key():
    """Verify PyO3 prepare_payer_evidence_v2 carries distinct address_key UUIDs."""
    module = pytest.importorskip("ptg2_address_canon", exc_type=ModuleNotFoundError)
    if not hasattr(module, "prepare_payer_evidence_v2"):
        pytest.skip("installed ptg2_address_canon does not yet export prepare_payer_evidence_v2")
    ak_one, ak_two = str(_uuid(101)), str(_uuid(102))
    evidence_rows = [
        (1001, "200 E STOP 11 RD STE 30", "01002", None, ak_one.upper(), "Plan Alpha", None, None),
        (1001, "200 E STOP 11 RD STE 30", "01002", None, ak_one, "Plan Alpha", None, None),
        (1001, "200 E STOP 11 RD STE 99", "01002", None, ak_two, "Plan Alpha", None, None),
        (1001, None, None, None, None, "Plan Alpha", None, None),
    ]
    items, parents, skipped, duplicates = module.prepare_payer_evidence_v2(evidence_rows)
    assert sorted(items) == [
        (1001, "200|STOP|01002", 0, ak_one),
        (1001, "200|STOP|01002", 0, ak_two),
    ]
    assert parents == [("Plan Alpha", None, None)]
    assert (skipped, duplicates) == (1, 1)


@pytest.mark.asyncio
async def test_v3_building_key_triple_parity_python_sql_rust():
    """Verify V3 building key matches across Python, PostgreSQL SQL, and Rust."""
    dsn = _dsn()
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        expr = scoring.building_key_sql("t.line1", "t.postal", "t.fb")
        joins: list[str] = []
        projected = scoring.building_key_sql("t.line1", "t.postal", "t.fb", lateral_joins=joins)
        assert joins and len(projected) + sum(map(len, joins)) < len(expr)
        sql_rows = await pg_conn.fetch(
            f"""
            SELECT idx, {expr} AS bkey, {projected} AS projected
              FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS t(line1, postal, fb, idx)
              {" ".join(joins)}
             ORDER BY idx
            """,
            [case[0] for case in _V3_KEY_CASES],
            [case[1] for case in _V3_KEY_CASES],
            [case[2] for case in _V3_KEY_CASES],
        )
        assert [sql_row["bkey"] for sql_row in sql_rows] == [case[3] for case in _V3_KEY_CASES]
        assert all(row["projected"] == row["bkey"] for row in sql_rows)
    finally:
        await pg_conn.close()
    if importlib.util.find_spec("ptg2_address_canon") is not None:
        native_mod = importlib.import_module("ptg2_address_canon")
        if hasattr(native_mod, "v5_normalize_building_key"):
            for first_line, postal, fallback, expected in _V3_KEY_CASES:
                assert native_mod.v5_normalize_building_key(first_line, postal, fallback) == expected


@pytest.mark.asyncio
async def test_building_key_steps_stay_separate_plan_nodes():
    """Every step keeps its own scan, so EXPLAIN and plan logging never inline the whole chain."""
    # One chain is enough to show inlining; with a second line the unfixed plan needs gigabytes to print.
    steps = building_key_sql._build_steps_sql("t.line1", "t.postal", "t.fb")
    joins, final_alias = building_key_sql._render_lateral_pipeline(steps, "z")
    pg_conn = await asyncpg.connect(_dsn().replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        plan_rows = await pg_conn.fetch(
            f"""
            EXPLAIN SELECT {final_alias}.building_key
              FROM unnest(ARRAY['1 A ST'], ARRAY['01001'], ARRAY['x']) AS t(line1, postal, fb)
              {" ".join(joins)}
             ORDER BY 1
            """
        )
    finally:
        await pg_conn.close()
    plan_text = "\n".join(plan_row[0] for plan_row in plan_rows)
    assert plan_text.count("Subquery Scan on z_") == len(steps)
    assert len(plan_text) < 50_000


async def _setup_v8_sql_schema(pg_conn, schema: str) -> None:
    await pg_conn.execute(f"""
        CREATE SCHEMA {schema};
        CREATE TABLE {schema}.offices (
            location_key text, npi bigint, inferred_npi bigint, entity_type text, entity_subtype text,
            first_line text, zip5 text, postal_code text, premise_key uuid, address_key uuid, type text,
            address_source_mask int, date_added date, state_name text, state_code text, lat float8, long float8,
            address_precision text, building_key text, distinct_payer_count int, distinct_fhir_payer_count int,
            distinct_mrf_only_payer_count int, fhir_payer_credit numeric, mrf_only_payer_credit numeric,
            is_hospital_facility boolean, min_payer_npi_location_count int, global_logit real,
            confidence_score smallint, confidence_tier smallint, payer_positive_logits jsonb
        );
        CREATE TABLE {schema}.address_corroboration_source_stats (
            channel char(1) NOT NULL, parent_key varchar(128) NOT NULL, n_npis bigint NOT NULL DEFAULT 0,
            avg_locs_per_npi real NOT NULL DEFAULT 2.0, sensitivity_p real NOT NULL, false_positive_q real NOT NULL,
            llr_pos real NOT NULL, llr_neg real NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(),
            scoring_version smallint, canonical_parent_key varchar(128),
            covered_states varchar(2)[], high_rho_peers jsonb, source_avg_other_families real,
            PRIMARY KEY (channel, parent_key)
        );
        CREATE TABLE {schema}.address_corroboration_captive_buildings (
            scoring_version smallint NOT NULL, building_key varchar(128) NOT NULL, family_key varchar(128) NOT NULL,
            state_code varchar(2) NOT NULL DEFAULT '', n_family_npis int NOT NULL, n_solo_npis int NOT NULL,
            avg_other_families real NOT NULL, n_anchored int NOT NULL, enrichment_ratio real NOT NULL,
            kappa_bldg real NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (scoring_version, building_key, family_key)
        );
    """)
    await pg_conn.execute(scoring.prepare_payer_corroboration_table_sql(schema, "corrob", unlogged=False))
    await _install_v9_canon_functions(pg_conn, schema)


def _stat_entry(parent_key: str, p_val: float, q_val: float, llr_pos: float, llr_neg: float, **extra) -> dict:
    n_npis = extra.get("n_npis", 500)
    canon = extra.get("canonical_parent_key")
    default_peers_by_key = {"_family": canon or parent_key}
    return {
        "channel": "f",
        "parent_key": parent_key,
        "n_npis": n_npis,
        "avg_locs_per_npi": 2.0 if n_npis else 0.0,
        "p": p_val,
        "q": q_val,
        "llr_pos": llr_pos,
        "llr_neg": llr_neg,
        "scoring_version": scoring.SCORING_VERSION,
        "canonical_parent_key": canon,
        "covered_states": extra.get("covered_states"),
        "high_rho_peers": extra["high_rho_peers"] if "high_rho_peers" in extra else default_peers_by_key,
    }


def _v8_feature_source_stats_entries() -> list[dict]:
    """Return synthetic V8 source-stats entries covering clones, regional states, and high-rho."""
    return [
        _stat_entry("CANON_A", 0.85, 0.15, 1.7346, -1.7346, covered_states=["MI"]),
        _stat_entry(
            "CLONE_A", 0.85, 0.15, 1.7346, -1.7346, n_npis=0, canonical_parent_key="CANON_A", covered_states=["MI"]
        ),
        _stat_entry("STRONG_1", 0.90, 0.06, 2.65, -0.80),
        _stat_entry("STRONG_2", 0.90, 0.06, 2.65, -0.80),
        _stat_entry("STRONG_3", 0.90, 0.06, 2.65, -0.80),
        _stat_entry("RHO_L", 0.80, 0.20, 1.3863, -0.50, high_rho_peers={"_family": "RHO_L"}),
        _stat_entry("RHO_R", 0.80, 0.20, 1.3863, -0.50, high_rho_peers={"_family": "RHO_L"}),
    ]


_V8_FEATURE_OFFICE_ROWS: tuple[tuple, ...] = (
    ("1001-mi", 1001, "individual", "100 Main St", "48104", _uuid(11), "primary", 1, "MI", 42.28, -83.74),
    ("1001-fl", 1001, "individual", "200 Palm Ave", "33101", _uuid(12), "practice", 0, "FL", 25.76, -80.19),
    ("1002-best", 1002, "individual", "10 Best Way", "48104", _uuid(20), "primary", 5, "MI", 42.28, -83.74),
    ("1002-suite-a", 1002, "individual", "20 Second St Ste A", "48104", _uuid(21), "practice", 0, "MI", 42.29, -83.74),
    ("1002-suite-b", 1002, "individual", "20 Second St Ste B", "48104", _uuid(22), "practice", 0, "MI", 42.29, -83.74),
    ("1003-hq", 1003, "organization", "10 Best Way", "48104", _uuid(30), "primary", 5, "MI", 42.28, -83.74),
    ("1003-sat", 1003, "organization", "300 Far Rd", "33101", _uuid(31), "practice", 0, "FL", 25.76, -80.19),
    ("1004-pecos", 1004, "individual", "400 Pecos Dr", "48104", _uuid(40), "practice", 16, "MI", 42.28, -83.74),
    ("1004-rho", 1004, "individual", "401 Rho Dr", "48104", _uuid(41), "practice", 0, "MI", 42.28, -83.74),
)

_V8_FEATURE_CORROB_ROWS: tuple[tuple, ...] = (
    (0, 1001, "100|MAIN|48104", "f", "CANON_A", _uuid(11)),
    (0, 1001, "100|MAIN|48104", "f", "CLONE_A", _uuid(11)),
    (0, 1002, "10|BEST|48104", "f", "STRONG_1", _uuid(20)),
    (0, 1002, "10|BEST|48104", "f", "STRONG_2", _uuid(20)),
    (0, 1002, "10|BEST|48104", "f", "STRONG_3", _uuid(20)),
    (0, 1002, "20|2ND|48104", "f", "STRONG_1", _uuid(21)),
    (0, 1002, "20|2ND|48104", "f", "STRONG_2", _uuid(21)),
    (0, 1002, "20|2ND|48104", "f", "STRONG_3", _uuid(21)),
    (0, 1003, "10|BEST|48104", "f", "STRONG_1", _uuid(30)),
    (0, 1003, "10|BEST|48104", "f", "STRONG_2", _uuid(30)),
    (0, 1003, "10|BEST|48104", "f", "STRONG_3", _uuid(30)),
    (0, 1003, "300|FAR|33101", "f", "STRONG_1", _uuid(31)),
    (0, 1003, "300|FAR|33101", "f", "STRONG_2", _uuid(31)),
    (0, 1004, "401|RHO|48104", "f", "RHO_L", _uuid(41)),
    (0, 1004, "401|RHO|48104", "f", "RHO_R", _uuid(41)),
)


async def _seed_v8_feature_cases(pg_conn, schema: str) -> None:
    """Seed synthetic source stats, offices, and corroboration rows for SQL V8 tests."""
    writer = database_for_dsn(_dsn())
    try:
        async with writer.transaction():
            await rust_runner.publish_source_stats(writer, schema, _v8_feature_source_stats_entries())
    finally:
        await writer.disconnect()
    await pg_conn.executemany(
        f"""INSERT INTO {schema}.offices (
            location_key, npi, entity_type, entity_subtype, first_line, zip5, address_key,
            type, address_source_mask, state_code, lat, long, address_precision
        ) VALUES ($1, $2, 'npi', $3, $4, $5, $6, $7, $8, $9, $10, $11, 'street')""",
        _V8_FEATURE_OFFICE_ROWS,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.corrob (shard, npi, building_key, channel, parent_key, address_key) VALUES ($1,$2,$3,$4,$5,$6)",
        _V8_FEATURE_CORROB_ROWS,
    )


@pytest.mark.asyncio
async def test_v8_sql_scoring_features_postgres():
    """Verify V8 clone merge, regional silence, 3exact95 escape, org, PECOS, and high-rho in SQL."""
    schema = f"v8_sql_{uuid4().hex[:10]}"
    pg_conn = await asyncpg.connect(_dsn().replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _setup_v8_sql_schema(pg_conn, schema)
        await _seed_v8_feature_cases(pg_conn, schema)
        shard_cfg = scoring.ShardCorroborationSqlConfig(
            shards=1,
            shard=0,
            has_source_stats_table=True,
            has_source_stats_v8_columns=True,
            has_entity_subtype_column=True,
            has_payer_logits_column=True,
        )
        await pg_conn.execute(
            scoring.apply_payer_corroboration_shard_sql(schema, "offices", "corrob", config=shard_cfg)
        )
        office_by_key = {
            office_row["location_key"]: office_row
            for office_row in await pg_conn.fetch(f"SELECT * FROM {schema}.offices")
        }
        assert office_by_key["1001-mi"]["distinct_payer_count"] == 1
        logits_1001_mi = json.loads(office_by_key["1001-mi"]["payer_positive_logits"])
        assert set(logits_1001_mi) == {"CANON_A", "_anchored", "_complete_debit"}
        assert logits_1001_mi["_anchored"] == 1 and logits_1001_mi["_complete_debit"] == 1
        assert office_by_key["1001-fl"]["global_logit"] < -4.00
        assert office_by_key["1002-suite-a"]["confidence_score"] >= 95
        assert office_by_key["1002-suite-b"]["confidence_score"] == 44
        logits_1002_b = json.loads(office_by_key["1002-suite-b"]["payer_positive_logits"])
        assert "_raw_logit" in logits_1002_b and logits_1002_b["_raw_logit"] > 2.5
        assert office_by_key["1003-sat"]["confidence_score"] >= 80
        assert "_raw_logit" not in json.loads(office_by_key["1003-sat"]["payer_positive_logits"])
        assert office_by_key["1004-pecos"]["global_logit"] < scoring.V5_LOGIT_BIAS + scoring.W_PECOS_FFS
        logits_1004_rho = json.loads(office_by_key["1004-rho"]["payer_positive_logits"])
        # Echo family RHO_L+RHO_R (rho1=0.50, rho0=0.15):
        # d_c(2) = (1-0.50) + (0.50-0.15)*2 = 1.20, h_sum = 2/1.20 = 5/3, D_0 = 1 + 0.15*5/3 = 1.25;
        # z_pay(2) = (2*e / 1.20) / 1.25 = (4/3)*e, z_pay(1) = e -> debit = e/3.
        exp_rho_debit = 1.3863 / 3.0
        assert logits_1004_rho["RHO_L"] == pytest.approx(exp_rho_debit, abs=1e-4)
        assert logits_1004_rho["RHO_R"] == pytest.approx(exp_rho_debit, abs=1e-4)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()


async def _seed_v8_loo_schema(pg_conn, schema: str) -> None:
    await pg_conn.execute(f"""
        CREATE SCHEMA {schema};
        CREATE TABLE {schema}.entity_address_unified (
            location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, type text,
            address_source_mask int, global_logit real, building_key text,
            distinct_payer_count int, payer_positive_logits jsonb
        );
        CREATE TABLE {schema}.address_corroboration_source_stats (
            channel char(1) NOT NULL, parent_key varchar(128) NOT NULL,
            canonical_parent_key varchar(128), PRIMARY KEY (channel, parent_key)
        );
        CREATE TABLE {schema}.provider_directory_source (source_id text PRIMARY KEY, org_name text, api_base text);
        CREATE TABLE {schema}.registry_network_binding (
            network_id int, source_id text, archived boolean DEFAULT false, created_at timestamptz DEFAULT now()
        );
        CREATE TABLE {schema}.network_geo_search (
            location_key text PRIMARY KEY, address_precision text, confidence_score smallint,
            canonical_network_ids int[], max_network_score smallint, network_scores smallint[]
        );
        INSERT INTO {schema}.address_corroboration_source_stats VALUES ('f', 'ORG:CLONE_NET', 'ORG:CANON_NET');
        INSERT INTO {schema}.provider_directory_source VALUES
            ('src_canon', 'Canon Net', 'https://fhir.1up.health/canon'),
            ('src_clone', 'Clone Net', 'https://fhir.1up.health/clone'),
            ('src_other', 'Other Net', 'https://fhir.1up.health/other');
        INSERT INTO {schema}.registry_network_binding (network_id, source_id) VALUES
            (10, 'src_canon'), (11, 'src_clone'), (20, 'src_other');
        INSERT INTO {schema}.entity_address_unified VALUES
            ('lk_anchored_practice', 2001, NULL, 'practice', 0, 1.50, '10|MAIN|48104', 1,
             '{{"ORG:CANON_NET": 1.0, "_anchored": 1}}'::jsonb),
            ('lk_capped', 2002, NULL, 'practice', 0, -0.2412, '20|OAK|48104', 2,
             '{{"ORG:CANON_NET": 0.50, "ORG:OTHER_NET": 2.50, "_raw_logit": 1.80}}'::jsonb);
        INSERT INTO {schema}.network_geo_search VALUES
            ('lk_anchored_practice', 'street', 82, ARRAY[11, 20], 82, ARRAY[82, 82]),
            ('lk_capped', 'street', 44, ARRAY[10, 20], 44, ARRAY[44, 44]);
    """)


@pytest.mark.asyncio
async def test_v8_loo_metadata_and_clone_remap_postgres():
    """Verify V8 LOO honors _anchored, _raw_logit cap ceiling, and clone parent remapping."""
    schema = f"v8_loo_{uuid4().hex[:10]}"
    pg_conn = await asyncpg.connect(_dsn().replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _seed_v8_loo_schema(pg_conn, schema)
        inputs = await loo.resolve_loo_score_inputs(
            pg_conn, CompactAddressRelation(schema, "entity_address_unified"), control_schema=schema
        )
        assert inputs is not None
        credit_table, networks_by_parent, has_inline_logits = inputs
        assert has_inline_logits is True
        assert networks_by_parent["ORG:CANON_NET"] == (10, 11)
        values_sql = ", ".join(f"({nid}, '{pkey}')" for pkey, nids in networks_by_parent.items() for nid in nids)
        update_sql = loo.network_loo_scores_update_sql(
            f"{schema}.network_geo_search",
            f"{schema}.entity_address_unified",
            credit_table,
            f"network_parent_map(network_id, parent_key) AS (VALUES {values_sql})",
            has_inline_logits=has_inline_logits,
        )
        await pg_conn.execute(update_sql)
        geo_by_key = {
            geo_row["location_key"]: geo_row
            for geo_row in await pg_conn.fetch(f"SELECT * FROM {schema}.network_geo_search")
        }
        assert list(geo_by_key["lk_anchored_practice"]["network_scores"]) == [scoring.score_from_logit(0.50), 82]
        assert list(geo_by_key["lk_capped"]["network_scores"]) == [44, scoring.score_from_logit(-0.70)]
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()


def _execute_v8_migration_cycle(sync_conn, schema: str, migration) -> tuple[set[str], set[str]]:
    sync_conn.execute(text(f"CREATE SCHEMA {schema}"))
    sync_conn.execute(
        text(
            f"""
            CREATE TABLE {schema}.address_corroboration_source_stats (
                channel char(1) NOT NULL, parent_key varchar(128) NOT NULL,
                n_npis bigint NOT NULL DEFAULT 0, avg_locs_per_npi real NOT NULL DEFAULT 2.0,
                sensitivity_p real NOT NULL, false_positive_q real NOT NULL,
                llr_pos real NOT NULL, llr_neg real NOT NULL,
                updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (channel, parent_key)
            )
            """
        )
    )
    mig_ctx = MigrationContext.configure(sync_conn)
    with Operations.context(mig_ctx):
        migration.upgrade()
        migration.upgrade()
    col_query = text(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = :schema AND table_name = 'address_corroboration_source_stats'"
    )
    upgraded_columns = {col_row[0] for col_row in sync_conn.execute(col_query, {"schema": schema}).all()}
    with Operations.context(mig_ctx):
        migration.downgrade()
    downgraded_columns = {col_row[0] for col_row in sync_conn.execute(col_query, {"schema": schema}).all()}
    return upgraded_columns, downgraded_columns


@pytest.mark.asyncio
async def test_v8_alembic_migration_upgrade_replay_and_downgrade():
    """Verify V8 Alembic migration upgrade is idempotent and downgrade removes new columns."""
    dsn = _dsn()
    async_dsn = (
        dsn if dsn.startswith("postgresql+asyncpg://") else dsn.replace("postgresql://", "postgresql+asyncpg://", 1)
    )
    schema = f"v8_mig_{uuid4().hex[:10]}"
    spec = importlib.util.spec_from_file_location("_v8_cal_mig", _MIGRATION_PATH)
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    engine = create_async_engine(async_dsn)
    prev_schema = os.environ.get("HLTHPRT_DB_SCHEMA")
    try:
        os.environ["HLTHPRT_DB_SCHEMA"] = schema
        async with engine.begin() as pg_conn:
            upgraded_columns, downgraded_columns = await pg_conn.run_sync(
                lambda sync_conn: _execute_v8_migration_cycle(sync_conn, schema, migration)
            )
        v8_columns = {"scoring_version", "canonical_parent_key", "covered_states", "high_rho_peers"}
        assert v8_columns.issubset(upgraded_columns)
        assert not (v8_columns & downgraded_columns)
    finally:
        if prev_schema is None:
            os.environ.pop("HLTHPRT_DB_SCHEMA", None)
        else:
            os.environ["HLTHPRT_DB_SCHEMA"] = prev_schema
        async with engine.begin() as pg_conn:
            await pg_conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
        await engine.dispose()


def _append_calibration_rows(office_rows: list[tuple], overlay_rows: list[tuple]) -> None:
    for idx in range(180):
        npi = 5000 + idx
        ak_pri, ak_dec = _uuid(10_000 + idx * 2), _uuid(10_001 + idx * 2)
        office_rows.append(
            (f"cal-{npi}-pri", npi, "individual", "100 Main St", "48104", ak_pri, "primary", 5, "MI", 42.28, -83.74)
        )
        office_rows.append(
            (f"cal-{npi}-dec", npi, "individual", "999 Decoy Rd", "48104", ak_dec, "practice", 0, "MI", 42.30, -83.74)
        )
        for src in ("src_reg_mi", "src_reg_mi_clone", "src_rho_l", "src_rho_r"):
            overlay_rows.append((npi, "100 Main St", "48104", src, ak_pri))
        if idx >= 120:
            overlay_rows.append((npi, "999 Decoy Rd", "48104", "src_reg_mi", ak_dec))
            overlay_rows.append((npi, "999 Decoy Rd", "48104", "src_reg_mi_clone", ak_dec))
        if idx < 80:
            overlay_rows.append((npi, "999 Decoy Rd", "48104", "src_rho_l", ak_dec))
        if 30 <= idx < 110:
            overlay_rows.append((npi, "999 Decoy Rd", "48104", "src_rho_r", ak_dec))
        if idx >= 4:
            overlay_rows.append((npi, "100 Main St", "48104", "src_strong_1", ak_pri))
        if idx < 176:
            overlay_rows.append((npi, "100 Main St", "48104", "src_strong_2", ak_pri))
        if idx % 40 != 0:
            overlay_rows.append((npi, "100 Main St", "48104", "src_strong_3", ak_pri))
        if idx < 2:
            overlay_rows.append((npi, "999 Decoy Rd", "48104", "src_strong_1", ak_dec))
        elif idx < 4:
            overlay_rows.append((npi, "999 Decoy Rd", "48104", "src_strong_2", ak_dec))
        elif idx < 6:
            overlay_rows.append((npi, "999 Decoy Rd", "48104", "src_strong_3", ak_dec))
    # Add OH footprint for national strong payers while keeping src_reg_mi strictly MI-regional.
    for idx in range(180, 196):
        npi = 5000 + idx
        ak_pri = _uuid(10_000 + idx * 2)
        office_rows.append(
            (f"cal-{npi}-pri", npi, "individual", "100 Main St", "43215", ak_pri, "primary", 5, "OH", 40.00, -83.00)
        )
        for src in ("src_strong_1", "src_strong_2", "src_strong_3"):
            overlay_rows.append((npi, "100 Main St", "43215", src, ak_pri))


_V8_PARITY_SPOTLIGHT_OFFICES: tuple[tuple, ...] = (
    ("spot-6001-mi", 6001, "individual", "100 Main St", "48104", _uuid(60011), "primary", 1, "MI", 42.28, -83.74),
    ("spot-6001-fl", 6001, "individual", "200 Palm Ave", "33101", _uuid(60012), "practice", 0, "FL", 25.76, -80.19),
    ("spot-6002-best", 6002, "individual", "10 Best Way", "48104", _uuid(60020), "primary", 5, "MI", 42.28, -83.74),
    (
        "spot-6002-sa",
        6002,
        "individual",
        "20 Second St Ste A",
        "48104",
        _uuid(60021),
        "practice",
        0,
        "MI",
        42.29,
        -83.74,
    ),
    (
        "spot-6002-sb",
        6002,
        "individual",
        "20 Second St Ste B",
        "48104",
        _uuid(60022),
        "practice",
        0,
        "MI",
        42.29,
        -83.74,
    ),
    ("spot-6005-pecos", 6005, "individual", "400 Pecos Dr", "48104", _uuid(60051), "practice", 16, "MI", 42.28, -83.74),
    ("spot-6005-both", 6005, "individual", "401 Both Dr", "48104", _uuid(60052), "practice", 20, "MI", 42.28, -83.74),
    ("spot-6005-rho", 6005, "individual", "402 Rho Dr", "48104", _uuid(60053), "practice", 0, "MI", 42.28, -83.74),
    ("spot-6006-pri", 6006, "individual", "500 Old Ln", "43215", _uuid(60061), "primary", 1, "OH", 40.00, -83.00),
    ("spot-6006-doc", 6006, "individual", "501 Campus Dr", "48104", _uuid(60062), "practice", 4, "MI", 42.28, -83.74),
    ("spot-6006-sat", 6006, "individual", "502 Clinic Way", "48104", _uuid(60063), "practice", 0, "MI", 42.36, -83.74),
    ("spot-6006-nogeo", 6006, "individual", "503 Ungeo Ave", "48104", _uuid(60064), "practice", 0, "MI", None, None),
    ("spot-6007-pri", 6007, "individual", "600 Legacy Ln", "43215", _uuid(60071), "primary", 1, "OH", 40.00, -83.00),
    ("spot-6007-doc", 6007, "individual", "601 Campus Dr", "48104", _uuid(60072), "practice", 4, "MI", 42.28, -83.74),
    ("spot-6007-sat", 6007, "individual", "602 Clinic Way", "48104", _uuid(60073), "practice", 0, "MI", 42.36, -83.74),
    ("spot-6008-pri", 6008, "individual", "700 Old Ln", "43215", _uuid(60081), "primary", 1, "OH", 40.00, -83.00),
    ("spot-6008-doc", 6008, "individual", "701 Solo Dr", "48104", _uuid(60082), "practice", 4, "MI", 42.28, -83.74),
)

_V8_PARITY_SPOTLIGHT_OVERLAY: tuple[tuple, ...] = (
    (6001, "100 Main St", "48104", "src_reg_mi", _uuid(60011)),
    (6001, "100 Main St", "48104", "src_reg_mi_clone", _uuid(60011)),
    (6005, "402 Rho Dr", "48104", "src_rho_l", _uuid(60053)),
    (6005, "402 Rho Dr", "48104", "src_rho_r", _uuid(60053)),
    (6006, "501 Campus Dr", "48104", "src_strong_1", _uuid(60062)),
    (6006, "501 Campus Dr", "48104", "src_strong_2", _uuid(60062)),
    (6006, "502 Clinic Way", "48104", "src_strong_1", _uuid(60063)),
    (6006, "502 Clinic Way", "48104", "src_strong_2", _uuid(60063)),
    (6006, "503 Ungeo Ave", "48104", "src_strong_1", _uuid(60064)),
    (6006, "503 Ungeo Ave", "48104", "src_strong_2", _uuid(60064)),
    (6007, "600 Legacy Ln", "43215", "src_strong_1", _uuid(60071)),
    (6007, "601 Campus Dr", "48104", "src_strong_1", _uuid(60072)),
    (6007, "601 Campus Dr", "48104", "src_strong_2", _uuid(60072)),
    (6007, "601 Campus Dr", "48104", "src_strong_3", _uuid(60072)),
    (6007, "602 Clinic Way", "48104", "src_strong_1", _uuid(60073)),
    (6007, "602 Clinic Way", "48104", "src_strong_2", _uuid(60073)),
    (6007, "602 Clinic Way", "48104", "src_strong_3", _uuid(60073)),
    (6008, "701 Solo Dr", "48104", "src_strong_1", _uuid(60082)),
)


def _build_v8_parity_dataset() -> tuple[list[tuple], list[tuple]]:
    """Build synthetic calibration and spotlight rows exercising every V8 feature."""
    office_rows: list[tuple] = []
    overlay_rows: list[tuple] = []
    _append_calibration_rows(office_rows, overlay_rows)
    office_rows.extend(_V8_PARITY_SPOTLIGHT_OFFICES)
    overlay_rows.extend(_V8_PARITY_SPOTLIGHT_OVERLAY)
    for src in ("src_strong_1", "src_strong_2", "src_strong_3"):
        overlay_rows.append((6002, "10 Best Way", "48104", src, _uuid(60020)))
        overlay_rows.append((6002, "20 Second St Ste A", "48104", src, _uuid(60021)))
    for npi, subtype in ((6003, "organization"), (6004, "individual")):
        hq_key = _uuid(npi * 100)
        office_rows.append(
            (f"spot-{npi}-hq", npi, subtype, "10 Best Way", "48104", hq_key, "primary", 5, "MI", 42.28, -83.74)
        )
        overlay_rows.append((npi, "10 Best Way", "48104", "src_strong_1", hq_key))
        for idx in range(1, 12):
            ak, line = _uuid(npi * 100 + idx), f"{100 + idx} Clinic Rd"
            office_rows.append(
                (f"spot-{npi}-c{idx}", npi, subtype, line, "33101", ak, "practice", 0, "FL", 25.76, -80.19)
            )
            overlay_rows.append((npi, line, "33101", "src_strong_1", ak))
    return office_rows, overlay_rows


async def _seed_v8_parity_schema(pg_conn, schema: str) -> None:
    office_rows, overlay_rows = _build_v8_parity_dataset()
    await _setup_v8_sql_schema(pg_conn, schema)
    await pg_conn.execute(f"""
        CREATE TABLE {schema}.offices_sql (LIKE {schema}.offices INCLUDING ALL);
        CREATE TABLE {schema}.provider_directory_source (
            source_id text PRIMARY KEY, org_name text, api_base text,
            canonical_api_base text, corroboration_eligible boolean DEFAULT true
        );
        CREATE TABLE {schema}.provider_directory_address_overlay (
            npi bigint, first_line text, postal_code text, source_id text,
            last_seen_run_id text, premise_key uuid, address_key uuid
        );
        INSERT INTO {schema}.provider_directory_source (source_id, org_name) VALUES
            ('src_reg_mi', 'Reg MI'), ('src_reg_mi_clone', 'Reg MI Clone'),
            ('src_strong_1', 'Strong One'), ('src_strong_2', 'Strong Two'), ('src_strong_3', 'Strong Three'),
            ('src_rho_l', 'Rho Left'), ('src_rho_r', 'Rho Right');
    """)
    insert_offices = """INSERT INTO {tbl} (
        location_key, npi, entity_type, entity_subtype, first_line, zip5, address_key,
        type, address_source_mask, state_code, lat, long, address_precision
    ) VALUES ($1, $2, 'npi', $3, $4, $5, $6, $7, $8, $9, $10, $11, 'street')"""
    await pg_conn.executemany(insert_offices.format(tbl=f"{schema}.offices"), office_rows)
    await pg_conn.executemany(insert_offices.format(tbl=f"{schema}.offices_sql"), office_rows)
    await pg_conn.executemany(
        f"""INSERT INTO {schema}.provider_directory_address_overlay (
            npi, first_line, postal_code, source_id, address_key
        ) VALUES ($1, $2, $3, $4, $5)""",
        overlay_rows,
    )


def _assert_rust_sql_row_parity(rust_by_key: dict, sql_by_key: dict, stat_by_parent: dict) -> None:
    assert set(rust_by_key) == set(sql_by_key)
    for loc_key, r_row in rust_by_key.items():
        s_row = sql_by_key[loc_key]
        assert r_row["building_key"] == s_row["building_key"], loc_key
        assert r_row["distinct_payer_count"] == s_row["distinct_payer_count"], loc_key
        assert r_row["distinct_fhir_payer_count"] == s_row["distinct_fhir_payer_count"], loc_key
        assert r_row["distinct_mrf_only_payer_count"] == s_row["distinct_mrf_only_payer_count"], loc_key
        assert r_row["confidence_score"] == s_row["confidence_score"], loc_key
        assert r_row["global_logit"] == pytest.approx(s_row["global_logit"], abs=2e-3), loc_key
        r_logits = json.loads(r_row["payer_positive_logits"] or "{}")
        s_logits = json.loads(s_row["payer_positive_logits"] or "{}")
        assert set(r_logits) == set(s_logits), (loc_key, r_logits, s_logits)
        for pkey, r_val in r_logits.items():
            assert r_val == pytest.approx(s_logits[pkey], abs=2e-3), (loc_key, pkey)
    assert rust_by_key["spot-6001-mi"]["distinct_payer_count"] == 1
    assert json.loads(rust_by_key["spot-6001-mi"]["payer_positive_logits"])["_anchored"] == 1
    assert rust_by_key["spot-6002-sa"]["confidence_score"] >= 95
    assert rust_by_key["spot-6002-sb"]["confidence_score"] == 44
    assert "_raw_logit" in json.loads(rust_by_key["spot-6002-sb"]["payer_positive_logits"])
    # Individual 6004 gets extreme-fanout damping + soft competition gap relative to org 6003.
    assert rust_by_key["spot-6004-c1"]["global_logit"] < rust_by_key["spot-6003-c1"]["global_logit"]
    org_vote = json.loads(rust_by_key["spot-6003-c1"]["payer_positive_logits"])["ORG:STRONG_ONE"]
    ind_vote = json.loads(rust_by_key["spot-6004-c1"]["payer_positive_logits"])["ORG:STRONG_ONE"]
    assert org_vote > 0.0 and ind_vote > 0.0
    assert "_raw_logit" not in json.loads(rust_by_key["spot-6003-c1"]["payer_positive_logits"])
    assert rust_by_key["spot-6005-both"]["global_logit"] > rust_by_key["spot-6005-pecos"]["global_logit"]
    rho_vote = json.loads(rust_by_key["spot-6005-rho"]["payer_positive_logits"])["ORG:RHO_LEFT"]
    assert 0.0 < rho_vote < stat_by_parent[("f", "ORG:RHO_LEFT")]["llr_pos"]
    assert rust_by_key["spot-6006-sat"]["confidence_score"] >= 45
    assert rust_by_key["spot-6006-pri"]["confidence_score"] < 45
    assert rust_by_key["spot-6006-nogeo"]["global_logit"] > rust_by_key["spot-6006-pri"]["global_logit"]
    assert rust_by_key["spot-6007-sat"]["confidence_score"] >= 45
    assert rust_by_key["spot-6007-pri"]["confidence_score"] < 45
    assert rust_by_key["spot-6008-doc"]["global_logit"] < rust_by_key["spot-6006-doc"]["global_logit"]


@pytest.mark.asyncio
async def test_v8_rust_binary_and_sql_exact_parity_postgres(monkeypatch):
    """Verify compiled Rust scorer and PostgreSQL shard SQL match on every V8 feature."""
    if scoring.resolve_rust_scorer_binary() is None:
        pytest.skip("requires compiled address_corroboration_score binary")
    dsn, schema = _dsn(), f"v8_parity_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    monkeypatch.setattr(rust_runner, "_DEFAULT_SAMPLE_MOD", 1)
    avail_by_name = {"provider_directory_address_overlay": True, "provider_directory_source": True}
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _seed_v8_parity_schema(pg_conn, schema)
        monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", True)
        ctx_by_key: dict = {}
        await native._run_payer_corroboration_phase(
            schema,
            "offices",
            context=ctx_by_key,
            affected_group_table=None,
            available=avail_by_name,
            is_address_canon_available=False,
            run_id=None,
        )
        stats_entries = ctx_by_key["payer_source_stats"]
        stat_by_parent = {(stat["channel"], stat["parent_key"]): stat for stat in stats_entries}
        clone_rows = [stat for stat in stats_entries if stat.get("canonical_parent_key")]
        assert len(clone_rows) == 1 and clone_rows[0]["parent_key"] in {"ORG:REG_MI", "ORG:REG_MI_CLONE"}
        assert stat_by_parent[("f", clone_rows[0]["canonical_parent_key"])]["covered_states"] == ["MI"]
        fam_left = (stat_by_parent[("f", "ORG:RHO_LEFT")].get("high_rho_peers") or {}).get("_family")
        fam_right = (stat_by_parent[("f", "ORG:RHO_RIGHT")].get("high_rho_peers") or {}).get("_family")
        assert fam_left and fam_left == fam_right
        async with writer.transaction():
            await rust_runner.publish_source_stats(writer, schema, stats_entries)
        monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", False)
        await native._run_payer_corroboration_phase(
            schema,
            "offices_sql",
            context={},
            affected_group_table=None,
            available=avail_by_name,
            is_address_canon_available=False,
            run_id=None,
        )
        spot_sql = f"SELECT * FROM {schema}.{{tbl}} WHERE location_key LIKE 'spot-%'"
        rust_by_key = {office["location_key"]: office for office in await pg_conn.fetch(spot_sql.format(tbl="offices"))}
        sql_by_key = {
            office["location_key"]: office for office in await pg_conn.fetch(spot_sql.format(tbl="offices_sql"))
        }
        _assert_rust_sql_row_parity(rust_by_key, sql_by_key, stat_by_parent)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


_OVERLAY_RUN_FILTER_DDL = """
    CREATE SCHEMA {schema};
    CREATE TABLE {schema}.provider_directory_source (
        source_id text PRIMARY KEY, endpoint_id text, org_name text,
        api_base text, canonical_api_base text, corroboration_eligible boolean DEFAULT true
    );
    CREATE TABLE {schema}.provider_directory_endpoint_dataset (
        endpoint_id text, import_run_id text, acquisition_root_run_id text,
        is_current boolean, published_at timestamp
    );
    CREATE TABLE {schema}.provider_directory_address_overlay (
        npi bigint, first_line text, postal_code text, source_id text,
        last_seen_run_id text, premise_key uuid, address_key uuid, published_at timestamp
    );
    INSERT INTO {schema}.provider_directory_source VALUES
        ('legacy_src', 'ep_a', 'Legacy Org', 'https://legacy.example', NULL, true),
        ('repub_src', 'ep_b', 'Repub Org', 'https://repub.example', NULL, true),
        ('sib_fresh', 'ep_c', 'Shared Org', 'https://shared.example', NULL, true),
        ('sib_stale', 'ep_c', 'Shared Org Old', 'https://shared.example', NULL, true);
    INSERT INTO {schema}.provider_directory_endpoint_dataset VALUES
        ('ep_a', 'run_new', NULL, true, '2025-02-01 00:00:00'),
        ('ep_b', 'run_stale_ds', 'run_stale_root', true, '2025-01-01 00:00:00'),
        ('ep_c', 'run_terminal_c', 'run_root_c', true, '2025-02-01 00:00:00');
    INSERT INTO {schema}.provider_directory_address_overlay VALUES
        (100, '10 Current St', '48104', 'legacy_src', 'run_new', NULL, NULL, '2025-02-01 00:00:00'),
        (100, '20 Superseded St', '48104', 'legacy_src', 'run_old', NULL, NULL, '2025-01-15 00:00:00'),
        (100, '30 Newer St', '48104', 'legacy_src', 'run_newer', NULL, NULL, '2025-03-01 00:00:00'),
        (100, '40 Unmatched Older St', '48104', 'repub_src', 'run_fresh_ov', NULL, NULL, '2024-12-01 00:00:00'),
        (100, '50 Unmatched Null St', '48104', 'repub_src', 'run_fresh_ov', NULL, NULL, NULL),
        (100, '60 Sibling Current St', '48104', 'sib_fresh', 'run_root_c', NULL, NULL, '2025-02-01 02:00:00'),
        (100, '70 Sibling Stale St', '48104', 'sib_stale', 'run_aug_c', NULL, NULL, '2025-01-01 00:00:00');
"""


@pytest.mark.asyncio
async def test_fhir_superseded_run_filter_preserves_unmatched_overlay_sources_postgres():
    """Verify sibling-endpoint superseded runs drop while unmatched overlay sources stay intact."""
    dsn, schema = _dsn(), f"v8_overlay_run_{uuid4().hex[:10]}"
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await pg_conn.execute(_OVERLAY_RUN_FILTER_DDL.format(schema=schema))
        await _install_v9_canon_functions(pg_conn, schema)
        export_sql = scoring.copy_fhir_overlay_export_sql(
            schema,
            has_dataset_table=True,
            has_overlay_published_at=True,
            has_dataset_acquisition_root=True,
        )
        exported_lines = {overlay_row["first_line"] for overlay_row in await pg_conn.fetch(export_sql)}
        assert exported_lines == {
            "10 Current St",
            "30 Newer St",
            "40 Unmatched Older St",
            "50 Unmatched Null St",
            "60 Sibling Current St",
        }

        await pg_conn.execute(scoring.prepare_payer_corroboration_table_sql(schema, "pairs", unlogged=False))
        fhir_cfg = scoring.FhirCorroborationSqlConfig(
            shards=4,
            has_source_table=True,
            has_dataset_table=True,
            has_eligible_column=True,
            has_overlay_premise_key=True,
            has_overlay_published_at=True,
            has_dataset_acquisition_root=True,
        )
        await pg_conn.execute(scoring.load_fhir_payer_corroboration_sql(schema, "pairs", config=fhir_cfg))
        loaded_keys = {
            pair_row["building_key"] for pair_row in await pg_conn.fetch(f"SELECT building_key FROM {schema}.pairs")
        }
        assert loaded_keys == {
            "10|CURRENT|48104",
            "30|NEWER|48104",
            "40|UNMATCHED|48104",
            "50|UNMATCHED|48104",
            "60|SIBLING|48104",
        }
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
