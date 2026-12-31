# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and safety tests for pinned Rust partial payer corroboration."""

from __future__ import annotations

import importlib
import json
import os
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_phase as corr_phase
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import address_corroboration_v11 as v11
from process import entity_address_candidate_preparation as candidate_preparation
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_v10_postgres import _install_v9_canon_functions

_PINNED_AS_OF = date(2026, 10, 1)


def _is_ci_required() -> bool:
    return os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V11_POSTGRES_REQUIRED") == "1"


def _dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    if not dsn:
        if _is_ci_required():
            pytest.fail("V11 PostgreSQL CI job requires a PostgreSQL test DSN")
        pytest.skip("requires NETWORK_REGISTRY_TEST_DSN or HLTHPRT_PROVIDER_DIRECTORY_PROJECTION_POSTGRES_DSN")
    return dsn


def _require_rust_binary() -> Path:
    binary = scoring.resolve_rust_scorer_binary()
    if binary is None:
        if _is_ci_required():
            pytest.fail("V11 PostgreSQL CI job requires compiled address_corroboration_score binary")
        pytest.skip("requires compiled address_corroboration_score binary")
    return binary


def _uuid(num: int) -> UUID:
    return UUID(int=num)


_STAGE_SEED_TUPLES: tuple[tuple, ...] = (
    (
        "n1001-ca",
        1001,
        "npi",
        "individual",
        "100 Main St",
        None,
        "94105",
        _uuid(10011),
        "primary",
        1,
        date(2025, 1, 1),
        "CA",
        37.79,
        -122.40,
        "street",
    ),
    (
        "n1001-tx",
        1001,
        "npi",
        "individual",
        "200 Oak Ave",
        None,
        "78701",
        _uuid(10012),
        "practice",
        0,
        None,
        "TX",
        30.26,
        -97.74,
        "street",
    ),
    (
        "n1001-mail",
        1001,
        "npi",
        "individual",
        "PO Box 99",
        None,
        "94105",
        _uuid(10013),
        "mail",
        0,
        None,
        "CA",
        None,
        None,
        "street",
    ),
    (
        "n1001-pmb",
        1001,
        "npi",
        "individual",
        "300 Pine St",
        "PMB 42",
        "94105",
        _uuid(10014),
        "practice",
        0,
        None,
        "CA",
        None,
        None,
        "street",
    ),
    (
        "n1001-cz",
        1001,
        "npi",
        "individual",
        "400 City Way",
        None,
        "94105",
        _uuid(10015),
        "practice",
        0,
        None,
        "CA",
        None,
        None,
        "city_zip",
    ),
    (
        "n1001-unk",
        1001,
        "npi",
        "individual",
        "500 Unk Way",
        None,
        "94105",
        _uuid(10016),
        "practice",
        0,
        None,
        "CA",
        None,
        None,
        "unknown",
    ),
    (
        "n1002-mrf",
        1002,
        "npi",
        "individual",
        "10 Market St",
        None,
        "94105",
        _uuid(10021),
        "practice",
        0,
        None,
        "CA",
        37.79,
        -122.40,
        "street",
    ),
    (
        "n1003-bnd",
        1003,
        "npi",
        "individual",
        "30 Float Way",
        None,
        "94105",
        _uuid(10031),
        "practice",
        0,
        None,
        "CA",
        37.79,
        -122.40,
        "street",
    ),
    (
        "n1003-other",
        1003,
        "npi",
        "individual",
        "31 Other Way",
        None,
        "94105",
        _uuid(10032),
        "practice",
        0,
        None,
        "CA",
        37.79,
        -122.40,
        "street",
    ),
    (
        "n1004-doc",
        1004,
        "npi",
        "individual",
        "40 Base Group Way",
        None,
        "94105",
        _uuid(10041),
        "practice",
        20,
        None,
        "CA",
        None,
        None,
        "street",
    ),
    (
        "n1004-other",
        1004,
        "npi",
        "individual",
        "41 Base Other Way",
        None,
        "94105",
        _uuid(10042),
        "practice",
        0,
        None,
        "CA",
        None,
        None,
        "street",
    ),
    (
        "sentinel-npi",
        9999,
        "npi",
        "individual",
        "999 Keep St",
        None,
        "94105",
        _uuid(99991),
        "practice",
        0,
        None,
        "CA",
        37.79,
        -122.40,
        "street",
    ),
    (
        "sentinel-org",
        None,
        "org",
        "organization",
        "888 Org St",
        None,
        "94105",
        _uuid(99992),
        "practice",
        0,
        None,
        "CA",
        37.79,
        -122.40,
        "street",
    ),
)

_OVERLAY_SEED_TUPLES: tuple[tuple, ...] = (
    (1001, "100 Main St", None, "94105", "s_clone_f", _uuid(10011)),
    (1001, "100 Main St", None, "94105", "s_xchan_peer", _uuid(10011)),
    (1001, "100 Main St", None, "94105", "s_reg99", _uuid(10011)),
    (1001, "100 Main St", None, "94105", "s_reg100", _uuid(10011)),
    (1001, "100 Main St", None, "94105", "s_zero", _uuid(10011)),
    (1001, "100 Main St", None, "94105", "s_unseen", _uuid(10011)),
    (1001, "100 Main St", None, "94105", "esc\\good", _uuid(10011)),
    (1001, "100 Main St", None, "94105", "esc\\bad", _uuid(10011)),
    (1001, "200 Oak Ave", None, "78701", "s_unseen", _uuid(10012)),
    (1003, "30 Float Way", None, "94105", "s_g0", _uuid(10031)),
    (1003, "30 Float Way", None, "94105", "s_g1", _uuid(10031)),
    (1003, "30 Float Way", None, "94105", "s_g2", _uuid(10031)),
    (1003, "31 Other Way", None, "94105", "s_g3", _uuid(10032)),
    (1003, "31 Other Way", None, "94105", "s_g4", _uuid(10032)),
    (1003, "31 Other Way", None, "94105", "s_g5", _uuid(10032)),
    (1004, "40 Base Group Way", None, "94105", "s_d0", _uuid(10041)),
    (1004, "40 Base Group Way", None, "94105", "s_d1", _uuid(10041)),
    *((1004, "41 Base Other Way", None, "94105", f"s_d{idx}", _uuid(10042)) for idx in range(2, 11)),
    (9999, "999 Keep St", None, "94105", "s_root_f", _uuid(99991)),
)

_MRF_SEED_TUPLES: tuple[tuple, ...] = (
    (1001, "100 Main St", None, "94105", "m1", "XCHAN", None, _uuid(10011)),
    (1001, "100 Main St", None, "94105", "m_rc", "M CLONE", None, _uuid(10011)),
    (1001, "100 Main St", None, "94105", "m_rs", "M REG100", None, _uuid(10011)),
    (1002, "10 Market St", None, "94105", "123", "   ", None, _uuid(10021)),
    (1002, "10 Market St", None, "94105", "777", "\t", None, _uuid(10021)),
    (1002, "10 Market St", None, "94105", "778", "\u00a0", None, _uuid(10021)),
    (1002, "10 Market St", None, "94105", " 456 ", "   ", None, _uuid(10021)),
    (1002, "10 Market St", None, "94105", "m2", "CLONE F", None, _uuid(10021)),
)


_PARTIAL_PARITY_DDL = """
    CREATE SCHEMA {schema};
    CREATE TABLE {schema}.npi (
        npi bigint PRIMARY KEY, last_update_date date, certification_date date
    );
    CREATE TABLE {schema}.offices_sql (
        location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, entity_type text, entity_subtype text,
        first_line text, second_line text, zip5 text, postal_code text, premise_key uuid, address_key uuid,
        type text, address_source_mask int, date_added date, state_name text, state_code text,
        lat float8, long float8, address_precision text, building_key text,
        distinct_payer_count int, distinct_fhir_payer_count int, distinct_mrf_only_payer_count int,
        fhir_payer_credit numeric(6,2), mrf_only_payer_credit numeric(6,2), is_hospital_facility boolean,
        min_payer_npi_location_count int, global_logit real, confidence_score smallint,
        confidence_tier smallint, payer_positive_logits jsonb
    );
    CREATE TABLE {schema}.offices_rust (LIKE {schema}.offices_sql INCLUDING ALL);
    CREATE TABLE {schema}.affected_npis (entity_npi bigint);
    CREATE TABLE {schema}.address_corroboration_source_stats (
        channel char(1) NOT NULL, parent_key varchar(128) NOT NULL, n_npis bigint NOT NULL DEFAULT 0,
        avg_locs_per_npi real NOT NULL DEFAULT 2.0, sensitivity_p real, false_positive_q real,
        llr_pos real, llr_neg real, updated_at timestamptz NOT NULL DEFAULT now(),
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
    CREATE TABLE {schema}.provider_directory_source (
        source_id text PRIMARY KEY, org_name text, api_base text,
        canonical_api_base text, corroboration_eligible boolean DEFAULT true
    );
    CREATE TABLE {schema}.provider_directory_address_overlay (
        npi bigint, first_line text, second_line text, postal_code text, source_id text,
        last_seen_run_id text, premise_key uuid, address_key uuid
    );
    CREATE TABLE {schema}.mrf_address_evidence (
        npi bigint, first_line text, second_line text, postal_code text, issuer_id text, issuer_name text,
        source_url text, type text DEFAULT 'practice', address_key uuid, year int DEFAULT 2026
    );
    CREATE TABLE {schema}.provider_enrollment_hospital (
        address_line_1 text, address_line_2 text, zip_code text
    );
    CREATE TABLE {schema}.registry_issuer_company_assertion (
        hios_issuer_id text, company_id text, resolution_status text, valid_to date
    );
    CREATE TABLE {schema}.company_registry (
        company_id text, display_name text
    );
    CREATE TABLE {schema}.registry_company_group_assertion (
        company_id text, group_id text, resolution_status text, valid_from date, valid_to date
    );
    CREATE TABLE {schema}.company_group_registry (
        group_id text, display_name text, group_kind text, archived boolean
    );
"""


async def _create_partial_parity_schema(pg_conn: asyncpg.Connection, schema: str) -> None:
    """Create schema tables for hand-crafted SQL-vs-Rust partial corroboration parity."""
    await pg_conn.execute(_PARTIAL_PARITY_DDL.format(schema=schema))
    await _install_v9_canon_functions(pg_conn, schema)


_PARTIAL_STATS_VER = scoring.SCORING_VERSION
_PARTIAL_STATS_SEED_TUPLES: tuple[tuple, ...] = (
    ("f", "ORG:ROOT_F", 500, 0.85, 0.15, 1.75, -0.60, _PARTIAL_STATS_VER, None, ["CA"], '{"_family":"ORG:FAM_ROOT"}'),
    (
        "f",
        "ORG:CLONE_F",
        0,
        0.85,
        0.15,
        1.75,
        -0.60,
        _PARTIAL_STATS_VER,
        "ORG:ROOT_F",
        ["CA"],
        '{"_family":"ORG:FAM_ROOT"}',
    ),
    ("m", "ORG:M_ROOT", 450, 0.82, 0.18, 1.50, -0.55, _PARTIAL_STATS_VER, None, ["CA"], '{"_family":"ORG:FAM_M"}'),
    (
        "m",
        "ORG:M_CLONE",
        0,
        0.82,
        0.18,
        1.50,
        -0.55,
        _PARTIAL_STATS_VER,
        "ORG:M_ROOT",
        ["CA"],
        '{"_family":"ORG:FAM_M"}',
    ),
    ("m", "ORG:M_REG100", 100, 0.80, 0.20, 1.15, -0.65, _PARTIAL_STATS_VER, None, ["CA"], '{"_family":"ORG:M_REG100"}'),
    ("f", "ORG:XCHAN", 400, 0.80, 0.20, 1.40, -0.50, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:FAM_X"}'),
    ("f", "ORG:XCHAN_PEER", 400, 0.80, 0.20, 1.40, -0.50, _PARTIAL_STATS_VER, None, [], '{"_family":"ORG:FAM_X"}'),
    ("f", "ORG:REG99", 99, 0.80, 0.20, 1.25, -0.75, _PARTIAL_STATS_VER, None, ["CA"], '{"_family":"ORG:REG99"}'),
    ("f", "ORG:REG100", 100, 0.80, 0.20, 1.25, -0.75, _PARTIAL_STATS_VER, None, ["CA"], '{"_family":"ORG:REG100"}'),
    ("f", "ORG:ZERO", 200, 0.50, 0.50, 0.0, 0.0, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:ZERO"}'),
    (
        "f",
        "ORG:ABSENT_ROOT",
        250,
        0.85,
        0.15,
        1.90,
        -0.40,
        _PARTIAL_STATS_VER,
        None,
        ["NV"],
        '{"_family":"ORG:ABSENT_FAM"}',
    ),
    ("f", "ORG:G0", 300, None, None, 0.25, -0.046875, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:G0"}'),
    ("f", "ORG:G1", 300, None, None, 0.25, -0.046875, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:G1"}'),
    ("f", "ORG:G2", 300, None, None, 1.390625, -0.046875, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:G2"}'),
    ("f", "ORG:G3", 300, None, None, 0.25, -0.046875, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:G3"}'),
    ("f", "ORG:G4", 300, None, None, 0.25, -0.046875, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:G4"}'),
    ("f", "ORG:G5", 300, None, None, 0.25, -0.046875, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:G5"}'),
    ("f", "ORG:D0", 300, None, None, 0.015625, -0.1875, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:D0"}'),
    ("f", "ORG:D1", 300, None, None, 0.28125, -0.1875, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:D1"}'),
    *(
        (
            "f",
            f"ORG:D{idx}",
            300,
            None,
            None,
            0.25,
            -0.1875,
            _PARTIAL_STATS_VER,
            None,
            None,
            f'{{"_family":"ORG:D{idx}"}}',
        )
        for idx in range(2, 10)
    ),
    ("f", "ORG:D10", 300, None, None, 0.25, -0.171875, _PARTIAL_STATS_VER, None, None, '{"_family":"ORG:D10"}'),
)

_PARTIAL_FHIR_SOURCE_TUPLES: tuple[tuple, ...] = (
    ("s_clone_f", "CLONE F", None, True),
    ("s_root_f", "ROOT F", None, True),
    ("s_xchan_peer", "XCHAN PEER", None, True),
    ("s_reg99", "REG99", None, True),
    ("s_reg100", "REG100", None, True),
    ("s_zero", "ZERO", None, True),
    ("s_unseen", "UNSEEN PLAN", None, True),
    ("esc\\good", "ESC GOOD", None, True),
    ("esc\\bad", "ESC BAD", None, False),
    *((f"s_g{i}", f"G{i}", None, True) for i in range(6)),
    *((f"s_d{i}", f"D{i}", None, True) for i in range(11)),
)


async def _seed_partial_stats_and_sources(pg_conn: asyncpg.Connection, schema: str) -> None:
    """Seed calibration rows, FHIR source metadata, issuer registry, and hospital fixtures."""
    await pg_conn.executemany(
        f"INSERT INTO {schema}.address_corroboration_source_stats "
        "(channel, parent_key, n_npis, sensitivity_p, false_positive_q, llr_pos, llr_neg, "
        "scoring_version, canonical_parent_key, covered_states, high_rho_peers) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb)",
        _PARTIAL_STATS_SEED_TUPLES,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_source (source_id, org_name, api_base, corroboration_eligible) "
        "VALUES ($1,$2,$3,$4)",
        _PARTIAL_FHIR_SOURCE_TUPLES,
    )
    await pg_conn.execute(
        f"INSERT INTO {schema}.company_registry VALUES ('c_pad', 'Reg Co');"
        f"INSERT INTO {schema}.company_group_registry VALUES ('g_tab', E'\\t', 'corporate_parent', false);"
        f"INSERT INTO {schema}.registry_issuer_company_assertion VALUES (' 456 ', 'c_pad', 'resolved', NULL);"
        f"INSERT INTO {schema}.registry_company_group_assertion VALUES ('c_pad', 'g_tab', 'resolved', '2025-01-01', NULL);"
    )
    await pg_conn.execute(f"INSERT INTO {schema}.provider_enrollment_hospital VALUES ('100 Main St', NULL, '94105')")


async def _seed_partial_stage_and_evidence(pg_conn: asyncpg.Connection, schema: str) -> None:
    """Seed stage rows, FHIR overlay, MRF evidence, and affected NPIs."""
    insert_stage = """INSERT INTO {tbl} (
        location_key, npi, entity_type, entity_subtype, first_line, second_line, zip5, address_key,
        type, address_source_mask, date_added, state_code, lat, long, address_precision,
        confidence_score, global_logit
    ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,77,1.25)"""
    for tbl in ("offices_sql", "offices_rust"):
        await pg_conn.executemany(insert_stage.format(tbl=f"{schema}.{tbl}"), _STAGE_SEED_TUPLES)
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_address_overlay "
        "(npi, first_line, second_line, postal_code, source_id, address_key) VALUES ($1,$2,$3,$4,$5,$6)",
        _OVERLAY_SEED_TUPLES,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.mrf_address_evidence "
        "(npi, first_line, second_line, postal_code, issuer_id, issuer_name, source_url, address_key) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
        _MRF_SEED_TUPLES,
    )
    await pg_conn.executemany(f"INSERT INTO {schema}.affected_npis VALUES ($1)", [(1001,), (1002,), (1003,), (1004,)])


async def _assert_bit_identical_tables(pg_conn: asyncpg.Connection, schema: str) -> None:
    """Assert SQL and Rust partial tables match bit-for-bit including ``float4send(global_logit)``."""
    diff_count = await pg_conn.fetchval(
        f"""
        SELECT COUNT(*) FROM (
            (SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_sql
             EXCEPT ALL
             SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_rust)
            UNION ALL
            (SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_rust
             EXCEPT ALL
             SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_sql)
        ) diff_rows
        """
    )
    assert diff_count == 0


async def _assert_partial_parity_contracts(pg_conn: asyncpg.Connection, schema: str) -> None:
    """Assert exact bit-for-bit SQL-vs-Rust partial equality and sentinel preservation."""
    await _assert_bit_identical_tables(pg_conn, schema)
    by_loc = {rec["location_key"]: rec for rec in await pg_conn.fetch(f"SELECT * FROM {schema}.offices_rust")}
    assert by_loc["sentinel-npi"]["confidence_score"] == 77
    assert by_loc["sentinel-npi"]["global_logit"] == pytest.approx(1.25)
    assert by_loc["sentinel-org"]["confidence_score"] == 77
    assert by_loc["n1001-ca"]["is_hospital_facility"] is True
    assert by_loc["n1001-mail"]["confidence_score"] == 0
    assert by_loc["n1001-pmb"]["confidence_score"] == 0
    assert by_loc["n1001-cz"]["confidence_score"] <= 10
    assert by_loc["n1001-unk"]["confidence_score"] == 0
    mrf_logits = json.loads(by_loc["n1002-mrf"]["payer_positive_logits"])
    assert "ORG:123" in mrf_logits
    assert "ORG:UNKNOWN" in mrf_logits and "ORG:777" not in mrf_logits and "ORG:778" not in mrf_logits
    assert "ORG:REG_CO" in mrf_logits and "GROUP:REG_CO" not in mrf_logits
    assert "ORG:CLONE_F" in mrf_logits
    ca_logits = json.loads(by_loc["n1001-ca"]["payer_positive_logits"])
    assert "ORG:M_ROOT" in ca_logits and "ORG:M_CLONE" not in ca_logits
    assert "ORG:ESC_GOOD" in ca_logits and "ORG:ESC_BAD" not in ca_logits
    assert by_loc["n1004-doc"]["confidence_score"] == 49
    py_doc = v11.score_npi_v11_py(
        [
            v11.PyV11BuildingInput(
                has_cms_doctors=True,
                has_pecos_ffs=True,
                eff_has_nppes_primary=False,
                has_recent_nppes_primary=False,
                has_street_row=True,
                state="CA",
                distance_to_anchor_miles=None,
                is_distance_anchor=False,
                moved_out_of_state=False,
                present_payer_indices=(0, 1),
            )
        ],
        [
            v11.PyV11ActivePayer("f", "ORG:D0", "ORG:D0", 1, 0.70, 0.22, 0.015625, -0.1875, 300),
            v11.PyV11ActivePayer("f", "ORG:D1", "ORG:D1", 1, 0.70, 0.22, 0.28125, -0.1875, 300),
            *(
                v11.PyV11ActivePayer("f", f"ORG:D{idx}", f"ORG:D{idx}", 1, 0.70, 0.22, 0.25, -0.1875, 300)
                for idx in range(2, 10)
            ),
            v11.PyV11ActivePayer("f", "ORG:D10", "ORG:D10", 1, 0.70, 0.22, 0.25, -0.171875, 300),
        ],
        n_doc_bldgs=1,
        n_pecos_bldgs=1,
        eff_has_pri_any=False,
        is_organization=False,
    )
    assert scoring.score_from_logit(py_doc[0].pre_suite_logit) == 49


async def _run_sql_and_rust_partial_pair(
    monkeypatch,
    native,
    schema: str,
    avail_by_table: dict[str, bool],
) -> dict:
    """Execute SQL partial on ``offices_sql`` and pinned Rust partial on ``offices_rust``."""
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", False)
    await native._run_payer_corroboration_phase(
        schema,
        "offices_sql",
        context={},
        affected_group_table="affected_npis",
        available=avail_by_table,
        is_address_canon_available=False,
        run_id=None,
    )
    monkeypatch.setattr(scoring, "DEFAULT_PAYER_CORROBORATION_RUST_ENABLED", True)
    rust_ctx_by_key: dict = {}
    await native._run_payer_corroboration_phase(
        schema,
        "offices_rust",
        context=rust_ctx_by_key,
        affected_group_table="affected_npis",
        available=avail_by_table,
        is_address_canon_available=False,
        run_id=None,
    )
    return rust_ctx_by_key


@pytest.mark.asyncio
async def test_pinned_rust_partial_exact_parity_with_sql_and_sentinels(monkeypatch):
    """Compare SQL partial vs pinned Rust partial across clones, families, silence, trimming, mail, and sentinels."""
    _require_rust_binary()
    dsn, schema = _dsn(), f"part_rust_par_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    monkeypatch.setattr(parallel_io, "_DEFAULT_EXPORT_MIN_PAGES", 1)
    monkeypatch.setattr(parallel_io, "_DEFAULT_MAX_EXPORT_WORKERS", 4)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    avail_by_table = {
        "provider_directory_address_overlay": True,
        "provider_directory_source": True,
        "provider_enrollment_hospital": True,
        "registry_issuer_company_assertion": True,
        "company_registry": True,
        "registry_company_group_assertion": True,
        "company_group_registry": True,
    }
    try:
        await _create_partial_parity_schema(pg_conn, schema)
        await _seed_partial_stats_and_sources(pg_conn, schema)
        await _seed_partial_stage_and_evidence(pg_conn, schema)
        stats_before = await pg_conn.fetch(
            f"SELECT * FROM {schema}.address_corroboration_source_stats ORDER BY channel, parent_key"
        )
        rust_ctx_by_key = await _run_sql_and_rust_partial_pair(monkeypatch, native, schema, avail_by_table)
        assert rust_ctx_by_key["phase_timings"]["entity-address-unified rust v5 payer corroboration"]["rows"] == 11
        assert "payer_source_stats" not in rust_ctx_by_key and "payer_source_stats_fitted" not in rust_ctx_by_key
        stats_after = await pg_conn.fetch(
            f"SELECT * FROM {schema}.address_corroboration_source_stats ORDER BY channel, parent_key"
        )
        assert stats_after == stats_before
        await _assert_partial_parity_contracts(pg_conn, schema)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


async def _seed_single_row_empty_stats_case(pg_conn: asyncpg.Connection, schema: str, *, drop_stats: bool) -> None:
    """Seed one NPI with empty or dropped calibration table."""
    await _create_partial_parity_schema(pg_conn, schema)
    if drop_stats:
        await pg_conn.execute(f"DROP TABLE {schema}.address_corroboration_source_stats")
    await pg_conn.execute(
        f"INSERT INTO {schema}.provider_directory_source (source_id, org_name) VALUES ('s1', 'Plan One')"
    )
    for tbl in ("offices_sql", "offices_rust"):
        await pg_conn.execute(
            f"INSERT INTO {schema}.{tbl} (location_key, npi, entity_type, entity_subtype, first_line, zip5, "
            f"address_key, type, address_source_mask, state_code, address_precision) "
            f"VALUES ('e1', 42, 'npi', 'individual', '10 Oak St', '94105', '{_uuid(421)}', 'practice', 0, 'CA', 'street')"
        )
    await pg_conn.execute(
        f"INSERT INTO {schema}.provider_directory_address_overlay (npi, first_line, postal_code, source_id, address_key) "
        f"VALUES (42, '10 Oak St', '94105', 's1', '{_uuid(421)}')"
    )
    await pg_conn.execute(f"INSERT INTO {schema}.affected_npis VALUES (42)")


@pytest.mark.asyncio
@pytest.mark.parametrize("drop_stats_table", [False, True])
async def test_pinned_rust_partial_empty_or_absent_stats_matches_sql_defaults(monkeypatch, drop_stats_table):
    """Empty or absent source_stats table runs Rust in pinned mode using defaults without fitting."""
    _require_rust_binary()
    dsn, schema = _dsn(), f"part_empty_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    avail_by_table = {"provider_directory_address_overlay": True, "provider_directory_source": True}
    try:
        await _seed_single_row_empty_stats_case(pg_conn, schema, drop_stats=drop_stats_table)
        rust_ctx_by_key = await _run_sql_and_rust_partial_pair(monkeypatch, native, schema, avail_by_table)
        assert rust_ctx_by_key["phase_timings"]["entity-address-unified rust v5 payer corroboration"]["rows"] == 1
        assert "payer_source_stats" not in rust_ctx_by_key
        await _assert_bit_identical_tables(pg_conn, schema)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


@pytest.mark.asyncio
async def test_partial_guards_reject_missing_snapshot_and_overwrite():
    """Fail closed on missing partial snapshot, partial calibration overwrite, and verify affected lock inclusion."""
    cfg = rust_runner.RustCorroborationConfig(
        has_overlay=False,
        has_source=False,
        has_dataset=False,
        has_eligible_column=False,
        has_overlay_premise=False,
        has_mrf_evidence=False,
        has_mrf_year=False,
        has_registry=False,
        has_hospital=False,
        alias_query="SELECT 1",
        overlay_table="overlay",
        affected_group_table="affected_npis",
        source_stats_snapshot_json=None,
    )
    with pytest.raises(RuntimeError, match="explicit pinned source_stats_snapshot_json"):
        await rust_runner.run_rust_payer_corroboration(Path("scorer"), "mrf", "stage", cfg)
    with pytest.raises(RuntimeError, match="never publish or overwrite"):
        await rust_runner.publish_context_source_stats(
            None,
            "mrf",
            {"refresh_mode": "provider-directory-partial", "payer_source_stats": [], "payer_source_stats_fitted": True},
        )
    assert '"mrf"."affected_npis"' in parallel_io._export_lock_relations("mrf", "stage_tbl", cfg)


@pytest.mark.asyncio
async def test_temp_score_apply_rolls_back_on_duplicate_or_orphan_keys(tmp_path: Path):
    """Temp score apply rejects duplicate location_keys and orphan keys absent from stage without mutating stage."""
    dsn, schema = _dsn(), f"part_guard_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _create_partial_parity_schema(pg_conn, schema)
        await pg_conn.execute(
            f"INSERT INTO {schema}.offices_rust (location_key, npi, entity_type, confidence_score) VALUES "
            "('k1', 1, 'npi', 50), ('k_unaff', 2, 'npi', 55), ('k_org', NULL, 'org', 65);"
            f"INSERT INTO {schema}.affected_npis VALUES (1);"
        )
        dup_file = tmp_path / "dup.tsv"
        dup_line = "k1\tb1\t1\t1\t0\t1.00\t0.00\tf\t1\t0.5\t60\t2\t{}\n"
        dup_file.write_text(dup_line + dup_line, encoding="utf-8")
        with pytest.raises(asyncpg.UniqueViolationError):
            await parallel_io.apply_scores_to_stage_fast(
                writer,
                schema,
                "offices_rust",
                (dup_file,),
                expected_rows=2,
                is_fresh_stage=False,
                affected_group_table="affected_npis",
            )
        for bad_key in ("k_missing", "k_unaff", "k_org"):
            bad_file = tmp_path / f"{bad_key}.tsv"
            bad_file.write_text(f"{bad_key}\tb1\t1\t1\t0\t1.00\t0.00\tf\t1\t0.5\t60\t2\t{{}}\n", encoding="utf-8")
            with pytest.raises(RuntimeError, match="orphan or out-of-scope"):
                await parallel_io.apply_scores_to_stage_fast(
                    writer,
                    schema,
                    "offices_rust",
                    (bad_file,),
                    expected_rows=1,
                    is_fresh_stage=False,
                    affected_group_table="affected_npis",
                )
        scores_by_key = {
            score_rec["location_key"]: score_rec["confidence_score"]
            for score_rec in await pg_conn.fetch(f"SELECT location_key, confidence_score FROM {schema}.offices_rust")
        }
        assert scores_by_key == {"k1": 50, "k_unaff": 55, "k_org": 65}
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


def _iter_plan_nodes(node: dict) -> list[dict]:
    nodes = [node]
    for child in node.get("Plans") or ():
        nodes.extend(_iter_plan_nodes(child))
    return nodes


class _ValidationObservingConn:
    """Wrap an asyncpg connection to observe live GUCs and EXPLAIN inside score-key validation."""

    def __init__(self, inner_conn: Any) -> None:
        self._inner_conn = inner_conn
        self.observations: list[dict[str, Any]] = []

    def __getattr__(self, attr_name: str) -> Any:
        return getattr(self._inner_conn, attr_name)

    async def fetchval(self, query: str, *args: Any) -> Any:
        if query.startswith("SELECT EXISTS ("):
            live_mergejoin = str(await self._inner_conn.fetchval("SHOW enable_mergejoin"))
            live_nestloop = str(await self._inner_conn.fetchval("SHOW enable_nestloop"))
            plan_json = await self._inner_conn.fetchval(f"EXPLAIN (FORMAT JSON) {query}")
            self.observations.append(
                {
                    "enable_mergejoin": live_mergejoin,
                    "enable_nestloop": live_nestloop,
                    "plan_nodes": _iter_plan_nodes(json.loads(plan_json)[0]["Plan"]),
                }
            )
        return await self._inner_conn.fetchval(query, *args)


@pytest.mark.asyncio
async def test_temp_score_validation_scope_edge_cases(tmp_path: Path):
    """Scoped validation handles inferred/NULL/org/empty scope edge cases and empty identifiers."""
    dsn, schema = _dsn(), f"part_scope_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _create_partial_parity_schema(pg_conn, schema)
        await pg_conn.execute(
            f"INSERT INTO {schema}.offices_rust (location_key, npi, inferred_npi, entity_type, confidence_score) "
            "VALUES "
            "('k_inferred', NULL, 1, 'npi', 50), "
            "('k_conflict', 2, 1, 'npi', 51), "
            "('k_org_npi', 1, NULL, 'org', 52), "
            "('k_null_both', NULL, NULL, 'npi', 53);"
            f"INSERT INTO {schema}.affected_npis VALUES (1), (1), (NULL);"
        )
        ok_file = tmp_path / "ok.tsv"
        ok_file.write_text("k_inferred\tb1\t1\t1\t0\t1.00\t0.00\tf\t1\t0.5\t77\t3\t{}\n", encoding="utf-8")
        await parallel_io.apply_scores_to_stage_fast(
            writer, schema, "offices_rust", (ok_file,), expected_rows=1, affected_group_table="affected_npis"
        )
        assert (
            await pg_conn.fetchval(
                f"SELECT confidence_score FROM {schema}.offices_rust WHERE location_key = 'k_inferred'"
            )
            == 77
        )
        for bad_key in ("k_conflict", "k_org_npi", "k_null_both"):
            bad_file = tmp_path / f"{bad_key}.tsv"
            bad_file.write_text(f"{bad_key}\tb1\t1\t1\t0\t1.00\t0.00\tf\t1\t0.5\t88\t3\t{{}}\n", encoding="utf-8")
            with pytest.raises(RuntimeError, match="orphan or out-of-scope"):
                await parallel_io.apply_scores_to_stage_fast(
                    writer, schema, "offices_rust", (bad_file,), expected_rows=1, affected_group_table="affected_npis"
                )
        with pytest.raises(ValueError, match="affected_group_table"):
            parallel_io._invalid_score_key_exists_sql(schema, "offices_rust", "scores_tmp", affected_group_table="")
        await pg_conn.execute(f"TRUNCATE {schema}.affected_npis;")
        with pytest.raises(RuntimeError, match="orphan or out-of-scope"):
            await parallel_io.apply_scores_to_stage_fast(
                writer, schema, "offices_rust", (ok_file,), expected_rows=1, affected_group_table="affected_npis"
            )
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


@pytest.mark.asyncio
async def test_temp_score_validation_uses_hash_antijoin_and_restores_flags(tmp_path: Path):
    """Score validation observes a hash anti-join under production GUCs and preserves all caller flags."""
    dsn, schema = _dsn(), f"part_plan_{uuid4().hex[:10]}"
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _create_partial_parity_schema(pg_conn, schema)
        await pg_conn.execute(
            f"INSERT INTO {schema}.offices_rust (location_key, npi, entity_type, confidence_score) "
            "VALUES ('k1', 1, 'npi', 50);"
            f"INSERT INTO {schema}.affected_npis VALUES (1);"
        )
        ok_file = tmp_path / "ok.tsv"
        ok_file.write_text("k1\tb1\t1\t1\t0\t1.00\t0.00\tf\t1\t0.5\t77\t3\t{}\n", encoding="utf-8")
        for idx, (init_mergejoin, init_nestloop) in enumerate(
            (("on", "on"), ("off", "on"), ("on", "off"), ("off", "off"))
        ):
            async with pg_conn.transaction():
                await pg_conn.execute(f"SET LOCAL enable_mergejoin = {init_mergejoin}")
                await pg_conn.execute(f"SET LOCAL enable_nestloop = {init_nestloop}")
                proxy_conn = _ValidationObservingConn(pg_conn)
                await parallel_io._copy_and_validate_temp_score_load(
                    proxy_conn,
                    schema,
                    "offices_rust",
                    f"scores_plan_check_{idx}",
                    (ok_file,),
                    expected_rows=1,
                    affected_group_table="affected_npis",
                )
                assert len(proxy_conn.observations) == 1
                observation = proxy_conn.observations[0]
                assert observation["enable_mergejoin"] == "off"
                assert observation["enable_nestloop"] == "off"
                plan_nodes = observation["plan_nodes"]
                node_types = {str(node.get("Node Type") or "") for node in plan_nodes}
                assert any(
                    node.get("Node Type") == "Hash Join" and node.get("Join Type") in {"Anti", "Right Anti"}
                    for node in plan_nodes
                ), plan_nodes
                assert "Nested Loop" not in node_types
                assert "Merge Join" not in node_types
                assert await pg_conn.fetchval("SHOW enable_mergejoin") == init_mergejoin
                assert await pg_conn.fetchval("SHOW enable_nestloop") == init_nestloop
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()


def test_validate_source_stats_entries_rejects_malformed_snapshots():
    """Python snapshot validation mirrors Rust fail-closed rules on clones, families, signs, and states."""
    avail = SimpleNamespace(
        has_source_stats_version_col=True,
        has_source_stats_v8_cols=True,
        has_source_stats_avg_other_col=True,
        has_captive_buildings_table=True,
    )
    base_by_field = {
        "channel": "f",
        "parent_key": "ORG:A",
        "n_npis": 100,
        "llr_pos": 1.0,
        "llr_neg": -0.5,
        "sensitivity_p": 0.8,
        "false_positive_q": 0.2,
        "scoring_version": scoring.SCORING_VERSION,
        "canonical_parent_key": None,
        "covered_states": "{CA,TX}",
        "high_rho_peers": {"_family": "ORG:A"},
    }
    corr_phase._validate_source_stats_entries("mrf", [base_by_field], avail)
    mb_key = "HOST:" + ("é" * 120)
    corr_phase._validate_source_stats_entries(
        "mrf", [{**base_by_field, "parent_key": mb_key, "high_rho_peers": {"_family": mb_key}}], avail
    )
    bad_snapshots = [
        [{**base_by_field, "channel": "x"}],
        [{**base_by_field, "parent_key": "   "}],
        [{**base_by_field, "high_rho_peers": {"_family": "X" * 129}}],
        [base_by_field, base_by_field],
        [{**base_by_field, "n_npis": None}],
        [{**base_by_field, "llr_pos": None}],
        [{**base_by_field, "llr_neg": None}],
        [{**base_by_field, "sensitivity_p": 1.2}],
        [{**base_by_field, "false_positive_q": -0.05}],
        [{**base_by_field, "llr_pos": -0.1}],
        [{**base_by_field, "llr_neg": 0.2}],
        [{**base_by_field, "n_npis": -1}],
        [{**base_by_field, "canonical_parent_key": "ORG:A"}],
        [{**base_by_field, "canonical_parent_key": "ORG:MISSING"}],
        [
            base_by_field,
            {**base_by_field, "parent_key": "ORG:C1", "canonical_parent_key": "ORG:A"},
            {**base_by_field, "parent_key": "ORG:C2", "canonical_parent_key": "ORG:C1"},
        ],
        [base_by_field, {**base_by_field, "channel": "m", "high_rho_peers": {"_family": "ORG:OTHER"}}],
        [{**base_by_field, "covered_states": "{ca}"}],
        [{**base_by_field, "covered_states": "CA"}],
    ]
    for bad in bad_snapshots:
        with pytest.raises(RuntimeError):
            corr_phase._validate_source_stats_entries("mrf", bad, avail)
