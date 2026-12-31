# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V13 address corroboration tests: C1 stale-doc revocation, M1 saturation, M3 relief, and PG18 parity."""

from __future__ import annotations

import importlib
import json
import os
from datetime import date
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import address_corroboration_phase as corr_phase
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import address_corroboration_v11 as v11
from process import entity_address_candidate_preparation as candidate_preparation
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_premise_postgres import _install_v9_canon_functions
from tests.test_address_corroboration_v11_postgres import (
    _assert_exact_table_pair_parity,
    _assert_v11_row_parity,
    _cleanup_v11_schema,
    _dsn,
    _make_rel,
    _run_v11_tri_engine_builds,
)

_PINNED_AS_OF = date(2026, 10, 1)


def _uuid(seed: int) -> UUID:
    return UUID(int=seed)


def test_v13_evaluate_stale_doc_revocation_py_gates():
    """Verify V13 C1 distance, primary-license, telehealth, and 6m vs 12m excess-family gates."""
    pri_tx = v11.PyV13StaleDocBuilding(True, False, (30.2672, -97.7431), "TX", 3)
    doc_ny_6f = v11.PyV13StaleDocBuilding(False, True, (40.7536, -73.9832), "NY", 6)
    doc_ny_4f = v11.PyV13StaleDocBuilding(False, True, (40.7536, -73.9832), "NY", 4)
    doc_tx_near = v11.PyV13StaleDocBuilding(False, True, (29.4241, -98.4936), "TX", 2)

    # Fresh <=6m window revokes distant NY cms_doctors even when it holds 6 families vs primary's 3.
    assert v11.evaluate_stale_doc_revocation_py(
        [pri_tx, doc_ny_6f, doc_tx_near],
        has_recent_registry_6m=True,
        has_recent_registry_12m=True,
        primary_license_states=("TX",),
    ) == [False, True, False]

    # 6-12m window blocks excess >1 (6 vs 3) and allows excess <=1 (4 vs 3).
    assert v11.evaluate_stale_doc_revocation_py(
        [pri_tx, doc_ny_6f, doc_ny_4f],
        has_recent_registry_6m=False,
        has_recent_registry_12m=True,
        primary_license_states=("TX",),
    ) == [False, False, True]

    # Telehealth specialty, organization, missing primary license, or dual NY license all guard against revocation.
    for kwargs in (
        {"is_telehealth_specialty": True, "primary_license_states": ("TX",)},
        {"is_organization": True, "primary_license_states": ("TX",)},
        {"primary_license_states": ()},
        {"primary_license_states": ("TX", "NY")},
    ):
        assert v11.evaluate_stale_doc_revocation_py(
            [pri_tx, doc_ny_4f],
            has_recent_registry_6m=True,
            has_recent_registry_12m=True,
            **kwargs,
        ) == [False, False]


def test_v13_m1_m3_py_pyo3_parity():
    """Verify M1 negative-LLR saturation, M3 fragmented-consensus relief, high-fanout guard, and PyO3 parity."""
    assert v11.saturate_negative_llr_py(-1.5) == pytest.approx(-1.5, abs=1e-12)
    assert v11.saturate_negative_llr_py(-3.2) == pytest.approx(-2.55, abs=1e-12)

    p_val, q_val, lpos, lneg = _make_rel(0.78, 0.17)
    payers = tuple(
        v11.PyV11ActivePayer("f", f"P{i}", f"F{i}", 1, p_val, q_val, lpos, lneg, 500, (), ()) for i in range(9)
    )
    bldgs = (
        v11.PyV11BuildingInput(False, False, False, False, True, "CA", 5.0, False, False, (0, 1, 2, 3)),
        v11.PyV11BuildingInput(False, False, True, True, True, "CA", 0.0, True, False, (4, 5)),
        v11.PyV11BuildingInput(False, False, False, False, True, "CA", 10.0, False, False, (6,)),
    )
    py_out = v11.score_npi_v11_py(
        bldgs, payers, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
    )
    assert scoring.score_from_logit(py_out[0].pre_suite_logit) >= 45
    assert scoring.score_from_logit(py_out[1].pre_suite_logit) >= 45
    assert scoring.score_from_logit(py_out[2].pre_suite_logit) < 20
    assert all(debit_val >= 0.0 for bldg_out in py_out for debit_val in bldg_out.complete_debits.values())

    # High-fanout individual NPI (n_locs=20 > 15) must never receive M3 zero-winner relief.
    hf_payers = tuple(
        v11.PyV11ActivePayer("f", f"P{i}", f"F{i}", 20 if i == 4 else 1, p_val, q_val, lpos, lneg, 500, (), ())
        for i in range(9)
    )
    hf_out = v11.score_npi_v11_py(
        bldgs, hf_payers, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
    )
    assert hf_out[1].guard_logit < py_out[1].guard_logit - 0.1

    # Verify compiled PyO3 extension matches Python bit-for-bit when installed for SCORING_VERSION.
    nat_out = v11.score_npi_v11_native(
        bldgs, payers, n_doc_bldgs=0, n_pecos_bldgs=0, eff_has_pri_any=True, is_organization=False
    )
    for py_b, nat_b in zip(py_out, nat_out, strict=True):
        assert py_b.guard_logit == pytest.approx(nat_b.guard_logit, abs=1e-11)
        assert py_b.pre_suite_logit == pytest.approx(nat_b.pre_suite_logit, abs=1e-11)
        for pk, deb in py_b.complete_debits.items():
            assert deb == pytest.approx(nat_b.complete_debits[pk], abs=1e-11)


async def _make_role_callbacks(writer):
    async def _has_table(schema_name: str, table_name: str) -> bool:
        return bool(
            await writer.scalar(
                "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema=:s AND table_name=:t)",
                s=schema_name,
                t=table_name,
            )
        )

    async def _has_col(schema_name: str, table_name: str, col_name: str) -> bool:
        return bool(
            await writer.scalar(
                "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
                "WHERE table_schema=:s AND table_name=:t AND column_name=:c)",
                s=schema_name,
                t=table_name,
                c=col_name,
            )
        )

    return SimpleNamespace(database=writer, has_table=_has_table, has_table_column=_has_col)


@pytest.mark.asyncio
async def test_v13_npi_taxonomy_privilege_detection_postgres():
    """Verify _has_npi_taxonomy_table enforces SELECT privileges and handles missing columns cleanly."""
    dsn, schema = _dsn(), f"v13_taxpriv_{uuid4().hex[:10]}"
    role_ok, role_no = f"v13_ok_{uuid4().hex[:8]}", f"v13_no_{uuid4().hex[:8]}"
    writer = database_for_dsn(dsn)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await pg_conn.execute(f"""
            CREATE SCHEMA {schema};
            CREATE TABLE {schema}.npi_taxonomy (
                npi bigint, healthcare_provider_taxonomy_code text,
                healthcare_provider_primary_taxonomy_switch text,
                provider_license_number_state_code text
            );
            CREATE TABLE {schema}.npi_taxonomy_partial (npi bigint, healthcare_provider_taxonomy_code text);
            CREATE ROLE {role_ok} NOLOGIN;
            CREATE ROLE {role_no} NOLOGIN;
            GRANT USAGE ON SCHEMA {schema} TO {role_ok}, {role_no};
            GRANT SELECT ON {schema}.npi_taxonomy TO {role_ok};
        """)
        callbacks = await _make_role_callbacks(writer)
        async with writer.transaction():
            await writer.status(f"SET LOCAL ROLE {role_ok}")
            assert await corr_phase._has_npi_taxonomy_table(schema, callbacks) is True
        async with writer.transaction():
            await writer.status(f"SET LOCAL ROLE {role_no}")
            with pytest.raises(RuntimeError, match="cannot read taxonomy/license columns"):
                await corr_phase._has_npi_taxonomy_table(schema, callbacks)
        await pg_conn.execute(
            f"DROP TABLE {schema}.npi_taxonomy; ALTER TABLE {schema}.npi_taxonomy_partial RENAME TO npi_taxonomy;"
        )
        assert await corr_phase._has_npi_taxonomy_table(schema, callbacks) is False
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.execute(f"DROP ROLE IF EXISTS {role_ok}, {role_no}")
        await pg_conn.close()
        await writer.disconnect()


async def _create_v13_parity_tables(pg_conn, schema: str) -> None:
    """Create schema tables including npi_taxonomy and 9 independent synthetic FHIR feeds."""
    await pg_conn.execute(f"""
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
            npi bigint, first_line text, postal_code text, source_id text,
            last_seen_run_id text, premise_key uuid, address_key uuid
        );
    """)
    feed_specs = [(f"p{i}", f"Plan {i}", f"https://plan{i}.example.org/fhir") for i in range(9)]
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_source (source_id, org_name, api_base) VALUES ($1, $2, $3)",
        feed_specs,
    )
    await _install_v9_canon_functions(pg_conn, schema)


def _v13_c1_spotlight_rows() -> tuple[list[tuple], list[tuple], list[tuple], list[tuple]]:
    """Return spotlight rows for V13 C1 stale-doc revocation NPIs 9201-9204."""
    offices: list[tuple] = []
    overlays: list[tuple] = []
    npi_dates: list[tuple] = []
    tax_rows: list[tuple] = []
    # 9201: 2m update, TX primary (2 fams) + TX license + distant NY cms_doctors (3 fams) -> C1 revokes NY doc.
    # 9202: identical except Psychiatry telehealth 2084P0800X -> C1 protects NY doc.
    # 9203: 9m update (6-12m), TX primary (2 fams) + distant NY doc (4 fams, excess=2 > 1) -> C1 protects NY doc.
    # 9204: 9m update (6-12m), TX primary (2 fams) + distant NY doc (3 fams, excess=1 <= 1) -> C1 revokes NY doc.
    c1_specs = (
        (9201, date(2026, 8, 1), "207R00000X", ("p2", "p3", "p4")),
        (9202, date(2026, 8, 1), "2084P0800X", ("p2", "p3", "p4")),
        (9203, date(2026, 1, 1), "207R00000X", ("p2", "p3", "p4", "p5")),
        (9204, date(2026, 1, 1), "207R00000X", ("p2", "p3", "p4")),
    )
    for npi, upd_dt, tax_code, doc_feeds in c1_specs:
        p_id, d_id = _uuid(npi * 10 + 1), _uuid(npi * 10 + 2)
        offices.append(
            (
                f"sp-{npi}-pri",
                npi,
                "individual",
                "100 Congress Ave",
                "78701",
                p_id,
                "primary",
                1,
                upd_dt,
                "TX",
                30.2672,
                -97.7431,
            )
        )
        offices.append(
            (
                f"sp-{npi}-doc",
                npi,
                "individual",
                "500 Fifth Ave",
                "10110",
                d_id,
                "practice",
                4,
                date(2020, 1, 1),
                "NY",
                40.7536,
                -73.9832,
            )
        )
        overlays.extend((npi, "100 Congress Ave", "78701", sid, p_id) for sid in ("p0", "p1"))
        overlays.extend((npi, "500 Fifth Ave", "10110", sid, d_id) for sid in doc_feeds)
        npi_dates.append((npi, upd_dt, upd_dt))
        tax_rows.append((npi, tax_code, "Y", "TX"))
    return offices, overlays, npi_dates, tax_rows


def _fragmented_spotlight_rows() -> tuple[list[tuple], list[tuple], list[tuple], list[tuple]]:
    """Return spotlight rows for fragmented-consensus NPI 9205 (exercises M1 + M3 + LOO)."""
    b0_id, b1_id, b2_id, b3_id = _uuid(92051), _uuid(92052), _uuid(92053), _uuid(92054)
    offices = [
        ("sp-9205-b0", 9205, "individual", "10 Market St", "94105", b0_id, "practice", 0, None, "CA", 37.79, -122.40),
        (
            "sp-9205-b1",
            9205,
            "individual",
            "20 Howard St",
            "94105",
            b1_id,
            "primary",
            1,
            date(2025, 1, 1),
            "CA",
            37.791,
            -122.401,
        ),
        ("sp-9205-b2", 9205, "individual", "30 Folsom St", "94105", b2_id, "practice", 0, None, "CA", 37.792, -122.402),
        ("sp-9205-b3", 9205, "individual", "40 Spear St", "94105", b3_id, "practice", 0, None, "CA", 37.793, -122.403),
    ]
    overlays = [
        *((9205, "10 Market St", "94105", sid, b0_id) for sid in ("p0", "p1", "p2", "p3")),
        *((9205, "20 Howard St", "94105", sid, b1_id) for sid in ("p4", "p5")),
        (9205, "30 Folsom St", "94105", "p6", b2_id),
        *((9205, "40 Spear St", "94105", sid, b3_id) for sid in ("p7", "p8")),
    ]
    return offices, overlays, [(9205, date(2025, 1, 1), date(2025, 1, 1))], [(9205, "207R00000X", "Y", "CA")]


def _v13_calibration_rows() -> tuple[list[tuple], list[tuple], list[tuple]]:
    """Generate 45 balanced calibration NPIs across TX/NY/CA for EM feed learning."""
    offices: list[tuple] = []
    overlays: list[tuple] = []
    npi_dates: list[tuple] = []
    for n in range(1, 46):
        st, zip_code, lat, lon = (
            ("TX", "78701", 30.26, -97.74),
            ("NY", "10110", 40.75, -73.98),
            ("CA", "94105", 37.79, -122.40),
        )[n % 3]
        p_id, d_id = _uuid(1000 + n), _uuid(2000 + n)
        offices.append(
            (
                f"cal-{n}-p",
                n,
                "individual",
                f"{n} Main St",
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
                f"cal-{n}-n",
                n,
                "individual",
                f"{n} Noise Ave",
                zip_code,
                d_id,
                "practice",
                0,
                None,
                st,
                lat + 0.01,
                lon + 0.01,
            )
        )
        for idx in range(9):
            if (n + idx) % 5 != 0:
                overlays.append((n, f"{n} Main St", zip_code, f"p{idx}", p_id))
            if (n + idx) % 9 == 0:
                overlays.append((n, f"{n} Noise Ave", zip_code, f"p{idx}", d_id))
        npi_dates.append((n, date(2024, 1, 1), date(2024, 1, 1)))
    return offices, overlays, npi_dates


async def _seed_v13_parity_schema(pg_conn, schema: str) -> None:
    """Seed calibration NPIs plus V13 C1 and M1+M3 spotlight NPIs into all three stage tables."""
    await _create_v13_parity_tables(pg_conn, schema)
    offices, overlays, npi_dates = _v13_calibration_rows()
    tax_rows: list[tuple] = []
    for spot_off, spot_ov, spot_dt, spot_tax in (_v13_c1_spotlight_rows(), _fragmented_spotlight_rows()):
        offices.extend(spot_off)
        overlays.extend(spot_ov)
        npi_dates.extend(spot_dt)
        tax_rows.extend(spot_tax)
    insert_office = """INSERT INTO {tbl} (
        location_key, npi, entity_type, entity_subtype, first_line, zip5, address_key,
        type, address_source_mask, date_added, state_code, lat, long, address_precision
    ) VALUES ($1, $2, 'npi', $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 'street')"""
    for tbl in ("offices", "offices_sql", "offices_partial", "offices_partial_rust"):
        await pg_conn.executemany(insert_office.format(tbl=f"{schema}.{tbl}"), offices)
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_address_overlay "
        "(npi, first_line, postal_code, source_id, address_key) VALUES ($1, $2, $3, $4, $5)",
        overlays,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.npi (npi, last_update_date, certification_date) VALUES ($1, $2, $3)",
        npi_dates,
    )
    await pg_conn.executemany(f"INSERT INTO {schema}.npi_taxonomy VALUES ($1, $2, $3, $4)", tax_rows)
    await pg_conn.executemany(
        f"INSERT INTO {schema}.affected_npis VALUES ($1)",
        [(9201,), (9202,), (9203,), (9204,), (9205,)],
    )


def _assert_v13_spotlight_contracts(spot_by_key: dict[str, dict]) -> None:
    """Assert V13 C1 stale-doc revocation, telehealth/6m/12m guards, and M1+M3 recovery."""
    # 9201 (<=6m non-telehealth) and 9204 (6-12m excess=1): NY cms_doctors REVOKED -> _anchored=0 and score drops.
    for npi in (9201, 9204):
        doc_row = spot_by_key[f"sp-{npi}-doc"]
        logits = json.loads(doc_row["payer_positive_logits"])
        assert logits.get("_anchored") == 0, f"expected _anchored=0 on revoked doc for {npi}: {logits}"
        assert doc_row["confidence_score"] < spot_by_key["sp-9202-doc"]["confidence_score"]

    # 9202 (telehealth Psychiatry) and 9203 (6-12m excess=2 > 1): NY cms_doctors PROTECTED -> _anchored=1 and >=45.
    for npi in (9202, 9203):
        doc_row = spot_by_key[f"sp-{npi}-doc"]
        logits = json.loads(doc_row["payer_positive_logits"])
        assert logits.get("_anchored") == 1, f"expected _anchored=1 on protected doc for {npi}: {logits}"
        assert doc_row["confidence_score"] >= 45

    # 9205: fragmented consensus recovers corroborated offices while 1-family office stays low.
    assert spot_by_key["sp-9205-b0"]["confidence_score"] >= 45
    assert spot_by_key["sp-9205-b1"]["confidence_score"] >= 45
    assert spot_by_key["sp-9205-b2"]["confidence_score"] < 20


@pytest.mark.asyncio
async def test_v13_tri_engine_rust_sql_partial_parity_postgres(monkeypatch):
    """Verify V13 Rust CLI, full PG18 SQL, and partial PG18 SQL match bit-for-bit on C1 + M1 + M3."""
    if scoring.resolve_rust_scorer_binary() is None:
        if os.getenv("HLTHPRT_ADDRESS_CORROBORATION_V11_POSTGRES_REQUIRED") == "1":
            pytest.fail("V13 PostgreSQL CI job requires compiled address_corroboration_score binary")
        pytest.skip("requires compiled address_corroboration_score binary")
    dsn, schema = _dsn(), f"v13_parity_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_EVIDENCE_SHARDS", "2")
    monkeypatch.setattr(rust_runner, "_DEFAULT_SAMPLE_MOD", 1)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _seed_v13_parity_schema(pg_conn, schema)
        stats_entries = await _run_v11_tri_engine_builds(monkeypatch, native, writer, schema)
        assert all(entry["scoring_version"] == scoring.SCORING_VERSION for entry in stats_entries)
        rust_by_key = {
            score_entry["location_key"]: score_entry
            for score_entry in await pg_conn.fetch(
                f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices"
            )
        }
        sql_by_key = {
            score_entry["location_key"]: score_entry
            for score_entry in await pg_conn.fetch(
                f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_sql"
            )
        }
        _assert_v11_row_parity(rust_by_key, sql_by_key, "v13_sql_all")
        spot_rust_by_key = {
            loc_key: score_val for loc_key, score_val in rust_by_key.items() if loc_key.startswith("sp-")
        }
        spot_part_by_key = {
            score_entry["location_key"]: score_entry
            for score_entry in await pg_conn.fetch(
                f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_partial WHERE location_key LIKE 'sp-%'"
            )
        }
        spot_part_rust_by_key = {
            score_entry["location_key"]: score_entry
            for score_entry in await pg_conn.fetch(
                f"SELECT *, float4send(global_logit) AS gbytes FROM {schema}.offices_partial_rust WHERE location_key LIKE 'sp-%'"
            )
        }
        _assert_v13_spotlight_contracts(spot_rust_by_key)
        _assert_v11_row_parity(spot_rust_by_key, spot_part_by_key, "v13_partial")
        _assert_v11_row_parity(spot_rust_by_key, spot_part_rust_by_key, "v13_partial_rust")
        await _assert_exact_table_pair_parity(pg_conn, schema, "offices_partial", "offices_partial_rust")
        await _assert_exact_table_pair_parity(pg_conn, schema, "offices", "offices_sql")
    finally:
        await _cleanup_v11_schema(pg_conn, writer, schema)
