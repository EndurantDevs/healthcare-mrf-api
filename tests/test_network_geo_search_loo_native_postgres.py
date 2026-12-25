# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parity, boundary, fallback, and cancellation tests for native Rust parallel LOO scoring."""

from __future__ import annotations

import asyncio
import hashlib
import math
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from process import network_geo_search_loo as loo
from process import network_geo_search_loo_native as loo_native
from process import network_geo_search_parallel as geo_parallel
from process import network_phase_transactions as phases

_EXPECTED_INLINE_LOO_EXPR_SHA256 = "bee1fa9a5470e4a7f96399dbc3b1626547a174bc83716c369ba772f14f25cdfa"
_EXPECTED_INLINE_SHARD_SQL_SHA256 = "fa3e1725e736b3f8dbc527b43795057b9320ca1aa9a7f98662696aecc46a28a0"

_EXHAUSTIVE_NATIVE_PARITY_ROWS: tuple[tuple, ...] = (
    # _complete_debit exact numeric containment variants vs non-matches
    ("lk_cd_int1", [10], 95, "rooftop", "practice", 0, 1.0, 1, '{"PARENT_A": 0.4, "_complete_debit": 1}'),
    ("lk_cd_dec1", [10], 95, "rooftop", "practice", 0, 1.0, 1, '{"PARENT_A": 0.4, "_complete_debit": 1.000}'),
    ("lk_cd_sci1", [10], 95, "rooftop", "practice", 0, 1.0, 1, '{"PARENT_A": 0.4, "_complete_debit": 10e-1}'),
    ("lk_cd_sci2", [10], 95, "rooftop", "practice", 0, 1.0, 1, '{"PARENT_A": 0.4, "_complete_debit": 0.01e+2}'),
    ("lk_cd_str1", [10], 95, "rooftop", "practice", 0, 1.0, 1, '{"PARENT_A": 0.4, "_complete_debit": "1"}'),
    ("lk_cd_bool", [10], 95, "rooftop", "practice", 0, 1.0, 1, '{"PARENT_A": 0.4, "_complete_debit": true}'),
    (
        "lk_cd_tiny",
        [10],
        95,
        "rooftop",
        "practice",
        0,
        1.0,
        1,
        '{"PARENT_A": 0.4, "_complete_debit": 1.00000000000000000001}',
    ),
    # 1-payer anchoring: mask bits 4/16, primary+bit1, NULL mask/type/payers, _anchored 0/1/0.5/null
    ("lk_anc_bit4", [10], 95, "rooftop", "practice", 4, 1.0, 1, '{"PARENT_A": 0.4}'),
    ("lk_anc_bit16", [10], 95, "rooftop", "practice", 16, 1.0, 1, '{"PARENT_A": 0.4}'),
    ("lk_anc_prim1", [10], 95, "rooftop", "PRIMARY", 1, 1.0, 1, '{"PARENT_A": 0.4}'),
    ("lk_anc_nulls", [10], 95, "rooftop", None, None, 1.0, None, '{"PARENT_A": 0.4}'),
    ("lk_anc_zero", [10], 95, "rooftop", "primary", 20, 1.0, 1, '{"PARENT_A": 0.4, "_anchored": 0}'),
    ("lk_anc_one", [10], 95, "rooftop", "practice", 0, 1.0, 1, '{"PARENT_A": 0.4, "_anchored": 1}'),
    ("lk_anc_half", [10], 95, "rooftop", "practice", 0, 1.0, 1, '{"PARENT_A": 0.4, "_anchored": 0.5}'),
    ("lk_anc_jnull", [10], 95, "rooftop", "practice", 4, 1.0, 1, '{"PARENT_A": 0.4, "_anchored": null}'),
    # _raw_logit absent vs null vs numeric, plus JSON null parent credit and pivotal cap
    ("lk_raw_null", [10], 99, "rooftop", "practice", 0, 0.2, 1, '{"PARENT_A": 5.0, "_raw_logit": null}'),
    ("lk_raw_val", [10], 99, "rooftop", "practice", 0, 1.5, 2, '{"PARENT_A": 0.8, "_raw_logit": 0.5}'),
    ("lk_null_cred", [10, None, 99, 10], None, "rooftop", "practice", 0, 1.0, 2, '{"PARENT_A": null}'),
    (
        "lk_null_piv",
        [10],
        95,
        "rooftop",
        "practice",
        0,
        2.0,
        2,
        '{"PARENT_A": null, "_suite_pivotal_parent": "PARENT_A"}',
    ),
    (
        "lk_esc_piv",
        [70],
        95,
        "rooftop",
        "practice",
        0,
        2.0,
        2,
        '{"P\\"A\\\\B": 0.1, "_suite_pivotal_parent": "P\\"A\\\\B"}',
    ),
    # Negative confidence (credited-only negative max vs mixed with uncredited fallback 0)
    ("lk_neg_only", [10], -7, "rooftop", "primary", 20, 2.0, 2, '{"PARENT_A": 0.3}'),
    ("lk_neg_mix", [10, 99], -7, "rooftop", "primary", 20, 2.0, 2, '{"PARENT_A": 0.3}'),
    # Precision short-circuit ('unknown' skips invalid _raw_logit/_anchored; 'city_zip' caps at 10)
    (
        "lk_unk_short",
        [10],
        85,
        "UNKNOWN",
        "practice",
        0,
        2.0,
        1,
        '{"PARENT_A": 0.3, "_raw_logit": "bad", "_anchored": true}',
    ),
    ("lk_city_cap", [10], 85, "City_Zip", "primary", 20, 3.0, 2, '{"PARENT_A": 0.2}'),
    # Unmatched bad credit ignored; priority, cardinality, and equal-card score tie-breaks; sparse omissions
    ("lk_unmatch_bad", [10, 20], 90, "rooftop", "primary", 20, 1.0, 2, '{"PARENT_A": 0.2, "PARENT_D": "bad"}'),
    ("lk_fb_wins", [10, 20, 10], 90, "rooftop", "primary", 20, 0.8, 2, '{"PARENT_B": 0.4}'),
    ("lk_dir_wins", [10, 20], 90, "rooftop", "primary", 20, 0.8, 2, '{"PARENT_A": 0.1, "PARENT_B": 3.0}'),
    ("lk_card_diff", [10], 90, "rooftop", "primary", 20, 0.8, 2, '{"PARENT_A": 0.1, "PARENT_C": 0.9}'),
    ("lk_score_tie", [10], 90, "rooftop", "primary", 20, 0.8, 2, '{"PARENT_A": 0.1, "PARENT_E": 1.2}'),
    ("lk_empty_obj", [10], 80, "rooftop", "primary", 20, 1.0, 2, "{}"),
    ("lk_meta_only", [10], 80, "rooftop", "primary", 20, 1.0, 2, '{"_anchored": 0}'),
    ("lk_unmap_arr", [99], 80, "rooftop", "primary", 20, 1.0, 2, "[]"),
)


def _test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return str(dsn).replace("postgresql+asyncpg://", "postgresql://")


def _pool_factory(dsn: str):
    @asynccontextmanager
    async def open_pool(max_workers: int = 4):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, int(max_workers)))
        try:
            yield pool
        finally:
            await pool.close()

    return open_pool


def _require_native_loo_wheel() -> None:
    if loo_native._native_loo_lookup_cls() is None:
        pytest.skip("Native ptg2_address_canon.LooScoreLookup wheel unavailable")


async def _create_staged_table(conn, schema_name: str) -> str:
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    staged = f'"{schema_name}".network_geo_search_staged'
    await conn.execute(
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
    return staged


async def _assert_sql_native_parity(
    conn,
    schema_name: str,
    staged: str,
    plan: loo._LooScorePlan,
    monkeypatch,
    caplog,
) -> tuple[int, str]:
    """Run parallel LOO in SQL mode and native Rust mode, assert bidirectional EXCEPT ALL == 0."""
    fake_layout = SimpleNamespace(base=None, custom=None)
    pool_factory = _pool_factory(_test_dsn())
    monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
    monkeypatch.setattr(loo, "_resolve_loo_score_plan", AsyncMock(return_value=plan))

    real_build = geo_parallel.build_native_loo_lookup
    monkeypatch.setattr(geo_parallel, "build_native_loo_lookup", lambda _plan: None)
    async with phases.phased_transaction(conn, isolation="repeatable_read"):
        _, sql_table = await geo_parallel.compute_parallel_loo_scores(
            conn, schema_name, staged, fake_layout, control_schema=None, pool_factory=pool_factory
        )
    assert sql_table is not None
    sql_ref = f'"{schema_name}".loo_sql_reference'
    await conn.execute(f"DROP TABLE IF EXISTS {sql_ref}")
    await conn.execute(f"ALTER TABLE {sql_table} RENAME TO loo_sql_reference")

    monkeypatch.setattr(geo_parallel, "build_native_loo_lookup", real_build)
    caplog.clear()
    with caplog.at_level("INFO", logger="process.registry_network_import_progress"):
        async with phases.phased_transaction(conn, isolation="repeatable_read"):
            _, native_table = await geo_parallel.compute_parallel_loo_scores(
                conn, schema_name, staged, fake_layout, control_schema=None, pool_factory=pool_factory
            )
    assert native_table is not None
    diff_count = int(
        await conn.fetchval(
            f"SELECT count(*) FROM ("
            f"(SELECT * FROM {native_table} EXCEPT ALL SELECT * FROM {sql_ref}) "
            f"UNION ALL "
            f"(SELECT * FROM {sql_ref} EXCEPT ALL SELECT * FROM {native_table})) diff_rows"
        )
        or 0
    )
    assert diff_count == 0
    row_count = int(await conn.fetchval(f"SELECT count(*) FROM {native_table}") or 0)
    inline_logs = [rec.getMessage() for rec in caplog.records if "label='loo_inline_workers'" in rec.getMessage()]
    assert inline_logs
    return row_count, inline_logs[-1]


def test_native_loo_contract_version_and_sql_formula_pin():
    """Pin inline LOO SQL expression and shard query hashes alongside native wheel contract version."""
    expr = loo._loo_score_expr("c", has_inline_logits=True)
    assert hashlib.sha256(expr.encode("utf-8")).hexdigest() == _EXPECTED_INLINE_LOO_EXPR_SHA256
    shard_sql = geo_parallel._loo_inline_shard_insert_sql("t_loo", "t_staged", "g.ctid >= '(0,0)'::tid")
    assert hashlib.sha256(shard_sql.encode("utf-8")).hexdigest() == _EXPECTED_INLINE_SHARD_SQL_SHA256
    lookup_cls = loo_native._native_loo_lookup_cls()
    if lookup_cls is not None:
        assert int(lookup_cls.contract_version()) == loo_native._NATIVE_LOO_CONTRACT_VERSION


@pytest.mark.asyncio
async def test_native_loo_matches_sql_across_all_100_sigmoid_boundaries_and_neighbors(monkeypatch, caplog):
    """Verify exact EXCEPT ALL parity on all 100 sigmoid rounding boundaries and neighboring floats."""
    _require_native_loo_wheel()
    schema_name = f"loo_nat_bnd_{uuid4().hex[:8]}"
    conn = await asyncpg.connect(_test_dsn())
    try:
        staged = await _create_staged_table(conn, schema_name)
        plan = loo._LooScorePlan(None, {"PARENT_A": (10, 20)}, {}, True)

        neighbor_rows = []
        for idx in range(100):
            z_exact = math.log((idx + 0.5) / (99.5 - idx))
            for tag, delta in (("lo", -1e-6), ("hi", 1e-6)):
                pos_val = -(z_exact + delta)
                neighbor_rows.append(
                    (f"lk_nb_{idx}_{tag}", [10, 20], 100, "rooftop", 0.0, f'{{"PARENT_A": {pos_val:.17g}}}')
                )
        await conn.executemany(
            f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, "
            "address_precision, _loo_type, _loo_address_source_mask, _loo_global_logit, "
            "_loo_building_key, _loo_distinct_payer_count, _loo_payer_positive_logits) "
            "VALUES ($1, $2, $3, $4, 'primary', 20, $5::real, 'bk', 2, $6::jsonb)",
            neighbor_rows,
        )
        rows_nb, log_nb = await _assert_sql_native_parity(conn, schema_name, staged, plan, monkeypatch, caplog)
        assert rows_nb == 200
        assert "native=1" in log_nb and "sql_fallbacks=0" in log_nb

        boundary_rows = []
        for idx in range(100):
            z_exact = math.log((idx + 0.5) / (99.5 - idx))
            for tag, z_val in (
                ("exact", z_exact),
                ("ulp_dn", math.nextafter(z_exact, -math.inf)),
                ("ulp_up", math.nextafter(z_exact, math.inf)),
            ):
                boundary_rows.append(
                    (f"lk_bd_{idx}_{tag}", [10], 100, "rooftop", 0.0, f'{{"PARENT_A": {-z_val:.17g}}}')
                )
        await conn.executemany(
            f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, "
            "address_precision, _loo_type, _loo_address_source_mask, _loo_global_logit, "
            "_loo_building_key, _loo_distinct_payer_count, _loo_payer_positive_logits) "
            "VALUES ($1, $2, $3, $4, 'primary', 20, $5::real, 'bk', 2, $6::jsonb)",
            boundary_rows,
        )
        rows_bd, log_bd = await _assert_sql_native_parity(conn, schema_name, staged, plan, monkeypatch, caplog)
        assert rows_bd == 500
        assert "native=1" in log_bd and "sql_fallbacks=0" not in log_bd
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_native_loo_exhaustive_jsonb_null_priority_and_array_parity(monkeypatch, caplog):
    """Verify fast-path Rust scoring matches SQL bit-for-bit across JSONB, anchoring, NULL, and tie-break edges."""
    _require_native_loo_wheel()
    schema_name = f"loo_nat_edge_{uuid4().hex[:8]}"
    conn = await asyncpg.connect(_test_dsn())
    try:
        staged = await _create_staged_table(conn, schema_name)
        await conn.executemany(
            f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, "
            "address_precision, _loo_type, _loo_address_source_mask, _loo_global_logit, "
            "_loo_building_key, _loo_distinct_payer_count, _loo_payer_positive_logits) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7::real, 'bk', $8, $9::jsonb)",
            _EXHAUSTIVE_NATIVE_PARITY_ROWS,
        )
        plan = loo._LooScorePlan(
            None,
            {
                "PARENT_A": (10, 20),
                "PARENT_B": (20, 30, 40),
                "PARENT_C": (10, 50, 60),
                "PARENT_D": (60,),
                "PARENT_E": (10, 80),
                'P"A\\B': (70,),
            },
            {"PARENT_B": (10, 20)},
            True,
        )
        row_count, inline_log = await _assert_sql_native_parity(conn, schema_name, staged, plan, monkeypatch, caplog)
        assert row_count == 29
        assert "native=1" in inline_log and "sql_fallbacks=0" in inline_log
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_native_loo_fallback_cases_preserve_sql_results_and_errors(monkeypatch, caplog):
    """Verify out-of-domain rows fall back cleanly per shard and preserve PostgreSQL results and error types."""
    _require_native_loo_wheel()
    schema_name = f"loo_nat_fb_{uuid4().hex[:8]}"
    conn = await asyncpg.connect(_test_dsn())
    try:
        staged = await _create_staged_table(conn, schema_name)
        await conn.executemany(
            f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, "
            "address_precision, _loo_type, _loo_address_source_mask, _loo_global_logit, "
            "_loo_building_key, _loo_distinct_payer_count, _loo_payer_positive_logits) "
            "VALUES ($1, $2, $3, 'rooftop', 'primary', 20, $4::real, 'bk', 2, $5::jsonb)",
            [
                ("lk_num_piv", [12], 95, 2.0, '{"12": 0.2, "_suite_pivotal_parent": 12}'),
                ("lk_str_cred", [10], 95, 1.5, '{"PARENT_A": "0.35"}'),
                ("lk_normal", [10], 95, 1.2, '{"PARENT_A": 0.25}'),
            ],
        )
        plan = loo._LooScorePlan(None, {"PARENT_A": (10,), "12": (12,)}, {}, True)
        row_count, fb_log = await _assert_sql_native_parity(conn, schema_name, staged, plan, monkeypatch, caplog)
        assert row_count == 3 and "sql_fallbacks=0" not in fb_log

        await conn.execute(f"DELETE FROM {staged} WHERE location_key <> 'lk_normal'")
        await conn.execute(
            f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, "
            "address_precision, _loo_type, _loo_address_source_mask, _loo_global_logit, "
            "_loo_building_key, _loo_distinct_payer_count, _loo_payer_positive_logits) "
            "SELECT 'lk_cap_' || g::text || repeat('x', 48), ARRAY[10, 20, 30, 40], 90, 'rooftop', 'primary', 20, "
            "1.2::real, 'bk', 2, '{\"PARENT_A\": 0.25}'::jsonb FROM generate_series(1, 600) g"
        )
        monkeypatch.setattr(loo_native, "_MAX_SHARD_OUTPUT_BYTES", 4096)
        cap_rows, cap_log = await _assert_sql_native_parity(conn, schema_name, staged, plan, monkeypatch, caplog)
        assert cap_rows == 601 and "sql_fallbacks=0" not in cap_log
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_native_loo_underflow_overflow_and_bad_anchor_raise_pg_errors(monkeypatch):
    """Verify underflow (1e-400), pre-LEAST overflow, and invalid _anchored raise PostgreSQL errors via fallback."""
    _require_native_loo_wheel()
    schema_name = f"loo_nat_err_{uuid4().hex[:8]}"
    conn = await asyncpg.connect(_test_dsn())
    try:
        staged = await _create_staged_table(conn, schema_name)
        plan = loo._LooScorePlan(None, {"PARENT_A": (10,)}, {}, True)
        fake_layout, pool_factory = SimpleNamespace(base=None, custom=None), _pool_factory(_test_dsn())
        qualified_loo = f'"{schema_name}"."{geo_parallel.LOO_SCORES_TABLE}"'
        monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
        monkeypatch.setattr(loo, "_resolve_loo_score_plan", AsyncMock(return_value=plan))
        error_cases = (
            ("lk_underflow", 2, '{"PARENT_A": 1e-400}', asyncpg.NumericValueOutOfRangeError),
            ("lk_overflow", 2, '{"PARENT_A": -1e308, "_raw_logit": 1e308}', asyncpg.NumericValueOutOfRangeError),
            ("lk_bad_anc", 1, '{"PARENT_A": 0.25, "_anchored": true}', asyncpg.InvalidTextRepresentationError),
        )
        for key, payer_cnt, logits_json, expected_exc in error_cases:
            await conn.execute(f"TRUNCATE {staged}")
            await conn.execute(
                f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, "
                "address_precision, _loo_type, _loo_address_source_mask, _loo_global_logit, "
                "_loo_building_key, _loo_distinct_payer_count, _loo_payer_positive_logits) "
                "VALUES ($1, ARRAY[10], 90, 'rooftop', 'practice', 0, 1.0::real, 'bk', $2, $3::jsonb)",
                key,
                payer_cnt,
                logits_json,
            )
            with pytest.raises(expected_exc):
                async with phases.phased_transaction(conn, isolation="repeatable_read"):
                    await geo_parallel.compute_parallel_loo_scores(
                        conn, schema_name, staged, fake_layout, control_schema=None, pool_factory=pool_factory
                    )
            assert await conn.fetchval("SELECT to_regclass($1)", qualified_loo) is None
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_native_loo_wheel_mismatch_and_reserved_parent_fallback(monkeypatch, caplog):
    """Verify missing/mismatched wheels and underscore-prefixed parent keys select SQL cleanly."""
    _require_native_loo_wheel()
    schema_name = f"loo_nat_whl_{uuid4().hex[:8]}"
    conn = await asyncpg.connect(_test_dsn())
    try:
        staged = await _create_staged_table(conn, schema_name)
        await conn.execute(
            f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, "
            "address_precision, _loo_type, _loo_address_source_mask, _loo_global_logit, "
            "_loo_building_key, _loo_distinct_payer_count, _loo_payer_positive_logits) "
            "VALUES ('lk_1', ARRAY[10], 85, 'rooftop', 'primary', 20, 1.1::real, 'bk', 2, "
            "'{\"PARENT_A\": 0.2}'::jsonb)"
        )
        reserved_plan = loo._LooScorePlan(None, {"_RESERVED": (10,), "PARENT_A": (10,)}, {}, True)
        assert loo_native.build_native_loo_lookup(reserved_plan) is None

        plan = loo._LooScorePlan(None, {"PARENT_A": (10,)}, {}, True)
        fake_layout, pool_factory = SimpleNamespace(base=None, custom=None), _pool_factory(_test_dsn())
        monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
        monkeypatch.setattr(loo, "_resolve_loo_score_plan", AsyncMock(return_value=plan))
        monkeypatch.setattr(loo_native, "_native_loo_lookup_cls", lambda: None)
        with caplog.at_level("INFO", logger="process.registry_network_import_progress"):
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                _, sql_tbl = await geo_parallel.compute_parallel_loo_scores(
                    conn, schema_name, staged, fake_layout, control_schema=None, pool_factory=pool_factory
                )
        assert sql_tbl is not None
        assert any("native=0" in rec.getMessage() for rec in caplog.records)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_native_loo_mid_copy_cancellation_and_detached_proxy_safety(monkeypatch):
    """Verify real mid-COPY cancellation unwinds without hanging, drops scratch, and tolerates detached proxies."""
    _require_native_loo_wheel()
    schema_name = f"loo_nat_can_{uuid4().hex[:8]}"
    conn = await asyncpg.connect(_test_dsn())
    try:
        staged = await _create_staged_table(conn, schema_name)
        await conn.execute(
            f"INSERT INTO {staged} (location_key, canonical_network_ids, confidence_score, "
            "address_precision, _loo_type, _loo_address_source_mask, _loo_global_logit, "
            "_loo_building_key, _loo_distinct_payer_count, _loo_payer_positive_logits) "
            "SELECT 'lk_c_' || g::text || repeat('x', 80), ARRAY[10, 20, 30], 85, 'rooftop', 'primary', 20, "
            "1.1::real, 'bk', 2, '{\"PARENT_A\": 0.2}'::jsonb FROM generate_series(1, 20000) g"
        )
        plan = loo._LooScorePlan(None, {"PARENT_A": (10, 20)}, {}, True)
        fake_layout, pool_factory = SimpleNamespace(base=None, custom=None), _pool_factory(_test_dsn())
        monkeypatch.setattr(geo_parallel, "_MIN_PARALLEL_LOO_PAGES", 1)
        monkeypatch.setattr(loo, "_resolve_loo_score_plan", AsyncMock(return_value=plan))

        # Signal cancellation from INSIDE real binary COPY streaming after receiving bytes.
        mid_copy_seen = asyncio.Event()
        real_write = loo_native._LooShardCopyConsumer.write

        async def spied_write(self, chunk: bytes) -> None:
            await real_write(self, chunk)
            if not mid_copy_seen.is_set():
                mid_copy_seen.set()
                await asyncio.sleep(0.05)

        monkeypatch.setattr(loo_native._LooShardCopyConsumer, "write", spied_write)

        async def _run_cancel_target():
            async with phases.phased_transaction(conn, isolation="repeatable_read"):
                await geo_parallel.compute_parallel_loo_scores(
                    conn, schema_name, staged, fake_layout, control_schema=None, pool_factory=pool_factory
                )

        task = asyncio.create_task(_run_cancel_target())
        await asyncio.wait_for(mid_copy_seen.wait(), timeout=10.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10.0)
        qualified_loo = f'"{schema_name}"."{geo_parallel.LOO_SCORES_TABLE}"'
        assert await conn.fetchval("SELECT to_regclass($1)", qualified_loo) is None

        detached_proxy = SimpleNamespace(
            is_closed=lambda: (_ for _ in ()).throw(asyncpg.InterfaceError("released")),
            is_in_transaction=lambda: (_ for _ in ()).throw(asyncpg.InterfaceError("released")),
            terminate=lambda: (_ for _ in ()).throw(asyncpg.InterfaceError("released")),
        )
        assert loo_native._should_rollback_worker(detached_proxy) is False
        loo_native._terminate_worker_conn(detached_proxy)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()
