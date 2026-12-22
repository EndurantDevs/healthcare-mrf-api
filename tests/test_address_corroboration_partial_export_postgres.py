# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL sharded export, partition-pruning, empty-affected, and column-privilege partial Rust tests."""

from __future__ import annotations

import asyncio
import importlib
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest
from sqlalchemy.engine import make_url

from process import address_corroboration_parallel_io as parallel_io
from process import address_corroboration_phase as corr_phase
from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import entity_address_candidate_preparation as candidate_preparation
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_address_corroboration_partial_rust_postgres import (
    _assert_bit_identical_tables,
    _create_partial_parity_schema,
    _dsn,
    _require_rust_binary,
    _run_sql_and_rust_partial_pair,
)

_PINNED_AS_OF = date(2026, 10, 1)


def _uuid(num: int) -> UUID:
    return UUID(int=num)


async def _create_partitioned_sharded_tables(pg_conn: asyncpg.Connection, schema: str) -> None:
    """Replace stage and overlay tables with low-fillfactor stages and LIST-partitioned overlay."""
    await _create_partial_parity_schema(pg_conn, schema)
    await pg_conn.execute(f"""
        DROP TABLE {schema}.offices_sql;
        DROP TABLE {schema}.offices_rust;
        CREATE TABLE {schema}.offices_sql (
            location_key text PRIMARY KEY, npi bigint, inferred_npi bigint, entity_type text, entity_subtype text,
            first_line text, second_line text, zip5 text, postal_code text, premise_key uuid, address_key uuid,
            type text, address_source_mask int, date_added date, state_name text, state_code text,
            lat float8, long float8, address_precision text, building_key text,
            distinct_payer_count int, distinct_fhir_payer_count int, distinct_mrf_only_payer_count int,
            fhir_payer_credit numeric(6,2), mrf_only_payer_credit numeric(6,2), is_hospital_facility boolean,
            min_payer_npi_location_count int, global_logit real, confidence_score smallint,
            confidence_tier smallint, payer_positive_logits jsonb
        ) WITH (fillfactor = 10);
        CREATE TABLE {schema}.offices_rust (LIKE {schema}.offices_sql INCLUDING ALL) WITH (fillfactor = 10);
        DROP TABLE {schema}.provider_directory_address_overlay;
        CREATE TABLE {schema}.provider_directory_address_overlay (
            npi bigint, first_line text, second_line text, postal_code text, source_id text NOT NULL,
            last_seen_run_id text, premise_key uuid, address_key uuid
        ) PARTITION BY LIST (source_id);
        CREATE TABLE {schema}.ov_leaf_a PARTITION OF {schema}.provider_directory_address_overlay FOR VALUES IN ('s_a');
        CREATE TABLE {schema}.ov_leaf_b PARTITION OF {schema}.provider_directory_address_overlay FOR VALUES IN ('O''Hare');
        CREATE TABLE {schema}.ov_leaf_c PARTITION OF {schema}.provider_directory_address_overlay FOR VALUES IN ('s_c');
        CREATE TABLE {schema}.ov_leaf_d PARTITION OF {schema}.provider_directory_address_overlay FOR VALUES IN ('s_d');
    """)


async def _seed_partitioned_sharded_metadata(pg_conn: asyncpg.Connection, schema: str) -> None:
    """Seed calibration rows and FHIR sources for the partitioned sharded export test."""
    ver = scoring.SCORING_VERSION
    await pg_conn.executemany(
        f"INSERT INTO {schema}.address_corroboration_source_stats "
        "(channel, parent_key, n_npis, llr_pos, llr_neg, scoring_version, high_rho_peers) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb)",
        [
            ("f", "ORG:PLAN_A", 200, 1.5, -0.4, ver, '{"_family":"ORG:PLAN_A"}'),
            ("f", "ORG:OHARE_PLAN", 200, 1.4, -0.4, ver, '{"_family":"ORG:OHARE_PLAN"}'),
            ("f", "ORG:PLAN_C", 200, 1.3, -0.4, ver, '{"_family":"ORG:PLAN_C"}'),
            ("f", "ORG:PLAN_D", 200, 1.2, -0.4, ver, '{"_family":"ORG:PLAN_D"}'),
        ],
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_source (source_id, org_name) VALUES ($1,$2)",
        [("s_a", "Plan A"), ("O'Hare", "OHare Plan"), ("s_c", "Plan C"), ("s_d", "Plan D")],
    )


async def _setup_partitioned_sharded_schema(pg_conn: asyncpg.Connection, schema: str) -> None:
    """Create and seed a multi-page stage and LIST-partitioned overlay including a quoted source ID."""
    await _create_partitioned_sharded_tables(pg_conn, schema)
    await _seed_partitioned_sharded_metadata(pg_conn, schema)
    stage_rows = [
        (
            f"sh-{idx}",
            2000 + idx,
            "npi",
            "individual",
            f"{100 + idx} Long Boulevard Suite {idx} " + ("X" * 180),
            "94105",
            _uuid(20000 + idx),
            "practice",
            0,
            "CA",
            "street",
        )
        for idx in range(1, 55)
    ]
    for tbl in ("offices_sql", "offices_rust"):
        await pg_conn.executemany(
            f"INSERT INTO {schema}.{tbl} (location_key, npi, entity_type, entity_subtype, first_line, zip5, "
            "address_key, type, address_source_mask, state_code, address_precision, confidence_score) "
            "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,61)",
            stage_rows,
        )
    source_ids = ("s_a", "O'Hare", "s_c", "s_d")
    overlay_rows = [
        (
            2000 + idx,
            f"{100 + idx} Long Boulevard Suite {idx} " + ("X" * 180),
            "94105",
            source_ids[idx % 4],
            _uuid(20000 + idx),
        )
        for idx in range(1, 55)
    ]
    await pg_conn.executemany(
        f"INSERT INTO {schema}.provider_directory_address_overlay "
        "(npi, first_line, postal_code, source_id, address_key) VALUES ($1,$2,$3,$4,$5)",
        overlay_rows,
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.affected_npis VALUES ($1)", [(2000 + idx,) for idx in range(1, 55)]
    )
    await pg_conn.execute(f"ANALYZE {schema}.offices_rust; ANALYZE {schema}.offices_sql;")


@pytest.mark.asyncio
async def test_pinned_rust_partial_sharded_partitioned_export_and_empty_affected(monkeypatch):
    """Exercise multi-page sharded stage, LIST-partitioned quoted leaves, DEFAULT fallback, serial mode, and 0 rows."""
    _require_rust_binary()
    dsn, schema = _dsn(), f"part_shard_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    native = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(native, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_MIN_PAGES", "1")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "4")
    manifests: list[parallel_io.CorroborationExportManifest] = []
    real_export = parallel_io.export_corroboration_inputs_fast

    async def _capture_export(*args, **kwargs):
        manifest = await real_export(*args, **kwargs)
        manifests.append(manifest)
        return manifest

    monkeypatch.setattr(parallel_io, "export_corroboration_inputs_fast", _capture_export)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    avail_by_table = {"provider_directory_address_overlay": True, "provider_directory_source": True}
    try:
        await _setup_partitioned_sharded_schema(pg_conn, schema)
        await _run_sql_and_rust_partial_pair(monkeypatch, native, schema, avail_by_table)
        assert len(manifests[-1].stage_paths) > 1
        assert len(manifests[-1].fhir_paths) > 1
        await _assert_bit_identical_tables(pg_conn, schema)

        # Adding a DEFAULT partition must fall back to a single unsharded FHIR export while keeping exact parity.
        await pg_conn.execute(
            f"CREATE TABLE {schema}.ov_leaf_default PARTITION OF {schema}.provider_directory_address_overlay DEFAULT;"
        )
        await _run_sql_and_rust_partial_pair(monkeypatch, native, schema, avail_by_table)
        assert len(manifests[-1].stage_paths) > 1
        assert len(manifests[-1].fhir_paths) == 1
        await _assert_bit_identical_tables(pg_conn, schema)

        # Serial fallback (EXPORT_WORKERS=1) also matches SQL bit-for-bit.
        monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "1")
        await _run_sql_and_rust_partial_pair(monkeypatch, native, schema, avail_by_table)
        assert len(manifests[-1].stage_paths) == 1 and len(manifests[-1].fhir_paths) == 1
        await _assert_bit_identical_tables(pg_conn, schema)

        # Zero affected NPIs completes cleanly with 0 scored rows and leaves stage untouched.
        monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "4")
        await pg_conn.execute(f"TRUNCATE {schema}.affected_npis")
        rust_zero_ctx = await _run_sql_and_rust_partial_pair(monkeypatch, native, schema, avail_by_table)
        assert rust_zero_ctx["phase_timings"]["entity-address-unified rust v5 payer corroboration"]["rows"] == 0
        await _assert_bit_identical_tables(pg_conn, schema)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


async def _setup_column_privilege_role(pg_conn: asyncpg.Connection, schema: str, role_name: str, password: str) -> None:
    """Create a LOGIN role with column-only SELECT on npi and npi_taxonomy and full access on stage tables."""
    await _create_partial_parity_schema(pg_conn, schema)
    await pg_conn.execute(f"""
        ALTER TABLE {schema}.npi ADD COLUMN secret_col text;
        CREATE TABLE {schema}.npi_taxonomy (
            npi bigint, healthcare_provider_taxonomy_code text,
            healthcare_provider_primary_taxonomy_switch text,
            provider_license_number_state_code text, secret_tax text
        );
        INSERT INTO {schema}.npi VALUES (3001, '2025-01-01', '2025-01-01', 'hidden');
        INSERT INTO {schema}.npi_taxonomy VALUES (3001, '207Q00000X', 'Y', 'CA', 'hidden');
        INSERT INTO {schema}.provider_directory_source (source_id, org_name) VALUES ('s1', 'Col Plan');
        INSERT INTO {schema}.provider_directory_address_overlay (npi, first_line, postal_code, source_id, address_key)
        VALUES (3001, '10 Priv St', '94105', 's1', '{_uuid(30011)}');
        INSERT INTO {schema}.affected_npis VALUES (3001);
        CREATE ROLE "{role_name}" LOGIN NOINHERIT PASSWORD '{password}';
        GRANT USAGE, CREATE ON SCHEMA {schema} TO "{role_name}";
        GRANT SELECT, INSERT, UPDATE, DELETE ON {schema}.offices_sql, {schema}.offices_rust TO "{role_name}";
        GRANT SELECT ON {schema}.affected_npis, {schema}.address_corroboration_source_stats,
                        {schema}.provider_directory_source, {schema}.provider_directory_address_overlay,
                        {schema}.mrf_address_evidence, {schema}.provider_enrollment_hospital,
                        {schema}.registry_issuer_company_assertion, {schema}.company_registry,
                        {schema}.registry_company_group_assertion, {schema}.company_group_registry TO "{role_name}";
        GRANT SELECT (npi, last_update_date, certification_date) ON {schema}.npi TO "{role_name}";
        GRANT SELECT (npi, healthcare_provider_taxonomy_code, healthcare_provider_primary_taxonomy_switch,
                      provider_license_number_state_code) ON {schema}.npi_taxonomy TO "{role_name}";
    """)
    for tbl in ("offices_sql", "offices_rust"):
        await pg_conn.execute(
            f"INSERT INTO {schema}.{tbl} (location_key, npi, entity_type, entity_subtype, first_line, zip5, "
            f"address_key, type, address_source_mask, state_code, address_precision) "
            f"VALUES ('p1', 3001, 'npi', 'individual', '10 Priv St', '94105', '{_uuid(30011)}', 'practice', 0, 'CA', 'street')"
        )


@pytest.mark.asyncio
async def test_pinned_rust_partial_column_only_npi_privileges_and_isolation_gate(monkeypatch):
    """Parallel partial Rust export honors column-only SELECT grants on npi/npi_taxonomy and checks binding callables."""
    _require_rust_binary()
    assert corr_phase._has_isolated_rust_context(SimpleNamespace(acquire_driver=lambda: None)) is False
    dsn, schema = _dsn(), f"part_priv_{uuid4().hex[:10]}"
    role_name, role_pw = f"part_col_{uuid4().hex[:8]}", f"pw_{uuid4().hex[:12]}"
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    role_writer = None
    try:
        await _setup_column_privilege_role(pg_conn, schema, role_name, role_pw)
        role_dsn = make_url(dsn).set(username=role_name, password=role_pw).render_as_string(hide_password=False)
        role_writer = database_for_dsn(role_dsn)
        native = importlib.import_module("process.entity_address_unified")
        monkeypatch.setattr(native, "db", role_writer)
        monkeypatch.setattr(rust_runner, "db", None)
        monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
        monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_MIN_PAGES", "1")
        monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "4")
        avail_by_table = {
            "provider_directory_address_overlay": True,
            "provider_directory_source": True,
            "npi": True,
            "npi_taxonomy": True,
        }
        lock_calls: list[str] = []
        real_acquire_locks = parallel_io._acquire_export_access_share_locks

        async def _spy_acquire_locks(coord_conn, db_schema, stage_table, config, **kwargs):
            lock_calls.append(stage_table)
            await real_acquire_locks(coord_conn, db_schema, stage_table, config, **kwargs)

        monkeypatch.setattr(parallel_io, "_acquire_export_access_share_locks", _spy_acquire_locks)
        rust_ctx_by_key = await _run_sql_and_rust_partial_pair(monkeypatch, native, schema, avail_by_table)
        assert lock_calls == ["offices_rust"]
        assert rust_ctx_by_key["phase_timings"]["entity-address-unified rust v5 payer corroboration"]["rows"] == 1
        await _assert_bit_identical_tables(pg_conn, schema)
    finally:
        if role_writer is not None:
            await role_writer.disconnect()
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.execute(f'DROP ROLE IF EXISTS "{role_name}"')
        await pg_conn.close()


async def _seed_concurrent_truncate_fixture(
    pg_conn: asyncpg.Connection,
    schema: str,
) -> rust_runner.RustCorroborationConfig:
    """Seed one affected NPI and return an overlay-enabled partial export config."""
    await _create_partial_parity_schema(pg_conn, schema)
    await pg_conn.execute(
        f"INSERT INTO {schema}.provider_directory_source (source_id, org_name) VALUES ('s1', 'Plan One');"
        f"INSERT INTO {schema}.offices_rust (location_key, npi, entity_type, entity_subtype, first_line, zip5, "
        f"address_key, type, address_source_mask, state_code, address_precision) "
        f"VALUES ('m1', 4001, 'npi', 'individual', '10 Lock St', '94105', '{_uuid(40011)}', 'practice', 0, 'CA', 'street');"
        f"INSERT INTO {schema}.provider_directory_address_overlay (npi, first_line, postal_code, source_id, address_key) "
        f"VALUES (4001, '10 Lock St', '94105', 's1', '{_uuid(40011)}');"
        f"INSERT INTO {schema}.affected_npis VALUES (4001);"
    )
    return rust_runner.RustCorroborationConfig(
        has_overlay=True,
        has_source=True,
        has_dataset=False,
        has_eligible_column=True,
        has_overlay_premise=True,
        has_mrf_evidence=False,
        has_mrf_year=False,
        has_registry=False,
        has_hospital=False,
        alias_query="SELECT 1::bigint, ''::text, ''::text WHERE false",
        overlay_table="provider_directory_address_overlay",
        affected_group_table="affected_npis",
        source_stats_snapshot_json="[]",
    )


@pytest.mark.asyncio
async def test_export_acquires_locks_before_snapshot_on_concurrent_truncate_reload(tmp_path: Path):
    """Export locks evidence relations before fixing REPEATABLE READ snapshot so concurrent TRUNCATE+reload is visible."""
    dsn, schema = _dsn(), f"part_mvcc_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    pg_url = dsn.replace("postgresql+asyncpg://", "postgresql://", 1)
    pg_conn = await asyncpg.connect(pg_url)
    blocker = await asyncpg.connect(pg_url)
    try:
        cfg = await _seed_concurrent_truncate_fixture(pg_conn, schema)
        # Hold ACCESS EXCLUSIVE via TRUNCATE + reload before export starts; if export took its snapshot before
        # LOCK TABLE, PostgreSQL MVCC would show 0 rows after the blocker commits.
        async with blocker.transaction():
            await blocker.execute(f"TRUNCATE {schema}.provider_directory_address_overlay")
            await blocker.execute(
                f"INSERT INTO {schema}.provider_directory_address_overlay "
                f"(npi, first_line, postal_code, source_id, address_key) "
                f"VALUES (4001, '10 Lock St', '94105', 's1', '{_uuid(40011)}')"
            )
            export_task = asyncio.create_task(
                parallel_io.export_corroboration_inputs_fast(
                    writer, schema, "offices_rust", cfg, rust_runner._fhir_overlay_export_config(cfg), tmp_path
                )
            )
            await asyncio.sleep(0.25)
            assert not export_task.done()
        manifest = await export_task
        assert manifest.fhir_rows == 1
    finally:
        await blocker.close()
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()


def _column_lock_export_config() -> rust_runner.RustCorroborationConfig:
    """Return a partial export config with overlay, npi registry dates, and npi_taxonomy enabled."""
    return rust_runner.RustCorroborationConfig(
        has_overlay=True,
        has_source=True,
        has_dataset=False,
        has_eligible_column=True,
        has_overlay_premise=True,
        has_mrf_evidence=False,
        has_mrf_year=False,
        has_registry=False,
        has_hospital=False,
        has_npi_registry_dates=True,
        has_npi_taxonomy=True,
        alias_query="SELECT 1::bigint, ''::text, ''::text WHERE false",
        overlay_table="provider_directory_address_overlay",
        affected_group_table="affected_npis",
        source_stats_snapshot_json="[]",
    )


@pytest.mark.asyncio
async def test_export_locks_column_only_npi_and_taxonomy_before_snapshot_on_truncate(tmp_path: Path):
    """Column-only role acquires ACCESS SHARE on npi and npi_taxonomy before export snapshot on concurrent TRUNCATE."""
    dsn, schema = _dsn(), f"part_npilock_{uuid4().hex[:10]}"
    role_name, role_pw = f"part_npi_{uuid4().hex[:8]}", f"pw_{uuid4().hex[:12]}"
    pg_url = dsn.replace("postgresql+asyncpg://", "postgresql://", 1)
    pg_conn, blocker, role_writer = await asyncpg.connect(pg_url), await asyncpg.connect(pg_url), None
    try:
        await _setup_column_privilege_role(pg_conn, schema, role_name, role_pw)
        role_dsn = make_url(dsn).set(username=role_name, password=role_pw).render_as_string(hide_password=False)
        role_writer = database_for_dsn(role_dsn)
        cfg = _column_lock_export_config()
        async with blocker.transaction():
            await blocker.execute(f"TRUNCATE {schema}.npi, {schema}.npi_taxonomy")
            await blocker.execute(
                f"INSERT INTO {schema}.npi VALUES (3001, '2026-03-01', '2026-03-01', 'hidden');"
                f"INSERT INTO {schema}.npi_taxonomy VALUES (3001, '207Q00000X', 'Y', 'TX', 'hidden');"
            )
            export_task = asyncio.create_task(
                parallel_io.export_corroboration_inputs_fast(
                    role_writer, schema, "offices_rust", cfg, rust_runner._fhir_overlay_export_config(cfg), tmp_path
                )
            )
            await asyncio.sleep(0.25)
            assert not export_task.done()
        manifest = await export_task
        assert "2026-03-01" in manifest.stage_paths[0].read_text(encoding="utf-8")
        assert manifest.npi_taxonomy_path is not None
        assert manifest.npi_taxonomy_path.read_text(encoding="utf-8") == "3001\tf\tTX\n"
    finally:
        if role_writer is not None:
            await role_writer.disconnect()
        await blocker.close()
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.execute(f'DROP ROLE IF EXISTS "{role_name}"')
        await pg_conn.close()


@pytest.mark.asyncio
async def test_column_scoped_locks_fail_closed_when_pool_exhausted():
    """Fail closed if column-only npi/npi_taxonomy locks need a spare connection that the pool cannot provide."""
    from contextlib import AsyncExitStack

    exhausted_pool = SimpleNamespace(size=lambda: 1, _max_overflow=0, checkedout=lambda: 1)
    exhausted_db = SimpleNamespace(engine=SimpleNamespace(pool=exhausted_pool))
    async with AsyncExitStack() as lock_stack:
        with pytest.raises(RuntimeError, match="no spare pool connection"):
            await parallel_io._hold_column_scoped_locks(
                lock_stack,
                exhausted_db,
                "mrf",
                [("npi", "npi, last_update_date, certification_date")],
            )
