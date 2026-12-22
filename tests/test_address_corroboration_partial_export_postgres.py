# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL sharded export, partition-pruning, empty-affected, and column-privilege partial Rust tests."""

from __future__ import annotations

import asyncio
import importlib
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any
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


def test_mrf_export_jobs_keep_zero_parallel_workers_and_reduced_archive_join(tmp_path: Path):
    """MRF COPY jobs stay serial-gather (512MB work_mem), honor strategy flags, and filter same-key archive rows."""
    mrf_sql = scoring.copy_mrf_evidence_export_sql("mrf", archive_table="address_archive_v2")
    assert "arch.premise_key IS NOT NULL AND arch.premise_key <> arch.address_key" in mrf_sql
    obs = scoring.mrf_observations(
        "mrf",
        scoring.MrfCorroborationSqlConfig(
            shards=4,
            has_registry_tables=False,
            has_year_column=True,
            affected_group_table="aff_tbl",
            archive_table="address_archive_v2",
        ),
    )
    assert "arch.premise_key IS NOT NULL AND arch.premise_key <> arch.address_key" in obs.relations

    overlay_cfg = scoring.FhirOverlayExportConfig(
        has_dataset_table=False, has_source_table=False, has_overlay_premise_key=False
    )
    ranges_by_stream = {"stage": [(None, 10), (10, None)], "fhir": [(None, None)], "mrf": [(None, None)]}
    for aff_tbl, precompute, exp_hash, exp_idx in (
        (None, parallel_io._CoordinatorPrecompute(None, "integer", None), True, False),
        ("aff_tbl", parallel_io._CoordinatorPrecompute(None, "integer", None, True, False), True, False),
        ("aff_tbl", parallel_io._CoordinatorPrecompute(None, "integer", None, False, True), False, True),
    ):
        cfg = rust_runner.RustCorroborationConfig(
            has_overlay=False,
            has_source=False,
            has_dataset=False,
            has_eligible_column=False,
            has_overlay_premise=False,
            has_mrf_evidence=True,
            has_mrf_year=False,
            has_registry=False,
            has_hospital=False,
            alias_query="SELECT 1::bigint, ''::text, ''::text WHERE false",
            overlay_table="provider_directory_address_overlay",
            affected_group_table=aff_tbl,
            archive_table="address_archive_v2",
        )
        ctx = parallel_io._ShardedJobContext("mrf", "stage_tbl", cfg, overlay_cfg, precompute, tmp_path)
        jobs, _ = parallel_io._build_sharded_jobs(ctx, ranges_by_stream, alias_parallel_workers=4)
        mrf_jobs = [job for job in jobs if job.stream_name == "mrf"]
        assert len(mrf_jobs) == 1
        assert mrf_jobs[0].parallel_workers == 0
        assert (mrf_jobs[0].force_hash_join, mrf_jobs[0].prefer_index_scan) == (exp_hash, exp_idx)
        assert jobs[0].stream_name == "aliases" and jobs[0].parallel_workers == 4


_INDEXED_BY_GUC: dict[str, str] = {
    "enable_nestloop": "on",
    "enable_mergejoin": "on",
    "enable_seqscan": "off",
    "gather": "0",
    "work_mem": "512MB",
}
_HASH_BY_GUC: dict[str, str] = {
    "enable_nestloop": "off",
    "enable_mergejoin": "off",
    "enable_seqscan": "on",
    "gather": "0",
    "work_mem": "512MB",
}
_DEFAULT_BY_GUC: dict[str, str] = {
    "enable_nestloop": "on",
    "enable_mergejoin": "on",
    "enable_seqscan": "on",
    "gather": "0",
    "work_mem": "512MB",
}


@pytest.mark.asyncio
async def test_run_export_job_applies_and_restores_planner_settings(tmp_path: Path):
    """Verify _run_export_job applies and restores planner GUCs in exact order around COPY."""

    class _FakeCopyConn:
        def __init__(self) -> None:
            self.executed_steps: list[str] = []

        async def execute(self, statement: str) -> None:
            self.executed_steps.append(statement)

        async def copy_from_query(self, query: str, *, output: str, **copy_kwargs: Any) -> str:
            self.executed_steps.append(f"COPY:{copy_kwargs['format']}:{Path(output).name}")
            return "COPY 7"

    for force_hash, prefer_index, expected_steps in (
        (
            True,
            False,
            [
                "SET LOCAL enable_mergejoin = off",
                "SET LOCAL enable_nestloop = off",
                "COPY:text:mrf.tsv",
                "SET LOCAL enable_mergejoin TO DEFAULT",
                "SET LOCAL enable_nestloop TO DEFAULT",
            ],
        ),
        (
            False,
            True,
            [
                "SET LOCAL enable_seqscan = off",
                "COPY:text:mrf.tsv",
                "SET LOCAL enable_seqscan TO DEFAULT",
            ],
        ),
        (False, False, ["COPY:text:mrf.tsv"]),
    ):
        fake_conn = _FakeCopyConn()
        job = parallel_io._ExportJob(
            "mrf",
            tmp_path / "mrf.tsv",
            "SELECT 1",
            force_hash_join=force_hash,
            prefer_index_scan=prefer_index,
        )
        stream_name, copied_count = await parallel_io._run_export_job(fake_conn, job)
        assert (stream_name, copied_count) == ("mrf", 7)
        assert fake_conn.executed_steps == expected_steps


def _padded_partial_mrf_rows() -> list[tuple]:
    """Return affected MRF evidence rows interleaved with filler rows so affected rows span multiple CTID shards."""
    affected_mrf_rows = (
        (5001, "UNPARSEABLE BLDG", None, None, "iss1", "MRF PLAN", None, _uuid(50019)),
        (5002, "UNPARSEABLE BLDG", None, None, "iss1", "MRF PLAN", None, _uuid(50021)),
        (5003, "UNPARSEABLE BLDG", None, None, "iss1", "MRF PLAN", None, _uuid(50031)),
        (5004, "UNPARSEABLE BLDG", None, None, "iss1", "MRF PLAN", None, _uuid(50041)),
    )
    mrf_rows: list[tuple] = []
    for slot, target_row in enumerate(affected_mrf_rows):
        mrf_rows.append(target_row)
        mrf_rows.extend(
            (
                6000 + slot * 15 + pad_idx,
                f"PAD {slot}-{pad_idx} " + ("Z" * 180),
                None,
                "94105",
                "iss1",
                "MRF PLAN",
                None,
                _uuid(60000 + slot * 15 + pad_idx),
            )
            for pad_idx in range(15)
        )
    return mrf_rows


async def _setup_partial_mrf_archive_schema(pg_conn: asyncpg.Connection, schema: str) -> None:
    """Seed multi-page MRF evidence (with affected rows spread across shards) and archive_v2 fallback cases."""
    await _create_partial_parity_schema(pg_conn, schema)
    await pg_conn.execute(f"""
        DROP TABLE {schema}.mrf_address_evidence;
        CREATE TABLE {schema}.mrf_address_evidence (
            npi bigint, first_line text, second_line text, postal_code text, issuer_id text, issuer_name text,
            source_url text, type text DEFAULT 'practice', address_key uuid, year int DEFAULT 2026
        ) WITH (fillfactor = 10);
        CREATE INDEX mrf_addr_npi_idx ON {schema}.mrf_address_evidence (npi, type);
        CREATE INDEX aff_npi_idx ON {schema}.affected_npis (entity_npi);
        CREATE TABLE {schema}.address_archive_v2 (
            address_key uuid PRIMARY KEY, premise_key uuid, merged_into uuid
        );
        INSERT INTO {schema}.address_corroboration_source_stats
            (channel, parent_key, n_npis, llr_pos, llr_neg, scoring_version, high_rho_peers)
        VALUES ('m', 'ORG:MRF_PLAN', 300, 1.6, -0.5, {scoring.SCORING_VERSION}, '{{"_family":"ORG:MRF_PLAN"}}'::jsonb);
    """)
    shared_premise = _uuid(90001)
    stage_cases = (
        ("mrf-diff", 5001, shared_premise, _uuid(50011)),
        ("mrf-eq", 5002, _uuid(50021), _uuid(50021)),
        ("mrf-null", 5003, None, _uuid(50031)),
        ("mrf-miss", 5004, None, _uuid(50041)),
    )
    for tbl in ("offices_sql", "offices_rust"):
        await pg_conn.executemany(
            f"INSERT INTO {schema}.{tbl} (location_key, npi, entity_type, entity_subtype, first_line, zip5, "
            "premise_key, address_key, type, address_source_mask, state_code, address_precision, confidence_score) "
            "VALUES ($1,$2,'npi','individual','UNPARSEABLE BLDG',NULL,$3,$4,'practice',0,'CA','street',55)",
            stage_cases,
        )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.address_archive_v2 (address_key, premise_key) VALUES ($1, $2)",
        [(_uuid(50019), shared_premise), (_uuid(50021), _uuid(50021)), (_uuid(50031), None)],
    )
    await pg_conn.executemany(
        f"INSERT INTO {schema}.mrf_address_evidence "
        "(npi, first_line, second_line, postal_code, issuer_id, issuer_name, source_url, address_key) "
        "VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
        _padded_partial_mrf_rows(),
    )
    await pg_conn.execute(f"ANALYZE {schema}.mrf_address_evidence; ANALYZE {schema}.address_archive_v2;")


async def _assert_archive_filter_pushed_in_plan(pg_conn: asyncpg.Connection, mrf_query: str) -> None:
    """Confirm PostgreSQL pushes the archive same-key filter into address_archive_v2 under sharded hash settings."""
    import json

    async with pg_conn.transaction():
        await pg_conn.execute("SET LOCAL enable_mergejoin = off")
        await pg_conn.execute("SET LOCAL enable_nestloop = off")
        await pg_conn.execute("SET LOCAL max_parallel_workers_per_gather = 0")
        plan_raw = await pg_conn.fetchval(f"EXPLAIN (FORMAT JSON, COSTS OFF) {mrf_query}")
    plan = json.loads(plan_raw) if isinstance(plan_raw, str) else plan_raw
    pending_nodes = [plan[0]["Plan"]]
    arch_filters: list[str] = []
    while pending_nodes:
        node = pending_nodes.pop()
        if node.get("Relation Name") == "address_archive_v2":
            arch_filters.append(str(node.get("Filter") or ""))
        pending_nodes.extend(node.get("Plans") or ())
    assert arch_filters and any("premise_key" in flt and "address_key" in flt for flt in arch_filters), plan


class _ObservingConnProxy:
    """Delegate asyncpg driver calls while capturing live PostgreSQL GUCs inside copy_from_query."""

    def __init__(self, inner_conn: Any, captured_by_guc: dict[str, str]) -> None:
        self._inner_conn = inner_conn
        self._captured_by_guc = captured_by_guc

    def __getattr__(self, attr_name: str) -> Any:
        return getattr(self._inner_conn, attr_name)

    async def copy_from_query(self, query: str, *, output: str, **copy_kwargs: Any) -> str:
        self._captured_by_guc["enable_nestloop"] = str(await self._inner_conn.fetchval("SHOW enable_nestloop"))
        self._captured_by_guc["enable_mergejoin"] = str(await self._inner_conn.fetchval("SHOW enable_mergejoin"))
        self._captured_by_guc["enable_seqscan"] = str(await self._inner_conn.fetchval("SHOW enable_seqscan"))
        self._captured_by_guc["gather"] = str(await self._inner_conn.fetchval("SHOW max_parallel_workers_per_gather"))
        self._captured_by_guc["work_mem"] = str(await self._inner_conn.fetchval("SHOW work_mem"))
        return await self._inner_conn.copy_from_query(query, output=output, **copy_kwargs)


async def _run_and_record_mrf_job(
    raw_conn: Any,
    job: parallel_io._ExportJob,
    real_run_job: Any,
    mrf_observations: list[dict[str, Any]],
) -> tuple[str, int]:
    """Capture live PostgreSQL GUCs inside copy_from_query and verify restoration afterward."""
    if job.stream_name != "mrf":
        return await real_run_job(raw_conn, job)

    live_by_guc: dict[str, str] = {}
    proxy_conn = _ObservingConnProxy(raw_conn, live_by_guc)
    copy_outcome = await real_run_job(proxy_conn, job)
    assert str(await raw_conn.fetchval("SHOW enable_nestloop")) == "on"
    assert str(await raw_conn.fetchval("SHOW enable_mergejoin")) == "on"
    assert str(await raw_conn.fetchval("SHOW enable_seqscan")) == "on"
    mrf_observations.append({"query": job.query, "gucs": live_by_guc, "rows": copy_outcome[1]})
    return copy_outcome


async def _exercise_partial_mrf_threshold_modes(
    monkeypatch,
    eau_module,
    pg_conn: asyncpg.Connection,
    schema: str,
    manifests: list[parallel_io.CorroborationExportManifest],
    mrf_observations: list[dict[str, Any]],
) -> None:
    """Verify below-threshold, at-threshold (sharded across CTIDs), and serial fallback regimes."""
    avail_by_table = {"mrf_address_evidence": True, "address_archive_v2": True}
    await pg_conn.executemany(
        f"INSERT INTO {schema}.affected_npis VALUES ($1)",
        [(5001,), (5001,), (5002,), (5003,), (None,), (None,)],
    )
    await _run_sql_and_rust_partial_pair(monkeypatch, eau_module, schema, avail_by_table)
    assert len(manifests[-1].mrf_paths) == 1 and manifests[-1].mrf_rows == 3
    assert [obs["gucs"] for obs in mrf_observations] == [_INDEXED_BY_GUC]
    await _assert_bit_identical_tables(pg_conn, schema)
    matched_rows = await pg_conn.fetch(
        f"SELECT location_key, distinct_mrf_only_payer_count FROM {schema}.offices_rust ORDER BY location_key"
    )
    assert {score_rec["location_key"]: score_rec["distinct_mrf_only_payer_count"] for score_rec in matched_rows} == {
        "mrf-diff": 1,
        "mrf-eq": 1,
        "mrf-miss": None,
        "mrf-null": 1,
    }

    mrf_observations.clear()
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "1")
    await _run_sql_and_rust_partial_pair(monkeypatch, eau_module, schema, avail_by_table)
    assert len(manifests[-1].mrf_paths) == 1 and manifests[-1].mrf_rows == 3
    assert [obs["gucs"] for obs in mrf_observations] == [_INDEXED_BY_GUC]
    await _assert_bit_identical_tables(pg_conn, schema)

    mrf_observations.clear()
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "4")
    await pg_conn.execute(f"INSERT INTO {schema}.affected_npis VALUES (5004)")
    await _run_sql_and_rust_partial_pair(monkeypatch, eau_module, schema, avail_by_table)
    assert len(manifests[-1].mrf_paths) > 1 and manifests[-1].mrf_rows == 4
    assert sum(1 for obs in mrf_observations if obs["rows"] > 0) > 1
    assert all(obs["gucs"] == _HASH_BY_GUC for obs in mrf_observations)
    await _assert_archive_filter_pushed_in_plan(pg_conn, mrf_observations[0]["query"])
    await _assert_bit_identical_tables(pg_conn, schema)
    assert (
        await pg_conn.fetchval(
            f"SELECT distinct_mrf_only_payer_count FROM {schema}.offices_rust WHERE location_key = 'mrf-miss'"
        )
        == 1
    )

    mrf_observations.clear()
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "1")
    await _run_sql_and_rust_partial_pair(monkeypatch, eau_module, schema, avail_by_table)
    assert len(manifests[-1].mrf_paths) == 1 and manifests[-1].mrf_rows == 4
    assert [obs["gucs"] for obs in mrf_observations] == [_HASH_BY_GUC]
    await _assert_bit_identical_tables(pg_conn, schema)


async def _exercise_partial_mrf_edge_modes(
    monkeypatch,
    eau_module,
    pg_conn: asyncpg.Connection,
    schema: str,
    manifests: list[parallel_io.CorroborationExportManifest],
    mrf_observations: list[dict[str, Any]],
) -> None:
    """Verify small-table, missing-NPI-index, and empty-scope partial MRF fallback regimes."""
    avail_by_table = {"mrf_address_evidence": True, "address_archive_v2": True}

    mrf_observations.clear()
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "4")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_PARTIAL_MRF_SHARD_MIN_NPIS", "10")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_MIN_PAGES", "100000")
    await _run_sql_and_rust_partial_pair(monkeypatch, eau_module, schema, avail_by_table)
    assert len(manifests[-1].mrf_paths) == 1 and manifests[-1].mrf_rows == 4
    assert [obs["gucs"] for obs in mrf_observations] == [_DEFAULT_BY_GUC]
    await _assert_bit_identical_tables(pg_conn, schema)

    mrf_observations.clear()
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_MIN_PAGES", "1")
    await pg_conn.execute(f"DROP INDEX {schema}.mrf_addr_npi_idx")
    await _run_sql_and_rust_partial_pair(monkeypatch, eau_module, schema, avail_by_table)
    assert len(manifests[-1].mrf_paths) > 1 and manifests[-1].mrf_rows == 4
    assert all(obs["gucs"] == _HASH_BY_GUC for obs in mrf_observations)
    await _assert_bit_identical_tables(pg_conn, schema)

    mrf_observations.clear()
    await pg_conn.execute(f"CREATE INDEX mrf_addr_npi_idx ON {schema}.mrf_address_evidence (npi, type)")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_PARTIAL_MRF_SHARD_MIN_NPIS", "1")
    await pg_conn.execute(f"TRUNCATE {schema}.affected_npis")
    await _run_sql_and_rust_partial_pair(monkeypatch, eau_module, schema, avail_by_table)
    assert len(manifests[-1].mrf_paths) == 1 and manifests[-1].mrf_rows == 0
    await _assert_bit_identical_tables(pg_conn, schema)


@pytest.mark.asyncio
async def test_partial_mrf_adaptive_sharding_archive_filter_and_serial_fallback(monkeypatch):
    """Exercise partial MRF distinct-NPI gating, archive premise filter parity, serial fallback, and edge regimes."""
    _require_rust_binary()
    dsn, schema = _dsn(), f"part_mrf_{uuid4().hex[:10]}"
    writer = database_for_dsn(dsn)
    eau_module = importlib.import_module("process.entity_address_unified")
    monkeypatch.setattr(eau_module, "db", writer)
    monkeypatch.setattr(rust_runner, "db", None)
    monkeypatch.setattr(candidate_preparation, "semantic_as_of_date", lambda: _PINNED_AS_OF, raising=False)
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_MIN_PAGES", "1")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_EXPORT_WORKERS", "4")
    monkeypatch.setenv("HLTHPRT_ADDRESS_CORROBORATION_PARTIAL_MRF_SHARD_MIN_NPIS", "4")

    manifests: list[parallel_io.CorroborationExportManifest] = []
    mrf_observations: list[dict[str, Any]] = []
    real_export = parallel_io.export_corroboration_inputs_fast
    real_run_job = parallel_io._run_export_job

    async def _capture_export(*args, **kwargs):
        manifest = await real_export(*args, **kwargs)
        manifests.append(manifest)
        return manifest

    async def _capture_job(raw_conn, job):
        return await _run_and_record_mrf_job(raw_conn, job, real_run_job, mrf_observations)

    monkeypatch.setattr(parallel_io, "export_corroboration_inputs_fast", _capture_export)
    monkeypatch.setattr(parallel_io, "_run_export_job", _capture_job)
    pg_conn = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://", 1))
    try:
        await _setup_partial_mrf_archive_schema(pg_conn, schema)
        await _exercise_partial_mrf_threshold_modes(
            monkeypatch, eau_module, pg_conn, schema, manifests, mrf_observations
        )
        await _exercise_partial_mrf_edge_modes(monkeypatch, eau_module, pg_conn, schema, manifests, mrf_observations)
    finally:
        await pg_conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await pg_conn.close()
        await writer.disconnect()
