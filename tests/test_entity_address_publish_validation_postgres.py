# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and PostgreSQL tests for planner-guarded, single-pass publish integrity validation."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
from dataclasses import dataclass
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import MetaData, text

from db.models.entity_address_unified import EntityAddressUnified
from process import entity_address_cutover_contract as cutover_contract
from process import entity_address_publish_validation as publish_validation
from process.ext import address_alias_sql
from process.provider_directory_profile_temp_limit import require_temp_file_limit_capability
from tests.provider_directory_address_overlay_alias_fast_pg_support import _EVIDENCE_MATCH_FN_SQL_TEMPLATE
from tests.ptg2_v4_stale_metadata_postgres_support import database_for_dsn
from tests.test_entity_address_snapshot_stage_postgres import _native_test_connection

native = importlib.import_module("process.entity_address_unified")


@dataclass(frozen=True)
class _StageRowSpec:
    location_key: str
    address_key: str | None
    row_type: str = "practice"
    base_address_version: str = "v1:alias:0"
    archive_identity_version: str | None = "v2"
    lat: Any = Decimal("30.26720000")
    lon: Any = Decimal("-97.74310000")
    first_line: str = "100 Main St"
    address_sources: tuple[str, ...] = ("npi",)


def _resolve_test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN", "").strip()
    if dsn:
        return dsn
    native_dsn, _ = _native_test_connection()
    return native_dsn


async def _connect_test_schema(monkeypatch: pytest.MonkeyPatch):
    database = database_for_dsn(_resolve_test_dsn())
    schema = f"test_pub_val_{uuid4().hex[:10]}"
    await database.status(f"CREATE SCHEMA {schema}")
    monkeypatch.setattr(native, "db", database)
    return database, schema


async def _create_stage_and_alias_tables(
    database: Any,
    schema: str,
    stage_table: str,
    *,
    with_stage_address_index: bool = True,
    with_alias_kind: bool = True,
) -> None:
    local_meta = MetaData()
    stage_copy = EntityAddressUnified.__table__.to_metadata(local_meta, schema=schema, name=stage_table)
    async with database.engine.begin() as conn:
        await conn.execute(text(f"SET search_path TO {schema}, public"))
        await conn.run_sync(stage_copy.create)
    if with_stage_address_index:
        await database.status(f'CREATE INDEX ON "{schema}"."{stage_table}" (address_key)')
    kind_col = ", alias_kind varchar" if with_alias_kind else ""
    await database.status(
        f'CREATE TABLE IF NOT EXISTS "{schema}"."address_alias_v1" ('
        f"alias_id bigserial PRIMARY KEY, source_address_key uuid NOT NULL, target_address_key uuid NOT NULL, "
        f"revoked_at timestamptz{kind_col})"
    )
    await database.status(
        "CREATE UNIQUE INDEX IF NOT EXISTS address_alias_v1_active_src_idx "
        f'ON "{schema}"."address_alias_v1" (source_address_key) WHERE revoked_at IS NULL'
    )
    await database.status(
        f'CREATE TABLE IF NOT EXISTS "{schema}"."address_alias_state_v1" ('
        "singleton boolean PRIMARY KEY, schema_version integer NOT NULL, "
        "active_ruleset_version varchar NOT NULL, generation bigint NOT NULL)"
    )
    await database.status(
        f'INSERT INTO "{schema}"."address_alias_state_v1" '
        "(singleton, schema_version, active_ruleset_version, generation) "
        f"VALUES (TRUE, {address_alias_sql.ADDRESS_ALIAS_SCHEMA_VERSION}, "
        f"{address_alias_sql.ADDRESS_ALIAS_RULESET_VERSION}, 0) ON CONFLICT (singleton) DO NOTHING"
    )


async def _create_archive_table(
    database: Any,
    schema: str,
    archive_table: str = "address_archive_v2",
    *,
    with_primary_key: bool = True,
) -> None:
    pk_clause = " PRIMARY KEY" if with_primary_key else ""
    await database.status(
        f'CREATE TABLE "{schema}"."{archive_table}" ('
        f"address_key uuid{pk_clause}, merged_into uuid, lat numeric(11, 8), long numeric(11, 8), "
        "identity_version integer, first_line text, second_line text, city_name text, state_name text, "
        "postal_code text, country_code varchar)"
    )


async def _install_test_evidence_fn(database: Any, schema: str) -> None:
    await database.status(_EVIDENCE_MATCH_FN_SQL_TEMPLATE.format(qschema=f'"{schema}"'))


async def _insert_stage_row(database: Any, schema: str, stage_table: str, spec: _StageRowSpec) -> None:
    await database.status(
        f'INSERT INTO "{schema}"."{stage_table}" ('
        "entity_type, entity_id, npi, location_key, checksum, type, "
        "taxonomy_array, plans_network_array, procedures_array, medications_array, "
        "address_key, base_address_version, archive_identity_version, lat, long, "
        "first_line, city_name, state_name, postal_code, address_sources"
        ") VALUES ("
        "'npi', '1000000001', 1000000001, :loc_key, 1, :row_type, "
        "ARRAY[1], ARRAY[2], ARRAY[3], ARRAY[4], "
        "CAST(:addr_key AS uuid), :base_ver, :arch_ver, :lat, :lon, "
        ":first_line, 'Austin', 'TX', '78701', :sources)",
        loc_key=spec.location_key,
        row_type=spec.row_type,
        addr_key=spec.address_key,
        base_ver=spec.base_address_version,
        arch_ver=spec.archive_identity_version,
        lat=spec.lat,
        lon=spec.lon,
        first_line=spec.first_line,
        sources=list(spec.address_sources),
    )


async def _insert_archive_row(
    database: Any,
    schema: str,
    archive_table: str,
    *,
    address_key: str,
    merged_into: str | None = None,
    lat: Any = Decimal("30.26720000"),
    lon: Any = Decimal("-97.74310000"),
    identity_version: int | None = 2,
) -> None:
    await database.status(
        f'INSERT INTO "{schema}"."{archive_table}" ('
        "address_key, merged_into, lat, long, identity_version, first_line, city_name, state_name, postal_code, country_code"
        ") VALUES (CAST(:addr_key AS uuid), CAST(:merged_into AS uuid), :lat, :lon, :id_ver, "
        "'100 Main St', 'Austin', 'TX', '78701', 'US')",
        addr_key=address_key,
        merged_into=merged_into,
        lat=lat,
        lon=lon,
        id_ver=identity_version,
    )


async def _legacy_stage_counts(
    database: Any,
    schema: str,
    stage_table: str,
    expected_base_version: str,
) -> dict[str, int]:
    arch_ver = native.ARCHIVE_IDENTITY_VERSION
    return {
        "stale_alias_generation_rows": int(
            await database.scalar(
                f"SELECT COUNT(*) FROM {schema}.{stage_table} WHERE base_address_version IS DISTINCT FROM :ver",
                ver=expected_base_version,
            )
            or 0
        ),
        "practice_null_address_key_rows": int(
            await database.scalar(
                f"SELECT COUNT(*) FROM {schema}.{stage_table} WHERE type = 'practice' AND address_key IS NULL"
            )
            or 0
        ),
        "fallback_archive_identity_mismatch_rows": int(
            await database.scalar(
                f"SELECT COUNT(*) FROM {schema}.{stage_table} "
                f"WHERE address_key IS NULL AND COALESCE(archive_identity_version, '') <> '{arch_ver}'"
            )
            or 0
        ),
        "invalid_coordinate_rows": int(
            await database.scalar(
                f"SELECT COUNT(*) FROM {schema}.{stage_table} WHERE {native._coordinate_invalid_sql('')}"
            )
            or 0
        ),
    }


async def _legacy_archive_counts(
    database: Any,
    schema: str,
    stage_table: str,
    archive_table: str,
) -> dict[str, int]:
    eps = native.ARCHIVE_COORDINATE_EPSILON_DEGREES
    return {
        "unresolved_merged_into_rows": int(
            await database.scalar(
                f"SELECT COUNT(*) FROM {schema}.{stage_table} AS t JOIN {schema}.{archive_table} AS a "
                "ON a.address_key = t.address_key WHERE t.address_key IS NOT NULL AND a.merged_into IS NOT NULL"
            )
            or 0
        ),
        "archive_coordinate_mismatch_rows": int(
            await database.scalar(
                f"SELECT COUNT(*) FROM {schema}.{stage_table} AS t JOIN {schema}.{archive_table} AS a "
                "ON a.address_key = t.address_key AND a.merged_into IS NULL "
                "WHERE t.address_key IS NOT NULL AND a.lat IS NOT NULL AND a.long IS NOT NULL "
                f"AND (t.lat IS NULL OR t.long IS NULL OR ABS(t.lat - a.lat) > {eps} OR ABS(t.long - a.long) > {eps})"
            )
            or 0
        ),
        "archive_missing_coordinate_rows": int(
            await database.scalar(
                f"SELECT COUNT(*) FROM {schema}.{stage_table} AS t JOIN {schema}.{archive_table} AS a "
                "ON a.address_key = t.address_key AND a.merged_into IS NULL "
                "WHERE t.address_key IS NOT NULL AND (a.lat IS NULL OR a.long IS NULL)"
            )
            or 0
        ),
        "missing_archive_address_key_rows": int(
            await database.scalar(
                f"SELECT COUNT(*) FROM {schema}.{stage_table} AS t WHERE t.address_key IS NOT NULL "
                f"AND NOT EXISTS (SELECT 1 FROM {schema}.{archive_table} AS a "
                "WHERE a.address_key = t.address_key AND a.merged_into IS NULL)"
            )
            or 0
        ),
        "archive_identity_mismatch_rows": int(
            await database.scalar(
                f"SELECT COUNT(*) FROM {schema}.{stage_table} AS t JOIN {schema}.{archive_table} AS a "
                "ON a.address_key = t.address_key AND a.merged_into IS NULL "
                "WHERE t.address_key IS NOT NULL "
                "AND COALESCE(t.archive_identity_version, '') IS DISTINCT FROM ('v' || COALESCE(a.identity_version, 2)::text)"
            )
            or 0
        ),
    }


async def _legacy_reference_counts(
    database: Any,
    schema: str,
    stage_table: str,
    archive_table: str,
    expected_base_version: str,
) -> dict[str, int]:
    """Compute reference counts via the legacy separate SQL queries for differential parity."""
    return {
        **(await _legacy_stage_counts(database, schema, stage_table, expected_base_version)),
        **(await _legacy_archive_counts(database, schema, stage_table, archive_table)),
    }


def _collect_plan_nodes(node: dict[str, Any]) -> list[dict[str, Any]]:
    nodes = [node]
    for child in node.get("Plans", []):
        nodes.extend(_collect_plan_nodes(child))
    return nodes


def test_residual_nestloop_eligibility_and_join_settings():
    """Nested-loop eligibility enforces alias_kind/archive index; archive join settings protect views."""
    all_ready = publish_validation.ValidationCapabilities(True, True, True, True, True, 50_000, True)
    missing_alias_kind = publish_validation.ValidationCapabilities(True, False, True, True, True, 50_000, True)
    view_archive = publish_validation.ValidationCapabilities(True, True, True, False, False, 50_000, True)
    no_fn_view_archive = publish_validation.ValidationCapabilities(False, True, True, False, False, 50_000, True)
    unbounded_aliases = publish_validation.ValidationCapabilities(True, True, True, True, True, 50_000, False)
    unindexed_stage = publish_validation.ValidationCapabilities(False, True, False, True, True, 50_000, True)
    view_on_view = publish_validation.ValidationCapabilities(True, True, False, False, False, 0, True)

    assert publish_validation.can_use_residual_nestloop(all_ready) is True
    assert publish_validation.can_use_residual_nestloop(missing_alias_kind) is False
    assert publish_validation.can_use_residual_nestloop(view_archive) is False
    assert publish_validation.can_use_residual_nestloop(no_fn_view_archive) is True
    assert publish_validation.can_use_residual_nestloop(unbounded_aliases) is False
    assert publish_validation.can_use_residual_nestloop(unindexed_stage) is False

    view_join_map = dict(publish_validation._archive_join_enable_settings(view_on_view))
    assert view_join_map == {"enable_mergejoin": "off", "enable_hashjoin": "on", "enable_nestloop": "off"}
    small_indexed_map = dict(
        publish_validation._archive_join_enable_settings(
            publish_validation.ValidationCapabilities(True, True, True, True, True, 10, True)
        )
    )
    assert small_indexed_map == {"enable_mergejoin": "off", "enable_hashjoin": "on"}

    nl_sql = publish_validation.build_residual_alias_mode_sql("SELECT 1;", mode="nestloop")
    hash_sql = publish_validation.build_residual_alias_mode_sql("SELECT 1;", mode="hash")
    assert nl_sql != hash_sql and "residual_alias_mode:nestloop" in nl_sql and "residual_alias_mode:hash" in hash_sql
    assert publish_validation._alias_relation_ref("Mixed") == '"Mixed"."address_alias_v1"'


@pytest.mark.asyncio
async def test_validation_operations_cancels_and_drains_siblings():
    """A failing unbound validation operation cancels and drains active sibling tasks before raising."""
    started = asyncio.Event()
    drained = asyncio.Event()

    async def _failing() -> int:
        await started.wait()
        raise RuntimeError("boom_validation")

    async def _slow_sibling() -> int:
        started.set()
        try:
            await asyncio.sleep(30)
            return 1
        except asyncio.CancelledError:
            drained.set()
            raise

    with pytest.raises(RuntimeError, match="boom_validation"):
        await cutover_contract.run_publish_validation_operations(SimpleNamespace(), _failing, _slow_sibling)
    assert drained.is_set() is True


async def _seed_differential_parity_fixture(
    database: Any,
    schema: str,
    stage_table: str,
    expected_ver: str,
) -> None:
    """Seed stage and archive rows covering redirects, NULLs, NaN, epsilon, and version mismatches."""
    k_ok = str(uuid4())
    k_eps_in = str(uuid4())
    k_eps_out = str(uuid4())
    k_nocoord = str(uuid4())
    k_redirect = str(uuid4())
    k_missing = str(uuid4())
    k_id_mis = str(uuid4())
    k_nan = str(uuid4())
    for key, kw in (
        (k_ok, {}),
        (k_eps_in, {}),
        (k_eps_out, {}),
        (k_nocoord, {"lat": None, "lon": None}),
        (k_redirect, {"merged_into": k_ok}),
        (k_id_mis, {"identity_version": None}),
        (k_nan, {}),
    ):
        await _insert_archive_row(database, schema, "address_archive_v2", address_key=key, **kw)
    stage_specs = (
        _StageRowSpec("l_ok", k_ok, base_address_version=expected_ver),
        _StageRowSpec("l_eps_in", k_eps_in, base_address_version=expected_ver, lat=Decimal("30.26720010")),
        _StageRowSpec("l_eps_out", k_eps_out, base_address_version=expected_ver, lat=Decimal("30.26720020")),
        _StageRowSpec("l_nocoord", k_nocoord, base_address_version=expected_ver),
        _StageRowSpec("l_redirect", k_redirect, base_address_version=expected_ver),
        _StageRowSpec("l_missing", k_missing, base_address_version="stale_ver", archive_identity_version="v1"),
        _StageRowSpec("l_id_mis", k_id_mis, base_address_version=expected_ver, archive_identity_version="v1"),
        _StageRowSpec("l_nan", k_nan, base_address_version=expected_ver, lat=Decimal("NaN")),
        _StageRowSpec(
            "l_null_prac",
            None,
            base_address_version=expected_ver,
            archive_identity_version="v1",
            lat=Decimal("0.00000000"),
            lon=Decimal("0.00000000"),
            address_sources=("provider_directory_fhir",),
        ),
    )
    for spec in stage_specs:
        await _insert_stage_row(database, schema, stage_table, spec)


@pytest.mark.asyncio
async def test_combined_9in1_differential_parity_and_edge_cases(monkeypatch: pytest.MonkeyPatch):
    """Combined 9-in-1 LEFT JOIN matches legacy per-query counts on redirects, NULLs, NaN, and epsilon boundaries."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        stage_table = "stage_parity"
        expected_ver = f"{native.ALIAS_BASE_ADDRESS_VERSION_PREFIX}0"
        await _create_stage_and_alias_tables(database, schema, stage_table)
        await _create_archive_table(database, schema, "address_archive_v2", with_primary_key=True)
        await _seed_differential_parity_fixture(database, schema, stage_table, expected_ver)

        relations = publish_validation.ValidationRelations(schema, stage_table, schema, "address_archive_v2", True)
        counts = await publish_validation._count_stage_and_archive_invariants(native, relations, expected_ver)
        legacy = await _legacy_reference_counts(database, schema, stage_table, "address_archive_v2", expected_ver)
        assert counts.__dict__ == legacy
        assert counts.unresolved_merged_into_rows == 1 and counts.missing_archive_address_key_rows == 2
        assert counts.archive_missing_coordinate_rows == 1 and counts.archive_identity_mismatch_rows == 1
        assert counts.archive_coordinate_mismatch_rows == 2 and counts.invalid_coordinate_rows == 2

        with pytest.raises(RuntimeError) as exc_info:
            await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)
        msg = str(exc_info.value)
        expected_failure_fragments = [
            "1 staged rows use a stale address alias generation",
            "1 staged rows point to address_archive_v2.merged_into redirects",
            "2 staged rows have address_key values missing from address_archive_v2",
            "1 staged rows do not match address_archive_v2 identity_version",
            "1 staged rows without address_key use a non-current archive_identity_version",
            "2 staged rows have invalid latitude/longitude values",
        ]
        positions = [msg.index(fragment) for fragment in expected_failure_fragments]
        assert positions == sorted(positions)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@pytest.mark.asyncio
async def test_unique_index_eligibility_rejections_and_include(monkeypatch: pytest.MonkeyPatch):
    """Unique archive gate rejects deferrable, partial, composite, expression, and inherited indexes; allows INCLUDE."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        cases = [
            ("arch_include", "CREATE UNIQUE INDEX ON {t} (address_key) INCLUDE (merged_into)", True),
            (
                "arch_defer",
                "ALTER TABLE {t} ADD CONSTRAINT def_u UNIQUE (address_key) DEFERRABLE INITIALLY DEFERRED",
                False,
            ),
            ("arch_partial", "CREATE UNIQUE INDEX ON {t} (address_key) WHERE merged_into IS NULL", False),
            ("arch_comp", "CREATE UNIQUE INDEX ON {t} (address_key, identity_version)", False),
            ("arch_expr", "CREATE UNIQUE INDEX ON {t} ((address_key::text))", False),
            ("arch_inh", "CREATE UNIQUE INDEX ON {t} (address_key)", False),
        ]
        for tbl_name, ddl, expected_unique in cases:
            await _create_archive_table(database, schema, tbl_name, with_primary_key=False)
            await database.status(ddl.format(t=f'"{schema}"."{tbl_name}"'))
            if tbl_name == "arch_inh":
                await database.status(f'CREATE TABLE "{schema}"."arch_inh_child" () INHERITS ("{schema}"."arch_inh")')
            is_unique = bool(
                await database.scalar(
                    publish_validation._UNIQUE_ADDRESS_KEY_BTREE_SQL,
                    relation_ref=f"{schema}.{tbl_name}",
                )
            )
            assert is_unique is expected_unique, tbl_name
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _assert_view_validation_paths(
    database: Any,
    schema: str,
    target_key: str,
    expected_ver: str,
) -> None:
    """Execute CMS UNION ALL view, temp archive view, and stage view under borrowed enable_hashjoin=off."""
    await _create_stage_and_alias_tables(database, schema, "stage_ok")
    await _insert_stage_row(
        database, schema, "stage_ok", _StageRowSpec("l_ok", target_key, base_address_version=expected_ver)
    )
    await database.status(
        f'CREATE VIEW "{schema}"."cms_archive_view" AS '
        f'SELECT * FROM "{schema}"."archive_clean" UNION ALL '
        f'SELECT * FROM "{schema}"."archive_clean" WHERE FALSE'
    )
    await database.status(f'CREATE VIEW "{schema}"."stage_ok_view" AS SELECT * FROM "{schema}"."stage_ok"')
    async with database.transaction():
        await database.status("SET LOCAL enable_hashjoin = off;")
        await database.status(f'CREATE TEMP VIEW temp_archive_view AS SELECT * FROM "{schema}"."archive_clean"')
        temp_schema = str(
            await database.scalar("SELECT nspname::text FROM pg_catalog.pg_namespace WHERE oid = pg_my_temp_schema()")
        )
        for stg_name, arch_rel in (
            ("stage_ok", (schema, "cms_archive_view")),
            ("stage_ok", (temp_schema, "temp_archive_view")),
            ("stage_ok_view", (schema, "archive_clean")),
            ("stage_ok_view", (schema, "cms_archive_view")),
        ):
            metrics = await native._validate_publish_integrity(
                schema, stg_name, {}, test_mode=False, archive_relation=arch_rel
            )
            assert metrics["missing_archive_address_key_rows"] == 0
        assert await database.scalar("SELECT current_setting('enable_hashjoin')") == "off"


@pytest.mark.asyncio
async def test_duplicate_archive_and_view_execution_paths(monkeypatch: pytest.MonkeyPatch):
    """Non-unique archives, CMS UNION ALL views, temp archive views, and stage views execute with exact parity."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        stage_table = "stage_views"
        expected_ver = f"{native.ALIAS_BASE_ADDRESS_VERSION_PREFIX}0"
        await _create_stage_and_alias_tables(database, schema, stage_table)
        await _create_archive_table(database, schema, "archive_nonuniq", with_primary_key=False)
        await _create_archive_table(database, schema, "archive_clean", with_primary_key=True)
        await _install_test_evidence_fn(database, schema)
        k_both = str(uuid4())
        k_target = str(uuid4())
        await _insert_archive_row(database, schema, "archive_nonuniq", address_key=k_both, merged_into=None)
        await _insert_archive_row(database, schema, "archive_nonuniq", address_key=k_both, merged_into=k_target)
        await _insert_archive_row(database, schema, "archive_clean", address_key=k_target, merged_into=None)
        await _insert_stage_row(
            database,
            schema,
            stage_table,
            _StageRowSpec("l_both", k_both, base_address_version="stale_ver", lat=Decimal("95.0")),
        )

        dup_rel = publish_validation.ValidationRelations(schema, stage_table, schema, "archive_nonuniq", True)
        dup_counts = await publish_validation._count_stage_and_archive_invariants(native, dup_rel, expected_ver)
        legacy = await _legacy_reference_counts(database, schema, stage_table, "archive_nonuniq", expected_ver)
        assert dup_counts.__dict__ == legacy
        assert dup_counts.unresolved_merged_into_rows == 1 and dup_counts.missing_archive_address_key_rows == 0
        assert dup_counts.stale_alias_generation_rows == 1 and dup_counts.invalid_coordinate_rows == 1

        await _assert_view_validation_paths(database, schema, k_target, expected_ver)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _assert_lateral_index_plans(database: Any, schema: str, stage_table: str) -> None:
    """Confirm both lateral probe and nestloop evidence SQL drive from active into stage index scans."""
    probe_sql = publish_validation.build_residual_alias_probe_sql(
        schema=schema, stage_relation=f"{schema}.{stage_table}", has_evidence_match_fn=True, has_alias_kind=True
    )
    nl_sql = publish_validation.build_residual_alias_nestloop_sql(
        schema=schema, stage_relation=f"{schema}.{stage_table}", archive_relation=f"{schema}.address_archive_v2"
    )
    async with database.acquire_driver() as raw_conn:
        for sql_text in (probe_sql, nl_sql):
            async with raw_conn.transaction():
                await raw_conn.execute("SET LOCAL enable_mergejoin = off")
                await raw_conn.execute("SET LOCAL enable_hashjoin = off")
                await raw_conn.execute("SET LOCAL enable_memoize = off")
                raw_json = await raw_conn.fetchval(f"EXPLAIN (FORMAT JSON) {sql_text}")
            parsed_plan = raw_json if isinstance(raw_json, list) else json.loads(raw_json)
            nodes = _collect_plan_nodes(parsed_plan[0]["Plan"])
            node_types = {plan_node["Node Type"] for plan_node in nodes}
            assert "Merge Join" not in node_types and "Hash Join" not in node_types
            stage_scans = [plan_node for plan_node in nodes if plan_node.get("Relation Name") == stage_table]
            assert stage_scans and all("Index" in plan_node["Node Type"] for plan_node in stage_scans)


async def _seed_residual_probe_fixture(
    database: Any,
    schema: str,
    stage_table: str,
    expected_ver: str,
) -> None:
    """Seed 5 aliased rows (1 rejected evidence, 1 exact, 3 valid evidence) plus 500 filler rows."""
    tgt_key = str(uuid4())
    await _insert_archive_row(database, schema, "address_archive_v2", address_key=tgt_key)
    for idx in range(5):
        src_key = str(uuid4())
        await database.status(
            f'INSERT INTO "{schema}"."address_alias_v1" (source_address_key, target_address_key, alias_kind) '
            "VALUES (CAST(:src AS uuid), CAST(:tgt AS uuid), :kind)",
            src=src_key,
            tgt=tgt_key,
            kind="exact" if idx == 4 else address_alias_sql.EVIDENCE_ADDRESS_MATCH_ALIAS_KIND,
        )
        await _insert_stage_row(
            database,
            schema,
            stage_table,
            _StageRowSpec(
                f"l_{idx}",
                src_key,
                base_address_version=expected_ver,
                first_line="REJECT 999 Bad St" if idx == 3 else "100 Main St",
            ),
        )
    await database.status(
        f'INSERT INTO "{schema}"."{stage_table}" ('
        "entity_type, entity_id, npi, location_key, checksum, type, "
        "taxonomy_array, plans_network_array, procedures_array, medications_array, "
        "address_key, base_address_version, archive_identity_version, lat, long, "
        "first_line, city_name, state_name, postal_code, address_sources"
        ") SELECT 'npi', (1000000000 + g)::text, 1000000000 + g, 'pad_' || g::text, g, 'practice', "
        "ARRAY[1], ARRAY[2], ARRAY[3], ARRAY[4], gen_random_uuid(), :base_ver, 'v2', "
        "30.26720000, -97.74310000, repeat('x', 400), 'Austin', 'TX', '78701', ARRAY['npi'] "
        "FROM generate_series(1, 500) AS g",
        base_ver=expected_ver,
    )
    await database.status(f'ANALYZE "{schema}"."{stage_table}"')
    await database.status(f'ANALYZE "{schema}"."address_alias_v1"')


@pytest.mark.asyncio
async def test_residual_alias_probe_boundaries_and_plans(monkeypatch: pytest.MonkeyPatch):
    """Residual alias checks handle 0, ==cap, >cap, evidence rejection, no-matcher, and lateral index plans."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        stage_table = "stage_res"
        expected_ver = f"{native.ALIAS_BASE_ADDRESS_VERSION_PREFIX}0"
        await _create_stage_and_alias_tables(database, schema, stage_table, with_stage_address_index=True)
        await _create_archive_table(database, schema, "address_archive_v2", with_primary_key=True)
        await _install_test_evidence_fn(database, schema)

        relations = publish_validation.ValidationRelations(schema, stage_table, schema, "address_archive_v2", True)
        assert await publish_validation._count_residual_alias_rows(native, relations, probe_limit=5) == 0
        await _seed_residual_probe_fixture(database, schema, stage_table, expected_ver)

        seen_sqls: list[str] = []
        hash_memoize_values: list[str] = []
        orig_read_scalar = native.preparation_admission.read_scalar

        async def _spy_read_scalar(db_obj: Any, sql_text: str, **params):
            seen_sqls.append(sql_text)
            if "residual_alias_mode:hash" in sql_text:
                hash_memoize_values.append(
                    str(await orig_read_scalar(db_obj, "SELECT current_setting('enable_memoize')"))
                )
            return await orig_read_scalar(db_obj, sql_text, **params)

        with monkeypatch.context() as mp:
            mp.setattr(native.preparation_admission, "read_scalar", _spy_read_scalar)
            assert await publish_validation._count_residual_alias_rows(native, relations, probe_limit=5) == 4
            assert any("residual_alias_mode:nestloop" in sql_text for sql_text in seen_sqls)

            seen_sqls.clear()
            assert await publish_validation._count_residual_alias_rows(native, relations, probe_limit=2) == 4
            assert any("residual_alias_mode:hash" in sql_text for sql_text in seen_sqls)
            assert hash_memoize_values == ["on"]

        await _assert_lateral_index_plans(database, schema, stage_table)
        await database.status(f'DROP FUNCTION "{schema}".{address_alias_sql.EVIDENCE_MATCH_FN_SIGNATURE}')
        assert await publish_validation._count_residual_alias_rows(native, relations, probe_limit=5) == 1
        assert await publish_validation._count_residual_alias_rows(native, relations, probe_limit=0) == 1
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


@pytest.mark.asyncio
async def test_residual_missing_alias_kind_and_missing_archive_fail_closed(monkeypatch: pytest.MonkeyPatch):
    """Matcher without alias_kind or archive fails closed; missing archive without matcher succeeds."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        stage_table = "stage_edge"
        expected_ver = f"{native.ALIAS_BASE_ADDRESS_VERSION_PREFIX}0"
        await _create_stage_and_alias_tables(database, schema, stage_table, with_alias_kind=False)
        await _create_archive_table(database, schema, "address_archive_v2", with_primary_key=True)
        await _install_test_evidence_fn(database, schema)
        # Even with 0 stage rows, has_match_fn=True + has_alias_kind=False must NOT bypass missing alias_kind error.
        with pytest.raises(Exception, match="alias_kind"):
            await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)

        # Missing archive with match fn fails closed; dropping match fn allows stage-only success.
        await database.status(f'ALTER TABLE "{schema}"."address_alias_v1" ADD COLUMN alias_kind varchar')
        await database.status(f'DROP TABLE "{schema}"."address_archive_v2"')
        with pytest.raises(Exception, match="address_archive_v2"):
            await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)

        await database.status(f'DROP FUNCTION "{schema}".{address_alias_sql.EVIDENCE_MATCH_FN_SIGNATURE}')
        await _insert_stage_row(
            database,
            schema,
            stage_table,
            _StageRowSpec("l_ok", None, row_type="mailing", base_address_version=expected_ver),
        )
        metrics = await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)
        assert metrics["residual_alias_source_rows"] == 0 and metrics["stale_alias_generation_rows"] == 0

        # Empty-probe shortcut must fail closed when target_address_key is missing under active matcher.
        await _create_archive_table(database, schema, "address_archive_v2", with_primary_key=True)
        await _install_test_evidence_fn(database, schema)
        await database.status(f'ALTER TABLE "{schema}"."address_alias_v1" DROP COLUMN target_address_key')
        with pytest.raises(Exception, match="target_address_key"):
            await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _assert_empty_probe_role_execute_acl(database: Any, schema: str, stage_table: str, role_name: str) -> None:
    fn_ref = f'"{schema}".{address_alias_sql.EVIDENCE_MATCH_FN_SIGNATURE}'
    await database.status(f'CREATE ROLE "{role_name}" NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE')
    await database.status(f'GRANT USAGE ON SCHEMA "{schema}" TO "{role_name}"')
    await database.status(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO "{role_name}"')
    await database.status(f"REVOKE ALL ON FUNCTION {fn_ref} FROM PUBLIC")

    async with database.transaction():
        await database.status(f'SET LOCAL ROLE "{role_name}"')
        with pytest.raises(Exception, match="permission denied for function"):
            await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)

    await database.status(f'GRANT EXECUTE ON FUNCTION {fn_ref} TO "{role_name}"')
    async with database.transaction():
        await database.status(f'SET LOCAL ROLE "{role_name}"')
        metrics = await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)
    assert metrics["residual_alias_source_rows"] == 0


@pytest.mark.asyncio
async def test_residual_empty_probe_checks_execute_acl_and_column_types(monkeypatch: pytest.MonkeyPatch):
    """Empty-probe LIMIT 0 check enforces function EXECUTE ACL, join column types, and zero scanned rows."""
    database, schema = await _connect_test_schema(monkeypatch)
    role_name = f"test_pub_val_exec_{uuid4().hex[:10]}"
    try:
        stage_table = "stage_empty_acl"
        await _create_stage_and_alias_tables(database, schema, stage_table, with_stage_address_index=True)
        await _create_archive_table(database, schema, "address_archive_v2", with_primary_key=True)
        await _install_test_evidence_fn(database, schema)

        await _assert_empty_probe_role_execute_acl(database, schema, stage_table, role_name)

        limit_zero_sql = publish_validation.build_residual_alias_nestloop_sql(
            schema=schema,
            stage_relation=f"{schema}.{stage_table}",
            archive_relation=f"{schema}.address_archive_v2",
            limit_zero=True,
        )
        assert "residual_alias_mode:nestloop_limit_zero" in limit_zero_sql
        raw_plan = await database.scalar(f"EXPLAIN (ANALYZE, FORMAT JSON) {limit_zero_sql}")
        parsed = json.loads(raw_plan) if isinstance(raw_plan, str) else raw_plan
        scan_nodes = [
            node for node in _collect_plan_nodes(parsed[0]["Plan"]) if "Scan" in str(node.get("Node Type", ""))
        ]
        assert scan_nodes and all(int(node.get("Actual Loops", 0)) == 0 for node in scan_nodes)

        await database.status(
            f'ALTER TABLE "{schema}"."address_alias_v1" '
            "ALTER COLUMN target_address_key TYPE text USING target_address_key::text"
        )
        with pytest.raises(Exception, match="operator does not exist"):
            await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.status(f'DROP ROLE IF EXISTS "{role_name}"')
        await database.disconnect()


@pytest.mark.asyncio
async def test_archive_presence_drift_and_post_scan_inherit_fallback(monkeypatch: pytest.MonkeyPatch):
    """Archive presence drift fails closed and post-scan child inheritance falls back to non-unique counts."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        stage_table = "stage_drift"
        expected_ver = f"{native.ALIAS_BASE_ADDRESS_VERSION_PREFIX}0"
        await _create_stage_and_alias_tables(database, schema, stage_table)
        await _create_archive_table(database, schema, "address_archive_v2", with_primary_key=True)
        k_dup = str(uuid4())
        k_tgt = str(uuid4())
        await _insert_archive_row(database, schema, "address_archive_v2", address_key=k_dup, merged_into=None)
        await _insert_stage_row(
            database, schema, stage_table, _StageRowSpec("l_dup", k_dup, base_address_version=expected_ver)
        )

        # Archive exists in txn when relations.has_archive=False must fail closed.
        stale_relations = publish_validation.ValidationRelations(
            schema, stage_table, schema, "address_archive_v2", False
        )
        with pytest.raises(RuntimeError, match="archive_presence_changed"):
            await publish_validation._count_stage_and_archive_invariants(native, stale_relations, expected_ver)

        # Simulate concurrent ALTER TABLE ... INHERIT committing on another session during the 9-in-1 ONLY scan.
        await _create_archive_table(database, schema, "archive_child_dup", with_primary_key=False)
        await database.status(f'ALTER TABLE "{schema}"."archive_child_dup" ALTER COLUMN address_key SET NOT NULL')
        await _insert_archive_row(database, schema, "archive_child_dup", address_key=k_dup, merged_into=k_tgt)
        other_db = database_for_dsn(_resolve_test_dsn())
        orig_read_first = native.preparation_admission.read_first

        async def _attach_child_during_scan(db_obj: Any, sql_text: str, **params):
            result = await orig_read_first(db_obj, sql_text, **params)
            if "publish_validation_combined_9in1" in sql_text:
                await other_db.status(
                    f'ALTER TABLE "{schema}"."archive_child_dup" INHERIT "{schema}"."address_archive_v2"'
                )
            return result

        relations = publish_validation.ValidationRelations(schema, stage_table, schema, "address_archive_v2", True)
        combined_sql = publish_validation.build_combined_stage_archive_counts_sql(native, relations)
        assert "LEFT JOIN ONLY " in combined_sql
        try:
            with monkeypatch.context() as mp:
                mp.setattr(native.preparation_admission, "read_first", _attach_child_during_scan)
                counts = await publish_validation._count_stage_and_archive_invariants(native, relations, expected_ver)
        finally:
            await other_db.disconnect()
        assert counts.unresolved_merged_into_rows == 1 and counts.missing_archive_address_key_rows == 0
        only_row = await database.first(combined_sql, base_address_version=expected_ver)
        assert only_row is not None and int(only_row.unresolved_merged_into_rows or 0) == 0
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _assert_borrowed_error_restores(
    database: Any,
    schema: str,
    stage_table: str,
    monkeypatch: pytest.MonkeyPatch,
    exc_to_raise: BaseException,
) -> None:
    orig_read_first = native.preparation_admission.read_first

    async def _failing_read_first(db_obj: Any, sql_text: str, **params):
        if "publish_validation_combined_9in1" in sql_text:
            if exc_to_raise is None:
                return await orig_read_first(db_obj, "SELECT 1 / 0")
            raise exc_to_raise
        return await orig_read_first(db_obj, sql_text, **params)

    async with database.transaction():
        await database.status("SET LOCAL work_mem = '32MB';")
        await database.status("SET LOCAL enable_mergejoin = on;")
        with monkeypatch.context() as mp:
            mp.setattr(native.preparation_admission, "read_first", _failing_read_first)
            expected_type = Exception if exc_to_raise is None else type(exc_to_raise)
            with pytest.raises(expected_type):
                await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)
        assert await database.scalar("SELECT current_setting('work_mem')") == "32MB"
        assert await database.scalar("SELECT current_setting('enable_mergejoin')") == "on"


@pytest.mark.asyncio
async def test_borrowed_mid_query_errors_restore_settings(monkeypatch: pytest.MonkeyPatch):
    """Real PG SQL errors, Python errors, and cancellation in a borrowed txn all restore caller GUCs."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        stage_table = "stage_txn"
        expected_ver = f"{native.ALIAS_BASE_ADDRESS_VERSION_PREFIX}0"
        await _create_stage_and_alias_tables(database, schema, stage_table)
        await _create_archive_table(database, schema, "address_archive_v2", with_primary_key=True)
        k_ok = str(uuid4())
        await _insert_archive_row(database, schema, "address_archive_v2", address_key=k_ok)
        await _insert_stage_row(
            database, schema, stage_table, _StageRowSpec("l_ok", k_ok, base_address_version=expected_ver)
        )
        for exc_to_raise in (None, RuntimeError("mid_query_sql_error"), asyncio.CancelledError()):
            await _assert_borrowed_error_restores(database, schema, stage_table, monkeypatch, exc_to_raise)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _run_admitted_validation_checks(
    database: Any,
    schema: str,
    stage_table: str,
    admitted_scope: Any,
    *,
    can_set_temp: bool,
    target_temp_bytes: int,
    tuned_calls: list[dict[str, Any]],
) -> None:
    async with database.transaction():
        if can_set_temp:
            await database.status("SET LOCAL temp_file_limit = '65536kB';")
        await database.status("SET LOCAL max_parallel_workers_per_gather = 0;")
        await database.status("SET LOCAL max_parallel_maintenance_workers = 0;")
        await database.status("SET LOCAL work_mem = '48MB';")
        admitted_scope.worker_tasks.add(asyncio.current_task())
        if can_set_temp:
            metrics = await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)
            assert metrics["residual_alias_source_rows"] == 0
            assert await database.scalar("SELECT current_setting('work_mem')") == "48MB"
            assert (
                await database.scalar("SELECT pg_size_bytes(current_setting('temp_file_limit'))") == target_temp_bytes
            )
            assert tuned_calls
        await database.status("SET LOCAL max_parallel_workers_per_gather = 1;")
        with pytest.raises(RuntimeError, match="admitted executing-session settings changed"):
            await native._validate_publish_integrity(schema, stage_table, {}, test_mode=False)


@pytest.mark.asyncio
async def test_admitted_validation_preserves_caps(monkeypatch: pytest.MonkeyPatch):
    """Active admission preserves temp_file_limit/work_mem, never drops temp_file_limit_bytes, and fails closed."""
    database, schema = await _connect_test_schema(monkeypatch)
    try:
        stage_table = "stage_admit"
        expected_ver = f"{native.ALIAS_BASE_ADDRESS_VERSION_PREFIX}0"
        await _create_stage_and_alias_tables(database, schema, stage_table)
        await _create_archive_table(database, schema, "address_archive_v2", with_primary_key=True)
        k_ok = str(uuid4())
        await _insert_archive_row(database, schema, "address_archive_v2", address_key=k_ok)
        await _insert_stage_row(
            database, schema, stage_table, _StageRowSpec("l_ok", k_ok, base_address_version=expected_ver)
        )
        can_set_temp = (await require_temp_file_limit_capability(database)) == "direct"
        target_temp_bytes = (
            64 * 1024 * 1024
            if can_set_temp
            else int(await database.scalar("SELECT pg_size_bytes(current_setting('temp_file_limit'))::bigint"))
        )
        tuned_calls: list[dict[str, Any]] = []
        orig_tuned = native.entity_address_tuned_transaction

        def _spy_tuned(*args, **kwargs):
            tuned_calls.append(kwargs)
            assert "temp_file_limit_bytes" in kwargs
            return orig_tuned(*args, **kwargs)

        admitted_scope = native.preparation_admission._AdmittedPreparation(
            SimpleNamespace(plan=SimpleNamespace(temp_file_limit_bytes_per_backend=target_temp_bytes)),
            "0" * 64,
            asyncio.Semaphore(2),
        )
        token = native.preparation_admission._ADMISSION.set(admitted_scope)
        try:
            with monkeypatch.context() as mp:
                mp.setattr(native, "entity_address_tuned_transaction", _spy_tuned)
                await _run_admitted_validation_checks(
                    database,
                    schema,
                    stage_table,
                    admitted_scope,
                    can_set_temp=can_set_temp,
                    target_temp_bytes=target_temp_bytes,
                    tuned_calls=tuned_calls,
                )
        finally:
            native.preparation_admission._ADMISSION.reset(token)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()
