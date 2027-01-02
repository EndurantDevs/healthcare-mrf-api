# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL differential parity tests for V14 entity-address Wave 3.2 optimizations."""

from __future__ import annotations

import importlib
from uuid import uuid4

import pytest

from process import address_corroboration_rust_runner as rust_runner
from process import address_corroboration_scoring as scoring
from process import entity_address_candidate_preparation as candidate_preparation
from process import entity_address_overlay_scope_fast as overlay_scope_fast
from process import entity_address_source_sharding as source_sharding
from process import provider_directory_compact_v2 as compact_v2
from process.addresses.pipeline import rust_unified_pipeline
from tests.test_entity_address_v14_wave3_rust_pipeline_postgres import (
    _assert_evidence_exact_parity,
    _connect_isolated_schema,
    _create_unify_parity_tables,
    _fetch_stage_json_rows,
    _install_unify_canon_and_format_functions,
    _make_unify_state,
    _resolve_wave3_rust_binary,
    _run_sql_baseline_pipeline,
    _source_row_sql,
    _SourceRowSpec,
)

native = importlib.import_module("process.entity_address_unified")


def test_bounded_overlay_leaf_shards_and_strip_helper():
    """Large overlay leaves cap shard page counts while small leaves preserve proportional sharding."""
    assert overlay_scope_fast.bounded_overlay_leaf_shards(10, 3) == 3
    assert overlay_scope_fast.bounded_overlay_leaf_shards(35_000, 2) == 2
    assert overlay_scope_fast.bounded_overlay_leaf_shards(140_000, 2) == 4
    assert overlay_scope_fast.strip_scoped_overlay_npi_context("SELECT 1") is None


def _non_ascii_source_selects() -> list[str]:
    """Build source queries containing non-ASCII contacts, spaces, country codes, and IDs."""
    specs = [
        _SourceRowSpec(
            npi=1001,
            name="DR ALICE",
            row_type="primary",
            first_line="100 MAIN ST",
            city="AUSTIN",
            state="TX",
            postal="78701",
            date_added="2026-01-01",
            source_name="mrf",
            record_id="mrf:1",
            updated_at="2026-10-01 00:00:00",
            phone="(520) 309-3210\u00ff",
            fax="385327\u20133936\ufeff",
        ),
        _SourceRowSpec(
            npi=1002,
            name="DR BOB",
            row_type="practice",
            first_line="200 OAK AVE",
            city="DALLAS",
            state="TX",
            postal="75201",
            date_added="2026-02-01",
            source_name="mrf",
            record_id="mrf:2",
            updated_at="2026-10-02 00:00:00",
            phone="512-555-0199 ext\u200342",
            fax="512-555-0188 ext\u00a099",
        ),
    ]
    custom_non_ascii_id = (
        "SELECT 'facility'::varchar AS entity_type, 'fac-\u00e9-\u039f\u03a3'::varchar AS entity_id, "
        "NULL::bigint AS npi, NULL::bigint AS inferred_npi, NULL::float8 AS inference_confidence, "
        "NULL::varchar AS inference_method, 'CLINIC \u00c9'::varchar AS entity_name, "
        "'hospital'::varchar AS entity_subtype, 'site'::varchar AS type, "
        "ARRAY[0]::int[] AS taxonomy_array, ARRAY[0]::int[] AS plans_network_array, "
        "ARRAY[0]::int[] AS procedures_array, ARRAY[0]::int[] AS medications_array, "
        "ARRAY[]::varchar[] AS aca_plan_array, ARRAY[]::varchar[] AS aca_network_array, "
        "ARRAY[]::varchar[] AS ptg_plan_array, ARRAY[]::varchar[] AS ptg_source_array, "
        "ARRAY[]::varchar[] AS group_plan_array, 'v2'::varchar AS base_address_version, "
        "'300 PINE RD'::varchar AS first_line, NULL::varchar AS second_line, "
        "'HOUSTON'::varchar AS city_name, 'TX'::varchar AS state_name, '77001'::varchar AS postal_code, "
        "'US\u00df\u00ff'::varchar AS country_code, '+1 (713) 555-0144 x\u300012'::varchar AS telephone_number, "
        "NULL::varchar AS fax_number, NULL::varchar AS formatted_address, "
        "29.7604::numeric AS lat, -95.3698::numeric AS long, DATE '2026-03-01' AS date_added, "
        "NULL::varchar AS place_id, 'mrf'::varchar AS address_source, "
        "'mrf:3'::varchar AS source_record_id, TIMESTAMP '2026-10-03 00:00:00' AS updated_at, "
        "NULL::uuid AS address_key, false::boolean AS is_telehealth_only"
    )
    return [_source_row_sql(spec) for spec in specs] + [custom_non_ascii_id]


async def _run_and_assert_rust_matches_sql(
    database,
    schema: str,
    sql_selects: list[str],
    rust_selects: list[str],
    *,
    available_override: dict[str, bool] | None = None,
    expected_stage_count: int | None = None,
) -> None:
    """Materialize both SQL baseline and Rust streaming stage+evidence tables and assert exact parity."""
    await _run_sql_baseline_pipeline(database, schema, sql_selects, populate_evidence=True)
    state = _make_unify_state(schema, rust_selects)
    if available_override is not None:
        state.available_relation_map = available_override
    assert await rust_unified_pipeline.has_materialized_via_rust_streaming(state) is True
    assert state.context.get("rust_unified_streamed") is True
    ev_handle = state.context.pop("rust_unified_evidence_handle", None)
    if ev_handle is not None:
        await ev_handle.task
    rust_unified_pipeline.cleanup_rust_unified_artifacts(state.context)

    sql_rows = await _fetch_stage_json_rows(database, schema, "stage_sql")
    rust_rows = await _fetch_stage_json_rows(database, schema, "stage_rust")
    if expected_stage_count is not None:
        assert len(sql_rows) == expected_stage_count
    assert rust_rows == sql_rows
    await _assert_evidence_exact_parity(database, schema)


@pytest.mark.asyncio
async def test_rust_unify_handles_non_ascii_contacts_without_fallback(monkeypatch):
    """Non-ASCII phone/fax/country/entity rows run natively in Rust unify with exact SQL parity."""
    rust_binary = _resolve_wave3_rust_binary()
    database, schema = await _connect_isolated_schema(monkeypatch)
    try:
        await _install_unify_canon_and_format_functions(database, schema)
        await _create_unify_parity_tables(database, schema)
        monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: rust_binary)
        monkeypatch.setenv("HLTHPRT_IMPORT_NODE_ID", "node-w3")
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS", "false")
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_ARCHIVE_PREFER_STORED_KEY", "true")
        selects = _non_ascii_source_selects()
        await _run_and_assert_rust_matches_sql(database, schema, selects, selects)
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()


async def _create_overlay_test_schemas(database, schema: str, compact_schema: str, legacy_schema: str) -> None:
    """Create compact and legacy edition schemas plus a LIST-partitioned address overlay table."""
    async with database.acquire_driver() as conn:
        await conn.execute(
            f"""
            CREATE SCHEMA {compact_schema};
            CREATE SCHEMA {legacy_schema};
            CREATE TABLE {compact_schema}.provider_directory_payload_format (format_id text NOT NULL);
            INSERT INTO {compact_schema}.provider_directory_payload_format VALUES ('{compact_v2.COMPACT_V2_FORMAT}');
            CREATE TABLE {compact_schema}.provider_directory_resource_output_aliases (
                dataset_id varchar(96) NOT NULL, resource_type varchar(64) NOT NULL,
                resource_id varchar(256) NOT NULL, PRIMARY KEY (dataset_id, resource_type, resource_id)
            );
            CREATE INDEX output_aliases_i0
              ON {compact_schema}.provider_directory_resource_output_aliases
              USING btree (dataset_id, resource_type COLLATE "C", resource_id COLLATE "C");
            CREATE VIEW {compact_schema}.provider_directory_dataset_resource AS
              SELECT dataset_id, resource_type, resource_id
                FROM {compact_schema}.provider_directory_resource_output_aliases;
            CREATE TABLE {legacy_schema}.provider_directory_dataset_resource (
                dataset_id varchar(96) NOT NULL, resource_type varchar(64) NOT NULL, resource_id varchar(256) NOT NULL
            );
            CREATE TABLE {schema}.provider_directory_dataset_resource (
                dataset_id varchar(96) NOT NULL, resource_type varchar(64) NOT NULL, resource_id varchar(256) NOT NULL
            );
            CREATE TABLE {schema}.npi_address (
                npi bigint NOT NULL, type varchar(32) NOT NULL, checksum bigint NOT NULL,
                taxonomy_array int[], plans_network_array int[], procedures_array int[], medications_array int[]
            );
            ALTER TABLE {schema}.npi
                ADD COLUMN IF NOT EXISTS entity_type_code smallint,
                ADD COLUMN IF NOT EXISTS provider_first_name varchar,
                ADD COLUMN IF NOT EXISTS provider_last_name varchar,
                ADD COLUMN IF NOT EXISTS provider_organization_name varchar,
                ADD COLUMN IF NOT EXISTS provider_other_organization_name varchar;
            CREATE TABLE {schema}.provider_directory_address_overlay (
                source_record_id varchar NOT NULL, source_id varchar NOT NULL, last_seen_run_id varchar NOT NULL,
                resource_type varchar NOT NULL, resource_id varchar NOT NULL, npi bigint NOT NULL,
                address_key uuid, first_line varchar, second_line varchar, city_name varchar,
                state_name varchar, state_code varchar, postal_code varchar, country_code varchar,
                telephone_number varchar, fax_number varchar, formatted_address varchar,
                lat numeric, long numeric, source_updated_at timestamp, published_at timestamp,
                member_record_ids varchar[], is_telehealth_only boolean DEFAULT false
            ) PARTITION BY LIST (source_id);
            CREATE TABLE {schema}.ovl_part_a
              PARTITION OF {schema}.provider_directory_address_overlay FOR VALUES IN ('src_a');
            CREATE TABLE {schema}.ovl_part_b
              PARTITION OF {schema}.provider_directory_address_overlay FOR VALUES IN ('src_b');
            CREATE TABLE {schema}.ovl_part_inactive
              PARTITION OF {schema}.provider_directory_address_overlay FOR VALUES IN ('src_inactive');
            """
        )


async def _insert_overlay_test_rows(database, schema: str, compact_schema: str, legacy_schema: str) -> None:
    """Seed NPI, primary NPI address, compact/legacy resource keys, and partitioned overlay rows."""
    async with database.acquire_driver() as conn:
        await conn.execute(
            f"""
            DELETE FROM {schema}.npi;
            INSERT INTO {schema}.npi (
                npi, entity_type_code, provider_first_name, provider_last_name,
                provider_organization_name, last_update_date, certification_date
            ) VALUES
                (1111111111, 1, 'JANE', 'DOE', NULL, DATE '2026-08-01', DATE '2026-09-01'),
                (1222222222, 2, NULL, NULL, 'ACME CLINIC', DATE '2026-07-01', NULL);
            INSERT INTO {schema}.npi_address VALUES
                (1111111111, 'primary', 50, ARRAY[101, 102], ARRAY[201], ARRAY[301], ARRAY[401]),
                (1111111111, 'primary', 10, ARRAY[100], ARRAY[200, 205], ARRAY[300], ARRAY[400]),
                (1333333333, 'primary', 5, ARRAY[999], ARRAY[888], ARRAY[777], ARRAY[666]);
            INSERT INTO {compact_schema}.provider_directory_resource_output_aliases VALUES
                ('ds_a', 'PractitionerRole', 'role-live'), ('ds_a', 'PractitionerRole', 'role-member-live');
            INSERT INTO {legacy_schema}.provider_directory_dataset_resource VALUES
                ('ds_b', 'Organization', 'org-live');
            INSERT INTO {schema}.provider_directory_address_overlay VALUES
                ('provider_directory_fhir:practitioner_role:src_a:role-live', 'src_a', 'run_a', 'PractitionerRole',
                 'role-live', 1111111111, NULL, '100 MAIN ST', NULL, 'AUSTIN', 'TX', 'TX', '78701', 'US',
                 '512-555-0100', NULL, NULL, 30.2672, -97.7431, TIMESTAMP '2026-10-01 00:00:00',
                 TIMESTAMP '2026-10-01 00:00:00', NULL, false),
                ('provider_directory_fhir:practitioner_role:src_a:role-dead', 'src_a', 'run_a', 'PractitionerRole',
                 'role-dead', 1222222222, NULL, '200 ELM ST', NULL, 'AUSTIN', 'TX', 'TX', '78702', 'US',
                 '512-555-0200', NULL, NULL, 30.2680, -97.7440, TIMESTAMP '2026-10-01 00:00:00',
                 TIMESTAMP '2026-10-01 00:00:00',
                 ARRAY['provider_directory_fhir:practitioner_role:src_a:role-dead',
                       'provider_directory_fhir:practitioner_role:src_a:role-member-live']::varchar[], false),
                ('provider_directory_fhir:practitioner_role:src_a:role-orphan', 'src_a', 'run_a', 'PractitionerRole',
                 'role-orphan', 1333333333, NULL, '300 PINE ST', NULL, 'AUSTIN', 'TX', 'TX', '78703', 'US',
                 '512-555-0300', NULL, NULL, 30.2690, -97.7450, TIMESTAMP '2026-10-01 00:00:00',
                 TIMESTAMP '2026-10-01 00:00:00', NULL, false),
                ('provider_directory_fhir:organization:src_b:org-live', 'src_b', 'run_b', 'Organization',
                 'org-live', 1333333333, NULL, '400 CEDAR ST', NULL, 'DALLAS', 'TX', 'TX', '75201', 'US',
                 '214-555-0400', NULL, NULL, 32.7767, -96.7970, TIMESTAMP '2026-10-02 00:00:00',
                 TIMESTAMP '2026-10-02 00:00:00', NULL, true),
                ('provider_directory_fhir:organization:src_b:org-missing-npi', 'src_b', 'run_b', 'Organization',
                 'org-live', 1444444444, NULL, '500 OAK ST', NULL, 'DALLAS', 'TX', 'TX', '75202', 'US',
                 '214-555-0500', NULL, NULL, 32.7770, -96.7980, TIMESTAMP '2026-10-02 00:00:00',
                 TIMESTAMP '2026-10-02 00:00:00', NULL, false),
                ('provider_directory_fhir:organization:src_inactive:org-skip', 'src_inactive', 'run_x', 'Organization',
                 'org-skip', 1111111111, NULL, '999 SKIP ST', NULL, 'DALLAS', 'TX', 'TX', '75203', 'US',
                 '214-555-0999', NULL, NULL, 32.7780, -96.7990, TIMESTAMP '2026-10-02 00:00:00',
                 TIMESTAMP '2026-10-02 00:00:00', NULL, false);
            """
        )


def _assert_pruned_compact_shards(sharded_queries: list[str], compact_schema: str, legacy_schema: str) -> None:
    """Assert inactive partition pruning, compact output_aliases C-collation routing, and legacy fallback."""
    assert len(sharded_queries) == 2
    compact_shard = next(sql for sql in sharded_queries if "'src_a'" in sql)
    legacy_shard = next(sql for sql in sharded_queries if "'src_b'" in sql)
    assert f'"{compact_schema}"."provider_directory_resource_output_aliases"' in compact_shard
    assert 'ORDER BY overlay.resource_type COLLATE "C", overlay.resource_id COLLATE "C"' in compact_shard
    assert "(CASE " not in compact_shard
    assert f'"{legacy_schema}"."provider_directory_dataset_resource"' in legacy_shard
    assert "(CASE " not in legacy_shard
    assert "src_inactive" not in "\n".join(sharded_queries)


def _capture_unify_commands(monkeypatch) -> list[list[str]]:
    """Intercept Rust unify subprocess invocations to record exact CLI arguments."""
    captured_cmds: list[list[str]] = []
    orig_run = rust_unified_pipeline._run_rust_unify_subprocess

    async def _capture_run(command_args: list[str]) -> int:
        captured_cmds.append(list(command_args))
        return await orig_run(command_args)

    monkeypatch.setattr(rust_unified_pipeline, "_run_rust_unify_subprocess", _capture_run)
    return captured_cmds


def _overlay_parity_available_relations() -> dict[str, bool]:
    """Return relation availability flags for partitioned overlay parity tests."""
    return dict.fromkeys(
        (
            "address_archive_v2",
            "npi",
            "npi_address",
            "provider_directory_source",
            "provider_directory_endpoint_dataset",
            "provider_directory_dataset_resource",
            "provider_directory_address_overlay",
            "provider_directory_address_overlay.member_record_ids",
            "provider_directory_address_overlay.is_telehealth_only",
        ),
        True,
    )


@pytest.mark.asyncio
async def test_pruned_compact_overlay_and_stripped_rust_npi_context_parity(monkeypatch):
    """Per-leaf pruned compact output_aliases + stripped Rust --npi-context matches SQL bit-for-bit."""
    rust_binary = _resolve_wave3_rust_binary()
    assert "unify-v3" in await rust_runner.probe_rust_scorer_capabilities(rust_binary)
    database, schema = await _connect_isolated_schema(monkeypatch)
    compact_schema, legacy_schema = f"test_compact_{uuid4().hex[:8]}", f"test_legacy_{uuid4().hex[:8]}"
    try:
        await _install_unify_canon_and_format_functions(database, schema)
        await _create_unify_parity_tables(database, schema)
        await _create_overlay_test_schemas(database, schema, compact_schema, legacy_schema)
        await _insert_overlay_test_rows(database, schema, compact_schema, legacy_schema)
        captured_cmds = _capture_unify_commands(monkeypatch)
        monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: rust_binary)
        monkeypatch.setenv("HLTHPRT_IMPORT_NODE_ID", "node-w3")
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS", "false")
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_ARCHIVE_PREFER_STORED_KEY", "true")

        available = _overlay_parity_available_relations()
        active_scope = (
            candidate_preparation.ActiveOverlayScopeRow("src_a", "ds_a", "run_a", compact_schema),
            candidate_preparation.ActiveOverlayScopeRow("src_b", "ds_b", "run_b", legacy_schema),
        )
        unsharded = candidate_preparation.scoped_full_overlay_source_sql(native, schema, available, active_scope)
        with candidate_preparation.bind_active_overlay_scope(active_scope):
            sharded = await source_sharding.maybe_shard_source_selects(
                native,
                schema,
                [unsharded],
                available,
                source_table_shards=4,
                test_limit_per_source=None,
                partial_source_refresh=False,
                affected_group_table=None,
            )
        _assert_pruned_compact_shards(sharded, compact_schema, legacy_schema)
        await _run_and_assert_rust_matches_sql(
            database, schema, [unsharded], sharded, available_override=available, expected_stage_count=4
        )
        assert captured_cmds and "--overlay-source" in captured_cmds[0] and "--npi-context" in captured_cmds[0]
    finally:
        for drop_schema in (compact_schema, legacy_schema, schema):
            await database.status(f"DROP SCHEMA IF EXISTS {drop_schema} CASCADE")
        await database.disconnect()


async def _seed_stale_stored_key_alias_fixture(database, schema: str) -> tuple[str, str, str]:
    """Insert a legacy-canon alias target plus a distinct current-canon archive row."""
    stale_key = "11111111-1111-5111-8111-111111111111"
    target_key = "22222222-2222-5222-8222-222222222222"
    current_row = await database.first(
        f"SELECT {schema}.addr_key_v1('500 OAK AVE', '11', 'AUSTIN', 'TX', '78701', 'US')::text AS addr_key, "
        f"{schema}.addr_identity_key_v1('500 OAK AVE', '11', 'AUSTIN', 'TX', '78701', 'US') AS id_key"
    )
    current_key, current_id = str(current_row[0]), str(current_row[1])
    await database.status(
        f"""
        INSERT INTO {schema}.address_archive_v2 (
            address_key, identity_key, identity_version, precision,
            first_line, second_line, city_name, state_code, zip5, country_code,
            line1_norm, city_norm, lat, long, place_id
        ) VALUES
            ('{stale_key}'::uuid, 'v2|legacy500oakave11|||TX|78701|US|street', 2, 'street',
             '500 OAK AVE', '11', 'AUSTIN', 'TX', '78701', 'US',
             'legacy500oakave11', 'austin', 30.2672, -97.7431, 'place_stale'),
            ('{target_key}'::uuid, 'v2|500oakave|ste11||TX|78701|US|street', 2, 'street',
             '500 OAK AVE STE 11', NULL, 'AUSTIN', 'TX', '78701', 'US',
             '500oakave', 'austin', 30.2672, -97.7431, 'place_target'),
            ('{current_key}'::uuid, '{current_id}', 2, 'street',
             '500 OAK AVE', '11', 'AUSTIN', 'TX', '78701', 'US',
             '500oakave11', 'austin', 30.2672, -97.7431, 'place_current');
        """
    )
    await database.status(
        f"""
        INSERT INTO {schema}.address_alias_v1 (
            source_address_key, source_identity_key, target_address_key, target_identity_key, alias_kind
        ) VALUES (
            '{stale_key}'::uuid, 'v2|legacy500oakave11|||TX|78701|US|street',
            '{target_key}'::uuid, 'v2|500oakave|ste11||TX|78701|US|street', 'street_synonym'
        );
        """
    )
    return stale_key, target_key, current_key


@pytest.mark.asyncio
async def test_rust_alias_integrity_ignores_stale_pre_enrichment_stored_key(monkeypatch):
    """A stale pre-enrichment stored_key pointing to a legacy alias does not fail Rust unify."""
    rust_binary = _resolve_wave3_rust_binary()
    database, schema = await _connect_isolated_schema(monkeypatch)
    try:
        await _install_unify_canon_and_format_functions(database, schema)
        await _create_unify_parity_tables(database, schema)
        stale_key, target_key, current_key = await _seed_stale_stored_key_alias_fixture(database, schema)
        monkeypatch.setattr(scoring, "resolve_rust_scorer_binary", lambda: rust_binary)
        monkeypatch.setenv("HLTHPRT_IMPORT_NODE_ID", "node-w3")
        monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_COMPACT_SOURCE_RECORD_IDS", "false")
        base_select = _source_row_sql(
            _SourceRowSpec(
                npi=3001,
                name="DR LEGACY KEY",
                row_type="primary",
                first_line="500 OAK AVE",
                second_line="11",
                city="AUSTIN",
                state="TX",
                postal="78701",
                date_added="2026-01-01",
                source_name="nppes",
                record_id="nppes:3001:stale",
                updated_at="2026-10-01 00:00:00",
            )
        ).replace("NULL::uuid AS address_key", f"'{stale_key}'::uuid AS address_key")
        await _run_and_assert_rust_matches_sql(database, schema, [base_select], [base_select], expected_stage_count=1)
        await native._validate_raw_alias_integrity(schema, "raw_sql", is_address_canon_available=True)
        stage_rows = await _fetch_stage_json_rows(database, schema, "stage_rust")
        assert stage_rows[0]["address_key"] == current_key
        await database.status(
            f"""
            INSERT INTO {schema}.address_alias_v1 (
                source_address_key, source_identity_key, target_address_key, target_identity_key, alias_kind
            ) VALUES (
                '{current_key}'::uuid, 'v2|corrupted_computed_identity',
                '{target_key}'::uuid, 'v2|500oakave|ste11||TX|78701|US|street', 'street_synonym'
            );
            """
        )
        with pytest.raises(RuntimeError, match=r"Address alias integrity violation \(source_identity_mismatch\)"):
            await rust_unified_pipeline.has_materialized_via_rust_streaming(_make_unify_state(schema, [base_select]))
    finally:
        await database.status(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await database.disconnect()
