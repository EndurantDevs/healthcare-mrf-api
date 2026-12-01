# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and index tests for delta source retention (revision 2) and independent network_id indexing."""

import hashlib
import os
from uuid import uuid4

import asyncpg
import pytest

from process.network_compact_layout import INDEPENDENT_STORAGE, INDEPENDENT_STORAGE_KEY
from process.network_membership_candidate_lifecycle import create_network_candidate, seal_network_candidate
from process.network_membership_copy import MembershipCopyTarget
from process.network_membership_publication import _publication_snapshot_tables
from process.network_membership_validation import _ensure_validation_indexes
from process.registry_membership_composition_stage import (
    RegistryMembershipCommandStage,
    build_registry_source_retention,
    materialize_registry_composition,
)
from process.registry_source_recipe_composition import RegistrySourceRecipeStage
from process.registry_source_retention import (
    ADDED_MEMBERSHIP_TABLE,
    SOURCE_TABLE,
    SUMMARY_KEY,
    SUPPRESSED_SOURCE_TABLE,
    RegistrySourceRetentionError,
    registry_source_retention_sha256,
    resolve_retained_source,
    retain_registry_source_memberships,
    retained_source_memberships_sql,
    retention_tables,
    validate_registry_source_retention_receipt,
    verify_registry_source_retention_rows,
)
from process.registry_typed_office_parity import _has_pair_key_index


def _test_dsn():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


def test_delta_retention_receipt_and_sql_variants():
    """Verify revision-2 receipt validation, table inventory, and exact multiset SQL rendering."""
    base_by_field = {
        "component": SUMMARY_KEY,
        "revision": 2,
        "table_name": "network_membership",
        "source_generation_sha256": "a" * 64,
        "source_rows": 10,
        "add_rows": 0,
        "remove_rows": 0,
        "suppressed_source_rows": 0,
        "effective_rows": 10,
    }
    validated = validate_registry_source_retention_receipt(base_by_field)
    assert validated == base_by_field
    assert retention_tables(validated) == (SUPPRESSED_SOURCE_TABLE, ADDED_MEMBERSHIP_TABLE)
    assert retained_source_memberships_sql("cand_a", validated) == '"cand_a".network_membership'

    suppressed_by_field = {**base_by_field, "remove_rows": 2, "suppressed_source_rows": 2, "effective_rows": 8}
    assert 'UNION ALL SELECT * FROM "cand_a".network_membership_suppressed' in retained_source_memberships_sql(
        "cand_a", suppressed_by_field
    )
    added_by_field = {**base_by_field, "add_rows": 3, "effective_rows": 13}
    assert 'EXCEPT ALL SELECT * FROM "cand_a".network_membership_added' in retained_source_memberships_sql(
        "cand_a", added_by_field
    )
    combined_by_field = {
        **base_by_field,
        "add_rows": 3,
        "remove_rows": 2,
        "suppressed_source_rows": 2,
        "effective_rows": 11,
    }
    both_sql = retained_source_memberships_sql("cand_a", combined_by_field)
    assert "EXCEPT ALL" in both_sql and "UNION ALL" in both_sql

    with pytest.raises(RegistrySourceRetentionError):
        validate_registry_source_retention_receipt({**base_by_field, "table_name": SOURCE_TABLE})
    with pytest.raises(RegistrySourceRetentionError):
        validate_registry_source_retention_receipt({**base_by_field, "revision": 3})


async def _create_control_schema(connection, control_schema):
    await connection.execute(f'CREATE SCHEMA "{control_schema}"')
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".network_membership_candidate(
          candidate_id uuid PRIMARY KEY,dataset_id uuid NOT NULL,schema_id uuid NOT NULL,
          producer_id uuid NOT NULL,schema_name text NOT NULL,source_generations jsonb NOT NULL,
          approved_custom_revision bigint NOT NULL,expected_head bigint NOT NULL,
          expected_rows bigint NOT NULL,accepted_rows bigint NOT NULL DEFAULT 0,
          state text NOT NULL DEFAULT 'open',source_recipes_json jsonb NOT NULL DEFAULT '[]'::jsonb,
          validation_json jsonb NOT NULL DEFAULT '{{}}'::jsonb)"""
    )
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".network_membership_batch(
          candidate_id uuid NOT NULL,batch_id uuid NOT NULL,row_count bigint NOT NULL,
          input_sha256 text NOT NULL,copy_sha256 text NOT NULL,input_bytes bigint NOT NULL,
          copy_bytes bigint NOT NULL,PRIMARY KEY(candidate_id,batch_id))"""
    )


async def _seed_stage_and_commands(connection, source_rows, add_rows, remove_rows):
    suffix = uuid4().hex
    stage_table = "registry_source_page_" + suffix
    add_table = "registry_command_add_" + suffix
    remove_table = "registry_command_remove_" + suffix
    await connection.execute(f'CREATE TEMP TABLE "{stage_table}"(ordinal bigint PRIMARY KEY,input_json text NOT NULL)')
    await connection.executemany(
        f'INSERT INTO "{stage_table}" VALUES($1,$2)',
        [
            (
                ordinal,
                (
                    f'{{"network_id":{member_row[0]},"provider_system":"{member_row[1]}",'
                    f'"provider_id":"{member_row[2]}","location_id":"{member_row[3]}","evidence_id":"{member_row[4]}"}}'
                ),
            )
            for ordinal, member_row in enumerate(source_rows, start=1)
        ],
    )
    for table_name, command_rows in ((add_table, add_rows), (remove_table, remove_rows)):
        await connection.execute(
            f'CREATE TEMP TABLE "{table_name}"(network_id integer NOT NULL,provider_system text NOT NULL,'
            "provider_id text NOT NULL,location_id uuid NOT NULL,evidence_id text NOT NULL)"
        )
        if command_rows:
            await connection.executemany(f'INSERT INTO "{table_name}" VALUES($1,$2,$3,$4,$5)', command_rows)
    await connection.execute(
        f'ALTER TABLE pg_temp."{remove_table}" ADD PRIMARY KEY(network_id,provider_system,provider_id,location_id)'
    )
    from process.network_approved_membership_source import ApprovedMembershipSource

    gen_hash = hashlib.sha256(suffix.encode()).hexdigest()
    source_stage = RegistrySourceRecipeStage(stage_table, len(source_rows), 0, gen_hash)
    approved_source = ApprovedMembershipSource(1, gen_hash, len(add_rows) + len(remove_rows))
    command_stage = RegistryMembershipCommandStage(
        approved_source, add_table, remove_table, len(add_rows), len(remove_rows)
    )
    return source_stage, command_stage


async def _assert_delta_storage_and_indexes(connection, copy_target, sealed, source_rows, *, delta_mode):
    schema_name = copy_target.schema_name
    source_sql, physical_relations = await resolve_retained_source(connection, schema_name)
    assert len(physical_relations) == 3
    if delta_mode == "zero":
        assert source_sql == f'"{schema_name}".network_membership'
    elif delta_mode == "add-only":
        assert "EXCEPT ALL" in source_sql and "UNION ALL" not in source_sql
    elif delta_mode in ("suppress-only", "full-suppression"):
        assert "UNION ALL" in source_sql and "EXCEPT ALL" not in source_sql
    else:
        assert "EXCEPT ALL" in source_sql and "UNION ALL" in source_sql
    recovered_rows = [
        tuple(member_row)
        for member_row in await connection.fetch(
            f"SELECT network_id,provider_system,provider_id,location_id,evidence_id FROM {source_sql} s ORDER BY 1,2,3,4,5"
        )
    ]
    assert recovered_rows == sorted(source_rows)

    snapshot_by_field = _publication_snapshot_tables(sealed, {})
    assert SUPPRESSED_SOURCE_TABLE in snapshot_by_field["tables"]
    assert ADDED_MEMBERSHIP_TABLE in snapshot_by_field["tables"]
    assert SOURCE_TABLE not in snapshot_by_field["tables"]
    view_count = await connection.fetchval(
        "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relkind='v'",
        schema_name,
    )
    assert view_count == 0

    await connection.execute(
        f'CREATE TABLE "{schema_name}".provider_location_binding('
        "provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,"
        "location_key varchar(64) NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL,"
        "PRIMARY KEY(provider_system,provider_id,location_id))"
    )
    await _ensure_validation_indexes(
        connection,
        dict(sealed),
        f'"{schema_name}".network_membership',
        f'"{schema_name}".provider_location_binding',
    )
    for relation in physical_relations:
        if relation in source_sql:
            assert await _has_pair_key_index(connection, relation)
    net_idx_def = await connection.fetchval(
        "SELECT pg_get_indexdef(c.oid) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=$1 AND c.relname='network_membership_network_idx'",
        schema_name,
    )
    assert net_idx_def is not None and "(network_id, provider_system" in net_idx_def


def _sample_membership_rows(delta_mode):
    loc_a, loc_b, loc_c = uuid4(), uuid4(), uuid4()
    source_rows = [
        (10, "npi", "1234567893", loc_a, "1" * 64),
        (10, "npi", "1234567893", loc_a, "1" * 64),
        (10, "npi", "1234567893", loc_b, "2" * 64),
        (20, "npi", "1999999984", loc_c, "3" * 64),
    ]
    add_rows = (
        [
            (10, "npi", "1234567893", loc_a, "approved-custom:1:" + "a" * 64),
            (30, "npi", "1000000004", loc_b, "approved-custom:1:" + "b" * 64),
        ]
        if delta_mode in ("add-only", "both")
        else []
    )
    if delta_mode in ("suppress-only", "both"):
        remove_rows = [(10, "npi", "1234567893", loc_b, "remove-marker")]
    elif delta_mode == "full-suppression":
        remove_rows = [
            (10, "npi", "1234567893", loc_a, "remove-marker"),
            (10, "npi", "1234567893", loc_b, "remove-marker"),
            (20, "npi", "1999999984", loc_c, "remove-marker"),
        ]
    else:
        remove_rows = []
    return loc_a, source_rows, add_rows, remove_rows


async def _materialize_and_seal_delta_candidate(
    connection, control_schema, copy_target, source_stage, command_stage, retention
):
    source_gens_by_key = {
        "custom_membership": command_stage.source.generation_id,
        SUMMARY_KEY: registry_source_retention_sha256(retention),
        INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE,
    }
    await create_network_candidate(
        connection,
        copy_target,
        source_generations=source_gens_by_key,
        approved_custom_revision=1,
        expected_head=0,
        expected_rows=retention["effective_rows"],
        control_schema=control_schema,
        source_retention=retention,
    )
    assert await connection.fetchval("SELECT to_regclass($1) IS NULL", f'"{copy_target.schema_name}".{SOURCE_TABLE}')
    await retain_registry_source_memberships(connection, copy_target, source_stage, control_schema=control_schema)
    await materialize_registry_composition(
        connection, copy_target, command_stage, control_schema=control_schema, source_stage=source_stage
    )
    sealed = await seal_network_candidate(
        connection, copy_target, control_schema=control_schema, source_stage=source_stage
    )
    assert sealed["state"] == "sealed"
    await verify_registry_source_retention_rows(connection, copy_target, sealed)
    return sealed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("delta_mode", "expected_suppressed", "expected_effective"),
    [
        ("zero", 0, 4),
        ("add-only", 0, 6),
        ("suppress-only", 1, 3),
        ("both", 1, 5),
        ("full-suppression", 4, 0),
    ],
)
async def test_delta_retention_roundtrip_exact_multiset_and_indexes(
    monkeypatch, delta_mode, expected_suppressed, expected_effective
):
    """Verify delta retention eliminates network_membership_source, recovers exact multisets, and indexes network_id."""
    from process import registry_typed_membership_parity as parity

    monkeypatch.setattr(parity, "is_typed_candidate", lambda _candidate: True)
    control_schema = "delta_ctl_" + uuid4().hex[:12]
    cand_id = uuid4()
    schema_name = "network_candidate_" + cand_id.hex
    loc_a, source_rows, add_rows, remove_rows = _sample_membership_rows(delta_mode)
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            await _create_control_schema(connection, control_schema)
            source_stage, command_stage = await _seed_stage_and_commands(connection, source_rows, add_rows, remove_rows)
            retention = await build_registry_source_retention(connection, source_stage, command_stage, delta_only=True)
            assert retention["revision"] == 2
            assert retention["suppressed_source_rows"] == expected_suppressed
            assert retention["effective_rows"] == expected_effective
            copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cand_id), schema_name)
            sealed = await _materialize_and_seal_delta_candidate(
                connection, control_schema, copy_target, source_stage, command_stage, retention
            )
            await _assert_delta_storage_and_indexes(connection, copy_target, sealed, source_rows, delta_mode=delta_mode)
            await connection.execute(
                f"INSERT INTO \"{schema_name}\".{ADDED_MEMBERSHIP_TABLE} VALUES(99,'npi','1234567893',$1,$2)",
                loc_a,
                "9" * 64,
            )
            with pytest.raises(RegistrySourceRetentionError, match="registry_source_retention_accounting_invalid"):
                await verify_registry_source_retention_rows(connection, copy_target, sealed)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{control_schema}" CASCADE')
        await connection.close()
