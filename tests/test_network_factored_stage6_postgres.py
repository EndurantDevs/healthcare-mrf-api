# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""End-to-end PostgreSQL proof for factored Stage 6A-7 membership storage and live API parity."""

from __future__ import annotations

import hashlib
import json
import os
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from process.network_address_projection import PinnedAddressSource
from process.network_approved_membership_source import ApprovedMembershipSource
from process.network_compact_layout import (
    INDEPENDENT_STORAGE,
    INDEPENDENT_STORAGE_KEY,
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    bind_compact_slice_contract,
)
from process.network_compact_offices import CompactOfficeSources
from process.network_compact_readiness import compact_index_digest
from process.network_compact_slice_validation import verify_compact_slice_contents
from process.network_factored_membership import (
    FACTORED_MEMBERSHIP_TABLE,
    FACTORED_RETENTION_REVISION,
    FACTORED_SET_DICT_TABLE,
    copy_factored_sets_to_temp,
    create_factored_stage_tables,
    factored_expanded_memberships_sql,
    factored_source_rollback_difference,
    fold_flat_rows_into_factored_stage,
    is_factored_membership_candidate,
)
from process.network_membership_candidate_lifecycle import create_network_candidate, seal_network_candidate
from process.network_membership_copy import MembershipCopyTarget
from process.network_membership_publication import _publication_snapshot_tables
from process.network_membership_slices import _prepare_slices
from process.network_membership_validation import validate_network_candidate_work
from process.registry_membership_composition_stage import (
    RegistryMembershipCommandStage,
    build_registry_source_retention,
    materialize_registry_composition,
)
from process.registry_source_recipe_composition import RegistrySourceRecipeStage
from process.registry_source_retention import (
    registry_source_retention_sha256,
    resolve_retained_source,
    retain_registry_source_memberships,
    verify_registry_source_retention_rows,
)


def _test_dsn() -> str:
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


def _loc_key(label: str) -> str:
    return hashlib.sha256(label.encode()).hexdigest()


async def _create_factored_test_env(
    connection, control_schema: str, network_ids: tuple[int, ...]
) -> PinnedAddressSource:
    await connection.execute(f'CREATE SCHEMA "{control_schema}"')
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".network_membership_candidate(
          candidate_id uuid PRIMARY KEY,dataset_id uuid NOT NULL,schema_id uuid NOT NULL,
          producer_id uuid NOT NULL,schema_name text NOT NULL,schema_revision integer NOT NULL DEFAULT 1,
          source_generations jsonb NOT NULL,approved_custom_revision bigint NOT NULL,expected_head bigint NOT NULL,
          expected_rows bigint NOT NULL,accepted_rows bigint NOT NULL DEFAULT 0,
          state text NOT NULL DEFAULT 'open',index_ready boolean NOT NULL DEFAULT false,
          source_recipes_json jsonb NOT NULL DEFAULT '[]'::jsonb,
          validation_json jsonb NOT NULL DEFAULT '{{}}'::jsonb)"""
    )
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".network_membership_batch(
          candidate_id uuid NOT NULL,batch_id uuid NOT NULL,row_count bigint NOT NULL,
          input_sha256 text NOT NULL,copy_sha256 text NOT NULL,input_bytes bigint NOT NULL,
          copy_bytes bigint NOT NULL,PRIMARY KEY(candidate_id,batch_id))"""
    )
    await connection.execute(
        f'CREATE TABLE "{control_schema}".network_registry_identity(network_id integer PRIMARY KEY)'
    )
    for network_id in network_ids:
        await connection.execute(f'INSERT INTO "{control_schema}".network_registry_identity VALUES($1)', network_id)
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".retained_addresses(
          location_key varchar(64) PRIMARY KEY,entity_type text NOT NULL,entity_id text NOT NULL,
          postal_address text,row_origin text NOT NULL DEFAULT 'public')"""
    )
    return PinnedAddressSource(control_schema, "retained_addresses", "b" * 64)


async def _stage_factored_inputs(connection, office_entries, add_entries):
    import ptg2_address_canon as native

    stage_hex = uuid4().hex
    mem_stage = f"registry_factored_membership_{stage_hex}"
    sets_stage = f"registry_factored_sets_{stage_hex}"
    cmd_hex = uuid4().hex
    add_table = f"registry_command_add_{cmd_hex}"
    rem_table = f"registry_command_remove_{cmd_hex}"

    interner = native.FactoredNetworkSetInterner()
    await create_factored_stage_tables(connection, mem_stage, sets_stage)
    staged_office_tuples = []
    total_source_rows = 0
    for prov_sys, prov_id, loc_id, net_ids, row_count, _lkey in office_entries:
        set_id = interner.intern(net_ids)
        staged_office_tuples.append((prov_sys, prov_id, loc_id, set_id, row_count))
        total_source_rows += row_count
    await copy_factored_sets_to_temp(connection, sets_stage, interner)
    await connection.copy_records_to_table(
        mem_stage,
        schema_name="pg_temp",
        columns=("provider_system", "provider_id", "location_id", "network_set_id", "membership_rows"),
        records=staged_office_tuples,
    )
    for table_name in (add_table, rem_table):
        await connection.execute(
            f'CREATE TEMP TABLE "{table_name}"(network_id integer NOT NULL,provider_system text NOT NULL,'
            "provider_id text NOT NULL,location_id uuid NOT NULL,evidence_id text NOT NULL)"
        )
    if add_entries:
        await connection.copy_records_to_table(
            add_table,
            schema_name="pg_temp",
            columns=("network_id", "provider_system", "provider_id", "location_id", "evidence_id"),
            records=add_entries,
        )
    approved = ApprovedMembershipSource(1, "c" * 64, len(add_entries))
    command_stage = RegistryMembershipCommandStage(approved, add_table, rem_table, len(add_entries), 0)
    source_stage = RegistrySourceRecipeStage(
        table_name=mem_stage,
        membership_rows=total_source_rows,
        omitted_rows=0,
        generation_sha256="a" * 64,
        contribution_revision=4,
        factored_sets_table=sets_stage,
    )
    return approved, source_stage, command_stage


async def _populate_candidate_bindings(connection, schema_name: str, office_entries) -> None:
    await connection.execute(
        f"""CREATE TABLE "{schema_name}".provider_location_binding(
          provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,
          location_key varchar(64) NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL,
          PRIMARY KEY(provider_system,provider_id,location_id)
        ) WITH (autovacuum_enabled = false)"""
    )
    seen_bindings = set()
    binding_entries = []
    for prov_sys, prov_id, loc_id, _nets, _cnt, lkey in office_entries:
        if (prov_sys, prov_id, loc_id) not in seen_bindings:
            seen_bindings.add((prov_sys, prov_id, loc_id))
            binding_entries.append((prov_sys, prov_id, loc_id, lkey, prov_sys, prov_id))
    await connection.copy_records_to_table(
        "provider_location_binding",
        schema_name=schema_name,
        columns=("provider_system", "provider_id", "location_id", "location_key", "entity_type", "entity_id"),
        records=binding_entries,
    )
    await connection.execute(
        f'CREATE INDEX typed_office_location_idx ON "{schema_name}".provider_location_binding'
        "(location_key,provider_system,provider_id)"
    )


async def _seed_factored_candidate(connection, control_schema: str, address_source, office_entries, *, add_entries=()):
    """Build a factored revision-3 candidate through Stage 6A retention, materialization, and seal."""
    approved, source_stage, command_stage = await _stage_factored_inputs(connection, office_entries, add_entries)
    retention = await build_registry_source_retention(connection, source_stage, command_stage)
    assert retention["revision"] == FACTORED_RETENTION_REVISION
    assert retention["table_name"] == FACTORED_MEMBERSHIP_TABLE
    assert retention["effective_rows"] == source_stage.membership_rows + len(add_entries)

    cid = uuid4()
    schema_name = "network_candidate_" + cid.hex
    copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cid), schema_name)
    generations_by_source = {
        "unified_address": address_source.generation_id,
        "custom_membership": approved.generation_id,
        INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE,
        "registry_source_retention": registry_source_retention_sha256(retention),
    }
    await create_network_candidate(
        connection,
        copy_target,
        source_generations=generations_by_source,
        approved_custom_revision=1,
        expected_head=0,
        expected_rows=retention["effective_rows"],
        control_schema=control_schema,
        source_retention=retention,
    )
    await retain_registry_source_memberships(connection, copy_target, source_stage, control_schema=control_schema)
    await materialize_registry_composition(
        connection, copy_target, command_stage, control_schema=control_schema, source_stage=source_stage
    )
    await _populate_candidate_bindings(connection, schema_name, office_entries)
    candidate = await seal_network_candidate(
        connection, copy_target, control_schema=control_schema, source_stage=source_stage
    )
    return copy_target, candidate, retention


async def _assert_factored_stage6a_state(connection, copy_target, sealed, locations):
    loc_a, loc_b, loc_c = locations
    assert is_factored_membership_candidate(dict(sealed)) is True
    assert sealed["state"] == "sealed"
    assert (sealed["expected_rows"], sealed["accepted_rows"]) == (12, 12)
    assert await connection.fetchval(f'SELECT count(*) FROM "{copy_target.schema_name}".network_membership') == 0
    assert (
        await connection.fetch(
            "SELECT indexname FROM pg_indexes WHERE schemaname=$1 AND tablename='network_membership'",
            copy_target.schema_name,
        )
        == []
    )
    factored_entries = await connection.fetch(
        f"SELECT m.provider_id,m.location_id,s.network_ids,m.membership_rows "
        f'FROM "{copy_target.schema_name}".{FACTORED_MEMBERSHIP_TABLE} m '
        f'JOIN "{copy_target.schema_name}".{FACTORED_SET_DICT_TABLE} s USING (network_set_id) '
        "ORDER BY m.provider_id,m.location_id,s.network_ids"
    )
    by_loc: dict = {}
    for entry in factored_entries:
        by_loc.setdefault(entry["location_id"], []).append((entry["network_ids"], entry["membership_rows"]))
    assert by_loc == {
        loc_a: [([10, 20], 4), ([20, 30], 2)],
        loc_b: [([40], 1)],
        loc_c: [([10], 3), ([30], 2)],
    }
    expanded_entries = await connection.fetch(
        f"SELECT network_id,location_id,evidence_id FROM {factored_expanded_memberships_sql(copy_target.schema_name)}"
    )
    assert len(expanded_entries) == 12
    assert len({entry["evidence_id"] for entry in expanded_entries}) == 12
    counts_by_net: dict[tuple, int] = {}
    for entry in expanded_entries:
        pair = (entry["location_id"], entry["network_id"])
        counts_by_net[pair] = counts_by_net.get(pair, 0) + 1
    assert counts_by_net == {
        (loc_a, 10): 2,
        (loc_a, 20): 3,
        (loc_a, 30): 1,
        (loc_b, 40): 1,
        (loc_c, 10): 3,
        (loc_c, 30): 2,
    }


async def _assert_stage6b_slices(connection, control, copy_target, address_source, keys_pair):
    key_shared, key_second = keys_pair
    offices = CompactOfficeSources(address_source)
    report, prepared_work = await validate_network_candidate_work(
        connection, copy_target, address_source, control_schema=control, office_sources=offices
    )
    assert report["valid"] is True
    assert (report["raw_rows"], report["membership_rows"], report["distinct_memberships"]) == (12, 12, 6)
    assert (report["projected_locations"], report["orphan_bindings"], report["unknown_network_rows"]) == (2, 0, 0)
    assert (
        await connection.fetch(
            "SELECT indexname FROM pg_indexes WHERE schemaname=$1 AND tablename='network_membership'",
            copy_target.schema_name,
        )
        == []
    )
    slice_receipt = await _prepare_slices(
        connection, copy_target, address_source, None, None, control, offices, prepared_work
    )
    assert (slice_receipt.slice_contract_version, slice_receipt.distinct_memberships) == (2, 6)
    assert (slice_receipt.matched_locations, slice_receipt.copied_edge_rows) == (2, 6)
    dict_entries = await connection.fetch(
        f'SELECT office_id,location_key,network_ids FROM "{copy_target.schema_name}".network_office_dict ORDER BY office_id'
    )
    networks_by_lkey = {entry["location_key"]: entry["network_ids"] for entry in dict_entries}
    assert networks_by_lkey == {key_shared: [10, 20, 30, 40], key_second: [10, 30]}
    layout = bind_compact_slice_contract(
        CompactNetworkLayout(
            CompactAddressRelation(copy_target.schema_name, "network_slice_ref"),
            CompactAddressRelation(address_source.schema_name, address_source.table_name),
            (CompactEdgeArtifact(copy_target.candidate_id, copy_target.schema_name),),
        ),
        2,
        has_dict_network_ids=True,
    )
    await verify_compact_slice_contents(connection, copy_target, layout)
    candidate_by_field = dict(
        await connection.fetchrow(
            f'SELECT * FROM "{control}".network_membership_candidate WHERE candidate_id=$1',
            UUID(copy_target.candidate_id),
        )
    )
    assert (
        len(
            await compact_index_digest(
                connection, copy_target.schema_name, candidate=candidate_by_field, slice_version=2
            )
        )
        == 64
    )
    snapshot_tables = _publication_snapshot_tables(candidate_by_field, report)
    assert {FACTORED_MEMBERSHIP_TABLE, FACTORED_SET_DICT_TABLE} <= set(snapshot_tables["tables"])
    await connection.execute(
        f'DROP TABLE "{copy_target.schema_name}".network_slice_ref,"{copy_target.schema_name}".network_office_dict'
    )
    resumed_receipt = await _prepare_slices(connection, copy_target, address_source, None, None, control, None, None)
    assert (resumed_receipt.distinct_memberships, resumed_receipt.matched_locations) == (6, 2)
    return candidate_by_field


async def _assert_retention_and_rollback(connection, copy_target, candidate_by_field, created_schemas, fixtures):
    npi_1, npi_2, loc_a, loc_b, loc_c = fixtures
    await verify_registry_source_retention_rows(connection, copy_target, candidate_by_field)
    retained_sql, retained_rels = await resolve_retained_source(connection, copy_target.schema_name)
    assert retained_sql is not None
    assert any(FACTORED_MEMBERSHIP_TABLE in rel for rel in retained_rels)
    recovered_entries = await connection.fetch(
        f"SELECT network_id,provider_id,location_id FROM {retained_sql} retained ORDER BY 1,2,3"
    )
    assert {(entry["network_id"], entry["provider_id"], entry["location_id"]) for entry in recovered_entries} == {
        (10, npi_1, loc_a),
        (20, npi_1, loc_a),
        (30, npi_1, loc_a),
        (40, npi_1, loc_b),
        (10, npi_2, loc_c),
        (30, npi_2, loc_c),
    }
    flat_schema = f"flat_cmp_{uuid4().hex[:12]}"
    created_schemas.append(flat_schema)
    await connection.execute(f'CREATE SCHEMA "{flat_schema}"')
    await connection.execute(
        f'CREATE TABLE "{flat_schema}".network_membership('
        "network_id integer NOT NULL,provider_system text NOT NULL,provider_id text NOT NULL,"
        "location_id uuid NOT NULL,evidence_id text NOT NULL)"
    )
    await connection.execute(
        f"INSERT INTO \"{flat_schema}\".network_membership VALUES (10,'npi',$1,$2,$3),(99,'npi',$1,$2,$3)",
        npi_1,
        loc_a,
        "f" * 64,
    )
    rollback_diff = await factored_source_rollback_difference(
        connection, copy_target.schema_name, flat_schema, proposed_factored=True, current_factored=False
    )
    assert (rollback_diff["additions"], rollback_diff["removals"], rollback_diff["has_imported"]) == (5, 1, True)
    add_samples = rollback_diff["samples"]["additions"]
    assert add_samples == sorted(add_samples, key=lambda unit: (unit[0], unit[1], unit[2], unit[3]))


@pytest.mark.asyncio
async def test_factored_stage6_end_to_end_pipeline():
    """Factored revision-3 build skips flat network_membership and builds exact v2 slices and indexes."""
    from process.registry_source_retention import RegistrySourceRetentionError

    conn = await asyncpg.connect(_test_dsn())
    control = f"factored_e2e_{uuid4().hex[:12]}"
    created_schemas = [control]
    key_shared, key_second = _loc_key("shared-office-1"), _loc_key("second-office-2")
    loc_a, loc_b, loc_c = uuid4(), uuid4(), uuid4()
    npi_1, npi_2 = "1234567893", "1999999984"

    try:
        async with conn.transaction():
            address_source = await _create_factored_test_env(conn, control, (10, 20, 30, 40))
            for lkey, pid in ((key_shared, npi_1), (key_second, npi_2)):
                await conn.execute(
                    f'INSERT INTO "{control}".retained_addresses VALUES($1,$2,$3,$4)',
                    lkey,
                    "npi",
                    pid,
                    "synthetic address",
                )
            office_entries = [
                ("npi", npi_1, loc_a, [10, 20], 4, key_shared),
                ("npi", npi_1, loc_a, [20, 30], 2, key_shared),
                ("npi", npi_1, loc_b, [40], 1, key_shared),
                ("npi", npi_2, loc_c, [10], 3, key_second),
                ("npi", npi_2, loc_c, [30], 2, key_second),
            ]
            # Revision 3 rejects custom command additions and non-divisible set weights.
            add_entries = [(20, "npi", npi_2, loc_c, "approved-custom:1:" + "e" * 64)]
            with pytest.raises(RegistrySourceRetentionError, match="factored_commands_unsupported"):
                await _seed_factored_candidate(conn, control, address_source, office_entries, add_entries=add_entries)
            with pytest.raises(RegistrySourceRetentionError, match="command_accounting_invalid"):
                async with conn.transaction():
                    bad_entries = [("npi", npi_2, loc_c, [10, 30], 5, key_second)]
                    await _seed_factored_candidate(conn, control, address_source, bad_entries)
            copy_target, sealed, _retention = await _seed_factored_candidate(
                conn, control, address_source, office_entries
            )
            created_schemas.append(copy_target.schema_name)
            await _assert_factored_stage6a_state(conn, copy_target, sealed, (loc_a, loc_b, loc_c))
            candidate_by_field = await _assert_stage6b_slices(
                conn, control, copy_target, address_source, (key_shared, key_second)
            )
            await _assert_retention_and_rollback(
                conn, copy_target, candidate_by_field, created_schemas, (npi_1, npi_2, loc_a, loc_b, loc_c)
            )
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_api_read_tables(connection, control, keys_and_npis):
    key_shared, key_other, npi_1, npi_2, addr_key_shared, addr_key_other = keys_and_npis
    await connection.execute(
        f"""CREATE TABLE "{control}".api_addresses (
          location_key varchar(64) PRIMARY KEY,entity_type text NOT NULL,entity_id text NOT NULL,
          npi bigint,inferred_npi bigint,address_key uuid NOT NULL,entity_name text,
          first_line text,second_line text,city_name text,state_name text,postal_code text,
          country_code text,lat double precision,long double precision,source_count integer DEFAULT 2
        )"""
    )
    await connection.execute(
        f'INSERT INTO "{control}".api_addresses VALUES '
        "($1,'npi',$2,$3,NULL,$4,'Dr One','1 Main',NULL,'Austin','TX','78701','US',30.2,-97.7,2),"
        "($5,'npi',$6,$7,NULL,$8,'Dr Two','2 Main',NULL,'Austin','TX','78702','US',30.3,-97.8,2)",
        key_shared,
        npi_1,
        int(npi_1),
        addr_key_shared,
        key_other,
        npi_2,
        int(npi_2),
        addr_key_other,
    )
    await connection.execute(
        f"""CREATE TABLE "{control}".api_networks (
          network_id integer PRIMARY KEY,archived boolean NOT NULL,approved_revision integer NOT NULL
        )"""
    )
    await connection.execute(f'INSERT INTO "{control}".api_networks VALUES (10,false,1),(20,false,1),(40,false,1)')


async def _assert_factored_metadata_isolation(connection, control, schema_name, api_fixtures):
    from api.provider_detail_network_metadata import _FACTORED_READ_SQL, _membership_map

    npi_1, npi_2, loc_a, loc_b, addr_key_shared, addr_key_other = api_fixtures
    fact_rows_sql = (
        f"active_networks AS MATERIALIZED ("
        f'SELECT network_id FROM "{control}".api_networks WHERE approved_revision=$3 AND NOT archived'
        f"), fact_rows AS MATERIALIZED ("
        f"SELECT member.* FROM member_rows member WHERE member.network_id IN (SELECT network_id FROM active_networks) LIMIT $6)"
    )
    pg_meta_sql = (
        _FACTORED_READ_SQL.format(
            addresses=f'"{control}".api_addresses',
            candidate=f'"{schema_name}"',
            fact_rows=fact_rows_sql,
        )
        .replace(":metadata_npis", "$1")
        .replace(":metadata_address_keys", "$2")
        .replace(":metadata_excluded", "$4")
        .replace(":metadata_selected", "$5")
        .replace(":metadata_max_facts", "$7")
        .replace(":metadata_max_bytes", "$8")
    )
    meta_entry = await connection.fetchrow(
        pg_meta_sql, [int(npi_1), int(npi_2)], [addr_key_shared, addr_key_other], 1, [], None, 101, 100, 1024 * 1024
    )
    assert meta_entry["bounded"] is True
    scope = SimpleNamespace(network_ids=None, excluded_network_ids=())
    office_keys = {(int(npi_1), str(addr_key_shared)), (int(npi_2), str(addr_key_other))}
    without_ev = _membership_map(meta_entry["facts_json"], office_keys, scope, include_evidence=False)
    with_ev = _membership_map(meta_entry["facts_json"], office_keys, scope, include_evidence=True)
    primary_facts = without_ev[(int(npi_1), str(addr_key_shared))]
    assert {(fact["network_id"], fact["location_id"]) for fact in primary_facts} == {
        (10, str(loc_a)),
        (20, str(loc_a)),
        (40, str(loc_b)),
    }
    assert all("evidence_ids" not in fact for fact in primary_facts)
    assert all(
        len(fact["evidence_ids"]) == 1 and len(fact["evidence_ids"][0]) == 64
        for fact in with_ev[(int(npi_1), str(addr_key_shared))]
    )


async def _assert_factored_index_layout(conn, schema_name):
    """Verify factored membership and set-dictionary index names and storage options."""
    from process.network_factored_membership import has_c_default_database_collation

    index_rows = await conn.fetch(
        "SELECT c.relname AS indexname, c.reloptions "
        "FROM pg_catalog.pg_index i "
        "JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = $1",
        schema_name,
    )
    index_opts_by_name = {entry["indexname"]: set(entry["reloptions"] or ()) for entry in index_rows}
    db_is_c = await has_c_default_database_collation(conn)
    assert f"{FACTORED_SET_DICT_TABLE}_network_ids_idx" in index_opts_by_name
    assert f"{FACTORED_MEMBERSHIP_TABLE}_set_provider_idx" in index_opts_by_name
    assert "fillfactor=100" in index_opts_by_name[f"{FACTORED_MEMBERSHIP_TABLE}_pkey"]
    assert "fillfactor=100" in index_opts_by_name[f"{FACTORED_MEMBERSHIP_TABLE}_set_provider_idx"]
    assert "fillfactor=100" in index_opts_by_name[f"{FACTORED_SET_DICT_TABLE}_pkey"]
    assert "fastupdate=off" in index_opts_by_name[f"{FACTORED_SET_DICT_TABLE}_network_ids_idx"]
    if db_is_c:
        assert f"{FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx" not in index_opts_by_name
    else:
        assert f"{FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx" in index_opts_by_name
        assert "fillfactor=100" in index_opts_by_name[f"{FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx"]


async def _assert_provider_page_isolation(conn, control, schema_name, expected_npi, other_npi, expected_loc):
    """Verify factored provider API SQL rewriting, index layout, large-page parity, and detail isolation."""
    from api.network_provider_read import (
        _MEMBERSHIP_PROVIDERS_SQL,
        _PROVIDER_DETAIL_SQL,
        _PROVIDERS_SQL,
        _factored_query,
    )

    for template in (_PROVIDERS_SQL, _PROVIDER_DETAIL_SQL, _MEMBERSHIP_PROVIDERS_SQL):
        rewritten = _factored_query(template).format(
            namespace=f'"{schema_name}"',
            addresses=f'"{control}".api_addresses',
            address_membership="TRUE",
        )
        assert ".network_membership" not in rewritten
        assert "network_slice_ref" not in rewritten and "network_office_dict" not in rewritten
        assert "network_office_membership" in rewritten and "network_set_dict" in rewritten
        assert "network_set_id=ANY(ARRAY(" in rewritten
    await _assert_factored_index_layout(conn, schema_name)
    page_sql = _factored_query(_MEMBERSHIP_PROVIDERS_SQL).format(
        namespace=f'"{schema_name}"',
        addresses=f'"{control}".api_addresses',
        address_membership="TRUE",
    )
    page_entry = await conn.fetchrow(page_sql, "{40}", None, None, 10, 0, 100, 1024 * 1024, 100, None, None, None, None)
    assert page_entry["valid"] is True and page_entry["bounded"] is True
    decoded_page = json.loads(page_entry["result"])
    assert decoded_page["total_count"] == 1
    providers = decoded_page["providers"]
    assert [provider_entry["provider_id"] for provider_entry in providers] == [expected_npi]
    assert [loc["location_id"] for loc in providers[0]["locations"]] == [str(expected_loc)]
    await _assert_factored_large_page_parity(conn, control, schema_name, providers)

    filtered_addresses = f"(SELECT * FROM \"{control}\".api_addresses WHERE entity_id='{expected_npi}') scoped_addr"
    for template, selector, expected_count in (
        (_PROVIDERS_SQL, (None, None), 1),
        (_PROVIDER_DETAIL_SQL, ("npi", expected_npi), 1),
        (_PROVIDER_DETAIL_SQL, ("npi", other_npi), 0),
    ):
        sql = _factored_query(template).format(
            namespace=f'"{schema_name}"',
            addresses=filtered_addresses,
            address_membership="TRUE",
        )
        entry = await conn.fetchrow(sql, "{40}", *selector, 10, 0, 100, 1024 * 1024, 100, None, None, None, None)
        assert entry["valid"] is True and entry["bounded"] is True
        decoded = json.loads(entry["result"])
        assert decoded["total_count"] == expected_count
        if expected_count == 1:
            assert [loc["location_id"] for loc in decoded["providers"][0]["locations"]] == [str(expected_loc)]


def _find_plan_subtrees(node: dict, *, subplan_name: str | None = None) -> list[dict]:
    matches = [node] if (subplan_name is None or node.get("Subplan Name") == subplan_name) else []
    for child in node.get("Plans") or ():
        matches.extend(_find_plan_subtrees(child, subplan_name=subplan_name))
    return matches


async def _assert_default_c_db_uses_pkey(conn, fast_sql: str) -> None:
    async with conn.transaction():
        await conn.execute("SET LOCAL enable_seqscan = off")
        plan_json = await conn.fetchval(
            f"EXPLAIN (FORMAT JSON) {fast_sql}",
            "{40}",
            None,
            None,
            10,
            0,
            100,
            1024 * 1024,
            100,
            None,
            None,
            None,
            None,
        )
        root_plan = json.loads(plan_json)[0]["Plan"]
        prefix_nodes = _find_plan_subtrees(root_plan, subplan_name="CTE prefix_page")
        assert len(prefix_nodes) == 1
        prefix_subtree = _find_plan_subtrees(prefix_nodes[0])
        assert any(node.get("Index Name") == f"{FACTORED_MEMBERSHIP_TABLE}_pkey" for node in prefix_subtree)
        assert not any(node.get("Node Type") in ("Sort", "Incremental Sort") for node in prefix_subtree)


async def _assert_prefix_mode_transitions(conn, schema_name, fake_manifest, *, is_c_db: bool) -> None:
    """Verify prefix-mode transitions when adding or dropping legacy provider_c_set_idx."""
    from api import network_provider_read as provider_read

    create_sql = (
        f"CREATE INDEX {FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx "
        f'ON "{schema_name}".{FACTORED_MEMBERSHIP_TABLE} '
        '(provider_system COLLATE "C", provider_id COLLATE "C", network_set_id) WITH (fillfactor = 100)'
    )
    drop_sql = f'DROP INDEX "{schema_name}".{FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx'
    async with conn.transaction():
        if is_c_db:
            await conn.execute(create_sql)
            assert (
                await provider_read._factored_large_page_prefix_mode(conn, fake_manifest, can_use_fast_page=True)
                == "c_index"
            )
            await conn.execute(drop_sql)
            assert (
                await provider_read._factored_large_page_prefix_mode(conn, fake_manifest, can_use_fast_page=True)
                == "default_c_db"
            )
        else:
            await conn.execute(drop_sql)
            assert (
                await provider_read._factored_large_page_prefix_mode(conn, fake_manifest, can_use_fast_page=True)
                is None
            )
            await conn.execute(create_sql)


async def _assert_factored_large_page_parity(conn, control, schema_name, expected_providers):
    """Verify fast large-page parity and prefix-mode selection across default_c_db and c_index."""
    from types import SimpleNamespace

    from api import network_provider_read as provider_read
    from process.network_factored_membership import has_c_default_database_collation

    await conn.execute(
        f'CREATE TABLE "{schema_name}".network_stats_summary '
        "(network_id integer PRIMARY KEY, office_npi_count integer NOT NULL)"
    )
    await conn.execute(f'INSERT INTO "{schema_name}".network_stats_summary VALUES (40, 1)')
    fake_manifest = SimpleNamespace(schema_name=schema_name)
    is_c_db = await has_c_default_database_collation(conn)
    assert await provider_read._factored_large_page_prefix_mode(conn, fake_manifest, can_use_fast_page=True) == (
        "default_c_db" if is_c_db else "c_index"
    )
    old_threshold = provider_read._LARGE_PROVIDER_STATS_THRESHOLD
    provider_read._LARGE_PROVIDER_STATS_THRESHOLD = 1
    try:
        for mode in ("default_c_db", "c_index"):
            fast_sql = provider_read._factored_large_page_query(
                provider_read._factored_query(provider_read._MEMBERSHIP_PROVIDERS_SQL),
                schema_name,
                prefix_mode=mode,
            ).format(
                namespace=f'"{schema_name}"',
                addresses=f'"{control}".api_addresses',
                address_membership="TRUE",
            )
            for req_limit in (1, 10):
                fast_entry = await conn.fetchrow(
                    fast_sql, "{40}", None, None, req_limit, 0, 100, 1024 * 1024, 100, None, None, None, None
                )
                assert fast_entry["valid"] is True and fast_entry["bounded"] is True
                decoded_fast = json.loads(fast_entry["result"])
                assert decoded_fast["total_count"] == 1 and decoded_fast["providers"] == expected_providers
            if mode == "default_c_db" and is_c_db:
                await _assert_default_c_db_uses_pkey(conn, fast_sql)
    finally:
        provider_read._LARGE_PROVIDER_STATS_THRESHOLD = old_threshold
    await _assert_prefix_mode_transitions(conn, schema_name, fake_manifest, is_c_db=is_c_db)


@pytest.mark.asyncio
async def test_factored_live_api_readers_isolate_offices():
    """Factored manifest queries in provider_detail_network_metadata and network_provider_read isolate aliased offices."""
    conn = await asyncpg.connect(_test_dsn())
    control = f"factored_api_{uuid4().hex[:12]}"
    created_schemas = [control]
    key_shared, key_other = _loc_key("api-shared-office"), _loc_key("api-other-office")
    loc_a, loc_b, loc_c = uuid4(), uuid4(), uuid4()
    addr_key_shared, addr_key_other = uuid4(), uuid4()
    npi_1, npi_2 = "1234567893", "1999999984"

    try:
        async with conn.transaction():
            address_source = await _create_factored_test_env(conn, control, (10, 20, 40))
            for lkey, pid in ((key_shared, npi_1), (key_other, npi_2)):
                await conn.execute(
                    f'INSERT INTO "{control}".retained_addresses VALUES($1,$2,$3,$4)',
                    lkey,
                    "npi",
                    pid,
                    "synthetic address",
                )
            office_entries = [
                ("npi", npi_1, loc_a, [10, 20], 2, key_shared),
                ("npi", npi_1, loc_b, [40], 1, key_shared),
                ("npi", npi_2, loc_c, [10], 1, key_other),
            ]
            copy_target, _sealed, _ret = await _seed_factored_candidate(conn, control, address_source, office_entries)
            created_schemas.append(copy_target.schema_name)
            offices = CompactOfficeSources(address_source)
            _report, prepared_work = await validate_network_candidate_work(
                conn, copy_target, address_source, control_schema=control, office_sources=offices
            )
            await _prepare_slices(conn, copy_target, address_source, None, None, control, offices, prepared_work)
            await _seed_api_read_tables(
                conn, control, (key_shared, key_other, npi_1, npi_2, addr_key_shared, addr_key_other)
            )
            await _assert_factored_metadata_isolation(
                conn, control, copy_target.schema_name, (npi_1, npi_2, loc_a, loc_b, addr_key_shared, addr_key_other)
            )
            await _assert_provider_page_isolation(conn, control, copy_target.schema_name, npi_1, npi_2, loc_b)
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


@pytest.mark.asyncio
async def test_fold_flat_rows_into_factored_stage_deduplicates_sets():
    """Folding flat legacy rows into a factored temp stage reuses existing sets and creates new ones."""
    conn = await asyncpg.connect(_test_dsn())
    try:
        async with conn.transaction():
            suffix = uuid4().hex
            mem = f"registry_factored_membership_{suffix}"
            sets = f"registry_factored_sets_{suffix}"
            await create_factored_stage_tables(conn, mem, sets)
            await conn.execute(f'INSERT INTO pg_temp."{sets}" VALUES (1, ARRAY[10, 20])')
            loc1, loc2 = uuid4(), uuid4()
            flat_sql = (
                f"SELECT * FROM (VALUES "
                f"(10,'npi','1234567893','{loc1}'::uuid,'e1'),"
                f"(10,'npi','1234567893','{loc1}'::uuid,'e1b'),"
                f"(20,'npi','1234567893','{loc1}'::uuid,'e2'),"
                f"(30,'npi','1999999984','{loc2}'::uuid,'e3')"
                f") AS t(network_id,provider_system,provider_id,location_id,evidence_id)"
            )
            folded = await fold_flat_rows_into_factored_stage(conn, flat_sql, mem, sets)
            assert folded == 4
            set_entries = await conn.fetch(f'SELECT network_set_id,network_ids FROM pg_temp."{sets}" ORDER BY 1')
            assert [(entry["network_set_id"], entry["network_ids"]) for entry in set_entries] == [
                (1, [10, 20]),
                (2, [10]),
                (3, [20]),
                (4, [30]),
            ]
            mem_entries = await conn.fetch(
                f'SELECT provider_id,network_set_id,membership_rows FROM pg_temp."{mem}" ORDER BY 1,2'
            )
            assert [
                (entry["provider_id"], entry["network_set_id"], entry["membership_rows"]) for entry in mem_entries
            ] == [
                ("1234567893", 2, 2),
                ("1234567893", 3, 1),
                ("1999999984", 4, 1),
            ]
    finally:
        await conn.close()


async def _run_factored_hyperedge_mapping(conn, stage, approved_entries, matched_ids, generation):
    import ptg2_address_canon as native

    from process import network_fhir_typed_mapping as mapping

    approved_tbl = "approved_factored_" + uuid4().hex
    await conn.execute(
        f'CREATE TEMP TABLE "{approved_tbl}" (source_key text,source_generation text,network_id integer) ON COMMIT DROP'
    )
    await conn.executemany(
        f'INSERT INTO "{approved_tbl}" VALUES($1,$2,$3)',
        [(net_key, generation, net_id) for net_key, net_id in approved_entries],
    )
    prepared = mapping._PreparedBindingRows(f'pg_temp."{approved_tbl}"', len(approved_entries))
    suffix = uuid4().hex
    mem_stage, sets_stage = f"registry_factored_membership_{suffix}", f"registry_factored_sets_{suffix}"
    await create_factored_stage_tables(conn, mem_stage, sets_stage)
    table_names = await mapping.create_typed_mapping_tables(conn, membership_table=mem_stage)
    selected = mapping.TypedGraphMapping(stage, table_names, {})
    await mapping._office_inputs(conn, stage, selected, prepared)
    await conn.execute(
        f"INSERT INTO {selected.relation('bindings')} "
        "SELECT 'npi',provider_id,location_id,location_id::text,'npi',provider_id "
        f"FROM {selected.relation('offices')} WHERE location_id = ANY($1::uuid[])",
        matched_ids,
    )
    interner = native.FactoredNetworkSetInterner()
    totals = await mapping._map_pair_rows(conn, stage, selected, prepared, (generation,), factored_interner=interner)
    await copy_factored_sets_to_temp(conn, sets_stage, interner)
    return mem_stage, sets_stage, totals


@pytest.mark.asyncio
@pytest.mark.parametrize("is_factored_graph", [True, False])
async def test_factored_native_mapping_matches_flat(is_factored_graph):
    """Rust factored Stage 6A mapping matches flat pair totals on both v6 hyperedge and v5 pair graphs."""
    import ptg2_address_canon as native

    from process.network_fhir_typed_capture import LEGACY_TABLES, TABLES, _create_typed_capture_stage
    from tests.test_network_fhir_typed_bulk_capture_postgres import _BASE_URI, _fixture_wire_rows
    from tests.test_network_fhir_typed_hyperedge_postgres import _map_stage_end_to_end, _populate_stage

    if not hasattr(native, "FactoredNetworkSetInterner"):
        pytest.skip("FactoredNetworkSetInterner not built in active extension")
    conn = await asyncpg.connect(_test_dsn())
    graph_schema = f"factored_hg_{uuid4().hex[:12]}"
    try:
        async with conn.transaction():
            stage = await _create_typed_capture_stage(
                conn, graph_schema, table_names=TABLES if is_factored_graph else LEGACY_TABLES
            )
            await _populate_stage(
                conn, stage, _fixture_wire_rows(plan_tiers=False), SimpleNamespace(source_uri=_BASE_URI)
            )
            generation = "gen-" + uuid4().hex[:8]
            approved_entries = [("net-active", 101)]
            office_entries, _, _ = await _map_stage_end_to_end(conn, stage, approved_entries, [], generation)
            matched_ids = [entry[1] for entry in office_entries]
            _, flat_memberships, flat_totals = await _map_stage_end_to_end(
                conn, stage, approved_entries, matched_ids, generation
            )
            assert flat_totals["mapped_pair_rows"] > 0
            mem_stage, sets_stage, factored_totals = await _run_factored_hyperedge_mapping(
                conn, stage, approved_entries, matched_ids, generation
            )
            assert factored_totals == flat_totals
            expanded_entries = await conn.fetch(
                f"SELECT net.network_id,m.provider_system,m.provider_id,m.location_id "
                f'FROM pg_temp."{mem_stage}" m '
                f'JOIN pg_temp."{sets_stage}" s USING (network_set_id) '
                "CROSS JOIN LATERAL unnest(s.network_ids) AS net(network_id) "
                "CROSS JOIN LATERAL generate_series(1,(m.membership_rows / cardinality(s.network_ids))::bigint) AS occ"
            )
            assert sorted(tuple(entry) for entry in expanded_entries) == sorted(
                (member[0], member[1], member[2], member[3]) for member in flat_memberships
            )
            assert (
                await conn.fetchval(f'SELECT COALESCE(sum(membership_rows),0)::bigint FROM pg_temp."{mem_stage}"')
                == flat_totals["mapped_pair_rows"]
            )
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{graph_schema}" CASCADE')
        await conn.close()


async def _seed_preview_registry_tables(connection, control: str) -> str:
    await connection.execute(
        f"""CREATE TABLE "{control}".registry_approved_record (
          approved_revision bigint NOT NULL,record_kind text NOT NULL,record_key text NOT NULL,
          record_revision bigint NOT NULL,custom_revision bigint NOT NULL,record_json jsonb NOT NULL
        )"""
    )
    await connection.execute(
        f"""CREATE TABLE "{control}".registry_record_history (
          record_kind text NOT NULL,record_key text NOT NULL,revision bigint NOT NULL,
          custom_revision bigint NOT NULL,record_json jsonb NOT NULL
        )"""
    )
    for net_id in (10, 20):
        await connection.execute(
            f'INSERT INTO "{control}".registry_approved_record VALUES(1,$1,$2,1,1,$3::jsonb)',
            "network",
            str(net_id),
            json.dumps({"network_id": net_id, "archived": False}),
        )
    staging = f"preview_staging_{uuid4().hex[:12]}"
    await connection.execute(
        f'CREATE TEMP TABLE "{staging}" (record_kind text NOT NULL,record_key text NOT NULL,revision bigint NOT NULL) ON COMMIT DROP'
    )
    return f'pg_temp."{staging}"'


async def _assert_duplicate_address_rejects_orphan_binding(connection, control, copy_target, address_source, keys):
    from process.network_address_projection import NetworkAddressProjectionError
    from process.network_factored_membership import prepare_factored_accounting_work

    key_a, key_b = keys
    await connection.execute(f'ALTER TABLE "{control}".retained_addresses DROP CONSTRAINT retained_addresses_pkey')
    await connection.execute(f'DELETE FROM "{control}".retained_addresses WHERE location_key=$1', key_b)
    await connection.execute(
        f'INSERT INTO "{control}".retained_addresses VALUES($1,$2,$3,$4)',
        key_a,
        "npi",
        "1234567893",
        "dup addr a",
    )
    with pytest.raises(NetworkAddressProjectionError):
        await prepare_factored_accounting_work(
            connection, f'"{copy_target.schema_name}"', CompactOfficeSources(address_source)
        )


@pytest.mark.asyncio
async def test_factored_retained_source_impact_preview_and_accounting_guards(monkeypatch):
    """Revision-3 preview weights repeated observations accurately, and accounting rejects unknown/orphan bindings."""
    from process import registry_imported_selection_preview as preview
    from process.network_factored_membership import factored_native_accounting

    conn = await asyncpg.connect(_test_dsn())
    control = f"factored_preview_{uuid4().hex[:12]}"
    created_schemas = [control]
    try:
        async with conn.transaction():
            address_source = await _create_factored_test_env(conn, control, (10, 20))
            key_a, key_b = _loc_key("preview-a"), _loc_key("preview-b")
            loc_a, loc_b = uuid4(), uuid4()
            await conn.execute(
                f'INSERT INTO "{control}".retained_addresses VALUES($1,$2,$3,$4),($5,$6,$7,$8)',
                key_a,
                "npi",
                "1234567893",
                "addr a",
                key_b,
                "npi",
                "1999999984",
                "addr b",
            )
            office_entries = [
                ("npi", "1234567893", loc_a, [10, 20], 4, key_a),
                ("npi", "1234567893", loc_a, [20, 30], 2, key_a),
                ("npi", "1999999984", loc_b, [10, 30], 6, key_b),
            ]
            copy_target, _sealed, _retention = await _seed_factored_candidate(
                conn, control, address_source, office_entries
            )
            created_schemas.append(copy_target.schema_name)
            native_counts = await factored_native_accounting(
                conn, f'"{copy_target.schema_name}"', control, copy_target.candidate_id
            )
            assert (native_counts["raw_rows"], native_counts["unknown_network_rows"]) == (12, 4)
            await conn.execute(
                f"UPDATE \"{control}\".network_membership_candidate SET state='published' WHERE candidate_id=$1",
                UUID(copy_target.candidate_id),
            )
            staging = await _seed_preview_registry_tables(conn, control)
            monkeypatch.setattr(preview, "verify_registry_source_selection_receipt", lambda _cand: {"omitted_rows": 2})
            manifest = SimpleNamespace(
                candidate_id=copy_target.candidate_id,
                schema_name=copy_target.schema_name,
                approved_custom_revision=1,
            )
            impact = await preview._retained_source_impact(
                conn, SimpleNamespace(expected_approved_revision=1), staging, manifest, control
            )
            assert impact == {"status": "available", "mapped_rows": 8, "omitted_rows": 2, "unresolved_rows": 4}
            await _assert_duplicate_address_rejects_orphan_binding(
                conn, control, copy_target, address_source, (key_a, key_b)
            )
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _seed_approved_control_tables(connection, control_schema: str) -> ApprovedMembershipSource:
    from process.network_approved_membership_source import pin_approved_membership_source

    await connection.execute(
        f'CREATE TABLE "{control_schema}".registry_revision_control(id integer PRIMARY KEY,approved_revision bigint NOT NULL)'
    )
    await connection.execute(f'INSERT INTO "{control_schema}".registry_revision_control VALUES(1,1)')
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".registry_approved_record(
          approved_revision bigint NOT NULL,record_kind text NOT NULL,record_key text NOT NULL,
          record_revision bigint NOT NULL,custom_revision bigint NOT NULL,record_json jsonb NOT NULL)"""
    )
    await connection.execute(
        f"""CREATE TABLE "{control_schema}".network_serving_manifest(
          candidate_id uuid PRIMARY KEY,schema_revision integer NOT NULL,
          approved_custom_revision bigint NOT NULL,source_generations jsonb NOT NULL)"""
    )
    return await pin_approved_membership_source(connection, approved_revision=1, control_schema=control_schema)


def _factored_inventory_stage(
    approved: ApprovedMembershipSource,
    recipes: tuple,
    mem_stage: str,
    sets_stage: str,
    mapped_rows: int,
    *,
    omitted_rows: int = 3,
):
    from process.registry_source_inventory_contract import make_source_inventory_entry, source_inventory_root

    root = source_inventory_root(make_source_inventory_entry(index, recipe) for index, recipe in enumerate(recipes, 1))
    generations = tuple(f"{index + 1:064x}" for index in range(root.entry_count))
    stage_sha = hashlib.sha256(
        json.dumps(
            [root.recipes_sha256, approved.generation_id, sorted(generations), mapped_rows, omitted_rows],
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    stage = RegistrySourceRecipeStage(
        table_name=mem_stage,
        membership_rows=mapped_rows,
        omitted_rows=omitted_rows,
        generation_sha256=stage_sha,
        source_generations=generations,
        contribution_revision=4,
        inventory=True,
        factored_sets_table=sets_stage,
    )
    return root, stage


async def _assert_factored_selection_rejection_guards(
    connection, control, copy_target, recipes, approved, root, stage, command_stage
):
    from dataclasses import replace

    from process.registry_source_retention import RegistrySourceRetentionError
    from process.registry_source_selection_receipt import (
        RegistrySourceSelectionConflict,
        RegistrySourceSelectionError,
        build_registry_source_selection_receipt,
        record_registry_source_selection,
    )

    with pytest.raises(RegistrySourceSelectionError, match="^registry_source_selection_invalid$"):
        build_registry_source_selection_receipt(
            recipes, approved, replace(stage, table_name="registry_source_page_" + uuid4().hex), inventory_root=root
        )
    with pytest.raises(RegistrySourceSelectionError, match="^registry_source_selection_invalid$"):
        build_registry_source_selection_receipt(
            recipes, approved, replace(stage, factored_sets_table="bad_sets_name"), inventory_root=root
        )
    with pytest.raises(RegistrySourceSelectionError, match="^registry_source_selection_invalid$"):
        build_registry_source_selection_receipt(
            recipes,
            approved,
            replace(stage, selected_stage=replace(stage, factored_sets_table="registry_factored_sets_" + uuid4().hex)),
            inventory_root=root,
        )
    with pytest.raises(RegistrySourceRetentionError, match="^registry_source_retention_stage_invalid$"):
        await build_registry_source_retention(
            connection, replace(stage, table_name="registry_source_page_" + uuid4().hex), command_stage
        )
    flat_stage = replace(stage, table_name="registry_source_page_" + uuid4().hex, factored_sets_table=None)
    await connection.execute(f'CREATE TEMP TABLE "{flat_stage.table_name}"(ordinal bigint PRIMARY KEY)')
    with pytest.raises(RegistrySourceSelectionConflict, match="^registry_source_selection_conflict$"):
        await record_registry_source_selection(
            connection, copy_target, recipes, approved, flat_stage, control_schema=control
        )


async def _assert_temp_sum_conflict(connection, control, copy_target, recipes, approved, stage, loc_b):
    from process.registry_source_selection_receipt import (
        RegistrySourceSelectionConflict,
        record_registry_source_selection,
    )

    await connection.execute(f'DELETE FROM pg_temp."{stage.table_name}" WHERE provider_id=$1', "1999999984")
    with pytest.raises(RegistrySourceSelectionConflict, match="^registry_source_selection_conflict$"):
        await record_registry_source_selection(
            connection, copy_target, recipes, approved, stage, control_schema=control
        )
    await connection.execute(
        f'INSERT INTO pg_temp."{stage.table_name}" VALUES($1,$2,$3,$4,$5)',
        "npi",
        "1999999984",
        loc_b,
        2,
        6,
    )


async def _seed_factored_selection_candidate(
    connection,
    control: str,
    address_source: PinnedAddressSource,
    approved: ApprovedMembershipSource,
    recipes: tuple,
    stage: RegistrySourceRecipeStage,
    retention: dict,
    *,
    inventory_root=None,
):
    from process.registry_source_inventory_reference import INVENTORY_DIGEST_KEY, SourceInventoryReference
    from process.registry_source_recipe_store import RECIPE_DIGEST_KEY, canonical_registry_source_recipes

    cid = uuid4()
    schema_name = "network_candidate_" + cid.hex
    copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), str(cid), schema_name)
    recipe_digest = (
        inventory_root.recipes_sha256
        if inventory_root is not None
        else hashlib.sha256(canonical_registry_source_recipes(recipes).encode()).hexdigest()
    )
    generations_by_source = {
        "unified_address": address_source.generation_id,
        "custom_membership": approved.generation_id,
        "registry_source_membership": stage.generation_sha256,
        RECIPE_DIGEST_KEY: recipe_digest,
        INDEPENDENT_STORAGE_KEY: INDEPENDENT_STORAGE,
        "registry_source_retention": registry_source_retention_sha256(retention),
        **({INVENTORY_DIGEST_KEY: inventory_root.entries_sha256} if inventory_root is not None else {}),
    }
    source_options = (
        {"source_inventory": SourceInventoryReference(inventory_root)}
        if inventory_root is not None
        else {"source_recipes": recipes}
    )
    await create_network_candidate(
        connection,
        copy_target,
        source_generations=generations_by_source,
        approved_custom_revision=1,
        expected_head=0,
        expected_rows=retention["effective_rows"],
        control_schema=control,
        source_retention=retention,
        **source_options,
    )
    return cid, copy_target


async def _prepare_factored_selection_fixture(connection, control: str):
    from process.registry_source_recipe_store import canonical_registry_source_recipes
    from tests.registry_source_recipe_support import _example

    address_source = await _create_factored_test_env(connection, control, (10, 20, 30))
    approved = await _seed_approved_control_tables(connection, control)
    key_a, key_b = _loc_key("sel-a"), _loc_key("sel-b")
    loc_a, loc_b = uuid4(), uuid4()
    await connection.execute(
        f'INSERT INTO "{control}".retained_addresses VALUES($1,$2,$3,$4),($5,$6,$7,$8)',
        key_a,
        "npi",
        "1234567893",
        "sel addr a",
        key_b,
        "npi",
        "1999999984",
        "sel addr b",
    )
    # 2 factored rows sum to 12 logical membership rows (count(*) = 2 != 12).
    office_entries = [
        ("npi", "1234567893", loc_a, [10, 20], 6, key_a),
        ("npi", "1999999984", loc_b, [20, 30], 6, key_b),
    ]
    _, raw_stage, command_stage = await _stage_factored_inputs(connection, office_entries, ())
    command_stage = RegistryMembershipCommandStage(approved, command_stage.add_table, command_stage.remove_table, 0, 0)
    recipes = tuple(sorted((_example(0), _example(1)), key=lambda item: canonical_registry_source_recipes((item,))))
    root, stage = _factored_inventory_stage(approved, recipes, raw_stage.table_name, raw_stage.factored_sets_table, 12)
    retention = await build_registry_source_retention(connection, stage, command_stage)
    assert retention["revision"] == FACTORED_RETENTION_REVISION
    return SimpleNamespace(
        address_source=address_source,
        approved=approved,
        office_entries=office_entries,
        loc_b=loc_b,
        recipes=recipes,
        root=root,
        stage=stage,
        command_stage=command_stage,
        retention=retention,
    )


async def _assert_factored_inventory_selection_receipt(connection, control: str, fixture, created_schemas: list[str]):
    from process.registry_source_selection_receipt import (
        record_registry_source_selection,
        verify_registry_source_selection_receipt,
    )

    inv_cid, inv_target = await _seed_factored_selection_candidate(
        connection,
        control,
        fixture.address_source,
        fixture.approved,
        fixture.recipes,
        fixture.stage,
        fixture.retention,
        inventory_root=fixture.root,
    )
    created_schemas.append(inv_target.schema_name)
    inv_receipt = await record_registry_source_selection(
        connection, inv_target, fixture.recipes, fixture.approved, fixture.stage, control_schema=control
    )
    assert (inv_receipt["revision"], inv_receipt["mapped_rows"], inv_receipt["omitted_rows"]) == (2, 12, 3)
    assert (
        await record_registry_source_selection(
            connection, inv_target, fixture.recipes, fixture.approved, fixture.stage, control_schema=control
        )
        == inv_receipt
    )
    candidate_by_field = dict(
        await connection.fetchrow(
            f'SELECT * FROM "{control}".network_membership_candidate WHERE candidate_id=$1', inv_cid
        )
    )
    assert verify_registry_source_selection_receipt(candidate_by_field) == inv_receipt
    await _assert_factored_selection_rejection_guards(
        connection,
        control,
        inv_target,
        fixture.recipes,
        fixture.approved,
        fixture.root,
        fixture.stage,
        fixture.command_stage,
    )
    await _assert_temp_sum_conflict(
        connection, control, inv_target, fixture.recipes, fixture.approved, fixture.stage, fixture.loc_b
    )


@pytest.mark.asyncio
async def test_factored_source_selection_receipt_and_validated_candidate_postgres():
    """Factored stages record selection receipts via SUM(membership_rows) and clean up PreparedFactoredSlices."""
    from process.network_membership_validation import validate_network_membership_candidate
    from process.registry_source_selection_receipt import record_registry_source_selection

    conn = await asyncpg.connect(_test_dsn())
    control = f"factored_sel_{uuid4().hex[:12]}"
    created_schemas = [control]
    try:
        async with conn.transaction(isolation="repeatable_read"):
            fixture = await _prepare_factored_selection_fixture(conn, control)
            await _assert_factored_inventory_selection_receipt(conn, control, fixture, created_schemas)

            # Full composition + seal + validate_network_membership_candidate exercises _validated_candidate cleanup.
            _cid, copy_target = await _seed_factored_selection_candidate(
                conn,
                control,
                fixture.address_source,
                fixture.approved,
                fixture.recipes,
                fixture.stage,
                fixture.retention,
            )
            created_schemas.append(copy_target.schema_name)
            legacy_receipt = await record_registry_source_selection(
                conn, copy_target, fixture.recipes, fixture.approved, fixture.stage, control_schema=control
            )
            assert (legacy_receipt["revision"], legacy_receipt["mapped_rows"]) == (1, 12)
            await retain_registry_source_memberships(conn, copy_target, fixture.stage, control_schema=control)
            await materialize_registry_composition(
                conn, copy_target, fixture.command_stage, control_schema=control, source_stage=fixture.stage
            )
            await _populate_candidate_bindings(conn, copy_target.schema_name, fixture.office_entries)
            await seal_network_candidate(conn, copy_target, control_schema=control, source_stage=fixture.stage)

            report = await validate_network_membership_candidate(
                conn,
                copy_target,
                fixture.address_source,
                control_schema=control,
                office_sources=CompactOfficeSources(fixture.address_source),
            )
            assert report["valid"] is True
            assert (report["membership_rows"], report["distinct_memberships"], report["projected_locations"]) == (
                12,
                4,
                2,
            )
            assert report["registry_source_selection"] == legacy_receipt
    finally:
        for schema in reversed(created_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


async def _find_non_c_deterministic_collation(conn: asyncpg.Connection) -> str | None:
    return await conn.fetchval(
        """SELECT collname FROM pg_catalog.pg_collation
           WHERE collisdeterministic
             AND collname IN ('en_US.utf8', 'en_US.UTF-8', 'en_US', 'en-x-icu')
           ORDER BY CASE collname
             WHEN 'en_US.utf8' THEN 1 WHEN 'en_US.UTF-8' THEN 2 WHEN 'en_US' THEN 3 ELSE 4 END
           LIMIT 1"""
    )


async def _assert_pool_proxy_freeze(dsn: str, schema: str) -> None:
    from process import network_phase_transactions as phases

    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=1)
    released_proxy = None
    try:
        async with pool.acquire() as proxy:
            released_proxy = proxy
            assert phases.is_open_live_asyncpg_connection(proxy) is True
            assert phases.is_live_asyncpg_in_transaction(proxy) is False
            async with proxy.transaction():
                assert phases.is_live_asyncpg_in_transaction(proxy) is True
                before_wm = await proxy.fetchval("SHOW work_mem")
                async with phases.optional_build_settings_scope(proxy, extra_settings=(("work_mem", "64MB"),)):
                    assert await proxy.fetchval("SHOW work_mem") == "64MB"
                assert await proxy.fetchval("SHOW work_mem") == before_wm
                await proxy.execute(f'CREATE TABLE "{schema}".freeze_probe (id integer NOT NULL)')
                assert await phases.has_truncated_for_copy_freeze(proxy, schema, ("freeze_probe",), ("id",)) is True
        assert released_proxy is not None
        assert phases.is_open_live_asyncpg_connection(released_proxy) is False
        assert phases.is_live_asyncpg_in_transaction(released_proxy) is False
    finally:
        await pool.close()


def _assert_pk_provider_cond(plan_json: str) -> None:
    nodes = _find_plan_subtrees(json.loads(plan_json)[0]["Plan"])
    pk_scans = [node for node in nodes if node.get("Index Name") == "network_office_membership_pkey"]
    assert pk_scans, f"Expected network_office_membership_pkey scan in plan: {plan_json}"
    index_cond = str(pk_scans[0].get("Index Cond", ""))
    assert "provider_system" in index_cond and "provider_id" in index_cond


async def _seed_mixed_collation_tables(conn: asyncpg.Connection, schema: str, non_c_coll: str) -> None:
    coll_clause = f'COLLATE "{non_c_coll}"'
    await conn.execute(
        f'CREATE TABLE "{schema}".network_set_dict (network_set_id integer PRIMARY KEY, network_ids integer[] NOT NULL);'
        f'CREATE TABLE "{schema}".network_office_membership ('
        f"provider_system text NOT NULL, provider_id text {coll_clause} NOT NULL, "
        "location_id uuid NOT NULL, network_set_id integer NOT NULL, membership_rows bigint NOT NULL, "
        "PRIMARY KEY (provider_system, provider_id, location_id, network_set_id));"
        f'CREATE TABLE "{schema}".network_provider_only_evidence ('
        'network_id integer NOT NULL, provider_system text COLLATE "C" NOT NULL, '
        'provider_id text COLLATE "C" NOT NULL, evidence_id text COLLATE "C" NOT NULL, '
        "PRIMARY KEY (network_id, provider_system, provider_id, evidence_id));"
        f'INSERT INTO "{schema}".network_set_dict VALUES (1, ARRAY[10]);'
        f"INSERT INTO \"{schema}\".network_office_membership VALUES ('npi', '1000000001', '{uuid4()}', 1, 1);"
        f'INSERT INTO "{schema}".network_provider_only_evidence VALUES '
        f"(10, 'npi', '1000000001', repeat('a', 64)), (10, 'npi', '1000000002', repeat('b', 64));"
    )


@pytest.mark.asyncio
async def test_factored_mixed_collation_scope_and_pool_proxy_copy_freeze():
    """Mixed non-C/C collation scope queries qualify both PK keys without 42P21, and pool proxies freeze safely."""
    from api import network_provider_only_scope as po_scope_mod
    from process import registry_network_preservation as preservation

    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    schema = f"factored_mixcol_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await _assert_pool_proxy_freeze(dsn, schema)
        non_c_coll = await _find_non_c_deterministic_collation(conn)
        assert non_c_coll is not None
        await _seed_mixed_collation_tables(conn, schema, non_c_coll)
        resolved_coll = await po_scope_mod._resolve_membership_collation_sql(
            conn, SimpleNamespace(schema_name=schema, is_factored_membership=True)
        )
        assert non_c_coll in resolved_coll
        quoted_escaped = f"{po_scope_mod._quote_pg_ident('pg_catalog')}.{po_scope_mod._quote_pg_ident('c"copy')}"
        assert po_scope_mod._SAFE_COLLATION_SQL_RE.fullmatch(quoted_escaped) is not None
        assert po_scope_mod._SAFE_COLLATION_SQL_RE.fullmatch('"c"copy"') is None
        scope = po_scope_mod.NetworkProviderOnlyScope(
            schema_name=schema,
            office_network_ids=(10,),
            pure_po_network_ids=(),
            mixed_network_ids=(10,),
            base_schema=schema,
            base_table="network_office_membership",
            is_factored_membership=True,
            membership_collation_sql=resolved_coll,
        )
        mixed_sql = po_scope_mod._factored_mixed_po_npi_sql(scope, f'"{schema}"').replace(
            "CAST(:_po_mixed_network_ids AS integer[])", "ARRAY[10]::integer[]"
        )
        assert [int(entry["npi"]) for entry in await conn.fetch(mixed_sql)] == [1000000002]
        exists_sql = po_scope_mod._factored_mixed_office_exists_sql(
            scope, provider_id_expr="'1000000001' COLLATE \"C\"", network_id_expr="10"
        )
        assert await conn.fetchval(f"SELECT {exists_sql}") is True
        async with conn.transaction():
            await conn.execute("SET LOCAL enable_seqscan = off")
            _assert_pk_provider_cond(await conn.fetchval(f"EXPLAIN (FORMAT JSON) SELECT {exists_sql}"))
            _assert_pk_provider_cond(await conn.fetchval(f"EXPLAIN (FORMAT JSON) {mixed_sql}"))
        baseline = await preservation._load_baseline_from_tables(conn, f'"{schema}"')
        assert baseline[10].office_npi_count == 1 and baseline[10].provider_only_npi_count == 2
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


def _parse_mb(setting: str) -> int:
    return int(setting[:-2]) * 1024 if setting.endswith("GB") else int(setting[:-2])


def test_factored_index_job_budgets():
    """C-collated DBs omit provider_c_set_idx and keep peak parallel index budget at 4 GiB / 10 workers."""
    from process import network_factored_composition_parallel as parallel_mod

    c_jobs_by_name = {
        job.name: job
        for job in parallel_mod._factored_index_jobs(
            '"scratch"', has_int_gin=True, should_include_sets=True, should_build_provider_c_index=False
        )
    }
    assert set(c_jobs_by_name) == {"factored_mem_pk", "factored_mem_set_idx", "factored_sets_pk", "factored_sets_gin"}
    assert c_jobs_by_name["factored_mem_pk"].extra_settings == (
        ("maintenance_work_mem", "2GB"),
        ("max_parallel_maintenance_workers", "5"),
    )
    assert c_jobs_by_name["factored_mem_set_idx"].extra_settings == (
        ("maintenance_work_mem", "1536MB"),
        ("max_parallel_maintenance_workers", "4"),
    )
    peak_c_jobs = (
        c_jobs_by_name["factored_mem_pk"],
        c_jobs_by_name["factored_mem_set_idx"],
        c_jobs_by_name["factored_sets_gin"],
    )
    assert sum(_parse_mb(dict(job.extra_settings)["maintenance_work_mem"]) for job in peak_c_jobs) == 4096
    assert sum(int(dict(job.extra_settings)["max_parallel_maintenance_workers"]) for job in peak_c_jobs) == 10

    non_c_jobs_by_name = {
        job.name: job
        for job in parallel_mod._factored_index_jobs(
            '"scratch"', has_int_gin=True, should_include_sets=True, should_build_provider_c_index=True
        )
    }
    assert set(non_c_jobs_by_name) == {
        "factored_mem_pk",
        "factored_mem_set_idx",
        "factored_mem_prov_idx",
        "factored_sets_pk",
        "factored_sets_gin",
    }
    assert non_c_jobs_by_name["factored_mem_pk"].extra_settings == (
        ("maintenance_work_mem", "2GB"),
        ("max_parallel_maintenance_workers", "4"),
    )
    assert non_c_jobs_by_name["factored_mem_set_idx"].extra_settings == (
        ("maintenance_work_mem", "1GB"),
        ("max_parallel_maintenance_workers", "3"),
    )
    assert non_c_jobs_by_name["factored_mem_prov_idx"].extra_settings == (
        ("maintenance_work_mem", "1GB"),
        ("max_parallel_maintenance_workers", "3"),
    )


@pytest.mark.parametrize("is_c_db", [True, False])
@pytest.mark.asyncio
async def test_provider_c_index_collation_gate(monkeypatch, is_c_db: bool):
    """Serial factored indexing omits provider_c_set_idx on C/POSIX DBs and retains it on non-C DBs."""
    from process import network_factored_composition_parallel as parallel_mod
    from process import network_factored_membership as mem_mod

    conn = await asyncpg.connect(_test_dsn())
    schema = f"factored_col_idx_{uuid4().hex[:10]}"
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await mem_mod.create_factored_membership_tables(conn, f'"{schema}"')

        async def _has_c_default(_conn) -> bool:
            return is_c_db

        monkeypatch.setattr(mem_mod, "has_c_default_database_collation", _has_c_default)
        await mem_mod._create_factored_indexes(
            conn, f'"{schema}".{FACTORED_SET_DICT_TABLE}', f'"{schema}".{FACTORED_MEMBERSHIP_TABLE}'
        )
        index_names = {
            entry["indexname"]
            for entry in await conn.fetch("SELECT indexname FROM pg_catalog.pg_indexes WHERE schemaname = $1", schema)
        }
        assert (f"{FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx" in index_names) is (not is_c_db)
        assert f"{FACTORED_MEMBERSHIP_TABLE}_provider_c_set_idx" in parallel_mod._ALLOWED_SCRATCH_INDEXES
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()
