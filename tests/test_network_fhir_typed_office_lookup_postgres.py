# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native bounded office-lookup parity; synthetic rows do not establish Source custody."""

import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import asyncpg
import pytest

from process import network_fhir_typed_mapping as mapping
from process import network_fhir_typed_office_lookup as lookup
from process.network_fhir_typed_sql import PAIR_DDL
from tests.test_network_serving_schema_postgres import serving_schema as serving_schema

pytestmark = pytest.mark.asyncio
_ADDRESS = ("123 Example St", None, "Boston", "MA", "02110", "US")
_TAIL_ADDRESS = ("456 Example St", None, "Boston", "MA", "02110", "US")
_PROVIDER = "1234567893"


async def _fixture(connection):
    import ptg2_address_canon as native

    canonical = native.canonicalize_batch([_ADDRESS, _TAIL_ADDRESS])
    keys = [UUID(canonical_address["address_key"]) for canonical_address in canonical]
    await connection.execute("""CREATE TEMP TABLE lookup_addresses(
        location_key text PRIMARY KEY,entity_type text,entity_id text,npi bigint,address_key uuid,
        type text,address_precision text,inferred_npi bigint,
        first_line text,second_line text,city_name text,state_name text,postal_code text,country_code text)""")
    await connection.execute(
        "CREATE INDEX lookup_addresses_service_key_npi ON lookup_addresses(address_key,npi) "
        "WHERE type IN ('primary','secondary','practice','site') AND address_key IS NOT NULL"
    )
    for index, address in enumerate((_ADDRESS, _ADDRESS, _ADDRESS, _ADDRESS, _TAIL_ADDRESS)):
        await connection.execute(
            "INSERT INTO lookup_addresses VALUES($1,'npi',$2,$3,$4,'practice','street',NULL,$5,$6,$7,$8,$9,$10)",
            str(index),
            _PROVIDER if index in (2, 4) else "unrelated-nonnumeric",
            int(_PROVIDER),
            keys[1 if index == 4 else 0],
            *address,
        )
    mappings = []
    for sites in ((1, 2), (3, 4)):
        names = await mapping.create_typed_mapping_tables(connection)
        selected = mapping.TypedGraphMapping(None, names, {})
        for site in sites:
            key_index = int(site == 4)
            await connection.execute(
                "INSERT INTO " + selected.relation("offices") + " VALUES($1,$2,$3,$4)",
                "1000000004" if site == 2 else _PROVIDER,
                UUID(int=site),
                keys[key_index],
                canonical[key_index]["identity_key"],
            )
        mappings.append(selected)
    return SimpleNamespace(schema_name="pg_temp", table_name="lookup_addresses"), mappings


async def _lookup_rows(connection):
    companions = await connection.fetch(
        "SELECT relname FROM pg_class WHERE relnamespace=pg_my_temp_schema() AND relkind='r' "
        "AND (relname LIKE 'typed_map_offices_%_keys' OR relname LIKE 'typed_map_offices_%_matches')"
    )
    return sum(
        [
            await connection.fetchval("SELECT count(*) FROM pg_temp." + mapping._identifier(row["relname"]))
            for row in companions
        ]
    )


class ObservedConnection:
    def __init__(self, connection, *, cancel_page=None):
        self.connection, self.cancel_page, self.pages, self.statements = connection, cancel_page, [], []

    def __getattr__(self, name):
        return getattr(self.connection, name)

    async def fetchrow(self, query, *arguments):
        if "AS scanned" in query:
            self.statements.append((query, arguments))
            if len(self.pages) == self.cancel_page:
                raise asyncio.CancelledError()
            row = await self.connection.fetchrow(query, *arguments)
            self.pages.append(row["scanned"])
            return row
        return await self.connection.fetchrow(query, *arguments)


async def test_shared_lookup_pages_requested_keys_and_keeps_missing_offices(serving_schema, monkeypatch):
    connection, _, _ = serving_schema
    monkeypatch.setattr(lookup, "_REQUEST_PAGE_ROWS", 2)
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        observed = ObservedConnection(connection)
        async with lookup.typed_office_lookup(
            observed, [row.table_names["offices"] for row in mappings], address
        ) as matches:
            assert await connection.fetchval("SELECT count(*) FROM " + matches) == 2
            for selected in mappings:
                await mapping._match_offices(connection, selected, address, matches)
        assert observed.pages == [2, 1, 0]
        actual_offices = [
            tuple(row)
            for selected in mappings
            for row in await connection.fetch(
                "SELECT location_id,location_key FROM "
                + selected.relation("offices")
                + " LEFT JOIN "
                + selected.relation("bindings")
                + " USING(provider_id,location_id) ORDER BY location_id"
            )
        ]
        assert actual_offices == [(UUID(int=1), "2"), (UUID(int=2), None), (UUID(int=3), "2"), (UUID(int=4), "4")]
        assert await _lookup_rows(connection) == 0
        assert await connection.fetchval("SELECT count(*) FROM lookup_addresses") == 5


async def test_office_page_respects_byte_limit(serving_schema, monkeypatch):
    connection, _, _ = serving_schema
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        selected = mappings[0]
        office_table = selected.relation("offices")
        async with lookup.typed_office_lookup(connection, [selected.table_names["offices"]], address) as matches:
            await connection.execute(
                "UPDATE " + office_table + " SET canonical_identity=repeat('x',1000) WHERE provider_id<>$1",
                _PROVIDER,
            )
            monkeypatch.setattr(mapping, "_OFFICE_PAGE_BYTES", 800)
            with pytest.raises(ValueError, match="office_bounds"):
                await mapping._match_offices(connection, selected, address, matches)
            assert await connection.fetchval("SELECT count(*) FROM " + selected.relation("bindings")) == 0
            await connection.execute(
                "UPDATE " + office_table + " SET canonical_identity=repeat('x',650) WHERE provider_id<>$1",
                _PROVIDER,
            )
            await mapping._match_offices(connection, selected, address, matches)
            assert await connection.fetchval("SELECT location_key FROM " + selected.relation("bindings")) == "2"


async def _mixed_offices(connection, selected):
    import ptg2_address_canon as native

    addresses = [(line, *_ADDRESS[1:]) for line in ("789 Example St", "901 Example St", "234 Example St")]
    canonical = native.canonicalize_batch(addresses)
    for site, normalized in enumerate(canonical, 5):
        await connection.execute(
            "INSERT INTO " + selected.relation("offices") + " VALUES($1,$2,$3,$4)",
            _PROVIDER,
            UUID(int=site),
            UUID(normalized["address_key"]),
            normalized["identity_key"],
        )
    for key, index, address in (
        ("wrong-canonical", 0, _ADDRESS),
        ("uncanonicalizable", 1, (None, None, None, None, None, "US")),
        ("ambiguous-one", 2, addresses[2]),
        ("ambiguous-two", 2, addresses[2]),
        ("ambiguous-three", 2, addresses[2]),
    ):
        await connection.execute(
            "INSERT INTO lookup_addresses VALUES($1,'npi',$2,$3,$4,'practice','street',NULL,$5,$6,$7,$8,$9,$10)",
            key,
            _PROVIDER,
            int(_PROVIDER),
            UUID(canonical[index]["address_key"]),
            *address,
        )
    assert native.canonicalize_batch([(None, None, None, None, None, "US")])[0]["address_key"] is None


async def _pair_accounting(connection, selected):
    await connection.execute("CREATE TEMP TABLE lookup_pairs(" + PAIR_DDL + ")")
    await connection.execute(
        "INSERT INTO lookup_pairs SELECT 'network-one','npi',provider_id,location_id,address_key,canonical_identity,"
        "'PractitionerRole','role-'||location_id::text,location_id::text,'direct',3 FROM "
        + selected.relation("offices")
    )
    count = await connection.fetchval("SELECT count(*) FROM lookup_pairs")
    stage = SimpleNamespace(
        relation=lambda _kind: "pg_temp.lookup_pairs",
        document={"counts": {"pair_rows": count, "reference_rows": count * 3}},
    )
    bindings = (
        "approved_network_bindings AS (SELECT $1::integer network_id,$2::jsonb record_json,"
        "$3::text source,$4::text schema,$5::text dataset,$6::text producer,$7::text edition)"
    )
    binding_by_field = {"source_key": "network-one", "source_scope_json": {"source_generation": "generation-one"}}
    totals = await mapping._map_pair_rows(
        connection,
        stage,
        selected,
        bindings,
        (1, json.dumps(binding_by_field), None, None, None, None, None, "generation-one"),
    )
    offices = await mapping._require_mapping_counts(connection, stage, selected, totals)
    await connection.execute("DROP TABLE lookup_pairs")
    return totals, dict(offices)


async def test_mixed_lookup_omits_invalid_and_ambiguous_offices_with_exact_accounting(serving_schema, monkeypatch):
    import ptg2_address_canon as native

    connection, _, _ = serving_schema
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        await _mixed_offices(connection, mappings[1])
        target_name = (
            "canonicalize_address_keys_batch"
            if hasattr(native, "canonicalize_address_keys_batch")
            else "canonicalize_batch"
        )
        original, batch_sizes = getattr(native, target_name), []

        def observed(rows):
            batch_sizes.append(len(rows))
            return original(rows)

        monkeypatch.setattr(native, target_name, observed)
        async with lookup.typed_office_lookup(
            connection, [selected.table_names["offices"] for selected in mappings], address
        ) as matches:
            assert (
                await connection.fetchval(f"SELECT count(*) FROM {matches} WHERE location_key LIKE 'ambiguous-%'") == 2
            )
            for selected in mappings:
                await mapping._match_offices(connection, selected, address, matches)
        assert batch_sizes == [1, 4]
        actual_bindings = [
            tuple(binding_row)
            for selected in mappings
            for binding_row in await connection.fetch(
                "SELECT location_id,location_key FROM " + selected.relation("bindings") + " ORDER BY location_id"
            )
        ]
        assert actual_bindings == [(UUID(int=1), "2"), (UUID(int=3), "2"), (UUID(int=4), "4")]
        for selected, matched, missing in ((mappings[0], 1, 1), (mappings[1], 2, 3)):
            totals, offices = await _pair_accounting(connection, selected)
            assert offices == {"matched_offices": matched, "missing_offices": missing}
            assert totals == {
                "mapped_pair_rows": matched,
                "mapped_reference_rows": matched * 3,
                "unapproved_pair_rows": 0,
                "unapproved_reference_rows": 0,
                "unmatched_office_pair_rows": missing,
                "unmatched_office_reference_rows": missing * 3,
            }
            assert await connection.fetchval("SELECT count(*) FROM " + selected.relation("memberships")) == matched
        assert await _lookup_rows(connection) == 0
        assert await connection.fetchval("SELECT count(*) FROM lookup_addresses") == 10


async def test_office_acceptance_keeps_full_identity_and_native_result_shape_checks():
    import ptg2_address_canon as native

    canonical = native.canonicalize_batch([_ADDRESS])
    office_by_field = {
        "provider_id": _PROVIDER,
        "location_id": UUID(int=1),
        "matched_key": "one",
        "address_key": UUID(canonical[0]["address_key"]),
        "canonical_identity": canonical[0]["identity_key"] + "changed",
    }
    assert mapping._accepted_office_rows([office_by_field], canonical) == []
    with pytest.raises(ValueError):
        mapping._accepted_office_rows([office_by_field], [])
    with pytest.raises(ValueError):
        mapping._accepted_office_rows([office_by_field], [{**canonical[0], "address_key": "invalid"}])


async def test_cancelled_partial_scan_rolls_back_lookup_tables(serving_schema, monkeypatch):
    connection, _, _ = serving_schema
    monkeypatch.setattr(lookup, "_REQUEST_PAGE_ROWS", 2)
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        observed = ObservedConnection(connection, cancel_page=2)
        with pytest.raises(asyncio.CancelledError):
            async with lookup.typed_office_lookup(observed, [row.table_names["offices"] for row in mappings], address):
                pytest.fail("cancelled scan cannot expose a partial lookup")
        assert observed.pages == [2, 1] and await _lookup_rows(connection) == 0
        assert await connection.fetchval("SELECT count(*) FROM lookup_addresses") == 5


async def test_mapping_failure_rolls_back_earlier_office_updates(serving_schema):
    connection, _, _ = serving_schema
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        with pytest.raises(ValueError, match="later_mapping_failed"):
            async with lookup.typed_office_lookup(
                connection, [row.table_names["offices"] for row in mappings], address
            ) as matches:
                await mapping._match_offices(connection, mappings[0], address, matches)
                assert await connection.fetchval("SELECT count(*) FROM " + mappings[0].relation("bindings")) == 1
                raise ValueError("later_mapping_failed")
        assert await connection.fetchval("SELECT count(*) FROM " + mappings[0].relation("bindings")) == 0
        assert await _lookup_rows(connection) == 0


async def test_precreated_mapping_companions_work_in_read_only_snapshot(serving_schema):
    connection, _, _ = serving_schema
    address, mappings = await _fixture(connection)
    names = await mapping.create_typed_mapping_tables(connection)
    assert set(names) == {"provider_only", "offices", "memberships", "bindings"}
    async with connection.transaction(isolation="repeatable_read", readonly=True):
        selected = await mapping._mapping_workspace(connection, None, names)
        expected_name_by_kind = {
            **names,
            "office_keys": names["offices"] + "_keys",
            "office_matches": names["offices"] + "_matches",
        }
        assert selected.table_names == expected_name_by_kind
        assert {kind: selected.relation(kind) for kind in expected_name_by_kind} == {
            kind: 'pg_temp."' + name + '"' for kind, name in expected_name_by_kind.items()
        }
        await connection.execute(
            "INSERT INTO " + selected.relation("offices") + " SELECT * FROM " + mappings[0].relation("offices")
        )
        async with lookup.typed_office_lookup(connection, [names["offices"]], address) as matches:
            await mapping._match_offices(connection, selected, address, matches)
        assert await connection.fetchval("SHOW transaction_read_only") == "on"
        assert await connection.fetchval("SELECT count(*) FROM " + selected.relation("bindings")) == 1
        assert await _lookup_rows(connection) == 0


async def test_writable_mappings_share_one_lookup_pair(serving_schema):
    connection, _, _ = serving_schema
    first = await mapping._mapping_workspace(connection, None, None)
    second = await mapping._mapping_workspace(connection, None, None, shared_office=first.table_names["offices"])
    assert first.relation("offices") != second.relation("offices")
    for kind, independent_name in lookup.office_lookup_names(second.table_names["offices"]).items():
        assert first.relation(kind) == second.relation(kind)
        assert await connection.fetchval("SELECT to_regclass($1)", "pg_temp." + independent_name) is None


@pytest.fixture
async def office_input_pairs(serving_schema):
    connection, _, _ = serving_schema
    await connection.execute("CREATE TEMP TABLE office_input_pairs(" + PAIR_DDL + ")")
    await connection.execute(
        """INSERT INTO office_input_pairs
        SELECT CASE WHEN n=5003 THEN 'excluded' ELSE 'approved' END,'npi',$1,
          md5(CASE WHEN n IN (1,5002,5003) THEN 'first' ELSE 'second' END)::uuid,
          md5('address')::uuid,CASE WHEN n=5003 THEN 'different' ELSE 'same' END,
          'PractitionerRole',lpad(n::text,5,'0'),'location','direct',1 FROM generate_series(1,5003) n""",
        _PROVIDER,
    )
    stage = SimpleNamespace(relation=lambda kind: "pg_temp.office_input_pairs")
    selected = mapping.TypedGraphMapping(stage, await mapping.create_typed_mapping_tables(connection), {})
    return connection, stage, selected


async def _office_approval(connection, indexed, keys):
    if not indexed:
        return keys
    await connection.execute("CREATE TEMP TABLE IF NOT EXISTS office_bound_keys(source_key text PRIMARY KEY)")
    await connection.execute("TRUNCATE pg_temp.office_bound_keys")
    await connection.execute("INSERT INTO pg_temp.office_bound_keys SELECT unnest($1::text[])", keys)
    return mapping._PreparedBindingRows("pg_temp.office_bound_keys", len(keys))


@pytest.mark.parametrize("indexed", [False, True])
async def test_streamed_office_inputs_keep_only_approved_identities(office_input_pairs, indexed):
    connection, stage, selected = office_input_pairs
    observed = SimpleNamespace(
        execute=AsyncMock(wraps=connection.execute),
        fetchrow=AsyncMock(wraps=connection.fetchrow),
        fetchval=AsyncMock(wraps=connection.fetchval),
    )
    empty = await _office_approval(connection, indexed, [])
    async with connection.transaction(readonly=True):
        await mapping._office_inputs(connection, stage, selected, empty)
        assert await connection.fetchval("SELECT count(*) FROM " + selected.relation("offices")) == 0
    approved = await _office_approval(connection, indexed, ["approved"])
    async with connection.transaction(readonly=True):
        await mapping._office_inputs(observed, stage, selected, approved)
        assert await connection.fetchval(
            "SELECT array_agg(canonical_identity) FROM " + selected.relation("offices")
        ) == [
            "same",
            "same",
        ]
    assert (observed.execute.await_count, observed.fetchrow.await_count, observed.fetchval.await_count) == (1, 0, 1)


@pytest.mark.parametrize("field,value", [("address_key", UUID(int=1)), ("canonical_identity", "different")])
@pytest.mark.parametrize("indexed", [False, True])
async def test_office_inputs_reject_conflict_with_earlier_graph(office_input_pairs, field, value, indexed):
    """An office already added by an earlier graph must agree with this graph's pairs."""
    connection, stage, selected = office_input_pairs
    offices = selected.relation("offices")
    approved = await _office_approval(connection, indexed, ["approved"])
    with pytest.raises(ValueError, match="registry_fhir_typed_office_collision"):
        async with connection.transaction():
            await mapping._office_inputs(connection, stage, selected, approved)
            await connection.execute(f"UPDATE {offices} SET {field}=$1 WHERE location_id=md5('first')::uuid", value)
            await mapping._office_inputs(connection, stage, selected, approved)
    assert await connection.fetchval("SELECT count(*) FROM " + offices) == 0


@pytest.mark.parametrize("field,value", [("address_key", UUID(int=1)), ("canonical_identity", "different")])
@pytest.mark.parametrize("indexed", [False, True])
async def test_streamed_office_inputs_roll_back_distant_conflicts(office_input_pairs, field, value, indexed):
    connection, stage, selected = office_input_pairs
    await connection.execute(f"UPDATE pg_temp.office_input_pairs SET {field}=$1 WHERE resource_id='05002'", value)
    approved = await _office_approval(connection, indexed, ["approved"])
    with pytest.raises(ValueError, match="registry_fhir_typed_office_collision"):
        async with connection.transaction(readonly=True):
            await mapping._office_inputs(connection, stage, selected, approved)
    assert await connection.fetchval("SELECT count(*) FROM " + selected.relation("offices")) == 0


async def test_copy_bytes_chunks_splits_bounded_memoryviews():
    empty_chunks = [chunk async for chunk in lookup.copy_bytes_chunks(b"", chunk_bytes=4)]
    assert empty_chunks == []
    exact_chunks = [chunk async for chunk in lookup.copy_bytes_chunks(b"abcd", chunk_bytes=4)]
    assert len(exact_chunks) == 1 and isinstance(exact_chunks[0], memoryview) and bytes(exact_chunks[0]) == b"abcd"
    split_chunks = [chunk async for chunk in lookup.copy_bytes_chunks(b"abcdefghij", chunk_bytes=4)]
    assert [bytes(chunk) for chunk in split_chunks] == [b"abcd", b"efgh", b"ij"]
    assert all(isinstance(chunk, memoryview) for chunk in split_chunks)
    with pytest.raises(ValueError, match="copy_chunk_bytes_invalid"):
        await anext(lookup.copy_bytes_chunks(b"abc", chunk_bytes=0))


async def test_native_office_inputs_stream_multi_chunk_binary_copy(office_input_pairs, monkeypatch):
    connection, stage, selected = office_input_pairs
    collector_cls = mapping._native_mapping_class("TypedOfficeInputCollector")
    if collector_cls is None:
        pytest.skip("TypedOfficeInputCollector native extension is unavailable")
    chunk_counts = []
    original_copy_to_table = connection.copy_to_table

    async def observed_copy_to_table(*args, source, **kwargs):
        chunks = [bytes(chunk) async for chunk in source]
        chunk_counts.append(len(chunks))
        assert len(chunks) > 1 and max(len(chunk) for chunk in chunks) <= 32

        async def replay():
            for chunk in chunks:
                yield memoryview(chunk)

        return await original_copy_to_table(*args, source=replay(), **kwargs)

    monkeypatch.setattr(lookup, "_COPY_IN_CHUNK_BYTES", 32)
    observed = SimpleNamespace(
        copy_from_query=connection.copy_from_query,
        copy_to_table=observed_copy_to_table,
        fetchval=connection.fetchval,
    )
    async with connection.transaction(readonly=True):
        await mapping._office_inputs_native(observed, stage, selected, ["approved"], collector_cls)
        office_rows = await connection.fetch(
            "SELECT provider_id, canonical_identity FROM " + selected.relation("offices") + " ORDER BY location_id"
        )
    assert [tuple(office_row) for office_row in office_rows] == [(_PROVIDER, "same"), (_PROVIDER, "same")]
    assert chunk_counts and all(count > 1 for count in chunk_counts)


async def test_requested_keys_defers_pk_across_fresh_and_truncated_reuse(serving_schema):
    connection, _, _ = serving_schema
    async with connection.transaction():
        await connection.execute(
            "CREATE TEMP TABLE def_off_a(provider_id text NOT NULL,location_id uuid NOT NULL,"
            "address_key uuid NOT NULL,canonical_identity text NOT NULL,PRIMARY KEY(provider_id,location_id))"
        )
        await connection.execute(
            "CREATE TEMP TABLE def_off_b(provider_id text NOT NULL,location_id uuid NOT NULL,"
            "address_key uuid NOT NULL,canonical_identity text NOT NULL,PRIMARY KEY(provider_id,location_id))"
        )
        shared_key = UUID(int=10)
        extra_key = UUID(int=20)
        await connection.execute(
            "INSERT INTO pg_temp.def_off_a VALUES($1,$2,$3,'x'),($1,$4,$5,'y')",
            _PROVIDER,
            UUID(int=1),
            shared_key,
            UUID(int=2),
            extra_key,
        )
        await connection.execute(
            "INSERT INTO pg_temp.def_off_b VALUES($1,$2,$3,'x')",
            _PROVIDER,
            UUID(int=3),
            shared_key,
        )
        await lookup.create_office_lookup_tables(connection, "def_off_a")
        lookup_name_by_kind = lookup.office_lookup_names("def_off_a")
        requested = "pg_temp." + lookup_name_by_kind["office_keys"]
        offices = ["pg_temp.def_off_a", "pg_temp.def_off_b"]
        for _attempt in range(2):
            inserted_count = await lookup._requested_keys(connection, offices, requested, defer_primary_key=True)
            assert inserted_count == 2
            has_pk = await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
                requested,
            )
            assert has_pk is True
            stored_rows = await connection.fetch(
                f"SELECT provider_id,address_key FROM {requested} ORDER BY address_key"
            )
            assert [tuple(entry) for entry in stored_rows] == [(_PROVIDER, shared_key), (_PROVIDER, extra_key)]
            await connection.execute(f"TRUNCATE {requested}")


async def test_single_partition_scan_skips_bound_query_and_matches_paged(serving_schema, monkeypatch):
    connection, _, _ = serving_schema
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        office_names = [selected.table_names["offices"] for selected in mappings]
        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 100)
        original_bound = lookup._next_requested_page_bound_with_count
        bound_calls = []

        async def fail_bound(*_args, **_kwargs):
            bound_calls.append(1)
            raise AssertionError("single-partition scan must not call _next_requested_page_bound_with_count")

        monkeypatch.setattr(lookup, "_next_requested_page_bound_with_count", fail_bound)
        async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True) as verified:
            scan_rows = await connection.fetch(
                f"SELECT provider_id,address_key,location_key,canonical_identity FROM {verified.relation} "
                "ORDER BY provider_id,address_key"
            )
        assert not bound_calls
        monkeypatch.setattr(lookup, "_next_requested_page_bound_with_count", original_bound)
        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 100)
        async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True) as paged:
            paged_rows = await connection.fetch(
                f"SELECT provider_id,address_key,location_key,canonical_identity FROM {paged.relation} "
                "ORDER BY provider_id,address_key"
            )
        assert [tuple(entry) for entry in scan_rows] == [tuple(entry) for entry in paged_rows]


async def test_single_partition_scan_skips_requested_pk_and_restores_after_truncate(serving_schema, monkeypatch):
    connection, _, _ = serving_schema
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        office_names = [selected.table_names["offices"] for selected in mappings]
        requested = "pg_temp." + lookup.office_lookup_names(office_names[0])["office_keys"]

        async def _has_pk() -> bool:
            return bool(
                await connection.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
                    requested,
                )
            )

        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 100)
        async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True):
            assert await _has_pk() is False
        assert await _has_pk() is True

        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 1)
        async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True):
            assert await _has_pk() is True
        assert await _has_pk() is True

        # Savepoint rollback after skipping requested PK restores the initial PK cleanly.
        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 100)
        with pytest.raises(RuntimeError, match="lookup_abort"):
            async with connection.transaction():
                async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True):
                    assert await _has_pk() is False
                    raise RuntimeError("lookup_abort")
        assert await _has_pk() is True


async def _is_schema_removed(connection, schema_name: str) -> bool:
    return await connection.fetchval("SELECT pg_catalog.to_regnamespace($1::text) IS NULL", schema_name) is True


async def test_parallel_lookup_schema_materializes_unlogged_and_cleans_up(serving_schema, monkeypatch):
    connection, _, _ = serving_schema
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        office_names = [selected.table_names["offices"] for selected in mappings]
        original_schema_cm = lookup._parallel_lookup_schema
        captured_schemas: list[str] = []

        @asynccontextmanager
        async def _capture_schema(conn):
            async with original_schema_cm(conn) as schema_name:
                if schema_name is not None:
                    captured_schemas.append(schema_name)
                yield schema_name

        monkeypatch.setattr(lookup, "_parallel_lookup_schema", _capture_schema)
        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 100)
        async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True) as single_res:
            single_rows = await connection.fetch(
                f"SELECT provider_id,address_key,location_key,canonical_identity FROM {single_res.relation} "
                "ORDER BY provider_id,address_key"
            )
        assert captured_schemas and await _is_schema_removed(connection, captured_schemas[-1])

        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 1)
        async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True) as multi_res:
            multi_rows = await connection.fetch(
                f"SELECT provider_id,address_key,location_key,canonical_identity FROM {multi_res.relation} "
                "ORDER BY provider_id,address_key"
            )
        assert [tuple(entry) for entry in single_rows] == [tuple(entry) for entry in multi_rows]
        assert await _is_schema_removed(connection, captured_schemas[-1])

        # Simulate failure inside _materialize_parallel_requested and verify pg_temp.office_keys is preserved.
        requested = "pg_temp." + lookup.office_lookup_names(office_names[0])["office_keys"]

        async def _fail_materialize(*_args, **_kwargs):
            raise RuntimeError("materialize_boom")

        monkeypatch.setattr(lookup, "_materialize_parallel_requested", _fail_materialize)
        with pytest.raises(RuntimeError, match="materialize_boom"):
            async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True):
                raise AssertionError("expected materialize failure")
        assert await connection.fetchval("SELECT to_regclass($1::text) IS NOT NULL", requested) is True
        assert await _is_schema_removed(connection, captured_schemas[-1])


async def test_parallel_lookup_schema_cleans_up_after_phased_commit_failure(serving_schema, monkeypatch):
    from process import network_phase_transactions as phases

    connection, _, _ = serving_schema
    observed_schema_list: list[str] = []
    original_materialize = lookup._materialize_parallel_requested

    async def _commit_then_fail(conn, parallel_schema, requested, bounds, *, row_count=None):
        observed_schema_list.append(parallel_schema)
        await original_materialize(conn, parallel_schema, requested, bounds, row_count=row_count)
        await phases.commit_phase(conn)
        await conn.execute("SELECT 1 / 0")

    monkeypatch.setattr(lookup, "_materialize_parallel_requested", _commit_then_fail)
    with pytest.raises(asyncpg.DivisionByZeroError):
        async with phases.phased_transaction(connection, isolation="repeatable_read"):
            async with lookup._parallel_lookup_schema(connection) as parallel_schema:
                assert parallel_schema is not None
                await connection.execute("CREATE TEMP TABLE _ph_req(provider_id text, address_key uuid)")
                await lookup._materialize_parallel_requested(connection, parallel_schema, "pg_temp._ph_req", None)
    assert observed_schema_list and await _is_schema_removed(connection, observed_schema_list[0])


async def test_parallel_lookup_schema_cleans_up_resurrected_schema_on_later_rollback(serving_schema):
    from process import network_phase_transactions as phases

    connection, _, _ = serving_schema
    observed_schema_list: list[str] = []
    with pytest.raises(asyncpg.DivisionByZeroError):
        async with phases.phased_transaction(connection, isolation="repeatable_read"):
            async with lookup._parallel_lookup_schema(connection) as parallel_schema:
                assert parallel_schema is not None
                observed_schema_list.append(parallel_schema)
                # Commit CREATE SCHEMA before normal exit so the subsequent rollback undoes DROP SCHEMA.
                await phases.commit_phase(connection)
            await connection.execute("SELECT 1 / 0")
    assert observed_schema_list and await _is_schema_removed(connection, observed_schema_list[0])


async def test_parallel_lookup_schema_falls_back_without_db_create(serving_schema, monkeypatch):
    from uuid import uuid4

    connection, _, _ = serving_schema
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        office_names = [selected.table_names["offices"] for selected in mappings]
        restricted_role = f"no_create_{uuid4().hex}"
        async with connection.transaction():
            await connection.execute(f"CREATE ROLE {restricted_role} NOLOGIN")
            try:
                await connection.execute(f"SET LOCAL ROLE {restricted_role}")
                assert (
                    await connection.fetchval(
                        "SELECT pg_catalog.has_database_privilege(current_user, pg_catalog.current_database(), 'CREATE')"
                    )
                    is False
                )
                async with lookup._parallel_lookup_schema(connection) as yielded_schema:
                    assert yielded_schema is None
            finally:
                await connection.execute("RESET ROLE")
                await connection.execute(f"DROP ROLE IF EXISTS {restricted_role}")
        assert (
            await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = $1)", restricted_role
            )
            is False
        )

        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
        monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 100)

        @asynccontextmanager
        async def _no_parallel_schema(_conn):
            yield None

        monkeypatch.setattr(lookup, "_parallel_lookup_schema", _no_parallel_schema)
        async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True) as verified:
            matched_rows = await connection.fetch(f"SELECT provider_id FROM {verified.relation}")
        assert len(matched_rows) == 2


def _has_parallel_hash_join(plan_node: dict) -> bool:
    if plan_node.get("Node Type") == "Hash Join" and plan_node.get("Parallel Aware") is True:
        return True
    return any(_has_parallel_hash_join(child) for child in plan_node.get("Plans", ()))


async def test_parallel_lookup_schema_allows_parallel_hash_join(serving_schema):
    connection, _, _ = serving_schema
    async with connection.transaction():
        await connection.execute("CREATE TEMP TABLE _phj_req(provider_id text NOT NULL, address_key uuid NOT NULL)")
        await connection.execute(
            "INSERT INTO pg_temp._phj_req SELECT $1, $2 FROM generate_series(1, 5000)", _PROVIDER, UUID(int=1)
        )
        await connection.execute("ANALYZE pg_temp._phj_req")
        async with lookup._parallel_lookup_schema(connection) as parallel_schema:
            assert parallel_schema is not None
            parallel_rel = await lookup._materialize_parallel_requested(
                connection, parallel_schema, "pg_temp._phj_req", None, row_count=5000
            )
            persistence = await connection.fetchval(
                "SELECT relpersistence::text FROM pg_catalog.pg_class WHERE oid = $1::regclass", parallel_rel
            )
            assert persistence == "u"
            await connection.execute(
                f"CREATE UNLOGGED TABLE {parallel_schema}.addr AS "
                "SELECT '1234567893'::text AS entity_id, 1234567893::bigint AS npi, "
                f"'{UUID(int=1)}'::uuid AS address_key FROM generate_series(1, 10000)"
            )
            await connection.execute(f"ANALYZE {parallel_schema}.addr")
            explain_settings = (
                ("enable_nestloop", "off"),
                ("enable_mergejoin", "off"),
                ("hash_mem_multiplier", "4.0"),
                ("parallel_setup_cost", "0"),
                ("parallel_tuple_cost", "0"),
                ("min_parallel_table_scan_size", "0"),
            )
            async with lookup.optional_build_settings_scope(connection, extra_settings=explain_settings):
                unlogged_plan = json.loads(
                    await connection.fetchval(
                        "EXPLAIN (FORMAT JSON) "
                        f"SELECT a.entity_id FROM {parallel_schema}.addr a JOIN {parallel_rel} req "
                        "ON a.address_key = req.address_key AND a.npi = btrim(req.provider_id)::bigint "
                        "AND a.entity_id = req.provider_id"
                    )
                )
                temp_plan = json.loads(
                    await connection.fetchval(
                        "EXPLAIN (FORMAT JSON) "
                        f"SELECT a.entity_id FROM {parallel_schema}.addr a JOIN pg_temp._phj_req req "
                        "ON a.address_key = req.address_key AND a.npi = btrim(req.provider_id)::bigint "
                        "AND a.entity_id = req.provider_id"
                    )
                )
            assert _has_parallel_hash_join(unlogged_plan[0]["Plan"]) is True
            assert _has_parallel_hash_join(temp_plan[0]["Plan"]) is False


async def test_requested_keys_build_primary_key_false_defers_until_explicit_ensure(serving_schema):
    connection, _, _ = serving_schema
    async with connection.transaction():
        await connection.execute(
            "CREATE TEMP TABLE dpk_off(provider_id text NOT NULL,location_id uuid NOT NULL,"
            "address_key uuid NOT NULL,canonical_identity text NOT NULL,PRIMARY KEY(provider_id,location_id))"
        )
        await connection.execute(
            "INSERT INTO pg_temp.dpk_off VALUES($1,$2,$3,'x')", _PROVIDER, UUID(int=1), UUID(int=10)
        )
        await lookup.create_office_lookup_tables(connection, "dpk_off")
        requested = "pg_temp." + lookup.office_lookup_names("dpk_off")["office_keys"]
        inserted_count = await lookup._requested_keys(
            connection, ["pg_temp.dpk_off"], requested, defer_primary_key=True, build_primary_key=False
        )
        assert inserted_count == 1
        assert (
            await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
                requested,
            )
            is False
        )
        await lookup._ensure_requested_primary_key(connection, requested)
        assert (
            await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
                requested,
            )
            is True
        )


async def _can_probe_lock(probe_connection, lock_key: str) -> bool:
    acquired = await probe_connection.fetchval(
        "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", lock_key
    )
    if acquired is True:
        await probe_connection.execute(
            "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended($1, 0))", lock_key
        )
        return True
    return False


def _probe_dsn() -> str:
    import os

    raw_dsn = os.environ["NETWORK_REGISTRY_TEST_DSN"]
    return raw_dsn.replace("postgresql+asyncpg://", "postgresql://", 1)


async def _seed_orphan_sweep_schemas(connection, schema_names_by_kind: dict[str, str], parent_name: str) -> None:
    """Create valid, indexed, unexpected, partitioned, and legacy schemas for orphan sweep tests."""
    for schema_name in schema_names_by_kind.values():
        await connection.execute(f"CREATE SCHEMA {lookup._identifier(schema_name)}")
    await connection.execute(
        f"CREATE UNLOGGED TABLE {lookup._identifier(schema_names_by_kind['orphan_table'])}.requested "
        "(provider_id text, address_key uuid)"
    )
    await connection.execute(
        f"CREATE UNLOGGED TABLE {lookup._identifier(schema_names_by_kind['orphan_indexed'])}.requested "
        "(seq bigint NOT NULL, npi bigint NOT NULL, provider_id text NOT NULL, address_key uuid NOT NULL)"
    )
    await connection.execute(
        f"CREATE UNIQUE INDEX requested_seq_idx ON {lookup._identifier(schema_names_by_kind['orphan_indexed'])}.requested (seq)"
    )
    await connection.execute(
        f"CREATE TABLE {lookup._identifier(schema_names_by_kind['unexpected'])}.other (id integer)"
    )
    await connection.execute(
        f"CREATE UNLOGGED TABLE {lookup._identifier(schema_names_by_kind['unexpected_idx'])}.requested "
        "(seq bigint NOT NULL, provider_id text NOT NULL, address_key uuid NOT NULL)"
    )
    await connection.execute(
        f"CREATE INDEX rogue_idx ON {lookup._identifier(schema_names_by_kind['unexpected_idx'])}.requested (provider_id)"
    )
    await connection.execute(f"CREATE SCHEMA {lookup._identifier(parent_name)}")
    await connection.execute(f"CREATE TABLE {lookup._identifier(parent_name)}.p (id integer) PARTITION BY RANGE (id)")
    await connection.execute(
        f"CREATE UNLOGGED TABLE {lookup._identifier(schema_names_by_kind['partition'])}.requested "
        f"PARTITION OF {lookup._identifier(parent_name)}.p FOR VALUES FROM (0) TO (10)"
    )


async def test_sweep_orphaned_parallel_lookup_schemas_drops_only_unlocked_valid_orphans(serving_schema):
    """Verify orphan sweep drops unlocked empty, plain, and seq-indexed scratch schemas while sparing live/unexpected ones."""
    from uuid import uuid4

    connection, _, _ = serving_schema
    probe_connection = await asyncpg.connect(_probe_dsn())
    prefix = lookup._PARALLEL_LOOKUP_SCHEMA_PREFIX
    schema_names_by_kind = {
        "live": f"{prefix}00000000{uuid4().hex[8:]}",
        "orphan_empty": f"{prefix}11111111{uuid4().hex[8:]}",
        "orphan_table": f"{prefix}22222222{uuid4().hex[8:]}",
        "orphan_indexed": f"{prefix}25252525{uuid4().hex[8:]}",
        "unexpected": f"{prefix}33333333{uuid4().hex[8:]}",
        "unexpected_idx": f"{prefix}35353535{uuid4().hex[8:]}",
        "partition": f"{prefix}44444444{uuid4().hex[8:]}",
        "legacy": f"typed_lookup_scratch_{uuid4().hex}",
    }
    parent_name = f"scratch_parent_{uuid4().hex}"
    live_lock_key = lookup._PARALLEL_LOOKUP_LOCK_PREFIX + schema_names_by_kind["live"]
    try:
        await _seed_orphan_sweep_schemas(connection, schema_names_by_kind, parent_name)
        assert (
            await probe_connection.fetchval(
                "SELECT pg_catalog.pg_try_advisory_lock(pg_catalog.hashtextextended($1, 0))", live_lock_key
            )
            is True
        )
        assert await lookup.sweep_orphaned_parallel_lookup_schemas(connection, max_drops=1) == 1
        assert await _is_schema_removed(connection, lookup._identifier(schema_names_by_kind["live"])) is False
        assert await _is_schema_removed(connection, lookup._identifier(schema_names_by_kind["orphan_empty"])) is True
        assert await _is_schema_removed(connection, lookup._identifier(schema_names_by_kind["orphan_table"])) is False

        assert await lookup.sweep_orphaned_parallel_lookup_schemas(connection, max_drops=8) == 2
        for removed_key in ("orphan_table", "orphan_indexed"):
            assert await _is_schema_removed(connection, lookup._identifier(schema_names_by_kind[removed_key])) is True
        for kept_key in ("live", "unexpected", "unexpected_idx", "partition", "legacy"):
            assert await _is_schema_removed(connection, lookup._identifier(schema_names_by_kind[kept_key])) is False
    finally:
        await probe_connection.close()
        for schema_name in (*schema_names_by_kind.values(), parent_name):
            await connection.execute(f"DROP SCHEMA IF EXISTS {lookup._identifier(schema_name)} CASCADE")


async def test_parallel_lookup_schema_lock_lifecycle_across_phased_commit_and_rollback(serving_schema):
    from process import network_phase_transactions as phases

    connection, _, _ = serving_schema
    probe_connection = await asyncpg.connect(_probe_dsn())
    try:
        captured_names: list[str] = []
        async with phases.phased_transaction(connection, isolation="repeatable_read"):
            async with lookup._parallel_lookup_schema(connection) as parallel_schema:
                assert parallel_schema is not None
                raw_name = parallel_schema.strip('"')
                captured_names.append(raw_name)
                lock_key = lookup._PARALLEL_LOOKUP_LOCK_PREFIX + raw_name
                assert await _can_probe_lock(probe_connection, lock_key) is False
                await phases.commit_phase(connection)
                assert await _can_probe_lock(probe_connection, lock_key) is False
            # Outer transaction is not yet committed, so the session advisory lock must remain held.
            assert await _can_probe_lock(probe_connection, lock_key) is False
        assert await _can_probe_lock(probe_connection, lock_key) is True
        assert await _is_schema_removed(connection, lookup._identifier(captured_names[0])) is True

        failed_names: list[str] = []
        with pytest.raises(asyncpg.DivisionByZeroError):
            async with phases.phased_transaction(connection, isolation="repeatable_read"):
                async with lookup._parallel_lookup_schema(connection) as parallel_schema:
                    assert parallel_schema is not None
                    raw_name = parallel_schema.strip('"')
                    failed_names.append(raw_name)
                    await phases.commit_phase(connection)
                await connection.execute("SELECT 1 / 0")
        failed_lock_key = lookup._PARALLEL_LOOKUP_LOCK_PREFIX + failed_names[0]
        assert await _is_schema_removed(connection, lookup._identifier(failed_names[0])) is True
        assert await _can_probe_lock(probe_connection, failed_lock_key) is True

        # Non-owner idle connection must fall back to None instead of taking an immediate-expiry xact lock.
        async with lookup._parallel_lookup_schema(connection) as idle_schema:
            assert idle_schema is None
    finally:
        await probe_connection.close()


async def test_owned_phase_lifecycle_runs_cleanups_on_commit_failure_and_cancellation():
    from process import network_phase_transactions as phases

    for injected_error in (RuntimeError("commit_boom"), asyncio.CancelledError()):
        events: list[str] = []

        async def _restart():
            events.append("restart")

        async def _rollback():
            events.append("rollback")
            raise asyncpg.InterfaceError("already closed")

        async def _commit():
            events.append("commit")
            raise injected_error

        async def _rb_cleanup():
            events.append("rb_cleanup")

        async def _post_cleanup():
            events.append("post_cleanup")

        driver = object()
        with pytest.raises(type(injected_error)):
            async with phases.owned_phase_lifecycle(driver, _restart, _rollback, commit_action=_commit):
                phases.register_phase_rollback_cleanup(driver, _rb_cleanup)
                phases.register_post_phase_cleanup(driver, _post_cleanup)
        assert events == ["commit", "rollback", "rb_cleanup", "post_cleanup"]


async def test_sweep_parallel_lookup_scratch_is_best_effort_on_worker(monkeypatch):
    from process import registry_publication_worker as worker

    async def _fail_timeout(_conn):
        raise TimeoutError("sweep_timeout")

    monkeypatch.setattr(lookup, "sweep_orphaned_parallel_lookup_schemas", _fail_timeout)
    fake_pool = object.__new__(asyncpg.Pool)

    class _BoundedWrapper:
        pool = fake_pool

        @asynccontextmanager
        async def acquire(self):
            yield object()

    await worker._sweep_parallel_lookup_scratch(_BoundedWrapper())

    async def _fail_cancel(_conn):
        raise asyncio.CancelledError()

    monkeypatch.setattr(lookup, "sweep_orphaned_parallel_lookup_schemas", _fail_cancel)
    with pytest.raises(asyncio.CancelledError):
        await worker._sweep_parallel_lookup_scratch(_BoundedWrapper())


async def test_address_scan_chunk_logs_expected_metrics(serving_schema, monkeypatch):
    connection, _, _ = serving_schema
    recorded_events: list[tuple[str, str, dict[str, int] | None]] = []
    original_log = lookup.log_substep_elapsed

    def _capture_log(label, elapsed_s, *, outcome="ok", metrics=None):
        recorded_events.append((label, outcome, metrics))
        original_log(label, elapsed_s, outcome=outcome, metrics=metrics)

    monkeypatch.setattr(lookup, "log_substep_elapsed", _capture_log)
    monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
    monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 100)
    async with connection.transaction():
        address, mappings = await _fixture(connection)
        office_names = [selected.table_names["offices"] for selected in mappings]
        async with lookup.typed_office_lookup(connection, office_names, address, owned_workspace=True):
            chunk_events = [entry for entry in recorded_events if entry[0] == "address_scan_chunk"]
            assert len(chunk_events) == 1
            assert chunk_events[0][1] == "ok"
            chunk_metrics = chunk_events[0][2]
            assert chunk_metrics is not None
            assert set(chunk_metrics.keys()) == {
                "partition",
                "chunk",
                "chunks",
                "blocks",
                "copy_ms",
                "verify_ms",
                "committed",
                "tx_age_s",
            }
            assert chunk_metrics["partition"] == 1 and chunk_metrics["chunk"] == 1 and chunk_metrics["committed"] == 0

    recorded_events.clear()
    async with connection.transaction():

        async def _boom_copy(*_args, **_kwargs):
            raise RuntimeError("copy_boom")

        monkeypatch.setattr(lookup, "copy_from_query_to_consumer", _boom_copy)
        with pytest.raises(RuntimeError, match="copy_boom"):
            await lookup._run_address_scan_chunk(
                connection,
                SimpleNamespace(schema_name="pg_temp", table_name="x"),
                "",
                (),
                "a.first_line::text",
                SimpleNamespace(reset_scan_chunk=lambda: None, feed_address_scan_copy_bytes=lambda _b: None),
                meta={"partition": 1, "chunk": 1, "chunks": 2},
                range_pair=(10, None),
            )
    err_events = [entry for entry in recorded_events if entry[0] == "address_scan_chunk"]
    assert len(err_events) == 1 and err_events[0][1] == "error" and err_events[0][2]["blocks"] == -1


async def test_scan_partition_rows_tiers(monkeypatch):
    """Gate 40M partitions on bounded scan-arena flush capability while preserving 12M and 4M fallbacks."""
    bounded_cls = type(
        "BoundedChunkedVerifier",
        (),
        {
            "finish_scan": lambda self: 0,
            "take_scan_copy_chunk": lambda self, n: (b"", 0),
            "supports_bounded_scan_flush": staticmethod(lambda: True),
        },
    )
    disabled_cls = type(
        "DisabledBoundedVerifier",
        (),
        {
            "finish_scan": lambda self: 0,
            "take_scan_copy_chunk": lambda self, n: (b"", 0),
            "supports_bounded_scan_flush": staticmethod(lambda: False),
        },
    )
    chunked_cls = type(
        "ChunkedVerifier",
        (),
        {"finish_scan": lambda self: 0, "take_scan_copy_chunk": lambda self, n: (b"", 0)},
    )
    legacy_cls = type("LegacyVerifier", (), {"finish_scan_copy_bytes": lambda self: (b"", 0)})
    assert lookup._scan_partition_rows(bounded_cls) == 40_000_000
    assert lookup._scan_partition_rows(disabled_cls) == 12_000_000
    assert lookup._scan_partition_rows(chunked_cls) == 12_000_000
    assert lookup._scan_partition_rows(legacy_cls) == 4_000_000

    monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 100)
    assert lookup._scan_partition_rows(bounded_cls) == 100
    assert lookup._scan_partition_rows(chunked_cls) == 100
    assert lookup._scan_partition_rows(legacy_cls) == 100


async def _has_primary_key(connection, relation: str) -> bool:
    return bool(
        await connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
            relation,
        )
    )


async def test_requested_keys_sets_hash_mem_and_restores_on_error(serving_schema, monkeypatch):
    """Apply hash_mem_multiplier=4.0 inside _requested_keys and restore both GUC and PK after error rollback."""
    connection, _, _ = serving_schema
    observed_extra_settings: list[tuple] = []
    observed_multipliers: list[str] = []
    orig_scope = lookup.optional_build_settings_scope

    @asynccontextmanager
    async def _recording_scope(conn, *, extra_settings=()):
        observed_extra_settings.append(tuple(extra_settings))
        async with orig_scope(conn, extra_settings=extra_settings):
            observed_multipliers.append(await conn.fetchval("SHOW hash_mem_multiplier"))
            yield

    @asynccontextmanager
    async def _failing_scope(conn, *, extra_settings=()):
        async with orig_scope(conn, extra_settings=extra_settings):
            assert float(await conn.fetchval("SHOW hash_mem_multiplier")) == 4.0
            yield
            raise RuntimeError("rollback_inside_scope")

    monkeypatch.setattr(lookup, "optional_build_settings_scope", _recording_scope)
    async with connection.transaction():
        _address, mappings = await _fixture(connection)
        office_names = [selected.table_names["offices"] for selected in mappings]
        office_rels = ["pg_temp." + name for name in office_names]
        requested = "pg_temp." + lookup.office_lookup_names(office_names[0])["office_keys"]
        before_mult = await connection.fetchval("SHOW hash_mem_multiplier")
        assert (
            await lookup._requested_keys(
                connection, office_rels, requested, defer_primary_key=True, build_primary_key=False
            )
            > 0
        )
        assert ("hash_mem_multiplier", "4.0") in observed_extra_settings[0]
        assert float(observed_multipliers[0]) == 4.0
        assert await connection.fetchval("SHOW hash_mem_multiplier") == before_mult
        await connection.execute(f"TRUNCATE {requested}")
        await lookup._ensure_requested_primary_key(connection, requested)
        assert await _has_primary_key(connection, requested) is True

        monkeypatch.setattr(lookup, "optional_build_settings_scope", _failing_scope)
        with pytest.raises(RuntimeError, match="rollback_inside_scope"):
            async with connection.transaction():
                await lookup._requested_keys(
                    connection, office_rels, requested, defer_primary_key=True, build_primary_key=False
                )
        assert await _has_primary_key(connection, requested) is True
        assert await connection.fetchval("SHOW hash_mem_multiplier") == before_mult
