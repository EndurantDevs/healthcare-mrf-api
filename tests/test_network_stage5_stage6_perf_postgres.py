# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parity and safety checks for Stage 5 and Stage 6 network build optimizations."""

import asyncio
import hashlib
import os
import struct
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from db.models._legacy import PlanNPIRaw
from process import network_phase_transactions as phases
from process import network_provider_only_projection as provider_only
from process import network_typed_slice_native as typed_slice_native
from process import registry_imported_source_inventory as inventory
from process import registry_native_provider_source as providers
from process import registry_typed_source_stage as typed_stage
from process.network_fhir_source_witness_contract import digest
from process.network_membership_copy import MembershipCopyTarget
from process.registry_imported_source_preparation import _prepare_native_recipes
from process.registry_native_network_catalog import native_catalog_descriptor
from tests.test_registry_imported_source_inventory import native_aca_source, native_ptg_source


def _test_dsn():
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("REGISTRY_CATALOG_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN or REGISTRY_CATALOG_TEST_DSN must select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


def _build_aca_descriptor(schema_name, edition_id, issuer_id, year, checksums):
    source_document = native_aca_source()
    source_document["schema_name"] = schema_name
    source_document["edition_id"] = edition_id
    source_document["source_id"] = f"aca:{issuer_id}:{year}"
    source_document["definitions"] = [
        {
            "issuer_id": str(issuer_id),
            "plan_year": year,
            "network_tier": f"Tier {ordinal}",
            "checksum_network": checksum,
            "plan_id": f"{issuer_id}NY000000{ordinal}",
            "state": "NY",
            "marketing_name": f"Example plan {issuer_id}-{ordinal}",
            "issuer_name": f"Example insurer {issuer_id}",
        }
        for ordinal, checksum in enumerate(checksums, start=1)
    ]
    return native_catalog_descriptor(source_document)


def _encode_slice_copy_stream(slice_entries):
    output_buffer = bytearray(b"PGCOPY\n\xff\r\n\x00" + struct.pack("!II", 0, 0))
    for network_id, office_bucket, location_key in slice_entries:
        encoded_key = location_key.encode("utf-8")
        output_buffer.extend(struct.pack("!hii", 3, 4, network_id))
        output_buffer.extend(struct.pack("!ii", 4, office_bucket))
        output_buffer.extend(struct.pack("!i", len(encoded_key)))
        output_buffer.extend(encoded_key)
    output_buffer.extend(struct.pack("!h", -1))
    return bytes(output_buffer)


async def _seed_aca_batch_schema(admin_connection, source_schema):
    await admin_connection.execute(f'CREATE SCHEMA "{source_schema}"')
    await admin_connection.execute(
        f"""CREATE TABLE "{source_schema}".mrf_publication_receipt(singleton boolean,import_id text,state text);
        INSERT INTO "{source_schema}".mrf_publication_receipt VALUES(true,'edition-batch','complete');
        CREATE TABLE "{source_schema}".plan_npi_raw(npi bigint,checksum_network bigint,issuer_id integer,year integer);
        INSERT INTO "{source_schema}".plan_npi_raw VALUES
          (1234567893, 101, 20001, 2027),
          (1234567893, 101, 20001, 2027),
          (1999999984, 102, 20001, 2027),
          (999999999, 101, 20001, 2027),
          (1234567893, 201, 20002, 2027),
          (1888888887, 201, 20002, 2027);"""
    )


def _schema_for_descriptor(descriptor):
    return (
        providers.PREFIX
        + providers.uuid5(providers._NAMESPACE, digest(providers.native_provider_source_data(descriptor))).hex
    )


def _make_connection_factories(dsn, reader_calls):
    @asynccontextmanager
    async def source_reader():
        reader_calls.append(1)
        driver = await asyncpg.connect(dsn)
        try:
            async with driver.transaction(isolation="repeatable_read", readonly=True):
                yield driver
        finally:
            await driver.close()

    @asynccontextmanager
    async def capture_transaction():
        driver = await asyncpg.connect(dsn)
        try:
            async with driver.transaction():
                yield driver
        finally:
            await driver.close()

    return source_reader, capture_transaction


async def _verify_single_source_parity(admin_connection, capture_transaction, source_schema, loader, batched_recipes):
    schemas = []
    await admin_connection.execute(f"UPDATE \"{source_schema}\".mrf_publication_receipt SET import_id='edition-single'")
    single_descriptors = [
        _build_aca_descriptor(source_schema, "edition-single", 20001, 2027, [101, 102]),
        _build_aca_descriptor(source_schema, "edition-single", 20002, 2027, [201]),
        _build_aca_descriptor(source_schema, "edition-single", 20003, 2027, [301]),
    ]
    for single_descriptor, (batched_recipe, _created) in zip(single_descriptors, batched_recipes, strict=True):
        schemas.append(_schema_for_descriptor(single_descriptor))
        async with capture_transaction() as writer:
            single_recipe, created = await providers.prepare_native_provider_recipe(
                writer, single_descriptor, owner_role=loader, runtime_roles=()
            )
            assert created
        assert single_recipe.source_pin.capture["rows"] == batched_recipe.source_pin.capture["rows"]
        assert single_recipe.source_pin.capture["content_sha256"] == batched_recipe.source_pin.capture["content_sha256"]
    return schemas


async def _run_slice_ref_preparation(connection, schema_name, sample_entries):
    candidate_id = str(UUID(schema_name.removeprefix("network_candidate_")))
    copy_target = MembershipCopyTarget(str(uuid4()), str(uuid4()), str(uuid4()), candidate_id, schema_name)
    await connection.execute(f'CREATE SCHEMA "{schema_name}"')
    await connection.execute(
        f'CREATE TABLE "{schema_name}".network_slice_ref('
        "slice_id uuid PRIMARY KEY,network_id integer NOT NULL,office_bucket integer NOT NULL,"
        "artifact_candidate_id uuid NOT NULL,row_count bigint NOT NULL,content_sha256 text NOT NULL)"
    )
    work_relation = f'"{schema_name}".work_rows'
    await connection.execute(
        f"CREATE UNLOGGED TABLE {work_relation}(network_id integer NOT NULL,office_bucket integer NOT NULL,"
        'location_key varchar(64) COLLATE "C" NOT NULL)'
    )
    await connection.copy_records_to_table("work_rows", schema_name=schema_name, records=sample_entries)
    async with connection.transaction():
        total_slices, reused_slices = await typed_slice_native._prepare_new_refs(connection, copy_target, work_relation)
    assert reused_slices == 0 and total_slices == 3
    fetched_records = await connection.fetch(
        f'SELECT network_id,office_bucket,row_count,content_sha256 FROM "{schema_name}".network_slice_ref '
        "ORDER BY network_id,office_bucket"
    )
    return [tuple(record) for record in fetched_records]


def test_plan_npi_raw_lookup_index_registered():
    """PlanNPIRaw registers the composite lookup index used by Stage 5 ACA queries."""
    expected_index = {
        "index_elements": ("issuer_id", "year", "checksum_network", "npi"),
        "name": "issuer_year_checksum_npi",
    }
    assert expected_index in PlanNPIRaw.__my_additional_indexes__


@pytest.mark.asyncio
async def test_aca_binary_demuxer_chunk_splits_and_error_paths():
    """Verify binary COPY demuxing across 1-byte chunks and malformed stream rejection."""
    demuxer = providers._ACABinaryDemuxer(2)
    try:
        frame = bytearray(b"PGCOPY\n\xff\r\n\x00" + struct.pack("!II", 0, 0))
        key_bytes = b"aca:10001:2027:tier-1"
        frame.extend(struct.pack("!hii", 3, 4, 0))
        frame.extend(struct.pack("!i", len(key_bytes)) + key_bytes)
        frame.extend(struct.pack("!iq", 8, 1234567893))
        frame.extend(struct.pack("!h", -1))
        for offset in range(len(frame)):
            await demuxer.consume(bytes(frame[offset : offset + 1]))
        summaries = demuxer.finish()
        assert summaries[0][0] == 1 and summaries[1][0] == 0
    finally:
        demuxer.close_all()

    bad_signature = providers._ACABinaryDemuxer(1)
    try:
        with pytest.raises(ValueError, match="registry_native_provider_copy_changed"):
            await bad_signature.consume(b"NOTPGCOPY\x00\x00" + struct.pack("!II", 0, 0))
    finally:
        bad_signature.close_all()

    bad_columns = providers._ACABinaryDemuxer(1)
    try:
        with pytest.raises(ValueError, match="registry_native_provider_copy_changed"):
            await bad_columns.consume(b"PGCOPY\n\xff\r\n\x00" + struct.pack("!IIh", 0, 0, 2))
    finally:
        bad_columns.close_all()

    truncated = providers._ACABinaryDemuxer(1)
    try:
        await truncated.consume(b"PGCOPY\n\xff\r\n\x00" + struct.pack("!II", 0, 0))
        with pytest.raises(ValueError, match="registry_native_provider_copy_changed"):
            truncated.finish()
    finally:
        truncated.close_all()


@pytest.mark.asyncio
async def test_build_settings_scope_and_phased_commit_preservation():
    """Verify build_settings_scope applies, survives phase commits, restores, and never masks SQL errors."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        original_work_mem = await connection.fetchval("SELECT current_setting('work_mem')")
        original_mergejoin = await connection.fetchval("SELECT current_setting('enable_mergejoin')")
        async with connection.transaction():
            async with phases.build_settings_scope(connection, extra_settings=(("enable_mergejoin", "off"),)):
                assert await connection.fetchval("SELECT current_setting('work_mem')") == "1GB"
                assert await connection.fetchval("SELECT current_setting('enable_mergejoin')") == "off"
            assert await connection.fetchval("SELECT current_setting('work_mem')") == original_work_mem
            assert await connection.fetchval("SELECT current_setting('enable_mergejoin')") == original_mergejoin

        async with phases.phased_transaction(connection):
            async with phases.build_settings_scope(connection, extra_settings=(("enable_mergejoin", "off"),)):
                await phases.commit_phase(connection)
                assert await connection.fetchval("SELECT current_setting('work_mem')") == "1GB"
                assert await connection.fetchval("SELECT current_setting('enable_mergejoin')") == "off"
            assert await connection.fetchval("SELECT current_setting('work_mem')") == original_work_mem
            assert await connection.fetchval("SELECT current_setting('enable_mergejoin')") == original_mergejoin

        async with connection.transaction():
            status = await phases.with_build_settings(connection, "SELECT 1")
            assert status == "SELECT 1"

        with pytest.raises(asyncpg.DivisionByZeroError):
            async with connection.transaction():
                async with phases.build_settings_scope(connection):
                    await connection.execute("SELECT 1 / 0")
    finally:
        await connection.close()


async def _verify_reused_aca_batch(capture_transaction, descriptors, loader, reader_calls, batched_recipes):
    before_reuse = len(reader_calls)
    reused_by_index = await providers.prepare_aca_native_provider_batch(
        capture_transaction, list(enumerate(descriptors)), owner_role=loader, runtime_roles=(), max_writers=2
    )
    reused_recipes = [reused_by_index[index] for index in range(len(descriptors))]
    assert len(reader_calls) == before_reuse
    assert [created for _recipe, created in reused_recipes] == [False, False, False]
    assert [entry[0].source_pin.capture for entry in reused_recipes] == [
        entry[0].source_pin.capture for entry in batched_recipes
    ]


@pytest.mark.asyncio
async def test_aca_batch_demuxer_matches_single_source_bit_for_bit_and_reuses(monkeypatch):
    """Single-pass ACA demuxer matches per-source capture bit-for-bit and reuses verified schemas."""
    dsn = _test_dsn()
    admin_connection = await asyncpg.connect(dsn)
    loader = await admin_connection.fetchval("SELECT current_user")
    source_schema = "aca_batch_src_" + uuid4().hex
    schemas = [source_schema]
    reader_calls = []
    source_reader, capture_transaction = _make_connection_factories(dsn, reader_calls)
    try:
        await _seed_aca_batch_schema(admin_connection, source_schema)
        descriptors = [
            _build_aca_descriptor(source_schema, "edition-batch", 20001, 2027, [101, 102]),
            _build_aca_descriptor(source_schema, "edition-batch", 20002, 2027, [201]),
            _build_aca_descriptor(source_schema, "edition-batch", 20003, 2027, [301]),
        ]
        schemas.extend(_schema_for_descriptor(descriptor) for descriptor in descriptors)
        monkeypatch.setattr(inventory, "native_imported_source_reader", source_reader)

        batched_by_index = await providers.prepare_aca_native_provider_batch(
            capture_transaction, list(enumerate(descriptors)), owner_role=loader, runtime_roles=(), max_writers=2
        )
        batched_recipes = [batched_by_index[index] for index in range(len(descriptors))]
        assert len(reader_calls) == 1
        assert [created for _recipe, created in batched_recipes] == [True, True, True]
        assert [recipe.source_pin.capture["rows"] for recipe, _ in batched_recipes] == [2, 2, 0]
        for (recipe, _created), descriptor in zip(batched_recipes, descriptors, strict=True):
            await providers.verify_native_provider_source(recipe.source_pin, descriptor)
            async with capture_transaction() as writer:
                await providers.require_native_provider_capture(writer, recipe.source_pin, verify_content=True)

        await _verify_reused_aca_batch(capture_transaction, descriptors, loader, reader_calls, batched_recipes)
        schemas.extend(
            await _verify_single_source_parity(
                admin_connection, capture_transaction, source_schema, loader, batched_recipes
            )
        )
    finally:
        for schema in reversed(schemas):
            await admin_connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await admin_connection.close()


@pytest.mark.asyncio
async def test_prepare_native_recipes_routes_multi_aca_to_batch(monkeypatch):
    """Multi-ACA inventories route through batch capture while PTG stays on single-source capture."""
    first_descriptor = _build_aca_descriptor("synthetic_src", "edition-a", 20001, 2027, [101])
    second_descriptor = _build_aca_descriptor("synthetic_src", "edition-a", 20002, 2027, [201])
    batch_mock = AsyncMock(return_value={0: ("aca-first", False), 2: ("aca-second", False)})
    standalone_mock = AsyncMock(return_value={1: ("ptg-only", False)})
    monkeypatch.setattr(providers, "prepare_aca_native_provider_batch", batch_mock)
    monkeypatch.setattr(providers, "prepare_standalone_native_provider_batch", standalone_mock)
    fake_inventory = SimpleNamespace(
        token="tok-1",
        native_sources=(first_descriptor["input"], native_ptg_source(), second_descriptor["input"]),
    )
    monkeypatch.setattr(inventory, "current_imported_source_inventory", AsyncMock(return_value=fake_inventory))
    fake_runtime = SimpleNamespace(
        catalog_bindings=SimpleNamespace(prepared_inventory_token="tok-1"),
        capture_owner_role="owner_role",
        runtime_roles=(),
        capture_source_exports=(object(), object()),
    )

    @asynccontextmanager
    async def fake_transaction():
        yield object()

    routed_recipes = await _prepare_native_recipes(fake_transaction, fake_runtime, "tok-1", ())
    assert routed_recipes == (("aca-first", False), ("ptg-only", False), ("aca-second", False))
    batch_mock.assert_awaited_once()
    standalone_mock.assert_awaited_once()


@pytest.mark.asyncio
async def test_native_slice_ref_hasher_matches_sql_and_validates_inputs(monkeypatch):
    """Native Rust slice digest accumulator matches SQL byte-for-byte under C collation and guards errors."""
    connection = await asyncpg.connect(_test_dsn())
    schema_native = "network_candidate_" + uuid4().hex
    schema_sql = "network_candidate_" + uuid4().hex
    try:
        sample_entries = [
            (7, 1, "A-key"),
            (7, 1, "a-key"),
            (7, 1, "_key"),
            (7, 1, "~key"),
            (7, 1, "office-10"),
            (7, 1, "office-2"),
            (9, 63, "z-last"),
            (9, 0, "0-first"),
        ]
        native_rows = await _run_slice_ref_preparation(connection, schema_native, sample_entries)
        monkeypatch.setattr(typed_slice_native, "_native_slice_ref_hasher_cls", lambda: None)
        sql_rows = await _run_slice_ref_preparation(connection, schema_sql, sample_entries)
        assert native_rows == sql_rows

        monkeypatch.undo()
        hasher_cls = typed_slice_native._native_slice_ref_hasher_cls()
        assert hasher_cls is not None
        encoded_stream = _encode_slice_copy_stream([(1, 2, "k1"), (1, 2, "k2")])
        hasher_bytes = hasher_cls()
        hasher_bytes.feed_copy_bytes(encoded_stream)
        hasher_bytearray = hasher_cls()
        hasher_bytearray.feed_copy_bytes(bytearray(encoded_stream))
        assert hasher_bytes.finish(b"domain\0") == hasher_bytearray.finish(b"domain\0")
        with pytest.raises(TypeError):
            hasher_cls().feed_copy_bytes("not-bytes")
        dup_hasher = hasher_cls()
        dup_hasher.feed_copy_bytes(_encode_slice_copy_stream([(1, 2, "dup"), (1, 2, "dup")]))
        with pytest.raises(ValueError, match="duplicate"):
            dup_hasher.finish(b"domain\0")
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_native}" CASCADE')
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_sql}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_unindexed_provider_only_projection_staging_deduplicates_and_indexes():
    """Unindexed staging deduplicates provider-only rows, drops stage, and creates PK and lookup index."""
    connection = await asyncpg.connect(_test_dsn())
    schema_name = "po_stage_test_" + uuid4().hex
    try:
        await connection.execute(f'CREATE SCHEMA "{schema_name}"')
        relation = f'"{schema_name}".network_provider_only_evidence'
        stage_relation = f'"{schema_name}".network_provider_only_evidence_stage'
        async with connection.transaction():
            await provider_only._create_evidence_heap(connection, relation, unindexed=True)
            await connection.execute(
                f"CREATE UNLOGGED TABLE {stage_relation}("
                'network_id integer NOT NULL,provider_system text COLLATE "C" NOT NULL,'
                'provider_id text COLLATE "C" NOT NULL,evidence_id text COLLATE "C" NOT NULL)'
            )
            first_evidence = hashlib.sha256(b"ev1").hexdigest()
            second_evidence = hashlib.sha256(b"ev2").hexdigest()
            await connection.copy_records_to_table(
                "network_provider_only_evidence_stage",
                schema_name=schema_name,
                records=[
                    (10, "npi", "1234567893", first_evidence),
                    (10, "npi", "1234567893", first_evidence),
                    (10, "npi", "1999999984", second_evidence),
                ],
            )
            await provider_only._finish_provider_only_projection(connection, relation, stage_relation=stage_relation)
            assert await connection.fetchval(f"SELECT count(*) FROM {relation}") == 2
            assert await connection.fetchval("SELECT to_regclass($1)", stage_relation) is None
            indexes = await connection.fetch(
                "SELECT indexname FROM pg_indexes WHERE schemaname=$1 AND tablename='network_provider_only_evidence'",
                schema_name,
            )
            index_names = {entry["indexname"] for entry in indexes}
            assert "provider_only_identity_idx" not in index_names
            assert "network_provider_only_evidence_pkey" in index_names
            reloptions = await connection.fetchval(
                "SELECT c.reloptions FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname=$1 AND c.relname='network_provider_only_evidence'",
                schema_name,
            )
            assert reloptions is not None and "autovacuum_enabled=false" in reloptions
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_typed_source_stage_multi_source_bindings_dedup_and_conflict():
    """Set-based multi-source bindings merge deduplicates identical rows and rejects collisions."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        first_location, second_location = uuid4(), uuid4()
        binding_ddl = (
            "provider_system text,provider_id text,location_id uuid,"
            "location_key varchar(64),entity_type text,entity_id text"
        )
        async with connection.transaction():
            await connection.execute(f"CREATE TEMP TABLE src_a({binding_ddl}); CREATE TEMP TABLE src_b({binding_ddl});")
            await connection.execute(
                "INSERT INTO pg_temp.src_a VALUES('npi','1234567893',$1,'office-a','npi','1234567893')",
                first_location,
            )
            await connection.execute(
                "INSERT INTO pg_temp.src_b VALUES"
                "('npi','1234567893',$1,'office-a','npi','1234567893'),"
                "('npi','1999999984',$2,'office-b','npi','1999999984')",
                first_location,
                second_location,
            )
            merged_table = await typed_stage._bindings(connection, ["pg_temp.src_a", "pg_temp.src_b"])
            assert await connection.fetchval(f'SELECT count(*) FROM pg_temp."{merged_table}"') == 2

        async with connection.transaction():
            await connection.execute(
                f"CREATE TEMP TABLE conf_a({binding_ddl}); CREATE TEMP TABLE conf_b({binding_ddl});"
            )
            await connection.execute(
                "INSERT INTO pg_temp.conf_a VALUES('npi','1234567893',$1,'office-a','npi','1234567893')",
                first_location,
            )
            await connection.execute(
                "INSERT INTO pg_temp.conf_b VALUES('npi','1234567893',$1,'office-conflict','npi','1234567893')",
                first_location,
            )
            with pytest.raises(ValueError, match="office_collision"):
                await typed_stage._bindings(connection, ["pg_temp.conf_a", "pg_temp.conf_b"])
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_copy_typed_offices_creates_narrow_index_and_disables_autovacuum():
    """Typed office copy creates a 3-column typed_office_location_idx and disables autovacuum."""
    connection = await asyncpg.connect(_test_dsn())
    candidate_schema = "typed_office_idx_test_" + uuid4().hex
    binding_ddl = (
        "provider_system text,provider_id text,location_id uuid,"
        "location_key varchar(64),entity_type text,entity_id text"
    )
    try:
        await connection.execute(f'CREATE SCHEMA "{candidate_schema}"')
        async with connection.transaction():
            await connection.execute(f"CREATE TEMP TABLE staged_offices({binding_ddl})")
            await connection.execute(
                "INSERT INTO pg_temp.staged_offices VALUES('npi','1234567893',$1,'office-a','npi','1234567893')",
                uuid4(),
            )
            fake_stage = SimpleNamespace(office_matches=SimpleNamespace(table_name="staged_offices"))
            await typed_stage._copy_typed_offices(connection, SimpleNamespace(schema_name=candidate_schema), fake_stage)
            index_columns = await connection.fetchval(
                """SELECT ARRAY(
                  SELECT a.attname FROM unnest(i.indkey::smallint[]) WITH ORDINALITY k(attnum, pos)
                  JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.attnum ORDER BY k.pos
                ) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                JOIN pg_index i ON i.indrelid=c.oid JOIN pg_class ic ON ic.oid=i.indexrelid
                WHERE n.nspname=$1 AND c.relname='provider_location_binding'
                  AND ic.relname='typed_office_location_idx'""",
                candidate_schema,
            )
            assert index_columns == ["location_key", "provider_system", "provider_id"]
            reloptions = await connection.fetchval(
                "SELECT c.reloptions FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                "WHERE n.nspname=$1 AND c.relname='provider_location_binding'",
                candidate_schema,
            )
            assert reloptions is not None and "autovacuum_enabled=false" in reloptions
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{candidate_schema}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_one_pass_accounting_temp_work_name_fits_identifier_limit():
    """One-pass slice accumulation accepts 51-character pg_temp work names without overflowing _identifier."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        location_id = uuid4()
        async with connection.transaction():
            await connection.execute(
                "CREATE TEMP TABLE test_members(network_id integer,provider_system text,provider_id text,location_id uuid);"
                "CREATE TEMP TABLE test_bindings(provider_system text,provider_id text,location_id uuid,location_key varchar(64));"
            )
            await connection.execute("INSERT INTO pg_temp.test_members VALUES(7,'npi','1234567893',$1)", location_id)
            await connection.execute(
                "INSERT INTO pg_temp.test_bindings VALUES('npi','1234567893',$1,'office-a')", location_id
            )
            work_relation = f'pg_temp."network_slice_work_{uuid4().hex}"'
            await typed_slice_native._accumulate_in_one_pass(
                connection,
                ("pg_temp.test_members", "pg_temp.test_bindings", None, work_relation, None),
                "TEMP",
            )
            assert await connection.fetchval(f"SELECT count(*) FROM {work_relation}") == 1
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_commit_aca_batch_spools_drains_concurrent_tasks_on_failure(monkeypatch):
    """Concurrent writer failure cancels and drains sibling writer tasks without raising TypeError."""
    started = asyncio.Event()
    cancelled_indices = []

    async def fake_commit(_writer, spec, _spool, _summary, **_kwargs):
        if spec.original_index == 0:
            await started.wait()
            raise RuntimeError("synthetic_writer_failure")
        started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled_indices.append(spec.original_index)
            raise

    @asynccontextmanager
    async def fake_transaction():
        yield object()

    monkeypatch.setattr(providers, "_commit_provider_fact_capture", fake_commit)
    work_entries = [
        (SimpleNamespace(original_index=0), SimpleNamespace(spool=None), (0, "a" * 64)),
        (SimpleNamespace(original_index=1), SimpleNamespace(spool=None), (0, "b" * 64)),
    ]
    with pytest.raises(RuntimeError, match="synthetic_writer_failure"):
        await providers._commit_aca_batch_spools(
            fake_transaction, work_entries, {}, owner_role="owner", runtime_roles=(), max_writers=2
        )
    assert cancelled_indices == [1]


def _direct_provider_only_stage(mappings, *, carried_table=None):
    office_matches = SimpleNamespace(
        mappings=mappings,
        address_source=object(),
        legacy_stages=(),
        require_ready=lambda _source, _approved: None,
    )
    preservation = SimpleNamespace(provider_only_table=carried_table) if carried_table is not None else None
    return SimpleNamespace(office_matches=office_matches, native_provider_stages=(), network_preservation=preservation)


async def _create_provider_only_arm(connection, table_name, rows):
    await connection.execute(
        f"CREATE TEMP TABLE {table_name}("
        'network_id integer NOT NULL,provider_system text COLLATE "C" NOT NULL,'
        'provider_id text COLLATE "C" NOT NULL,evidence_id text COLLATE "C" NOT NULL)'
    )
    if rows:
        await connection.copy_records_to_table(table_name, schema_name="pg_temp", records=rows)
    return SimpleNamespace(relation=lambda kind, name=table_name: f"pg_temp.{name}" if kind == "provider_only" else "")


async def _assert_provider_only_parity(connection, actual_relation, arm_relations):
    union_sql = " UNION ALL ".join(
        f'SELECT network_id,provider_system COLLATE "C" AS provider_system,'
        f'provider_id COLLATE "C" AS provider_id,evidence_id COLLATE "C" AS evidence_id FROM {rel}'
        for rel in arm_relations
    )
    await connection.execute(
        f"CREATE TEMP TABLE po_expected AS SELECT DISTINCT {provider_only.COLUMNS} FROM ({union_sql}) combined"
    )
    diff_rows = await connection.fetchval(
        f"SELECT count(*) FROM ("
        f"(SELECT {provider_only.COLUMNS} FROM {actual_relation} EXCEPT ALL "
        f"SELECT {provider_only.COLUMNS} FROM pg_temp.po_expected) "
        f"UNION ALL "
        f"(SELECT {provider_only.COLUMNS} FROM pg_temp.po_expected EXCEPT ALL "
        f"SELECT {provider_only.COLUMNS} FROM {actual_relation})) diff"
    )
    assert diff_rows == 0
    await connection.execute("DROP TABLE pg_temp.po_expected")


def _assert_provider_only_logs(caplog, *, inject_duplicate):
    messages = [log_record.getMessage() for log_record in caplog.records]
    expected_flag = "distinct_fallback=1" if inject_duplicate else "distinct_fallback=0"
    if inject_duplicate:
        assert any("label='provider_only_pk' outcome=duplicate_fallback" in msg for msg in messages)
    else:
        assert not any("duplicate_fallback" in msg for msg in messages)
    assert any("label='provider_only_insert' outcome=ok" in msg and expected_flag in msg for msg in messages)
    assert any("label='provider_only_pk' outcome=ok" in msg and expected_flag in msg for msg in messages)


@pytest.mark.asyncio
@pytest.mark.parametrize("inject_duplicate", [False, True])
async def test_direct_provider_only_union_all_and_pk_fallback_parity(monkeypatch, caplog, inject_duplicate):
    """Direct typed provider-only projection streams UNION ALL and falls back once to DISTINCT on PK collision."""
    connection = await asyncpg.connect(_test_dsn())
    schema_name = "PO_Direct_" + uuid4().hex
    relation = f'"{schema_name}".network_provider_only_evidence'
    evidence_ids = [hashlib.sha256(tag).hexdigest() for tag in (b"d1", b"d2", b"d3", b"d4")]
    arm_a_rows = [(10, "npi", "1234567893", evidence_ids[0]), (20, "npi", "1999999984", evidence_ids[1])]
    arm_b_rows = [(10, "npi", "1234567893", evidence_ids[0] if inject_duplicate else evidence_ids[2])]
    carried_rows = [(30, "provider_directory", "org-1", evidence_ids[3])]
    create_events = []
    real_create = provider_only.create_provider_only_projection

    async def tracked_create(conn, copy_target, **options):
        if create_events:
            assert await conn.fetchval("SELECT to_regclass($1)", relation) is None
        create_events.append(options["defer_primary_key"])
        return await real_create(conn, copy_target, **options)

    monkeypatch.setattr(provider_only, "_candidate", AsyncMock(return_value=None))
    monkeypatch.setattr(provider_only, "create_provider_only_projection", tracked_create)
    monkeypatch.setattr("process.registry_typed_source_stage.is_typed_source_stage", lambda _stage: True)
    try:
        await connection.execute(f'CREATE SCHEMA "{schema_name}"')
        async with connection.transaction():
            original_work_mem = await connection.fetchval("SHOW work_mem")
            arm_a = await _create_provider_only_arm(connection, "po_arm_a", arm_a_rows)
            arm_b = await _create_provider_only_arm(connection, "po_arm_b", arm_b_rows)
            await _create_provider_only_arm(connection, "po_carried", carried_rows)
            projection_stage = _direct_provider_only_stage((arm_a, arm_b), carried_table="pg_temp.po_carried")
            copy_target = SimpleNamespace(schema_name=schema_name)
            with caplog.at_level("INFO", logger="process.registry_network_import_progress"):
                await provider_only.prepare_provider_only_projection(
                    connection, copy_target, (), projection_stage, object()
                )
            await _assert_provider_only_parity(
                connection, relation, ("pg_temp.po_arm_a", "pg_temp.po_arm_b", "pg_temp.po_carried")
            )
            ctids = await connection.fetchval(f"SELECT array_agg(ctid::text ORDER BY ctid) FROM {relation}")
            assert ctids == ([f"(0,{idx})" for idx in range(1, 4 if inject_duplicate else 5)])
            assert create_events == ([True, True] if inject_duplicate else [True])
            assert await connection.fetchval("SHOW work_mem") == original_work_mem
            _assert_provider_only_logs(caplog, inject_duplicate=inject_duplicate)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
async def test_direct_provider_only_native_batch_collision_and_unselected_exclusion(monkeypatch):
    """Native batch fallback rebinds $1 cleanly and excludes unselected slots."""
    connection = await asyncpg.connect(_test_dsn())
    schema_name = "po_nat_" + uuid4().hex
    relation = f'"{schema_name}".network_provider_only_evidence'
    selected_sha, unselected_sha = bytes([1]) * 32, bytes([2]) * 32
    shared_evidence, extra_evidence = hashlib.sha256(b"nat1").hexdigest(), hashlib.sha256(b"nat2").hexdigest()
    monkeypatch.setattr(provider_only, "_candidate", AsyncMock(return_value=None))
    monkeypatch.setattr(
        provider_only,
        "_native_provider_only_arms",
        AsyncMock(
            return_value=(
                [
                    f"SELECT {provider_only._DISTINCT_COLUMNS_C} FROM pg_temp.po_native_batch "
                    "JOIN pg_temp.po_native_keys USING(source_slot) WHERE recipe_sha256=ANY($1::bytea[])"
                ],
                [selected_sha],
            )
        ),
    )
    try:
        await connection.execute(f'CREATE SCHEMA "{schema_name}"')
        async with connection.transaction():
            arm_a = await _create_provider_only_arm(
                connection, "po_typed_nat", [(10, "npi", "1234567893", shared_evidence)]
            )
            await connection.execute(
                "CREATE TEMP TABLE po_native_batch("
                "source_slot integer NOT NULL,"
                'network_id integer NOT NULL,provider_system text COLLATE "C" NOT NULL,'
                'provider_id text COLLATE "C" NOT NULL,evidence_id text COLLATE "C" NOT NULL);'
                "CREATE TEMP TABLE po_native_keys(source_slot integer NOT NULL, recipe_sha256 bytea NOT NULL);"
            )
            await connection.copy_records_to_table(
                "po_native_keys", schema_name="pg_temp", records=[(0, selected_sha), (1, unselected_sha)]
            )
            await connection.copy_records_to_table(
                "po_native_batch",
                schema_name="pg_temp",
                records=[
                    (0, 10, "npi", "1234567893", shared_evidence),
                    (1, 99, "npi", "1999999984", extra_evidence),
                ],
            )
            copy_target = SimpleNamespace(schema_name=schema_name)
            await provider_only._prepare_direct_typed_provider_only(
                connection, copy_target, (), _direct_provider_only_stage((arm_a,)), object(), None
            )
            projected_rows = await connection.fetch(f"SELECT {provider_only.COLUMNS} FROM {relation}")
            assert [tuple(projected_row) for projected_row in projected_rows] == [
                (10, "npi", "1234567893", shared_evidence)
            ]
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


class _AlterFailConnection:
    def __init__(self, wrapped, fault):
        self._wrapped = wrapped
        self._fault = fault

    def __getattr__(self, name):
        return getattr(self._wrapped, name)

    async def execute(self, query, *args, **kwargs):
        if query.startswith("ALTER TABLE "):
            raise self._fault
        return await self._wrapped.execute(query, *args, **kwargs)


async def _assert_invalid_hex_rejected(connection, relation, invalid_values):
    for bad_evidence in invalid_values:
        with pytest.raises(asyncpg.CheckViolationError):
            async with connection.transaction():
                await connection.execute(f"INSERT INTO {relation} VALUES (10, 'npi', '1234567893', $1)", bad_evidence)


@pytest.mark.asyncio
async def test_direct_provider_only_empty_arms_and_invalid_hex(monkeypatch):
    """Empty arms yield an indexed empty heap and invalid hex raises SQLSTATE 23514."""
    connection = await asyncpg.connect(_test_dsn())
    schema_name = "po_err_" + uuid4().hex
    relation = f'"{schema_name}".network_provider_only_evidence'
    monkeypatch.setattr(provider_only, "_candidate", AsyncMock(return_value=None))
    invalid_values = (
        "not-a-sha256",
        "0" * 63 + "A",
        "0" * 62 + "  ",
        "0" * 62 + "\t\n",
        "0" * 63 + "\n",
        "0" * 62 + "é",
        "0" * 63,
        "0" * 65,
    )
    try:
        await connection.execute(f'CREATE SCHEMA "{schema_name}"')
        copy_target = SimpleNamespace(schema_name=schema_name)
        async with connection.transaction():
            await provider_only._prepare_direct_typed_provider_only(
                connection, copy_target, (), _direct_provider_only_stage(()), object(), None
            )
            assert await connection.fetchval(f"SELECT count(*) FROM {relation}") == 0
            await _assert_invalid_hex_rejected(connection, relation, invalid_values)
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("field_key", "field_value"), [("s", "other_schema"), ("t", "other_table"), ("n", "other_pkey")]
)
async def test_direct_provider_only_non_matching_pk_errors_propagate(monkeypatch, field_key, field_value):
    """Non-matching unique violations during PK creation roll back the savepoint and propagate without retry."""
    connection = await asyncpg.connect(_test_dsn())
    schema_name = "po_pkerr_" + uuid4().hex
    relation = f'"{schema_name}".network_provider_only_evidence'
    monkeypatch.setattr(provider_only, "_candidate", AsyncMock(return_value=None))
    fault = asyncpg.PostgresError.new(
        {
            "C": "23505",
            "s": schema_name,
            "t": provider_only.TABLE_NAME,
            "n": f"{provider_only.TABLE_NAME}_pkey",
            "M": "synthetic",
        }
        | {field_key: field_value}
    )
    try:
        await connection.execute(f'CREATE SCHEMA "{schema_name}"')
        copy_target = SimpleNamespace(schema_name=schema_name)
        async with connection.transaction():
            arm = await _create_provider_only_arm(
                connection, f"po_m_{field_key}", [(10, "npi", "1234567893", hashlib.sha256(b"x").hexdigest())]
            )
            wrapped_connection = _AlterFailConnection(connection, fault)
            with pytest.raises(asyncpg.UniqueViolationError) as exc_info:
                await provider_only._prepare_direct_typed_provider_only(
                    wrapped_connection, copy_target, (), _direct_provider_only_stage((arm,)), object(), None
                )
            assert exc_info.value is fault
            assert await connection.fetchval("SELECT to_regclass($1)", relation) is None
    finally:
        await connection.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await connection.close()
