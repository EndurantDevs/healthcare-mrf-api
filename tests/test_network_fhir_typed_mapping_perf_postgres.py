# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Parity, safety, and cancellation tests for Stage 6 typed FHIR mapping optimizations."""

import asyncio
import os
from datetime import date
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_fhir_typed_mapping as mapping
from process import network_fhir_typed_office_lookup as lookup
from process import network_fhir_typed_sql as typed_sql
from process import network_phase_transactions as phases
from process import registry_membership_composition_stage as retention
from process.network_approved_membership_source import ApprovedMembershipSource
from process.network_fhir_typed_contract import PLAN_TIER_CONTRACT
from process.network_fhir_typed_sql import CELL_DDL, PAIR_DDL
from process.registry_membership_composition_stage import RegistryMembershipCommandStage
from process.registry_source_recipe_composition import RegistrySourceRecipeStage

pytestmark = pytest.mark.asyncio

_BASE_URI = "https://example.org/fhir"
_FIRST_NPI = "1234567893"
_SECOND_NPI = "1999999984"
_SAMPLE_ADDRESSES = (
    ("123 Example St", None, "Boston", "MA", "02110", "US"),
    ("456 Example Ave", "Ste 200", "Boston", "MA", "02110", "US"),
    ("789 Example Blvd", None, "Boston", "MA", "02110", "US"),
    ("901 Example Rd", None, "Boston", "MA", "02110", "US"),
)


def _test_dsn():
    """Resolve the isolated PostgreSQL test DSN or skip when unconfigured."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN") or os.getenv("REGISTRY_CATALOG_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN or REGISTRY_CATALOG_TEST_DSN must select an isolated database")
    return dsn.replace("postgresql+asyncpg://", "postgresql://")


async def _create_pair_table(connection, table_name, *, fillfactor=None):
    """Create a temporary typed source_pairs table, optionally with low fillfactor for multi-block tests."""
    storage_clause = f" WITH (fillfactor={fillfactor})" if fillfactor is not None else ""
    await connection.execute(f"CREATE TEMP TABLE {table_name}({PAIR_DDL}){storage_clause}")


async def _run_pair_mapping_mode(connection, stage, selected, bindings, arguments, *, use_native, monkeypatch):
    """Run _map_pair_rows in either native Rust mode or legacy SQL page mode and return rows + totals."""
    if not use_native:
        monkeypatch.setattr(mapping, "_native_mapping_class", lambda _name: None)
    await connection.execute("TRUNCATE " + selected.relation("memberships"))
    totals = await mapping._map_pair_rows(connection, stage, selected, bindings, arguments)
    rows = await connection.fetch(
        "SELECT network_id,provider_system,provider_id,location_id,evidence_id FROM "
        + selected.relation("memberships")
        + " ORDER BY network_id,provider_id,location_id,evidence_id"
    )
    return [tuple(row) for row in rows], totals


async def _seed_edge_evidence_fixture(connection):
    """Populate edge-case source_pairs rows covering quotes, backslashes, control chars, and UTF-8."""
    await _create_pair_table(connection, "edge_pairs")
    stage = SimpleNamespace(relation=lambda _kind: "pg_temp.edge_pairs")
    selected = mapping.TypedGraphMapping(stage, await mapping.create_typed_mapping_tables(connection), {})
    edge_cases = [
        ("net-plain", "role-1", "loc-1", "role_network_direct_location", 2),
        ('net-"quote"\\slash/', "role-\t\n\r", "loc-\x01\x08\x0c\x1f", 'basis\\with"chars', 3),
        ("net-utf8-café-日本語", "role-🏥", "", "affiliation_network_participant_location", 5),
        ("net-unapproved", "role-4", "loc-4", "role_network_direct_location", 7),
        ("net-plain", "role-unmatched", "loc-unmatched", "role_network_direct_location", 11),
    ]
    for index, (net_key, role_id, loc_id, basis, ref_rows) in enumerate(edge_cases, start=1):
        site_id = UUID(int=index)
        await connection.execute(
            "INSERT INTO pg_temp.edge_pairs VALUES($1,'npi',$2,$3,$4,'canon|street','PractitionerRole',$5,$6,$7,$8)",
            net_key,
            _FIRST_NPI,
            site_id,
            UUID(int=100 + index),
            role_id,
            loc_id,
            basis,
            ref_rows,
        )
        if role_id != "role-unmatched":
            await connection.execute(
                f"INSERT INTO {selected.relation('bindings')} VALUES('npi',$1,$2,$3,'npi',$1)",
                _FIRST_NPI,
                site_id,
                f"loc-key-{index}",
            )
    generation = 'gen-"alpha"\\beta\n01'
    await connection.execute(
        "CREATE TEMP TABLE edge_bindings(source_key text,source_generation text,network_id integer)"
    )
    for net_id, net_key in ((101, "net-plain"), (102, 'net-"quote"\\slash/'), (103, "net-utf8-café-日本語")):
        await connection.execute("INSERT INTO pg_temp.edge_bindings VALUES($1,$2,$3)", net_key, generation, net_id)
    return stage, selected, mapping._PreparedBindingRows("pg_temp.edge_bindings", 3), generation


async def test_pair_mapper_evidence_sha256_matches_postgres_jsonb_exactly(monkeypatch):
    """Rust evidence SHA-256 matches PostgreSQL jsonb_build_array::text across quotes, escapes, controls, and UTF-8."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            stage, selected, prepared, generation = await _seed_edge_evidence_fixture(connection)
            native_rows, native_totals = await _run_pair_mapping_mode(
                connection, stage, selected, prepared, (generation,), use_native=True, monkeypatch=monkeypatch
            )
            sql_rows, sql_totals = await _run_pair_mapping_mode(
                connection, stage, selected, prepared, (generation,), use_native=False, monkeypatch=monkeypatch
            )
            assert native_rows == sql_rows and len(native_rows) == 3
            assert native_totals == sql_totals
            assert native_totals == {
                "mapped_pair_rows": 3,
                "mapped_reference_rows": 10,
                "unapproved_pair_rows": 1,
                "unapproved_reference_rows": 7,
                "unmatched_office_pair_rows": 1,
                "unmatched_office_reference_rows": 11,
            }
    finally:
        await connection.close()


async def _seed_office_input_rows(connection):
    """Populate synthetic source_pairs rows covering approved duplicates, excluded rows, and distinct offices."""
    await _create_pair_table(connection, "perf_office_pairs")
    await connection.execute(
        """INSERT INTO pg_temp.perf_office_pairs VALUES
        ('approved-a','npi',$1,$2,$3,'ident-one|street','PractitionerRole','r1','l1','direct',1),
        ('approved-b','npi',$1,$2,$3,'ident-one|street','PractitionerRole','r2','l1','direct',1),
        ('approved-a','npi',$4,$5,$6,'ident-two|street','PractitionerRole','r3','l2','direct',1),
        ('excluded','npi',$1,$2,$7,'ident-excluded|street','PractitionerRole','r4','l1','direct',1)""",
        _FIRST_NPI,
        UUID(int=1),
        UUID(int=101),
        _SECOND_NPI,
        UUID(int=2),
        UUID(int=102),
        UUID(int=199),
    )


async def _fetch_office_rows(connection, selected):
    """Return sorted office rows for one mapping workspace."""
    rows = await connection.fetch(
        "SELECT provider_id,location_id,address_key,canonical_identity FROM "
        + selected.relation("offices")
        + " ORDER BY provider_id,location_id"
    )
    return [tuple(row) for row in rows]


async def test_office_inputs_native_and_sql_parity_dedup_collision_and_readonly(monkeypatch):
    """Native Rust _office_inputs matches SQL fallback on dedup, empty keys, collisions, and read-only snapshots."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        await _seed_office_input_rows(connection)
        stage = SimpleNamespace(relation=lambda _kind: "pg_temp.perf_office_pairs")
        native_selected = mapping.TypedGraphMapping(stage, await mapping.create_typed_mapping_tables(connection), {})
        sql_selected = mapping.TypedGraphMapping(stage, await mapping.create_typed_mapping_tables(connection), {})
        async with connection.transaction(readonly=True):
            await mapping._office_inputs(connection, stage, native_selected, [])
            assert await connection.fetchval("SELECT count(*) FROM " + native_selected.relation("offices")) == 0
            await mapping._office_inputs(connection, stage, native_selected, ["approved-a", "approved-b"])
            native_rows = await _fetch_office_rows(connection, native_selected)
        monkeypatch.setattr(mapping, "_native_mapping_class", lambda _name: None)
        async with connection.transaction(readonly=True):
            await mapping._office_inputs(connection, stage, sql_selected, ["approved-a", "approved-b"])
            sql_rows = await _fetch_office_rows(connection, sql_selected)
        assert native_rows == sql_rows and len(native_rows) == 2

        monkeypatch.undo()
        collision_selected = mapping.TypedGraphMapping(stage, await mapping.create_typed_mapping_tables(connection), {})
        with pytest.raises(ValueError, match="registry_fhir_typed_office_collision"):
            async with connection.transaction():
                await mapping._office_inputs(connection, stage, collision_selected, ["approved-a"])
                await mapping._office_inputs(connection, stage, collision_selected, ["approved-a", "excluded"])
        assert await connection.fetchval("SELECT count(*) FROM " + collision_selected.relation("offices")) == 0
    finally:
        await connection.close()


def _lookup_address_entries(canonical):
    """Build synthetic multi-block address rows covering unique, ambiguous, wrong-canonical, and excluded cases."""
    address_keys = [UUID(entry["address_key"]) for entry in canonical]
    first_npi, second_npi = int(_FIRST_NPI), int(_SECOND_NPI)
    return (
        ("unique-1", _FIRST_NPI, first_npi, address_keys[0], "practice", "street", None, _SAMPLE_ADDRESSES[0]),
        ("nonnumeric", "bad-entity", first_npi, address_keys[0], "practice", "street", None, _SAMPLE_ADDRESSES[0]),
        ("inferred", _FIRST_NPI, first_npi, address_keys[0], "practice", "street", 99, _SAMPLE_ADDRESSES[0]),
        ("unique-2", _SECOND_NPI, second_npi, address_keys[1], "practice", "street", None, _SAMPLE_ADDRESSES[1]),
        ("wrong-canon", _FIRST_NPI, first_npi, address_keys[2], "practice", "street", None, _SAMPLE_ADDRESSES[0]),
        ("ambig-1", _FIRST_NPI, first_npi, address_keys[3], "practice", "street", None, _SAMPLE_ADDRESSES[3]),
        ("filler-a", _SECOND_NPI, second_npi, UUID(int=901), "secondary", "street", None, _SAMPLE_ADDRESSES[1]),
        ("filler-b", _SECOND_NPI, second_npi, UUID(int=902), "practice", "zip", None, _SAMPLE_ADDRESSES[1]),
        ("ambig-2", _FIRST_NPI, first_npi, address_keys[3], "practice", "street", None, _SAMPLE_ADDRESSES[3]),
    )


async def _seed_address_lookup_fixture(connection):
    """Create a multi-block synthetic address heap and two overlapping graph office tables."""
    import ptg2_address_canon as native

    canonical = native.canonicalize_batch(list(_SAMPLE_ADDRESSES))
    await connection.execute(
        """CREATE TEMP TABLE perf_lookup_addresses(
            location_key text PRIMARY KEY,entity_type text,entity_id text,npi bigint,address_key uuid,
            type text,address_precision text,inferred_npi bigint,
            first_line text,second_line text,city_name text,state_name text,postal_code text,country_code text,
            pad text
        ) WITH (fillfactor=10)"""
    )
    padding = "p" * 1800
    for loc_key, entity_id, npi_val, addr_key, kind, precision, inferred, address in _lookup_address_entries(canonical):
        await connection.execute(
            "INSERT INTO pg_temp.perf_lookup_addresses VALUES($1,'npi',$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
            loc_key,
            entity_id,
            npi_val,
            addr_key,
            kind,
            precision,
            inferred,
            *address,
            padding,
        )
    assert await lookup._relation_block_count(connection, "pg_temp.perf_lookup_addresses") >= 2

    graphs = []
    graph_specs = (
        [(_FIRST_NPI, UUID(int=1), canonical[0]), (_FIRST_NPI, UUID(int=2), canonical[2])],
        [
            (_FIRST_NPI, UUID(int=3), canonical[0]),
            (_SECOND_NPI, UUID(int=4), canonical[1]),
            (_FIRST_NPI, UUID(int=5), canonical[3]),
        ],
    )
    for graph_rows in graph_specs:
        selected = mapping.TypedGraphMapping(None, await mapping.create_typed_mapping_tables(connection), {})
        for provider_id, site_id, norm in graph_rows:
            await connection.execute(
                "INSERT INTO " + selected.relation("offices") + " VALUES($1,$2,$3,$4)",
                provider_id,
                site_id,
                UUID(norm["address_key"]),
                norm["identity_key"],
            )
        graphs.append(selected)
    return SimpleNamespace(schema_name="pg_temp", table_name="perf_lookup_addresses"), graphs


async def _run_office_lookup_mode(connection, graphs, address_source, *, owned_workspace):
    """Clear graph bindings, run typed_office_lookup + _match_offices, and return matched tuples."""
    for selected in graphs:
        await connection.execute("TRUNCATE " + selected.relation("bindings"))
    office_names = [selected.table_names["offices"] for selected in graphs]
    async with lookup.typed_office_lookup(
        connection,
        office_names,
        address_source,
        owned_workspace=owned_workspace,
    ) as matches:
        expected_type = lookup.VerifiedOfficeMatches if owned_workspace else str
        assert isinstance(matches, expected_type)
        if owned_workspace:
            has_primary_key = await connection.fetchval(
                "SELECT EXISTS(SELECT FROM pg_index WHERE indrelid=to_regclass($1) AND indisprimary)",
                matches.relation,
            )
            assert has_primary_key is True
        for selected in graphs:
            await mapping._match_offices(connection, selected, address_source, matches)
        verified_relation = matches.relation if owned_workspace else None
    if verified_relation is not None:
        assert await connection.fetchval("SELECT to_regclass($1)", verified_relation) is None
    graph_bindings = []
    for selected in graphs:
        binding_entries = await connection.fetch(
            "SELECT provider_id,location_id,location_key FROM "
            + selected.relation("bindings")
            + " ORDER BY provider_id,location_id"
        )
        graph_bindings.append([tuple(binding_entry) for binding_entry in binding_entries])
    return graph_bindings


async def test_verified_office_lookup_paged_and_scan_modes_match_standalone_parity(monkeypatch):
    """Batch Rust verification matches standalone lookup in both paged and multi-chunk Tid Range Scan modes."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            address_source, graphs = await _seed_address_lookup_fixture(connection)
            standalone_bindings = await _run_office_lookup_mode(
                connection, graphs, address_source, owned_workspace=False
            )
            monkeypatch.setattr(lookup, "_REQUEST_PAGE_ROWS", 2)
            monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 1_000_000)
            paged_bindings = await _run_office_lookup_mode(connection, graphs, address_source, owned_workspace=True)

            monkeypatch.setattr(lookup, "_ADDRESS_SCAN_THRESHOLD", 1)
            monkeypatch.setattr(lookup, "_ADDRESS_SCAN_CHUNK_BLOCKS", 1)
            monkeypatch.setattr(lookup, "_ADDRESS_SCAN_PARTITION_ROWS", 2)
            scan_bindings = await _run_office_lookup_mode(connection, graphs, address_source, owned_workspace=True)

            assert paged_bindings == standalone_bindings
            assert scan_bindings == standalone_bindings
            assert standalone_bindings == [
                [(_FIRST_NPI, UUID(int=1), "unique-1")],
                [(_FIRST_NPI, UUID(int=3), "unique-1"), (_SECOND_NPI, UUID(int=4), "unique-2")],
            ]
            office_names = [selected.table_names["offices"] for selected in graphs]

        with pytest.raises(asyncpg.DivisionByZeroError):
            async with connection.transaction():
                async with lookup.typed_office_lookup(connection, office_names, address_source, owned_workspace=True):
                    await connection.execute("SELECT 1 / 0")
    finally:
        await connection.close()


async def _seed_multichunk_pair_fixture(connection, table_name, *, row_count, matched_count, approved_count):
    """Create a multi-block source_pairs table with padded identities for Tid Range chunk testing."""
    await _create_pair_table(connection, table_name, fillfactor=10)
    stage = SimpleNamespace(relation=lambda _kind: f"pg_temp.{table_name}")
    selected = mapping.TypedGraphMapping(stage, await mapping.create_typed_mapping_tables(connection), {})
    for ordinal in range(1, row_count + 1):
        site_id = UUID(int=ordinal)
        net_key = "net-dup" if ordinal <= approved_count else "net-unapproved"
        await connection.execute(
            f"INSERT INTO pg_temp.{table_name} VALUES($1,'npi',$2,$3,$4,$5,'PractitionerRole',$6,$7,'direct',2)",
            net_key,
            _FIRST_NPI,
            site_id,
            UUID(int=200 + ordinal),
            "x" * 1800,
            f"role-{ordinal}",
            f"loc-{ordinal}",
        )
        if ordinal <= matched_count:
            await connection.execute(
                f"INSERT INTO {selected.relation('bindings')} VALUES('npi',$1,$2,$3,'npi',$1)",
                _FIRST_NPI,
                site_id,
                f"office-{ordinal}",
            )
    assert await lookup._relation_block_count(connection, f"pg_temp.{table_name}") >= 2
    return stage, selected


async def test_native_mapping_processors_accept_all_byte_buffers():
    """Native binary COPY processors accept bytes, bytearray, and memoryview and reject non-buffers."""
    import ptg2_address_canon as native

    for native_instance, method_name in (
        (native.TypedOfficeInputCollector(), "feed_existing_copy_bytes"),
        (native.TypedOfficeMatchVerifier(), "feed_requested_copy_bytes"),
        (native.TypedPairMapper("gen"), "feed_approved_copy_bytes"),
    ):
        with pytest.raises(TypeError):
            getattr(native_instance, method_name)("not-a-buffer")
        getattr(native_instance, method_name)(b"")
        getattr(native_instance, method_name)(memoryview(b""))
        getattr(native_instance, method_name)(bytearray())


async def test_pair_mapper_multichunk_duplicates_and_fastpaths(monkeypatch):
    """TypedPairMapper handles multi-chunk Tid Range Scans, duplicate bindings, and zero-mapped fast paths."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            stage, selected = await _seed_multichunk_pair_fixture(
                connection, "chunk_pairs", row_count=24, matched_count=6, approved_count=12
            )
            monkeypatch.setattr(mapping, "_PAIR_TID_CHUNK_BLOCKS", 1)
            await connection.execute(
                "CREATE TEMP TABLE chunk_bindings(source_key text,source_generation text,network_id integer)"
            )
            await connection.execute(
                "INSERT INTO pg_temp.chunk_bindings VALUES('net-dup','gen-1',10),('net-dup','gen-1',20)"
            )
            dup_prepared = mapping._PreparedBindingRows("pg_temp.chunk_bindings", 2)
            native_rows, native_totals = await _run_pair_mapping_mode(
                connection, stage, selected, dup_prepared, ("gen-1",), use_native=True, monkeypatch=monkeypatch
            )
            sql_rows, sql_totals = await _run_pair_mapping_mode(
                connection, stage, selected, dup_prepared, ("gen-1",), use_native=False, monkeypatch=monkeypatch
            )
            assert native_rows == sql_rows and len(native_rows) == 12 and native_totals == sql_totals

            monkeypatch.undo()
            empty_prepared = mapping._PreparedBindingRows("pg_temp.chunk_bindings", 0)
            zero_rows, zero_totals = await _run_pair_mapping_mode(
                connection, stage, selected, empty_prepared, ("gen-1",), use_native=True, monkeypatch=monkeypatch
            )
            assert zero_rows == [] and zero_totals["unapproved_pair_rows"] == 24
            assert zero_totals["unapproved_reference_rows"] == 48

            await connection.execute("TRUNCATE " + selected.relation("bindings"))
            await connection.execute("DELETE FROM pg_temp.chunk_bindings WHERE network_id=20")
            unique_prepared = mapping._PreparedBindingRows("pg_temp.chunk_bindings", 1)
            unmatched_rows, unmatched_totals = await _run_pair_mapping_mode(
                connection, stage, selected, unique_prepared, ("gen-1",), use_native=True, monkeypatch=monkeypatch
            )
            assert unmatched_rows == [] and unmatched_totals == {
                "mapped_pair_rows": 0,
                "mapped_reference_rows": 0,
                "unapproved_pair_rows": 12,
                "unapproved_reference_rows": 24,
                "unmatched_office_pair_rows": 12,
                "unmatched_office_reference_rows": 24,
            }
    finally:
        await connection.close()


async def test_pair_mapper_native_cancellation_rolls_back_memberships(monkeypatch):
    """Cancelling _map_pair_rows mid-chunk rolls back earlier chunks cleanly via its savepoint."""
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            stage, selected = await _seed_multichunk_pair_fixture(
                connection, "cancel_pairs", row_count=20, matched_count=20, approved_count=20
            )
            await connection.execute(
                "CREATE TEMP TABLE cancel_bindings(source_key text,source_generation text,network_id integer)"
            )
            await connection.execute("INSERT INTO pg_temp.cancel_bindings VALUES('net-dup','gen-c',7)")
            prepared = mapping._PreparedBindingRows("pg_temp.cancel_bindings", 1)
            monkeypatch.setattr(mapping, "_PAIR_TID_CHUNK_BLOCKS", 1)
            original_copy = lookup.copy_from_query_to_consumer
            seen_chunks = []

            async def cancelling_copy(conn, query, *arguments, consume):
                """Cancel on the second source_pairs Tid Range chunk after the first chunk has copied."""
                if "cancel_pairs" in query:
                    seen_chunks.append(1)
                    if len(seen_chunks) == 2:
                        raise asyncio.CancelledError()
                return await original_copy(conn, query, *arguments, consume=consume)

            monkeypatch.setattr(mapping, "copy_from_query_to_consumer", cancelling_copy)
            with pytest.raises(asyncio.CancelledError):
                await mapping._map_pair_rows(connection, stage, selected, prepared, ("gen-c",))
            assert len(seen_chunks) == 2
            assert await connection.fetchval("SELECT count(*) FROM " + selected.relation("memberships")) == 0
    finally:
        await connection.close()


def _cell_row(rtype, rid, *, npi=None, active=True, subject=None, refs=((), ()), period=(None, None)):
    """Build one compact synthetic typed cell tuple."""
    return (rtype, rid, "h-" + rid, npi, active, subject, list(refs[0]), list(refs[1]), period[0], period[1])


def _provider_only_cell_entries(tier_ref):
    """Build synthetic Practitioner, Organization, PractitionerRole, and OrganizationAffiliation cells."""
    active_org = "Organization/net-active"
    full_org = f"{_BASE_URI}/{active_org}"
    return (
        _cell_row("Practitioner", "prac-1", npi=_FIRST_NPI),
        _cell_row("Practitioner", "prac-inactive", npi=_SECOND_NPI, active=False),
        _cell_row("Organization", "org-subj", npi=_SECOND_NPI),
        _cell_row("Organization", "net-active"),
        _cell_row("Organization", "net-inactive", active=False),
        _cell_row(
            "PractitionerRole",
            "role-valid",
            subject=f"{_BASE_URI}/Practitioner/prac-1",
            refs=((active_org, full_org, "Organization/net-inactive", tier_ref), ()),
            period=("2026-01-01", "2026-12-31"),
        ),
        _cell_row(
            "PractitionerRole",
            "role-with-loc",
            subject="Practitioner/prac-1",
            refs=((active_org,), ("Location/loc-1",)),
        ),
        _cell_row(
            "PractitionerRole",
            "role-expired",
            subject="Practitioner/prac-1",
            refs=((active_org,), ()),
            period=("2020-01-01", "2020-12-31"),
        ),
        _cell_row(
            "PractitionerRole",
            "role-wrong-npi",
            npi=_SECOND_NPI,
            subject="Practitioner/prac-1",
            refs=((active_org,), ()),
        ),
        _cell_row(
            "OrganizationAffiliation",
            "aff-valid",
            npi=_SECOND_NPI,
            subject="Organization/org-subj",
            refs=((active_org, tier_ref), ()),
        ),
        _cell_row(
            "PractitionerRole", "role-inactive-subj", subject="Practitioner/prac-inactive", refs=((active_org,), ())
        ),
    )


async def _seed_provider_only_cells(connection):
    """Populate synthetic cells testing both standard Organization and plan-tier provider-only roles."""
    tier_ref = "UHCPlanTier/" + ("a" * 64)
    await connection.execute(f"CREATE TEMP TABLE po_cells({CELL_DDL})")
    for cell_entry in _provider_only_cell_entries(tier_ref):
        await connection.execute(
            "INSERT INTO pg_temp.po_cells(resource_type,resource_id,payload_sha256,npi,active,subject_ref,"
            "network_refs,location_refs,period_start,period_end) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            *cell_entry,
        )
    return tier_ref


def _synthetic_provider_stage():
    """Return a minimal synthetic stage object for _map_provider_rows verification."""
    return SimpleNamespace(
        relation=lambda _kind: "pg_temp.po_cells",
        document={
            "contract": PLAN_TIER_CONTRACT,
            "membership_as_of": "2026-06-01",
            "origin": {},
        },
    )


async def test_set_provider_only_sql_matches_legacy_and_short_circuits_empty(monkeypatch):
    """SET_PROVIDER_ONLY_SQL and PLAN_TIER_SET_PROVIDER_ONLY_SQL match legacy paged SQL and short-circuit empty sets."""
    monkeypatch.setattr(mapping, "source_origin", lambda _raw: SimpleNamespace(source_uri=_BASE_URI))
    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction():
            tier_ref = await _seed_provider_only_cells(connection)
            as_of = date(2026, 6, 1)
            for set_sql, legacy_sql, expected_count in (
                (typed_sql.SET_PROVIDER_ONLY_SQL, typed_sql.PROVIDER_ONLY_SQL, 2),
                (typed_sql.PLAN_TIER_SET_PROVIDER_ONLY_SQL, typed_sql.PLAN_TIER_PROVIDER_ONLY_SQL, 4),
            ):
                set_rows = {
                    tuple(provider_row)
                    for provider_row in await connection.fetch(
                        set_sql.replace("{cells}", "pg_temp.po_cells"), _BASE_URI, as_of
                    )
                }
                legacy_rows = {
                    tuple(provider_row)
                    for resource_type in ("OrganizationAffiliation", "PractitionerRole")
                    for provider_row in await connection.fetch(
                        legacy_sql.replace("{cells}", "pg_temp.po_cells"),
                        _BASE_URI,
                        as_of,
                        resource_type,
                        "",
                        resource_type,
                        "zzzz",
                    )
                }
                assert set_rows == legacy_rows and len(set_rows) == expected_count

            await connection.execute(
                "CREATE TEMP TABLE po_bindings(source_key text,source_generation text,network_id integer)"
            )
            await connection.execute(
                "INSERT INTO pg_temp.po_bindings VALUES('net-active','gen-p',11),($1,'gen-p',12)",
                tier_ref,
            )
            stage = _synthetic_provider_stage()
            selected = mapping.TypedGraphMapping(stage, await mapping.create_typed_mapping_tables(connection), {})
            prepared = mapping._PreparedBindingRows("pg_temp.po_bindings", 2)
            await mapping._map_provider_rows(connection, stage, selected, prepared, ("gen-p",))
            assert await connection.fetchval("SELECT count(*) FROM " + selected.relation("provider_only")) == 4

            await connection.execute("DELETE FROM pg_temp.po_cells WHERE cardinality(location_refs)=0")
            await connection.execute("TRUNCATE " + selected.relation("provider_only"))
            await mapping._map_provider_rows(connection, stage, selected, prepared, ("gen-p",))
            assert await connection.fetchval("SELECT count(*) FROM " + selected.relation("provider_only")) == 0
    finally:
        await connection.close()


async def test_retention_stage_zero_and_nonzero_removals_and_optional_build_scope():
    """Retention skips LEFT JOIN when remove_rows == 0 while guarding tampering, and optional scope handles doubles."""
    async with phases.optional_build_settings_scope(SimpleNamespace()):
        is_pass_through = True
    assert is_pass_through

    connection = await asyncpg.connect(_test_dsn())
    try:
        async with connection.transaction(readonly=True):
            original_work_mem = await connection.fetchval("SELECT current_setting('work_mem')")
            async with phases.optional_build_settings_scope(connection):
                assert await connection.fetchval("SELECT current_setting('work_mem')") == "1GB"
            assert await connection.fetchval("SELECT current_setting('work_mem')") == original_work_mem

        async with connection.transaction():
            token = uuid4().hex
            source_table = f"registry_source_page_{token}"
            add_table = f"registry_command_add_{token}"
            remove_table = f"registry_command_remove_{token}"
            await connection.execute(
                f"CREATE TEMP TABLE {source_table}(input_json jsonb);"
                f"CREATE TEMP TABLE {add_table}(network_id integer,provider_system text,provider_id text,location_id uuid);"
                f"CREATE TEMP TABLE {remove_table}(network_id integer,provider_system text,provider_id text,location_id uuid);"
            )
            await connection.execute(
                f"INSERT INTO pg_temp.{source_table} VALUES"
                "(jsonb_build_object('network_id',1,'provider_system','npi','provider_id',$1::text,'location_id',$2::uuid,'evidence_id','e1')),"
                "(jsonb_build_object('network_id',1,'provider_system','npi','provider_id',$3::text,'location_id',$4::uuid,'evidence_id','e2'))",
                _FIRST_NPI,
                UUID(int=1),
                _SECOND_NPI,
                UUID(int=2),
            )
            source_stage = RegistrySourceRecipeStage(
                table_name=source_table,
                membership_rows=2,
                omitted_rows=0,
                generation_sha256="b" * 64,
            )
            zero_commands = RegistryMembershipCommandStage(
                ApprovedMembershipSource(1, "a" * 64, 0), add_table, remove_table, 0, 0
            )
            zero_receipt = await retention.build_registry_source_retention(connection, source_stage, zero_commands)
            assert zero_receipt["suppressed_source_rows"] == 0 and zero_receipt["effective_rows"] == 2

            await connection.execute(
                f"INSERT INTO pg_temp.{remove_table} VALUES(1,'npi',$1,$2)", _FIRST_NPI, UUID(int=1)
            )
            with pytest.raises(retention.RegistrySourceRetentionError):
                await retention.build_registry_source_retention(connection, source_stage, zero_commands)

            nonzero_commands = RegistryMembershipCommandStage(
                ApprovedMembershipSource(1, "a" * 64, 1), add_table, remove_table, 0, 1
            )
            nonzero_receipt = await retention.build_registry_source_retention(
                connection, source_stage, nonzero_commands
            )
            assert nonzero_receipt["suppressed_source_rows"] == 1 and nonzero_receipt["effective_rows"] == 1
    finally:
        await connection.close()
