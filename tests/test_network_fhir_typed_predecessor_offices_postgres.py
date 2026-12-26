# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for Stage 4 incremental predecessor office-binding reuse."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager, nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from db.registry_fhir_catalog import _TABLE_DEFINITIONS
from process import network_fhir_typed_mapping as mapping
from process import network_fhir_typed_predecessor_offices as predecessor_offices
from process import registry_typed_source_stage as typed_stage
from process.network_address_projection import PinnedAddressSource
from process.network_fhir_typed_capture import TypedGraphAnchor, TypedGraphRead
from process.network_fhir_typed_contract import ADDRESS_FIELDS
from process.network_fhir_typed_office_lookup import office_lookup_names, typed_office_lookup
from process.network_phase_transactions import network_worker_pool_factory
from process.network_serving_read import PinnedNetworkServingManifest
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
from process.registry_imported_catalog_bindings import PublishedFHIRCatalogBindingScope
from process.registry_source_recipe_store import RECIPE_DIGEST_KEY, canonical_registry_source_recipes
from tests.test_network_fhir_typed_mapping_perf_postgres import _test_dsn
from tests.test_network_publication_parallel_and_memory_postgres import _FrozenStageStub
from tests.test_registry_fhir_catalog_sources import descriptor as catalog_descriptor
from tests.test_registry_typed_source_recipe import _metadata

pytestmark = pytest.mark.asyncio


def _make_pool_factory(dsn: str):
    """Return a real asyncpg pool factory for isolated pooled worker reads."""

    @asynccontextmanager
    async def open_pool(*, max_workers):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, int(max_workers)))
        try:
            yield pool
        finally:
            await pool.close()

    return open_pool


def _noop_pool_context():
    """Provide a no-op context manager for exercising the sequential non-pool path."""
    return nullcontext()


def _canonical_address_fixture():
    """Return two canonicalized street address tuples alongside their deterministic keys."""
    import ptg2_address_canon as native

    canon_fn = getattr(native, "canonicalize_address_keys_batch", native.canonicalize_batch)
    raw_rows = [
        ("100 MAIN ST", None, "BOSTON", "MA", "02110", "US"),
        ("200 STATE ST", None, "BOSTON", "MA", "02109", "US"),
    ]
    canons = canon_fn(raw_rows)
    parsed_entries = []
    for raw_row, item in zip(raw_rows, canons, strict=True):
        addr_key, identity_key = item if isinstance(item, tuple) else (item["address_key"], item["identity_key"])
        parsed_entries.append((raw_row, UUID(addr_key), identity_key))
    return parsed_entries


async def _seed_hyperedge_graph(conn, schema_name: str, offices_spec: list[tuple[str, UUID, UUID, str]]) -> None:
    """Create one committed frozen hyperedge graph schema matching production COLLATE C columns."""
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await conn.execute(
        f"""
        CREATE TABLE "{schema_name}".networks (
            network_seq int PRIMARY KEY, network_source_key text COLLATE "C" NOT NULL
        );
        INSERT INTO "{schema_name}".networks VALUES (1, 'net-a');
        CREATE TABLE "{schema_name}".network_sets (
            network_set_id int PRIMARY KEY, network_seqs int[] NOT NULL, network_multiplicities bigint[] NOT NULL
        );
        INSERT INTO "{schema_name}".network_sets VALUES (1, ARRAY[1], ARRAY[1::bigint]);
        CREATE TABLE "{schema_name}".locations (
            location_seq int PRIMARY KEY, location_resource_id text NOT NULL,
            location_id uuid NOT NULL, address_key uuid NOT NULL, canonical_identity text NOT NULL
        );
        CREATE TABLE "{schema_name}".location_sets (
            location_set_id int PRIMARY KEY, location_seqs int[] NOT NULL, location_multiplicities bigint[] NOT NULL
        );
        CREATE TABLE "{schema_name}".roles (
            provider_id text COLLATE "C" NOT NULL, network_set_id int NOT NULL, location_set_id int NOT NULL
        );
        """
    )
    for seq, (provider_id, loc_id, addr_key, identity_key) in enumerate(offices_spec, 1):
        await conn.execute(
            f'INSERT INTO "{schema_name}".locations VALUES ($1, $2, $3, $4, $5)',
            seq,
            f"loc-{seq}",
            loc_id,
            addr_key,
            identity_key,
        )
        await conn.execute(
            f'INSERT INTO "{schema_name}".location_sets VALUES ($1, ARRAY[$1::int], ARRAY[1::bigint])', seq
        )
        await conn.execute(f'INSERT INTO "{schema_name}".roles VALUES ($1, 1, $2)', provider_id, seq)


async def _seed_address_and_predecessor(conn, addr_schema: str, prev_schema: str, addr_entries, matched_rows) -> None:
    """Seed an entity_address_unified table and a published predecessor provider_location_binding table."""
    addr_cols = ", ".join(f"{field} text" for field in ADDRESS_FIELDS)
    await conn.execute(f'CREATE SCHEMA "{addr_schema}"; CREATE SCHEMA "{prev_schema}";')
    await conn.execute(
        f'CREATE TABLE "{addr_schema}".entity_address_unified ('
        "location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL, "
        "npi bigint NOT NULL, address_key uuid NOT NULL, type text NOT NULL, "
        f"address_precision text NOT NULL, inferred_npi bigint, {addr_cols})"
    )
    field_placeholders = ", ".join(f"${idx}" for idx in range(4, 4 + len(ADDRESS_FIELDS)))
    for loc_key, provider_id, addr_key, raw_tuple in addr_entries:
        await conn.execute(
            f'INSERT INTO "{addr_schema}".entity_address_unified VALUES '
            f"($1, 'npi', $2::text, $2::text::bigint, $3, 'practice', 'street', NULL, {field_placeholders})",
            loc_key,
            provider_id,
            addr_key,
            *raw_tuple,
        )
    await conn.execute(
        f'CREATE TABLE "{prev_schema}".provider_location_binding ('
        "provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL, "
        "location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL, "
        "PRIMARY KEY (provider_system, provider_id, location_id))"
    )
    for provider_id, loc_id, loc_key in matched_rows:
        await conn.execute(
            f"INSERT INTO \"{prev_schema}\".provider_location_binding VALUES ('npi', $1, $2, $3, 'npi', $1)",
            provider_id,
            loc_id,
            loc_key,
        )


def _frozen_read(schema_name: str, pair_rows: int) -> TypedGraphRead:
    """Wrap one committed hyperedge schema stub in a TypedGraphRead."""
    stub = _FrozenStageStub(schema_name)
    stub.document = {"counts": {"pair_rows": pair_rows, "reference_rows": pair_rows}}
    stub.require_ready = lambda *, complete=True: None
    return TypedGraphRead(
        stage=stub,
        capture={"graph": stub.document},
        anchor=TypedGraphAnchor(str(uuid4()), "2026-06-15T00:00:00.000000+00:00"),
    )


async def _prepare_stub_workspace(conn, stage, approval, _names, _ctrl, *, membership_table, shared_office):
    """Allocate real temp mapping tables for one stage without catalog setup."""
    names_by_kind = await mapping.create_typed_mapping_tables(
        conn, membership_table=membership_table, lookup_companions=shared_office is None
    )
    names_by_kind = {**names_by_kind, **office_lookup_names(shared_office or names_by_kind["offices"])}
    return (
        mapping.TypedGraphMapping(stage, names_by_kind, {}),
        approval,
        "a" * 64,
        ("a" * 64,),
        approval.approved_keys,
    ), approval.approved_keys


async def _collect_binding_rows(conn, prepared_mappings) -> list[list[tuple]]:
    """Read sorted binding tuples from each graph's temporary bindings relation."""
    collected_batches = []
    for selected in prepared_mappings:
        rows = await conn.fetch(
            "SELECT provider_system, provider_id, location_id, location_key, entity_type, entity_id "
            f"FROM {selected[0].relation('bindings')} ORDER BY provider_id, location_id"
        )
        collected_batches.append([tuple(entry) for entry in rows])
    return collected_batches


async def _run_fresh_reference(conn, dsn: str, inputs, address_source) -> list[list[tuple]]:
    """Run fresh office extraction and address lookup across all inputs for parity comparison."""
    async with conn.transaction():
        await conn.execute("CREATE TEMP TABLE shared_mem_fresh (x int)")
        with network_worker_pool_factory(_make_pool_factory(dsn)):
            fresh_prepared = await mapping._prepare_mapping_batch_inputs(
                conn, inputs, None, membership_table="shared_mem_fresh"
            )
        fresh_offices = [sel[0].table_names["offices"] for sel in fresh_prepared]
        async with typed_office_lookup(conn, fresh_offices, address_source, owned_workspace=True) as matches:
            for sel in fresh_prepared:
                await mapping._match_offices(conn, sel[0], address_source, matches, drop_bindings_pk=True)
        return await _collect_binding_rows(conn, fresh_prepared)


async def _verify_reused_mode(
    conn, dsn: str, inputs, address_source, predecessor, expected_bindings, *, use_pool: bool
):
    """Verify pooled or sequential predecessor reuse matches fresh bindings and leaves reused offices empty."""
    async with conn.transaction():
        mem_table = f"shared_mem_{int(use_pool)}"
        await conn.execute(f"CREATE TEMP TABLE {mem_table} (x int)")
        reused_by_index: dict[int, tuple[int, int]] = {}
        pool_ctx = network_worker_pool_factory(_make_pool_factory(dsn)) if use_pool else _noop_pool_context()
        with pool_ctx:
            prepared = await mapping._prepare_mapping_batch_inputs(
                conn,
                inputs,
                None,
                membership_table=mem_table,
                predecessor_reuse=predecessor,
                reused_counts_by_index=reused_by_index,
            )
        assert reused_by_index == {0: (1, 1), 1: (0, 1)}
        assert await conn.fetchval(f"SELECT count(*) FROM {prepared[0][0].relation('offices')}") == 0
        assert await conn.fetchval(f"SELECT count(*) FROM {prepared[1][0].relation('offices')}") == 0
        assert await conn.fetchval(f"SELECT count(*) FROM {prepared[2][0].relation('offices')}") == 1
        anchor = prepared[0][0].table_names["offices"]
        delta_name = prepared[2][0].table_names["offices"]
        async with typed_office_lookup(conn, [anchor, delta_name], address_source, owned_workspace=True) as matches:
            await mapping._match_offices(conn, prepared[2][0], address_source, matches, drop_bindings_pk=True)
        assert await _collect_binding_rows(conn, prepared) == expected_bindings


async def _seed_parity_graphs(conn, addr_schema: str, prev_schema: str, graph_schemas: tuple[str, str, str]):
    """Seed address table, predecessor bindings, and three graphs (reused, zero-match reused, delta)."""
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    loc0, loc1, loc2, loc_miss = UUID(int=9001), UUID(int=9002), UUID(int=9003), UUID(int=9004)
    await _seed_address_and_predecessor(
        conn,
        addr_schema,
        prev_schema,
        [("lk-0", "1000000001", ak_a, raw_a), ("lk-1", "1000000002", ak_b, raw_b), ("lk-2", "1000000003", ak_a, raw_a)],
        [("1000000001", loc0, "lk-0"), ("1000000002", loc1, "lk-1")],
    )
    g0, g1, g2 = graph_schemas
    await _seed_hyperedge_graph(conn, g0, [("1000000001", loc0, ak_a, id_a), ("1000000099", loc_miss, ak_b, id_b)])
    await _seed_hyperedge_graph(conn, g1, [("1000000098", loc_miss, ak_a, id_a)])
    await _seed_hyperedge_graph(conn, g2, [("1000000003", loc2, ak_a, id_a)])
    approval = SimpleNamespace(approved_keys=["net-a"])
    return [
        (_frozen_read(g0, 2), approval, None),
        (_frozen_read(g1, 1), approval, None),
        (_frozen_read(g2, 1), approval, None),
    ]


async def test_predecessor_reuse_pooled_and_sequential_match_fresh(monkeypatch):
    """Pooled and sequential predecessor reuse produce exact parity with fresh extraction and address lookup."""
    if mapping._native_mapping_class("TypedOfficeInputCollector") is None:
        pytest.skip("TypedOfficeInputCollector native extension is unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    schemas = [f"pred_reuse_{tag}_{suffix}" for tag in ("addr", "prev", "g0", "g1", "g2")]
    addr_schema, prev_schema, g0, g1, g2 = schemas
    conn = await asyncpg.connect(dsn)
    try:
        inputs = await _seed_parity_graphs(conn, addr_schema, prev_schema, (g0, g1, g2))
        monkeypatch.setattr(mapping, "_prepare_mapping_workspace", _prepare_stub_workspace)
        address_source = PinnedAddressSource(addr_schema, "entity_address_unified", "1")
        predecessor = predecessor_offices.PredecessorOfficeReuse(
            bindings_table=f'"{prev_schema}".provider_location_binding',
            bindings_relation=f'ONLY "{prev_schema}".provider_location_binding',
            expected_counts_by_index={0: (1, 1), 1: (0, 1)},
        )
        expected_bindings = await _run_fresh_reference(conn, dsn, inputs, address_source)
        for use_pool in (True, False):
            await _verify_reused_mode(
                conn, dsn, inputs, address_source, predecessor, expected_bindings, use_pool=use_pool
            )
    finally:
        for schema_name in schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _assert_mismatch_falls_back(conn, dsn: str, inputs, predecessor, expected_office_rows: int) -> None:
    """Assert count mismatch rolls back bindings, restores bindings PK, and extracts offices freshly."""
    for use_pool in (True, False):
        async with conn.transaction():
            mem_table = f"mm_mem_{int(use_pool)}_{uuid4().hex[:6]}"
            await conn.execute(f"CREATE TEMP TABLE {mem_table} (x int)")
            reused_by_index: dict[int, tuple[int, int]] = {}
            pool_ctx = network_worker_pool_factory(_make_pool_factory(dsn)) if use_pool else _noop_pool_context()
            with pool_ctx:
                prepared = await mapping._prepare_mapping_batch_inputs(
                    conn,
                    inputs,
                    None,
                    membership_table=mem_table,
                    predecessor_reuse=predecessor,
                    reused_counts_by_index=reused_by_index,
                )
            assert reused_by_index == {}
            assert await conn.fetchval(f"SELECT count(*) FROM {prepared[0][0].relation('bindings')}") == 0
            assert (
                await conn.fetchval(f"SELECT count(*) FROM {prepared[0][0].relation('offices')}")
                == expected_office_rows
            )
            has_pk = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
                prepared[0][0].relation("bindings"),
            )
            assert has_pk is True


async def test_predecessor_reuse_count_mismatch_and_two_sided_total_guard(monkeypatch):
    """Both matched-count and total-office divergences roll back via savepoint and fall back to fresh extraction."""
    if mapping._native_mapping_class("TypedOfficeInputCollector") is None:
        pytest.skip("TypedOfficeInputCollector native extension is unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    prev_schema, g0 = f"pred_reuse_mm_prev_{suffix}", f"pred_reuse_mm_g0_{suffix}"
    (_raw_a, ak_a, id_a), (_raw_b, ak_b, id_b) = _canonical_address_fixture()
    loc0, loc1 = UUID(int=9101), UUID(int=9102)
    conn = await asyncpg.connect(dsn)
    try:
        await _create_empty_predecessor_bindings(conn, prev_schema)
        await conn.execute(
            f'INSERT INTO "{prev_schema}".provider_location_binding '
            "VALUES ('npi', '1000000001', $1, 'lk-0', 'npi', '1000000001')",
            loc0,
        )
        await _seed_hyperedge_graph(conn, g0, [("1000000001", loc0, ak_a, id_a), ("1000000002", loc1, ak_b, id_b)])
        monkeypatch.setattr(mapping, "_prepare_mapping_workspace", _prepare_stub_workspace)
        inputs = [(_frozen_read(g0, 2), SimpleNamespace(approved_keys=["net-a"]), None)]
        # Case 1: matched count too low (expected 2 matched, actual 1 matched).
        # Case 2: matched count matches (1 == 1), but total candidate offices grew (actual 2 != expected 1 + 0).
        for bad_expected in ((2, 0), (1, 0)):
            predecessor = predecessor_offices.PredecessorOfficeReuse(
                bindings_table=f'"{prev_schema}".provider_location_binding',
                bindings_relation=f'ONLY "{prev_schema}".provider_location_binding',
                expected_counts_by_index={0: bad_expected},
            )
            await _assert_mismatch_falls_back(conn, dsn, inputs, predecessor, 2)
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{prev_schema}" CASCADE; DROP SCHEMA IF EXISTS "{g0}" CASCADE;')
        await conn.close()


def _binding_doc(coords, source_key: str, source_generation: str | None) -> dict:
    """Build a realistic catalog binding document_json matching production 6-coordinate predicates."""
    binding_by_field = {
        "source_system": coords.source_system,
        "source_id": coords.source_id,
        "dataset_schema": coords.dataset_schema,
        "dataset_id": coords.dataset_id,
        "producer_id": coords.producer_id,
        "edition_id": coords.edition_id,
        "source_key": source_key,
    }
    if source_generation is not None:
        binding_by_field["source_scope"] = {"source_generation": source_generation}
    return binding_by_field


async def _seed_catalog_snapshot_pair(
    conn, control_schema: str, prev_schema: str, curr_schema: str, recipe_a, recipe_b
):
    """Create minimal control + two published catalog schemas where recipe_a matches identically and recipe_b differs."""
    await conn.execute(f'CREATE SCHEMA "{control_schema}"')
    await conn.execute(
        f'CREATE TABLE "{control_schema}".registry_fhir_catalog_snapshot '
        f"({_TABLE_DEFINITIONS['registry_fhir_catalog_snapshot']})"
    )
    prev_meta, curr_meta = "1" * 64, "2" * 64
    desc_a, desc_b = recipe_a.source_pin.catalog_descriptor, recipe_b.source_pin.catalog_descriptor
    gen_a, gen_b = fhir_catalog_source_generation(desc_a), fhir_catalog_source_generation(desc_b)
    coords_a, coords_b = recipe_a.binding_coordinates, recipe_b.binding_coordinates
    for meta, schema_name in ((prev_meta, prev_schema), (curr_meta, curr_schema)):
        await conn.execute(f'CREATE SCHEMA "{schema_name}"')
        for tbl in ("registry_fhir_catalog_source", "registry_fhir_catalog_network", "registry_fhir_catalog_binding"):
            await conn.execute(f'CREATE TABLE "{schema_name}".{tbl} ({_TABLE_DEFINITIONS[tbl]})')
        await conn.execute(
            f'INSERT INTO "{control_schema}".registry_fhir_catalog_snapshot '
            "(metadata_generation, schema_name, custody_json, metadata_approved_revision, "
            "membership_mapping_sha256, mapping_sha256, standing_grant_sha256, source_vector_json, "
            "projector_version, as_of, accounting_json, published_at) "
            "VALUES ($1, $2, '{}'::jsonb, 1, $3, $3, $3, '[]'::jsonb, 'v1', '2026-06-15', '{}'::jsonb, now())",
            meta,
            schema_name,
            "0" * 64,
        )
        for gen, desc, coords in ((gen_a, desc_a, coords_a), (gen_b, desc_b, coords_b)):
            await conn.execute(
                f'INSERT INTO "{schema_name}".registry_fhir_catalog_source '
                "VALUES ($1, $2, $3::jsonb, 'published_normalized', 1, 1, now())",
                gen,
                coords.source_id,
                json.dumps(desc),
            )
        await conn.execute(
            f'INSERT INTO "{schema_name}".registry_fhir_catalog_network '
            "VALUES ($1, 10, 'Net A', '[]'::jsonb, false, 1, NULL, 'net a'), "
            "($1, 20, 'Net B', '[]'::jsonb, $2, 1, NULL, 'net b')",
            meta,
            meta == curr_meta,
        )
        await conn.execute(
            f'INSERT INTO "{schema_name}".registry_fhir_catalog_binding VALUES '
            "($1, 10, $2, $3, $4::jsonb), ($1, 20, $5, $6, $7::jsonb)",
            meta,
            UUID(int=5001),
            coords_a.source_id,
            json.dumps(_binding_doc(coords_a, "kA", gen_a)),
            UUID(int=5002),
            coords_b.source_id,
            json.dumps(_binding_doc(coords_b, "kB", gen_b)),
        )
    return prev_meta, curr_meta


def _patch_manifest_inventory(monkeypatch, manifest, recipes_with_meta, *, validation_by_key=None):
    """Patch predecessor manifest/inventory loaders for catalog-equivalence unit testing."""
    entries = tuple(
        SimpleNamespace(
            recipe_json=canonical_registry_source_recipes((recipe,))[1:-1],
            contribution_json=json.dumps(contrib),
            office_derivation_json=json.dumps(deriv),
        )
        for recipe, contrib, deriv in recipes_with_meta
    )
    report_by_key = (
        {"compact_custom_offices": {"custom_pair_count": 0}} if validation_by_key is None else dict(validation_by_key)
    )
    candidate_by_field = {"candidate_id": manifest.candidate_id, "validation_json": json.dumps(report_by_key)}
    monkeypatch.setattr(predecessor_offices, "resolve_network_serving_manifest", AsyncMock(return_value=manifest))
    monkeypatch.setattr(
        predecessor_offices,
        "_published_artifact_candidates",
        AsyncMock(return_value={manifest.candidate_id: candidate_by_field}),
    )
    monkeypatch.setattr(predecessor_offices, "_artifact_copy_target", lambda candidate: candidate)
    monkeypatch.setattr(predecessor_offices, "load_source_inventory", AsyncMock(return_value=(None, entries)))


async def _create_empty_predecessor_bindings(conn, schema_name: str) -> None:
    """Create a schema containing an empty provider_location_binding table."""
    await conn.execute(
        f'CREATE SCHEMA "{schema_name}"; '
        f'CREATE TABLE "{schema_name}".provider_location_binding ('
        "provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL, "
        "location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL, "
        "PRIMARY KEY (provider_system, provider_id, location_id))"
    )


def _catalog_recipe(capture_id: int, *, endpoint_id: str, dataset_id: str, resource_table: str):
    """Build one typed FHIR recipe with distinct endpoint/dataset binding coordinates."""
    from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
    from process.network_fhir_source_witness_contract import digest
    from process.network_fhir_typed_capture import PREFIX, TABLES
    from process.network_fhir_typed_contract import capture_address_ruleset, graph_document
    from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
    from process.registry_fhir_catalog_extraction import RESOURCE_TYPES
    from process.registry_fhir_catalog_observed_source import build_fhir_catalog_observation_descriptor
    from process.registry_source_recipe_store import RegistrySourceMembershipRecipe
    from tests.test_network_fhir_source_witness_contract import origin_fields
    from tests.test_registry_fhir_catalog_sources import published_row, read_profile

    base_tables = catalog_descriptor()["tables"]
    tables_by_kind = {**base_tables, "resource": {**base_tables["resource"], "name": resource_table}}
    families_by_type = {kind: {"rows": 1 if kind == "PractitionerRole" else 0} for kind in RESOURCE_TYPES}
    catalog = build_fhir_catalog_observation_descriptor(
        read_profile(),
        published_row(endpoint_id=endpoint_id, dataset_id=dataset_id, resource_count=1),
        tables_by_kind,
        ("https://directory.example.test/fhir/", ["alias-a", "alias-b"]),
        families_by_type,
    )
    counts = tuple(sorted((kind, family["rows"]) for kind, family in families_by_type.items()))
    origin = origin_fields() | {
        "schema_name": catalog["coordinates"]["dataset_schema"],
        "source_id": catalog["coordinates"]["source_id"],
        "endpoint_id": endpoint_id,
        "dataset_id": dataset_id,
        "source_aliases": tuple(catalog["source_aliases"]),
        "source_uri": catalog["source_uri"],
        "header_relation": catalog["tables"]["header"],
        "resource_relation": catalog["tables"]["resource"],
        "semantic_projection_as_of": "2026-10-01",
        "resource_counts": counts,
        "resource_hashes": tuple((kind, "e" * 64) for kind, _ in counts),
        "descriptor_counts": counts,
    }
    graph = graph_document(
        origin,
        "2026-10-01",
        {"source_rows": 1, "projected_rows": 1, "pair_rows": 1, "reference_rows": 1, "provider_only_roles": 0},
        address_ruleset=capture_address_ruleset(origin["source_id"]),
    )
    anchor = TypedGraphAnchor(str(UUID(int=capture_id)), "2026-10-01T00:00:00.000000+00:00")
    schema = PREFIX + UUID(anchor.capture_id).hex
    capture_by_field = {
        "component": "registry_fhir_typed_capture",
        "descriptor_version": 6,
        "capture_id": anchor.capture_id,
        "observed_at": anchor.observed_at,
        "schema_name": schema,
        "tables": {kind: {"schema": schema, "name": name} for kind, name in TABLES.items()},
        "content": {kind: {"rows": 1, "sha256": "b" * 64} for kind in TABLES},
        "graph": graph,
        "catalog_descriptor": catalog,
    }
    capture_by_field["capture_sha256"] = digest(capture_by_field)
    pin = PinnedTypedFHIRMembershipSource(capture_by_field, anchor, catalog)
    return RegistrySourceMembershipRecipe(pin, RegistryNetworkSourceCoordinates(**catalog["coordinates"]))


def _two_catalog_recipes():
    """Construct two distinct typed FHIR recipes with distinct catalog descriptors and dataset IDs."""
    return (
        _catalog_recipe(5, endpoint_id="endpoint-a", dataset_id="dataset-a", resource_table="resources_a"),
        _catalog_recipe(6, endpoint_id="endpoint-b", dataset_id="dataset-b", resource_table="resources_b"),
    )


def _build_catalog_test_context(
    monkeypatch, prev_cand: str, prev_meta: str, curr_meta: str, recipe_a, recipe_b, *, validation_by_key=None
):
    """Construct manifest, inputs, and read context for catalog-equivalence reuse testing."""
    contrib_a, deriv_a = _metadata(recipe_a)
    contrib_b, deriv_b = _metadata(recipe_b)
    address_source = PinnedAddressSource(**deriv_a["address_source"])
    approved = SimpleNamespace(
        approved_revision=deriv_a["approved_revision"],
        generation_id=deriv_a["approved_generation_sha256"],
    )
    manifest = PinnedNetworkServingManifest(
        generation_id=12,
        candidate_id=str(UUID(int=44)),
        schema_name=prev_cand,
        schema_revision=1,
        approved_custom_revision=1,
        address_relation=address_source,
        manifest_sha256="e" * 64,
        source_generations={RECIPE_DIGEST_KEY: "d" * 64, "fhir_catalog": prev_meta},
    )
    _patch_manifest_inventory(
        monkeypatch,
        manifest,
        ((recipe_a, contrib_a, deriv_a), (recipe_b, contrib_b, deriv_b)),
        validation_by_key=validation_by_key,
    )
    catalog_scope = PublishedFHIRCatalogBindingScope(metadata_generation=curr_meta)
    inputs = [
        (
            SimpleNamespace(),
            SimpleNamespace(
                catalog_descriptor=rec.source_pin.catalog_descriptor,
                catalog_bindings=catalog_scope,
                catalog_generation=fhir_catalog_source_generation(rec.source_pin.catalog_descriptor),
            ),
            None,
        )
        for rec in (recipe_a, recipe_b)
    ]
    read_context = SimpleNamespace(
        source_manifest=manifest,
        verified_office_inputs=(address_source, ()),
        source_witness_runtime=SimpleNamespace(catalog_bindings=catalog_scope),
    )
    return read_context, approved, inputs, deriv_a


async def test_resolve_predecessor_office_reuse_filters_changed_catalog_and_unscoped_bindings(monkeypatch):
    """Catalog equivalence filters archived networks, unscoped binding additions, and address mismatches."""
    dsn, suffix = _test_dsn(), uuid4().hex[:16]
    control_schema, prev_cand = f"pred_reuse_ctrl_{suffix}", f"pred_reuse_prev_cand_{suffix}"
    prev_cat, curr_cat = f"fhir_catalog_{uuid4().hex}", f"fhir_catalog_{uuid4().hex}"
    recipe_a, recipe_b = _two_catalog_recipes()
    conn = await asyncpg.connect(dsn)
    try:
        prev_meta, curr_meta = await _seed_catalog_snapshot_pair(
            conn, control_schema, prev_cat, curr_cat, recipe_a, recipe_b
        )
        await _create_empty_predecessor_bindings(conn, prev_cand)
        read_context, approved, inputs, deriv_a = _build_catalog_test_context(
            monkeypatch, prev_cand, prev_meta, curr_meta, recipe_a, recipe_b
        )
        reused = await predecessor_offices.resolve_predecessor_office_reuse(
            conn, (recipe_a, recipe_b), inputs, approved, read_context, control_schema
        )
        assert reused is not None
        assert reused.expected_counts_by_index == {
            0: (int(deriv_a["matched_offices"]), int(deriv_a["missing_offices"]))
        }
        # Adding an unscoped binding on recipe_a's 6 coordinates in curr_cat disqualifies recipe_a too.
        await conn.execute(
            f'INSERT INTO "{curr_cat}".registry_fhir_catalog_binding VALUES ($1, 10, $2, $3, $4::jsonb)',
            curr_meta,
            UUID(int=5099),
            recipe_a.binding_coordinates.source_id,
            json.dumps(_binding_doc(recipe_a.binding_coordinates, "kA-unscoped", None)),
        )
        assert (
            await predecessor_offices.resolve_predecessor_office_reuse(
                conn, (recipe_a, recipe_b), inputs, approved, read_context, control_schema
            )
            is None
        )
    finally:
        for schema_name in (control_schema, prev_cat, curr_cat, prev_cand):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def test_resolve_predecessor_disqualifies_mutated_bindings_and_protects_outer_tx(monkeypatch):
    """Post-Stage-4 prunes/custom overwrites disqualify reuse, and resolver SQL errors never abort outer tx."""
    dsn, suffix = _test_dsn(), uuid4().hex[:12]
    control_schema, prev_cand = f"pred_reuse_mut_ctrl_{suffix}", f"pred_reuse_mut_prev_{suffix}"
    prev_cat, curr_cat = f"fhir_catalog_{uuid4().hex}", f"fhir_catalog_{uuid4().hex}"
    recipe_a, recipe_b = _two_catalog_recipes()
    conn = await asyncpg.connect(dsn)
    try:
        prev_meta, curr_meta = await _seed_catalog_snapshot_pair(
            conn, control_schema, prev_cat, curr_cat, recipe_a, recipe_b
        )
        await _create_empty_predecessor_bindings(conn, prev_cand)
        # Disappeared-only preservation (0 broken, 0 removed) + 0 custom pairs stays eligible.
        clean_report_by_key = {
            "compact_custom_offices": {"custom_pair_count": 0},
            "registry_network_preservation": {"broken_network_count": 0, "removed_office_rows": 0},
        }
        read_context, approved, inputs, _deriv_a = _build_catalog_test_context(
            monkeypatch, prev_cand, prev_meta, curr_meta, recipe_a, recipe_b, validation_by_key=clean_report_by_key
        )
        assert (
            await predecessor_offices.resolve_predecessor_office_reuse(
                conn, (recipe_a, recipe_b), inputs, approved, read_context, control_schema
            )
            is not None
        )
        for bad_report in (
            {"compact_custom_offices": {"custom_pair_count": 1}},
            {
                "compact_custom_offices": {"custom_pair_count": 0},
                "registry_network_preservation": {"broken_network_count": 1, "removed_office_rows": 0},
            },
            {
                "compact_custom_offices": {"custom_pair_count": 0},
                "registry_network_preservation": {"broken_network_count": 0, "removed_office_rows": 2},
            },
        ):
            bad_ctx, approved, inputs, _ = _build_catalog_test_context(
                monkeypatch, prev_cand, prev_meta, curr_meta, recipe_a, recipe_b, validation_by_key=bad_report
            )
            assert (
                await predecessor_offices.resolve_predecessor_office_reuse(
                    conn, (recipe_a, recipe_b), inputs, approved, bad_ctx, control_schema
                )
                is None
            )
        # Missing control schema triggers PostgresError inside savepoint without aborting the outer transaction.
        async with conn.transaction():
            assert (
                await predecessor_offices.resolve_predecessor_office_reuse(
                    conn, (recipe_a, recipe_b), inputs, approved, read_context, f"missing_ctrl_{suffix}"
                )
                is None
            )
            assert await conn.fetchval("SELECT 1") == 1
    finally:
        for schema_name in (control_schema, prev_cat, curr_cat, prev_cand):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def test_stage_verified_typed_source_recipes_disables_predecessor_reuse(monkeypatch):
    """Independent verification (stage_verified_typed_source_recipes) passes allow_predecessor_reuse=False."""
    from process import registry_typed_retained_source as retained_source

    captured_calls: list[dict] = []

    async def _fake_stage(*_args, **kwargs):
        captured_calls.append(kwargs)
        return "verified-stage"

    monkeypatch.setattr(retained_source, "retained_typed_source_proofs", AsyncMock(return_value={}))
    monkeypatch.setattr(typed_stage, "_stage_typed_source_recipes", _fake_stage)
    read_ctx = SimpleNamespace(source_manifest=None, source_witness_runtime=SimpleNamespace(semantic_validation=None))
    result = await typed_stage.stage_verified_typed_source_recipes(
        object(), (), object(), request_id=uuid4(), control_schema="ctrl", read_context=read_ctx
    )
    assert result == "verified-stage"
    assert len(captured_calls) == 1
    assert captured_calls[0]["mode"].allow_predecessor_reuse is False


def _patch_all_reused_batch_stubs(monkeypatch) -> None:
    """Stub pair/provider mappers and forbid address lookup for all-reused batch testing."""
    from process import network_fhir_typed_office_lookup as office_lookup

    @asynccontextmanager
    async def fail_lookup(*_args, **_kwargs):
        raise AssertionError("typed_office_lookup must not run when all graphs are reused")
        yield

    monkeypatch.setattr(mapping, "_prepare_mapping_workspace", _prepare_stub_workspace)
    monkeypatch.setattr(TypedGraphRead, "require_ready", lambda self, *, complete=True: None)
    monkeypatch.setattr(office_lookup, "typed_office_lookup", fail_lookup)
    monkeypatch.setattr(
        mapping,
        "_map_pair_rows",
        AsyncMock(
            return_value={
                "mapped_pair_rows": 1,
                "mapped_reference_rows": 1,
                "unapproved_pair_rows": 0,
                "unapproved_reference_rows": 0,
                "unmatched_office_pair_rows": 1,
                "unmatched_office_reference_rows": 1,
            }
        ),
    )
    monkeypatch.setattr(mapping, "_map_provider_rows", AsyncMock(return_value=0))


async def test_map_typed_graph_batch_all_reused_skips_address_lookup_completely(monkeypatch):
    """When every recipe reuses predecessor bindings, map_typed_graph_batch skips typed_office_lookup entirely."""
    if mapping._native_mapping_class("TypedOfficeInputCollector") is None:
        pytest.skip("TypedOfficeInputCollector native extension is unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    prev_schema, g0 = f"pred_reuse_all_prev_{suffix}", f"pred_reuse_all_g0_{suffix}"
    (_raw_a, ak_a, id_a), (_raw_b, ak_b, id_b) = _canonical_address_fixture()
    loc0, loc_miss = UUID(int=9201), UUID(int=9202)
    conn = await asyncpg.connect(dsn)
    try:
        await _create_empty_predecessor_bindings(conn, prev_schema)
        await conn.execute(
            f'INSERT INTO "{prev_schema}".provider_location_binding '
            "VALUES ('npi', '1000000001', $1, 'lk-0', 'npi', '1000000001')",
            loc0,
        )
        await _seed_hyperedge_graph(conn, g0, [("1000000001", loc0, ak_a, id_a), ("1000000099", loc_miss, ak_b, id_b)])
        _patch_all_reused_batch_stubs(monkeypatch)
        approval = SimpleNamespace(
            approved_keys=["net-a"],
            approved_source=SimpleNamespace(approved_revision=1, generation_id="b" * 64),
        )
        predecessor = predecessor_offices.PredecessorOfficeReuse(
            bindings_table=f'"{prev_schema}".provider_location_binding',
            bindings_relation=f'ONLY "{prev_schema}".provider_location_binding',
            expected_counts_by_index={0: (1, 1)},
        )
        async with conn.transaction():
            await conn.execute("CREATE TEMP TABLE all_reused_mem (x int)")
            with network_worker_pool_factory(_make_pool_factory(dsn)):
                mapped = await mapping.map_typed_graph_batch(
                    conn,
                    [(_frozen_read(g0, 2), approval, None)],
                    address_source=PinnedAddressSource("unused_addr", "entity_address_unified", "1"),
                    runtime_roles=(),
                    membership_table="all_reused_mem",
                    predecessor_reuse=predecessor,
                )
            assert len(mapped) == 1
            assert mapped[0].metadata["counters"]["matched_offices"] == 1
            assert mapped[0].metadata["counters"]["missing_offices"] == 1
    finally:
        await conn.execute(f'DROP SCHEMA IF EXISTS "{prev_schema}" CASCADE; DROP SCHEMA IF EXISTS "{g0}" CASCADE;')
        await conn.close()
