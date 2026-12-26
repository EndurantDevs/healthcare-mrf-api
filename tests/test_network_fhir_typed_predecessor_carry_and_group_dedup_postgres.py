# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL integration tests for Stage 4/5 predecessor carry-forward and multi-endpoint dedup."""

from __future__ import annotations

import hashlib
import json
from contextlib import asynccontextmanager
from dataclasses import asdict, replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from process import network_binding_scratch_parallel as binding_scratch
from process import network_factored_membership as factored
from process import network_fhir_typed_mapping as mapping
from process import network_fhir_typed_predecessor_carry as carry
from process import network_fhir_typed_predecessor_offices as pred_offices
from process import network_phase_transactions as phase_tx
from process import registry_typed_source_stage as typed_stage
from process.network_address_projection import PinnedAddressSource
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.network_fhir_retained_capture_contract import registry_location_id
from process.network_fhir_source_witness_contract import digest
from process.network_fhir_typed_capture import (
    PREFIX,
    V7_COMMENT,
    V7_TABLES,
    TypedGraphAnchor,
    TypedGraphRead,
    load_typed_graph_capture,
)
from process.network_fhir_typed_contract import (
    ADDRESS_FIELDS,
    CANONICALIZER_VERSION,
    POLICY,
    capture_address_ruleset,
    graph_document,
)
from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
from process.network_phase_transactions import (
    network_worker_pool_factory,
    phased_transaction,
)
from process.network_serving_read import PinnedNetworkServingManifest
from process.registry_fhir_catalog_extraction import RESOURCE_TYPES
from process.registry_fhir_catalog_observed_source import build_fhir_catalog_observation_descriptor
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
from process.registry_source_inventory_contract import SourceInventoryAccumulator, SourceInventoryEntry
from process.registry_source_recipe_store import (
    RECIPE_DIGEST_KEY,
    RegistrySourceMembershipRecipe,
    canonical_registry_source_recipes,
)
from process.registry_typed_source_metadata import validate_typed_contribution, validate_typed_derivation
from tests.test_network_binding_scratch_parallel_postgres import _is_advisory_lock_free, _pin_test_phase
from tests.test_network_fhir_source_witness_contract import origin_fields
from tests.test_network_fhir_typed_mapping_perf_postgres import _test_dsn
from tests.test_network_fhir_typed_predecessor_offices_postgres import _canonical_address_fixture
from tests.test_registry_fhir_catalog_sources import descriptor as catalog_descriptor
from tests.test_registry_fhir_catalog_sources import published_row, read_profile

pytestmark = pytest.mark.asyncio


def _pool_factory(dsn: str):
    @asynccontextmanager
    async def _open(*, max_workers: int = 2):
        pool = await asyncpg.create_pool(dsn, min_size=1, max_size=max(1, int(max_workers)))
        try:
            yield pool
        finally:
            await pool.close()

    return _open


async def _create_v7_tables(conn: asyncpg.Connection, schema_name: str) -> None:
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await conn.execute(
        f"""
        CREATE TABLE "{schema_name}".source_networks (
            network_seq integer PRIMARY KEY, network_source_key text COLLATE "C" NOT NULL
        );
        CREATE TABLE "{schema_name}".source_locations (
            location_seq integer PRIMARY KEY, location_resource_id text NOT NULL,
            location_id uuid NOT NULL, address_key uuid NOT NULL, canonical_identity text NOT NULL
        );
        CREATE TABLE "{schema_name}".source_network_sets (
            network_set_id integer PRIMARY KEY, network_seqs integer[] NOT NULL,
            network_multiplicities bigint[] NOT NULL
        );
        CREATE TABLE "{schema_name}".source_location_sets (
            location_set_id integer PRIMARY KEY, location_seqs integer[] NOT NULL,
            location_multiplicities bigint[] NOT NULL
        );
        CREATE TABLE "{schema_name}".source_roles (
            provider_id text COLLATE "C" NOT NULL, is_affiliation boolean NOT NULL,
            resource_id text COLLATE "C" NOT NULL, network_set_id integer NOT NULL,
            location_set_id integer NOT NULL,
            PRIMARY KEY (provider_id, is_affiliation, resource_id)
        );
        CREATE TABLE "{schema_name}".source_provider_only_roles (
            provider_id text COLLATE "C" NOT NULL, is_affiliation boolean NOT NULL,
            resource_id text COLLATE "C" NOT NULL, network_source_key text COLLATE "C" NOT NULL,
            PRIMARY KEY (provider_id, is_affiliation, resource_id, network_source_key)
        );
        CREATE TABLE "{schema_name}".source_period_bounds (
            resource_type text NOT NULL, resource_id text NOT NULL,
            bound_date date NOT NULL, PRIMARY KEY (resource_type, resource_id, bound_date)
        );
        CREATE TABLE "{schema_name}".source_organizations (
            resource_id text PRIMARY KEY, name text
        );
        """
    )


async def _populate_v7_office_rows(
    conn: asyncpg.Connection, schema_name: str, source_id: str, offices_spec, net_seq_by_key: dict[str, int]
) -> tuple[int, int, int]:
    loc_seq_by_res: dict[str, int] = {}
    net_set_by_tuple: dict[tuple[int, ...], int] = {}
    pair_rows = 0
    for role_idx, (provider_id, loc_res_id, addr_key, identity_key, role_net_keys) in enumerate(offices_spec, 1):
        loc_seq = loc_seq_by_res.get(loc_res_id)
        if loc_seq is None:
            loc_seq = len(loc_seq_by_res)
            loc_seq_by_res[loc_res_id] = loc_seq
            loc_uuid = registry_location_id(source_id, loc_res_id)
            await conn.execute(
                f'INSERT INTO "{schema_name}".source_locations VALUES ($1, $2, $3, $4, $5)',
                loc_seq,
                loc_res_id,
                loc_uuid,
                addr_key,
                identity_key,
            )
            await conn.execute(
                f'INSERT INTO "{schema_name}".source_location_sets VALUES ($1, ARRAY[$1::integer], ARRAY[1::bigint])',
                loc_seq,
            )
        sorted_seqs = tuple(sorted(net_seq_by_key[k] for k in role_net_keys))
        ns_id = net_set_by_tuple.get(sorted_seqs)
        if ns_id is None:
            ns_id = len(net_set_by_tuple)
            net_set_by_tuple[sorted_seqs] = ns_id
            await conn.execute(
                f'INSERT INTO "{schema_name}".source_network_sets VALUES ($1, $2::integer[], $3::bigint[])',
                ns_id,
                list(sorted_seqs),
                [1] * len(sorted_seqs),
            )
        await conn.execute(
            f'INSERT INTO "{schema_name}".source_roles VALUES ($1, false, $2, $3, $4)',
            provider_id,
            f"pr-{role_idx}",
            ns_id,
            loc_seq,
        )
        pair_rows += len(sorted_seqs)
    return pair_rows, len(loc_seq_by_res), len(net_set_by_tuple)


async def _populate_v7_rows(
    conn: asyncpg.Connection, schema_name: str, source_id: str, offices_spec, provider_only_spec
) -> tuple[int, dict[str, int]]:
    net_keys = sorted({net_key for *_rest, keys in offices_spec for net_key in keys}) or ["net-default"]
    net_seq_by_key = {key: idx for idx, key in enumerate(net_keys)}
    for key, seq in net_seq_by_key.items():
        await conn.execute(f'INSERT INTO "{schema_name}".source_networks VALUES ($1, $2)', seq, key)
    pair_rows, loc_count, net_set_count = await _populate_v7_office_rows(
        conn, schema_name, source_id, offices_spec, net_seq_by_key
    )
    for po_idx, (provider_id, res_id, net_key) in enumerate(provider_only_spec, 1):
        await conn.execute(
            f'INSERT INTO "{schema_name}".source_provider_only_roles VALUES ($1, false, $2, $3)',
            provider_id,
            f"{res_id}-{po_idx}",
            net_key,
        )
    if pair_rows == 0:
        await conn.execute(f'TRUNCATE "{schema_name}".source_networks')
    return pair_rows, {
        "networks": len(net_seq_by_key) if pair_rows else 0,
        "locations": loc_count if pair_rows else 0,
        "network_sets": net_set_count if pair_rows else 0,
        "location_sets": loc_count if pair_rows else 0,
        "roles": len(offices_spec),
        "provider_only_roles": len(provider_only_spec),
        "period_bounds": 0,
        "organizations": 0,
    }


def _build_v7_capture_doc(
    schema_name: str,
    anchor: TypedGraphAnchor,
    coords: tuple[str, str, str],
    role_total: int,
    pair_rows: int,
    row_counts_by_kind: dict[str, int],
) -> tuple[dict, dict]:
    source_id, endpoint_id, dataset_id = coords
    base_tables = catalog_descriptor()["tables"]
    resource_table_by_field = {**base_tables["resource"], "name": f"res_{dataset_id.replace('-', '_')}"}
    families_by_type = {kind: {"rows": role_total if kind == "PractitionerRole" else 0} for kind in RESOURCE_TYPES}
    catalog = build_fhir_catalog_observation_descriptor(
        read_profile(),
        published_row(source_id=source_id, endpoint_id=endpoint_id, dataset_id=dataset_id, resource_count=role_total),
        {**base_tables, "resource": resource_table_by_field},
        ("https://directory.example.test/fhir/", [source_id]),
        families_by_type,
    )
    counts = tuple(sorted((kind, family["rows"]) for kind, family in families_by_type.items()))
    origin = origin_fields() | {
        "schema_name": catalog["coordinates"]["dataset_schema"],
        "source_id": source_id,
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
    graph_counts_by_name = {
        "source_rows": role_total,
        "projected_rows": role_total,
        "pair_rows": pair_rows,
        "reference_rows": pair_rows,
        "provider_only_roles": 0,
    }
    graph = graph_document(
        origin, "2026-10-01", graph_counts_by_name, address_ruleset=capture_address_ruleset(source_id)
    )
    capture_by_field = {
        "component": "registry_fhir_typed_capture",
        "descriptor_version": 7,
        "capture_id": anchor.capture_id,
        "observed_at": anchor.observed_at,
        "schema_name": schema_name,
        "tables": {kind: {"schema": schema_name, "name": tbl} for kind, tbl in V7_TABLES.items()},
        "content": {kind: {"rows": row_counts_by_kind[kind], "sha256": "b" * 64} for kind in V7_TABLES},
        "graph": graph,
        "catalog_descriptor": catalog,
    }
    capture_by_field["capture_sha256"] = digest(capture_by_field)
    return capture_by_field, catalog


async def _seed_v7_frozen_capture(
    conn: asyncpg.Connection,
    *,
    capture_uuid: UUID,
    source_id: str,
    endpoint_id: str,
    dataset_id: str,
    offices_spec: list[tuple[str, str, UUID, str, list[str]]],
    provider_only_spec: list[tuple[str, str, str]] = (),
) -> tuple[RegistrySourceMembershipRecipe, TypedGraphRead]:
    """Create one real committed v7 frozen capture schema with namespace metadata comment."""
    schema_name = PREFIX + capture_uuid.hex
    anchor = TypedGraphAnchor(str(capture_uuid), "2026-10-01T00:00:00.000000+00:00")
    await _create_v7_tables(conn, schema_name)
    pair_rows, row_counts_by_kind = await _populate_v7_rows(
        conn, schema_name, source_id, offices_spec, provider_only_spec
    )
    role_total = max(1, len(offices_spec) + len(provider_only_spec))
    capture_by_field, catalog = _build_v7_capture_doc(
        schema_name, anchor, (source_id, endpoint_id, dataset_id), role_total, pair_rows, row_counts_by_kind
    )
    comment_text = V7_COMMENT + json.dumps(capture_by_field, sort_keys=True, separators=(",", ":"))
    escaped_comment = comment_text.replace("'", "''")
    await conn.execute(f"COMMENT ON SCHEMA \"{schema_name}\" IS '{escaped_comment}'")
    pin = PinnedTypedFHIRMembershipSource(capture_by_field, anchor, catalog)
    recipe = RegistrySourceMembershipRecipe(pin, RegistryNetworkSourceCoordinates(**catalog["coordinates"]))
    async with conn.transaction():
        graph_read = await load_typed_graph_capture(conn, capture_by_field, expected_anchor=anchor, frozen=True)
    return recipe, graph_read


async def _seed_address_table(conn: asyncpg.Connection, addr_schema: str, addr_entries) -> PinnedAddressSource:
    addr_cols = ", ".join(f"{field} text" for field in ADDRESS_FIELDS)
    await conn.execute(f'CREATE SCHEMA "{addr_schema}"')
    await conn.execute(
        f'CREATE TABLE "{addr_schema}".entity_address_unified ('
        "location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL, "
        "npi bigint NOT NULL, address_key uuid NOT NULL, type text NOT NULL, "
        f"address_precision text NOT NULL, inferred_npi bigint, {addr_cols})"
    )
    placeholders = ", ".join(f"${idx}" for idx in range(4, 4 + len(ADDRESS_FIELDS)))
    for loc_key, provider_id, addr_key, raw_tuple in addr_entries:
        await conn.execute(
            f'INSERT INTO "{addr_schema}".entity_address_unified VALUES '
            f"($1, 'npi', $2::text, $2::text::bigint, $3, 'practice', 'street', NULL, {placeholders})",
            loc_key,
            provider_id,
            addr_key,
            *raw_tuple,
        )
    return PinnedAddressSource(addr_schema, "entity_address_unified", "1")


def _binding_sql_for_pairs(pairs: list[tuple[str, int]]) -> str:
    values = ", ".join(f"($8::text, '{net_key}', {net_id}::integer)" for net_key, net_id in pairs)
    return (
        "approved_network_bindings AS ("
        "SELECT v.net_id AS network_id, jsonb_build_object("
        "'source_key', v.source_key, "
        "'source_scope_json', jsonb_build_object('organization_id', v.source_key, 'source_generation', v.gen)"
        f") AS record_json FROM (VALUES {values}) AS v(gen, source_key, net_id) "
        "WHERE $1::integer > 0 AND $2::text IS NOT NULL AND $3::text IS NOT NULL "
        "AND $4::text IS NOT NULL AND $5::text IS NOT NULL AND $6::text IS NOT NULL AND $7::text IS NOT NULL)"
    )


def _build_predecessor_metadata(
    prev_schema: str, stage, recipes: tuple[RegistrySourceMembershipRecipe, ...]
) -> tuple[PinnedNetworkServingManifest, dict, object, tuple[SourceInventoryEntry, ...]]:
    acc = SourceInventoryAccumulator()
    entries: list[SourceInventoryEntry] = []
    for ordinal, (recipe, contrib, deriv) in enumerate(
        zip(recipes, stage.contribution_receipts, stage.office_derivations, strict=True), 1
    ):
        entry = SourceInventoryEntry(
            ordinal=ordinal,
            recipe_json=canonical_registry_source_recipes((recipe,))[1:-1],
            contribution_json=json.dumps(contrib, sort_keys=True, separators=(",", ":")),
            office_derivation_json=json.dumps(deriv, sort_keys=True, separators=(",", ":")),
        )
        acc.accept(entry)
        entries.append(entry)
    root = acc.finish()
    retention_by_field = {
        "component": "registry_source_retention",
        "revision": factored.FACTORED_RETENTION_REVISION,
        "table_name": factored.FACTORED_MEMBERSHIP_TABLE,
        "source_generation_sha256": stage.generation_sha256,
        "source_rows": stage.membership_rows,
        "suppressed_source_rows": 0,
        "add_rows": 0,
        "remove_rows": 0,
        "effective_rows": stage.membership_rows,
    }
    manifest = PinnedNetworkServingManifest(
        generation_id=10,
        candidate_id=str(uuid4()),
        schema_name=prev_schema,
        schema_revision=1,
        approved_custom_revision=1,
        address_relation=stage.office_matches.address_source,
        manifest_sha256="e" * 64,
        source_generations={RECIPE_DIGEST_KEY: root.recipes_sha256, "custom_membership": "1" * 64},
    )
    candidate_by_field = {
        "candidate_id": manifest.candidate_id,
        "approved_custom_revision": 1,
        "source_generations": dict(manifest.source_generations),
        "validation_json": json.dumps(
            {
                "valid": True,
                "orphan_bindings": 0,
                "compact_custom_offices": {"custom_pair_count": 0},
                "compact_address_carriers": {"selected_binding_rows": 0, "materialized_address_rows": 0},
                "registry_network_preservation": {
                    "broken_network_count": 0,
                    "removed_office_rows": 0,
                    "carried_office_rows": 0,
                    "carried_binding_rows": 0,
                },
                "registry_source_retention": retention_by_field,
            }
        ),
    }
    return manifest, candidate_by_field, SimpleNamespace(root=root), tuple(entries)


async def _seed_predecessor_schema(
    conn: asyncpg.Connection,
    prev_schema: str,
    stage,
    recipes: tuple[RegistrySourceMembershipRecipe, ...],
) -> tuple[PinnedNetworkServingManifest, dict, object, tuple[SourceInventoryEntry, ...]]:
    """Persist a staged factored build into a published-shaped predecessor schema and inventory."""
    await conn.execute(f'CREATE SCHEMA "{prev_schema}"')
    await factored.create_factored_membership_tables(conn, f'"{prev_schema}"')
    await conn.execute(
        f'CREATE TABLE "{prev_schema}".provider_location_binding ('
        "provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL, "
        "location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL)"
    )
    await conn.execute(f'CREATE TABLE "{prev_schema}".network_source_inventory (ordinal integer PRIMARY KEY)')
    stage_sets = factored.factored_stage_sets_relation(stage)
    stage_mem = factored.factored_stage_membership_relation(stage)
    stage_bind = typed_stage.typed_office_bindings_relation(stage.office_matches)
    await conn.execute(
        f'INSERT INTO "{prev_schema}".network_set_dict SELECT network_set_id, network_ids FROM {stage_sets}'
    )
    await conn.execute(
        f'INSERT INTO "{prev_schema}".network_office_membership '
        "SELECT provider_system, provider_id, location_id, network_set_id, sum(membership_rows)::bigint "
        f"FROM {stage_mem} GROUP BY provider_system, provider_id, location_id, network_set_id"
    )
    await conn.execute(
        f'INSERT INTO "{prev_schema}".provider_location_binding '
        f"SELECT provider_system, provider_id, location_id, location_key, entity_type, entity_id FROM {stage_bind}"
    )
    await conn.execute(f'ALTER TABLE "{prev_schema}".network_set_dict ADD PRIMARY KEY (network_set_id)')
    await conn.execute(
        f'ALTER TABLE "{prev_schema}".network_office_membership '
        "ADD PRIMARY KEY (provider_system, provider_id, location_id, network_set_id)"
    )
    await conn.execute(
        f'ALTER TABLE "{prev_schema}".provider_location_binding '
        "ADD PRIMARY KEY (provider_system, provider_id, location_id)"
    )
    return _build_predecessor_metadata(prev_schema, stage, recipes)


def _patch_predecessor_loaders(
    monkeypatch, manifest, candidate_by_field, inventory_ref, entries, *, net_pairs_by_source
) -> None:
    for mod in (pred_offices, carry):
        monkeypatch.setattr(mod, "resolve_network_serving_manifest", AsyncMock(return_value=manifest))
        monkeypatch.setattr(
            mod, "_published_artifact_candidates", AsyncMock(return_value={manifest.candidate_id: candidate_by_field})
        )
        monkeypatch.setattr(mod, "_artifact_copy_target", lambda cand: cand)
        monkeypatch.setattr(mod, "load_source_inventory", AsyncMock(return_value=(inventory_ref, entries)))
    monkeypatch.setattr(
        carry,
        "verify_registry_source_retention",
        lambda cand: json.loads(cand["validation_json"])["registry_source_retention"],
    )
    monkeypatch.setattr(carry, "verify_fhir_serving_preservation", lambda _cand: None)

    async def _fake_typed_graph_bindings(_conn, approval, *, control_schema, typed=False):
        del control_schema, typed
        return _binding_sql_for_pairs(net_pairs_by_source[approval.binding_coordinates.source_id])

    monkeypatch.setattr(mapping, "typed_graph_bindings", _fake_typed_graph_bindings)
    monkeypatch.setattr(carry, "typed_graph_bindings", _fake_typed_graph_bindings)


async def _snapshot_stage_outputs(conn: asyncpg.Connection, stage) -> dict:
    """Extract logical membership multisets, bindings, and provider-only rows for exact parity comparison."""
    mem_rel = factored.factored_stage_membership_relation(stage)
    sets_rel = factored.factored_stage_sets_relation(stage)
    bind_rel = typed_stage.typed_office_bindings_relation(stage.office_matches)
    mem_rows = await conn.fetch(
        f"SELECT m.provider_system, m.provider_id, m.location_id, s.network_ids, sum(m.membership_rows)::bigint "
        f"FROM {mem_rel} m JOIN {sets_rel} s USING (network_set_id) "
        "GROUP BY m.provider_system, m.provider_id, m.location_id, s.network_ids "
        "ORDER BY 1, 2, 3, 4"
    )
    bind_rows = await conn.fetch(
        f"SELECT provider_system, provider_id, location_id, location_key, entity_type, entity_id "
        f"FROM {bind_rel} ORDER BY 1, 2, 3"
    )
    po_arms = [
        f"SELECT network_id, provider_system, provider_id, evidence_id FROM {rel}"
        for rel in dict.fromkeys(mapped.relation("provider_only") for mapped in stage.office_matches.mappings)
    ]
    po_rows = (
        await conn.fetch(f"SELECT DISTINCT * FROM ({' UNION ALL '.join(po_arms)}) po ORDER BY 1, 2, 3, 4")
        if po_arms
        else []
    )
    set_ids = [
        entry["network_set_id"]
        for entry in await conn.fetch(f"SELECT network_set_id FROM {sets_rel} ORDER BY network_set_id")
    ]
    return {
        "memberships": [tuple(entry) for entry in mem_rows],
        "bindings": [tuple(entry) for entry in bind_rows],
        "provider_only": [tuple(entry) for entry in po_rows],
        "set_ids": set_ids,
        "generation_sha256": stage.generation_sha256,
        "source_generations": stage.source_generations,
        "membership_rows": stage.membership_rows,
        "provider_only_rows": stage.provider_only_rows,
        "contribution_receipts": stage.contribution_receipts,
        "office_derivations": stage.office_derivations,
    }


async def _run_staged_build(
    conn: asyncpg.Connection, dsn: str, recipes, reads_by_cap, approved, address_source, *, manifest, phased: bool
):
    async def _fake_reader(_conn, recipe, _approved, _ctrl, _runtime, **_kw):
        return reads_by_cap[recipe.source_pin.generation_id]

    read_ctx = SimpleNamespace(
        verified_office_inputs=(address_source, ()),
        source_manifest=manifest,
        source_witness_runtime=SimpleNamespace(catalog_bindings=None),
        factored_storage=True,
    )
    mode = typed_stage._TypedStageMode(source_reader=_fake_reader, allow_predecessor_reuse=manifest is not None)
    if phased:
        from process.network_compact_layout import CompactAddressRelation

        addr_rel = CompactAddressRelation(address_source.schema_name, address_source.table_name)
        real_repin = phase_tx._repin
        phase_tx._repin = AsyncMock(return_value=addr_rel)
        try:
            with network_worker_pool_factory(_pool_factory(dsn)):
                async with phased_transaction(conn):
                    phase = phase_tx._phase(conn)
                    assert phase is not None
                    phase.descriptor = {
                        "generation_id": address_source.generation_id,
                        "namespace": {"name": address_source.schema_name},
                        "table": {"schema_name": address_source.schema_name, "table_name": address_source.table_name},
                    }
                    stage = await typed_stage._stage_typed_source_recipes(
                        conn,
                        recipes,
                        approved,
                        request_id=uuid4(),
                        control_schema="mrf",
                        read_context=read_ctx,
                        mode=mode,
                    )
                    snap = await _snapshot_stage_outputs(conn, stage)
                    can_direct = factored._can_try_direct_factored_insert(conn, stage)
                    carried_flags = [mapped.is_carried_from_predecessor for mapped in stage.office_matches.mappings]
                    merged_flags = [mapped.is_factored_source_group_merged for mapped in stage.office_matches.mappings]
                    has_binding_scratch = stage.office_matches.binding_scratch is not None
                    await typed_stage.drop_typed_source_stage(conn, stage)
                    return snap, can_direct, carried_flags, merged_flags, has_binding_scratch
        finally:
            phase_tx._repin = real_repin
    async with conn.transaction():
        stage = await typed_stage._stage_typed_source_recipes(
            conn, recipes, approved, request_id=uuid4(), control_schema="mrf", read_context=read_ctx, mode=mode
        )
        snap = await _snapshot_stage_outputs(conn, stage)
        can_direct = factored._can_try_direct_factored_insert(conn, stage)
        carried_flags = [mapped.is_carried_from_predecessor for mapped in stage.office_matches.mappings]
        merged_flags = [mapped.is_factored_source_group_merged for mapped in stage.office_matches.mappings]
        has_binding_scratch = stage.office_matches.binding_scratch is not None
        await typed_stage.drop_typed_source_stage(conn, stage)
        return snap, can_direct, carried_flags, merged_flags, has_binding_scratch


async def _seed_capture_specs(
    conn: asyncpg.Connection, created_schemas: list[str], capture_specs: list[tuple]
) -> tuple[tuple[RegistrySourceMembershipRecipe, ...], dict[str, TypedGraphRead]]:
    recipes_list = []
    reads_by_cap: dict[str, TypedGraphRead] = {}
    for spec in capture_specs:
        cap_uuid = uuid4()
        created_schemas.append(PREFIX + cap_uuid.hex)
        recipe, graph_read = await _seed_v7_frozen_capture(
            conn,
            capture_uuid=cap_uuid,
            source_id=spec[0],
            endpoint_id=spec[1],
            dataset_id=spec[2],
            offices_spec=spec[3],
            provider_only_spec=spec[4] if len(spec) > 4 else (),
        )
        recipes_list.append(recipe)
        reads_by_cap[recipe.source_pin.generation_id] = graph_read
    return tuple(recipes_list), reads_by_cap


async def _seed_captures_and_predecessor(
    conn: asyncpg.Connection,
    monkeypatch,
    *,
    prev_schema: str,
    created_schemas: list[str],
    address_source: PinnedAddressSource,
    capture_specs: list[tuple],
    pred_indices: tuple[int, ...],
    net_pairs_by_source: dict[str, list[tuple[str, int]]],
):
    recipes_tuple, reads_by_cap = await _seed_capture_specs(conn, created_schemas, capture_specs)
    approved = SimpleNamespace(approved_revision=1, generation_id="a" * 64)
    monkeypatch.setattr(
        mapping,
        "typed_graph_bindings",
        AsyncMock(
            side_effect=lambda _c, app, **_kw: _binding_sql_for_pairs(
                net_pairs_by_source[app.binding_coordinates.source_id]
            )
        ),
    )
    pred_recipes = tuple(recipes_tuple[idx] for idx in pred_indices)
    async with conn.transaction():
        read_ctx = SimpleNamespace(
            verified_office_inputs=(address_source, ()),
            source_manifest=None,
            source_witness_runtime=SimpleNamespace(catalog_bindings=None),
            factored_storage=True,
        )
        mode = typed_stage._TypedStageMode(
            source_reader=AsyncMock(side_effect=lambda _c, rec, *_a, **_k: reads_by_cap[rec.source_pin.generation_id]),
            allow_predecessor_reuse=False,
        )
        pred_stage = await typed_stage._stage_typed_source_recipes(
            conn, pred_recipes, approved, request_id=uuid4(), control_schema="mrf", read_context=read_ctx, mode=mode
        )
        ordered_pred = typed_stage._source_stage_recipes(pred_recipes, True)[0]
        manifest, candidate_by_field, inv_ref, inv_entries = await _seed_predecessor_schema(
            conn, prev_schema, pred_stage, ordered_pred
        )
        await typed_stage.drop_typed_source_stage(conn, pred_stage)
    _patch_predecessor_loaders(
        monkeypatch, manifest, candidate_by_field, inv_ref, inv_entries, net_pairs_by_source=net_pairs_by_source
    )
    return recipes_tuple, reads_by_cap, approved, manifest


async def _create_temp_binding_tables(conn: asyncpg.Connection, prefix: str, batches: list[list[tuple]]) -> list[str]:
    rels: list[str] = []
    for idx, batch_rows in enumerate(batches):
        tbl = f"{prefix}_{idx}_{uuid4().hex[:8]}"
        await conn.execute(
            f'CREATE TEMP TABLE "{tbl}"(provider_system text NOT NULL,provider_id text NOT NULL,'
            "location_id uuid NOT NULL,location_key text NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL)"
        )
        await conn.executemany(f'INSERT INTO pg_temp."{tbl}" VALUES ($1,$2,$3,$4,$5,$6)', batch_rows)
        rels.append(f'pg_temp."{tbl}"')
    return rels


def _assert_stage_parity(actual: dict, expected: dict, *, context_label: str) -> None:
    for key in (
        "memberships",
        "bindings",
        "provider_only",
        "generation_sha256",
        "source_generations",
        "membership_rows",
        "provider_only_rows",
        "contribution_receipts",
        "office_derivations",
    ):
        assert actual[key] == expected[key], f"Mismatch on {key} ({context_label})"


async def _verify_incremental_and_zero_delta(
    conn, dsn, recipes_tuple, reads_by_cap, approved, address_source, manifest
) -> None:
    inc_recipes = (recipes_tuple[0], recipes_tuple[1], recipes_tuple[2], recipes_tuple[5])
    fresh_snap, fresh_direct, _, fresh_merged, _ = await _run_staged_build(
        conn, dsn, inc_recipes, reads_by_cap, approved, address_source, manifest=None, phased=True
    )
    assert fresh_direct is True and sum(fresh_merged) == 2
    for is_phased in (True, False):
        inc_snap, inc_direct, carried_flags, _, has_scratch = await _run_staged_build(
            conn, dsn, inc_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=is_phased
        )
        assert inc_direct is True and sum(carried_flags) == 3 and has_scratch is is_phased
        _assert_stage_parity(inc_snap, fresh_snap, context_label=f"phased={is_phased}")
        assert len(inc_snap["set_ids"]) == 3
    zero_recipes = recipes_tuple[:3]
    fresh_zero, _, _, _, _ = await _run_staged_build(
        conn, dsn, zero_recipes, reads_by_cap, approved, address_source, manifest=None, phased=True
    )
    inc_zero, zero_direct, zero_carried, _, zero_scratch = await _run_staged_build(
        conn, dsn, zero_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=True
    )
    assert zero_direct is True and zero_carried == [True, True, True] and zero_scratch is True
    _assert_stage_parity(inc_zero, fresh_zero, context_label="zero_delta")


def _incremental_parity_specs(ak_a: UUID, id_a: str, ak_b: UUID, id_b: str) -> list[tuple]:
    return [
        (
            "src-single",
            "ep-1",
            "ds-s1",
            [("1000000001", "loc-1", ak_a, id_a, ["net-1"])],
            [("1000000001", "po-s1", "net-1")],
        ),
        ("src-multi", "ep-m1", "ds-m1", [("1000000002", "loc-shared", ak_b, id_b, ["net-2"])], []),
        (
            "src-multi",
            "ep-m2",
            "ds-m2",
            [
                ("1000000002", "loc-shared", ak_b, id_b, ["net-2"]),
                ("1000000003", "loc-m2", ak_a, id_a, ["net-2"]),
            ],
            [],
        ),
        ("src-changed", "ep-c1", "ds-c1", [("1000000004", "loc-c1", ak_b, id_b, ["net-3"])], []),
        ("src-removed", "ep-r1", "ds-r1", [("1000000001", "loc-r1", ak_a, id_a, ["net-4"])], []),
        ("src-changed", "ep-c1", "ds-c2", [("1000000004", "loc-c2", ak_b, id_b, ["net-3"])], []),
    ]


async def test_predecessor_carry_forward_incremental_and_zero_delta_exact_parity(monkeypatch):
    """Carry-forward matches fresh builds identically across single/multi-endpoint, provider-only, and 0-delta runs."""
    if mapping._native_mapping_class("TypedHyperedgeMapper") is None:
        pytest.skip("Native extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    created_schemas = [f"carry_addr_{suffix}", f"carry_prev_{suffix}"]
    conn = await asyncpg.connect(dsn)
    try:
        address_source = await _seed_address_table(
            conn,
            created_schemas[0],
            [
                ("lk-1", "1000000001", ak_a, raw_a),
                ("lk-2", "1000000002", ak_b, raw_b),
                ("lk-3", "1000000003", ak_a, raw_a),
                ("lk-4", "1000000004", ak_b, raw_b),
            ],
        )
        recipes_tuple, reads_by_cap, approved, manifest = await _seed_captures_and_predecessor(
            conn,
            monkeypatch,
            prev_schema=created_schemas[1],
            created_schemas=created_schemas,
            address_source=address_source,
            capture_specs=_incremental_parity_specs(ak_a, id_a, ak_b, id_b),
            pred_indices=(0, 1, 2, 3, 4),
            net_pairs_by_source={
                "src-single": [("net-1", 101)],
                "src-multi": [("net-2", 202)],
                "src-changed": [("net-3", 303)],
                "src-removed": [("net-4", 404)],
            },
        )
        await _verify_incremental_and_zero_delta(
            conn, dsn, recipes_tuple, reads_by_cap, approved, address_source, manifest
        )
    finally:
        for schema_name in created_schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


def _partial_multi_endpoint_specs(ak_a: UUID, id_a: str, ak_b: UUID, id_b: str) -> list[tuple]:
    return [
        ("src-keep-a", "ep-a", "ds-ka", [("1000000001", "loc-ka", ak_a, id_a, ["net-1"])]),
        ("src-keep-b", "ep-b", "ds-kb", [("1000000003", "loc-kb", ak_a, id_a, ["net-1"])]),
        ("src-multi", "ep-m1", "ds-m1", [("1000000002", "loc-shared", ak_b, id_b, ["net-2"])]),
        ("src-multi", "ep-m2", "ds-m2", [("1000000002", "loc-shared", ak_b, id_b, ["net-2"])]),
        (
            "src-multi",
            "ep-m2",
            "ds-m2-v2",
            [
                ("1000000002", "loc-shared", ak_b, id_b, ["net-2"]),
                ("1000000001", "loc-m2-new", ak_a, id_a, ["net-2"]),
            ],
        ),
    ]


async def test_multi_endpoint_partial_change_excludes_whole_source_id_from_carry(monkeypatch):
    """Changing one endpoint of a multi-endpoint source_id keeps the whole source_id in delta with exact parity."""
    if mapping._native_mapping_class("TypedHyperedgeMapper") is None:
        pytest.skip("Native extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    created_schemas = [f"carry_part_addr_{suffix}", f"carry_part_prev_{suffix}"]
    conn = await asyncpg.connect(dsn)
    try:
        address_source = await _seed_address_table(
            conn,
            created_schemas[0],
            [
                ("lk-1", "1000000001", ak_a, raw_a),
                ("lk-2", "1000000002", ak_b, raw_b),
                ("lk-3", "1000000003", ak_a, raw_a),
            ],
        )
        recipes_tuple, reads_by_cap, approved, manifest = await _seed_captures_and_predecessor(
            conn,
            monkeypatch,
            prev_schema=created_schemas[1],
            created_schemas=created_schemas,
            address_source=address_source,
            capture_specs=_partial_multi_endpoint_specs(ak_a, id_a, ak_b, id_b),
            pred_indices=(0, 1, 2, 3),
            net_pairs_by_source={
                "src-keep-a": [("net-1", 101)],
                "src-keep-b": [("net-1", 101)],
                "src-multi": [("net-2", 202)],
            },
        )
        curr_recipes = (recipes_tuple[0], recipes_tuple[1], recipes_tuple[2], recipes_tuple[4])
        fresh_snap = (
            await _run_staged_build(
                conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=None, phased=True
            )
        )[0]
        inc_result = await _run_staged_build(
            conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=True
        )
        assert inc_result[1] is True and sum(inc_result[2]) == 2 and sum(inc_result[3]) == 2
        _assert_stage_parity(inc_result[0], fresh_snap, context_label="partial_multi_endpoint")
    finally:
        for schema_name in created_schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def test_grouped_binding_scratch_avoids_23505_fallback_and_rejects_collisions(monkeypatch):
    """Multi-endpoint source_id grouping deduplicates on pass 1 without 23505 fallback and rejects collisions."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    shared_loc, uniq_loc = uuid4(), uuid4()
    rebuild_spy = AsyncMock(side_effect=binding_scratch._rebuild_scratch_bindings_grouped)
    monkeypatch.setattr(binding_scratch, "_rebuild_scratch_bindings_grouped", rebuild_spy)
    try:
        with network_worker_pool_factory(_pool_factory(dsn)):
            async with phased_transaction(conn):
                _pin_test_phase(conn)
                rels = await _create_temp_binding_tables(
                    conn,
                    "grp_bind",
                    [
                        [("npi", "1000000001", shared_loc, "lk-same", "npi", "1000000001")],
                        [("npi", "1000000001", shared_loc, "lk-same", "npi", "1000000001")],
                        [("npi", "1000000002", uniq_loc, "lk-uniq", "npi", "1000000002")],
                    ],
                )
                scratch = await binding_scratch.build_scratch_typed_bindings(
                    conn, rels, relation_groups=((rels[0], rels[1]), (rels[2],))
                )
                assert scratch is not None and rebuild_spy.await_count == 0
                stored = await conn.fetch(
                    f"SELECT provider_id, location_key FROM {scratch.relation_sql()} ORDER BY provider_id"
                )
                assert [tuple(entry) for entry in stored] == [("1000000001", "lk-same"), ("1000000002", "lk-uniq")]
                scratch_schema, scratch_lock = scratch.schema_name, scratch.lock_key
                await binding_scratch.drop_binding_scratch_in_tx(conn, SimpleNamespace(binding_scratch=scratch))
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", scratch_schema) is True
        assert await _is_advisory_lock_free(dsn, scratch_lock) is True
        with network_worker_pool_factory(_pool_factory(dsn)), pytest.raises(ValueError, match="office_collision"):
            async with phased_transaction(conn):
                _pin_test_phase(conn)
                c_rels = await _create_temp_binding_tables(
                    conn,
                    "grp_coll",
                    [
                        [("npi", "2000000001", shared_loc, "lk-left", "npi", "2000000001")],
                        [("npi", "2000000001", shared_loc, "lk-right", "npi", "2000000001")],
                    ],
                )
                await binding_scratch.build_scratch_typed_bindings(
                    conn, c_rels, relation_groups=((c_rels[0], c_rels[1]),)
                )
        assert rebuild_spy.await_count == 0
    finally:
        await conn.close()


def _assert_direct_factored_insert_guards(conn: asyncpg.Connection) -> None:
    m_c1 = SimpleNamespace(
        source_stage=SimpleNamespace(document={"origin": {"source_id": "src-c"}}),
        is_carried_from_predecessor=True,
        is_factored_source_group_merged=False,
    )
    m_c2 = SimpleNamespace(
        source_stage=SimpleNamespace(document={"origin": {"source_id": "src-c"}}),
        is_carried_from_predecessor=True,
        is_factored_source_group_merged=False,
    )
    m_d1 = SimpleNamespace(
        source_stage=SimpleNamespace(document={"origin": {"source_id": "src-d"}}),
        is_carried_from_predecessor=False,
        is_factored_source_group_merged=True,
    )
    m_d2 = SimpleNamespace(
        source_stage=SimpleNamespace(document={"origin": {"source_id": "src-d"}}),
        is_carried_from_predecessor=False,
        is_factored_source_group_merged=True,
    )
    ok_stage = SimpleNamespace(
        preservation=None,
        network_preservation=None,
        factored_scratch=SimpleNamespace(has_mutated_rows=False),
        office_matches=SimpleNamespace(
            legacy_stages=(), mappings=(m_c1, m_c2, m_d1, m_d2), carried_source_ids=frozenset({"src-c"})
        ),
    )
    assert factored._can_try_direct_factored_insert(conn, ok_stage) is True
    assert (
        factored._can_try_direct_factored_insert(
            conn,
            SimpleNamespace(
                preservation=None,
                network_preservation=None,
                factored_scratch=SimpleNamespace(has_mutated_rows=True),
                office_matches=ok_stage.office_matches,
            ),
        )
        is False
    )
    assert (
        factored._can_try_direct_factored_insert(
            conn,
            SimpleNamespace(
                preservation=None,
                network_preservation=None,
                factored_scratch=SimpleNamespace(has_mutated_rows=False),
                office_matches=SimpleNamespace(
                    legacy_stages=(), mappings=(m_d1,), carried_source_ids=frozenset({"src-d"})
                ),
            ),
        )
        is False
    )


def _mutated_predecessor_reports(report_by_field: dict) -> tuple[dict, ...]:
    pres = report_by_field["registry_network_preservation"]
    return (
        {**report_by_field, "valid": False},
        {**report_by_field, "orphan_bindings": 1},
        {**report_by_field, "registry_network_preservation": {**pres, "carried_office_rows": 1}},
        {**report_by_field, "registry_network_preservation": {**pres, "carried_binding_rows": 1}},
        {**report_by_field, "compact_address_carriers": {"selected_binding_rows": 1, "materialized_address_rows": 0}},
        {**report_by_field, "compact_custom_offices": {"custom_pair_count": 1}},
    )


async def test_carry_eligibility_rejects_modified_predecessors_and_bijection_fallback_unlocks(monkeypatch):
    """Eligibility rejects carried preservation/carriers; direct factored guards reject mutated or overlapping sets."""
    manifest = PinnedNetworkServingManifest(
        generation_id=10,
        candidate_id=str(uuid4()),
        schema_name="pred_guard_test",
        schema_revision=1,
        approved_custom_revision=1,
        address_relation=PinnedAddressSource("public", "entity_address_unified", "1"),
        manifest_sha256="e" * 64,
        source_generations={RECIPE_DIGEST_KEY: "a" * 64, "custom_membership": "1" * 64},
    )
    retention_by_field = {
        "component": "registry_source_retention",
        "revision": 3,
        "table_name": "network_office_membership",
        "source_generation_sha256": "b" * 64,
        "source_rows": 10,
        "suppressed_source_rows": 0,
        "add_rows": 0,
        "remove_rows": 0,
        "effective_rows": 10,
    }
    monkeypatch.setattr(carry, "verify_registry_source_retention", lambda _cand: retention_by_field)
    monkeypatch.setattr(carry, "verify_fhir_serving_preservation", lambda _cand: None)
    report_by_field = {
        "valid": True,
        "orphan_bindings": 0,
        "compact_custom_offices": {"custom_pair_count": 0},
        "compact_address_carriers": {"selected_binding_rows": 0, "materialized_address_rows": 0},
        "registry_network_preservation": {
            "broken_network_count": 0,
            "removed_office_rows": 0,
            "carried_office_rows": 0,
            "carried_binding_rows": 0,
        },
    }
    assert carry._eligible_predecessor_effective_rows(manifest, {"validation_json": json.dumps(report_by_field)}) == 10
    for mutated in _mutated_predecessor_reports(report_by_field):
        assert carry._eligible_predecessor_effective_rows(manifest, {"validation_json": json.dumps(mutated)}) is None
    conn = await asyncpg.connect(_test_dsn())
    try:
        _assert_direct_factored_insert_guards(conn)
    finally:
        await conn.close()


async def _assert_fallback_unlocked(conn: asyncpg.Connection, dsn: str, scratch) -> None:
    assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", scratch.schema_name) is True
    assert await _is_advisory_lock_free(dsn, scratch.lock_key) is True


async def _verify_density_and_bijection_fallbacks(
    conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest, acquired_scratches
) -> None:
    prev_schema = manifest.schema_name
    fresh_snap = (
        await _run_staged_build(
            conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=None, phased=True
        )
    )[0]
    kept_set_id = int(
        await conn.fetchval(
            f"SELECT network_set_id FROM \"{prev_schema}\".network_office_membership WHERE provider_id = '1000000001'"
        )
    )
    await conn.execute(
        f'UPDATE "{prev_schema}".network_set_dict SET network_set_id = 5000000 WHERE network_set_id = $1',
        kept_set_id,
    )
    await conn.execute(
        f'UPDATE "{prev_schema}".network_office_membership SET network_set_id = 5000000 WHERE network_set_id = $1',
        kept_set_id,
    )
    cap_snap, cap_direct, cap_carried, _, _ = await _run_staged_build(
        conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=True
    )
    assert cap_direct is True and cap_carried == [False, False] and len(acquired_scratches) == 1
    _assert_stage_parity(cap_snap, fresh_snap, context_label="density_cap_fallback")
    await _assert_fallback_unlocked(conn, dsn, acquired_scratches[0])

    await conn.execute(
        f'UPDATE "{prev_schema}".network_set_dict SET network_set_id = $1 WHERE network_set_id = 5000000',
        kept_set_id,
    )
    await conn.execute(
        f'UPDATE "{prev_schema}".network_office_membership SET network_set_id = $1 WHERE network_set_id = 5000000',
        kept_set_id,
    )
    await conn.execute(f"DELETE FROM \"{prev_schema}\".provider_location_binding WHERE provider_id = '1000000001'")
    bij_snap, bij_direct, bij_carried, _, _ = await _run_staged_build(
        conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=True
    )
    assert bij_direct is True and bij_carried == [False, False] and len(acquired_scratches) == 2
    _assert_stage_parity(bij_snap, fresh_snap, context_label="bijection_fallback")
    await _assert_fallback_unlocked(conn, dsn, acquired_scratches[1])


async def test_carry_bijection_and_density_cap_failures_roll_back_and_unlock(monkeypatch):
    """Bijection mismatch and sparse network_set_id cap breach roll back, unlock scratch, and match fresh."""
    if mapping._native_mapping_class("TypedHyperedgeMapper") is None:
        pytest.skip("Native extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    created_schemas = [f"carry_fb_addr_{suffix}", f"carry_fb_prev_{suffix}"]
    acquired_scratches: list[binding_scratch.PrebuiltBindingScratch] = []
    real_acquire = carry.acquire_empty_binding_scratch

    async def _track_acquire(connection):
        scratch = await real_acquire(connection)
        if scratch is not None:
            acquired_scratches.append(scratch)
        return scratch

    monkeypatch.setattr(carry, "acquire_empty_binding_scratch", _track_acquire)
    conn = await asyncpg.connect(dsn)
    try:
        address_source = await _seed_address_table(
            conn, created_schemas[0], [("lk-1", "1000000001", ak_a, raw_a), ("lk-2", "1000000002", ak_b, raw_b)]
        )
        specs = [
            ("src-keep", "ep-1", "ds-k1", [("1000000001", "loc-k1", ak_a, id_a, ["net-1"])]),
            ("src-delta", "ep-2", "ds-d1", [("1000000002", "loc-d1", ak_b, id_b, ["net-2"])]),
            ("src-delta", "ep-2", "ds-d2", [("1000000002", "loc-d2", ak_b, id_b, ["net-2"])]),
        ]
        recipes_tuple, reads_by_cap, approved, manifest = await _seed_captures_and_predecessor(
            conn,
            monkeypatch,
            prev_schema=created_schemas[1],
            created_schemas=created_schemas,
            address_source=address_source,
            capture_specs=specs,
            pred_indices=(0, 1),
            net_pairs_by_source={"src-keep": [("net-1", 101)], "src-delta": [("net-2", 202)]},
        )
        await _verify_density_and_bijection_fallbacks(
            conn,
            dsn,
            (recipes_tuple[0], recipes_tuple[2]),
            reads_by_cap,
            approved,
            address_source,
            manifest,
            acquired_scratches,
        )
    finally:
        for schema_name in created_schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()


async def _verify_prepop_scratch_collision_and_bindings(
    conn: asyncpg.Connection, dsn: str, shared_loc: UUID, kept_loc: UUID
) -> None:
    collision_schema: str | None = None
    collision_lock: str | None = None
    with network_worker_pool_factory(_pool_factory(dsn)), pytest.raises(ValueError, match="office_collision"):
        async with phased_transaction(conn):
            _pin_test_phase(conn)
            prepop = await binding_scratch.acquire_empty_binding_scratch(conn)
            assert prepop is not None
            collision_schema, collision_lock = prepop.schema_name, prepop.lock_key
            prepop_rel = await binding_scratch.create_binding_scratch_table(conn, prepop)
            await conn.executemany(
                f"INSERT INTO {prepop_rel} VALUES ($1,$2,$3,$4,$5,$6)",
                [
                    ("npi", "1000000001", kept_loc, "lk-kept", "npi", "1000000001"),
                    ("npi", "1000000002", shared_loc, "lk-left", "npi", "1000000002"),
                ],
            )
            delta_rels = await _create_temp_binding_tables(
                conn, "prepop_coll", [[("npi", "1000000002", shared_loc, "lk-right", "npi", "1000000002")]]
            )
            await binding_scratch.build_scratch_typed_bindings(conn, delta_rels, prepopulated_scratch=prepop)
    assert collision_schema is not None and collision_lock is not None
    assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", collision_schema) is True
    assert await _is_advisory_lock_free(dsn, collision_lock) is True
    async with conn.transaction():
        rels = await _create_temp_binding_tables(
            conn,
            "ns_grp",
            [
                [("npi", "3000000001", shared_loc, "lk-same", "npi", "3000000001")],
                [("npi", "3000000001", shared_loc, "lk-same", "npi", "3000000001")],
            ],
        )
        out_name = await typed_stage._bindings(conn, rels)
        out_rows = await conn.fetch(f'SELECT provider_id, location_key FROM pg_temp."{out_name}"')
        assert [tuple(entry) for entry in out_rows] == [("3000000001", "lk-same")]
    with pytest.raises(ValueError, match="office_collision"):
        async with conn.transaction():
            c_rels = await _create_temp_binding_tables(
                conn,
                "ns_coll",
                [
                    [("npi", "3000000001", shared_loc, "lk-left", "npi", "3000000001")],
                    [("npi", "3000000001", shared_loc, "lk-right", "npi", "3000000001")],
                ],
            )
            await typed_stage._bindings(conn, c_rels)


async def test_prepopulated_binding_scratch_23505_fallback_preserves_carried_and_rejects_collision():
    """Pre-populated scratch 23505 fallback preserves carried rows on benign duplicate and rejects collisions."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    shared_loc, kept_loc = uuid4(), uuid4()
    try:
        with network_worker_pool_factory(_pool_factory(dsn)):
            async with phased_transaction(conn):
                _pin_test_phase(conn)
                prepop = await binding_scratch.acquire_empty_binding_scratch(conn)
                assert prepop is not None
                prepop_rel = await binding_scratch.create_binding_scratch_table(conn, prepop)
                await conn.executemany(
                    f"INSERT INTO {prepop_rel} VALUES ($1,$2,$3,$4,$5,$6)",
                    [
                        ("npi", "1000000001", kept_loc, "lk-kept", "npi", "1000000001"),
                        ("npi", "1000000002", shared_loc, "lk-same", "npi", "1000000002"),
                    ],
                )
                delta_rels = await _create_temp_binding_tables(
                    conn, "prepop_dup", [[("npi", "1000000002", shared_loc, "lk-same", "npi", "1000000002")]]
                )
                built = await binding_scratch.build_scratch_typed_bindings(
                    conn, delta_rels, prepopulated_scratch=prepop
                )
                assert built is prepop
                stored = await conn.fetch(
                    f"SELECT provider_id, location_key FROM {built.relation_sql()} ORDER BY provider_id"
                )
                assert [tuple(entry) for entry in stored] == [("1000000001", "lk-kept"), ("1000000002", "lk-same")]
                built_schema, built_lock = built.schema_name, built.lock_key
                await binding_scratch.drop_binding_scratch_in_tx(conn, SimpleNamespace(binding_scratch=built))
        assert await conn.fetchval("SELECT to_regnamespace($1) IS NULL", built_schema) is True
        assert await _is_advisory_lock_free(dsn, built_lock) is True
        await _verify_prepop_scratch_collision_and_bindings(conn, dsn, shared_loc, kept_loc)
    finally:
        await conn.close()


async def test_dropped_excluded_capture_fallback_and_sequential_zero_row_group_merge(monkeypatch):
    """Dropped excluded capture falls back inside savepoint without poisoning; sequential multi-endpoint merge works."""
    if mapping._native_mapping_class("TypedHyperedgeMapper") is None:
        pytest.skip("Native extension unavailable")
    dsn, suffix = _test_dsn(), uuid4().hex[:8]
    (raw_a, ak_a, id_a), (raw_b, ak_b, id_b) = _canonical_address_fixture()
    created_schemas = [f"carry_drop_addr_{suffix}", f"carry_drop_prev_{suffix}"]
    conn = await asyncpg.connect(dsn)
    try:
        address_source = await _seed_address_table(
            conn, created_schemas[0], [("lk-1", "1000000001", ak_a, raw_a), ("lk-2", "1000000002", ak_b, raw_b)]
        )
        specs = [
            ("src-keep", "ep-1", "ds-k1", [("1000000001", "loc-k1", ak_a, id_a, ["net-1"])]),
            ("src-multi", "ep-m1", "ds-m1", [("1000000002", "loc-m1", ak_b, id_b, ["net-2"])]),
            ("src-multi", "ep-m2", "ds-m2", []),
            ("src-multi", "ep-m1", "ds-m1-v2", [("1000000002", "loc-m1", ak_b, id_b, ["net-2"])]),
        ]
        recipes_tuple, reads_by_cap, approved, manifest = await _seed_captures_and_predecessor(
            conn,
            monkeypatch,
            prev_schema=created_schemas[1],
            created_schemas=created_schemas,
            address_source=address_source,
            capture_specs=specs,
            pred_indices=(0, 1, 2),
            net_pairs_by_source={"src-keep": [("net-1", 101)], "src-multi": [("net-2", 202)]},
        )
        # Drop the superseded predecessor capture schema to simulate GC before carry-forward.
        dropped_schema = recipes_tuple[1].source_pin.capture["schema_name"]
        await conn.execute(f'DROP SCHEMA "{dropped_schema}" CASCADE')
        curr_recipes = (recipes_tuple[0], recipes_tuple[3], recipes_tuple[2])
        fresh_snap = (
            await _run_staged_build(
                conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=None, phased=False
            )
        )[0]
        fallback_result = await _run_staged_build(
            conn, dsn, curr_recipes, reads_by_cap, approved, address_source, manifest=manifest, phased=False
        )
        assert fallback_result[1] is True and fallback_result[2] == [False, False, False]
        assert sum(fallback_result[3]) == 2
        _assert_stage_parity(fallback_result[0], fresh_snap, context_label="dropped_excl_and_seq_group")
    finally:
        for schema_name in created_schemas:
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        await conn.close()
