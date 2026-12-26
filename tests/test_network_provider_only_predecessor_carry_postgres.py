# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL 0/0 parity integration tests for provider-only predecessor carry and parallel native spool."""

from __future__ import annotations

import hashlib
import json
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4, uuid5

import asyncpg
import pytest

from process import network_factored_membership as factored
from process import network_provider_only_predecessor_carry as po_carry
from process import network_provider_only_projection as po_proj
from process import network_serving_read as serving_read
from process import registry_imported_catalog_bindings as cat_bindings
from process import registry_native_provider_source as providers
from process import registry_network_preservation as preservation
from process import registry_source_recipe_store as recipe_store
from process.network_address_projection import PinnedAddressSource
from process.network_approved_membership_source import ApprovedMembershipSource
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.network_fhir_source_witness_contract import digest
from process.network_membership_copy import MembershipCopyTarget
from process.network_phase_transactions import network_worker_pool_factory
from process.network_serving_read import PinnedNetworkServingManifest
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
from process.registry_imported_catalog_bindings import PublishedFHIRCatalogBindingScope
from process.registry_native_network_catalog import native_catalog_descriptor
from process.registry_network_preservation_policy import NetworkPreservationPolicy
from process.registry_source_contribution_store import (
    SUMMARY_KEY as CONTRIBUTION_KEY,
)
from process.registry_source_contribution_store import (
    registry_source_contribution_receipt,
    registry_source_contribution_sha256,
)
from process.registry_source_inventory_preparation import prepare_source_inventory
from process.registry_source_inventory_reference import INVENTORY_DIGEST_KEY, encode_source_inventory_reference
from process.registry_source_inventory_store import write_source_inventory
from process.registry_source_recipe_composition import (
    SourceRecipeReadContext,
    SourceWitnessRuntime,
    stage_registry_source_recipes,
    stage_verified_registry_source_recipes,
)
from process.registry_source_recipe_store import (
    RECIPE_DIGEST_KEY,
    RegistrySourceMembershipRecipe,
)
from process.registry_source_retention import (
    SUMMARY_KEY as RETENTION_KEY,
)
from process.registry_source_retention import registry_source_retention_sha256
from tests.test_network_fhir_typed_mapping_perf_postgres import _test_dsn
from tests.test_network_fhir_typed_predecessor_carry_and_group_dedup_postgres import (
    _pool_factory,
    _seed_address_table,
    _seed_v7_frozen_capture,
)
from tests.test_network_fhir_typed_predecessor_offices_postgres import _canonical_address_fixture
from tests.test_registry_fhir_catalog_sources import read_profile
from tests.test_registry_imported_source_inventory import native_aca_source, native_ptg_source

pytestmark = pytest.mark.asyncio

_VALID_NPIS = (
    1000000004,
    1234567893,
    1245319599,
    1679576722,
    1999999984,
    2999999990,
)


@dataclass
class _CarryFixture:
    """Shared PostgreSQL schemas, seeded recipes, catalog scope, and revisions for carry tests."""

    dsn: str
    conn: asyncpg.Connection
    control: str
    catalog: str
    meta_gen: str
    address_source: PinnedAddressSource
    catalog_scope: PublishedFHIRCatalogBindingScope
    approved_rev1: ApprovedMembershipSource
    approved_rev2: ApprovedMembershipSource
    scope_ids: tuple[str, str, str]
    aca1_recipe: RegistrySourceMembershipRecipe
    aca2_recipe: RegistrySourceMembershipRecipe
    ptg1_recipe: RegistrySourceMembershipRecipe
    aca1_schema: str
    aca2_schema: str
    ptg1_schema: str
    fhir_off_v1: RegistrySourceMembershipRecipe
    fhir_off_v2: RegistrySourceMembershipRecipe
    fhir_po_v1: RegistrySourceMembershipRecipe
    fhir_po_v2: RegistrySourceMembershipRecipe
    addr_key: str
    identity_key: str
    drop_schemas: list[str]


@dataclass(frozen=True)
class _CarryRunOptions:
    """Optional knobs for one staged provider-only candidate build."""

    approved: ApprovedMembershipSource
    source_manifest: PinnedNetworkServingManifest | None = None
    verify_sources: bool = False
    preservation_policy: NetworkPreservationPolicy | None = None
    pre_po_hook: Any = None


@dataclass(frozen=True)
class _BuiltCandidate:
    """Artifacts emitted by one staged candidate build."""

    copy_target: MembershipCopyTarget
    stage: Any
    reference: Any
    generations_by_key: dict[str, str]


async def _create_control_tables(conn: asyncpg.Connection, control: str) -> None:
    """Create minimal candidate, serving manifest, approved revision, and catalog snapshot tables."""
    await conn.execute(
        f"""
        CREATE SCHEMA "{control}";
        CREATE TABLE "{control}".network_membership_candidate (
            dataset_id uuid NOT NULL,
            schema_id uuid NOT NULL,
            producer_id uuid NOT NULL,
            candidate_id uuid PRIMARY KEY,
            schema_name text NOT NULL,
            state text NOT NULL,
            approved_custom_revision bigint NOT NULL,
            expected_rows bigint NOT NULL DEFAULT 0,
            source_generations jsonb NOT NULL,
            source_recipes_json jsonb NOT NULL,
            validation_json jsonb NOT NULL DEFAULT '{{}}'::jsonb
        );
        CREATE TABLE "{control}".network_serving_manifest (
            generation_id bigint PRIMARY KEY,
            candidate_id uuid NOT NULL,
            schema_revision integer NOT NULL DEFAULT 1,
            approved_custom_revision bigint NOT NULL,
            manifest_sha256 text NOT NULL,
            source_generations jsonb NOT NULL,
            eligible boolean NOT NULL DEFAULT true
        );
        CREATE TABLE "{control}".registry_approved_revision (
            approved_revision bigint PRIMARY KEY,
            generation_id text NOT NULL,
            total_rows bigint NOT NULL DEFAULT 0,
            add_rows bigint NOT NULL DEFAULT 0,
            remove_rows bigint NOT NULL DEFAULT 0,
            metadata_json jsonb NOT NULL DEFAULT '{{}}'::jsonb
        );
        CREATE TABLE "{control}".registry_approved_record (
            approved_revision bigint NOT NULL,
            record_kind text NOT NULL,
            record_key text NOT NULL,
            record_revision bigint NOT NULL DEFAULT 1,
            custom_revision bigint NOT NULL DEFAULT 1,
            record_json jsonb NOT NULL,
            PRIMARY KEY (approved_revision, record_kind, record_key, custom_revision)
        );
        CREATE TABLE "{control}".registry_fhir_catalog_snapshot (
            metadata_generation text PRIMARY KEY,
            schema_name text NOT NULL,
            metadata_approved_revision bigint NOT NULL,
            source_vector_json jsonb NOT NULL,
            published_at timestamptz,
            accounting_json jsonb NOT NULL DEFAULT '{{}}'::jsonb
        );
        """
    )


async def _create_catalog_tables(conn: asyncpg.Connection, catalog: str) -> None:
    """Create minimal imported FHIR catalog network, source, and binding tables."""
    await conn.execute(
        f"""
        CREATE SCHEMA "{catalog}";
        CREATE TABLE "{catalog}".registry_fhir_catalog_network (
            metadata_generation text NOT NULL,
            network_id integer NOT NULL,
            archived boolean NOT NULL DEFAULT false,
            PRIMARY KEY (metadata_generation, network_id)
        );
        CREATE TABLE "{catalog}".registry_fhir_catalog_source (
            source_generation text PRIMARY KEY,
            profile text NOT NULL DEFAULT 'published_normalized',
            descriptor_json jsonb NOT NULL
        );
        CREATE TABLE "{catalog}".registry_fhir_catalog_binding (
            metadata_generation text NOT NULL,
            binding_id uuid PRIMARY KEY,
            network_id integer NOT NULL,
            source_id text NOT NULL,
            document_json jsonb NOT NULL
        );
        """
    )


async def _seed_native_capture(
    conn: asyncpg.Connection,
    descriptor: dict,
    fact_records: list[tuple[str, int]],
    *,
    fillfactor: int | None = None,
) -> tuple[RegistrySourceMembershipRecipe, str]:
    """Create one frozen registry_native_provider_<uuid5> schema with exact metadata comment."""
    source_data = providers.native_provider_source_data(descriptor)
    schema_name = providers.PREFIX + uuid5(providers._NAMESPACE, digest(source_data)).hex
    with_clause = f" WITH (fillfactor = {fillfactor})" if fillfactor is not None else ""
    await conn.execute(f'CREATE SCHEMA "{schema_name}"')
    await conn.execute(
        f'CREATE TABLE "{schema_name}".provider_fact'
        f'(source_key text COLLATE "C" NOT NULL, npi bigint NOT NULL){with_clause}'
    )
    ordered_records = sorted(set(fact_records))
    if ordered_records:
        await conn.copy_records_to_table(
            "provider_fact", schema_name=schema_name, columns=("source_key", "npi"), records=ordered_records
        )
    await conn.execute(f'ALTER TABLE "{schema_name}".provider_fact ADD PRIMARY KEY(source_key, npi)')
    row_count, content_sha = await providers.provider_content(
        conn, f'SELECT source_key, npi FROM "{schema_name}".provider_fact ORDER BY source_key COLLATE "C", npi'
    )
    capture_map = {
        "contract": providers.CONTRACT,
        "schema_name": schema_name,
        "source_data": source_data,
        "rows": row_count,
        "content_sha256": content_sha,
    }
    capture_map["capture_sha256"] = digest(capture_map)
    encoded = providers.CONTRACT + ":" + json.dumps(capture_map, sort_keys=True, separators=(",", ":"))
    escaped = encoded.replace("'", "''")
    await conn.execute(f"COMMENT ON SCHEMA \"{schema_name}\" IS '{escaped}'")
    coords = RegistryNetworkSourceCoordinates(**descriptor["coordinates"])
    pin = providers.PinnedNativeProviderMembershipSource(capture_map, coords, digest(descriptor))
    return RegistrySourceMembershipRecipe(pin, coords), schema_name


def _make_aca_descriptor(tag: str, issuer_id: int, checksum: int) -> tuple[dict, str]:
    """Build one synthetic ACA native catalog descriptor and return its canonical source_key."""
    raw = native_aca_source()
    raw["source_id"] = f"aca-{tag}"
    raw["edition_id"] = f"ed-{tag}"
    raw["definitions"][0]["issuer_id"] = str(issuer_id)
    raw["definitions"][0]["checksum_network"] = checksum
    raw["definitions"][0]["network_name"] = f"ACA {tag}"
    descriptor = native_catalog_descriptor(raw)
    source_key = next(iter(providers.native_network_definitions(descriptor)))
    return descriptor, source_key


def _make_ptg_descriptor(tag: str, npi_count: int) -> tuple[dict, str]:
    """Build one synthetic PTG native catalog descriptor and return its canonical source_key."""
    raw = native_ptg_source()
    raw["source_id"] = f"ptg-{tag}"
    raw["edition_id"] = f"ed-{tag}"
    raw["definitions"][0]["source_key"] = raw["source_id"]
    raw["graph"]["snapshot_key"] = f"snap-{tag}"
    raw["graph"]["provider_graph"]["npi_count"] = npi_count
    descriptor = native_catalog_descriptor(raw)
    source_key = next(iter(providers.native_network_definitions(descriptor)))
    return descriptor, source_key


async def _register_catalog_source(
    conn: asyncpg.Connection,
    catalog: str,
    meta_gen: str,
    source_spec: tuple[str, dict, list[tuple[int, str, dict]]],
) -> None:
    """Register one catalog source descriptor and its network bindings."""
    source_generation, descriptor, bindings = source_spec
    await conn.execute(
        f'INSERT INTO "{catalog}".registry_fhir_catalog_source(source_generation, profile, descriptor_json) '
        "VALUES ($1, 'published_normalized', $2::jsonb) ON CONFLICT (source_generation) DO NOTHING",
        source_generation,
        json.dumps(descriptor),
    )
    coords = descriptor["coordinates"]
    for network_id, source_key, extra_scope in bindings:
        await conn.execute(
            f'INSERT INTO "{catalog}".registry_fhir_catalog_network(metadata_generation, network_id, archived) '
            "VALUES ($1, $2, false) ON CONFLICT DO NOTHING",
            meta_gen,
            network_id,
        )
        binding_map = {
            **coords,
            "source_key": source_key,
            "source_scope": {"source_generation": source_generation, **extra_scope},
            "revision": 1,
            "status": "current",
        }
        await conn.execute(
            f'INSERT INTO "{catalog}".registry_fhir_catalog_binding'
            "(metadata_generation, binding_id, network_id, source_id, document_json) VALUES ($1, $2, $3, $4, $5::jsonb)",
            meta_gen,
            uuid4(),
            network_id,
            coords["source_id"],
            json.dumps(binding_map),
        )


async def _seed_approved_revision(
    conn: asyncpg.Connection,
    control: str,
    revision: int,
    networks: list[int],
    overrides: list[tuple[str, dict]],
) -> ApprovedMembershipSource:
    """Seed one approved revision with active network rows and manual binding overrides."""
    generation_id = hashlib.sha256(f"rev:{revision}".encode()).hexdigest()
    await conn.execute(
        f'INSERT INTO "{control}".registry_approved_revision(approved_revision, generation_id, total_rows) '
        "VALUES ($1, $2, 0)",
        revision,
        generation_id,
    )
    for net_id in networks:
        await conn.execute(
            f'INSERT INTO "{control}".registry_approved_record'
            "(approved_revision, record_kind, record_key, custom_revision, record_json) "
            "VALUES ($1, 'network', $2, 1, $3::jsonb)",
            revision,
            str(net_id),
            json.dumps({"network_id": net_id, "archived": False}),
        )
    for rec_key, rec_doc in overrides:
        await conn.execute(
            f'INSERT INTO "{control}".registry_approved_record'
            "(approved_revision, record_kind, record_key, custom_revision, record_json) "
            "VALUES ($1, 'network_binding', $2, 2, $3::jsonb)",
            revision,
            rec_key,
            json.dumps(rec_doc),
        )
    return ApprovedMembershipSource(revision, generation_id)


async def _seed_catalog_snapshot(
    conn: asyncpg.Connection,
    control: str,
    catalog: str,
    meta_gen: str,
    source_vector: list[dict],
) -> PublishedFHIRCatalogBindingScope:
    """Publish one imported FHIR catalog snapshot metadata row."""
    await conn.execute(
        f'INSERT INTO "{control}".registry_fhir_catalog_snapshot'
        "(metadata_generation, schema_name, metadata_approved_revision, source_vector_json, published_at) "
        "VALUES ($1, $2, 1, $3::jsonb, now())",
        meta_gen,
        catalog,
        json.dumps(source_vector),
    )
    return PublishedFHIRCatalogBindingScope(meta_gen)


async def _materialize_candidate_factored_tables(conn: asyncpg.Connection, cand_schema: str, stage) -> None:
    """Copy staged factored membership tables into a candidate schema for baseline and preservation tests."""
    await factored.create_factored_membership_tables(conn, f'"{cand_schema}"')
    await conn.execute(
        f'INSERT INTO "{cand_schema}".{factored.FACTORED_SET_DICT_TABLE}(network_set_id, network_ids) '
        f"SELECT network_set_id, network_ids FROM {factored.factored_stage_sets_relation(stage)}"
    )
    await conn.execute(
        f'INSERT INTO "{cand_schema}".{factored.FACTORED_MEMBERSHIP_TABLE}'
        "(provider_system, provider_id, location_id, network_set_id, membership_rows) "
        "SELECT provider_system, provider_id, location_id, network_set_id, sum(membership_rows)::bigint "
        f"FROM {factored.factored_stage_membership_relation(stage)} "
        "GROUP BY provider_system, provider_id, location_id, network_set_id"
    )
    await conn.execute(
        f'ALTER TABLE "{cand_schema}".{factored.FACTORED_SET_DICT_TABLE} ADD PRIMARY KEY(network_set_id);'
        f'ALTER TABLE "{cand_schema}".{factored.FACTORED_MEMBERSHIP_TABLE} '
        "ADD PRIMARY KEY(provider_system, provider_id, location_id, network_set_id);"
    )


async def _insert_open_candidate_and_inventory(
    fx: _CarryFixture,
    copy_target: MembershipCopyTarget,
    stage,
    recipes: tuple[RegistrySourceMembershipRecipe, ...],
    approved: ApprovedMembershipSource,
) -> tuple[Any, dict[str, str]]:
    """Record one open candidate row and persist its source inventory."""
    reference, entries = prepare_source_inventory(recipes, stage.contribution_receipts, stage.office_derivations)
    contrib_receipt = registry_source_contribution_receipt(stage, inventory_root=reference.root)
    generations_by_key = {
        "custom_membership": approved.generation_id,
        "fhir_catalog": fx.catalog_scope.metadata_generation,
        INVENTORY_DIGEST_KEY: reference.root.entries_sha256,
        RECIPE_DIGEST_KEY: reference.root.recipes_sha256,
    }
    validation_by_key: dict[str, Any] = {}
    if contrib_receipt is not None:
        generations_by_key[CONTRIBUTION_KEY] = registry_source_contribution_sha256(
            contrib_receipt, inventory_root=reference.root
        )
        validation_by_key[CONTRIBUTION_KEY] = contrib_receipt
    await fx.conn.execute(
        f'INSERT INTO "{fx.control}".network_membership_candidate'
        "(dataset_id, schema_id, producer_id, candidate_id, schema_name, state, "
        "approved_custom_revision, source_generations, source_recipes_json, validation_json) "
        "VALUES ($1, $2, $3, $4, $5, 'open', $6, $7::jsonb, $8::jsonb, $9::jsonb)",
        *(UUID(getattr(copy_target, field)) for field in ("dataset_id", "schema_id", "producer_id", "candidate_id")),
        copy_target.schema_name,
        approved.approved_revision,
        json.dumps(generations_by_key),
        encode_source_inventory_reference(reference),
        json.dumps(validation_by_key),
    )
    await write_source_inventory(fx.conn, copy_target, entries, expected_root=reference.root, control_schema=fx.control)
    return reference, generations_by_key


async def _drop_candidate_stage_tables(conn: asyncpg.Connection, stage) -> None:
    """Release staged native, preservation, and typed temporary relations for one test build."""
    from process.registry_typed_source_stage import drop_typed_source_stage

    await providers.drop_native_provider_stages(conn, stage)
    await preservation.drop_network_preservation_stage(conn, stage)
    await drop_typed_source_stage(conn, stage)


async def _run_stage_and_build_po(
    fx: _CarryFixture,
    recipes: tuple[RegistrySourceMembershipRecipe, ...],
    options: _CarryRunOptions,
) -> _BuiltCandidate:
    """Execute recipe staging, optional preservation, and provider-only projection in one transaction."""
    cand_uuid = uuid4()
    cand_schema = f"network_candidate_{cand_uuid.hex}"
    fx.drop_schemas.append(cand_schema)
    await fx.conn.execute(f'CREATE SCHEMA "{cand_schema}"')
    copy_target = MembershipCopyTarget(*fx.scope_ids, str(cand_uuid), cand_schema)
    runtime = SourceWitnessRuntime(
        source_export=lambda *_a, **_kw: None,
        source_profiles=(read_profile(),),
        capture_owner_role="postgres",
        runtime_roles=("reader_role",),
        catalog_bindings=fx.catalog_scope,
    )
    read_context = SourceRecipeReadContext(
        verified_office_inputs=(fx.address_source, ("reader_role",)),
        source_manifest=options.source_manifest,
        source_witness_runtime=runtime,
        independent_storage=True,
        factored_storage=True,
    )
    async with fx.conn.transaction(isolation="repeatable_read"):
        stage_fn = stage_verified_registry_source_recipes if options.verify_sources else stage_registry_source_recipes
        stage = await stage_fn(
            fx.conn,
            recipes,
            options.approved,
            request_id=uuid4(),
            control_schema=fx.control,
            read_context=read_context,
            contribution_revision=4,
            inventory=True,
        )
        if options.preservation_policy is not None and options.source_manifest is not None:
            stage = await preservation.apply_network_generation_preservation(
                fx.conn,
                options.source_manifest,
                stage,
                approved_revision=options.approved.approved_revision,
                catalog_bindings=fx.catalog_scope,
                control_schema=fx.control,
                policy=options.preservation_policy,
            )
        reference, generations_by_key = await _insert_open_candidate_and_inventory(
            fx, copy_target, stage, recipes, options.approved
        )
        if options.pre_po_hook is not None:
            await options.pre_po_hook(fx.conn)
        await po_proj.prepare_provider_only_projection(
            fx.conn, copy_target, recipes, stage, options.approved, control_schema=fx.control
        )
        await _materialize_candidate_factored_tables(fx.conn, cand_schema, stage)
        await _drop_candidate_stage_tables(fx.conn, stage)
    return _BuiltCandidate(copy_target, stage, reference, generations_by_key)


def _published_validation_payload(stage, po_pres_carried: int) -> tuple[dict[str, Any], str]:
    """Construct clean candidate validation and retention digest payloads for predecessor publication."""
    retention_map = {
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
    validation_map = {
        "valid": True,
        "orphan_bindings": 0,
        "compact_custom_offices": {"custom_pair_count": 0},
        "compact_address_carriers": {"selected_binding_rows": 0, "materialized_address_rows": 0},
        "registry_network_preservation": {
            "broken_network_count": 0,
            "removed_office_rows": 0,
            "carried_office_rows": 0,
            "carried_binding_rows": 0,
            "removed_provider_only_rows": 0,
            "carried_provider_only_rows": po_pres_carried,
        },
        "registry_source_retention": retention_map,
    }
    return validation_map, registry_source_retention_sha256(retention_map)


async def _publish_predecessor_generation(
    fx: _CarryFixture,
    built: _BuiltCandidate,
    approved: ApprovedMembershipSource,
    generation_id: int,
    *,
    po_pres_carried: int = 0,
) -> PinnedNetworkServingManifest:
    """Mark a built candidate as published and insert its serving manifest record."""
    validation_document, retention_sha = _published_validation_payload(built.stage, po_pres_carried)
    published_gens_by_key = {**built.generations_by_key, RETENTION_KEY: retention_sha}
    await fx.conn.execute(
        f"UPDATE \"{fx.control}\".network_membership_candidate SET state = 'published', "
        "expected_rows = $4, source_generations = $2::jsonb, "
        "validation_json = coalesce(validation_json, '{}'::jsonb) || $3::jsonb "
        "WHERE candidate_id = $1",
        UUID(built.copy_target.candidate_id),
        json.dumps(published_gens_by_key),
        json.dumps(validation_document),
        built.stage.membership_rows,
    )
    manifest_sha = hashlib.sha256(f"gen:{generation_id}:{built.copy_target.candidate_id}".encode()).hexdigest()
    await fx.conn.execute(
        f'INSERT INTO "{fx.control}".network_serving_manifest'
        "(generation_id, candidate_id, schema_revision, approved_custom_revision, "
        "manifest_sha256, source_generations, eligible) "
        "VALUES ($1, $2, 1, $3, $4, $5::jsonb, true)",
        generation_id,
        UUID(built.copy_target.candidate_id),
        approved.approved_revision,
        manifest_sha,
        json.dumps(published_gens_by_key),
    )
    return PinnedNetworkServingManifest(
        generation_id=generation_id,
        candidate_id=built.copy_target.candidate_id,
        schema_name=built.copy_target.schema_name,
        schema_revision=1,
        approved_custom_revision=approved.approved_revision,
        address_relation=fx.address_source,
        manifest_sha256=manifest_sha,
        source_generations=dict(published_gens_by_key),
    )


async def _assert_po_parity(conn: asyncpg.Connection, left_schema: str, right_schema: str) -> int:
    """Assert exact multiset EXCEPT ALL 0/0 parity between two provider-only tables."""
    left_extra = await conn.fetchval(
        f'SELECT count(*) FROM (SELECT {po_proj.COLUMNS} FROM "{left_schema}".{po_proj.TABLE_NAME} '
        f'EXCEPT ALL SELECT {po_proj.COLUMNS} FROM "{right_schema}".{po_proj.TABLE_NAME}) d'
    )
    right_extra = await conn.fetchval(
        f'SELECT count(*) FROM (SELECT {po_proj.COLUMNS} FROM "{right_schema}".{po_proj.TABLE_NAME} '
        f'EXCEPT ALL SELECT {po_proj.COLUMNS} FROM "{left_schema}".{po_proj.TABLE_NAME}) d'
    )
    assert (int(left_extra), int(right_extra)) == (0, 0)
    return int(await conn.fetchval(f'SELECT count(*) FROM "{left_schema}".{po_proj.TABLE_NAME}'))


@contextmanager
def _carry_test_patches(fx: _CarryFixture, manifests_by_gen: dict[int, PinnedNetworkServingManifest]):
    """Patch worker pool, approval pinning, and serving manifest lookups for carry integration tests."""
    approved_by_rev = {1: fx.approved_rev1, 2: fx.approved_rev2}

    async def _fake_pin(_conn, *, approved_revision, control_schema=None):
        return approved_by_rev[approved_revision]

    async def _fake_resolve(_conn, *, generation_id, control_schema=None):
        return manifests_by_gen[generation_id]

    with (
        network_worker_pool_factory(_pool_factory(fx.dsn)),
        patch.object(cat_bindings, "pin_approved_membership_source", side_effect=_fake_pin),
        patch.object(po_carry, "pin_approved_membership_source", side_effect=_fake_pin),
        patch.object(po_carry, "pin_retained_approved_membership_source", side_effect=_fake_pin),
        patch.object(po_carry, "resolve_network_serving_manifest", side_effect=_fake_resolve),
        patch.object(serving_read, "resolve_network_serving_manifest", side_effect=_fake_resolve),
        patch.object(recipe_store, "resolve_network_serving_manifest", side_effect=_fake_resolve),
    ):
        yield


async def _seed_fixture_native_sources(conn: asyncpg.Connection, tag: str, schemas_to_drop: list[str]):
    """Seed two ACA and one PTG native captures for carry tests."""
    aca1_desc, aca1_key = _make_aca_descriptor(f"a1_{tag}", 11111, 10001)
    aca2_desc, aca2_key = _make_aca_descriptor(f"a2_{tag}", 22222, 10002)
    ptg1_desc, ptg1_key = _make_ptg_descriptor(f"p1_{tag}", 3)
    aca1_recipe, aca1_schema = await _seed_native_capture(
        conn, aca1_desc, [(aca1_key, _VALID_NPIS[0]), (aca1_key, _VALID_NPIS[1]), (aca1_key, _VALID_NPIS[2])]
    )
    aca2_recipe, aca2_schema = await _seed_native_capture(
        conn, aca2_desc, [(aca2_key, _VALID_NPIS[0]), (aca2_key, _VALID_NPIS[3])]
    )
    ptg1_recipe, ptg1_schema = await _seed_native_capture(
        conn, ptg1_desc, [(ptg1_key, _VALID_NPIS[1]), (ptg1_key, _VALID_NPIS[4]), (ptg1_key, _VALID_NPIS[5])]
    )
    schemas_to_drop.extend([aca1_schema, aca2_schema, ptg1_schema])
    return (
        (aca1_recipe, aca1_desc, aca1_key, aca1_schema),
        (aca2_recipe, aca2_desc, aca2_key, aca2_schema),
        (ptg1_recipe, ptg1_desc, ptg1_key, ptg1_schema),
    )


async def _seed_fixture_fhir_sources(
    conn: asyncpg.Connection, tag: str, addr_keys: tuple[str, str], schemas_to_drop: list[str]
):
    """Seed office-only and provider-only v7 FHIR captures for carry tests."""
    addr_key, identity_key = addr_keys
    fhir_off_v1, _ = await _seed_v7_frozen_capture(
        conn,
        capture_uuid=uuid4(),
        source_id=f"fhir-off-{tag}",
        endpoint_id="ep-1",
        dataset_id=f"ds-off1-{tag}",
        offices_spec=[(str(_VALID_NPIS[0]), "loc-1", addr_key, identity_key, ["org-off-1"])],
        provider_only_spec=[],
    )
    fhir_off_v2, _ = await _seed_v7_frozen_capture(
        conn,
        capture_uuid=uuid4(),
        source_id=f"fhir-off-{tag}",
        endpoint_id="ep-1",
        dataset_id=f"ds-off2-{tag}",
        offices_spec=[
            (str(_VALID_NPIS[0]), "loc-1", addr_key, identity_key, ["org-off-1"]),
            (str(_VALID_NPIS[1]), "loc-2", addr_key, identity_key, ["org-off-1"]),
        ],
        provider_only_spec=[],
    )
    fhir_po_v1, _ = await _seed_v7_frozen_capture(
        conn,
        capture_uuid=uuid4(),
        source_id=f"fhir-po-{tag}",
        endpoint_id="ep-1",
        dataset_id=f"ds-po1-{tag}",
        offices_spec=[(str(_VALID_NPIS[0]), "loc-po-1", addr_key, identity_key, ["org-shared"])],
        provider_only_spec=[
            (str(_VALID_NPIS[4]), "pr-po-old", "org-shared"),
            (str(_VALID_NPIS[5]), "pr-po-keep", "org-shared"),
        ],
    )
    fhir_po_v2, _ = await _seed_v7_frozen_capture(
        conn,
        capture_uuid=uuid4(),
        source_id=f"fhir-po-{tag}",
        endpoint_id="ep-1",
        dataset_id=f"ds-po2-{tag}",
        offices_spec=[(str(_VALID_NPIS[0]), "loc-po-1", addr_key, identity_key, ["org-shared"])],
        provider_only_spec=[
            (str(_VALID_NPIS[2]), "pr-po-new", "org-shared"),
            (str(_VALID_NPIS[5]), "pr-po-keep", "org-shared"),
        ],
    )
    for rec in (fhir_off_v1, fhir_off_v2, fhir_po_v1, fhir_po_v2):
        schemas_to_drop.append(rec.source_pin.capture["schema_name"])
    return fhir_off_v1, fhir_off_v2, fhir_po_v1, fhir_po_v2


async def _register_fixture_catalog(
    conn: asyncpg.Connection,
    catalog_info: tuple[str, str, str],
    native_entries: tuple,
    fhir_recipes: tuple,
) -> PublishedFHIRCatalogBindingScope:
    """Register all fixture native and FHIR sources in the catalog snapshot."""
    control, catalog, meta_gen = catalog_info
    (aca1, aca2, ptg1) = native_entries
    fhir_off_v1, fhir_off_v2, fhir_po_v1, fhir_po_v2 = fhir_recipes
    source_entries: list[dict] = []
    native_bindings = (
        (aca1, [(2001, aca1[2], {"checksum_network": 10001, "issuer_id": "11111", "plan_year": 2027, "state": "FL"})]),
        (aca2, [(2002, aca2[2], {"checksum_network": 10002, "issuer_id": "22222", "plan_year": 2027, "state": "FL"})]),
        (ptg1, [(3001, ptg1[2], {})]),
    )
    for (rec, desc, _, _), bindings in native_bindings:
        await _register_catalog_source(conn, catalog, meta_gen, (rec.source_pin.catalog_generation, desc, bindings))
        source_entries.append(
            {
                "source_id": rec.binding_coordinates.source_id,
                "source_generation": rec.source_pin.catalog_generation,
                "status": "current",
            }
        )
    for rec, net_id, net_key in (
        (fhir_off_v1, 4001, "org-off-1"),
        (fhir_off_v2, 4001, "org-off-1"),
        (fhir_po_v1, 777, "org-shared"),
        (fhir_po_v2, 777, "org-shared"),
    ):
        desc = rec.source_pin.catalog_descriptor
        gen = fhir_catalog_source_generation(desc)
        await _register_catalog_source(
            conn, catalog, meta_gen, (gen, desc, [(net_id, net_key, {"organization_id": net_key})])
        )
        source_entries.append(
            {"source_id": rec.binding_coordinates.source_id, "source_generation": gen, "status": "current"}
        )
    return await _seed_catalog_snapshot(conn, control, catalog, meta_gen, source_entries)


async def _seed_fixture_revisions(
    conn: asyncpg.Connection, control: str, aca1_info: tuple, aca2_info: tuple
) -> tuple[ApprovedMembershipSource, ApprovedMembershipSource]:
    """Seed revisions 1 and 2 with shared-network and remap manual binding overrides."""
    aca1_recipe, aca1_desc, aca1_key, _ = aca1_info
    aca2_recipe, aca2_desc, aca2_key, _ = aca2_info
    aca2_override_map = {
        **aca2_desc["coordinates"],
        "source_key": aca2_key,
        "source_scope_json": {
            "source_generation": aca2_recipe.source_pin.catalog_generation,
            "checksum_network": 10002,
            "issuer_id": "22222",
            "plan_year": 2027,
            "state": "FL",
        },
        "network_id": 777,
        "archived": False,
    }
    aca1_override_map = {
        **aca1_desc["coordinates"],
        "source_key": aca1_key,
        "source_scope_json": {
            "source_generation": aca1_recipe.source_pin.catalog_generation,
            "checksum_network": 10001,
            "issuer_id": "11111",
            "plan_year": 2027,
            "state": "FL",
        },
        "network_id": 2099,
        "archived": False,
    }
    networks = [777, 2001, 2002, 2099, 3001, 4001]
    rev1 = await _seed_approved_revision(conn, control, 1, networks, [("ovr-aca2", aca2_override_map)])
    rev2 = await _seed_approved_revision(
        conn, control, 2, networks, [("ovr-aca2", aca2_override_map), ("ovr-aca1", aca1_override_map)]
    )
    return rev1, rev2


@asynccontextmanager
async def _po_carry_fixture():
    """Provision an isolated multi-source PostgreSQL fixture and drop all schemas on exit."""
    dsn = _test_dsn()
    conn = await asyncpg.connect(dsn)
    tag = uuid4().hex[:8]
    control, catalog, addr_schema = f"ctrl_po_carry_{tag}", f"fhir_catalog_{uuid4().hex}", f"addr_po_carry_{tag}"
    drop_schemas = [control, catalog, addr_schema]
    try:
        await _create_control_tables(conn, control)
        await _create_catalog_tables(conn, catalog)
        raw_tuple, addr_key, identity_key = _canonical_address_fixture()[0]
        addr_entries = [
            ("loc-key-1", str(_VALID_NPIS[0]), addr_key, raw_tuple),
            ("loc-key-2", str(_VALID_NPIS[1]), addr_key, raw_tuple),
        ]
        address_source = await _seed_address_table(conn, addr_schema, addr_entries)
        native_entries = await _seed_fixture_native_sources(conn, tag, drop_schemas)
        fhir_recipes = await _seed_fixture_fhir_sources(conn, tag, (addr_key, identity_key), drop_schemas)
        meta_gen = hashlib.sha256(f"meta:{tag}".encode()).hexdigest()
        catalog_scope = await _register_fixture_catalog(
            conn, (control, catalog, meta_gen), native_entries, fhir_recipes
        )
        rev1, rev2 = await _seed_fixture_revisions(conn, control, native_entries[0], native_entries[1])
        yield _CarryFixture(
            dsn=dsn,
            conn=conn,
            control=control,
            catalog=catalog,
            meta_gen=meta_gen,
            address_source=address_source,
            catalog_scope=catalog_scope,
            approved_rev1=rev1,
            approved_rev2=rev2,
            scope_ids=(str(uuid4()), str(uuid4()), str(uuid4())),
            aca1_recipe=native_entries[0][0],
            aca2_recipe=native_entries[1][0],
            ptg1_recipe=native_entries[2][0],
            aca1_schema=native_entries[0][3],
            aca2_schema=native_entries[1][3],
            ptg1_schema=native_entries[2][3],
            fhir_off_v1=fhir_recipes[0],
            fhir_off_v2=fhir_recipes[1],
            fhir_po_v1=fhir_recipes[2],
            fhir_po_v2=fhir_recipes[3],
            addr_key=addr_key,
            identity_key=identity_key,
            drop_schemas=drop_schemas,
        )
    finally:
        for schema in reversed(drop_schemas):
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        await conn.close()


def _make_native_scan_spy(scanned_schemas: list[str]):
    """Build a spy wrapper around _stream_one_native_job recording scanned provider_fact schemas."""
    orig_stream_job = providers._stream_one_native_job

    async def _spy(worker_conn, worker_mapper, native_recipes, job, *, verify):
        scanned_schemas.extend(native_recipes[s].source_pin.capture["schema_name"] for s in job.slots)
        return await orig_stream_job(worker_conn, worker_mapper, native_recipes, job, verify=verify)

    return _spy


async def _assert_gen1_and_zero_dirty(
    fx: _CarryFixture,
    gen1_recipes: tuple[RegistrySourceMembershipRecipe, ...],
    manifests_by_gen: dict[int, PinnedNetworkServingManifest],
) -> tuple[_BuiltCandidate, PinnedNetworkServingManifest]:
    """Verify Gen 1 full parallel spool vs legacy parity and Gen 2A zero-dirty skip behavior."""
    pred = await _run_stage_and_build_po(fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1))
    assert pred.stage.provider_only_spool is not None and pred.stage.provider_only_carry is None
    with patch.object(providers, "is_native_provider_spool_enabled", return_value=False):
        legacy = await _run_stage_and_build_po(fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1))
    assert legacy.stage.provider_only_spool is None
    assert await _assert_po_parity(fx.conn, pred.copy_target.schema_name, legacy.copy_target.schema_name) == 10
    assert pred.stage.generation_sha256 == legacy.stage.generation_sha256

    pred_manifest = await _publish_predecessor_generation(fx, pred, fx.approved_rev1, 1)
    manifests_by_gen[1] = pred_manifest

    gen2a_recipes = (fx.fhir_off_v2, fx.fhir_po_v1, fx.aca1_recipe, fx.aca2_recipe, fx.ptg1_recipe)
    scanned_schemas: list[str] = []
    with patch.object(providers, "_stream_one_native_job", side_effect=_make_native_scan_spy(scanned_schemas)):
        carry_2a = await _run_stage_and_build_po(
            fx, gen2a_recipes, _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest)
        )
    assert scanned_schemas == []
    assert carry_2a.stage.provider_only_carry is not None
    assert carry_2a.stage.provider_only_carry.dirty_network_ids == frozenset()
    assert po_carry.recipe_sha256(fx.fhir_po_v1) in carry_2a.stage.provider_only_carry.skipped_clean_fhir_shas
    assert await _assert_po_parity(fx.conn, carry_2a.copy_target.schema_name, pred.copy_target.schema_name) == 10
    return pred, pred_manifest


async def test_provider_only_carry_zero_dirty_shared_overlap_and_override_parity():
    """Verify full spool, zero-dirty carry, shared-network overlap closure, and manual override remap parity."""
    async with _po_carry_fixture() as fx:
        gen1_recipes = (fx.fhir_off_v1, fx.fhir_po_v1, fx.aca1_recipe, fx.aca2_recipe, fx.ptg1_recipe)
        manifests_by_gen: dict[int, PinnedNetworkServingManifest] = {}
        with _carry_test_patches(fx, manifests_by_gen):
            _pred, pred_manifest = await _assert_gen1_and_zero_dirty(fx, gen1_recipes, manifests_by_gen)

            # Shared-network 777 overlap: fhir_po_v1 -> fhir_po_v2 while ACA-2 stays unchanged.
            gen2b_recipes = (fx.fhir_off_v1, fx.fhir_po_v2, fx.aca1_recipe, fx.aca2_recipe, fx.ptg1_recipe)
            scanned_schemas: list[str] = []
            with patch.object(providers, "_stream_one_native_job", side_effect=_make_native_scan_spy(scanned_schemas)):
                carry_2b = await _run_stage_and_build_po(
                    fx, gen2b_recipes, _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest)
                )
            assert carry_2b.stage.provider_only_carry.dirty_network_ids == frozenset({777})
            assert scanned_schemas == [fx.aca2_schema]
            full_2b = await _run_stage_and_build_po(fx, gen2b_recipes, _CarryRunOptions(fx.approved_rev1))
            assert (
                await _assert_po_parity(fx.conn, carry_2b.copy_target.schema_name, full_2b.copy_target.schema_name)
                == 10
            )
            assert carry_2b.stage.generation_sha256 == full_2b.stage.generation_sha256

            # Manual override remap (2001 -> 2099) with zero recipe changes.
            scanned_schemas.clear()
            with patch.object(providers, "_stream_one_native_job", side_effect=_make_native_scan_spy(scanned_schemas)):
                carry_2c = await _run_stage_and_build_po(
                    fx, gen1_recipes, _CarryRunOptions(fx.approved_rev2, source_manifest=pred_manifest)
                )
            assert carry_2c.stage.provider_only_carry.dirty_network_ids == frozenset({2001, 2099})
            assert scanned_schemas == [fx.aca1_schema]
            full_2c = await _run_stage_and_build_po(fx, gen1_recipes, _CarryRunOptions(fx.approved_rev2))
            assert (
                await _assert_po_parity(fx.conn, carry_2c.copy_target.schema_name, full_2c.copy_target.schema_name)
                == 10
            )


async def _assert_fail_closed_gate_cases(
    fx: _CarryFixture,
    gen1_recipes: tuple[RegistrySourceMembershipRecipe, ...],
    pred: _BuiltCandidate,
    pred_manifest: PinnedNetworkServingManifest,
) -> None:
    """Assert verify_source, >50% dirty volume, retired, contaminated, and missing-PK fail-closed gates."""
    runtime = SourceWitnessRuntime(
        source_export=lambda *_a, **_kw: None,
        source_profiles=(read_profile(),),
        capture_owner_role="postgres",
        runtime_roles=("reader_role",),
        catalog_bindings=fx.catalog_scope,
    )
    verify_ctx = SourceRecipeReadContext(
        verified_office_inputs=(fx.address_source, ("reader_role",)),
        source_manifest=pred_manifest,
        source_witness_runtime=runtime,
        independent_storage=True,
        factored_storage=True,
    )
    async with fx.conn.transaction():
        assert (
            await po_carry.resolve_provider_only_predecessor_carry(
                fx.conn, gen1_recipes, fx.approved_rev1, verify_ctx, fx.control, verify_source=True
            )
            is None
        )
        assert (
            await po_carry.resolve_provider_only_predecessor_carry(
                fx.conn, (fx.fhir_off_v1, fx.fhir_po_v1, fx.aca2_recipe), fx.approved_rev1, verify_ctx, fx.control
            )
            is None
        )
    assert providers._can_spool_native_provider_stages(fx.conn, pred.stage, verify_source=True) is False

    # Spool-disabled mode must not skip clean FHIR PO rows even when source_manifest is eligible.
    with patch.object(providers, "is_native_provider_spool_enabled", return_value=False):
        nospool = await _run_stage_and_build_po(
            fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest)
        )
    assert nospool.stage.provider_only_spool is None and nospool.stage.provider_only_carry is None
    assert await _assert_po_parity(fx.conn, nospool.copy_target.schema_name, pred.copy_target.schema_name) == 10


async def test_provider_only_carry_mid_run_reverify_fallback_and_fail_closed_gates():
    """Verify mid-run predecessor reverify fallback rebuilds all clean sources and fail-closed gates hold."""
    async with _po_carry_fixture() as fx:
        gen1_recipes = (fx.fhir_off_v1, fx.fhir_po_v1, fx.aca1_recipe, fx.aca2_recipe, fx.ptg1_recipe)
        manifests_by_gen: dict[int, PinnedNetworkServingManifest] = {}
        with _carry_test_patches(fx, manifests_by_gen):
            pred = await _run_stage_and_build_po(fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1))
            pred_manifest = await _publish_predecessor_generation(fx, pred, fx.approved_rev1, 1)
            manifests_by_gen[1] = pred_manifest
            await _assert_fail_closed_gate_cases(fx, gen1_recipes, pred, pred_manifest)

            # Mid-run predecessor retirement forces clean native + skipped clean FHIR PO rebuild.
            async def _retire_predecessor(conn):
                await conn.execute(
                    f"UPDATE \"{fx.control}\".network_membership_candidate SET state = 'retired' WHERE candidate_id = $1",
                    UUID(pred.copy_target.candidate_id),
                )

            fallback = await _run_stage_and_build_po(
                fx,
                (fx.fhir_off_v2, fx.fhir_po_v1, fx.aca1_recipe, fx.aca2_recipe, fx.ptg1_recipe),
                _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest, pre_po_hook=_retire_predecessor),
            )
            assert fallback.stage.provider_only_carry is not None
            assert fallback.stage.provider_only_spool.is_clean_rebuilt is True
            assert (
                await _assert_po_parity(fx.conn, fallback.copy_target.schema_name, pred.copy_target.schema_name) == 10
            )

            # Contaminated predecessor preservation and missing PK both disable carry fail-closed.
            await fx.conn.execute(
                f"UPDATE \"{fx.control}\".network_membership_candidate SET state = 'published', "
                "validation_json = jsonb_set(validation_json, '{registry_network_preservation,carried_provider_only_rows}', '1'::jsonb) "
                "WHERE candidate_id = $1",
                UUID(pred.copy_target.candidate_id),
            )
            contam = await _run_stage_and_build_po(
                fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest)
            )
            assert contam.stage.provider_only_carry is None

            await fx.conn.execute(
                f'UPDATE "{fx.control}".network_membership_candidate SET '
                "validation_json = jsonb_set(validation_json, '{registry_network_preservation,carried_provider_only_rows}', '0'::jsonb) "
                "WHERE candidate_id = $1",
                UUID(pred.copy_target.candidate_id),
            )
            await fx.conn.execute(
                f'ALTER TABLE "{pred.copy_target.schema_name}".{po_proj.TABLE_NAME} DROP CONSTRAINT {po_proj.TABLE_NAME}_pkey'
            )
            nopk = await _run_stage_and_build_po(
                fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest)
            )
            assert nopk.stage.provider_only_carry is None


async def test_provider_only_carry_with_network_preservation_hybrid():
    """Verify carry, full spool, mid-run fallback, and legacy builds all preserve identical PO rows."""
    async with _po_carry_fixture() as fx:
        gen1_recipes = (fx.fhir_off_v1, fx.fhir_po_v1, fx.aca1_recipe, fx.aca2_recipe, fx.ptg1_recipe)
        manifests_by_gen: dict[int, PinnedNetworkServingManifest] = {}
        with _carry_test_patches(fx, manifests_by_gen):
            pred = await _run_stage_and_build_po(fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1))
            await fx.conn.execute(
                f'CREATE TABLE "{pred.copy_target.schema_name}".provider_location_binding('
                "provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL, "
                "location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL, "
                "PRIMARY KEY(provider_system, provider_id, location_id))"
            )
            pred_manifest = await _publish_predecessor_generation(fx, pred, fx.approved_rev1, 1)
            manifests_by_gen[1] = pred_manifest

            gen2_missing_fhir = (fx.fhir_off_v1, fx.aca1_recipe, fx.aca2_recipe, fx.ptg1_recipe)
            policy = NetworkPreservationPolicy(enabled=True, min_blank_office_npi=1, min_missing_npi=1, min_blank_npi=1)
            opts = _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest, preservation_policy=policy)

            carry_built = await _run_stage_and_build_po(fx, gen2_missing_fhir, opts)
            assert carry_built.stage.provider_only_carry is not None
            assert 777 in carry_built.stage.network_preservation.carried_network_ids

            # Full spool with carry disabled + preservation must NOT drop preserved carried_po rows.
            with patch.object(po_carry, "resolve_provider_only_predecessor_carry", return_value=None):
                spool_full = await _run_stage_and_build_po(fx, gen2_missing_fhir, opts)
            assert spool_full.stage.provider_only_spool is not None and spool_full.stage.provider_only_carry is None

            # Mid-run reverify fallback + preservation must ALSO retain all preserved carried_po rows.
            with patch.object(po_carry, "is_predecessor_po_verified_before_copy", return_value=False):
                spool_fallback = await _run_stage_and_build_po(fx, gen2_missing_fhir, opts)
            assert spool_fallback.stage.provider_only_spool.is_clean_rebuilt is True

            with patch.object(providers, "is_native_provider_spool_enabled", return_value=False):
                legacy = await _run_stage_and_build_po(fx, gen2_missing_fhir, opts)
            for candidate in (carry_built, spool_full, spool_fallback):
                assert (
                    candidate.stage.network_preservation.removed_provider_only_rows
                    == legacy.stage.network_preservation.removed_provider_only_rows
                )
                assert (
                    candidate.stage.network_preservation.carried_provider_only_rows
                    == legacy.stage.network_preservation.carried_provider_only_rows
                )
                assert (
                    await _assert_po_parity(fx.conn, candidate.copy_target.schema_name, legacy.copy_target.schema_name)
                    == 10
                )


def _generate_valid_npis(count: int) -> list[int]:
    """Generate deterministic Luhn-valid 10-digit CMS NPIs starting from 100000010x."""
    valid_npis: list[int] = []
    for offset in range(count):
        nine_digits = str(100000010 + offset)
        total = 24
        for idx, ch in enumerate(reversed(nine_digits)):
            digit = int(ch)
            if idx % 2 == 0:
                doubled = digit * 2
                total += doubled - 9 if doubled > 9 else doubled
            else:
                total += digit
        check_digit = (10 - (total % 10)) % 10
        valid_npis.append(int(nine_digits + str(check_digit)))
    return valid_npis


async def _seed_large_multiblock_native(
    fx: _CarryFixture, npi_count: int
) -> tuple[RegistrySourceMembershipRecipe, str]:
    """Seed one multi-page native provider_fact table and verify it spans at least 2 heap blocks."""
    big_desc, big_key = _make_ptg_descriptor(f"big_{uuid4().hex[:6]}_{'x' * 64}", npi_count)
    big_facts = [(big_key, npi) for npi in _generate_valid_npis(npi_count)]
    big_recipe, big_schema = await _seed_native_capture(fx.conn, big_desc, big_facts, fillfactor=10)
    fx.drop_schemas.append(big_schema)
    block_count = await providers._relation_block_count(fx.conn, f'"{big_schema}".provider_fact')
    assert block_count >= 2
    await _register_catalog_source(
        fx.conn,
        fx.catalog,
        fx.meta_gen,
        (big_recipe.source_pin.catalog_generation, big_desc, [(3099, big_key, {})]),
    )
    await fx.conn.execute(
        f'INSERT INTO "{fx.control}".registry_approved_record'
        "(approved_revision, record_kind, record_key, custom_revision, record_json) "
        "VALUES (1, 'network', '3099', 1, '{\"network_id\": 3099, \"archived\": false}'::jsonb)"
    )
    await fx.conn.execute(
        f'UPDATE "{fx.control}".registry_fhir_catalog_snapshot '
        "SET source_vector_json = source_vector_json || $1::jsonb WHERE metadata_generation = $2",
        json.dumps(
            [
                {
                    "source_id": big_recipe.binding_coordinates.source_id,
                    "source_generation": big_recipe.source_pin.catalog_generation,
                    "status": "current",
                }
            ]
        ),
        fx.meta_gen,
    )
    return big_recipe, big_schema


async def test_provider_only_carry_large_ctid_chunks_and_removed_sources():
    """Verify multi-block ctid chunking executes bounded block ranges and removed sources drop cleanly."""
    async with _po_carry_fixture() as fx:
        big_recipe, _big_schema = await _seed_large_multiblock_native(fx, 120)
        gen1_recipes = (fx.fhir_off_v1, fx.fhir_po_v1, fx.aca1_recipe, fx.aca2_recipe, fx.ptg1_recipe, big_recipe)
        manifests_by_gen: dict[int, PinnedNetworkServingManifest] = {}
        observed_jobs: list[Any] = []
        orig_plan_jobs = providers._plan_native_fact_jobs

        async def _spy_plan_jobs(connection, native_recipes, active_slots):
            planned = await orig_plan_jobs(connection, native_recipes, active_slots)
            observed_jobs.extend(planned)
            return planned

        with (
            _carry_test_patches(fx, manifests_by_gen),
            patch.object(providers, "_LARGE_SCHEMA_ROWS", 10),
            patch.object(providers, "_CTID_CHUNK_BLOCKS", 1),
        ):
            with patch.object(providers, "_plan_native_fact_jobs", side_effect=_spy_plan_jobs):
                pred = await _run_stage_and_build_po(fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1))
            chunked_jobs = [job for job in observed_jobs if job.start_block is not None]
            assert len(chunked_jobs) >= 2 and any(job.end_block is not None for job in chunked_jobs)
            with patch.object(providers, "is_native_provider_spool_enabled", return_value=False):
                legacy = await _run_stage_and_build_po(fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1))
            assert await _assert_po_parity(fx.conn, pred.copy_target.schema_name, legacy.copy_target.schema_name) == 130

            pred_manifest = await _publish_predecessor_generation(fx, pred, fx.approved_rev1, 1)
            manifests_by_gen[1] = pred_manifest

            # Remove aca2 (shared 777) and ptg1 (3001) while keeping aca1, big_recipe, fhir_po_v1.
            gen2_removed = (fx.fhir_off_v1, fx.fhir_po_v1, fx.aca1_recipe, big_recipe)
            carry_rem = await _run_stage_and_build_po(
                fx, gen2_removed, _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest)
            )
            assert carry_rem.stage.provider_only_carry is not None
            assert {777, 3001} <= carry_rem.stage.provider_only_carry.dirty_network_ids
            full_rem = await _run_stage_and_build_po(fx, gen2_removed, _CarryRunOptions(fx.approved_rev1))
            assert (
                await _assert_po_parity(fx.conn, carry_rem.copy_target.schema_name, full_rem.copy_target.schema_name)
                == 125
            )


async def _seed_multi_network_fhir_po(
    fx: _CarryFixture,
) -> tuple[RegistrySourceMembershipRecipe, RegistrySourceMembershipRecipe]:
    """Seed one multi-network PO FHIR capture (5001 + 777) and one office-only capture for network 5001."""
    multi_fhir, _ = await _seed_v7_frozen_capture(
        fx.conn,
        capture_uuid=uuid4(),
        source_id=f"fhir-multi-{uuid4().hex[:6]}",
        endpoint_id="ep-1",
        dataset_id=f"ds-multi-{uuid4().hex[:6]}",
        offices_spec=[(str(_VALID_NPIS[0]), "loc-m-shared", fx.addr_key, fx.identity_key, ["org-shared"])],
        provider_only_spec=[
            (str(_VALID_NPIS[0]), "pr-clean-same-npi", "org-clean"),
            (str(_VALID_NPIS[3]), "pr-dirty-overlap", "org-shared"),
        ],
    )
    off_5001, _ = await _seed_v7_frozen_capture(
        fx.conn,
        capture_uuid=uuid4(),
        source_id=f"fhir-5001-off-{uuid4().hex[:6]}",
        endpoint_id="ep-1",
        dataset_id=f"ds-5001-off-{uuid4().hex[:6]}",
        offices_spec=[(str(_VALID_NPIS[0]), "loc-5001-only", fx.addr_key, fx.identity_key, ["org-clean"])],
        provider_only_spec=[],
    )
    fx.drop_schemas.extend([multi_fhir.source_pin.capture["schema_name"], off_5001.source_pin.capture["schema_name"]])
    added_entries: list[dict] = []
    for rec, bindings in (
        (
            multi_fhir,
            [
                (5001, "org-clean", {"organization_id": "org-clean"}),
                (777, "org-shared", {"organization_id": "org-shared"}),
            ],
        ),
        (off_5001, [(5001, "org-clean", {"organization_id": "org-clean"})]),
    ):
        desc = rec.source_pin.catalog_descriptor
        gen = fhir_catalog_source_generation(desc)
        await _register_catalog_source(fx.conn, fx.catalog, fx.meta_gen, (gen, desc, bindings))
        added_entries.append(
            {"source_id": rec.binding_coordinates.source_id, "source_generation": gen, "status": "current"}
        )
    await fx.conn.execute(
        f'INSERT INTO "{fx.control}".registry_approved_record'
        "(approved_revision, record_kind, record_key, custom_revision, record_json) "
        "VALUES (1, 'network', '5001', 1, '{\"network_id\": 5001, \"archived\": false}'::jsonb)"
    )
    await fx.conn.execute(
        f'UPDATE "{fx.control}".registry_fhir_catalog_snapshot '
        "SET source_vector_json = source_vector_json || $1::jsonb WHERE metadata_generation = $2",
        json.dumps(added_entries),
        fx.meta_gen,
    )
    return multi_fhir, off_5001


async def _seed_predecessor_stats_summary(conn: asyncpg.Connection, pred_schema: str) -> None:
    """Seed network_stats_summary and provider_location_binding so preservation reads summary baseline."""
    await conn.execute(
        f'CREATE TABLE "{pred_schema}".provider_location_binding('
        "provider_system text NOT NULL, provider_id text NOT NULL, location_id uuid NOT NULL, "
        "location_key varchar(64) NOT NULL, entity_type text NOT NULL, entity_id text NOT NULL, "
        "PRIMARY KEY(provider_system, provider_id, location_id))"
    )
    await conn.execute(
        f'CREATE TABLE "{pred_schema}".network_stats_summary('
        "network_id integer PRIMARY KEY, total_npi_count integer NOT NULL, "
        "office_npi_count integer NOT NULL, provider_only_npi_count integer NOT NULL, "
        "unique_location_count integer NOT NULL)"
    )
    await conn.execute(
        f'INSERT INTO "{pred_schema}".network_stats_summary VALUES '
        "(5001, 1, 1, 0, 1), (777, 4, 1, 3, 1), (2001, 3, 0, 3, 0), (3001, 3, 0, 3, 0), (4001, 1, 1, 0, 1)"
    )


async def _assert_stats_summary_preservation(
    fx: _CarryFixture,
    multi_fhir: RegistrySourceMembershipRecipe,
    pred_manifest: PinnedNetworkServingManifest,
) -> None:
    """Assert preservation classifies blank-office network 5001 identically when stats_summary shows 0 PO NPIs."""
    gen2_blank_5001 = (fx.fhir_off_v1, fx.fhir_po_v1, multi_fhir, fx.aca1_recipe, fx.aca2_recipe, fx.ptg1_recipe)
    policy = NetworkPreservationPolicy(enabled=True, min_blank_office_npi=1, min_missing_npi=1, min_blank_npi=1)
    pres_opts = _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest, preservation_policy=policy)
    carry_pres = await _run_stage_and_build_po(fx, gen2_blank_5001, pres_opts)
    with patch.object(providers, "is_native_provider_spool_enabled", return_value=False):
        legacy_pres = await _run_stage_and_build_po(fx, gen2_blank_5001, pres_opts)
    carry_dec_by_id = {decision.network_id: decision for decision in carry_pres.stage.network_preservation.decisions}
    legacy_dec_by_id = {decision.network_id: decision for decision in legacy_pres.stage.network_preservation.decisions}
    assert 5001 in carry_dec_by_id and carry_dec_by_id[5001].reason == "blank_offices"
    assert carry_dec_by_id[5001].new_po_npi == 1 and carry_dec_by_id[5001].new_total_npi == 1
    assert carry_dec_by_id == legacy_dec_by_id
    assert (
        carry_pres.stage.network_preservation.removed_provider_only_rows
        == legacy_pres.stage.network_preservation.removed_provider_only_rows
    )
    assert (
        carry_pres.stage.network_preservation.carried_provider_only_rows
        == legacy_pres.stage.network_preservation.carried_provider_only_rows
    )
    assert (
        await _assert_po_parity(fx.conn, carry_pres.copy_target.schema_name, legacy_pres.copy_target.schema_name) == 12
    )


async def test_provider_only_carry_partial_fhir_filter_and_stats_summary_preservation():
    """Verify multi-network FHIR PO partial dirty filtering, fallback, and stats-summary preservation."""
    async with _po_carry_fixture() as fx:
        multi_fhir, off_5001 = await _seed_multi_network_fhir_po(fx)
        gen1_recipes = (
            fx.fhir_off_v1,
            fx.fhir_po_v1,
            multi_fhir,
            off_5001,
            fx.aca1_recipe,
            fx.aca2_recipe,
            fx.ptg1_recipe,
        )
        manifests_by_gen: dict[int, PinnedNetworkServingManifest] = {}
        with _carry_test_patches(fx, manifests_by_gen):
            pred = await _run_stage_and_build_po(fx, gen1_recipes, _CarryRunOptions(fx.approved_rev1))
            await _seed_predecessor_stats_summary(fx.conn, pred.copy_target.schema_name)
            pred_manifest = await _publish_predecessor_generation(fx, pred, fx.approved_rev1, 1)
            manifests_by_gen[1] = pred_manifest

            gen2_partial = (
                fx.fhir_off_v1,
                fx.fhir_po_v2,
                multi_fhir,
                off_5001,
                fx.aca1_recipe,
                fx.aca2_recipe,
                fx.ptg1_recipe,
            )
            carry_part = await _run_stage_and_build_po(
                fx, gen2_partial, _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest)
            )
            assert carry_part.stage.provider_only_carry.dirty_filter_for_fhir(po_carry.recipe_sha256(multi_fhir)) == (
                777,
            )
            full_part = await _run_stage_and_build_po(fx, gen2_partial, _CarryRunOptions(fx.approved_rev1))
            assert (
                await _assert_po_parity(fx.conn, carry_part.copy_target.schema_name, full_part.copy_target.schema_name)
                == 12
            )
            with patch.object(po_carry, "is_predecessor_po_verified_before_copy", return_value=False):
                fb_part = await _run_stage_and_build_po(
                    fx, gen2_partial, _CarryRunOptions(fx.approved_rev1, source_manifest=pred_manifest)
                )
            assert fb_part.stage.provider_only_spool.is_clean_rebuilt is True
            assert (
                await _assert_po_parity(fx.conn, fb_part.copy_target.schema_name, full_part.copy_target.schema_name)
                == 12
            )
            await _assert_stats_summary_preservation(fx, multi_fhir, pred_manifest)
