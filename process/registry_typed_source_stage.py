# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Typed membership stages with named workspaces and logical office context."""

import hashlib
import json
import time
from contextlib import nullcontext
from dataclasses import dataclass, replace
from uuid import UUID, uuid4, uuid5

import asyncpg

from process.network_address_projection import _identifier
from process.network_fhir_source_witness_contract import digest
from process.network_fhir_typed_contract import require
from process.network_fhir_typed_mapping import (
    BINDING_COLUMNS,
    MEMBER_COLUMNS,
    TypedGraphApproval,
    map_typed_graph_batch,
)
from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
from process.registry_source_recipe_composition import (
    RegistrySourceRecipeStage,
    _source_stage_generation,
    _source_stage_recipes,
)
from process.registry_source_recipe_store import canonical_registry_source_recipes
from process.registry_typed_source_metadata import validate_typed_contribution, validate_typed_derivation


@dataclass
class TypedOfficeMatches:
    table_name: str
    recipe_sha256: str
    approved_generation_id: str
    address_source: object
    runtime_roles: tuple
    mappings: tuple
    legacy_stages: tuple = ()
    child_stages: tuple = ()
    binding_scratch: object = None
    carried_source_ids: frozenset[str] = frozenset()

    def require_ready(self, address_source, approved):
        """Validate the mapped data workspace and its logical approval/address context."""
        _identifier(self.table_name)
        require(
            address_source == self.address_source and approved.generation_id == self.approved_generation_id,
            "office_context",
        )
        from process.network_address_projection import PinnedAddressSource

        require(type(self.address_source) is PinnedAddressSource, "office_context")
        self.address_source.__post_init__()
        for mapping in self.mappings:
            mapping.require_ready()


def typed_office_bindings_relation(matches) -> str:
    """Return the qualified SQL relation name holding staged typed office bindings."""
    scratch = getattr(matches, "binding_scratch", None)
    if scratch is not None:
        return scratch.relation_sql()
    return "pg_temp." + _identifier(matches.table_name)


def is_typed_source_stage(stage):
    """Recognize the typed membership and office data representation."""
    return (
        type(stage) is RegistrySourceRecipeStage
        and stage.contribution_revision == 4
        and type(stage.office_matches) is TypedOfficeMatches
    )


def typed_stage_projection(stage):
    """Render the declared typed membership workspace."""
    require(is_typed_source_stage(stage), "stage_kind")
    return "SELECT " + ",".join(MEMBER_COLUMNS) + " FROM pg_temp." + _identifier(stage.table_name)


async def verify_typed_stage_offices(connection, stage, address_source, runtime_roles, approved, control_schema):
    """Validate logical approval and the named address snapshot."""
    require(is_typed_source_stage(stage), "stage_kind")
    stage.office_matches.require_ready(address_source, approved)


async def ensure_typed_office_bindings_pk(connection, bindings_relation: str) -> None:
    """Create the bindings primary key lazily when a consumer needs ON CONFLICT or indexed deletes."""
    from process.network_phase_transactions import optional_build_settings_scope

    has_pk = await connection.fetchval(
        "SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid=$1::regclass AND contype='p')",
        bindings_relation,
    )
    if not has_pk:
        async with optional_build_settings_scope(connection):
            await connection.execute(
                f"ALTER TABLE {bindings_relation} ADD PRIMARY KEY(provider_system,provider_id,location_id)"
            )


def _single_pass_bindings_insert(target_relation: str, source_relations, columns: str) -> str:
    """Build a single-pass UNION ALL grouping INSERT that nulls location_key on any cross-graph collision."""
    union_sql = " UNION ALL ".join(f"SELECT {columns} FROM {relation}" for relation in source_relations)
    return (
        f"INSERT INTO {target_relation} ({columns}) "
        "SELECT provider_system,provider_id,location_id,"
        "CASE WHEN min(location_key)=max(location_key)"
        " AND min(entity_type)=max(entity_type)"
        " AND min(entity_id)=max(entity_id)"
        " THEN min(location_key) END,"
        "min(entity_type),min(entity_id) "
        f"FROM ({union_sql}) source_bindings "
        "GROUP BY provider_system,provider_id,location_id"
    )


async def _bindings(connection, names, *, skip_truncate: frozenset[str] = frozenset()):
    """Consolidate per-graph office bindings without staging copies or an eager temp primary key."""
    from process.network_initial_source_office_bindings import copy_source_office_binding_rows
    from process.network_phase_transactions import build_settings_scope
    from process.registry_network_import_progress import log_substep_elapsed

    name = "typed_office_bindings_" + uuid4().hex
    if not names:
        await copy_source_office_binding_rows(connection, "pg_temp", name, ())
        return name
    columns = ",".join(BINDING_COLUMNS)
    target_relation = "pg_temp." + _identifier(name)
    binding_ddl = (
        "provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,"
        "location_key varchar(64) NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL"
    )
    started = time.monotonic()
    if len(names) == 1:
        await connection.execute(f"CREATE TEMP TABLE {_identifier(name)}({binding_ddl})")
        async with build_settings_scope(connection):
            await connection.execute(f"INSERT INTO {target_relation} SELECT {columns} FROM {names[0]}")
            if names[0] not in skip_truncate:
                await connection.execute("TRUNCATE " + names[0])
        log_substep_elapsed("bindings_consolidate", time.monotonic() - started, metrics={"sources": 1})
        return name
    insert_sql = _single_pass_bindings_insert(target_relation, names, columns)
    from process.network_phase_transactions import is_open_live_asyncpg_connection

    savepoint = connection.transaction() if is_open_live_asyncpg_connection(connection) else nullcontext()
    async with build_settings_scope(connection):
        try:
            async with savepoint:
                await connection.execute(f"CREATE TEMP TABLE {_identifier(name)}({binding_ddl})")
                await connection.execute(insert_sql)
        except asyncpg.NotNullViolationError as error:
            if error.column_name == "location_key":
                require(False, "office_collision")
            raise
        for source_relation in names:
            if source_relation not in skip_truncate:
                await connection.execute("TRUNCATE " + source_relation)
    log_substep_elapsed("bindings_consolidate", time.monotonic() - started, metrics={"sources": len(names)})
    return name


@dataclass(frozen=True, slots=True)
class _TypedStageMode:
    source_reader: object
    retained_proofs: object = None
    allow_predecessor_reuse: bool = False


async def stage_typed_source_recipes(connection, recipes, approved, *, request_id, control_schema, read_context):
    """Build typed memberships from named producer captures."""
    from process.registry_source_recipe_composition import load_typed_source_read

    return await _stage_typed_source_recipes(
        connection,
        recipes,
        approved,
        request_id=request_id,
        control_schema=control_schema,
        read_context=read_context,
        mode=_TypedStageMode(source_reader=load_typed_source_read, allow_predecessor_reuse=True),
    )


async def stage_verified_typed_source_recipes(
    connection, recipes, approved, *, request_id, control_schema, read_context
):
    """Rebuild Source graphs through complete EOF or explicit semantic sampling."""
    from process.registry_source_recipe_composition import require_typed_source_read
    from process.registry_typed_retained_source import retained_typed_source_proofs

    sampling = getattr(read_context.source_witness_runtime, "semantic_validation", None)
    proofs = await retained_typed_source_proofs(
        connection,
        read_context.source_manifest,
        recipes,
        control_schema,
        **({"allow_sampled": True} if sampling is not None else {}),
    )
    return await _stage_typed_source_recipes(
        connection,
        recipes,
        approved,
        request_id=request_id,
        control_schema=control_schema,
        read_context=read_context,
        mode=_TypedStageMode(source_reader=require_typed_source_read, retained_proofs=proofs),
    )


def _typed_mapping_documents(recipe, mapped):
    recipe_sha256 = hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest()
    metadata = mapped.metadata
    contribution = validate_typed_contribution(
        {
            "component": "registry_fhir_typed_contribution",
            "descriptor_version": 4,
            "recipe_sha256": recipe_sha256,
            "capture_sha256": recipe.source_pin.generation_id,
            "catalog_generation": recipe.source_pin.catalog_generation,
            **{key: metadata[key] for key in ("mapping_sha256", "counters")},
        }
    )
    derivation = validate_typed_derivation(
        {
            "derivation_version": 3,
            "recipe_sha256": recipe_sha256,
            "capture_sha256": recipe.source_pin.generation_id,
            "contribution_sha256": digest(contribution),
            **{
                key: metadata[key]
                for key in (
                    "mapping_sha256",
                    "office_policy",
                    "canonicalizer_version",
                    "approved_revision",
                    "approved_generation_sha256",
                    "address_source",
                )
            },
            **{key: metadata["counters"][key] for key in ("matched_offices", "missing_offices")},
        }
    )
    return contribution, derivation


async def _read_mapping_recipe(
    connection, recipe, approved, read_context, source_reader, retained_proofs, control_schema, catalog_slot=None
):
    catalog_inputs = {"catalog_slot": catalog_slot} if catalog_slot is not None else {}
    recipe_sha256 = hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest()
    if retained_proofs and await _has_retained_sample_coverage(
        connection,
        recipe,
        approved,
        control_schema,
        retained_proofs.get(recipe_sha256),
        catalog_bindings=read_context.source_witness_runtime.catalog_bindings,
        **catalog_inputs,
    ):
        from process.registry_source_recipe_composition import load_typed_source_read
        from process.registry_typed_retained_source import RetainedTypedGraphRead

        loaded = await load_typed_source_read(
            connection, recipe, approved, control_schema, read_context.source_witness_runtime, **catalog_inputs
        )
        read = RetainedTypedGraphRead(loaded, retained_proofs[recipe_sha256])
        read.require_ready()
        sampling = getattr(read_context.source_witness_runtime, "semantic_validation", None)
        if sampling is not None:
            await sampling.record_retained(read.proof, connection)
    else:
        read = await source_reader(
            connection, recipe, approved, control_schema, read_context.source_witness_runtime, **catalog_inputs
        )
    return read


def _factored_interner_cls(connection):
    from process.network_phase_transactions import is_open_live_asyncpg_connection

    if not is_open_live_asyncpg_connection(connection):
        return None
    from process.network_fhir_typed_mapping import _native_mapping_class

    hyperedge_cls = _native_mapping_class("TypedHyperedgeMapper")
    pair_cls = _native_mapping_class("TypedPairMapper")
    interner_cls = _native_mapping_class("FactoredNetworkSetInterner")
    if (
        hyperedge_cls is None
        or pair_cls is None
        or interner_cls is None
        or not hasattr(hyperedge_cls, "finish_factored")
        or not hasattr(pair_cls, "finish_factored")
    ):
        return None
    return interner_cls


@dataclass(frozen=True, slots=True)
class _MappingStageTarget:
    table: str
    sets_table: str | None
    interner: object | None
    factored_scratch: object | None
    membership_schema: str
    membership_target: str
    sets_target: str | None
    carried_result: object | None = None


async def _create_mapping_stage_target(connection, inputs, stage_id, read_context) -> _MappingStageTarget:
    """Allocate either factored (logged scratch or pg_temp) or flat temporary stage tables for typed recipe mapping."""
    from process.network_factored_membership import (
        FACTORED_SET_STAGE_PREFIX,
        FACTORED_STAGE_PREFIX,
        create_factored_stage_tables,
    )
    from process.network_factored_stage_scratch import create_factored_stage_scratch

    interner_cls = _factored_interner_cls(connection) if getattr(read_context, "factored_storage", False) else None
    if interner_cls is not None:
        table = FACTORED_STAGE_PREFIX + stage_id
        sets_table = FACTORED_SET_STAGE_PREFIX + stage_id
        factored_scratch = await create_factored_stage_scratch(connection)
        if factored_scratch is None:
            await create_factored_stage_tables(connection, table, sets_table)
            return _MappingStageTarget(table, sets_table, interner_cls(), None, "pg_temp", table, sets_table)
        return _MappingStageTarget(
            table,
            sets_table,
            interner_cls(),
            factored_scratch,
            factored_scratch.schema_name,
            factored_scratch.mem_table,
            factored_scratch.sets_table,
        )
    table = "registry_source_page_" + stage_id
    await connection.execute(
        "CREATE TEMP TABLE "
        + _identifier(table)
        + "(network_id integer NOT NULL,provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,evidence_id text NOT NULL)"
    )
    return _MappingStageTarget(table, None, None, None, "pg_temp", table, None)


def _po_carry_directive_for_recipe(recipe, po_carry) -> tuple[bool, tuple[int, ...] | None] | None:
    """Return (should_skip_po, dirty_network_filter) for one typed FHIR recipe when PO carry is active."""
    if po_carry is None:
        return None
    sha = hashlib.sha256(canonical_registry_source_recipes((recipe,)).encode()).hexdigest()
    should_skip = po_carry.should_skip_fhir_po(sha)
    dirty_filter = None if should_skip else po_carry.dirty_filter_for_fhir(sha)
    return (should_skip, dirty_filter) if (should_skip or dirty_filter is not None) else None


async def _collect_mapping_inputs(
    connection, recipes, approved, read_context, source_reader, retained_proofs, control_schema, *, allow_po_carry=False
):
    catalog_bindings = read_context.source_witness_runtime.catalog_bindings
    po_carry = getattr(read_context, "provider_only_carry", None) if allow_po_carry else None
    slots = [None] * len(recipes)
    if catalog_bindings is not None and len(recipes) > 1:
        from process.registry_imported_catalog_bindings import prepare_published_fhir_binding_slots

        slots = await prepare_published_fhir_binding_slots(
            connection,
            catalog_bindings,
            approved,
            [(recipe.binding_coordinates, recipe.source_pin.catalog_descriptor) for recipe in recipes],
            control_schema=control_schema,
        )
    from process.network_fhir_typed_capture import prefetched_typed_capture_metadata

    capture_ids = (
        [
            recipe.source_pin.anchor.capture_id
            for recipe in recipes
            if type(recipe.source_pin) is PinnedTypedFHIRMembershipSource
        ]
        if catalog_bindings is not None and catalog_bindings.prepared_inventory_token is not None
        else ()
    )
    inputs = []
    try:
        async with prefetched_typed_capture_metadata(connection, capture_ids):
            for recipe, slot in zip(recipes, slots, strict=True):
                read = await _read_mapping_recipe(
                    connection, recipe, approved, read_context, source_reader, retained_proofs, control_schema, slot
                )
                descriptor = (
                    slot.descriptor
                    if slot is not None
                    else await _catalog_descriptor(connection, recipe, approved, catalog_bindings, control_schema)
                )
                approval = TypedGraphApproval(
                    approved_source=approved,
                    binding_coordinates=recipe.binding_coordinates,
                    catalog_descriptor=descriptor,
                    catalog_generation=recipe.source_pin.catalog_generation,
                    catalog_bindings=catalog_bindings,
                    catalog_slot=slot,
                    po_carry_directive=_po_carry_directive_for_recipe(recipe, po_carry),
                )
                inputs.append((read, approval, None))
    except BaseException:
        if any(slot is not None for slot in slots):
            from process.registry_imported_catalog_bindings import drop_published_fhir_binding_slots

            await drop_published_fhir_binding_slots(connection, slots, suppress_errors=True)
        raise
    return inputs


async def _try_predecessor_factored_carry(
    connection,
    recipes,
    inputs,
    approved,
    read_context,
    predecessor_reuse,
    stage_target: _MappingStageTarget,
    control_schema,
):
    """Attempt whole-source_id predecessor factored/binding carry-forward, returning None on fallback."""
    if stage_target.interner is None or predecessor_reuse is None:
        return None
    from process.network_fhir_typed_predecessor_carry import (
        CarriedFactoredContext,
        execute_predecessor_factored_carry,
        resolve_predecessor_factored_carry,
    )

    carry_plan = await resolve_predecessor_factored_carry(
        connection, recipes, inputs, read_context, predecessor_reuse, control_schema
    )
    if carry_plan is None:
        return None
    address_source, _roles = read_context.verified_office_inputs
    return await execute_predecessor_factored_carry(
        connection,
        carry_plan,
        CarriedFactoredContext(
            inputs=inputs,
            approved=approved,
            address_source=address_source,
            control_schema=control_schema,
            membership_schema=stage_target.membership_schema,
            membership_target=stage_target.membership_target,
            interner_cls=_factored_interner_cls(connection),
        ),
    )


def _remapped_delta_predecessor_reuse(predecessor_reuse, delta_indices: list[int]):
    if predecessor_reuse is None:
        return None
    remapped_counts_by_index = {
        delta_pos: predecessor_reuse.expected_counts_by_index[orig_idx]
        for delta_pos, orig_idx in enumerate(delta_indices)
        if orig_idx in predecessor_reuse.expected_counts_by_index
    }
    return (
        replace(predecessor_reuse, expected_counts_by_index=remapped_counts_by_index)
        if remapped_counts_by_index
        else None
    )


async def _map_delta_with_carry(
    connection,
    inputs,
    carried_result,
    predecessor_reuse,
    address_source,
    roles,
    *,
    control_schema,
    membership_target,
):
    delta_indices = [idx for idx in range(len(inputs)) if idx not in carried_result.carried_mappings_by_index]
    if delta_indices:
        delta_inputs = [inputs[idx] for idx in delta_indices]
        delta_reuse = _remapped_delta_predecessor_reuse(predecessor_reuse, delta_indices)
        delta_mappings = await map_typed_graph_batch(
            connection,
            delta_inputs,
            address_source=address_source,
            runtime_roles=roles,
            control_schema=control_schema,
            membership_table=membership_target,
            factored_interner=carried_result.interner,
            **({"predecessor_reuse": delta_reuse} if delta_reuse is not None else {}),
        )
    else:
        delta_mappings = []
    merged_mappings: list = [None] * len(inputs)
    for orig_idx, carried_mapping in carried_result.carried_mappings_by_index.items():
        merged_mappings[orig_idx] = carried_mapping
    for orig_idx, delta_mapping in zip(delta_indices, delta_mappings, strict=True):
        merged_mappings[orig_idx] = delta_mapping
    return merged_mappings


async def _try_execute_unified_mapping_batch(
    connection, inputs, address_source, *, control_schema, membership_target, interner, predecessor_reuse
):
    from process.network_fhir_typed_batch_resolver import (
        can_use_batch_office_resolver,
        map_typed_graph_batch_unified,
    )

    if not await can_use_batch_office_resolver(
        connection,
        inputs,
        membership_table=membership_target,
        factored_interner=interner,
        predecessor_reuse=predecessor_reuse,
    ):
        return None
    return await map_typed_graph_batch_unified(
        connection,
        inputs,
        address_source=address_source,
        control_schema=control_schema,
        membership_table=membership_target,
        factored_interner=interner,
        allow_direct_binding_scratch=True,
    )


async def _execute_typed_mapping_batch(
    connection, recipes, inputs, approved, stage_id, read_context, mode: _TypedStageMode, control_schema
) -> tuple[list, _MappingStageTarget]:
    """Execute one typed mapping batch through carry-forward, unified Rust resolution, or legacy batch mapping."""
    from process.network_fhir_typed_predecessor_offices import resolve_predecessor_office_reuse

    address_source, roles = read_context.verified_office_inputs
    predecessor_reuse = (
        await resolve_predecessor_office_reuse(connection, recipes, inputs, approved, read_context, control_schema)
        if mode.allow_predecessor_reuse
        else None
    )
    stage_target = await _create_mapping_stage_target(connection, inputs, stage_id, read_context)
    membership_target = (
        (stage_target.membership_schema, stage_target.membership_target)
        if stage_target.membership_schema != "pg_temp"
        else stage_target.membership_target
    )
    carried_result = (
        await _try_predecessor_factored_carry(
            connection, recipes, inputs, approved, read_context, predecessor_reuse, stage_target, control_schema
        )
        if mode.allow_predecessor_reuse
        else None
    )
    if carried_result is not None:
        stage_target = replace(stage_target, interner=carried_result.interner, carried_result=carried_result)
        mappings = await _map_delta_with_carry(
            connection,
            inputs,
            carried_result,
            predecessor_reuse,
            address_source,
            roles,
            control_schema=control_schema,
            membership_target=membership_target,
        )
        return mappings, stage_target
    unified_mappings = await _try_execute_unified_mapping_batch(
        connection,
        inputs,
        address_source,
        control_schema=control_schema,
        membership_target=membership_target,
        interner=stage_target.interner,
        predecessor_reuse=predecessor_reuse,
    )
    if unified_mappings is not None:
        return unified_mappings, stage_target
    mappings = await map_typed_graph_batch(
        connection,
        inputs,
        address_source=address_source,
        runtime_roles=roles,
        control_schema=control_schema,
        membership_table=membership_target,
        factored_interner=stage_target.interner,
        **({"predecessor_reuse": predecessor_reuse} if predecessor_reuse is not None else {}),
    )
    return mappings, stage_target


async def _map_typed_recipes(
    connection, recipes, approved, stage_id, read_context, mode: _TypedStageMode, control_schema
):
    """Map typed FHIR recipes in one batch into either factored or flat temporary stage tables."""
    from process.network_factored_membership import copy_factored_sets_to_temp
    from process.registry_imported_catalog_bindings import drop_published_fhir_binding_slots

    inputs = await _collect_mapping_inputs(
        connection,
        recipes,
        approved,
        read_context,
        mode.source_reader,
        mode.retained_proofs,
        control_schema,
        allow_po_carry=mode.allow_predecessor_reuse,
    )
    batch_slots = [approval.catalog_slot for _stage, approval, _names in inputs if approval.catalog_slot is not None]
    try:
        mappings, stage_target = await _execute_typed_mapping_batch(
            connection, recipes, inputs, approved, stage_id, read_context, mode, control_schema
        )
    except BaseException:
        if batch_slots:
            await drop_published_fhir_binding_slots(connection, batch_slots, suppress_errors=True)
        raise
    if batch_slots:
        await drop_published_fhir_binding_slots(connection, batch_slots)
    if stage_target.interner is not None:
        await copy_factored_sets_to_temp(
            connection, stage_target.sets_target, stage_target.interner, schema_name=stage_target.membership_schema
        )
    contributions, derivations, generations = [], [], []
    for recipe, mapped in zip(recipes, mappings, strict=True):
        contribution, derivation = _typed_mapping_documents(recipe, mapped)
        contributions.append(contribution)
        derivations.append(derivation)
        generations.append(digest([contribution, derivation]))
    return (mappings, contributions, derivations, generations), stage_target


async def _has_retained_sample_coverage(
    connection, recipe, approved, control_schema, proof, *, catalog_bindings=None, catalog_slot=None
):
    """A widened approval requires fresh samples for previously uncovered Source networks."""
    if proof is None:
        return False
    if proof.semantic_receipt is None:
        return True
    from process.network_fhir_typed_mapping import _approved_graph_keys, typed_graph_bindings
    from process.registry_fhir_catalog_sources import fhir_catalog_source_generation

    descriptor = (
        catalog_slot.descriptor
        if catalog_slot is not None
        else await _catalog_descriptor(connection, recipe, approved, catalog_bindings, control_schema)
    )
    generation = (
        recipe.source_pin.catalog_generation
        if descriptor is recipe.source_pin.catalog_descriptor
        else fhir_catalog_source_generation(descriptor)
    )
    approval = TypedGraphApproval(
        approved,
        recipe.binding_coordinates,
        descriptor,
        catalog_bindings=catalog_bindings,
        catalog_slot=catalog_slot,
        catalog_generation=recipe.source_pin.catalog_generation,
    )
    bindings = await typed_graph_bindings(connection, approval, control_schema=control_schema)
    arguments = (approved.approved_revision, *recipe.binding_coordinates.sql_parameters, generation)
    from process.network_fhir_typed_contract import PLAN_TIER_CONTRACT

    current_keys = await _approved_graph_keys(
        connection,
        bindings,
        arguments,
        allow_empty=catalog_bindings is not None,
        plan_tiers=recipe.source_pin.capture["graph"]["contract"] == PLAN_TIER_CONTRACT,
    )
    sampled_keys = {network["network_source_key"] for network in proof.semantic_receipt["networks"]}
    return set(current_keys) <= sampled_keys


async def _catalog_descriptor(connection, recipe, approved, catalog_bindings, control_schema):
    """Pin a retained capture's mapping to the current catalog's descriptor for the same edition."""
    descriptor = recipe.source_pin.catalog_descriptor
    if catalog_bindings is None:
        return descriptor
    from process.registry_imported_catalog_bindings import current_catalog_descriptor

    return await current_catalog_descriptor(
        connection, catalog_bindings, approved, descriptor, control_schema=control_schema
    )


def _mapping_origin_source_id(mapping) -> str | None:
    document = getattr(getattr(mapping, "source_stage", None), "document", None)
    origin = document.get("origin") if isinstance(document, dict) else None
    source_id = origin.get("source_id") if isinstance(origin, dict) else None
    return source_id if isinstance(source_id, str) and source_id else None


def _binding_relation_groups(
    delta_mappings,
    *,
    carried_source_ids: frozenset[str],
    carried_temp_rel: str | None,
) -> tuple[list[str], tuple[tuple[str, ...], ...] | None]:
    """Group binding temp relations by source_id so only multi-endpoint source_ids pay GROUP BY cost."""
    if delta_mappings and all(
        getattr(mapping, "is_preconsolidated_bindings_shared", False) for mapping in delta_mappings
    ):
        delta_relations = [delta_mappings[0].relation("bindings")]
        all_relations = ([carried_temp_rel] if carried_temp_rel is not None else []) + delta_relations
        return all_relations, tuple((relation,) for relation in all_relations)
    delta_relations = list(dict.fromkeys(mapping.relation("bindings") for mapping in delta_mappings))
    all_relations = ([carried_temp_rel] if carried_temp_rel is not None else []) + delta_relations
    groups_by_sid: dict[str, list[str]] = {}
    has_complete_source_ids = True
    for mapping in delta_mappings:
        source_id = _mapping_origin_source_id(mapping)
        if source_id is None or source_id in carried_source_ids:
            has_complete_source_ids = False
            break
        rel = mapping.relation("bindings")
        group = groups_by_sid.setdefault(source_id, [])
        if rel not in group:
            group.append(rel)
    if not has_complete_source_ids:
        return all_relations, None
    groups: list[tuple[str, ...]] = []
    if carried_temp_rel is not None:
        groups.append((carried_temp_rel,))
    for group_rels in groups_by_sid.values():
        groups.append(tuple(group_rels))
    return all_relations, tuple(groups)


async def _fallback_temp_bindings(
    connection,
    binding_relations: list[str],
    prepopulated_scratch,
) -> str:
    fallback_relations = list(binding_relations)
    skip_truncate: frozenset[str] = frozenset()
    if prepopulated_scratch is not None:
        prepop_rel = prepopulated_scratch.relation_sql()
        fallback_relations = [prepop_rel, *fallback_relations]
        skip_truncate = frozenset({prepop_rel})
    return await _bindings(connection, fallback_relations, skip_truncate=skip_truncate)


def _preconsolidated_office_matches(
    mappings, delta_mappings, carried_result, *, recipe_hash, approved, address_source, roles
) -> TypedOfficeMatches | None:
    if carried_result is not None or not delta_mappings:
        return None
    shared_scratch = getattr(delta_mappings[0], "preconsolidated_binding_scratch", None)
    if shared_scratch is None or not all(
        getattr(mapping, "preconsolidated_binding_scratch", None) is shared_scratch for mapping in delta_mappings
    ):
        return None
    return TypedOfficeMatches(
        shared_scratch.table_name,
        recipe_hash,
        approved.generation_id,
        address_source,
        tuple(roles),
        tuple(mappings),
        binding_scratch=shared_scratch,
        carried_source_ids=frozenset(),
    )


@dataclass(frozen=True, slots=True)
class _OfficeMatchContext:
    recipe_hash: str
    approved: object
    address_source: object
    roles: tuple
    carried_source_ids: frozenset[str]


async def _fallback_typed_office_matches(
    connection, mappings, binding_relations: list[str], prepopulated_scratch, context: _OfficeMatchContext
) -> TypedOfficeMatches:
    from process.network_binding_scratch_parallel import drop_binding_scratch_in_tx

    name = await _fallback_temp_bindings(connection, binding_relations, prepopulated_scratch)
    if prepopulated_scratch is not None:
        await drop_binding_scratch_in_tx(
            connection,
            TypedOfficeMatches(
                name,
                context.recipe_hash,
                context.approved.generation_id,
                context.address_source,
                context.roles,
                tuple(mappings),
                binding_scratch=prepopulated_scratch,
            ),
        )
    return TypedOfficeMatches(
        name,
        context.recipe_hash,
        context.approved.generation_id,
        context.address_source,
        context.roles,
        tuple(mappings),
        carried_source_ids=context.carried_source_ids,
    )


async def _typed_office_matches(
    connection, mappings, recipe_hash, approved, address_source, roles, control_schema, *, carried_result=None
):
    """Consolidate per-source verified bindings into a scratch or pg_temp relation with exact collision checks."""
    from process.network_binding_scratch_parallel import build_scratch_typed_bindings

    delta_mappings = [mapping for mapping in mappings if not getattr(mapping, "is_carried_from_predecessor", False)]
    preconsolidated = _preconsolidated_office_matches(
        mappings,
        delta_mappings,
        carried_result,
        recipe_hash=recipe_hash,
        approved=approved,
        address_source=address_source,
        roles=roles,
    )
    if preconsolidated is not None:
        return preconsolidated
    carried_source_ids = carried_result.carried_source_ids if carried_result is not None else frozenset()
    prepopulated_scratch = carried_result.binding_scratch if carried_result is not None else None
    carried_temp_rel = carried_result.carried_bindings_relation if carried_result is not None else None
    binding_relations, relation_groups = _binding_relation_groups(
        delta_mappings,
        carried_source_ids=carried_source_ids,
        carried_temp_rel=None if prepopulated_scratch is not None else carried_temp_rel,
    )
    scratch = await build_scratch_typed_bindings(
        connection, binding_relations, relation_groups=relation_groups, prepopulated_scratch=prepopulated_scratch
    )
    if scratch is not None:
        return TypedOfficeMatches(
            scratch.table_name,
            recipe_hash,
            approved.generation_id,
            address_source,
            tuple(roles),
            tuple(mappings),
            binding_scratch=scratch,
            carried_source_ids=carried_source_ids,
        )
    match_context = _OfficeMatchContext(
        recipe_hash=recipe_hash,
        approved=approved,
        address_source=address_source,
        roles=tuple(roles),
        carried_source_ids=carried_source_ids,
    )
    return await _fallback_typed_office_matches(
        connection, mappings, binding_relations, prepopulated_scratch, match_context
    )


async def _typed_recipe_stage(
    connection, recipes, approved, stage_target: _MappingStageTarget | str, recipe_hash, mapped_outputs, matches
):
    table, sets_table, factored_scratch = (
        (stage_target, None, None)
        if isinstance(stage_target, str)
        else (stage_target.table, stage_target.sets_table, stage_target.factored_scratch)
    )
    mappings, contributions, derivations, generations = mapped_outputs
    mapped_rows = sum(contribution_document["counters"]["mapped_pair_rows"] for contribution_document in contributions)
    omitted = sum(
        contribution_document["counters"]["strict_pair_rows"] - contribution_document["counters"]["mapped_pair_rows"]
        for contribution_document in contributions
    )
    if not mappings:
        provider_rows = 0
    elif all(type(getattr(mapping, "provider_only_rows", None)) is int for mapping in mappings):
        provider_rows = sum(mapping.provider_only_rows for mapping in mappings)
    else:
        provider_count_arms = " UNION ALL ".join(
            "SELECT count(*)::bigint AS row_count FROM " + mapping.relation("provider_only") for mapping in mappings
        )
        provider_rows = await connection.fetchval(
            f"SELECT COALESCE(sum(row_count),0)::bigint FROM ({provider_count_arms}) provider_counts"
        )
    context_by_name = {
        key: mappings[0].metadata[key]
        for key in (
            "office_policy",
            "canonicalizer_version",
            "approved_revision",
            "approved_generation_sha256",
            "address_source",
        )
    }
    return RegistrySourceRecipeStage(
        table,
        mapped_rows,
        omitted,
        _source_stage_generation(recipe_hash, approved, generations, mapped_rows, omitted),
        source_generations=tuple(generations),
        provider_only_rows=provider_rows,
        contribution_receipts=tuple(contributions),
        contribution_revision=4,
        inventory=True,
        office_matches=matches,
        raw_source_generations=tuple(recipe.source_pin.generation_id for recipe in recipes),
        office_derivations=tuple(derivations),
        office_policy_context=context_by_name,
        factored_sets_table=sets_table,
        factored_scratch=factored_scratch,
    )


async def _stage_typed_source_recipes(
    connection, recipes, approved, *, request_id, control_schema, read_context, mode: _TypedStageMode
):
    """Stage complete typed recipes with membership, office and accounting data."""
    require(
        connection.is_in_transaction()
        and type(request_id) is UUID
        and recipes
        and all(type(recipe.source_pin) is PinnedTypedFHIRMembershipSource for recipe in recipes),
        "stage_scope",
    )
    require(
        type(read_context.verified_office_inputs) is tuple and len(read_context.verified_office_inputs) == 2,
        "office_inputs",
    )
    address_source, roles = read_context.verified_office_inputs
    recipes, recipe_hash = _source_stage_recipes(recipes, True)
    stage_id = uuid5(request_id, recipe_hash + ":" + approved.generation_id).hex
    from process.network_phase_transactions import phase_savepoint

    async with phase_savepoint(connection):
        mapped_outputs, stage_target = await _map_typed_recipes(
            connection, recipes, approved, stage_id, read_context, mode, control_schema
        )
        matches = await _typed_office_matches(
            connection,
            mapped_outputs[0],
            recipe_hash,
            approved,
            address_source,
            roles,
            control_schema,
            carried_result=stage_target.carried_result,
        )
        return await _typed_recipe_stage(
            connection, recipes, approved, stage_target, recipe_hash, mapped_outputs, matches
        )


async def _copy_legacy_bindings_into_stage(
    connection, legacy_stage, matches, scratch, target_schema: str, *, has_legacy_pages: bool
) -> None:
    from process.registry_source_office_custody import _copy_verified_binding_pages

    await _copy_verified_binding_pages(
        connection, legacy_stage.office_matches, matches.table_name, schema_name=target_schema
    )
    if has_legacy_pages and scratch is not None:
        scratch.needs_analyze = True
        scratch.has_untracked_writes = True


async def _copy_combined_stage(connection, typed_stage, legacy_stage, request_id, recipe_hash, approved):
    """Combine legacy stage memberships and bindings into the typed stage workspace."""
    from process.network_factored_membership import fold_flat_rows_into_factored_stage, is_factored_source_stage
    from process.registry_source_retention import registry_source_stage_projection

    matches = typed_stage.office_matches
    scratch = getattr(matches, "binding_scratch", None)
    target_schema = scratch.schema_name if scratch is not None else "pg_temp"
    has_legacy_pages = any(
        page_count for page_count, _expected in legacy_stage.office_matches.page_proofs_by_key.values()
    )
    if has_legacy_pages:
        await ensure_typed_office_bindings_pk(connection, typed_office_bindings_relation(matches))
    if legacy_stage.membership_rows == 0:
        await _copy_legacy_bindings_into_stage(
            connection, legacy_stage, matches, scratch, target_schema, has_legacy_pages=has_legacy_pages
        )
        return typed_stage.table_name
    if is_factored_source_stage(typed_stage):
        folded = await fold_flat_rows_into_factored_stage(
            connection,
            registry_source_stage_projection("pg_temp." + _identifier(legacy_stage.table_name)),
            typed_stage.table_name,
            typed_stage.factored_sets_table,
            stage=typed_stage,
        )
        require(folded == legacy_stage.membership_rows, "mixed_stage")
        await _copy_legacy_bindings_into_stage(
            connection, legacy_stage, matches, scratch, target_schema, has_legacy_pages=has_legacy_pages
        )
        return typed_stage.table_name
    name = "registry_source_page_" + uuid5(request_id, "mixed:" + recipe_hash + approved.generation_id).hex

    await connection.execute(
        "CREATE TEMP TABLE "
        + _identifier(name)
        + "(LIKE pg_temp."
        + _identifier(typed_stage.table_name)
        + " INCLUDING CONSTRAINTS)"
    )
    await connection.execute(
        "INSERT INTO pg_temp."
        + _identifier(name)
        + " "
        + typed_stage_projection(typed_stage)
        + " UNION ALL "
        + registry_source_stage_projection("pg_temp." + _identifier(legacy_stage.table_name))
    )
    await _copy_legacy_bindings_into_stage(
        connection, legacy_stage, matches, scratch, target_schema, has_legacy_pages=has_legacy_pages
    )
    return name


async def combine_typed_source_stages(
    connection, typed_stage, legacy_stage, *, request_id, recipes, approved, control_schema
):
    """Union typed and legacy mapped data while preserving contribution accounting."""
    require(
        is_typed_source_stage(typed_stage)
        and type(legacy_stage) is RegistrySourceRecipeStage
        and legacy_stage.office_matches is not None,
        "mixed_stage",
    )
    recipes, recipe_hash = _source_stage_recipes(recipes, True)
    matches = typed_stage.office_matches
    matches.require_ready(matches.address_source, approved)
    legacy_recipes = tuple(
        recipe for recipe in recipes if type(recipe.source_pin) is not PinnedTypedFHIRMembershipSource
    )
    _, legacy_recipe_hash = _source_stage_recipes(legacy_recipes, True)
    require(
        legacy_stage.office_matches.address_source == matches.address_source
        and legacy_stage.office_matches.approved_generation_id == approved.generation_id
        and legacy_stage.office_matches.recipe_sha256 == legacy_recipe_hash,
        "office_context",
    )
    name = await _copy_combined_stage(connection, typed_stage, legacy_stage, request_id, recipe_hash, approved)
    combined = replace(
        matches, recipe_sha256=recipe_hash, legacy_stages=(legacy_stage,), child_stages=(typed_stage, legacy_stage)
    )
    mapped, omitted = (
        typed_stage.membership_rows + legacy_stage.membership_rows,
        typed_stage.omitted_rows + legacy_stage.omitted_rows,
    )
    generations = typed_stage.source_generations + legacy_stage.source_generations
    return replace(
        typed_stage,
        table_name=name,
        membership_rows=mapped,
        omitted_rows=omitted,
        generation_sha256=_source_stage_generation(recipe_hash, approved, generations, mapped, omitted),
        source_generations=generations,
        raw_source_rows=legacy_stage.raw_source_rows,
        accepted_raw_source_rows=legacy_stage.accepted_raw_source_rows,
        omitted_raw_source_rows=legacy_stage.omitted_raw_source_rows,
        provider_only_rows=typed_stage.provider_only_rows + legacy_stage.provider_only_rows,
        contribution_table_name=legacy_stage.contribution_table_name,
        contribution_receipts=typed_stage.contribution_receipts + legacy_stage.contribution_receipts,
        own_fact_rows=legacy_stage.own_fact_rows,
        reused_fact_rows=legacy_stage.reused_fact_rows,
        copied_reused_fact_rows=legacy_stage.copied_reused_fact_rows,
        office_derivations=typed_stage.office_derivations + legacy_stage.office_derivations,
        office_matches=combined,
        raw_source_generations=typed_stage.raw_source_generations + legacy_stage.raw_source_generations,
    )


async def _timed_execute(connection, label: str, sql: str) -> None:
    """Execute one SQL statement and record its monotonic elapsed seconds under a fixed label."""
    from process.registry_network_import_progress import log_substep_elapsed

    started = time.monotonic()
    await connection.execute(sql)
    log_substep_elapsed(label, time.monotonic() - started)


async def _copy_typed_offices_fresh_target(
    connection, target_relation: str, source_relation: str, columns: str
) -> None:
    from process.network_phase_transactions import build_settings_scope

    await connection.execute(
        f"CREATE TABLE {target_relation}("
        "provider_system text NOT NULL,provider_id text NOT NULL,location_id uuid NOT NULL,"
        "location_key varchar(64) NOT NULL,entity_type text NOT NULL,entity_id text NOT NULL)"
        " WITH (autovacuum_enabled = false)"
    )
    async with build_settings_scope(connection):
        await _timed_execute(
            connection, "bindings_insert", f"INSERT INTO {target_relation} SELECT {columns} FROM {source_relation}"
        )
        await _timed_execute(
            connection,
            "bindings_pk",
            f"ALTER TABLE {target_relation} ADD PRIMARY KEY(provider_system,provider_id,location_id)",
        )
        await _timed_execute(
            connection,
            "bindings_loc_idx",
            f"CREATE INDEX typed_office_location_idx ON {target_relation}(location_key,provider_system,provider_id)",
        )
        await _timed_execute(connection, "bindings_analyze", "ANALYZE " + target_relation)


async def _copy_typed_offices(connection, copy_target, stage):
    """Copy or atomically adopt staged office bindings into the candidate schema with serving indexes."""
    from process.network_binding_scratch_parallel import (
        drop_binding_scratch_in_tx,
        has_adopted_scratch_typed_bindings,
    )
    from process.network_initial_source_office_bindings import _copy_bindings
    from process.network_phase_transactions import build_settings_scope
    from process.registry_network_import_progress import log_substep_elapsed

    target_relation = _identifier(copy_target.schema_name) + ".provider_location_binding"
    index = _identifier(copy_target.schema_name) + ".typed_office_location_idx"
    has_existing_target = await connection.fetchval("SELECT to_regclass($1) IS NOT NULL", target_relation)
    if not has_existing_target and await has_adopted_scratch_typed_bindings(
        connection, copy_target, stage.office_matches
    ):
        return
    source_relation = typed_office_bindings_relation(stage.office_matches)
    columns = ",".join(BINDING_COLUMNS)
    if not has_existing_target:
        await _copy_typed_offices_fresh_target(connection, target_relation, source_relation, columns)
        await drop_binding_scratch_in_tx(connection, stage.office_matches)
        return
    await _copy_bindings(connection, copy_target, ())
    async with build_settings_scope(connection):
        started = time.monotonic()
        require(
            not await connection.fetchval(
                "SELECT EXISTS(SELECT FROM "
                + source_relation
                + " a JOIN "
                + target_relation
                + " b USING(provider_system,provider_id,location_id) WHERE ROW(a.location_key,a.entity_type,a.entity_id) IS DISTINCT FROM ROW(b.location_key,b.entity_type,b.entity_id))"
            ),
            "office_collision",
        )
        log_substep_elapsed("bindings_collision_check", time.monotonic() - started)
        await _timed_execute(
            connection,
            "bindings_insert",
            f"INSERT INTO {target_relation} SELECT {columns} FROM {source_relation} ON CONFLICT DO NOTHING",
        )
        if await connection.fetchval("SELECT to_regclass($1)", index) is None:
            await _timed_execute(
                connection,
                "bindings_loc_idx",
                f"CREATE INDEX typed_office_location_idx ON {target_relation}"
                "(location_key,provider_system,provider_id)",
            )
        await _timed_execute(connection, "bindings_analyze", "ANALYZE " + target_relation)
    await drop_binding_scratch_in_tx(connection, stage.office_matches)


async def record_typed_source_offices(
    connection, copy_target, recipes, approved, address_source, runtime_roles, stage, *, control_schema=None
):
    """Copy office bindings and record the complete logical inventory summary."""
    from process.network_membership_candidate_lifecycle import _control_namespace, _locked_candidate, _require_open
    from process.registry_initial_source_composition import SUMMARY_KEY, _is_receipt_match, _report
    from process.registry_source_inventory_preparation import prepare_source_inventory
    from process.registry_source_inventory_reference import verify_source_recipe_metadata
    from process.registry_typed_source_metadata import typed_office_summary

    await verify_typed_stage_offices(connection, stage, address_source, runtime_roles, approved, control_schema)
    candidate = await _locked_candidate(connection, copy_target, _control_namespace(control_schema))
    _require_open(candidate)
    reference, _ = prepare_source_inventory(recipes, stage.contribution_receipts, stage.office_derivations)
    require(reference == verify_source_recipe_metadata(candidate).inventory, "office_inventory")
    receipt = typed_office_summary(
        reference.root, sorted(stage.office_derivations, key=lambda item: item["recipe_sha256"])
    )
    require(_is_receipt_match(candidate, receipt, None), "office_summary")
    await _copy_typed_offices(connection, copy_target, stage)
    report = _report(candidate)
    require(SUMMARY_KEY not in report or report[SUMMARY_KEY] == receipt, "office_summary")
    if SUMMARY_KEY not in report:
        await connection.execute(
            "UPDATE "
            + _control_namespace(control_schema)
            + ".network_membership_candidate SET validation_json=jsonb_set(coalesce(validation_json,'{}'::jsonb),ARRAY[$2::text],$3::jsonb) WHERE candidate_id=$1",
            UUID(copy_target.candidate_id),
            SUMMARY_KEY,
            json.dumps(receipt),
        )
    return receipt


async def rebind_typed_producer_stage(connection, stage, *, catalog_bindings=None):
    """Reopen frozen editions used by the mapped workspace in the copy transaction."""
    from process.network_fhir_typed_capture import (
        TypedGraphRead,
        load_typed_graph_capture,
        require_frozen_typed_capture,
    )

    require(is_typed_source_stage(stage), "stage_kind")
    require(connection.is_in_transaction(), "transaction_required")
    for mapping in stage.office_matches.mappings:
        source_read = mapping.source_stage
        require(type(source_read) is TypedGraphRead, "producer_rebind")
        source_read.require_ready()
        if catalog_bindings is not None and catalog_bindings.prepared_inventory_token is not None:
            await require_frozen_typed_capture(connection, source_read.capture, source_read.anchor)
        else:
            mapping.source_stage = await load_typed_graph_capture(
                connection, source_read.capture, expected_anchor=source_read.anchor
            )
        mapping.require_ready()


async def drop_typed_source_stage(connection, stage):
    """Drop only temporary relations and unadopted scratch owned by this typed stage and its children."""
    from process.network_binding_scratch_parallel import drop_binding_scratch_in_tx
    from process.network_factored_stage_scratch import drop_factored_stage_scratch_in_tx

    require(is_typed_source_stage(stage), "stage_kind")
    matches = stage.office_matches
    names = set()
    if getattr(stage, "factored_scratch", None) is None:
        names.add(stage.table_name)
        if stage.factored_sets_table:
            names.add(stage.factored_sets_table)
    if getattr(matches, "binding_scratch", None) is None:
        names.add(matches.table_name)
    for mapped in matches.mappings:
        has_scratch_membership = getattr(mapped, "membership_schema", "pg_temp") != "pg_temp"
        for kind, table_name in mapped.table_names.items():
            if kind == "memberships" and has_scratch_membership:
                continue
            names.add(table_name)
    for child in matches.child_stages:
        if getattr(child, "factored_scratch", None) is None:
            names.add(child.table_name)
            if getattr(child, "factored_sets_table", None):
                names.add(child.factored_sets_table)
        if child.contribution_table_name:
            names.add(child.contribution_table_name)
        if child.office_matches is not None and getattr(child.office_matches, "binding_scratch", None) is None:
            names.add(child.office_matches.table_name)
    sorted_names = sorted(names)
    for start in range(0, len(sorted_names), 64):
        drop_clauses = ",".join("pg_temp." + _identifier(name) for name in sorted_names[start : start + 64])
        await connection.execute("DROP TABLE IF EXISTS " + drop_clauses)
    await drop_binding_scratch_in_tx(connection, matches)
    await drop_factored_stage_scratch_in_tx(connection, stage)
    for child in matches.child_stages:
        if child.office_matches is not None:
            await drop_binding_scratch_in_tx(connection, child.office_matches)
        await drop_factored_stage_scratch_in_tx(connection, child)
