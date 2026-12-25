# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Prove whole-network FHIR absence against an authenticated predecessor vector.

Only temporary native stages contain selected identities. Counts and ordered
digests bind them to the independently sealed candidate; receipts select no rows.
"""

import hashlib
import json
import re
from dataclasses import asdict, dataclass, replace
from typing import NamedTuple
from uuid import UUID, uuid4, uuid5

from db.plan_release_storage import storage_identifier, storage_relation
from process.network_address_projection import (
    NetworkAddressProjectionError,
    copy_network_address_projection_rows,
    retained_address_copy_columns,
    retained_address_payload,
)
from process.network_approved_membership_source import pin_retained_approved_membership_source
from process.network_approved_source_bindings import require_retained_approved_network_source_bindings
from process.network_fhir_membership_source import PinnedFHIRMembershipSource, fhir_physical_source
from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
from process.network_serving_read import resolve_network_serving_manifest
from process.registry_source_observation_store import source_observation_namespace
from process.registry_source_recipe_composition import (
    SourceRecipeReadContext,
    require_registry_source_recipe_custody,
)
from process.registry_source_recipe_store import (
    RECIPE_DIGEST_KEY,
    canonical_registry_source_recipes,
    resolve_retained_registry_source_recipes,
    verify_registry_source_recipes,
)

SUMMARY_KEY = "registry_fhir_serving_preservation"
_DIGESTS = {
    "predecessor_manifest_sha256",
    "previous_recipes_sha256",
    "current_recipes_sha256",
    "coverage_sha256",
    "missing_networks_sha256",
    "membership_sha256",
    "bindings_sha256",
    "addresses_sha256",
    "operation_sha256",
}
_COUNTS = {"approved_revision", "expected_head", "missing_networks", "carried_rows", "binding_rows", "address_rows"}
_FIELDS = (
    _DIGESTS
    | _COUNTS
    | {"component", "revision", "predecessor_generation", "predecessor_candidate_id", "request_id", "operation"}
)
_ROOT_FIELDS = {"previous_recipe_root", "current_recipe_root"}


class FHIRServingPreservationError(ValueError):
    """The complete retained identity or whole-network carry cannot be proved."""


def _fail(reason):
    raise FHIRServingPreservationError("registry_fhir_serving_preservation_" + reason)


def _canonical(document):
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def validate_fhir_serving_preservation(receipt):
    """Validate the compact closed receipt without treating it as row authority."""
    if type(receipt) is not dict:
        _fail("receipt_invalid")
    revision = receipt.get("revision")
    if (
        type(revision) is not int
        or revision not in (1, 2)
        or set(receipt) != _FIELDS | (_ROOT_FIELDS if revision == 2 else set())
    ):
        _fail("receipt_invalid")
    if receipt["component"] != SUMMARY_KEY:
        _fail("receipt_invalid")
    if revision == 2:
        _validate_recipe_roots(receipt)
    if any(type(receipt[key]) is not str or re.fullmatch("[0-9a-f]{64}", receipt[key]) is None for key in _DIGESTS):
        _fail("receipt_invalid")
    if any(type(receipt[key]) is not int or not 0 <= receipt[key] < 2**63 for key in _COUNTS):
        _fail("receipt_invalid")
    if type(receipt["predecessor_generation"]) is not int or not 0 < receipt["predecessor_generation"] < 2**63:
        _fail("receipt_invalid")
    try:
        for field in ("predecessor_candidate_id", "request_id"):
            identity = receipt[field]
            if type(identity) is not str or str(UUID(identity)) != identity or not UUID(identity).int:
                _fail("receipt_invalid")
    except ValueError, TypeError, AttributeError:
        _fail("receipt_invalid")
    if (receipt["missing_networks"] == 0) != (receipt["carried_rows"] == 0):
        _fail("receipt_invalid")
    if type(receipt["operation"]) is not str or receipt["operation"] not in {"forward", "source_rollback"}:
        _fail("receipt_invalid")
    if (
        not receipt["expected_head"]
        or not 0 <= receipt["address_rows"] <= receipt["binding_rows"] <= receipt["carried_rows"]
    ):
        _fail("receipt_invalid")
    if receipt["operation"] == "forward" and (
        receipt["predecessor_generation"] != receipt["expected_head"]
        or receipt["operation_sha256"] != hashlib.sha256(b"forward").hexdigest()
    ):
        _fail("receipt_invalid")
    if len(_canonical(receipt).encode()) > 4096:
        _fail("receipt_invalid")
    return dict(receipt)


def _validate_recipe_roots(receipt):
    """Revision two explicitly commits complete bounded recipe-only inventories."""
    from process.registry_source_inventory_contract import SourceInventoryRoot

    try:
        for side in ("previous", "current"):
            root = SourceInventoryRoot(**receipt[side + "_recipe_root"])
            if (
                root.contribution_count
                or root.derivation_count
                or root.recipes_sha256 != receipt[side + "_recipes_sha256"]
            ):
                raise ValueError
    except ValueError, TypeError, KeyError:
        _fail("receipt_invalid")


def fhir_serving_preservation_sha256(receipt):
    """Hash the canonical closed receipt, never a caller-supplied ID collection."""
    return hashlib.sha256(_canonical(validate_fhir_serving_preservation(receipt)).encode()).hexdigest()


def verify_fhir_serving_preservation(candidate):
    """Require paired immutable scope and report fields, including zero carry."""
    report, generations = candidate.get("validation_json") or {}, candidate["source_generations"]
    report = json.loads(report) if type(report) is str else report
    generations = json.loads(generations) if type(generations) is str else generations
    if type(report) is not dict or type(generations) is not dict:
        _fail("receipt_invalid")
    if SUMMARY_KEY not in report and SUMMARY_KEY not in generations:
        return None
    receipt = validate_fhir_serving_preservation(report.get(SUMMARY_KEY))
    if (
        generations.get(SUMMARY_KEY) != fhir_serving_preservation_sha256(receipt)
        or receipt["approved_revision"] != candidate["approved_custom_revision"]
    ):
        _fail("receipt_invalid")
    if receipt["revision"] == 2:
        from process.registry_source_inventory_reference import verify_source_recipe_metadata

        metadata = verify_source_recipe_metadata(candidate)
        root = receipt["current_recipe_root"]
        if metadata.inventory is None or (root["entry_count"], root["recipes_sha256"]) != (
            metadata.recipe_count,
            metadata.recipes_sha256,
        ):
            _fail("receipt_invalid")
    return receipt


def _family(recipe):
    coordinates = recipe.binding_coordinates
    return coordinates.source_system, coordinates.source_id, coordinates.dataset_schema, coordinates.producer_id


def _slot(recipe):
    source = recipe.source_pin
    if type(source) is PinnedTypedFHIRMembershipSource:
        return (*_family(recipe), source.capture["graph"]["origin"]["endpoint_id"], None)
    capture = source.retained_capture
    # Reviewed products/captures keep their exact pinned-capture semantics.
    return (*_family(recipe), source.endpoint_id, None if capture is None else str(capture.capture_id))


def _physical_slot(recipe):
    slot = _slot(recipe)
    return (*slot[:3], slot[4])


def _recipe_commitment(recipes, inventory):
    if type(inventory) is not bool:
        _fail("receipt_invalid")
    if not inventory:
        return hashlib.sha256(canonical_registry_source_recipes(recipes).encode()).hexdigest(), None
    from process.registry_source_inventory_preparation import SourceInventoryPreparation

    root = SourceInventoryPreparation(recipes).recipe_root
    return root.recipes_sha256, asdict(root)


def _fhir_recipes(recipes, *, inventory=False):
    selected_recipes = tuple(
        recipe
        for recipe in recipes
        if type(recipe.source_pin) in (PinnedFHIRMembershipSource, PinnedTypedFHIRMembershipSource)
    )
    return (
        _recipe_commitment(selected_recipes, True)[0]
        if inventory
        else canonical_registry_source_recipes(selected_recipes)
    )


def fhir_vector_succession(previous, current):
    """Conserve every protected physical endpoint; other families retain their own authority."""
    previous_by_slot = {
        _slot(recipe): recipe
        for recipe in previous
        if type(recipe.source_pin) in (PinnedFHIRMembershipSource, PinnedTypedFHIRMembershipSource)
    }
    current_by_slot = {
        _slot(recipe): recipe
        for recipe in current
        if type(recipe.source_pin) in (PinnedFHIRMembershipSource, PinnedTypedFHIRMembershipSource)
    }
    if len(previous_by_slot) != sum(
        type(recipe.source_pin) in (PinnedFHIRMembershipSource, PinnedTypedFHIRMembershipSource) for recipe in previous
    ) or len(current_by_slot) != sum(
        type(recipe.source_pin) in (PinnedFHIRMembershipSource, PinnedTypedFHIRMembershipSource) for recipe in current
    ):
        _fail("vector_incomplete")
    pairs = []
    for slot, recipe in previous_by_slot.items():
        successor = current_by_slot.get(slot)
        if successor is None:
            # A new native typed catalog can replace old capture/producer editions,
            # but never another physical Source, schema or endpoint.
            matches = [
                candidate
                for candidate in current_by_slot.values()
                if type(candidate.source_pin) is PinnedTypedFHIRMembershipSource
                and _physical_slot(candidate) == _physical_slot(recipe)
            ]
            if len(matches) != 1:
                _fail("vector_incomplete")
            successor = matches[0]
        pairs.append((recipe, successor))
    return tuple(pairs)


def require_fhir_source_event_delta(previous, current, assertion, *, inventory=False):
    """Derive the actual vector delta; a checkpoint's shape or digest is insufficient."""
    pairs = fhir_vector_succession(previous, current)
    changed_recipes = [
        (old, new)
        for old, new in pairs
        if canonical_registry_source_recipes((old,)) != canonical_registry_source_recipes((new,))
    ]
    if assertion is None:
        return
    if assertion["kind"] != "cms":
        if changed_recipes:
            _fail("event_delta")
        return
    checkpoint = assertion["checkpoint"]
    if len(changed_recipes) != 1:
        _fail("event_delta")
    old, new = changed_recipes[0]
    if (checkpoint["replaced_coordinates"], checkpoint["coordinates"], checkpoint["recipe_sha256"]) != (
        asdict(old.binding_coordinates),
        asdict(new.binding_coordinates),
        hashlib.sha256(canonical_registry_source_recipes((new,)).encode()).hexdigest(),
    ):
        _fail("event_delta")
    previous_remaining_recipes = tuple(recipe for recipe in previous if recipe != old)
    current_remaining_recipes = tuple(recipe for recipe in current if recipe != new)
    if _recipe_commitment(previous_remaining_recipes, inventory) != _recipe_commitment(
        current_remaining_recipes, inventory
    ):
        _fail("event_delta")


async def _ordered_digest(connection, query, arguments=(), *, digest=None):
    """Stream fixed-size native row hashes; neither complete rows nor ID sets are collected."""
    digest, count = hashlib.sha256() if digest is None else digest, 0
    native = (
        "SELECT octet_length(document)::bigint,sha256(convert_to(document,'UTF8')) "
        f"FROM ({query}) ordered_rows(document)"
    )
    async for row in connection.cursor(native, *arguments, prefetch=1000):
        digest.update(row[0].to_bytes(8, "big"))
        digest.update(row[1])
        count += 1
    return count, digest.hexdigest()


@dataclass(frozen=True)
class FHIRServingPreservation:
    predecessor: object
    network_table: str
    membership_query: str
    binding_query: str
    address_query: str
    receipt: dict
    address_arguments: tuple = ()
    temporary_tables: tuple = ()


class _IdentityTables(NamedTuple):
    inventory: str
    coverage: str
    subjects: str
    current_subjects: str
    reviewed_subjects: str
    missing: str


class _PreviousSelection(NamedTuple):
    namespace: str
    raw: str
    effective: str
    ambiguous: str
    prior_missing: str


async def append_fhir_preservation_memberships(connection, stage, preservation):
    """Append only selected prior raw facts; keep current extraction accounting separate."""
    if preservation is None:
        return stage
    table = "pg_temp." + storage_identifier(stage.table_name)
    from process.registry_typed_source_stage import MEMBER_COLUMNS, is_typed_source_stage

    if is_typed_source_stage(stage):
        await connection.execute(f"INSERT INTO {table}({','.join(MEMBER_COLUMNS)}) {preservation.membership_query}")
    else:
        await connection.execute(f"""INSERT INTO {table}(ordinal,input_json)
          SELECT {stage.membership_rows}+row_number() OVER(ORDER BY to_jsonb(row)::text COLLATE "C"),
            to_jsonb(row)::text FROM ({preservation.membership_query}) row""")
    count = await connection.fetchval(f"SELECT count(*) FROM {table}")
    if count != stage.membership_rows + preservation.receipt["carried_rows"]:
        _fail("membership_accounting")
    generation = hashlib.sha256(
        _canonical([stage.generation_sha256, fhir_serving_preservation_sha256(preservation.receipt)]).encode()
    ).hexdigest()
    return replace(
        stage, membership_rows=count, generation_sha256=generation, selected_stage=stage, preservation=preservation
    )


async def _coverage(
    connection, recipes, approved, control_schema, side, inventory, coverage, *, source_witness_runtime=None
):
    """Authenticate complete native families before any membership eligibility filter."""
    for recipe in recipes:
        if type(recipe.source_pin) is PinnedTypedFHIRMembershipSource:
            await _typed_coverage(
                connection, recipe, approved, control_schema, side, inventory, coverage, source_witness_runtime
            )
            continue
        if type(recipe.source_pin) is not PinnedFHIRMembershipSource:
            continue
        if side == "previous" and recipe.source_pin.source_witness_capture is not None:
            from process.registry_source_recipe_composition import require_source_witness_read

            # _preservation_baseline authenticates the prior manifest and its exact retained approval.
            await require_source_witness_read(
                connection, recipe, approved, control_schema, source_witness_runtime, retained_approval=True
            )
        else:
            await require_registry_source_recipe_custody(
                connection,
                recipe,
                approved,
                control_schema,
                **({"source_witness_runtime": source_witness_runtime} if source_witness_runtime is not None else {}),
            )
        await require_retained_approved_network_source_bindings(
            connection, approved, recipe.binding_coordinates, control_schema=control_schema
        )
        source_pin, coordinates = recipe.source_pin, recipe.binding_coordinates
        slot = _canonical(_slot(recipe))
        await connection.execute(
            f"INSERT INTO {inventory}(side,slot,family,coordinates,endpoint) VALUES($1,$2,$3::jsonb,$4::jsonb,$5)",
            side,
            slot,
            _canonical(_family(recipe)),
            _canonical(coordinates.sql_parameters),
            source_pin.endpoint_id,
        )
        relation = storage_identifier(source_pin.read_schema_name) + ".provider_directory_dataset_resource"
        await connection.execute(f"LOCK TABLE {relation} IN ACCESS SHARE MODE NOWAIT")
        await connection.execute(
            f"INSERT INTO {coverage} SELECT $1,$2,resource_id,payload_hash FROM {relation} "
            "WHERE dataset_id=$3 AND resource_type='Organization'",
            side,
            slot,
            fhir_physical_source(source_pin).dataset_id,
        )
    if await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {coverage} WHERE organization_id !~ '^[A-Za-z0-9.-]{{1,64}}$' "
        "OR payload_hash !~ '^[0-9a-f]{64}$')"
    ):
        _fail("coverage_invalid")


async def _typed_coverage(connection, recipe, approved, control_schema, side, inventory, coverage, runtime):
    """Derive whole-network absence from the retained edition's content-checked cells."""
    from process.registry_source_recipe_composition import load_typed_source_read

    stage = await load_typed_source_read(
        connection, recipe, approved, control_schema, runtime, retained_approval=side == "previous"
    )
    slot = _canonical(_slot(recipe))
    await connection.execute(
        f"INSERT INTO {inventory}(side,slot,family,coordinates,endpoint) VALUES($1,$2,$3::jsonb,$4::jsonb,$5)",
        side,
        slot,
        _canonical(_family(recipe)),
        _canonical(recipe.binding_coordinates.sql_parameters),
        recipe.source_pin.capture["graph"]["origin"]["endpoint_id"],
    )
    stage_names = getattr(stage, "names", getattr(getattr(stage, "stage", None), "names", {}))
    if "organizations" in stage_names:
        await connection.execute(
            f"INSERT INTO {coverage} SELECT $1,$2,resource_id,payload_sha256 FROM {stage.relation('organizations')}",
            side,
            slot,
        )
    else:
        await connection.execute(
            f"INSERT INTO {coverage} SELECT $1,$2,resource_id,payload_sha256 FROM {stage.relation('cells')} "
            "WHERE resource_type='Organization'",
            side,
            slot,
        )


async def _carried_typed_stage(connection, preservation, recipes, candidate, control_schema, runtime):
    """Rebuild previous typed recipes using their original approved and named address inputs."""
    from process.network_address_projection import PinnedAddressSource
    from process.network_phase_transactions import held_phase
    from process.registry_typed_source_stage import stage_typed_source_recipes

    approved = await pin_retained_approved_membership_source(
        connection,
        approved_revision=preservation.predecessor.approved_custom_revision,
        control_schema=control_schema,
    )
    report = candidate["validation_json"]
    report = json.loads(report) if type(report) is str else report
    address = PinnedAddressSource(**report["address_source"])
    with held_phase(connection):
        stage = await stage_typed_source_recipes(
            connection,
            recipes,
            approved,
            request_id=uuid4(),
            control_schema=control_schema,
            read_context=SourceRecipeReadContext(verified_office_inputs=(address, ()), source_witness_runtime=runtime),
        )
    return stage, approved


async def _carried_typed_mapping_parity(connection, preservation, stage, approved, control_schema):
    """Compare every carried membership and office field with independently rederived rows."""
    import asyncpg

    from process.network_fhir_typed_mapping import BINDING_COLUMNS, MEMBER_COLUMNS
    from process.registry_source_retention import resolve_retained_source
    from process.registry_typed_membership_parity import has_multiset_difference

    namespace = storage_identifier(preservation.predecessor.schema_name)
    if isinstance(connection, asyncpg.Connection):
        source_sql, _ = await resolve_retained_source(connection, preservation.predecessor.schema_name)
        if source_sql is None:
            _fail("baseline_unavailable")
    else:
        source_sql = f"{namespace}.network_membership_source"
    members = ",".join("m." + field for field in MEMBER_COLUMNS)
    selected = preservation.network_table
    expected = (
        f"SELECT {members} FROM pg_temp.{storage_identifier(stage.table_name)} m JOIN {selected} USING(network_id)"
    )
    actual = f"SELECT {members} FROM {source_sql} m JOIN {selected} USING(network_id)"
    if await has_multiset_difference(connection, actual, expected):
        _fail("carried_typed_membership_parity")
    from process.registry_typed_source_stage import typed_office_bindings_relation

    bindings = ",".join("b." + field for field in BINDING_COLUMNS)
    keys = f"EXISTS(SELECT FROM ({expected}) m WHERE (m.provider_system,m.provider_id,m.location_id)=(b.provider_system,b.provider_id,b.location_id))"
    mapped = f"SELECT {bindings} FROM {typed_office_bindings_relation(stage.office_matches)} b WHERE {keys}"
    _, expected_bindings = _effective_carry_queries(
        replace(preservation, binding_query=mapped), (approved.approved_revision, control_schema)
    )
    actual_bindings = f"SELECT {bindings} FROM {namespace}.provider_location_binding b WHERE {keys}"
    if await connection.fetchval(
        f"WITH expected AS MATERIALIZED ({expected_bindings}), actual AS MATERIALIZED ({actual_bindings}) "
        "SELECT EXISTS((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
        "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))"
    ):
        _fail("carried_typed_office_parity")


async def has_fresh_carried_typed_data(connection, preservation, *, control_schema, source_witness_runtime=None):
    """Freshly validate retained typed data when its published report predates final data evidence."""
    if preservation is None or not preservation.receipt["carried_rows"]:
        return False
    from process.network_source_contribution_custody import _cleanup_independent_source_stage
    from process.registry_source_contribution_artifacts import (
        _published_artifact_candidates,
        load_published_artifact_validation,
    )

    predecessor = preservation.predecessor
    candidates = await _published_artifact_candidates(connection, control_schema, {predecessor.candidate_id})
    candidate = candidates[predecessor.candidate_id]
    evidence = await load_published_artifact_validation(connection, candidate, control_schema)
    if evidence["validation"] is not None:
        return False
    previous = await resolve_retained_registry_source_recipes(connection, predecessor, control_schema=control_schema)
    recipes = tuple(recipe for recipe in previous if type(recipe.source_pin) is PinnedTypedFHIRMembershipSource)
    ordinary_recipes = tuple(recipe for recipe in previous if type(recipe.source_pin) is PinnedFHIRMembershipSource)
    # Ordinary FHIR recipes stored before the upgrade replay through the previous-side coverage read.
    validated_recipes = ordinary_recipes if ordinary_recipes and not recipes else recipes
    if not validated_recipes or len(preservation.temporary_tables) != len(_IdentityTables._fields):
        _fail("carried_source_validation_required")
    subjects = _IdentityTables(*preservation.temporary_tables).subjects
    if await connection.fetchval(
        f"SELECT EXISTS(SELECT FROM {preservation.network_table} ids WHERE NOT EXISTS "
        f"(SELECT FROM {subjects} s WHERE s.network_id=ids.network_id AND s.supported AND s.slot=ANY($1::text[])))",
        [_canonical(_slot(recipe)) for recipe in validated_recipes],
    ):
        _fail("carried_source_validation_required")
    if not recipes:
        return True
    stage, approved = await _carried_typed_stage(
        connection, preservation, recipes, candidate, control_schema, source_witness_runtime
    )
    primary = None
    try:
        await _carried_typed_mapping_parity(connection, preservation, stage, approved, control_schema)
    except BaseException as error:
        primary = error
        raise
    finally:
        await _cleanup_independent_source_stage(connection, stage, primary)
    return True


async def _subjects(connection, inventory, control, revision, destination, side, *, historical=False):
    """Resolve immutable approved subjects; distinguish all families and product scopes."""
    await connection.execute(
        f"""INSERT INTO {destination}
      SELECT DISTINCT (b.record_json->>'network_id')::integer,i.slot,b.record_json->>'source_key',
        b.record_json->>'source_system'='fhir'
          AND b.record_json->'source_scope_json' ? 'organization_id'
          AND b.record_json->>'source_key'=b.record_json->'source_scope_json'->>'organization_id' AS supported
      FROM {control}.registry_approved_record b LEFT JOIN LATERAL (
        SELECT exact.slot FROM {inventory} exact WHERE exact.side=$2
          AND exact.coordinates=jsonb_build_array(b.record_json->>'source_system',b.record_json->>'source_id',
            b.record_json->>'dataset_schema',b.record_json->>'dataset_id',
            b.record_json->>'producer_id',b.record_json->>'edition_id')
        UNION ALL
        SELECT family.slot FROM {inventory} family WHERE $3::boolean AND family.side=$2
          AND family.family=jsonb_build_array(b.record_json->>'source_system',b.record_json->>'source_id',
            b.record_json->>'dataset_schema',b.record_json->>'producer_id')
          AND (SELECT count(*) FROM {inventory} same WHERE same.side=$2 AND same.family=family.family)=1
          AND NOT EXISTS(SELECT FROM {inventory} exact WHERE exact.side=$2
            AND exact.coordinates=jsonb_build_array(b.record_json->>'source_system',b.record_json->>'source_id',
              b.record_json->>'dataset_schema',b.record_json->>'dataset_id',
              b.record_json->>'producer_id',b.record_json->>'edition_id'))
      ) i ON true
      WHERE b.approved_revision=$1 AND b.record_kind='network_binding'
        AND b.record_json->'archived'='false'::jsonb""",
        revision,
        side,
        historical,
    )


async def _preservation_baseline(
    connection, predecessor, recipes, request_id, expected_head, approved_revision, control_schema, *, inventory=False
):
    """Authenticate the exact predecessor, operation and retained approved pins."""
    if predecessor is None or RECIPE_DIGEST_KEY not in predecessor.source_generations:
        return None
    actual = await resolve_network_serving_manifest(
        connection, generation_id=predecessor.generation_id, control_schema=control_schema
    )
    if actual != predecessor:
        _fail("predecessor_changed")
    _require_predecessor_manifest(actual, predecessor)
    from process.registry_publication_queue import require_registry_source_rollback_composition

    operation_sha256 = await require_registry_source_rollback_composition(
        connection,
        request_id,
        predecessor,
        approved_revision,
        expected_head,
        control_schema=control_schema,
    )
    previous = await resolve_retained_registry_source_recipes(connection, predecessor, control_schema=control_schema)
    if not any(
        type(recipe.source_pin) in (PinnedFHIRMembershipSource, PinnedTypedFHIRMembershipSource) for recipe in previous
    ):
        return None
    fhir_vector_succession(previous, recipes)
    candidate = await connection.fetchrow(
        f"SELECT * FROM {source_observation_namespace(control_schema)}.network_membership_candidate WHERE candidate_id=$1",
        UUID(predecessor.candidate_id),
    )
    old_receipt = verify_fhir_serving_preservation(dict(candidate))
    if _fhir_recipes(previous, inventory=inventory) == _fhir_recipes(recipes, inventory=inventory) and (
        old_receipt is None or not old_receipt["carried_rows"]
    ):
        return None
    old_approved = await pin_retained_approved_membership_source(
        connection, approved_revision=predecessor.approved_custom_revision, control_schema=control_schema
    )
    current_approved = await pin_retained_approved_membership_source(
        connection, approved_revision=approved_revision, control_schema=control_schema
    )
    return previous, old_approved, current_approved, old_receipt, operation_sha256


def _require_predecessor_manifest(actual, supplied=None):
    """Bind the retained logical generation and qualified address names to the selected predecessor."""
    from process.network_compact_layout import CompactAddressRelation
    from process.network_serving_read import PinnedNetworkServingManifest

    if (
        type(actual) is not PinnedNetworkServingManifest
        or type(actual.generation_id) is not int
        or actual.generation_id <= 0
        or type(actual.manifest_sha256) is not str
        or re.fullmatch("[0-9a-f]{64}", actual.manifest_sha256) is None
        or type(actual.address_relation) is not CompactAddressRelation
        or supplied is not None
        and actual != supplied
    ):
        _fail("predecessor_changed")
    if supplied is not None and actual.compact_layout != supplied.compact_layout:
        _fail("predecessor_changed")
    if (
        actual.compact_layout is not None
        and supplied is not None
        and actual.compact_layout.geo_search != supplied.compact_layout.geo_search
    ):
        _fail("predecessor_changed")
    storage_identifier(actual.schema_name)
    actual.address_relation.__post_init__()


async def _create_identity_tables(connection):
    identity = uuid4().hex
    names = [
        "fhir_preserve_" + kind + "_" + identity
        for kind in ("recipes", "coverage", "subjects", "current", "reviewed", "missing")
    ]
    relations = tuple("pg_temp." + storage_identifier(name) for name in names)
    inventory, coverage, subjects, current_subjects, reviewed_subjects, missing = relations
    await connection.execute(
        f"CREATE TEMP TABLE {inventory}(side text,slot text,family jsonb,coordinates jsonb,endpoint text,"
        "successor_slot text) ON COMMIT DROP"
    )
    await connection.execute(
        f'CREATE TEMP TABLE {coverage}(side text,slot text COLLATE "C",organization_id text COLLATE "C",payload_hash text,PRIMARY KEY(side,slot,organization_id)) ON COMMIT DROP'
    )
    await connection.execute(
        f"CREATE TEMP TABLE {subjects}(network_id integer,slot text,organization_id text,supported boolean) ON COMMIT DROP"
    )
    for relation in (current_subjects, reviewed_subjects):
        await connection.execute(f"CREATE TEMP TABLE {relation}(LIKE {subjects}) ON COMMIT DROP")
    return relations


async def _identity_stages(
    connection, previous, recipes, old_approved, current_approved, approved_revision, control_schema, **source_options
):
    """Stage complete authenticated Organization families and both reviewed subject maps."""
    if set(source_options) - {"source_witness_runtime"}:
        _fail("source_runtime_invalid")
    inventory, coverage, subjects, current_subjects, reviewed_subjects, missing = await _create_identity_tables(
        connection
    )
    await _coverage(
        connection, previous, old_approved, control_schema, "previous", inventory, coverage, **source_options
    )
    await _coverage(
        connection, recipes, current_approved, control_schema, "current", inventory, coverage, **source_options
    )
    for old, new in fhir_vector_succession(previous, recipes):
        if _slot(old) != _slot(new):
            await connection.execute(
                f"UPDATE {inventory} SET successor_slot=$2 WHERE side='previous' AND slot=$1",
                _canonical(_slot(old)),
                _canonical(_slot(new)),
            )
    await _subjects(
        connection,
        inventory,
        source_observation_namespace(control_schema),
        old_approved.approved_revision,
        subjects,
        "previous",
        historical=True,
    )
    await _subjects(
        connection,
        inventory,
        source_observation_namespace(control_schema),
        approved_revision,
        current_subjects,
        "current",
    )
    await _subjects(
        connection,
        inventory,
        source_observation_namespace(control_schema),
        approved_revision,
        reviewed_subjects,
        "current",
        historical=True,
    )
    return _IdentityTables(inventory, coverage, subjects, current_subjects, reviewed_subjects, missing)


async def _previous_selection(connection, predecessor, relations, old_receipt):
    """Recover only the predecessor's independently sealed carry set."""
    from process.registry_source_retention import resolve_retained_source

    inventory, coverage, subjects, current_subjects, reviewed_subjects, missing = relations
    prior = storage_identifier(predecessor.schema_name)
    raw, lock_relations = await resolve_retained_source(connection, predecessor.schema_name)
    is_factored = getattr(predecessor, "is_factored_membership", False)
    effective = f"{prior}.network_slice_ref" if is_factored else f"{prior}.network_membership"
    if raw is None:
        _fail("baseline_unavailable")
    unique_locks = list(dict.fromkeys([*lock_relations, effective, f"{prior}.provider_location_binding"]))
    await connection.execute(f"LOCK TABLE {','.join(unique_locks)} IN ACCESS SHARE MODE NOWAIT")
    raw_networks = (
        f"(SELECT DISTINCT u.network_id FROM ONLY {prior}.network_set_dict s "
        "CROSS JOIN LATERAL unnest(s.network_ids) AS u(network_id))"
        if is_factored
        else raw
    )
    if await connection.fetchval(f"""SELECT EXISTS(SELECT FROM {subjects} s JOIN {raw_networks} m USING(network_id)
      WHERE s.supported AND s.slot IS NULL)"""):
        _fail("identity_ambiguous")
    # A target's complete historical subject must be unambiguous. Do not infer
    # whole-network disappearance from one FHIR binding in a mixed target.
    ambiguous = f"""SELECT network_id FROM {subjects} GROUP BY network_id
      HAVING bool_or(NOT supported OR slot IS NULL) OR count(DISTINCT(slot,organization_id))<>1"""
    prior_missing = f"""SELECT DISTINCT m.network_id FROM {raw_networks} m
      WHERE EXISTS(SELECT FROM {subjects} s WHERE s.network_id=m.network_id AND s.supported AND s.slot IS NOT NULL)
      AND m.network_id NOT IN ({ambiguous})
      AND NOT EXISTS(SELECT FROM {subjects} s JOIN {coverage} c
        ON c.side='previous' AND (c.slot,c.organization_id)=(s.slot,s.organization_id)
        WHERE s.network_id=m.network_id)"""
    if old_receipt is not None:
        count, digest = await _ordered_digest(
            connection, f"SELECT network_id::text FROM ({prior_missing}) ids ORDER BY network_id"
        )
        if (count, digest) != (old_receipt["missing_networks"], old_receipt["missing_networks_sha256"]):
            _fail("prior_selection_changed")
    elif await connection.fetchval(f"SELECT EXISTS({prior_missing})"):
        _fail("prior_selection_unproven")
    return _PreviousSelection(prior, raw, effective, ambiguous, prior_missing)


async def _select_missing_networks(connection, relations, previous_selection, approved_revision, control_schema):
    """End carry on exact reappearance or current approved identity, before eligibility filtering."""
    inventory, coverage, subjects, current_subjects, reviewed_subjects, missing = relations
    prior, raw, effective, ambiguous, prior_missing = previous_selection
    await connection.execute(f"""CREATE TEMP TABLE {missing} ON COMMIT DROP AS
      SELECT DISTINCT m.network_id FROM {raw} m
      WHERE EXISTS(SELECT FROM {subjects} s WHERE s.network_id=m.network_id AND s.supported AND s.slot IS NOT NULL)
      AND EXISTS(SELECT FROM {source_observation_namespace(control_schema)}.registry_approved_record network
        WHERE network.approved_revision={approved_revision} AND network.record_kind='network'
          AND network.record_key=m.network_id::text AND network.record_json->'archived'='false'::jsonb)
      AND (EXISTS(SELECT FROM {effective} e WHERE e.network_id=m.network_id)
        OR m.network_id IN ({prior_missing}))
      AND EXISTS(SELECT FROM {subjects} original JOIN {inventory} predecessor
        ON predecessor.side='previous' AND predecessor.slot=original.slot
        JOIN {reviewed_subjects} reviewed
        ON (original.network_id,original.organization_id)=(reviewed.network_id,reviewed.organization_id)
          AND (COALESCE(predecessor.successor_slot,original.slot)=reviewed.slot OR reviewed.slot IS NULL)
        WHERE original.network_id=m.network_id AND original.supported AND reviewed.supported)
      AND NOT EXISTS(SELECT FROM {current_subjects} s JOIN {coverage} c
        ON c.side='current' AND (c.slot,c.organization_id)=(s.slot,s.organization_id)
        WHERE s.network_id=m.network_id AND s.supported)
      AND NOT EXISTS(SELECT FROM {subjects} s JOIN {inventory} predecessor
        ON predecessor.side='previous' AND predecessor.slot=s.slot
        JOIN {coverage} c ON c.side='current'
          AND (c.slot,c.organization_id)=(COALESCE(predecessor.successor_slot,s.slot),s.organization_id)
        WHERE s.network_id=m.network_id)""")
    if await connection.fetchval(f"""SELECT EXISTS(SELECT FROM {missing} WHERE network_id IN ({ambiguous})
      OR network_id IN (SELECT network_id FROM {reviewed_subjects} GROUP BY network_id
        HAVING bool_or(NOT supported OR slot IS NULL) OR count(DISTINCT(slot,organization_id))<>1))"""):
        _fail("identity_ambiguous")
    await connection.execute(f"ALTER TABLE {missing} ADD PRIMARY KEY(network_id)")


def _carry_queries(predecessor, missing, raw, address_relation=None):
    """Select the complete raw backing and only its exact provider/site/address tuples."""
    from process.network_factored_membership import factored_expanded_memberships_sql

    prior = storage_identifier(predecessor.schema_name)
    is_factored = getattr(predecessor, "is_factored_membership", False)
    if is_factored:
        expanded = factored_expanded_memberships_sql(predecessor.schema_name)
        raw = expanded if raw == expanded else raw
    membership_query = f"SELECT m.* FROM {raw} m JOIN {missing} ids USING(network_id)"
    binding_query = f"""SELECT DISTINCT b.* FROM {prior}.provider_location_binding b
      WHERE EXISTS(SELECT FROM {missing})
      AND EXISTS(SELECT FROM ({membership_query}) m WHERE
        (m.provider_system,m.provider_id,m.location_id)=(b.provider_system,b.provider_id,b.location_id))"""
    addresses = address_relation or prior + ".entity_address_unified"
    address_query = f"""SELECT a.* FROM {addresses} a
      WHERE EXISTS(SELECT FROM ({binding_query}) b WHERE
        (b.location_key,b.entity_type,b.entity_id)=(a.location_key,a.entity_type,a.entity_id))"""
    return membership_query, binding_query, address_query


async def _predecessor_addresses(connection, predecessor):
    """Read every named logical address, including carriers hidden by ordinary API visibility."""
    if predecessor.compact_layout is not None:
        return await _compact_carry_addresses(connection, predecessor.compact_layout, 1)
    relation = predecessor.address_relation
    return storage_relation(relation.schema_name, relation.table_name), ()


async def _compact_carry_addresses(connection, layout, first_parameter):
    """Keep legacy receipt shape and include fitted weights on newer named heaps."""
    from api.network_compact_address import compact_address_native_sql
    from db.models.entity_address_unified import EntityAddressUnified

    relations = [storage_relation(heap.schema_name, heap.table_name) for heap in (layout.base, layout.custom) if heap]
    has_weights = await connection.fetchval(
        """SELECT bool_and(a.atttypid='pg_catalog.jsonb'::regtype AND NOT a.attnotnull AND NOT a.atthasdef
                     AND a.attidentity='' AND a.attgenerated='') FROM unnest($1::text[]) r(name)
           JOIN pg_attribute a ON a.attrelid=to_regclass(r.name)
           WHERE a.attname='payer_positive_logits' AND a.attnum>0 AND NOT a.attisdropped""",
        relations,
    )
    if has_weights is False:
        _fail("address_shape")
    columns = (*EntityAddressUnified.__table__.columns.keys(), "payer_positive_logits") if has_weights else None
    return compact_address_native_sql(
        layout, first_parameter=first_parameter, visible_membership_sql="TRUE", columns=columns
    )


async def _coverage_digest(connection, coverage):
    """Retain the historical row order while bounding each native hash range."""
    digest = hashlib.sha256()
    lower_keys = None
    keys = 'side,slot COLLATE "C",organization_id COLLATE "C"'
    while True:
        predicate = "" if lower_keys is None else f"WHERE ({keys}) > ($1,$2,$3)"
        upper_keys = await connection.fetchrow(
            f"SELECT side,slot,organization_id FROM (SELECT side,slot,organization_id "
            f"FROM {coverage} {predicate} ORDER BY {keys} LIMIT 5000) page "
            'ORDER BY side DESC,slot COLLATE "C" DESC,organization_id COLLATE "C" DESC LIMIT 1',
            *(lower_keys or ()),
        )
        if upper_keys is None:
            return digest.hexdigest()
        predicate = f"({keys}) <= ($1,$2,$3)"
        arguments = tuple(upper_keys)
        if lower_keys is not None:
            predicate += f" AND ({keys}) > ($4,$5,$6)"
            arguments += lower_keys
        count, _ = await _ordered_digest(
            connection,
            f"SELECT to_jsonb(row)::text FROM {coverage} row WHERE {predicate} ORDER BY {keys}",
            arguments,
            digest=digest,
        )
        if not 0 < count <= 5000:
            _fail("coverage_range")
        lower_keys = tuple(upper_keys)


async def _carry_counters(connection, missing, coverage, queries, address_arguments=()):
    """Hash fixed-size native row digests while retaining exact multiset counts."""
    membership_query, binding_query, address_query = queries
    counters_by_name = {}
    counters_by_name["missing_networks"], counters_by_name["missing_networks_sha256"] = await _ordered_digest(
        connection, f"SELECT network_id::text FROM {missing} ORDER BY network_id"
    )
    for count_name, digest_name, query in (
        ("carried_rows", "membership_sha256", membership_query),
        ("binding_rows", "bindings_sha256", binding_query),
        ("address_rows", "addresses_sha256", address_query),
    ):
        if counters_by_name["missing_networks"] == 0:
            counters_by_name[count_name], counters_by_name[digest_name] = 0, hashlib.sha256().hexdigest()
        else:
            counters_by_name[count_name], counters_by_name[digest_name] = await _ordered_digest(
                connection,
                f'SELECT to_jsonb(row)::text FROM ({query}) row ORDER BY to_jsonb(row)::text COLLATE "C"',
                address_arguments if count_name == "address_rows" else (),
            )
    coverage_digest = await _coverage_digest(connection, coverage)
    return counters_by_name, coverage_digest


def _carry_receipt(predecessor, previous, recipes, provenance, counters_by_name, coverage_digest, *, inventory=False):
    """Bind the selected native rows to their exact predecessor and operation."""
    request_id, expected_head, approved_revision, operation_sha256 = provenance
    previous_digest, previous_root = _recipe_commitment(previous, inventory)
    current_digest, current_root = _recipe_commitment(recipes, inventory)
    receipt = validate_fhir_serving_preservation(
        {
            "component": SUMMARY_KEY,
            "revision": 2 if inventory else 1,
            "predecessor_generation": predecessor.generation_id,
            "predecessor_candidate_id": predecessor.candidate_id,
            "predecessor_manifest_sha256": predecessor.manifest_sha256,
            "request_id": str(request_id),
            "expected_head": expected_head,
            "operation": "source_rollback" if operation_sha256 is not None else "forward",
            "operation_sha256": operation_sha256 or hashlib.sha256(b"forward").hexdigest(),
            "approved_revision": approved_revision,
            "previous_recipes_sha256": previous_digest,
            "current_recipes_sha256": current_digest,
            "coverage_sha256": coverage_digest,
            **counters_by_name,
            **({"previous_recipe_root": previous_root, "current_recipe_root": current_root} if inventory else {}),
        }
    )
    if counters_by_name["carried_rows"] and (
        not counters_by_name["binding_rows"] or not counters_by_name["address_rows"]
    ):
        _fail("address_unresolved")
    return receipt


async def prepare_fhir_serving_preservation(
    connection, predecessor, recipes, *, request_id, expected_head, approved_revision, control_schema, **source_options
):
    """Derive exact whole-network carry under the caller's repeatable-read snapshot."""
    if set(source_options) - {"source_witness_runtime", "inventory"}:
        _fail("source_runtime_invalid")
    inventory = source_options.pop("inventory", False)
    if not connection.is_in_transaction() or await connection.fetchval("SHOW transaction_isolation") not in {
        "repeatable read",
        "serializable",
    }:
        _fail("requires_repeatable_read")
    _recipe_commitment(recipes, inventory)
    baseline = await _preservation_baseline(
        connection,
        predecessor,
        recipes,
        request_id,
        expected_head,
        approved_revision,
        control_schema,
        inventory=inventory,
    )
    if baseline is None:
        return None
    previous, old_approved, current_approved, old_receipt, operation_sha256 = baseline
    async with connection.transaction():
        relations = await _identity_stages(
            connection,
            previous,
            recipes,
            old_approved,
            current_approved,
            approved_revision,
            control_schema,
            **source_options,
        )
        previous_selection = await _previous_selection(connection, predecessor, relations, old_receipt)
        address_relation, address_arguments = await _predecessor_addresses(connection, predecessor)
        await _select_missing_networks(connection, relations, previous_selection, approved_revision, control_schema)
        queries = _carry_queries(predecessor, relations.missing, previous_selection.raw, address_relation)
        counters_by_name, coverage_digest = await _carry_counters(
            connection, relations.missing, relations.coverage, queries, address_arguments
        )
        provenance = request_id, expected_head, approved_revision, operation_sha256
        receipt = _carry_receipt(
            predecessor, previous, recipes, provenance, counters_by_name, coverage_digest, inventory=inventory
        )
        return FHIRServingPreservation(
            predecessor, relations.missing, *queries, receipt, address_arguments, tuple(relations)
        )


async def _copy_carry_address_rows(connection, schema_name, query, arguments):
    """Retain the existing adaptive native COPY bounds with reserved logical-layout parameters."""
    if not arguments:
        return await copy_network_address_projection_rows(connection, schema_name, query)
    from process.network_bootstrap_sources import (
        _COPY_BATCH_BYTES,
        _COPY_BATCH_ROWS,
        _COPY_FRAMING_BYTES,
        _copy_native_batch,
        _CopyBatchTooLarge,
    )

    copied, last_key, limit = 0, None, _COPY_BATCH_ROWS
    while True:
        parameters = arguments if last_key is None else (*arguments, last_key)
        predicate = "TRUE" if last_key is None else f"a.location_key>${len(arguments) + 1}"
        bounds = await connection.fetchrow(
            "SELECT count(*)::bigint AS row_count,max(location_key) AS last_key,"
            "COALESCE(sum(octet_length(record_send(batch))::bigint),0)::bigint AS native_bytes "
            f"FROM ({query} WHERE {predicate} ORDER BY a.location_key LIMIT {limit}) batch",
            *parameters,
        )
        count = bounds["row_count"]
        if not count:
            return copied
        if bounds["native_bytes"] + _COPY_FRAMING_BYTES > _COPY_BATCH_BYTES:
            if count == 1:
                _fail("address_copy_bound")
            limit = max(1, count // 2)
            continue
        selected = f"{query} WHERE {predicate} AND a.location_key<=${len(parameters) + 1} ORDER BY a.location_key"
        try:
            await _copy_native_batch(
                connection, selected, (*parameters, bounds["last_key"]), schema_name, "entity_address_unified", count
            )
        except _CopyBatchTooLarge:
            if count == 1:
                _fail("address_copy_bound")
            limit = max(1, count // 2)
            continue
        copied += count
        last_key = bounds["last_key"]


def _effective_carry_queries(preservation, approved_context):
    """Apply the same approved office precedence as the complete binding proof."""
    if approved_context is None:
        return preservation.address_query, preservation.binding_query
    from process.network_custom_address_source import _APPROVED_CTE

    if (
        type(approved_context) is not tuple
        or len(approved_context) != 2
        or type(approved_context[0]) is not int
        or not 0 <= approved_context[0] < 2**63
    ):
        _fail("source_changed")
    revision, schema = approved_context
    prefix = _APPROVED_CTE.format(control=storage_identifier(schema))
    if set(re.findall(r"\$(\d+)", prefix)) != {"1"}:
        _fail("source_changed")
    prefix = re.sub(r"\$1\b", str(revision), prefix)
    addresses = (
        prefix
        + f"""SELECT old.* FROM ({preservation.address_query}) old
      WHERE NOT EXISTS(SELECT FROM custom WHERE custom.location_key=old.location_key)"""
    )
    bindings = (
        prefix
        + f"""SELECT expected.provider_system,expected.provider_id,expected.location_id,
      coalesce(custom.location_key,expected.location_key) AS location_key,
      CASE WHEN custom.location_key IS NULL THEN expected.entity_type ELSE custom.provider_system END AS entity_type,
      CASE WHEN custom.location_key IS NULL THEN expected.entity_id ELSE custom.provider_id END AS entity_id
      FROM ({preservation.binding_query}) expected LEFT JOIN custom USING(provider_system,provider_id,location_id)"""
    )
    return addresses, bindings


async def carry_fhir_preservation_addresses(
    connection,
    preservation,
    target_schema,
    *,
    writing=False,
    address_relation=None,
    address_arguments=(),
    approved_context=None,
):
    """Copy bounded complete address rows, refusing any location version conflict."""
    if preservation is None:
        return None
    target_namespace = storage_identifier(target_schema)
    addresses, bindings = _effective_carry_queries(preservation, approved_context)
    actual_addresses = address_relation or target_namespace + ".entity_address_unified"
    arguments = (*preservation.address_arguments, *address_arguments)
    if writing and address_relation is not None:
        _fail("address_parity")
    if await connection.fetchval(
        f"""SELECT EXISTS(SELECT FROM ({addresses}) old
      JOIN {actual_addresses} current USING(location_key)
      WHERE {retained_address_payload("old")} IS DISTINCT FROM {retained_address_payload("current")})""",
        *arguments,
    ):
        _fail("address_version_conflict")
    if writing:
        try:
            projection = await retained_address_copy_columns(connection, addresses, actual_addresses)
        except NetworkAddressProjectionError as error:
            raise FHIRServingPreservationError("registry_fhir_serving_preservation_address_shape") from error
        await _copy_carry_address_rows(
            connection,
            target_schema,
            f"SELECT {projection} FROM (SELECT old.* FROM ({addresses}) old WHERE NOT EXISTS(SELECT FROM {target_namespace}.entity_address_unified current WHERE current.location_key=old.location_key)) a",
            preservation.address_arguments,
        )
        await connection.execute(
            f"INSERT INTO {target_namespace}.provider_location_binding {bindings} ON CONFLICT DO NOTHING"
        )
    if await connection.fetchval(
        f"""SELECT EXISTS(SELECT FROM ({bindings}) expected
      LEFT JOIN {target_namespace}.provider_location_binding actual USING(provider_system,provider_id,location_id)
      WHERE actual.location_key IS NULL OR (expected.location_key,expected.entity_type,expected.entity_id)
        IS DISTINCT FROM (actual.location_key,actual.entity_type,actual.entity_id))
      OR EXISTS(SELECT FROM ({addresses}) expected LEFT JOIN {actual_addresses} actual USING(location_key)
        WHERE actual.location_key IS NULL OR {retained_address_payload("expected")}
          IS DISTINCT FROM {retained_address_payload("actual")})""",
        *arguments,
    ):
        _fail("address_parity")
    return fhir_serving_preservation_sha256(preservation.receipt)


async def cleanup_fhir_serving_preservation(connection, preservation, *, primary=None):
    """Drain only this proof's temporary identity selections, preserving a primary failure."""
    from process.uhc_flex_practitioner_async_safety import drain_operation

    if preservation is None:
        return
    try:
        for relation in preservation.temporary_tables:
            if re.fullmatch(r'pg_temp\."fhir_preserve_[a-z]+_[0-9a-f]{32}"', relation) is None:
                _fail("selection_changed")
            await drain_operation(
                connection.execute(f"DROP TABLE IF EXISTS {relation}"), preserve_cancellation=primary is None
            )
    except BaseException as cleanup_error:
        if primary is None:
            raise
        primary.add_note("FHIR preservation cleanup failed; caller rollback remains required.")
        primary._registry_preservation_cleanup_error = cleanup_error


async def _obligation_predecessor(connection, candidate, receipt, control_schema, reviewed_source_manifest):
    """Choose historical scope only after rechecking existing audited operation evidence."""
    expected = candidate["expected_head"]
    from process.registry_publication_queue import (
        registry_source_rollback_composition_provenance,
        verify_registry_source_rollback_provenance,
    )

    operation = verify_registry_source_rollback_provenance(candidate)
    generation = (
        reviewed_source_manifest.generation_id
        if reviewed_source_manifest is not None
        else operation["target_generation"]
        if operation is not None
        else receipt["predecessor_generation"]
        if receipt is not None
        else expected
    )
    predecessor = await resolve_network_serving_manifest(
        connection, generation_id=generation, control_schema=control_schema
    )
    _require_predecessor_manifest(predecessor, reviewed_source_manifest)
    if reviewed_source_manifest is not None and predecessor != reviewed_source_manifest:
        _fail("predecessor_changed")
    if operation is not None:
        if operation["manifest_sha256"] != predecessor.manifest_sha256:
            _fail("predecessor_changed")
        if reviewed_source_manifest is None:
            actual_operation = await registry_source_rollback_composition_provenance(
                connection,
                UUID(operation["request_id"]),
                predecessor,
                candidate["approved_custom_revision"],
                expected,
                control_schema=control_schema,
            )
            if actual_operation != operation:
                _fail("predecessor_changed")
    return predecessor


async def _candidate_recipes(connection, candidate, inventory_entries, control_schema):
    """Load authenticated native inventory when needed, never reinterpret its reference as a legacy array."""
    from process.network_membership_copy import MembershipCopyTarget
    from process.registry_source_contribution_store import _inventory_source_metadata
    from process.registry_source_inventory_reference import verify_source_recipe_metadata
    from process.registry_source_inventory_store import _registered_inventory_entries

    metadata = verify_source_recipe_metadata(candidate)
    if metadata.inventory is None:
        return verify_registry_source_recipes(candidate), None
    if inventory_entries is None:
        target = MembershipCopyTarget(
            *(
                str(candidate[field])
                for field in ("dataset_id", "schema_id", "producer_id", "candidate_id", "schema_name")
            )
        )
        inventory_entries = await _registered_inventory_entries(
            connection, target, candidate, control_schema=control_schema
        )
    _root, recipes, _descriptors = _inventory_source_metadata(candidate, inventory_entries)
    return recipes, inventory_entries


async def fhir_preservation_obligation(
    connection, candidate, *, control_schema, reviewed_source_manifest=None, inventory_entries=None
):
    """Derive the publication obligation from the real predecessor, never output metadata."""
    receipt = verify_fhir_serving_preservation(candidate)
    generations = candidate["source_generations"]
    generations = json.loads(generations) if type(generations) is str else generations
    if receipt is None and reviewed_source_manifest is None and "imported_source_inventory" in generations:
        return None
    expected = candidate["expected_head"]
    if not expected:
        if receipt is not None:
            _fail("predecessor_changed")
        return None
    predecessor = await _obligation_predecessor(
        connection, candidate, receipt, control_schema, reviewed_source_manifest
    )
    previous = (
        await resolve_retained_registry_source_recipes(connection, predecessor, control_schema=control_schema)
        if RECIPE_DIGEST_KEY in predecessor.source_generations
        else ()
    )
    required = any(
        type(recipe.source_pin) in (PinnedFHIRMembershipSource, PinnedTypedFHIRMembershipSource) for recipe in previous
    )
    if required and receipt is None:
        prior_candidate = await connection.fetchrow(
            f"SELECT * FROM {source_observation_namespace(control_schema)}.network_membership_candidate WHERE candidate_id=$1",
            UUID(predecessor.candidate_id),
        )
        prior_receipt = verify_fhir_serving_preservation(dict(prior_candidate))
        recipes, entries = await _candidate_recipes(connection, candidate, inventory_entries, control_schema)
        if (prior_receipt is None or not prior_receipt["carried_rows"]) and (
            _fhir_recipes(previous, inventory=entries is not None)
            == _fhir_recipes(recipes, inventory=entries is not None)
        ):
            return None
    if not required and receipt is None:
        return None
    if receipt is None:
        _fail("proof_required")
    if (
        receipt["expected_head"] != expected
        or receipt["predecessor_candidate_id"] != predecessor.candidate_id
        or receipt["predecessor_manifest_sha256"] != predecessor.manifest_sha256
        or str(uuid5(UUID(receipt["request_id"]), "dataset")) != str(candidate["dataset_id"])
        or receipt["operation"] == "forward"
        and predecessor.generation_id != expected
    ):
        _fail("predecessor_changed")
    if generations.get("retained_network_source") != predecessor.manifest_sha256:
        _fail("predecessor_changed")
    return predecessor


async def rederive_fhir_serving_preservation(
    connection,
    copy_target,
    candidate,
    *,
    control_schema,
    inventory_entries=None,
    reviewed_source_manifest=None,
    source_witness_runtime=None,
):
    """Reconstruct phase-local carry selection; target rows are checked separately after materialization."""
    if any(
        str(candidate[field]) != getattr(copy_target, field)
        for field in ("dataset_id", "schema_id", "producer_id", "candidate_id", "schema_name")
    ):
        _fail("source_changed")
    predecessor = await fhir_preservation_obligation(
        connection,
        candidate,
        control_schema=control_schema,
        inventory_entries=inventory_entries,
        reviewed_source_manifest=reviewed_source_manifest,
    )
    if predecessor is None:
        return None
    stored = verify_fhir_serving_preservation(candidate)
    recipes, entries = await _candidate_recipes(connection, candidate, inventory_entries, control_schema)
    previous = await resolve_retained_registry_source_recipes(connection, predecessor, control_schema=control_schema)
    report_by_name = candidate["validation_json"]
    report_by_name = json.loads(report_by_name) if type(report_by_name) is str else report_by_name
    require_fhir_source_event_delta(
        previous, recipes, report_by_name.get("source_event_assertion"), inventory=entries is not None
    )
    preservation = await prepare_fhir_serving_preservation(
        connection,
        predecessor,
        recipes,
        request_id=UUID(stored["request_id"]),
        expected_head=candidate["expected_head"],
        approved_revision=candidate["approved_custom_revision"],
        control_schema=control_schema,
        inventory=stored["revision"] == 2,
        **({"source_witness_runtime": source_witness_runtime} if source_witness_runtime is not None else {}),
    )
    if preservation is None or preservation.receipt != stored:
        error = FHIRServingPreservationError("registry_fhir_serving_preservation_selection_changed")
        await cleanup_fhir_serving_preservation(connection, preservation, primary=error)
        raise error
    return preservation


async def verify_fhir_preservation_target_rows(connection, copy_target, candidate, preservation, *, control_schema):
    """Verify carried raw facts, bindings and every historical address field against real target storage."""
    if preservation is None:
        return
    from process.network_approved_membership_source import pin_retained_approved_membership_source

    approved = await pin_retained_approved_membership_source(
        connection, approved_revision=candidate["approved_custom_revision"], control_schema=control_schema
    )
    generations_by_source = candidate["source_generations"]
    if type(generations_by_source) is str:
        generations_by_source = json.loads(generations_by_source)
    if generations_by_source.get("custom_membership") != approved.generation_id:
        _fail("source_changed")
    import asyncpg

    from process.registry_source_retention import resolve_retained_source

    namespace = storage_identifier(copy_target.schema_name)
    if isinstance(connection, asyncpg.Connection):
        source_sql, _ = await resolve_retained_source(connection, copy_target.schema_name)
        if source_sql is None:
            _fail("membership_parity")
    else:
        source_sql = f"{namespace}.network_membership_source"
    if await connection.fetchval(f"""WITH expected AS MATERIALIZED ({preservation.membership_query}),
      actual AS MATERIALIZED (SELECT m.* FROM {source_sql} m
        JOIN {preservation.network_table} ids USING(network_id))
      SELECT EXISTS((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)
        UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))"""):
        _fail("membership_parity")
    from process.network_compact_readiness import is_compact_candidate

    relation, arguments = None, ()
    if is_compact_candidate(candidate):
        from process.network_compact_dependencies import capture_compact_dependencies

        layout = await capture_compact_dependencies(connection, candidate, control_schema=control_schema)
        relation, arguments = await _compact_carry_addresses(
            connection, layout, len(preservation.address_arguments) + 1
        )
    await carry_fhir_preservation_addresses(
        connection,
        preservation,
        copy_target.schema_name,
        address_relation=relation,
        address_arguments=arguments,
        approved_context=(candidate["approved_custom_revision"], control_schema),
    )
