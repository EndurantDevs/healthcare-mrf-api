# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Named graph workspaces preserve logical source and complete stream checks."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process.network_fhir_source_witness_contract import CONTRACT, source_origin
from process.network_fhir_typed_contract import TypedFHIRGraphError, graph_document, validate_graph_document
from process.network_fhir_typed_source import _consume, bind_typed_graph_stage
from tests.test_network_fhir_source_witness_contract import origin_fields

COUNTS = {"source_rows": 2, "projected_rows": 2, "pair_rows": 0, "reference_rows": 0, "provider_only_roles": 0}


@pytest.mark.asyncio
@pytest.mark.parametrize("published", [False, True])
async def test_retained_preparation_state_uses_publisher_read_scope(monkeypatch, published):
    from process import provider_directory_rooted_graph_current_preflight as preflight
    from process import provider_directory_rooted_graph_publication_candidate as candidate
    from process import provider_directory_rooted_graph_publication_store as store
    from process import provider_directory_rooted_graph_source_runtime as source_runtime

    scopes = []

    @asynccontextmanager
    async def transaction(database, **options):
        scopes.append(options)

        async def scalar(statement, *arguments):
            if "hp_snapshot_retention.preparation" in statement:
                assert options == {"readonly": True, "publication": True}
                return published
            assert options == {"readonly": True}
            return "selected-dataset"

        yield SimpleNamespace(connection=SimpleNamespace(fetchval=scalar))

    runtime = SimpleNamespace(transaction=transaction)
    handoff = SimpleNamespace(document={"preparation_id": "11111111-1111-4111-8111-111111111111"})
    prepare = AsyncMock()
    monkeypatch.setattr(source_runtime, "current_rooted_graph_runtime", lambda database: runtime)
    monkeypatch.setattr(candidate, "retained_rooted_handoff", AsyncMock(return_value=handoff))
    monkeypatch.setattr(preflight, "prepare_current_root", prepare)
    monkeypatch.setattr(store, "_table", lambda root: '"catalog"."' + root + '"')
    assert await store.prepare_admitted_rooted_graph_dataset("acquisition", database=object()) is handoff
    assert scopes == [{"readonly": True}, {"readonly": True, "publication": True}]
    assert prepare.await_count == int(not published)


class GraphConnection:
    """Execute projection SQL while refusing additional metadata queries."""

    def is_in_transaction(self):
        return True

    async def execute(self, query, *arguments):
        import json

        if query.startswith("ANALYZE "):
            assert query in {
                'ANALYZE "candidate_generation"."source_cells"',
                'ANALYZE "candidate_generation"."source_addresses"',
            }
            return "ANALYZE"
        assert query.startswith("WITH raw_page AS MATERIALIZED")
        assert 'INSERT INTO "candidate_generation"."source_cells"' in query
        return "INSERT 0 " + str(len(json.loads(arguments[0])))


def test_graph_document_has_logical_source_and_data_accounting():
    document = graph_document(source_origin(origin_fields()), "2026-01-01", COUNTS)
    assert set(document) == {
        "contract",
        "derivation_version",
        "office_policy",
        "canonicalizer_version",
        "membership_as_of",
        "origin",
        "counts",
    }
    assert validate_graph_document(document) == document
    assert document["origin"]["resource_relation"] == {
        "schema": "source_example",
        "name": "provider_directory_dataset_resource",
    }


@pytest.mark.parametrize("changes", [{"pair_rows": True}, {"source_rows": -1}, {"extra": 1}])
def test_graph_counts_reject_invalid_or_extra_fields(changes):
    with pytest.raises(TypedFHIRGraphError):
        graph_document(source_origin(origin_fields()), "2026-01-01", COUNTS | changes)


async def test_workspace_uses_qualified_names_and_validation_progress():
    stage = await bind_typed_graph_stage(
        GraphConnection(),
        schema_name="copied_generation",
        table_names={"cells": "source_cells", "addresses": "source_addresses", "pairs": "source_pairs"},
    )
    assert stage.relation("cells") == '"copied_generation"."source_cells"'
    stage.require_ready(complete=False)
    with pytest.raises(TypedFHIRGraphError, match="source_incomplete"):
        stage.require_ready()
    stage.document = graph_document(source_origin(origin_fields()), "2026-01-01", COUNTS)
    stage.checked = True
    stage.require_ready()
    stage.active = False
    with pytest.raises(TypedFHIRGraphError, match="workspace_closed"):
        stage.require_ready(complete=False)


@pytest.mark.parametrize("omit_last", [False, True])
async def test_complete_source_stream_counts_and_closure(omit_last):
    origin = source_origin(origin_fields())
    close_events = []

    async def pages():
        try:
            rows = tuple(
                {
                    "dataset_id": origin.dataset_id,
                    "resource_type": kind,
                    "resource_id": identity,
                    "payload_hash": "a" * 64,
                    "payload_json": {"resource_id": identity},
                    "acquired_resource_sha256": None,
                }
                for kind, identity in (("Location", "office-one"), ("Organization", "network-one"))
            )
            yield rows[:-1] if omit_last else rows
        finally:
            close_events.append(True)

    @asynccontextmanager
    async def source_export(**selection):
        assert selection["dataset_id"] == origin.dataset_id
        yield {"contract": CONTRACT, "origin": origin_fields(), "resources": pages}

    stage = await bind_typed_graph_stage(
        GraphConnection(),
        schema_name="candidate_generation",
        table_names={"cells": "source_cells", "addresses": "source_addresses", "pairs": "source_pairs"},
    )
    arguments = (source_export, GraphConnection(), stage, SimpleNamespace(schema_name="source_example"), origin)
    if omit_last:
        with pytest.raises(TypedFHIRGraphError, match="source_counts"):
            await _consume(*arguments, checker=False, as_of=None)
    else:
        assert await _consume(*arguments, checker=False, as_of=None) == 2
    assert close_events == [True]


def _legacy_typed_recipe():
    from copy import deepcopy
    from dataclasses import asdict

    from process.registry_fhir_catalog_sources import fhir_catalog_source_digest
    from tests.test_registry_typed_source_recipe import _recipe

    recipe = _recipe(descriptor_version=5)
    recipe_by_field = {
        "source_kind": "fhir_typed",
        "source_pin": asdict(recipe.source_pin),
        "binding_coordinates": asdict(recipe.binding_coordinates),
        "selection_policy": recipe.selection_policy,
    }
    pin = recipe_by_field["source_pin"]
    capture, catalog = pin["capture"], pin["catalog_descriptor"]
    schema = catalog["coordinates"]["dataset_schema"]
    catalog.pop("tables")
    catalog.update(
        header_table_oid=101,
        resource_table_oid=102,
        resource_leaf_oids=[103],
        database_oid=104,
        native_catalog_sha256="a" * 64,
        native_read_profile={
            "schema_name": schema,
            "owner_role": "previous_owner",
            "runtime_roles": ["previous_reader"],
        },
    )
    publication = catalog["admission"]["publication"]
    publication.update(
        original_admission_version=1,
        original_admission_kind="generic",
        original_admission_sha256="b" * 64,
        original_metadata_sha256="c" * 64,
    )
    origin = capture["graph"]["origin"]
    origin.pop("header_relation")
    origin.pop("resource_relation")
    origin.update(
        header_oid=101,
        resource_parent_oid=102,
        resource_leaf_oid=103,
        native_catalog_sha256="a" * 64,
        database_oid=104,
        database_system_identifier="123456789",
    )
    capture["graph"]["database_identity"] = {"retired": "stored-only"}
    capture.pop("tables")
    capture.update(
        descriptor_version=4,
        owner_role="previous_owner",
        runtime_roles=["previous_reader"],
        catalog={"schema_oid": 201, "relation_oids": {"source_cells": 202}},
        catalog_descriptor=deepcopy(catalog),
        capture_sha256="d" * 64,
    )
    return recipe_by_field, fhir_catalog_source_digest(catalog)


def test_legacy_typed_recipe_preserves_stored_catalog_generation_through_named_codec():
    from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
    from process.registry_source_recipe_store import canonical_registry_source_recipes, decode_registry_source_recipes

    document, generation = _legacy_typed_recipe()
    (recipe,) = decode_registry_source_recipes([document])
    pin = recipe.source_pin
    assert pin.catalog_generation == generation
    assert pin.capture["catalog_generation"] == generation
    assert pin.catalog_generation != fhir_catalog_source_generation(pin.catalog_descriptor)
    assert pin.catalog_descriptor["tables"]["resource"] == {
        "schema": pin.catalog_descriptor["coordinates"]["dataset_schema"],
        "name": "provider_directory_dataset_resource",
    }
    (roundtrip,) = decode_registry_source_recipes(canonical_registry_source_recipes((recipe,)))
    assert roundtrip.source_pin.catalog_generation == generation
    assert roundtrip.source_pin.generation_id == "d" * 64
    assert roundtrip == recipe


@pytest.mark.parametrize("database_oid", [1001, 999999])
async def test_copied_legacy_typed_reference_keeps_catalog_generation_without_database_identity_queries(database_oid):
    import json
    from unittest.mock import AsyncMock

    from process.network_fhir_typed_capture import LEGACY_COMMENT, resolve_typed_graph_capture_reference
    from process.network_fhir_typed_recipe import PinnedTypedFHIRMembershipSource
    from process.registry_source_recipe_store import decode_registry_source_recipes

    document, generation = _legacy_typed_recipe()
    (recipe,) = decode_registry_source_recipes([document])
    pin = recipe.source_pin

    async def metadata(query, schema):
        assert "WHERE n.nspname=$1" in query and schema == pin.capture["schema_name"]
        return LEGACY_COMMENT + json.dumps(document["source_pin"]["capture"])

    connection = SimpleNamespace(
        is_in_transaction=lambda: True, database_oid=database_oid, fetchval=AsyncMock(side_effect=metadata)
    )
    resolved = await resolve_typed_graph_capture_reference(
        connection, expected_anchor=pin.anchor, capture_sha256=pin.generation_id, catalog_generation=generation
    )
    copied = PinnedTypedFHIRMembershipSource(resolved, pin.anchor, resolved["catalog_descriptor"])
    assert copied.catalog_generation == generation
    assert copied.generation_id == pin.generation_id
    assert connection.fetchval.await_count == 1
    with pytest.raises(TypedFHIRGraphError, match="reference_catalog"):
        await resolve_typed_graph_capture_reference(
            connection, expected_anchor=pin.anchor, capture_sha256=pin.generation_id, catalog_generation="e" * 64
        )


@pytest.mark.parametrize("mode", ["frozen", "missing", "changed", "unfrozen", "explicit"])
async def test_mapped_capture_rebind_reads_content_only_outside_frozen_inventory(monkeypatch, mode):
    import json
    from contextlib import nullcontext
    from unittest.mock import Mock

    from process import network_fhir_typed_capture as captures
    from process.registry_imported_catalog_bindings import PublishedFHIRCatalogBindingScope
    from process.registry_source_recipe_composition import RegistrySourceRecipeStage
    from process.registry_source_recipe_store import decode_registry_source_recipes
    from process.registry_typed_source_stage import TypedOfficeMatches, rebind_typed_producer_stage

    stored, generation = _legacy_typed_recipe()
    (recipe,) = decode_registry_source_recipes([stored])
    pin = recipe.source_pin
    comment = stored["source_pin"]["capture"]
    if mode == "changed":
        comment["content"]["pairs"]["sha256"] = "0" * 64
    metadata = None if mode == "missing" else captures.LEGACY_COMMENT + json.dumps(comment)
    connection = SimpleNamespace(is_in_transaction=lambda: True, fetchval=AsyncMock(return_value=metadata))
    expected_rows_by_kind = {kind: entry["rows"] for kind, entry in pin.capture["content"].items()}
    full_read = AsyncMock(return_value=expected_rows_by_kind)
    monkeypatch.setattr(captures, "_content_rows", full_read)
    read = await captures.load_typed_graph_capture(connection, pin.capture, expected_anchor=pin.anchor)
    mapping = SimpleNamespace(source_stage=read, require_ready=Mock())
    offices = TypedOfficeMatches("offices", "a" * 64, "b" * 64, None, (), (mapping,))
    stage = RegistrySourceRecipeStage("members", 1, 0, "c" * 64, contribution_revision=4, office_matches=offices)
    has_frozen_inventory = mode in {"frozen", "missing", "changed"}
    scope = (
        None
        if mode == "explicit"
        else PublishedFHIRCatalogBindingScope(generation, "d" * 64 if has_frozen_inventory else None)
    )
    outcome = {
        "missing": pytest.raises(RuntimeError, match="reference_unavailable"),
        "changed": pytest.raises(TypedFHIRGraphError, match="reference_context"),
    }.get(mode, nullcontext())
    with outcome:
        await rebind_typed_producer_stage(connection, stage, catalog_bindings=scope)
    assert connection.fetchval.await_count == int(has_frozen_inventory)
    assert full_read.await_count == (1 if has_frozen_inventory else 2)


@pytest.mark.parametrize("approved_generation_matches", [False, True])
async def test_legacy_typed_mapping_uses_original_client_catalog_scope(monkeypatch, approved_generation_matches):
    from unittest.mock import AsyncMock

    from process import network_approved_source_bindings
    from process import network_fhir_typed_mapping as mapping
    from process.registry_source_recipe_store import decode_registry_source_recipes

    document, generation = _legacy_typed_recipe()
    (recipe,) = decode_registry_source_recipes([document])
    stage = SimpleNamespace(document=recipe.source_pin.capture["graph"], require_ready=lambda: None)
    approved = SimpleNamespace(approved_revision=7)
    approval = mapping.TypedGraphApproval(
        approved, recipe.binding_coordinates, recipe.source_pin.catalog_descriptor, recipe.source_pin.catalog_generation
    )

    async def read_bindings(query, *arguments):
        assert "bool_and" in query and "'source_generation',$8::text" in query
        assert "array_agg(record_json->>'source_key' ORDER BY record_json->>'source_key')" in query
        expected = generation if approved_generation_matches else "e" * 64
        return {"valid": arguments[-1] == expected, "approved_keys": ["network-one"]}

    connection = SimpleNamespace(fetchrow=AsyncMock(side_effect=read_bindings))
    verify = AsyncMock()
    monkeypatch.setattr(network_approved_source_bindings, "require_approved_network_source_bindings", verify)
    monkeypatch.setattr(mapping, "_mapping_workspace", AsyncMock(return_value=object()))
    offices = AsyncMock()
    monkeypatch.setattr(mapping, "_office_inputs", offices)
    if approved_generation_matches:
        prepared_offices = await mapping._prepare_mapping_offices(connection, stage, approval, None, "control_example")
        assert prepared_offices[2] == generation
        assert prepared_offices[3][-1] == generation
        assert offices.await_args.args[-1] == ["network-one"]
    else:
        with pytest.raises(TypedFHIRGraphError, match="approved_catalog_scope"):
            await mapping._prepare_mapping_offices(connection, stage, approval, None, "control_example")
        offices.assert_not_awaited()
    connection.fetchrow.assert_awaited_once()
    assert connection.fetchrow.await_args.args[1:] == (7, *recipe.binding_coordinates.sql_parameters, generation)
    verify.assert_awaited_once_with(connection, approved, recipe.binding_coordinates, control_schema="control_example")


def test_new_typed_capture_rejects_a_declared_catalog_generation_override():
    from process.network_fhir_typed_capture import validate_typed_capture
    from tests.test_registry_typed_source_recipe import _recipe

    capture = _recipe().source_pin.capture
    assert capture["descriptor_version"] == 6
    with pytest.raises(TypedFHIRGraphError, match="capture_document"):
        validate_typed_capture({**capture, "catalog_generation": "a" * 64})


@pytest.mark.parametrize("generation", [None, True, "changed"])
def test_projected_legacy_catalog_generation_requires_an_exact_logical_key(generation):
    from process.network_fhir_typed_capture import validate_typed_capture

    document, _ = _legacy_typed_recipe()
    capture = validate_typed_capture(document["source_pin"]["capture"])
    with pytest.raises(TypedFHIRGraphError, match="capture_catalog"):
        validate_typed_capture({**capture, "catalog_generation": generation})


def test_legacy_capture_projection_preserves_source_data_scope_validation():
    from process.network_fhir_typed_capture import validate_typed_capture

    document, _ = _legacy_typed_recipe()
    capture = document["source_pin"]["capture"]
    capture["catalog_descriptor"]["dataset_sha256"] = "f" * 64
    with pytest.raises(TypedFHIRGraphError, match="catalog_origin"):
        validate_typed_capture(capture)


@pytest.mark.parametrize("version", [5, 6])
async def test_frozen_typed_capture_reads_named_metadata_without_scanning_graph_rows(version):
    from process import network_fhir_typed_capture as captures
    from process.network_fhir_source_witness_contract import canonical
    from tests.test_registry_typed_source_recipe import _recipe

    pin = _recipe(descriptor_version=version).source_pin
    prefix = captures.COMPONENT + f":{version}:"
    connection = SimpleNamespace(
        is_in_transaction=lambda: True, fetchval=AsyncMock(return_value=prefix + canonical(pin.capture))
    )
    read = await captures.load_typed_graph_capture(connection, pin.capture, expected_anchor=pin.anchor, frozen=True)
    assert read.capture == pin.capture
    connection.fetchval.assert_awaited_once()
    connection.fetchval.return_value = None
    with pytest.raises(RuntimeError, match="reference_unavailable"):
        await captures.load_typed_graph_capture(connection, pin.capture, expected_anchor=pin.anchor, frozen=True)


async def test_load_typed_graph_capture_accepts_legacy_digest_via_row_counts():
    from process.network_fhir_typed_capture import LEGACY_COMMENT, TypedGraphAnchor, load_typed_graph_capture
    from tests.test_registry_typed_source_recipe import _recipe

    capture = _recipe(descriptor_version=5).source_pin.capture
    legacy_capture_by_field = {**capture, "descriptor_version": 4}
    legacy_capture_by_field["content"] = {
        kind: {**entry, "sha256": "9" * 64} for kind, entry in capture["content"].items()
    }
    anchor = TypedGraphAnchor(legacy_capture_by_field["capture_id"], legacy_capture_by_field["observed_at"])
    queries = []

    async def count_rows(query, *arguments):
        queries.append((query, arguments))
        return {kind: entry["rows"] for kind, entry in legacy_capture_by_field["content"].items()}

    connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetchrow=AsyncMock(side_effect=count_rows),
        copy_from_query=AsyncMock(side_effect=AssertionError("legacy binary COPY re-hash must not run")),
    )
    loaded = await load_typed_graph_capture(connection, legacy_capture_by_field, expected_anchor=anchor)
    assert loaded.capture["content"] == legacy_capture_by_field["content"]
    assert len(queries) == 1 and "SELECT count(*)::bigint" in queries[0][0]
    connection.copy_from_query.assert_not_awaited()

    assert LEGACY_COMMENT.endswith(":4:")
    mismatch_connection = SimpleNamespace(
        is_in_transaction=lambda: True,
        fetchrow=AsyncMock(
            return_value={
                **{kind: entry["rows"] for kind, entry in legacy_capture_by_field["content"].items()},
                "pairs": 999,
            }
        ),
    )
    with pytest.raises(TypedFHIRGraphError, match="content_changed"):
        await load_typed_graph_capture(mismatch_connection, legacy_capture_by_field, expected_anchor=anchor)


async def test_finalize_stage_table_builds_deferred_indexes_once():
    from process.network_fhir_typed_contract import TypedFHIRGraphStage
    from process.network_fhir_typed_source import _finalize_stage_table

    executed_statements = []

    async def record_sql(statement):
        executed_statements.append(statement)

    connection = SimpleNamespace(execute=AsyncMock(side_effect=record_sql))
    stage = TypedFHIRGraphStage(
        {"cells": "source_cells", "addresses": "source_addresses", "pairs": "source_pairs"},
        schema_name="capture_example",
        deferred_indexes={"cells", "addresses", "pairs"},
    )
    for table_kind in ("cells", "addresses", "pairs"):
        await _finalize_stage_table(connection, stage, table_kind)
    assert stage.deferred_indexes == set()
    assert executed_statements == [
        'ALTER TABLE "capture_example"."source_cells" ADD PRIMARY KEY(resource_type,resource_id)',
        'ANALYZE "capture_example"."source_cells"',
        'ALTER TABLE "capture_example"."source_addresses" ADD PRIMARY KEY(raw_key)',
        'CREATE INDEX ON "capture_example"."source_addresses"(address_key)',
        'ANALYZE "capture_example"."source_addresses"',
        'ALTER TABLE "capture_example"."source_pairs" '
        "ADD PRIMARY KEY(resource_type,resource_id,network_source_key,location_resource_id)",
        'ANALYZE "capture_example"."source_pairs"',
    ]
    statement_count_before_repeat = len(executed_statements)
    await _finalize_stage_table(connection, stage, "cells")
    assert executed_statements[statement_count_before_repeat:] == ['ANALYZE "capture_example"."source_cells"']


def _distinct_canonical_mock_connection(failure_mode, address_by_field):
    savepoint = SimpleNamespace(start=AsyncMock(), commit=AsyncMock(), rollback=AsyncMock())
    if failure_mode == "oversized":
        paged_responses = [[{"page_count": 1, "page_bytes": 9 * 1024**2}]] * 16
    elif failure_mode == "page_timeout":
        paged_responses = [RuntimeError("statement_timeout")]
    else:
        paged_responses = [
            [{"page_count": 2, "page_bytes": 9 * 1024**2}],
            [{"seq": 1, "raw_key": "blank", "page_count": 1, "page_bytes": 64, **address_by_field}],
            [{"seq": 2, "raw_key": "addr-a", "page_count": 1, "page_bytes": 64, **address_by_field}],
            [{"seq": 3, "raw_key": "addr-b", "page_count": 1, "page_bytes": 64, **address_by_field}],
            [{"page_count": 0, "page_bytes": 0}],
        ]
    fetchval_outcomes = [failure_mode == "raw_collision", failure_mode == "canonical_collision"]
    return SimpleNamespace(
        savepoint=savepoint,
        transaction=lambda: savepoint,
        execute=AsyncMock(),
        fetchval=AsyncMock(side_effect=fetchval_outcomes),
        fetch=AsyncMock(side_effect=paged_responses),
        copy_records_to_table=AsyncMock(return_value="COPY 1"),
    )


@pytest.mark.parametrize(
    "failure_mode",
    [None, "oversized", "raw_collision", "canonical_collision", "page_timeout"],
)
async def test_canonicalize_distinct_enforces_bounds_and_collision_guards(monkeypatch, failure_mode):
    """Verify distinct-address canonicalization halving, savepoint rollback, and SQL collision guards."""
    import sys
    from uuid import UUID

    from process.network_fhir_typed_contract import ADDRESS_FIELDS, TypedFHIRGraphStage
    from process.network_fhir_typed_source import _CANONICAL_DISTINCT_PAGE_LIMIT, _canonicalize

    shared_key = str(UUID(int=7))
    batch_outputs = [
        [{"address_key": None, "identity_key": None}],
        [{"address_key": shared_key, "identity_key": "first-street|street"}],
        [{"address_key": shared_key, "identity_key": "first-street|street"}],
    ]
    monkeypatch.setitem(
        sys.modules,
        "ptg2_address_canon",
        SimpleNamespace(canonicalize_address_keys_batch=lambda _batch: batch_outputs.pop(0)),
    )
    connection = _distinct_canonical_mock_connection(failure_mode, dict.fromkeys(ADDRESS_FIELDS))
    stage = TypedFHIRGraphStage({"cells": "cells", "addresses": "addresses"})
    if failure_mode == "page_timeout":
        with pytest.raises(RuntimeError, match="statement_timeout"):
            await _canonicalize(connection, stage)
        connection.savepoint.rollback.assert_awaited_once()
        assert not any("DROP TABLE" in call.args[0] for call in connection.execute.await_args_list)
        return
    if failure_mode is not None:
        expected_match_by_mode = {
            "oversized": "canonical_bounds",
            "raw_collision": "raw_address_collision",
            "canonical_collision": "canonical_collision",
        }
        with pytest.raises(TypedFHIRGraphError, match=expected_match_by_mode[failure_mode]):
            await _canonicalize(connection, stage)
        if failure_mode != "canonical_collision":
            connection.savepoint.rollback.assert_awaited_once()
            assert not any("DROP TABLE" in call.args[0] for call in connection.execute.await_args_list)
        return
    await _canonicalize(connection, stage)
    requested_pages = [call.args[1:] for call in connection.fetch.await_args_list]
    assert requested_pages == [
        (0, _CANONICAL_DISTINCT_PAGE_LIMIT),
        (0, _CANONICAL_DISTINCT_PAGE_LIMIT // 2),
        (1, _CANONICAL_DISTINCT_PAGE_LIMIT),
        (2, _CANONICAL_DISTINCT_PAGE_LIMIT),
        (3, _CANONICAL_DISTINCT_PAGE_LIMIT),
    ]
    assert connection.copy_records_to_table.await_count == 2
    assert "min(canonical_identity)<>max(canonical_identity)" in connection.fetchval.await_args_list[-1].args[0]
    assert "DROP TABLE IF EXISTS pg_temp." in connection.execute.await_args_list[-1].args[0]
    connection.savepoint.commit.assert_awaited_once()


@pytest.mark.parametrize("fail_insert", [False, True])
async def test_produce_pairs_scales_bulk_page_limit_and_cleans_lookup_tables(fail_insert):
    from datetime import date

    from process.network_fhir_typed_contract import TypedFHIRGraphStage
    from process.network_fhir_typed_source import _produce_pairs
    from process.network_fhir_typed_sql import PAIR_BULK_ROLE_PAGE_SIZE, PAIR_ROLE_PAGE_SIZE

    savepoint = SimpleNamespace(start=AsyncMock(), commit=AsyncMock(), rollback=AsyncMock())
    boundaries = iter(["aff-1", None, "role-1", "role-2", "role-3", None])
    boundary_calls = []

    async def next_boundary(_query, kind, after, page_limit):
        boundary_calls.append((kind, after, page_limit))
        return next(boundaries)

    async def run_execute(statement, *_args):
        if fail_insert and statement.startswith("INSERT INTO " + stage.relation("pairs") + " "):
            raise RuntimeError("pair_statement_timeout")

    connection = SimpleNamespace(
        transaction=lambda: savepoint,
        execute=AsyncMock(side_effect=run_execute),
        fetchval=AsyncMock(side_effect=next_boundary),
    )
    stage = TypedFHIRGraphStage({"cells": "cells", "addresses": "addresses", "pairs": "pairs"})
    origin = SimpleNamespace(source_uri="https://fhir.example.test/r4/")
    if fail_insert:
        with pytest.raises(RuntimeError, match="pair_statement_timeout"):
            await _produce_pairs(connection, stage, origin, date(2026, 10, 1))
        savepoint.rollback.assert_awaited_once()
        assert not any("DROP TABLE" in call.args[0] for call in connection.execute.await_args_list)
        return
    await _produce_pairs(connection, stage, origin, date(2026, 10, 1))
    assert boundary_calls == [
        ("OrganizationAffiliation", "", PAIR_ROLE_PAGE_SIZE),
        ("OrganizationAffiliation", "aff-1", PAIR_ROLE_PAGE_SIZE),
        ("PractitionerRole", "", PAIR_ROLE_PAGE_SIZE),
        ("PractitionerRole", "role-1", PAIR_ROLE_PAGE_SIZE),
        ("PractitionerRole", "role-2", PAIR_BULK_ROLE_PAGE_SIZE),
        ("PractitionerRole", "role-3", PAIR_BULK_ROLE_PAGE_SIZE),
    ]
    drop_statements = [call.args[0] for call in connection.execute.await_args_list[-3:]]
    assert all(statement.startswith("DROP TABLE IF EXISTS pg_temp.") for statement in drop_statements)
    savepoint.commit.assert_awaited_once()
