# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Published bindings preserve source boundaries, complete documents and manual dispositions across a batch."""

import json
from uuid import uuid4

import pytest

from process import registry_imported_catalog_bindings as bindings
from process.network_approved_source_bindings import RegistryNetworkSourceCoordinates
from process.network_fhir_typed_mapping import TypedGraphApproval, _prepare_mapping_bindings, typed_graph_bindings
from process.registry_fhir_catalog_sources import fhir_catalog_source_generation
from tests.test_registry_fhir_catalog_sources import descriptor as source_descriptor
from tests.test_registry_imported_catalog_bindings_postgres import (
    _binding_override,
    _legacy_digest_descriptor,
)
from tests.test_registry_imported_catalog_bindings_postgres import (
    imported_catalog as imported_catalog,
)

pytestmark = pytest.mark.asyncio


async def _additional_edition(case, name, status, *, network=True):
    descriptor = source_descriptor(endpoint_id=name, dataset_id=name)
    coords = RegistryNetworkSourceCoordinates(**descriptor["coordinates"])
    generation = fhir_catalog_source_generation(descriptor)
    await case.connection.execute(
        f"INSERT INTO \"{case.catalog}\".registry_fhir_catalog_source VALUES($1,$2::jsonb,'published_normalized')",
        generation,
        json.dumps(descriptor),
    )
    await case.connection.execute(
        f'UPDATE "{case.control}".registry_fhir_catalog_snapshot SET source_vector_json=source_vector_json||$1::jsonb',
        json.dumps([{"source_id": coords.source_id, "source_generation": generation, "status": status}]),
    )
    if network:
        binding_id = uuid4()
        binding_by_field = {
            **descriptor["coordinates"],
            "revision": 3,
            "binding_id": str(binding_id),
            "source_key": name,
            "source_scope": {"organization_id": name, "source_generation": generation},
        }
        await case.connection.execute(
            f'INSERT INTO "{case.catalog}".registry_fhir_catalog_binding VALUES($1,10,$2,$3,$4::jsonb)',
            case.scope.metadata_generation,
            binding_id,
            coords.source_id,
            json.dumps(binding_by_field),
        )
    return coords, descriptor


async def _rows(connection, sql, arguments):
    return await connection.fetch(
        "WITH " + sql + " SELECT * FROM approved_network_bindings ORDER BY record_key", *arguments
    )


async def test_batch_keeps_document_and_typed_projection_for_each_recorded_edition(imported_catalog):
    case = imported_catalog
    async with case.connection.transaction():
        second = await _additional_edition(case, "second", "last_good")
        empty = await _additional_edition(case, "empty", "current", network=False)
        inputs = [(case.coordinates, _legacy_digest_descriptor(case.descriptor)), second, empty]
        with pytest.raises(ValueError, match="registry_imported_catalog_source_changed"):
            await bindings.prepare_published_fhir_binding_slots(
                case.connection, case.scope, case.approved, inputs, control_schema=case.control
            )
        token = "b" * 64
        scope = bindings.PublishedFHIRCatalogBindingScope(case.scope.metadata_generation, token)
        await case.connection.execute(
            f'ALTER TABLE "{case.control}".registry_fhir_catalog_snapshot ADD accounting_json jsonb'
        )
        await case.connection.execute(
            f'UPDATE "{case.control}".registry_fhir_catalog_snapshot SET published_at=NULL, accounting_json=$1::jsonb',
            json.dumps({"imported_source_inventory": {"token": token}}),
        )
        slots = await bindings.prepare_published_fhir_binding_slots(
            case.connection, scope, case.approved, inputs, control_schema=case.control
        )
        assert slots[0].descriptor == case.descriptor
        assert slots[1].descriptor is second[1]
        assert slots[2].descriptor is empty[1]
        counts = []
        for (coords, recorded), slot in zip(inputs, slots, strict=True):
            current = await bindings.current_catalog_descriptor(
                case.connection, scope, case.approved, recorded, control_schema=case.control
            )
            assert slot.descriptor == current
            old = await bindings.published_fhir_catalog_bindings_sql(
                case.connection, scope, case.approved, coords, current, control_schema=case.control
            )
            approval = TypedGraphApproval(case.approved, coords, current, catalog_bindings=scope, catalog_slot=slot)
            query = await typed_graph_bindings(case.connection, approval, control_schema=case.control)
            args = (case.approved.approved_revision, *coords.sql_parameters)
            oracle = await _rows(case.connection, old, args)
            assert await _rows(case.connection, query, args) == oracle
            assert await _rows(case.connection, query, (args[0] + 1, *args[1:])) == []
            typed = await typed_graph_bindings(case.connection, approval, control_schema=case.control, typed=True)
            generation = fhir_catalog_source_generation(current)
            mapped, args = await _prepare_mapping_bindings(case.connection, typed, (*args, generation), typed=True)
            assert args == (generation,)
            got = await case.connection.fetch(f"SELECT * FROM {mapped.relation} ORDER BY source_key")
            assert [tuple(binding_row) for binding_row in got] == sorted(
                (json.loads(binding_row["record_json"])["source_key"], generation, binding_row["network_id"])
                for binding_row in oracle
            )
            counts.append(mapped.count)
        assert counts == [2, 1, 0]
        with pytest.raises(ValueError, match="registry_imported_catalog_source_changed"):
            bindings.require_fhir_binding_slot(
                slots[1], scope, case.approved, case.coordinates, case.descriptor, case.control
            )
    assert await case.connection.fetchval("SELECT to_regclass($1::text)", slots[0].relation) is None


async def test_conflict_in_one_slot_rolls_back_the_entire_batch(imported_catalog):
    case = imported_catalog
    async with case.connection.transaction():
        good = await _additional_edition(case, "good", "current")
        await _binding_override(case, "network-20", 999, False)
        with pytest.raises(ValueError, match="registry_imported_catalog_binding_conflict"):
            await bindings.prepare_published_fhir_binding_slots(
                case.connection,
                case.scope,
                case.approved,
                [good, (case.coordinates, case.descriptor)],
                control_schema=case.control,
            )
        assert not await case.connection.fetchval(
            "SELECT EXISTS (SELECT FROM pg_class WHERE relnamespace=pg_my_temp_schema() AND relname LIKE 'fhir_binding_batch_%')"
        )


def _plan_tier_descriptor():
    from process.registry_fhir_catalog_observation import (
        CATALOG_OBSERVATION_CONTRACT,
        catalog_observation_descriptor_digest,
    )
    from process.uhc_provider_file_source_identity import UHC_PROVIDER_FILE_SOURCE_ID

    desc = source_descriptor(endpoint_id="tier", dataset_id="edition-tier")
    desc["coordinates"]["source_id"] = UHC_PROVIDER_FILE_SOURCE_ID
    desc["source_aliases"] = [UHC_PROVIDER_FILE_SOURCE_ID]
    digest = catalog_observation_descriptor_digest(desc)
    desc.update(accepted_receipt_sha256=digest, accepted_receipt_id=CATALOG_OBSERVATION_CONTRACT + ":" + digest)
    return desc


@pytest.mark.parametrize("wrong_key", [False, True])
async def test_batched_plan_tier_keeps_full_metadata_validation(imported_catalog, wrong_key):
    """The plan-tier mapper validates the full scoped record after a batch resolves its edition."""
    from process.network_fhir_typed_contract import TypedFHIRGraphError
    from tests.test_registry_fhir_plan_tier_bindings import source_key, tier_document

    case = imported_catalog
    async with case.connection.transaction():
        tier = tier_document()
        desc = _plan_tier_descriptor()
        generation = fhir_catalog_source_generation(desc)
        coords = RegistryNetworkSourceCoordinates(**desc["coordinates"])
        bid = uuid4()
        binding_by_field = {
            **desc["coordinates"],
            "binding_id": str(bid),
            "revision": 1,
            "source_key": "wrong" if wrong_key else source_key(tier),
            "source_scope": tier | {"source_generation": generation},
        }
        await case.connection.execute(
            f"INSERT INTO \"{case.catalog}\".registry_fhir_catalog_source VALUES($1,$2::jsonb,'published_normalized')",
            generation,
            json.dumps(desc),
        )
        await case.connection.execute(
            f'UPDATE "{case.control}".registry_fhir_catalog_snapshot SET source_vector_json=source_vector_json||$1::jsonb',
            json.dumps([{"source_generation": generation, "source_id": coords.source_id, "status": "current"}]),
        )
        await case.connection.execute(
            f'INSERT INTO "{case.catalog}".registry_fhir_catalog_binding VALUES($1,10,$2,$3,$4::jsonb)',
            case.scope.metadata_generation,
            bid,
            coords.source_id,
            json.dumps(binding_by_field),
        )
        slots = await bindings.prepare_published_fhir_binding_slots(
            case.connection,
            case.scope,
            case.approved,
            [(case.coordinates, case.descriptor), (coords, desc)],
            control_schema=case.control,
        )
        approval = TypedGraphApproval(case.approved, coords, desc, catalog_bindings=case.scope, catalog_slot=slots[1])
        query = await typed_graph_bindings(case.connection, approval, control_schema=case.control)
        args = (case.approved.approved_revision, *coords.sql_parameters, generation)
        if wrong_key:
            with pytest.raises(TypedFHIRGraphError, match="plan_tier_binding"):
                await _prepare_mapping_bindings(case.connection, query, args, typed=False)
        else:
            mapped, _ = await _prepare_mapping_bindings(case.connection, query, args, typed=False)
            selected = await case.connection.fetch("SELECT * FROM " + mapped.relation)
            assert [tuple(binding_row) for binding_row in selected] == [(source_key(tier), generation, 10)]


async def test_shared_binding_slots_skip_per_graph_temp_tables_and_enforce_scope(imported_catalog):
    """Typed slot reuse reads directly from fhir_binding_batch without per-graph temp tables or cross-slot leaks."""
    from process.network_fhir_typed_contract import TypedFHIRGraphError
    from process.network_fhir_typed_mapping import (
        _PAIR_PAGE_SIZE,
        _approved_office_keys,
        _mapping_binding_rows,
        _pair_binding_join,
    )

    case = imported_catalog
    async with case.connection.transaction():
        second = await _additional_edition(case, "second", "current")
        empty = await _additional_edition(case, "empty", "current", network=False)
        slot_inputs = [(case.coordinates, case.descriptor), second, empty]
        slots = await bindings.prepare_published_fhir_binding_slots(
            case.connection, case.scope, case.approved, slot_inputs, control_schema=case.control
        )
        assert [slot.binding_count for slot in slots] == [2, 1, 0]
        assert [slot.is_typed_scope_valid for slot in slots] == [True, True, True]

        expected_keys = [["network-10", "network-20"], ["second"], []]
        for (coords, current), slot, expected in zip(slot_inputs, slots, expected_keys, strict=True):
            approval = TypedGraphApproval(
                case.approved, coords, current, catalog_bindings=case.scope, catalog_slot=slot
            )
            typed_sql = await typed_graph_bindings(case.connection, approval, control_schema=case.control, typed=True)
            generation = fhir_catalog_source_generation(current)
            args = (case.approved.approved_revision, *coords.sql_parameters, generation)
            mapped, bound_args = await _prepare_mapping_bindings(
                case.connection, typed_sql, args, typed=True, catalog_slot=slot
            )
            assert bound_args == (generation,)
            assert mapped.owned_table is None
            assert mapped.slot == slot.slot
            assert mapped.relation == slot.relation
            assert sorted(await _approved_office_keys(case.connection, mapped)) == expected
            projected = await case.connection.fetch(
                "SELECT source_key,source_generation,network_id FROM "
                + _mapping_binding_rows(mapped)
                + " AS scoped ORDER BY source_key"
            )
            assert [entry["source_key"] for entry in projected] == expected
            large_stub = type(mapped)(mapped.relation, _PAIR_PAGE_SIZE + 1, owned_table=None, slot=slot.slot)
            lateral_sql = _pair_binding_join(large_stub, "$1::text")
            assert "effective_network_id AS network_id" in lateral_sql
            assert f"slot={slot.slot} AND " in lateral_sql
            with pytest.raises(TypedFHIRGraphError, match="approved_catalog_scope"):
                await _prepare_mapping_bindings(
                    case.connection, typed_sql, (*args[:-1], "f" * 64), typed=True, catalog_slot=slot
                )
        temp_per_graph = await case.connection.fetchval(
            "SELECT count(*) FROM pg_class "
            "WHERE relnamespace=pg_my_temp_schema() AND relname LIKE 'typed_network_bindings_%'"
        )
        assert temp_per_graph == 0


async def _insert_catalog_binding(case, source_id: str, binding_by_field: dict) -> None:
    await case.connection.execute(
        f'INSERT INTO "{case.catalog}".registry_fhir_catalog_binding VALUES($1,10,$2,$3,$4::jsonb)',
        case.scope.metadata_generation,
        uuid4(),
        source_id,
        json.dumps(binding_by_field),
    )


async def test_shared_binding_slot_rejects_bad_source_scope_and_mismatched_source_id(imported_catalog):
    """Bad source_scope fails only the invalid slot, and mismatched document_json source_id rows are excluded."""
    from process.network_fhir_typed_contract import TypedFHIRGraphError

    case = imported_catalog
    async with case.connection.transaction():
        bad_coords, bad_desc = await _additional_edition(case, "badscope", "current", network=False)
        bad_gen = fhir_catalog_source_generation(bad_desc)
        await _insert_catalog_binding(
            case,
            bad_coords.source_id,
            {
                **bad_desc["coordinates"],
                "revision": 3,
                "binding_id": str(uuid4()),
                "source_key": "bad-net",
                "source_scope": {"organization_id": "bad-net", "source_generation": case.generation},
            },
        )
        await _insert_catalog_binding(
            case,
            case.coordinates.source_id,
            {
                **case.descriptor["coordinates"],
                "source_id": "other-source",
                "revision": 3,
                "binding_id": str(uuid4()),
                "source_key": "spoofed-net",
                "source_scope": {"organization_id": "spoofed-net", "source_generation": case.generation},
            },
        )
        empty = await _additional_edition(case, "empty-sibling", "current", network=False)
        slots = await bindings.prepare_published_fhir_binding_slots(
            case.connection,
            case.scope,
            case.approved,
            [(case.coordinates, case.descriptor), (bad_coords, bad_desc), empty],
            control_schema=case.control,
        )
        assert [(slot.binding_count, slot.is_typed_scope_valid) for slot in slots] == [
            (2, True),
            (1, False),
            (0, True),
        ]
        approval = TypedGraphApproval(
            case.approved, bad_coords, bad_desc, catalog_bindings=case.scope, catalog_slot=slots[1]
        )
        typed_sql = await typed_graph_bindings(case.connection, approval, control_schema=case.control, typed=True)
        args = (case.approved.approved_revision, *bad_coords.sql_parameters, bad_gen)
        with pytest.raises(TypedFHIRGraphError, match="approved_catalog_scope"):
            await _prepare_mapping_bindings(case.connection, typed_sql, args, typed=True, catalog_slot=slots[1])


async def test_pinned_phase_shared_binding_batch_survives_commit_and_cleans_up(imported_catalog):
    """Pinned shared batch tables survive phase commits and are dropped by post-phase or rollback cleanup."""
    from unittest.mock import patch

    from process.network_address_artifact import CONTRACT as ADDRESS_CONTRACT
    from process.network_phase_transactions import commit_phase, phased_transaction, pin_phase_address

    case = imported_catalog
    second = await _additional_edition(case, "pinned-second", "current")
    batch_relation = None
    pinned_address_by_field = {
        "contract": ADDRESS_CONTRACT,
        "generation_id": "a" * 64,
        "namespace": {"name": "public"},
        "table": {"schema_name": "public", "table_name": "entity_address_unified"},
        "descriptor_sha256": "b" * 64,
    }
    with pytest.raises(RuntimeError, match="abort_after_commit"):
        async with phased_transaction(case.connection):
            with patch("process.network_address_artifact._descriptor", side_effect=lambda descriptor: descriptor):
                pin_phase_address(case.connection, pinned_address_by_field)
            slots = await bindings.prepare_published_fhir_binding_slots(
                case.connection,
                case.scope,
                case.approved,
                [(case.coordinates, case.descriptor), second],
                control_schema=case.control,
            )
            batch_relation = slots[0].relation
            await commit_phase(case.connection)
            assert await case.connection.fetchval("SELECT to_regclass($1::text)", batch_relation) is not None
            await bindings.drop_published_fhir_binding_slots(case.connection, slots, suppress_errors=False)
            assert await case.connection.fetchval("SELECT to_regclass($1::text)", batch_relation) is None

            slots_rollback = await bindings.prepare_published_fhir_binding_slots(
                case.connection,
                case.scope,
                case.approved,
                [(case.coordinates, case.descriptor), second],
                control_schema=case.control,
            )
            batch_relation = slots_rollback[0].relation
            await commit_phase(case.connection)
            raise RuntimeError("abort_after_commit")
    assert batch_relation is not None
    assert await case.connection.fetchval("SELECT to_regclass($1::text)", batch_relation) is None
