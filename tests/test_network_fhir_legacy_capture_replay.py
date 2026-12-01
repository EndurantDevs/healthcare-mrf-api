# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Exercise explicit typed replay with read-only, differently shaped checker scratch."""

import os
from types import SimpleNamespace
from uuid import uuid4

import asyncpg
import pytest

from process import network_fhir_typed_source as typed
from process.network_fhir_typed_contract import TypedFHIRGraphError
from tests.test_network_fhir_typed_bulk_capture_postgres import _make_pages_export, _plan_tier_origin, _witness_entry


async def _temporary_stage(connection, definitions, prefix):
    names_by_kind = {kind: prefix + "_" + kind for kind in definitions}
    for kind, ddl in definitions.items():
        await connection.execute(f'CREATE TEMP TABLE "{names_by_kind[kind]}" ({ddl})')
    return await typed.bind_typed_graph_stage(connection, schema_name="pg_temp", table_names=names_by_kind)


def _replay_fixture_export():
    dataset = str(uuid4())
    location_by_field = {"first_line": "123 Main St", "city_name": "Boston", "state_name": "MA", "postal_code": "02110"}
    role_by_field = {
        "practitioner_ref": "Practitioner/prac",
        "network_refs": ["Organization/net", "Organization/net"],
        "location_refs": ["Location/office", "Location/office", "Location/office"],
    }
    witness_rows = (
        _witness_entry(dataset, "Location", "office", location_by_field),
        _witness_entry(dataset, "Organization", "net", {}),
        _witness_entry(dataset, "Practitioner", "prac", {"npi": "1234567893"}),
        _witness_entry(dataset, "PractitionerRole", "role", role_by_field),
    )
    origin = _plan_tier_origin("synthetic-network-source", dataset, [witness_rows])
    export = _make_pages_export(origin, [witness_rows])
    replay_args_by_name = {
        "source_profile": SimpleNamespace(catalog_schema=origin.header_relation["schema"]),
        "reviewed_origin": origin,
        "membership_as_of": "2026-10-01",
    }
    return export, replay_args_by_name


async def _damage_stage_preserving_totals(connection, capture_stage, *, factored_capture):
    # These changes preserve the captured aggregate counts.
    if factored_capture:
        await connection.execute(
            "UPDATE " + capture_stage.relation("network_sets") + " SET network_multiplicities='{3}'"
        )
        await connection.execute(
            "UPDATE " + capture_stage.relation("location_sets") + " SET location_multiplicities='{2}'"
        )
    else:
        await connection.execute("UPDATE " + capture_stage.relation("pairs") + " SET evidence_basis='wrong'")


@pytest.mark.asyncio
@pytest.mark.parametrize("factored_capture", [False, True], ids=["legacy-capture", "factored-capture"])
async def test_explicit_readonly_replay_checks_the_other_representation(factored_capture):
    """Verify read-only replay checks cross-layout captures and detects count-preserving tampering."""
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must explicitly select an isolated database")
    export, replay_args_by_name = _replay_fixture_export()
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        async with connection.transaction():
            capture_stage = await _temporary_stage(
                connection, typed._DDL if factored_capture else typed._LEGACY_DDL, "capture"
            )
            replay_stage = await _temporary_stage(
                connection, typed._LEGACY_DDL if factored_capture else typed._DDL, "replay"
            )
            document = await typed.produce_typed_source_graph(export, connection, capture_stage, **replay_args_by_name)
            assert (document["counts"]["pair_rows"], document["counts"]["reference_rows"]) == (1, 6)

        async with connection.transaction(readonly=True):
            assert (
                await typed.verify_typed_source_graph(
                    export, connection, capture_stage, replay_stage=replay_stage, **replay_args_by_name
                )
                == 4
            )
            assert await connection.fetchval("SELECT count(*) FROM " + replay_stage.relation("checks")) == 4
            if factored_capture:
                assert await connection.fetchval("SELECT count(*) FROM " + replay_stage.relation("pairs")) == 0
            else:
                assert dict(await typed.hyperedge_pair_counts(connection, replay_stage)) == {"rows": 1, "refs": 6}

        async with connection.transaction():
            await _damage_stage_preserving_totals(connection, capture_stage, factored_capture=factored_capture)
            damaged_replay = await _temporary_stage(
                connection, typed._LEGACY_DDL if factored_capture else typed._DDL, "damage"
            )
        async with connection.transaction(readonly=True):
            with pytest.raises(TypedFHIRGraphError, match="raw_graph_differs"):
                await typed.verify_typed_source_graph(
                    export, connection, capture_stage, replay_stage=damaged_replay, **replay_args_by_name
                )
    finally:
        await connection.close()
