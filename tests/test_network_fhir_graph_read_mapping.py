# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Map the same projected graph through fresh, retained and sampled reads."""

import os
from types import SimpleNamespace

import asyncpg
import pytest

from process import network_fhir_typed_mapping as mapping
from process import network_fhir_typed_source as source
from process.network_fhir_sampled_validation import SampledTypedGraphRead
from process.network_fhir_typed_capture import TypedGraphRead
from process.registry_typed_retained_source import RetainedTypedGraphRead, RetainedTypedSourceProof
from tests.test_network_fhir_typed_bulk_capture_postgres import _AS_OF, _BASE_URI, _fixture_wire_rows


@pytest.mark.asyncio
@pytest.mark.parametrize("factored", [False, True], ids=["flat", "factored"])
async def test_graph_reads_map_identical_evidence(factored):
    dsn = os.getenv("NETWORK_REGISTRY_TEST_DSN")
    if not dsn:
        pytest.skip("NETWORK_REGISTRY_TEST_DSN must select an isolated database")
    generation = "a" * 64
    connection = await asyncpg.connect(dsn.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        async with connection.transaction(), source._workspace(connection, factored=factored) as stage:
            await source._project_page(connection, stage, _fixture_wire_rows(plan_tiers=False))
            await source._canonicalize(connection, stage)
            await source._pairs(connection, stage, SimpleNamespace(source_uri=_BASE_URI), _AS_OF)
            await connection.execute(
                "CREATE TEMP TABLE approved AS SELECT 'net-active'::text source_key,$1::text source_generation,1 network_id",
                generation,
            )
            approved = mapping._PreparedBindingRows("pg_temp.approved", 1)
            loaded = TypedGraphRead(stage, {"capture_sha256": generation}, None)
            retained = RetainedTypedGraphRead(loaded, RetainedTypedSourceProof("", "", "", generation))
            evidence_batches = []
            for read in (loaded, retained, SampledTypedGraphRead(loaded, "{}")):
                mapped = mapping.TypedGraphMapping(read, await mapping.create_typed_mapping_tables(connection), {})
                await mapping._office_inputs(connection, read, mapped, approved)
                await connection.execute(
                    f"INSERT INTO {mapped.relation('bindings')} SELECT 'npi',provider_id,location_id,"
                    f"location_id::text,'provider',provider_id FROM {mapped.relation('offices')}"
                )
                counts = await mapping._map_pair_rows(connection, read, mapped, approved, (generation,))
                assert (counts["mapped_pair_rows"], counts["mapped_reference_rows"]) == (3, 6)
                evidence_batches.append(
                    await connection.fetch(f"SELECT * FROM {mapped.relation('memberships')} ORDER BY evidence_id")
                )
            assert len(evidence_batches[0]) == 3
            assert evidence_batches[0] == evidence_batches[1] == evidence_batches[2]
    finally:
        await connection.close()
