# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""PostgreSQL integration tests for lossless durable proof-shard compaction."""

from __future__ import annotations

import hashlib
import importlib
import json
from contextlib import asynccontextmanager

import pytest

from process import provider_directory_proof_compaction as compaction
from process.provider_directory_generic_source_policy import source_transaction
from process.provider_directory_proof_compaction import (
    ProofCompactionOptions,
    ProofCompactionTarget,
)
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_PROOF_SHARD_TABLE,
    ProviderDirectoryProofStoreError,
    build_stored_dataset_proof,
    persist_dataset_proof_shard,
)
from tests.provider_directory_source_postgres_support import source_component_database

importer = importlib.import_module("process.provider_directory_fhir")

DATASET_ID = "dataset-compact-pg"
ENDPOINT_ID = "endpoint-compact-pg"
ROOT_RUN_ID = "root-compact-pg"
SOURCE_IDS = ("source-a", "source-b")
SELECTED_RESOURCES = ("Location", "Organization", "Practitioner")


def _candidate():
    return importer.EndpointDatasetCandidate(
        endpoint_id=ENDPOINT_ID,
        dataset_id=DATASET_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        selected_resources=SELECTED_RESOURCES,
        expected_resources=SELECTED_RESOURCES,
        import_run_id=ROOT_RUN_ID,
        previous_dataset_id=None,
        resource_hash_contract=importer.LEGACY_RESOURCE_HASH_CONTRACT,
    )


def _target() -> ProofCompactionTarget:
    return ProofCompactionTarget(
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        selected_resources=SELECTED_RESOURCES,
    )


def _row(resource_type: str, resource_id: str, payload_by_field: dict[str, object]) -> dict[str, object]:
    return {
        "dataset_id": DATASET_ID,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": hashlib.sha256(json.dumps(payload_by_field, sort_keys=True).encode()).hexdigest(),
        "payload_json": payload_by_field,
    }


@asynccontextmanager
async def _compaction_database(monkeypatch: pytest.MonkeyPatch):
    """Create a real provisioned PostgreSQL source schema with one acquiring candidate."""

    async with source_component_database(monkeypatch) as component:
        database, schema = component.database, component.policy.schema
        monkeypatch.setattr(importer, "db", database)
        async with source_transaction(database):
            await database.status(
                f'INSERT INTO "{schema}".provider_directory_api_endpoint '
                "(endpoint_id,canonical_api_base,credential_descriptor_hash,endpoint_signature_hash) "
                "VALUES (:endpoint_id,'https://example.test/fhir',repeat('a',64),repeat('b',64))",
                endpoint_id=ENDPOINT_ID,
            )
            for source_id in SOURCE_IDS:
                await database.status(
                    f'INSERT INTO "{schema}".provider_directory_source '
                    "(source_id,org_name,endpoint_id,canonical_api_base,requires_registration,requires_api_key) "
                    "VALUES (:source_id,'Compaction fixture',:endpoint_id,'https://example.test/fhir',false,false)",
                    source_id=source_id,
                    endpoint_id=ENDPOINT_ID,
                )
            await importer._ensure_endpoint_dataset_candidate(_candidate())
        yield database, schema


async def _seed_fragmented_shards(database, schema: str):
    """Persist 11 single-row shards across three families and return the uncompacted proof."""

    async with source_transaction(database), database.acquire() as connection:
        for index in range(6):
            await persist_dataset_proof_shard(
                connection,
                schema,
                [
                    _row(
                        "Location",
                        f"loc-{index}",
                        {"first_line": f"{index} Main", "latitude": "41", "longitude": "-87"},
                    )
                ],
                dataset_id=DATASET_ID,
            )
        for index in range(4):
            await persist_dataset_proof_shard(
                connection,
                schema,
                [_row("Practitioner", f"prac-{index}", {"npi": f"123456789{index}", "addresses": [{}]})],
                dataset_id=DATASET_ID,
            )
        await persist_dataset_proof_shard(
            connection,
            schema,
            [_row("Organization", "org-1", {"npi": "1234567890", "address_json": [{}]})],
            dataset_id=DATASET_ID,
        )
        return await build_stored_dataset_proof(
            connection,
            schema,
            dataset_id=DATASET_ID,
            endpoint_id=ENDPOINT_ID,
            acquisition_root_run_id=ROOT_RUN_ID,
            source_ids=SOURCE_IDS,
            selected_resources=SELECTED_RESOURCES,
        )


async def _set_parent_status(database, schema: str, status: str) -> None:
    """Update the candidate header status in a committed publisher transaction."""

    async with source_transaction(database):
        await database.status(
            f'UPDATE "{schema}".provider_directory_endpoint_dataset SET status=:status WHERE dataset_id=:dataset_id;',
            status=status,
            dataset_id=DATASET_ID,
        )


@pytest.mark.asyncio
async def test_postgres_compaction_coalesces_asyncpg_shards_and_preserves_proof(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify real asyncpg Record streaming, DELETE+INSERT compaction, and exact sealed proof match."""

    async with _compaction_database(monkeypatch) as (database, schema):
        before = await _seed_fragmented_shards(database, schema)
        assert before.metadata["shard_count"] == 11

        await _set_parent_status(database, schema, "failed")
        monkeypatch.setattr(compaction, "COMPACT_PROOF_SHARD_THRESHOLD", 4)
        monkeypatch.setattr(compaction, "COMPACT_PROOF_SHARD_TARGET_ROWS", 3)
        async with source_transaction(database, isolation="repeatable read"), database.acquire() as connection:
            after = await importer._stored_candidate_content_proof(
                connection,
                _candidate(),
                ROOT_RUN_ID,
            )

        persisted_count = await database.scalar(
            f'SELECT count(*) FROM "{schema}"."{PROVIDER_DIRECTORY_PROOF_SHARD_TABLE}" WHERE dataset_id=:dataset_id;',
            dataset_id=DATASET_ID,
        )
        assert persisted_count == 5
        assert after.metadata["shard_count"] == 5
        assert (after.dataset_hash, after.resource_count, after.resource_hashes, after.resource_counts) == (
            before.dataset_hash,
            before.resource_count,
            before.resource_hashes,
            before.resource_counts,
        )
        assert after.source_metrics == before.source_metrics
        assert after.metadata["npi_set_sha256"] == before.metadata["npi_set_sha256"]

        await _set_parent_status(database, schema, "validated")
        async with source_transaction(database, isolation="repeatable read"), database.acquire() as connection:
            with pytest.raises(ProviderDirectoryProofStoreError, match="immutable"):
                await compaction.compact_stored_dataset_proof_shards(
                    connection,
                    schema,
                    _target(),
                    options=ProofCompactionOptions(shard_threshold=1, target_rows=10),
                )
