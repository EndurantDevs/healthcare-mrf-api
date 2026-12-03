# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL end-to-end verification for spooled merged-role compact-v2 intake and completion."""

from __future__ import annotations

import json

import pytest

from db.plan_release_storage import storage_relation
from process import provider_directory_bulk_grouping as grouping
from process import provider_directory_bulk_prepare as bulk_prepare
from process import provider_directory_bulk_spool as spool
from process import provider_directory_compact_payload as compact
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_generic_source_policy as source
from process import provider_directory_generic_source_storage as storage
from process import provider_directory_role_merge as role_merge
from process.provider_directory_generic_candidate import GenericCandidateError
from process.provider_directory_resource_hash import (
    SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
    resource_payload_sha256_for_contract,
)
from process.provider_directory_source_storage_binding import CompactV2FHIRSourceStorage
from tests.provider_directory_semantic_proof_v3_postgres_support import (
    CANONICAL_BASE,
    PROJECTION_AS_OF,
    _candidate_stored_proof,
    _semantic_database,
)
from tests.provider_directory_semantic_proof_v3_postgres_support import (
    SOURCE_ID as SEMANTIC_SOURCE_ID,
)
from tests.provider_directory_semantic_proof_v3_postgres_support import (
    importer as semantic_importer,
)
from tests.provider_directory_semantic_proof_v3_postgres_support import (
    semantic_source_template as semantic_source_template,
)
from tests.test_provider_directory_compact_completion_postgres import _candidate
from tests.test_provider_directory_compact_intake_postgres import (
    intake_case as intake_case,
)

CONTRACT = SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT
NETWORK_URL = "http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/network-reference"


def _raw_role(role_id: str, practitioner: int, network: int) -> bytes:
    return json.dumps(
        {
            "resourceType": "PractitionerRole",
            "id": role_id,
            "active": True,
            "practitioner": {"reference": f"Practitioner/p{practitioner}"},
            "organization": {"reference": "Organization/o1"},
            "location": [{"reference": f"Location/l{practitioner % 2}"}],
            "specialty": [{"coding": [{"system": "http://nucc.org/provider-taxonomy", "code": "207Q00000X"}]}],
            "extension": [{"url": NETWORK_URL, "valueReference": {"reference": f"Organization/net{network}"}}],
        }
    ).encode()


def _prepare_verified_grouped_outputs(group_root, prepare_context, partitions, native_buckets):
    """Group two synthetic outputs and run cross-output native-role bucket verification."""
    outputs = [
        [_raw_role(f"role-{role_index}", role_index % 4, role_index // 4) for role_index in range(0, 12)],
        [_raw_role(f"role-{role_index}", role_index % 4, role_index // 4) for role_index in range(12, 24)],
    ]
    for output_index, lines in enumerate(outputs):
        writer = grouping.GroupWriter(group_root, output_index, partitions, native_buckets=native_buckets)
        prepared = bulk_prepare.prepare_lines(lines, prepare_context)
        assert prepared.error is None
        writer.write(prepared.rows)
        writer.finish(len(lines))
    for bucket in range(native_buckets):
        grouping.verify_native_role_bucket(group_root, bucket, [0, 1], partitions, native_buckets)
    grouping.mark_native_roles_verified(group_root)
    grouping.discard_native_roles(group_root)


async def _load_compact_v2_partitions(case, group_root, partitions, source_id):
    """Load every partition into compact-v2 storage and replay partition 0 to verify idempotency."""
    proof_scope = grouping.CompactV2ProofScope(
        dataset_id=case.candidate.dataset_id,
        endpoint_id=case.candidate.endpoint_id,
        acquisition_root_run_id=case.candidate.acquisition_root_run_id,
        source_ids=(source_id,),
    )
    for partition in (*range(partitions), 0):
        prepared_batches = grouping.reduce_partition_compact_v2(
            group_root, partition, [0, 1], CONTRACT, partitions, batch_size=3, proof_scope=proof_scope
        )
        for plain_rows, prepared_v2, _built_proof in prepared_batches:
            async with source.source_transaction(case.database):
                await storage.append_generic_source_batch(
                    case.database, case.directory, case.candidate, plain_rows, prepared_v2=prepared_v2
                )


@pytest.mark.asyncio
async def test_postgres_spooled_merged_roles_complete_in_compact_v2(intake_case, monkeypatch, tmp_path):
    """Spooled merged roles load with pre-prepared compact-v2 batches, replay cleanly, and complete."""
    case = await _candidate(intake_case, "dataset-compact-v2-merged-roles", semantic=True)
    source_id = case.metadata["source_ids"][0]
    monkeypatch.setenv(role_merge.MERGED_ROLE_SOURCES_ENV, source_id)
    monkeypatch.setenv(spool.SPOOL_SOURCES_ENV, source_id)
    monkeypatch.setenv(spool.SPOOL_ROOT_ENV, str(tmp_path / "spool"))
    case.factory.storage_binding = CompactV2FHIRSourceStorage(
        storage_schema=case.factory.storage_binding.storage_schema,
        catalog_schema=case.factory.storage_binding.catalog_schema,
    )
    prepare_context = bulk_prepare.PrepareContext(
        source_id=source_id,
        resource_type="PractitionerRole",
        run_id=case.candidate.acquisition_root_run_id,
        log_identity="https://bulk.synthetic.test/<redacted>:sha256:0000000000000000",
        dataset_id=case.candidate.dataset_id,
        resource_hash_contract=CONTRACT,
        semantic_projection_as_of="2026-11-14",
        merge_roles=True,
        strict=True,
    )
    group_root = tmp_path / "group"
    _prepare_verified_grouped_outputs(group_root, prepare_context, partitions=4, native_buckets=8)

    async with source.source_transaction(case.database):
        binding = await storage.prepare_generic_source_candidate(
            case.database, case.directory, case.candidate, payload_format=compact.COMPACT_V2_FORMAT
        )
        assert binding["payload_format"] == compact.COMPACT_V2_FORMAT

    unstripped = bulk_prepare.prepare_lines([_raw_role("role-unstripped", 99, 1)], prepare_context).rows
    async with source.source_transaction(case.database):
        with pytest.raises(GenericCandidateError, match="compact_role_merge_unsupported"):
            await storage.append_generic_source_batch(case.database, case.directory, case.candidate, unstripped)

    await _load_compact_v2_partitions(case, group_root, partitions=4, source_id=source_id)

    async with source.source_transaction(case.database):
        completed = await completion.complete_generic_source_candidate(
            case.database, case.directory, case.candidate, rebuild_proof_shards=False
        )
        assert completed["phase"] == "prepared"
        assert completed["payload_format"] == compact.COMPACT_V2_FORMAT

    output_view = storage_relation("source_schema", completed["tables"][storage.RESOURCE]["name"])
    stored_rows = await case.connection.fetch(
        f"SELECT resource_type, resource_id, payload_hash, payload_json FROM {output_view} ORDER BY resource_id"
    )
    assert len(stored_rows) == 4
    for stored_row in stored_rows:
        payload_by_field = json.loads(stored_row["payload_json"])
        assert stored_row["resource_type"] == "PractitionerRole"
        assert role_merge.NATIVE_ROLES not in payload_by_field
        assert payload_by_field["network_refs"] == [f"Organization/net{index}" for index in range(6)]
        expected_hash = resource_payload_sha256_for_contract(
            payload_by_field, CONTRACT, resource_type="PractitionerRole"
        )
        assert stored_row["payload_hash"] == expected_hash


async def _persist_compact_partition_with_proof(group_root, partition, partitions, proof_scope):
    """Persist one reduced compact-v2 partition and its prebuilt proof shard in one transaction."""
    prepared_batches = grouping.reduce_partition_compact_v2(
        group_root, partition, [0, 1], CONTRACT, partitions, batch_size=3, proof_scope=proof_scope
    )
    for plain_rows, prepared_v2, built_proof in prepared_batches:
        async with source.source_transaction(semantic_importer.db):
            await bulk_prepare.persist_prepared_rows(
                semantic_importer,
                plain_rows,
                dataset_id=proof_scope.dataset_id,
                resource_hash_contract=CONTRACT,
                semantic_projection_as_of=PROJECTION_AS_OF,
                prepared_v2=prepared_v2,
                built_proof=built_proof,
            )


async def _admit_compact_proof_candidate(database, schema, dataset_id):
    """Insert endpoint and dataset header rows for a compact-v2 proof-enabled candidate."""
    candidate = semantic_importer.EndpointDatasetCandidate(
        endpoint_id=f"endpoint-{dataset_id}"[:64],
        dataset_id=dataset_id,
        acquisition_root_run_id=f"root-{dataset_id}"[:64],
        source_ids=(SEMANTIC_SOURCE_ID,),
        selected_resources=("PractitionerRole",),
        expected_resources=("PractitionerRole",),
        import_run_id="run-semantic-proof",
        previous_dataset_id=None,
        resource_hash_contract=CONTRACT,
        semantic_projection_as_of=PROJECTION_AS_OF,
        proof_resource_scope=semantic_importer._provider_directory_proof_resource_scope(("PractitionerRole",)),
    )
    metadata_by_field = semantic_importer._endpoint_dataset_candidate_metadata(candidate)
    async with source.source_transaction(database):
        await database.status(
            f'INSERT INTO "{schema}".provider_directory_api_endpoint '
            "(endpoint_id,canonical_api_base,credential_descriptor_hash,endpoint_signature_hash) "
            "VALUES (:endpoint_id,:base,repeat('c',64),repeat('d',64))",
            endpoint_id=candidate.endpoint_id,
            base=CANONICAL_BASE,
        )
        await semantic_importer._upsert_endpoint_dataset_candidate(database, candidate, metadata_by_field)
        await storage.prepare_generic_source_candidate(
            database, semantic_importer, candidate, payload_format=compact.COMPACT_V2_FORMAT
        )
    return candidate


@pytest.mark.asyncio
async def test_postgres_compact_v2_grouped_load_persists_prebuilt_proof_and_replays(monkeypatch, tmp_path):
    """Prebuilt proof shards persist atomically with compact-v2 batches and remain stable across replay."""
    monkeypatch.setenv(role_merge.MERGED_ROLE_SOURCES_ENV, SEMANTIC_SOURCE_ID)
    monkeypatch.setenv(spool.SPOOL_SOURCES_ENV, SEMANTIC_SOURCE_ID)
    monkeypatch.setenv(spool.SPOOL_ROOT_ENV, str(tmp_path / "spool"))
    async with _semantic_database(monkeypatch) as (database, schema):
        database.semantic_component.factory.storage_binding = CompactV2FHIRSourceStorage("catalog_schema", schema)
        monkeypatch.setattr(semantic_importer, "_schema", lambda: "catalog_schema")
        dataset_id = "dataset-compact-v2-prebuilt-proof"
        candidate = await _admit_compact_proof_candidate(database, schema, dataset_id)
        prepare_context = bulk_prepare.PrepareContext(
            source_id=SEMANTIC_SOURCE_ID,
            resource_type="PractitionerRole",
            run_id=candidate.acquisition_root_run_id,
            log_identity="https://bulk.synthetic.test/<redacted>:sha256:0000000000000000",
            dataset_id=dataset_id,
            resource_hash_contract=CONTRACT,
            semantic_projection_as_of=PROJECTION_AS_OF,
            merge_roles=True,
            strict=True,
        )
        group_root = tmp_path / "group"
        _prepare_verified_grouped_outputs(group_root, prepare_context, partitions=4, native_buckets=8)
        proof_scope = grouping.CompactV2ProofScope(
            dataset_id=dataset_id,
            endpoint_id=candidate.endpoint_id,
            acquisition_root_run_id=candidate.acquisition_root_run_id,
            source_ids=(SEMANTIC_SOURCE_ID,),
        )
        for partition in range(4):
            await _persist_compact_partition_with_proof(group_root, partition, 4, proof_scope)
        before_replay = await _candidate_stored_proof(database, candidate)
        await _persist_compact_partition_with_proof(group_root, 0, 4, proof_scope)
        after_replay = await _candidate_stored_proof(database, candidate)
        assert after_replay.resource_hashes == before_replay.resource_hashes
        assert after_replay.resource_counts == before_replay.resource_counts
        assert after_replay.resource_counts["PractitionerRole"] == 4
        async with source.source_transaction(database):
            completed = await completion.complete_generic_source_candidate(
                database, semantic_importer, candidate, rebuild_proof_shards=False
            )
            assert completed["phase"] == "prepared"
            assert completed["payload_format"] == compact.COMPACT_V2_FORMAT
