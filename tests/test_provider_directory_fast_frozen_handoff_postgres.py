# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL verification for fast frozen-handoff validation across compact formats."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from db.plan_release_storage import storage_relation
from process import provider_directory_compact_payload as compact
from process import provider_directory_compact_reader as compact_reader
from process import provider_directory_compact_source_completion as compact_completion
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_content_proof as content_proof
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_generic_source_storage as storage
from process import provider_directory_proof_fast as proof_fast
from process import provider_directory_proof_store as proof_store
from process import provider_directory_stage2_parallel as stage2_parallel
from process.provider_directory_proof_store import (
    PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY,
    PROVIDER_DIRECTORY_PROOF_SHARD_TABLE,
    ProviderDirectoryProofStoreError,
    ProviderDirectoryStoredProofOptions,
)
from tests.test_provider_directory_compact_intake_postgres import directory
from tests.test_provider_directory_compact_intake_postgres import intake_case as intake_case
from tests.test_provider_directory_stage2_scaling_postgres import (
    _ensure_proof_shard_table,
    _readonly_asyncpg_factory,
    _setup_compact_reader_case,
)


async def _seed_proof_shards_for_prepared(case, policy, prepared_by_field, source_ids, contract):
    """Build and store durable proof shards directly from the compact candidate rows."""
    raw_reader = await compact_reader.load_compact_resource_reader(
        case.connection, policy.schema, prepared_by_field, case.candidate.dataset_id
    )
    assert raw_reader is not None
    page_entries, _, _ = await raw_reader.fetch_dataset_page(
        case.connection, None, None, 1000, payload_key="payload_json"
    )
    entries_by_family: dict[str, list[dict]] = {}
    for assembled_entry in page_entries:
        decoded_by_field = {**assembled_entry, "payload_json": json.loads(assembled_entry["payload_json"])}
        entries_by_family.setdefault(assembled_entry["resource_type"], []).append(decoded_by_field)
    proof_rel = storage_relation(policy.schema, PROVIDER_DIRECTORY_PROOF_SHARD_TABLE)
    for family_entries in entries_by_family.values():
        descriptor_by_field, compressed = proof_store.build_dataset_proof_shard(
            family_entries,
            dataset_id=case.candidate.dataset_id,
            endpoint_id=case.candidate.endpoint_id,
            acquisition_root_run_id=case.candidate.acquisition_root_run_id,
            source_ids=source_ids,
            resource_hash_contract=contract,
        )
        await case.connection.execute(
            f"INSERT INTO {proof_rel} (dataset_id,shard_id,endpoint_id,acquisition_root_run_id,"
            "source_ids_json,resource_count,resource_counts_json,first_identity_json,last_identity_json,"
            "input_sha256,artifact_sha256,artifact_byte_count,payload_bytes) "
            "VALUES($1,$2,$3,$4,$5::jsonb,$6,$7::jsonb,$8::jsonb,$9::jsonb,$10,$11,$12,$13)",
            descriptor_by_field["dataset_id"],
            descriptor_by_field["shard_id"],
            descriptor_by_field["endpoint_id"],
            descriptor_by_field["acquisition_root_run_id"],
            json.dumps(descriptor_by_field["source_ids"]),
            descriptor_by_field["resource_count"],
            json.dumps(descriptor_by_field["resource_counts"]),
            json.dumps(descriptor_by_field["first_identity"]),
            json.dumps(descriptor_by_field["last_identity"]),
            descriptor_by_field["input_sha256"],
            descriptor_by_field["artifact_sha256"],
            descriptor_by_field["artifact_byte_count"],
            compressed,
        )


def _frozen_header_by_field(candidate, stored_proof, scope_resources, source_ids):
    """Build a sealed validated header dict for frozen-handoff verification tests."""
    return {
        "dataset_id": candidate.dataset_id,
        "endpoint_id": candidate.endpoint_id,
        "acquisition_root_run_id": candidate.acquisition_root_run_id,
        "status": "validated",
        "is_current": False,
        "dataset_hash": stored_proof.dataset_hash,
        "resource_count": stored_proof.resource_count,
        "completion_proof_json": None,
        "publication_metadata_json": json.dumps(
            {
                "selected_resources": list(scope_resources),
                "proof_resource_scope": list(scope_resources),
                "source_ids": list(source_ids),
                "resource_hash_contract": candidate.resource_hash_contract,
                "semantic_projection_as_of": candidate.semantic_projection_as_of,
                "resource_counts": stored_proof.resource_counts,
                PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY: stored_proof.metadata,
            }
        ),
    }


async def _prepare_validated_frozen_case(intake_case, monkeypatch, payload_format: str):
    """Build a prepared compact candidate with durable proof shards and sealed header metadata."""
    case, prepared_by_field = await _setup_compact_reader_case(intake_case, monkeypatch, payload_format)
    await _ensure_proof_shard_table(case.connection)
    policy = SimpleNamespace(schema="source_schema")
    scope_resources = tuple(sorted(case.candidate.selected_resources))
    source_ids = tuple(prepared_by_field["identity"]["metadata"]["source_ids"])
    contract = case.candidate.resource_hash_contract
    projection_as_of = case.candidate.semantic_projection_as_of
    async with case.connection.transaction():
        frozen = completion._FrozenSourceRows(case.connection)
        full_proof, _ = await compact_reader.run_frozen_direct_content_proof(
            frozen, directory, policy, prepared_by_field, scope_resources=scope_resources, contract=contract
        )
        await _seed_proof_shards_for_prepared(case, policy, prepared_by_field, source_ids, contract)
        stored_proof = await proof_store.build_stored_dataset_proof(
            frozen,
            policy.schema,
            dataset_id=case.candidate.dataset_id,
            endpoint_id=case.candidate.endpoint_id,
            acquisition_root_run_id=case.candidate.acquisition_root_run_id,
            source_ids=source_ids,
            selected_resources=scope_resources,
            options=ProviderDirectoryStoredProofOptions(
                scope_resources, contract, projection_as_of, PROVIDER_DIRECTORY_PROOF_SHARD_TABLE
            ),
        )
    assert stored_proof.dataset_hash == full_proof.dataset_hash
    assert stored_proof.resource_count == full_proof.resource_count
    document_by_field = {
        **prepared_by_field,
        "tables": {
            **prepared_by_field["tables"],
            PROVIDER_DIRECTORY_PROOF_SHARD_TABLE: {
                "schema": policy.schema,
                "name": PROVIDER_DIRECTORY_PROOF_SHARD_TABLE,
            },
        },
    }
    header_by_field = _frozen_header_by_field(case.candidate, stored_proof, scope_resources, source_ids)
    return case, policy, document_by_field, header_by_field, full_proof, stored_proof


@pytest.mark.asyncio
@pytest.mark.parametrize("payload_format", [compact.SHARED_BODY_FORMAT, compact_v2.COMPACT_V2_FORMAT])
async def test_fast_frozen_handoff_parity_and_descriptor_checks(intake_case, monkeypatch, payload_format):
    """Fast Stage 3 checks match full proof hashes while avoiding payload-byte decompression."""
    case, policy, document_by_field, header_by_field, full_proof, stored_proof = await _prepare_validated_frozen_case(
        intake_case, monkeypatch, payload_format
    )
    dsn = case.database.engine.url.set(drivername="postgresql").render_as_string(hide_password=False)
    monkeypatch.setattr(directory, "ENDPOINT_DATASET_HASH_BATCH_SIZE", 2)
    monkeypatch.setattr(content_proof, "_PARALLEL_PROOF_RANGE_ROWS", 3)

    with stage2_parallel.frozen_reader_pool_scope(_readonly_asyncpg_factory(dsn), max_workers=4):
        async with case.connection.transaction(isolation="repeatable_read", readonly=True):
            await compact_completion.validate_frozen_output(case.connection, policy, document_by_field)
            checked = await completion._frozen_content_proof(
                case.connection, directory, policy, document_by_field, header_by_field
            )
    assert checked.dataset_hash == full_proof.dataset_hash == stored_proof.dataset_hash
    assert checked.resource_count == full_proof.resource_count
    assert checked.resource_hashes == full_proof.resource_hashes
    assert checked.resource_counts == full_proof.resource_counts
    assert checked.metadata["proof_sha256"] == stored_proof.metadata["proof_sha256"]

    tampered_header_by_field = {**header_by_field, "publication_metadata_json": "{}"}
    async with case.connection.transaction(isolation="repeatable_read", readonly=True):
        with pytest.raises(storage.GenericCandidateError, match="proof_changed"):
            await completion._frozen_content_proof(
                case.connection, directory, policy, document_by_field, tampered_header_by_field
            )

    proof_rel = storage_relation(policy.schema, PROVIDER_DIRECTORY_PROOF_SHARD_TABLE)
    async with case.connection.transaction():
        savepoint = case.connection.transaction()
        await savepoint.start()
        try:
            await case.connection.execute(f"DELETE FROM {proof_rel} WHERE dataset_id=$1", case.candidate.dataset_id)
            with pytest.raises(ProviderDirectoryProofStoreError, match="durable proof shards are missing"):
                await completion._frozen_content_proof(
                    case.connection, directory, policy, document_by_field, header_by_field
                )
        finally:
            await savepoint.rollback()


async def _assert_tamper_rejected(connection, mutate_sql: str, params: tuple, check_fn, expected_error: str):
    """Run one mutation inside a rolled-back savepoint and verify check_fn rejects it."""
    async with connection.transaction():
        savepoint = connection.transaction()
        await savepoint.start()
        try:
            await connection.execute(mutate_sql, *params)
            with pytest.raises(ValueError, match=expected_error):
                await check_fn()
        finally:
            await savepoint.rollback()


@pytest.mark.asyncio
async def test_validate_frozen_output_catches_compact_v2_dangling_pointers(intake_case, monkeypatch):
    """Verify fast Stage 3 compact-v2 output check catches broken block, set, token, and witness refs."""
    case, policy, document_by_field, header_by_field, _, _ = await _prepare_validated_frozen_case(
        intake_case, monkeypatch, compact_v2.COMPACT_V2_FORMAT
    )
    tables_by_root = document_by_field["tables"]
    oa_rel = storage_relation(policy.schema, tables_by_root["resource_output_aliases"]["name"])
    rs_rel = storage_relation(policy.schema, tables_by_root["resource_reference_sets"]["name"])
    w_rel = storage_relation(policy.schema, tables_by_root["witness_input"]["name"])

    async def check_output():
        await compact_completion.validate_frozen_output(case.connection, policy, document_by_field)

    tamper_cases = [
        (
            f"UPDATE {oa_rel} SET shared_block_ordinal=999999 WHERE ctid=(SELECT ctid FROM {oa_rel} LIMIT 1)",
            (),
            "compact_alias_changed",
        ),
        (
            f"UPDATE {oa_rel} SET shared_body_ordinal=63 WHERE ctid=(SELECT ctid FROM {oa_rel} LIMIT 1)",
            (),
            "compact_alias_changed",
        ),
        (
            f"UPDATE {oa_rel} SET service_field_state=2, service_set_id=999999 WHERE ctid=(SELECT ctid FROM {oa_rel} LIMIT 1)",
            (),
            "compact_alias_changed",
        ),
        (
            f"UPDATE {oa_rel} SET url_restore_mask=1, url_prefix_token_id=999999 WHERE ctid=(SELECT ctid FROM {oa_rel} LIMIT 1)",
            (),
            "compact_alias_changed",
        ),
        (
            f"UPDATE {rs_rel} SET token_ids=ARRAY[999999] WHERE ctid=(SELECT ctid FROM {rs_rel} LIMIT 1)",
            (),
            "compact_reference_changed",
        ),
        (
            f"INSERT INTO {w_rel}(dataset_id,batch_ordinal,row_ordinal,source_id,release_id,resource_type,"
            "resource_id,raw_payload_sha256,normalized_payload_hash,raw_payload_json) "
            "VALUES($1,1,0,'src','rel','Practitioner','p1',repeat('a',64),repeat('b',64),'{}'::jsonb)",
            (case.candidate.dataset_id,),
            "compact_witness_unsupported",
        ),
    ]
    for mutate_sql, params, expected_error in tamper_cases:
        await _assert_tamper_rejected(case.connection, mutate_sql, params, check_output, expected_error)

    async def check_proof():
        await completion._frozen_content_proof(case.connection, directory, policy, document_by_field, header_by_field)

    await _assert_tamper_rejected(
        case.connection,
        f"UPDATE {oa_rel} SET payload_hash=repeat('f',64) WHERE ctid=(SELECT ctid FROM {oa_rel} LIMIT 1)",
        (),
        check_proof,
        "content_proof_changed",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("payload_format", [compact.SHARED_BODY_FORMAT, compact_v2.COMPACT_V2_FORMAT])
async def test_validate_frozen_output_catches_body_and_token_tamper(intake_case, monkeypatch, payload_format):
    """Body-only and token-only tampering after initial validation is rejected even when alias hashes remain intact."""
    case, policy, document_by_field, _, _, _ = await _prepare_validated_frozen_case(
        intake_case, monkeypatch, payload_format
    )
    tables_by_root = document_by_field["tables"]
    sb_rel = storage_relation(policy.schema, tables_by_root["resource_shared_bodies"]["name"])
    rt_rel = storage_relation(policy.schema, tables_by_root["resource_reference_tokens"]["name"])

    async def check_output():
        await compact_completion.validate_frozen_output(case.connection, policy, document_by_field)

    if payload_format == compact_v2.COMPACT_V2_FORMAT:
        body_sql = (
            f"UPDATE {sb_rel} SET bodies=ARRAY['{{\"tampered\":true}}'] || bodies[2:] "
            f"WHERE ctid=(SELECT ctid FROM {sb_rel} LIMIT 1)"
        )
        token_sql = (
            f"UPDATE {rt_rel} SET reference_text=reference_text||'-tampered' "
            f"WHERE ctid=(SELECT ctid FROM {rt_rel} LIMIT 1)"
        )
        await _assert_tamper_rejected(case.connection, body_sql, (), check_output, "compact_shared_body_changed")
        await _assert_tamper_rejected(case.connection, token_sql, (), check_output, "compact_reference_changed")
        return

    v1_body_sql = (
        f"UPDATE {sb_rel} SET payload=jsonb_set(payload::jsonb, '{{tampered}}', 'true'::jsonb)::json "
        f"WHERE ctid=(SELECT ctid FROM {sb_rel} LIMIT 1)"
    )
    await _assert_tamper_rejected(case.connection, v1_body_sql, (), check_output, "compact_shared_body_changed")


@pytest.mark.asyncio
async def test_verify_frozen_proof_descriptors_rejects_shard_drift(intake_case, monkeypatch):
    """Descriptor check catches shard metadata drift without reading payload_bytes."""
    case, policy, document_by_field, header_by_field, _, _ = await _prepare_validated_frozen_case(
        intake_case, monkeypatch, compact_v2.COMPACT_V2_FORMAT
    )
    proof_rel = storage_relation(policy.schema, PROVIDER_DIRECTORY_PROOF_SHARD_TABLE)
    metadata_by_field = json.loads(header_by_field["publication_metadata_json"])
    expected_proof_by_field = metadata_by_field[PROVIDER_DIRECTORY_CONTENT_PROOF_METADATA_KEY]
    scope_resources = tuple(sorted(case.candidate.selected_resources))
    options = ProviderDirectoryStoredProofOptions(
        scope_resources,
        case.candidate.resource_hash_contract,
        case.candidate.semantic_projection_as_of,
        PROVIDER_DIRECTORY_PROOF_SHARD_TABLE,
    )
    lineage_by_field = {
        "dataset_id": case.candidate.dataset_id,
        "endpoint_id": case.candidate.endpoint_id,
        "acquisition_root_run_id": case.candidate.acquisition_root_run_id,
        "source_ids": document_by_field["identity"]["metadata"]["source_ids"],
        "selected_resources": scope_resources,
    }
    async with case.connection.transaction():
        savepoint = case.connection.transaction()
        await savepoint.start()
        try:
            await case.connection.execute(
                f"UPDATE {proof_rel} SET artifact_byte_count=artifact_byte_count+1 "
                f"WHERE ctid=(SELECT ctid FROM {proof_rel} LIMIT 1)"
            )
            verified = await proof_fast.verify_frozen_proof_descriptors(
                proof_store,
                completion._FrozenSourceRows(case.connection),
                policy.schema,
                lineage_by_field,
                expected_proof_by_field,
                options,
            )
            assert verified is None
        finally:
            await savepoint.rollback()


@pytest.mark.asyncio
async def test_validate_frozen_v2_aliases_materializes_block_counts(intake_case, monkeypatch):
    """Frozen v2 alias anti-join materializes sb/pb block counts so TOAST bodies are not re-evaluated per alias."""
    case, policy, document_by_field, _, _, _ = await _prepare_validated_frozen_case(
        intake_case, monkeypatch, compact_v2.COMPACT_V2_FORMAT
    )
    output_tables = compact_completion._output_tables(policy, document_by_field)
    query = compact_completion._v2_alias_check_sql(output_tables)
    async with case.connection.transaction():
        async with compact_v2._local_settings(
            case.connection,
            work_mem="256MB",
            enable_nestloop="off",
            enable_mergejoin="off",
            max_parallel_workers_per_gather="4",
        ):
            plan_rows = await case.connection.fetch("EXPLAIN " + query, case.candidate.dataset_id)
    plan_lines = [row[0] for row in plan_rows]
    plan_text = "\n".join(plan_lines)
    assert "CTE sb" in plan_text
    assert "CTE pb" in plan_text
    assert not any("Filter:" in line and "cardinality(" in line for line in plan_lines)
