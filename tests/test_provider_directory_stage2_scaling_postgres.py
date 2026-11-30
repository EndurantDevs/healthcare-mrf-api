# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL parity and query-plan proofs for Stage 2 scaling optimizations."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import asdict
from types import SimpleNamespace

import pytest

from db.plan_release_storage import storage_relation
from process import provider_directory_compact_payload as compact
from process import provider_directory_compact_source_completion as compact_completion
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_content_proof as content_proof
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_generic_source_policy as source
from process import provider_directory_generic_source_storage as storage
from process import provider_directory_stage2_parallel as stage2_parallel
from process.provider_directory_organization_hash import canonical_organization_payload
from process.provider_directory_proof_store import PROVIDER_DIRECTORY_PROOF_SHARD_TABLE
from process.provider_directory_resource_hash import canonical_practitioner_payload
from process.provider_directory_source_storage_binding import (
    CompactV2FHIRSourceStorage,
    SharedBodyFHIRSourceStorage,
)
from tests.test_provider_directory_compact_completion_postgres import (
    _append,
    _candidate,
    _complete,
    _payloads,
)
from tests.test_provider_directory_compact_intake_postgres import (
    _prepare,
    directory,
)
from tests.test_provider_directory_compact_intake_postgres import (
    intake_case as intake_case,
)
from tests.test_provider_directory_compact_source_migration_postgres import _migrate


def _customize_family_payload(family: str, payload: dict, batch_index: int) -> dict:
    copied = deepcopy(payload)
    copied["resource_id"] = f"{family.lower()}-{batch_index:03d}"
    if family == "Organization":
        return canonical_organization_payload({**copied, "name": f"Clinic {batch_index:03d}"})
    if family == "Practitioner":
        return canonical_practitioner_payload(
            {**copied, "names": [{"family": f"Doctor{batch_index:03d}", "given": ["Sam"]}]}
        )
    if family == "PractitionerRole":
        copied["network_refs"] = [f"Organization/net-{batch_index % 3}", f"Organization/net-{batch_index}"]
        copied["healthcare_service_refs"] = [f"HealthcareService/{batch_index:032x}"]
        copied["npi"] = f"1000000{batch_index:03d}"
    elif family == "Location":
        copied["address"] = {"line": [f"{100 + batch_index} Main St"], "city": "Austin", "state": "TX"}
    return copied


def _multi_family_batch(batch_index: int) -> dict[str, dict]:
    return {family: _customize_family_payload(family, payload, batch_index) for family, payload in _payloads().items()}


async def _ensure_proof_shard_table(connection):
    await connection.execute(
        f"""
        CREATE TABLE IF NOT EXISTS source_schema.{PROVIDER_DIRECTORY_PROOF_SHARD_TABLE} (
            dataset_id varchar(96) NOT NULL,
            shard_id varchar(64) NOT NULL,
            endpoint_id varchar(128) NOT NULL,
            acquisition_root_run_id varchar(96) NOT NULL,
            source_ids_json jsonb NOT NULL,
            resource_count integer NOT NULL,
            resource_counts_json jsonb NOT NULL,
            first_identity_json jsonb NOT NULL,
            last_identity_json jsonb NOT NULL,
            input_sha256 varchar(64) NOT NULL,
            artifact_sha256 varchar(64) NOT NULL,
            artifact_byte_count integer NOT NULL,
            payload_bytes bytea NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (dataset_id, shard_id)
        )
        """
    )


async def _setup_shared_body_candidate(intake_case, monkeypatch, dataset_id: str, *, batches: int = 8):
    case = await _candidate(intake_case, dataset_id)
    case.directory.anthem = directory.anthem
    case.directory._stable_source_id = directory._stable_source_id
    case.directory._last_updated_partition_fingerprint_resource_type = (
        directory._last_updated_partition_fingerprint_resource_type
    )
    monkeypatch.setattr(
        case.factory,
        "storage_binding",
        SharedBodyFHIRSourceStorage(**asdict(case.factory.storage_binding)),
    )
    await _prepare(case)
    for batch_num in range(batches):
        await _append(case, _multi_family_batch(batch_num))
    converted = await _migrate(case, payload_format=compact.SHARED_BODY_FORMAT)
    assert converted["payload_format"] == compact.SHARED_BODY_FORMAT
    return case, converted


async def _rebuild_and_read_shards(case, output_relation, alias_relation, candidate, *, allow_parallel: bool):
    async with source.source_transaction(case.database, isolation="repeatable read"):
        publisher = source.bound_publisher()
        await completion._rebuild_latest_proof_shards(
            publisher.connection,
            publisher.policy,
            output_relation,
            candidate,
            case.directory,
            database=case.database if allow_parallel else None,
            index_relation=alias_relation,
            allow_parallel=allow_parallel,
        )
        shard_rows = await publisher.connection.fetch(
            f"SELECT shard_id,resource_count,first_identity_json::text,last_identity_json::text,"
            f"input_sha256,artifact_sha256,artifact_byte_count,resource_counts_json::text,payload_bytes "
            f"FROM source_schema.{PROVIDER_DIRECTORY_PROOF_SHARD_TABLE} "
            'WHERE dataset_id=$1 ORDER BY first_identity_json::text COLLATE "C",shard_id',
            candidate.dataset_id,
        )
        return [tuple(shard_row) for shard_row in shard_rows]


async def _run_direct_content_proof(case, candidate, resource_coords, alias_coords, *, is_parallel: bool):
    parallel_options = (
        content_proof.ParallelContentProofOptions(case.database, alias_coords, range_rows=3) if is_parallel else None
    )
    async with source.source_transaction(case.database, isolation="repeatable read"):
        async with case.database.acquire() as proxy:
            return await content_proof.endpoint_dataset_content_proof(
                directory,
                proxy,
                candidate.dataset_id,
                candidate.selected_resources,
                verify_payload_hashes=True,
                resource_hash_contract=candidate.resource_hash_contract,
                resource_relation=resource_coords,
                parallel_options=parallel_options,
            )


@pytest.mark.asyncio
async def test_shared_body_tid_range_scan_and_parallel_validation_parity(intake_case, monkeypatch):
    """Sequential Tid Range Scan + parallel workers match serial validation and reject tampers."""
    case, converted = await _setup_shared_body_candidate(intake_case, monkeypatch, "stage2_shared_tid", batches=6)
    monkeypatch.setattr(compact_completion, "_SHARED_BODY_VALIDATION_CHUNK_ROWS", 10)
    monkeypatch.setenv("HLTHPRT_STAGE2_PARALLEL_WORKERS", "4")
    tables = compact_completion.layout.payload_tables(case.factory.policy, converted["tables"])
    shared = tables.relation("shared_bodies")
    tokens = tables.relation("reference_tokens")

    tid_predicate, tid_args = compact_completion._tid_range_predicate(0, 1, 2)
    explain_rows = await case.connection.fetch(
        "EXPLAIN " + compact_completion._shared_body_tid_chunk_sql(tokens, shared, tid_predicate),
        case.candidate.dataset_id,
        *tid_args,
    )
    assert "Tid Range Scan" in "\n".join(explain_row[0] for explain_row in explain_rows)

    async with source.source_transaction(case.database, isolation="repeatable read"):
        publisher = source.bound_publisher()
        await compact_completion._validate_shared_bodies(
            publisher.connection, tables, case.candidate.dataset_id, database=case.database, allow_parallel=False
        )
        await compact_completion._validate_shared_bodies(
            publisher.connection, tables, case.candidate.dataset_id, database=case.database, allow_parallel=True
        )
    assert case.database.engine.pool.checkedout() == 0

    last_hash = await case.connection.fetchval(f"SELECT max(body_hash) FROM {shared}")
    await case.connection.execute(f"UPDATE {shared} SET payload='{{}}'::json WHERE body_hash=$1", last_hash)
    async with source.source_transaction(case.database, isolation="repeatable read"):
        publisher = source.bound_publisher()
        with pytest.raises(ValueError, match="compact_shared_body_changed"):
            await compact_completion._validate_shared_bodies(
                publisher.connection, tables, case.candidate.dataset_id, database=case.database, allow_parallel=True
            )
    assert case.database.engine.pool.checkedout() == 0


@pytest.mark.asyncio
async def test_compact_v2_single_unnest_validation_and_tamper(intake_case, monkeypatch):
    """Compact-v2 single-unnest validation checks sparse ordinals and catches tampers."""
    case = await _candidate(intake_case, "stage2_v2_single_unnest")
    case.directory.anthem = directory.anthem
    case.directory._stable_source_id = directory._stable_source_id
    case.directory._last_updated_partition_fingerprint_resource_type = (
        directory._last_updated_partition_fingerprint_resource_type
    )
    await _prepare(case)
    for batch_num in range(5):
        await _append(case, _multi_family_batch(batch_num))
    monkeypatch.setattr(
        case.factory,
        "storage_binding",
        CompactV2FHIRSourceStorage(**asdict(case.factory.storage_binding)),
    )
    converted = await _migrate(case, payload_format=compact_v2.COMPACT_V2_FORMAT)
    assert converted["payload_format"] == compact_v2.COMPACT_V2_FORMAT

    prepared = await _complete(case)
    assert prepared["phase"] == "prepared"
    assert case.database.engine.pool.checkedout() == 0

    si_table = storage_relation("source_schema", prepared["tables"]["resource_shared_body_index"]["name"])
    await case.connection.execute(
        f"INSERT INTO {si_table}(dataset_id,body_hash,shared_block_ordinal,shared_body_ordinal) "
        "VALUES($1,decode(repeat('ab',32),'hex'),$2,0)",
        case.candidate.dataset_id,
        1 << 50,
    )
    with pytest.raises(ValueError, match="compact_shared_body_changed"):
        await _complete(case)
    await case.connection.execute(f"DELETE FROM {si_table} WHERE shared_block_ordinal=$1", 1 << 50)

    sb_table = storage_relation("source_schema", prepared["tables"]["resource_shared_bodies"]["name"])
    await case.connection.execute(
        f"UPDATE {sb_table} SET bodies = array_replace(bodies, bodies[1], ' ' || bodies[1]) "
        "WHERE shared_block_ordinal = (SELECT max(shared_block_ordinal) FROM " + sb_table + ")"
    )
    with pytest.raises(ValueError, match="compact_shared_body_changed"):
        await _complete(case)
    assert case.database.engine.pool.checkedout() == 0


def _spy_parallel_drivers(monkeypatch):
    seen_drivers: set[int] = set()
    original_init = stage2_parallel._OrderedMapRunner.__init__

    def tracked_init(self, database, work_slices, worker_fn, window):
        async def tracked_worker(driver, proxy, work_slice):
            seen_drivers.add(id(driver))
            return await worker_fn(driver, proxy, work_slice)

        original_init(self, database, work_slices, tracked_worker, window)

    monkeypatch.setattr(stage2_parallel._OrderedMapRunner, "__init__", tracked_init)
    return seen_drivers


@pytest.mark.asyncio
async def test_parallel_proof_rebuild_and_content_proof_match_sequential_byte_for_byte(intake_case, monkeypatch):
    """Parallel proof-shard rebuild and parallel Rust content proof match sequential outputs identically."""
    await _ensure_proof_shard_table(intake_case.connection)
    case, _converted = await _setup_shared_body_candidate(intake_case, monkeypatch, "stage2_proof_parity", batches=8)
    case.directory._validated_semantic_projection_as_of = directory._validated_semantic_projection_as_of
    prepared = await _complete(case)
    output_relation = storage_relation("source_schema", prepared["tables"][storage.RESOURCE]["name"])
    alias_relation = storage_relation("source_schema", prepared["tables"]["resource_output_aliases"]["name"])
    candidate = SimpleNamespace(
        **vars(case.candidate),
        source_ids=list(case.metadata["source_ids"]),
        proof_resource_scope=tuple(sorted(case.candidate.selected_resources)),
    )
    monkeypatch.setattr(completion, "_PROOF_SHARD_REBUILD_ROWS", 3)
    monkeypatch.setattr(completion, "_PROOF_SHARD_FETCH_ROWS", 2)
    monkeypatch.setenv("HLTHPRT_STAGE2_PARALLEL_WORKERS", "4")

    seq_shards = await _rebuild_and_read_shards(case, output_relation, alias_relation, candidate, allow_parallel=False)
    shard_drivers = _spy_parallel_drivers(monkeypatch)
    par_shards = await _rebuild_and_read_shards(case, output_relation, alias_relation, candidate, allow_parallel=True)
    assert len(seq_shards) > len(candidate.selected_resources)
    assert len(shard_drivers) >= 2
    assert par_shards == seq_shards and case.database.engine.pool.checkedout() == 0

    resource_coords = ("source_schema", prepared["tables"][storage.RESOURCE]["name"])
    alias_coords = ("source_schema", prepared["tables"]["resource_output_aliases"]["name"])
    monkeypatch.setattr(directory, "ENDPOINT_DATASET_HASH_BATCH_SIZE", 2)
    seq_proof = await _run_direct_content_proof(case, candidate, resource_coords, alias_coords, is_parallel=False)
    proof_drivers = _spy_parallel_drivers(monkeypatch)
    par_proof = await _run_direct_content_proof(case, candidate, resource_coords, alias_coords, is_parallel=True)
    assert len(proof_drivers) >= 2
    assert par_proof.dataset_hash == seq_proof.dataset_hash
    assert par_proof.resource_count == seq_proof.resource_count == 8 * len(candidate.selected_resources)
    assert par_proof.resource_hashes == seq_proof.resource_hashes
    assert par_proof.resource_counts == seq_proof.resource_counts and case.database.engine.pool.checkedout() == 0

    oa_table = storage_relation(*alias_coords)
    await case.connection.execute(
        f"UPDATE {oa_table} SET payload_hash=$1 WHERE resource_type='Organization' AND resource_id='organization-007'",
        "0" * 64,
    )
    with pytest.raises(RuntimeError, match="payload_hash"):
        await _run_direct_content_proof(case, candidate, resource_coords, alias_coords, is_parallel=True)
    assert case.database.engine.pool.checkedout() == 0


@pytest.mark.asyncio
async def test_lineage_tamper_preserves_selected_observation_error(intake_case, monkeypatch):
    """Preserve compact_selected_observation_changed when a tampered output alias still points to a valid slot."""
    case, _converted = await _setup_shared_body_candidate(intake_case, monkeypatch, "stage2_lineage_err", batches=2)
    prepared = await _complete(case)
    oa_table = storage_relation("source_schema", prepared["tables"]["resource_output_aliases"]["name"])
    slot_rows = await case.connection.fetch(
        f"SELECT batch_ordinal,row_ordinal,resource_type,block_ordinal,body_ordinal FROM {oa_table} "
        "WHERE batch_ordinal=1 AND resource_type IN('Organization','Location') ORDER BY resource_type"
    )
    assert len(slot_rows) == 2
    assert (slot_rows[0]["block_ordinal"], slot_rows[0]["body_ordinal"]) != (
        slot_rows[1]["block_ordinal"],
        slot_rows[1]["body_ordinal"],
    )
    await case.connection.execute(
        f"UPDATE {oa_table} SET block_ordinal=$1,body_ordinal=$2 WHERE batch_ordinal=$3 AND row_ordinal=$4",
        slot_rows[1]["block_ordinal"],
        slot_rows[1]["body_ordinal"],
        slot_rows[0]["batch_ordinal"],
        slot_rows[0]["row_ordinal"],
    )
    with pytest.raises(ValueError, match="compact_selected_observation_changed"):
        await _complete(case)


async def _setup_compact_reader_case(intake_case, monkeypatch, payload_format: str):
    """Prepare a multi-family compact candidate with URL provenance for reader parity proofs."""
    suffix = "v2" if payload_format == compact_v2.COMPACT_V2_FORMAT else "v1"
    case = await _candidate(intake_case, f"stage2_compact_reader_{suffix}")
    case.directory.anthem = directory.anthem
    case.directory._stable_source_id = directory._stable_source_id
    case.directory._last_updated_partition_fingerprint_resource_type = (
        directory._last_updated_partition_fingerprint_resource_type
    )
    case.directory._validated_semantic_projection_as_of = directory._validated_semantic_projection_as_of
    storage_cls = (
        CompactV2FHIRSourceStorage if payload_format == compact_v2.COMPACT_V2_FORMAT else SharedBodyFHIRSourceStorage
    )
    monkeypatch.setattr(case.factory, "storage_binding", storage_cls(**asdict(case.factory.storage_binding)))
    await _prepare(case)
    for batch_num in range(6):
        batch_by_family = _multi_family_batch(batch_num)
        role_url = f"https://example.test/fhir/PractitionerRole/{batch_by_family['PractitionerRole']['resource_id']}"
        batch_by_family["PractitionerRole"]["resource_url"] = role_url
        batch_by_family["PractitionerRole"]["fhir_self_url"] = role_url
        await _append(case, batch_by_family)
    await _migrate(case, payload_format=payload_format)
    return case, await _complete(case)


async def _assert_compact_reader_plans_skip_rt(connection, dataset_id: str, rt_name: str, reader):
    range_plan = "\n".join(
        plan_row[0]
        for plan_row in await connection.fetch(
            "EXPLAIN " + reader.range_page_sql(has_lower=False, has_upper=False),
            dataset_id,
            "PractitionerRole",
            10,
        )
    )
    dataset_plan = "\n".join(
        plan_row[0]
        for plan_row in await connection.fetch("EXPLAIN " + reader.dataset_page_sql(has_cursor=False), dataset_id, 10)
    )
    assert rt_name not in range_plan and rt_name not in dataset_plan


async def _assert_compact_reader_content_proof_parity(case, prepared, candidate, reader):
    resource_coords = ("source_schema", prepared["tables"][storage.RESOURCE]["name"])
    alias_coords = ("source_schema", prepared["tables"]["resource_output_aliases"]["name"])
    view_proof = await _run_direct_content_proof(case, candidate, resource_coords, alias_coords, is_parallel=False)
    async with source.source_transaction(case.database, isolation="repeatable read"):
        with content_proof.parallel_content_proof_scope(
            case.database, alias_coords, resource_coords, compact_reader=reader
        ):
            async with case.database.acquire() as proxy:
                par_compact_proof = await content_proof.endpoint_dataset_content_proof(
                    directory,
                    proxy,
                    candidate.dataset_id,
                    candidate.selected_resources,
                    verify_payload_hashes=True,
                    resource_hash_contract=candidate.resource_hash_contract,
                    resource_relation=resource_coords,
                )
        with content_proof.compact_content_proof_scope(reader):
            frozen_reader = completion._FrozenSourceRows(source.bound_publisher().connection)
            pipelined_compact_proof = await content_proof.endpoint_dataset_content_proof(
                directory,
                frozen_reader,
                candidate.dataset_id,
                candidate.selected_resources,
                verify_payload_hashes=True,
                resource_hash_contract=candidate.resource_hash_contract,
                resource_relation=resource_coords,
            )
    for checked_proof in (par_compact_proof, pipelined_compact_proof):
        assert checked_proof.dataset_hash == view_proof.dataset_hash
        assert checked_proof.resource_count == view_proof.resource_count
        assert checked_proof.resource_hashes == view_proof.resource_hashes
        assert checked_proof.resource_counts == view_proof.resource_counts


async def _assert_compact_reader_shard_parity(case, prepared, candidate, monkeypatch):
    from process import provider_directory_compact_reader as compact_reader

    view_shards = await _rebuild_and_read_shards(
        case,
        storage_relation("source_schema", prepared["tables"][storage.RESOURCE]["name"]),
        storage_relation("source_schema", prepared["tables"]["resource_output_aliases"]["name"]),
        candidate,
        allow_parallel=False,
    )
    compact_range_calls: list[int] = []
    original_fetch_range = compact_reader.CompactResourceReader.fetch_range_page

    async def tracked_fetch_range(self, *args, **kwargs):
        compact_range_calls.append(1)
        return await original_fetch_range(self, *args, **kwargs)

    monkeypatch.setattr(completion, "_uses_latest_observation_merge", lambda *_args: True)
    monkeypatch.setattr(compact_reader.CompactResourceReader, "fetch_range_page", tracked_fetch_range)
    async with source.source_transaction(case.database, isolation="repeatable read"):
        publisher = source.bound_publisher()
        await publisher.connection.execute(
            f"DELETE FROM source_schema.{PROVIDER_DIRECTORY_PROOF_SHARD_TABLE} WHERE dataset_id=$1",
            candidate.dataset_id,
        )
        await completion.rebuild_latest_proof_shards_for_binding(
            publisher, prepared, candidate, case.directory, database=case.database, allow_parallel=True
        )
        compact_shards = [
            tuple(shard_row)
            for shard_row in await publisher.connection.fetch(
                f"SELECT shard_id,resource_count,first_identity_json::text,last_identity_json::text,"
                f"input_sha256,artifact_sha256,artifact_byte_count,resource_counts_json::text,payload_bytes "
                f"FROM source_schema.{PROVIDER_DIRECTORY_PROOF_SHARD_TABLE} "
                'WHERE dataset_id=$1 ORDER BY first_identity_json::text COLLATE "C",shard_id',
                candidate.dataset_id,
            )
        ]
    assert len(compact_range_calls) > 0
    assert compact_shards == view_shards


@pytest.mark.asyncio
@pytest.mark.parametrize("payload_format", [compact.SHARED_BODY_FORMAT, compact_v2.COMPACT_V2_FORMAT])
async def test_compact_reader_matches_view_and_avoids_rt_joins(intake_case, monkeypatch, payload_format):
    """Compact in-memory token reader matches view outputs identically for v1 and v2 without _rt SQL joins."""
    from process import provider_directory_compact_reader as compact_reader

    await _ensure_proof_shard_table(intake_case.connection)
    case, prepared = await _setup_compact_reader_case(intake_case, monkeypatch, payload_format)
    reader = await compact_reader.load_compact_resource_reader(
        case.connection, "source_schema", prepared, case.candidate.dataset_id
    )
    assert reader is not None
    await _assert_compact_reader_plans_skip_rt(
        case.connection, case.candidate.dataset_id, prepared["tables"]["resource_reference_tokens"]["name"], reader
    )
    candidate = SimpleNamespace(
        **vars(case.candidate),
        source_ids=list(case.metadata["source_ids"]),
        proof_resource_scope=tuple(sorted(case.candidate.selected_resources)),
    )
    monkeypatch.setattr(completion, "_PROOF_SHARD_REBUILD_ROWS", 3)
    monkeypatch.setattr(completion, "_PROOF_SHARD_FETCH_ROWS", 2)
    monkeypatch.setenv("HLTHPRT_STAGE2_PARALLEL_WORKERS", "4")
    monkeypatch.setattr(directory, "ENDPOINT_DATASET_HASH_BATCH_SIZE", 2)

    await _assert_compact_reader_shard_parity(case, prepared, candidate, monkeypatch)
    await _assert_compact_reader_content_proof_parity(case, prepared, candidate, reader)
    assert case.database.engine.pool.checkedout() == 0
