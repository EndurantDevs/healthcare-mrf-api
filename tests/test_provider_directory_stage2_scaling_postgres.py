# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Real PostgreSQL parity and query-plan proofs for Stage 2 scaling optimizations."""

from __future__ import annotations

import json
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
from process import provider_directory_proof_store as proof_store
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
    monkeypatch.setattr(stage2_parallel, "_DEFAULT_STAGE2_WORKERS", 4)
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
    monkeypatch.setattr(stage2_parallel, "_DEFAULT_STAGE2_WORKERS", 4)
    payload_types: set[type] = set()
    build_from_texts = proof_store.build_dataset_proof_shard_from_texts

    def tracked_build_from_texts(dataset_rows, **options):
        payload_types.update(type(dataset_row["payload_json"]) for dataset_row in dataset_rows)
        return build_from_texts(dataset_rows, **options)

    monkeypatch.setattr(proof_store, "build_dataset_proof_shard_from_texts", tracked_build_from_texts)

    seq_shards = await _rebuild_and_read_shards(case, output_relation, alias_relation, candidate, allow_parallel=False)
    shard_drivers = _spy_parallel_drivers(monkeypatch)
    par_shards = await _rebuild_and_read_shards(case, output_relation, alias_relation, candidate, allow_parallel=True)
    assert len(seq_shards) > len(candidate.selected_resources)
    assert len(shard_drivers) >= 2
    assert par_shards == seq_shards and case.database.engine.pool.checkedout() == 0
    # Pooled connections decode json columns; the native text builder needs the stored text.
    assert payload_types == {str}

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
    monkeypatch.setattr(stage2_parallel, "_DEFAULT_STAGE2_WORKERS", 4)
    monkeypatch.setattr(directory, "ENDPOINT_DATASET_HASH_BATCH_SIZE", 2)

    await _assert_compact_reader_shard_parity(case, prepared, candidate, monkeypatch)
    await _assert_compact_reader_content_proof_parity(case, prepared, candidate, reader)
    assert case.database.engine.pool.checkedout() == 0


async def _append_affiliation_parity_rows(case):
    """Append Organization, InsurancePlan, and edge-case OrganizationAffiliation rows."""
    org_payloads = [
        canonical_organization_payload({"resource_id": "org-alpha", "active": True, "name": "Alpha Org"}),
        canonical_organization_payload({"resource_id": "org-beta", "active": True, "name": "Beta Org"}),
    ]
    aff_payloads = [
        {
            "resource_id": "aff-valid-ref",
            "active": True,
            "participating_organization_ref": "Organization/org-alpha",
            "network_refs": ["Organization/net-1", "Organization/net-2"],
        },
        {
            "resource_id": "aff-bare-id",
            "active": True,
            "participating_organization_ref": "  org-beta  ",
            "network_refs": ["Organization/net-1"],
        },
        {
            "resource_id": "aff-unresolved",
            "active": True,
            "participating_organization_ref": "Organization/org-missing",
        },
        {"resource_id": "aff-null", "active": True, "participating_organization_ref": None},
        {"resource_id": "aff-empty", "active": True, "participating_organization_ref": "   "},
        {"resource_id": "aff-absent", "active": True},
        {"resource_id": "aff-malformed", "active": True, "participating_organization_ref": 42},
    ]
    shared_refs = ["Organization/org-alpha", "Organization/org-missing", "Organization/org-alpha"]
    plan_fields = [
        {"network_refs": shared_refs},
        {"network_refs": shared_refs},
        {"network_refs": []},
        {"network_refs": True},
        {"network_refs": None},
        {},
        {"network_refs": ["Organization/org-alpha", 42]},
    ]
    from tests.test_provider_directory_compact_completion_postgres import _row

    batch_rows = (
        [_row(case, "Organization", org_payload) for org_payload in org_payloads]
        + [_row(case, "OrganizationAffiliation", aff_payload) for aff_payload in aff_payloads]
        + [_row(case, "InsurancePlan", {"resource_id": f"plan-{i}", **fields}) for i, fields in enumerate(plan_fields)]
    )
    async with source.source_transaction(case.database):
        await storage.append_generic_source_batch(case.database, case.directory, case.candidate, batch_rows)


async def _setup_serving_parity_case(intake_case, monkeypatch, payload_format: str):
    suffix = "v2" if payload_format == compact_v2.COMPACT_V2_FORMAT else "v1"
    case = await _candidate(intake_case, f"stage2_compact_serving_{suffix}")
    await case.connection.execute(
        "ALTER TABLE source_schema.provider_directory_endpoint_dataset "
        "ADD COLUMN IF NOT EXISTS import_run_id text, "
        "ADD COLUMN IF NOT EXISTS completion_proof_required_version integer"
    )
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
    await _append_affiliation_parity_rows(case)
    await _migrate(case, payload_format=payload_format)
    return case, await _complete(case)


async def _run_serving_proof_pair(frozen, dataset_ref: str, resource_ref: str, dataset_id: str, pattern: str):
    aff_sql = (
        directory._affiliation_org_source_ctes(dataset_ref, resource_ref, "")
        + directory._affiliation_org_edge_ctes(pattern)
        + directory._affiliation_org_proof_select()
    )
    net_sql = (
        directory._network_plan_source_ctes(dataset_ref, resource_ref, "")
        + directory._network_plan_edge_ctes(pattern)
        + directory._network_plan_proof_select()
    )
    aff_by_field = dict(await frozen.first(aff_sql, dataset_id=dataset_id))
    net_by_field = dict(await frozen.first(net_sql, dataset_id=dataset_id))
    return aff_sql, net_sql, aff_by_field, net_by_field


async def _assert_serving_query_plans(case, prepared, aff_sql, net_sql):
    dataset_id = case.candidate.dataset_id
    tokens = prepared["tables"]["resource_reference_tokens"]["name"]
    sets = prepared["tables"]["resource_reference_sets"]["name"]
    explain_rows = await case.connection.fetch(
        "EXPLAIN " + aff_sql.replace(":dataset_id", "$1"),
        dataset_id,
    )
    aff_explain = "\n".join(explain_row[0] for explain_row in explain_rows)
    assert tokens not in aff_explain and sets not in aff_explain

    net_plan = await case.connection.fetch(
        "EXPLAIN (ANALYZE, FORMAT JSON) " + net_sql.replace(":dataset_id", "$1"),
        dataset_id,
    )
    plan_nodes = [json.loads(net_plan[0][0])[0]["Plan"]]
    for node in plan_nodes:
        plan_nodes.extend(node.get("Plans", []))
    assert [node["Actual Rows"] for node in plan_nodes if node.get("Subplan Name") == "CTE decoded_lists"] == [1]
    assert [node["Alias"] for node in plan_nodes if node.get("Relation Name") == tokens] == ["token"]
    expected_sets = ["ns"] if prepared["payload_format"] == compact_v2.COMPACT_V2_FORMAT else []
    assert [node["Alias"] for node in plan_nodes if node.get("Relation Name") == sets] == expected_sets


@pytest.mark.asyncio
@pytest.mark.parametrize("payload_format", [compact.SHARED_BODY_FORMAT, compact_v2.COMPACT_V2_FORMAT])
async def test_compact_serving_proofs_match_view_with_set_based_network_decoding(
    intake_case, monkeypatch, payload_format
):
    """Match compact view proofs while decoding each distinct network list once."""
    from process import provider_directory_compact_reader as compact_reader

    case, prepared = await _setup_serving_parity_case(intake_case, monkeypatch, payload_format)
    dataset_ref = storage_relation("source_schema", storage.HEADER)
    resource_ref = storage_relation("source_schema", prepared["tables"][storage.RESOURCE]["name"])
    pattern = r"(?i)(?:^|/)Organization/([A-Za-z0-9.-]{1,64})(?:/_history/[A-Za-z0-9.-]{1,64})?/?(?:[?#].*)?$"

    async with case.connection.transaction():
        frozen = completion._FrozenSourceRows(case.connection)
        _, _, view_aff_by_field, view_net_by_field = await _run_serving_proof_pair(
            frozen, dataset_ref, resource_ref, case.candidate.dataset_id, pattern
        )
        with compact_reader.compact_serving_scope("source_schema", prepared):
            (
                compact_aff_sql,
                compact_net_sql,
                compact_aff_by_field,
                compact_net_by_field,
            ) = await _run_serving_proof_pair(frozen, dataset_ref, resource_ref, case.candidate.dataset_id, pattern)

        assert compact_aff_by_field == view_aff_by_field
        assert compact_aff_by_field["affiliation_resource_count"] == 7
        assert compact_aff_by_field["expected_edge_count"] == 3
        assert compact_aff_by_field["unresolved_reference_count"] == 1
        assert compact_aff_by_field["empty_participating_organization_reference_count"] == 3
        assert compact_aff_by_field["malformed_reference_payload_count"] == 1
        assert compact_net_by_field == view_net_by_field
        assert compact_net_by_field["expected_edge_count"] == 5
        assert compact_net_by_field["unresolved_reference_count"] == 2
        assert compact_net_by_field["valid_network_reference_count"] == 7
        assert compact_net_by_field["invalid_network_reference_count"] == 1
        assert compact_net_by_field["malformed_network_refs_payload_count"] == 1
        assert compact_net_by_field["zero_network_reference_plan_count"] == 4

        await _assert_serving_query_plans(case, prepared, compact_aff_sql, compact_net_sql)
        policy = SimpleNamespace(schema="source_schema")
        await completion._relationships(case.connection, policy, prepared)
        await completion._frozen_source_inventory(case.connection, policy, prepared)


def _readonly_asyncpg_factory(dsn: str):
    from contextlib import asynccontextmanager

    import asyncpg

    @asynccontextmanager
    async def connect_readonly():
        conn = await asyncpg.connect(dsn)
        try:
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                yield conn
        finally:
            await conn.close()

    return connect_readonly


@pytest.mark.asyncio
async def test_frozen_reader_pool_parallelizes_stage3_validate_storage_and_content_proof(intake_case, monkeypatch):
    """Run Stage 3 compact validate_storage and direct content proof across 4 read-only connections."""
    import asyncio

    from process import provider_directory_compact_reader as compact_reader

    case, prepared = await _setup_compact_reader_case(intake_case, monkeypatch, compact.SHARED_BODY_FORMAT)
    dsn = case.database.engine.url.set(drivername="postgresql").render_as_string(hide_password=False)
    policy = SimpleNamespace(schema="source_schema")
    scope_resources = tuple(sorted(case.candidate.selected_resources))
    monkeypatch.setattr(directory, "ENDPOINT_DATASET_HASH_BATCH_SIZE", 2)
    monkeypatch.setattr(content_proof, "_PARALLEL_PROOF_RANGE_ROWS", 3)
    monkeypatch.setattr(compact_completion, "_SHARED_BODY_VALIDATION_CHUNK_ROWS", 10)
    monkeypatch.setattr(compact_completion, "_SHARED_BODY_VALIDATION_MAX_PAGES", 1)

    async with case.connection.transaction(isolation="repeatable_read", readonly=True):
        seq_proof, _ = await compact_reader.run_frozen_direct_content_proof(
            completion._FrozenSourceRows(case.connection),
            directory,
            policy,
            prepared,
            scope_resources=scope_resources,
            contract=case.candidate.resource_hash_contract,
        )

    proof_drivers = _spy_parallel_drivers(monkeypatch)
    seen_storage_conns: set[int] = set()
    original_run_tasks = compact_completion.run_source_reader_tasks

    async def tracked_run_tasks(database, primary_connection, work_slices, worker_fn, **kwargs):
        async def wrapped(conn, page_slice):
            seen_storage_conns.add(id(conn))
            await asyncio.sleep(0.05)
            return await worker_fn(conn, page_slice)

        return await original_run_tasks(database, primary_connection, work_slices, wrapped, **kwargs)

    monkeypatch.setattr(compact_completion, "run_source_reader_tasks", tracked_run_tasks)
    monkeypatch.setattr(compact_completion, "_tid_page_ranges", lambda _t, _p: [(0, 1), (1, 2), (2, 3), (3, None)])

    with stage2_parallel.frozen_reader_pool_scope(_readonly_asyncpg_factory(dsn), max_workers=4):
        async with case.connection.transaction(isolation="repeatable_read", readonly=True):
            await compact_completion.validate_storage(case.connection, policy, prepared)
            par_proof, _ = await compact_reader.run_frozen_direct_content_proof(
                completion._FrozenSourceRows(case.connection),
                directory,
                policy,
                prepared,
                scope_resources=scope_resources,
                contract=case.candidate.resource_hash_contract,
            )

    assert len(seen_storage_conns) >= 2 and len(proof_drivers) >= 2
    assert (par_proof.dataset_hash, par_proof.resource_count) == (seq_proof.dataset_hash, seq_proof.resource_count)
    assert (par_proof.resource_hashes, par_proof.resource_counts) == (
        seq_proof.resource_hashes,
        seq_proof.resource_counts,
    )
    assert case.database.engine.pool.checkedout() == 0


@pytest.mark.asyncio
async def test_idle_timeout_guard_survives_limit(intake_case):
    """Verify SET LOCAL idle_in_transaction_session_timeout = '0' keeps long CPU-bound tx alive."""
    import asyncio

    import asyncpg

    dsn = intake_case.database.engine.url.set(drivername="postgresql").render_as_string(hide_password=False)
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute("SET idle_in_transaction_session_timeout = '100ms'")
        async with conn.transaction(isolation="repeatable_read"):
            await stage2_parallel.disable_idle_in_transaction_timeout(conn)
            await asyncio.sleep(0.25)
            assert await conn.fetchval("SELECT 1") == 1
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_newest_first_reduction_keeps_the_version_updated_last(intake_case):
    """A re-listed older version loses to the server's newest one; unparseable times keep listing order."""
    connection = intake_case.connection
    await connection.execute(
        "CREATE TEMP TABLE observed_input "
        "(resource_type text,resource_id text,payload_json json,batch_ordinal bigint,row_ordinal int)"
    )
    await connection.execute("CREATE TEMP TABLE reduced_output (resource_type text,resource_id text,payload_json json)")
    observation_rows = [
        ("plan-1", {"fhir_meta": {"lastUpdated": "2024-04-01T05:52:36.1366276+00:00"}}, 5),
        ("plan-1", {"fhir_meta": {"lastUpdated": "2022-09-20T01:15:28.1218522+00:00"}}, 78),
        ("plan-2", {"fhir_meta": {"lastUpdated": "not-a-time"}}, 1),
        ("plan-2", {"fhir_meta": {}}, 2),
    ]
    await connection.executemany(
        "INSERT INTO observed_input VALUES ('InsurancePlan',$1,$2::json,$3,1)",
        [
            (resource_id, json.dumps(payload_by_field), ordinal)
            for resource_id, payload_by_field, ordinal in observation_rows
        ],
    )
    binding_by_field = {"tables": {"resource_input": {"name": "observed_input"}}, "resets": {}}

    async def reduced_by_id(is_newest_first):
        await connection.execute("TRUNCATE reduced_output")
        await completion._reduce_input_sql(
            connection,
            SimpleNamespace(schema="pg_temp"),
            binding_by_field,
            "resource_input",
            "reduced_output",
            ("resource_type", "resource_id", "payload_json"),
            is_newest_first=is_newest_first,
        )
        reduced_rows = await connection.fetch("SELECT resource_id,payload_json FROM reduced_output")
        return {reduced_row["resource_id"]: json.loads(reduced_row["payload_json"]) for reduced_row in reduced_rows}

    newest_by_id = await reduced_by_id(True)
    assert newest_by_id["plan-1"]["fhir_meta"]["lastUpdated"].startswith("2024")
    assert newest_by_id["plan-2"] == {"fhir_meta": {}}
    assert (await reduced_by_id(False))["plan-1"]["fhir_meta"]["lastUpdated"].startswith("2022")
