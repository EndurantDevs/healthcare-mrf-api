# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity and query-plan tests for FHIR Stage 2 closure, proof merge, and output validation."""

from __future__ import annotations

import json
from contextlib import AsyncExitStack

import pytest

from db.connection import ConnectionProxy
from db.plan_release_storage import storage_relation
from process import provider_directory_compact_payload as compact_payload
from process import provider_directory_compact_source_completion as compact_completion
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_generic_source_policy as source_policy
from process import provider_directory_generic_source_storage as storage
from process import provider_directory_proof_store as proof_store
from process import provider_directory_reference_closure as ref_closure
from process import provider_directory_uhc_scan as uhc_scan
from process.provider_directory_organization_hash import canonical_organization_payload
from process.provider_directory_resource_hash import canonical_practitioner_payload
from process.provider_directory_source_storage_binding import CompactV2FHIRSourceStorage
from tests import test_provider_directory_proof_store_db as proof_store_db
from tests.test_provider_directory_compact_completion_postgres import _candidate, _complete, _prepare, _row
from tests.test_provider_directory_compact_intake_postgres import directory
from tests.test_provider_directory_compact_intake_postgres import intake_case as intake_case
from tests.test_provider_directory_proof_store_db import (
    DATASET_ID,
    ENDPOINT_ID,
    ROOT_RUN_ID,
    SELECTED_RESOURCES,
    SOURCE_IDS,
    _proof_database,
)


def _collect_plan_node_types(node_by_field: dict) -> set[str]:
    node_types = {str(node_by_field.get("Node Type"))}
    for child in node_by_field.get("Plans", ()):
        node_types.update(_collect_plan_node_types(child))
    return node_types


async def _append_rows(case, rows_to_write: list[dict]) -> None:
    async with source_policy.source_transaction(case.database):
        await storage.append_generic_source_batch(case.database, case.directory, case.candidate, rows_to_write)


async def _prepare_compact_v2(case, monkeypatch):
    monkeypatch.setattr(
        case.factory,
        "storage_binding",
        CompactV2FHIRSourceStorage(
            storage_schema=case.factory.storage_binding.storage_schema,
            catalog_schema=case.factory.storage_binding.catalog_schema,
        ),
    )
    return await _prepare(case, payload_format=compact_payload.COMPACT_V2_FORMAT)


def _closure_seed_rows(case) -> list[dict]:
    return [
        _row(case, "Organization", canonical_organization_payload({"resource_id": "org-ok", "name": "Ok Org"})),
        _row(case, "Organization", canonical_organization_payload({"resource_id": "org-ok-dup", "name": "Dup Ok"})),
        _row(case, "Organization", canonical_organization_payload({"resource_id": "net-ok", "name": "Net Ok"})),
        _row(case, "Location", {"resource_id": "loc ok", "active": True}),
        _row(
            case,
            "PractitionerRole",
            {
                "resource_id": "role-1",
                "active": True,
                "organization_refs": [
                    "Organization/org-ok",
                    "Organization/org-miss-rel",
                    "https://example.test/fhir/Organization/org-miss-abs",
                    "https://example.test/fhir/Organization/prefix/Organization/org-miss-dup",
                    "https://example.test/fhir/Organization/prefix/Organization/org-ok-dup",
                ],
                "location_refs": ["Location/loc%20ok", "Location/loc%20miss"],
                "network_refs": ["Organization/net-ok", "Organization/net-miss"],
                "healthcare_service_refs": ["HealthcareService/hs-miss"],
            },
        ),
        _row(
            case,
            "PractitionerRole",
            {"resource_id": "role-overwrite", "active": True, "location_refs": ["Location/loc-stale-missing"]},
        ),
    ]


async def _assert_delta_and_reset_fallback(case, fields_by_source: dict, watermark_one) -> None:
    noop_pair = await ref_closure.source_missing_reference_ids(
        case.directory, case.candidate.dataset_id, fields_by_source, watermark=watermark_one
    )
    assert noop_pair == ([], watermark_one)
    repaired_rows = [
        _row(
            case,
            "Organization",
            canonical_organization_payload(
                {"resource_id": "org-miss-rel", "name": "Repaired Child", "part_of_ref": "Organization/org-parent"}
            ),
        ),
        _row(
            case,
            "Organization",
            canonical_organization_payload(
                {"resource_id": "org-extra", "name": "Already Closed", "part_of_ref": "Organization/org-ok"}
            ),
        ),
    ]
    await _append_rows(case, repaired_rows)
    delta_pair = await ref_closure.source_missing_reference_ids(
        case.directory, case.candidate.dataset_id, fields_by_source, watermark=watermark_one
    )
    assert delta_pair is not None
    assert delta_pair[0] == [("Organization", "org-parent")]
    assert delta_pair[1].ordinal > watermark_one.ordinal

    # Adding a new field invalidates watermark even when ordinal and resets are unchanged.
    expanded_by_source = {
        **fields_by_source,
        "PractitionerRole": {**fields_by_source["PractitionerRole"], "HealthcareService": ("healthcare_service_refs",)},
    }
    expanded_pair = await ref_closure.source_missing_reference_ids(
        case.directory, case.candidate.dataset_id, expanded_by_source, watermark=delta_pair[1]
    )
    assert expanded_pair is not None and ("HealthcareService", "hs-miss") in expanded_pair[0]

    # Factory-only scope (no active publisher transaction) uses fast path through uhc_scan entrypoints.
    assert source_policy._PUBLISHER.get() is None and source_policy._FACTORY.get() is not None
    via_uhc_missing, via_uhc_wm = await uhc_scan.missing_references_since(
        case.directory, case.candidate.dataset_id, fields_by_source, watermark=delta_pair[1]
    )
    assert via_uhc_missing == [] and via_uhc_wm == delta_pair[1]

    stale_watermark = ref_closure.ReferenceClosureWatermark(
        ordinal=delta_pair[1].ordinal, resets={"Organization": 1}, fields_signature=delta_pair[1].fields_signature
    )
    full_pair = await ref_closure.source_missing_reference_ids(
        case.directory, case.candidate.dataset_id, fields_by_source, watermark=stale_watermark
    )
    expected_after = await uhc_scan._missing_references_streaming(
        case.directory, case.candidate.dataset_id, fields_by_source
    )
    assert full_pair is not None and full_pair[0] == expected_after


@pytest.mark.asyncio
async def test_compact_v2_closure_parity_and_watermark(intake_case, monkeypatch):
    """Prove exact set-based closure parity, latest-observation overwrite, and delta watermarks."""
    monkeypatch.setattr(completion, "_uses_latest_observation_merge", lambda *_args: True)
    case = await _candidate(intake_case, "ds-closure-parity")
    case.directory.db = case.database
    case.directory.LINKED_RESOURCE_TYPES = directory.LINKED_RESOURCE_TYPES
    case.directory._reference_resource_key = directory._reference_resource_key
    case.directory._row_linked_reference_candidates = directory._row_linked_reference_candidates
    await _prepare_compact_v2(case, monkeypatch)
    await _append_rows(case, _closure_seed_rows(case))
    overwrite_rows = [
        _row(
            case,
            "PractitionerRole",
            {"resource_id": "role-overwrite", "active": True, "location_refs": ["Location/loc%20ok"]},
        )
    ]
    await _append_rows(case, overwrite_rows)

    fields_by_source = {
        "PractitionerRole": {"Organization": ("organization_refs", "network_refs"), "Location": ("location_refs",)},
        "Organization": {"Organization": ("part_of_ref",)},
    }
    fields_with_hs_by_source = {
        **fields_by_source,
        "PractitionerRole": {**fields_by_source["PractitionerRole"], "HealthcareService": ("healthcare_service_refs",)},
    }
    expected_no_hs = await uhc_scan._missing_references_streaming(
        case.directory, case.candidate.dataset_id, fields_by_source
    )
    fast_no_hs = await ref_closure.source_missing_reference_ids(
        case.directory, case.candidate.dataset_id, fields_by_source
    )
    assert fast_no_hs is not None
    missing_no_hs, watermark_one = fast_no_hs
    assert missing_no_hs == expected_no_hs
    assert ("Location", "loc-stale-missing") not in missing_no_hs
    assert ("HealthcareService", "hs-miss") not in missing_no_hs
    assert ("Organization", "org-miss-rel") in missing_no_hs
    assert ("Organization", "org-miss-abs") in missing_no_hs
    assert ("Organization", "org-miss-dup") not in missing_no_hs
    assert ("Organization", "net-miss") in missing_no_hs
    assert ("Location", "loc miss") in missing_no_hs

    expected_with_hs = await uhc_scan._missing_references_streaming(
        case.directory, case.candidate.dataset_id, fields_with_hs_by_source
    )
    fast_with_hs = await ref_closure.source_missing_reference_ids(
        case.directory, case.candidate.dataset_id, fields_with_hs_by_source
    )
    assert fast_with_hs is not None and fast_with_hs[0] == expected_with_hs
    assert ("HealthcareService", "hs-miss") in fast_with_hs[0]

    counts_by_type = await ref_closure.source_family_distinct_counts(
        case.directory, case.candidate.dataset_id, ("Organization", "Location", "PractitionerRole", "Practitioner")
    )
    assert counts_by_type == {"Organization": 3, "Location": 1, "PractitionerRole": 2, "Practitioner": 0}
    await _assert_delta_and_reset_fallback(case, fields_by_source, watermark_one)


async def _copy_row_as_foreign(case, table_name: str, *, batch_override: int | None = None) -> None:
    col_rows = await case.connection.fetch(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema='source_schema' AND table_name=$1 ORDER BY ordinal_position",
        table_name,
    )
    col_names = [str(col_row["column_name"]) for col_row in col_rows]
    select_exprs = [
        "'foreign-ds'"
        if name == "dataset_id"
        else (str(batch_override) if name == "batch_ordinal" and batch_override is not None else name)
        for name in col_names
    ]
    rel = storage_relation("source_schema", table_name)
    await case.connection.execute(
        f"INSERT INTO {rel} ({','.join(col_names)}) "
        f"SELECT {','.join(select_exprs)} FROM {rel} WHERE dataset_id=$1 LIMIT 1",
        case.candidate.dataset_id,
    )


def _collect_join_specs(node_by_field: dict) -> list[tuple[str, str | None]]:
    join_specs = [(str(node_by_field.get("Node Type")), node_by_field.get("Join Type"))]
    for child in node_by_field.get("Plans", ()):
        join_specs.extend(_collect_join_specs(child))
    return join_specs


class _RecordingConnection:
    def __init__(self, inner):
        self._inner = inner
        self.captured_anti_joins: list[tuple[str, tuple]] = []

    async def fetchval(self, sql: str, *args):
        if "NOT EXISTS(" in sql:
            self.captured_anti_joins.append((sql, args))
        return await self._inner.fetchval(sql, *args)

    def __getattr__(self, name: str):
        return getattr(self._inner, name)


async def _assert_merge_anti_join_plans(case, policy, binding_by_field: dict) -> None:
    """Capture the exact SQL issued by _validate_output_keys in both modes and verify Merge Anti Join."""
    for is_selected_verified in (False, True):
        recorder = _RecordingConnection(case.connection)
        await compact_completion._validate_output_keys(
            recorder, policy, binding_by_field, selected_verified=is_selected_verified
        )
        assert len(recorder.captured_anti_joins) == 2
        async with case.connection.transaction():
            async with compact_v2._local_settings(
                case.connection, **compact_completion._INDEX_ORDERED_JOIN, enable_nestloop="off"
            ):
                for sql, args in recorder.captured_anti_joins:
                    plan_json = await case.connection.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", *args)
                    plan_root = json.loads(plan_json)[0]["Plan"]
                    node_types = _collect_plan_node_types(plan_root)
                    join_specs = _collect_join_specs(plan_root)
                    assert ("Merge Join", "Anti") in join_specs
                    assert "Nested Loop" not in node_types and "Sort" not in node_types


@pytest.mark.asyncio
async def test_validate_output_keys_merge_anti_join(intake_case, monkeypatch):
    """Ensure hoisted _validate_output_keys uses Merge Anti Join and rejects foreign datasets."""
    case = await _candidate(intake_case, "ds-output-plan")
    await _prepare_compact_v2(case, monkeypatch)
    location_rows = [_row(case, "Location", {"resource_id": f"loc-{idx:04d}", "active": True}) for idx in range(200)]
    await _append_rows(case, location_rows)
    binding_by_field = await _complete(case)
    async with source_policy.source_transaction(case.database):
        async with source_policy.source_owner_transaction(case.database) as owner_pub:
            policy = owner_pub.policy
    await _assert_merge_anti_join_plans(case, policy, binding_by_field)

    out_table = binding_by_field["tables"]["resource_output_aliases"]["name"]
    raw_table = binding_by_field["tables"]["resource_aliases"]["name"]
    out_rel = storage_relation("source_schema", out_table)
    raw_rel = storage_relation("source_schema", raw_table)
    await _copy_row_as_foreign(case, out_table)
    with pytest.raises(Exception, match="compact_resource_keys_changed"):
        await compact_completion._validate_output_keys(
            case.connection, policy, binding_by_field, selected_verified=False
        )
    await case.connection.execute(
        f"UPDATE {out_rel} SET batch_ordinal=$1 WHERE dataset_id='foreign-ds'", int(binding_by_field["ordinal"]) + 5
    )
    with pytest.raises(Exception, match="compact_resource_keys_changed"):
        await compact_completion._validate_output_keys(
            case.connection, policy, binding_by_field, selected_verified=True
        )
    await case.connection.execute(f"DELETE FROM {out_rel} WHERE dataset_id='foreign-ds'")

    await _copy_row_as_foreign(case, raw_table, batch_override=1)
    with pytest.raises(Exception, match="compact_resource_keys_changed"):
        await compact_completion._validate_output_keys(
            case.connection, policy, binding_by_field, selected_verified=False
        )
    await case.connection.execute(
        f"UPDATE {raw_rel} SET batch_ordinal=2 WHERE dataset_id=$1", case.candidate.dataset_id
    )
    reset_binding_by_field = {
        **binding_by_field,
        "ordinal": 2,
        "resets": {**binding_by_field["resets"], "Location": 1},
    }
    await compact_completion._validate_output_keys(
        case.connection, policy, reset_binding_by_field, selected_verified=False
    )


def _semantic_row(resource_type: str, resource_id: str, payload_by_field: dict) -> dict:
    return {
        "dataset_id": DATASET_ID,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "payload_hash": directory.resource_payload_sha256_for_contract(
            payload_by_field, directory.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT, resource_type=resource_type
        ),
        "payload_json": payload_by_field,
    }


async def _persist_v4_shards(database, schema: str, shard_batches: list[list[dict]]) -> None:
    async with source_policy.source_transaction(database):
        async with database.acquire() as conn:
            for batch_rows in shard_batches:
                await proof_store.persist_dataset_proof_shard(
                    conn,
                    schema,
                    batch_rows,
                    dataset_id=DATASET_ID,
                    expected_resource_hash_contract=directory.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
                )


async def _assert_fast_matches_slow_proof(
    database, schema: str, options, monkeypatch, *, is_disjoint_expected: bool = False
) -> None:
    spool_calls: list[str] = []
    orig_load = proof_store._proof_fast.load_shards_pipelined

    async def _spy_load(*args, **kwargs):
        spool_calls.append("called")
        return await orig_load(*args, **kwargs)

    monkeypatch.setattr(proof_store._proof_fast, "load_shards_pipelined", _spy_load)

    async def _compute(is_fast: bool):
        monkeypatch.setattr(proof_store, "_can_use_fast_proof_merge", lambda: is_fast)
        async with source_policy.source_transaction(database):
            async with database.acquire() as conn:
                return await proof_store.build_stored_dataset_proof(
                    conn,
                    schema,
                    dataset_id=DATASET_ID,
                    endpoint_id=ENDPOINT_ID,
                    acquisition_root_run_id=ROOT_RUN_ID,
                    source_ids=SOURCE_IDS,
                    selected_resources=SELECTED_RESOURCES,
                    options=options,
                )

    try:
        assert await _compute(True) == await _compute(False)
    finally:
        monkeypatch.setattr(proof_store._proof_fast, "load_shards_pipelined", orig_load)
    if is_disjoint_expected:
        assert spool_calls == []


async def _assert_after_load_closes_readonly_tx(database, schema: str, monkeypatch) -> None:
    recorded_tx_flags: list[bool] = []
    original_complete = proof_store._proof_fast.complete_spools_verified_sync
    lineage = proof_store._validated_proof_lineage(
        dataset_id=DATASET_ID,
        endpoint_id=ENDPOINT_ID,
        acquisition_root_run_id=ROOT_RUN_ID,
        source_ids=SOURCE_IDS,
        selected_resources=SELECTED_RESOURCES,
        proof_resource_scope=SELECTED_RESOURCES,
    )
    stack = AsyncExitStack()
    session = await stack.enter_async_context(
        source_policy.source_readonly_transaction(database, isolation="repeatable read")
    )
    driver = source_policy.bound_publisher().connection
    assert driver.is_in_transaction() is True

    def _spy_complete(*args, **kwargs):
        recorded_tx_flags.append(driver.is_in_transaction())
        return original_complete(*args, **kwargs)

    monkeypatch.setattr(proof_store, "_can_use_fast_proof_merge", lambda: True)
    monkeypatch.setattr(proof_store._proof_fast, "complete_spools_verified_sync", _spy_complete)
    try:
        await proof_store._merged_stored_dataset_proof(
            ConnectionProxy(database, session, None), schema, lineage, after_load=stack.aclose
        )
    finally:
        await stack.aclose()
    assert recorded_tx_flags == [False]


def _initial_v4_shard_batches() -> list[list[dict]]:
    return [
        [
            _semantic_row(
                "Practitioner",
                "prac-01",
                canonical_practitioner_payload(
                    {"resource_id": "prac-01", "npi": "1111111111", "names": [{"family": "Alpha", "given": ["A"]}]}
                ),
            )
        ],
        [
            _semantic_row(
                "Location",
                "loc-01",
                {"resource_id": "loc-01", "first_line": "1 Oak St", "latitude": "40.0", "longitude": "-74.0"},
            )
        ],
        [
            _semantic_row(
                "Organization",
                "org-01",
                canonical_organization_payload({"resource_id": "org-01", "name": "North Clinic", "npi": "2222222222"}),
            )
        ],
    ]


@pytest.mark.asyncio
async def test_postgres_proof_merge_parity_and_tx_release(monkeypatch):
    """Prove byte-for-byte parity for disjoint zero-spool, non-simple fallback, overlap, and tx release."""
    monkeypatch.setattr(
        proof_store_db,
        "_candidate",
        lambda: directory.EndpointDatasetCandidate(
            endpoint_id=ENDPOINT_ID,
            dataset_id=DATASET_ID,
            acquisition_root_run_id=ROOT_RUN_ID,
            source_ids=SOURCE_IDS,
            selected_resources=SELECTED_RESOURCES,
            expected_resources=SELECTED_RESOURCES,
            import_run_id=ROOT_RUN_ID,
            previous_dataset_id=None,
            resource_hash_contract=directory.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
            semantic_projection_as_of="2026-11-14",
        ),
    )
    async with _proof_database(monkeypatch) as (database, schema):
        options = proof_store.ProviderDirectoryStoredProofOptions(
            proof_resource_scope=SELECTED_RESOURCES,
            expected_resource_hash_contract=directory.SEMANTIC_CONTENT_V4_RESOURCE_HASH_CONTRACT,
            expected_semantic_projection_as_of="2026-11-14",
        )
        await _persist_v4_shards(database, schema, _initial_v4_shard_batches())
        await _assert_fast_matches_slow_proof(database, schema, options, monkeypatch, is_disjoint_expected=True)

        slash_row = _semantic_row("Location", "loc/with/slash", {"resource_id": "loc/with/slash", "active": True})
        await _persist_v4_shards(database, schema, [[slash_row]])
        await _assert_fast_matches_slow_proof(database, schema, options, monkeypatch)

        overlap_payload = canonical_practitioner_payload(
            {"resource_id": "prac-01", "npi": "1111111111", "names": [{"family": "Beta", "given": ["B"]}]}
        )
        await _persist_v4_shards(database, schema, [[_semantic_row("Practitioner", "prac-01", overlap_payload)]])
        await _assert_fast_matches_slow_proof(database, schema, options, monkeypatch)
        await _assert_after_load_closes_readonly_tx(database, schema, monkeypatch)
