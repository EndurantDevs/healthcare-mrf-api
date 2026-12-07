# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""PostgreSQL parity, query-plan, and corruption checks for Rust CompactContentVerifier."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from db.plan_release_storage import storage_relation
from process import provider_directory_compact_payload as compact
from process import provider_directory_compact_reader as compact_reader
from process import provider_directory_compact_v2 as compact_v2
from process import provider_directory_content_proof as content_proof
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_stage2_parallel as stage2_parallel
from tests.test_provider_directory_compact_intake_postgres import directory
from tests.test_provider_directory_compact_intake_postgres import intake_case as intake_case
from tests.test_provider_directory_stage2_scaling_postgres import (
    _readonly_asyncpg_factory,
    _setup_compact_reader_case,
    _spy_parallel_drivers,
)


def _spy_native_verify(monkeypatch):
    calls: list[int] = []
    original = compact_reader.CompactResourceReader.verify_raw_page_native

    def wrapped(self, raw_entries, contract):
        calls.append(len(raw_entries))
        return original(self, raw_entries, contract)

    monkeypatch.setattr(compact_reader.CompactResourceReader, "verify_raw_page_native", wrapped)
    return calls


def _require_native_verifier_class():
    verifier_cls = compact_reader._native_compact_verifier_class()
    if verifier_cls is None:
        pytest.skip("ptg2_address_canon.CompactContentVerifier not built in active extension")
    return verifier_cls


async def _assert_no_ref_joins(connection, dataset_id, prepared_by_field, native_reader):
    assert native_reader.has_native_v2_sets()
    rt_name = prepared_by_field["tables"]["resource_reference_tokens"]["name"]
    rs_name = prepared_by_field["tables"]["resource_reference_sets"]["name"]
    explain_rows = await connection.fetch(
        "EXPLAIN " + native_reader.range_page_sql(has_lower=False, has_upper=False),
        dataset_id,
        "PractitionerRole",
        10,
    )
    explain_text = "\n".join(plan_row[0] for plan_row in explain_rows)
    assert rt_name not in explain_text and rs_name not in explain_text


def _assert_proof_matches(proof_out, expected) -> None:
    assert proof_out.dataset_hash == expected.dataset_hash
    assert proof_out.resource_count == expected.resource_count
    assert proof_out.resource_hashes == expected.resource_hashes
    assert proof_out.resource_counts == expected.resource_counts


@pytest.mark.asyncio
@pytest.mark.parametrize("payload_format", [compact.SHARED_BODY_FORMAT, compact_v2.COMPACT_V2_FORMAT])
async def test_native_compact_verifier_matches_view_in_pipelined_and_parallel_modes(
    intake_case, monkeypatch, payload_format
):
    """Rust CompactContentVerifier matches full view verification identically across v1 and v2."""
    _require_native_verifier_class()
    case, prepared_by_field = await _setup_compact_reader_case(intake_case, monkeypatch, payload_format)
    policy = SimpleNamespace(schema="source_schema")
    scope_resources = tuple(sorted(case.candidate.selected_resources))
    contract = case.candidate.resource_hash_contract
    dsn = case.database.engine.url.set(drivername="postgresql").render_as_string(hide_password=False)
    monkeypatch.setattr(directory, "ENDPOINT_DATASET_HASH_BATCH_SIZE", 2)
    monkeypatch.setattr(content_proof, "_PARALLEL_PROOF_RANGE_ROWS", 3)

    native_reader = await compact_reader.load_compact_resource_reader(
        case.connection, policy.schema, prepared_by_field, case.candidate.dataset_id, include_native_verifier=True
    )
    assert native_reader is not None and native_reader.has_native_verifier()
    if payload_format == compact_v2.COMPACT_V2_FORMAT:
        await _assert_no_ref_joins(case.connection, case.candidate.dataset_id, prepared_by_field, native_reader)

    native_calls = _spy_native_verify(monkeypatch)
    rel = (policy.schema, prepared_by_field["tables"]["provider_directory_dataset_resource"]["name"])
    rows_proxy = completion._FrozenSourceRows(case.connection)
    async with case.connection.transaction(isolation="repeatable_read", readonly=True):
        view_proof = await directory._endpoint_dataset_content_proof(
            rows_proxy,
            case.candidate.dataset_id,
            scope_resources,
            verify_payload_hashes=True,
            resource_hash_contract=contract,
            resource_relation=rel,
        )
        pipelined_proof, _ = await compact_reader.run_frozen_direct_content_proof(
            rows_proxy, directory, policy, prepared_by_field, scope_resources=scope_resources, contract=contract
        )
    pipelined_call_count = len(native_calls)
    assert pipelined_call_count >= 1

    seen_drivers = _spy_parallel_drivers(monkeypatch)
    with stage2_parallel.frozen_reader_pool_scope(_readonly_asyncpg_factory(dsn), max_workers=4):
        async with case.connection.transaction(isolation="repeatable_read", readonly=True):
            parallel_proof, _ = await compact_reader.run_frozen_direct_content_proof(
                rows_proxy, directory, policy, prepared_by_field, scope_resources=scope_resources, contract=contract
            )
    assert len(native_calls) > pipelined_call_count and len(seen_drivers) >= 2
    _assert_proof_matches(pipelined_proof, view_proof)
    _assert_proof_matches(parallel_proof, view_proof)


@pytest.mark.asyncio
async def test_native_compact_verifier_falls_back_and_rejects_tampered_v2_body(intake_case, monkeypatch):
    """Tampering a compact-v2 payload hash triggers Rust fallback and raises the Python mismatch error."""
    _require_native_verifier_class()
    case, prepared_by_field = await _setup_compact_reader_case(intake_case, monkeypatch, compact_v2.COMPACT_V2_FORMAT)
    policy = SimpleNamespace(schema="source_schema")
    scope_resources = tuple(sorted(case.candidate.selected_resources))
    native_calls = _spy_native_verify(monkeypatch)
    oa_rel = storage_relation(policy.schema, prepared_by_field["tables"]["resource_output_aliases"]["name"])
    async with case.connection.transaction():
        savepoint = case.connection.transaction()
        await savepoint.start()
        try:
            await case.connection.execute(
                f"UPDATE {oa_rel} SET payload_hash=repeat('0',64) WHERE ctid=(SELECT ctid FROM {oa_rel} LIMIT 1)"
            )
            with pytest.raises(RuntimeError, match="payload_hash_mismatch"):
                await compact_reader.run_frozen_direct_content_proof(
                    completion._FrozenSourceRows(case.connection),
                    directory,
                    policy,
                    prepared_by_field,
                    scope_resources=scope_resources,
                    contract=case.candidate.resource_hash_contract,
                )
            assert len(native_calls) >= 1
        finally:
            await savepoint.rollback()


@pytest.mark.asyncio
async def test_native_reference_set_loader_respects_set_and_entry_caps(intake_case, monkeypatch):
    """Exceeding max_sets or max_entries disables the native v2 set map cleanly."""
    verifier_cls = _require_native_verifier_class()
    case, prepared_by_field = await _setup_compact_reader_case(intake_case, monkeypatch, compact_v2.COMPACT_V2_FORMAT)
    sets_rel = storage_relation("source_schema", prepared_by_field["tables"]["resource_reference_sets"]["name"])
    tokens_rel = storage_relation("source_schema", prepared_by_field["tables"]["resource_reference_tokens"]["name"])

    verifier_sets_cap = verifier_cls()
    await compact_reader._fetch_token_json_by_id(
        case.connection, tokens_rel, case.candidate.dataset_id, 1000, 100, native_verifier=verifier_sets_cap
    )
    assert (
        await compact_reader._has_loaded_native_reference_sets(
            case.connection, sets_rel, case.candidate.dataset_id, verifier_sets_cap, max_sets=1
        )
        is False
    )

    verifier_entries_cap = verifier_cls()
    await compact_reader._fetch_token_json_by_id(
        case.connection, tokens_rel, case.candidate.dataset_id, 1000, 100, native_verifier=verifier_entries_cap
    )
    assert (
        await compact_reader._has_loaded_native_reference_sets(
            case.connection, sets_rel, case.candidate.dataset_id, verifier_entries_cap, max_entries=1
        )
        is False
    )

    totals = await case.connection.fetchrow(
        f"SELECT count(*) AS set_count, COALESCE(sum(cardinality(token_ids)), 0) AS entry_count "
        f"FROM {sets_rel} WHERE dataset_id=$1",
        case.candidate.dataset_id,
    )
    verifier_exact = verifier_cls()
    await compact_reader._fetch_token_json_by_id(
        case.connection, tokens_rel, case.candidate.dataset_id, 1000, 100, native_verifier=verifier_exact
    )
    assert (
        await compact_reader._has_loaded_native_reference_sets(
            case.connection,
            sets_rel,
            case.candidate.dataset_id,
            verifier_exact,
            max_sets=int(totals["set_count"]),
            max_entries=int(totals["entry_count"]),
        )
        is True
    )
    assert (
        await compact_reader._has_loaded_native_reference_sets(
            case.connection, sets_rel, case.candidate.dataset_id, verifier_cls()
        )
        is False
    )
