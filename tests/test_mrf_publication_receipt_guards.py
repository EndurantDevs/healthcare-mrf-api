# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Publication receipts fail closed when durable identities change."""

from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest

from process import mrf_address_publication as address
from process import mrf_publication_receipt as receipt
from process import reference_family_result_generation as authority


def _result(value):
    return SimpleNamespace(
        scalar_one=lambda: value,
        scalar_one_or_none=lambda: value,
        mappings=lambda: SimpleNamespace(one_or_none=lambda: value),
    )


def _publication(monkeypatch):
    generation = authority.ReferenceFamilyResultGenerationAuthority(
        "mrf",
        str(UUID(int=1)),
        1,
        authority.ReferenceFamilyServingGeneration(str(UUID(int=2)), 3, datetime(2026, 1, 1, tzinfo=timezone.utc)),
        authority.declared_reference_family_relations("mrf", "synthetic"),
    )
    address_content_map = {
        "contract": address.ADDRESS_COVERAGE_CONTRACT,
        "archive_name": "address_archive_v2",
        "archive_oid": 12,
        "tables": {
            "mrf_address": {
                "rows": 1,
                "covered": 1,
                "unkeyable_null": 0,
                "keyable_null": 0,
                "uncovered_nonnull": 0,
            },
            "mrf_address_evidence": {
                "rows": 1,
                "covered": 1,
                "unkeyable_null": 0,
                "keyable_null": 0,
                "uncovered_nonnull": 0,
            },
        },
    }
    publication_row_map = {
        "contract_version": 1,
        "state": "complete",
        "generation": generation.as_dict(),
        "summary_inputs": {"plan": 13},
        "summary_oid": 14,
        "address_content": address_content_map,
    }
    monkeypatch.setattr(receipt, "capture_summary_inputs", AsyncMock(return_value={"plan": 13}))
    monkeypatch.setattr(
        receipt, "read_reference_family_result_generation_authority", AsyncMock(return_value=generation)
    )
    monkeypatch.setattr(receipt, "current_reference_family_relation_oids", AsyncMock(return_value=(11,)))
    monkeypatch.setattr(receipt, "capture_address_content", AsyncMock(return_value=address_content_map))
    return generation, publication_row_map


@pytest.mark.parametrize("schema,name", [("bad-name", "valid"), ("valid", "x" * 64)])
def test_receipt_qualification_rejects_untrusted_identifiers(schema, name):
    with pytest.raises(ValueError, match="invalid MRF receipt identifier"):
        receipt.qualified(schema, name)


@pytest.mark.asyncio
async def test_pending_claim_requires_its_own_durable_transaction(monkeypatch):
    monkeypatch.setattr(receipt.db, "_transaction_binding", lambda: object())
    transaction = Mock()
    monkeypatch.setattr(receipt.db, "transaction", transaction)
    with pytest.raises(RuntimeError, match="independent durable transaction"):
        await receipt.begin_publication("synthetic", "attempt")
    transaction.assert_not_called()


@pytest.mark.asyncio
async def test_pending_claim_cannot_replace_an_existing_pending_writer(monkeypatch):
    session = SimpleNamespace(execute=AsyncMock(return_value=_result(None)))

    @asynccontextmanager
    async def transaction():
        yield session

    monkeypatch.setattr(receipt.db, "_transaction_binding", lambda: None)
    monkeypatch.setattr(receipt.db, "transaction", transaction)
    with pytest.raises(RuntimeError, match="publication is pending"):
        await receipt.begin_publication("synthetic", "attempt")
    assert session.execute.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure,message",
    [
        ("execution", "explicit boolean"),
        ("inputs", "summary inputs changed"),
        ("generation", "generation changed"),
        ("relations", "generation changed"),
        ("claim", "claim changed"),
    ],
)
async def test_completion_rejects_changed_publication_authority(monkeypatch, failure, message):
    generation, _ = _publication(monkeypatch)
    session = SimpleNamespace(execute=AsyncMock(side_effect=[_result(14), _result(None)]))
    if failure == "generation":
        monkeypatch.setattr(receipt, "read_reference_family_result_generation_authority", AsyncMock(return_value=None))
    if failure == "relations":
        changed = replace(generation, relations=(("other", "plan"),))
        monkeypatch.setattr(
            receipt, "read_reference_family_result_generation_authority", AsyncMock(return_value=changed)
        )
    with pytest.raises((ValueError, RuntimeError), match=message):
        await receipt.complete_publication(
            session,
            "synthetic",
            "attempt",
            generation,
            {} if failure == "inputs" else {"plan": 13},
            None if failure == "execution" else True,
        )
    assert session.execute.await_count == (2 if failure == "claim" else 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("refresh_summary", [None, "plan_search_summary_refresh", 1])
async def test_completion_rejects_non_boolean_fixed_summary_selection(monkeypatch, refresh_summary):
    generation, _ = _publication(monkeypatch)
    session = SimpleNamespace(execute=AsyncMock())
    with pytest.raises(ValueError, match="refresh summary selection must be an explicit boolean"):
        await receipt.complete_publication(
            session,
            "synthetic",
            "attempt",
            generation,
            {"plan": 13},
            False,
            refresh_summary=refresh_summary,
        )
    receipt.capture_summary_inputs.assert_not_awaited()
    session.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure,message",
    [
        ("transaction", "capture transaction"),
        ("absent", "completion is unavailable"),
        ("version", "completion is unavailable"),
        ("pending", "completion is unavailable"),
        ("generation", "generation differs"),
        ("relations", "generation differs"),
        ("address", "address content differs"),
    ],
)
async def test_export_admission_rechecks_all_completed_identities(monkeypatch, failure, message):
    generation, row = _publication(monkeypatch)
    if failure == "version":
        row["contract_version"] = 2
    if failure == "pending":
        row["state"] = "pending"
    if failure == "generation":
        row["generation"] = {}
    if failure == "relations":
        changed = replace(generation, relations=(("other", "plan"),))
        monkeypatch.setattr(
            receipt, "read_reference_family_result_generation_authority", AsyncMock(return_value=changed)
        )
    if failure == "address":
        row["address_content"] = {}
    session = SimpleNamespace(
        in_transaction=lambda: failure != "transaction",
        execute=AsyncMock(side_effect=[_result(10), _result(None if failure == "absent" else row), None]),
    )
    with pytest.raises(RuntimeError, match=message):
        await receipt.require_completed_publication(session, "synthetic")


@pytest.mark.asyncio
async def test_missing_canonical_archive_records_uncovered_addresses(monkeypatch):
    session = SimpleNamespace(scalar=AsyncMock(side_effect=[None, 2, 3]), execute=AsyncMock())
    projected = AsyncMock(side_effect=[(2, "a" * 64), (3, "b" * 64)])
    monkeypatch.setattr(address, "_projected_row_identity", projected)
    content = await address.capture_address_content(session, "synthetic", receipt.qualified)
    assert content["archive_oid"] is None
    assert [table["uncovered"] for table in content["tables"].values()] == [2, 3]
    assert all(call.kwargs["row_json_sql"] == "to_jsonb(row_value)" for call in projected.await_args_list)
    session.execute.assert_not_awaited()
    with pytest.raises(RuntimeError, match="coverage is incomplete"):
        address.require_address_coverage(content)


@pytest.mark.parametrize("edition", ["named", "legacy"])
@pytest.mark.parametrize(
    "change", [None, "local", "origin", "lineage", "relations", "mixed", "boolean", "serving", "shape"]
)
def test_generation_documents_keep_logical_data_and_opaque_history(monkeypatch, edition, change):
    generation, _row = _publication(monkeypatch)
    expected = generation.as_dict()
    document = deepcopy(expected)
    if edition == "legacy":
        document["relation_oids"] = ["opaque prior token"] * len(document.pop("relations"))
    match change:
        case "local":
            document["local_generation"] += 1
        case "origin":
            document["serving_generation"]["origin_generation"] += 1
        case "lineage":
            document["local_lineage_id"] = str(UUID(int=3))
        case "relations":
            expected["relations"][0]["schema_name"] = "other"
        case "mixed":
            document["relations" if edition == "legacy" else "relation_oids"] = []
        case "boolean":
            document["local_generation"] = True
        case "serving":
            document["serving_generation"]["origin_generation"] = True
        case "shape":
            if edition == "legacy":
                document["relation_oids"] = {}
            else:
                document["relations"][0]["relation_name"] = "other"
    before = deepcopy(document)
    assert receipt._is_reference_generation_current(document, expected, "synthetic") is (change is None)
    assert document == before


@pytest.mark.asyncio
@pytest.mark.parametrize("edition", ["named", "legacy", "restored"])
async def test_completed_receipt_preserves_raw_generation_edition(monkeypatch, edition):
    generation, row = _publication(monkeypatch)
    if edition == "restored":
        # A restored copy keeps relation names but not the stored relation ids.
        row.update(summary_oid=99, summary_inputs={"plan": 98})
    if edition == "legacy":
        row["generation"]["relation_oids"] = ["opaque prior token"] * len(row["generation"].pop("relations"))
    before = deepcopy(row)
    session = SimpleNamespace(
        in_transaction=lambda: True, execute=AsyncMock(side_effect=[_result(10), _result(row), None])
    )
    assert (await receipt.require_completed_publication(session, "synthetic"))["generation"] == row["generation"]
    assert "plan_search_summary" in str(session.execute.await_args_list[2].args[0])
    assert row == before
    receipt.current_reference_family_relation_oids.assert_awaited_once_with(
        session, importer_id="mrf", schema_name="synthetic"
    )


@pytest.mark.asyncio
async def test_completion_and_admission_use_indexed_set_address_coverage(monkeypatch):
    generation, receipt_row_map = _publication(monkeypatch)
    complete_session = SimpleNamespace(execute=AsyncMock(side_effect=[_result(14), _result("attempt")]))
    await receipt.complete_publication(complete_session, "synthetic", "attempt", generation, {"plan": 13}, True)
    receipt.capture_address_content.assert_awaited_once_with(
        complete_session, "synthetic", receipt.qualified, native_set=True
    )

    receipt.capture_address_content.reset_mock()
    admit_session = SimpleNamespace(
        in_transaction=lambda: True, execute=AsyncMock(side_effect=[_result(10), _result(receipt_row_map), None])
    )
    await receipt.require_completed_publication(admit_session, "synthetic")
    receipt.capture_address_content.assert_awaited_once_with(
        admit_session, "synthetic", receipt.qualified, native_set=True
    )

    legacy_address_map = {"archive_oid": 12, "tables": {"mrf_address": {"uncovered": 0}}}
    legacy_receipt_map = {**receipt_row_map, "address_content": legacy_address_map}
    monkeypatch.setattr(receipt, "capture_address_content", AsyncMock(return_value=legacy_address_map))
    legacy_session = SimpleNamespace(
        in_transaction=lambda: True, execute=AsyncMock(side_effect=[_result(10), _result(legacy_receipt_map), None])
    )
    await receipt.require_completed_publication(legacy_session, "synthetic")
    receipt.capture_address_content.assert_awaited_once_with(
        legacy_session, "synthetic", receipt.qualified, native_set=False
    )
