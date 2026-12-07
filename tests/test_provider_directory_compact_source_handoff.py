# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compact handoffs preserve observations and ordinary semantic validation."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_compact_payload as compact
from process import provider_directory_compact_source_completion as compact_completion
from process import provider_directory_compact_source_storage as layout
from process import provider_directory_generic_source_completion as completion
from process import provider_directory_generic_source_storage as storage
from tests.test_provider_directory_generic_source_storage import harness as harness
from tests.test_provider_directory_named_source_transition import _named_prepared

pytestmark = pytest.mark.asyncio


def _compact_binding(binding):
    binding.update(contract=storage.NAMED_COMPACT_CONTRACT, payload_format=compact.FORMAT)
    prefix = binding["tables"]["resource_input"]["name"].removesuffix("_ri")
    for root, suffix in {**layout.TABLE_SUFFIXES, "resource_output_aliases": "oa"}.items():
        binding["tables"][root] = {"schema": binding["storage"]["storage_schema"], "name": prefix + "_" + suffix}
    return binding


async def test_compact_handoff_retains_inputs_and_skips_heap_operations_on_views(harness, monkeypatch):
    async with _named_prepared(harness, monkeypatch) as (publisher, binding):
        _compact_binding(binding)
        original_tables_by_root = dict(binding["tables"])
        handoff = await completion.prepare_generic_source_handoff(publisher, binding)
        document = handoff.document
        assert document["phase"] == "ready_for_freeze"
        assert document["payload_format"] == compact.FORMAT
        assert document["tables"].items() >= original_tables_by_root.items()
        assert set(document["tables"]) == set(original_tables_by_root) | set(storage.HANDOFF_CONTROL_ROOTS)
        assert all(
            set(table) == {"schema", "name"} and table["schema"] == document["storage"]["storage_schema"]
            for table in document["tables"].values()
        )
        assert not any(statement.startswith("DROP ") for statement in harness.sql)
        for root in ("resource_input", storage.RESOURCE):
            name = document["tables"][root]["name"]
            assert not any(
                statement.startswith("ALTER TABLE") and f'"{name}"' in statement for statement in harness.sql
            )
        for root in ("resource_aliases", "resource_reference_sets", "resource_body_blocks", "resource_output_aliases"):
            name = document["tables"][root]["name"]
            assert any(name in statement and "RESET (autovacuum_enabled)" in statement for statement in harness.sql)
        previous_statements = list(harness.sql)
        replay = await completion.prepare_generic_source_handoff(publisher, document)
        assert replay.document == document and replay.document_sha256 == handoff.document_sha256
        assert harness.sql[: len(previous_statements)] == previous_statements
        assert harness.sql[len(previous_statements) :] == [
            f'SELECT 1 FROM "{table["schema"]}"."{table["name"]}" LIMIT 0' for table in document["tables"].values()
        ]
        storage._capture.assert_not_awaited()


async def test_compact_frozen_handoff_checks_data_without_physical_identity(harness, monkeypatch):
    async with _named_prepared(harness, monkeypatch) as (publisher, binding):
        _compact_binding(binding)
        handoff = await completion.prepare_generic_source_handoff(publisher, binding)
    driver = SimpleNamespace(
        is_in_transaction=lambda: True, execute=AsyncMock(), fetchval=AsyncMock(return_value=False)
    )
    monkeypatch.setattr(completion, "_frozen_handoff_header", AsyncMock(return_value=harness.header))
    stored = SimpleNamespace(
        dataset_hash="a" * 64,
        resource_count=2,
        resource_hashes={"PractitionerRole": "b" * 64},
        resource_counts={"PractitionerRole": 2},
        metadata={"proof_sha256": "c" * 64},
    )
    proof = AsyncMock(return_value=stored)
    monkeypatch.setattr(completion, "_frozen_content_proof", proof)
    for name in ("_relationships", "_every_row", "_frozen_projection_exact"):
        monkeypatch.setattr(completion, name, AsyncMock())
    frozen_output = AsyncMock()
    monkeypatch.setattr(compact_completion, "validate_frozen_output", frozen_output)
    validation = await completion.validate_frozen_source_handoff(
        driver, harness.directory, handoff, protected_owner_role=None
    )
    assert validation["resource_count"] == 2
    assert frozen_output.await_args.args[2] == handoff.document
    proof.assert_awaited_once()
    assert driver.fetchval.await_count == len(handoff.document["tables"]) - 2
    queried_statements = [call.args[0] for call in driver.fetchval.await_args_list]
    for view_root in ("resource_input", storage.RESOURCE):
        view_name = handoff.document["tables"][view_root]["name"]
        assert not any(f'"{view_name}"' in sql for sql in queried_statements)
    for backing_root in ("resource_aliases", "resource_output_aliases"):
        backing_name = handoff.document["tables"][backing_root]["name"]
        assert any(f'"{backing_name}"' in sql for sql in queried_statements)
    assert all(call.args[1:] == ("dataset",) for call in driver.fetchval.await_args_list)
    driver.fetchval.return_value = True
    proof.reset_mock()
    with pytest.raises(ValueError, match="dataset_changed"):
        await completion.validate_frozen_source_handoff(driver, harness.directory, handoff, protected_owner_role=None)
    proof.assert_not_awaited()
    driver.fetchval.return_value = False
    frozen_output.side_effect = ValueError("compact_alias_changed")
    proof.reset_mock()
    with pytest.raises(ValueError, match="compact_alias_changed"):
        await completion.validate_frozen_source_handoff(driver, harness.directory, handoff, protected_owner_role=None)
    proof.assert_not_awaited()


async def test_compact_handoff_without_original_publisher_refuses_before_database():
    with pytest.raises(ValueError, match="original_storage_publisher_required"):
        await completion.prepare_generic_source_handoff(None, {"contract": storage.NAMED_COMPACT_CONTRACT})


async def test_identity_only_encoding_matches_stable_json_for_ascii_and_special_keys():
    import importlib

    from process import provider_directory_content_proof as content_proof

    directory = importlib.import_module("process.provider_directory_fhir")
    sample_entries = [
        {"resource_type": "Location", "resource_id": "loc-001.a:b/c+1", "payload_hash": "a" * 64},
        {"resource_type": "Location", "resource_id": 'loc-"quoted"\\x', "payload_hash": "b" * 64},
        SimpleNamespace(
            _mapping={"resource_type": "Location", "resource_id": "  loc-space  ", "payload_hash": "c" * 64}
        ),
        {"resource_type": "Practitioner", "resource_id": "prac-caf\u00e9", "payload_hash": "d" * 64},
        SimpleNamespace(
            _mapping={"resource_type": "Practitioner", "resource_id": "prac-002", "payload_hash": "e" * 64}
        ),
    ]
    fast_runs = content_proof._encode_identity_page_sync(directory, sample_entries)
    expected_runs = await content_proof._encode_python_page_runs(
        sample_entries,
        content_proof._ProofRunConfig(directory, "ds", 10, None, None, False, None, None),
    )
    assert fast_runs == expected_runs


async def test_run_frozen_direct_content_proof_identity_only_skips_token_load(harness, monkeypatch):
    from process import provider_directory_compact_reader as compact_reader

    async with _named_prepared(harness, monkeypatch) as (publisher, binding):
        _compact_binding(binding)
        handoff = await completion.prepare_generic_source_handoff(publisher, binding)
    load_tokens = AsyncMock(side_effect=AssertionError("should not load tokens"))
    monkeypatch.setattr(compact_reader, "load_compact_resource_reader", load_tokens)
    captured_calls = []

    async def fake_proof(reader, dataset_id, scope_resources, **kwargs):
        captured_calls.append((dataset_id, scope_resources, kwargs))
        return SimpleNamespace(dataset_hash="a" * 64, resource_count=1, resource_hashes={}, resource_counts={})

    monkeypatch.setattr(harness.directory, "_endpoint_dataset_content_proof", fake_proof, raising=False)
    policy = SimpleNamespace(schema=handoff.document["storage"]["storage_schema"])
    reader = SimpleNamespace(connection=object())
    _, coordinates = await compact_reader.run_frozen_direct_content_proof(
        reader,
        harness.directory,
        policy,
        handoff.document,
        scope_resources=("Practitioner",),
        contract="semantic_content_v4",
        verify_payload_hashes=False,
    )
    load_tokens.assert_not_awaited()
    expected_oa = (policy.schema, handoff.document["tables"]["resource_output_aliases"]["name"])
    assert coordinates == expected_oa
    assert captured_calls[0][2]["verify_payload_hashes"] is False
    assert captured_calls[0][2]["resource_relation"] == expected_oa
