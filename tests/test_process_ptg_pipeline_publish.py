# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the decomposed process.ptg_pipeline.publish package."""

from __future__ import annotations

import importlib
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from process.ptg_parts import ptg2_shared_snapshot_publish as facade
from process.ptg_parts.ptg2_v4_snapshot_maps import (
    PTG2_V4_GRAPH_DIAGNOSTIC_FIELDS,
    PTG2_V4_GRAPH_RESOURCE_FIELDS,
)
from process.ptg_pipeline import publish as publish_pkg
from process.ptg_pipeline.publish import (
    compat,
    early_finalizer,
    finalizer_blocks,
    models,
    serving_index,
    source_sets,
    v4_compiler_io,
    v4_dictionaries,
    v4_graph_publish,
    v4_graph_stages,
    v4_references,
    v4_tax_identity,
)

_EXPECTED_MODULES = (
    "process.ptg_pipeline.publish",
    "process.ptg_pipeline.publish.compat",
    "process.ptg_pipeline.publish.early_finalizer",
    "process.ptg_pipeline.publish.finalizer_blocks",
    "process.ptg_pipeline.publish.models",
    "process.ptg_pipeline.publish.serving_index",
    "process.ptg_pipeline.publish.source_sets",
    "process.ptg_pipeline.publish.v4_compiler_io",
    "process.ptg_pipeline.publish.v4_dictionaries",
    "process.ptg_pipeline.publish.v4_graph_publish",
    "process.ptg_pipeline.publish.v4_graph_stages",
    "process.ptg_pipeline.publish.v4_references",
    "process.ptg_pipeline.publish.v4_tax_identity",
)


def test_publish_subpackage_modules_import_standalone() -> None:
    """Every extracted publish module must import cleanly in a fresh interpreter."""
    repo_root = Path(__file__).resolve().parents[1]
    script = (
        "import importlib; "
        f"mods = {_EXPECTED_MODULES!r}; "
        "assert all(importlib.import_module(m).__name__ == m for m in mods)"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr


def test_facade_reexports_match_extracted_symbol_identity() -> None:
    """Compatibility facade must re-export exact symbol identities."""
    assert facade.SharedSnapshotPublication is models.SharedSnapshotPublication
    assert facade.publish_shared_v3_snapshot_sources is source_sets.publish_shared_v3_snapshot_sources
    assert facade.delete_unpublished_snapshot_sources is source_sets.delete_unpublished_snapshot_sources
    assert facade.delete_unpublished_shared_v3_snapshot_sources is source_sets.delete_unpublished_snapshot_sources
    assert facade.validate_reused_snapshot_sources is source_sets.validate_reused_snapshot_sources
    assert facade.validate_reused_shared_v3_snapshot_sources is source_sets.validate_reused_snapshot_sources
    assert facade._prepare_price_with_early_finalizer is early_finalizer._prepare_price_with_early_finalizer
    assert facade._publish_finalizer_block_stage is finalizer_blocks._publish_finalizer_block_stage
    assert facade._iter_v4_block_references is v4_references._iter_v4_block_references
    assert facade._validate_v4_dictionary_stage is v4_dictionaries._validate_v4_dictionary_stage
    assert facade._validated_v4_tax_identity_contract is v4_tax_identity._validated_v4_tax_identity_contract
    assert facade._compile_v4_provider_graph is v4_compiler_io._compile_v4_provider_graph
    assert facade._publish_v4_dictionaries_and_maps is v4_graph_publish._publish_v4_dictionaries_and_maps
    assert facade._publish_v4_graph is v4_graph_publish._publish_v4_graph
    assert facade._physical_serving_index is serving_index._physical_serving_index
    assert set(publish_pkg.__all__) <= set(dir(facade)) | {"publish_override", "shared_v3_publisher_sources"}


def test_publish_override_forwards_facade_constants_and_helpers(monkeypatch) -> None:
    """Monkeypatching constants and internal helpers on the facade propagates into extracted modules."""
    sentinel_marker = object()
    monkeypatch.setattr(facade, "_V4_DICTIONARY_MAX_ESTIMATED_ROW_WORK_BYTES", 64 * 1024)
    with pytest.raises(RuntimeError, match="row-work budget is invalid"):
        models._V4DictionaryBatchSizer(estimated_row_bytes=1)
    assert compat.publish_override("nonexistent_override_probe", sentinel_marker) is sentinel_marker

    header_calls: list[dict[str, Any]] = []

    def spy_header(tax_summary: Any) -> tuple[str, tuple[dict[str, Any], ...], bytes, bytes]:
        header_calls.append(dict(tax_summary))
        return "ptg-tin-hmac-sha256-v1:test", ({"shard_id": "s0", "ordinal": 0},), b"\x01" * 32, b"\x02" * 32

    monkeypatch.setattr(facade, "_v4_tax_contract_header", spy_header)
    monkeypatch.setattr(
        facade,
        "_v4_tax_contract_counts",
        lambda _summary, **_kwargs: {
            "source_shard_count": 1,
            "source_bitmap_bytes": 1,
            "provider_group_count": 1,
            "tax_identity_count": 1,
            "matched_ein_count": 1,
            "missing_count": 0,
            "malformed_count": 0,
            "unsupported_type_count": 0,
        },
    )
    compilation: Any = SimpleNamespace(
        summary={"tax_identity": {"content_digest": "ab" * 32}},
        observe={"group_count": 1},
    )
    contract = v4_tax_identity._validated_v4_tax_identity_contract(compilation)
    assert len(header_calls) == 1
    assert contract.token_policy_id == "ptg-tin-hmac-sha256-v1:test"


@pytest.mark.asyncio
async def test_count_v4_target_keys_forwards_normalizer_override_for_bytes(monkeypatch) -> None:
    """_count_v4_target_keys routes key normalization through facade override for both int and bytes."""
    normalized_calls: list[tuple[Any, Any]] = []
    real_normalizer = v4_dictionaries._normalized_v4_target_key

    def spy_normalizer(raw_key: Any, previous_key: int | bytes) -> int | bytes:
        normalized_calls.append((raw_key, previous_key))
        return real_normalizer(raw_key, previous_key)

    monkeypatch.setattr(facade, "_normalized_v4_target_key", spy_normalizer)
    pages = iter((((b"\x01",), (b"\x02",)), ()))
    session = SimpleNamespace(execute=AsyncMock(side_effect=lambda *_a, **_k: SimpleNamespace(all=lambda: next(pages))))

    count = await v4_dictionaries._count_v4_target_keys(
        session,
        schema='"mrf"',
        target_table='"target"',
        key_name='"key_bytes"',
        snapshot_key=7,
        initial_key=b"\x00",
        estimated_row_bytes=160,
        heartbeat_callback=None,
    )
    assert count == 2
    assert normalized_calls == [(b"\x01", b"\x00"), (b"\x02", b"\x01")]


def test_publisher_source_fingerprint_binds_all_publish_modules() -> None:
    """All extracted publish modules must be bound into _shared_v3_publisher_sources."""
    ptg_module = importlib.import_module("process.ptg")
    process_root = Path(ptg_module.__file__).resolve().parent
    publish_dir = process_root / "ptg_pipeline" / "publish"
    disk_files = {path.resolve() for path in publish_dir.glob("*.py")}

    v3_sources = {
        path.resolve()
        for path in ptg_module._shared_v3_publisher_sources(process_root, include_provider_graph_v4=False)
    }
    v4_sources = {
        path.resolve() for path in ptg_module._shared_v3_publisher_sources(process_root, include_provider_graph_v4=True)
    }

    expected_v3_files = {path for path in disk_files if not path.name.startswith("v4_")}
    expected_v4_only_files = {path for path in disk_files if path.name.startswith("v4_")}

    assert expected_v3_files <= v3_sources
    assert expected_v4_only_files.isdisjoint(v3_sources)
    assert disk_files <= v4_sources


@pytest.mark.asyncio
async def test_publish_v4_graph_rejects_missing_blocks_before_stage_or_gc(monkeypatch, tmp_path) -> None:
    """Missing graph_blocks artifact must fail before creating stages or queueing GC."""
    create_stage = AsyncMock()
    queue_gc = AsyncMock()
    drop_status = AsyncMock()
    monkeypatch.setattr(facade, "_require_v4_compilation_layout_selection", lambda _comp: {})
    monkeypatch.setattr(facade, "create_shared_block_stage", create_stage)
    monkeypatch.setattr(facade, "_queue_failed_v4_graph_blocks", queue_gc)
    monkeypatch.setattr(facade.db, "status", drop_status)

    compilation: Any = SimpleNamespace(
        output_artifacts=(),
        reference_manifest_path=tmp_path / "does-not-exist.jsonl",
    )
    coords = models._V4GraphCoordinates(
        schema_name="mrf",
        logical_snapshot_id="snap-1",
        snapshot_key=5,
        build_token="tok-1",
    )
    with pytest.raises(RuntimeError, match="graph_blocks"):
        await v4_graph_publish._publish_v4_graph(
            compilation,
            publication_context=coords,
            compressed_acquisition_bytes=128,
            empty_npi_tin_only_normalization_count=0,
        )

    assert create_stage.await_count == 0
    assert queue_gc.await_count == 0
    assert drop_status.await_count == 0


def test_build_v4_stage_plan_validates_tax_artifacts_before_prefix_target(monkeypatch) -> None:
    """Stage planning must check tax artifacts before indexing summary['npi_prefix_target']."""
    monkeypatch.setattr(facade, "_validated_v4_tax_identity_contract", lambda _comp: object())
    compilation: Any = SimpleNamespace(
        selected_layout="direct",
        observe={},
        summary={},
        output_artifacts=(),
        pattern_copy_path=None,
    )
    with pytest.raises(RuntimeError, match="tax identity artifacts are missing"):
        v4_graph_stages._build_v4_stage_plan(compilation, "mrf")


def test_v4_graph_diagnostic_params_cover_all_declared_columns() -> None:
    """Diagnostic parameter assembly must exactly cover all resource and diagnostic columns."""
    summary = {key: idx + 1 for idx, key in enumerate(v4_graph_stages._V4_SUMMARY_INT_DIAGNOSTICS)}
    observe: dict[str, object] = {}
    for idx, (_col, obs_key) in enumerate(v4_graph_stages._V4_OBSERVE_INT_DIAGNOSTICS):
        observe[obs_key] = idx + 10
    for _col, obs_key in v4_graph_stages._V4_OBSERVE_BOOL_DIAGNOSTICS:
        observe[obs_key] = True
    for _col, obs_key in v4_graph_stages._V4_OBSERVE_RAW_DIAGNOSTICS:
        observe[obs_key] = 7
    for _col, obs_key in v4_graph_stages._V4_OBSERVE_HEX_DIAGNOSTICS:
        observe[obs_key] = "ab" * 32

    compilation: Any = SimpleNamespace(
        resource_admission={"input_factor_bytes": 100, "factor_edge_count": 200},
        summary=summary,
        observe=observe,
    )
    stage_plan: Any = SimpleNamespace(
        prefix_target=32,
        expected_prefix_owner_count=5,
        expected_prefix_member_count=12,
    )
    params = v4_graph_stages._v4_graph_diagnostic_params(
        snapshot_key=9,
        compilation=compilation,
        stage_plan=stage_plan,
        resource_evidence=v4_graph_stages._V4ResourceEvidence(
            compressed_acquisition_bytes=4096,
            empty_npi_tin_only_normalization_count=3,
        ),
    )

    expected_keys = {"snapshot_key", *PTG2_V4_GRAPH_RESOURCE_FIELDS, *PTG2_V4_GRAPH_DIAGNOSTIC_FIELDS}
    assert set(params) == expected_keys
    assert params["worst_member_digest"] == bytes.fromhex("ab" * 32)
    assert params["worst_online_member_digest"] == bytes.fromhex("ab" * 32)


@pytest.mark.asyncio
async def test_finalize_v4_dictionary_attempt_closes_lease_once_and_preserves_error(monkeypatch) -> None:
    """Cleanup closes an unclosed pin lease once and preserves primary errors."""
    close_mock = AsyncMock(side_effect=RuntimeError("lease close failed"))
    drop_mock = AsyncMock(side_effect=RuntimeError("drop failed"))
    cleanup_events: list[bool] = []
    monkeypatch.setattr(facade, "_drop_v4_dictionary_stages", drop_mock)

    plan: Any = SimpleNamespace(schema='"mrf"', stages=("stage_a",))
    fake_lease: Any = SimpleNamespace(close=close_mock)
    holder = v4_graph_stages._V4PinLeaseHolder(lease=fake_lease)
    prepared_source = SimpleNamespace(cleanup=lambda: cleanup_events.append(True))

    await v4_graph_publish._finalize_v4_dictionary_attempt(
        stage_plan=plan,
        pin_holder=holder,
        prepared_tax_source=prepared_source,
        has_primary_error=True,
    )

    assert close_mock.await_count == 1
    assert drop_mock.await_count == 1
    assert cleanup_events == [True]
