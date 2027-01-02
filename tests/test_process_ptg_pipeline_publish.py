# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the decomposed process.ptg_pipeline.publish package."""

from __future__ import annotations

import asyncio
import hashlib
import importlib
import io
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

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
        "import importlib, sys\n"
        f"for m in {_EXPECTED_MODULES!r}:\n"
        "    if importlib.import_module(m).__name__ != m:\n"
        "        sys.exit(1)\n"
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


def test_publisher_source_fingerprint_binds_all_graph_v4_modules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every ``graph_v4`` module is V4-only and mutating it changes only the V4 digest."""
    ptg_module = importlib.import_module("process.ptg")
    process_root = Path(ptg_module.__file__).resolve().parent
    repo_root = process_root.parent
    graph_v4_dir = process_root / "ptg_pipeline" / "graph_v4"

    v3_sources = ptg_module._shared_v3_publisher_sources(process_root, include_provider_graph_v4=False)
    v4_sources = ptg_module._shared_v3_publisher_sources(process_root, include_provider_graph_v4=True)
    v3_rel_paths = {path.resolve().relative_to(repo_root).as_posix() for path in v3_sources}
    v4_rel_paths = {path.resolve().relative_to(repo_root).as_posix() for path in v4_sources}

    graph_v4_files = sorted(graph_v4_dir.glob("*.py"))
    graph_v4_rel_paths = {path.resolve().relative_to(repo_root).as_posix() for path in graph_v4_files}
    assert graph_v4_rel_paths
    assert graph_v4_rel_paths.isdisjoint(v3_rel_paths)
    assert graph_v4_rel_paths <= v4_rel_paths
    assert "process/ptg_parts/ptg2_v4_graph_compiler.py" in v4_rel_paths
    assert "process/ptg_parts/ptg2_v4_graph_compiler.py" not in v3_rel_paths

    baseline_v3_digest, baseline_v3_bytes = ptg_module._shared_v3_publisher_digest(process_root, v3_sources)
    baseline_v4_digest, baseline_v4_bytes = ptg_module._shared_v3_publisher_digest(process_root, v4_sources)
    original_read_bytes = Path.read_bytes

    for module_path in graph_v4_files:
        module_rel = module_path.resolve().relative_to(repo_root).as_posix()

        def mutate_v4(path: Path, *, mutated_rel: str = module_rel) -> bytes:
            file_bytes = original_read_bytes(path)
            if path.resolve().relative_to(repo_root).as_posix() == mutated_rel:
                return file_bytes + b"\n# mutated-v4-module\n"
            return file_bytes

        monkeypatch.setattr(Path, "read_bytes", mutate_v4)
        unchanged_v3_digest, unchanged_v3_bytes = ptg_module._shared_v3_publisher_digest(process_root, v3_sources)
        changed_v4_digest, changed_v4_bytes = ptg_module._shared_v3_publisher_digest(process_root, v4_sources)
        assert unchanged_v3_digest == baseline_v3_digest
        assert unchanged_v3_bytes == baseline_v3_bytes
        assert changed_v4_digest != baseline_v4_digest
        assert changed_v4_bytes > baseline_v4_bytes


def test_publisher_source_fingerprint_binds_extracted_ptg_pipeline_modules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mutating any newly extracted ``ptg_pipeline`` module changes both V3 and V4 digests."""
    ptg_module = importlib.import_module("process.ptg")
    process_root = Path(ptg_module.__file__).resolve().parent
    repo_root = process_root.parent
    pipeline_dir = process_root / "ptg_pipeline"

    v3_sources = ptg_module._shared_v3_publisher_sources(process_root, include_provider_graph_v4=False)
    v4_sources = ptg_module._shared_v3_publisher_sources(process_root, include_provider_graph_v4=True)
    baseline_v3_digest, baseline_v3_bytes = ptg_module._shared_v3_publisher_digest(process_root, v3_sources)
    baseline_v4_digest, baseline_v4_bytes = ptg_module._shared_v3_publisher_digest(process_root, v4_sources)
    original_read_bytes = Path.read_bytes

    extracted_names = (
        "candidate_reuse.py",
        "cli_entrypoint.py",
        "fenced_persistence.py",
        "job_identity.py",
        "pointer_reconciliation.py",
        "shared_v3_metadata.py",
        "terminal_lifecycle.py",
    )
    for module_name in extracted_names:
        module_rel = (pipeline_dir / module_name).resolve().relative_to(repo_root).as_posix()

        def mutate_v3(path: Path, *, mutated_rel: str = module_rel) -> bytes:
            file_bytes = original_read_bytes(path)
            if path.resolve().relative_to(repo_root).as_posix() == mutated_rel:
                return file_bytes + b"\n# mutated-v3-module\n"
            return file_bytes

        monkeypatch.setattr(Path, "read_bytes", mutate_v3)
        changed_v3_digest, changed_v3_bytes = ptg_module._shared_v3_publisher_digest(process_root, v3_sources)
        changed_v4_digest, changed_v4_bytes = ptg_module._shared_v3_publisher_digest(process_root, v4_sources)
        assert changed_v3_digest != baseline_v3_digest
        assert changed_v3_bytes > baseline_v3_bytes
        assert changed_v4_digest != baseline_v4_digest
        assert changed_v4_bytes > baseline_v4_bytes


def test_graph_v4_subpackage_modules_import_standalone_and_match_facade() -> None:
    """Every extracted graph_v4 module imports standalone and preserves compiler facade identity."""
    repo_root = Path(__file__).resolve().parents[1]
    graph_v4_modules = (
        "process.ptg_pipeline.graph_v4",
        "process.ptg_pipeline.graph_v4.compat",
        "process.ptg_pipeline.graph_v4.models",
        "process.ptg_pipeline.graph_v4.adaptive_layout",
        "process.ptg_pipeline.graph_v4.prefix_diagnostics",
        "process.ptg_pipeline.graph_v4.manifest_builder",
        "process.ptg_pipeline.graph_v4.progress_and_copy",
        "process.ptg_pipeline.graph_v4.summary_validation",
        "process.ptg_pipeline.graph_v4.npi_scope",
        "process.ptg_pipeline.graph_v4.runner",
    )
    script = (
        "import importlib, sys\n"
        f"for m in {graph_v4_modules!r}:\n"
        "    if importlib.import_module(m).__name__ != m:\n"
        "        sys.exit(1)\n"
    )
    completed = subprocess.run(
        [sys.executable, "-O", "-c", script],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr

    compiler_facade = importlib.import_module("process.ptg_parts.ptg2_v4_graph_compiler")
    graph_v4_pkg = importlib.import_module("process.ptg_pipeline.graph_v4")
    graph_v4_progress = importlib.import_module("process.ptg_pipeline.graph_v4.progress_and_copy")
    assert compiler_facade.compile_provider_graph_v4_rust is graph_v4_pkg.compile_provider_graph_v4_rust
    assert (
        compiler_facade.prepare_provider_graph_v4_npi_scope_rust
        is graph_v4_pkg.prepare_provider_graph_v4_npi_scope_rust
    )
    assert compiler_facade.build_v4_graph_compiler_manifest is graph_v4_pkg.build_v4_graph_compiler_manifest
    assert compiler_facade.validate_v4_adaptive_layout_decision is graph_v4_pkg.validate_v4_adaptive_layout_decision
    assert compiler_facade.v4_graph_encoding_policy is graph_v4_pkg.v4_graph_encoding_policy
    assert compiler_facade._resolve_v4_graph_compiler_binary is graph_v4_progress._resolve_v4_graph_compiler_binary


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


class _DoubleCancelFakeProcess:
    """Minimal controllable subprocess double for cancellation lifecycle tests."""

    def __init__(self) -> None:
        self.returncode: int | None = None
        self.stderr = asyncio.StreamReader()
        self.created = asyncio.Event()
        self.terminating = asyncio.Event()
        self.release_terminate = asyncio.Event()
        self._wait_done = asyncio.Event()

    async def create_subprocess(self, *_args: Any, **_kwargs: Any) -> _DoubleCancelFakeProcess:
        self.created.set()
        return self

    async def wait(self) -> int:
        await self._wait_done.wait()
        assert self.returncode is not None
        return self.returncode

    async def terminate(self, _process: Any) -> None:
        self.terminating.set()
        await self.release_terminate.wait()
        self.returncode = -15
        self.stderr.feed_eof()
        self._wait_done.set()


def _fake_compiler_inputs(tmp_path: Path) -> tuple[Path, Path, Path, dict[str, Any]]:
    binary = tmp_path / "fake-v4-compiler"
    binary.write_text("#!/bin/sh\nexit 0\n", encoding="ascii")
    binary.chmod(0o755)
    provider_map = tmp_path / "provider_map.bin"
    provider_map.write_bytes(b"map")
    output = tmp_path / "compiled"
    membership_meta = {"metadata": {"owner_count": 1, "member_count": 1}}
    manifest = {
        "provider_set_key_map_path": str(provider_map),
        "shards": [
            {
                "shard_id": "shard-0",
                "provider_set_component": membership_meta,
                "provider_component_group": membership_meta,
                "provider_group_npi": membership_meta,
                "provider_npi_group": membership_meta,
                "provider_group_tax_identity": {
                    "metadata": {
                        "token_policy_id": "test-policy-v1",
                        "provider_group_count": 1,
                        "matched_ein_count": 1,
                        "row_count": 1,
                    }
                },
            }
        ],
        "inferred_taxonomy": {"rules": []},
    }
    return binary, provider_map, output, manifest


@pytest.mark.asyncio
async def test_graph_v4_double_cancel_terminates_and_drains(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Repeated cancellation during termination must not orphan child or skip stderr drain."""
    compiler = importlib.import_module("process.ptg_parts.ptg2_v4_graph_compiler")
    binary, provider_map, output, manifest = _fake_compiler_inputs(tmp_path)
    fake_proc = _DoubleCancelFakeProcess()
    stderr_finished = asyncio.Event()
    original_consume = compiler._consume_compiler_stderr

    async def tracked_consume(*args: Any, **kwargs: Any) -> None:
        try:
            await original_consume(*args, **kwargs)
        finally:
            stderr_finished.set()

    monkeypatch.setattr(compiler, "build_v4_graph_compiler_manifest", lambda **_kw: (manifest, 0))
    monkeypatch.setattr(compiler.asyncio, "create_subprocess_exec", fake_proc.create_subprocess)
    monkeypatch.setattr(compiler, "_terminate_process", fake_proc.terminate)
    monkeypatch.setattr(compiler, "_consume_compiler_stderr", tracked_consume)

    npi_scope: Any = SimpleNamespace(manifest={})
    task = asyncio.create_task(
        compiler.compile_provider_graph_v4_rust(
            graph_artifact_entries=(),
            provider_set_key_map_path=provider_map,
            npi_scope=npi_scope,
            inferred_taxonomy={"rules": []},
            output_directory=output,
            binary_path=binary,
        )
    )
    await asyncio.wait_for(fake_proc.created.wait(), timeout=2.0)
    task.cancel()
    await asyncio.wait_for(fake_proc.terminating.wait(), timeout=2.0)
    task.cancel()
    await asyncio.sleep(0)
    assert output.exists()
    fake_proc.release_terminate.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=2.0)

    assert fake_proc.returncode == -15
    assert stderr_finished.is_set()
    assert not output.exists()


@pytest.mark.asyncio
async def test_graph_v4_cancel_preserves_completed_stderr_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation must propagate an exception from an already-failed stderr reader."""
    compiler = importlib.import_module("process.ptg_parts.ptg2_v4_graph_compiler")
    binary, provider_map, output, manifest = _fake_compiler_inputs(tmp_path)
    fake_proc = _DoubleCancelFakeProcess()
    fake_proc.release_terminate.set()
    reader_failed = asyncio.Event()

    async def failing_consume(*_args: Any, **_kwargs: Any) -> None:
        reader_failed.set()
        raise OSError("synthetic stderr reader failure")

    monkeypatch.setattr(compiler, "build_v4_graph_compiler_manifest", lambda **_kw: (manifest, 0))
    monkeypatch.setattr(compiler.asyncio, "create_subprocess_exec", fake_proc.create_subprocess)
    monkeypatch.setattr(compiler, "_terminate_process", fake_proc.terminate)
    monkeypatch.setattr(compiler, "_consume_compiler_stderr", failing_consume)

    npi_scope: Any = SimpleNamespace(manifest={})
    task = asyncio.create_task(
        compiler.compile_provider_graph_v4_rust(
            graph_artifact_entries=(),
            provider_set_key_map_path=provider_map,
            npi_scope=npi_scope,
            inferred_taxonomy={"rules": []},
            output_directory=output,
            binary_path=binary,
        )
    )
    await asyncio.wait_for(reader_failed.wait(), timeout=2.0)
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(OSError, match="synthetic stderr reader failure"):
        await asyncio.wait_for(task, timeout=2.0)
    assert fake_proc.returncode == -15
    assert not output.exists()


def test_graph_v4_summary_checks_bitmap_shape_before_relations() -> None:
    """Multi-fault summary rejects invalid heavy_bitmaps shape before relation fields."""
    summary_mod = importlib.import_module("process.ptg_pipeline.graph_v4.summary_validation")
    with pytest.raises(RuntimeError, match="invalid heavy bitmap summaries"):
        summary_mod._validated_relation_and_bitmap_summaries(
            {
                "relation_summaries": [{}],
                "heavy_bitmaps": None,
            }
        )


@pytest.mark.asyncio
async def test_graph_v4_facade_overrides_take_effect(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Compiler facade patches take effect for stream kwargs, memory limits, progress, and validation."""
    compiler = importlib.import_module("process.ptg_parts.ptg2_v4_graph_compiler")
    stream = compiler._AuthenticatedReadStream(source=io.BytesIO(b"abc"))
    assert stream.read() == b"abc"

    monkeypatch.delenv("HLTHPRT_PTG2_V4_GRAPH_MAX_MODEL_BYTES", raising=False)
    monkeypatch.setattr(compiler, "PTG2_V4_GRAPH_DEFAULT_MAX_MODEL_BYTES", 7)
    monkeypatch.setattr(compiler, "_finite_process_memory_limit_bytes", lambda: None)
    assert compiler._default_max_estimated_model_bytes() == 7

    captured_progress: list[dict[str, Any]] = []
    monkeypatch.setattr(compiler, "current_live_progress_context", lambda: {"job_id": "ctx-7"})
    monkeypatch.setattr(compiler, "write_live_progress", lambda **fields: captured_progress.append(fields))
    await compiler._emit_compile_progress(done=1, total=2)
    assert captured_progress[0]["job_id"] == "ctx-7"

    runner_mod = importlib.import_module("process.ptg_pipeline.graph_v4.runner")
    validate_mock = Mock(return_value="validated-result")
    monkeypatch.setattr(compiler, "_validate_compiler_summary", validate_mock)
    monkeypatch.setattr(runner_mod, "_read_authenticated_summary", lambda *_a, **_k: {"ok": True})
    monkeypatch.setattr(runner_mod, "_checkpoint_payload", lambda **_k: {})
    monkeypatch.setattr(runner_mod, "_write_checkpoint", lambda *_a: None)
    monkeypatch.setattr(runner_mod, "_emit_compile_complete_progress", AsyncMock())
    fake_ctx: Any = SimpleNamespace(
        output=tmp_path,
        expectation=SimpleNamespace(options={}),
        binding_sha256="a" * 64,
        provider_map_sha256="b" * 64,
        manifest={},
        checkpoint_path=tmp_path / "ckpt.json",
    )
    compiled_result = await runner_mod._finalize_compiler_outputs(
        fake_ctx,
        SimpleNamespace(),
        return_code=0,
        progress_state=SimpleNamespace(),
        started_at=0.0,
    )
    assert compiled_result == "validated-result"
    validate_mock.assert_called_once()


@pytest.mark.asyncio
async def test_graph_v4_npi_scope_benchmark_overrides_take_effect(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """NPI-scope benchmark monkeypatches on the compiler facade observe every phase."""
    compiler = importlib.import_module("process.ptg_parts.ptg2_v4_graph_compiler")
    binary = tmp_path / "fake-npi-bin"
    binary.write_text("#!/bin/sh\nexit 0\n", encoding="ascii")
    binary.chmod(0o755)
    output_path = tmp_path / "scope.copy"
    output_bytes = b"PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff\xff"
    digest = hashlib.sha256(output_bytes).hexdigest()
    phases: list[str] = []

    def fake_normalize(_entries: Any, *, scratch_directory: Path) -> tuple[dict[str, Any], ...]:
        phases.append("normalize")
        scratch_directory.mkdir(parents=True, exist_ok=True)
        return ()

    def fake_shards(_entries: Any) -> tuple[list[dict[str, Any]], int]:
        phases.append("shards")
        return [], 0

    async def fake_run_process(_bin: Path, run_files: Any, *, started_at: float) -> None:
        del started_at
        phases.append("process")
        output_path.write_bytes(output_bytes)
        payload = {
            "format": compiler.PTG2_V4_NPI_SCOPE_FORMAT,
            "row_count": 0,
            "source_owner_count": 0,
            "input_byte_count": 0,
            "input_sha256": hashlib.sha256(b"").hexdigest(),
            "output_path": str(output_path),
            "output_byte_count": len(output_bytes),
            "output_sha256": digest,
        }
        run_files.stdout_path.write_text(json.dumps(payload), encoding="ascii")

    progress_mock = AsyncMock()
    monkeypatch.setattr(compiler, "_normalized_source_npi_scope_entries", fake_normalize)
    monkeypatch.setattr(compiler, "_build_v4_graph_manifest_shards", fake_shards)
    monkeypatch.setattr(compiler, "_run_npi_scope_process", fake_run_process)
    monkeypatch.setattr(compiler, "_emit_npi_scope_progress", progress_mock)

    prep = await compiler.prepare_v4_npi_scope(
        graph_artifact_entries=(),
        output_path=output_path,
        binary_path=binary,
    )
    assert phases == ["normalize", "shards", "process"]
    assert progress_mock.await_count == 1
    assert prep.copy_path == output_path
