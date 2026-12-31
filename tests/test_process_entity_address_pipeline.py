# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the decomposed process/addresses/pipeline subpackage and facade parity."""

from __future__ import annotations

import ast
import asyncio
import importlib
import inspect
import subprocess
import sys
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from process import entity_address_geo_rewrite as geo_rewrite
from process import entity_address_post_stage_fast as post_stage_fast
from process import entity_address_preparation_admission as preparation_admission
from process import entity_address_prepared_doctors as prepared_doctors
from process import provider_directory_cms_address as cms_address
from process.addresses import pipeline
from process.addresses.constants import _SupportStagePlan, _SupportStageStatement
from process.addresses.pipeline import ingest_phase
from process.addresses.runtime import SqlPhaseProgress, invoke_sql_phase

unified = importlib.import_module("process.entity_address_unified")

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_pipeline_submodules_import_without_loading_facade() -> None:
    """Extracted pipeline submodules remain importable without importing the facade."""
    code = "import sys; import process.addresses.pipeline; assert 'process.entity_address_unified' not in sys.modules"
    completed = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr


def test_pipeline_facade_reexports_match_identities() -> None:
    """Every _addr_pipeline re-export on the facade matches exact object identity."""
    facade_path = REPO_ROOT / "process" / "entity_address_unified.py"
    tree = ast.parse(facade_path.read_text(encoding="utf-8"))
    binding_pairs: list[tuple[str, str]] = []
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and isinstance(node.value, ast.Attribute)
            and isinstance(node.value.value, ast.Name)
            and node.value.value.id == "_addr_pipeline"
        ):
            binding_pairs.append((node.targets[0].id, node.value.attr))
    assert len(binding_pairs) >= 130
    for facade_name, pipeline_name in binding_pairs:
        assert getattr(unified, facade_name) is getattr(pipeline, pipeline_name)
    assert geo_rewrite._is_default_geo_validator(unified) is True


def test_all_pipeline_modules_registered_in_cms_address_digest() -> None:
    """Every module under process/addresses/pipeline/ is bound into _MODULES."""
    pipeline_root = REPO_ROOT / "process" / "addresses" / "pipeline"
    expected_modules = {"process.addresses.pipeline"}
    for path in sorted(pipeline_root.glob("*.py")):
        if path.name != "__init__.py":
            expected_modules.add(f"process.addresses.pipeline.{path.stem}")
    registered_modules = set(cms_address._MODULES)
    missing_modules = sorted(expected_modules - registered_modules)
    assert missing_modules == []


def test_entity_address_unified_size_and_package_fanout_limits() -> None:
    """Facade stays well below 2,500 lines and every addresses subpackage stays compact."""
    facade_lines = len((REPO_ROOT / "process" / "entity_address_unified.py").read_text().splitlines())
    assert facade_lines < 2500

    addresses_root = REPO_ROOT / "process" / "addresses"
    for directory in (addresses_root, *(path for path in addresses_root.rglob("*") if path.is_dir())):
        direct_files = [path for path in directory.glob("*.py") if path.is_file()]
        assert len(direct_files) <= 20, f"{directory} has {len(direct_files)} direct .py files"
        for py_file in direct_files:
            line_count = len(py_file.read_text().splitlines())
            assert line_count <= 900, f"{py_file} has {line_count} lines"


def test_process_data_source_preserves_replacement_invalidation_order() -> None:
    """Facade process_data retains replacement-stage promotion and index invalidation ordering."""
    source = inspect.getsource(unified.process_data)
    promote_idx = source.index("await preparation_admission.replace_compacted_stage(")
    invalidate_idx = source.index('context["stage_indexes_prepared"] = False', promote_idx)
    assert promote_idx < invalidate_idx
    assert "partial_provider_directory_replacement_stage_indexes_invalidated" in source[promote_idx:]


@pytest.mark.asyncio
async def test_support_stage_population_respects_facade_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Support stage execution forwards facade overrides for statements, SQL runner, and DB."""
    executed_statements: list[str] = []

    class FakeStageModel:
        __tablename__ = "entity_address_evidence"

    class FakeStageTable:
        __tablename__ = "entity_address_evidence_20261231"

    fake_db = SimpleNamespace(scalar=AsyncMock(return_value=7))
    monkeypatch.setattr(unified, "db", fake_db)
    monkeypatch.setattr(
        unified,
        "_support_stage_statements",
        lambda *_args, **_kwargs: [_SupportStageStatement("evidence", "INSERT INTO stub;", parallel=False)],
    )

    async def fake_run_sql_phase(statement: str, **_kwargs: object) -> int:
        executed_statements.append(statement)
        return 7

    monkeypatch.setattr(unified, "_run_sql_phase", fake_run_sql_phase)
    counts = await pipeline.populate_support_stage_tables(
        "mrf",
        "entity_address_unified_20261231",
        {FakeStageModel: FakeStageTable},
        plan=_SupportStagePlan(source_run_id="20261231", node_id=None, raw_table=None),
        context={},
    )
    assert executed_statements == ["INSERT INTO stub;"]
    assert counts == {"entity_address_evidence": 7}


@pytest.mark.asyncio
async def test_geo_assurance_compaction_respects_facade_monkeypatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Geo compaction forwards persistence, promotion, and DB overrides on the facade."""
    promote_mock = AsyncMock()
    monkeypatch.setattr(unified, "_stage_table_persistence", AsyncMock(return_value="u"))
    monkeypatch.setattr(unified, "_ensure_promoted_stage_logged", promote_mock)

    action = await pipeline.compact_geo_assurance_stage("mrf", "entity_address_unified_20261231")
    assert action == "set_logged"
    promote_mock.assert_awaited_once_with("mrf", "entity_address_unified_20261231")


@pytest.mark.asyncio
async def test_geo_projection_evaluates_parallel_eligibility_before_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Parallel geo projection eligibility is sampled before opening native_transaction."""
    tx_state = {"in_tx": False}
    observed_flags: list[bool] = []

    @asynccontextmanager
    async def fake_native_tx():
        tx_state["in_tx"] = True
        try:
            yield
        finally:
            tx_state["in_tx"] = False

    @asynccontextmanager
    async def fake_borrowed_scope(_native: object, *, has_outer_transaction: bool):
        del has_outer_transaction
        yield set()

    def can_use_fast_post_stage(_native: object) -> bool:
        observed_flags.append(tx_state["in_tx"])
        return not tx_state["in_tx"]

    captured_requests: list[object] = []

    async def fake_execute(_native: object, req: object, _cleanup: object) -> tuple[int, int, int, str, bool]:
        captured_requests.append(req)
        return 1, 5, 0, "stage", True

    monkeypatch.setattr(unified, "db", SimpleNamespace(_transaction_binding=lambda: None))
    monkeypatch.setattr(unified, "_apply_entity_address_transaction_settings", AsyncMock(return_value=()))
    monkeypatch.setattr(preparation_admission, "native_transaction", fake_native_tx)
    monkeypatch.setattr(geo_rewrite, "borrowed_geo_settings_scope", fake_borrowed_scope)
    monkeypatch.setattr(geo_rewrite, "resolve_geo_projection_bindings", lambda *_args, **_kwargs: (None, None, {}))
    monkeypatch.setattr(geo_rewrite, "execute_geo_projection_or_parallel", fake_execute)
    monkeypatch.setattr(geo_rewrite, "record_geo_projection_receipt", AsyncMock(return_value=1))
    monkeypatch.setattr(geo_rewrite, "cleanup_parallel_geo_rewrite", AsyncMock())
    monkeypatch.setattr(prepared_doctors, "_lock_geo_projection_inputs", AsyncMock())
    monkeypatch.setattr(post_stage_fast, "_can_use_fast_post_stage", can_use_fast_post_stage)

    outcome = await pipeline.project_geo_assurance_transaction("mrf", "stage", force=True)
    assert outcome == (5, 0, 1, True)
    assert observed_flags == [False]
    assert getattr(captured_requests[0], "can_parallel_geo") is True


@pytest.mark.asyncio
async def test_alias_integrity_and_enrichment_override_seams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Extracted alias integrity and archive enrichment helpers honor facade monkeypatches."""
    report_mock = AsyncMock()
    monkeypatch.setattr(preparation_admission, "read_first", AsyncMock(return_value=None))
    monkeypatch.setattr(unified, "_report_raw_alias_integrity_progress", report_mock)
    await pipeline.raw_alias_integrity_violation_for_range(
        "mrf",
        "raw_stage",
        "NULL::uuid",
        (None, None),
        asyncio.Semaphore(1),
        pipeline.AliasIntegrityProgress(run_id=None, total=1, started=0.0),
    )
    report_mock.assert_awaited_once()

    key_calls: list[tuple[str, bool]] = []

    def fake_address_key_expr(db_schema: str, is_canon: bool = True, **_kwargs: object) -> str:
        key_calls.append((db_schema, is_canon))
        return "NULL::uuid"

    monkeypatch.setattr(unified, "_address_key_expr", fake_address_key_expr)
    pipeline.available_archive_enrichment_sql("mrf", is_address_canon_available=False)
    assert key_calls == [("mrf", False)]


@pytest.mark.asyncio
async def test_invoke_sql_phase_omits_unset_optional_kwargs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """invoke_sql_phase omits unset pct and emit_done when forwarding to _run_sql_phase."""
    received_calls: list[dict[str, object]] = []

    async def strict_run_sql_phase(statement: str, **kwargs: object) -> int:
        received_calls.append({"statement": statement, **kwargs})
        return 1

    monkeypatch.setattr(unified, "_run_sql_phase", strict_run_sql_phase)
    await invoke_sql_phase(
        "SELECT 1;",
        context={},
        phase="demo",
        progress=SqlPhaseProgress(run_id="r1", unit="shards", done=0, total=2, message="step", emit_start=True),
    )
    assert len(received_calls) == 1
    assert received_calls[0]["unit"] == "shards"
    assert "pct" not in received_calls[0]
    assert "emit_done" not in received_calls[0]


def test_chunked_load_config_records_context_incrementally_before_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Parsing errors after source_concurrency still preserve earlier diagnostic context keys."""

    def failing_env_int(name: str, default: int, *, minimum: int = 1) -> int:
        del minimum
        if name == "HLTHPRT_ENTITY_ADDRESS_UNIFIED_AGGREGATE_CONCURRENCY":
            raise ValueError("bad aggregate concurrency")
        return default

    monkeypatch.setattr(unified, "_env_int", failing_env_int)
    context: dict[str, object] = {}
    state = pipeline.PipelineRunState(
        ctx={"context": context},
        task={},
        context=context,
        run_id="",
        test_mode=False,
        should_reuse_stage=False,
        should_reuse_raw_stage=False,
        should_keep_raw_stage=False,
        refresh_mode="full",
        is_partial_provider_directory_refresh=False,
        partial_source_refresh=False,
        provider_directory_partial_scope=None,
        provider_directory_source_ids=[],
        provider_directory_run_id=None,
        provider_directory_dataset_id=None,
        provider_directory_source_batch_size=0,
    )
    with pytest.raises(ValueError, match="bad aggregate concurrency"):
        ingest_phase._resolve_chunked_load_config(state)
    assert "source_concurrency" in context
    assert "aggregate_shards" in context
    assert "raw_group_index_profile" in context
