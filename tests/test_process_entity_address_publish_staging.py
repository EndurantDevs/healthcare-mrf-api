# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit and contract tests for extracted entity-address publication and staging modules."""

from __future__ import annotations

import importlib
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from process import provider_directory_cms_address as cms_address
from process.addresses import compat as address_compat
from process.addresses import constants as address_constants
from process.addresses import normalization as address_normalization
from process.addresses import publish as address_publish
from process.addresses import runtime as address_runtime
from process.addresses import staging as address_staging

entity_address_unified = importlib.import_module("process.entity_address_unified")

REPO_ROOT = Path(__file__).resolve().parents[1]
ADDRESSES_DIR = REPO_ROOT / "process" / "addresses"

EXTRACTED_MODULES = (
    "process.addresses",
    "process.addresses.compat",
    "process.addresses.constants",
    "process.addresses.runtime",
    "process.addresses.normalization",
    "process.addresses.normalization.sql_exprs",
    "process.addresses.staging",
    "process.addresses.staging.profiles",
    "process.addresses.staging.compaction",
    "process.addresses.staging.stage_indexes",
    "process.addresses.staging.post_publish_indexes",
    "process.addresses.staging.support_indexes",
    "process.addresses.staging.sharding",
    "process.addresses.staging.raw_sql",
    "process.addresses.staging.materialize_sql",
    "process.addresses.publish",
    "process.addresses.publish.schema_ops",
    "process.addresses.publish.validation",
    "process.addresses.publish.cutover",
    "process.addresses.publish.generation",
)


def test_extracted_modules_import_without_loading_facade() -> None:
    """Every extracted process.addresses module imports cleanly without pulling in the facade."""
    code = (
        "import importlib, sys\n"
        f"modules = {EXTRACTED_MODULES!r}\n"
        "for name in modules:\n"
        "    importlib.import_module(name)\n"
        "assert 'process.entity_address_unified' not in sys.modules, (\n"
        "    'Extracted modules must not eagerly import process.entity_address_unified'\n"
        ")\n"
    )
    completed = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_facade_reexports_match_extracted_module_identities() -> None:
    """Facade attributes preserve exact object identity with extracted process.addresses implementations."""
    assert entity_address_unified.publish_entity_address_unified_generation is (
        address_publish.publish_entity_address_unified_generation
    )
    assert entity_address_unified.shutdown is entity_address_unified.publish_entity_address_unified_generation
    assert entity_address_unified._normalize_import_id is address_runtime.normalize_import_id
    assert entity_address_unified._archived_identifier is address_runtime.archived_identifier
    assert entity_address_unified._sql_literal is address_runtime.sql_literal
    assert entity_address_unified._string_array_literal is address_runtime.string_array_literal
    assert entity_address_unified._location_key_expr is address_normalization.location_key_expr
    assert entity_address_unified._address_checksum_expr is address_normalization.address_checksum_expr
    assert entity_address_unified._street_soft_norm_expr is address_normalization.street_soft_norm_expr
    assert entity_address_unified._create_stage_indexes is address_staging.create_stage_indexes
    assert entity_address_unified._create_post_publish_indexes is address_staging.create_post_publish_indexes
    assert entity_address_unified._create_support_stage_indexes is address_staging.create_support_stage_indexes
    assert entity_address_unified._compact_hot_row_source_record_ids is address_staging.compact_hot_row_record_ids
    assert entity_address_unified._materialize_from_raw_sql is address_staging.materialize_from_raw_sql
    assert entity_address_unified._materialize_sql is address_staging.materialize_sql
    assert entity_address_unified._publish_staged_entity_address_tables is (
        address_publish.publish_staged_address_tables
    )
    assert entity_address_unified._run_entity_address_cutover is address_publish.run_entity_address_cutover
    assert entity_address_unified._validate_publish_row_count is address_publish.validate_publish_row_count
    assert entity_address_unified._CutoverLockUnavailable is address_constants._CutoverLockUnavailable
    assert entity_address_unified._StageTableSwap is address_constants._StageTableSwap
    assert address_compat.unified_module() is entity_address_unified


def test_all_process_addresses_modules_bound_in_cms_mapper_digest(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every Python module under process/addresses/ is bound fail-closed into _mapping_digest()."""
    discovered_modules: set[str] = set()
    for py_path in sorted(ADDRESSES_DIR.rglob("*.py")):
        rel_parts = py_path.relative_to(REPO_ROOT).with_suffix("").parts
        if rel_parts[-1] == "__init__":
            rel_parts = rel_parts[:-1]
        discovered_modules.add(".".join(rel_parts))

    registered_modules = set(cms_address._MODULES)
    missing = sorted(discovered_modules - registered_modules)
    assert not missing, f"Modules missing from provider_directory_cms_address._MODULES: {missing}"

    original_digest = cms_address._mapping_digest()
    target_module_path = ADDRESSES_DIR / "publish" / "generation.py"
    original_read_bytes = cms_address.Path.read_bytes

    def mutated_read_bytes(path: Path) -> bytes:
        raw_bytes = original_read_bytes(path)
        return raw_bytes + b"\n# mutated\n" if path == target_module_path else raw_bytes

    monkeypatch.setattr(cms_address.Path, "read_bytes", mutated_read_bytes)
    assert cms_address._mapping_digest() != original_digest


def test_process_addresses_file_size_and_fanout_limits() -> None:
    """All extracted modules stay compact (<=900 lines) and each package directory stays <=20 files."""
    for py_path in sorted(ADDRESSES_DIR.rglob("*.py")):
        line_count = len(py_path.read_text(encoding="utf-8").splitlines())
        assert line_count <= 900, f"{py_path} has {line_count} lines (> 900)"

    package_dirs = [ADDRESSES_DIR, *(p for p in ADDRESSES_DIR.rglob("*") if p.is_dir() and p.name != "__pycache__")]
    for pkg_dir in package_dirs:
        direct_py_files = list(pkg_dir.glob("*.py"))
        assert len(direct_py_files) <= 20, f"{pkg_dir} has {len(direct_py_files)} direct .py files (> 20)"


def test_string_array_literal_rejects_empty_and_quotes_values() -> None:
    """_string_array_literal preserves non-empty validation and SQL literal escaping."""
    with pytest.raises(ValueError, match="values must be non-empty"):
        address_runtime.string_array_literal([])
    assert address_runtime.string_array_literal(["a", "o'b"]) == "ARRAY['a', 'o''b']::varchar[]"


@pytest.mark.asyncio
async def test_facade_monkeypatch_seams_forward_into_extracted_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Runtime monkeypatches on process.entity_address_unified flow through extracted modules."""
    monkeypatch.setattr(entity_address_unified, "DEFAULT_SUPPORT_CODE_LOCATION_INDEXES", True)

    class _FakeProcedureStage:
        __tablename__ = "entity_address_procedure_bridge_20261231"
        __main_table__ = "entity_address_procedure_bridge"

    assert address_staging.is_stage_index_enabled(_FakeProcedureStage, {"name": "code_location"}) is True
    monkeypatch.setattr(entity_address_unified, "DEFAULT_SUPPORT_CODE_LOCATION_INDEXES", False)
    assert address_staging.is_stage_index_enabled(_FakeProcedureStage, {"name": "code_location"}) is False

    recorded_sql_phases: list[tuple[str, str]] = []

    async def fake_run_sql_phase(statement: str, *, context: dict[str, Any], phase: str, **_kwargs: Any) -> int:
        recorded_sql_phases.append((phase, statement.strip()))
        return 7

    monkeypatch.setattr(entity_address_unified, "_run_sql_phase", fake_run_sql_phase)
    phase_context: dict[str, Any] = {}
    await address_staging.replace_record_ids_metadata_column("mrf", "entity_address_unified_stage", phase_context)
    assert len(recorded_sql_phases) == 5
    assert all(phase == "entity-address-unified compacting hot rows metadata" for phase, _sql in recorded_sql_phases)

    checked_tables: list[tuple[str, str]] = []

    async def has_fake_table(db_schema: str, table_name: str) -> bool:
        checked_tables.append((db_schema, table_name))
        return table_name != "entity_address_medication_bridge"

    monkeypatch.setattr(entity_address_unified, "_has_table", has_fake_table)
    assert await address_publish.is_support_bridge_reuse_available("mrf", build_network_bridge=False) is False
    assert ("mrf", "entity_address_medication_bridge") in checked_tables


@pytest.mark.asyncio
async def test_publish_generation_early_guards_and_skip_publish(monkeypatch: pytest.MonkeyPatch) -> None:
    """Decomposed publish_entity_address_unified_generation preserves early guards and skip-publish flow."""
    with pytest.raises(RuntimeError, match="entity-address preparation requires internal desired inputs"):
        await entity_address_unified.publish_entity_address_unified_generation({"context": {}}, prepare_only=True)

    ensure_calls: list[bool] = []

    async def fake_ensure_database(test_mode: bool) -> None:
        ensure_calls.append(test_mode)

    monkeypatch.setattr(entity_address_unified, "ensure_database", fake_ensure_database)
    await entity_address_unified.publish_entity_address_unified_generation({"context": {"run": 0}})
    assert ensure_calls == []

    dropped_calls: list[tuple[str, str, list[str]]] = []
    marked_calls: list[dict[str, Any]] = []

    async def fake_drop_artifacts(
        db_schema: str,
        stage_cls: Any,
        support_map: dict[Any, Any],
        *,
        extra_tables: Any = (),
    ) -> None:
        dropped_calls.append((db_schema, stage_cls.__tablename__, list(extra_tables)))

    async def fake_mark_control_run(run_id: str, **kwargs: Any) -> None:
        marked_calls.append({"run_id": run_id, **kwargs})

    async def has_fake_table(_db_schema: str, _table_name: str) -> bool:
        return False

    monkeypatch.setattr(entity_address_unified, "_drop_stage_artifacts", fake_drop_artifacts)
    monkeypatch.setattr(entity_address_unified, "mark_control_run", fake_mark_control_run)
    monkeypatch.setattr(entity_address_unified, "_has_table", has_fake_table)
    monkeypatch.setattr(entity_address_unified, "print_time_info", lambda _start: None)

    ctx: dict[str, Any] = {
        "import_date": "20261231",
        "context": {
            "run": 1,
            "control_run_id": "run_test_skip",
            "publish_requested": False,
            "staged_rows": 42,
            "serving_only_refresh": True,
            "target_schema": "mrf",
        },
    }
    await entity_address_unified.publish_entity_address_unified_generation(ctx)
    assert ensure_calls == [False]
    assert len(dropped_calls) == 1
    assert dropped_calls[0][0] == "mrf"
    assert len(marked_calls) == 1
    assert marked_calls[0]["status"] == "succeeded"
    assert marked_calls[0]["metrics"]["publish_skipped"] is True
    assert marked_calls[0]["metrics"]["rows"] == 42


@pytest.mark.asyncio
async def test_support_index_seams_honor_facade_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Serial and concurrent support indexing honor _index_support_stage facade overrides."""
    indexed_tables: list[str] = []

    async def fake_index_support_stage(_progress: Any, _index: int, stage_cls: Any) -> None:
        indexed_tables.append(stage_cls.__tablename__)

    class _SupportStageA:
        __tablename__ = "support_stage_a"

    class _SupportStageB:
        __tablename__ = "support_stage_b"

    monkeypatch.setattr(entity_address_unified, "_index_support_stage", fake_index_support_stage)
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_INDEX_CONCURRENCY", "1")
    await entity_address_unified._create_support_stage_indexes(
        {_SupportStageA: _SupportStageA, _SupportStageB: _SupportStageB},
        "mrf",
    )
    assert indexed_tables == ["support_stage_a", "support_stage_b"]

    indexed_tables.clear()
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_SUPPORT_INDEX_CONCURRENCY", "2")
    await entity_address_unified._create_support_stage_indexes(
        {_SupportStageA: _SupportStageA, _SupportStageB: _SupportStageB},
        "mrf",
    )
    assert sorted(indexed_tables) == ["support_stage_a", "support_stage_b"]


@pytest.mark.asyncio
async def test_compaction_and_pk_phase_seams_honor_facade_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Compaction column override and PK phase naming honor facade seams."""
    executed_inserts: list[str] = []

    async def fake_create_stage_sql(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def fake_replace_compacted_stage(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def fake_run_sql_phase(statement: str, *, context: Any, phase: str, **_kwargs: Any) -> int:
        executed_inserts.append(f"{phase}::{statement.strip()}")
        return 1

    async def has_fake_column(_db_schema: str, _table: str, _col: str) -> bool:
        return False

    monkeypatch.setattr(entity_address_unified, "_entity_address_unified_columns", lambda: ["marker"])
    monkeypatch.setattr(entity_address_unified, "_has_table_column", has_fake_column)
    monkeypatch.setattr(entity_address_unified, "_run_sql_phase", fake_run_sql_phase)
    monkeypatch.setattr(entity_address_unified.preparation_admission, "create_stage_sql", fake_create_stage_sql)
    monkeypatch.setattr(
        entity_address_unified.preparation_admission, "replace_compacted_stage", fake_replace_compacted_stage
    )
    await entity_address_unified._rewrite_compacted_source_record_ids_stage("mrf", "stage_tbl", {})
    assert any("INSERT INTO mrf.stage_tbl_compact (marker)" in entry for entry in executed_inserts)

    class _FakePkColumn:
        name = "location_key"

    class _FakePk:
        columns = [_FakePkColumn()]

    class _FakeTable:
        primary_key = _FakePk()

    class _FakeStageCls:
        __tablename__ = "stage_pk_tbl"
        __table__ = _FakeTable()

    executed_inserts.clear()
    await entity_address_unified._ensure_stage_primary_key(_FakeStageCls, "mrf", context={})
    assert executed_inserts and executed_inserts[0].startswith("entity-address-unified indexing support primary key::")


@pytest.mark.asyncio
async def test_post_publish_concurrency_validation_and_keyword_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Concurrent post-publish warmup still validates concurrency env vars and helpers keep keyword names."""
    assert entity_address_unified._sql_literal(value="x") == "'x'"
    assert entity_address_unified._string_array_literal(values=["a"]) == "ARRAY['a']::varchar[]"
    assert entity_address_unified._is_truthy(value="yes") is True
    assert entity_address_unified._clean_optional(value="  ok  ") == "ok"
    assert entity_address_unified._coerce_rowcount(value="5") == 5
    assert entity_address_unified._row_mapping(row={"k": 1}) == {"k": 1}
    assert entity_address_unified._dedupe_key_expr(is_address_canon_available=True) == "location_key"
    assert entity_address_unified._aggregate_shard_expr(dedupe_key_expr="location_key", aggregate_shards=4)

    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_PROFILE", "all")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_CONCURRENTLY", "true")
    monkeypatch.setenv("HLTHPRT_ENTITY_ADDRESS_UNIFIED_POST_PUBLISH_INDEX_CONCURRENCY", "not-an-int")

    async def noop_extensions(_build: Any, _statements: Any) -> None:
        return None

    monkeypatch.setattr(entity_address_unified, "_ensure_post_publish_extensions", noop_extensions)
    with pytest.raises(ValueError):
        await entity_address_unified._create_post_publish_indexes("mrf", context={})

    with pytest.raises(TypeError):
        entity_address_unified._stage_index_statements(_FakeMissingIdxStage, "mrf", [{"name": "bad"}], {})


class _FakeMissingIdxStage:
    __tablename__ = "stage_missing_idx"
    __main_table__ = "other_table"
