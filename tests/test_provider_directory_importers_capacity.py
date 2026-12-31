# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory capacity extraction."""

from __future__ import annotations

import ast
import importlib
import pkgutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import capacity

importer = importlib.import_module("process.provider_directory_fhir")

CAPACITY_PACKAGE_PREFIX = "process.importers.provider_directory.capacity."
EXPECTED_CAPACITY_SUBMODULES = (
    "process.importers.provider_directory.capacity.admission",
    "process.importers.provider_directory.capacity.batch_plan",
    "process.importers.provider_directory.capacity.build_resolution",
    "process.importers.provider_directory.capacity.catalog",
    "process.importers.provider_directory.capacity.checkpoints",
    "process.importers.provider_directory.capacity.control_wal",
    "process.importers.provider_directory.capacity.geometry",
    "process.importers.provider_directory.capacity.observation",
    "process.importers.provider_directory.capacity.preflight",
    "process.importers.provider_directory.capacity.preflight_receipts",
    "process.importers.provider_directory.capacity.preflight_state",
    "process.importers.provider_directory.capacity.replay",
    "process.importers.provider_directory.capacity.serving_adoption",
    "process.importers.provider_directory.capacity.serving_state",
    "process.importers.provider_directory.capacity.wal_budget",
)
EXPECTED_CAPACITY_EXPORT_COUNT = 292
REQUIRED_CAPACITY_SYMBOLS = (
    "PROVIDER_DIRECTORY_PROFILE_CAPACITY_PREFLIGHT_CONTRACT_ID",
    "_PROFILE_CAPACITY_DATABASE_IDENTITY_SQL",
    "_PROFILE_CAPACITY_MUTATION_WINDOW",
    "_admit_provider_directory_profile_capacity",
    "_advance_provider_directory_profile_build_checkpoint",
    "_assert_profile_capacity_native_guards",
    "_assert_provider_directory_profile_replay_receipt",
    "_consume_admission_transaction_rows",
    "_is_profile_build_checkpoint_reusable",
    "_observe_profile_capacity_wave",
    "_persist_or_replay_capacity_receipt",
    "_profile_batch_execution",
    "_profile_capacity_quiescence",
    "_profile_evidence_sql_contracts",
    "_provider_directory_profile_batch_plan",
    "_provider_directory_profile_checkpoint_state",
    "_provider_directory_profile_committed_run_replay",
    "_provider_directory_profile_replay_geometry",
    "_resolve_provider_directory_profile_build",
    "_verified_provider_directory_profile_replay_lease",
    "provider_directory_profile_capacity_authority_projection",
    "provider_directory_profile_capacity_preflight",
)
MONOLITH_CUSTODY_SYMBOLS = (
    "_PROFILE_CAPACITY_RELATION_SQL",
    "_PROFILE_CAPACITY_INDEX_SQL",
    "_PROFILE_CAPACITY_TRIGGER_SQL",
    "_PROFILE_CAPACITY_NUMERIC_RELATION_SQL",
    "_profile_capacity_structural_indexes",
    "_profile_capacity_fingerprint_payloads",
)


def _discovered_capacity_submodules() -> tuple[str, ...]:
    """Discover every direct submodule in process.importers.provider_directory.capacity."""
    return tuple(
        sorted(
            f"{CAPACITY_PACKAGE_PREFIX}{module_info.name}"
            for module_info in pkgutil.iter_modules(capacity.__path__)
            if not module_info.ispkg
        )
    )


def _capacity_targets_from_node(node: ast.AST) -> list[str]:
    """Return raw submodule names imported from the capacity package by one AST node."""
    if isinstance(node, ast.Import):
        return [
            alias.name.removeprefix(CAPACITY_PACKAGE_PREFIX).split(".", 1)[0]
            for alias in node.names
            if alias.name.startswith(CAPACITY_PACKAGE_PREFIX)
        ]
    if not isinstance(node, ast.ImportFrom):
        return []
    if node.level > 0:
        return [node.module.split(".", 1)[0]] if node.module else [alias.name for alias in node.names]
    if node.module and node.module.startswith(CAPACITY_PACKAGE_PREFIX):
        return [node.module.removeprefix(CAPACITY_PACKAGE_PREFIX).split(".", 1)[0]]
    return []


def _extract_capacity_imports(module_file: Path, current_short_name: str) -> set[str]:
    """Collect intra-package capacity dependencies across absolute, relative, and plain imports."""
    tree = ast.parse(module_file.read_text(encoding="utf-8"))
    return {
        dep_module
        for node in ast.walk(tree)
        for dep_module in _capacity_targets_from_node(node)
        if dep_module and dep_module != current_short_name
    }


def test_capacity_imports_without_loading_monolith() -> None:
    """Importing the capacity package never transitively loads provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.capacity; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_capacity_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted capacity symbol preserves exact object identity on the monolith."""
    discovered_submodules = _discovered_capacity_submodules()
    assert discovered_submodules == EXPECTED_CAPACITY_SUBMODULES
    submodule_exports: set[str] = set()
    for module_name in discovered_submodules:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(capacity, symbol_name) is getattr(module, symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(capacity.__all__) == submodule_exports
    assert len(capacity.__all__) == EXPECTED_CAPACITY_EXPORT_COUNT
    for required_symbol in REQUIRED_CAPACITY_SYMBOLS:
        assert required_symbol in submodule_exports
    assert importer._PROFILE_CAPACITY_MUTATION_WINDOW is capacity._PROFILE_CAPACITY_MUTATION_WINDOW


def test_package_root_exposes_capacity_subpackage() -> None:
    """Top-level importer package exposes the capacity subpackage."""
    pkg = importlib.import_module("process.importers.provider_directory")
    assert pkg.capacity is capacity
    assert "capacity" in pkg.__all__


def test_capacity_submodules_form_acyclic_import_graph() -> None:
    """Intra-package static imports among capacity submodules contain zero cycles."""
    edges: dict[str, set[str]] = {}
    for module_name in _discovered_capacity_submodules():
        short_name = module_name.removeprefix(CAPACITY_PACKAGE_PREFIX)
        module = importlib.import_module(module_name)
        assert module.__file__ is not None
        edges[short_name] = _extract_capacity_imports(Path(module.__file__), short_name)

    visit_state: dict[str, int] = {}

    def _visit(node_name: str) -> None:
        visit_state[node_name] = 1
        for dependency_name in sorted(edges[node_name]):
            assert visit_state.get(dependency_name) != 1, f"cyclic import detected: {node_name} -> {dependency_name}"
            if visit_state.get(dependency_name, 0) == 0:
                _visit(dependency_name)
        visit_state[node_name] = 2

    for mod_name in sorted(edges):
        if visit_state.get(mod_name, 0) == 0:
            _visit(mod_name)


def test_grandfathered_custody_symbols_remain_on_monolith() -> None:
    """Grandfathered custody helpers and SQL templates remain defined on process.provider_directory_fhir."""
    for symbol_name in MONOLITH_CUSTODY_SYMBOLS:
        assert hasattr(importer, symbol_name)
        assert symbol_name not in capacity.__all__
    assert importer._profile_capacity_structural_indexes.__module__ == "process.provider_directory_fhir"
    assert importer._profile_capacity_fingerprint_payloads.__module__ == "process.provider_directory_fhir"


@pytest.mark.asyncio
async def test_capacity_catalog_honors_monolith_custody_and_db_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Catalog queries honor monolith db overrides and resolve monolith-hosted SQL templates."""
    executed_queries: list[str] = []

    async def fake_all(sql: str, **kwargs: Any) -> list[dict[str, Any]]:
        executed_queries.append(sql)
        return []

    monkeypatch.setattr(importer, "db", SimpleNamespace(all=fake_all))
    monkeypatch.setattr(importer, "_PROFILE_CAPACITY_INDEX_SQL", "SELECT 'patched_index_sql';")
    monkeypatch.setattr(importer, "_PROFILE_CAPACITY_TRIGGER_SQL", "SELECT 'patched_trigger_sql';")

    attributes, indexes, constraints, triggers = await importer._profile_capacity_relation_catalog([101])
    assert (attributes, indexes, constraints, triggers) == ([], [], [], [])
    assert executed_queries[1] == "SELECT 'patched_index_sql';"
    assert executed_queries[3] == "SELECT 'patched_trigger_sql';"


@pytest.mark.asyncio
async def test_capacity_observation_wave_honors_monolith_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Wave observation honors monolith overrides and preserves pre-wave call signature."""
    emitted_records: list[tuple[Any, ...]] = []
    sampler_calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    clock_ticks = iter([10.0, 12.5])

    async def fake_sampler(*args: Any, **kwargs: Any) -> dict[str, Any]:
        sampler_calls.append((args, kwargs))
        return {"wal_lsn": "0/1"} if len(sampler_calls) == 1 else {"wal_lsn": "0/2"}

    monkeypatch.setattr(importer, "DEFAULT_PROFILE_CLONE_CAPACITY_OBSERVATION_ENABLED", True)
    monkeypatch.setattr(importer, "time", SimpleNamespace(monotonic=lambda: next(clock_ticks)))
    monkeypatch.setattr(importer, "_profile_capacity_observation_sample", fake_sampler)
    monkeypatch.setattr(importer, "_emit_profile_capacity_observation", lambda *args: emitted_records.append(args))

    async with importer._observe_profile_capacity_wave(
        "evidence",
        {"stage": "mrf.stage_tbl"},
        coordinate_by_field={"wave": 1},
    ):
        assert emitted_records == []

    assert sampler_calls == [
        (({"stage": "mrf.stage_tbl"},), {}),
        (({"stage": "mrf.stage_tbl"},), {"wal_start_lsn": "0/1"}),
    ]
    assert len(emitted_records) == 1
    phase, coords, before, after, elapsed, failure, obs_failure, target_actuals = emitted_records[0]
    assert (phase, coords, before, after, elapsed, failure, obs_failure, target_actuals) == (
        "evidence",
        {"wave": 1},
        {"wal_lsn": "0/1"},
        {"wal_lsn": "0/2"},
        2.5,
        None,
        None,
        None,
    )


@pytest.mark.asyncio
async def test_capacity_observation_wave_handles_malformed_before_sample_passively(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing wal_lsn in pre-wave sample never fails the wrapped write and still emits observation."""
    emitted_records: list[tuple[Any, ...]] = []
    clock_ticks = iter([5.0, 6.0])

    monkeypatch.setattr(importer, "DEFAULT_PROFILE_CLONE_CAPACITY_OBSERVATION_ENABLED", True)
    monkeypatch.setattr(importer, "time", SimpleNamespace(monotonic=lambda: next(clock_ticks)))
    monkeypatch.setattr(importer, "_profile_capacity_observation_sample", AsyncMock(return_value={}))
    monkeypatch.setattr(importer, "_emit_profile_capacity_observation", lambda *args: emitted_records.append(args))

    is_write_completed = False
    async with importer._observe_profile_capacity_wave(
        "compact",
        {"stage": "mrf.stage_tbl"},
        coordinate_by_field={"wave": 2},
    ):
        is_write_completed = True

    assert is_write_completed is True
    assert len(emitted_records) == 1
    _, _, before, after, _, failure, obs_failure, _ = emitted_records[0]
    assert before == {}
    assert after is None
    assert failure is None
    assert isinstance(obs_failure, KeyError)


@pytest.mark.asyncio
async def test_capacity_model_constant_and_constructor_monolith_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Extracted capacity functions honor monolith overrides for models, constants, and constructors."""
    executed_statements: list[str] = []

    async def fake_status(sql: str, **kwargs: Any) -> str:
        executed_statements.append(sql)
        return "INSERT 0 1"

    monkeypatch.setattr(importer, "db", SimpleNamespace(status=fake_status))
    monkeypatch.setattr(
        importer,
        "ProviderDirectoryProfileCapacityLeaseConsumption",
        SimpleNamespace(__tablename__="custom_consumption_ledger"),
    )
    await importer._consume_provider_directory_profile_capacity_lease(
        schema="mrf",
        values_by_name={"attestation_id": "att-1"},
    )
    assert '"mrf"."custom_consumption_ledger"' in executed_statements[0]

    monkeypatch.setattr(importer, "UHC_RETAINED_SOURCE_ID", "custom-retained-source")
    monkeypatch.setattr(
        importer.profile_artifact,
        "configured_dataset_scoped_profile_source_ids",
        lambda: (),
    )
    serving_state: Any = SimpleNamespace(
        profile_schema_version=importer.profile_artifact.PROFILE_SCHEMA_VERSION,
        profile_strategy_version="source-fact-role32-npi5m-v1",
        source_vector=(("custom-retained-source", "ds-1"),),
        source_context_vector=(("custom-retained-source", "ctx-1"),),
        profile_as_of="2026-12-31",
    )
    refresh_sources, removed_sources = importer._provider_directory_profile_delta_sources(
        serving_state,
        (("custom-retained-source", "ds-1"),),
        (("custom-retained-source", "ctx-1"),),
    )
    assert refresh_sources == ("custom-retained-source",)
    assert removed_sources == ()

    sentinel_state = SimpleNamespace(marker="custom-checkpoint-state")
    monkeypatch.setattr(importer, "_ProviderDirectoryProfileBuildCheckpointState", lambda **kwargs: sentinel_state)
    assert importer._provider_directory_profile_checkpoint_state({}) is sentinel_state


def test_cms_address_mapping_digest_binds_all_capacity_modules() -> None:
    """Every extracted capacity module is registered in provider_directory_cms_address._MODULES."""
    digest_bound_modules = (
        "process.importers.provider_directory.capacity",
        *_discovered_capacity_submodules(),
    )
    for module_name in digest_bound_modules:
        assert module_name in cms_address._MODULES

    baseline_standard = cms_address._mapping_digest(registry_source=False)
    baseline_registry = cms_address._mapping_digest(registry_source=True)
    assert baseline_standard != baseline_registry

    original_read_bytes = cms_address.Path.read_bytes
    for module_name in digest_bound_modules:
        target_path = importlib.import_module(module_name).__file__
        assert target_path is not None

        def _mutated_read_bytes(
            path_obj: Any,
            *,
            _target: str = target_path,
            _orig: Any = original_read_bytes,
        ) -> bytes:
            raw = _orig(path_obj)
            return raw + b"\n# capacity-digest-probe\n" if str(path_obj) == _target else raw

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(cms_address.Path, "read_bytes", _mutated_read_bytes)
            assert cms_address._mapping_digest(registry_source=False) != baseline_standard
            assert cms_address._mapping_digest(registry_source=True) != baseline_registry
