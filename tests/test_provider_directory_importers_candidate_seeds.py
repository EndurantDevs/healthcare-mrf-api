# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory candidate_seeds extraction."""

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
from process.importers.provider_directory import candidate_seeds

importer = importlib.import_module("process.provider_directory_fhir")

CANDIDATE_SEEDS_PACKAGE = "process.importers.provider_directory.candidate_seeds"
CANDIDATE_SEEDS_PACKAGE_PREFIX = f"{CANDIDATE_SEEDS_PACKAGE}."
EXPECTED_CANDIDATE_SEEDS_SUBMODULES = (
    "process.importers.provider_directory.candidate_seeds.catalog_parsers",
    "process.importers.provider_directory.candidate_seeds.cms_sma",
    "process.importers.provider_directory.candidate_seeds.contact_backfill",
    "process.importers.provider_directory.candidate_seeds.copy_upsert",
    "process.importers.provider_directory.candidate_seeds.resource_rows",
    "process.importers.provider_directory.candidate_seeds.reviewed_seeds",
    "process.importers.provider_directory.candidate_seeds.seed_loader",
    "process.importers.provider_directory.candidate_seeds.seed_utils",
    "process.importers.provider_directory.candidate_seeds.stale_builds",
    "process.importers.provider_directory.candidate_seeds.upsert_expressions",
)
EXPECTED_CANDIDATE_SEEDS_EXPORT_COUNT = 126
REQUIRED_CANDIDATE_SEEDS_SYMBOLS = (
    "PROVIDER_DIRECTORY_LOCATION_ADDRESS_KEY_INPUT_COLUMNS",
    "PROVIDER_DIRECTORY_RUN_METADATA_COLUMNS",
    "PROVIDER_DIRECTORY_SOURCE_PROBE_STATE_COLUMNS",
    "_PROFILE_BUCKET_INDEX_IDENTITY_SQL",
    "_ReviewedCandidateSeed",
    "_cms_sma_columns",
    "_cms_sma_seed_rows",
    "_copy_upsert_rows",
    "_copy_upsert_select_sql",
    "_dedupe_source_rows",
    "_reap_stale_provider_directory_profile_builds",
    "_reviewed_candidate_metadata",
    "_reviewed_provider_directory_candidate_seed_rows",
    "_seed_rows_from_supplemental_catalogs",
    "_upsert_normalized_rows",
    "_upsert_rows",
    "backfill_provider_directory_canonical_resources",
    "backfill_provider_directory_location_contacts",
    "materialize_provider_directory_dataset_fhir_resource",
    "provider_directory_location_contact_backfill_sql",
)


def _discovered_candidate_seeds_submodules() -> tuple[str, ...]:
    """Discover every direct submodule in process.importers.provider_directory.candidate_seeds."""
    return tuple(
        sorted(
            f"{CANDIDATE_SEEDS_PACKAGE_PREFIX}{module_info.name}"
            for module_info in pkgutil.iter_modules(candidate_seeds.__path__)
            if not module_info.ispkg
        )
    )


def _candidate_seed_targets_from_node(node: ast.AST, known_submodules: set[str]) -> list[str]:
    """Return submodule names imported from candidate_seeds by one AST node."""
    if isinstance(node, ast.Import):
        return [
            alias.name.removeprefix(CANDIDATE_SEEDS_PACKAGE_PREFIX).split(".", 1)[0]
            for alias in node.names
            if alias.name.startswith(CANDIDATE_SEEDS_PACKAGE_PREFIX)
        ]
    if not isinstance(node, ast.ImportFrom):
        return []
    if node.level > 0:
        if node.module:
            return [node.module.split(".", 1)[0]]
        return [alias.name for alias in node.names if alias.name in known_submodules]
    if node.module == CANDIDATE_SEEDS_PACKAGE:
        return [alias.name for alias in node.names if alias.name in known_submodules]
    if node.module and node.module.startswith(CANDIDATE_SEEDS_PACKAGE_PREFIX):
        return [node.module.removeprefix(CANDIDATE_SEEDS_PACKAGE_PREFIX).split(".", 1)[0]]
    return []


def _extract_candidate_seeds_imports(
    module_file: Path,
    current_short_name: str,
    known_submodules: set[str],
) -> set[str]:
    """Collect intra-package candidate_seeds dependencies across all import syntaxes."""
    tree = ast.parse(module_file.read_text(encoding="utf-8"))
    return {
        dep_module
        for node in ast.walk(tree)
        for dep_module in _candidate_seed_targets_from_node(node, known_submodules)
        if dep_module and dep_module != current_short_name
    }


def test_candidate_seeds_imports_without_loading_monolith() -> None:
    """Importing candidate_seeds never transitively loads process.provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.candidate_seeds; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_candidate_seeds_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted candidate_seeds symbol preserves exact object identity on the monolith."""
    discovered_submodules = _discovered_candidate_seeds_submodules()
    assert discovered_submodules == EXPECTED_CANDIDATE_SEEDS_SUBMODULES
    submodule_exports: set[str] = set()
    for module_name in discovered_submodules:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(candidate_seeds, symbol_name) is getattr(module, symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(candidate_seeds.__all__) == submodule_exports
    assert len(candidate_seeds.__all__) == EXPECTED_CANDIDATE_SEEDS_EXPORT_COUNT
    for required_symbol in REQUIRED_CANDIDATE_SEEDS_SYMBOLS:
        assert required_symbol in submodule_exports


def test_package_root_exposes_candidate_seeds_subpackage() -> None:
    """Top-level importer package exposes the candidate_seeds subpackage."""
    pkg = importlib.import_module("process.importers.provider_directory")
    assert pkg.candidate_seeds is candidate_seeds
    assert "candidate_seeds" in pkg.__all__


def test_candidate_seeds_submodules_form_acyclic_import_graph() -> None:
    """Intra-package static imports among candidate_seeds submodules contain zero cycles."""
    discovered_submodules = _discovered_candidate_seeds_submodules()
    known_submodules = {
        module_name.removeprefix(CANDIDATE_SEEDS_PACKAGE_PREFIX) for module_name in discovered_submodules
    }
    edges: dict[str, set[str]] = {}
    for module_name in discovered_submodules:
        short_name = module_name.removeprefix(CANDIDATE_SEEDS_PACKAGE_PREFIX)
        module = importlib.import_module(module_name)
        assert module.__file__ is not None
        edges[short_name] = _extract_candidate_seeds_imports(Path(module.__file__), short_name, known_submodules)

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


def test_reviewed_candidate_seed_rows_honor_monolith_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reviewed candidate seed catalog builder honors monolith constant and row-builder overrides."""
    monkeypatch.setattr(importer, "IOWA_MEDICAID_PROVIDER_DIRECTORY_BASE", "https://example.invalid/iowa")
    seen_seed_ids: list[str] = []
    original_row_builder = importer._reviewed_candidate_row

    def _spy_row_builder(seed: Any) -> dict[str, Any]:
        seen_seed_ids.append(seed.row_id)
        return original_row_builder(seed)

    monkeypatch.setattr(importer, "_reviewed_candidate_row", _spy_row_builder)
    rows_matching_iowa = importer._reviewed_provider_directory_candidate_seed_rows(source_query="iowa")
    assert len(rows_matching_iowa) == 1
    assert rows_matching_iowa[0]["api_base"] == "https://example.invalid/iowa"
    assert rows_matching_iowa[0]["id"] == "cms-sma-iowa-reviewed-candidate"
    assert "cms-sma-iowa-reviewed-candidate" in seen_seed_ids


@pytest.mark.asyncio
async def test_reap_stale_profile_builds_honors_monolith_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Decomposed stale profile build reaper honors monolith overrides under admission."""
    monkeypatch.setattr(importer, "_provider_directory_profile_checkpoint_ref", lambda schema: f'"{schema}"."ckpt"')
    monkeypatch.setattr(importer, "_provider_directory_profile_capacity_admission", lambda: object())
    monkeypatch.setattr(
        importer,
        "db",
        SimpleNamespace(all=AsyncMock(return_value=[{"build_id": "stale-1", "last_error": "no marker"}])),
    )
    with pytest.raises(RuntimeError, match="stale_build_present_during_capacity_admission"):
        await importer._reap_stale_provider_directory_profile_builds("mrf", current_build_id="curr-1")


@pytest.mark.asyncio
async def test_reap_stale_profile_builds_non_admission_reaps_stage_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    """Non-admission reaping drops locked stage tables and deletes the superseded checkpoint."""
    executed_statuses: list[str] = []

    class _FakeTransaction:
        async def __aenter__(self) -> None:
            return None

        async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
            return None

    async def _fake_status(sql: str, **_kwargs: Any) -> str:
        executed_statuses.append(sql)
        return "DELETE 1" if sql.startswith("DELETE") else "OK"

    checkpoint_payload = {
        "build_id": "stale-2",
        "evidence_stage": "ev_stage",
        "profile_stage": "prof_stage",
        "affected_npi_stage": None,
        "resume_lineage_hash": "lineage-abc",
        "owner_run_id": 7,
        "last_error": None,
    }
    fake_db = SimpleNamespace(
        all=AsyncMock(return_value=[{"build_id": "stale-2"}]),
        first=AsyncMock(return_value=checkpoint_payload),
        status=_fake_status,
        transaction=lambda: _FakeTransaction(),
    )
    monkeypatch.setattr(importer, "db", fake_db)
    monkeypatch.setattr(importer, "_provider_directory_profile_checkpoint_ref", lambda schema: f'"{schema}"."ckpt"')
    monkeypatch.setattr(importer, "_provider_directory_profile_capacity_admission", lambda: None)
    monkeypatch.setattr(
        importer, "_validated_profile_checkpoint_stage_names", lambda _row: ("ev_stage", "prof_stage", None)
    )
    monkeypatch.setattr(importer, "_assert_profile_capacity_build_unconsumed", AsyncMock())
    monkeypatch.setattr(
        importer, "_provider_directory_profile_stage_relation_identity", AsyncMock(return_value=(1, "r", "p"))
    )
    monkeypatch.setattr(importer, "_provider_directory_profile_stage_layout", AsyncMock())

    reaped = await importer._reap_stale_provider_directory_profile_builds("mrf", current_build_id="curr-2")
    assert reaped == 1
    assert any("LOCK TABLE" in stmt for stmt in executed_statuses)
    assert any("DROP TABLE" in stmt for stmt in executed_statuses)
    assert any(stmt.startswith("DELETE FROM") for stmt in executed_statuses)


@pytest.mark.asyncio
async def test_copy_upsert_connection_honors_connection_proxy_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """_copy_upsert_connection wraps transaction connections via monolith ConnectionProxy."""
    captured_args: list[tuple[Any, Any, Any]] = []

    def _fake_proxy(database: Any, conn: Any, raw_conn: Any) -> dict[str, Any]:
        captured_args.append((database, conn, raw_conn))
        return {"proxy": True}

    fake_db = object()
    fake_raw_conn = object()
    fake_tx_conn = SimpleNamespace(get_raw_connection=AsyncMock(return_value=fake_raw_conn))
    fake_tx_session = SimpleNamespace(connection=AsyncMock(return_value=fake_tx_conn))
    monkeypatch.setattr(importer, "db", fake_db)
    monkeypatch.setattr(importer, "ConnectionProxy", _fake_proxy)

    async with importer._copy_upsert_connection(fake_tx_session) as yielded_conn:
        assert yielded_conn == {"proxy": True}
    assert captured_args == [(fake_db, fake_tx_conn, fake_raw_conn)]


def test_blocker_seed_rows_honors_support_doc_error_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """_provider_directory_blocker_seed_rows catches monolith SupportDocumentationError overrides."""

    class _CustomSupportError(Exception):
        """Synthetic documentation error for override verification."""

    monkeypatch.setattr(importer, "SupportDocumentationError", _CustomSupportError)
    monkeypatch.setattr(
        importer,
        "PROVIDER_DIRECTORY_BLOCKER_REGISTRY_PATH",
        SimpleNamespace(read_text=lambda encoding="utf-8": "{}"),
    )
    monkeypatch.setattr(
        importer,
        "validate_blocker_registry",
        lambda _payload: (_ for _ in ()).throw(_CustomSupportError("invalid")),
    )
    with pytest.raises(RuntimeError, match="blocker registry is invalid"):
        importer._provider_directory_blocker_seed_rows()


def test_effective_update_sql_resolves_models_lazily_and_honors_sql_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_effective_update_sql preserves lazy branch-order lookup and SQLAlchemy primitive overrides."""

    class _SentinelModel:
        @property
        def __tablename__(self) -> str:
            raise AssertionError("later model must not be resolved for earlier canonical branch")

    fake_table = SimpleNamespace(name=importer.ProviderDirectoryCanonicalResource.__tablename__)
    monkeypatch.setattr(importer, "ProviderDirectoryAPIEndpoint", _SentinelModel())
    monkeypatch.setattr(importer, "ProviderDirectorySource", _SentinelModel())
    sql = importer._effective_update_sql(
        fake_table,
        "payload_json",
        target_prefix="target_tbl",
        incoming_prefix="EXCLUDED",
    )
    assert 'CASE WHEN EXCLUDED."payload_json" IS NOT NULL' in sql

    captured_or_calls: list[tuple[Any, ...]] = []
    monkeypatch.setattr(importer, "or_", lambda *args: captured_or_calls.append(args) or "or_result")
    monkeypatch.setattr(importer, "case", lambda *args, **kwargs: ("case_result", args, kwargs))
    fake_col = SimpleNamespace(is_distinct_from=lambda other: ("distinct", other), isnot=lambda other: ("isnot", other))
    fake_cols = SimpleNamespace(
        first_line=fake_col,
        second_line=fake_col,
        city_name=fake_col,
        state_name=fake_col,
        state_code=fake_col,
        postal_code=fake_col,
        country_code=fake_col,
        address_key=fake_col,
    )
    update_expression = importer._location_address_key_update_expression(SimpleNamespace(c=fake_cols), fake_cols)
    assert update_expression[0] == "case_result"
    assert len(captured_or_calls) == 1


def test_cms_address_mapping_digest_binds_all_candidate_seeds_modules() -> None:
    """Every extracted candidate_seeds module is registered in provider_directory_cms_address._MODULES."""
    digest_bound_modules = (
        "process.importers.provider_directory.candidate_seeds",
        *_discovered_candidate_seeds_submodules(),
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
            return raw + b"\n# candidate-seeds-digest-probe\n" if str(path_obj) == _target else raw

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(cms_address.Path, "read_bytes", _mutated_read_bytes)
            assert cms_address._mapping_digest(registry_source=False) != baseline_standard
            assert cms_address._mapping_digest(registry_source=True) != baseline_registry
