# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory artifact_sql extraction."""

from __future__ import annotations

import ast
import importlib
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import artifact_sql

importer = importlib.import_module("process.provider_directory_fhir")

ARTIFACT_SQL_SUBMODULES = (
    "process.importers.provider_directory.artifact_sql.baseline_proof_sql",
    "process.importers.provider_directory.artifact_sql.candidate_universe_sql",
    "process.importers.provider_directory.artifact_sql.content_proof_sql",
    "process.importers.provider_directory.artifact_sql.corroboration_sql",
    "process.importers.provider_directory.artifact_sql.dataset_options_sql",
    "process.importers.provider_directory.artifact_sql.eligibility_sql",
    "process.importers.provider_directory.artifact_sql.fence_dataset_sql",
    "process.importers.provider_directory.artifact_sql.location_sql",
    "process.importers.provider_directory.artifact_sql.publication_sql",
    "process.importers.provider_directory.artifact_sql.receipt_normalization",
    "process.importers.provider_directory.artifact_sql.resource_projection_sql",
    "process.importers.provider_directory.artifact_sql.selection_projection_sql",
    "process.importers.provider_directory.artifact_sql.source_contract_sql",
    "process.importers.provider_directory.artifact_sql.subset_proof_sql",
)

DIGEST_BOUND_ARTIFACT_SQL_MODULES = (
    "process.importers.provider_directory.artifact_sql",
    *ARTIFACT_SQL_SUBMODULES,
)


def test_artifact_sql_imports_without_loading_monolith() -> None:
    """Importing the artifact_sql package never transitively loads provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.artifact_sql; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_artifact_sql_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted artifact_sql symbol keeps exact object identity on the monolith."""
    submodule_exports: set[str] = set()
    for module_name in ARTIFACT_SQL_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(artifact_sql, symbol_name) is getattr(module, symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(artifact_sql.__all__) == submodule_exports
    assert (
        importer.provider_directory_location_address_key_batch_sql is importer.provider_directory_address_key_batch_sql
    )


def test_package_root_exposes_artifact_sql() -> None:
    """Top-level importer package exports artifact_sql."""
    pkg = importlib.import_module("process.importers.provider_directory")
    assert pkg.artifact_sql is artifact_sql
    assert "artifact_sql" in pkg.__all__


def test_artifact_sql_submodules_are_acyclic() -> None:
    """Static imports among artifact_sql submodules form a strict DAG."""
    prefix = "process.importers.provider_directory.artifact_sql."
    deps_by_module: dict[str, set[str]] = {}
    for module_name in ARTIFACT_SQL_SUBMODULES:
        module = importlib.import_module(module_name)
        assert module.__file__ is not None
        tree = ast.parse(Path(module.__file__).read_text(encoding="utf-8"))
        edges: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith(prefix):
                edges.add(node.module)
        deps_by_module[module_name] = edges

    state_by_module: dict[str, int] = {}

    def _visit(node_name: str, stack: list[str]) -> None:
        state_by_module[node_name] = 1
        for dep in deps_by_module.get(node_name, ()):
            assert state_by_module.get(dep) != 1, f"Import cycle detected: {stack + [dep]}"
            if state_by_module.get(dep, 0) == 0:
                _visit(dep, stack + [dep])
        state_by_module[node_name] = 2

    for module_name in ARTIFACT_SQL_SUBMODULES:
        if state_by_module.get(module_name, 0) == 0:
            _visit(module_name, [module_name])


def test_artifact_sql_honors_monolith_overrides_for_eligibility_and_options(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Extracted SQL builders honor monkeypatched sibling helpers and policy flags on the monolith."""
    monkeypatch.setattr(importer, "_artifact_campaign_is_active_sql", lambda metadata: f"CUSTOM_ACTIVE({metadata})")
    monkeypatch.setattr(importer, "_artifact_profile_absence_sql", lambda source_ref, metadata: "CUSTOM_ABSENCE")
    eligibility_sql = importer._artifact_reviewed_candidate_eligibility_sql("ds_ref", "src_ref")
    assert "CUSTOM_ACTIVE(dataset.publication_metadata_json::jsonb)" in eligibility_sql
    assert "CUSTOM_ABSENCE" in eligibility_sql

    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    monkeypatch.setattr(importer, "_artifact_bounded_publication_metadata_sql", lambda metadata: f"BOUNDED({metadata})")
    projection_sql = importer._artifact_dataset_option_projection_sql("meta_expr")
    assert "(BOUNDED(meta_expr)) AS publication_metadata_fields" in projection_sql
    assert "WHEN false THEN" in projection_sql


def test_artifact_sql_honors_monolith_overrides_for_fence_receipt_and_projection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fence SQL, receipt normalization, and resource projection honor monolith overrides."""
    monkeypatch.setattr(
        importer,
        "_artifact_fence_dataset_sql_parts",
        lambda dataset_ref, *, for_update: ("CUSTOM_SCOPE", "CUSTOM_CURR", "CUSTOM_LOCK"),
    )
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: True)
    fence_sql = importer._artifact_fence_dataset_rows_sql(for_update=True, dataset_schema="public")
    assert "CUSTOM_SCOPE" in fence_sql
    assert "CUSTOM_LOCK" in fence_sql

    sentinel_identity = importer._ArtifactContentProofIdentity(
        resource_hash_contract=importer.LEGACY_RESOURCE_HASH_CONTRACT,
        semantic_projection_as_of=None,
        proof_resource_scope=("Location",),
    )
    monkeypatch.setattr(importer, "_artifact_content_proof_identity", lambda *args, **kwargs: sentinel_identity)
    proof_identity = importer._artifact_normalized_receipt_proof_identity(
        {
            "content_proof_contract_id": importer.PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID,
            "content_proof_sha256": "a" * 64,
        },
        {importer.PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY: {"Location": 1}},
        ("Location",),
        "ds-1",
        {"Location": 1},
    )
    assert proof_identity is sentinel_identity

    monkeypatch.setattr(
        importer,
        "_provider_directory_artifact_payload_column_sql",
        lambda column, *args, **kwargs: f"CUSTOM_COL({column.name})",
    )
    select_sql = importer._provider_directory_artifact_resource_select_sql(
        importer.ProviderDirectoryLocation,
        "public",
    )
    assert "CUSTOM_COL(" in select_sql


def test_artifact_sql_honors_monolith_overrides_for_corroboration_and_publication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Corroboration and publication SQL builders honor monolith overrides and monolith_module."""
    captured_calls: list[tuple[Any, str | None]] = []

    def fake_corrob_select(module_obj: Any, db_schema: str | None = None, **kwargs: Any) -> str:
        captured_calls.append((module_obj, db_schema))
        return "SELECT 1"

    monkeypatch.setattr(importer.overlay_schema, "corroboration_select_sql", fake_corrob_select)
    assert importer.provider_directory_address_corroboration_select_sql("custom_schema") == "SELECT 1"
    assert captured_calls == [(importer, "custom_schema")]

    monkeypatch.setattr(importer, "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE", "custom_overlay_table")
    corrob_sql = importer.provider_directory_address_corroboration_sql("public")
    assert '"public"."custom_overlay_table"' in corrob_sql

    monkeypatch.setattr(importer, "_artifact_safe_publication_metadata_sql", lambda *args, **kwargs: "CUSTOM_SAFE_META")
    proof_sql = importer._legacy_publication_proof_sql(
        "public.ds_table", "dataset_network_plan", "dataset.dataset_id = :dataset_id"
    )
    assert "CUSTOM_SAFE_META" in proof_sql


def test_artifact_sql_honors_monolith_overrides_for_constants(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Patched contract constants on the monolith propagate into generated SQL and receipt validation."""
    monkeypatch.setattr(importer, "ADMISSION_LEGACY_SHARD_MAX_COUNT", 7)
    monkeypatch.setattr(importer, "ADMISSION_LEGACY_METADATA_MAX_BYTES", 17)
    assert "<= 7" in importer._artifact_legacy_metadata_is_bounded_sql("meta_expr")
    assert "> 17" in importer._artifact_safe_publication_metadata_sql()

    monkeypatch.setattr(importer, "REVIEWED_ROOT_POLICY_METADATA_KEY", "custom_reviewed_root_policy")
    absence_sql = importer._artifact_profile_absence_sql("public.src", "meta_expr")
    assert "custom_reviewed_root_policy" in absence_sql

    monkeypatch.setattr(importer, "PROVIDER_DIRECTORY_CONTENT_PROOF_CONTRACT_ID", "custom-proof-contract-v9")
    sentinel_identity = importer._ArtifactContentProofIdentity(
        resource_hash_contract=importer.LEGACY_RESOURCE_HASH_CONTRACT,
        semantic_projection_as_of=None,
        proof_resource_scope=("Location",),
    )
    monkeypatch.setattr(importer, "_artifact_content_proof_identity", lambda *args, **kwargs: sentinel_identity)
    accepted = importer._artifact_normalized_receipt_proof_identity(
        {
            "content_proof_contract_id": "custom-proof-contract-v9",
            "content_proof_sha256": "b" * 64,
        },
        {importer.PROVIDER_DIRECTORY_OUTCOME_RESOURCE_COUNTS_METADATA_KEY: {"Location": 1}},
        ("Location",),
        "ds-2",
        {"Location": 1},
    )
    assert accepted is sentinel_identity


def test_artifact_sql_honors_monolith_overrides_for_models_and_constructors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Patched ORM models, option constructors, and publication status propagate at runtime."""

    class _FakeDatasetModel:
        __tablename__ = "custom_endpoint_dataset"

    class _FakeSourceModel:
        __tablename__ = "custom_directory_source"

    monkeypatch.setattr(importer, "ProviderDirectoryEndpointDataset", _FakeDatasetModel)
    monkeypatch.setattr(importer, "ProviderDirectorySource", _FakeSourceModel)
    fence_sql = importer._artifact_fence_dataset_rows_sql(for_update=False, dataset_schema="public")
    assert '"public"."custom_endpoint_dataset"' in fence_sql
    assert f'"{importer._schema()}"."custom_directory_source"' in fence_sql

    constructed_options: list[dict[str, Any]] = []
    real_options = importer._ArtifactDatasetProjectionOptions

    def _recording_options(*args: Any, **kwargs: Any) -> Any:
        constructed_options.append(dict(kwargs))
        return real_options(*args, **kwargs)

    monkeypatch.setattr(importer, "_ArtifactDatasetProjectionOptions", _recording_options)
    importer._artifact_dataset_option_projection_parts(True)
    assert constructed_options

    monkeypatch.setattr(importer, "ENDPOINT_DATASET_PUBLISHED", "custom_published_status")
    cms_dataset = importer.ProviderDirectoryArtifactDataset(
        source_id="cms-npd",
        endpoint_id="ep-cms",
        dataset_id="ds-cms",
        evidence_run_id="run-cms",
        previous_dataset_id=None,
        dataset_hash="h-cms",
        status="custom_published_status",
        is_current=False,
        resource_count=1,
        selected_resources=("Location",),
        published_at="2026-12-31T00:00:00Z",
    )
    publish_sql, params_by_name = importer._artifact_dataset_publication_statement(cms_dataset)
    assert "cms_sealed_at" in publish_sql
    assert params_by_name["published_status"] == "custom_published_status"
    assert params_by_name["cms_sealed_at"] == "2026-12-31T00:00:00Z"


def test_cms_address_mapping_digest_binds_all_artifact_sql_modules() -> None:
    """Every extracted artifact_sql module is registered in provider_directory_cms_address._MODULES."""
    for module_name in DIGEST_BOUND_ARTIFACT_SQL_MODULES:
        assert module_name in cms_address._MODULES

    baseline_standard = cms_address._mapping_digest(registry_source=False)
    baseline_registry = cms_address._mapping_digest(registry_source=True)
    assert baseline_standard != baseline_registry

    original_read_bytes = cms_address.Path.read_bytes
    for module_name in DIGEST_BOUND_ARTIFACT_SQL_MODULES:
        target_path = importlib.import_module(module_name).__file__
        assert target_path is not None

        def _mutated_read_bytes(
            path_obj: Any,
            *,
            _target: str = target_path,
            _orig: Any = original_read_bytes,
        ) -> bytes:
            raw = _orig(path_obj)
            return raw + b"\n# artifact-sql-digest-probe\n" if str(path_obj) == _target else raw

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(cms_address.Path, "read_bytes", _mutated_read_bytes)
            assert cms_address._mapping_digest(registry_source=False) != baseline_standard
            assert cms_address._mapping_digest(registry_source=True) != baseline_registry
