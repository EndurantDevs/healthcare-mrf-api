# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory ingestion and projection extraction."""

from __future__ import annotations

import importlib
import inspect
import subprocess
import sys
from typing import Any

import pytest

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import ingestion, projection

importer = importlib.import_module("process.provider_directory_fhir")

INGESTION_SUBMODULES = (
    "process.importers.provider_directory.ingestion.alohr_stream",
    "process.importers.provider_directory.ingestion.checkpoints",
    "process.importers.provider_directory.ingestion.dataset_candidates",
    "process.importers.provider_directory.ingestion.dataset_network_plan",
    "process.importers.provider_directory.ingestion.dataset_preparation",
    "process.importers.provider_directory.ingestion.dataset_proof",
    "process.importers.provider_directory.ingestion.dataset_storage",
    "process.importers.provider_directory.ingestion.dataset_validation",
    "process.importers.provider_directory.ingestion.group_import",
    "process.importers.provider_directory.ingestion.resource_import",
    "process.importers.provider_directory.ingestion.resource_import_models",
    "process.importers.provider_directory.ingestion.scan_runner",
    "process.importers.provider_directory.ingestion.source_group_prep",
)

PROJECTION_SUBMODULES = (
    "process.importers.provider_directory.projection.affected_npi",
    "process.importers.provider_directory.projection.bucket_index",
    "process.importers.provider_directory.projection.compact_batch",
    "process.importers.provider_directory.projection.compact_stage",
    "process.importers.provider_directory.projection.evidence_batch",
    "process.importers.provider_directory.projection.evidence_stage",
    "process.importers.provider_directory.projection.profile_publish",
)

DIGEST_BOUND_INGESTION_AND_PROJECTION_MODULES = (
    "process.importers.provider_directory.ingestion",
    *INGESTION_SUBMODULES,
    "process.importers.provider_directory.projection",
    *PROJECTION_SUBMODULES,
)

INTERNAL_INGESTION_EXPORTS = frozenset(
    {
        "_GroupImportState",
        "_ResourceImportState",
        "_clear_partial_progress",
        "_make_stage2_callback",
        "_maybe_report_partial_progress",
        "_merge_counts",
        "_merge_resource_stats",
        "_merge_retry_not_before",
        "_report_import_progress",
        "_validate_import_request",
        "import_one_group",
        "import_resources",
    }
)

EXPECTED_IMPORT_RESOURCES_PARAMS: tuple[tuple[str, object], ...] = (
    ("source_records", inspect.Parameter.empty),
    ("resources", inspect.Parameter.empty),
    ("per_resource_limit", inspect.Parameter.empty),
    ("page_limit", inspect.Parameter.empty),
    ("page_count", inspect.Parameter.empty),
    ("timeout", inspect.Parameter.empty),
    ("run_id", inspect.Parameter.empty),
    ("linked_resource_limit", 0),
    ("linked_resource_concurrency", 5),
    ("linked_resource_deadline_seconds", 0),
    ("resource_deadline_seconds", 0),
    ("linked_counts", None),
    ("resource_fetch_stats", None),
    ("source_candidate_handoffs", None),
    ("resource_completion", None),
    ("resource_retry_not_before", None),
    ("stale_counts", None),
    ("stale_cleanup", False),
    ("stream_batch_size", 0),
    ("source_concurrency", 1),
    ("resource_scan_concurrency", 1),
    ("bulk_export", False),
    ("bulk_export_max_pending_seconds", importer.DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS),
    ("cancel_ctx", None),
    ("cancel_task", None),
    ("progress_callback", None),
    ("preserve_seen_stage", False),
    ("is_pagination_checkpointing_enabled", False),
    ("defer_typed_materialization", False),
    ("retry_of_run_id", None),
    ("pagination_root_run_id", None),
    ("pagination_resume_required", None),
    ("provider_directory_endpoint_scope", None),
    ("require_complete_resources", False),
    ("restart_expired_current_census_slice", True),
    ("allow_retained_pagination_reset", True),
    ("import_completion", None),
)


def test_ingestion_and_projection_import_without_loading_monolith() -> None:
    """Importing ingestion and projection packages never transitively loads provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.ingestion, "
                "process.importers.provider_directory.projection; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_ingestion_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted ingestion symbol keeps exact object identity on the monolith."""
    submodule_exports: set[str] = set()
    for module_name in INGESTION_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(ingestion, symbol_name) is getattr(module, symbol_name)
            if symbol_name not in INTERNAL_INGESTION_EXPORTS:
                assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
                assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(ingestion.__all__) == submodule_exports


def test_projection_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted projection symbol keeps exact object identity on the monolith."""
    submodule_exports: set[str] = set()
    for module_name in PROJECTION_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(projection, symbol_name) is getattr(module, symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(projection.__all__) == submodule_exports


def test_import_resources_signature_contract() -> None:
    """The thin monolith shim preserves the exact 37-parameter _import_resources signature."""
    sig = inspect.signature(importer._import_resources)
    actual_params = tuple((name, param.default) for name, param in sig.parameters.items())
    assert actual_params == EXPECTED_IMPORT_RESOURCES_PARAMS
    positional_names = [
        name
        for name, param in sig.parameters.items()
        if param.kind in {inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD}
    ]
    assert positional_names == ["source_records"]


@pytest.mark.asyncio
async def test_import_resources_honors_deferred_validation_and_empty_sources() -> None:
    """Extracted _import_resources preserves deferred mode validation and empty source counts."""
    with pytest.raises(ValueError, match="provider_directory_deferred_typed_materialization_checkpoint_required"):
        await importer._import_resources(
            [],
            resources=["Practitioner"],
            per_resource_limit=0,
            page_limit=0,
            page_count=10,
            timeout=5,
            run_id="run-1",
            defer_typed_materialization=True,
            is_pagination_checkpointing_enabled=False,
        )
    counts = await importer._import_resources(
        [],
        resources=["Practitioner", "Location"],
        per_resource_limit=0,
        page_limit=0,
        page_count=10,
        timeout=5,
        run_id="run-1",
    )
    assert counts == {"Practitioner": 0, "Location": 0}


@pytest.mark.asyncio
async def test_populate_compact_stage_honors_batch_size_validation_and_db_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Decomposed compact stage validates npi_batch_size and honors monolith db patches."""
    executed_statements: list[str] = []

    async def fake_status(statement: str, **_kwargs: Any) -> str:
        executed_statements.append(statement)
        return "INSERT 0 0"

    build = importer._ProviderDirectoryProfileBuild(
        schema="public",
        build_id="build-1",
        generation_id="gen-1",
        evidence_stage="ev_stage",
        profile_stage="prof_stage",
        affected_npi_stage=None,
        source_ids=("src-1",),
        retained_source_ids=(),
        removed_source_ids=(),
        dataset_ids=("ds-1",),
        named_datasets=(),
        profile_as_of="2026-01-01T00:00:00Z",
        materialization_mode="full_swap",
    )
    with pytest.raises(ValueError, match="profile NPI batch size must be positive"):
        await importer._populate_provider_directory_profile_compact_stage(
            build,
            has_existing_artifacts=False,
            npi_batch_size=0,
        )
    monkeypatch.setattr(importer.db, "status", fake_status)
    monkeypatch.setattr(importer, "_provider_directory_profile_capacity_admission", lambda: None)
    monkeypatch.setattr(importer, "_provider_directory_profile_capacity_status", fake_status)
    await importer._populate_provider_directory_profile_compact_stage(build, has_existing_artifacts=False)
    assert any("ANALYZE" in stmt for stmt in executed_statements)


@pytest.mark.parametrize("registry_source", (False, True))
@pytest.mark.parametrize("module_name", DIGEST_BOUND_INGESTION_AND_PROJECTION_MODULES)
def test_cms_mapper_digest_binds_ingestion_and_projection_modules(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str,
    registry_source: bool,
) -> None:
    """Mutating any extracted ingestion or projection module invalidates both CMS mapper digests."""
    original_digest = cms_address._mapping_digest(registry_source=registry_source)
    module_file = importlib.import_module(module_name).__file__
    assert module_file is not None
    target_path = cms_address.Path(module_file)
    original_read_bytes = cms_address.Path.read_bytes

    def mutated_read_bytes(path: cms_address.Path) -> bytes:
        raw_bytes = original_read_bytes(path)
        return raw_bytes + b"\n# mutated ingestion/projection submodule\n" if path == target_path else raw_bytes

    monkeypatch.setattr(cms_address.Path, "read_bytes", mutated_read_bytes)
    assert cms_address._mapping_digest(registry_source=registry_source) != original_digest


def test_package_root_preserves_command_option_reexports() -> None:
    """Package root retains ProviderDirectoryFhirCommandOptions and bind_command_signature."""
    from process.importers.provider_directory import (
        ProviderDirectoryFhirCommandOptions,
        bind_command_signature,
    )
    from process.importers.provider_directory import options as options_pkg

    assert ProviderDirectoryFhirCommandOptions is options_pkg.ProviderDirectoryFhirCommandOptions
    assert bind_command_signature is options_pkg.bind_command_signature


@pytest.mark.asyncio
async def test_import_resources_propagates_overridden_cancel_and_cleans_seen_stage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Patched ImportCancelledError propagates out of multi-group imports and seen stage drops."""

    class CustomCancelledError(Exception):
        pass

    dropped_stages: list[str] = []

    async def fake_ensure_seen(_run_id: str | None) -> str:
        return "tmp_seen_stage"

    async def fake_drop_seen(stage_name: str) -> None:
        dropped_stages.append(stage_name)

    def raise_custom_cancel(*_args: Any, **_kwargs: Any) -> None:
        raise CustomCancelledError("cancelled")

    monkeypatch.setattr(importer, "ImportCancelledError", CustomCancelledError)
    monkeypatch.setattr(importer, "_is_seen_stage_enabled", lambda: True)
    monkeypatch.setattr(importer, "_ensure_import_seen_stage_table", fake_ensure_seen)
    monkeypatch.setattr(importer, "_drop_import_seen_stage_table", fake_drop_seen)
    monkeypatch.setattr(importer, "_assert_resource_acquisition_allowed", raise_custom_cancel)

    with pytest.raises(CustomCancelledError, match="cancelled"):
        await importer._import_resources(
            [
                {"source_id": "src-a", "api_base": "https://a.example.org/fhir"},
                {"source_id": "src-b", "api_base": "https://b.example.org/fhir"},
            ],
            resources=["Practitioner"],
            per_resource_limit=1,
            page_limit=1,
            page_count=10,
            timeout=5,
            run_id="run-cancel-1",
            stale_cleanup=True,
        )
    assert dropped_stages == ["tmp_seen_stage"]


@pytest.mark.asyncio
async def test_populate_evidence_stage_honors_monolith_db_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Decomposed evidence stage runs unbounded insert and ANALYZE via monolith overrides."""
    executed_statements: list[str] = []

    async def fake_status(statement: str, **_kwargs: Any) -> str:
        executed_statements.append(statement)
        return "INSERT 0 0"

    build = importer._ProviderDirectoryProfileBuild(
        schema="public",
        build_id="build-ev-1",
        generation_id="gen-ev-1",
        evidence_stage="ev_stage",
        profile_stage="prof_stage",
        affected_npi_stage=None,
        source_ids=("src-1",),
        retained_source_ids=(),
        removed_source_ids=(),
        dataset_ids=("ds-1",),
        named_datasets=(),
        profile_as_of="2026-01-01T00:00:00Z",
        materialization_mode="full_swap",
    )
    monkeypatch.setattr(importer.db, "status", fake_status)
    monkeypatch.setattr(importer, "_provider_directory_profile_capacity_admission", lambda: None)
    monkeypatch.setattr(importer, "_provider_directory_profile_capacity_status", fake_status)
    await importer._populate_provider_directory_profile_evidence_stage(build, has_evidence_target=False)
    assert any("ANALYZE" in stmt for stmt in executed_statements)
    assert len(executed_statements) == 2
