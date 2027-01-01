# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for the process/importers/provider_directory subpackage split."""

from __future__ import annotations

import ast
import datetime
import hashlib
import importlib
import inspect
import subprocess
import sys
import types
import typing
import unittest.mock
import urllib.parse
from dataclasses import dataclass
from pathlib import Path

import pytest

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import options, pagination, publication

importer = importlib.import_module("process.provider_directory_fhir")

REEXPORTED_MODULES = (
    "process.importers.provider_directory.options",
    "process.importers.provider_directory.pagination.models",
    "process.importers.provider_directory.pagination.urls",
    "process.importers.provider_directory.publication.models",
    "process.importers.provider_directory.publication.sql_builders",
)

DIGEST_BOUND_MODULES = (
    "process.importers.provider_directory",
    "process.importers.provider_directory.compat",
    "process.importers.provider_directory.options",
    "process.importers.provider_directory.pagination",
    "process.importers.provider_directory.pagination.models",
    "process.importers.provider_directory.pagination.urls",
    "process.importers.provider_directory.publication",
    "process.importers.provider_directory.publication.models",
    "process.importers.provider_directory.publication.sql_builders",
)

EXPECTED_COMMAND_PARAMETER_DEFAULTS: tuple[tuple[str, object], ...] = (
    ("test_mode", False),
    ("seed_db_path", None),
    ("seed_db_url", None),
    ("retest_results_path", None),
    ("retest_results_url", None),
    ("run_id", None),
    ("retry_of_run_id", None),
    ("provider_directory_pagination_root_run_id", None),
    ("restart_expired_current_census_slice", True),
    ("allow_retained_pagination_reset", True),
    ("provider_directory_acquisition_strategy", None),
    ("provider_directory_census_cutoff", None),
    ("source_ids", None),
    ("limit", None),
    ("source_query", None),
    ("refresh_preset", None),
    ("include_supplemental_catalogs", None),
    ("cms_sma_endpoint_directory_path", None),
    ("cms_sma_endpoint_directory_url", None),
    ("seed_only", False),
    ("probe", True),
    ("import_resources", False),
    ("uhc_catalog_set_sha256", None),
    ("cms_npd_rollback_vector_sha256", None),
    ("cms_npd_rollback_root_run_id", None),
    ("cms_npd_retained_operation", None),
    ("cms_npd_retained_vector_sha256", None),
    ("cms_npd_retained_receipt_sha256", None),
    ("dataset_rehydrate_only", False),
    ("rehydrate_dataset_id", None),
    ("rehydrate_acquisition_root_run_id", None),
    ("rehydrate_resources", None),
    ("rehydrate_batch_size", None),
    ("canonical_backfill_only", False),
    ("contact_backfill_only", False),
    ("dataset_followup_only", False),
    ("publish_artifacts_only", False),
    ("full_address_artifact_rebuild", False),
    ("publish_artifacts_targets", None),
    ("publish_corroboration", None),
    ("full_refresh", False),
    ("force_reimport", False),
    ("stale_cleanup", None),
    ("publish_artifacts", None),
    ("publish_after_acquisition", False),
    ("defer_typed_materialization", False),
    ("publish_source_dataset_only", False),
    ("rest_page_prefetch", None),
    ("open_only", True),
    ("include_auth_required", False),
    ("credential_config_file", None),
    ("resources", None),
    ("resource_limit", None),
    ("resource_deadline_seconds", None),
    ("linked_resource_limit", None),
    ("linked_resource_deadline_seconds", None),
    ("page_limit", None),
    ("page_count", None),
    ("stream_batch_size", None),
    ("bulk_export", None),
    ("bulk_export_max_pending_seconds", None),
    ("source_concurrency", None),
    ("resource_scan_concurrency", None),
    ("concurrency", None),
    ("timeout", None),
)

CORE_REEXPORTED_SYMBOLS = frozenset(
    {
        "BULK_EXPORT_DEFAULT_LEASE_SECONDS",
        "DEFAULT_RESOURCES",
        "EndpointDatasetWriteScope",
        "IDAHO_MEDICAID_PAGINATION_HOST",
        "LAST_UPDATED_PARTITION_STRATEGY_VERSION",
        "LastUpdatedPartitionConfig",
        "NEBRASKA_DHHS_PAGINATION_HOST",
        "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX",
        "ProviderDirectoryArtifactDataset",
        "ProviderDirectoryArtifactDatasetFence",
        "ProviderDirectoryArtifactPublishRequest",
        "ProviderDirectoryFhirCommandOptions",
        "ProviderDirectoryPaginationTerminalFailure",
        "_ProviderDirectoryFhirCommandOptions",
        "_PublicBulkResolver",
        "_address_overlay_stage_owner_token",
        "_bulk_checkpoint_lease_seconds",
        "_clean_source_id_list",
        "_coerce_rowcount",
        "_coordinate_from_location_sql",
        "_identity_hash",
        "_is_address_overlay_stage_table_name",
        "_is_idaho_medicaid_query_valid",
        "_provider_directory_address_overlay_source_columns",
        "_provider_directory_artifact_publication_source_scope",
        "_provider_directory_network_catalog_scope_filter",
        "_provider_directory_overlay_scope_filter",
        "_resolved_current_version_census_continuation",
        "_resolved_idaho_medicaid_next_url",
        "_resolved_molina_next_url",
        "_validated_offset_pagination_parts",
        "_validated_semantic_projection_as_of",
        "bind_command_signature",
    }
)


def test_subpackage_imports_without_loading_monolith() -> None:
    """Importing process.importers.provider_directory never transitively loads the monolith."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_provider_directory_fhir_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted symbol keeps exact object identity and package __all__ completeness."""
    assert set(pagination.__all__) == set(pagination.models.__all__) | set(pagination.urls.__all__)
    assert set(publication.__all__) == set(publication.models.__all__) | set(publication.sql_builders.__all__)

    exported_symbols: set[str] = set()
    for module_name in REEXPORTED_MODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            exported_symbols.add(symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)

    assert len(exported_symbols) == 177
    assert CORE_REEXPORTED_SYMBOLS <= exported_symbols


def test_command_options_and_signature_binding_contract() -> None:
    """Command wrapper matches the independent 65-parameter contract and type hints."""
    assert importer._ProviderDirectoryFhirCommandOptions is options.ProviderDirectoryFhirCommandOptions
    assert importer.ProviderDirectoryFhirCommandOptions is options.ProviderDirectoryFhirCommandOptions

    sig = inspect.signature(importer.run_provider_directory_fhir_command)
    actual_params = tuple((name, param.default) for name, param in sig.parameters.items())
    assert actual_params == EXPECTED_COMMAND_PARAMETER_DEFAULTS
    assert all(param.kind is inspect.Parameter.KEYWORD_ONLY for param in sig.parameters.values())
    assert sig.return_annotation == "dict[str, Any]"

    resolved_hints = typing.get_type_hints(importer.run_provider_directory_fhir_command)
    assert set(resolved_hints) == {name for name, _ in EXPECTED_COMMAND_PARAMETER_DEFAULTS} | {"return"}

    @dataclass(frozen=True, kw_only=True)
    class _SampleOptions:
        flag: bool = True
        limit: int | None = None

    async def _sample_command(**kwargs: object) -> dict[str, object]:
        return dict(kwargs)

    bound = options.bind_command_signature(_sample_command, _SampleOptions)
    assert bound is _sample_command
    bound_sig = inspect.signature(bound)
    assert tuple((name, param.default) for name, param in bound_sig.parameters.items()) == (
        ("flag", True),
        ("limit", None),
    )
    assert bound_sig.return_annotation == "dict[str, Any]"


def test_options_source_scope_and_clean_text_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """Source scope parsing honors monolith _clean_text patches and rejects empty explicit scopes."""
    assert options._clean_source_id_list(" a , b , a , ") == ["a", "b"]
    assert options._clean_source_id_list(None) == []
    with pytest.raises(RuntimeError, match="provider_directory_artifact_source_ids_empty"):
        options._provider_directory_artifact_publication_source_scope(
            {"publish_artifacts_only": True, "source_ids": []},
            None,
        )

    monkeypatch.setattr(importer, "_clean_text", lambda value: f"patched:{str(value).strip()}" if value else None)
    assert importer._clean_source_id_list("src-1, src-2") == ["patched:src-1", "patched:src-2"]


def test_pagination_url_helpers_and_monolith_monkeypatch_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pagination helpers work standalone and honor monkeypatches on process.provider_directory_fhir."""
    assert pagination._url_https_port(urllib.parse.urlsplit("https://example.com/fhir")) == 443
    assert pagination._url_https_port(urllib.parse.urlsplit("https://example.com:8443/fhir")) == 8443
    assert importer._pagination_host_key("https://Example.COM:443/fhir/Location") == "example.com:443"

    idaho_parsed = urllib.parse.urlsplit(
        "https://api-ida-prd.safhir.io/v1/api/provider-directory/Practitioner"
        "?ct=abc123&_profile=http://hl7.org/fhir/us/davinci-pdex-plan-net/StructureDefinition/plannet-Practitioner"
    )
    assert pagination._is_idaho_medicaid_query_valid(idaho_parsed, "Practitioner")

    monkeypatch.setattr(importer, "BULK_EXPORT_DEFAULT_LEASE_SECONDS", 30)
    assert importer._bulk_checkpoint_lease_seconds() == pagination.BULK_EXPORT_MIN_LEASE_SECONDS
    monkeypatch.setattr(importer, "BULK_EXPORT_DEFAULT_LEASE_SECONDS", 99999)
    assert importer._bulk_checkpoint_lease_seconds() == pagination.BULK_EXPORT_MAX_LEASE_SECONDS

    monkeypatch.setattr(importer, "DEFAULT_RESOURCES", (*pagination.DEFAULT_RESOURCES, "SyntheticResource"))
    monkeypatch.setattr(importer, "NEBRASKA_DHHS_PAGINATION_HOST", "alt-nebraska.example.gov")
    _base, _current, next_offset = importer._validated_offset_pagination_parts(
        pagination.NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE,
        f"{pagination.NEBRASKA_DHHS_PROVIDER_DIRECTORY_BASE}/SyntheticResource",
        "https://alt-nebraska.example.gov/dhhs/trading-partner/api/cmsi/provider/1.0.0/SyntheticResource?_offset=50",
    )
    assert next_offset == "50"

    monkeypatch.setattr(importer, "current_version_census_contract", lambda _source: object())
    with pytest.raises(ValueError, match="provider_directory_current_version_census_page_state_required"):
        importer._resolved_current_version_census_continuation(
            {"source_id": "src-1"},
            "https://example.com/fhir/Practitioner?_count=50",
            "https://example.com/fhir/Practitioner?_count=50&page=2",
            None,
            None,
            None,
        )


def test_pagination_models_contracts_and_clock_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pagination models enforce contracts, strip internal replay keys, and honor frozen clocks."""
    frozen_time = datetime.datetime(2026, 6, 15, 12, 0, tzinfo=datetime.UTC)

    class _FrozenDateTime(datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return frozen_time

    clock_module = types.SimpleNamespace(**vars(datetime))
    clock_module.datetime = _FrozenDateTime
    monkeypatch.setattr(importer, "datetime", clock_module)

    config = pagination.LastUpdatedPartitionConfig(
        start=datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
        end=None,
        end_mode="open",
        ceiling=100,
        minimum_width=datetime.timedelta(seconds=60),
        boundary_precision=datetime.timedelta(seconds=1),
        page_count=50,
        volatile_metadata_paths=(),
    )
    assert config.root_end() == frozen_time

    error = pagination.ProviderDirectoryPaginationTerminalFailure(
        "failed",
        {
            "Practitioner": {
                "pages": 3,
                pagination._SERVER_ISSUED_SUBSET_INTERNAL_REPLAY_KEY: {"secret": True},
            }
        },
    )
    assert error.diagnostics_by_resource == {"Practitioner": {"pages": 3}}

    assert pagination._validated_semantic_projection_as_of("2026-06-15") == "2026-06-15"
    with pytest.raises(RuntimeError, match="provider_directory_semantic_projection_as_of_invalid"):
        pagination._validated_semantic_projection_as_of("2026-13-99")
    with pytest.raises(ValueError, match="provider_directory_resource_hash_contract_required"):
        pagination.EndpointDatasetWriteScope(dataset_id="", resource_hash_contract="invalid")

    monkeypatch.setattr(importer, "is_semantic_resource_hash_contract", lambda _contract: True)
    with pytest.raises(RuntimeError, match="provider_directory_semantic_projection_as_of_missing"):
        pagination.EndpointDatasetWriteScope(
            dataset_id="ds-1",
            resource_hash_contract=importer.DEFAULT_RESOURCE_HASH_CONTRACT,
        )


def test_publication_sql_builders_overlay_tokens_and_models(monkeypatch: pytest.MonkeyPatch) -> None:
    """Publication SQL builders, overlay validation, and fence/request models honor monolith patches."""
    lat_sql = publication._coordinate_from_location_sql("loc.lat", "loc.lon", "loc.country", axis="lat")
    assert "CASE" in lat_sql and "BETWEEN -90 AND 90" in lat_sql
    with pytest.raises(ValueError, match="unsupported coordinate axis"):
        publication._coordinate_from_location_sql("loc.lat", "loc.lon", "loc.country", axis="z")

    token = publication._address_overlay_stage_owner_token("run-1")
    assert len(token) == publication.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_OWNER_TOKEN_LENGTH
    legacy_stage = f"{publication.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_{'a' * 16}"
    current_stage = f"{publication.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_{'b' * 22}"
    assert publication._is_address_overlay_stage_table_name(legacy_stage)
    assert publication._is_address_overlay_stage_table_name(current_stage)
    assert not publication._is_address_overlay_stage_table_name(
        f"{publication.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX}_bad; DROP TABLE mrf.x"
    )

    monkeypatch.setattr(importer, "PROVIDER_DIRECTORY_ADDRESS_OVERLAY_STAGE_PREFIX", "custom_overlay_stage")
    assert importer._is_address_overlay_stage_table_name(f"custom_overlay_stage_{'c' * 22}")
    assert not importer._is_address_overlay_stage_table_name(current_stage)

    source_columns = publication._provider_directory_address_overlay_source_columns()
    assert "address_key" in source_columns and "premise_key" not in source_columns
    overlay_scope = publication._provider_directory_overlay_scope_filter("ov", run_id="run-1", source_ids=["src-1"])
    assert "ov.last_seen_run_id = CAST(:run_id AS varchar)" in overlay_scope
    assert "ov.source_id = ANY(CAST(:source_ids AS varchar[]))" in overlay_scope

    catalog_scope = publication._provider_directory_network_catalog_scope_filter(
        "role", run_id="run-1", source_ids=["src-1"]
    )
    assert "role.last_seen_run_id = CAST(:run_id AS varchar)" in catalog_scope
    assert "role.source_id = ANY(CAST(:source_ids AS varchar[]))" in catalog_scope
    assert publication._coerce_rowcount("INSERT 0 42") == 42

    request = publication.ProviderDirectoryArtifactPublishRequest(
        run_id="run-parent",
        metrics={},
        source_ids=["src-1"],
        publish_corroboration=False,
        publish_artifacts_targets=None,
    )
    assert request.effective_publish_scope_run_id == "run-parent"

    ds_a = publication.ProviderDirectoryArtifactDataset(
        source_id="src-1", endpoint_id="ep-1", dataset_id="ds-1", evidence_run_id="run-1"
    )
    ds_conflict = publication.ProviderDirectoryArtifactDataset(
        source_id="src-1", endpoint_id="ep-1", dataset_id="ds-2", evidence_run_id="run-2"
    )
    fence = publication.ProviderDirectoryArtifactDatasetFence(datasets=(ds_a,), promotion_aliases=(ds_conflict,))
    with pytest.raises(RuntimeError, match="provider_directory_artifact_promotion_alias_ambiguous:src-1"):
        _ = fence.locked_alias_datasets

    projection = publication._ProviderDirectoryArtifactScopeExactProjection(tables=())
    monkeypatch.setattr(importer, "_json_default", lambda _value: "patched-json-value")
    assert importer._stable_identity_json({"v": object()}) == '{"v":"patched-json-value"}'
    monkeypatch.setattr(importer, "_stable_identity_json", lambda _value: "patched-canonical")
    assert importer._identity_hash({"v": 1}) == hashlib.sha256(b"patched-canonical").hexdigest()
    monkeypatch.setattr(importer, "_identity_hash", lambda _payload: "patched-projection-hash")
    assert projection.projection_hash == "patched-projection-hash"


@pytest.mark.parametrize("registry_source", (False, True))
@pytest.mark.parametrize("module_name", DIGEST_BOUND_MODULES)
def test_cms_mapper_digest_binds_extracted_provider_directory_modules(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str,
    registry_source: bool,
) -> None:
    """Changing any extracted provider_directory module invalidates both CMS mapper digest modes."""
    original_digest = cms_address._mapping_digest(registry_source=registry_source)
    module_file = importlib.import_module(module_name).__file__
    assert module_file is not None
    target_path = cms_address.Path(module_file)
    original_read_bytes = cms_address.Path.read_bytes

    def mutated_read_bytes(path: cms_address.Path) -> bytes:
        raw_bytes = original_read_bytes(path)
        return raw_bytes + b"\n# mutated submodule\n" if path == target_path else raw_bytes

    monkeypatch.setattr(cms_address.Path, "read_bytes", mutated_read_bytes)
    assert cms_address._mapping_digest(registry_source=registry_source) != original_digest


def test_humana_override_matches_exact_hostname_without_substring_spoofing() -> None:
    """Humana override matches exact fhir.humana.com hosts and rejects lookalike URLs."""
    assert importer._humana_provider_directory_override({"portal_url": "https://fhir.humana.com/api/Practitioner"})
    assert importer._humana_provider_directory_override({"source_detail": "Humana gateway (fhir.humana.com)"})
    assert (
        importer._humana_provider_directory_override(
            {"portal_url": "https://fhir.humana.com.example.org/api/Practitioner"}
        )
        is None
    )
    assert (
        importer._humana_provider_directory_override(
            {"source_detail": "Humana redirect https://example.org/fhir.humana.com"}
        )
        is None
    )


def test_provider_directory_fhir_facade_compaction_and_compat_reexports() -> None:
    """Facade stays compact and binds every extracted subpackage export with exact identity."""
    from tests.test_provider_directory_importers_acquisition import INTERNAL_ACQUISITION_EXPORTS
    from tests.test_provider_directory_importers_ingestion import INTERNAL_INGESTION_EXPORTS
    from tests.test_provider_directory_importers_orchestration import INTERNAL_ORCHESTRATION_EXPORTS

    facade_path = Path(importer.__file__)
    facade_lines = facade_path.read_text(encoding="utf-8").splitlines()
    assert len(facade_lines) < 3000, f"process/provider_directory_fhir.py regrew to {len(facade_lines)} lines"

    package_root = importlib.import_module("process.importers.provider_directory")
    expected_packages = {
        getattr(package_root, name)
        for name in package_root.__all__
        if name != "compat" and isinstance(getattr(package_root, name), types.ModuleType)
    }
    assert set(importer._COMPAT_REEXPORT_PACKAGES) == expected_packages

    expected_excluded = INTERNAL_ACQUISITION_EXPORTS | INTERNAL_INGESTION_EXPORTS | INTERNAL_ORCHESTRATION_EXPORTS
    assert importer._EXCLUDED_PACKAGE_REEXPORTS == expected_excluded

    exposed_names = set(dir(importer))
    seen_symbols: set[str] = set()
    for package in importer._COMPAT_REEXPORT_PACKAGES:
        for symbol_name in getattr(package, "__all__", ()):
            if symbol_name in expected_excluded:
                assert not hasattr(importer, symbol_name), f"Excluded symbol leaked onto facade: {symbol_name}"
                assert symbol_name not in exposed_names
                continue
            assert symbol_name not in seen_symbols, f"Duplicate export across packages: {symbol_name}"
            seen_symbols.add(symbol_name)
            assert getattr(importer, symbol_name) is getattr(package, symbol_name)
            assert symbol_name in exposed_names
    assert len(seen_symbols) >= 2700

    with pytest.raises(AttributeError, match="has no attribute '_nonexistent_facade_symbol'"):
        _ = importer._nonexistent_facade_symbol


def test_build_compat_reexports_and_pep562_monkeypatch_contract(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Compat lookup rejects duplicates and supports both monkeypatch and mock.patch cleanly."""
    pkg_one = types.SimpleNamespace(__all__=("exported_a", "excluded_x"), exported_a=object(), excluded_x=object())
    pkg_two = types.SimpleNamespace(__all__=("exported_b",), exported_b=object())
    monkeypatch.setattr(importer, "_COMPAT_REEXPORT_PACKAGES", (pkg_one, pkg_two))
    monkeypatch.setattr(importer, "_EXCLUDED_PACKAGE_REEXPORTS", frozenset({"excluded_x"}))

    built = importer._build_compat_reexports()
    assert built == {"exported_a": pkg_one.exported_a, "exported_b": pkg_two.exported_b}

    duplicate_pkg = types.SimpleNamespace(__all__=("exported_a",), exported_a=object())
    monkeypatch.setattr(importer, "_COMPAT_REEXPORT_PACKAGES", (pkg_one, duplicate_pkg))
    with pytest.raises(RuntimeError, match="Duplicate provider_directory_fhir compat export: exported_a"):
        importer._build_compat_reexports()

    compat_module = importlib.import_module("process.importers.provider_directory.compat")
    target_symbol = "_pagination_host_key"
    assert target_symbol in importer._COMPAT_REEXPORTS
    original_value = getattr(importer, target_symbol)
    local_marker = object()

    with unittest.mock.patch.object(importer, target_symbol, local_marker):
        assert getattr(importer, target_symbol) is local_marker
        assert compat_module.monolith_override(target_symbol, None) is local_marker
    assert getattr(importer, target_symbol) is original_value
    assert target_symbol not in importer.__dict__

    with monkeypatch.context() as scoped_patch:
        scoped_patch.setattr(importer, target_symbol, local_marker)
        assert getattr(importer, target_symbol) is local_marker
        assert compat_module.monolith_override(target_symbol, None) is local_marker
    assert getattr(importer, target_symbol) is original_value


def test_provider_directory_fhir_exposes_every_literal_monolith_compat_seam() -> None:
    """Every literal monolith_attr / monolith_override target in extracted modules exists on the facade."""
    package_dir = Path(importer.__file__).parent / "importers" / "provider_directory"
    builtin_seams = frozenset({"int", "print"})
    seam_targets: set[str] = set()
    for py_path in sorted(package_dir.rglob("*.py")):
        tree = ast.parse(py_path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            func_name = func.attr if isinstance(func, ast.Attribute) else func.id if isinstance(func, ast.Name) else ""
            if (
                func_name in {"monolith_attr", "monolith_override"}
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
            ):
                seam_targets.add(node.args[0].value)

    missing_seams = sorted(name for name in seam_targets - builtin_seams if not hasattr(importer, name))
    assert not missing_seams, f"Missing monolith compat seams on facade: {missing_seams[:20]}"
    assert len(seam_targets) >= 2000


def test_provider_directory_package_lazy_exports_and_dir_parity() -> None:
    """Package root exposes all lazy exports via __getattr__ and __dir__."""
    package_root = importlib.import_module("process.importers.provider_directory")
    exported_names = set(dir(package_root))
    assert set(package_root.__all__).issubset(exported_names)
    assert "ProviderDirectoryFhirCommandOptions" in exported_names
    assert "bind_command_signature" in exported_names

    sql_templates = package_root.__getattr__("sql_templates")
    assert sql_templates is importlib.import_module("process.importers.provider_directory.sql_templates")

    bind_signature = package_root.__getattr__("bind_command_signature")
    options_mod = importlib.import_module("process.importers.provider_directory.options")
    assert bind_signature is options_mod.bind_command_signature

    with pytest.raises(AttributeError, match="has no attribute '_nonexistent_provider_directory_export'"):
        _ = package_root._nonexistent_provider_directory_export
