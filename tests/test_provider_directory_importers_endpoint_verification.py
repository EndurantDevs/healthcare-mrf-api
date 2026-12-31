# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory endpoint_verification extraction."""

from __future__ import annotations

import ast
import contextlib
import importlib
import importlib.util
import inspect
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import endpoint_verification
from process.provider_directory_fetch_types import PaginationCheckpointContext

importer = importlib.import_module("process.provider_directory_fhir")

ENDPOINT_VERIFICATION_SUBMODULES = (
    "process.importers.provider_directory.endpoint_verification.candidate_admission",
    "process.importers.provider_directory.endpoint_verification.catalog_cleanup",
    "process.importers.provider_directory.endpoint_verification.checkpoint_scope",
    "process.importers.provider_directory.endpoint_verification.dataset_orphan",
    "process.importers.provider_directory.endpoint_verification.dataset_writes",
    "process.importers.provider_directory.endpoint_verification.progress",
    "process.importers.provider_directory.endpoint_verification.resource_stats",
    "process.importers.provider_directory.endpoint_verification.source_grouping",
    "process.importers.provider_directory.endpoint_verification.subset_proofs",
    "process.importers.provider_directory.endpoint_verification.twin_root_proofs",
    "process.importers.provider_directory.endpoint_verification.verification_sql",
)

DIGEST_BOUND_ENDPOINT_VERIFICATION_MODULES = (
    "process.importers.provider_directory.endpoint_verification",
    *ENDPOINT_VERIFICATION_SUBMODULES,
)

MONOLITH_COMPAT_GLOBALS = (
    "SOURCE_CATALOG_STALE_TABLE_MODELS",
    "_assert_compatible_twin_root_baseline",
    "_assert_matched_twin_root_dataset_proof",
    "_candidate_with_locked_twin_root_admission",
    "_delete_source_catalog_rows_except",
    "_empty_resource_stats",
    "_ensure_endpoint_dataset_candidate",
    "_has_bound_resource_scan_checkpoint",
    "_has_parallel_resource_transport",
    "_is_twin_root_proof_hash_exact",
    "_is_twin_root_proof_lineage_exact",
    "_locked_endpoint_verification_filter_sql",
    "_locked_endpoint_verification_state",
    "_locked_endpoint_verification_state_sql",
    "_mark_provider_directory_progress",
    "_resolve_protected_catalog_source_ids",
    "_selected_resources",
    "_source_resource_fetch_order",
    "_twin_root_dataset_proof",
    "_twin_root_dataset_proof_state",
)


def _discovered_verification_submodules() -> tuple[str, ...]:
    package_dir = Path(endpoint_verification.__file__ or "").parent
    prefix = "process.importers.provider_directory.endpoint_verification."
    return tuple(f"{prefix}{path.stem}" for path in sorted(package_dir.glob("*.py")) if path.name != "__init__.py")


def _imported_module_names(node: ast.AST, pkg_root: str) -> list[str]:
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if isinstance(node, ast.ImportFrom):
        resolved = (
            importlib.util.resolve_name("." * node.level + (node.module or ""), pkg_root)
            if node.level
            else (node.module or "")
        )
        return [resolved]
    return []


def _submodule_internal_deps(module_name: str, pkg_root: str) -> set[str]:
    prefix = f"{pkg_root}."
    short_name = module_name.removeprefix(prefix)
    module_path = Path(importlib.import_module(module_name).__file__ or "")
    tree = ast.parse(module_path.read_text(encoding="utf-8"))
    deps: set[str] = set()
    for node in ast.walk(tree):
        for imported_name in _imported_module_names(node, pkg_root):
            assert imported_name != pkg_root, f"{module_name} must not import package root {pkg_root}"
            if imported_name.startswith(prefix):
                target_short = imported_name.removeprefix(prefix).split(".")[0]
                if target_short != short_name:
                    deps.add(target_short)
    return deps


def test_endpoint_verification_imports_without_monolith() -> None:
    """Importing endpoint_verification never transitively loads process.provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.endpoint_verification; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_endpoint_verification_reexports_preserve_identity() -> None:
    """Every extracted endpoint_verification symbol keeps exact object identity on the monolith."""
    assert _discovered_verification_submodules() == ENDPOINT_VERIFICATION_SUBMODULES
    submodule_exports: set[str] = set()
    for module_name in ENDPOINT_VERIFICATION_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(endpoint_verification, symbol_name) is getattr(module, symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(endpoint_verification.__all__) == submodule_exports
    assert len(submodule_exports) == 182
    for compat_name in MONOLITH_COMPAT_GLOBALS:
        assert hasattr(importer, compat_name), f"process.provider_directory_fhir missing compat attr {compat_name}"
    assert importer.SOURCE_CATALOG_STALE_TABLE_MODELS == (
        *importer.RESOURCE_MODELS,
        importer.ProviderDirectoryCapability,
        importer.ProviderDirectorySourceResource,
    )
    assert importer._REVIEWED_PARTITION_GENERATION_METADATA_KEYS == tuple(
        dict.fromkeys(
            (
                "provider_directory_candidate_status",
                importer.PROVIDER_DIRECTORY_VERIFICATION_CAMPAIGN_METADATA_KEY,
                *importer.TWIN_ROOT_ACQUISITION_METADATA_KEYS,
                importer.PROVIDER_DIRECTORY_CONFIGURED_ENDPOINT_METADATA_KEY,
                importer.REVIEWED_ROOT_POLICY_METADATA_KEY,
                importer.REVIEWED_SUBSET_ACTIVATION_METADATA_KEY,
                importer.REVIEWED_SUBSET_ACTIVATION_METADATA_KEY_V2,
            )
        )
    )
    orphan_sig = inspect.signature(importer._assert_empty_orphan_candidate_identity)
    assert orphan_sig.parameters["expected_status"].default == importer.ENDPOINT_DATASET_ACQUIRING


def test_endpoint_verification_submodule_graph_is_acyclic() -> None:
    """Direct internal imports across all discovered endpoint_verification submodules form a strict DAG."""
    pkg_root = "process.importers.provider_directory.endpoint_verification"
    prefix = f"{pkg_root}."
    discovered = _discovered_verification_submodules()
    edges_by_module = {
        module_name.removeprefix(prefix): _submodule_internal_deps(module_name, pkg_root) for module_name in discovered
    }
    visit_state: dict[str, int] = {}

    def walk_dag(node_name: str) -> None:
        visit_state[node_name] = 1
        for dep_name in sorted(edges_by_module.get(node_name, ())):
            assert visit_state.get(dep_name) != 1, f"import cycle detected involving {node_name} -> {dep_name}"
            if visit_state.get(dep_name, 0) == 0:
                walk_dag(dep_name)
        visit_state[node_name] = 2

    for module_short in sorted(edges_by_module):
        if visit_state.get(module_short, 0) == 0:
            walk_dag(module_short)


def test_package_root_exposes_endpoint_verification() -> None:
    """Top-level importer package exposes endpoint_verification alongside existing subpackages."""
    pkg = importlib.import_module("process.importers.provider_directory")
    assert pkg.endpoint_verification is endpoint_verification
    assert "endpoint_verification" in pkg.__all__


def test_resource_stats_catalog_and_fetch_order_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Resource stats, resource selection, fetch order, and bound checkpoint helpers honor overrides."""
    empty_stats = importer._empty_resource_stats()
    assert empty_stats["sources_attempted"] == 0
    assert empty_stats["server_issued_subset_sources"] == 0

    assert importer._selected_resources("Location, Organization") == ["Location", "Organization"]
    cigna_order = importer._source_resource_fetch_order(
        {"api_base": importer.CIGNA_PROVIDER_DIRECTORY_BASE, "metadata_json": {}},
        ["PractitionerRole", "Location", "Organization"],
    )
    assert cigna_order == ["Location", "Organization", "PractitionerRole"]

    checkpoint_context = PaginationCheckpointContext(
        canonical_api_base="https://fhir.example.org/r4",
        source_scope_hash="scope-1",
        source_ids=("src-1",),
        owner_run_id="run-1",
        acquisition_root_run_id="run-1",
        retry_of_run_id=None,
        endpoint_id="ep-1",
        dataset_id="ds-1",
        lineage_verified=True,
    )
    source_record = {"source_id": "src-1", "_endpoint_id": "ep-1", "_endpoint_dataset_id": "ds-1"}
    assert importer._has_bound_resource_scan_checkpoint(source_record, checkpoint_context)

    parallel_calls: list[str] = []
    monkeypatch.setattr(
        importer,
        "bulk_parallel",
        SimpleNamespace(
            has_parallel_rest_transport=lambda mod, src, *_a, **_k: (
                parallel_calls.append(f"{mod.__name__}:{src['source_id']}") or True
            )
        ),
    )
    assert importer._has_parallel_resource_transport(source_record, ("Location", "Organization"), 50)
    assert parallel_calls == ["process.provider_directory_fhir:src-1"]


@pytest.mark.asyncio
async def test_protected_catalog_cleanup_and_progress_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Protected catalog source resolution and progress marking dispatch through monolith overrides."""
    recorded_queries: list[str] = []

    async def fake_all(sql_text: str, **_kwargs: Any) -> list[dict[str, str]]:
        recorded_queries.append(sql_text)
        return [{"source_id": "src-keep"}]

    monkeypatch.setattr(importer, "_schema", lambda: "custom_ev_schema")
    monkeypatch.setattr(importer, "db", SimpleNamespace(all=fake_all))
    existing_ids, missing_ids = await importer._resolve_protected_catalog_source_ids(["src-keep", "src-missing"])
    assert existing_ids == {"src-keep"}
    assert missing_ids == ["src-missing"]
    assert '"custom_ev_schema"."provider_directory_source"' in recorded_queries[0]

    progress_calls: list[tuple[str, str, str]] = []

    async def fake_persist(run_id: str, _admission: Any, **kwargs: Any) -> None:
        progress_calls.append((run_id, kwargs["phase"], kwargs["message"]))

    monkeypatch.setattr(importer, "_persist_provider_directory_progress", fake_persist)
    await importer._mark_provider_directory_progress(
        "run-ev-1",
        phase=importer.PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT,
        done=2,
        total=5,
        message="importing",
    )
    assert progress_calls == [("run-ev-1", importer.PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT, "importing")]


def test_twin_root_proof_and_locked_verification_sql_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Twin-root proof state and locked endpoint verification SQL builders honor monolith overrides."""
    proof_state = importer._twin_root_dataset_proof_state(
        {
            "dataset_id": "ds-1",
            "resource_count": 3,
            "publication_metadata_json": None,
        }
    )
    assert proof_state.proof_resource_count == -1
    assert proof_state.dataset_resource_count == -2

    monkeypatch.setattr(importer, "_schema", lambda: "custom_ev_schema")
    state_sql = importer._locked_endpoint_verification_state_sql('"other_schema"."provider_directory_endpoint_dataset"')
    upsert_sql = importer._endpoint_dataset_candidate_upsert_sql()
    assert '"other_schema"."provider_directory_endpoint_dataset"' in state_sql
    assert '"custom_ev_schema"."provider_directory_source"' in state_sql
    assert '"custom_ev_schema"."provider_directory_endpoint_dataset"' in upsert_sql


class _CustomResourceStr(str):
    def __new__(cls, value: str, display: str) -> _CustomResourceStr:
        obj = super().__new__(cls, value)
        obj._display = display
        return obj

    def __str__(self) -> str:
        return self._display


class _SyntheticMapping:
    def __init__(self, entries: dict[str, Any]) -> None:
        self._entries = entries

    def get(self, key: str, default: Any = None) -> Any:
        return self._entries.get(key, default)

    def __iter__(self):
        return iter(self._entries)

    def __len__(self) -> int:
        return len(self._entries)

    def __getitem__(self, key: str) -> Any:
        return self._entries[key]

    def keys(self):
        return self._entries.keys()


@pytest.mark.asyncio
async def test_checkpoint_scope_strategy_and_discard_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Checkpoint strategy selection and guard connection discard honor monolith overrides."""
    monkeypatch.setattr(
        importer,
        "bcbs_minnesota",
        SimpleNamespace(API_BASE="https://bcbsmn.example.org/fhir", STRATEGY_VERSION="bcbsmn-custom-v9"),
    )
    assert importer._pagination_checkpoint_strategy_version("https://bcbsmn.example.org/fhir", {}) == "bcbsmn-custom-v9"

    suppressed_types: list[type[BaseException]] = []

    @contextlib.contextmanager
    def tracking_suppress(*exc_types: type[BaseException]):
        suppressed_types.extend(exc_types)
        yield

    monkeypatch.setattr(importer, "contextlib", SimpleNamespace(suppress=tracking_suppress))
    guard_conn = SimpleNamespace(invalidate=AsyncMock(), close=AsyncMock(), commit=AsyncMock())
    await importer._discard_pagination_guard_connection(guard_conn)
    assert suppressed_types == [BaseException, BaseException]
    guard_conn.invalidate.assert_awaited_once()
    guard_conn.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_checkpoint_scope_connection_guard_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Advisory lock connection guard enforces release, discard seam, and chained errors."""
    scalar_queries: list[str] = []

    class FakeGuardDatabase:
        def __init__(self, *args: Any) -> None:
            self._args = args

        async def scalar(self, sql_text: str, **_kwargs: Any) -> None:
            scalar_queries.append(sql_text)

    monkeypatch.setattr(importer, "_PaginationCheckpointGuardDatabase", FakeGuardDatabase)
    monkeypatch.setattr(importer, "_pagination_checkpoint_guard_key", lambda _ctx: "guard-key-1")
    lease_conn = SimpleNamespace(commit=AsyncMock(), close=AsyncMock())
    context = PaginationCheckpointContext(
        canonical_api_base="https://fhir.example.org/r4",
        source_scope_hash="scope-guard",
        source_ids=("src-1",),
        owner_run_id="run-1",
        acquisition_root_run_id="run-1",
        retry_of_run_id=None,
    )
    async with importer._pagination_checkpoint_connection_guard(context, lease_conn) as guard_lease:
        assert guard_lease.is_held is True
    assert guard_lease.is_held is False
    assert any("pg_advisory_lock" in query for query in scalar_queries)
    assert any("pg_advisory_unlock" in query for query in scalar_queries)
    lease_conn.close.assert_awaited_once()

    discard_calls: list[Any] = []

    async def fake_discard(conn: Any) -> None:
        discard_calls.append(conn)

    class FailingGuardDatabase:
        def __init__(self, *args: Any) -> None:
            self._args = args

        async def scalar(self, _sql_text: str, **_kwargs: Any) -> None:
            raise OSError("lock lost")

    monkeypatch.setattr(importer, "_PaginationCheckpointGuardDatabase", FailingGuardDatabase)
    monkeypatch.setattr(importer, "_discard_pagination_guard_connection", fake_discard)
    failing_conn = SimpleNamespace(commit=AsyncMock(), close=AsyncMock())
    with pytest.raises(RuntimeError, match="provider_directory_pagination_checkpoint_guard_unavailable") as exc_info:
        async with importer._pagination_checkpoint_connection_guard(context, failing_conn):
            pytest.fail("guard should raise before yielding")
    assert isinstance(exc_info.value.__cause__, OSError)
    assert discard_calls == [failing_conn]


def test_dataset_orphan_identity_and_mapping_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """Dataset orphan helpers forward monolith module and honor Mapping overrides."""
    from process import provider_directory_source_failure_control as failure_control

    recorded_calls: list[tuple[Any, dict[str, Any], Any, str]] = []
    monkeypatch.setattr(
        failure_control,
        "assert_empty_orphan_candidate_identity",
        lambda mod, existing_map, candidate_obj, expected_status: recorded_calls.append(
            (mod, existing_map, candidate_obj, expected_status)
        ),
    )
    candidate_stub = SimpleNamespace(dataset_id="ds-orphan-1")
    importer._assert_empty_orphan_candidate_identity({"dataset_id": "ds-orphan-1"}, candidate_stub)
    assert recorded_calls == [(importer, {"dataset_id": "ds-orphan-1"}, candidate_stub, "acquiring")]

    monkeypatch.setattr(importer, "Mapping", (dict, _SyntheticMapping))
    monkeypatch.setattr(
        importer,
        "persisted_resource_hash_contract",
        lambda metadata: metadata.get("resource_hash_contract") or "fallback",
    )
    synthetic_metadata = _SyntheticMapping({"resource_hash_contract": "semantic_content_v4"})
    resolved = importer._dataset_resource_hash_contract({"publication_metadata_json": synthetic_metadata})
    assert resolved == "semantic_content_v4"


@pytest.mark.asyncio
async def test_dataset_writes_scope_enum_mapping_and_stale_delete_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Dataset write scope validation handles str Enums, Mapping overrides, and stale row SQL seams."""
    location_family = _CustomResourceStr("Location", "zzz")
    organization_family = _CustomResourceStr("Organization", "aaa")
    assert importer._validated_endpoint_dataset_resource_scope([location_family, organization_family]) == (
        location_family,
        organization_family,
    )
    with pytest.raises(RuntimeError, match="provider_directory_endpoint_dataset_resource_scope_invalid"):
        importer._validated_endpoint_dataset_resource_scope([organization_family, location_family])

    monkeypatch.setattr(importer, "Mapping", (dict, _SyntheticMapping))
    synthetic_parent_meta = _SyntheticMapping({"selected_resources": ["Location"]})
    assert (
        importer._endpoint_dataset_parent_metadata({"publication_metadata_json": synthetic_parent_meta})
        is synthetic_parent_meta
    )

    executed_sql_calls: list[str] = []

    async def fake_status(sql_text: str, **_kwargs: Any) -> int:
        executed_sql_calls.append(sql_text)
        return 3

    monkeypatch.setattr(importer, "_schema", lambda: "custom_writes_schema")
    monkeypatch.setattr(importer, "db", SimpleNamespace(status=fake_status))
    deleted_direct = await importer._delete_stale_resource_rows(
        importer.ProviderDirectoryLocation,
        "src-w1",
        "run-w1",
    )
    deleted_seen = await importer._delete_stale_resource_rows(
        importer.ProviderDirectoryLocation,
        "src-w1",
        "run-w1",
        use_seen_table=True,
        seen_table="custom_seen_tbl",
    )
    assert deleted_direct == 3
    assert deleted_seen == 3
    assert any('"custom_writes_schema"."provider_directory_location"' in sql for sql in executed_sql_calls)
    assert any('"custom_writes_schema"."custom_seen_tbl"' in sql for sql in executed_sql_calls)


def test_source_grouping_and_endpoint_row_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Source grouping sorts per-group source IDs and endpoint admission honors exception overrides."""
    monkeypatch.setattr(
        importer,
        "_resource_import_group_key",
        lambda src: (src["api_base"], "{}", (("transport", "rest"),)),
    )
    grouped = importer._group_resource_import_sources(
        [
            {"source_id": "src-b", "api_base": "https://a.example.org/fhir"},
            {"source_id": "src-a", "api_base": "https://a.example.org/fhir"},
            {"source_id": "src-c", "api_base": "https://b.example.org/fhir"},
        ],
        linked_resource_limit=0,
    )
    assert [[item["source_id"] for item in group] for group in grouped] == [["src-a", "src-b"], ["src-c"]]

    class CustomEndpointIdentityError(Exception):
        """Synthetic endpoint identity error."""

    def raise_identity_error(**_kwargs: Any) -> dict[str, Any]:
        raise CustomEndpointIdentityError("rejected")

    monkeypatch.setattr(importer, "ProviderDirectoryEndpointIdentityError", CustomEndpointIdentityError)
    monkeypatch.setattr(importer, "_admit_provider_directory_endpoint_components", raise_identity_error)
    assert (
        importer._provider_directory_api_endpoint_row({"source_id": "src-a", "api_base": "https://a.example.org/fhir"})
        is None
    )


@pytest.mark.asyncio
async def test_subset_proofs_and_progress_print_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Subset proof geometry and progress failure fallback honor monolith overrides."""
    monkeypatch.setattr(importer, "Mapping", (dict, _SyntheticMapping))
    monkeypatch.setattr(importer, "subset_canonical_sha256", lambda counts: f"sha:{len(counts)}")
    geometry_stub = _SyntheticMapping(
        {
            "pages": 2,
            "logical_terminal_offset": 10,
            "sparse_pages": 0,
            "empty_pages": 0,
            "page_entry_counts_sha256": "sha:2",
            "geometry_sha256": "geom-hash",
        }
    )
    importer._validate_subset_resource_geometry(
        geometry_stub,
        {
            "pages": 2,
            "logical_terminal_offset": 10,
            "sparse_pages": 0,
            "empty_pages": 0,
            "page_entry_counts": [5, 5],
            "geometry_sha256": "geom-hash",
        },
    )

    printed_messages: list[str] = []

    async def fail_persist(*_args: Any, **_kwargs: Any) -> None:
        raise ValueError("db unavailable")

    monkeypatch.setattr(importer, "_provider_directory_profile_capacity_admission", lambda: None)
    monkeypatch.setattr(importer, "_persist_provider_directory_progress", fail_persist)
    monkeypatch.setattr(importer, "print", lambda msg: printed_messages.append(str(msg)), raising=False)
    await importer._mark_provider_directory_progress(
        "run-ev-fallback",
        phase=importer.PROVIDER_DIRECTORY_PROGRESS_STAGE_IMPORT,
        done=1,
        total=2,
        message="importing",
    )
    assert printed_messages == ["Provider Directory progress update failed: ValueError: db unavailable"]


def test_cms_address_digest_binds_endpoint_verification_modules() -> None:
    """Every discovered endpoint_verification module is registered alphabetically in _MODULES."""
    expected_modules = (
        "process.importers.provider_directory.endpoint_verification",
        *_discovered_verification_submodules(),
    )
    assert expected_modules == DIGEST_BOUND_ENDPOINT_VERIFICATION_MODULES
    registered_modules = tuple(
        name
        for name in cms_address._MODULES
        if name == "process.importers.provider_directory.endpoint_verification"
        or name.startswith("process.importers.provider_directory.endpoint_verification.")
    )
    assert registered_modules == expected_modules

    baseline_standard = cms_address._mapping_digest(registry_source=False)
    baseline_registry = cms_address._mapping_digest(registry_source=True)
    assert baseline_standard != baseline_registry

    original_read_bytes = cms_address.Path.read_bytes
    for module_name in DIGEST_BOUND_ENDPOINT_VERIFICATION_MODULES:
        target_path = importlib.import_module(module_name).__file__
        assert target_path is not None

        def _mutated_read_bytes(
            path_obj: Any,
            *,
            _target: str = target_path,
            _orig: Any = original_read_bytes,
        ) -> bytes:
            raw = _orig(path_obj)
            return raw + b"\n# endpoint-verification-digest-probe\n" if str(path_obj) == _target else raw

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(cms_address.Path, "read_bytes", _mutated_read_bytes)
            assert cms_address._mapping_digest(registry_source=False) != baseline_standard
            assert cms_address._mapping_digest(registry_source=True) != baseline_registry
