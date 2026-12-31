# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory bulk_export extraction."""

from __future__ import annotations

import ast
import asyncio
import datetime
import importlib
import importlib.util
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import bulk_export
from process.provider_directory_fetch_types import PaginationCheckpointContext, ResourceFetchResult

importer = importlib.import_module("process.provider_directory_fhir")

BULK_EXPORT_SUBMODULES = (
    "process.importers.provider_directory.bulk_export.capability_refresh",
    "process.importers.provider_directory.bulk_export.checkpoint_manifest",
    "process.importers.provider_directory.bulk_export.checkpoint_runner",
    "process.importers.provider_directory.bulk_export.checkpoint_store",
    "process.importers.provider_directory.bulk_export.checkpoint_streaming",
    "process.importers.provider_directory.bulk_export.http_probe",
    "process.importers.provider_directory.bulk_export.legacy_fetch",
    "process.importers.provider_directory.bulk_export.manifest",
    "process.importers.provider_directory.bulk_export.output_state_sql",
    "process.importers.provider_directory.bulk_export.output_stream",
    "process.importers.provider_directory.bulk_export.output_validators",
    "process.importers.provider_directory.bulk_export.polling",
    "process.importers.provider_directory.bulk_export.security",
)

DIGEST_BOUND_BULK_EXPORT_MODULES = (
    "process.importers.provider_directory.bulk_export",
    *BULK_EXPORT_SUBMODULES,
)

MONOLITH_COMPAT_GLOBALS = (
    "Fernet",
    "ImportCancelledError",
    "_BulkCheckpointProbes",
    "_BulkOutputStreamState",
    "_assert_bulk_output_pool_capacity",
    "_begin_bulk_capability_refresh",
    "_bulk_output_completion_sql",
    "_bulk_output_error_sql",
    "_bulk_output_validator_update_sql",
    "_claim_failed_bulk_export_checkpoint",
    "_fetch_legacy_bulk_export_resource_rows",
    "_load_active_bulk_checkpoint",
    "_load_or_start_checkpointed_bulk_export",
    "_poll_checkpointed_bulk_export_manifest",
    "_recover_failed_bulk_export_capability_checkpoint",
    "_resume_checkpointed_bulk_outputs",
    "_run_checkpointed_bulk_stream_cycles",
    "_stream_checkpointed_bulk_outputs",
    "email",
    "hmac",
    "inspect",
    "ipaddress",
)


def _discovered_bulk_submodules() -> tuple[str, ...]:
    package_dir = Path(bulk_export.__file__ or "").parent
    prefix = "process.importers.provider_directory.bulk_export."
    return tuple(f"{prefix}{path.stem}" for path in sorted(package_dir.glob("*.py")) if path.name != "__init__.py")


def test_bulk_export_imports_without_monolith() -> None:
    """Importing bulk_export never transitively loads process.provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.bulk_export; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_bulk_export_reexports_preserve_identity() -> None:
    """Every extracted bulk_export symbol and compat global keeps exact object identity."""
    assert _discovered_bulk_submodules() == BULK_EXPORT_SUBMODULES
    submodule_exports: set[str] = set()
    for module_name in BULK_EXPORT_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(bulk_export, symbol_name) is getattr(module, symbol_name)
            assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
            assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(bulk_export.__all__) == submodule_exports
    assert len(submodule_exports) == 206
    for compat_name in MONOLITH_COMPAT_GLOBALS:
        assert hasattr(importer, compat_name), f"process.provider_directory_fhir missing compat attr {compat_name}"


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


def test_bulk_export_submodule_graph_is_acyclic() -> None:
    """Direct internal imports across all discovered bulk_export submodules form a strict DAG."""
    pkg_root = "process.importers.provider_directory.bulk_export"
    prefix = f"{pkg_root}."
    discovered = _discovered_bulk_submodules()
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


def test_package_root_exposes_bulk_export() -> None:
    """Top-level importer package exposes bulk_export alongside existing subpackages."""
    pkg = importlib.import_module("process.importers.provider_directory")
    assert pkg.bulk_export is bulk_export
    assert "bulk_export" in pkg.__all__


def test_bulk_security_and_pool_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pool capacity, URL allowlist, and expiration helpers honor monolith monkeypatches."""
    monkeypatch.setattr(importer, "is_source_storage_required", lambda: False)
    monkeypatch.setattr(importer, "_bulk_output_pool_capacity", lambda: 2)
    with pytest.raises(ValueError, match="bulk_export_output_concurrency_pool_insufficient"):
        importer._assert_bulk_output_pool_capacity(2)

    monkeypatch.setattr(importer, "_bulk_output_pool_capacity", lambda: 4)
    importer._assert_bulk_output_pool_capacity(2)

    source_record = {
        "api_base": "https://fhir.example.org/r4",
        "metadata_json": {"provider_directory_bulk_export_output_hosts": ["cdn.example.net"]},
    }
    assert importer._is_allowed_bulk_output_url(source_record, "https://cdn.example.net/out.ndjson")
    assert not importer._is_allowed_bulk_output_url(source_record, "https://untrusted.example.net/out.ndjson")

    signed_url = "https://cdn.example.net/out.ndjson?X-Goog-Date=20261201T000000Z&X-Goog-Expires=120"
    assert importer._bulk_output_expiration(signed_url) == datetime.datetime(2026, 12, 1, 0, 2, tzinfo=datetime.UTC)
    with pytest.raises(ValueError, match="bulk_export_output_expiration_invalid"):
        importer._bulk_output_expiration("https://cdn.example.net/out.ndjson?X-Goog-Date=bad&X-Goog-Expires=120")


def test_bulk_manifest_clock_and_sql_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Manifest parsing, HTTP-date retry-after clock, and SQL builders honor monolith overrides."""
    clock_reads: list[datetime.datetime] = []
    fixed_now = datetime.datetime(2026, 12, 1, 12, 0, 0, tzinfo=datetime.UTC)

    def fake_now() -> datetime.datetime:
        clock_reads.append(fixed_now)
        return fixed_now

    monkeypatch.setattr(importer, "_bulk_export_now_utc", fake_now)
    retry_delay = importer._bulk_export_retry_after_seconds("Tue, 01 Dec 2026 12:00:45 GMT")
    assert retry_delay == 45.0
    assert clock_reads == [fixed_now]

    manifest_payload = {
        "transactionTime": "2026-12-01T11:30:00Z",
        "request": "https://fhir.example.org/r4/$export?_type=Practitioner",
        "requiresAccessToken": False,
        "output": [{"type": "Practitioner", "url": "https://fhir.example.org/r4/files/part-1.ndjson"}],
    }
    parsed_manifest = importer._bulk_export_manifest_from_payload(
        manifest_payload,
        "Practitioner",
        expected_request_url="https://fhir.example.org/r4/$export?_type=Practitioner",
    )
    assert parsed_manifest.payload["transactionTime"] == "2026-12-01T11:30:00Z"
    assert len(parsed_manifest.outputs) == 1

    monkeypatch.setattr(importer, "_schema", lambda: "custom_bulk_schema")
    validator_sql = importer._bulk_output_validator_update_sql()
    completion_sql = importer._bulk_output_completion_sql()
    error_sql = importer._bulk_output_error_sql()
    assert '"custom_bulk_schema"."provider_directory_bulk_output_checkpoint"' in validator_sql
    assert '"custom_bulk_schema"."provider_directory_bulk_output_checkpoint"' in completion_sql
    assert '"custom_bulk_schema"."provider_directory_bulk_output_checkpoint"' in error_sql


def test_bulk_stream_state_honors_parse_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """_BulkOutputStreamState honors monolith parse_fhir_resource overrides."""
    parsed_calls: list[str] = []

    def fake_parse(source_id: str, resource: dict[str, Any], **_kwargs: Any) -> tuple[type, dict[str, Any]]:
        parsed_calls.append(f"{source_id}:{resource['id']}")
        return object, {"resource_id": resource["id"]}

    monkeypatch.setattr(importer, "parse_fhir_resource", fake_parse)
    stream_context = importer._BulkOutputStreamContext(
        session=SimpleNamespace(),
        source_record={"source_id": "src-bulk-1", "api_base": "https://fhir.example.org/r4"},
        url="https://fhir.example.org/r4/files/part-1.ndjson",
        model=object,
        resource_type="Practitioner",
        per_resource_limit=0,
        timeout=30,
        run_id="run-bulk-1",
        row_batch_handler=None,
        row_batch_size=10,
        retain_rows=True,
    )
    stream_state = importer._BulkOutputStreamState(stream_context)
    assert stream_state.handle_line(b'{"resourceType": "Practitioner", "id": "p-1"}\n') is None
    assert parsed_calls == ["src-bulk-1:p-1"]
    assert stream_state.retained_rows == [{"resource_id": "p-1"}]


def _fake_bulk_fetch_result(mode: str) -> ResourceFetchResult:
    return ResourceFetchResult(
        model=object,
        rows=[],
        rows_fetched=0,
        rows_written=0,
        pages_fetched=0,
        complete=True,
        row_limit_reached=False,
        page_limit_reached=False,
        hard_page_limit_reached=False,
        next_url_remaining=False,
        fetch_mode=mode,
    )


@pytest.mark.asyncio
async def test_bulk_fetch_dispatch_honors_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """_fetch_bulk_export_resource_rows dispatches through monolith overrides."""
    dispatched_modes: list[str] = []

    async def fake_checkpointed(*_args: Any, **_kwargs: Any) -> ResourceFetchResult:
        dispatched_modes.append("checkpointed")
        return _fake_bulk_fetch_result("checkpointed_bulk_export")

    async def fake_legacy(*_args: Any, **_kwargs: Any) -> ResourceFetchResult:
        dispatched_modes.append("legacy")
        return _fake_bulk_fetch_result("bulk_export")

    async def fake_batch_handler(_model: type, _rows: list[dict[str, Any]]) -> int:
        return 0

    monkeypatch.setattr(importer, "_fetch_checkpointed_bulk_export_resource_rows", fake_checkpointed)
    monkeypatch.setattr(importer, "_fetch_legacy_bulk_export_resource_rows", fake_legacy)

    checkpoint_context = PaginationCheckpointContext(
        canonical_api_base="https://fhir.example.org/r4",
        source_scope_hash="scope-hash-1",
        source_ids=("src-bulk-1",),
        owner_run_id="run-bulk-1",
        acquisition_root_run_id="run-bulk-1",
        retry_of_run_id=None,
        endpoint_id="ep-1",
        dataset_id="ds-1",
    )
    checkpointed_outcome = await importer._fetch_bulk_export_resource_rows(
        {"_pagination_checkpoint_context": checkpoint_context},
        "Practitioner",
        per_resource_limit=0,
        timeout=30,
        run_id="run-bulk-1",
        row_batch_handler=fake_batch_handler,
    )
    legacy_outcome = await importer._fetch_bulk_export_resource_rows(
        {},
        "Practitioner",
        per_resource_limit=0,
        timeout=30,
        run_id="run-bulk-1",
        row_batch_handler=fake_batch_handler,
    )
    assert checkpointed_outcome is not None and checkpointed_outcome.fetch_mode == "checkpointed_bulk_export"
    assert legacy_outcome is not None and legacy_outcome.fetch_mode == "bulk_export"
    assert dispatched_modes == ["checkpointed", "legacy"]


def test_bulk_capability_crypto_and_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Capability encryption honors ambient isolation, os override, and proxy forwarding."""
    monkeypatch.delenv("HLTHPRT_PROVIDER_DIRECTORY_CHECKPOINT_PREVIOUS_KEYS", raising=False)
    monkeypatch.delenv("HLTHPRT_CONTROL_API_TOKEN", raising=False)
    monkeypatch.setenv("HLTHPRT_PROVIDER_DIRECTORY_CHECKPOINT_KEY", "unit-test-bulk-secret-key")
    ciphertext = importer._encrypt_bulk_capability("https://fhir.example.org/r4/status/42")
    assert ciphertext.startswith(importer.BULK_EXPORT_CAPABILITY_CIPHER_PREFIX)
    assert importer._decrypt_bulk_capability(ciphertext) == "https://fhir.example.org/r4/status/42"

    fake_os = SimpleNamespace(getenv=lambda key, default=None: "patched-secret" if "CHECKPOINT_KEY" in key else default)
    monkeypatch.setattr(importer, "os", fake_os)
    assert importer._bulk_checkpoint_primary_secret() == "patched-secret"

    monkeypatch.setattr(importer, "BULK_EXPORT_DEFAULT_CAPABILITY_REFRESH_ATTEMPTS", 7)
    monkeypatch.setattr(importer, "BULK_EXPORT_MAX_CAPABILITY_REFRESH_ATTEMPTS", 5)
    assert importer._bulk_capability_refresh_attempt_limit() == 5

    fake_proxy_calls: list[str] = []
    monkeypatch.setattr(
        importer,
        "source_proxy",
        SimpleNamespace(
            require_direct_transport=lambda mod, src: fake_proxy_calls.append(f"{mod.__name__}:{src['source_id']}")
        ),
    )
    options_map = importer._bulk_export_output_request_options(
        {
            "source_id": "src-proxy-1",
            "api_base": "https://fhir.example.org/r4",
            "metadata_json": {"provider_directory_bulk_export_output_hosts": ["cdn.example.net"]},
        },
        "https://cdn.example.net/out.ndjson",
        requires_access_token=False,
    )
    assert options_map == {"headers": {}, "query_params": {}, "descriptor": None}
    assert fake_proxy_calls == ["process.provider_directory_fhir:src-proxy-1"]


@pytest.mark.asyncio
async def test_bulk_exception_probe_constructor_and_kwarg_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Dynamic exception, probe, constructor, keyword-arg, and cause-chain seams stay intact."""

    class CustomCancelled(Exception):
        pass

    monkeypatch.setattr(importer, "ImportCancelledError", CustomCancelled)

    async def raise_cancelled(*_args: Any, **_kwargs: Any) -> Any:
        raise CustomCancelled("stop")

    monkeypatch.setattr(importer, "_stream_bulk_output_response", raise_cancelled)
    with pytest.raises(CustomCancelled, match="stop"):
        await importer._stream_bulk_export_output_rows(
            SimpleNamespace(),
            {"source_id": "s1", "api_base": "https://fhir.example.org/r4"},
            "https://fhir.example.org/r4/out.ndjson",
            model=object,
            resource_type="Practitioner",
            per_resource_limit=0,
            timeout=10,
            run_id="r1",
            row_batch_handler=None,
            row_batch_size=10,
            retain_rows=True,
        )

    failed_task: asyncio.Task[Any] = asyncio.create_task(raise_cancelled())
    await asyncio.gather(failed_task, return_exceptions=True)
    with pytest.raises(CustomCancelled, match="stop"):
        importer._completed_bulk_output_error(failed_task, {failed_task: (SimpleNamespace(), {})})

    class CustomProbes:
        def __init__(self, owner_probe: Any, stream_probe: Any) -> None:
            self.owner_probe = owner_probe
            self.stream_probe = stream_probe

    monkeypatch.setattr(importer, "_BulkCheckpointProbes", CustomProbes)

    async def noop_probe() -> None:
        return None

    _preclaim, runtime = importer._bulk_fetch_runtime_probes(
        CustomProbes(noop_probe, noop_probe),
        importer.BulkExportFetchOptions(
            timeout=10,
            bulk_export_max_pending_seconds=60,
            run_id="r1",
            row_batch_handler=noop_probe,
            row_batch_size=10,
            retain_rows=False,
        ),
    )
    assert isinstance(runtime, CustomProbes)


@pytest.mark.asyncio
async def test_bulk_sleep_kwarg_validator_override_and_cause_chain(monkeypatch: pytest.MonkeyPatch) -> None:
    """_bulk_export_sleep_after_poll_wait accepts source=, validator honors override, and proof chains TypeError."""
    sleep_durations: list[int] = []

    async def fake_sleep(seconds: int) -> None:
        sleep_durations.append(seconds)

    monkeypatch.setattr(importer.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(importer, "_bulk_export_log", lambda *_a, **_k: None)
    await importer._bulk_export_sleep_after_poll_wait(
        source={"source_id": "src-kw"},
        resource_type="Practitioner",
        poll=2,
        max_polls=5,
        headers={},
        poll_seconds=3,
        status_url="https://fhir.example.org/r4/status/1",
    )
    assert sleep_durations == [3]

    captured_validator_kwargs: list[dict[str, Any]] = []
    monkeypatch.setattr(
        importer,
        "BulkExportOutputValidator",
        lambda **kwargs: captured_validator_kwargs.append(kwargs) or SimpleNamespace(**kwargs),
    )
    importer._bulk_output_validator(
        "https://fhir.example.org/r4/out.ndjson",
        {"accept-ranges": "bytes", "etag": '"strong-etag"', "content-length": "128"},
    )
    assert len(captured_validator_kwargs) == 1
    assert captured_validator_kwargs[0]["content_length_bytes"] == 128

    with pytest.raises(ValueError, match="bulk_export_output_validator_checkpoint_corrupt") as exc_info:
        importer._bulk_output_validator_proof({"content_length_bytes": None})
    assert isinstance(exc_info.value.__cause__, TypeError)


def test_cms_address_digest_binds_bulk_export_modules() -> None:
    """Every discovered bulk_export module is registered alphabetically in _MODULES."""
    expected_modules = ("process.importers.provider_directory.bulk_export", *_discovered_bulk_submodules())
    assert expected_modules == DIGEST_BOUND_BULK_EXPORT_MODULES
    registered_bulk_modules = tuple(
        name
        for name in cms_address._MODULES
        if name == "process.importers.provider_directory.bulk_export"
        or name.startswith("process.importers.provider_directory.bulk_export.")
    )
    assert registered_bulk_modules == expected_modules

    baseline_standard = cms_address._mapping_digest(registry_source=False)
    baseline_registry = cms_address._mapping_digest(registry_source=True)
    assert baseline_standard != baseline_registry

    original_read_bytes = cms_address.Path.read_bytes
    for module_name in DIGEST_BOUND_BULK_EXPORT_MODULES:
        target_path = importlib.import_module(module_name).__file__
        assert target_path is not None

        def _mutated_read_bytes(
            path_obj: Any,
            *,
            _target: str = target_path,
            _orig: Any = original_read_bytes,
        ) -> bytes:
            raw = _orig(path_obj)
            return raw + b"\n# bulk-export-digest-probe\n" if str(path_obj) == _target else raw

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(cms_address.Path, "read_bytes", _mutated_read_bytes)
            assert cms_address._mapping_digest(registry_source=False) != baseline_standard
            assert cms_address._mapping_digest(registry_source=True) != baseline_registry
