# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory/acquisition extraction."""

from __future__ import annotations

import importlib
import inspect
import subprocess
import sys
from typing import Any

import pytest

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import acquisition

importer = importlib.import_module("process.provider_directory_fhir")

ACQUISITION_SUBMODULES = (
    "process.importers.provider_directory.acquisition.census",
    "process.importers.provider_directory.acquisition.http_fetch",
    "process.importers.provider_directory.acquisition.last_updated_plan",
    "process.importers.provider_directory.acquisition.last_updated_proof",
    "process.importers.provider_directory.acquisition.last_updated_runner",
    "process.importers.provider_directory.acquisition.last_updated_staging",
    "process.importers.provider_directory.acquisition.linked_resources",
    "process.importers.provider_directory.acquisition.pagination_links",
    "process.importers.provider_directory.acquisition.partition_fetch",
    "process.importers.provider_directory.acquisition.probing",
    "process.importers.provider_directory.acquisition.resource_fetch",
    "process.importers.provider_directory.acquisition.resource_fetch_models",
    "process.importers.provider_directory.acquisition.resource_fetch_page",
    "process.importers.provider_directory.acquisition.resource_fetch_setup",
    "process.importers.provider_directory.acquisition.scan_roles",
    "process.importers.provider_directory.acquisition.uhc_plan_graph",
)

DIGEST_BOUND_ACQUISITION_MODULES = (
    "process.importers.provider_directory.acquisition",
    *ACQUISITION_SUBMODULES,
)

INTERNAL_ACQUISITION_EXPORTS = frozenset(
    {
        "_ResourceFetchState",
        "cancel_prefetched_page",
        "prepare_resource_fetch",
        "process_single_resource_page",
    }
)

EXPECTED_FETCH_RESOURCE_ROWS_PARAMS: tuple[tuple[str, object], ...] = (
    ("source_record", inspect.Parameter.empty),
    ("resource_type", inspect.Parameter.empty),
    ("per_resource_limit", inspect.Parameter.empty),
    ("page_limit", inspect.Parameter.empty),
    ("page_count", inspect.Parameter.empty),
    ("timeout", inspect.Parameter.empty),
    ("run_id", inspect.Parameter.empty),
    ("row_batch_handler", None),
    ("row_batch_size", importer.DEFAULT_STREAM_BATCH_SIZE),
    ("retain_rows", True),
    ("cancel_ctx", None),
    ("cancel_task", None),
    ("bulk_export", False),
    ("bulk_export_max_pending_seconds", importer.DEFAULT_BULK_EXPORT_MAX_PENDING_SECONDS),
    ("deadline_seconds", 0),
    ("pagination_checkpoint", None),
    ("deferred_materialization", False),
    ("timing_progress_callback", None),
)


def test_acquisition_imports_without_loading_monolith() -> None:
    """Importing acquisition subpackage never transitively loads process.provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.acquisition; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_acquisition_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted acquisition symbol keeps exact object identity on the monolith."""
    submodule_exports: set[str] = set()
    for module_name in ACQUISITION_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(acquisition, symbol_name) is getattr(module, symbol_name)
            if symbol_name not in INTERNAL_ACQUISITION_EXPORTS:
                assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
                assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(acquisition.__all__) == submodule_exports


def test_fetch_resource_rows_signature_contract() -> None:
    """The thin monolith shim preserves the exact 18-parameter _fetch_resource_rows signature."""
    sig = inspect.signature(importer._fetch_resource_rows)
    actual_params = tuple((name, param.default) for name, param in sig.parameters.items())
    assert actual_params == EXPECTED_FETCH_RESOURCE_ROWS_PARAMS
    positional_names = [
        name
        for name, param in sig.parameters.items()
        if param.kind in {inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD}
    ]
    assert positional_names == ["source_record", "resource_type"]


@pytest.mark.asyncio
async def test_fetch_resource_rows_honors_monolith_fetch_override(monkeypatch: pytest.MonkeyPatch) -> None:
    """Extracted paged resource fetch loop honors monkeypatches on process.provider_directory_fhir."""
    fetched_urls: list[str] = []

    async def fake_fetch_source_json(
        source_record: dict[str, Any],
        request_url: str,
        *,
        timeout: int,
    ) -> tuple[int, dict[str, Any], None, int]:
        fetched_urls.append(request_url)
        return (
            200,
            {
                "resourceType": "Bundle",
                "type": "searchset",
                "entry": [
                    {
                        "fullUrl": "https://example.org/fhir/Practitioner/p-1",
                        "resource": {"resourceType": "Practitioner", "id": "p-1"},
                    }
                ],
                "link": [],
            },
            None,
            12,
        )

    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch_source_json)
    fetch_outcome = await importer._fetch_resource_rows(
        {"source_id": "src-test", "api_base": "https://example.org/fhir"},
        "Practitioner",
        per_resource_limit=10,
        page_limit=2,
        page_count=10,
        timeout=5,
        run_id="run-1",
    )
    assert fetch_outcome is not None
    assert fetch_outcome.complete is True
    assert fetch_outcome.rows_fetched == 1
    assert fetch_outcome.pages_fetched == 1
    assert len(fetched_urls) == 1


@pytest.mark.asyncio
async def test_run_source_probe_batch_honors_monolith_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Decomposed _run_source_probe_batch honors monolith probe and upsert patches."""
    upserted_models: list[str] = []

    async def fake_probe_with_deadline(
        directory: Any,
        source_row: dict[str, Any],
        *,
        isolate_tls: bool,
        timeout: int,
        run_id: str | None,
        hard_timeout: int,
    ) -> tuple[dict[str, Any], dict[str, Any] | None]:
        assert directory is importer
        return (
            {
                "status": "valid",
                "http_status": 200,
                "response_time_ms": 5,
                "url": "https://example.org/fhir/metadata",
                "api_base": "https://example.org/fhir",
                "error": None,
                "run_id": run_id,
                "credential": None,
            },
            {"resourceType": "CapabilityStatement", "fhirVersion": "4.0.1", "rest": []},
        )

    async def fake_upsert_rows(model: type, batch_rows: list[dict[str, Any]]) -> int:
        upserted_models.append(model.__name__)
        return len(batch_rows)

    async def fake_mark_progress(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(importer.source_selection, "probe_with_deadline", fake_probe_with_deadline)
    monkeypatch.setattr(importer, "_upsert_rows", fake_upsert_rows)
    monkeypatch.setattr(importer, "_mark_provider_directory_progress", fake_mark_progress)
    monkeypatch.setattr(importer, "_probe_flush_every", lambda: 1)

    probed_total, valid_total, valid_ids = await importer._run_source_probe_batch(
        [{"source_id": "src-probe-1", "api_base": "https://example.org/fhir"}],
        timeout=5,
        concurrency=1,
        run_id="run-probe-1",
    )
    assert (probed_total, valid_total, valid_ids) == (1, 1, {"src-probe-1"})
    assert "ProviderDirectorySource" in upserted_models
    assert "ProviderDirectoryCapability" in upserted_models


@pytest.mark.parametrize("registry_source", (False, True))
@pytest.mark.parametrize("module_name", DIGEST_BOUND_ACQUISITION_MODULES)
def test_cms_mapper_digest_binds_acquisition_modules(
    monkeypatch: pytest.MonkeyPatch,
    module_name: str,
    registry_source: bool,
) -> None:
    """Mutating any extracted acquisition module invalidates both CMS mapper digest modes."""
    original_digest = cms_address._mapping_digest(registry_source=registry_source)
    module_file = importlib.import_module(module_name).__file__
    assert module_file is not None
    target_path = cms_address.Path(module_file)
    original_read_bytes = cms_address.Path.read_bytes

    def mutated_read_bytes(path: cms_address.Path) -> bytes:
        raw_bytes = original_read_bytes(path)
        return raw_bytes + b"\n# mutated acquisition submodule\n" if path == target_path else raw_bytes

    monkeypatch.setattr(cms_address.Path, "read_bytes", mutated_read_bytes)
    assert cms_address._mapping_digest(registry_source=registry_source) != original_digest


@pytest.mark.asyncio
async def test_malformed_continuation_raises_before_flush_without_prefetch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Malformed continuation URLs fail before checkpoint flush even when prefetch is off."""
    flushed_batches: list[int] = []

    async def fake_fetch_source_json(
        source_record: dict[str, Any],
        request_url: str,
        *,
        timeout: int,
    ) -> tuple[int, dict[str, Any], None, int]:
        return (
            200,
            {
                "resourceType": "Bundle",
                "type": "searchset",
                "entry": [
                    {
                        "fullUrl": "https://example.org/fhir/Practitioner/p-1",
                        "resource": {"resourceType": "Practitioner", "id": "p-1"},
                    }
                ],
                "link": [{"relation": "next", "url": "https://example.org/fhir/Practitioner?cursor=\ud800"}],
            },
            None,
            5,
        )

    async def fake_batch_handler(_model: type, batch_entries: list[dict[str, Any]]) -> int:
        flushed_batches.append(len(batch_entries))
        return len(batch_entries)

    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch_source_json)
    with pytest.raises(UnicodeEncodeError):
        await importer._fetch_resource_rows(
            {"source_id": "src-test", "api_base": "https://example.org/fhir"},
            "Practitioner",
            per_resource_limit=10,
            page_limit=1,
            page_count=10,
            timeout=5,
            run_id="run-1",
            row_batch_handler=fake_batch_handler,
            row_batch_size=10,
        )
    assert flushed_batches == []


@pytest.mark.asyncio
async def test_scan_roles_honors_stream_buffer_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Monolith monkeypatch on _StreamedResourceRowBuffer is honored by scan_roles."""
    buffer_calls: list[type] = []

    class FakeBuffer:
        rows_written = 0

        def __init__(self, *, model: type, **_kwargs: Any) -> None:
            buffer_calls.append(model)

        async def flush(self) -> None:
            return None

    async def empty_seeds(*_args: Any, **_kwargs: Any) -> Any:
        if False:
            yield ("", "", "")

    async def noop_seen(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(importer, "_StreamedResourceRowBuffer", FakeBuffer)
    monkeypatch.setattr(importer, "_mark_checkpointed_reverse_lookup_roles_seen", noop_seen)
    monkeypatch.setattr(importer, "_iter_scan_practitioner_role_seed_rows", empty_seeds)
    monkeypatch.setattr(importer, "_scan_practitioner_role_reverse_lookup_concurrency", lambda: 1)

    scan_outcome = await importer._fetch_scan_practitioner_role_rows(
        {"source_id": "src-scan", "api_base": "https://example.org/fhir"},
        {},
        importer.ScanPractitionerRoleFetchOptions(
            per_resource_limit=10,
            page_limit=1,
            page_count=10,
            timeout=5,
            run_id="run-scan",
        ),
    )
    assert scan_outcome.fetch_mode == "source_specific_deferred"
    assert buffer_calls == [importer.ProviderDirectoryPractitionerRole]


@pytest.mark.asyncio
async def test_fetch_resource_rows_honors_prefetch_state_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Monolith monkeypatch on RestPagePrefetchState is honored by _ResourceFetchState."""
    prefetch_calls: list[str] = []

    class FakePrefetchState(importer.RestPagePrefetchState):
        def __init__(self) -> None:
            prefetch_calls.append("created")
            super().__init__()

    async def fake_fetch_empty(*_args: Any, **_kwargs: Any) -> tuple[int, dict[str, Any], None, int]:
        return 200, {"resourceType": "Bundle", "type": "searchset", "entry": [], "link": []}, None, 1

    monkeypatch.setattr(importer, "RestPagePrefetchState", FakePrefetchState)
    monkeypatch.setattr(importer, "_fetch_source_json", fake_fetch_empty)
    fetch_outcome = await importer._fetch_resource_rows(
        {"source_id": "src-scan", "api_base": "https://example.org/fhir"},
        "Practitioner",
        per_resource_limit=1,
        page_limit=1,
        page_count=1,
        timeout=5,
        run_id="run-scan",
    )
    assert fetch_outcome is not None
    assert prefetch_calls == ["created"]


@pytest.mark.asyncio
async def test_partition_dispatch_explicit_none_does_not_fall_through_to_rest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a partitioned fetch handler returns None, REST paging is not entered."""
    rest_calls: list[str] = []

    async def fake_partition_config(*_args: Any, **_kwargs: Any) -> tuple[object, None, None]:
        return object(), None, None

    async def fake_partition_fetch(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def unexpected_rest_fetch(*_args: Any, **_kwargs: Any) -> Any:
        rest_calls.append("called")
        raise AssertionError("REST fetch must not execute after partition dispatch")

    monkeypatch.setattr(importer.time_partition, "resource_partition_config", fake_partition_config)
    monkeypatch.setattr(importer, "_fetch_last_updated_partition_resource_rows", fake_partition_fetch)
    monkeypatch.setattr(importer, "_fetch_source_json", unexpected_rest_fetch)
    monkeypatch.setattr(importer.highmark, "with_retained_companion_progress", lambda outcome, _progress: outcome)

    partition_outcome = await importer._fetch_resource_rows(
        {
            "source_id": "src-part",
            "api_base": "https://example.org/fhir",
            "metadata_json": {importer.LAST_UPDATED_PARTITION_METADATA_KEY: {"enabled": True}},
        },
        "Practitioner",
        per_resource_limit=10,
        page_limit=1,
        page_count=10,
        timeout=5,
        run_id="run-part",
    )
    assert partition_outcome is None
    assert rest_calls == []


@pytest.mark.asyncio
async def test_probe_batch_sets_explicit_none_fhir_version_when_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CapabilityStatement without fhirVersion preserves explicit None on the source update map."""
    captured_source_updates: list[dict[str, Any]] = []

    async def fake_probe_with_deadline(*_args: Any, **_kwargs: Any) -> tuple[dict[str, Any], dict[str, Any]]:
        return (
            {
                "status": "valid",
                "http_status": 200,
                "response_time_ms": 5,
                "url": "https://example.org/fhir/metadata",
                "api_base": "https://example.org/fhir",
                "error": None,
                "run_id": "run-probe-2",
                "credential": None,
            },
            {"resourceType": "CapabilityStatement", "rest": []},
        )

    async def fake_upsert_rows(model: type, batch_entries: list[dict[str, Any]]) -> int:
        if model is importer.ProviderDirectorySource:
            captured_source_updates.extend(batch_entries)
        return len(batch_entries)

    async def fake_mark_progress(*_args: Any, **_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(importer.source_selection, "probe_with_deadline", fake_probe_with_deadline)
    monkeypatch.setattr(importer, "_upsert_rows", fake_upsert_rows)
    monkeypatch.setattr(importer, "_mark_provider_directory_progress", fake_mark_progress)
    monkeypatch.setattr(importer, "_probe_flush_every", lambda: 1)

    await importer._run_source_probe_batch(
        [{"source_id": "src-probe-2", "api_base": "https://example.org/fhir"}],
        timeout=5,
        concurrency=1,
        run_id="run-probe-2",
    )
    assert len(captured_source_updates) == 1
    assert "fhir_version" in captured_source_updates[0]
    assert captured_source_updates[0]["fhir_version"] is None
