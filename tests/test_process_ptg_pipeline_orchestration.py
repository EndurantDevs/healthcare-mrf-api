# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Unit tests for the decomposed ``process.ptg_pipeline`` orchestration package."""

from __future__ import annotations

import contextlib
import datetime
import importlib
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from process.ptg_pipeline import (
    allowed_publish,
    artifact_handoff,
    candidate_reuse,
    cli_entrypoint,
    compat,
    fenced_persistence,
    job_identity,
    lease_execution,
    lease_models,
    lease_orchestrator,
    lease_setup,
    manifest_copy,
    pointer_reconciliation,
    reused_publish,
    shared_v3_metadata,
    strict_v3_parse,
    terminal_lifecycle,
    toc_processing,
)

facade: Any = importlib.import_module("process.ptg")

PIPELINE_MODULES = (
    "process.ptg_pipeline",
    "process.ptg_pipeline.compat",
    "process.ptg_pipeline.allowed_publish",
    "process.ptg_pipeline.artifact_handoff",
    "process.ptg_pipeline.candidate_reuse",
    "process.ptg_pipeline.cli_entrypoint",
    "process.ptg_pipeline.fenced_persistence",
    "process.ptg_pipeline.job_identity",
    "process.ptg_pipeline.lease_execution",
    "process.ptg_pipeline.lease_models",
    "process.ptg_pipeline.lease_orchestrator",
    "process.ptg_pipeline.lease_setup",
    "process.ptg_pipeline.manifest_copy",
    "process.ptg_pipeline.pointer_reconciliation",
    "process.ptg_pipeline.reused_publish",
    "process.ptg_pipeline.shared_v3_metadata",
    "process.ptg_pipeline.strict_v3_parse",
    "process.ptg_pipeline.terminal_lifecycle",
    "process.ptg_pipeline.toc_processing",
)


@pytest.mark.parametrize("module_name", PIPELINE_MODULES)
def test_ptg_pipeline_module_imports_standalone_in_fresh_process(module_name: str) -> None:
    """Each extracted pipeline module imports standalone without circular-import errors."""
    completed = subprocess.run(
        [sys.executable, "-c", f"import {module_name}"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_ptg_facade_reexports_extracted_pipeline_symbols() -> None:
    """Facade re-exports resolve to identical objects in ``process.ptg_pipeline``."""
    expected_pairs = (
        (allowed_publish, "_process_allowed_snapshot_files"),
        (allowed_publish, "_publish_allowed_snapshot"),
        (artifact_handoff, "_collect_ptg2_manifest_sidecar_artifacts"),
        (artifact_handoff, "_collect_manifest_artifacts"),
        (artifact_handoff, "_bound_tax_identity_source_artifacts"),
        (candidate_reuse, "_resume_validated_candidate"),
        (candidate_reuse, "_validated_candidate_reuse_state"),
        (cli_entrypoint, "_forwarded_main_arguments"),
        (cli_entrypoint, "_guard_ptg_main_artifact_lease"),
        (fenced_persistence, "_push_ptg2_objects"),
        (fenced_persistence, "_push_fenced_import_run"),
        (fenced_persistence, "full_rebuild_failure_metrics"),
        (job_identity, "_ptg2_deterministic_snapshot_id"),
        (job_identity, "_allowed_amount_metrics_from_results"),
        (job_identity, "_full_rebuild_proof_metrics"),
        (manifest_copy, "_emit_ptg2_publish_progress"),
        (manifest_copy, "_ptg2_source_import_lock"),
        (manifest_copy, "_merge_ptg2_manifest_files"),
        (pointer_reconciliation, "_reconcile_already_published_snapshot"),
        (pointer_reconciliation, "_already_published_result"),
        (reused_publish, "_publish_reused_shared_v3_snapshot"),
        (shared_v3_metadata, "_reused_shared_v3_serving_index"),
        (shared_v3_metadata, "_annotate_v3_result_identity"),
        (shared_v3_metadata, "_publish_shared_v3_source_dictionary"),
        (strict_v3_parse, "_record_v3_scanner_summary"),
        (strict_v3_parse, "_StageTimer"),
        (strict_v3_parse, "_PendingStrictV3State"),
        (strict_v3_parse, "_claim_strict_v3_file_result"),
        (terminal_lifecycle, "_persist_completed_ptg2_import_run"),
        (terminal_lifecycle, "_mark_ptg2_import_failed"),
        (terminal_lifecycle, "_should_preserve_after_failed_import_cleanup"),
        (toc_processing, "_toc_file_url_match_tokens"),
        (toc_processing, "_load_table_of_contents_artifact"),
        (toc_processing, "_record_in_network_file_provenance"),
    )
    for module, symbol_name in expected_pairs:
        assert getattr(facade, symbol_name) is getattr(module, symbol_name)


def test_shared_v3_publisher_sources_include_all_ptg_pipeline_modules() -> None:
    """Publisher identity digest covers every Python module under ``process/ptg_pipeline/``."""
    source_root = Path(facade.__file__).resolve().parent
    repo_root = source_root.parent
    v3_sources = facade._shared_v3_publisher_sources(source_root, include_provider_graph_v4=False)
    v4_sources = facade._shared_v3_publisher_sources(source_root, include_provider_graph_v4=True)
    v3_rel_paths = {path.relative_to(repo_root).as_posix() for path in v3_sources}
    v4_rel_paths = {path.relative_to(repo_root).as_posix() for path in v4_sources}
    discovered_modules = {
        path.relative_to(repo_root).as_posix() for path in (source_root / "ptg_pipeline").glob("*.py")
    }
    assert discovered_modules
    assert discovered_modules <= v3_rel_paths
    assert discovered_modules <= v4_rel_paths
    assert all(path.is_file() for path in v4_sources)


def test_compat_helpers_resolve_facade_overrides_and_logger(monkeypatch: pytest.MonkeyPatch) -> None:
    """Compatibility helpers honor monkeypatches on ``process.ptg``."""

    def default_fn() -> str:
        return "default"

    assert compat.ptg_override("_nonexistent_symbol_for_test", default_fn) is default_fn
    monkeypatch.setattr(facade, "_record_v3_scanner_summary", default_fn)
    assert compat.ptg_override("_record_v3_scanner_summary", strict_v3_parse._record_v3_scanner_summary) is default_fn
    assert compat.ptg_attr("_record_v3_scanner_summary") is default_fn
    assert compat.ptg_logger().name == "process.ptg"


def test_record_v3_scanner_summary_records_serving_runs_and_row_count() -> None:
    """Scanner summary extraction records partition files, code dicts, and serving row counts."""
    deferred: dict[str, list[dict[str, Any]]] = {"serving_run": [], "serving_code_dictionary": []}
    counters = {"serving": 0}
    strict_v3_parse._record_v3_scanner_summary(
        {
            "serving_run_partition_files": [{"path": "/tmp/run-0.bin", "row_count": 7}],
            "serving_run_code_dictionary_files": [{"path": "/tmp/dict-0.bin"}],
            "serving_run_rows": 7,
        },
        deferred,
        counters,
    )
    assert counters["serving"] == 7
    assert deferred["serving_run"] == [{"path": "/tmp/run-0.bin", "row_count": 7}]
    assert deferred["serving_code_dictionary"] == [{"path": "/tmp/dict-0.bin"}]


def test_build_initial_lease_state_validation_and_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Initial lease state builder validates direct requests and forwards facade overrides."""
    monkeypatch.setattr(facade, "set_live_progress_context", lambda **_kwargs: "live-token")
    monkeypatch.setattr(facade, "fetch_max_bytes", lambda _default: 1024)
    monkeypatch.setattr(facade, "is_provider_graph_v4_enabled", lambda: False)
    monkeypatch.setattr(facade, "_should_auto_activate_ptg2_candidates", lambda: True)
    monkeypatch.setattr(facade, "PTG2_DEFAULT_KEEP_PARTIAL_ARTIFACTS", True)

    with pytest.raises(ValueError, match="provider_ref_url is not supported"):
        lease_models.build_initial_lease_state(
            lease_models.LeaseRunRequest(
                in_network_url="https://example.test/rates.json",
                provider_ref_url="https://example.test/refs.json",
                source_key="example-source",
                import_month=datetime.date(2026, 7, 1),
            )
        )

    with pytest.raises(ValueError, match="PTG imports require --source-key"):
        lease_models.build_initial_lease_state(
            lease_models.LeaseRunRequest(
                in_network_url="https://example.test/rates.json",
                source_key=None,
                test_mode=False,
                import_month=datetime.date(2026, 7, 1),
            )
        )

    with pytest.raises(ValueError, match="cannot truncate"):
        lease_models.build_initial_lease_state(
            lease_models.LeaseRunRequest(
                in_network_urls=["https://example.test/a.json", "https://example.test/b.json"],
                max_files=1,
                source_key="example-source",
                import_month="2026-07",
            )
        )

    state = lease_models.build_initial_lease_state(
        lease_models.LeaseRunRequest(
            in_network_url="https://example.test/rates.json",
            source_key="Example_Source",
            import_month="2026-07",
            source_network_names=["Beta", "alpha"],
        )
    )
    assert state.source_key_val == "example_source"
    assert state.source_network_name_values == ["alpha", "Beta"]
    assert state.live_token == "live-token"
    assert state.max_bytes == 1024
    assert state.options_by_name["keep_partial_artifacts"] is True
    assert state.shared_layout_build_token == ""
    assert state.preflight_inputs()["in_network_url"] == "https://example.test/rates.json"


def test_build_initial_lease_state_rejects_mixed_direct_and_protected_selectors() -> None:
    """Direct LeaseRunRequest construction rejects combining in_network_urls with other selectors."""
    for conflicting_request in (
        lease_models.LeaseRunRequest(
            in_network_urls=["https://example.test/a.json", "https://example.test/b.json"],
            source_key="example-source",
            import_month="2026-07",
            direct_rate_file_intent_sha256="a" * 64,
        ),
        lease_models.LeaseRunRequest(
            in_network_urls=["https://example.test/a.json", "https://example.test/b.json"],
            source_key="example-source",
            import_month="2026-07",
            provider_ref_url="https://example.test/refs.json",
        ),
        lease_models.LeaseRunRequest(
            in_network_urls=["https://example.test/a.json", "https://example.test/b.json"],
            source_key="example-source",
            import_month="2026-07",
            frozen_rate_file_set_contract="frozen_rate_file_set_v1",
        ),
    ):
        with pytest.raises(ValueError, match="cannot mix direct or protected selectors"):
            lease_models.build_initial_lease_state(conflicting_request)


def test_select_supported_jobs_dedupes_and_splits_lanes() -> None:
    """Job selection deduplicates jobs, honors max_files, and splits in-network vs allowed lanes."""
    request = lease_models.LeaseRunRequest(max_files=2)
    state: Any = SimpleNamespace(
        request=request,
        jobs=[
            {"type": "in_network", "url": "https://example.test/a.json"},
            {"type": "in_network", "url": "https://example.test/a.json"},
            {"type": "allowed_amounts", "url": "https://example.test/allowed.json"},
            {"type": "in_network", "url": "https://example.test/b.json"},
        ],
        selected_jobs=[],
        allowed_jobs=[],
        jobs_discovered_before_dedupe=4,
        duplicate_jobs_skipped=1,
        toc_failures=[],
        failure_report_by_field={},
    )
    lease_setup._select_supported_jobs(state)
    assert len(state.selected_jobs) == 1
    assert len(state.allowed_jobs) == 1
    assert state.selected_jobs[0]["url"] == "https://example.test/a.json"
    assert state.allowed_jobs[0]["url"] == "https://example.test/allowed.json"


def test_allocate_strict_v3_scratch_cleans_up_on_partial_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Partial scratch allocation failures clean up previously created files and directories."""
    temp_root = tmp_path / "tmp"
    artifact_root = tmp_path / "artifacts"
    temp_root.mkdir()
    artifact_root.mkdir()
    monkeypatch.setattr(facade, "ptg2_temp_parent", lambda: temp_root)
    monkeypatch.setattr(facade, "resolve_ptg2_artifact_dir", lambda: artifact_root)
    monkeypatch.setattr(
        facade,
        "build_manifest_sidecar_paths",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("sidecar path boom")),
    )
    request = strict_v3_parse.StrictV3ParseRequest(
        file_path=str(tmp_path / "rates.json"),
        file_id=1,
        meta={},
        plan_info=None,
        test_mode=True,
        import_log_cls=object,
        source_url="https://example.test/rates.json",
        source_version=None,
        snapshot_id="snap-1",
        coverage_scope_id="scope-1",
        import_month=datetime.date(2026, 7, 1),
    )
    with pytest.raises(RuntimeError, match="sidecar path boom"):
        strict_v3_parse._allocate_strict_v3_scratch(request, {"plan_id": "plan-1"})
    assert list(temp_root.iterdir()) == []
    assert list((artifact_root / "serving").iterdir()) == []


@pytest.mark.asyncio
async def test_stage_and_optionally_activate_validates_key_and_candidate_attributes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deferred staging rejects invalid snapshot keys before progress and requires candidate_attributes."""
    emitted_stages: list[str] = []
    monkeypatch.setattr(facade, "_emit_ptg2_publish_progress", lambda stage, **_kw: emitted_stages.append(stage))

    async def fake_stage(**_kwargs: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(facade, "_stage_ptg2_source_candidate", fake_stage)
    base_state: Any = SimpleNamespace(
        snapshot_id="snap-1",
        import_run_id="run-1",
        import_month_value=datetime.date(2026, 7, 1),
        now=datetime.datetime(2026, 7, 1, 0, 0, 0),
        previous_snapshot_id=None,
        source_key_val="src-1",
        serving_index={"shared_snapshot_key": "not-an-int"},
        shared_input_identity=SimpleNamespace(coverage_scope_id=b"\x01", logical_plans=()),
        candidate_stage_flags_by_name={"staged": False},
        should_auto_activate_candidates=False,
    )
    with pytest.raises(ValueError):
        await lease_orchestrator._stage_and_optionally_activate(base_state, base_state.now, {}, {})
    assert emitted_stages == []

    base_state.serving_index["shared_snapshot_key"] = 7
    with pytest.raises(KeyError, match="candidate_attributes"):
        await lease_orchestrator._stage_and_optionally_activate(base_state, base_state.now, {}, {})
    assert emitted_stages == ["staging validated candidate"]


@pytest.mark.asyncio
async def test_toc_and_manifest_copy_facade_overrides_take_effect(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patched TOC URL filters and manifest copy task defaults take effect at runtime."""
    monkeypatch.setattr(facade, "PTG2_DEFAULT_MANIFEST_DIRECT_COPY_TASKS", 9)
    monkeypatch.delenv(facade.PTG2_MANIFEST_DIRECT_COPY_TASKS_ENV, raising=False)
    assert manifest_copy._manifest_copy_task_count() == 9

    monkeypatch.setattr(facade, "_is_requested_toc_body_file_url", lambda _url, _tokens: False)
    state = toc_processing._TocCollectionState(body_file_limit=None, file_url_match_tokens=[])
    request = toc_processing.TocProcessRequest(
        toc_url="https://example.test/index.json",
        classes={"PTGFile": object, "ImportLog": object},
        test_mode=False,
    )
    toc_processing._collect_structure_entries(
        request,
        {
            "reporting_plans": [{"plan_id": "p1", "plan_id_type": "ein", "plan_name": "Plan 1"}],
            "in_network_files": [{"location": "https://example.test/rates.json"}],
        },
        {"reporting_entity_name": "Example"},
        state,
    )
    assert state.jobs == []


def test_facade_retains_strict_v3_parser_code_object_hooks() -> None:
    """Strict V3 wrapper functions remain directly on ``process.ptg``."""
    reloaded = importlib.import_module("process.ptg")
    assert "_parse_in_network_artifact" in reloaded._process_in_network_file.__code__.co_names
    assert "_parse_in_network_file_strict_v3" in reloaded._parse_in_network_artifact.__code__.co_names
    assert reloaded.main is reloaded.run_ptg_command
    assert reloaded.main.__name__ == "main"
    assert hasattr(lease_execution, "execute_bounded_in_network_scans")
    assert hasattr(lease_orchestrator, "run_main_with_artifact_lease")


def test_extracted_persistence_honors_facade_address_refresh_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Address refresh toggles monkeypatched on ``process.ptg`` take effect in ``fenced_persistence``."""
    monkeypatch.setattr(facade, "PTG2_AUTO_ADDRESS_REFRESH_ENABLED", True)
    monkeypatch.setattr(facade, "PTG2_AUTO_ADDRESS_REFRESH_TEST_ENABLED", True)
    monkeypatch.setattr(facade, "PTG2_AUTO_ADDRESS_REFRESH_LIMIT_PER_SOURCE", 5)
    monkeypatch.setattr(facade, "PTG2_AUTO_ADDRESS_REFRESH_PUBLISH", False)

    assert fenced_persistence._ptg2_auto_address_refresh_enabled(test_mode=True) == (True, None)
    request = fenced_persistence._ptg2_auto_address_refresh_payload(
        source_key="src-1",
        snapshot_id="snap-1",
        import_run_id="run-1",
        test_mode=True,
    )
    assert request["params"]["publish"] is False
    assert request["params"]["limit_per_source"] == 5
    assert request["params"]["test_mode"] is True


@pytest.mark.asyncio
async def test_address_refresh_missing_run_reports_enqueue_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing admission run mapping must report enqueue_failed instead of false queued."""
    monkeypatch.setattr(facade, "PTG2_AUTO_ADDRESS_REFRESH_ENABLED", True)
    monkeypatch.setattr(facade, "PTG2_AUTO_ADDRESS_REFRESH_TEST_ENABLED", True)
    fake_control = SimpleNamespace(create_import_run=AsyncMock(return_value=(None, True)))
    monkeypatch.setitem(sys.modules, "api.control_imports", fake_control)

    result = await fenced_persistence._enqueue_address_refresh_after_import(
        source_key="src-1",
        snapshot_id="snap-1",
        import_run_id="run-1",
        test_mode=True,
        source_scoped_compact=True,
        has_serving_files=True,
    )
    assert result["status"] == "enqueue_failed"


@pytest.mark.asyncio
async def test_extracted_ptg_modules_honor_facade_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Patched helpers on ``process.ptg`` are observed by all seven extracted modules."""
    cleanup_entries = Mock()
    cleanup_graphs = Mock()
    monkeypatch.setattr(facade, "_cleanup_manifest_copy_entries", cleanup_entries)
    monkeypatch.setattr(facade, "_cleanup_strict_v3_graph_artifacts", cleanup_graphs)
    monkeypatch.setattr(facade, "_cleanup_failed_ptg2_source_state", AsyncMock())
    monkeypatch.setattr(facade, "_is_failed_shared_layout_abandoned", AsyncMock(return_value=True))
    monkeypatch.setattr(terminal_lifecycle, "_should_preserve_failed_candidate_tables", AsyncMock(return_value=False))
    pending = strict_v3_parse._PendingStrictV3State(
        copy_entries_by_kind={"serving_run": [{"path": "/nonexistent"}]},
        graph_artifacts_map={"g": [{"path": "/nonexistent"}]},
    )
    cleanup_ctx = terminal_lifecycle._FailedImportCleanupContext(
        serving_index={},
        snapshot_id="snap-1",
        import_run_id="run-1",
        source_key="src-1",
        is_known_published=False,
        candidate_staged=False,
        shared_layout_reservation=None,
        shared_layout_build_token="",
        shared_storage_generation="v4",
        failure_report_by_field={},
        pending_strict_v3=pending,
    )
    assert await terminal_lifecycle._should_preserve_after_failed_import_cleanup(cleanup_ctx) is False
    cleanup_entries.assert_called_once_with({"serving_run": [{"path": "/nonexistent"}]})
    cleanup_graphs.assert_called_once_with({"g": [{"path": "/nonexistent"}]})

    # candidate_reuse: _validated_candidate_reuse_state + _activate_reused_candidate
    fake_state = candidate_reuse._CandidateReuseState(
        manifest={"serving_index": {}},
        activation={},
        serving_index={},
        allowed_amount_index=None,
    )
    val_mock = AsyncMock(return_value=fake_state)
    act_mock = AsyncMock(return_value=({"ok": True}, None))
    monkeypatch.setattr(facade, "_validated_candidate_reuse_state", val_mock)
    monkeypatch.setattr(facade, "_activate_reused_candidate", act_mock)
    resumed = await candidate_reuse._resume_validated_candidate(
        snapshot_attributes={},
        snapshot_id="snap-1",
        source_key="src-1",
        import_month=datetime.date(2026, 7, 1),
        auto_activate=True,
    )
    assert resumed["pointer_reconciliation"] == {"ok": True}
    val_mock.assert_awaited_once()
    act_mock.assert_awaited_once()

    # cli_entrypoint: validate_collection_main_inputs
    validate_inputs = Mock(side_effect=ValueError("patched validator"))
    monkeypatch.setattr(facade, "validate_collection_main_inputs", validate_inputs)
    with pytest.raises(ValueError, match="patched validator"):
        await cli_entrypoint._guard_ptg_main_artifact_lease({"import_id": "i1"})
    validate_inputs.assert_called_once()


@pytest.mark.asyncio
async def test_extracted_persistence_identity_pointer_and_metadata_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Patched persistence, identity, pointer, and metadata helpers take effect."""
    # fenced_persistence: _write_fenced_ptg2_plan_months
    write_months = AsyncMock()
    monkeypatch.setattr(facade, "_write_fenced_ptg2_plan_months", write_months)

    @contextlib.asynccontextmanager
    async def fake_tx():
        yield "sess"

    monkeypatch.setattr(facade, "db", SimpleNamespace(transaction=fake_tx))
    await fenced_persistence._push_fenced_ptg2_plan_months([{"snapshot_id": "s1"}])
    write_months.assert_awaited_once_with("sess", plan_month_entries=[{"snapshot_id": "s1"}])

    # job_identity: _ptg2_snapshot_content_options
    opts_mock = Mock(return_value={"custom": "patched"})
    monkeypatch.setattr(facade, "_ptg2_snapshot_content_options", opts_mock)
    job_identity._ptg2_deterministic_snapshot_id(
        import_month=datetime.date(2026, 7, 1),
        import_id="imp-1",
        option_by_name={},
    )
    opts_mock.assert_called_once()

    # pointer_reconciliation: _published_snapshot_manifest
    manifest_mock = Mock(return_value={"serving_index": {"table": "t1"}})
    monkeypatch.setattr(facade, "_published_snapshot_manifest", manifest_mock)
    assert pointer_reconciliation._published_snapshot_serving_index({}) == {"table": "t1"}
    manifest_mock.assert_called_once()

    # shared_v3_metadata: _validate_reused_shared_contract
    contract_mock = Mock(side_effect=RuntimeError("patched contract"))
    monkeypatch.setattr(facade, "_validate_reused_shared_contract", contract_mock)
    with pytest.raises(RuntimeError, match="patched contract"):
        shared_v3_metadata._reused_shared_v3_serving_index(
            {"serving_index": {}},
            source_key="src-1",
            shared_snapshot_key=1,
        )
    contract_mock.assert_called_once()
