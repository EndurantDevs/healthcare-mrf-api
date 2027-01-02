# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Facade parity, monkeypatch propagation, and extracted helper tests for MRF initial."""

from __future__ import annotations

import importlib
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from process import initial
from process.importers import mrf_initial
from process.importers.mrf_initial import (
    addresses_and_benefits,
    bootstrap_init,
    chunking,
    compat,
    formulary_and_index,
    plan_import,
    provider_import,
    publication,
    run_state,
    staging_tables,
)

_EXPECTED_FACADE_SYMBOLS = (
    "DEFAULT_MRF_ADDRESS_SUMMARY_DEFER_SOURCE_INDEXES",
    "DEFAULT_MRF_KEEP_CHUNKS",
    "DEFAULT_MRF_OPENADDRESSES_BACKFILL",
    "DEFAULT_MRF_RECOVERY_BATCH_SIZE",
    "DEFAULT_MRF_RECOVERY_FAILURE_WAITS",
    "DEFAULT_MRF_RECOVERY_MAX_ATTEMPTS",
    "DEFAULT_MRF_RUN_STATE_TTL_SECONDS",
    "DEFAULT_MRF_TRANSIENT_MAX_TRIES",
    "ImportHistory",
    "ImportLog",
    "Issuer",
    "MRFAddress",
    "MRFAddressEvidence",
    "MRF_FINISH_QUEUE_NAME",
    "MRF_QUEUE_NAME",
    "MRF_RECOVERABLE_FUNCTIONS",
    "MRF_RUN_STATE_NAMES",
    "PLAN_ID_MAX_LENGTH",
    "Plan",
    "PlanBenefitsMarketplace",
    "PlanDrugRaw",
    "PlanDrugStats",
    "PlanDrugTierStats",
    "PlanFormulary",
    "PlanNPIRaw",
    "PlanNetworkTierRaw",
    "PlanTransparency",
    "Retry",
    "TEST_DRUG_RECORDS",
    "TEST_FORMULARY_URLS",
    "TEST_MIN_PLAN_COUNT",
    "TEST_PLAN_RECORDS",
    "TEST_PLAN_TRANSPARENCY_ROWS",
    "TEST_PLAN_URLS",
    "TEST_PROVIDER_RECORDS",
    "TEST_PROVIDER_URLS",
    "TEST_UNKNOWN_STATE_ROWS",
    "_MRF_PUBLICATION_MODELS",
    "_build_mrf_address_rows",
    "_copy_ignore_objects",
    "_create_index_sql",
    "_create_named_indexes",
    "_current_mrf_run_job",
    "_ensure_staging_primary_index",
    "_extract_plan_years",
    "_fill_mrf_address_keys",
    "_has_enqueued_mrf_file_chunks",
    "_has_registered_mrf_work",
    "_is_formulary_file_imported",
    "_is_mrf_file_chunking_enabled",
    "_mrf_chunk_dir",
    "_mrf_formulary_flush_rows",
    "_mrf_plan_flush_rows",
    "_mrf_provider_flush_rows",
    "_mrf_provider_plan_scope",
    "_mrf_size_bytes",
    "_normalize_marketplace_address_entry",
    "_normalize_marketplace_address_entry_base",
    "_normalize_marketplace_benefits",
    "_prepare_import_tables",
    "_publish_mrf_table_generation",
    "_purge_other_mrf_runs",
    "_purge_stale_mrf_run",
    "_push_mrf_address_rows",
    "_push_mrf_duplicate_tolerant_rows",
    "_recover_missing_mrf_work",
    "_refresh_all_plan_drug_statistics",
    "_refresh_mrf_address_summary",
    "_refresh_plan_drug_statistics",
    "_split_json_array_file_to_chunks",
    "address_key_v1",
    "begin_publication",
    "canonicalize_address_batch",
    "canonicalize_contact_batch",
    "cms_puf_entries",
    "cms_puf_mrf_urls",
    "db",
    "download_it_and_save",
    "finish_main",
    "glob",
    "ijson",
    "import_unknown_state_issuers_data",
    "init_file",
    "is_test_mode",
    "json",
    "main",
    "make_class",
    "mrf_worker_shutdown",
    "os",
    "process_formulary",
    "process_json_index",
    "process_plan",
    "process_provider",
    "publish_initial_generation",
    "push_objects",
    "rebuild_plan_search_summary",
    "shutdown",
    "source_enabled",
    "startup",
    "unzip",
    "unzip_plan_csv",
    "update_issuer_names_data",
)


def test_facade_exports_and_worker_identity_parity() -> None:
    """Facade exposes every public/tested symbol and preserves worker alias identity."""
    missing_symbols = [name for name in _EXPECTED_FACADE_SYMBOLS if not hasattr(initial, name)]
    assert missing_symbols == []
    assert initial.shutdown is initial.publish_initial_generation
    assert initial.shutdown.__name__ == "shutdown"
    assert initial._mrf_size_bytes.__module__ == "process.initial"
    assert initial._publish_mrf_table_generation.__module__ == "process.initial"
    assert initial.process_plan.__name__ == "process_plan"
    assert initial.process_provider.__name__ == "process_provider"
    assert initial.process_formulary.__name__ == "process_formulary"
    assert initial.process_json_index.__name__ == "process_json_index"
    assert initial.save_mrf_data.__name__ == "save_mrf_data"


def test_subpackage_lazy_exports_and_dir() -> None:
    """Subpackage lazily resolves submodules and rejects unknown names."""
    exported_names = dir(mrf_initial)
    for submodule_name in (
        "addresses_and_benefits",
        "bootstrap_init",
        "catalog_archives",
        "chunking",
        "compat",
        "constants",
        "formulary_and_index",
        "plan_import",
        "provider_import",
        "publication",
        "run_state",
        "staging_tables",
    ):
        assert submodule_name in exported_names
        assert getattr(mrf_initial, submodule_name) is importlib.import_module(
            f"process.importers.mrf_initial.{submodule_name}"
        )
    with pytest.raises(AttributeError, match="no attribute"):
        getattr(mrf_initial, "nonexistent_mrf_submodule")


def test_fresh_process_import_has_no_circular_dependencies() -> None:
    """Both process.initial and extracted submodules import cleanly in fresh processes."""
    repo_root = Path(__file__).resolve().parents[1]
    script = (
        "import importlib; "
        "importlib.import_module('process.importers.mrf_initial.publication'); "
        "importlib.import_module('process.importers.mrf_initial.bootstrap_init'); "
        "mod = importlib.import_module('process.initial'); "
        "assert mod.shutdown is mod.publish_initial_generation; "
        "assert mod.shutdown.__name__ == 'shutdown'"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr


def test_compat_initial_override_handles_unloaded_and_patched_facade(monkeypatch: pytest.MonkeyPatch) -> None:
    """compat.initial_override falls back cleanly when unloaded and honors facade patches."""
    fallback_marker = object()
    override_marker = object()
    monkeypatch.setattr(initial, "_synthetic_facade_probe", override_marker, raising=False)
    assert compat.initial_override("_synthetic_facade_probe", fallback_marker) is override_marker
    assert compat.initial_attr("_synthetic_facade_probe") is override_marker

    monkeypatch.delitem(sys.modules, "process.initial")
    assert compat.initial_override("_synthetic_facade_probe", fallback_marker) is fallback_marker


@pytest.mark.asyncio
async def test_monkeypatch_propagation_across_extracted_modules(monkeypatch: pytest.MonkeyPatch) -> None:
    """Monkeypatching process.initial propagates into staging, chunking, and index helpers."""
    seen_statements: list[str] = []

    class FakeDb:
        async def status(self, statement: str) -> None:
            seen_statements.append(statement)

    monkeypatch.setattr(initial, "db", FakeDb())
    monkeypatch.setattr(initial, "_create_index_sql", lambda table, _spec, schema: f"CUSTOM {schema}.{table}")
    stage = SimpleNamespace(__tablename__="mrf_address_20260701", __my_initial_indexes__=[{"index_elements": ("npi",)}])
    await staging_tables._create_named_indexes(stage, "mrf")
    assert seen_statements == ["CUSTOM mrf.mrf_address_20260701"]

    seen_copy_calls: list[tuple[list[dict[str, int]], Any]] = []

    async def fake_copy(staged_rows: list[dict[str, int]], cls: Any, **_kwargs: Any) -> None:
        seen_copy_calls.append((staged_rows, cls))

    monkeypatch.delenv("HLTHPRT_MRF_COPY_FIRST_DUPLICATE_TOLERANT_INSERTS", raising=False)
    monkeypatch.setattr(initial, "_copy_ignore_objects", fake_copy)
    await staging_tables._push_mrf_duplicate_tolerant_rows([{"id": 1}], stage)
    assert seen_copy_calls == [([{"id": 1}], stage)]

    monkeypatch.setattr(initial, "_mrf_size_bytes", lambda _name, _default: 1024)
    monkeypatch.setattr(initial, "_is_mrf_file_chunking_enabled", lambda *_args, **_kwargs: False)
    assert (
        await chunking._has_enqueued_mrf_file_chunks({}, {"url": "https://example.test/p.json"}, "x", "plan", "p")
        is False
    )


def test_bootstrap_context_and_issuer_precedence_helpers() -> None:
    """Extracted bootstrap helpers enforce plan-year validation and issuer field precedence."""
    ctx_map: dict[str, dict[str, object]] = {"context": {"mrf_plan_year": 2025}}
    with pytest.raises(ValueError, match="Invalid plan_year"):
        bootstrap_init._configure_init_context(ctx_map, {"plan_year": "bad"})

    is_test_enabled, run_id, plan_year = bootstrap_init._configure_init_context(
        ctx_map, {"test_mode": True, "run_id": "  run-1  ", "plan_year": None}
    )
    assert (is_test_enabled, run_id, plan_year) == (True, "run-1", None)
    assert "mrf_plan_year" not in ctx_map["context"]

    assert bootstrap_init._parse_mrf_workbook_urls('["https://a.invalid", " "]') == ["https://a.invalid"]
    assert bootstrap_init._parse_mrf_workbook_urls("[not-json") == ["[not-json"]

    issuers_by_id = {
        11111: {
            "issuer_id": 11111,
            "mrf_url": "https://existing.invalid/index.json",
            "data_contact_email": "",
            "issuer_name": "Existing Name",
            "issuer_marketing_name": "",
        }
    }
    issuer_ids_by_url: dict[str, list[int]] = {}
    url_set: set[str] = set()
    bootstrap_init._merge_workbook_issuer(
        ["tx", 11111, "https://new.invalid/index.json", "ops@example.invalid"],
        {11111: "Transparency Name"},
        issuers_by_id,
        issuer_ids_by_url,
        url_set,
    )
    assert issuers_by_id[11111]["mrf_url"] == "https://existing.invalid/index.json"
    assert issuers_by_id[11111]["issuer_name"] == "Existing Name"
    assert issuers_by_id[11111]["data_contact_email"] == "ops@example.invalid"
    assert url_set == {"https://new.invalid/index.json"}
    assert issuer_ids_by_url == {"https://new.invalid/index.json": [11111]}


@pytest.mark.asyncio
async def test_provider_flush_resolves_keys_strictly_before_all_four_writes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Provider flush resolves address keys before starting any of the 4 staging writes."""
    call_events: list[str] = []

    def fake_fill_keys(pending_rows: Any) -> None:
        assert len(list(pending_rows)) == 2
        call_events.append("fill_keys")

    async def fake_push_dup(_staged_rows: list[dict[str, Any]], stage: Any) -> None:
        call_events.append(f"dup:{stage}")

    async def fake_push_addr(_staged_rows: list[dict[str, Any]], stage: Any) -> None:
        call_events.append(f"addr:{stage}")

    monkeypatch.setattr(initial, "_fill_mrf_address_keys", fake_fill_keys)
    monkeypatch.setattr(initial, "_push_mrf_duplicate_tolerant_rows", fake_push_dup)
    monkeypatch.setattr(initial, "_push_mrf_address_rows", fake_push_addr)

    buffers = provider_import._ProviderBuffers(
        plan_npis={"1_2": {"npi": 1}},
        plan_networks={("p", 2): {"plan_id": "p"}},
        addresses={"1_2_practice": {"first_line": "1 Main"}},
        address_evidence={"99": {"first_line": "1 Main"}},
    )
    stages = provider_import._ProviderStages(
        import_log="log",
        issuer="issuer",
        plan_npi="npi",
        plan_networktier="tier",
        mrf_address="address",
        mrf_address_evidence="evidence",
    )
    await provider_import._flush_provider_buffers(buffers, stages)
    assert call_events[0] == "fill_keys"
    assert set(call_events[1:]) == {"dup:npi", "dup:tier", "addr:address", "dup:evidence"}
    assert buffers.staged_count() == 0


@pytest.mark.asyncio
async def test_malformed_plan_id_does_not_emit_orphan_formulary_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """A plan rejected during year ingestion must not write orphan formulary rows."""
    monkeypatch.setattr(initial, "log_error", AsyncMock())
    pushed_rows: list[tuple[Any, list[dict[str, Any]]]] = []

    async def capture_push(rows: list[dict[str, Any]], stage: Any) -> None:
        pushed_rows.append((stage, list(rows)))

    monkeypatch.setattr(initial, "_push_mrf_duplicate_tolerant_rows", capture_push)
    state = plan_import._PlanImportState(
        ctx={"context": {"import_date": "20260724"}},
        task={"url": "https://example.test/plans.json", "issuer_array": [12345]},
        import_log="log",
        plan_stage="plan",
        formulary_stage="formulary",
        benefit_stage="benefit",
        plan_limit=None,
        plan_flush_rows=10,
        plan_year=None,
    )
    malformed_plan = {
        "plan_id": "ABCDEAA0000001",
        "plan_id_type": "CMS-HIOS-PLAN-ID",
        "years": [2026],
        "marketing_name": "Bad Prefix Plan",
        "summary_url": "https://example.test/s",
        "plan_contact": "",
        "network": [],
        "formulary": [
            {
                "drug_tier": "GENERIC",
                "mail_order": False,
                "cost_sharing": [{"pharmacy_type": "RETAIL"}],
            }
        ],
        "last_updated_on": "2026-07-01",
    }
    await plan_import._ingest_plan_entry(malformed_plan, state)
    assert state.plan_rows == []
    assert state.formulary_rows == []
    assert pushed_rows == []


@pytest.mark.asyncio
async def test_transparency_limits_ignore_blank_rows_and_bound_workbooks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Blank rows do not advance pack counts and test limits apply across worksheets."""
    headers = [
        "State",
        "Issuer_Name",
        "Issuer_ID",
        "Is_Issuer_New_to_Exchange? (Yes_or_No)",
        "SADP_Only?",
        "Plan_ID",
        "QHP/SADP",
        "Plan_Type",
        "Metal_Level",
        "URL_Claims_Payment_Policies",
    ]

    def make_row(idx: int) -> list[Any]:
        return ["tx", f"Issuer {idx}", 10000 + idx, "Yes", "No", f"10000TX000{idx:04d}", "QHP", "PPO", "SILVER", ""]

    sheet_a_rows = [
        [],
        [],
        headers,
        *[make_row(i) for i in range(15)],
        [],
        [None, " "],
        *[make_row(i) for i in range(15, 20)],
    ]
    sheet_b_rows = [[], [], headers, *[make_row(i) for i in range(20, 40)]]
    workbook = SimpleNamespace(
        ws_names=["Transparency A", "Transparency B"],
        ws=lambda ws: SimpleNamespace(rows=sheet_a_rows if ws == "Transparency A" else sheet_b_rows),
    )
    pushed_batches: list[list[dict[str, Any]]] = []

    async def capture_push(rows: list[dict[str, Any]], _stage: Any) -> None:
        if rows:
            pushed_batches.append(list(rows))

    monkeypatch.setattr(
        initial, "cms_puf_entries", lambda _section: [{"url": "https://x.invalid/t.zip", "year": "2026"}]
    )
    monkeypatch.setattr(initial, "download_it_and_save", AsyncMock())
    monkeypatch.setattr(initial, "unzip", AsyncMock())
    monkeypatch.setattr(initial.glob, "glob", lambda _pat: ["/tmp/transparency.xlsx"])
    monkeypatch.setattr(initial, "read_mrf_workbook", lambda _path: workbook)
    monkeypatch.setattr(initial.os, "unlink", lambda _path: None)
    monkeypatch.setattr(initial, "push_objects", capture_push)
    monkeypatch.setenv("HLTHPRT_SAVE_PER_PACK", "50")

    await bootstrap_init._stage_transparency_files("/tmp", "stage", is_test_mode_enabled=True)
    emitted_rows = [entry for batch in pushed_batches for entry in batch]
    assert len(emitted_rows) == initial.TEST_PLAN_TRANSPARENCY_ROWS


@pytest.mark.asyncio
async def test_init_and_index_and_facility_error_contracts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing redis fails before table prep, missing index URL raises TypeError, bad facility raises AttributeError."""
    prepare_mock = AsyncMock()
    monkeypatch.setattr(initial, "_prepare_import_tables", prepare_mock)
    monkeypatch.setattr(initial, "ensure_database", AsyncMock())
    with pytest.raises(KeyError, match="redis"):
        await initial.init_file({"context": {"import_date": "20260724", "run": 0}}, {"test_mode": True})
    prepare_mock.assert_not_awaited()

    mark_terminal = AsyncMock()
    monkeypatch.setattr(initial, "get_import_schema", lambda *_args: "mrf")
    monkeypatch.setattr(initial, "make_class", lambda *_args, **_kwargs: SimpleNamespace())
    monkeypatch.setattr(initial, "_mark_mrf_task_terminal", mark_terminal)
    with pytest.raises(TypeError):
        await initial.process_json_index(
            {"context": {"import_date": "20260724", "test_mode": True}},
            {"issuer_array": [12345], "work_id": "w-missing-url"},
        )
    mark_terminal.assert_not_awaited()

    with pytest.raises(AttributeError):
        provider_import._build_provider_base_row({"npi": "1000000001", "facility_name": 123}, None)


@pytest.mark.asyncio
async def test_extracted_helpers_cover_plan_formulary_address_and_tracker(monkeypatch: pytest.MonkeyPatch) -> None:
    """Directly exercise extracted helpers across plan, formulary, address, and publication modules."""
    assert plan_import._coerce_plan_list_field({"a": 1}, wrap_dict=True) == [{"a": 1}]
    assert plan_import._coerce_plan_list_field("single", wrap_dict=False) == ["single"]
    assert addresses_and_benefits._benefit_label_from_key("virtual_visit") == "Virtual Visit"
    assert formulary_and_index._formulary_record_identity({"rxnorm_id": "", "drug_name": "x", "plans": [{}]}) is None
    assert run_state._is_mrf_finalize_job_id("shutdown_mrf_r1_wait_2", "r1") is True

    tracker = publication._FinalizePhaseTracker()
    awaited_mock = AsyncMock(return_value="ok")
    assert await tracker.timed("synthetic_phase", awaited_mock()) == "ok"
    assert len(tracker.timings) == 1
    assert tracker.timings[0]["phase"] == "synthetic_phase"
    assert tracker.timings[0]["status"] == "succeeded"
