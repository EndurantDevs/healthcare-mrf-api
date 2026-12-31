# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Regression tests for process/importers/provider_directory orchestration extraction."""

from __future__ import annotations

import importlib
import inspect
import subprocess
import sys
from types import SimpleNamespace
from typing import Any

import pytest

from process import provider_directory_cms_address as cms_address
from process.importers.provider_directory import (
    ProviderDirectoryFhirCommandOptions,
    bind_command_signature,
    orchestration,
)

importer = importlib.import_module("process.provider_directory_fhir")

ORCHESTRATION_SUBMODULES = (
    "process.importers.provider_directory.orchestration.address_overlay_publish",
    "process.importers.provider_directory.orchestration.address_overlay_schema",
    "process.importers.provider_directory.orchestration.address_overlay_sql",
    "process.importers.provider_directory.orchestration.artifact_publication",
    "process.importers.provider_directory.orchestration.dataset_rehydrate",
    "process.importers.provider_directory.orchestration.location_archive",
    "process.importers.provider_directory.orchestration.network_catalog",
    "process.importers.provider_directory.orchestration.run_import_stage",
    "process.importers.provider_directory.orchestration.run_models",
    "process.importers.provider_directory.orchestration.run_modes",
    "process.importers.provider_directory.orchestration.run_orchestrator",
    "process.importers.provider_directory.orchestration.table_bootstrap",
    "process.importers.provider_directory.orchestration.worker_lifecycle",
)

DIGEST_BOUND_ORCHESTRATION_MODULES = (
    "process.importers.provider_directory.orchestration",
    *ORCHESTRATION_SUBMODULES,
)

INTERNAL_ORCHESTRATION_EXPORTS = frozenset(
    {
        "_OrchestrationRunConfig",
        "_ResolvedSeedCatalog",
        "_cleanup_seed_tempdirs",
        "_dispatch_post_seen_early_mode",
        "_dispatch_pre_seen_early_mode",
        "_parse_orchestration_run_config",
        "_prepare_and_seed_run_sources",
        "_resolve_seed_catalog_rows",
        "_run_probe_and_import_stages",
        "_validate_census_run_config",
        "run_provider_directory_fhir_data",
    }
)


def test_orchestration_imports_without_loading_monolith() -> None:
    """Importing the orchestration package never transitively loads provider_directory_fhir."""
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, process.importers.provider_directory.orchestration; "
                "assert 'process.provider_directory_fhir' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def test_orchestration_reexports_all_extracted_symbols_identically() -> None:
    """Every extracted orchestration symbol keeps exact object identity on the monolith."""
    submodule_exports: set[str] = set()
    for module_name in ORCHESTRATION_SUBMODULES:
        module = importlib.import_module(module_name)
        exported_names = getattr(module, "__all__", ())
        assert exported_names, f"{module_name} must define non-empty __all__"
        for symbol_name in exported_names:
            submodule_exports.add(symbol_name)
            assert getattr(orchestration, symbol_name) is getattr(module, symbol_name)
            if symbol_name not in INTERNAL_ORCHESTRATION_EXPORTS:
                assert hasattr(importer, symbol_name), f"process.provider_directory_fhir missing {symbol_name}"
                assert getattr(importer, symbol_name) is getattr(module, symbol_name)
    assert set(orchestration.__all__) == submodule_exports


def test_package_root_preserves_command_options_and_orchestration_exports() -> None:
    """Top-level importer package exposes orchestration alongside command option helpers."""
    pkg = importlib.import_module("process.importers.provider_directory")
    assert pkg.orchestration is orchestration
    assert pkg.ProviderDirectoryFhirCommandOptions is ProviderDirectoryFhirCommandOptions
    assert pkg.bind_command_signature is bind_command_signature


def test_entrypoint_aliases_and_cli_signature_contract() -> None:
    """process_data, main, and run_provider_directory_fhir_command preserve identity and signatures."""
    assert importer.process_data is importer.process_provider_directory_fhir_data
    assert importer.process_data.__name__ == "process_data"
    assert importer.main is importer.run_provider_directory_fhir_command
    assert importer.main.__name__ == "main"
    assert importer.run_provider_directory_fhir_command is orchestration.run_provider_directory_fhir_command

    entry_params = list(inspect.signature(importer.process_provider_directory_fhir_data).parameters.values())
    assert [(param.name, param.default) for param in entry_params] == [
        ("ctx", inspect.Parameter.empty),
        ("task", None),
    ]
    cli_params = inspect.signature(importer.main).parameters
    assert "full_refresh" in cli_params
    assert "publish_artifacts_only" in cli_params
    assert "source_ids" in cli_params


@pytest.mark.asyncio
async def test_run_provider_directory_fhir_command_honors_monolith_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_provider_directory_fhir_command invokes monkeypatched startup, process_data, and shutdown."""
    events: list[str] = []

    async def fake_startup(ctx: dict[str, Any]) -> None:
        events.append(f"startup:{ctx['context']['test_mode']}")

    async def fake_process_data(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
        events.append(f"process_data:{task['seed_only']}")
        return {"ok": True}

    async def fake_shutdown(ctx: dict[str, Any]) -> None:
        events.append("shutdown")

    monkeypatch.setattr(importer, "startup", fake_startup)
    monkeypatch.setattr(importer, "process_data", fake_process_data)
    monkeypatch.setattr(importer, "shutdown", fake_shutdown)

    result = await importer.main(test_mode=True, seed_only=True)
    assert result == {"ok": True}
    assert events == ["startup:True", "process_data:True", "shutdown"]


@pytest.mark.asyncio
async def test_publish_provider_directory_artifacts_honors_monolith_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_publish_provider_directory_artifacts dispatches through monolith monkeypatch seams."""
    progress_steps: list[int] = []

    async def fake_progress(run_id: str | None, **kwargs: Any) -> None:
        progress_steps.append(int(kwargs["done"]))

    async def fake_contacts() -> dict[str, int]:
        return {"location_contact_rows_updated": 4}

    async def fake_profile(**kwargs: Any) -> tuple[dict[str, Any], str]:
        return {"skipped": True}, "skipped profile"

    monkeypatch.setattr(importer, "_mark_provider_directory_progress", fake_progress)
    monkeypatch.setattr(importer, "backfill_provider_directory_location_contacts", fake_contacts)
    monkeypatch.setattr(importer, "_publish_provider_directory_profile_target", fake_profile)

    request = importer.ProviderDirectoryArtifactPublishRequest(
        run_id="run-orch-test",
        metrics={},
        source_ids=["src-1"],
        publish_corroboration=False,
        publish_artifacts_targets={"location_contacts"},
        seen_table=None,
        address_key_run_id="run-orch-test",
    )
    metrics = await importer._publish_provider_directory_artifacts(request)
    assert metrics["location_contacts_backfilled"] == {"location_contact_rows_updated": 4}
    assert metrics["location_coordinates_backfilled"]["skipped"] is True
    assert metrics["location_archive"]["skipped"] is True
    assert metrics["address_overlay"]["skipped"] is True
    assert metrics["network_catalog"]["skipped"] is True
    assert metrics["ptg_corroboration_view_published"] is False
    assert progress_steps == [0, 1, 2, 3, 4, 5, 6, 7]


@pytest.mark.asyncio
async def test_validation_order_preserves_credential_context_on_invalid_limit() -> None:
    """Invalid limit raises before credential context mutation or later flag validation."""
    token = importer._PROVIDER_DIRECTORY_CREDENTIALS_FILE_OVERRIDE.set("prior-cred-file")
    try:
        with pytest.raises(ValueError, match="invalid literal for int"):
            await importer.process_provider_directory_fhir_data(
                {},
                {
                    "limit": "not-an-int",
                    "force_reimport": "invalid-bool",
                    "credential_config_file": "mutated-cred-file",
                },
            )
        assert importer._PROVIDER_DIRECTORY_CREDENTIALS_FILE_OVERRIDE.get() == "prior-cred-file"
    finally:
        importer._PROVIDER_DIRECTORY_CREDENTIALS_FILE_OVERRIDE.reset(token)


@pytest.mark.asyncio
async def test_early_mode_returning_none_does_not_fall_through_to_discovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Handled early-return modes return immediately even when a patched handler returns None."""
    seen_calls: list[str] = []

    async def fake_noop(*args: Any, **kwargs: Any) -> None:
        return None

    async def fake_rehydrate(*args: Any, **kwargs: Any) -> Any:
        return None

    async def fail_clear_seen(*args: Any, **kwargs: Any) -> None:
        seen_calls.append("clear_seen")
        raise AssertionError("discovery must not run after handled early mode")

    monkeypatch.setattr(importer, "ensure_database", fake_noop)
    monkeypatch.setattr(importer, "_prepare_provider_directory_job_tables", fake_noop)
    monkeypatch.setattr(importer, "_run_provider_directory_dataset_rehydrate", fake_rehydrate)
    monkeypatch.setattr(importer, "_clear_resource_rows_seen", fail_clear_seen)

    outcome = await importer.process_provider_directory_fhir_data(
        {},
        {"test_mode": True, "dataset_rehydrate_only": True, "source_ids": ["src-1"], "run_id": "run-1"},
    )
    assert outcome is None
    assert seen_calls == []


@pytest.mark.asyncio
async def test_contact_backfill_evaluates_seen_stage_before_early_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Seen-stage helper runs before contact-backfill dispatch matching legacy order."""
    seen_stage_queries: list[str | None] = []

    async def fake_noop(*args: Any, **kwargs: Any) -> None:
        return None

    async def fake_contacts(*, run_id: str | None = None) -> dict[str, int]:
        return {"updated": 2}

    def fake_seen_name(run_id: str | None) -> str:
        seen_stage_queries.append(run_id)
        return "seen_stage_probe"

    monkeypatch.setattr(importer, "ensure_database", fake_noop)
    monkeypatch.setattr(importer, "_prepare_provider_directory_job_tables", fake_noop)
    monkeypatch.setattr(importer, "backfill_provider_directory_location_contacts", fake_contacts)
    monkeypatch.setattr(importer, "_is_seen_stage_enabled", lambda: True)
    monkeypatch.setattr(importer, "_import_seen_stage_table_name", fake_seen_name)

    outcome = await importer.process_provider_directory_fhir_data(
        {"control_run_id": "run-seen-order"},
        {
            "test_mode": True,
            "contact_backfill_only": True,
            "stale_cleanup": True,
            "publish_artifacts": True,
        },
    )
    assert outcome == {"updated": 2}
    assert seen_stage_queries == ["run-seen-order"]


@pytest.mark.asyncio
async def test_retest_and_proxy_failures_clean_tempdirs_without_masking_primary_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Primary errors propagate unmasked even when tempdir cleanup raises, and both dirs run."""
    cleanup_events: list[str] = []

    class FailingTmpDir:
        def __init__(self, label: str) -> None:
            self.label = label

        def cleanup(self) -> None:
            cleanup_events.append(self.label)
            raise OSError(f"cleanup-failed-{self.label}")

    async def fake_noop(*args: Any, **kwargs: Any) -> None:
        return None

    monkeypatch.setattr(importer, "ensure_database", fake_noop)
    monkeypatch.setattr(importer, "_prepare_provider_directory_job_tables", fake_noop)
    monkeypatch.setattr(importer, "_clear_resource_rows_seen", fake_noop)
    monkeypatch.setattr(importer, "_mark_provider_directory_progress", fake_noop)
    monkeypatch.setattr(importer, "_resolve_seed_db", lambda *a, **k: ("/tmp/s.sqlite", FailingTmpDir("seed")))
    monkeypatch.setattr(importer, "_seed_rows_from_sqlite", lambda *a, **k: [{"id": "s1"}])
    monkeypatch.setattr(importer, "_resolve_retest_results", lambda *a, **k: ("/tmp/r.json", FailingTmpDir("retest")))
    monkeypatch.setattr(
        importer,
        "_seed_rows_from_retest_results",
        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("retest-parse-boom")),
    )

    with pytest.raises(RuntimeError, match="retest-parse-boom"):
        await importer.process_provider_directory_fhir_data({}, {"seed_db_path": "/tmp/s.sqlite", "seed_only": True})
    assert cleanup_events == ["retest", "seed"]

    cleanup_events.clear()
    monkeypatch.setattr(importer, "_seed_rows_from_retest_results", lambda *a, **k: [])
    fake_proxy = SimpleNamespace(enter_run=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("proxy-enter-boom")))
    monkeypatch.setattr(importer, "source_proxy", fake_proxy)

    with pytest.raises(RuntimeError, match="proxy-enter-boom"):
        await importer.process_provider_directory_fhir_data({}, {"seed_db_path": "/tmp/s.sqlite", "seed_only": True})
    assert cleanup_events == ["seed", "retest"]


@pytest.mark.asyncio
async def test_hashlib_and_asdict_monolith_overrides_are_honored(monkeypatch: pytest.MonkeyPatch) -> None:
    """Extracted modules resolve hashlib and asdict through monolith_override."""
    fake_sha1_calls: list[bytes] = []
    asdict_calls: list[Any] = []

    class FakeDigest:
        def hexdigest(self) -> str:
            return "abcdef0123456789" * 3

    def fake_sha1(raw: bytes) -> FakeDigest:
        fake_sha1_calls.append(raw)
        return FakeDigest()

    def fake_asdict(obj: Any) -> dict[str, Any]:
        asdict_calls.append(obj)
        return {"seed_only": True, "test_mode": True}

    async def fake_noop(*args: Any, **kwargs: Any) -> None:
        return None

    async def fake_process_data(ctx: dict[str, Any], task: dict[str, Any]) -> dict[str, Any]:
        return {"seen_task": task}

    monkeypatch.setattr(importer, "hashlib", SimpleNamespace(sha1=fake_sha1))
    stage_name = importer._location_archive_stage_table_name("run-hash-override")
    assert stage_name.endswith("_abcdef0123456789")
    assert fake_sha1_calls == [b"run-hash-override"]

    monkeypatch.setattr(importer, "asdict", fake_asdict)
    monkeypatch.setattr(importer, "startup", fake_noop)
    monkeypatch.setattr(importer, "shutdown", fake_noop)
    monkeypatch.setattr(importer, "process_data", fake_process_data)
    outcome = await importer.main(test_mode=True, seed_only=True)
    assert len(asdict_calls) == 1
    assert outcome["seen_task"]["seed_only"] is True


def test_cms_address_mapping_digest_binds_all_orchestration_modules() -> None:
    """Every extracted orchestration module is registered in provider_directory_cms_address._MODULES."""
    for module_name in DIGEST_BOUND_ORCHESTRATION_MODULES:
        assert module_name in cms_address._MODULES

    baseline_standard = cms_address._mapping_digest(registry_source=False)
    baseline_registry = cms_address._mapping_digest(registry_source=True)
    assert baseline_standard != baseline_registry

    original_read_bytes = cms_address.Path.read_bytes
    for module_name in DIGEST_BOUND_ORCHESTRATION_MODULES:
        target_path = importlib.import_module(module_name).__file__
        assert target_path is not None

        def _mutated_read_bytes(
            path_obj: Any,
            *,
            _target: str = target_path,
            _orig: Any = original_read_bytes,
        ) -> bytes:
            raw = _orig(path_obj)
            return raw + b"\n# orchestration-digest-probe\n" if str(path_obj) == _target else raw

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(cms_address.Path, "read_bytes", _mutated_read_bytes)
            assert cms_address._mapping_digest(registry_source=False) != baseline_standard
            assert cms_address._mapping_digest(registry_source=True) != baseline_registry
