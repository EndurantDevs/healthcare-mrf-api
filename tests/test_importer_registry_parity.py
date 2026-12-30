# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Contract and parity tests for the declarative lazy importer registry."""

from __future__ import annotations

import concurrent.futures
import json
import os
import subprocess
import sys
from pathlib import Path

import click
from arq.utils import import_string
from arq.worker import get_kwargs
from click.testing import CliRunner

import api.control_imports as control_imports
import api.control_imports_profiles as control_profiles
import api.control_workers as control_workers
import process
import process.control_lifecycle as control_lifecycle
from process.registry import (
    FINISH_CLI_COMMANDS,
    PROFILE_IMPORTERS,
    START_CLI_COMMANDS,
    STOP_COMMAND_DEFS,
    WORKER_DEFS,
    lazy_module_proxy,
)


def test_import_process_stays_lazy_without_loading_heavy_importers():
    """Importing ``process`` must not eagerly load heavy importer modules."""
    repo_root = Path(__file__).resolve().parents[1]
    script = (
        "import json, sys, process; "
        "loaded = sorted(name for name in sys.modules if name == 'process' or name.startswith('process.')); "
        "print(json.dumps(loaded))"
    )
    env_by_name = os.environ.copy()
    existing_pythonpath = env_by_name.get("PYTHONPATH", "")
    env_by_name["PYTHONPATH"] = (
        f"{repo_root}{os.pathsep}{existing_pythonpath}" if existing_pythonpath else str(repo_root)
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        check=True,
        env=env_by_name,
        text=True,
    )
    loaded_modules = set(json.loads(completed.stdout))
    heavy_modules = {
        "process.claims_pricing",
        "process.drug_claims",
        "process.entity_address_unified",
        "process.florida_mqa_profile",
        "process.mrf_source_discovery",
        "process.npi",
        "process.provider_directory_fhir",
        "process.ptg",
    }
    assert loaded_modules.isdisjoint(heavy_modules), sorted(loaded_modules & heavy_modules)


def test_worker_registry_definitions_resolve_for_arq_workers():
    """Every cataloged worker resolves lazily through ``process`` and ``arq``."""
    seen_class_names: set[str] = set()
    seen_queue_names: set[str] = set()
    process_dir_names = set(dir(process))
    process_all_names = set(process.__all__)

    for worker_def in WORKER_DEFS:
        assert worker_def.class_name not in seen_class_names
        seen_class_names.add(worker_def.class_name)
        if worker_def.base_class_name is None:
            assert worker_def.queue_name not in seen_queue_names
            seen_queue_names.add(worker_def.queue_name)
        assert worker_def.class_name in process_dir_names
        assert worker_def.class_name in process_all_names

        worker_class = import_string(f"process.{worker_def.class_name}")
        assert worker_class is getattr(process, worker_def.class_name)
        worker_kwargs = get_kwargs(worker_class)
        assert worker_kwargs["queue_name"] == worker_def.queue_name
        assert worker_class.functions


def _pythonpath_env_with_repo_root() -> dict[str, str]:
    repo_root = Path(__file__).resolve().parents[1]
    env_by_name = {key: value for key, value in os.environ.items() if not key.startswith(("COVERAGE_", "COV_CORE_"))}
    existing_pythonpath = env_by_name.get("PYTHONPATH", "")
    env_by_name["PYTHONPATH"] = (
        f"{repo_root}{os.pathsep}{existing_pythonpath}" if existing_pythonpath else str(repo_root)
    )
    return env_by_name


def _distinct_module_workers():
    selected_workers = []
    seen_targets: set[tuple[str | None, tuple[str, ...]]] = set()
    for worker_def in WORKER_DEFS:
        modules = tuple(sorted({fn.module for fn in worker_def.functions if fn.module != "process"}))
        target_key = (worker_def.base_class_name, modules)
        if target_key in seen_targets:
            continue
        seen_targets.add(target_key)
        selected_workers.append(worker_def)
    return selected_workers


def test_worker_registry_definitions_resolve_in_isolated_subprocesses():
    """Every distinct worker module group resolves independently in a fresh interpreter."""
    env_by_name = _pythonpath_env_with_repo_root()
    script = (
        "import sys; "
        "from arq.utils import import_string; "
        "from arq.worker import get_kwargs; "
        "worker_class = import_string(f'process.{sys.argv[1]}'); "
        "worker_kwargs = get_kwargs(worker_class); "
        "assert worker_kwargs['queue_name'] == sys.argv[2]; "
        "assert worker_class.functions"
    )

    def _verify_worker(worker_def):
        completed = subprocess.run(
            [sys.executable, "-c", script, worker_def.class_name, worker_def.queue_name],
            capture_output=True,
            env=env_by_name,
            text=True,
            timeout=60,
        )
        return worker_def.class_name, completed.returncode, completed.stderr.strip()

    max_workers = min(4, os.cpu_count() or 2)
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
        failures = [
            f"{class_name}: {stderr}"
            for class_name, returncode, stderr in executor.map(_verify_worker, _distinct_module_workers())
            if returncode != 0
        ]
    assert not failures, "\n".join(failures)


def test_profile_importer_catalog_drives_control_and_lifecycle_tables():
    """Profile importer tables in control API and lifecycle derive from one catalog."""
    expected_slugs = frozenset(profile.slug for profile in PROFILE_IMPORTERS)
    expected_by_module = {
        profile.module: profile.slug
        for profile in PROFILE_IMPORTERS
        if profile.slug not in {"cms-order-referring", "cms-open-payments-trials"}
    }

    assert control_profiles.STATE_PROFILE_PROVIDER_IMPORTERS == expected_slugs
    assert set(control_profiles.STATE_PROFILE_JOB_ADAPTERS) == expected_slugs
    assert control_profiles.STATE_PROFILE_CANCELABLE_IMPORTERS == frozenset(
        profile.slug for profile in PROFILE_IMPORTERS if profile.cancelable
    )
    assert expected_by_module.items() <= control_lifecycle._SOURCE_PROFILE_IMPORTERS_BY_MODULE.items()
    assert set(expected_by_module.values()) <= set(control_profiles.PROFILE_SOURCES)

    for profile in PROFILE_IMPORTERS:
        start_spec = control_workers._BY_IMPORTER_ROLE[(profile.slug, "start")]
        assert start_spec.worker_class == f"process.{profile.worker_class}"
        assert start_spec.queue == f"arq:{profile.worker_class}"
        adapter_by_field = control_profiles.STATE_PROFILE_JOB_ADAPTERS[profile.slug]
        assert adapter_by_field["target_module"] == profile.module
        assert adapter_by_field["target_function"] == profile.target_function


def test_lazy_cli_command_groups_and_importer_registry_consistency():
    """Lazy Click groups expose every start and finish command cleanly."""
    start_context = click.Context(process.process_group)
    finish_context = click.Context(process.process_group_end)

    assert process.process_group.list_commands(start_context) == sorted(START_CLI_COMMANDS)
    assert process.process_group_end.list_commands(finish_context) == sorted(FINISH_CLI_COMMANDS)
    assert set(process.process_group.commands) == set(START_CLI_COMMANDS)
    assert set(process.process_group_end.commands) == set(FINISH_CLI_COMMANDS)

    for command_name, command in process.process_group.commands.items():
        assert isinstance(command, click.Command), command_name
    for command_name, command in process.process_group_end.commands.items():
        assert isinstance(command, click.Command), command_name

    registry_items = control_imports.importer_registry()
    registry_importers = {item["name"] for item in registry_items}
    assert "provider-directory-fhir" in registry_importers
    assert "entity-address-unified" in registry_importers
    assert control_profiles.STATE_PROFILE_PROVIDER_IMPORTERS <= registry_importers


def test_stop_command_definitions_register_on_main_cli(monkeypatch):
    """Stop subcommands derive from ``STOP_COMMAND_DEFS`` and preserve env override handling."""
    monkeypatch.setenv("HLTHPRT_LOG_CFG", str(Path(__file__).resolve().parents[1] / "logging.yaml"))
    import main as app_main

    assert set(app_main.stop.commands) == {spec.command_name for spec in STOP_COMMAND_DEFS}

    recorded_calls: list[tuple[str, bool, str | None]] = []

    def _fake_run_worker_command(target: str, burst: bool, env_by_name: dict[str, str]) -> None:
        recorded_calls.append((target, burst, env_by_name.get("HLTHPRT_IMPORT_ID_OVERRIDE")))

    monkeypatch.setattr(app_main, "_run_worker_command", _fake_run_worker_command)
    runner = CliRunner()
    result = runner.invoke(app_main.stop, ["mrf", "--no-burst", "--import-id", "2026-12-30"])
    assert result.exit_code == 0, result.output
    assert recorded_calls == [
        ("process.MRF", False, "2026-12-30"),
        ("process.MRF_finish", True, "2026-12-30"),
    ]


def test_lazy_module_proxy_defers_import_and_forwards_monkeypatch(monkeypatch):
    """Lazy module proxies load on first attribute access and support monkeypatching."""
    proxy = lazy_module_proxy("types")
    assert object.__getattribute__(proxy, "_module") is None
    assert proxy.SimpleNamespace is not None
    assert object.__getattribute__(proxy, "_module") is not None

    marker = object()
    monkeypatch.setattr(proxy, "_lazy_proxy_test_marker", marker, raising=False)
    import types

    assert getattr(types, "_lazy_proxy_test_marker") is marker
