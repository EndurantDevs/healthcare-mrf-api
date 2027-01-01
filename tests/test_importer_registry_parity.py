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
import pytest
from arq.utils import import_string
from arq.worker import get_kwargs
from click.testing import CliRunner

import api.control_imports as control_imports
import api.control_imports_profiles as control_profiles
import api.control_workers as control_workers
import process
import process.control_lifecycle as control_lifecycle
from api.care_compare_serving import CMS_STAR_RATINGS_CONTROL_ADAPTER
from api.control_plan_pricing_em_attribution import (
    ADAPTER as EM_ATTRIBUTION_ADAPTER,
)
from api.control_plan_pricing_em_attribution import (
    IMPORTER as EM_ATTRIBUTION_IMPORTER,
)
from process.cms_npd_typed_schema import CONTROL_ADAPTER as CMS_NPD_CONTROL_ADAPTER
from process.registry import (
    ALL_STATUS_IDEMPOTENCY_IMPORTERS,
    CANCELABLE_IMPORTERS,
    CONTROL_IMPORTER_DEFS,
    CONTROL_WORKERS,
    FINISH_CLI_COMMANDS,
    FINISH_FUNCTION_REFS,
    FINISH_IMPORTERS,
    FINISH_WORKERS,
    IMPORTER_FAMILY_BY_SLUG,
    PROFILE_IMPORTERS,
    PROFILE_JOB_RESOURCES_BY_WORKER_CLASS,
    PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS,
    START_CLI_COMMANDS,
    START_WORKERS,
    STOP_COMMAND_DEFS,
    WORKER_DEFS,
    WORKER_DEFS_BY_NAME,
    WORKERS_BY_CLASS,
    WORKERS_BY_IMPORTER_ROLE,
    WORKERS_BY_QUEUE,
    WorkerSpec,
    lazy_module_proxy,
    resolve_finish_function,
    state_profile_spec,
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


def test_state_profile_spec_derives_conventions_and_overrides():
    """The state_profile_spec factory derives slug, CLI attr, and module path cleanly."""
    standard = state_profile_spec(
        "rhode-island-doh", "Rhode Island DOH", "RhodeIslandDOHProfile", resource_tier="compact"
    )
    assert standard.slug == "rhode-island-doh-profile"
    assert standard.cli_attr == "rhode_island_doh_profile"
    assert standard.module == "process.rhode_island_profile"
    assert standard.target_function == "import_profiles"
    assert standard.payload == "control_wrapped"
    assert standard.cancelable is True
    assert standard.k8s_resource_tier == "compact"

    custom = state_profile_spec(
        "new-york-nypp",
        "New York Physician Profile",
        "NewYorkNYPPProfile",
        resource_tier=None,
        timeout_env=("HLTHPRT_NYPP_DEADLINE_SECONDS", 300),
    )
    assert custom.slug == "new-york-nypp-profile"
    assert custom.module == "process.new_york_profile"
    assert custom.job_timeout_env == "HLTHPRT_NYPP_DEADLINE_SECONDS"
    assert custom.job_timeout_offset == 300
    assert custom.k8s_resource_tier is None

    with pytest.raises(ValueError, match="single-token source_key"):
        state_profile_spec("florida", "Florida", "FloridaProfile")


def test_control_plane_metadata_derives_from_process_registry(monkeypatch):
    """Control-plane adapters, families, cancelable sets, and profile resources stay unified."""
    seen_slugs: set[str] = set()
    for importer_def in CONTROL_IMPORTER_DEFS:
        assert importer_def.slug not in seen_slugs
        seen_slugs.add(importer_def.slug)
        assert importer_def.worker_class in WORKER_DEFS_BY_NAME
        assert importer_def.slug in WORKER_DEFS_BY_NAME[importer_def.worker_class].importers

    control_start_importers = {
        importer_slug
        for worker_def in WORKER_DEFS
        if worker_def.include_in_control and worker_def.role == "start"
        for importer_slug in worker_def.importers
    }
    assert control_start_importers == set(control_imports._SINGLE_JOB_ADAPTERS)
    assert set(control_imports._CANCELABLE_IMPORTERS) == set(CANCELABLE_IMPORTERS)
    assert set(control_imports._FINISH_IMPORTERS) == set(FINISH_IMPORTERS)
    assert set(FINISH_FUNCTION_REFS) == set(FINISH_IMPORTERS)
    assert control_workers.WorkerSpec is WorkerSpec
    assert control_workers._START_WORKERS == START_WORKERS
    assert control_workers._FINISH_WORKERS == FINISH_WORKERS
    assert control_workers._WORKERS == CONTROL_WORKERS
    assert control_workers._BY_QUEUE == WORKERS_BY_QUEUE
    assert control_workers._BY_WORKER_CLASS == WORKERS_BY_CLASS
    assert control_workers._BY_IMPORTER_ROLE == WORKERS_BY_IMPORTER_ROLE
    assert WORKERS_BY_IMPORTER_ROLE[("ptg", "start")].worker_class == "process.PTG"
    assert resolve_finish_function("claims-pricing") is resolve_finish_function("claims-procedures")
    assert control_imports.ALL_STATUS_IDEMPOTENCY_IMPORTERS == ALL_STATUS_IDEMPOTENCY_IMPORTERS
    assert control_imports._PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS == PTG_CONTROL_QUEUE_BY_RESOURCE_CLASS

    for slug, expected_family in IMPORTER_FAMILY_BY_SLUG.items():
        assert control_imports._importer_family(slug) == expected_family

    # External module adapter constants stay identical to the registry-built entries.
    for slug, external_adapter in (
        ("cms-npd", CMS_NPD_CONTROL_ADAPTER),
        ("cms-star-ratings", CMS_STAR_RATINGS_CONTROL_ADAPTER),
        (EM_ATTRIBUTION_IMPORTER, EM_ATTRIBUTION_ADAPTER),
    ):
        expected_adapter = {
            **external_adapter,
            "job_prefix": external_adapter.get("job_prefix") or f"{slug.replace('-', '_')}_start",
        }
        assert control_imports._SINGLE_JOB_ADAPTERS[slug] == expected_adapter

    monkeypatch.setattr(control_workers, "_load_resource_profiles_by_key", lambda: {})
    for worker_class, expected_resources in PROFILE_JOB_RESOURCES_BY_WORKER_CLASS.items():
        spec = control_workers._BY_WORKER_CLASS[worker_class]
        assert control_workers._worker_job_resources(spec, {}) == expected_resources


def test_import_main_stays_lazy_without_loading_api_or_requiring_log_cfg():
    """Importing ``main`` must not require HLTHPRT_LOG_CFG or eagerly initialize Sanic."""
    env_by_name = _pythonpath_env_with_repo_root()
    env_by_name.pop("HLTHPRT_LOG_CFG", None)
    script = (
        "import json, sys, main; "
        "api_loaded = sorted(name for name in sys.modules if name == 'api' or name.startswith('api.')); "
        "print(json.dumps({'api_loaded': api_loaded, 'cached_api': main._RUNTIME_STATE.sanic_instance is not None, "
        "'api_in_dir': 'api' in dir(main)}))"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        check=True,
        env=env_by_name,
        text=True,
    )
    probe = json.loads(completed.stdout)
    assert probe["api_loaded"] == []
    assert probe["cached_api"] is False
    assert probe["api_in_dir"] is True


def test_main_lazy_bootstrap_env_and_logging_contracts(monkeypatch):
    """Exercise lazy env, logging, __getattr__, __dir__, and CLI entry wrapper."""
    import main as app_main

    assert "api" in dir(app_main)
    with pytest.raises(AttributeError, match="no attribute"):
        getattr(app_main, "nonexistent_lazy_symbol")

    load_calls: list[Path] = []
    monkeypatch.setattr(app_main._RUNTIME_STATE, "has_loaded_env", False)
    monkeypatch.setattr(app_main, "load_dotenv", lambda *, dotenv_path: load_calls.append(dotenv_path))
    app_main._ensure_runtime_env()
    app_main._ensure_runtime_env()
    assert load_calls == [app_main.env_path]

    dict_configs: list[dict] = []
    monkeypatch.setattr(app_main._RUNTIME_STATE, "has_configured_logging", False)
    monkeypatch.setattr(app_main.logging.config, "dictConfig", dict_configs.append)
    monkeypatch.delenv("HLTHPRT_LOG_CFG", raising=False)
    app_main._configure_logging(is_required=False)
    assert dict_configs == []
    with pytest.raises(KeyError, match="HLTHPRT_LOG_CFG"):
        app_main._configure_logging(is_required=True)

    log_cfg = str(Path(__file__).resolve().parents[1] / "logging.yaml")
    monkeypatch.setenv("HLTHPRT_LOG_CFG", log_cfg)
    app_main._configure_logging(is_required=True)
    app_main._configure_logging(is_required=True)
    assert len(dict_configs) == 1

    cli_calls: list[str] = []
    monkeypatch.setattr(app_main, "cli", lambda: cli_calls.append("ran"))
    app_main._run_main_cli()
    assert cli_calls == ["ran"]


def test_main_lazy_api_and_sanic_worker_loader_contracts(monkeypatch):
    """Exercise lazy API caching, worker loader bootstrap, and serve loader propagation."""
    from sanic import Sanic

    import main as app_main
    from api.request_lifecycle import RequestLifecycleSanic

    log_cfg = str(Path(__file__).resolve().parents[1] / "logging.yaml")
    monkeypatch.setenv("HLTHPRT_LOG_CFG", log_cfg)
    monkeypatch.setattr(app_main._RUNTIME_STATE, "sanic_instance", None)
    monkeypatch.delattr(app_main, "api", raising=False)
    lazy_app = app_main.api
    assert lazy_app is app_main.get_api()
    assert getattr(lazy_app.ctx, "_worker_app_loader", None) is not None
    assert app_main._load_worker_api() is lazy_app

    monkeypatch.setitem(lazy_app.config, "LOG_CFG", "")
    assert app_main._load_worker_api() is lazy_app
    monkeypatch.setitem(lazy_app.config, "LOG_CFG", log_cfg)

    app_main._restrict_asyncpg_server_capabilities()
    wrapped_detector = app_main.connection._detect_server_capabilities
    app_main._restrict_asyncpg_server_capabilities()
    assert app_main.connection._detect_server_capabilities is wrapped_detector

    serve_calls: list[tuple[object, object, object]] = []

    def _fake_serve(cls, primary=None, *, app_loader=None, factory=None):
        serve_calls.append((primary, app_loader, factory))

    monkeypatch.setattr(Sanic, "serve", classmethod(_fake_serve))
    RequestLifecycleSanic.serve(primary=lazy_app)
    RequestLifecycleSanic.serve(primary=lazy_app, app_loader="explicit")
    assert serve_calls == [
        (lazy_app, lazy_app.ctx._worker_app_loader, None),
        (lazy_app, "explicit", None),
    ]


def test_sanic_spawn_worker_loads_lazy_main_app_in_fresh_subprocess():
    """Spawned Sanic worker AppLoader loads main:api cleanly in a fresh interpreter."""
    env_by_name = _pythonpath_env_with_repo_root()
    env_by_name["HLTHPRT_LOG_CFG"] = str(Path(__file__).resolve().parents[1] / "logging.yaml")
    script = (
        "from sanic.worker.loader import AppLoader; "
        "loader = AppLoader(module_input='main:_load_worker_api', as_factory=True); "
        "app = loader.load(); "
        "assert app.name == 'mrf-api'; "
        "assert app is loader.load(); "
        "print('OK')"
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        check=True,
        env=env_by_name,
        text=True,
    )
    assert completed.stdout.strip() == "OK"
