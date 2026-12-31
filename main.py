#!/usr/bin/env python
# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import asyncio
import json
import logging.config
import os
import subprocess
import sys
import traceback
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import arq.cli
import click
import uvloop
import yaml
from arq.constants import in_progress_key_prefix
from arq.logs import default_log_config
from arq.utils import import_string, timestamp_ms
from arq.worker import create_worker
from asyncpg import connection
from dotenv import load_dotenv
from redis.exceptions import ResponseError, WatchError

env_path = Path(__file__).absolute().parent / ".env"


@dataclass
class _MainRuntimeState:
    sanic_instance: Any = None
    has_loaded_env: bool = False
    has_configured_logging: bool = False


_RUNTIME_STATE = _MainRuntimeState()


def _ensure_runtime_env() -> None:
    if _RUNTIME_STATE.has_loaded_env:
        return
    load_dotenv(dotenv_path=env_path)
    _RUNTIME_STATE.has_loaded_env = True


# Load .env before importing db/process so schema-bound SQLAlchemy models see configured env vars.
_ensure_runtime_env()

from db.migrator import db_group
from process import process_group, process_group_end
from process.ptg_wave_receipt_process_authority import (
    RECEIPT_AUTHORITY_ROLE_SIGNER,
    receipt_authority_role,
    require_receipt_authority_worker_count,
    resolve_api_worker_count,
)


def _configure_logging(*, is_required: bool = False) -> None:
    if _RUNTIME_STATE.has_configured_logging:
        return
    log_cfg_path = os.environ.get("HLTHPRT_LOG_CFG")
    if not log_cfg_path:
        if is_required:
            raise KeyError("HLTHPRT_LOG_CFG")
        return
    with open(log_cfg_path, encoding="utf-8") as log_config_file:
        logging.config.dictConfig(yaml.safe_load(log_config_file))
    _RUNTIME_STATE.has_configured_logging = True


def _load_worker_api() -> Any:
    """Bootstrap runtime env, asyncpg guards, logging, and Sanic in spawned workers."""
    _ensure_runtime_env()
    _restrict_asyncpg_server_capabilities()
    app = get_api()
    log_cfg_path = app.config.get("LOG_CFG")
    if log_cfg_path:
        with open(log_cfg_path, encoding="utf-8") as log_file:
            logging.config.dictConfig(yaml.safe_load(log_file))
        _RUNTIME_STATE.has_configured_logging = True
    return app


def get_api() -> Any:
    """Lazily construct and initialize the Sanic application on first access."""
    existing_api = globals().get("api")
    if existing_api is not None:
        return existing_api
    if _RUNTIME_STATE.sanic_instance is None:
        _ensure_runtime_env()
        _configure_logging()
        from sanic.worker.loader import AppLoader

        from api import init_api
        from api.request_lifecycle import RequestLifecycleSanic

        app = RequestLifecycleSanic("mrf-api", env_prefix="HLTHPRT_")
        init_api(app)
        app.ctx._worker_app_loader = AppLoader(module_input="main:_load_worker_api", as_factory=True)
        _RUNTIME_STATE.sanic_instance = app
    globals()["api"] = _RUNTIME_STATE.sanic_instance
    return _RUNTIME_STATE.sanic_instance


def _new_event_loop():
    return uvloop.new_event_loop()


def _run_async(coro):
    return uvloop.run(coro)


def __getattr__(name: str) -> Any:
    """Resolve the Sanic API application lazily so CLI and worker imports stay lightweight."""
    if name == "api":
        return get_api()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """Include lazily resolved ``api`` in dir(main)."""
    return sorted({*globals(), "api"})


def _default_api_workers() -> int:
    _ensure_runtime_env()
    try:
        return max(resolve_api_worker_count(), 1)
    except TypeError, ValueError:
        return 1


def _restrict_asyncpg_server_capabilities() -> None:
    """Disable unsupported backend operations when asyncpg exposes its hook."""

    detect_server_capabilities = getattr(connection, "_detect_server_capabilities", None)
    if not callable(detect_server_capabilities) or getattr(detect_server_capabilities, "_is_restricted", False):
        return

    def restricted_server_capabilities(*args, **kwargs):
        """Retain an unfamiliar future capability object unchanged."""

        capabilities = detect_server_capabilities(*args, **kwargs)
        replace = getattr(capabilities, "_replace", None)
        if not callable(replace):
            return capabilities
        return replace(
            advisory_locks=False,
            notifications=False,
            plpgsql=False,
            sql_reset=False,
            sql_close_all=False,
        )

    restricted_server_capabilities._is_restricted = True
    connection._detect_server_capabilities = restricted_server_capabilities


@click.command(help="Run sanic server")
@click.option("--host", help="Setup host ip to listen up, default to 0.0.0.0", default="0.0.0.0")
@click.option("--port", help="Setup port to attach, default to 8080", type=int, default=8080)
@click.option(
    "--workers",
    help="Setup workers to run, default from HLTHPRT_API_WORKERS or 1",
    type=int,
    default=_default_api_workers,
)
@click.option("--debug", help="Enable or disable debugging", is_flag=True)
@click.option("--accesslog", help="Enable or disable access log", is_flag=True)
def start(host, port, workers, debug, accesslog):
    """Start the API server with the requested runtime options."""
    _ensure_runtime_env()
    if receipt_authority_role() == RECEIPT_AUTHORITY_ROLE_SIGNER:
        require_receipt_authority_worker_count(workers)
    _restrict_asyncpg_server_capabilities()
    if debug:
        os.environ["HLTHPRT_DB_ECHO"] = "True"
    app = get_api()
    with open(app.config["LOG_CFG"], encoding="utf-8") as log_file:
        logging.config.dictConfig(yaml.safe_load(log_file))
    app.run(host=host, port=port, workers=workers, debug=debug, auto_reload=debug, access_log=accesslog)


@click.group()
def server():
    """Server commands."""


server.add_command(start)


@click.group()
def cli():
    """Initialize the command-line entry point and event loop."""
    _ensure_runtime_env()
    _configure_logging()
    # Ensure every CLI invocation has an event loop so libraries relying on
    # asyncio.get_event_loop() behave consistently (e.g. arq worker setup).
    try:
        loop = asyncio.get_event_loop()
        if loop.is_closed():
            raise RuntimeError
    except RuntimeError:
        loop = _new_event_loop()
        asyncio.set_event_loop(loop)
    else:
        # If uvloop is installed (set above), ensure the active loop uses uvloop's implementation.
        if uvloop is not None and not isinstance(loop, uvloop.Loop):
            loop = _new_event_loop()
            asyncio.set_event_loop(loop)


cli.add_command(server)
cli.add_command(process_group, name="start")
cli.add_command(process_group_end, name="finish")
cli.add_command(db_group, name="db")


@click.command(help="Run a single queued ARQ job and exit.")
@click.argument("worker_settings", type=str, required=True)
@click.option("-v", "--verbose", is_flag=True, help=arq.cli.verbose_help)
@click.option("--custom-log-dict", type=str, help=arq.cli.logdict_help)
def worker_once(worker_settings: str, verbose: bool, custom_log_dict: str | None) -> None:
    """Run one job for per-import launcher workers."""
    sys.path.append(os.getcwd())
    settings = import_string(worker_settings)
    log_config = import_string(custom_log_dict) if custom_log_dict else default_log_config(verbose)
    logging.config.dictConfig(log_config)
    worker = _create_single_job_worker(settings)
    worker.run()


def _create_single_job_worker(settings):
    target_job_id = _worker_once_target_job_id()
    scan_limit = _worker_once_scan_limit(settings)
    if target_job_id:
        scan_limit = max(scan_limit, _worker_once_target_scan_limit())
    from process import RegistryFHIRCatalogSync
    from process.registry_fhir_catalog_queue import create_fhir_catalog_worker

    factory = create_fhir_catalog_worker if settings is RegistryFHIRCatalogSync else create_worker
    worker = factory(
        settings,
        burst=True,
        max_jobs=1,
        max_burst_jobs=scan_limit,
        queue_read_limit=scan_limit,
    )
    original_start_jobs = worker.start_jobs

    async def start_jobs_once(job_ids):
        """Clamp burst accounting once this worker claims one real job."""
        selected_job_ids = list(job_ids)
        pod_uid = _worker_pod_uid()
        pool = getattr(worker, "pool", None)
        can_use_pod_uid_claim = bool(
            target_job_id and pod_uid and settings is not RegistryFHIRCatalogSync and pool is not None
        )
        if target_job_id:
            selected_job_ids = [job_id for job_id in selected_job_ids if _job_id_text(job_id) == target_job_id]
            if not selected_job_ids:
                if can_use_pod_uid_claim:
                    assert pod_uid is not None
                    await _run_targeted_pod_uid_claim(worker, target_job_id, pod_uid)
                    return None
                worker.max_burst_jobs = 0
                return None
        if can_use_pod_uid_claim:
            assert target_job_id is not None and pod_uid is not None
            await _run_targeted_pod_uid_claim(worker, target_job_id, pod_uid)
            return None
        jobs_started_before = worker._jobs_started()
        await original_start_jobs(selected_job_ids)
        jobs_started_after = worker._jobs_started()
        if jobs_started_after > jobs_started_before:
            worker.max_burst_jobs = jobs_started_after
        elif target_job_id:
            worker.max_burst_jobs = 0

    worker.start_jobs = start_jobs_once
    return worker


async def _run_targeted_pod_uid_claim(worker, target_job_id: str, pod_uid: str) -> None:
    claim_outcome = await _claim_targeted_job_with_pod_uid(worker, target_job_id, pod_uid)
    if claim_outcome == "started":
        worker.max_burst_jobs = worker._jobs_started()
        return
    if claim_outcome == "locked":
        raise RuntimeError(f"targeted ARQ job {target_job_id} is already in progress")
    worker.max_burst_jobs = 0


async def _claim_targeted_job_with_pod_uid(worker, target_job_id: str, pod_uid: str) -> str:
    """Atomically acquire one targeted ARQ lock directly with this pod's UID."""
    await worker.sem.acquire()
    if worker.job_counter >= worker.max_jobs:
        worker.sem.release()
        return "not_due"
    worker.job_counter = worker.job_counter + 1
    in_progress_key = in_progress_key_prefix + target_job_id
    owner_bytes = f"k8s-pod-uid:{pod_uid}".encode()
    has_started = False
    try:
        async with worker.pool.pipeline(transaction=True) as pipe:
            await pipe.watch(in_progress_key)
            ongoing_exists = await pipe.exists(in_progress_key)
            score = await pipe.zscore(worker.queue_name, target_job_id)
            if ongoing_exists:
                return "locked"
            if score is None or score > timestamp_ms():
                return "not_due"
            pipe.multi()
            pipe.psetex(in_progress_key, int(worker.in_progress_timeout_s * 1000), owner_bytes)
            try:
                await pipe.execute()
            except ResponseError, WatchError:
                return "locked"
        task = worker.loop.create_task(worker.run_job(target_job_id, int(score)))
        task.add_done_callback(lambda _: worker._release_sem_dec_counter_on_complete())
        worker.tasks[target_job_id] = task
        has_started = True
        return "started"
    finally:
        if not has_started:
            worker.job_counter = worker.job_counter - 1
            worker.sem.release()


def _worker_pod_uid() -> str | None:
    raw_pod_uid = os.environ.get("HLTHPRT_WORKER_POD_UID")
    return raw_pod_uid.strip() if raw_pod_uid and raw_pod_uid.strip() else None


_DEFAULT_WORKER_ONCE_QUEUE_SCAN_LIMIT = 16
_DEFAULT_WORKER_ONCE_TARGET_SCAN_LIMIT = 10_000


def _worker_once_scan_limit(settings) -> int:
    return max(
        _positive_int(getattr(settings, "queue_read_limit", None)) or _DEFAULT_WORKER_ONCE_QUEUE_SCAN_LIMIT,
        _DEFAULT_WORKER_ONCE_QUEUE_SCAN_LIMIT,
    )


def _worker_once_target_job_id() -> str | None:
    value = os.environ.get("HLTHPRT_WORKER_ONCE_TARGET_JOB_ID")
    return value.strip() if value and value.strip() else None


def _worker_once_target_scan_limit() -> int:
    return _DEFAULT_WORKER_ONCE_TARGET_SCAN_LIMIT


def _job_id_text(job_id) -> str:
    if isinstance(job_id, bytes):
        return job_id.decode()
    return str(job_id)


def _positive_int(value) -> int | None:
    try:
        parsed = int(value)
    except TypeError, ValueError:
        return None
    return parsed if parsed > 0 else None


@click.group()
def manage():
    """Utility commands for maintaining an existing deployment."""


logger = logging.getLogger(__name__)


def _log_redacted_cli_failure(message: str, exc: BaseException) -> None:
    """Log exception type and stack frame locations without exposing raw exception messages."""
    frames = [
        f"{Path(frame.filename).name}:{frame.lineno}:{frame.name}" for frame in traceback.extract_tb(exc.__traceback__)
    ]
    if frames:
        logger.error("%s (%s) trace=%s", message, type(exc).__name__, " -> ".join(frames))
    else:
        logger.error("%s (%s)", message, type(exc).__name__)


@manage.command("rollback-terminology-synonyms")
def rollback_terminology_synonyms() -> None:
    """Restore the retained terminology predecessor."""
    from process.terminology_synonyms import rollback_terminology_snapshot

    try:
        result = _run_async(rollback_terminology_snapshot())
    except Exception as exc:
        _log_redacted_cli_failure("terminology synonym rollback failed", exc)
        raise click.ClickException("terminology synonym rollback failed") from None
    click.echo(json.dumps(result, sort_keys=True, separators=(",", ":")))


@manage.command("rebuild-provider-geo-search")
@click.option("--force", is_flag=True, help="Build a new generation even if the current one matches its inputs.")
def rebuild_provider_geo_search(force: bool) -> None:
    """Build and publish the all-address geo search projection when its address or NPI inputs changed."""
    from process.provider_geo_search import run_provider_geo_search

    click.echo(json.dumps(_run_async(run_provider_geo_search(force=force)), sort_keys=True))


@manage.command("rollback-provider-geo-search")
def rollback_provider_geo_search() -> None:
    """Point readers back at the previous all-address geo search generation."""
    from process.provider_geo_search import run_provider_geo_search

    click.echo(json.dumps(_run_async(run_provider_geo_search(rollback=True)), sort_keys=True))


@manage.command("procedure-taxonomy")
@click.argument("action", type=click.Choice(("initialize", "refresh", "rollback")))
def manage_procedure_taxonomy(action: str) -> None:
    """Provision, refresh, or roll back the named procedure taxonomy publication."""
    from process.procedure_taxonomy_signals import run_procedure_taxonomy_publication

    click.echo(json.dumps(_run_async(run_procedure_taxonomy_publication(action)), sort_keys=True))


@manage.command("sync-structure")
@click.option("--skip-columns", is_flag=True, default=False, help="Skip adding missing columns")
@click.option("--skip-indexes", is_flag=True, default=False, help="Skip creating indexes")
def sync_structure(skip_columns: bool, skip_indexes: bool):
    """Ensure database tables, columns, and indexes match the SQLAlchemy models."""
    from db.maintenance import render_sync_summary
    from db.maintenance import sync_structure as _sync_structure  # lazy import

    results = _run_async(_sync_structure(add_columns=not skip_columns, add_indexes=not skip_indexes))
    render_sync_summary(results)


@manage.command("verify-formulary-fhir")
@click.option("--source-id", required=True, help="Exact registered source id.")
@click.option("--run-id", required=True, help="Globally unique stable run id.")
@click.option("--cutoff", required=True, help="Timezone-aware exact census cutoff.")
@click.option(
    "--timeout-seconds",
    required=True,
    type=click.IntRange(1, 604_800),
    help="Whole synchronization timeout, from 1 second through 7 days.",
)
def verify_formulary_fhir(
    source_id: str,
    run_id: str,
    cutoff: str,
    timeout_seconds: int,
) -> None:
    """Run the default-off, source-locked, verify-only formulary adapter."""

    from process.formulary_fhir.manual_worker import (
        ManualSynchronizationError,
        manual_result_json,
        synchronize_verified_dataset_manually,
    )

    try:
        synchronization_result = _run_async(
            synchronize_verified_dataset_manually(
                source_id=source_id,
                run_id=run_id,
                cutoff=cutoff,
                timeout_seconds=timeout_seconds,
            )
        )
        rendered_result = manual_result_json(synchronization_result)
    except ManualSynchronizationError as error:
        raise click.ClickException(str(error)) from None
    except TimeoutError as exc:
        _log_redacted_cli_failure("FHIR formulary manual synchronization timed out", exc)
        raise click.ClickException("FHIR formulary manual synchronization timed out") from None
    except Exception as exc:
        _log_redacted_cli_failure("FHIR formulary manual synchronization failed", exc)
        raise click.ClickException("FHIR formulary manual synchronization failed") from None
    click.echo(rendered_result)


@manage.command("rebuild-plan-summary")
@click.option("--test", is_flag=True, help="Use the test database suffix defined via HLTHPRT_TEST_DATABASE_SUFFIX.")
def rebuild_plan_summary(test: bool):
    """Rebuild the plan_search_summary table so /plan/search can use precomputed filters."""
    from process.plan_summary import rebuild_plan_search_summary as _rebuild  # lazy import

    rows = _run_async(_rebuild(test_mode=test))
    click.echo(f"Rebuilt plan_search_summary with {rows} rows")


@click.group()
def stop():
    """Run burst workers to drain specific queues."""


def _run_worker_command(target: str, burst: bool, env: dict[str, str]):
    command_parts = [sys.executable, __file__, "worker", target]
    if burst:
        command_parts.append("--burst")
    click.echo(f"Executing: {' '.join(command_parts)}")
    subprocess.run(command_parts, check=True, env=env)


def _build_stop_callback(start_worker: str, finish_worker: str, help_text: str):
    def _stop_callback(burst: bool, import_id: str | None) -> None:
        env = os.environ.copy()
        if import_id:
            env["HLTHPRT_IMPORT_ID_OVERRIDE"] = import_id
        else:
            env.pop("HLTHPRT_IMPORT_ID_OVERRIDE", None)
        _run_worker_command(start_worker, burst, env)
        _run_worker_command(finish_worker, True, env)

    _stop_callback.__doc__ = help_text
    return _stop_callback


def _register_stop_commands() -> None:
    from process.registry import STOP_COMMAND_DEFS

    for spec in STOP_COMMAND_DEFS:
        command = click.command(spec.command_name, help=spec.help_text)(
            click.option("--burst/--no-burst", default=True, help="Match arq worker burst mode (defaults to burst).")(
                click.option("--import-id", help="Override the import_id/import_date passed to worker startup.")(
                    _build_stop_callback(spec.start_worker, spec.finish_worker, spec.help_text)
                )
            )
        )
        stop.add_command(command, name=spec.command_name)


_register_stop_commands()

stop_mrf = stop.commands["mrf"]
stop_claims_pricing = stop.commands["claims-pricing"]
stop_claims_procedures = stop.commands["claims-procedures"]
stop_drug_claims = stop.commands["drug-claims"]
stop_provider_enrichment = stop.commands["provider-enrichment"]
stop_partd_formulary_network = stop.commands["partd-formulary-network"]
stop_pharmacy_license = stop.commands["pharmacy-license"]


cli.add_command(stop, name="stop")


def _worker_cli(**options):
    if options["worker_settings"] != "process.RegistryFHIRCatalogSync" or options["check"]:
        return arq.cli.cli.callback(**options)
    from process.registry_fhir_catalog_queue import create_fhir_catalog_worker

    sys.path.append(os.getcwd())
    settings = import_string(options["worker_settings"])
    log_config = (
        import_string(options["custom_log_dict"])
        if options["custom_log_dict"]
        else default_log_config(options["verbose"])
    )
    logging.config.dictConfig(log_config)
    if options["watch"]:
        return asyncio.run(_watch_catalog_worker(options["watch"], settings))
    kwargs = {} if options["burst"] is None else {"burst": options["burst"]}
    create_fhir_catalog_worker(settings, **kwargs).run()


async def _watch_catalog_worker(path, settings):
    from signal import SIGUSR1

    from process.registry_fhir_catalog_queue import create_fhir_catalog_worker

    try:
        from watchfiles import awatch
    except ImportError as error:
        raise ImportError("watchfiles not installed, use `uv pip install watchfiles`") from error
    loop, stopped = asyncio.get_running_loop(), asyncio.Event()
    worker = create_fhir_catalog_worker(settings)
    worker.on_stop = lambda signal: stopped.set() if signal != SIGUSR1 else None
    try:
        loop.create_task(worker.async_run())
        async for _ in awatch(path, stop_event=stopped):
            worker.handle_sig(SIGUSR1)
            await worker.close()
            loop.create_task(worker.async_run())
    finally:
        await worker.close()


cli.add_command(worker_once, name="worker-once")
cli.add_command(click.Command("worker", callback=_worker_cli, params=arq.cli.cli.params, help=arq.cli.cli.help))
cli.add_command(manage, name="manage")


def _run_main_cli() -> None:
    _ensure_runtime_env()
    _configure_logging(is_required=True)
    cli()


if __name__ == "__main__":
    _run_main_cli()
