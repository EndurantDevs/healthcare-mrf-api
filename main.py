#!/usr/bin/env python
# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

import asyncio
import json
import logging.config
import os
import subprocess
import sys
from pathlib import Path

import yaml
from dotenv import load_dotenv

env_path = Path(__file__).absolute().parent / ".env"
load_dotenv(dotenv_path=env_path)

with open(os.environ["HLTHPRT_LOG_CFG"], encoding="utf-8") as log_config_file:
    logging.config.dictConfig(yaml.safe_load(log_config_file))

import arq.cli
import click
import uvloop
from arq.constants import in_progress_key_prefix
from arq.logs import default_log_config
from arq.utils import import_string, timestamp_ms
from arq.worker import create_worker
from asyncpg import connection
from redis.exceptions import ResponseError, WatchError

from api import init_api
from api.request_lifecycle import RequestLifecycleSanic
from db.migrator import db_group
from process import process_group, process_group_end
from process.ptg_wave_receipt_process_authority import (
    RECEIPT_AUTHORITY_ROLE_SIGNER,
    receipt_authority_role,
    require_receipt_authority_worker_count,
    resolve_api_worker_count,
)


def _new_event_loop():
    return uvloop.new_event_loop()


def _run_async(coro):
    return uvloop.run(coro)


asyncio.set_event_loop(_new_event_loop())

api = RequestLifecycleSanic("mrf-api", env_prefix="HLTHPRT_")
init_api(api)


def _default_api_workers() -> int:
    try:
        return max(resolve_api_worker_count(), 1)
    except TypeError, ValueError:
        return 1


def _restrict_asyncpg_server_capabilities() -> None:
    """Disable unsupported backend operations when asyncpg exposes its hook."""

    detect_server_capabilities = getattr(connection, "_detect_server_capabilities", None)
    if not callable(detect_server_capabilities):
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

    connection._detect_server_capabilities = restricted_server_capabilities


@click.command(help="Run sanic server")
@click.option("--host", help="Setup host ip to listen up, default to 0.0.0.0", default="0.0.0.0")
@click.option("--port", help="Setup port to attach, default to 8080", type=int, default=8080)
@click.option(
    "--workers",
    help="Setup workers to run, default from HLTHPRT_API_WORKERS or 1",
    type=int,
    default=_default_api_workers(),
)
@click.option("--debug", help="Enable or disable debugging", is_flag=True)
@click.option("--accesslog", help="Enable or disable access log", is_flag=True)
def start(host, port, workers, debug, accesslog):
    """Start the API server with the requested runtime options."""
    if receipt_authority_role() == RECEIPT_AUTHORITY_ROLE_SIGNER:
        require_receipt_authority_worker_count(workers)
    _restrict_asyncpg_server_capabilities()
    if debug:
        os.environ["HLTHPRT_DB_ECHO"] = "True"
    with open(api.config["LOG_CFG"], encoding="utf-8") as log_file:
        logging.config.dictConfig(yaml.safe_load(log_file))
    api.run(host=host, port=port, workers=workers, debug=debug, auto_reload=debug, access_log=accesslog)


@click.group()
def server():
    """Server commands."""


server.add_command(start)


@click.group()
def cli():
    """Initialize the command-line entry point and event loop."""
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


@manage.command("rollback-terminology-synonyms")
def rollback_terminology_synonyms() -> None:
    """Restore the retained terminology predecessor."""
    from process.terminology_synonyms import rollback_terminology_snapshot

    try:
        result = _run_async(rollback_terminology_snapshot())
    except Exception:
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
    except TimeoutError:
        raise click.ClickException("FHIR formulary manual synchronization timed out") from None
    except Exception:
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


@stop.command("mrf")
@click.option("--burst/--no-burst", default=True, help="Match arq worker burst mode (defaults to burst).")
@click.option("--import-id", help="Override the import_id/import_date passed to worker startup.")
def stop_mrf(burst: bool, import_id: str | None):
    """Drain remaining MRF jobs and run the finish queue."""
    env = os.environ.copy()
    if import_id:
        env["HLTHPRT_IMPORT_ID_OVERRIDE"] = import_id
    else:
        env.pop("HLTHPRT_IMPORT_ID_OVERRIDE", None)

    _run_worker_command("process.MRF", burst, env)
    # Always run the finish queue in burst mode so table swaps happen once jobs are drained.
    _run_worker_command("process.MRF_finish", True, env)


@stop.command("claims-pricing")
@click.option("--burst/--no-burst", default=True, help="Match arq worker burst mode (defaults to burst).")
@click.option("--import-id", help="Override the import_id/import_date passed to worker startup.")
def stop_claims_pricing(burst: bool, import_id: str | None):
    """Drain claims pricing chunk jobs and run the finalize queue."""
    env = os.environ.copy()
    if import_id:
        env["HLTHPRT_IMPORT_ID_OVERRIDE"] = import_id
    else:
        env.pop("HLTHPRT_IMPORT_ID_OVERRIDE", None)

    _run_worker_command("process.ClaimsPricing", burst, env)
    _run_worker_command("process.ClaimsPricing_finish", True, env)


@stop.command("claims-procedures")
@click.option("--burst/--no-burst", default=True, help="Match arq worker burst mode (defaults to burst).")
@click.option("--import-id", help="Override the import_id/import_date passed to worker startup.")
def stop_claims_procedures(burst: bool, import_id: str | None):
    """Drain procedures claims jobs and run the finalize queue."""
    env = os.environ.copy()
    if import_id:
        env["HLTHPRT_IMPORT_ID_OVERRIDE"] = import_id
    else:
        env.pop("HLTHPRT_IMPORT_ID_OVERRIDE", None)

    _run_worker_command("process.ClaimsProcedures", burst, env)
    _run_worker_command("process.ClaimsProcedures_finish", True, env)


@stop.command("drug-claims")
@click.option("--burst/--no-burst", default=True, help="Match arq worker burst mode (defaults to burst).")
@click.option("--import-id", help="Override the import_id/import_date passed to worker startup.")
def stop_drug_claims(burst: bool, import_id: str | None):
    """Drain drug claims jobs and run the finalize queue."""
    env = os.environ.copy()
    if import_id:
        env["HLTHPRT_IMPORT_ID_OVERRIDE"] = import_id
    else:
        env.pop("HLTHPRT_IMPORT_ID_OVERRIDE", None)

    _run_worker_command("process.DrugClaims", burst, env)
    _run_worker_command("process.DrugClaims_finish", True, env)


@stop.command("provider-enrichment")
@click.option("--burst/--no-burst", default=True, help="Match arq worker burst mode (defaults to burst).")
@click.option("--import-id", help="Override the import_id/import_date passed to worker startup.")
def stop_provider_enrichment(burst: bool, import_id: str | None):
    """Drain provider enrichment jobs and trigger NPI-style shutdown publish."""
    env = os.environ.copy()
    if import_id:
        env["HLTHPRT_IMPORT_ID_OVERRIDE"] = import_id
    else:
        env.pop("HLTHPRT_IMPORT_ID_OVERRIDE", None)

    _run_worker_command("process.ProviderEnrichment", burst, env)
    _run_worker_command("process.ProviderEnrichment_finish", True, env)


@stop.command("partd-formulary-network")
@click.option("--burst/--no-burst", default=True, help="Match arq worker burst mode (defaults to burst).")
@click.option("--import-id", help="Override the import_id/import_date passed to worker startup.")
def stop_partd_formulary_network(burst: bool, import_id: str | None):
    """Drain Part D formulary jobs and run the finalize queue."""
    env = os.environ.copy()
    if import_id:
        env["HLTHPRT_IMPORT_ID_OVERRIDE"] = import_id
    else:
        env.pop("HLTHPRT_IMPORT_ID_OVERRIDE", None)

    _run_worker_command("process.PartDFormularyNetwork", burst, env)
    _run_worker_command("process.PartDFormularyNetwork_finish", True, env)


@stop.command("pharmacy-license")
@click.option("--burst/--no-burst", default=True, help="Match arq worker burst mode (defaults to burst).")
@click.option("--import-id", help="Override the import_id/import_date passed to worker startup.")
def stop_pharmacy_license(burst: bool, import_id: str | None):
    """Drain pharmacy-license jobs and run the finalize queue."""
    env = os.environ.copy()
    if import_id:
        env["HLTHPRT_IMPORT_ID_OVERRIDE"] = import_id
    else:
        env.pop("HLTHPRT_IMPORT_ID_OVERRIDE", None)

    _run_worker_command("process.PharmacyLicense", burst, env)
    _run_worker_command("process.PharmacyLicense_finish", True, env)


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


if __name__ == "__main__":
    cli()
