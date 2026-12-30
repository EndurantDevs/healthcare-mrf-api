# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Lazy importer package exposing ARQ worker classes and CLI command groups."""

from __future__ import annotations

from process.registry_required_target_cli_preflight import preflight_module_arguments

preflight_module_arguments()

import asyncio
import importlib
import sys
import types
from typing import Any

from arq.worker import func as arq_func

from process.control_lifecycle import (
    _flush_terminal_status_events,
    mark_control_run,
)
from process.control_lifecycle import (
    control_single_job_start as _control_single_job_start,
)
from process.registry import (
    CLI_COMMAND_ALIASES,
    FINISH_CLI_COMMANDS,
    LAZY_SYMBOL_ALIASES,
    PROVIDER_DIRECTORY_MIN_JOB_TIMEOUT_SECONDS,
    START_CLI_COMMANDS,
    WORKER_DEFS_BY_NAME,
    LazyCommandGroup,
    build_worker_class,
)
from process.registry import (
    _npi_job_timeout as _npi_job_timeout,
)
from process.registry import (
    _ptg_job_timeout as _ptg_job_timeout,
)
from process.registry import (
    _ptg_max_jobs as _ptg_max_jobs,
)
from process.registry import (
    _ptg_queue_read_limit as _ptg_queue_read_limit,
)
from process.registry import (
    _worker_int_env as _worker_int_env,
)

for _cached_lazy_name in (*WORKER_DEFS_BY_NAME, *LAZY_SYMBOL_ALIASES, *CLI_COMMAND_ALIASES):
    globals().pop(_cached_lazy_name, None)


class _ProcessPackageModule(types.ModuleType):
    """Preserve Click command attributes when identically named submodules import lazily."""

    def __setattr__(self, name: str, value: Any) -> None:
        if name in CLI_COMMAND_ALIASES and isinstance(value, types.ModuleType) and value.__name__ == f"process.{name}":
            return
        super().__setattr__(name, value)


sys.modules[__name__].__class__ = _ProcessPackageModule

try:
    import uvloop
except ImportError:
    uvloop = None

_ASYNCIO_RUN = asyncio.run


def run_import(coro):
    """Run an import coroutine with the supported event loop, preserving patched asyncio runners."""
    if uvloop is not None and asyncio.run is _ASYNCIO_RUN:
        return uvloop.run(coro)
    return asyncio.run(coro)


_run = run_import


async def _ptg_candidate_audit_startup(ctx):
    """Fail before DB/network work if the audit worker lost uvloop."""
    loop = asyncio.get_running_loop()
    if uvloop is None or not isinstance(loop, uvloop.Loop):
        raise RuntimeError("PTG candidate audit requires uvloop")
    await getattr(sys.modules[__name__], "db_startup")(ctx)


control_single_job_start = arq_func(_control_single_job_start, max_tries=1)


async def _hospital_price_control_single_job_start(ctx, task=None, **arq_metadata):
    """Run only the control target assigned to the credential-bearing worker."""

    if not isinstance(task, dict) or (
        task.get("importer") != "hospital-prices"
        or task.get("target_module") != "process.hospital_prices"
        or task.get("target_function") != "process_data"
        or task.get("call_style", "ctx_task") != "ctx_task"
        or task.get("run_shutdown", False) is not False
        or not isinstance(task.get("task"), dict)
    ):
        run_id = task.get("run_id") if isinstance(task, dict) else None
        if type(run_id) is str and (run_id := run_id.strip()):
            is_marked = await mark_control_run(
                run_id,
                status="failed",
                phase_detail="hospital price control target rejected",
                progress_message="target rejected",
                error={
                    "code": "control_target_rejected",
                    "message": "HospitalPrices control target is not allowed",
                },
                expected_state=("hospital-prices", "queued"),
            )
            if is_marked:
                await _flush_terminal_status_events(run_id)
        raise ValueError("HospitalPrices control target is not allowed")
    return await _control_single_job_start(ctx, task, **arq_metadata)


process_group = LazyCommandGroup(
    target_by_name=START_CLI_COMMANDS,
    name="process-group",
    help="Initiate run of importers",
)

process_group_end = LazyCommandGroup(
    target_by_name=FINISH_CLI_COMMANDS,
    name="process-group-end",
    help="Finalize run of importers",
)


def __getattr__(name: str) -> Any:
    """Resolve ARQ worker settings classes, Click commands, and legacy aliases on demand."""
    worker_def = WORKER_DEFS_BY_NAME.get(name)
    if worker_def is not None:
        worker_class = build_worker_class(worker_def, process_module=sys.modules[__name__])
        globals()[name] = worker_class
        return worker_class
    alias_target = CLI_COMMAND_ALIASES.get(name) or LAZY_SYMBOL_ALIASES.get(name)
    if alias_target is not None:
        module_name, attr_name = alias_target
        module = importlib.import_module(module_name)
        value = getattr(module, attr_name)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """Include lazily resolved worker classes, CLI commands, and entrypoint aliases in dir(process)."""
    return sorted({*globals(), *WORKER_DEFS_BY_NAME, *CLI_COMMAND_ALIASES, *LAZY_SYMBOL_ALIASES})


__all__ = [
    "PROVIDER_DIRECTORY_MIN_JOB_TIMEOUT_SECONDS",
    "control_single_job_start",
    "process_group",
    "process_group_end",
    "run_import",
    *WORKER_DEFS_BY_NAME,
]
