# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Declarative specifications for ARQ workers, profile importers, and CLI commands."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class WorkerFuncRef:
    """Reference to one lazily imported ARQ task function."""

    module: str
    attr: str
    arq_name: str | None = None
    max_tries: int | None = None
    use_job_timeout: bool = False


@dataclass(frozen=True, slots=True)
class WorkerDef:
    """Declarative specification for one ARQ worker settings class."""

    class_name: str
    queue_name: str
    functions: tuple[WorkerFuncRef, ...] = ()
    importers: tuple[str, ...] = ()
    role: Literal["start", "finish"] = "start"
    include_in_control: bool = True
    on_startup: tuple[str, str] | None = ("process.ext.utils", "db_startup")
    on_shutdown: tuple[str, str] | None = None
    max_jobs: int = 1
    max_jobs_env: str | None = None
    max_jobs_min: int | None = None
    max_jobs_strict_env: bool = False
    queue_read_limit: int | None = 1
    queue_read_limit_env: str | None = None
    queue_read_limit_multiplier: int | None = None
    queue_read_limit_min: int | None = None
    queue_read_limit_strict_env: bool = False
    job_timeout: int | None = 86400
    job_timeout_env: str | None = None
    job_timeout_fallback_env: str | None = None
    job_timeout_min: int | None = None
    job_timeout_offset: int = 0
    job_timeout_strict_env: bool = False
    burst: bool | None = None
    max_tries: int | None = None
    base_class_name: str | None = None


@dataclass(frozen=True, slots=True)
class ProfileImporterDef:
    """Single source of truth for a state or CMS provider profile importer."""

    slug: str
    source_key: str
    display_name: str
    worker_class: str
    module: str
    cli_attr: str
    target_function: str = "import_profiles"
    payload: str = "control_wrapped"
    cancelable: bool = True
    job_timeout_env: str | None = None
    job_timeout_offset: int = 0


@dataclass(frozen=True, slots=True)
class StopCommandDef:
    """Declarative definition for a CLI queue-drain and finalize stop command."""

    command_name: str
    start_worker: str
    finish_worker: str
    help_text: str
