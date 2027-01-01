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
    k8s_resource_tier: Literal["compact", "standard", "large"] | None = None


def state_profile_spec(
    source_key: str,
    display_name: str,
    worker_class: str,
    *,
    module: str | None = None,
    resource_tier: Literal["compact", "standard", "large"] | None = "standard",
    timeout_env: tuple[str, int] | None = None,
    entrypoint: tuple[str, str] = ("import_profiles", "control_wrapped"),
    can_cancel: bool = True,
) -> ProfileImporterDef:
    """Build one state medical-board ProfileImporterDef from shared conventions."""
    slug = f"{source_key}-profile"
    cli_attr = slug.replace("-", "_")
    resolved_module = module
    if resolved_module is None:
        state_stem = "_".join(source_key.split("-")[:-1])
        if not state_stem:
            raise ValueError(f"Cannot infer module path from single-token source_key {source_key!r}; pass module=")
        resolved_module = f"process.{state_stem}_profile"
    target_function, payload_mode = entrypoint
    job_timeout_env, job_timeout_offset = timeout_env if timeout_env is not None else (None, 0)
    return ProfileImporterDef(
        slug=slug,
        source_key=source_key,
        display_name=display_name,
        worker_class=worker_class,
        module=resolved_module,
        cli_attr=cli_attr,
        target_function=target_function,
        payload=payload_mode,
        cancelable=can_cancel,
        job_timeout_env=job_timeout_env,
        job_timeout_offset=job_timeout_offset,
        k8s_resource_tier=resource_tier,
    )


@dataclass(frozen=True, slots=True)
class ControlImporterDef:
    """Declarative control-plane adapter, family, and policy metadata for one importer."""

    slug: str
    family: Literal["mrf", "claims", "provider", "pharmacy", "geo", "reference", "other"]
    worker_class: str
    function: str = "control_single_job_start"
    payload: str = "control_wrapped"
    target_module: str | None = None
    target_function: str | None = None
    run_shutdown: bool = False
    job_prefix: str | None = None
    cancelable: bool = False
    all_status_idempotency: bool = False
    expose_function_in_registry: bool = False


@dataclass(frozen=True)
class WorkerSpec:
    """Control-plane worker specification keyed by queue, class, and importers."""

    queue: str
    worker_class: str
    importers: tuple[str, ...]
    role: str = "start"


@dataclass(frozen=True, slots=True)
class StopCommandDef:
    """Declarative definition for a CLI queue-drain and finalize stop command."""

    command_name: str
    start_worker: str
    finish_worker: str
    help_text: str
