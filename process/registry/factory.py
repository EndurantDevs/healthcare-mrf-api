# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Lazy ARQ worker class factory and lazy Click command group."""

from __future__ import annotations

import importlib
import os
from collections.abc import Iterator, MutableMapping
from typing import Any

import click
from arq.worker import func as arq_func

from process.redis_config import build_redis_settings
from process.serialization import deserialize_job, serialize_job

from .spec import WorkerDef, WorkerFuncRef


class _LazyModuleProxy:
    """Defer importing a module until its first attribute read or write."""

    __slots__ = ("_module", "_module_name")

    def __init__(self, module_name: str) -> None:
        object.__setattr__(self, "_module_name", module_name)
        object.__setattr__(self, "_module", None)

    def _load(self) -> Any:
        module = object.__getattribute__(self, "_module")
        if module is None:
            module = importlib.import_module(object.__getattribute__(self, "_module_name"))
            object.__setattr__(self, "_module", module)
        return module

    def __getattr__(self, name: str) -> Any:
        return getattr(self._load(), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self._load(), name, value)

    def __delattr__(self, name: str) -> None:
        delattr(self._load(), name)

    def __dir__(self) -> list[str]:
        return dir(self._load())

    def __repr__(self) -> str:
        module_name = object.__getattribute__(self, "_module_name")
        return f"<LazyModuleProxy {module_name!r}>"


def lazy_module_proxy(module_name: str) -> Any:
    """Return a transparent proxy that imports ``module_name`` on first access."""
    return _LazyModuleProxy(module_name)


def _worker_int_env(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, "").strip() or default)
    except ValueError:
        return default


def _npi_job_timeout() -> int:
    """Return the bounded NPI worker timeout for full evidence replay."""
    return max(_worker_int_env("HLTHPRT_NPI_JOB_TIMEOUT", 86400), 1)


def _ptg_max_jobs(name: str, default: int) -> int:
    return max(_worker_int_env(name, default), 1)


def _ptg_queue_read_limit(name: str, max_jobs: int) -> int:
    raw = os.environ.get(name)
    if raw:
        try:
            return max(int(raw), 1)
        except ValueError:
            return max(16, 4 * max_jobs)
    return max(16, 4 * max_jobs)


def _ptg_job_timeout(name: str | None = None) -> int:
    default = _worker_int_env("HLTHPRT_PTG_JOB_TIMEOUT", 172800)
    if name:
        return max(_worker_int_env(name, default), 1)
    return max(default, 1)


def _resolve_symbol(module_name: str, attr_name: str, *, process_module: Any) -> Any:
    if module_name == "process":
        return getattr(process_module, attr_name)
    module = importlib.import_module(module_name)
    return getattr(module, attr_name)


def _resolve_max_jobs(worker_def: WorkerDef) -> int:
    max_jobs = worker_def.max_jobs
    if worker_def.max_jobs_env:
        raw_value = os.environ.get(worker_def.max_jobs_env)
        if worker_def.max_jobs_strict_env:
            max_jobs = int(raw_value) if raw_value else worker_def.max_jobs
        else:
            max_jobs = _worker_int_env(worker_def.max_jobs_env, worker_def.max_jobs)
    if worker_def.max_jobs_min is not None:
        return max(max_jobs, worker_def.max_jobs_min)
    return max_jobs


def _resolve_queue_read_limit(worker_def: WorkerDef, max_jobs: int) -> int:
    computed_default = worker_def.queue_read_limit
    if computed_default is None:
        multiplier = worker_def.queue_read_limit_multiplier or 1
        computed_default = multiplier * max_jobs
        if worker_def.queue_read_limit_min is not None:
            computed_default = max(worker_def.queue_read_limit_min, computed_default)
    if not worker_def.queue_read_limit_env:
        return computed_default
    raw_value = os.environ.get(worker_def.queue_read_limit_env)
    if worker_def.queue_read_limit_strict_env:
        return int(raw_value) if raw_value else computed_default
    if not raw_value:
        return computed_default
    try:
        parsed_limit = int(raw_value)
    except ValueError:
        return computed_default
    return max(parsed_limit, 1)


def _resolve_job_timeout(worker_def: WorkerDef) -> int | None:
    if worker_def.job_timeout is None and not worker_def.job_timeout_env:
        return None
    default_timeout = worker_def.job_timeout or 0
    if worker_def.job_timeout_fallback_env:
        default_timeout = _worker_int_env(worker_def.job_timeout_fallback_env, default_timeout)
    timeout = default_timeout
    if worker_def.job_timeout_env:
        raw_value = os.environ.get(worker_def.job_timeout_env)
        if worker_def.job_timeout_strict_env:
            timeout = int(raw_value) if raw_value else default_timeout
        else:
            timeout = _worker_int_env(worker_def.job_timeout_env, default_timeout)
    timeout += worker_def.job_timeout_offset
    if worker_def.job_timeout_min is not None:
        return max(timeout, worker_def.job_timeout_min)
    return timeout


def _resolve_function_entry(
    func_ref: WorkerFuncRef,
    *,
    job_timeout: int | None,
    process_module: Any,
) -> Any:
    target = _resolve_symbol(func_ref.module, func_ref.attr, process_module=process_module)
    if func_ref.arq_name is None and func_ref.max_tries is None and not func_ref.use_job_timeout:
        return target
    kwargs_by_name: dict[str, Any] = {}
    if func_ref.arq_name is not None:
        kwargs_by_name["name"] = func_ref.arq_name
    if func_ref.max_tries is not None:
        kwargs_by_name["max_tries"] = func_ref.max_tries
    if func_ref.use_job_timeout:
        kwargs_by_name["timeout"] = job_timeout
    return arq_func(target, **kwargs_by_name)


def build_worker_class(worker_def: WorkerDef, *, process_module: Any) -> type:
    """Construct one ARQ worker settings class lazily from its declarative spec."""

    if worker_def.base_class_name is not None:
        base_class = getattr(process_module, worker_def.base_class_name)
        namespace_by_name: dict[str, Any] = {
            "__module__": "process",
            "queue_name": worker_def.queue_name,
        }
        return type(worker_def.class_name, (base_class,), namespace_by_name)

    max_jobs = _resolve_max_jobs(worker_def)
    queue_read_limit = _resolve_queue_read_limit(worker_def, max_jobs)
    job_timeout = _resolve_job_timeout(worker_def)
    functions = [
        _resolve_function_entry(func_ref, job_timeout=job_timeout, process_module=process_module)
        for func_ref in worker_def.functions
    ]
    namespace_by_name = {
        "__module__": "process",
        "functions": functions,
        "max_jobs": max_jobs,
        "queue_read_limit": queue_read_limit,
        "queue_name": worker_def.queue_name,
        "job_timeout": job_timeout,
        "redis_settings": build_redis_settings(),
        "job_serializer": serialize_job,
        "job_deserializer": deserialize_job,
    }
    if worker_def.on_startup is not None:
        namespace_by_name["on_startup"] = _resolve_symbol(*worker_def.on_startup, process_module=process_module)
    if worker_def.on_shutdown is not None:
        namespace_by_name["on_shutdown"] = _resolve_symbol(*worker_def.on_shutdown, process_module=process_module)
    if worker_def.burst is not None:
        namespace_by_name["burst"] = worker_def.burst
    if worker_def.max_tries is not None:
        namespace_by_name["max_tries"] = worker_def.max_tries
    return type(worker_def.class_name, (), namespace_by_name)


class LazyCommandMapping(MutableMapping[str, click.Command]):
    """Dictionary-compatible lazy Click command map that defers importer imports."""

    def __init__(self, target_by_name: dict[str, tuple[str, str]]) -> None:
        self._target_by_name = dict(target_by_name)
        self._loaded_by_name: dict[str, click.Command] = {}

    def __getitem__(self, command_name: str) -> click.Command:
        if command_name in self._loaded_by_name:
            return self._loaded_by_name[command_name]
        if command_name not in self._target_by_name:
            raise KeyError(command_name)
        module_name, attr_name = self._target_by_name[command_name]
        module = importlib.import_module(module_name)
        command = getattr(module, attr_name)
        self._loaded_by_name[command_name] = command
        return command

    def __setitem__(self, command_name: str, command: click.Command) -> None:
        self._loaded_by_name[command_name] = command
        self._target_by_name.setdefault(command_name, ("", ""))

    def __delitem__(self, command_name: str) -> None:
        if command_name not in self._target_by_name and command_name not in self._loaded_by_name:
            raise KeyError(command_name)
        self._target_by_name.pop(command_name, None)
        self._loaded_by_name.pop(command_name, None)

    def __iter__(self) -> Iterator[str]:
        return iter(self._target_by_name)

    def __len__(self) -> int:
        return len(self._target_by_name)

    def __contains__(self, command_name: object) -> bool:
        return command_name in self._target_by_name


class LazyCommandGroup(click.Group):
    """Click command group backed by a lazy command mapping."""

    def __init__(
        self,
        *,
        target_by_name: dict[str, tuple[str, str]],
        name: str | None = None,
        **group_kwargs: Any,
    ) -> None:
        super().__init__(name=name, **group_kwargs)
        self.commands = LazyCommandMapping(target_by_name)
