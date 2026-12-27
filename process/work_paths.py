# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared work-root path resolution for managed import artifacts and workdirs."""

from __future__ import annotations

import os
from pathlib import Path

WORK_ROOT_ENV = "HLTHPRT_WORK_ROOT"
DEFAULT_WORK_ROOT = "/work"


def configured_work_root() -> str | None:
    """Return the raw ``HLTHPRT_WORK_ROOT`` value when set in the environment."""
    return os.environ.get(WORK_ROOT_ENV)


def work_subdir(relative_path: str, *, fallback_dir: str | None = None) -> Path:
    """Resolve one dataset subdirectory under ``HLTHPRT_WORK_ROOT`` (default ``/work``).

    When ``HLTHPRT_WORK_ROOT`` is unset and ``fallback_dir`` is provided, return
    ``Path(fallback_dir)`` unchanged so non-``/work`` defaults remain identical.
    When ``HLTHPRT_WORK_ROOT`` is set to an empty or whitespace string, raise
    ``ValueError``.
    """
    configured = configured_work_root()
    if configured is None:
        if fallback_dir is not None:
            return Path(fallback_dir)
        return Path(DEFAULT_WORK_ROOT) / relative_path
    cleaned = configured.strip()
    if not cleaned:
        raise ValueError("work_root_invalid")
    return Path(cleaned) / relative_path
