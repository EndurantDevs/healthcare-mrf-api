# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-importing compatibility lookup helpers for extracted MRF initial modules."""

from __future__ import annotations

import importlib
import logging
import sys
from typing import Any

from process.control_lifecycle import mark_control_run

_INITIAL_MODULE = "process.initial"

__all__ = (
    "call_mark_control_run",
    "initial_attr",
    "initial_logger",
    "initial_module",
    "initial_override",
)


def initial_override[T](name: str, default: T) -> T:
    """Return an attribute patched onto process.initial if loaded, else default."""
    initial_mod = sys.modules.get(_INITIAL_MODULE)
    if initial_mod is None:
        return default
    return getattr(initial_mod, name, default)


def initial_attr(name: str) -> Any:
    """Resolve an attribute from process.initial on demand at runtime."""
    initial_mod = sys.modules.get(_INITIAL_MODULE)
    if initial_mod is None:
        initial_mod = importlib.import_module(_INITIAL_MODULE)
    return getattr(initial_mod, name)


def initial_module() -> Any:
    """Return the process.initial module on demand at runtime."""
    initial_mod = sys.modules.get(_INITIAL_MODULE)
    if initial_mod is None:
        initial_mod = importlib.import_module(_INITIAL_MODULE)
    return initial_mod


def initial_logger() -> logging.Logger:
    """Return the shared logger used by process.initial."""
    return initial_override("logger", logging.getLogger(_INITIAL_MODULE))


async def call_mark_control_run(run_id: str | None, **kwargs: Any) -> Any:
    """Call mark_control_run through process.initial, allowing untracked None run IDs."""
    mark_run_fn: Any = initial_override("mark_control_run", mark_control_run)
    return await mark_run_fn(run_id, **kwargs)
