# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Runtime compatibility lookup helpers for ``process.ptg``."""

from __future__ import annotations

import importlib
import logging
import sys
from typing import Any

_PTG_MODULE = "process.ptg"


def ptg_override[T](name: str, default: T) -> T:
    """Return an active override on ``process.ptg`` without importing it."""
    module = sys.modules.get(_PTG_MODULE)
    if module is not None and hasattr(module, name):
        return getattr(module, name)
    return default


def ptg_attr(name: str) -> Any:
    """Resolve an attribute from ``process.ptg`` on demand at runtime."""
    module = sys.modules.get(_PTG_MODULE)
    if module is None:
        module = importlib.import_module(_PTG_MODULE)
    return getattr(module, name)


def ptg_logger() -> logging.Logger:
    """Return the shared logger used by ``process.ptg``."""
    return ptg_override("logger", logging.getLogger(_PTG_MODULE))
