# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Runtime compatibility lookup helpers for ``process.mrf_source_discovery``."""

from __future__ import annotations

import importlib
import logging
import sys
from typing import Any

_DISCOVERY_MODULE = "process.mrf_source_discovery"


def discovery_logger() -> logging.Logger:
    """Return the shared logger for MRF source discovery."""
    return logging.getLogger(_DISCOVERY_MODULE)


def discovery_override[T](name: str, default: T) -> T:
    """Return an active override on ``process.mrf_source_discovery`` without importing it."""
    module = sys.modules.get(_DISCOVERY_MODULE)
    if module is not None and hasattr(module, name):
        return getattr(module, name)
    return default


def discovery_attr(name: str) -> Any:
    """Resolve an attribute from ``process.mrf_source_discovery`` on demand at runtime."""
    module = sys.modules.get(_DISCOVERY_MODULE)
    if module is None:
        module = importlib.import_module(_DISCOVERY_MODULE)
    return getattr(module, name)
