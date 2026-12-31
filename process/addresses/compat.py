# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-importing runtime compatibility lookup helpers for ``process.entity_address_unified``."""

from __future__ import annotations

import importlib
import logging
import sys
from types import ModuleType
from typing import Any

__all__ = (
    "unified_attr",
    "unified_logger",
    "unified_module",
    "unified_override",
)

_FACADE_MODULE = "process.entity_address_unified"


def unified_override[T](name: str, default: T) -> T:
    """Return an active override on ``process.entity_address_unified`` without importing it."""
    facade = sys.modules.get(_FACADE_MODULE)
    if facade is not None and hasattr(facade, name):
        return getattr(facade, name)
    return default


def unified_module() -> ModuleType:
    """Return the loaded ``process.entity_address_unified`` facade module."""
    facade = sys.modules.get(_FACADE_MODULE)
    if facade is None:
        facade = importlib.import_module(_FACADE_MODULE)
    return facade


def unified_attr(name: str) -> Any:
    """Resolve one attribute from ``process.entity_address_unified`` on demand."""
    return getattr(unified_module(), name)


def unified_logger() -> logging.Logger:
    """Return the shared logger used by ``process.entity_address_unified``."""
    return unified_override("logger", logging.getLogger(_FACADE_MODULE))
