# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Runtime facade lookup helpers for ``api.endpoint.plan``."""

from __future__ import annotations

import importlib
import sys
from types import ModuleType

__all__ = ("plan_facade",)

_FACADE_MODULE = "api.endpoint.plan"


def plan_facade() -> ModuleType:
    """Return the loaded ``api.endpoint.plan`` facade module."""
    facade = sys.modules.get(_FACADE_MODULE)
    if facade is None:
        facade = importlib.import_module(_FACADE_MODULE)
    return facade
