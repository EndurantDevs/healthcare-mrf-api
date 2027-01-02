# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Runtime facade lookup helpers for ``api.endpoint.reports``."""

from __future__ import annotations

import importlib
import sys
from types import ModuleType

__all__ = ("reports_facade",)

_FACADE_MODULE = "api.endpoint.reports"


def reports_facade() -> ModuleType:
    """Return the loaded ``api.endpoint.reports`` facade module."""
    facade = sys.modules.get(_FACADE_MODULE)
    if facade is None:
        facade = importlib.import_module(_FACADE_MODULE)
    return facade
