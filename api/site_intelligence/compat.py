# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Runtime facade lookup helpers for ``api.endpoint.site_intelligence``."""

from __future__ import annotations

import importlib
import sys
from types import ModuleType

__all__ = ("site_intelligence_facade",)

_FACADE_MODULE = "api.endpoint.site_intelligence"


def site_intelligence_facade() -> ModuleType:
    """Return the loaded ``api.endpoint.site_intelligence`` facade module."""
    facade = sys.modules.get(_FACADE_MODULE)
    if facade is None:
        facade = importlib.import_module(_FACADE_MODULE)
    return facade
