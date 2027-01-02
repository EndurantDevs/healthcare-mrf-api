# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Runtime compatibility facade helpers for extracted provider-quality modules."""

from __future__ import annotations

import importlib
import logging
import sys
from typing import Any

_PROVIDER_QUALITY_MODULE = "process.provider_quality"

__all__ = (
    "facade_logger",
    "provider_quality_facade",
)


def provider_quality_facade() -> Any:
    """Return the live process.provider_quality module so test monkeypatches propagate."""
    module = sys.modules.get(_PROVIDER_QUALITY_MODULE)
    if module is None:
        module = importlib.import_module(_PROVIDER_QUALITY_MODULE)
    return module


def facade_logger() -> logging.Logger:
    """Return the shared logger exposed on process.provider_quality."""
    facade_mod = provider_quality_facade()
    return getattr(facade_mod, "logger", logging.getLogger(_PROVIDER_QUALITY_MODULE))
