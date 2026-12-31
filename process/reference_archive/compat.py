# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Runtime compatibility lookup helpers for ``process.reference_family_archive``."""

from __future__ import annotations

import importlib
import logging
import sys
from typing import Any

_ARCHIVE_MODULE = "process.reference_family_archive"


def archive_override[T](name: str, default: T) -> T:
    """Return an active override on ``process.reference_family_archive`` without importing it."""
    module = sys.modules.get(_ARCHIVE_MODULE)
    if module is not None and hasattr(module, name):
        return getattr(module, name)
    return default


def archive_attr(name: str) -> Any:
    """Resolve an attribute from ``process.reference_family_archive`` on demand at runtime."""
    module = sys.modules.get(_ARCHIVE_MODULE)
    if module is None:
        module = importlib.import_module(_ARCHIVE_MODULE)
    return getattr(module, name)


def archive_logger() -> logging.Logger:
    """Return the shared logger used by ``process.reference_family_archive``."""
    return archive_override("logger", logging.getLogger(_ARCHIVE_MODULE))
