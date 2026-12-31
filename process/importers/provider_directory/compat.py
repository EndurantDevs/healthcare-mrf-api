# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-importing compatibility lookup helpers for extracted Provider Directory modules."""

from __future__ import annotations

import importlib
import logging
import sys
from typing import Any

_MONOLITH_MODULE = "process.provider_directory_fhir"

__all__ = ("monolith_attr", "monolith_logger", "monolith_module", "monolith_override")


def monolith_override(name: str, default: Any) -> Any:
    """Return an attribute patched onto process.provider_directory_fhir if loaded, else default."""
    monolith = sys.modules.get(_MONOLITH_MODULE)
    return getattr(monolith, name, default) if monolith is not None else default


def monolith_attr(name: str) -> Any:
    """Resolve an attribute from process.provider_directory_fhir on demand at runtime."""
    monolith = sys.modules.get(_MONOLITH_MODULE)
    if monolith is None:
        monolith = importlib.import_module(_MONOLITH_MODULE)
    return getattr(monolith, name)


def monolith_module() -> Any:
    """Return the process.provider_directory_fhir module on demand at runtime."""
    monolith = sys.modules.get(_MONOLITH_MODULE)
    if monolith is None:
        monolith = importlib.import_module(_MONOLITH_MODULE)
    return monolith


def monolith_logger() -> logging.Logger:
    """Return the shared logger used by process.provider_directory_fhir."""
    return monolith_override("LOGGER", logging.getLogger(_MONOLITH_MODULE))
