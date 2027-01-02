# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compatibility lookup helpers for extracted NPI importer modules."""

from __future__ import annotations

import importlib
import sys
from typing import Any

_NPI_MODULE = "process.npi"

__all__ = (
    "npi_attr",
    "npi_facade",
    "npi_override",
)


def npi_facade() -> Any:
    """Return the process.npi compatibility facade on demand at runtime."""
    npi_mod = sys.modules.get(_NPI_MODULE)
    if npi_mod is None:
        npi_mod = importlib.import_module(_NPI_MODULE)
    return npi_mod


def npi_override[T](name: str, default: T) -> T:
    """Return an attribute patched onto process.npi if loaded, else default."""
    npi_mod = sys.modules.get(_NPI_MODULE)
    if npi_mod is None:
        return default
    return getattr(npi_mod, name, default)


def npi_attr(name: str) -> Any:
    """Resolve an attribute from process.npi on demand at runtime."""
    return getattr(npi_facade(), name)
