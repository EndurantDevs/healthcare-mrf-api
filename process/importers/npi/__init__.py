# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Modular subpackage for the canonical NPPES / NPI importer."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from process.importers.npi import (
        compat,
        constants,
        enrichment,
        evidence,
        finalize,
        ingest,
        lease,
        staging_rows,
    )

_SUBMODULES = frozenset(
    {
        "compat",
        "constants",
        "enrichment",
        "evidence",
        "finalize",
        "ingest",
        "lease",
        "staging_rows",
    }
)

__all__ = (
    "compat",
    "constants",
    "enrichment",
    "evidence",
    "finalize",
    "ingest",
    "lease",
    "staging_rows",
)


def __getattr__(name: str) -> Any:
    """Lazily resolve submodules without triggering eager circular imports."""
    if name in _SUBMODULES:
        return importlib.import_module(f"{__name__}.{name}")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """Expose lazy submodule exports to dir() introspection."""
    return sorted(set(globals()) | set(__all__))
