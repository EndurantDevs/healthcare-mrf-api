# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Modular subpackage for the initial CMS MRF importer."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from process.importers.mrf_initial import (
        addresses_and_benefits,
        bootstrap_init,
        catalog_archives,
        chunking,
        compat,
        constants,
        formulary_and_index,
        plan_import,
        provider_import,
        publication,
        run_state,
        staging_tables,
    )

_SUBMODULES = frozenset(
    {
        "addresses_and_benefits",
        "bootstrap_init",
        "catalog_archives",
        "chunking",
        "compat",
        "constants",
        "formulary_and_index",
        "plan_import",
        "provider_import",
        "publication",
        "run_state",
        "staging_tables",
    }
)

__all__ = (
    "addresses_and_benefits",
    "bootstrap_init",
    "catalog_archives",
    "chunking",
    "compat",
    "constants",
    "formulary_and_index",
    "plan_import",
    "provider_import",
    "publication",
    "run_state",
    "staging_tables",
)


def __getattr__(name: str) -> Any:
    """Lazily resolve submodules without triggering eager circular imports."""
    if name in _SUBMODULES:
        return importlib.import_module(f"{__name__}.{name}")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """Expose lazy submodule exports to dir() introspection."""
    return sorted(set(globals()) | set(__all__))
