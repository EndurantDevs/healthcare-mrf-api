# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Modular subpackage for the Provider Directory FHIR importer."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from process.importers.provider_directory import (
        acquisition,
        artifact_sql,
        artifacts,
        bulk_export,
        candidate_seeds,
        capacity,
        compat,
        endpoint_verification,
        ingestion,
        normalization,
        options,
        orchestration,
        pagination,
        projection,
        publication,
        reverse_lookup,
        sql_templates,
    )
    from process.importers.provider_directory.options import (
        ProviderDirectoryFhirCommandOptions,
        bind_command_signature,
    )

_SUBMODULES = frozenset(
    {
        "acquisition",
        "artifact_sql",
        "artifacts",
        "bulk_export",
        "candidate_seeds",
        "capacity",
        "compat",
        "endpoint_verification",
        "ingestion",
        "normalization",
        "options",
        "orchestration",
        "pagination",
        "projection",
        "publication",
        "reverse_lookup",
        "sql_templates",
    }
)

_OPTION_EXPORTS = frozenset(
    {
        "ProviderDirectoryFhirCommandOptions",
        "bind_command_signature",
    }
)

__all__ = (
    "ProviderDirectoryFhirCommandOptions",
    "acquisition",
    "artifact_sql",
    "artifacts",
    "bind_command_signature",
    "bulk_export",
    "candidate_seeds",
    "capacity",
    "compat",
    "endpoint_verification",
    "ingestion",
    "normalization",
    "options",
    "orchestration",
    "pagination",
    "projection",
    "publication",
    "reverse_lookup",
    "sql_templates",
)


def __getattr__(name: str) -> Any:
    """Lazily resolve subpackages and option helpers without eager circular imports."""
    if name in _SUBMODULES:
        return importlib.import_module(f"{__name__}.{name}")
    if name in _OPTION_EXPORTS:
        options_module = importlib.import_module(f"{__name__}.options")
        return getattr(options_module, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """Expose lazy subpackage and option exports to dir() introspection."""
    return sorted(set(globals()) | set(__all__))
