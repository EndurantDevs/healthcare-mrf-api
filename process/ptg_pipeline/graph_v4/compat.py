# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-importing compatibility lookup helpers for extracted V4 graph compiler modules."""

from __future__ import annotations

import sys

__all__ = ("compiler_override",)

_FACADE_MODULE = "process.ptg_parts.ptg2_v4_graph_compiler"


def compiler_override[T](name: str, default: T) -> T:
    """Return an attribute patched onto ptg2_v4_graph_compiler if loaded, else default."""
    facade = sys.modules.get(_FACADE_MODULE)
    return getattr(facade, name, default) if facade is not None else default
