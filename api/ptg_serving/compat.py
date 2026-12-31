# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-importing compatibility lookup helpers for extracted PTG serving modules."""

from __future__ import annotations

import sys

__all__ = ("serving_override",)


def serving_override[T](name: str, default: T) -> T:
    """Return an attribute patched onto api.ptg2_serving if loaded, else default."""
    facade = sys.modules.get("api.ptg2_serving")
    return getattr(facade, name, default) if facade is not None else default
