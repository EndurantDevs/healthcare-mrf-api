# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-importing compatibility lookup helpers for extracted PTG publish modules."""

from __future__ import annotations

import sys

__all__ = ("publish_override",)

_FACADE_MODULE = "process.ptg_parts.ptg2_shared_snapshot_publish"


def publish_override[T](name: str, default: T) -> T:
    """Return an attribute patched onto ptg2_shared_snapshot_publish if loaded, else default."""
    facade = sys.modules.get(_FACADE_MODULE)
    return getattr(facade, name, default) if facade is not None else default
