# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-importing compatibility lookup helpers for extracted PTG sidecar readers."""

from __future__ import annotations

import sys
from typing import Any

__all__ = ("sidecars_override",)


def sidecars_override(name: str, default: Any) -> Any:
    """Return an attribute patched onto api.ptg2_db_sidecars if loaded, else default."""
    facade = sys.modules.get("api.ptg2_db_sidecars")
    return getattr(facade, name, default) if facade is not None else default
