# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Non-importing compatibility lookup helpers for extracted Provider Directory modules."""

from __future__ import annotations

import sys
from typing import Any

__all__ = ("monolith_override",)


def monolith_override(name: str, default: Any) -> Any:
    """Return an attribute patched onto process.provider_directory_fhir if loaded, else default."""
    monolith = sys.modules.get("process.provider_directory_fhir")
    return getattr(monolith, name, default) if monolith is not None else default
