# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Runtime compatibility lookup helpers for ``process.florida_mqa_profile``."""

from __future__ import annotations

import importlib
import sys
from typing import Any

_FLORIDA_MODULE = "process.florida_mqa_profile"
_FACADE_DEFAULTS: dict[str, Any] = {}


def florida_override[T](name: str, default: T) -> T:
    """Return an active override on ``process.florida_mqa_profile`` without importing it."""
    module = sys.modules.get(_FLORIDA_MODULE)
    if module is not None and hasattr(module, name):
        return getattr(module, name)
    return default


def florida_attr(name: str) -> Any:
    """Resolve an attribute from ``process.florida_mqa_profile`` on demand at runtime."""
    module = sys.modules.get(_FLORIDA_MODULE)
    if module is None:
        module = importlib.import_module(_FLORIDA_MODULE)
    return getattr(module, name)


def register_facade_default(name: str, default_fn: Any) -> None:
    """Register the unmodified facade wrapper so patched replacements can be detected."""
    _FACADE_DEFAULTS[name] = default_fn


def florida_patched(name: str) -> Any | None:
    """Return a monkeypatched attribute on ``process.florida_mqa_profile`` if replaced."""
    module = sys.modules.get(_FLORIDA_MODULE)
    if module is None or not hasattr(module, name):
        return None
    current = getattr(module, name)
    if current is _FACADE_DEFAULTS.get(name):
        return None
    return current
