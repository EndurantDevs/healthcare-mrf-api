# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Response serialization and synchronous GC suspension helpers for pricing routes."""

from __future__ import annotations

import gc
import threading
from collections.abc import Mapping
from typing import Any

import meteorjson as orjson
from sanic import response

from api.billing_search_access_contract import BILLING_SEARCH_CACHE_CONTROL
from api.ptg2_capacity_evidence import maybe_attach_capacity_evidence_headers


class _SyncGCSuspensionGuard:
    """Thread-safe, re-entrant refcounted synchronous GC suspension guard.

    Coordinates cooperating synchronous callers so cyclic GC stays disabled
    until the outermost holder exits. Must never span an ``await`` expression.
    """

    __slots__ = ("_depth", "_lock", "_was_enabled")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._depth = 0
        self._was_enabled = False

    def acquire(self) -> None:
        """Disable cyclic GC while held, preserving prior enabled state."""
        with self._lock:
            is_enabled_now = gc.isenabled()
            if self._depth == 0:
                self._was_enabled = is_enabled_now
            if is_enabled_now:
                gc.disable()
                self._was_enabled = True
            self._depth += 1

    def release(self) -> None:
        """Re-enable cyclic GC on the outermost exit when GC had been enabled."""
        with self._lock:
            if self._depth <= 0:
                self._depth = 0
                return
            self._depth -= 1
            if self._depth == 0 and self._was_enabled:
                self._was_enabled = False
                gc.enable()

    def __enter__(self) -> _SyncGCSuspensionGuard:
        self.acquire()
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        del exc_type, exc_val, exc_tb
        self.release()


_PTG2_RESPONSE_GC_GUARD = _SyncGCSuspensionGuard()


def suspend_gc_for_ptg2_response() -> _SyncGCSuspensionGuard:
    """Return the shared synchronous GC suspension context manager for PTG2 encoding."""
    return _PTG2_RESPONSE_GC_GUARD


def json_response(payload: Any, *, status: int = 200) -> Any:
    """Encode a pricing JSON response with meteorjson while suspending cyclic GC."""
    with suspend_gc_for_ptg2_response():
        encoded_body = orjson.dumps(payload, default=str)
    return response.raw(
        encoded_body,
        status=status,
        content_type="application/json",
    )


def ptg_json_response(request: Any, payload: Any, *, status: int = 200) -> Any:
    """Serialize one PTG result and optionally attach authenticated evidence."""
    item_rows = payload.get("items") if isinstance(payload, Mapping) else None
    result_count = len(item_rows) if isinstance(item_rows, list) else None
    ptg_response = maybe_attach_capacity_evidence_headers(
        request,
        json_response(payload, status=status),
        result_count=result_count,
    )
    ptg_response.headers["Cache-Control"] = BILLING_SEARCH_CACHE_CONTROL
    return ptg_response


def state_scan_generation_expired_response(request: Any) -> Any:
    """Return the opaque continuation-expiry response."""
    return ptg_json_response(
        request,
        {
            "error": {
                "code": "billing_search_cursor_generation_expired",
                "message": ("Billing search cursor generation is no longer available."),
            }
        },
        status=409,
    )


def projection_unavailable_response(request: Any, message: str) -> Any:
    """Return a projection-readiness failure."""
    return ptg_json_response(
        request,
        {"error": {"code": "pricing_projection_unavailable", "message": message}},
        status=503,
    )
