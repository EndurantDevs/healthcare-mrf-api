# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Transaction- and bind-scoped metadata cache for verified API reader sessions."""

from __future__ import annotations

import os
import time
from collections import OrderedDict
from typing import Any

from sqlalchemy import text

READER_METADATA_SESSION_KEY = "_reader_metadata_cache"
_BIND_CACHE_MAX_ENTRIES = 512
_BIND_METADATA_CACHE: OrderedDict[tuple[int, str, str], tuple[float, Any]] = OrderedDict()

_PG_ATTRIBUTE_COLUMNS_SQL = text(
    """
    SELECT attname AS column_name
      FROM pg_catalog.pg_attribute
     WHERE attrelid = to_regclass(:table_ref)
       AND attnum > 0
       AND NOT attisdropped
    """
)
_PG_ATTRIBUTE_FILTERED_SQL = text(
    """
    SELECT attname AS column_name
      FROM pg_catalog.pg_attribute
     WHERE attrelid = to_regclass(:table_ref)
       AND attnum > 0
       AND NOT attisdropped
       AND attname = ANY(:column_names)
    """
)


def _bind_ttl_seconds() -> float:
    raw = os.getenv("HLTHPRT_READER_METADATA_CACHE_TTL_SECONDS")
    if raw is None:
        return 60.0
    try:
        return max(0.0, float(raw))
    except ValueError:
        return 60.0


def _session_bind_id(session: Any) -> int | None:
    get_bind = getattr(session, "get_bind", None)
    if not callable(get_bind):
        return None
    try:
        bind = get_bind()
    except Exception:
        return None
    if bind is None:
        return None
    engine = getattr(bind, "sync_engine", None) or getattr(bind, "engine", None) or bind
    resolved_bind = getattr(engine, "sync_engine", None) or engine
    return id(resolved_bind)


def pg_attribute_columns_query(*, filtered: bool = False):
    """Return a direct pg_attribute column-introspection query."""
    return _PG_ATTRIBUTE_FILTERED_SQL if filtered else _PG_ATTRIBUTE_COLUMNS_SQL


def reader_metadata_get(session: Any, namespace: str, cache_key: str) -> tuple[bool, Any]:
    """Read metadata memoized in the current verified reader transaction or live bind."""
    session_info = getattr(session, "info", None)
    if isinstance(session_info, dict):
        tx_cache = session_info.get(READER_METADATA_SESSION_KEY)
        if isinstance(tx_cache, dict) and (namespace, cache_key) in tx_cache:
            return True, tx_cache[(namespace, cache_key)]
    bind_id = _session_bind_id(session)
    if bind_id is None:
        return False, None
    full_key = (bind_id, namespace, cache_key)
    entry = _BIND_METADATA_CACHE.get(full_key)
    if entry is None:
        return False, None
    expires_at, cached_value = entry
    if time.monotonic() >= expires_at:
        _BIND_METADATA_CACHE.pop(full_key, None)
        return False, None
    _BIND_METADATA_CACHE.move_to_end(full_key)
    return True, cached_value


def reader_metadata_set(session: Any, namespace: str, cache_key: str, cached_value: Any) -> Any:
    """Store metadata in the current verified reader transaction and live bind cache."""
    session_info = getattr(session, "info", None)
    if isinstance(session_info, dict):
        tx_cache = session_info.setdefault(READER_METADATA_SESSION_KEY, {})
        if isinstance(tx_cache, dict):
            tx_cache[(namespace, cache_key)] = cached_value
    bind_id = _session_bind_id(session)
    ttl_seconds = _bind_ttl_seconds()
    if bind_id is not None and ttl_seconds > 0:
        full_key = (bind_id, namespace, cache_key)
        _BIND_METADATA_CACHE[full_key] = (time.monotonic() + ttl_seconds, cached_value)
        _BIND_METADATA_CACHE.move_to_end(full_key)
        while len(_BIND_METADATA_CACHE) > _BIND_CACHE_MAX_ENTRIES:
            _BIND_METADATA_CACHE.popitem(last=False)
    return cached_value


def clear_reader_metadata_cache() -> None:
    """Clear bind-scoped reader metadata cache entries."""
    _BIND_METADATA_CACHE.clear()
