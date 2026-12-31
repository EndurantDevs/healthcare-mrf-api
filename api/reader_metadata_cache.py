# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Transaction- and bind-scoped metadata cache for verified API reader sessions."""

from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass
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


_DEFAULT_BIND_TTL_SECONDS = 60.0


def _bind_ttl_seconds() -> float:
    return _DEFAULT_BIND_TTL_SECONDS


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


def reader_metadata_set(
    session: Any,
    namespace: str,
    cache_key: str,
    cached_value: Any,
    *,
    ttl_seconds: float | None = None,
) -> Any:
    """Store metadata in the current verified reader transaction and live bind cache."""
    session_info = getattr(session, "info", None)
    if isinstance(session_info, dict):
        tx_cache = session_info.setdefault(READER_METADATA_SESSION_KEY, {})
        if isinstance(tx_cache, dict):
            tx_cache[(namespace, cache_key)] = cached_value
    bind_id = _session_bind_id(session)
    resolved_ttl = _bind_ttl_seconds() if ttl_seconds is None else max(0.0, float(ttl_seconds))
    if bind_id is not None and resolved_ttl > 0:
        full_key = (bind_id, namespace, cache_key)
        _BIND_METADATA_CACHE[full_key] = (time.monotonic() + resolved_ttl, cached_value)
        _BIND_METADATA_CACHE.move_to_end(full_key)
        while len(_BIND_METADATA_CACHE) > _BIND_CACHE_MAX_ENTRIES:
            _BIND_METADATA_CACHE.popitem(last=False)
    return cached_value


def bind_metadata_get(session: Any, namespace: str, cache_key: str) -> tuple[bool, Any]:
    """Read bind-scoped cached metadata when the session is attached to a live SQLAlchemy bind."""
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


def bind_metadata_set(
    session: Any,
    namespace: str,
    cache_key: str,
    cached_value: Any,
    *,
    positive_ttl: float = 60.0,
    negative_ttl: float = 5.0,
    is_positive: bool = True,
) -> Any:
    """Store bind-scoped metadata with asymmetric positive/negative monotonic TTLs."""
    bind_id = _session_bind_id(session)
    ttl_seconds = max(0.0, float(positive_ttl if is_positive else negative_ttl))
    if bind_id is not None and ttl_seconds > 0:
        full_key = (bind_id, namespace, cache_key)
        _BIND_METADATA_CACHE[full_key] = (time.monotonic() + ttl_seconds, cached_value)
        _BIND_METADATA_CACHE.move_to_end(full_key)
        while len(_BIND_METADATA_CACHE) > _BIND_CACHE_MAX_ENTRIES:
            _BIND_METADATA_CACHE.popitem(last=False)
    return cached_value


def bind_metadata_cap_expiry(session: Any, namespace: str, cache_key: str, max_ttl_seconds: float) -> None:
    """Shorten an existing bind-scoped cache entry TTL without extending it on repeated hits."""
    bind_id = _session_bind_id(session)
    if bind_id is None:
        return
    full_key = (bind_id, namespace, cache_key)
    entry = _BIND_METADATA_CACHE.get(full_key)
    if entry is None:
        return
    existing_expiry, cached_value = entry
    capped_expiry = min(existing_expiry, time.monotonic() + max(0.0, float(max_ttl_seconds)))
    _BIND_METADATA_CACHE[full_key] = (capped_expiry, cached_value)


def clear_reader_metadata_cache() -> None:
    """Clear bind-scoped reader metadata cache entries."""
    _BIND_METADATA_CACHE.clear()
    from api.plan_release_readiness import clear_release_binding_tables_cache
    from api.ptg2_code_scope import _SEALED_CODE_ROWS_CACHE
    from api.ptg_serving.manifests.scope import _PROVIDER_SET_CACHE_BY_ID, _PROVIDER_SET_CACHE_BY_KEY

    clear_release_binding_tables_cache()
    _SEALED_CODE_ROWS_CACHE.clear()
    _PROVIDER_SET_CACHE_BY_KEY.clear()
    _PROVIDER_SET_CACHE_BY_ID.clear()


async def is_table_available_cached(
    session: Any,
    qualified_name: str,
    *,
    enable_global_cache: bool,
    global_cache: dict[str, tuple[float, bool]],
    global_ttl_seconds: float,
    positive_ttl: float = 60.0,
    negative_ttl: float = 5.0,
) -> bool:
    """Return whether a schema-qualified table exists using guarded, global, or bind-scoped TTL caching."""
    has_guarded_read = getattr(session, "info", {}).get("api_reader_verified") is True
    if has_guarded_read:
        has_entry, cached_exists = reader_metadata_get(session, "pricing_exists", qualified_name)
        if has_entry:
            return bool(cached_exists)
    elif enable_global_cache:
        global_entry = global_cache.get(qualified_name)
        if global_entry is not None:
            ttl_limit = global_ttl_seconds if global_entry[1] else min(global_ttl_seconds, negative_ttl)
            if (time.monotonic() - global_entry[0]) <= ttl_limit:
                return bool(global_entry[1])
            global_cache.pop(qualified_name, None)
    else:
        has_entry, cached_exists = bind_metadata_get(session, "pricing_exists", qualified_name)
        if has_entry:
            return bool(cached_exists)
    query_result = await session.execute(text("SELECT to_regclass(:name)"), {"name": qualified_name})
    table_exists = bool(query_result.scalar())
    if has_guarded_read:
        ttl_seconds = positive_ttl if table_exists else negative_ttl
        return bool(
            reader_metadata_set(session, "pricing_exists", qualified_name, table_exists, ttl_seconds=ttl_seconds)
        )
    if enable_global_cache:
        global_cache[qualified_name] = (time.monotonic(), table_exists)
    else:
        bind_metadata_set(
            session,
            "pricing_exists",
            qualified_name,
            table_exists,
            positive_ttl=positive_ttl,
            negative_ttl=negative_ttl,
            is_positive=table_exists,
        )
    return table_exists


async def load_table_columns_cached(
    session: Any,
    qualified_name: str,
    *,
    enable_global_cache: bool,
    global_cache: dict[str, tuple[float, tuple[str, ...]]],
    global_ttl_seconds: float,
    positive_ttl: float = 60.0,
    negative_ttl: float = 5.0,
) -> set[str]:
    """Return live column names for a schema-qualified table with guarded, global, or bind-scoped TTL caching."""
    has_guarded_read = getattr(session, "info", {}).get("api_reader_verified") is True
    if has_guarded_read:
        has_entry, cached_columns = reader_metadata_get(session, "pricing_columns", qualified_name)
        if has_entry:
            return set(cached_columns)
    elif enable_global_cache:
        global_entry = global_cache.get(qualified_name)
        if global_entry is not None:
            ttl_limit = global_ttl_seconds if global_entry[1] else min(global_ttl_seconds, negative_ttl)
            if (time.monotonic() - global_entry[0]) <= ttl_limit:
                return set(global_entry[1])
            global_cache.pop(qualified_name, None)
    else:
        has_entry, cached_columns = bind_metadata_get(session, "pricing_columns", qualified_name)
        if has_entry:
            return set(cached_columns)
    query_result = await session.execute(pg_attribute_columns_query(), {"table_ref": qualified_name})
    column_names = frozenset(
        str(column_row[0]).strip() for column_row in query_result.fetchall() if column_row and column_row[0]
    )
    if has_guarded_read:
        ttl_seconds = positive_ttl if column_names else negative_ttl
        reader_metadata_set(session, "pricing_columns", qualified_name, column_names, ttl_seconds=ttl_seconds)
        return set(column_names)
    if enable_global_cache:
        global_cache[qualified_name] = (time.monotonic(), tuple(column_names))
    else:
        bind_metadata_set(
            session,
            "pricing_columns",
            qualified_name,
            column_names,
            positive_ttl=positive_ttl,
            negative_ttl=negative_ttl,
            is_positive=bool(column_names),
        )
    return set(column_names)


@dataclass(frozen=True)
class PeerTargetCacheContext:
    """Lookup configuration for peer-target schema and precomputed-estimate bind caches."""

    schema_name: str
    table_name: str
    check_table_available: Any
    load_table_columns: Any
    global_columns_cache: dict[str, tuple[float, tuple[str, ...]]] | None = None
    positive_ttl: float = 60.0
    negative_ttl: float = 5.0


async def is_peer_target_ready(session: Any, context: PeerTargetCacheContext) -> bool:
    """Return True when peer_target exists and exposes est_rr_point, capping missing-column TTL."""
    if not await context.check_table_available(session, context.table_name):
        return False
    table_columns = await context.load_table_columns(session, context.table_name)
    if "est_rr_point" in table_columns:
        return True
    qualified_table = context.table_name if "." in context.table_name else f"{context.schema_name}.{context.table_name}"
    bind_metadata_cap_expiry(session, "pricing_columns", qualified_table, context.negative_ttl)
    if context.global_columns_cache is not None:
        context.global_columns_cache.pop(qualified_table, None)
    return False


async def has_v3_precomputed_estimates_cached(
    session: Any,
    year: int,
    context: PeerTargetCacheContext,
) -> bool:
    """Check whether peer_target holds populated v3 precomputed quantiles for year with asymmetric bind TTL."""
    qualified_table = context.table_name if "." in context.table_name else f"{context.schema_name}.{context.table_name}"
    cache_key = f"{qualified_table}:{year}"
    has_entry, cached_flag = bind_metadata_get(session, "pricing_v3_estimates", cache_key)
    if has_entry:
        return bool(cached_flag)
    if not await is_peer_target_ready(session, context):
        return bool(
            bind_metadata_set(
                session,
                "pricing_v3_estimates",
                cache_key,
                False,
                positive_ttl=context.positive_ttl,
                negative_ttl=context.negative_ttl,
                is_positive=False,
            )
        )
    exists_result = await session.execute(
        text(
            f"SELECT EXISTS (SELECT 1 FROM {qualified_table} WHERE year = :year AND est_rr_point IS NOT NULL LIMIT 1)"
        ),
        {"year": year},
    )
    has_estimates = bool(exists_result.scalar())
    return bool(
        bind_metadata_set(
            session,
            "pricing_v3_estimates",
            cache_key,
            has_estimates,
            positive_ttl=context.positive_ttl,
            negative_ttl=context.negative_ttl,
            is_positive=has_estimates,
        )
    )
