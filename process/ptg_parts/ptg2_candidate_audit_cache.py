# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded request-plan caches for immutable PTG candidate-audit partitions."""

from __future__ import annotations

import logging
from collections import OrderedDict
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any
from uuid import uuid4
from weakref import WeakKeyDictionary

_UNSET = object()
_LOGGER = logging.getLogger(__name__)


class _ByteLRU:
    """Bounded byte-budgeted LRU cache for immutable CAS-verified objects."""

    def __init__(
        self,
        maximum_bytes: int,
        *,
        on_evict: Callable[[Any], None] | None = None,
        on_clear: Callable[[], None] | None = None,
    ) -> None:
        self._maximum_bytes = max(int(maximum_bytes), 1)
        self._retained_bytes = 0
        self._values: OrderedDict[Any, tuple[int, Any]] = OrderedDict()
        self._on_evict = on_evict
        self._on_clear = on_clear

    def get(self, key: Any) -> Any | None:
        """Return a cached item and refresh its recency."""
        item = self._values.get(key)
        if item is None:
            return None
        self._values.move_to_end(key)
        return item[1]

    def has_key(self, key: Any) -> bool:
        """Return whether key is currently retained in the cache."""
        return key in self._values

    def put(self, key: Any, value: Any, retained_bytes: int) -> None:
        """Insert one item and evict oldest entries beyond maximum_bytes."""
        normalized_bytes = max(int(retained_bytes), 1)
        previous = self._values.pop(key, None)
        if previous is not None:
            self._retained_bytes -= previous[0]
        if normalized_bytes > self._maximum_bytes:
            if previous is not None and self._on_evict is not None:
                self._on_evict(key)
            return
        self._values[key] = (normalized_bytes, value)
        self._retained_bytes += normalized_bytes
        while self._retained_bytes > self._maximum_bytes and self._values:
            old_key, (old_bytes, _old_val) = self._values.popitem(last=False)
            self._retained_bytes -= old_bytes
            if self._on_evict is not None:
                self._on_evict(old_key)

    def clear(self) -> None:
        """Reset all cached entries."""
        self._values.clear()
        self._retained_bytes = 0
        if self._on_clear is not None:
            self._on_clear()


_ACTIVE_CACHE_SCOPE: ContextVar[tuple[str, str] | None] = ContextVar(
    "active_ptg2_candidate_audit_cache_scope",
    default=None,
)

_BLOCK_CACHE_MAX_BYTES = 128 * 1024 * 1024
_PACK_CACHE_MAX_BYTES = 64 * 1024 * 1024
_ROOT_CACHE_MAX_ENTRIES = 1024
_NPI_CACHE_MAX_ENTRIES = 65_536

_PackCacheKey = tuple[tuple[str, str], str, bytes]
_InteriorKindKey = tuple[tuple[str, str], str, int, str]

_INTERIOR_KIND_PACKS: OrderedDict[
    _InteriorKindKey,
    dict[int, tuple[dict[str, Any], bytes]],
] = OrderedDict()
_PACK_INDEX_REFS: dict[_PackCacheKey, set[tuple[_InteriorKindKey, int]]] = {}


def _detach_interior_pack_ref(kind_key: _InteriorKindKey, pack_no: int, map_hash: bytes) -> None:
    pack_key: _PackCacheKey = (kind_key[0], kind_key[1], map_hash)
    refs = _PACK_INDEX_REFS.get(pack_key)
    if refs is None:
        return
    refs.discard((kind_key, pack_no))
    if not refs:
        _PACK_INDEX_REFS.pop(pack_key, None)


def _evict_validated_pack_index(pack_key: _PackCacheKey) -> None:
    refs = _PACK_INDEX_REFS.pop(pack_key, None)
    if not refs:
        return
    for kind_key, pack_no in refs:
        entry_by_pack_no = _INTERIOR_KIND_PACKS.get(kind_key)
        if entry_by_pack_no is None:
            continue
        existing = entry_by_pack_no.get(pack_no)
        if existing is not None and existing[1] == pack_key[2]:
            entry_by_pack_no.pop(pack_no, None)
            if not entry_by_pack_no:
                _INTERIOR_KIND_PACKS.pop(kind_key, None)


def _clear_validated_pack_index() -> None:
    _INTERIOR_KIND_PACKS.clear()
    _PACK_INDEX_REFS.clear()


_PHYSICAL_BLOCK_CACHE = _ByteLRU(_BLOCK_CACHE_MAX_BYTES)
_VALIDATED_PACK_CACHE = _ByteLRU(
    _PACK_CACHE_MAX_BYTES,
    on_evict=_evict_validated_pack_index,
    on_clear=_clear_validated_pack_index,
)
_FINALIZER_ROOT_CACHE: OrderedDict[tuple[tuple[str, str], str, int], bool] = OrderedDict()
_NPI_DICT_CACHE: OrderedDict[tuple[tuple[str, str], str, int, int], int | None] = OrderedDict()


_ENGINE_BIND_TOKENS: WeakKeyDictionary[Any, str] = WeakKeyDictionary()


def _session_bind_identity(session: Any) -> str | None:
    """Return a GC-safe monotonic in-process token for a real SQLAlchemy engine bind."""
    get_bind = getattr(session, "get_bind", None)
    if not callable(get_bind):
        return None
    try:
        bind = get_bind()
    except Exception:
        _LOGGER.debug("Skipping published snapshot cache scope because session bind lookup failed", exc_info=True)
        return None
    if bind is None:
        return None
    engine = getattr(bind, "sync_engine", None) or getattr(bind, "engine", None) or bind
    resolved = getattr(engine, "sync_engine", None) or engine
    try:
        token = _ENGINE_BIND_TOKENS.get(resolved)
        if token is None:
            token = uuid4().hex
            _ENGINE_BIND_TOKENS[resolved] = token
        return token
    except TypeError:
        info = getattr(resolved, "info", None)
        if isinstance(info, dict):
            return str(info.setdefault("_ptg_cache_bind_token", uuid4().hex))
        return None


@contextmanager
def candidate_audit_cache_scope(
    *,
    snapshot_id: str,
    plan_digest: str,
) -> Generator[tuple[str, str]]:
    """Activate immutable block/pack/dictionary caching for one audit partition."""
    scope = (str(snapshot_id), str(plan_digest))
    token = _ACTIVE_CACHE_SCOPE.set(scope)
    try:
        yield scope
    finally:
        _ACTIVE_CACHE_SCOPE.reset(token)


@contextmanager
def published_snapshot_cache_scope(
    session: Any,
    *,
    snapshot_id: str,
    shared_snapshot_key: int,
) -> Generator[tuple[str, str] | None]:
    """Activate bounded immutable caching for a live published sealed snapshot."""
    existing = _ACTIVE_CACHE_SCOPE.get()
    if existing is not None:
        yield existing
        return
    session_info = getattr(session, "info", None)
    if isinstance(session_info, dict) and (
        session_info.get("ptg_snapshot_candidate_reads") or session_info.get("ptg2_local_read_bindings")
    ):
        yield None
        return
    bind_token = _session_bind_identity(session)
    if bind_token is None:
        yield None
        return
    scope = (f"published:{bind_token}:{snapshot_id}", f"skey:{int(shared_snapshot_key)}")
    token = _ACTIVE_CACHE_SCOPE.set(scope)
    try:
        yield scope
    finally:
        _ACTIVE_CACHE_SCOPE.reset(token)


def active_candidate_audit_cache_scope() -> tuple[str, str] | None:
    """Return the active candidate-audit or published-snapshot cache scope."""
    return _ACTIVE_CACHE_SCOPE.get()


def get_cached_finalizer_root(
    scope: tuple[str, str],
    schema_name: str,
    snapshot_key: int,
) -> bool | None:
    """Return cached finalizer-map readiness for one immutable snapshot."""
    key = (scope, str(schema_name), int(snapshot_key))
    value = _FINALIZER_ROOT_CACHE.get(key)
    if value is not None:
        _FINALIZER_ROOT_CACHE.move_to_end(key)
    return value


def put_cached_finalizer_root(
    scope: tuple[str, str],
    schema_name: str,
    snapshot_key: int,
    is_ready: bool,
) -> None:
    """Record finalizer-map readiness for one immutable snapshot."""
    key = (scope, str(schema_name), int(snapshot_key))
    _FINALIZER_ROOT_CACHE[key] = bool(is_ready)
    _FINALIZER_ROOT_CACHE.move_to_end(key)
    while len(_FINALIZER_ROOT_CACHE) > _ROOT_CACHE_MAX_ENTRIES:
        _FINALIZER_ROOT_CACHE.popitem(last=False)


def get_cached_physical_block(
    scope: tuple[str, str],
    schema_name: str,
    block_hash: bytes,
) -> Any | None:
    """Return a previously decompressed and SHA-256-verified physical block."""
    return _PHYSICAL_BLOCK_CACHE.get((scope, str(schema_name), bytes(block_hash)))


def put_cached_physical_block(
    scope: tuple[str, str],
    schema_name: str,
    physical_block: Any,
) -> None:
    """Cache one decompressed and SHA-256-verified physical block."""
    retained = len(physical_block.payload) + 160
    _PHYSICAL_BLOCK_CACHE.put(
        (scope, str(schema_name), bytes(physical_block.block_hash)),
        physical_block,
        retained,
    )


def get_cached_validated_pack(
    scope: tuple[str, str],
    schema: str,
    map_block_hash: bytes,
) -> tuple[str, int, tuple[Any, ...]] | None:
    """Return validated (object_kind, logical_byte_count, coordinates) for a pack."""
    return _VALIDATED_PACK_CACHE.get((scope, str(schema), bytes(map_block_hash)))


def put_cached_validated_pack(
    scope: tuple[str, str],
    schema: str,
    *,
    snapshot_key: int,
    object_kind: str,
    pack_fields: dict[str, Any],
    coordinates: tuple[Any, ...],
) -> None:
    """Cache one CAS-verified PTG4MAP1 pack and index its interior key span."""
    normalized_schema = str(schema)
    map_hash = bytes(pack_fields["map_block_hash"])
    pack_key: _PackCacheKey = (scope, normalized_schema, map_hash)
    logical_bytes = int(pack_fields.get("logical_byte_count") or 0)
    retained = len(coordinates) * 128 + 256
    _VALIDATED_PACK_CACHE.put(
        pack_key,
        (str(object_kind), logical_bytes, coordinates),
        retained,
    )
    if not _VALIDATED_PACK_CACHE.has_key(pack_key):
        return
    kind_key: _InteriorKindKey = (scope, normalized_schema, int(snapshot_key), str(object_kind))
    entry_by_pack_no = _INTERIOR_KIND_PACKS.get(kind_key)
    if entry_by_pack_no is None:
        entry_by_pack_no = {}
        _INTERIOR_KIND_PACKS[kind_key] = entry_by_pack_no
    else:
        _INTERIOR_KIND_PACKS.move_to_end(kind_key)
    pack_no = int(pack_fields.get("pack_no") or 0)
    light_fields_by_name = {
        field_name: field_value for field_name, field_value in pack_fields.items() if field_name != "map_payload"
    }
    previous_entry = entry_by_pack_no.get(pack_no)
    if previous_entry is not None or len(entry_by_pack_no) < 2048:
        if previous_entry is not None and previous_entry[1] != map_hash:
            _detach_interior_pack_ref(kind_key, pack_no, previous_entry[1])
        entry_by_pack_no[pack_no] = (light_fields_by_name, map_hash)
        _PACK_INDEX_REFS.setdefault(pack_key, set()).add((kind_key, pack_no))
    while len(_INTERIOR_KIND_PACKS) > 256:
        evicted_kind_key, evicted_entries = _INTERIOR_KIND_PACKS.popitem(last=False)
        for evicted_pack_no, (_fields, evicted_hash) in evicted_entries.items():
            _detach_interior_pack_ref(evicted_kind_key, evicted_pack_no, evicted_hash)


def _is_pack_boundary_covered(
    entry_by_pack_no: Mapping[int, tuple[dict[str, Any], bytes]],
    pack_no: int,
    pack_fields: Mapping[str, Any],
    block_key: int,
) -> bool:
    """Return whether cached pack bounds and neighbors prove pack_no owns block_key."""
    first_key = int(pack_fields.get("first_block_key") or 0)
    last_key = int(pack_fields.get("last_block_key") or 0)
    if block_key < first_key or block_key > last_key:
        return False
    if first_key < block_key < last_key:
        return True
    is_left_closed = pack_no == 0 or (
        (pack_no - 1) in entry_by_pack_no
        and int(entry_by_pack_no[pack_no - 1][0].get("last_block_key") or 0) < first_key
    )
    is_right_closed = (pack_no + 1) in entry_by_pack_no and (
        int(entry_by_pack_no[pack_no + 1][0].get("first_block_key") or 0) > last_key
    )
    if first_key == last_key:
        return is_left_closed and is_right_closed
    if block_key == first_key:
        return is_left_closed
    return is_right_closed


def resolve_interior_cached_packs(
    scope: tuple[str, str],
    schema: str,
    *,
    snapshot_key: int,
    object_kind: str,
    block_keys: tuple[int, ...],
) -> tuple[dict[int, tuple[dict[str, Any], tuple[Any, ...]]], tuple[int, ...]]:
    """Partition block_keys into packs proven to own them vs keys needing SQL."""
    normalized_schema = str(schema)
    kind_key: _InteriorKindKey = (scope, normalized_schema, int(snapshot_key), str(object_kind))
    entry_by_pack_no = _INTERIOR_KIND_PACKS.get(kind_key)
    if not entry_by_pack_no:
        return {}, block_keys
    _INTERIOR_KIND_PACKS.move_to_end(kind_key)
    matched_entry_by_pack_no: dict[int, tuple[dict[str, Any], tuple[Any, ...]]] = {}
    stale_entries: list[tuple[int, bytes]] = []
    uncovered_keys: list[int] = []
    for block_key in block_keys:
        is_covered = False
        for pack_no, (pack_fields, map_hash) in entry_by_pack_no.items():
            if _is_pack_boundary_covered(entry_by_pack_no, pack_no, pack_fields, block_key):
                cached_pack = _VALIDATED_PACK_CACHE.get((scope, normalized_schema, map_hash))
                if cached_pack is None:
                    stale_entries.append((pack_no, map_hash))
                    break
                matched_entry_by_pack_no[pack_no] = (pack_fields, cached_pack[2])
                is_covered = True
                break
        if not is_covered:
            uncovered_keys.append(block_key)
    for stale_pack_no, stale_hash in stale_entries:
        entry_by_pack_no.pop(stale_pack_no, None)
        _detach_interior_pack_ref(kind_key, stale_pack_no, stale_hash)
    if stale_entries and not entry_by_pack_no:
        _INTERIOR_KIND_PACKS.pop(kind_key, None)
    return matched_entry_by_pack_no, tuple(uncovered_keys)


def get_cached_npi_keys(
    scope: tuple[str, str],
    schema_name: str,
    snapshot_key: int,
    npis: tuple[int, ...],
) -> tuple[dict[int, int], tuple[int, ...]]:
    """Split requested NPIs into cached npi_key hits (or known misses) and uncached NPIs."""
    npi_key_by_npi: dict[int, int] = {}
    missing_npis: list[int] = []
    normalized_schema = str(schema_name)
    normalized_snapshot = int(snapshot_key)
    for npi in npis:
        cache_key = (scope, normalized_schema, normalized_snapshot, int(npi))
        cached = _NPI_DICT_CACHE.get(cache_key, _UNSET)
        if cached is _UNSET:
            missing_npis.append(int(npi))
            continue
        _NPI_DICT_CACHE.move_to_end(cache_key)
        if cached is not None:
            npi_key_by_npi[int(npi)] = int(cached)
    return npi_key_by_npi, tuple(missing_npis)


def put_cached_npi_keys(
    scope: tuple[str, str],
    schema_name: str,
    snapshot_key: int,
    *,
    requested_npis: tuple[int, ...],
    resolved_by_npi: dict[int, int],
) -> None:
    """Record both positive and negative V4 NPI dictionary lookups."""
    normalized_schema = str(schema_name)
    normalized_snapshot = int(snapshot_key)
    for npi in requested_npis:
        cache_key = (scope, normalized_schema, normalized_snapshot, int(npi))
        _NPI_DICT_CACHE[cache_key] = resolved_by_npi.get(int(npi))
        _NPI_DICT_CACHE.move_to_end(cache_key)
    while len(_NPI_DICT_CACHE) > _NPI_CACHE_MAX_ENTRIES:
        _NPI_DICT_CACHE.popitem(last=False)


def clear_candidate_audit_caches() -> None:
    """Clear all process-local candidate-audit caches (for deterministic tests)."""
    _PHYSICAL_BLOCK_CACHE.clear()
    _VALIDATED_PACK_CACHE.clear()
    _clear_validated_pack_index()
    _FINALIZER_ROOT_CACHE.clear()
    _NPI_DICT_CACHE.clear()
