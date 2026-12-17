# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded logical-row selection from authenticated finalizer map packs."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Sequence

from process.ptg_parts.ptg2_candidate_audit_cache import (
    active_candidate_audit_cache_scope,
    get_cached_validated_pack,
    put_cached_validated_pack,
    resolve_interior_cached_packs,
)
from process.ptg_parts.ptg2_v4_finalizer_maps import (
    _MAP_PACK_PAGE_ROWS,
    FinalizerMapError,
    FinalizerMapReadLimitError,
    _load_map_packs,
    _load_target_metadata,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import V4SnapshotMapCoordinate


def _assert_pack_page_order(
    decoded_packs: Sequence[tuple[Mapping[str, Any], Sequence[V4SnapshotMapCoordinate]]],
    previous_last: tuple[int, int] | None,
) -> None:
    first_coordinate = decoded_packs[0][1][0]
    first = (first_coordinate.block_key, first_coordinate.fragment_no)
    if previous_last is not None and first <= previous_last:
        raise FinalizerMapError("packed finalizer map pack ranges overlap")


def _pack_target_hashes(
    decoded_packs: Iterable[tuple[Mapping[str, Any], Sequence[V4SnapshotMapCoordinate]]],
) -> set[bytes]:
    return {bytes(coordinate.block_hash) for _pack_fields, coordinates in decoded_packs for coordinate in coordinates}


def _last_pack_coordinate(
    decoded_packs: Sequence[tuple[Mapping[str, Any], Sequence[V4SnapshotMapCoordinate]]],
) -> tuple[int, int]:
    last_coordinate = decoded_packs[-1][1][-1]
    return last_coordinate.block_key, last_coordinate.fragment_no


def _selected_mapping_rows(
    decoded_packs: Iterable[tuple[Mapping[str, Any], Sequence[V4SnapshotMapCoordinate]]],
    *,
    metadata_by_hash: Mapping[bytes, tuple[str, int, int]],
    block_keys: frozenset[int],
    fragment_nos: frozenset[int],
    has_fragment_filter: bool,
    row_limit: int,
) -> tuple[dict[str, Any], ...]:
    mapping_rows: list[dict[str, Any]] = []
    for pack_fields, coordinates in decoded_packs:
        logical_byte_count = 0
        for coordinate in coordinates:
            target_kind, target_entry_count, raw_byte_count = metadata_by_hash[bytes(coordinate.block_hash)]
            if target_kind != coordinate.object_kind or target_entry_count != coordinate.entry_count:
                raise FinalizerMapError("packed finalizer map target identity is inconsistent")
            logical_byte_count += raw_byte_count
            if coordinate.block_key not in block_keys or (
                has_fragment_filter and coordinate.fragment_no not in fragment_nos
            ):
                continue
            if len(mapping_rows) >= row_limit:
                raise FinalizerMapReadLimitError("packed finalizer map exceeds its bounded row limit")
            mapping_rows.append(
                {
                    "object_kind": coordinate.object_kind,
                    "block_key": coordinate.block_key,
                    "fragment_no": coordinate.fragment_no,
                    "mapping_entry_count": coordinate.entry_count,
                    "block_hash": coordinate.block_hash,
                }
            )
        if logical_byte_count != int(pack_fields.get("logical_byte_count") or 0):
            raise FinalizerMapError("packed finalizer map logical byte count is inconsistent")
    return tuple(mapping_rows)


def _collect_matching_rows_from_coordinates(
    coordinates: Sequence[V4SnapshotMapCoordinate],
    *,
    block_keys: frozenset[int],
    fragment_nos: frozenset[int],
    has_fragment_filter: bool,
    row_limit: int,
    mapping_rows: list[dict[str, Any]],
) -> None:
    for coordinate in coordinates:
        if coordinate.block_key not in block_keys or (
            has_fragment_filter and coordinate.fragment_no not in fragment_nos
        ):
            continue
        if len(mapping_rows) >= row_limit:
            raise FinalizerMapReadLimitError("packed finalizer map exceeds its bounded row limit")
        mapping_rows.append(
            {
                "object_kind": coordinate.object_kind,
                "block_key": coordinate.block_key,
                "fragment_no": coordinate.fragment_no,
                "mapping_entry_count": coordinate.entry_count,
                "block_hash": coordinate.block_hash,
            }
        )


@dataclass(frozen=True)
class _PackSelectionRequest:
    """Parameters for one bounded packed-finalizer mapping selection."""

    schema: str
    snapshot_key: int
    object_kind: str
    block_keys: tuple[int, ...]
    fragment_nos: tuple[int, ...]
    has_fragment_filter: bool
    row_limit: int


def _partition_cached_pack_page(
    cache_scope: tuple[str, str],
    request: _PackSelectionRequest,
    decoded_packs: Sequence[tuple[dict[str, Any], tuple[V4SnapshotMapCoordinate, ...]]],
    cached_packs_by_no: dict[int, tuple[dict[str, Any], tuple[V4SnapshotMapCoordinate, ...]]],
) -> list[tuple[dict[str, Any], tuple[V4SnapshotMapCoordinate, ...]]]:
    """Store hit packs in cached_packs_by_no and return packs needing CAS verification."""
    uncached_packs: list[tuple[dict[str, Any], tuple[V4SnapshotMapCoordinate, ...]]] = []
    for pack_fields, coordinates in decoded_packs:
        pack_no = int(pack_fields.get("pack_no") or 0)
        cached_entry = get_cached_validated_pack(cache_scope, request.schema, bytes(pack_fields["map_block_hash"]))
        if (
            cached_entry is not None
            and cached_entry[0] == request.object_kind
            and cached_entry[1] == int(pack_fields.get("logical_byte_count") or 0)
        ):
            cached_packs_by_no[pack_no] = (pack_fields, cached_entry[2])
        else:
            uncached_packs.append((pack_fields, coordinates))
    return uncached_packs


async def _verify_and_store_uncached_packs(
    session: Any,
    cache_scope: tuple[str, str],
    request: _PackSelectionRequest,
    uncached_packs: Sequence[tuple[dict[str, Any], tuple[V4SnapshotMapCoordinate, ...]]],
    cached_packs_by_no: dict[int, tuple[dict[str, Any], tuple[V4SnapshotMapCoordinate, ...]]],
) -> None:
    """Validate uncached pack targets against CAS metadata and populate the cache."""
    metadata_by_hash = await _load_target_metadata(
        session,
        schema=request.schema,
        snapshot_key=request.snapshot_key,
        target_hashes=_pack_target_hashes(uncached_packs),
    )
    _selected_mapping_rows(
        uncached_packs,
        metadata_by_hash=metadata_by_hash,
        block_keys=frozenset(),
        fragment_nos=frozenset(),
        has_fragment_filter=False,
        row_limit=1,
    )
    for pack_fields, coordinates in uncached_packs:
        pack_no = int(pack_fields.get("pack_no") or 0)
        cached_packs_by_no[pack_no] = (pack_fields, coordinates)
        put_cached_validated_pack(
            cache_scope,
            request.schema,
            snapshot_key=request.snapshot_key,
            object_kind=request.object_kind,
            pack_fields=pack_fields,
            coordinates=coordinates,
        )


async def _load_and_cache_pack_pages(
    session: Any,
    cache_scope: tuple[str, str],
    request: _PackSelectionRequest,
    query_block_keys: tuple[int, ...],
    cached_packs_by_no: dict[int, tuple[dict[str, Any], tuple[V4SnapshotMapCoordinate, ...]]],
) -> None:
    """Fetch, validate, and cache pack pages covering uncovered block keys."""
    if not query_block_keys:
        return
    previous_last: tuple[int, int] | None = None
    after_pack_no = -1
    while True:
        decoded_packs = await _load_map_packs(
            session,
            schema=request.schema,
            snapshot_key=request.snapshot_key,
            object_kind=request.object_kind,
            block_keys=query_block_keys,
            fragment_nos=request.fragment_nos,
            has_fragment_filter=request.has_fragment_filter,
            after_pack_no=after_pack_no,
        )
        if not decoded_packs:
            break
        _assert_pack_page_order(decoded_packs, previous_last)
        uncached_packs = _partition_cached_pack_page(cache_scope, request, decoded_packs, cached_packs_by_no)
        if uncached_packs:
            await _verify_and_store_uncached_packs(session, cache_scope, request, uncached_packs, cached_packs_by_no)
        after_pack_no = int(decoded_packs[-1][0].get("pack_no") or 0)
        previous_last = _last_pack_coordinate(decoded_packs)
        if len(decoded_packs) < _MAP_PACK_PAGE_ROWS:
            break


async def _load_cached_selected_mapping_rows(
    session: Any,
    cache_scope: tuple[str, str],
    request: _PackSelectionRequest,
) -> tuple[dict[str, Any], ...]:
    """Resolve selected mapping rows using the candidate-audit pack cache."""
    cached_packs_by_no, uncovered_keys = resolve_interior_cached_packs(
        cache_scope,
        request.schema,
        snapshot_key=request.snapshot_key,
        object_kind=request.object_kind,
        block_keys=request.block_keys,
    )
    await _load_and_cache_pack_pages(session, cache_scope, request, uncovered_keys, cached_packs_by_no)
    mapping_rows: list[dict[str, Any]] = []
    block_key_set = frozenset(request.block_keys)
    fragment_no_set = frozenset(request.fragment_nos)
    for pack_no in sorted(cached_packs_by_no):
        _pack_fields, coordinates = cached_packs_by_no[pack_no]
        _collect_matching_rows_from_coordinates(
            coordinates,
            block_keys=block_key_set,
            fragment_nos=fragment_no_set,
            has_fragment_filter=request.has_fragment_filter,
            row_limit=request.row_limit,
            mapping_rows=mapping_rows,
        )
    return tuple(mapping_rows)


async def _load_uncached_selected_mapping_rows(
    session: Any,
    request: _PackSelectionRequest,
) -> tuple[dict[str, Any], ...]:
    """Load selected logical rows directly from PostgreSQL without pack caching."""
    mapping_rows: list[dict[str, Any]] = []
    block_key_set = frozenset(request.block_keys)
    fragment_no_set = frozenset(request.fragment_nos)
    previous_last: tuple[int, int] | None = None
    after_pack_no = -1
    while True:
        decoded_packs = await _load_map_packs(
            session,
            schema=request.schema,
            snapshot_key=request.snapshot_key,
            object_kind=request.object_kind,
            block_keys=request.block_keys,
            fragment_nos=request.fragment_nos,
            has_fragment_filter=request.has_fragment_filter,
            after_pack_no=after_pack_no,
        )
        if not decoded_packs:
            break
        _assert_pack_page_order(decoded_packs, previous_last)
        metadata_by_hash = await _load_target_metadata(
            session,
            schema=request.schema,
            snapshot_key=request.snapshot_key,
            target_hashes=_pack_target_hashes(decoded_packs),
        )
        mapping_rows.extend(
            _selected_mapping_rows(
                decoded_packs,
                metadata_by_hash=metadata_by_hash,
                block_keys=block_key_set,
                fragment_nos=fragment_no_set,
                has_fragment_filter=request.has_fragment_filter,
                row_limit=request.row_limit - len(mapping_rows),
            )
        )
        after_pack_no = int(decoded_packs[-1][0].get("pack_no") or 0)
        previous_last = _last_pack_coordinate(decoded_packs)
        if len(decoded_packs) < _MAP_PACK_PAGE_ROWS:
            break
    return tuple(mapping_rows)


async def load_selected_mapping_rows(
    session: Any,
    *,
    schema: str,
    snapshot_key: int,
    object_kind: str,
    block_keys: Iterable[int],
    fragment_nos: tuple[int, ...],
    has_fragment_filter: bool,
    row_limit: int,
) -> tuple[dict[str, Any], ...]:
    """Load selected logical rows through bounded authenticated pack pages."""

    request = _PackSelectionRequest(
        schema=schema,
        snapshot_key=snapshot_key,
        object_kind=object_kind,
        # The pack query uses a binary search over the requested keys.
        block_keys=tuple(sorted(block_keys)),
        fragment_nos=fragment_nos,
        has_fragment_filter=has_fragment_filter,
        row_limit=row_limit,
    )
    cache_scope = active_candidate_audit_cache_scope()
    if cache_scope is not None:
        return await _load_cached_selected_mapping_rows(session, cache_scope, request)
    return await _load_uncached_selected_mapping_rows(session, request)


__all__ = ("load_selected_mapping_rows",)
