# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 direct-key forward, block-ordered price, and group-factored provider reader."""

from __future__ import annotations

import asyncio
from array import array
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Any

from sqlalchemy import text

from api import ptg2_serving as serving
from api.ptg2_db_sidecars import (
    lookup_code_prefix_occurrences_from_db,
    lookup_price_atom_memberships_from_db,
    lookup_shared_price_atoms_from_db,
)
from api.ptg2_v4_graph import (
    PTG2_V4_NPI_TABLE,
    lookup_v4_relation_members,
    snapshot_candidate_relation,
    v4_graph_request_scope,
)
from process.provider_quality_parts.commercial_cost_scoring import (
    parse_comparable_commercial_atom,
)
from process.provider_quality_parts.commercial_cost_streaming import (
    MAX_CACHED_GROUP_NPI_KEYS,
    MAX_CACHED_PSET_GROUP_REFS,
    CompactNpiRateCollector,
    GroupNpiCache,
    PsetGroupCache,
    pack_comparable_atom,
    packed_atom_dedupe_key,
    packed_atom_expiry_ordinal,
    unpack_comparable_atom,
)
from process.ptg_parts.ptg2_manifest_artifacts import PTG2ManifestArtifactError

_NPI_SCOPE_CHUNK_SIZE = 250_000
_MAX_DENSE_NPI_KEY = 20_000_000
_OCCURRENCE_CONCURRENCY = 6
_PRICE_BLOCK_CONCURRENCY = 4
_MAX_DISJOINT_PRICE_BLOCKS = 512
_PSET_WAVE_SIZE = 4_000
_MAX_GROUP_ATOM_PAIRS_PER_FLUSH = 200_000
_PSET_GROUP_BATCH_SIZE = 1_000
_GROUP_NPI_BATCH_SIZE = 512
_SENTINEL_EXPIRY = date(9999, 12, 31)


def _quote_schema(schema_name: str) -> str:
    escaped = str(schema_name).replace('"', '""')
    return f'"{escaped}"'


def is_v4_fast_path_eligible(serving_tables: Any) -> bool:
    """Return True when serving_tables supports direct V4 dense-key and block-ordered reads."""
    if not bool(getattr(serving_tables, "uses_v4_graph", False)):
        return False
    required_attrs = (
        "shared_snapshot_key",
        "source_count",
        "price_dictionary_item_count",
        "price_dictionary_block_bytes",
    )
    if any(getattr(serving_tables, attr_name, None) is None for attr_name in required_attrs):
        return False
    price_span = getattr(serving_tables, "price_key_block_span", None)
    atom_span = getattr(serving_tables, "atom_key_block_span", None)
    return isinstance(price_span, int) and price_span > 0 and isinstance(atom_span, int) and atom_span > 0


@dataclass(frozen=True)
class V4BuildLimits:
    """Hard occurrence, provider-set cardinality, and per-code expansion limits."""

    max_occurrences: int
    max_provider_set_npis: int
    max_code_rate_expansions: int


@dataclass(frozen=True)
class NpiScopeLookup:
    """Compact snapshot-scoped mapping from dense V4 npi_key to positive integer NPI."""

    dense_npis: array | None
    sparse_by_key: dict[int, int] | None

    def npi_for_key(self, npi_key: int) -> int:
        """Resolve one dense V4 npi_key or fail closed on missing/negative dictionary keys."""
        if npi_key < 0:
            raise RuntimeError(f"Negative V4 npi_key encountered: {npi_key}")
        if self.dense_npis is not None:
            if npi_key >= len(self.dense_npis):
                raise RuntimeError(f"V4 npi_key out of dense dictionary range: {npi_key}")
            return int(self.dense_npis[npi_key])
        assert self.sparse_by_key is not None
        resolved = self.sparse_by_key.get(npi_key)
        if resolved is None:
            raise RuntimeError(f"V4 npi_key missing from sparse dictionary: {npi_key}")
        return resolved


async def load_npi_scope_lookup(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
) -> NpiScopeLookup:
    """Stream ptg2_v4_npi_scope in bounded key ranges directly into a dense array or sparse dict."""
    relation = snapshot_candidate_relation(session, _quote_schema(schema_name), PTG2_V4_NPI_TABLE)
    bounds_result = await session.execute(
        text(
            f"""
            SELECT COUNT(*) AS row_count, MIN(npi_key) AS min_key, MAX(npi_key) AS max_key
            FROM {relation}
            WHERE snapshot_key = :snapshot_key
            """
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    bounds = bounds_result.mappings().first()
    row_count = int(bounds["row_count"] or 0) if bounds is not None else 0
    if row_count == 0:
        return NpiScopeLookup(dense_npis=array("q"), sparse_by_key=None)
    assert bounds is not None
    min_key = int(bounds["min_key"])
    max_key = int(bounds["max_key"])
    is_dense = min_key == 0 and row_count == max_key + 1 and max_key <= _MAX_DENSE_NPI_KEY
    dense_npis = array("q", [0]) * row_count if is_dense else None
    sparse_by_key: dict[int, int] | None = None if is_dense else {}

    loaded_rows = 0
    for lower_key in range(min_key, max_key + 1, _NPI_SCOPE_CHUNK_SIZE):
        upper_key = lower_key + _NPI_SCOPE_CHUNK_SIZE
        chunk_result = await session.execute(
            text(
                f"""
                SELECT npi_key, npi
                FROM {relation}
                WHERE snapshot_key = :snapshot_key
                  AND npi_key >= :lower_key
                  AND npi_key < :upper_key
                """
            ),
            {"snapshot_key": int(snapshot_key), "lower_key": lower_key, "upper_key": upper_key},
        )
        for raw_row in chunk_result:
            npi_key = int(raw_row[0])
            npi_value = int(raw_row[1])
            loaded_rows += 1
            if dense_npis is not None:
                dense_npis[npi_key] = npi_value
            else:
                assert sparse_by_key is not None
                sparse_by_key[npi_key] = npi_value
    if loaded_rows != row_count:
        raise RuntimeError(f"V4 npi_scope row count mismatch for snapshot {snapshot_key}: {loaded_rows} != {row_count}")
    return NpiScopeLookup(dense_npis=dense_npis, sparse_by_key=sparse_by_key)


@dataclass
class V4SharedCaches:
    """Snapshot-keyed bounded caches and limits shared across all bindings of one build."""

    limits: V4BuildLimits
    npi_scope_by_snapshot: dict[tuple[str, int], NpiScopeLookup] = field(default_factory=dict)
    provider_count_by_snapshot: dict[tuple[str, int], dict[int, int]] = field(default_factory=dict)
    pset_group_cache: PsetGroupCache = field(
        default_factory=lambda: PsetGroupCache(max_total_refs=MAX_CACHED_PSET_GROUP_REFS)
    )
    group_npi_cache: GroupNpiCache = field(
        default_factory=lambda: GroupNpiCache(max_total_keys=MAX_CACHED_GROUP_NPI_KEYS)
    )


@dataclass
class V4BindingPayload:
    """Compact deduplicated comparable occurrences for one V4 binding ready for per-code expansion."""

    binding_ordinal: int
    serving_tables: Any
    schema_name: str
    snapshot_key: int
    occurrences_by_canonical: dict[tuple[str, str], tuple[array, array]]
    truncated_canonical_codes: set[tuple[str, str]]


def _chunk_keys_by_block_span(
    sorted_keys: Sequence[int],
    block_span: int,
    *,
    max_blocks: int = _MAX_DISJOINT_PRICE_BLOCKS,
) -> list[list[int]]:
    key_chunks: list[list[int]] = []
    chunk_keys: list[int] = []
    block_count = 0
    last_block_key = -1
    for key_value in sorted_keys:
        block_key = key_value // block_span
        if block_key != last_block_key:
            if chunk_keys and block_count >= max_blocks:
                key_chunks.append(chunk_keys)
                chunk_keys = []
                block_count = 0
            block_count += 1
            last_block_key = block_key
        chunk_keys.append(key_value)
    if chunk_keys:
        key_chunks.append(chunk_keys)
    return key_chunks


async def _run_bounded_tasks(
    items: Sequence[Any],
    worker: Callable[[Any, Any], Any],
    *,
    session: Any,
    session_factory: Callable[[], Any] | None,
    concurrency: int,
) -> list[Any]:
    if session_factory is None:
        return [await worker(session, work_item) for work_item in items]
    semaphore = asyncio.Semaphore(concurrency)

    async def _guarded(work_item: Any) -> Any:
        async with semaphore:
            async with session_factory() as worker_session:
                return await worker(worker_session, work_item)

    return list(await asyncio.gather(*(_guarded(work_item) for work_item in items)))


def _merge_variant_occurrence_results(
    fetched_list: Sequence[tuple[tuple[str, str], array | None, array | None, bool]],
) -> tuple[dict[tuple[str, str], tuple[array, array]], set[tuple[str, str]]]:
    raw_by_canonical: dict[tuple[str, str], tuple[array, array]] = {}
    truncated_codes: set[tuple[str, str]] = set()
    for canon_key, pset_keys_arr, price_keys_arr, is_truncated in fetched_list:
        if is_truncated:
            truncated_codes.add(canon_key)
        elif pset_keys_arr is not None and price_keys_arr is not None and len(pset_keys_arr) > 0:
            existing_pair = raw_by_canonical.get(canon_key)
            if existing_pair is None:
                raw_by_canonical[canon_key] = (pset_keys_arr, price_keys_arr)
            else:
                existing_pair[0].extend(pset_keys_arr)
                existing_pair[1].extend(price_keys_arr)
    for truncated_canon in truncated_codes:
        raw_by_canonical.pop(truncated_canon, None)
    return raw_by_canonical, truncated_codes


async def _read_binding_code_occurrences(
    session: Any,
    *,
    serving_tables: Any,
    code_keys_by_variant: Mapping[tuple[tuple[str, str], tuple[str, str]], tuple[int, ...]],
    max_occurrences: int,
    session_factory: Callable[[], Any] | None,
) -> tuple[dict[tuple[str, str], tuple[array, array]], set[tuple[str, str]]]:
    """Read forward (pset_key, price_key) pairs enforcing max_occurrences per raw code variant."""
    snapshot_key = serving._required_shared_snapshot_key(serving_tables)
    source_count = serving._required_source_count(serving_tables)
    lookup_hints = serving._version_three_forward_lookup_hints(serving_tables)
    schema_name = serving._payload_schema(serving_tables)

    async def _fetch_variant(
        work_session: Any,
        work_entry: tuple[tuple[tuple[str, str], tuple[str, str]], tuple[int, ...]],
    ) -> tuple[tuple[str, str], array | None, array | None, bool]:
        (canon_key, _raw_identity), code_keys = work_entry
        pset_keys_arr = array("I")
        price_keys_arr = array("I")
        for code_key in code_keys:
            occurrences = await lookup_code_prefix_occurrences_from_db(
                work_session,
                int(code_key),
                limit=max_occurrences + 1,
                descending=False,
                shared_snapshot_key=snapshot_key,
                source_count=source_count,
                **lookup_hints,
                schema_name=schema_name,
            )
            if len(pset_keys_arr) + len(occurrences) > max_occurrences:
                return canon_key, None, None, True
            for pset_key, price_key, _source_key in occurrences:
                pset_keys_arr.append(int(pset_key))
                price_keys_arr.append(int(price_key))
        return canon_key, pset_keys_arr, price_keys_arr, False

    fetched_list = await _run_bounded_tasks(
        sorted(code_keys_by_variant.items()),
        _fetch_variant,
        session=session,
        session_factory=session_factory,
        concurrency=_OCCURRENCE_CONCURRENCY,
    )
    return _merge_variant_occurrence_results(fetched_list)


async def _hydrate_price_memberships_disjoint(
    session: Any,
    *,
    serving_tables: Any,
    sorted_price_keys: Sequence[int],
    session_factory: Callable[[], Any] | None,
) -> dict[int, tuple[int, ...]]:
    """Read price_set_atom_memberships_v3 in disjoint block chunks so each block is read once."""
    if not sorted_price_keys:
        return {}
    snapshot_key = serving._required_shared_snapshot_key(serving_tables)
    schema_name = serving._payload_schema(serving_tables)
    atom_key_bits = serving._version_three_atom_key_bits(serving_tables)
    price_block_span = int(serving_tables.price_key_block_span)
    chunks = _chunk_keys_by_block_span(sorted_price_keys, price_block_span)

    async def _read_chunk(work_session: Any, chunk_keys: Sequence[int]) -> dict[int, tuple[int, ...]]:
        memberships = await lookup_price_atom_memberships_from_db(
            work_session,
            snapshot_key,
            chunk_keys,
            atom_key_bits=atom_key_bits,
            block_span=price_block_span,
            schema_name=schema_name,
        )
        serving._validate_version_three_price_memberships(tuple(int(key) for key in chunk_keys), memberships)
        return memberships

    chunk_maps = await _run_bounded_tasks(
        chunks,
        _read_chunk,
        session=session,
        session_factory=session_factory,
        concurrency=_PRICE_BLOCK_CONCURRENCY,
    )
    memberships_by_price_key: dict[int, tuple[int, ...]] = {}
    for chunk_map in chunk_maps:
        memberships_by_price_key.update(chunk_map)
    return memberships_by_price_key


async def _hydrate_packed_atoms_disjoint(
    session: Any,
    *,
    serving_tables: Any,
    sorted_atom_keys: Sequence[int],
    rates_as_of: date,
    session_factory: Callable[[], Any] | None,
) -> dict[int, int]:
    """Read price_atoms_v3 in disjoint block chunks, parsing and packing comparable atoms immediately."""
    if not sorted_atom_keys:
        return {}
    snapshot_key = serving._required_shared_snapshot_key(serving_tables)
    schema_name = serving._payload_schema(serving_tables)
    atom_key_bits = serving._version_three_atom_key_bits(serving_tables)
    atom_block_span = int(serving_tables.atom_key_block_span)
    constant_values = serving._version_three_price_atom_constants(serving_tables)
    chunks = _chunk_keys_by_block_span(sorted_atom_keys, atom_block_span)

    async def _read_and_pack_chunk(work_session: Any, chunk_keys: Sequence[int]) -> dict[int, int]:
        atoms_by_key = await lookup_shared_price_atoms_from_db(
            work_session,
            snapshot_key,
            chunk_keys,
            atom_key_bits=atom_key_bits,
            block_span=atom_block_span,
            schema_name=schema_name,
        )
        if any(int(atom_key) not in atoms_by_key for atom_key in chunk_keys):
            raise PTG2ManifestArtifactError("PTG2 v3 price-atom artifact is missing a referenced atom key")
        dictionary_values = await serving._version_three_dictionary_values(work_session, serving_tables, atoms_by_key)
        packed_by_atom: dict[int, int] = {}
        for atom_key, raw_atom in atoms_by_key.items():
            payload = serving._version_three_price_payload(raw_atom, dictionary_values, constant_values)
            parsed = parse_comparable_commercial_atom(payload, arrangement="ffs", rates_as_of=rates_as_of)
            if parsed is not None:
                packed_by_atom[int(atom_key)] = pack_comparable_atom(parsed)
        return packed_by_atom

    chunk_maps = await _run_bounded_tasks(
        chunks,
        _read_and_pack_chunk,
        session=session,
        session_factory=session_factory,
        concurrency=_PRICE_BLOCK_CONCURRENCY,
    )
    packed_by_atom_key: dict[int, int] = {}
    for chunk_map in chunk_maps:
        packed_by_atom_key.update(chunk_map)
    return packed_by_atom_key


def _compact_code_occurrences(
    raw_by_canonical: Mapping[tuple[str, str], tuple[array, array]],
    memberships_by_price_key: Mapping[int, tuple[int, ...]],
    packed_by_atom_key: Mapping[int, int],
) -> dict[tuple[str, str], tuple[array, array]]:
    """Resolve raw (pset_key, price_key) pairs to deduplicated (pset_key, packed_atom) arrays."""
    packed_by_price_key: dict[int, tuple[int, ...]] = {}
    for price_key, atom_keys in memberships_by_price_key.items():
        comparable_atoms = tuple(
            packed_by_atom_key[int(atom_key)] for atom_key in atom_keys if int(atom_key) in packed_by_atom_key
        )
        if comparable_atoms:
            packed_by_price_key[int(price_key)] = comparable_atoms

    compact_by_canonical: dict[tuple[str, str], tuple[array, array]] = {}
    for canon_key, (pset_keys_arr, price_keys_arr) in raw_by_canonical.items():
        deduped_by_pset_atom: dict[tuple[int, int], int] = {}
        for pset_key, price_key in zip(pset_keys_arr, price_keys_arr, strict=True):
            for packed_atom in packed_by_price_key.get(int(price_key), ()):
                pair_key = (int(pset_key), packed_atom_dedupe_key(packed_atom))
                prev_packed = deduped_by_pset_atom.get(pair_key)
                if prev_packed is None or packed_atom_expiry_ordinal(packed_atom) < packed_atom_expiry_ordinal(
                    prev_packed
                ):
                    deduped_by_pset_atom[pair_key] = packed_atom
        if deduped_by_pset_atom:
            out_psets = array("I")
            out_atoms = array("q")
            for (pset_key, _dedupe_atom), packed_atom in sorted(deduped_by_pset_atom.items()):
                out_psets.append(pset_key)
                out_atoms.append(packed_atom)
            compact_by_canonical[canon_key] = (out_psets, out_atoms)
    return compact_by_canonical


def _collect_binding_code_keys(
    prepared_binding: Any,
    max_occurrences: int,
) -> tuple[dict[tuple[tuple[str, str], tuple[str, str]], tuple[int, ...]], set[tuple[str, str]]]:
    code_keys_by_variant: dict[tuple[tuple[str, str], tuple[str, str]], tuple[int, ...]] = {}
    truncated_codes: set[tuple[str, str]] = set()
    for canon_key, variant_entries in prepared_binding.ffs_rows_by_canonical.items():
        for raw_sys, raw_code, variant_rows in variant_entries:
            declared = serving._declared_geo_rate_count(variant_rows) if variant_rows else 0
            if declared <= 0:
                continue
            if declared > max_occurrences:
                truncated_codes.add(canon_key)
                continue
            unique_code_keys = tuple(
                sorted({int(code_row["code_key"]) for code_row in variant_rows if code_row.get("code_key") is not None})
            )
            if unique_code_keys:
                code_keys_by_variant[(canon_key, (raw_sys, raw_code))] = unique_code_keys
    admitted_by_variant = {
        variant_key: code_keys
        for variant_key, code_keys in code_keys_by_variant.items()
        if variant_key[0] not in truncated_codes
    }
    return admitted_by_variant, truncated_codes


async def prepare_v4_binding_payload(
    session: Any,
    *,
    prepared_binding: Any,
    rates_as_of: date,
    max_occurrences: int,
    session_factory: Callable[[], Any] | None = None,
) -> V4BindingPayload:
    """Pre-read all anchor code occurrences and comparable price atoms for one V4 binding in one pass."""
    serving_tables = prepared_binding.serving_tables
    code_keys_by_variant, truncated_codes = _collect_binding_code_keys(prepared_binding, max_occurrences)
    raw_by_canonical, occ_truncated = await _read_binding_code_occurrences(
        session,
        serving_tables=serving_tables,
        code_keys_by_variant=code_keys_by_variant,
        max_occurrences=max_occurrences,
        session_factory=session_factory,
    )
    truncated_codes.update(occ_truncated)
    sorted_price_keys = sorted(
        {int(price_key) for _psets, price_keys in raw_by_canonical.values() for price_key in price_keys}
    )
    memberships_by_price_key = await _hydrate_price_memberships_disjoint(
        session,
        serving_tables=serving_tables,
        sorted_price_keys=sorted_price_keys,
        session_factory=session_factory,
    )
    sorted_atom_keys = sorted(
        {int(atom_key) for atom_keys in memberships_by_price_key.values() for atom_key in atom_keys}
    )
    packed_by_atom_key = await _hydrate_packed_atoms_disjoint(
        session,
        serving_tables=serving_tables,
        sorted_atom_keys=sorted_atom_keys,
        rates_as_of=rates_as_of,
        session_factory=session_factory,
    )
    return V4BindingPayload(
        binding_ordinal=prepared_binding.binding_ordinal,
        serving_tables=serving_tables,
        schema_name=serving._payload_schema(serving_tables),
        snapshot_key=serving._required_shared_snapshot_key(serving_tables),
        occurrences_by_canonical=_compact_code_occurrences(
            raw_by_canonical, memberships_by_price_key, packed_by_atom_key
        ),
        truncated_canonical_codes=truncated_codes,
    )


async def _ensure_provider_counts(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    requested_pset_keys: Sequence[int],
    caches: V4SharedCaches,
) -> dict[int, int]:
    snap_identity = (v4_binding.schema_name, v4_binding.snapshot_key)
    count_by_pset = caches.provider_count_by_snapshot.setdefault(snap_identity, {})
    missing_keys = sorted({int(pset_key) for pset_key in requested_pset_keys if int(pset_key) not in count_by_pset})
    if not missing_keys:
        return count_by_pset
    pset_table = serving._shared_v3_provider_set_table(v4_binding.serving_tables)
    query_result = await session.execute(
        text(
            f"""
            SELECT provider_set_key, provider_count
            FROM {pset_table}
            WHERE snapshot_key = :snapshot_key
              AND provider_set_key = ANY(CAST(:pset_keys AS integer[]))
            """
        ),
        {"snapshot_key": v4_binding.snapshot_key, "pset_keys": missing_keys},
    )
    found_keys: set[int] = set()
    for raw_row in query_result:
        pset_key = int(raw_row[0])
        count_by_pset[pset_key] = int(raw_row[1] or 0)
        found_keys.add(pset_key)
    absent_keys = set(missing_keys) - found_keys
    if absent_keys:
        raise RuntimeError(
            f"Missing PTG2 provider-set metadata for {len(absent_keys)} keys in binding {v4_binding.binding_ordinal}"
        )
    return count_by_pset


async def _resolve_pset_groups_cached(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    eligible_pset_keys: Sequence[int],
    caches: V4SharedCaches,
) -> dict[int, tuple[int, ...]]:
    resolved_by_pset: dict[int, tuple[int, ...]] = {}
    missing_psets: list[int] = []
    for pset_key in eligible_pset_keys:
        cached_groups = caches.pset_group_cache.get(v4_binding.schema_name, v4_binding.snapshot_key, pset_key)
        if cached_groups is not None:
            resolved_by_pset[pset_key] = cached_groups
        else:
            missing_psets.append(pset_key)
    for offset in range(0, len(missing_psets), _PSET_GROUP_BATCH_SIZE):
        batch_psets = missing_psets[offset : offset + _PSET_GROUP_BATCH_SIZE]
        fetched_by_pset = await serving._v4_members_through_projection(
            session,
            v4_binding.serving_tables,
            owner_keys=batch_psets,
            direct_relation="set_groups_direct",
            projection_relation="set_patterns",
            projected_member_relation="pattern_groups",
        )
        for pset_key in batch_psets:
            group_keys = tuple(int(group_key) for group_key in fetched_by_pset.get(pset_key, ()))
            resolved_by_pset[pset_key] = group_keys
            caches.pset_group_cache.put(v4_binding.schema_name, v4_binding.snapshot_key, pset_key, group_keys)
    return resolved_by_pset


async def _load_group_npi_batch(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    group_batch: Sequence[int],
    npi_lookup: NpiScopeLookup,
    caches: V4SharedCaches,
) -> dict[int, tuple[array, bool]]:
    resolved_by_group: dict[int, tuple[array, bool]] = {}
    missing_groups: list[int] = []
    for group_key in group_batch:
        cached_entry = caches.group_npi_cache.get(v4_binding.schema_name, v4_binding.snapshot_key, group_key)
        if cached_entry is not None:
            resolved_by_group[group_key] = cached_entry
        else:
            missing_groups.append(group_key)
    if missing_groups:
        fetched = await lookup_v4_relation_members(
            session,
            snapshot_key=v4_binding.snapshot_key,
            relation="group_npis_exact",
            owner_keys=missing_groups,
            schema_name=v4_binding.schema_name,
        )
        for group_key in missing_groups:
            npi_keys_arr = array("I", (int(npi_key) for npi_key in fetched.get(group_key, ())))
            has_valid_npi = any(npi_lookup.npi_for_key(int(npi_key)) > 0 for npi_key in npi_keys_arr)
            entry = (npi_keys_arr, has_valid_npi)
            resolved_by_group[group_key] = entry
            caches.group_npi_cache.put(
                v4_binding.schema_name,
                v4_binding.snapshot_key,
                group_key,
                npi_keys_arr,
                has_valid_npi,
            )
    return resolved_by_group


def _collect_eligible_pset_atoms(
    *,
    occurrence_pair: tuple[array, array],
    count_by_pset: Mapping[int, int],
    max_provider_set_npis: int,
    canon_key: tuple[str, str],
    truncated_keys: set[tuple[str, str, str]],
) -> dict[int, list[tuple[str, str, str, int, date]]]:
    canon_system, code = canon_key
    pset_keys_arr, packed_atoms_arr = occurrence_pair
    atoms_by_pset: dict[int, list[tuple[str, str, str, int, date]]] = defaultdict(list)
    for pset_key, packed_atom in zip(pset_keys_arr, packed_atoms_arr, strict=True):
        bclass, ntype, pos_ctx, rate_cents, exp_date = unpack_comparable_atom(int(packed_atom))
        provider_count = count_by_pset[int(pset_key)]
        if provider_count > max_provider_set_npis:
            truncated_keys.add((canon_system, code, bclass))
            continue
        if provider_count <= 0 or (canon_system, code, bclass) in truncated_keys:
            continue
        atoms_by_pset[int(pset_key)].append((bclass, ntype, pos_ctx, rate_cents, exp_date))
    return {
        pset_key: filtered_atoms
        for pset_key, atoms in atoms_by_pset.items()
        if (filtered_atoms := [atom for atom in atoms if (canon_system, code, atom[0]) not in truncated_keys])
    }


def _apply_group_atoms_to_collectors(
    *,
    canon_key: tuple[str, str],
    group_atoms: Sequence[tuple[str, str, str, int]],
    npi_keys_arr: array,
    npi_lookup: NpiScopeLookup,
    acc: Any,
    max_code_rate_expansions: int,
) -> None:
    canon_system, code = canon_key
    collectors_by_key: dict[tuple[str, str, str, str, str], CompactNpiRateCollector] = acc.collectors_by_key
    for bclass, ntype, pos_ctx, rate_cents in group_atoms:
        if (canon_system, code, bclass) in acc.truncated_keys:
            continue
        stratum_key = (canon_system, code, bclass, ntype, pos_ctx)
        collector = collectors_by_key.get(stratum_key)
        if collector is None:
            collector = CompactNpiRateCollector(bclass)
            collectors_by_key[stratum_key] = collector
        for npi_key in npi_keys_arr:
            npi_value = npi_lookup.npi_for_key(int(npi_key))
            if npi_value <= 0:
                continue
            added = collector.add_rate(npi_value, rate_cents)
            if added:
                acc.expansion_count += 1
                if acc.expansion_count > max_code_rate_expansions:
                    acc.truncated_keys.add((canon_system, code, bclass))
                    break


def _credit_valid_pset_strata(
    *,
    binding_ordinal: int,
    canon_key: tuple[str, str],
    eligible_atoms_by_pset: Mapping[int, Sequence[tuple[str, str, str, int, date]]],
    groups_by_pset: Mapping[int, tuple[int, ...]],
    valid_npi_by_group: Mapping[int, bool],
    acc: Any,
) -> None:
    canon_system, code = canon_key
    for pset_key, atoms in eligible_atoms_by_pset.items():
        if not any(valid_npi_by_group.get(group_key, False) for group_key in groups_by_pset.get(pset_key, ())):
            continue
        for bclass, ntype, pos_ctx, _rate_cents, exp_date in atoms:
            if (canon_system, code, bclass) in acc.truncated_keys:
                continue
            stratum_key = (canon_system, code, bclass, ntype, pos_ctx)
            acc.psets_by_key[stratum_key].add((binding_ordinal, f"k:{pset_key}"))
            if exp_date != _SENTINEL_EXPIRY:
                prev_exp = acc.expiry_by_key.get(stratum_key)
                if prev_exp is None or exp_date < prev_exp:
                    acc.expiry_by_key[stratum_key] = exp_date


async def _expand_v4_groups(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    canon_key: tuple[str, str],
    atoms_by_group: Mapping[int, set[tuple[str, str, str, int]]],
    caches: V4SharedCaches,
    acc: Any,
) -> dict[int, bool]:
    canon_system, code = canon_key
    snap_identity = (v4_binding.schema_name, v4_binding.snapshot_key)
    npi_lookup = caches.npi_scope_by_snapshot[snap_identity]
    valid_npi_by_group: dict[int, bool] = {}
    ordered_groups = sorted(atoms_by_group)
    for offset in range(0, len(ordered_groups), _GROUP_NPI_BATCH_SIZE):
        group_key_slice = ordered_groups[offset : offset + _GROUP_NPI_BATCH_SIZE]
        active_group_keys = [
            group_key
            for group_key in group_key_slice
            if any((canon_system, code, atom[0]) not in acc.truncated_keys for atom in atoms_by_group[group_key])
        ]
        if not active_group_keys:
            continue
        loaded_by_group = await _load_group_npi_batch(
            session,
            v4_binding=v4_binding,
            group_batch=active_group_keys,
            npi_lookup=npi_lookup,
            caches=caches,
        )
        for group_key in active_group_keys:
            npi_keys_arr, has_valid_npi = loaded_by_group[group_key]
            valid_npi_by_group[group_key] = has_valid_npi
            if not has_valid_npi:
                continue
            _apply_group_atoms_to_collectors(
                canon_key=canon_key,
                group_atoms=sorted(atoms_by_group[group_key]),
                npi_keys_arr=npi_keys_arr,
                npi_lookup=npi_lookup,
                acc=acc,
                max_code_rate_expansions=caches.limits.max_code_rate_expansions,
            )
    return valid_npi_by_group


def _iter_wave_group_atoms(
    wave_atoms_by_pset: Mapping[int, Sequence[tuple[str, str, str, int, date]]],
    groups_by_pset: Mapping[int, tuple[int, ...]],
):
    for pset_key, atoms in wave_atoms_by_pset.items():
        group_keys = groups_by_pset.get(pset_key, ())
        for bclass, ntype, pos_ctx, rate_cents, _exp_date in atoms:
            atom_tuple = (bclass, ntype, pos_ctx, rate_cents)
            for group_key in group_keys:
                yield bclass, group_key, atom_tuple


async def _flush_wave_group_atoms(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    canon_key: tuple[str, str],
    wave_pairs: Any,
    caches: V4SharedCaches,
    acc: Any,
) -> dict[int, bool]:
    """Fold provider-set atoms onto groups in bounded pair batches, flushing incrementally."""
    canon_system, code = canon_key
    atoms_by_group: dict[int, set[tuple[str, str, str, int]]] = defaultdict(set)
    valid_npi_by_group: dict[int, bool] = {}
    pending_pair_count = 0
    for bclass, group_key, atom_tuple in wave_pairs:
        if (canon_system, code, bclass) in acc.truncated_keys:
            continue
        group_bucket = atoms_by_group[group_key]
        if atom_tuple not in group_bucket:
            group_bucket.add(atom_tuple)
            pending_pair_count += 1
        if pending_pair_count < _MAX_GROUP_ATOM_PAIRS_PER_FLUSH:
            continue
        valid_npi_by_group.update(
            await _expand_v4_groups(
                session,
                v4_binding=v4_binding,
                canon_key=canon_key,
                atoms_by_group=atoms_by_group,
                caches=caches,
                acc=acc,
            )
        )
        atoms_by_group.clear()
        pending_pair_count = 0
    if atoms_by_group:
        valid_npi_by_group.update(
            await _expand_v4_groups(
                session,
                v4_binding=v4_binding,
                canon_key=canon_key,
                atoms_by_group=atoms_by_group,
                caches=caches,
                acc=acc,
            )
        )
    return valid_npi_by_group


async def _process_v4_pset_waves(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    canon_key: tuple[str, str],
    eligible_atoms_by_pset: Mapping[int, Sequence[tuple[str, str, str, int, date]]],
    caches: V4SharedCaches,
    acc: Any,
) -> None:
    canon_system, code = canon_key
    ordered_pset_keys = sorted(eligible_atoms_by_pset)
    with v4_graph_request_scope():
        for wave_offset in range(0, len(ordered_pset_keys), _PSET_WAVE_SIZE):
            wave_pset_keys = [
                pset_key
                for pset_key in ordered_pset_keys[wave_offset : wave_offset + _PSET_WAVE_SIZE]
                if any(
                    (canon_system, code, atom[0]) not in acc.truncated_keys for atom in eligible_atoms_by_pset[pset_key]
                )
            ]
            if not wave_pset_keys:
                continue
            wave_atoms_by_pset = {pset_key: eligible_atoms_by_pset[pset_key] for pset_key in wave_pset_keys}
            groups_by_pset = await _resolve_pset_groups_cached(
                session, v4_binding=v4_binding, eligible_pset_keys=wave_pset_keys, caches=caches
            )
            valid_npi_by_group = await _flush_wave_group_atoms(
                session,
                v4_binding=v4_binding,
                canon_key=canon_key,
                wave_pairs=_iter_wave_group_atoms(wave_atoms_by_pset, groups_by_pset),
                caches=caches,
                acc=acc,
            )
            _credit_valid_pset_strata(
                binding_ordinal=v4_binding.binding_ordinal,
                canon_key=canon_key,
                eligible_atoms_by_pset=wave_atoms_by_pset,
                groups_by_pset=groups_by_pset,
                valid_npi_by_group=valid_npi_by_group,
                acc=acc,
            )


async def accumulate_v4_binding_code(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    canon_key: tuple[str, str],
    caches: V4SharedCaches,
    acc: Any,
) -> None:
    """Expand one canonical anchor code for a V4 binding via direct dense keys and group caching."""
    canon_system, code = canon_key
    if canon_key in v4_binding.truncated_canonical_codes:
        acc.truncated_keys.add((canon_system, code, "professional"))
        acc.truncated_keys.add((canon_system, code, "institutional"))
        return
    occurrence_pair = v4_binding.occurrences_by_canonical.get(canon_key)
    if occurrence_pair is None:
        return
    count_by_pset = await _ensure_provider_counts(
        session, v4_binding=v4_binding, requested_pset_keys=occurrence_pair[0], caches=caches
    )
    eligible_atoms_by_pset = _collect_eligible_pset_atoms(
        occurrence_pair=occurrence_pair,
        count_by_pset=count_by_pset,
        max_provider_set_npis=caches.limits.max_provider_set_npis,
        canon_key=canon_key,
        truncated_keys=acc.truncated_keys,
    )
    if not eligible_atoms_by_pset:
        return
    snap_identity = (v4_binding.schema_name, v4_binding.snapshot_key)
    if snap_identity not in caches.npi_scope_by_snapshot:
        caches.npi_scope_by_snapshot[snap_identity] = await load_npi_scope_lookup(
            session, schema_name=v4_binding.schema_name, snapshot_key=v4_binding.snapshot_key
        )
    await _process_v4_pset_waves(
        session,
        v4_binding=v4_binding,
        canon_key=canon_key,
        eligible_atoms_by_pset=eligible_atoms_by_pset,
        caches=caches,
        acc=acc,
    )


async def partition_v4_and_legacy_bindings(
    session: Any,
    *,
    prepared_bindings: Sequence[Any],
    rates_as_of: date,
    max_occurrences: int,
    session_factory: Callable[[], Any] | None = None,
) -> tuple[list[V4BindingPayload], list[Any]]:
    """Pre-hydrate V4-eligible bindings in one pass and return remaining legacy bindings."""
    v4_payloads: list[V4BindingPayload] = []
    legacy_bindings: list[Any] = []
    for prepared_binding in prepared_bindings:
        if is_v4_fast_path_eligible(prepared_binding.serving_tables):
            v4_payloads.append(
                await prepare_v4_binding_payload(
                    session,
                    prepared_binding=prepared_binding,
                    rates_as_of=rates_as_of,
                    max_occurrences=max_occurrences,
                    session_factory=session_factory,
                )
            )
            prepared_binding.ffs_rows_by_canonical.clear()
        else:
            legacy_bindings.append(prepared_binding)
    return v4_payloads, legacy_bindings
