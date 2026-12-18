# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""V4 direct-key forward, single-pass price-attr, and NumPy group-factored provider reader."""

from __future__ import annotations

import asyncio
from array import array
from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Any

import numpy as np
from sqlalchemy import text

from api import ptg2_serving as serving
from api.ptg2_db_sidecars import (
    lookup_code_prefix_occurrences_from_db,
    lookup_price_atom_memberships_from_db,
    lookup_shared_price_atoms_from_db,
)
from api.ptg2_v4_graph import (
    PTG2_V4_NPI_TABLE,
    V4GraphMemberLimitExceeded,
    lookup_v4_relation_members,
    snapshot_candidate_relation,
    v4_graph_request_scope,
)
from process.provider_quality_parts.commercial_cost_scoring import (
    ALLOWED_BILLING_CLASSES,
    ALLOWED_NEGOTIATED_TYPES,
    ALLOWED_SETTINGS,
    ComparableRateAtom,
    _classify_pos_context,
    _has_modifiers,
    _normalize_service_codes,
    _parse_rate_cents,
    parse_comparable_commercial_atom,
    parse_iso_date,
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
_MAX_DENSE_KEY = 20_000_000
_OCCURRENCE_CONCURRENCY = 6
_PRICE_BLOCK_CONCURRENCY = 4
_MAX_DISJOINT_PRICE_BLOCKS = 512
_PSET_WAVE_SIZE = 4_000
_MAX_GROUP_ATOM_PAIRS_PER_FLUSH = 200_000
_PSET_GROUP_BATCH_SIZE = 2_000
_GROUP_NPI_BATCH_SIZE = 1_024
_MAX_NPI_KEYS_PER_GATHER = 2_000_000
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

    dense_npis: np.ndarray | None
    sparse_by_key: dict[int, int] | None

    def npi_for_key(self, npi_key: int) -> int:
        """Resolve one dense V4 npi_key or fail closed on missing/negative dictionary keys."""
        if npi_key < 0:
            raise RuntimeError(f"Negative V4 npi_key encountered: {npi_key}")
        if self.dense_npis is not None:
            if npi_key >= int(self.dense_npis.size):
                raise RuntimeError(f"V4 npi_key out of dense dictionary range: {npi_key}")
            return int(self.dense_npis[npi_key])
        assert self.sparse_by_key is not None
        resolved = self.sparse_by_key.get(npi_key)
        if resolved is None:
            raise RuntimeError(f"V4 npi_key missing from sparse dictionary: {npi_key}")
        return resolved

    def valid_npis_for_keys(self, npi_keys: np.ndarray) -> np.ndarray:
        """Vectorized resolution of uint32 V4 npi_keys to positive uint64 NPIs (fail closed)."""
        if npi_keys.size == 0:
            return np.empty(0, dtype=np.uint64)
        if self.dense_npis is not None:
            if np.issubdtype(npi_keys.dtype, np.signedinteger) and int(npi_keys.min()) < 0:
                raise RuntimeError(f"Negative V4 npi_key encountered: {int(npi_keys.min())}")
            max_key = int(npi_keys.max())
            if max_key >= int(self.dense_npis.size):
                raise RuntimeError(f"V4 npi_key out of dense dictionary range: {max_key}")
            resolved = self.dense_npis[npi_keys]
            return resolved[resolved > 0].astype(np.uint64)
        positive_npis = [
            resolved_npi for raw_key in npi_keys.tolist() if (resolved_npi := self.npi_for_key(int(raw_key))) > 0
        ]
        if not positive_npis:
            return np.empty(0, dtype=np.uint64)
        return np.asarray(positive_npis, dtype=np.uint64)

    def has_valid_npi_for_keys(self, npi_keys: np.ndarray) -> bool:
        """Return True iff at least one npi_key maps to a positive NPI (validating every key)."""
        if npi_keys.size == 0:
            return False
        if self.dense_npis is not None:
            if np.issubdtype(npi_keys.dtype, np.signedinteger) and int(npi_keys.min()) < 0:
                raise RuntimeError(f"Negative V4 npi_key encountered: {int(npi_keys.min())}")
            max_key = int(npi_keys.max())
            if max_key >= int(self.dense_npis.size):
                raise RuntimeError(f"V4 npi_key out of dense dictionary range: {max_key}")
            return bool(np.any(self.dense_npis[npi_keys] > 0))
        has_valid = False
        for raw_key in npi_keys.tolist():
            if self.npi_for_key(int(raw_key)) > 0:
                has_valid = True
        return has_valid


_PROVIDER_COUNT_PAGE_SHIFT = 12
_PROVIDER_COUNT_PAGE_SIZE = 1 << _PROVIDER_COUNT_PAGE_SHIFT
_PROVIDER_COUNT_PAGE_MASK = _PROVIDER_COUNT_PAGE_SIZE - 1


class _SnapshotProviderCountStore:
    """Paged int32 provider_count table (16 KiB/page) avoiding dense allocations on sparse high keys."""

    def __init__(self) -> None:
        self._pages: dict[int, np.ndarray] = {}

    def get(self, pset_key: int) -> int | None:
        """Return cached provider_count for one provider_set_key or None if unloaded."""
        if pset_key < 0:
            return None
        page = self._pages.get(pset_key >> _PROVIDER_COUNT_PAGE_SHIFT)
        if page is None:
            return None
        val = int(page[pset_key & _PROVIDER_COUNT_PAGE_MASK])
        return None if val < 0 else val

    def set(self, pset_key: int, provider_count: int) -> None:
        """Store one provider_set_key count inside its 4096-slot int32 page."""
        if pset_key < 0:
            raise ValueError(f"Negative provider_set_key: {pset_key}")
        page_idx = pset_key >> _PROVIDER_COUNT_PAGE_SHIFT
        page = self._pages.get(page_idx)
        if page is None:
            page = np.full(_PROVIDER_COUNT_PAGE_SIZE, -1, dtype=np.int32)
            self._pages[page_idx] = page
        page[pset_key & _PROVIDER_COUNT_PAGE_MASK] = np.int32(provider_count)


async def load_npi_scope_lookup(
    session: Any,
    *,
    schema_name: str,
    snapshot_key: int,
) -> NpiScopeLookup:
    """Stream ptg2_v4_npi_scope in bounded key ranges directly into a dense int64 array or sparse dict."""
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
    bounds_row = bounds_result.mappings().first() or {}
    row_count = int(bounds_row.get("row_count") or 0)
    if row_count == 0:
        return NpiScopeLookup(dense_npis=np.empty(0, dtype=np.int64), sparse_by_key=None)
    min_key = int(bounds_row["min_key"])
    max_key = int(bounds_row["max_key"])
    use_dense = min_key == 0 and row_count == max_key + 1 and max_key <= _MAX_DENSE_KEY
    dense_npis = np.full(max_key + 1, -1, dtype=np.int64) if use_dense else None
    sparse_by_key: dict[int, int] | None = None if use_dense else {}

    loaded_rows = 0
    for range_start in range(min_key, max_key + 1, _NPI_SCOPE_CHUNK_SIZE):
        range_end = min(range_start + _NPI_SCOPE_CHUNK_SIZE - 1, max_key)
        chunk_result = await session.execute(
            text(
                f"""
                SELECT npi_key, npi
                FROM {relation}
                WHERE snapshot_key = :snapshot_key
                  AND npi_key BETWEEN :start_key AND :end_key
                ORDER BY npi_key
                """
            ),
            {"snapshot_key": int(snapshot_key), "start_key": range_start, "end_key": range_end},
        )
        for npi_key_raw, npi_raw in chunk_result:
            npi_key = int(npi_key_raw)
            npi_val = int(npi_raw)
            if dense_npis is not None:
                dense_npis[npi_key] = npi_val
            else:
                assert sparse_by_key is not None
                sparse_by_key[npi_key] = npi_val
            loaded_rows += 1
    if loaded_rows != row_count:
        raise RuntimeError(
            f"V4 NPI scope row count mismatch for snapshot {snapshot_key}: expected {row_count}, loaded {loaded_rows}"
        )
    return NpiScopeLookup(dense_npis=dense_npis, sparse_by_key=sparse_by_key)


@dataclass(frozen=True)
class _PriceAttrFastFilter:
    """Snapshot-scoped integer-key lookup tables for fail-closed, allocation-free Stage B2 filtering."""

    expected_arity: int
    constant_slots: tuple[bool, ...]
    valid_keys_by_slot: tuple[frozenset[int], ...]
    ntype_slot: int
    expiry_slot: int
    service_code_slot: int
    bclass_slot: int
    setting_slot: int
    modifier_slot: int
    const_ntype: str | None
    const_expiry: date | None
    const_service_codes: frozenset[str] | None
    const_bclass: str | None
    const_setting_allowed: bool | None
    const_modifier_empty: bool | None
    allowed_ntype_by_key: Mapping[int, str]
    valid_expiry_by_key: Mapping[int, date]
    service_codes_by_key: Mapping[int, frozenset[str]]
    allowed_bclass_by_key: Mapping[int, str]
    allowed_setting_keys: frozenset[int]
    empty_modifier_keys: frozenset[int]

    def _validate_all_slot_keys(self, attr_keys: Sequence[Any]) -> None:
        if len(attr_keys) != self.expected_arity:
            raise PTG2ManifestArtifactError("PTG2 v3 price atom has an invalid attribute-key count")
        for slot_idx, attr_key in enumerate(attr_keys):
            if self.constant_slots[slot_idx] or attr_key is None:
                continue
            if int(attr_key) not in self.valid_keys_by_slot[slot_idx]:
                raise PTG2ManifestArtifactError("PTG2 v3 price atom dictionary key is missing")

    def _resolve_bclass_and_ntype(self, attr_keys: Sequence[Any]) -> tuple[str, str] | None:
        if self.constant_slots[self.ntype_slot]:
            ntype = self.const_ntype
        else:
            raw_key = attr_keys[self.ntype_slot]
            ntype = None if raw_key is None else self.allowed_ntype_by_key.get(int(raw_key))
        if ntype is None:
            return None
        if self.constant_slots[self.bclass_slot]:
            bclass = self.const_bclass
        else:
            raw_key = attr_keys[self.bclass_slot]
            bclass = None if raw_key is None else self.allowed_bclass_by_key.get(int(raw_key))
        if bclass is None:
            return None
        return bclass, ntype

    def _has_allowed_modifier_and_setting(self, attr_keys: Sequence[Any]) -> bool:
        if self.constant_slots[self.modifier_slot]:
            if not self.const_modifier_empty:
                return False
        else:
            raw_mod = attr_keys[self.modifier_slot]
            if raw_mod is not None and int(raw_mod) not in self.empty_modifier_keys:
                return False
        if self.constant_slots[self.setting_slot]:
            return bool(self.const_setting_allowed)
        raw_set = attr_keys[self.setting_slot]
        return raw_set is None or int(raw_set) in self.allowed_setting_keys

    def _resolve_pos_and_expiry(self, attr_keys: Sequence[Any], bclass: str) -> tuple[str, date] | None:
        if self.constant_slots[self.service_code_slot]:
            service_codes = self.const_service_codes or frozenset()
        else:
            raw_sc = attr_keys[self.service_code_slot]
            service_codes = frozenset() if raw_sc is None else self.service_codes_by_key.get(int(raw_sc), frozenset())
        pos_context = _classify_pos_context(bclass, service_codes)
        if pos_context is None:
            return None
        if self.constant_slots[self.expiry_slot]:
            expiry = self.const_expiry
        else:
            raw_exp = attr_keys[self.expiry_slot]
            expiry = None if raw_exp is None else self.valid_expiry_by_key.get(int(raw_exp))
        if expiry is None:
            return None
        return pos_context, expiry

    def parse_and_pack_atom(self, raw_atom: Any) -> int | None:
        """Fail-closed validate all attribute keys, fast-reject non-comparable atoms, and pack cents."""
        attr_keys = raw_atom.attribute_keys
        self._validate_all_slot_keys(attr_keys)
        class_pair = self._resolve_bclass_and_ntype(attr_keys)
        if class_pair is None or not self._has_allowed_modifier_and_setting(attr_keys):
            return None
        bclass, ntype = class_pair
        pos_exp = self._resolve_pos_and_expiry(attr_keys, bclass)
        if pos_exp is None:
            return None
        rate_cents = _parse_rate_cents(raw_atom.negotiated_rate)
        if rate_cents is None:
            return None
        pos_context, expiry = pos_exp
        return pack_comparable_atom(
            ComparableRateAtom(
                billing_class=bclass,
                negotiated_type=ntype,
                pos_context=pos_context,
                rate_cents=rate_cents,
                expiration_date=expiry,
            )
        )


def _classify_single_price_attr(
    *,
    attr_kind: str,
    key_int: int,
    raw_val: Any,
    rates_as_of: date,
    tables_by_kind: dict[str, Any],
) -> None:
    if attr_kind == "negotiated_type":
        norm = str(raw_val or "").strip().lower()
        if norm in ALLOWED_NEGOTIATED_TYPES:
            tables_by_kind["ntype"][key_int] = norm
        return
    if attr_kind == "billing_class":
        norm = str(raw_val or "").strip().lower()
        if norm in ALLOWED_BILLING_CLASSES:
            tables_by_kind["bclass"][key_int] = norm
        return
    if attr_kind == "billing_code_modifier":
        if not _has_modifiers(raw_val):
            tables_by_kind["empty_mod"].add(key_int)
        return
    if attr_kind == "setting":
        if str(raw_val or "").strip().lower() in ALLOWED_SETTINGS:
            tables_by_kind["setting"].add(key_int)
        return
    if attr_kind == "service_code":
        tables_by_kind["service_code"][key_int] = _normalize_service_codes(raw_val)
        return
    if attr_kind == "expiration_date":
        parsed_exp = parse_iso_date(raw_val)
        if parsed_exp is not None and parsed_exp >= rates_as_of:
            tables_by_kind["expiry"][key_int] = parsed_exp


def _index_price_attr_values(
    values_by_key: Mapping[tuple[str, int], Any],
    rates_as_of: date,
) -> tuple[dict[str, set[int]], dict[str, Any]]:
    keys_by_kind: dict[str, set[int]] = defaultdict(set)
    tables_by_kind: dict[str, Any] = {
        "ntype": {},
        "expiry": {},
        "service_code": {},
        "bclass": {},
        "setting": set(),
        "empty_mod": set(),
    }
    for (attr_kind, attr_key), raw_val in values_by_key.items():
        key_int = int(attr_key)
        keys_by_kind[attr_kind].add(key_int)
        _classify_single_price_attr(
            attr_kind=attr_kind,
            key_int=key_int,
            raw_val=raw_val,
            rates_as_of=rates_as_of,
            tables_by_kind=tables_by_kind,
        )
    return keys_by_kind, tables_by_kind


def build_price_attr_fast_filter(
    *,
    values_by_key: Mapping[tuple[str, int], Any],
    constant_values: Mapping[str, Any],
    rates_as_of: date,
) -> _PriceAttrFastFilter:
    """Compile snapshot dictionary values + constants into fail-closed integer-key lookup tables."""
    attr_specs = serving._ptg2_price_atom_attr_specs()
    slot_by_kind = {attr_kind: idx for idx, (attr_kind, *_rest) in enumerate(attr_specs)}
    keys_by_kind, tables = _index_price_attr_values(values_by_key, rates_as_of)
    const_ntype_raw = str(constant_values.get("negotiated_type") or "").strip().lower()
    const_bclass_raw = str(constant_values.get("billing_class") or "").strip().lower()
    const_exp_raw = (
        parse_iso_date(constant_values.get("expiration_date")) if "expiration_date" in constant_values else None
    )
    return _PriceAttrFastFilter(
        expected_arity=len(attr_specs),
        constant_slots=tuple(attr_kind in constant_values for attr_kind, *_rest in attr_specs),
        valid_keys_by_slot=tuple(frozenset(keys_by_kind.get(attr_kind, ())) for attr_kind, *_rest in attr_specs),
        ntype_slot=slot_by_kind["negotiated_type"],
        expiry_slot=slot_by_kind["expiration_date"],
        service_code_slot=slot_by_kind["service_code"],
        bclass_slot=slot_by_kind["billing_class"],
        setting_slot=slot_by_kind["setting"],
        modifier_slot=slot_by_kind["billing_code_modifier"],
        const_ntype=const_ntype_raw if const_ntype_raw in ALLOWED_NEGOTIATED_TYPES else None,
        const_expiry=const_exp_raw if (const_exp_raw is not None and const_exp_raw >= rates_as_of) else None,
        const_service_codes=(
            _normalize_service_codes(constant_values["service_code"]) if "service_code" in constant_values else None
        ),
        const_bclass=const_bclass_raw if const_bclass_raw in ALLOWED_BILLING_CLASSES else None,
        const_setting_allowed=(
            str(constant_values["setting"] or "").strip().lower() in ALLOWED_SETTINGS
            if "setting" in constant_values
            else None
        ),
        const_modifier_empty=(
            not _has_modifiers(constant_values["billing_code_modifier"])
            if "billing_code_modifier" in constant_values
            else None
        ),
        allowed_ntype_by_key=tables["ntype"],
        valid_expiry_by_key=tables["expiry"],
        service_codes_by_key=tables["service_code"],
        allowed_bclass_by_key=tables["bclass"],
        allowed_setting_keys=frozenset(tables["setting"]),
        empty_modifier_keys=frozenset(tables["empty_mod"]),
    )


async def _load_snapshot_price_attr_filter(
    session: Any,
    *,
    serving_tables: Any,
    rates_as_of: date,
) -> _PriceAttrFastFilter | None:
    """Load entire snapshot ptg2_v3_price_attr dictionary once per binding for fast Stage B2 parsing."""
    execute_fn = getattr(session, "execute", None)
    if not callable(execute_fn):
        return None
    try:
        table_name = serving._shared_v3_price_attr_table(serving_tables)
        snapshot_key = serving._required_shared_snapshot_key(serving_tables)
        constant_values = serving._version_three_price_atom_constants(serving_tables)
    except Exception:
        return None
    attr_query_rows = await execute_fn(
        text(
            f"""
            SELECT attribute_kind, attribute_key, value
            FROM {table_name}
            WHERE snapshot_key = :snapshot_key
            """
        ),
        {"snapshot_key": int(snapshot_key)},
    )
    values_by_key: dict[tuple[str, int], Any] = {}
    for attr_row in attr_query_rows:
        decoded_entry = serving._version_three_dictionary_entry(attr_row)
        if decoded_entry is not None:
            values_by_key[decoded_entry[0]] = decoded_entry[1]
    return build_price_attr_fast_filter(
        values_by_key=values_by_key,
        constant_values=constant_values,
        rates_as_of=rates_as_of,
    )


@dataclass(frozen=True)
class V4BindingPayload:
    """Pre-hydrated compact per-code (pset_key, packed_atom) arrays for one V4 binding."""

    binding_ordinal: int
    serving_tables: Any
    schema_name: str
    snapshot_key: int
    occurrences_by_canonical: dict[tuple[str, str], tuple[array, array]]
    truncated_canonical_codes: set[tuple[str, str]]


@dataclass
class V4SharedCaches:
    """Cross-code bounded flat-slab caches shared across V4 bindings within a single build."""

    limits: V4BuildLimits
    npi_scope_by_snapshot: dict[tuple[str, int], NpiScopeLookup] = field(default_factory=dict)
    provider_count_by_snapshot: dict[tuple[str, int], _SnapshotProviderCountStore] = field(default_factory=dict)
    pset_group_cache: PsetGroupCache = field(default_factory=lambda: PsetGroupCache(MAX_CACHED_PSET_GROUP_REFS))
    group_npi_cache: GroupNpiCache = field(default_factory=lambda: GroupNpiCache(MAX_CACHED_GROUP_NPI_KEYS))


def _chunk_keys_by_block_span(
    sorted_keys: Sequence[int],
    block_span: int,
    max_blocks_per_chunk: int = _MAX_DISJOINT_PRICE_BLOCKS,
) -> list[list[int]]:
    """Partition sorted dense keys into disjoint logical-block chunks so no block is read twice."""
    if not sorted_keys:
        return []
    safe_span = max(int(block_span), 1)
    chunks: list[list[int]] = []
    current_chunk_keys: list[int] = []
    current_block_count = 0
    last_block_key: int | None = None
    for raw_key in sorted_keys:
        key_val = int(raw_key)
        block_key = key_val // safe_span
        if last_block_key is not None and block_key != last_block_key:
            if current_block_count >= max_blocks_per_chunk:
                chunks.append(current_chunk_keys)
                current_chunk_keys = []
                current_block_count = 0
            current_block_count += 1
            last_block_key = block_key
        elif last_block_key is None:
            current_block_count = 1
            last_block_key = block_key
        current_chunk_keys.append(key_val)
    if current_chunk_keys:
        chunks.append(current_chunk_keys)
    return chunks


async def _run_bounded_tasks(
    work_items: Sequence[Any],
    worker_fn: Callable[[Any, Any], Any],
    *,
    session: Any,
    session_factory: Callable[[], Any] | None,
    concurrency: int,
) -> list[Any]:
    """Execute async work items concurrently with isolated DB sessions when a factory is available."""
    if not work_items:
        return []
    if session_factory is None or concurrency <= 1 or len(work_items) == 1:
        return [await worker_fn(session, item) for item in work_items]
    semaphore = asyncio.Semaphore(concurrency)

    async def _run_one(item: Any) -> Any:
        async with semaphore:
            async with session_factory() as task_session:
                return await worker_fn(task_session, item)

    return list(await asyncio.gather(*(_run_one(item) for item in work_items)))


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


async def _pack_atom_chunk_with_fallback(
    work_session: Any,
    *,
    serving_tables: Any,
    atoms_by_key: Mapping[int, Any],
    constant_values: Mapping[str, Any],
    rates_as_of: date,
    price_attr_filter: _PriceAttrFastFilter | None,
) -> dict[int, int]:
    packed_by_atom: dict[int, int] = {}
    use_fast = price_attr_filter is not None and all(
        hasattr(raw_atom, "attribute_keys") for raw_atom in atoms_by_key.values()
    )
    if use_fast:
        assert price_attr_filter is not None
        for atom_key, raw_atom in atoms_by_key.items():
            packed_val = price_attr_filter.parse_and_pack_atom(raw_atom)
            if packed_val is not None:
                packed_by_atom[int(atom_key)] = packed_val
        return packed_by_atom
    dictionary_values = await serving._version_three_dictionary_values(work_session, serving_tables, atoms_by_key)
    for atom_key, raw_atom in atoms_by_key.items():
        payload = serving._version_three_price_payload(raw_atom, dictionary_values, constant_values)
        parsed = parse_comparable_commercial_atom(payload, arrangement="ffs", rates_as_of=rates_as_of)
        if parsed is not None:
            packed_by_atom[int(atom_key)] = pack_comparable_atom(parsed)
    return packed_by_atom


async def _hydrate_packed_atoms_disjoint(
    session: Any,
    *,
    serving_tables: Any,
    sorted_atom_keys: Sequence[int],
    rates_as_of: date,
    session_factory: Callable[[], Any] | None,
    price_attr_filter: _PriceAttrFastFilter | None = None,
) -> dict[int, int]:
    """Read price_atoms_v3 in disjoint block chunks using single-load fail-closed price_attr filtering."""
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
        return await _pack_atom_chunk_with_fallback(
            work_session,
            serving_tables=serving_tables,
            atoms_by_key=atoms_by_key,
            constant_values=constant_values,
            rates_as_of=rates_as_of,
            price_attr_filter=price_attr_filter,
        )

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
    price_attr_filter = (
        await _load_snapshot_price_attr_filter(
            session,
            serving_tables=serving_tables,
            rates_as_of=rates_as_of,
        )
        if sorted_atom_keys
        else None
    )
    packed_by_atom_key = await _hydrate_packed_atoms_disjoint(
        session,
        serving_tables=serving_tables,
        sorted_atom_keys=sorted_atom_keys,
        rates_as_of=rates_as_of,
        session_factory=session_factory,
        price_attr_filter=price_attr_filter,
    )
    compact_by_canonical = _compact_code_occurrences(raw_by_canonical, memberships_by_price_key, packed_by_atom_key)
    raw_by_canonical.clear()
    memberships_by_price_key.clear()
    packed_by_atom_key.clear()
    return V4BindingPayload(
        binding_ordinal=prepared_binding.binding_ordinal,
        serving_tables=serving_tables,
        schema_name=serving._payload_schema(serving_tables),
        snapshot_key=serving._required_shared_snapshot_key(serving_tables),
        occurrences_by_canonical=compact_by_canonical,
        truncated_canonical_codes=truncated_codes,
    )


async def _ensure_provider_counts(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    requested_pset_keys: Sequence[int],
    caches: V4SharedCaches,
) -> _SnapshotProviderCountStore:
    snap_identity = (v4_binding.schema_name, v4_binding.snapshot_key)
    count_store = caches.provider_count_by_snapshot.get(snap_identity)
    if count_store is None:
        count_store = _SnapshotProviderCountStore()
        caches.provider_count_by_snapshot[snap_identity] = count_store
    missing_keys = sorted({int(pk) for pk in requested_pset_keys if count_store.get(int(pk)) is None})
    if not missing_keys:
        return count_store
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
        count_store.set(pset_key, int(raw_row[1] or 0))
        found_keys.add(pset_key)
    absent_keys = set(missing_keys) - found_keys
    if absent_keys:
        raise RuntimeError(
            f"Missing PTG2 provider-set metadata for {len(absent_keys)} keys in binding {v4_binding.binding_ordinal}"
        )
    return count_store


async def _resolve_pset_groups_cached(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    eligible_pset_keys: Sequence[int],
    caches: V4SharedCaches,
) -> dict[int, np.ndarray]:
    resolved_by_pset: dict[int, np.ndarray] = {}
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
            group_arr = np.asarray(fetched_by_pset.get(pset_key, ()), dtype=np.uint32)
            caches.pset_group_cache.put(v4_binding.schema_name, v4_binding.snapshot_key, pset_key, group_arr)
            resolved_by_pset[pset_key] = group_arr
    return resolved_by_pset


async def _fetch_group_npi_members_bounded(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    group_keys: Sequence[int],
    npi_lookup: NpiScopeLookup,
    caches: V4SharedCaches,
    resolved_by_group: dict[int, tuple[np.ndarray, bool]],
) -> None:
    """Fetch uncached group NPIs under max_members, bisecting oversized batches to cap transient tuples."""
    pending_batches: list[Sequence[int]] = [group_keys]
    while pending_batches:
        batch_keys = pending_batches.pop()
        limit_val = _MAX_NPI_KEYS_PER_GATHER if len(batch_keys) > 1 else None
        try:
            fetched = await lookup_v4_relation_members(
                session,
                snapshot_key=v4_binding.snapshot_key,
                relation="group_npis_exact",
                owner_keys=batch_keys,
                schema_name=v4_binding.schema_name,
                max_members=limit_val,
            )
        except V4GraphMemberLimitExceeded:
            mid = len(batch_keys) // 2
            pending_batches.append(batch_keys[mid:])
            pending_batches.append(batch_keys[:mid])
            continue
        for group_key in batch_keys:
            npi_keys_arr = np.asarray(fetched.get(group_key, ()), dtype=np.uint32)
            has_valid_npi = npi_lookup.has_valid_npi_for_keys(npi_keys_arr)
            caches.group_npi_cache.put(
                v4_binding.schema_name,
                v4_binding.snapshot_key,
                group_key,
                npi_keys_arr,
                has_valid_npi,
            )
            resolved_by_group[group_key] = (npi_keys_arr, has_valid_npi)


async def _load_group_npi_batch(
    session: Any,
    *,
    v4_binding: V4BindingPayload,
    group_batch: Sequence[int],
    npi_lookup: NpiScopeLookup,
    caches: V4SharedCaches,
) -> dict[int, tuple[np.ndarray, bool]]:
    resolved_by_group: dict[int, tuple[np.ndarray, bool]] = {}
    missing_groups: list[int] = []
    for group_key in group_batch:
        cached_entry = caches.group_npi_cache.get(v4_binding.schema_name, v4_binding.snapshot_key, group_key)
        if cached_entry is not None:
            resolved_by_group[group_key] = cached_entry
        else:
            missing_groups.append(group_key)
    if missing_groups:
        await _fetch_group_npi_members_bounded(
            session,
            v4_binding=v4_binding,
            group_keys=missing_groups,
            npi_lookup=npi_lookup,
            caches=caches,
            resolved_by_group=resolved_by_group,
        )
    return resolved_by_group


def _collect_eligible_pset_atoms(
    *,
    occurrence_pair: tuple[array, array],
    count_store: _SnapshotProviderCountStore,
    max_provider_set_npis: int,
    canon_key: tuple[str, str],
    truncated_keys: set[tuple[str, str, str]],
) -> dict[int, list[tuple[str, str, str, int, date]]]:
    canon_system, code = canon_key
    pset_keys_arr, packed_atoms_arr = occurrence_pair
    atoms_by_pset: dict[int, list[tuple[str, str, str, int, date]]] = defaultdict(list)
    for pset_key_raw, packed_atom in zip(pset_keys_arr, packed_atoms_arr, strict=True):
        pset_key = int(pset_key_raw)
        bclass, ntype, pos_ctx, rate_cents, exp_date = unpack_comparable_atom(int(packed_atom))
        provider_count = count_store.get(pset_key)
        assert provider_count is not None
        if provider_count > max_provider_set_npis:
            truncated_keys.add((canon_system, code, bclass))
            continue
        if provider_count <= 0 or (canon_system, code, bclass) in truncated_keys:
            continue
        atoms_by_pset[pset_key].append((bclass, ntype, pos_ctx, rate_cents, exp_date))
    return {
        pset_key: filtered_atoms
        for pset_key, atoms in atoms_by_pset.items()
        if (filtered_atoms := [atom for atom in atoms if (canon_system, code, atom[0]) not in truncated_keys])
    }


def enforce_code_expansion_cap(
    *,
    canon_system: str,
    code: str,
    acc: Any,
    max_code_rate_expansions: int,
) -> None:
    """Enforce the distinct-pair cap across all V4+legacy collectors for one code."""
    collectors_by_key: dict[tuple[str, str, str, str, str], CompactNpiRateCollector] = acc.collectors_by_key
    cleared_count = int(getattr(acc, "cleared_expansion_count", 0))
    upper_total = cleared_count + sum(collector.upper_bound_count for collector in collectors_by_key.values())
    if upper_total <= max_code_rate_expansions:
        return
    exact_total = cleared_count + sum(collector.distinct_count() for collector in collectors_by_key.values())
    acc.expansion_count = exact_total
    if exact_total > max_code_rate_expansions:
        acc.truncated_keys.add((canon_system, code, "professional"))
        acc.truncated_keys.add((canon_system, code, "institutional"))
        acc.cleared_expansion_count = exact_total
        for stratum_key, collector in collectors_by_key.items():
            if stratum_key[0] == canon_system and stratum_key[1] == code:
                collector.clear()


def _iter_bounded_npi_key_chunks(group_slices: Sequence[np.ndarray]) -> Iterator[np.ndarray]:
    """Lazily yield bounded group NPI chunks (<= _MAX_NPI_KEYS_PER_GATHER), splitting oversized slices."""
    pending_slices: list[np.ndarray] = []
    pending_count = 0
    for slice_arr in group_slices:
        slice_len = int(slice_arr.size)
        if slice_len == 0:
            continue
        if slice_len > _MAX_NPI_KEYS_PER_GATHER:
            if pending_slices:
                yield pending_slices[0] if len(pending_slices) == 1 else np.concatenate(pending_slices)
                pending_slices.clear()
                pending_count = 0
            for start_off in range(0, slice_len, _MAX_NPI_KEYS_PER_GATHER):
                yield slice_arr[start_off : start_off + _MAX_NPI_KEYS_PER_GATHER]
            continue
        if pending_slices and pending_count + slice_len > _MAX_NPI_KEYS_PER_GATHER:
            yield pending_slices[0] if len(pending_slices) == 1 else np.concatenate(pending_slices)
            pending_slices.clear()
            pending_count = 0
        pending_slices.append(slice_arr)
        pending_count += slice_len
    if pending_slices:
        yield pending_slices[0] if len(pending_slices) == 1 else np.concatenate(pending_slices)


def _apply_batched_atoms_to_collectors(
    *,
    canon_key: tuple[str, str],
    slices_by_atom: Mapping[tuple[str, str, str, int], Sequence[np.ndarray]],
    npi_lookup: NpiScopeLookup,
    acc: Any,
    max_code_rate_expansions: int,
) -> None:
    """Gather bounded group NPI chunks sharing one atom and append vectorized into the stratum collector."""
    canon_system, code = canon_key
    collectors_by_key: dict[tuple[str, str, str, str, str], CompactNpiRateCollector] = acc.collectors_by_key
    for (bclass, ntype, pos_ctx, rate_cents), group_slices in sorted(slices_by_atom.items()):
        if (canon_system, code, bclass) in acc.truncated_keys:
            continue
        stratum_key = (canon_system, code, bclass, ntype, pos_ctx)
        collector = collectors_by_key.get(stratum_key)
        if collector is None:
            collector = CompactNpiRateCollector(bclass)
            collectors_by_key[stratum_key] = collector
        for combined_keys in _iter_bounded_npi_key_chunks(group_slices):
            if (canon_system, code, bclass) in acc.truncated_keys:
                break
            valid_npis = npi_lookup.valid_npis_for_keys(combined_keys)
            if valid_npis.size == 0:
                continue
            collector.add_npi_rate_batch(valid_npis, rate_cents)
            enforce_code_expansion_cap(
                canon_system=canon_system,
                code=code,
                acc=acc,
                max_code_rate_expansions=max_code_rate_expansions,
            )


def _credit_valid_pset_strata(
    *,
    binding_ordinal: int,
    canon_key: tuple[str, str],
    eligible_atoms_by_pset: Mapping[int, Sequence[tuple[str, str, str, int, date]]],
    groups_by_pset: Mapping[int, np.ndarray],
    valid_npi_by_group: Mapping[int, bool],
    acc: Any,
) -> None:
    canon_system, code = canon_key
    for pset_key, atoms in eligible_atoms_by_pset.items():
        group_arr = groups_by_pset.get(pset_key)
        if group_arr is None or not any(valid_npi_by_group.get(int(gk), False) for gk in group_arr.tolist()):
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
        slices_by_atom: dict[tuple[str, str, str, int], list[np.ndarray]] = defaultdict(list)
        for group_key in active_group_keys:
            npi_keys_arr, has_valid_npi = loaded_by_group[group_key]
            valid_npi_by_group[group_key] = has_valid_npi
            if not has_valid_npi or npi_keys_arr.size == 0:
                continue
            for atom_tuple in atoms_by_group[group_key]:
                if (canon_system, code, atom_tuple[0]) not in acc.truncated_keys:
                    slices_by_atom[atom_tuple].append(npi_keys_arr)
        if slices_by_atom:
            _apply_batched_atoms_to_collectors(
                canon_key=canon_key,
                slices_by_atom=slices_by_atom,
                npi_lookup=npi_lookup,
                acc=acc,
                max_code_rate_expansions=caches.limits.max_code_rate_expansions,
            )
    return valid_npi_by_group


def _iter_wave_group_atoms(
    wave_atoms_by_pset: Mapping[int, Sequence[tuple[str, str, str, int, date]]],
    groups_by_pset: Mapping[int, np.ndarray],
):
    for pset_key, atoms in wave_atoms_by_pset.items():
        group_arr = groups_by_pset.get(pset_key)
        if group_arr is None or group_arr.size == 0:
            continue
        group_list = group_arr.tolist()
        for bclass, ntype, pos_ctx, rate_cents, _exp_date in atoms:
            atom_tuple = (bclass, ntype, pos_ctx, rate_cents)
            for group_key in group_list:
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
    for wave_offset in range(0, len(ordered_pset_keys), _PSET_WAVE_SIZE):
        wave_pset_keys = [
            pset_key
            for pset_key in ordered_pset_keys[wave_offset : wave_offset + _PSET_WAVE_SIZE]
            if any((canon_system, code, atom[0]) not in acc.truncated_keys for atom in eligible_atoms_by_pset[pset_key])
        ]
        if not wave_pset_keys:
            continue
        wave_atoms_by_pset = {pset_key: eligible_atoms_by_pset[pset_key] for pset_key in wave_pset_keys}
        with v4_graph_request_scope():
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
    """Expand one canonical anchor code for a V4 binding via direct dense keys and flat-slab caches."""
    canon_system, code = canon_key
    if canon_key in v4_binding.truncated_canonical_codes:
        acc.truncated_keys.add((canon_system, code, "professional"))
        acc.truncated_keys.add((canon_system, code, "institutional"))
        return
    occurrence_pair = v4_binding.occurrences_by_canonical.get(canon_key)
    if occurrence_pair is None:
        return
    count_store = await _ensure_provider_counts(
        session, v4_binding=v4_binding, requested_pset_keys=occurrence_pair[0], caches=caches
    )
    eligible_atoms_by_pset = _collect_eligible_pset_atoms(
        occurrence_pair=occurrence_pair,
        count_store=count_store,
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
