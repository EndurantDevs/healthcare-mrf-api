# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded streaming caches, packed comparable atoms, and NumPy-accelerated NPI rate collectors."""

from __future__ import annotations

import re
from array import array
from collections import OrderedDict, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any

import numpy as np

from process.provider_quality_parts.commercial_cost_scoring import (
    ComparableRateAtom,
    coarse_bounds_for_billing_class,
)

MAX_CACHED_PROVIDER_SET_NPIS = 5_000_000
MAX_CACHED_GROUP_NPI_KEYS = 64_000_000
MAX_CACHED_PSET_GROUP_REFS = 32_000_000
_MAX_SINGLE_CACHED_GROUP_NPIS = 100_000
_COMPACT_PENDING_LIMIT = 2_000_000
_INITIAL_SLAB_CAPACITY = 4_096

_NPI_RATE_BITS = 29
_NPI_RATE_SHIFT = np.uint64(_NPI_RATE_BITS)
_NPI_RATE_MASK = np.uint64((1 << _NPI_RATE_BITS) - 1)
_MAX_PACKED_NPI = (1 << 34) - 1
_MAX_PACKED_RATE = (1 << _NPI_RATE_BITS) - 1

_GROUP_LEN_BITS = 25
_GROUP_LEN_MASK = (1 << _GROUP_LEN_BITS) - 1
_GROUP_OFFSET_SHIFT = _GROUP_LEN_BITS + 1
_PSET_LEN_BITS = 26
_PSET_LEN_MASK = (1 << _PSET_LEN_BITS) - 1

_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")

_BCLASS_TO_BIT = {"professional": 0, "institutional": 1}
_BIT_TO_BCLASS = ("professional", "institutional")
_NTYPE_TO_BIT = {"negotiated": 0, "fee schedule": 1}
_BIT_TO_NTYPE = ("negotiated", "fee schedule")
_POS_TO_BITS = {"office": 0, "facility_outpatient": 1, "outpatient": 2}
_BITS_TO_POS = ("office", "facility_outpatient", "outpatient")

_RATE_BITS = 30
_RATE_MASK = (1 << _RATE_BITS) - 1
_EXP_BITS = 22
_EXP_MASK = (1 << _EXP_BITS) - 1
_POS_SHIFT = _RATE_BITS + _EXP_BITS
_NTYPE_SHIFT = _POS_SHIFT + 2
_BCLASS_SHIFT = _NTYPE_SHIFT + 1


def _qualified(schema: str, table: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(schema) or not _SAFE_IDENT_RE.fullmatch(table):
        raise ValueError(f"Unsafe SQL identifier: {schema!r}.{table!r}")
    return f'"{schema}"."{table}"'


def pack_comparable_atom(atom: ComparableRateAtom) -> int:
    """Losslessly pack one validated ComparableRateAtom into a signed 64-bit integer."""
    bclass_bit = _BCLASS_TO_BIT[atom.billing_class]
    ntype_bit = _NTYPE_TO_BIT[atom.negotiated_type]
    pos_bits = _POS_TO_BITS[atom.pos_context]
    rate_cents = int(atom.rate_cents)
    exp_ordinal = atom.expiration_date.toordinal()
    if rate_cents <= 0 or rate_cents > _RATE_MASK:
        raise ValueError(f"Rate cents out of packed range: {rate_cents}")
    if exp_ordinal <= 0 or exp_ordinal > _EXP_MASK:
        raise ValueError(f"Expiration ordinal out of packed range: {exp_ordinal}")
    return (
        (bclass_bit << _BCLASS_SHIFT)
        | (ntype_bit << _NTYPE_SHIFT)
        | (pos_bits << _POS_SHIFT)
        | (exp_ordinal << _RATE_BITS)
        | rate_cents
    )


def unpack_comparable_atom(packed_atom: int) -> tuple[str, str, str, int, date]:
    """Unpack a packed 64-bit comparable atom back into (bclass, ntype, pos, cents, expiry)."""
    rate_cents = packed_atom & _RATE_MASK
    exp_ordinal = (packed_atom >> _RATE_BITS) & _EXP_MASK
    pos_bits = (packed_atom >> _POS_SHIFT) & 0x3
    ntype_bit = (packed_atom >> _NTYPE_SHIFT) & 0x1
    bclass_bit = (packed_atom >> _BCLASS_SHIFT) & 0x1
    return (
        _BIT_TO_BCLASS[bclass_bit],
        _BIT_TO_NTYPE[ntype_bit],
        _BITS_TO_POS[pos_bits],
        rate_cents,
        date.fromordinal(exp_ordinal),
    )


def packed_atom_dedupe_key(packed_atom: int) -> int:
    """Return packed atom identity stripping expiration bits so identical rate observations collapse."""
    return packed_atom & ~(_EXP_MASK << _RATE_BITS)


def packed_atom_expiry_ordinal(packed_atom: int) -> int:
    """Return the date ordinal stored inside a packed comparable atom."""
    return (packed_atom >> _RATE_BITS) & _EXP_MASK


class CompactNpiRateCollector:
    """NumPy-accelerated distinct-rate collector packing (npi:34b, rate_cents:29b) in uint64."""

    def __init__(self, billing_class: str) -> None:
        self._low_cents, self._high_cents = coarse_bounds_for_billing_class(billing_class)
        self._pending_chunks: list[np.ndarray] = []
        self._pending_len = 0
        self._sorted_chunks: list[np.ndarray] = []
        self._sorted_len = 0
        self._scalar_seen: set[int] | None = None

    @property
    def upper_bound_count(self) -> int:
        """Return an O(1) upper bound on total distinct (npi, rate_cents) pairs buffered."""
        scalar_len = len(self._scalar_seen) if self._scalar_seen is not None else 0
        return self._sorted_len + self._pending_len + scalar_len

    def add_rate(self, npi: int, rate_cents: int) -> int:
        """Record one scalar observation (legacy/test path) returning 1 iff newly distinct."""
        if rate_cents < self._low_cents or rate_cents > self._high_cents:
            return 0
        if npi <= 0 or npi > _MAX_PACKED_NPI:
            raise ValueError(f"NPI out of 34-bit packed range: {npi}")
        packed = (int(npi) << _NPI_RATE_BITS) | int(rate_cents)
        if self._scalar_seen is None:
            self._scalar_seen = set()
        if packed in self._scalar_seen:
            return 0
        self._scalar_seen.add(packed)
        return 1

    def add_npi_rate_batch(self, npis: np.ndarray, rate_cents: int) -> None:
        """Append one vectorized batch of positive NPIs for a single rate_cents value."""
        if rate_cents < self._low_cents or rate_cents > self._high_cents or npis.size == 0:
            return
        if rate_cents > _MAX_PACKED_RATE:
            raise ValueError(f"rate_cents out of 29-bit packed range: {rate_cents}")
        npi_u64 = np.asarray(npis, dtype=np.uint64)
        if bool(np.any(npi_u64 == 0)) or bool(np.any(npi_u64 > np.uint64(_MAX_PACKED_NPI))):
            raise ValueError("NPI array contains non-positive or >34-bit NPI")
        packed_batch = (npi_u64 << _NPI_RATE_SHIFT) | np.uint64(rate_cents)
        self._pending_chunks.append(packed_batch)
        self._pending_len += int(packed_batch.size)
        if self._pending_len >= _COMPACT_PENDING_LIMIT:
            self._compact_pending()

    def _compact_pending(self) -> None:
        if not self._pending_chunks:
            return
        combined = self._pending_chunks[0] if len(self._pending_chunks) == 1 else np.concatenate(self._pending_chunks)
        self._pending_chunks.clear()
        self._pending_len = 0
        deduped = np.unique(combined)
        self._sorted_chunks.append(deduped)
        self._sorted_len += int(deduped.size)
        self._merge_comparable_runs()

    def _merge_comparable_runs(self) -> None:
        """Size-tiered LSM merge so the largest run is not repeatedly re-sorted against small runs."""
        while (
            len(self._sorted_chunks) >= 2 and int(self._sorted_chunks[-2].size) <= int(self._sorted_chunks[-1].size) * 2
        ):
            newest = self._sorted_chunks.pop()
            older = self._sorted_chunks.pop()
            self._sorted_len -= int(newest.size) + int(older.size)
            merged = np.unique(np.concatenate((older, newest)))
            self._sorted_chunks.append(merged)
            self._sorted_len += int(merged.size)

    def _collect_unique_packed(self) -> np.ndarray:
        self._compact_pending()
        parts: list[np.ndarray] = list(self._sorted_chunks)
        if self._scalar_seen:
            parts.append(np.fromiter(self._scalar_seen, dtype=np.uint64, count=len(self._scalar_seen)))
        if not parts:
            return np.empty(0, dtype=np.uint64)
        if len(parts) == 1 and not self._scalar_seen:
            return parts[0]
        return np.unique(np.concatenate(parts))

    def distinct_count(self) -> int:
        """Compact all buffered observations and return exact distinct (npi, rate_cents) count."""
        unique_packed = self._collect_unique_packed()
        self._pending_chunks.clear()
        self._pending_len = 0
        self._scalar_seen = None
        if unique_packed.size == 0:
            self._sorted_chunks.clear()
            self._sorted_len = 0
            return 0
        self._sorted_chunks = [unique_packed]
        self._sorted_len = int(unique_packed.size)
        return self._sorted_len

    def clear(self) -> None:
        """Release all buffered chunks immediately."""
        self._pending_chunks.clear()
        self._pending_len = 0
        self._sorted_chunks.clear()
        self._sorted_len = 0
        self._scalar_seen = None

    def finalize_arrays(self) -> tuple[np.ndarray, np.ndarray]:
        """Compute exact half-up integer medians per NPI as (uint64 npis, uint32 medians) and clear state."""
        unique_packed = self._collect_unique_packed()
        self.clear()
        if unique_packed.size == 0:
            return np.empty(0, dtype=np.uint64), np.empty(0, dtype=np.uint32)
        npis = unique_packed >> _NPI_RATE_SHIFT
        rates = unique_packed & _NPI_RATE_MASK
        uniq_npis, starts, counts = np.unique(npis, return_index=True, return_counts=True)
        mid = starts + (counts >> 1)
        left = np.maximum(mid - 1, 0)
        even_medians = (rates[left] + rates[mid] + np.uint64(1)) >> np.uint64(1)
        medians = np.where((counts & 1) == 1, rates[mid], even_medians).astype(np.uint32)
        return uniq_npis, medians

    def finalize_medians(self) -> dict[int, int]:
        """Compute exact half-up integer medians as a Python dict (legacy/test wrapper)."""
        uniq_npis, medians = self.finalize_arrays()
        if uniq_npis.size == 0:
            return {}
        return dict(zip(uniq_npis.tolist(), medians.tolist(), strict=True))


class ProviderSetCache:
    """Strictly NPI-bounded LRU cache of compact array('q') provider sets scoped by binding."""

    def __init__(self, max_total_npis: int = MAX_CACHED_PROVIDER_SET_NPIS) -> None:
        self._max_total_npis = max(int(max_total_npis), 0)
        self._entries: OrderedDict[tuple[int, str], array] = OrderedDict()
        self._total_npis = 0

    @property
    def max_total_npis(self) -> int:
        """Return the hard upper bound on total cached NPI entries across all bindings."""
        return self._max_total_npis

    @property
    def total_npis(self) -> int:
        """Return the current total cached NPI entries across all bindings."""
        return self._total_npis

    def get(self, binding_ordinal: int, ps_id: str) -> array | None:
        """Fetch a cached provider-set array and mark it most-recently used."""
        key = (binding_ordinal, ps_id)
        cached = self._entries.get(key)
        if cached is not None:
            self._entries.move_to_end(key)
        return cached

    def put(self, binding_ordinal: int, ps_id: str, npis: array) -> None:
        """Insert a provider-set array only if it fits the hard cap, evicting LRU entries first."""
        entry_len = len(npis)
        key = (binding_ordinal, ps_id)
        existing = self._entries.pop(key, None)
        if existing is not None:
            self._total_npis -= len(existing)
        if entry_len > self._max_total_npis:
            return
        while self._entries and self._total_npis + entry_len > self._max_total_npis:
            _evicted_key, evicted_arr = self._entries.popitem(last=False)
            self._total_npis -= len(evicted_arr)
        self._entries[key] = npis
        self._total_npis += entry_len


class _Uint32Slab:
    """Append-only uint32 backing buffer with zero-copy NumPy slices and packed integer offsets."""

    __slots__ = ("buf", "index", "used", "weight")

    def __init__(self, initial_capacity: int = _INITIAL_SLAB_CAPACITY) -> None:
        self.buf = np.empty(max(initial_capacity, 16), dtype=np.uint32)
        self.index: dict[int, int] = {}
        self.used = 0
        self.weight = 0

    def append_values(self, values: np.ndarray) -> tuple[int, int]:
        """Append uint32 values into the flat slab and return (start_offset, element_count)."""
        count = int(values.size)
        if count == 0:
            return self.used, 0
        needed = self.used + count
        if needed > int(self.buf.size):
            new_cap = max(int(self.buf.size) * 2, needed)
            grown = np.empty(new_cap, dtype=np.uint32)
            grown[: self.used] = self.buf[: self.used]
            self.buf = grown
        start = self.used
        self.buf[start:needed] = values
        self.used = needed
        return start, count


class GroupNpiCache:
    """Flat-slab CSR cache mapping (schema, snapshot_key, group_key) to (uint32 slice, has_valid_npi)."""

    def __init__(
        self,
        max_total_keys: int = MAX_CACHED_GROUP_NPI_KEYS,
        *,
        max_single_group_keys: int = _MAX_SINGLE_CACHED_GROUP_NPIS,
    ) -> None:
        self._max_total_keys = max(int(max_total_keys), 0)
        self._max_single_group_keys = max(int(max_single_group_keys), 0)
        self._slabs: OrderedDict[tuple[str, int], _Uint32Slab] = OrderedDict()
        self._total_keys = 0

    @property
    def total_keys(self) -> int:
        """Return total cached uint32 key weight across all snapshots."""
        return self._total_keys

    def get(self, schema_name: str, snapshot_key: int, group_key: int) -> tuple[np.ndarray, bool] | None:
        """Return zero-copy (uint32 npi_keys slice, has_valid_npi) or None on cache miss."""
        snap_id = (schema_name, snapshot_key)
        slab = self._slabs.get(snap_id)
        if slab is None:
            return None
        packed = slab.index.get(group_key)
        if packed is None:
            return None
        self._slabs.move_to_end(snap_id)
        has_valid = bool(packed & 1)
        length = (packed >> 1) & _GROUP_LEN_MASK
        start = packed >> _GROUP_OFFSET_SHIFT
        return slab.buf[start : start + length], has_valid

    def _evict_for_weight(self, snap_id: tuple[str, int], entry_weight: int) -> None:
        while self._slabs and self._total_keys + entry_weight > self._max_total_keys:
            evict_id = next((sid for sid in self._slabs if sid != snap_id), snap_id)
            evicted_slab = self._slabs.pop(evict_id)
            self._total_keys -= evicted_slab.weight

    def put(
        self,
        schema_name: str,
        snapshot_key: int,
        group_key: int,
        npi_keys: Sequence[int] | np.ndarray,
        has_valid_npi: bool,
    ) -> None:
        """Insert one group's uint32 NPI keys into its snapshot CSR slab under the global budget."""
        arr = np.asarray(npi_keys, dtype=np.uint32)
        entry_len = int(arr.size)
        entry_weight = max(entry_len, 1)
        if (
            entry_weight > self._max_total_keys
            or entry_len > self._max_single_group_keys
            or entry_len > _GROUP_LEN_MASK
        ):
            return
        snap_id = (schema_name, snapshot_key)
        slab = self._slabs.get(snap_id)
        if slab is not None and group_key in slab.index:
            return
        if self._total_keys + entry_weight > self._max_total_keys:
            self._evict_for_weight(snap_id, entry_weight)
            slab = self._slabs.get(snap_id)
        if slab is None:
            slab = _Uint32Slab(min(_INITIAL_SLAB_CAPACITY, max(self._max_total_keys, 16)))
            self._slabs[snap_id] = slab
        else:
            self._slabs.move_to_end(snap_id)
        start, length = slab.append_values(arr)
        slab.index[group_key] = (start << _GROUP_OFFSET_SHIFT) | (length << 1) | (1 if has_valid_npi else 0)
        slab.weight += entry_weight
        self._total_keys += entry_weight


class PsetGroupCache:
    """Flat-slab CSR cache mapping (schema, snapshot_key, pset_key) to uint32 group-key slices."""

    def __init__(self, max_total_refs: int = MAX_CACHED_PSET_GROUP_REFS) -> None:
        self._max_total_refs = max(int(max_total_refs), 0)
        self._slabs: OrderedDict[tuple[str, int], _Uint32Slab] = OrderedDict()
        self._total_refs = 0

    @property
    def total_refs(self) -> int:
        """Return total cached provider-set-to-group integer reference weight."""
        return self._total_refs

    def get(self, schema_name: str, snapshot_key: int, pset_key: int) -> np.ndarray | None:
        """Return zero-copy uint32 group_keys slice or None on cache miss."""
        snap_id = (schema_name, snapshot_key)
        slab = self._slabs.get(snap_id)
        if slab is None:
            return None
        packed = slab.index.get(pset_key)
        if packed is None:
            return None
        self._slabs.move_to_end(snap_id)
        length = packed & _PSET_LEN_MASK
        start = packed >> _PSET_LEN_BITS
        return slab.buf[start : start + length]

    def _evict_for_weight(self, snap_id: tuple[str, int], entry_weight: int) -> None:
        while self._slabs and self._total_refs + entry_weight > self._max_total_refs:
            evict_id = next((sid for sid in self._slabs if sid != snap_id), snap_id)
            evicted_slab = self._slabs.pop(evict_id)
            self._total_refs -= evicted_slab.weight

    def put(
        self,
        schema_name: str,
        snapshot_key: int,
        pset_key: int,
        group_keys: Sequence[int] | np.ndarray,
    ) -> None:
        """Insert one provider set's uint32 group keys into its snapshot CSR slab under the global budget."""
        arr = np.asarray(group_keys, dtype=np.uint32)
        entry_len = int(arr.size)
        entry_weight = max(entry_len, 1)
        if entry_weight > self._max_total_refs or entry_len > _PSET_LEN_MASK:
            return
        snap_id = (schema_name, snapshot_key)
        slab = self._slabs.get(snap_id)
        if slab is not None and pset_key in slab.index:
            return
        if self._total_refs + entry_weight > self._max_total_refs:
            self._evict_for_weight(snap_id, entry_weight)
            slab = self._slabs.get(snap_id)
        if slab is None:
            slab = _Uint32Slab(min(_INITIAL_SLAB_CAPACITY, max(self._max_total_refs, 16)))
            self._slabs[snap_id] = slab
        else:
            self._slabs.move_to_end(snap_id)
        start, length = slab.append_values(arr)
        slab.index[pset_key] = (start << _PSET_LEN_BITS) | length
        slab.weight += entry_weight
        self._total_refs += entry_weight


@dataclass
class PreparedBinding:
    """Anchor-filtered binding metadata retained across the per-code streaming loop."""

    binding_ordinal: int
    serving_tables: Any
    ffs_rows_by_canonical: dict[tuple[str, str], list[tuple[str, str, list[dict[str, Any]]]]]
    oversized_pset_ids: set[str]


async def load_provider_metadata_on_driver(
    driver: Any,
    *,
    schema: str,
    npis: Sequence[int],
    anchor_year: int,
) -> tuple[dict[int, str], dict[int, list[tuple[str, float]]]]:
    """Load specialty keys and top-12 claims codes for one NPI batch using an existing asyncpg driver."""
    specialty_by_npi: dict[int, str] = {}
    claims_top12_by_npi: dict[int, list[tuple[str, float]]] = defaultdict(list)
    if not npis:
        return specialty_by_npi, claims_top12_by_npi
    npi_list = [int(npi) for npi in npis]
    spec_rows = await driver.fetch(
        f"""
        SELECT npi, cohort_specialty_key
        FROM {_qualified(schema, "pricing_provider_quality_score")}
        WHERE year = $1
          AND benchmark_mode = 'national'
          AND npi = ANY($2::bigint[])
          AND cohort_specialty_key IS NOT NULL
        """,
        int(anchor_year),
        npi_list,
    )
    for spec_row in spec_rows:
        specialty_by_npi[int(spec_row["npi"])] = str(spec_row["cohort_specialty_key"])

    claim_rows = await driver.fetch(
        f"""
        WITH ranked AS (
            SELECT npi,
                   UPPER(BTRIM(reported_code)) AS code,
                   SUM(total_allowed_amount) AS spend,
                   ROW_NUMBER() OVER (
                       PARTITION BY npi ORDER BY SUM(total_allowed_amount) DESC, UPPER(BTRIM(reported_code))
                   ) AS rn
            FROM {_qualified(schema, "pricing_provider_procedure")}
            WHERE year = $1
              AND npi = ANY($2::bigint[])
              AND reported_code IS NOT NULL
              AND total_allowed_amount > 0
            GROUP BY npi, UPPER(BTRIM(reported_code))
        )
        SELECT npi, code, spend
        FROM ranked
        WHERE rn <= 12
        ORDER BY npi, rn
        """,
        int(anchor_year),
        npi_list,
    )
    for claim_row in claim_rows:
        claims_top12_by_npi[int(claim_row["npi"])].append((str(claim_row["code"]), float(claim_row["spend"] or 1.0)))
    return specialty_by_npi, claims_top12_by_npi
