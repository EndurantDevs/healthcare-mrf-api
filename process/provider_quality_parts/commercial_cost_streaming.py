# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded streaming caches, packed comparable atoms, and compact NPI rate collectors."""

from __future__ import annotations

import re
from array import array
from collections import OrderedDict, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any

from process.provider_quality_parts.commercial_cost_scoring import (
    ComparableRateAtom,
    coarse_bounds_for_billing_class,
    integer_median,
)

MAX_CACHED_PROVIDER_SET_NPIS = 5_000_000
MAX_CACHED_GROUP_NPI_KEYS = 25_000_000
MAX_CACHED_PSET_GROUP_REFS = 4_000_000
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
    """Memory-compact distinct-rate collector per NPI equivalent to compute_distinct_npi_median."""

    def __init__(self, billing_class: str) -> None:
        self._low_cents, self._high_cents = coarse_bounds_for_billing_class(billing_class)
        self._first_rate_by_npi: dict[int, int] = {}
        self._multi_rates_by_npi: dict[int, set[int]] = {}

    def add_rate(self, npi: int, rate_cents: int) -> int:
        """Record one rate observation and return 1 when a new distinct valid (npi, rate) is stored."""
        if rate_cents < self._low_cents or rate_cents > self._high_cents:
            return 0
        existing_rate = self._first_rate_by_npi.get(npi)
        if existing_rate is None:
            self._first_rate_by_npi[npi] = rate_cents
            return 1
        if existing_rate == rate_cents:
            return 0
        multi_set = self._multi_rates_by_npi.get(npi)
        if multi_set is None:
            self._multi_rates_by_npi[npi] = {existing_rate, rate_cents}
            return 1
        if rate_cents in multi_set:
            return 0
        multi_set.add(rate_cents)
        return 1

    def finalize_medians(self) -> dict[int, int]:
        """Compute exact half-up integer medians across distinct valid rates per NPI."""
        medians_by_npi = dict(self._first_rate_by_npi)
        for npi, rate_set in self._multi_rates_by_npi.items():
            medians_by_npi[npi] = integer_median(sorted(rate_set))
        return medians_by_npi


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


class GroupNpiCache:
    """Strictly bounded LRU cache mapping (schema, snapshot_key, group_key) to (array('I'), has_valid_npi)."""

    def __init__(self, max_total_keys: int = MAX_CACHED_GROUP_NPI_KEYS) -> None:
        self._max_total_keys = max(int(max_total_keys), 0)
        self._entries: OrderedDict[tuple[str, int, int], tuple[array, bool]] = OrderedDict()
        self._total_keys = 0

    @property
    def total_keys(self) -> int:
        """Return the current total cached uint32 NPI keys across all snapshots."""
        return self._total_keys

    def get(self, schema_name: str, snapshot_key: int, group_key: int) -> tuple[array, bool] | None:
        """Fetch cached (npi_keys_array, has_valid_npi) and refresh LRU recency."""
        cache_key = (schema_name, snapshot_key, group_key)
        entry = self._entries.get(cache_key)
        if entry is not None:
            self._entries.move_to_end(cache_key)
        return entry

    def put(
        self,
        schema_name: str,
        snapshot_key: int,
        group_key: int,
        npi_keys: array,
        has_valid_npi: bool,
    ) -> None:
        """Insert one group NPI-key array under the hard member cap, charging empty entries at least 1."""
        entry_weight = max(len(npi_keys), 1)
        cache_key = (schema_name, snapshot_key, group_key)
        existing = self._entries.pop(cache_key, None)
        if existing is not None:
            self._total_keys -= max(len(existing[0]), 1)
        if entry_weight > self._max_total_keys:
            return
        while self._entries and self._total_keys + entry_weight > self._max_total_keys:
            _evicted_key, evicted_entry = self._entries.popitem(last=False)
            self._total_keys -= max(len(evicted_entry[0]), 1)
        self._entries[cache_key] = (npi_keys, has_valid_npi)
        self._total_keys += entry_weight


class PsetGroupCache:
    """Strictly bounded LRU cache mapping (schema, snapshot_key, pset_key) to group-key tuples."""

    def __init__(self, max_total_refs: int = MAX_CACHED_PSET_GROUP_REFS) -> None:
        self._max_total_refs = max(int(max_total_refs), 0)
        self._entries: OrderedDict[tuple[str, int, int], tuple[int, ...]] = OrderedDict()
        self._total_refs = 0

    @property
    def total_refs(self) -> int:
        """Return total cached provider-set-to-group integer references."""
        return self._total_refs

    def get(self, schema_name: str, snapshot_key: int, pset_key: int) -> tuple[int, ...] | None:
        """Fetch cached group keys for one provider set and refresh LRU recency."""
        cache_key = (schema_name, snapshot_key, pset_key)
        entry = self._entries.get(cache_key)
        if entry is not None:
            self._entries.move_to_end(cache_key)
        return entry

    def put(self, schema_name: str, snapshot_key: int, pset_key: int, group_keys: tuple[int, ...]) -> None:
        """Insert one provider set's group keys under the hard reference cap."""
        entry_len = max(len(group_keys), 1)
        cache_key = (schema_name, snapshot_key, pset_key)
        existing = self._entries.pop(cache_key, None)
        if existing is not None:
            self._total_refs -= max(len(existing), 1)
        if entry_len > self._max_total_refs:
            return
        while self._entries and self._total_refs + entry_len > self._max_total_refs:
            _evicted_key, evicted_groups = self._entries.popitem(last=False)
            self._total_refs -= max(len(evicted_groups), 1)
        self._entries[cache_key] = group_keys
        self._total_refs += entry_len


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
