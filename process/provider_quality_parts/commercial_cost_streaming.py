# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Bounded streaming provider-set cache and single-connection metadata helpers for plan cost builds."""

from __future__ import annotations

import re
from array import array
from collections import OrderedDict, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

MAX_CACHED_PROVIDER_SET_NPIS = 5_000_000
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


def _qualified(schema: str, table: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(schema) or not _SAFE_IDENT_RE.fullmatch(table):
        raise ValueError(f"Unsafe SQL identifier: {schema!r}.{table!r}")
    return f'"{schema}"."{table}"'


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
