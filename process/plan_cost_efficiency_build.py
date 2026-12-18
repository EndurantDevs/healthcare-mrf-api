# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Offline builder for immutable per-plan commercial PTG cost-efficiency generations."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import logging
import os
import re
import time
import uuid
from array import array
from collections import defaultdict
from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal
from typing import Any

import numpy as np
from sqlalchemy import text

from api import ptg2_serving as serving
from api.plan_pricing_projection_source import BindingProjection, binding_projection
from api.plan_release_serving import PlanReleaseServingSelection, PlanReleaseSnapshotBinding
from api.plan_release_serving_resolution import (
    PLAN_RELEASE_RESOLUTION_READY,
    resolve_plan_release_serving_resolution,
)
from api.provider_quality_commercial import GENERATION_TABLE, POINTER_TABLE
from db.connection import db
from process.provider_quality_parts.commercial_cost_ddl import (
    BENCHMARK_COLUMNS as _BENCHMARK_COLUMNS,
)
from process.provider_quality_parts.commercial_cost_ddl import (
    PROVIDER_COLUMNS as _PROVIDER_COLUMNS,
)
from process.provider_quality_parts.commercial_cost_ddl import (
    create_candidate_schema as _create_candidate_schema,
)
from process.provider_quality_parts.commercial_cost_ddl import (
    grant_candidate_readonly_access as _grant_candidate_readonly_access,
)
from process.provider_quality_parts.commercial_cost_ddl import (
    index_and_validate_candidate as _index_and_validate_candidate,
)
from process.provider_quality_parts.commercial_cost_scoring import (
    ANCHOR_CATALOG_VERSION,
    COMMERCIAL_MODEL_VERSION,
    MIN_DEFAULT_BASKET_CODES,
    MIN_DEFAULT_WEIGHT_COVERAGE,
    MIN_PEER_N,
    BenchmarkStratum,
    CommercialBasketInputs,
    aggregate_commercial_basket,
    canonical_cpt_hcpcs_system,
    compute_distinct_npi_median,
    effective_commercial_as_of_date,
    parse_comparable_commercial_atom,
    release_month_as_of_date,
    select_benchmark_stratum,
    select_benchmark_stratum_arrays,
)
from process.provider_quality_parts.commercial_cost_spill import (
    SPILL_BUCKET_COUNT,
    ShardedProviderRateSpill,
    group_bucket_records,
    read_quality_metadata_token,
    read_quality_metadata_token_on_session,
)
from process.provider_quality_parts.commercial_cost_streaming import (
    MAX_CACHED_PROVIDER_SET_NPIS,
    CompactNpiRateCollector,
    PreparedBinding,
    ProviderSetCache,
    load_provider_metadata_on_driver,
)
from process.provider_quality_parts.commercial_cost_v4_reader import (
    V4BuildLimits,
    V4SharedCaches,
    accumulate_v4_binding_code,
    enforce_code_expansion_cap,
    partition_v4_and_legacy_bindings,
)
from process.ptg_parts.ptg2_manifest_artifacts import ManifestReadLimitError

logger = logging.getLogger(__name__)

DEFAULT_MAX_ANCHOR_CODES = 800
MAX_CODE_OCCURRENCES = 65_536
MAX_PRICE_HYDRATION_ATOMS = 65_536
MAX_PROVIDER_SET_NPIS = 250_000
MAX_CODE_RATE_EXPANSIONS = 64_000_000
PROVIDER_SET_BATCH_SIZE = 20
COPY_BATCH_SIZE = 5_000
_MAX_SMALLINT_CODE_INDEX = 32_767
POINTER_LOCK_TIMEOUT = "500ms"
POINTER_LOCK_RETRIES = 5
POINTER_LOCK_RETRY_DELAY = 0.25

_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
_SAFE_GEN_SCHEMA_RE = re.compile(r"^plan_cost_gen_[0-9a-f]{16,32}$")
_SENTINEL_EXPIRY = date(9999, 12, 31)


@dataclass(frozen=True)
class AnchorCatalog:
    """Versioned Medicare anchor catalog and specialty top-12 spend weights."""

    anchor_year: int
    anchor_codes: tuple[str, ...]
    medicare_ref_cents: Mapping[str, int]
    national_spend: Mapping[str, float]
    specialty_top12: Mapping[str, tuple[tuple[str, float], ...]]
    global_core_top12: tuple[tuple[str, float], ...]
    metadata_token: tuple[Any, ...] | None = None


@dataclass(frozen=True)
class BuildConfig:
    """Configuration options for one plan commercial cost-efficiency build."""

    schema: str = "mrf"
    max_anchor_codes: int = DEFAULT_MAX_ANCHOR_CODES
    force_rebuild: bool = False
    as_of_date: date | None = None


@dataclass(frozen=True)
class GenerationBuildReceipt:
    """Public summary returned after building or reusing one plan cost generation."""

    plan_release_id: str
    serving_revision_id: str
    binding_set_digest: str
    generation_id: str
    generation_schema: str
    reused: bool
    benchmark_code_count: int
    eligible_benchmark_count: int
    provider_count: int
    build_seconds: float


@dataclass
class _HydrationAccumulator:
    """Mutable per-release rate accumulator across bindings and anchor codes."""

    rates_by_key: dict[tuple[str, str, str, str, str], dict[int, list[int]]]
    psets_by_key: dict[tuple[str, str, str, str, str], set[tuple[int, str]]]
    expiry_by_key: dict[tuple[str, str, str, str, str], date] | None = None
    truncated_keys: set[tuple[str, str, str]] | None = None
    collectors_by_key: dict[tuple[str, str, str, str, str], CompactNpiRateCollector] | None = None
    expansion_count: int = 0
    cleared_expansion_count: int = 0

    def __post_init__(self) -> None:
        if self.expiry_by_key is None:
            self.expiry_by_key = {}
        if self.truncated_keys is None:
            self.truncated_keys = set()
        if self.collectors_by_key is None:
            self.collectors_by_key = {}


def _default_schema() -> str:
    runtime = os.environ.get("HLTHPRT_DB_SCHEMA")
    legacy = os.environ.get("DB_SCHEMA")
    if runtime and legacy and runtime != legacy:
        raise RuntimeError("DB_SCHEMA and HLTHPRT_DB_SCHEMA must match")
    resolved = runtime or legacy or "mrf"
    if not _SAFE_IDENT_RE.fullmatch(resolved):
        raise ValueError(f"Unsafe schema identifier: {resolved!r}")
    return resolved


def _quote(identifier: str) -> str:
    if not _SAFE_IDENT_RE.fullmatch(identifier):
        raise ValueError(f"Unsafe SQL identifier: {identifier!r}")
    return f'"{identifier}"'


def _qualified(schema: str, table: str) -> str:
    return f"{_quote(schema)}.{_quote(table)}"


def _cents_decimal(cents: int | None) -> Decimal | None:
    if cents is None:
        return None
    return (Decimal(int(cents)) / Decimal(100)).quantize(Decimal("0.01"))


def _is_lock_timeout_error(error: BaseException) -> bool:
    for candidate in (error, getattr(error, "orig", None), getattr(error, "__cause__", None)):
        if candidate is None:
            continue
        pgcode = getattr(candidate, "pgcode", None) or getattr(candidate, "sqlstate", None)
        if pgcode == "55P03":
            return True
    return "lock timeout" in str(error).lower()


async def _load_procedure_reference_tables(
    session: Any,
    schema: str,
) -> tuple[dict[str, int], dict[str, float], list[tuple[str, float, int]]]:
    """Load Medicare Part B reference fees and volume-ordered global procedure rows."""
    proc_rows = (
        (
            await session.execute(
                text(
                    f"""
                SELECT UPPER(BTRIM(reported_code)) AS code,
                       avg_standardized_amount,
                       COALESCE(total_allowed_amount, 0.0) AS spend,
                       COALESCE(provider_count, 0) AS provider_count
                FROM {_qualified(schema, "pricing_procedure")}
                WHERE reported_code IS NOT NULL
                  AND BTRIM(reported_code) <> ''
                  AND avg_standardized_amount > 0
                ORDER BY COALESCE(total_services, 0) DESC, reported_code
                """
                )
            )
        )
        .mappings()
        .all()
    )

    medicare_ref_cents_by_code: dict[str, int] = {}
    national_spend_by_code: dict[str, float] = {}
    global_ordered_codes: list[tuple[str, float, int]] = []
    for proc_row in proc_rows:
        code = str(proc_row["code"])
        cents = int(round(Decimal(str(proc_row["avg_standardized_amount"])) * 100))
        if cents <= 0:
            continue
        medicare_ref_cents_by_code[code] = cents
        spend_val = max(float(proc_row["spend"] or 0.0), 1.0)
        national_spend_by_code[code] = spend_val
        global_ordered_codes.append((code, spend_val, int(proc_row["provider_count"] or 0)))
    return medicare_ref_cents_by_code, national_spend_by_code, global_ordered_codes


async def _load_specialty_top12_rows(session: Any, schema: str, anchor_year: int) -> list[Mapping[str, Any]]:
    """Load top-12 Medicare spend procedure codes per cohort specialty."""
    return list(
        (
            await session.execute(
                text(
                    f"""
                    WITH spec_codes AS (
                        SELECT s.cohort_specialty_key,
                               UPPER(BTRIM(p.reported_code)) AS code,
                               SUM(p.total_allowed_amount) AS spend,
                               COUNT(DISTINCT p.npi) AS provs
                        FROM {_qualified(schema, "pricing_provider_procedure")} AS p
                        JOIN {_qualified(schema, "pricing_provider_quality_score")} AS s
                          ON s.npi = p.npi
                         AND s.year = p.year
                         AND s.benchmark_mode = 'national'
                        WHERE p.year = :anchor_year
                          AND p.reported_code IS NOT NULL
                          AND p.total_allowed_amount > 0
                          AND s.cohort_specialty_key IS NOT NULL
                          AND s.cohort_specialty_key <> ''
                        GROUP BY s.cohort_specialty_key, UPPER(BTRIM(p.reported_code))
                        HAVING COUNT(DISTINCT p.npi) >= 30
                    ),
                    ranked AS (
                        SELECT cohort_specialty_key, code, spend,
                               ROW_NUMBER() OVER (PARTITION BY cohort_specialty_key ORDER BY spend DESC, code) AS rn
                        FROM spec_codes
                    )
                    SELECT cohort_specialty_key, code, spend
                    FROM ranked
                    WHERE rn <= 12
                    ORDER BY cohort_specialty_key, rn
                    """
                ),
                {"anchor_year": anchor_year},
            )
        )
        .mappings()
        .all()
    )


async def load_anchor_catalog(
    session: Any,
    *,
    schema: str,
    max_anchor_codes: int = DEFAULT_MAX_ANCHOR_CODES,
) -> AnchorCatalog:
    """Load Medicare anchor codes (specialty top-12 union + global core) and reference fees."""
    year_result = await session.execute(
        text(f"SELECT COALESCE(MAX(year), 2024) FROM {_qualified(schema, 'pricing_provider_quality_score')}")
    )
    anchor_year = int(year_result.scalar() or 2024)
    medicare_ref_cents_by_code, national_spend_by_code, global_ordered_codes = await _load_procedure_reference_tables(
        session, schema
    )
    spec_rows = await _load_specialty_top12_rows(session, schema, anchor_year)

    specialty_buckets: dict[str, list[tuple[str, float]]] = defaultdict(list)
    selected_codes: list[str] = []
    seen_codes: set[str] = set()
    for spec_row in spec_rows:
        code = str(spec_row["code"])
        if code not in medicare_ref_cents_by_code:
            continue
        specialty_buckets[str(spec_row["cohort_specialty_key"])].append((code, float(spec_row["spend"] or 1.0)))
        if code not in seen_codes:
            seen_codes.add(code)
            selected_codes.append(code)

    for code, _spend, prov_cnt in global_ordered_codes:
        if len(selected_codes) >= max_anchor_codes:
            break
        if prov_cnt >= 500 and code not in seen_codes:
            seen_codes.add(code)
            selected_codes.append(code)

    global_core_top12_codes = tuple((code, spend) for code, spend, _ in global_ordered_codes[:12])
    return AnchorCatalog(
        anchor_year=anchor_year,
        anchor_codes=tuple(selected_codes),
        medicare_ref_cents=medicare_ref_cents_by_code,
        national_spend=national_spend_by_code,
        specialty_top12={spec: tuple(code_weights) for spec, code_weights in specialty_buckets.items()},
        global_core_top12=global_core_top12_codes,
    )


async def _hydrate_price_keys_bounded(
    session: Any,
    serving_tables: Any,
    price_keys: Sequence[int],
) -> tuple[dict[int, list[dict[str, Any]]], bool]:
    """Hydrate PTG2 v3 price atoms with adaptive splitting; report any dropped oversized keys."""
    if not price_keys:
        return {}, False
    hydrated_by_key: dict[int, list[dict[str, Any]]] = {}
    has_dropped_key = False
    pending_batches: list[tuple[int, ...]] = [tuple(sorted(set(price_keys)))]
    while pending_batches:
        batch = pending_batches.pop()
        try:
            chunk = await serving._version_three_bounded_prices_by_key(
                session,
                serving_tables,
                batch,
                maximum_atom_count=MAX_PRICE_HYDRATION_ATOMS,
            )
            hydrated_by_key.update(chunk)
        except ManifestReadLimitError:
            if len(batch) <= 1:
                has_dropped_key = True
                continue
            mid = len(batch) // 2
            pending_batches.append(batch[mid:])
            pending_batches.append(batch[:mid])
    return hydrated_by_key, has_dropped_key


async def _fetch_provider_set_batch(
    session: Any,
    serving_tables: Any,
    *,
    binding_ordinal: int,
    batch_pset_ids: Sequence[str],
    cache: ProviderSetCache,
    oversized_ids: set[str],
) -> dict[str, array]:
    """Hydrate one bounded batch of provider sets, returning direct array('q') entries without pinning."""
    resolved_by_id: dict[str, array] = {}
    missing_ids: list[str] = []
    for ps_id in batch_pset_ids:
        if ps_id in oversized_ids:
            continue
        cached = cache.get(binding_ordinal, ps_id)
        if cached is not None:
            resolved_by_id[ps_id] = cached
        else:
            missing_ids.append(ps_id)
    if not missing_ids:
        return resolved_by_id
    meta = await serving._provider_set_metadata_for_ids(session, serving_tables, tuple(missing_ids))
    eligible_ids: list[str] = []
    for ps_id in missing_ids:
        entry = meta.get(ps_id)
        if entry is None:
            raise RuntimeError(f"Missing PTG2 provider-set metadata for {ps_id!r} in binding {binding_ordinal}")
        if int(entry.provider_count) > MAX_PROVIDER_SET_NPIS:
            oversized_ids.add(ps_id)
        elif int(entry.provider_count) > 0:
            eligible_ids.append(ps_id)
        else:
            empty_arr = array("q")
            resolved_by_id[ps_id] = empty_arr
            cache.put(binding_ordinal, ps_id, empty_arr)
    if not eligible_ids:
        return resolved_by_id
    max_count = max(int(meta[ps_id].provider_count) for ps_id in eligible_ids)
    fetched_by_set = await serving._provider_npis_for_sets(
        session,
        serving_tables,
        tuple(eligible_ids),
        limit_per_set=max_count + 1,
        use_prefix_cache=False,
        use_hot_prefixes=False,
    )
    for ps_id in eligible_ids:
        npi_arr = array("q", (int(npi) for npi in (fetched_by_set.get(ps_id) or ()) if int(npi) > 0))
        resolved_by_id[ps_id] = npi_arr
        cache.put(binding_ordinal, ps_id, npi_arr)
    return resolved_by_id


def _extract_comparable_rows(
    serving_rows: Sequence[Mapping[str, Any]],
    prices_by_key: Mapping[int, Sequence[Mapping[str, Any]]],
    rates_as_of: date,
) -> dict[str, list[Any]]:
    """Filter raw hydrated PTG2 rows to comparable fixed-dollar rate atoms grouped by provider set."""
    atoms_by_pset: dict[str, list[Any]] = defaultdict(list)
    for serving_row in serving_rows:
        pkey = serving_row.get("price_key")
        ps_id = serving._ptg2_manifest_id(serving_row.get("provider_set_global_id_128"))
        if pkey is None or not ps_id:
            continue
        parsed_atoms = [
            parsed
            for atom in (prices_by_key.get(int(pkey)) or ())
            if (
                parsed := parse_comparable_commercial_atom(
                    atom,
                    arrangement=serving_row.get("negotiation_arrangement") or "ffs",
                    rates_as_of=rates_as_of,
                )
            )
            is not None
        ]
        if parsed_atoms:
            atoms_by_pset[ps_id].extend(parsed_atoms)
    return dict(atoms_by_pset)


def _dedupe_pset_atoms(parsed_atoms: Sequence[Any]) -> list[tuple[str, str, str, int, date]]:
    """Collapse duplicate (billing_class, negotiated_type, pos_context, rate_cents) atoms before NPI expansion."""
    earliest_by_key: dict[tuple[str, str, str, int], date] = {}
    for atom in parsed_atoms:
        dedupe_key = (atom.billing_class, atom.negotiated_type, atom.pos_context, int(atom.rate_cents))
        prev_exp = earliest_by_key.get(dedupe_key)
        if prev_exp is None or atom.expiration_date < prev_exp:
            earliest_by_key[dedupe_key] = atom.expiration_date
    return [(bclass, ntype, pos, cents, exp) for (bclass, ntype, pos, cents), exp in earliest_by_key.items()]


def _record_pset_atoms(
    *,
    canon_system: str,
    code: str,
    binding_ordinal: int,
    ps_id: str,
    parsed_atoms: Sequence[Any],
    npis: array,
    acc: _HydrationAccumulator,
) -> None:
    """Record deduplicated atom cents via CompactNpiRateCollector under unified V4+legacy caps."""
    assert acc.expiry_by_key is not None and acc.truncated_keys is not None and acc.collectors_by_key is not None
    if not len(npis):
        return
    raw_npis = np.asarray(npis, dtype=np.int64)
    positive_npis = raw_npis[raw_npis > 0].astype(np.uint64)
    if positive_npis.size == 0:
        return
    for bclass, ntype, pos, rate_cents, exp_date in _dedupe_pset_atoms(parsed_atoms):
        if (canon_system, code, bclass) in acc.truncated_keys:
            continue
        key = (canon_system, code, bclass, ntype, pos)
        collector = acc.collectors_by_key.get(key)
        if collector is None:
            collector = CompactNpiRateCollector(bclass)
            acc.collectors_by_key[key] = collector
        collector.add_npi_rate_batch(positive_npis, rate_cents)
        enforce_code_expansion_cap(
            canon_system=canon_system,
            code=code,
            acc=acc,
            max_code_rate_expansions=MAX_CODE_RATE_EXPANSIONS,
        )
        if (canon_system, code, bclass) in acc.truncated_keys:
            continue
        if exp_date != _SENTINEL_EXPIRY:
            prev_exp = acc.expiry_by_key.get(key)
            if prev_exp is None or exp_date < prev_exp:
                acc.expiry_by_key[key] = exp_date
        acc.psets_by_key[key].add((binding_ordinal, ps_id))


def _mark_code_truncated(acc: _HydrationAccumulator, canon_system: str, code: str) -> None:
    assert acc.truncated_keys is not None
    acc.truncated_keys.add((canon_system, code, "professional"))
    acc.truncated_keys.add((canon_system, code, "institutional"))


async def _consume_pset_batches(
    session: Any,
    *,
    pb: PreparedBinding,
    canon_system: str,
    code: str,
    atoms_by_pset: Mapping[str, Sequence[Any]],
    provider_set_cache: ProviderSetCache,
    acc: _HydrationAccumulator,
) -> None:
    """Hydrate and immediately consume provider sets in bounded batches without holding pinned cache memory."""
    assert acc.truncated_keys is not None
    ordered_psets = sorted(atoms_by_pset)
    for offset in range(0, len(ordered_psets), PROVIDER_SET_BATCH_SIZE):
        batch_ids = [
            ps_id
            for ps_id in ordered_psets[offset : offset + PROVIDER_SET_BATCH_SIZE]
            if any((canon_system, code, atom.billing_class) not in acc.truncated_keys for atom in atoms_by_pset[ps_id])
        ]
        if not batch_ids:
            continue
        resolved_by_id = await _fetch_provider_set_batch(
            session,
            pb.serving_tables,
            binding_ordinal=pb.binding_ordinal,
            batch_pset_ids=batch_ids,
            cache=provider_set_cache,
            oversized_ids=pb.oversized_pset_ids,
        )
        for ps_id in batch_ids:
            parsed_atoms = atoms_by_pset[ps_id]
            if ps_id in pb.oversized_pset_ids:
                for atom in parsed_atoms:
                    acc.truncated_keys.add((canon_system, code, atom.billing_class))
                continue
            npis = resolved_by_id.get(ps_id)
            if npis is None:
                raise RuntimeError(f"Missing hydrated provider set {ps_id!r} for binding {pb.binding_ordinal}")
            _record_pset_atoms(
                canon_system=canon_system,
                code=code,
                binding_ordinal=pb.binding_ordinal,
                ps_id=ps_id,
                parsed_atoms=parsed_atoms,
                npis=npis,
                acc=acc,
            )


async def _accumulate_binding_code_rows(
    session: Any,
    *,
    pb: PreparedBinding,
    code_identity: tuple[str, str],
    ffs_rows: Sequence[Mapping[str, Any]],
    rates_as_of: date,
    provider_set_cache: ProviderSetCache,
    acc: _HydrationAccumulator,
) -> None:
    """Hydrate comparable FFS atoms and consume bounded provider-set batches for one binding code."""
    raw_system, code = code_identity
    canon_system = canonical_cpt_hcpcs_system(code, raw_system)
    declared = serving._declared_geo_rate_count(ffs_rows) if ffs_rows else 0
    if declared <= 0:
        return
    if declared > MAX_CODE_OCCURRENCES:
        _mark_code_truncated(acc, canon_system, code)
        return
    serving_rows = await serving._merge_manifest_code_variant_rows(
        session,
        pb.serving_tables,
        code_rows=ffs_rows,
        provider_set_keys=None,
        source_trace_set_hash=None,
        network_names=pb.serving_tables.network_names or [],
        limit=MAX_CODE_OCCURRENCES + 1,
        offset=0,
    )
    if not serving_rows:
        return
    if len(serving_rows) > MAX_CODE_OCCURRENCES:
        _mark_code_truncated(acc, canon_system, code)
        return
    price_keys = [int(srow["price_key"]) for srow in serving_rows if srow.get("price_key") is not None]
    prices_by_key, has_dropped_key = await _hydrate_price_keys_bounded(session, pb.serving_tables, price_keys)
    if has_dropped_key:
        _mark_code_truncated(acc, canon_system, code)
    atoms_by_pset = _extract_comparable_rows(serving_rows, prices_by_key, rates_as_of)
    if not atoms_by_pset:
        return
    await _consume_pset_batches(
        session,
        pb=pb,
        canon_system=canon_system,
        code=code,
        atoms_by_pset=atoms_by_pset,
        provider_set_cache=provider_set_cache,
        acc=acc,
    )


def _binding_dict(binding: PlanReleaseSnapshotBinding) -> dict[str, Any]:
    return {
        "ordinal": binding.binding_ordinal,
        "binding_ordinal": binding.binding_ordinal,
        "snapshot_id": binding.snapshot_id,
        "source_key": binding.source_key,
        "plan_id": binding.plan_id,
        "market_type": binding.plan_market_type,
        "plan_market_type": binding.plan_market_type,
        "role": binding.role,
    }


def _matching_code_identities(
    bp: BindingProjection,
    anchor_code_set: set[str],
) -> list[tuple[str, str]]:
    identities: list[tuple[str, str]] = []
    for code_system, code in bp.code_rows_by_identity:
        if code_system in {"CPT", "HCPCS"} and code in anchor_code_set:
            identities.append((code_system, code))
    identities.sort()
    return identities


async def _prepare_release_bindings(
    session: Any,
    *,
    selection: PlanReleaseServingSelection,
    anchor_code_set: set[str],
) -> list[PreparedBinding]:
    """Load each binding projection once and immediately prune to anchor FFS code rows."""
    prepared_bindings: list[PreparedBinding] = []
    for binding in selection.in_network_bindings:
        bp = await binding_projection(session, _binding_dict(binding))
        ffs_by_canon: dict[tuple[str, str], list[tuple[str, str, list[dict[str, Any]]]]] = defaultdict(list)
        for raw_system, code in _matching_code_identities(bp, anchor_code_set):
            code_rows = bp.code_rows_by_identity.get((raw_system, code)) or ()
            ffs_rows = [
                dict(code_row)
                for code_row in code_rows
                if str(code_row.get("negotiation_arrangement") or "").strip().lower() == "ffs"
            ]
            if not ffs_rows:
                continue
            canon_key = (canonical_cpt_hcpcs_system(code, raw_system), code)
            ffs_by_canon[canon_key].append((raw_system, code, ffs_rows))
        prepared_bindings.append(
            PreparedBinding(
                binding_ordinal=binding.binding_ordinal,
                serving_tables=bp.serving_tables,
                ffs_rows_by_canonical=dict(ffs_by_canon),
                oversized_pset_ids=set(),
            )
        )
    return prepared_bindings


def _resolve_stratum_medians(
    collector: CompactNpiRateCollector | None,
    raw_npi_map: Mapping[int, Sequence[int]] | None,
    bclass: str,
) -> dict[int, int]:
    if collector is not None:
        for npi, rates in (raw_npi_map or {}).items():
            for rate_cents in rates:
                collector.add_rate(npi, rate_cents)
        return collector.finalize_medians()
    return {
        npi: med_cents
        for npi, rates in (raw_npi_map or {}).items()
        if (med_cents := compute_distinct_npi_median(rates, billing_class=bclass)) is not None
    }


def _collect_stratum_medians(
    acc: _HydrationAccumulator,
    code_system: str,
    code: str,
    bclass: str,
) -> tuple[dict[tuple[str, str], dict[int, int]], dict[tuple[str, str], int]]:
    medians_by_stratum: dict[tuple[str, str], dict[int, int]] = {}
    psets_by_stratum: dict[tuple[str, str], int] = {}
    collectors_by_key = acc.collectors_by_key or {}
    matching_keys = {
        key
        for key in (*acc.rates_by_key.keys(), *collectors_by_key.keys())
        if key[0] == code_system and key[1] == code and key[2] == bclass
    }
    for key in sorted(matching_keys):
        distinct_by_npi = _resolve_stratum_medians(collectors_by_key.get(key), acc.rates_by_key.get(key), bclass)
        if distinct_by_npi:
            stratum_key = (key[3], key[4])
            medians_by_stratum[stratum_key] = distinct_by_npi
            psets_by_stratum[stratum_key] = len(acc.psets_by_key.get(key) or ())
    return medians_by_stratum, psets_by_stratum


def _finalize_canonical_code(
    acc: _HydrationAccumulator,
    *,
    code_system: str,
    code: str,
    catalog: AnchorCatalog,
    next_code_index: int,
) -> tuple[list[tuple[int, BenchmarkStratum]], date | None]:
    """Select institutional/professional strata for one canonical code in deterministic order."""
    strata_list: list[tuple[int, BenchmarkStratum]] = []
    earliest_expiry: date | None = None
    truncated_set = acc.truncated_keys or set()
    expiry_map = acc.expiry_by_key or {}
    collectors_by_key = acc.collectors_by_key or {}
    present_classes = sorted(
        {
            bclass
            for cs, raw_code, bclass, _, _ in (*acc.rates_by_key.keys(), *collectors_by_key.keys())
            if cs == code_system and raw_code == code
        }
    )
    for bclass in present_classes:
        medians_by_stratum, psets_by_stratum = _collect_stratum_medians(acc, code_system, code, bclass)
        stratum = select_benchmark_stratum(
            code_system=code_system,
            code=code,
            billing_class=bclass,
            npi_medians_by_type=medians_by_stratum,
            provider_sets_by_type=psets_by_stratum,
            medicare_ref_cents=catalog.medicare_ref_cents.get(code),
            force_ineligible=(code_system, code, bclass) in truncated_set,
        )
        if stratum is None:
            continue
        code_index = next_code_index + len(strata_list)
        if code_index > _MAX_SMALLINT_CODE_INDEX:
            raise ValueError(f"Benchmark code_index {code_index} exceeds smallint limit")
        strata_list.append((code_index, stratum))
        if stratum.is_eligible:
            exp_date = expiry_map.get(
                (code_system, code, bclass, stratum.negotiated_type_used, stratum.pos_context_used)
            )
            if exp_date is not None and (earliest_expiry is None or exp_date < earliest_expiry):
                earliest_expiry = exp_date
    return strata_list, earliest_expiry


def _resolve_stratum_arrays_from_acc(
    acc: _HydrationAccumulator,
    *,
    code_system: str,
    code: str,
    bclass: str,
    stratum_key: tuple[str, str],
) -> tuple[np.ndarray, np.ndarray] | None:
    full_key = (code_system, code, bclass, stratum_key[0], stratum_key[1])
    collector = (acc.collectors_by_key or {}).pop(full_key, None)
    raw_npi_map = acc.rates_by_key.pop(full_key, None)
    if collector is not None:
        for npi, rates in (raw_npi_map or {}).items():
            for rate_cents in rates:
                collector.add_rate(npi, rate_cents)
        return collector.finalize_arrays()
    if not raw_npi_map:
        return None
    medians_by_npi = _resolve_stratum_medians(None, raw_npi_map, bclass)
    if not medians_by_npi:
        return None
    return (
        np.fromiter(medians_by_npi.keys(), dtype=np.uint64, count=len(medians_by_npi)),
        np.fromiter(medians_by_npi.values(), dtype=np.uint32, count=len(medians_by_npi)),
    )


def _clear_class_collectors(
    collectors_by_key: dict[tuple[str, str, str, str, str], CompactNpiRateCollector],
    *,
    code_system: str,
    code: str,
    bclass: str,
) -> None:
    leftover_keys = [
        key for key in list(collectors_by_key) if key[0] == code_system and key[1] == code and key[2] == bclass
    ]
    for leftover_key in leftover_keys:
        collectors_by_key.pop(leftover_key).clear()


def _finalize_single_class_into_spill(
    acc: _HydrationAccumulator,
    *,
    code_system: str,
    code: str,
    bclass: str,
    catalog: AnchorCatalog,
    strata_list: list[tuple[int, BenchmarkStratum]],
    spill: ShardedProviderRateSpill,
) -> date | None:
    collectors_by_key = acc.collectors_by_key or {}
    psets_by_stratum = {
        (key[3], key[4]): len(acc.psets_by_key.get(key) or ())
        for key in (*acc.rates_by_key.keys(), *collectors_by_key.keys())
        if key[0] == code_system and key[1] == code and key[2] == bclass
    }
    stratum, win_npis, win_rates = select_benchmark_stratum_arrays(
        code_system=code_system,
        code=code,
        billing_class=bclass,
        resolve_stratum_arrays=lambda sk: _resolve_stratum_arrays_from_acc(
            acc, code_system=code_system, code=code, bclass=bclass, stratum_key=sk
        ),
        provider_sets_by_type=psets_by_stratum,
        medicare_ref_cents=catalog.medicare_ref_cents.get(code),
        force_ineligible=(code_system, code, bclass) in (acc.truncated_keys or set()),
    )
    _clear_class_collectors(collectors_by_key, code_system=code_system, code=code, bclass=bclass)
    if stratum is None:
        return None
    code_index = len(strata_list)
    if code_index > _MAX_SMALLINT_CODE_INDEX:
        raise ValueError(f"Benchmark code_index {code_index} exceeds smallint limit")
    spill.append_code_arrays(code_index=code_index, billing_class=bclass, npis=win_npis, rate_cents=win_rates)
    strata_list.append((code_index, stratum))
    if not stratum.is_eligible:
        return None
    return (acc.expiry_by_key or {}).get(
        (code_system, code, bclass, stratum.negotiated_type_used, stratum.pos_context_used)
    )


def _finalize_canonical_code_into_spill(
    acc: _HydrationAccumulator,
    *,
    code_system: str,
    code: str,
    catalog: AnchorCatalog,
    strata_list: list[tuple[int, BenchmarkStratum]],
    spill: ShardedProviderRateSpill,
) -> date | None:
    """Select institutional/professional strata directly from NumPy arrays and spill winning rates."""
    earliest_expiry: date | None = None
    collectors_by_key = acc.collectors_by_key or {}
    present_classes = sorted(
        {
            bclass
            for cs, raw_code, bclass, _, _ in (*acc.rates_by_key.keys(), *collectors_by_key.keys())
            if cs == code_system and raw_code == code
        }
    )
    for bclass in present_classes:
        exp_date = _finalize_single_class_into_spill(
            acc,
            code_system=code_system,
            code=code,
            bclass=bclass,
            catalog=catalog,
            strata_list=strata_list,
            spill=spill,
        )
        if exp_date is not None and (earliest_expiry is None or exp_date < earliest_expiry):
            earliest_expiry = exp_date
    return earliest_expiry


async def _hydrate_canonical_code_across_bindings(
    session: Any,
    *,
    canon_key: tuple[str, str],
    v4_payloads: Sequence[Any],
    legacy_bindings: Sequence[PreparedBinding],
    v4_caches: V4SharedCaches,
    pset_cache: ProviderSetCache,
    rates_as_of: date,
) -> _HydrationAccumulator:
    single_acc = _HydrationAccumulator(
        rates_by_key=defaultdict(lambda: defaultdict(list)),
        psets_by_key=defaultdict(set),
    )
    for v4_binding in v4_payloads:
        await accumulate_v4_binding_code(
            session, v4_binding=v4_binding, canon_key=canon_key, caches=v4_caches, acc=single_acc
        )
    for pb in legacy_bindings:
        for raw_system, raw_code, ffs_rows in pb.ffs_rows_by_canonical.get(canon_key, ()):
            await _accumulate_binding_code_rows(
                session,
                pb=pb,
                code_identity=(raw_system, raw_code),
                ffs_rows=ffs_rows,
                rates_as_of=rates_as_of,
                provider_set_cache=pset_cache,
                acc=single_acc,
            )
    return single_acc


async def _release_read_transaction(session: Any, *, enabled: bool) -> None:
    if not enabled:
        return
    rollback_fn = getattr(session, "rollback", None)
    if callable(rollback_fn):
        await rollback_fn()


@dataclass(frozen=True)
class _CodeStreamLoopOptions:
    catalog: AnchorCatalog
    rates_as_of: date
    max_cached_provider_set_npis: int
    should_release_tx: bool


async def _stream_all_canonical_codes_into_spill(
    session: Any,
    *,
    canonical_keys: Sequence[tuple[str, str]],
    v4_payloads: Sequence[Any],
    legacy_bindings: Sequence[PreparedBinding],
    options: _CodeStreamLoopOptions,
    spill: ShardedProviderRateSpill,
) -> tuple[list[tuple[int, BenchmarkStratum]], date | None]:
    v4_caches = V4SharedCaches(
        limits=V4BuildLimits(MAX_CODE_OCCURRENCES, MAX_PROVIDER_SET_NPIS, MAX_CODE_RATE_EXPANSIONS)
    )
    pset_cache = ProviderSetCache(max_total_npis=options.max_cached_provider_set_npis)
    strata_list: list[tuple[int, BenchmarkStratum]] = []
    earliest_eligible_expiry: date | None = None
    for code_idx, (canon_system, code) in enumerate(canonical_keys, start=1):
        single_acc = await _hydrate_canonical_code_across_bindings(
            session,
            canon_key=(canon_system, code),
            v4_payloads=v4_payloads,
            legacy_bindings=legacy_bindings,
            v4_caches=v4_caches,
            pset_cache=pset_cache,
            rates_as_of=options.rates_as_of,
        )
        code_expiry = _finalize_canonical_code_into_spill(
            single_acc,
            code_system=canon_system,
            code=code,
            catalog=options.catalog,
            strata_list=strata_list,
            spill=spill,
        )
        if code_expiry is not None and (earliest_eligible_expiry is None or code_expiry < earliest_eligible_expiry):
            earliest_eligible_expiry = code_expiry
        if code_idx % 32 == 0:
            await _release_read_transaction(session, enabled=options.should_release_tx)
    return strata_list, earliest_eligible_expiry


async def _stream_benchmarks_and_provider_rates(
    session: Any,
    *,
    selection: PlanReleaseServingSelection,
    catalog: AnchorCatalog,
    rates_as_of: date,
    max_cached_provider_set_npis: int = MAX_CACHED_PROVIDER_SET_NPIS,
    session_factory: Any = None,
    spill_bucket_count: int = SPILL_BUCKET_COUNT,
) -> tuple[list[tuple[int, BenchmarkStratum]], ShardedProviderRateSpill, date | None]:
    """Hydrate and score one canonical anchor code at a time, spilling winning provider rates to disk."""
    spill = ShardedProviderRateSpill(bucket_count=spill_bucket_count)
    should_release_tx = session_factory is not None
    try:
        prepared_bindings = await _prepare_release_bindings(
            session, selection=selection, anchor_code_set=set(catalog.anchor_codes)
        )
        await _release_read_transaction(session, enabled=should_release_tx)
        all_canonical_keys = sorted({key for pb in prepared_bindings for key in pb.ffs_rows_by_canonical})
        v4_payloads, legacy_bindings = await partition_v4_and_legacy_bindings(
            session,
            prepared_bindings=prepared_bindings,
            rates_as_of=rates_as_of,
            max_occurrences=MAX_CODE_OCCURRENCES,
            session_factory=session_factory,
        )
        await _release_read_transaction(session, enabled=should_release_tx)
        strata_list, earliest_eligible_expiry = await _stream_all_canonical_codes_into_spill(
            session,
            canonical_keys=all_canonical_keys,
            v4_payloads=v4_payloads,
            legacy_bindings=legacy_bindings,
            options=_CodeStreamLoopOptions(
                catalog=catalog,
                rates_as_of=rates_as_of,
                max_cached_provider_set_npis=max_cached_provider_set_npis,
                should_release_tx=should_release_tx,
            ),
            spill=spill,
        )
        await _release_read_transaction(session, enabled=should_release_tx)
        spill.finalize_writes()
        return strata_list, spill, earliest_eligible_expiry
    except BaseException:
        spill.cleanup()
        raise


def _build_benchmarks(
    acc: _HydrationAccumulator,
    catalog: AnchorCatalog,
) -> tuple[list[tuple[int, BenchmarkStratum]], dict[int, dict[str, dict[int, int]]], date | None]:
    canonical_keys = sorted({(cs, code) for cs, code, _, _, _ in acc.rates_by_key})
    strata_list: list[tuple[int, BenchmarkStratum]] = []
    provider_rates_by_npi: dict[int, dict[str, dict[int, int]]] = defaultdict(lambda: defaultdict(dict))
    earliest_eligible_expiry: date | None = None
    for code_system, code in canonical_keys:
        code_strata, code_expiry = _finalize_canonical_code(
            acc,
            code_system=code_system,
            code=code,
            catalog=catalog,
            next_code_index=len(strata_list),
        )
        if code_expiry is not None and (earliest_eligible_expiry is None or code_expiry < earliest_eligible_expiry):
            earliest_eligible_expiry = code_expiry
        for code_index, stratum in code_strata:
            strata_list.append((code_index, stratum))
            for npi, rate_cents in stratum.npi_rate_cents.items():
                provider_rates_by_npi[npi][stratum.billing_class][code_index] = rate_cents
    return strata_list, provider_rates_by_npi, earliest_eligible_expiry


def _select_provider_default_basket(
    *,
    billing_class: str,
    rate_by_code: Mapping[tuple[str, str], int],
    bench_by_class_code: Mapping[tuple[str, str, str], BenchmarkStratum],
    provider_claims: Sequence[tuple[str, float]],
    specialty_codes: Sequence[tuple[str, float]],
    catalog: AnchorCatalog,
) -> CommercialBasketInputs | None:
    def _try_target(
        target_codes: Sequence[tuple[str, float]],
        basket_kind: str,
    ) -> CommercialBasketInputs | None:
        if not target_codes:
            return None
        entries: list[tuple[int, int, float, int]] = []
        total_weight = sum(max(weight_val, 0.0) for _, weight_val in target_codes)
        for code, weight_val in target_codes:
            code_sys = canonical_cpt_hcpcs_system(code)
            prov_c = rate_by_code.get((code_sys, code))
            bench = bench_by_class_code.get((billing_class, code_sys, code))
            if prov_c and bench and bench.is_eligible and bench.peer_n >= MIN_PEER_N and bench.p50_cents > 0:
                entries.append((prov_c, bench.p50_cents, max(weight_val, 1.0), bench.peer_n))
        return aggregate_commercial_basket(
            entries,
            basket_kind=basket_kind,
            billing_class=billing_class,
            codes_considered=len(target_codes),
            total_target_weight=total_weight,
        )

    plan_commercial_codes = sorted(
        (
            (code, catalog.national_spend.get(code, 1.0))
            for code_sys, code in rate_by_code
            if (bench := bench_by_class_code.get((billing_class, code_sys, code))) is not None and bench.is_eligible
        ),
        key=lambda item: (-item[1], item[0]),
    )[:12]

    candidates = [
        _try_target(provider_claims, "provider_claims"),
        _try_target(specialty_codes, "specialty_anchor"),
        _try_target(plan_commercial_codes, "provider_commercial"),
    ]
    for candidate in candidates:
        if (
            candidate is not None
            and candidate.codes_matched >= MIN_DEFAULT_BASKET_CODES
            and candidate.weight_coverage >= MIN_DEFAULT_WEIGHT_COVERAGE
        ):
            return candidate
    return None


@dataclass(frozen=True)
class _ProviderAssemblyContext:
    """Shared benchmark lookup tables and catalog passed to per-provider record assembly."""

    bench_by_index: Mapping[int, BenchmarkStratum]
    bench_by_class_code: Mapping[tuple[str, str, str], BenchmarkStratum]
    catalog: AnchorCatalog


def _build_single_provider_record(
    ctx: _ProviderAssemblyContext,
    *,
    npi: int,
    bclass: str,
    sorted_indices: list[int],
    sorted_rates: list[int],
    provider_claims: Sequence[tuple[str, float]],
    specialty_codes: Sequence[tuple[str, float]],
) -> tuple[Any, ...]:
    rate_by_code = {
        (
            canonical_cpt_hcpcs_system(ctx.bench_by_index[idx].code, ctx.bench_by_index[idx].code_system),
            ctx.bench_by_index[idx].code,
        ): rate_val
        for idx, rate_val in zip(sorted_indices, sorted_rates, strict=True)
    }
    basket = _select_provider_default_basket(
        billing_class=bclass,
        rate_by_code=rate_by_code,
        bench_by_class_code=ctx.bench_by_class_code,
        provider_claims=provider_claims,
        specialty_codes=specialty_codes,
        catalog=ctx.catalog,
    )
    return (
        int(npi),
        bclass,
        basket.basket_kind if basket else None,
        basket.log_rr if basket else None,
        basket.log_rr_mad if basket else None,
        basket.effective_code_n if basket else None,
        basket.weight_coverage if basket else None,
        basket.codes_considered if basket else 0,
        basket.codes_matched if basket else 0,
        basket.min_peer_n if basket else None,
        sorted_indices,
        sorted_rates,
    )


def _make_assembly_context(
    strata: Sequence[tuple[int, BenchmarkStratum]],
    catalog: AnchorCatalog,
) -> _ProviderAssemblyContext:
    return _ProviderAssemblyContext(
        bench_by_index={idx: stratum for idx, stratum in strata},
        bench_by_class_code={
            (
                stratum.billing_class,
                canonical_cpt_hcpcs_system(stratum.code, stratum.code_system),
                stratum.code,
            ): stratum
            for _, stratum in strata
        },
        catalog=catalog,
    )


def _assemble_provider_records(
    *,
    strata: Sequence[tuple[int, BenchmarkStratum]],
    provider_rates: Mapping[int, Mapping[str, Mapping[int, int]]],
    specialty_by_npi: Mapping[int, str],
    claims_top12_by_npi: Mapping[int, Sequence[tuple[str, float]]],
    catalog: AnchorCatalog,
) -> list[tuple[Any, ...]]:
    assembly_ctx = _make_assembly_context(strata, catalog)
    provider_records: list[tuple[Any, ...]] = []
    for npi in sorted(provider_rates):
        spec_key = specialty_by_npi.get(npi)
        spec_codes = catalog.specialty_top12.get(spec_key, ()) if spec_key else ()
        prov_claims = claims_top12_by_npi.get(npi, ())
        for bclass in sorted(provider_rates[npi]):
            idx_map = provider_rates[npi][bclass]
            sorted_indices = sorted(idx_map)
            sorted_rates = [int(idx_map[idx]) for idx in sorted_indices]
            provider_records.append(
                _build_single_provider_record(
                    assembly_ctx,
                    npi=npi,
                    bclass=bclass,
                    sorted_indices=sorted_indices,
                    sorted_rates=sorted_rates,
                    provider_claims=prov_claims,
                    specialty_codes=spec_codes,
                )
            )
    return provider_records


def _assemble_provider_batch_from_lists(
    assembly_ctx: _ProviderAssemblyContext,
    *,
    batch_npis: Sequence[int],
    classes_by_npi: dict[int, list[str]],
    provider_rates: dict[tuple[int, str], tuple[list[int], list[int]]],
    specialty_by_npi: Mapping[int, str],
    claims_top12_by_npi: Mapping[int, Sequence[tuple[str, float]]],
) -> list[tuple[Any, ...]]:
    """Convert one bounded NPI batch of native Python int lists into COPY tuples."""
    batch_records: list[tuple[Any, ...]] = []
    for npi in batch_npis:
        spec_key = specialty_by_npi.get(npi)
        spec_codes = assembly_ctx.catalog.specialty_top12.get(spec_key, ()) if spec_key else ()
        prov_claims = claims_top12_by_npi.get(npi, ())
        for bclass in classes_by_npi.pop(npi, ()):
            sorted_indices, sorted_rates = provider_rates.pop((npi, bclass))
            batch_records.append(
                _build_single_provider_record(
                    assembly_ctx,
                    npi=npi,
                    bclass=bclass,
                    sorted_indices=sorted_indices,
                    sorted_rates=sorted_rates,
                    provider_claims=prov_claims,
                    specialty_codes=spec_codes,
                )
            )
    return batch_records


def _benchmark_copy_records(strata: Sequence[tuple[int, BenchmarkStratum]]) -> list[tuple[Any, ...]]:
    return [
        (
            int(idx),
            stratum.code_system,
            stratum.code,
            stratum.billing_class,
            stratum.negotiated_type_used,
            bool(stratum.is_eligible),
            int(stratum.peer_n),
            int(stratum.provider_set_n),
            _cents_decimal(stratum.p10_cents),
            _cents_decimal(stratum.p20_cents),
            _cents_decimal(stratum.p40_cents),
            _cents_decimal(stratum.p50_cents),
            _cents_decimal(stratum.p60_cents),
            _cents_decimal(stratum.p80_cents),
            _cents_decimal(stratum.p90_cents),
            _cents_decimal(stratum.medicare_ref_cents),
            _cents_decimal(stratum.sanity_low_cents),
            _cents_decimal(stratum.sanity_high_cents),
            stratum.commercial_to_medicare_median,
        )
        for idx, stratum in strata
    ]


async def _copy_records_native(
    *,
    schema_name: str,
    table_name: str,
    columns: Sequence[str],
    records: Sequence[tuple[Any, ...]],
) -> None:
    if not records:
        return
    async with db.acquire() as connection:
        raw_conn = getattr(connection, "raw_connection", None)
        driver = getattr(raw_conn, "driver_connection", raw_conn)
        copy_fn = getattr(driver, "copy_records_to_table", None)
        if not callable(copy_fn):
            raise RuntimeError("Native COPY driver (copy_records_to_table) is required")
        for offset in range(0, len(records), COPY_BATCH_SIZE):
            await copy_fn(
                table_name,
                schema_name=schema_name,
                columns=list(columns),
                records=records[offset : offset + COPY_BATCH_SIZE],
            )


async def _copy_single_spill_bucket(
    driver: Any,
    copy_fn: Any,
    *,
    assembly_ctx: _ProviderAssemblyContext,
    cfg: BuildConfig,
    anchor_year: int,
    gen_schema: str,
    bucket_rows: np.ndarray,
    expected_token: tuple[Any, ...] | None,
) -> tuple[int, tuple[Any, ...] | None]:
    """Copy one sharded spill bucket inside one short REPEATABLE READ transaction."""
    ordered_npis, classes_by_npi, rates_by_key = group_bucket_records(bucket_rows)
    if not ordered_npis:
        return 0, expected_token
    tx_factory = getattr(driver, "transaction", None)
    tx_ctx = tx_factory(isolation="repeatable_read") if callable(tx_factory) else nullcontext()
    copied_rows = 0
    async with tx_ctx:
        bucket_token = await read_quality_metadata_token(driver, schema=cfg.schema, anchor_year=anchor_year)
        if expected_token is None:
            expected_token = bucket_token
        elif bucket_token is not None and bucket_token != expected_token:
            raise RuntimeError("Provider-quality metadata changed during plan-cost COPY; retry build")
        for offset in range(0, len(ordered_npis), COPY_BATCH_SIZE):
            batch_npis = ordered_npis[offset : offset + COPY_BATCH_SIZE]
            specialty_by_npi, claims_top12_by_npi = await load_provider_metadata_on_driver(
                driver,
                schema=cfg.schema,
                npis=batch_npis,
                anchor_year=anchor_year,
            )
            batch_records = _assemble_provider_batch_from_lists(
                assembly_ctx,
                batch_npis=batch_npis,
                classes_by_npi=classes_by_npi,
                provider_rates=rates_by_key,
                specialty_by_npi=specialty_by_npi,
                claims_top12_by_npi=claims_top12_by_npi,
            )
            if batch_records:
                await copy_fn(
                    "provider",
                    schema_name=gen_schema,
                    columns=list(_PROVIDER_COLUMNS),
                    records=batch_records,
                )
                copied_rows += len(batch_records)
    return copied_rows, expected_token


async def _copy_provider_batches_streaming(
    prepared: _PreparedGenerationData,
    *,
    cfg: BuildConfig,
    gen_schema: str,
) -> int:
    """Stream sharded spill buckets into native COPY using short per-bucket REPEATABLE READ transactions."""
    if prepared.provider_spill.total_records == 0:
        return 0
    assembly_ctx = _make_assembly_context(prepared.strata, prepared.catalog)
    total_provider_rows = 0
    expected_token: tuple[Any, ...] | None = prepared.expected_metadata_token
    async with db.acquire() as connection:
        raw_conn = getattr(connection, "raw_connection", None)
        driver = getattr(raw_conn, "driver_connection", raw_conn)
        copy_fn = getattr(driver, "copy_records_to_table", None)
        if not callable(copy_fn):
            raise RuntimeError("Native COPY driver (copy_records_to_table) is required")
        for _bucket_index, bucket_rows in prepared.provider_spill.iter_buckets():
            copied_rows, expected_token = await _copy_single_spill_bucket(
                driver,
                copy_fn,
                assembly_ctx=assembly_ctx,
                cfg=cfg,
                anchor_year=prepared.anchor_year,
                gen_schema=gen_schema,
                bucket_rows=bucket_rows,
                expected_token=expected_token,
            )
            total_provider_rows += copied_rows
        if expected_token is not None:
            tx_factory = getattr(driver, "transaction", None)
            tx_ctx = tx_factory(isolation="repeatable_read") if callable(tx_factory) else nullcontext()
            async with tx_ctx:
                final_token = await read_quality_metadata_token(
                    driver, schema=cfg.schema, anchor_year=prepared.anchor_year
                )
            if final_token is not None and final_token != expected_token:
                raise RuntimeError("Provider-quality metadata changed during plan-cost COPY; retry build")
    return total_provider_rows


async def _copy_and_validate_candidate(
    prepared: _PreparedGenerationData,
    *,
    cfg: BuildConfig,
    gen_schema: str,
) -> int:
    await _copy_records_native(
        schema_name=gen_schema, table_name="benchmark", columns=_BENCHMARK_COLUMNS, records=prepared.benchmark_records
    )
    actual_provider_rows = await _copy_provider_batches_streaming(prepared, cfg=cfg, gen_schema=gen_schema)
    async with db.transaction() as val_session:
        await _index_and_validate_candidate(val_session, gen_schema, expected_provider_count=actual_provider_rows)
        await _grant_candidate_readonly_access(val_session, cfg.schema, gen_schema)
    return actual_provider_rows


async def _mark_generation_ready(
    session: Any,
    *,
    schema: str,
    generation_id: str,
    mark_ready_stats: Mapping[str, Any],
) -> None:
    """Update a candidate generation registry row from building to ready."""
    await session.execute(
        text(
            f"""
            UPDATE {_qualified(schema, GENERATION_TABLE)}
            SET status = 'ready',
                benchmark_code_count = :benchmark_code_count,
                eligible_benchmark_count = :eligible_benchmark_count,
                provider_count = :provider_count,
                valid_until = :valid_until,
                build_seconds = :build_seconds,
                published_at = now()
            WHERE generation_id = :generation_id
            """
        ),
        {"generation_id": generation_id, **mark_ready_stats},
    )


async def _upsert_pointer_row(
    session: Any,
    *,
    schema: str,
    selection: PlanReleaseServingSelection,
    generation_id: str,
    generation_schema: str,
) -> None:
    """Atomically upsert the serving_revision_id pointer while preserving previous_generation_id."""
    pointer_table = _qualified(schema, POINTER_TABLE)
    await session.execute(
        text(
            f"""
            INSERT INTO {pointer_table} (
                serving_revision_id, plan_release_id, binding_set_digest,
                generation_id, generation_schema, previous_generation_id, updated_at
            ) VALUES (
                :serving_revision_id, :plan_release_id, :binding_set_digest,
                :generation_id, :generation_schema, NULL, now()
            )
            ON CONFLICT (serving_revision_id) DO UPDATE SET
                plan_release_id = EXCLUDED.plan_release_id,
                binding_set_digest = EXCLUDED.binding_set_digest,
                previous_generation_id = CASE
                    WHEN {pointer_table}.generation_id <> EXCLUDED.generation_id
                    THEN {pointer_table}.generation_id
                    ELSE {pointer_table}.previous_generation_id
                END,
                generation_id = EXCLUDED.generation_id,
                generation_schema = EXCLUDED.generation_schema,
                updated_at = now()
            """
        ),
        {
            "serving_revision_id": selection.serving_revision_id,
            "plan_release_id": selection.plan_release_id,
            "binding_set_digest": selection.binding_set_digest,
            "generation_id": generation_id,
            "generation_schema": generation_schema,
        },
    )


async def _execute_pointer_switch_once(
    *,
    schema: str,
    selection: PlanReleaseServingSelection,
    generation_id: str,
    generation_schema: str,
    mark_ready_stats: Mapping[str, Any] | None,
) -> None:
    """Commit one bounded-lock-timeout generation readiness + pointer flip transaction."""
    async with db.transaction() as session:
        await session.execute(
            text("SELECT set_config('lock_timeout', :timeout_val, true)"),
            {"timeout_val": POINTER_LOCK_TIMEOUT},
        )
        if mark_ready_stats is not None:
            await _mark_generation_ready(
                session,
                schema=schema,
                generation_id=generation_id,
                mark_ready_stats=mark_ready_stats,
            )
        await _upsert_pointer_row(
            session,
            schema=schema,
            selection=selection,
            generation_id=generation_id,
            generation_schema=generation_schema,
        )


async def _upsert_pointer_with_retry(
    *,
    schema: str,
    selection: PlanReleaseServingSelection,
    generation_id: str,
    generation_schema: str,
    mark_ready_stats: Mapping[str, Any] | None = None,
) -> None:
    """Retry atomic generation pointer publication if a short lock timeout occurs."""
    for attempt in range(1, POINTER_LOCK_RETRIES + 1):
        try:
            await _execute_pointer_switch_once(
                schema=schema,
                selection=selection,
                generation_id=generation_id,
                generation_schema=generation_schema,
                mark_ready_stats=mark_ready_stats,
            )
            return
        except Exception as error:
            if not _is_lock_timeout_error(error) or attempt >= POINTER_LOCK_RETRIES:
                raise
            await asyncio.sleep(POINTER_LOCK_RETRY_DELAY)


async def _find_reusable_generation(
    session: Any,
    *,
    schema: str,
    binding_set_digest: str,
    anchor_year: int,
    release_as_of: date,
    effective_as_of: date,
) -> Mapping[str, Any] | None:
    query_result = await session.execute(
        text(
            f"""
            SELECT generation_id, generation_schema, benchmark_code_count,
                   eligible_benchmark_count, provider_count, build_seconds
            FROM {_qualified(schema, GENERATION_TABLE)}
            WHERE binding_set_digest = :binding_set_digest
              AND model_version = :model_version
              AND anchor_catalog_version = :anchor_catalog_version
              AND anchor_year = :anchor_year
              AND rates_as_of >= :release_as_of
              AND rates_as_of <= :effective_as_of
              AND status = 'ready'
              AND eligible_benchmark_count > 0
              AND (valid_until IS NULL OR valid_until >= :effective_as_of)
            ORDER BY rates_as_of DESC, published_at DESC NULLS LAST
            LIMIT 1
            """
        ),
        {
            "binding_set_digest": binding_set_digest,
            "model_version": COMMERCIAL_MODEL_VERSION,
            "anchor_catalog_version": ANCHOR_CATALOG_VERSION,
            "anchor_year": anchor_year,
            "release_as_of": release_as_of,
            "effective_as_of": effective_as_of,
        },
    )
    return query_result.mappings().one_or_none()


@dataclass
class _PreparedGenerationData:
    """Compact hydrated benchmarks and sharded provider spill ready for batched COPY."""

    selection: PlanReleaseServingSelection
    catalog: AnchorCatalog
    anchor_year: int
    rates_as_of: date
    valid_until: date | None
    strata: list[tuple[int, BenchmarkStratum]]
    benchmark_records: list[tuple[Any, ...]]
    provider_spill: ShardedProviderRateSpill
    eligible_benchmark_count: int
    expected_metadata_token: tuple[Any, ...] | None = None


async def _prepare_generation_data(
    session: Any,
    *,
    selection: PlanReleaseServingSelection,
    catalog: AnchorCatalog,
    rates_as_of: date,
    expected_metadata_token: tuple[Any, ...] | None = None,
) -> _PreparedGenerationData:
    """Hydrate PTG2 release rates code-by-code into sharded temporary spill buckets for COPY."""
    strata, provider_spill, valid_until = await _stream_benchmarks_and_provider_rates(
        session,
        selection=selection,
        catalog=catalog,
        rates_as_of=rates_as_of,
        session_factory=db.session if getattr(db, "engine", None) is not None else None,
    )
    return _PreparedGenerationData(
        selection=selection,
        catalog=catalog,
        anchor_year=catalog.anchor_year,
        rates_as_of=rates_as_of,
        valid_until=valid_until,
        strata=strata,
        benchmark_records=_benchmark_copy_records(strata),
        provider_spill=provider_spill,
        eligible_benchmark_count=sum(1 for _, stratum in strata if stratum.is_eligible),
        expected_metadata_token=expected_metadata_token,
    )


async def _cleanup_failed_candidate(schema: str, gen_id: str, gen_schema: str) -> None:
    """Safely remove an unreferenced building candidate row and drop its schema only if deleted."""
    try:
        async with db.transaction() as cleanup_session:
            await cleanup_session.execute(
                text("SELECT set_config('lock_timeout', :timeout_val, true)"),
                {"timeout_val": POINTER_LOCK_TIMEOUT},
            )
            gen_table = _qualified(schema, GENERATION_TABLE)
            ptr_table = _qualified(schema, POINTER_TABLE)
            locked = (
                await cleanup_session.execute(
                    text(
                        f"SELECT generation_id FROM {gen_table} "
                        "WHERE generation_id = :generation_id AND generation_schema = :generation_schema "
                        "AND status = 'building' FOR UPDATE"
                    ),
                    {"generation_id": gen_id, "generation_schema": gen_schema},
                )
            ).scalar_one_or_none()
            if locked is None:
                return
            is_referenced = bool(
                (
                    await cleanup_session.execute(
                        text(
                            f"SELECT EXISTS (SELECT 1 FROM {ptr_table} "
                            "WHERE generation_id = :generation_id OR previous_generation_id = :generation_id)"
                        ),
                        {"generation_id": gen_id},
                    )
                ).scalar_one()
            )
            if is_referenced:
                return
            deleted = (
                await cleanup_session.execute(
                    text(
                        f"DELETE FROM {gen_table} "
                        "WHERE generation_id = :generation_id AND generation_schema = :generation_schema "
                        "AND status = 'building' RETURNING generation_id"
                    ),
                    {"generation_id": gen_id, "generation_schema": gen_schema},
                )
            ).scalar_one_or_none()
            if deleted is not None:
                await cleanup_session.execute(text(f"DROP SCHEMA IF EXISTS {_quote(gen_schema)} CASCADE"))
    except Exception:
        logger.exception("Failed cleaning up candidate schema %s", gen_schema)


async def _register_building_generation(
    *,
    cfg: BuildConfig,
    prepared: _PreparedGenerationData,
    gen_id: str,
    gen_schema: str,
) -> None:
    """Insert building generation metadata and create the isolated candidate schema."""
    async with db.transaction() as ddl_session:
        await ddl_session.execute(
            text(
                f"""
                INSERT INTO {_qualified(cfg.schema, GENERATION_TABLE)} (
                    generation_id, generation_schema, binding_set_digest,
                    model_version, anchor_catalog_version, anchor_year,
                    rates_as_of, status
                ) VALUES (
                    :generation_id, :generation_schema, :binding_set_digest,
                    :model_version, :anchor_catalog_version, :anchor_year,
                    :rates_as_of, 'building'
                )
                """
            ),
            {
                "generation_id": gen_id,
                "generation_schema": gen_schema,
                "binding_set_digest": prepared.selection.binding_set_digest,
                "model_version": COMMERCIAL_MODEL_VERSION,
                "anchor_catalog_version": ANCHOR_CATALOG_VERSION,
                "anchor_year": prepared.anchor_year,
                "rates_as_of": prepared.rates_as_of,
            },
        )
        await _create_candidate_schema(ddl_session, gen_schema)


def _cleanup_spill_safely(spill: ShardedProviderRateSpill) -> None:
    """Remove temporary spill files without masking a committed receipt or original exception."""
    try:
        spill.cleanup()
    except Exception:
        logger.warning("Failed cleaning up temporary plan-cost spill directory", exc_info=True)


async def _load_anchor_catalog_in_consistent_snapshot(
    *,
    schema: str,
    max_anchor_codes: int,
) -> AnchorCatalog:
    """Read AnchorCatalog and swap-atomic metadata token from one REPEATABLE READ snapshot."""
    async with db.transaction() as snap_session:
        await snap_session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
        loaded_catalog = await load_anchor_catalog(snap_session, schema=schema, max_anchor_codes=max_anchor_codes)
        snapshot_token = await read_quality_metadata_token_on_session(
            snap_session, schema=schema, anchor_year=loaded_catalog.anchor_year
        )
    return replace(loaded_catalog, metadata_token=snapshot_token)


async def _publish_prepared_generation(
    prepared: _PreparedGenerationData,
    *,
    cfg: BuildConfig,
    started_at: float,
) -> GenerationBuildReceipt:
    """Create isolated schema, COPY rows, validate, grant read-only access, and flip pointer."""
    selection = prepared.selection
    digest_seed = (
        f"{selection.binding_set_digest}:{COMMERCIAL_MODEL_VERSION}:{ANCHOR_CATALOG_VERSION}:{uuid.uuid4().hex[:12]}"
    )
    gen_id = hashlib.sha256(digest_seed.encode("ascii")).hexdigest()[:32]
    gen_schema = f"plan_cost_gen_{gen_id[:20]}"
    if not _SAFE_GEN_SCHEMA_RE.fullmatch(gen_schema):
        raise ValueError(f"Invalid generation schema: {gen_schema!r}")

    has_registered = False
    try:
        await _register_building_generation(cfg=cfg, prepared=prepared, gen_id=gen_id, gen_schema=gen_schema)
        has_registered = True
        actual_provider_rows = await _copy_and_validate_candidate(prepared, cfg=cfg, gen_schema=gen_schema)

        elapsed = round(time.perf_counter() - started_at, 3)
        ready_stats_dict = {
            "benchmark_code_count": len(prepared.benchmark_records),
            "eligible_benchmark_count": prepared.eligible_benchmark_count,
            "provider_count": actual_provider_rows,
            "valid_until": prepared.valid_until,
            "build_seconds": elapsed,
        }
        await _upsert_pointer_with_retry(
            schema=cfg.schema,
            selection=selection,
            generation_id=gen_id,
            generation_schema=gen_schema,
            mark_ready_stats=ready_stats_dict,
        )
        return GenerationBuildReceipt(
            plan_release_id=selection.plan_release_id,
            serving_revision_id=selection.serving_revision_id,
            binding_set_digest=selection.binding_set_digest,
            generation_id=gen_id,
            generation_schema=gen_schema,
            reused=False,
            benchmark_code_count=len(prepared.benchmark_records),
            eligible_benchmark_count=prepared.eligible_benchmark_count,
            provider_count=actual_provider_rows,
            build_seconds=elapsed,
        )
    except Exception:
        if has_registered:
            await _cleanup_failed_candidate(cfg.schema, gen_id, gen_schema)
        raise
    finally:
        _cleanup_spill_safely(prepared.provider_spill)


async def _try_reuse_existing_generation(
    read_session: Any,
    *,
    cfg: BuildConfig,
    selection: PlanReleaseServingSelection,
    anchor_year: int,
    release_as_of: date,
    effective_as_of: date,
    started_at: float,
) -> GenerationBuildReceipt | None:
    reusable = await _find_reusable_generation(
        read_session,
        schema=cfg.schema,
        binding_set_digest=selection.binding_set_digest,
        anchor_year=anchor_year,
        release_as_of=release_as_of,
        effective_as_of=effective_as_of,
    )
    if reusable is None:
        return None
    gen_id, gen_schema = str(reusable["generation_id"]), str(reusable["generation_schema"])
    await _upsert_pointer_with_retry(
        schema=cfg.schema, selection=selection, generation_id=gen_id, generation_schema=gen_schema
    )
    return GenerationBuildReceipt(
        plan_release_id=selection.plan_release_id,
        serving_revision_id=selection.serving_revision_id,
        binding_set_digest=selection.binding_set_digest,
        generation_id=gen_id,
        generation_schema=gen_schema,
        reused=True,
        benchmark_code_count=int(reusable["benchmark_code_count"]),
        eligible_benchmark_count=int(reusable["eligible_benchmark_count"]),
        provider_count=int(reusable["provider_count"]),
        build_seconds=round(time.perf_counter() - started_at, 3),
    )


async def _has_healthy_incumbent_pointer(
    session: Any,
    schema: str,
    serving_revision_id: str,
    effective_as_of: date,
) -> bool:
    result = await session.execute(
        text(
            f"SELECT EXISTS (SELECT 1 FROM {_qualified(schema, POINTER_TABLE)} AS p "
            f"JOIN {_qualified(schema, GENERATION_TABLE)} AS g ON g.generation_id = p.generation_id "
            "WHERE p.serving_revision_id = :serving_revision_id AND g.status = 'ready' "
            "AND g.eligible_benchmark_count > 0 AND (g.valid_until IS NULL OR g.valid_until >= :effective_as_of))"
        ),
        {"serving_revision_id": serving_revision_id, "effective_as_of": effective_as_of},
    )
    return bool(result.scalar_one())


async def _resolve_consistent_catalog(
    read_session: Any,
    *,
    cfg: BuildConfig,
    supplied_catalog: AnchorCatalog | None,
) -> AnchorCatalog:
    if supplied_catalog is not None and supplied_catalog.metadata_token is not None:
        current_token = await read_quality_metadata_token_on_session(
            read_session, schema=cfg.schema, anchor_year=supplied_catalog.anchor_year
        )
        if current_token is None or current_token == supplied_catalog.metadata_token:
            return supplied_catalog
    return await _load_anchor_catalog_in_consistent_snapshot(schema=cfg.schema, max_anchor_codes=cfg.max_anchor_codes)


async def _resolve_release_and_try_reuse(
    plan_release_id: str,
    *,
    cfg: BuildConfig,
    catalog: AnchorCatalog | None,
    started_at: float,
) -> tuple[PlanReleaseServingSelection, AnchorCatalog, date, tuple[Any, ...] | None, GenerationBuildReceipt | None]:
    async with db.session() as read_session:
        resolution = await resolve_plan_release_serving_resolution(read_session, plan_release_id, projection_only=False)
        if resolution.state != PLAN_RELEASE_RESOLUTION_READY or resolution.selection is None:
            raise ValueError(f"Plan release {plan_release_id!r} is not ready (state={resolution.state})")
        selection = resolution.selection
        active_catalog = await _resolve_consistent_catalog(read_session, cfg=cfg, supplied_catalog=catalog)
        release_as_of = release_month_as_of_date(selection.release_month, selection.serving_revision_published_at)
        effective_as_of = effective_commercial_as_of_date(
            selection.release_month,
            selection.serving_revision_published_at,
            reference_date=cfg.as_of_date,
        )
        reused = None
        if not cfg.force_rebuild:
            reused = await _try_reuse_existing_generation(
                read_session,
                cfg=cfg,
                selection=selection,
                anchor_year=active_catalog.anchor_year,
                release_as_of=release_as_of,
                effective_as_of=effective_as_of,
                started_at=started_at,
            )
    return selection, active_catalog, effective_as_of, active_catalog.metadata_token, reused


async def build_plan_cost_efficiency_generation(
    plan_release_id: str,
    *,
    config: BuildConfig | None = None,
    catalog: AnchorCatalog | None = None,
) -> GenerationBuildReceipt:
    """Build (or reuse by binding_set_digest + anchor_year + unexpired cutoff) an immutable generation."""
    cfg = config or BuildConfig(schema=_default_schema())
    started_at = time.perf_counter()
    selection, active_catalog, effective_as_of, expected_metadata_token, reused = await _resolve_release_and_try_reuse(
        plan_release_id, cfg=cfg, catalog=catalog, started_at=started_at
    )
    if reused is not None:
        return reused

    async with db.session() as hydrate_session:
        prepared = await _prepare_generation_data(
            hydrate_session,
            selection=selection,
            catalog=active_catalog,
            rates_as_of=effective_as_of,
            expected_metadata_token=expected_metadata_token,
        )
    try:
        if prepared.eligible_benchmark_count == 0:
            async with db.session() as check_session:
                if await _has_healthy_incumbent_pointer(
                    check_session, cfg.schema, selection.serving_revision_id, effective_as_of
                ):
                    raise ValueError(
                        f"Refusing to replace healthy incumbent generation for {selection.serving_revision_id!r} "
                        "with 0 eligible commercial benchmarks"
                    )
        return await _publish_prepared_generation(prepared, cfg=cfg, started_at=started_at)
    finally:
        _cleanup_spill_safely(prepared.provider_spill)


async def build_all_current_releases(
    *,
    config: BuildConfig | None = None,
    limit: int | None = None,
) -> list[GenerationBuildReceipt]:
    """Build or reuse commercial cost generations for current published plan releases."""
    cfg = config or BuildConfig(schema=_default_schema())
    catalog = await _load_anchor_catalog_in_consistent_snapshot(
        schema=cfg.schema, max_anchor_codes=cfg.max_anchor_codes
    )
    async with db.session() as session:
        limit_sql = "LIMIT :limit" if limit is not None else ""
        params = {"limit": int(limit)} if limit is not None else {}
        rel_rows = (
            (
                await session.execute(
                    text(
                        f"""
                    SELECT DISTINCT plan_release_id
                    FROM {_qualified(cfg.schema, "plan_release_serving_revision")}
                    WHERE is_current = true AND release_status = 'published'
                    ORDER BY plan_release_id
                    {limit_sql}
                    """
                    ),
                    params,
                )
            )
            .scalars()
            .all()
        )

    receipts: list[GenerationBuildReceipt] = []
    for rel_id in rel_rows:
        receipt = await build_plan_cost_efficiency_generation(str(rel_id), config=cfg, catalog=catalog)
        receipts.append(receipt)
    return receipts


async def _cli_main(args: argparse.Namespace) -> None:
    await db.connect()
    try:
        cfg = BuildConfig(
            schema=args.schema or _default_schema(),
            max_anchor_codes=args.max_anchor_codes,
            force_rebuild=args.force,
        )
        if args.plan_release_id:
            receipt = await build_plan_cost_efficiency_generation(args.plan_release_id, config=cfg)
            print(receipt)
        else:
            receipts = await build_all_current_releases(config=cfg, limit=args.limit)
            print(f"Built/reused {len(receipts)} plan cost generations")
    finally:
        await db.disconnect()


def main() -> None:
    """CLI entrypoint for building commercial PTG cost-efficiency generations."""
    parser = argparse.ArgumentParser(description="Build commercial PTG cost-efficiency generations.")
    parser.add_argument("--plan-release-id", type=str, default=None)
    parser.add_argument("--all-current", action="store_true")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--max-anchor-codes", type=int, default=DEFAULT_MAX_ANCHOR_CODES)
    parser.add_argument("--schema", type=str, default=None)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    if not args.plan_release_id and not args.all_current:
        parser.error("Specify either --plan-release-id or --all-current")
    asyncio.run(_cli_main(args))


if __name__ == "__main__":
    main()
