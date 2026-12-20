# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native Rust planner bridge, fast site pre-bucketing, and incremental ranked merge helpers."""

from __future__ import annotations

import importlib
import logging
import os
import re
from collections.abc import Callable, Mapping, Sequence
from functools import lru_cache
from typing import Any

from api.npi_address_alias_hydration import (
    DEDUPED_LINE_VARIANTS_FIELD,
    STATUS_RANK,
    _canonical_uuid,
    distinct_variant_fhir_payers,
)
from api.npi_address_score_helpers import (
    PUBLIC_ADDRESS_SITE_KEY,
    _address_site_keys,
    _effective_score_number,
    _has_calibrated_practice_score,
    _provider_location_sort_key,
    _rank_provider_locations,
)

_FAST_LOWER_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_ZERO_UUID = "00000000-0000-0000-0000-000000000000"
_BACKEND_ENV = "HLTHPRT_ADDRESS_SITE_COLLAPSE_BACKEND"
_VALID_BACKEND_MODES = frozenset({"auto", "rust", "python"})
_EXPECTED_NATIVE_VERSION = "address_site_collapse.v1"
LOGGER = logging.getLogger(__name__)

SiteIdentityEntry = tuple[int, dict[str, Any], str, str]
SiteIdentityFn = Callable[..., tuple[str, str] | None]


def fast_canonical_uuid(raw_value: Any) -> str:
    """Validate and canonicalize a non-zero UUID with a zero-allocation lowercase fast path."""
    if type(raw_value) is str and len(raw_value) == 36 and _FAST_LOWER_UUID_RE.match(raw_value):
        return "" if raw_value == _ZERO_UUID else raw_value
    return _canonical_uuid(raw_value)


def fast_single_site_key(address_row: Any) -> str:
    """Return the single canonical site key for an address row without allocating site lists."""
    if not isinstance(address_row, dict) or address_row.get("_address_site_key_status") == "conflicting":
        return ""
    stored_keys = address_row.get("_address_site_keys")
    public_site_key = address_row.get(PUBLIC_ADDRESS_SITE_KEY)
    premise_key = address_row.get("premise_key")
    if stored_keys is None:
        if public_site_key is not None and (premise_key is None or premise_key == public_site_key):
            return fast_canonical_uuid(public_site_key)
        if premise_key is not None and public_site_key is None:
            return fast_canonical_uuid(premise_key)
    elif isinstance(stored_keys, list) and len(stored_keys) == 1:
        sole_key = stored_keys[0]
        if (public_site_key is None or public_site_key == sole_key) and (
            premise_key is None or premise_key == sole_key
        ):
            return fast_canonical_uuid(sole_key)
    site_keys = _address_site_keys(address_row)
    return fast_canonical_uuid(site_keys[0]) if len(site_keys) == 1 else ""


@lru_cache(maxsize=1)
def _resolve_native_site_collapse_planner() -> Callable[..., list[list[list[int]]]] | None:
    try:
        native_module = importlib.import_module("ptg2_address_canon")
    except ImportError:
        return None
    version_fn = getattr(native_module, "address_site_collapse_version", None)
    plan_fn = getattr(native_module, "plan_same_site_collapse_v1", None)
    if callable(version_fn) and callable(plan_fn) and version_fn() == _EXPECTED_NATIVE_VERSION:
        return plan_fn
    return None


def _configured_backend_mode() -> str:
    mode = os.getenv(_BACKEND_ENV, "auto").strip().lower()
    if mode not in _VALID_BACKEND_MODES:
        raise ValueError(f"Unsupported {_BACKEND_ENV} value: {mode!r}")
    return mode


def load_native_site_collapse_planner() -> Callable[..., list[list[list[int]]]] | None:
    """Return the native Rust same-site collapse planner according to the configured backend mode."""
    mode = _configured_backend_mode()
    if mode == "python":
        return None
    planner_fn = _resolve_native_site_collapse_planner()
    if mode == "rust" and planner_fn is None:
        raise RuntimeError("Native Rust address_site_collapse backend is unavailable")
    return planner_fn


def _row_status_rank(address_row: Mapping[str, Any]) -> int:
    status = str(address_row.get("location_status") or "unknown").strip().lower()
    return STATUS_RANK.get(status, STATUS_RANK["unknown"])


def _row_calibrated_score_int(address_row: Mapping[str, Any]) -> int | None:
    score = _effective_score_number(address_row)
    return int(round(float(score))) if score is not None else None


def build_native_row_tuple(
    row_index: int,
    address_row: Mapping[str, Any],
    address_key: str,
    site_key: str,
) -> tuple[Any, ...]:
    """Serialize one candidate address row into the flat tuple expected by Rust PyO3."""
    deduped_variants = address_row.get(DEDUPED_LINE_VARIANTS_FIELD)
    variant_pairs = (
        [(str(variant_l1 or ""), str(variant_l2 or "")) for variant_l1, variant_l2 in deduped_variants]
        if deduped_variants
        else []
    )
    source_record_ids = address_row.get("source_record_ids")
    srid_count = len(source_record_ids) if isinstance(source_record_ids, list) else 0
    return (
        (
            row_index,
            address_key,
            site_key,
            str(address_row.get("first_line") or ""),
            str(address_row.get("second_line") or ""),
            variant_pairs,
        ),
        (
            _row_calibrated_score_int(address_row),
            _has_calibrated_practice_score(address_row),
            bool(address_row.get("_is_inferred_npi")),
            _row_status_rank(address_row),
            distinct_variant_fhir_payers(address_row),
            srid_count,
            int(address_row.get("source_count") or 0),
            int(address_row.get("distinct_payer_count") or 0),
            len(str(address_row.get("formatted_address") or "")),
        ),
    )


def partition_multi_site_candidates(
    addresses: Sequence[dict[str, Any]],
    ambiguity_rows: Sequence[dict[str, Any]] | None,
    identity_fn: SiteIdentityFn,
) -> tuple[dict[str, list[SiteIdentityEntry]], dict[str, list[SiteIdentityEntry]]]:
    """Pre-bucket rows by site key and resolve full identities only for multi-row sites."""
    raw_buckets_by_site: dict[str, list[tuple[int, dict[str, Any]]]] = {}
    for index, address_row in enumerate(addresses):
        site_key = fast_single_site_key(address_row)
        if site_key:
            raw_buckets_by_site.setdefault(site_key, []).append((index, address_row))

    eligible_by_site: dict[str, list[SiteIdentityEntry]] = {}
    ambiguity_by_site: dict[str, list[SiteIdentityEntry]] = {}
    seen_row_ids: set[int] = set()
    for site_key, raw_entries in raw_buckets_by_site.items():
        if len(raw_entries) <= 1:
            continue
        eligible_entries: list[SiteIdentityEntry] = []
        facility_entries: list[SiteIdentityEntry] = []
        for index, address_row in raw_entries:
            identity = identity_fn(address_row, known_site_key=site_key)
            if identity is not None:
                eligible_entries.append((index, address_row, identity[0], identity[1]))
            elif fac_id := identity_fn(address_row, include_facility=True, known_site_key=site_key):
                facility_entries.append((index, address_row, fac_id[0], fac_id[1]))
        if len(eligible_entries) <= 1:
            continue
        eligible_by_site[site_key] = eligible_entries
        seen_row_ids.update(id(entry[1]) for entry in eligible_entries)
        if facility_entries:
            ambiguity_by_site[site_key] = facility_entries
            seen_row_ids.update(id(entry[1]) for entry in facility_entries)

    if not eligible_by_site or not ambiguity_rows or ambiguity_rows is addresses:
        return eligible_by_site, ambiguity_by_site

    for index, address_row in enumerate(ambiguity_rows):
        if id(address_row) in seen_row_ids:
            continue
        amb_site_key = fast_single_site_key(address_row)
        if amb_site_key not in eligible_by_site:
            continue
        identity = identity_fn(address_row, include_facility=True, known_site_key=amb_site_key)
        if identity is not None and identity[1] in eligible_by_site:
            ambiguity_by_site.setdefault(identity[1], []).append((index, address_row, identity[0], identity[1]))
    return eligible_by_site, ambiguity_by_site


def _is_ascii_printable_value(raw_value: Any) -> bool:
    if not raw_value:
        return True
    text = str(raw_value)
    return text.isascii() and text.isprintable()


def _is_ascii_printable_row(address_row: Mapping[str, Any]) -> bool:
    if not _is_ascii_printable_value(address_row.get("first_line")):
        return False
    if not _is_ascii_printable_value(address_row.get("second_line")):
        return False
    deduped_variants = address_row.get(DEDUPED_LINE_VARIANTS_FIELD)
    if not deduped_variants:
        return True
    return all(
        _is_ascii_printable_value(variant_l1) and _is_ascii_printable_value(variant_l2)
        for variant_l1, variant_l2 in deduped_variants
    )


def _is_ascii_printable_site(
    site_group: Sequence[SiteIdentityEntry],
    extra_group: Sequence[SiteIdentityEntry],
) -> bool:
    return all(_is_ascii_printable_row(entry[1]) for entry in site_group) and all(
        _is_ascii_printable_row(entry[1]) for entry in extra_group
    )


def _plan_sites_python(
    site_entries: Sequence[tuple[str, list[SiteIdentityEntry]]],
    ambiguity_by_site: Mapping[str, list[SiteIdentityEntry]],
    *,
    allow_specificity_fold: bool,
    python_site_planner: Callable[..., list[list[int]]],
) -> list[list[list[int]]]:
    return [
        python_site_planner(
            site_group,
            allow_specificity_fold=allow_specificity_fold,
            extra_ambiguity_group=ambiguity_by_site.get(site_key, ()),
        )
        for site_key, site_group in site_entries
    ]


def _plan_sites_auto(
    site_entries: Sequence[tuple[str, list[SiteIdentityEntry]]],
    ambiguity_by_site: Mapping[str, list[SiteIdentityEntry]],
    *,
    allow_specificity_fold: bool,
    native_planner: Callable[..., list[list[list[int]]]],
    python_site_planner: Callable[..., list[list[int]]],
) -> list[list[list[int]]]:
    planned_results: list[list[list[int]] | None] = [None] * len(site_entries)
    native_indices: list[int] = []
    native_groups: list[tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]] = []
    for pos, (site_key, site_group) in enumerate(site_entries):
        extra_group = ambiguity_by_site.get(site_key, ())
        if not _is_ascii_printable_site(site_group, extra_group):
            planned_results[pos] = python_site_planner(
                site_group,
                allow_specificity_fold=allow_specificity_fold,
                extra_ambiguity_group=extra_group,
            )
            continue
        native_indices.append(pos)
        native_groups.append(
            (
                [build_native_row_tuple(*entry) for entry in site_group],
                [build_native_row_tuple(*amb_entry) for amb_entry in extra_group],
            )
        )
    if native_groups:
        try:
            native_plans = native_planner(native_groups, allow_specificity_fold)
        except Exception:
            LOGGER.warning("Native site collapse planner failed; falling back to Python", exc_info=True)
            for pos in native_indices:
                site_key, site_group = site_entries[pos]
                planned_results[pos] = python_site_planner(
                    site_group,
                    allow_specificity_fold=allow_specificity_fold,
                    extra_ambiguity_group=ambiguity_by_site.get(site_key, ()),
                )
        else:
            for pos, plan in zip(native_indices, native_plans, strict=True):
                planned_results[pos] = plan
    return [plan if plan is not None else [] for plan in planned_results]


def plan_multi_site_groups(
    site_entries: Sequence[tuple[str, list[SiteIdentityEntry]]],
    ambiguity_by_site: Mapping[str, list[SiteIdentityEntry]],
    *,
    allow_specificity_fold: bool,
    python_site_planner: Callable[..., list[list[int]]],
) -> list[list[list[int]]]:
    """Plan same-site collapse clusters via Rust when available, otherwise via Python."""
    mode = _configured_backend_mode()
    native_planner = load_native_site_collapse_planner()
    if native_planner is None:
        return _plan_sites_python(
            site_entries,
            ambiguity_by_site,
            allow_specificity_fold=allow_specificity_fold,
            python_site_planner=python_site_planner,
        )
    if mode == "rust":
        native_groups = [
            (
                [build_native_row_tuple(*entry) for entry in site_group],
                [build_native_row_tuple(*amb_entry) for amb_entry in ambiguity_by_site.get(site_key, ())],
            )
            for site_key, site_group in site_entries
        ]
        return native_planner(native_groups, allow_specificity_fold)
    return _plan_sites_auto(
        site_entries,
        ambiguity_by_site,
        allow_specificity_fold=allow_specificity_fold,
        native_planner=native_planner,
        python_site_planner=python_site_planner,
    )


def merge_ranked_collapsed_rows(
    unchanged_rows: list[dict[str, Any]],
    merged_rows: list[dict[str, Any]],
    *,
    is_ranked: bool,
) -> list[dict[str, Any]]:
    """Re-rank collapsed addresses, merging small diffs into pre-ranked slices via binary search."""
    if not merged_rows:
        return unchanged_rows
    if not is_ranked or not unchanged_rows or len(merged_rows) * 16 >= len(unchanged_rows):
        return _rank_provider_locations([*unchanged_rows, *merged_rows])

    keyed_merged = sorted(
        (
            (_provider_location_sort_key(address_entry), idx, address_entry)
            for idx, address_entry in enumerate(merged_rows)
        ),
        key=lambda entry: (entry[0], entry[1]),
    )
    cached_keys_by_pos: dict[int, tuple[Any, ...]] = {}

    def _unchanged_key(position: int) -> tuple[Any, ...]:
        cached = cached_keys_by_pos.get(position)
        if cached is None:
            cached = _provider_location_sort_key(unchanged_rows[position])
            cached_keys_by_pos[position] = cached
        return cached

    ranked_locations: list[dict[str, Any]] = []
    cursor = 0
    total_unchanged = len(unchanged_rows)
    for merged_key, _, merged_row in keyed_merged:
        low, high = cursor, total_unchanged
        while low < high:
            mid = (low + high) // 2
            if _unchanged_key(mid) <= merged_key:
                low = mid + 1
            else:
                high = mid
        if low > cursor:
            ranked_locations.extend(unchanged_rows[cursor:low])
        ranked_locations.append(merged_row)
        cursor = low
    if cursor < total_unchanged:
        ranked_locations.extend(unchanged_rows[cursor:])
    return ranked_locations
