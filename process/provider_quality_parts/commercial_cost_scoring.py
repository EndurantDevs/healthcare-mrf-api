# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pure commercial PTG rate hygiene, benchmark stratification, and cost-efficiency scoring math."""

from __future__ import annotations

import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

import numpy as np

from process.provider_quality_parts.scoring_math import (
    confidence_band_from_score,
    cost_level_from_rr,
    logistic_score_from_rr,
    round_half_up_2,
)
from process.provider_quality_parts.split_scoring import SPLIT_MODEL_VERSION

COMMERCIAL_MODEL_VERSION = "ptg_cost_v1"
ANCHOR_CATALOG_VERSION = "v1"

MIN_PEER_N = 30
MIN_DEFAULT_BASKET_CODES = 3
MIN_DEFAULT_WEIGHT_COVERAGE = 0.50
MAX_REQUESTED_CODES = 32
MAX_WEIGHT_SHARE_MULTI_CODE = 0.40
INDIVIDUAL_RATIO_MIN = 0.40
INDIVIDUAL_RATIO_MAX = 2.50
INDIVIDUAL_LOG_RATIO_CLIP = math.log(INDIVIDUAL_RATIO_MAX)

CONFIDENCE_CAP_ONE_CODE = 40.0
CONFIDENCE_CAP_TWO_CODES = 55.0
CONFIDENCE_TARGET_EFFECTIVE_CODES = 8.0
CONFIDENCE_TARGET_PEER_N = 200.0

PROF_MIN_CENTS = 100
PROF_MAX_CENTS = 25_000_000
INST_MIN_CENTS = 1_000
INST_MAX_CENTS = 50_000_000
PRECAST_MAX_DOLLARS = Decimal("5000000")
PROF_MEDICARE_LOW_MULT = 0.30
PROF_MEDICARE_HIGH_MULT = 10.0
INST_SELF_LOW_MULT = 0.20
INST_SELF_HIGH_MULT = 5.0

ALLOWED_NEGOTIATED_TYPES = frozenset({"negotiated", "fee schedule"})
ALLOWED_BILLING_CLASSES = frozenset({"professional", "institutional"})
ALLOWED_SETTINGS = frozenset({"", "outpatient", "both"})
_OFFICE_POS_CODES = frozenset({"11"})
_OUTPATIENT_FACILITY_POS_CODES = frozenset({"19", "22", "24"})
_INPATIENT_ONLY_POS_CODES = frozenset({"21", "31", "32", "33", "34", "51", "54", "55", "56", "61"})
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
_CPT_OR_HCPCS_RE = re.compile(r"^(?:\d{5}|\d{4}[A-Z]|[A-Z]\d{4})$")


@dataclass(frozen=True)
class ComparableRateAtom:
    """Validated comparable commercial PTG rate atom in exact integer cents."""

    billing_class: str
    negotiated_type: str
    pos_context: str
    rate_cents: int
    expiration_date: date


@dataclass(frozen=True)
class BenchmarkStratum:
    """Same-plan peer benchmark summary for one (code_system, code, billing_class)."""

    code_system: str
    code: str
    billing_class: str
    negotiated_type_used: str
    is_eligible: bool
    peer_n: int
    provider_set_n: int
    p10_cents: int
    p20_cents: int
    p40_cents: int
    p50_cents: int
    p60_cents: int
    p80_cents: int
    p90_cents: int
    medicare_ref_cents: int | None
    sanity_low_cents: int
    sanity_high_cents: int
    commercial_to_medicare_median: float | None
    npi_rate_cents: Mapping[int, int]
    pos_context_used: str = "office"


@dataclass(frozen=True)
class CommercialBasketInputs:
    """Stored or dynamically aggregated inputs for commercial cost-efficiency scoring."""

    basket_kind: str
    billing_class: str
    log_rr: float
    log_rr_mad: float
    effective_code_n: float
    weight_coverage: float
    codes_considered: int
    codes_matched: int
    min_peer_n: int


@dataclass(frozen=True)
class CommercialPlanStatusRequest:
    """Structured metadata for commercial plan fallback / unavailable statuses."""

    release_month: str | None
    status: str
    billing_class: str | None = None
    basket_kind: str | None = None
    codes_considered: int = 0
    codes_matched: int = 0
    min_peer_n: int | None = None
    extra_reasons: tuple[str, ...] = ()


def canonical_cpt_hcpcs_system(code: str, fallback_system: str = "CPT") -> str:
    """Canonicalize CPT/HCPCS code system deterministically so mislabeled bindings never collide."""
    normalized_code = str(code or "").strip().upper()
    norm_fallback = str(fallback_system or "CPT").strip().upper()
    if norm_fallback not in {"CPT", "HCPCS", "CPT_HCPCS", "HP_PROCEDURE_CODE"}:
        return norm_fallback
    if normalized_code and normalized_code[0].isalpha() and len(normalized_code) == 5 and normalized_code[1:].isdigit():
        return "HCPCS"
    return "CPT"


def is_cpt_or_hcpcs_code(code: str) -> bool:
    """Return True when code matches standard 5-character CPT or HCPCS Level II format."""
    return bool(_CPT_OR_HCPCS_RE.fullmatch(str(code or "").strip().upper()))


def parse_iso_date(raw_value: Any) -> date | None:
    """Parse strict YYYY-MM-DD dates (or date objects) without accepting trailing garbage."""
    if isinstance(raw_value, datetime):
        return raw_value.date()
    if isinstance(raw_value, date):
        return raw_value
    text_value = str(raw_value or "").strip()
    if not _ISO_DATE_RE.fullmatch(text_value):
        return None
    try:
        return date.fromisoformat(text_value)
    except ValueError:
        return None


def _parse_published_timestamp_date(published_at: Any) -> date | None:
    if isinstance(published_at, datetime):
        return published_at.date()
    if isinstance(published_at, date):
        return published_at
    raw_text = str(published_at or "").strip()
    if not raw_text:
        return None
    direct = parse_iso_date(raw_text)
    if direct is not None:
        return direct
    try:
        return datetime.fromisoformat(raw_text.replace("Z", "+00:00")).date()
    except ValueError:
        return None


def release_month_as_of_date(release_month: str | None, published_at: Any = None) -> date:
    """Derive deterministic release-month baseline date from release metadata."""
    month_text = str(release_month or "").strip()
    if _ISO_MONTH_RE.fullmatch(month_text):
        parsed = parse_iso_date(f"{month_text}-01")
        if parsed is not None:
            return parsed
    parsed_pub = _parse_published_timestamp_date(published_at)
    if parsed_pub is not None:
        return parsed_pub
    raise ValueError("Cannot derive deterministic rates_as_of without valid release_month or published_at")


def effective_commercial_as_of_date(
    release_month: str | None,
    published_at: Any = None,
    *,
    reference_date: date | None = None,
) -> date:
    """Return effective commercial rate cutoff: max(release_month_as_of_date, current UTC date)."""
    release_as_of = release_month_as_of_date(release_month, published_at)
    current_date = reference_date if reference_date is not None else datetime.now(timezone.utc).date()
    return max(release_as_of, current_date)


def _has_modifiers(raw_modifier: Any) -> bool:
    if raw_modifier is None:
        return False
    if isinstance(raw_modifier, (list, tuple, set)):
        return any(str(item or "").strip() for item in raw_modifier)
    return bool(str(raw_modifier).strip())


def _normalize_service_codes(raw_service_code: Any) -> frozenset[str]:
    if raw_service_code is None:
        return frozenset()
    if isinstance(raw_service_code, (list, tuple, set)):
        return frozenset(str(code or "").strip().zfill(2) for code in raw_service_code if str(code or "").strip())
    single = str(raw_service_code).strip()
    return frozenset({single.zfill(2)}) if single else frozenset()


def _classify_pos_context(billing_class: str, service_codes: frozenset[str]) -> str | None:
    """Classify comparable outpatient POS context and reject inpatient/ED-only professional rows."""
    if billing_class == "institutional":
        if service_codes and service_codes.issubset(_INPATIENT_ONLY_POS_CODES):
            return None
        return "outpatient"
    if not service_codes:
        return "office"
    if service_codes & _OFFICE_POS_CODES:
        return "office"
    if service_codes & _OUTPATIENT_FACILITY_POS_CODES:
        return "facility_outpatient"
    return None


def _parse_rate_cents(raw_rate: Any) -> int | None:
    text_value = str(raw_rate if raw_rate is not None else "").strip()
    if not text_value:
        return None
    try:
        dec_rate = Decimal(text_value)
    except InvalidOperation:
        return None
    if not dec_rate.is_finite() or dec_rate <= 0 or dec_rate > PRECAST_MAX_DOLLARS:
        return None
    cents_dec = (dec_rate * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    cents = int(cents_dec)
    return cents if cents > 0 else None


def coarse_bounds_for_billing_class(billing_class: str) -> tuple[int, int]:
    """Return absolute pre-aggregation sanity bounds (in cents) for one billing class."""
    if billing_class == "institutional":
        return INST_MIN_CENTS, INST_MAX_CENTS
    return PROF_MIN_CENTS, PROF_MAX_CENTS


def parse_comparable_commercial_atom(
    atom: Mapping[str, Any],
    *,
    arrangement: Any,
    rates_as_of: date,
) -> ComparableRateAtom | None:
    """Validate and convert one raw PTG2 price atom into a comparable fixed-dollar rate."""
    if str(arrangement or "").strip().lower() != "ffs":
        return None
    negotiated_type = str(atom.get("negotiated_type") or "").strip().lower()
    if negotiated_type not in ALLOWED_NEGOTIATED_TYPES:
        return None
    billing_class = str(atom.get("billing_class") or "").strip().lower()
    if billing_class not in ALLOWED_BILLING_CLASSES:
        return None
    if _has_modifiers(atom.get("billing_code_modifier")):
        return None
    setting = str(atom.get("setting") or "").strip().lower()
    if setting not in ALLOWED_SETTINGS:
        return None
    pos_context = _classify_pos_context(billing_class, _normalize_service_codes(atom.get("service_code")))
    if pos_context is None:
        return None
    expiration = parse_iso_date(atom.get("expiration_date"))
    if expiration is None or expiration < rates_as_of:
        return None
    rate_cents = _parse_rate_cents(atom.get("negotiated_rate"))
    if rate_cents is None:
        return None
    return ComparableRateAtom(
        billing_class=billing_class,
        negotiated_type=negotiated_type,
        pos_context=pos_context,
        rate_cents=rate_cents,
        expiration_date=expiration,
    )


def integer_median(values: Sequence[int]) -> int:
    """Return exact half-up integer median of a non-empty sequence of integers."""
    ordered = sorted(values)
    count = len(ordered)
    mid = count // 2
    if count % 2 == 1:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid] + 1) // 2


def compute_distinct_npi_median(rates: Sequence[int], *, billing_class: str) -> int | None:
    """Filter raw observations to coarse class bounds, deduplicate cents, and return half-up median."""
    low_c, high_c = coarse_bounds_for_billing_class(billing_class)
    distinct_valid = sorted({int(rate) for rate in rates if low_c <= int(rate) <= high_c})
    if not distinct_valid:
        return None
    return integer_median(distinct_valid)


def percentile_cents(sorted_values: Sequence[int], quantile: float) -> int:
    """Compute half-up linear-interpolated integer-cent quantile from sorted values."""
    count = len(sorted_values)
    if count == 1:
        return sorted_values[0]
    pos = max(0.0, min(1.0, quantile)) * (count - 1)
    low_idx = math.floor(pos)
    high_idx = math.ceil(pos)
    if low_idx == high_idx:
        return sorted_values[low_idx]
    weight = pos - low_idx
    interp = sorted_values[low_idx] * (1.0 - weight) + sorted_values[high_idx] * weight
    return int(math.floor(interp + 0.5))


def _filter_stratum_corridor(
    npi_medians: Mapping[int, int],
    *,
    billing_class: str,
    medicare_ref_cents: int | None,
) -> tuple[dict[int, int], int, int]:
    if billing_class == "professional":
        if medicare_ref_cents is not None and medicare_ref_cents > 0:
            low_cents = max(PROF_MIN_CENTS, int(math.floor(medicare_ref_cents * PROF_MEDICARE_LOW_MULT + 0.5)))
            high_cents = min(PROF_MAX_CENTS, int(math.floor(medicare_ref_cents * PROF_MEDICARE_HIGH_MULT + 0.5)))
        else:
            low_cents, high_cents = PROF_MIN_CENTS, PROF_MAX_CENTS
        filtered_rate_by_npi = {npi: rate for npi, rate in npi_medians.items() if low_cents <= rate <= high_cents}
        return filtered_rate_by_npi, low_cents, high_cents

    # Institutional: two-pass self-calibrating corridor (never cap facility fees against Part B PFS).
    coarse_rate_by_npi = {npi: rate for npi, rate in npi_medians.items() if INST_MIN_CENTS <= rate <= INST_MAX_CENTS}
    if not coarse_rate_by_npi:
        return {}, INST_MIN_CENTS, INST_MAX_CENTS
    raw_median = integer_median(list(coarse_rate_by_npi.values()))
    low_cents = max(INST_MIN_CENTS, int(math.floor(raw_median * INST_SELF_LOW_MULT + 0.5)))
    high_cents = min(INST_MAX_CENTS, int(math.floor(raw_median * INST_SELF_HIGH_MULT + 0.5)))
    filtered_rate_by_npi = {npi: rate for npi, rate in coarse_rate_by_npi.items() if low_cents <= rate <= high_cents}
    return filtered_rate_by_npi, low_cents, high_cents


def _stratum_preference_order(billing_class: str) -> tuple[tuple[str, str], ...]:
    if billing_class == "institutional":
        return (("negotiated", "outpatient"), ("fee schedule", "outpatient"))
    return (
        ("negotiated", "office"),
        ("fee schedule", "office"),
        ("negotiated", "facility_outpatient"),
        ("fee schedule", "facility_outpatient"),
    )


def _choose_preferred_stratum_key(
    strata_by_key: Mapping[tuple[str, str], tuple[dict[int, int], int, int, int]],
    *,
    billing_class: str,
) -> tuple[str, str]:
    preference = _stratum_preference_order(billing_class)
    for key in preference:
        if key in strata_by_key and len(strata_by_key[key][0]) >= MIN_PEER_N:
            return key
    pref_rank_by_key = {key: -idx for idx, key in enumerate(preference)}
    return max(strata_by_key.keys(), key=lambda key: (len(strata_by_key[key][0]), pref_rank_by_key.get(key, -99)))


def _normalize_stratum_input_keys(
    raw_map: Mapping[Any, Any],
    *,
    billing_class: str,
) -> dict[tuple[str, str], Any]:
    default_pos = "outpatient" if billing_class == "institutional" else "office"
    normalized_by_key: dict[tuple[str, str], Any] = {}
    for key, val in raw_map.items():
        if isinstance(key, tuple) and len(key) == 2:
            normalized_by_key[(str(key[0]), str(key[1]))] = val
        else:
            normalized_by_key[(str(key), default_pos)] = val
    return normalized_by_key


def _integer_median_sorted_array(ordered_rates: np.ndarray) -> int:
    count = int(ordered_rates.size)
    mid = count // 2
    if count % 2 == 1:
        return int(ordered_rates[mid])
    return (int(ordered_rates[mid - 1]) + int(ordered_rates[mid]) + 1) // 2


def _percentile_cents_sorted_array(ordered_rates: np.ndarray, quantile: float) -> int:
    count = int(ordered_rates.size)
    if count == 1:
        return int(ordered_rates[0])
    pos = max(0.0, min(1.0, quantile)) * (count - 1)
    low_idx = math.floor(pos)
    high_idx = math.ceil(pos)
    if low_idx == high_idx:
        return int(ordered_rates[low_idx])
    weight = pos - low_idx
    interp = int(ordered_rates[low_idx]) * (1.0 - weight) + int(ordered_rates[high_idx]) * weight
    return int(math.floor(interp + 0.5))


def _filter_stratum_corridor_arrays(
    npis: np.ndarray,
    rates: np.ndarray,
    *,
    billing_class: str,
    medicare_ref_cents: int | None,
) -> tuple[np.ndarray, np.ndarray, int, int]:
    if billing_class == "professional":
        if medicare_ref_cents is not None and medicare_ref_cents > 0:
            low_cents = max(PROF_MIN_CENTS, int(math.floor(medicare_ref_cents * PROF_MEDICARE_LOW_MULT + 0.5)))
            high_cents = min(PROF_MAX_CENTS, int(math.floor(medicare_ref_cents * PROF_MEDICARE_HIGH_MULT + 0.5)))
        else:
            low_cents, high_cents = PROF_MIN_CENTS, PROF_MAX_CENTS
        mask = (rates >= low_cents) & (rates <= high_cents)
        return npis[mask], rates[mask], low_cents, high_cents

    coarse_mask = (rates >= INST_MIN_CENTS) & (rates <= INST_MAX_CENTS)
    coarse_npis = npis[coarse_mask]
    coarse_rates = rates[coarse_mask]
    if coarse_rates.size == 0:
        return coarse_npis, coarse_rates, INST_MIN_CENTS, INST_MAX_CENTS
    raw_median = _integer_median_sorted_array(np.sort(coarse_rates))
    low_cents = max(INST_MIN_CENTS, int(math.floor(raw_median * INST_SELF_LOW_MULT + 0.5)))
    high_cents = min(INST_MAX_CENTS, int(math.floor(raw_median * INST_SELF_HIGH_MULT + 0.5)))
    mask = (coarse_rates >= low_cents) & (coarse_rates <= high_cents)
    return coarse_npis[mask], coarse_rates[mask], low_cents, high_cents


def _build_benchmark_stratum_from_sorted_rates(
    *,
    code_identity: tuple[str, str, str],
    selected_key: tuple[str, str],
    ordered_rates: np.ndarray,
    corridor_bounds: tuple[int, int],
    pset_count: int,
    medicare_ref_cents: int | None,
    force_ineligible: bool,
) -> BenchmarkStratum:
    code_system, code, billing_class = code_identity
    selected_type, selected_pos = selected_key
    low_c, high_c = corridor_bounds
    peer_n = int(ordered_rates.size)
    p50_c = _integer_median_sorted_array(ordered_rates)
    comm_to_med = (
        round_half_up_2(p50_c / medicare_ref_cents)
        if medicare_ref_cents is not None and medicare_ref_cents > 0
        else None
    )
    return BenchmarkStratum(
        code_system=code_system,
        code=code,
        billing_class=billing_class,
        negotiated_type_used=selected_type,
        is_eligible=(peer_n >= MIN_PEER_N) and not force_ineligible,
        peer_n=peer_n,
        provider_set_n=pset_count,
        p10_cents=_percentile_cents_sorted_array(ordered_rates, 0.10),
        p20_cents=_percentile_cents_sorted_array(ordered_rates, 0.20),
        p40_cents=_percentile_cents_sorted_array(ordered_rates, 0.40),
        p50_cents=p50_c,
        p60_cents=_percentile_cents_sorted_array(ordered_rates, 0.60),
        p80_cents=_percentile_cents_sorted_array(ordered_rates, 0.80),
        p90_cents=_percentile_cents_sorted_array(ordered_rates, 0.90),
        medicare_ref_cents=medicare_ref_cents,
        sanity_low_cents=low_c,
        sanity_high_cents=high_c,
        commercial_to_medicare_median=comm_to_med,
        npi_rate_cents={},
        pos_context_used=selected_pos,
    )


def select_benchmark_stratum_arrays(
    *,
    code_system: str,
    code: str,
    billing_class: str,
    resolve_stratum_arrays: Callable[[tuple[str, str]], tuple[np.ndarray, np.ndarray] | None],
    provider_sets_by_type: Mapping[tuple[str, str], int],
    medicare_ref_cents: int | None,
    force_ineligible: bool = False,
) -> tuple[BenchmarkStratum | None, np.ndarray, np.ndarray]:
    """Select one benchmark stratum directly from NumPy arrays without materializing Python NPI dicts."""
    best_choice: tuple[tuple[str, str], np.ndarray, np.ndarray, int, int, int] | None = None
    for stratum_key in _stratum_preference_order(billing_class):
        resolved = resolve_stratum_arrays(stratum_key)
        if resolved is None or resolved[0].size == 0:
            continue
        filt_npis, filt_rates, low_c, high_c = _filter_stratum_corridor_arrays(
            resolved[0],
            resolved[1],
            billing_class=billing_class,
            medicare_ref_cents=medicare_ref_cents,
        )
        if filt_npis.size == 0:
            continue
        pset_count = int(provider_sets_by_type.get(stratum_key, 0))
        if int(filt_npis.size) >= MIN_PEER_N:
            best_choice = (stratum_key, filt_npis, filt_rates, low_c, high_c, pset_count)
            break
        if best_choice is None or int(filt_npis.size) > int(best_choice[1].size):
            best_choice = (stratum_key, filt_npis, filt_rates, low_c, high_c, pset_count)
    if best_choice is None:
        return None, np.empty(0, dtype=np.uint64), np.empty(0, dtype=np.uint32)
    selected_key, win_npis, win_rates, low_c, high_c, pset_count = best_choice
    stratum = _build_benchmark_stratum_from_sorted_rates(
        code_identity=(code_system, code, billing_class),
        selected_key=selected_key,
        ordered_rates=np.sort(win_rates),
        corridor_bounds=(low_c, high_c),
        pset_count=pset_count,
        medicare_ref_cents=medicare_ref_cents,
        force_ineligible=force_ineligible,
    )
    return stratum, win_npis, win_rates


def select_benchmark_stratum(
    *,
    code_system: str,
    code: str,
    billing_class: str,
    npi_medians_by_type: Mapping[Any, Mapping[int, int]],
    provider_sets_by_type: Mapping[Any, int],
    medicare_ref_cents: int | None,
    force_ineligible: bool = False,
) -> BenchmarkStratum | None:
    """Select one pure (negotiated_type, pos_context) stratum without pooling heterogeneous rates."""
    norm_medians = _normalize_stratum_input_keys(npi_medians_by_type, billing_class=billing_class)
    norm_psets = _normalize_stratum_input_keys(provider_sets_by_type, billing_class=billing_class)
    strata_by_key: dict[tuple[str, str], tuple[dict[int, int], int, int, int]] = {}
    for stratum_key in _stratum_preference_order(billing_class):
        raw_map = norm_medians.get(stratum_key)
        if not raw_map:
            continue
        filtered_rates, low_c, high_c = _filter_stratum_corridor(
            raw_map,
            billing_class=billing_class,
            medicare_ref_cents=medicare_ref_cents,
        )
        if filtered_rates:
            strata_by_key[stratum_key] = (filtered_rates, low_c, high_c, int(norm_psets.get(stratum_key, 0)))
    if not strata_by_key:
        return None
    selected_key = _choose_preferred_stratum_key(strata_by_key, billing_class=billing_class)
    selected_type, selected_pos = selected_key
    filtered_map, low_c, high_c, pset_count = strata_by_key[selected_key]
    ordered_rates = sorted(filtered_map.values())
    peer_n = len(ordered_rates)
    p50_c = integer_median(ordered_rates)
    comm_to_med = (
        round_half_up_2(p50_c / medicare_ref_cents)
        if medicare_ref_cents is not None and medicare_ref_cents > 0
        else None
    )
    return BenchmarkStratum(
        code_system=code_system,
        code=code,
        billing_class=billing_class,
        negotiated_type_used=selected_type,
        is_eligible=(peer_n >= MIN_PEER_N) and not force_ineligible,
        peer_n=peer_n,
        provider_set_n=pset_count,
        p10_cents=percentile_cents(ordered_rates, 0.10),
        p20_cents=percentile_cents(ordered_rates, 0.20),
        p40_cents=percentile_cents(ordered_rates, 0.40),
        p50_cents=p50_c,
        p60_cents=percentile_cents(ordered_rates, 0.60),
        p80_cents=percentile_cents(ordered_rates, 0.80),
        p90_cents=percentile_cents(ordered_rates, 0.90),
        medicare_ref_cents=medicare_ref_cents,
        sanity_low_cents=low_c,
        sanity_high_cents=high_c,
        commercial_to_medicare_median=comm_to_med,
        npi_rate_cents=filtered_map,
        pos_context_used=selected_pos,
    )


def resolve_canonical_billing_class(
    *,
    entity_type_code: int | None,
    provider_class: str | None,
    has_care_compare: bool,
    available_classes: Sequence[str],
) -> str | None:
    """Resolve canonical commercial billing class using NPPES-first policy (never class-shop)."""
    available_class_set = {str(cls).strip().lower() for cls in available_classes if cls}
    norm_class = str(provider_class or "").strip().lower()

    if entity_type_code == 1 or norm_class == "clinician":
        return "professional" if "professional" in available_class_set else None
    if entity_type_code == 2:
        if has_care_compare or norm_class == "facility":
            return "institutional" if "institutional" in available_class_set else None
        if "professional" in available_class_set:
            return "professional"
        return "institutional" if "institutional" in available_class_set else None
    return None


def cap_normalized_weights(weights: Sequence[float]) -> list[float]:
    """Normalize weights with permanent water-filling saturation at MAX_WEIGHT_SHARE_MULTI_CODE."""
    count = len(weights)
    if count == 0:
        return []
    clean_weights = [max(float(weight), 0.0) for weight in weights]
    total = sum(clean_weights)
    if total <= 0.0:
        return [1.0 / count] * count
    if count < 3:
        return [weight / total for weight in clean_weights]

    saturated_indices: set[int] = set()
    shares = [0.0] * count
    while True:
        remaining_mass = 1.0 - len(saturated_indices) * MAX_WEIGHT_SHARE_MULTI_CODE
        active_indices = [idx for idx in range(count) if idx not in saturated_indices]
        if not active_indices or remaining_mass <= 1e-12:
            break
        active_sum = sum(clean_weights[idx] for idx in active_indices)
        if active_sum <= 0.0:
            equal_share = remaining_mass / len(active_indices)
            for idx in active_indices:
                shares[idx] = equal_share
            break
        newly_saturated_indices: list[int] = []
        for idx in active_indices:
            candidate_share = remaining_mass * (clean_weights[idx] / active_sum)
            if candidate_share > MAX_WEIGHT_SHARE_MULTI_CODE + 1e-12:
                newly_saturated_indices.append(idx)
            else:
                shares[idx] = candidate_share
        if not newly_saturated_indices:
            break
        for idx in newly_saturated_indices:
            saturated_indices.add(idx)
            shares[idx] = MAX_WEIGHT_SHARE_MULTI_CODE
    return shares


def _float_median(values: Sequence[float]) -> float:
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2 == 1:
        return ordered[mid]
    return 0.5 * (ordered[mid - 1] + ordered[mid])


def aggregate_commercial_basket(
    entries: Sequence[tuple[int, int, float, int]],
    *,
    basket_kind: str,
    billing_class: str,
    codes_considered: int,
    total_target_weight: float | None = None,
) -> CommercialBasketInputs | None:
    """Aggregate matched (provider_cents, peer_p50_cents, weight, peer_n) into log-ratio stats."""
    valid_entries = [
        (prov_c, peer_c, max(float(weight), 0.0), int(peer_n))
        for prov_c, peer_c, weight, peer_n in entries
        if prov_c > 0 and peer_c > 0 and peer_n >= MIN_PEER_N
    ]
    if not valid_entries:
        return None

    raw_weights = [weight if weight > 0.0 else 1.0 for _, _, weight, _ in valid_entries]
    matched_raw_weight = sum(weight for _, _, weight, _ in valid_entries)
    weight_coverage = (
        min(1.0, matched_raw_weight / total_target_weight)
        if total_target_weight is not None and total_target_weight > 0.0
        else min(1.0, len(valid_entries) / max(codes_considered, 1))
    )
    norm_weights = cap_normalized_weights(raw_weights)
    clipped_logs = [
        max(-INDIVIDUAL_LOG_RATIO_CLIP, min(INDIVIDUAL_LOG_RATIO_CLIP, math.log(prov_c / peer_c)))
        for prov_c, peer_c, _, _ in valid_entries
    ]
    log_rr = sum(weight * log_val for weight, log_val in zip(norm_weights, clipped_logs))
    med_log = _float_median(clipped_logs)
    mad = _float_median([abs(log_val - med_log) for log_val in clipped_logs])
    sum_w_sq = sum(weight * weight for weight in norm_weights)
    effective_n = (1.0 / sum_w_sq) if sum_w_sq > 0.0 else float(len(valid_entries))
    return CommercialBasketInputs(
        basket_kind=basket_kind,
        billing_class=billing_class,
        log_rr=log_rr,
        log_rr_mad=mad,
        effective_code_n=effective_n,
        weight_coverage=weight_coverage,
        codes_considered=max(int(codes_considered), len(valid_entries)),
        codes_matched=len(valid_entries),
        min_peer_n=min(peer_n for _, _, _, peer_n in valid_entries),
    )


def compute_commercial_confidence(inputs: CommercialBasketInputs) -> float:
    """Compute commercial confidence (0-100) from N_eff, min_peer_n, and median-centered MAD."""
    n_factor = min(1.0, math.sqrt(max(inputs.effective_code_n, 0.0) / CONFIDENCE_TARGET_EFFECTIVE_CODES))
    peer_factor = min(1.0, math.sqrt(max(inputs.min_peer_n, 0) / CONFIDENCE_TARGET_PEER_N))
    disp_factor = math.exp(-max(inputs.log_rr_mad, 0.0))
    raw_conf = 100.0 * n_factor * peer_factor * disp_factor
    if inputs.codes_matched <= 1:
        raw_conf = min(raw_conf, CONFIDENCE_CAP_ONE_CODE)
    elif inputs.codes_matched == 2:
        raw_conf = min(raw_conf, CONFIDENCE_CAP_TWO_CODES)
    return round_half_up_2(max(0.0, min(100.0, raw_conf)))


def extract_medicare_baseline(medicare_cost_efficiency: Mapping[str, Any] | None) -> dict[str, Any]:
    """Extract the strict 5-field medicare_baseline contract from an existing cost_efficiency object."""
    if isinstance(medicare_cost_efficiency, Mapping):
        existing = medicare_cost_efficiency.get("medicare_baseline")
        if isinstance(existing, Mapping) and existing.get("source"):
            return {
                "source": str(existing["source"]),
                "score_0_100": existing.get("score_0_100"),
                "cost_level": existing.get("cost_level"),
                "risk_ratio_point": existing.get("risk_ratio_point"),
                "confidence_0_100": existing.get("confidence_0_100"),
            }
        source = str(medicare_cost_efficiency.get("source") or "unavailable")
        if source in {"medicare_claims", "peer_estimated", "unavailable"}:
            return {
                "source": source,
                "score_0_100": medicare_cost_efficiency.get("score_0_100"),
                "cost_level": medicare_cost_efficiency.get("cost_level"),
                "risk_ratio_point": medicare_cost_efficiency.get("risk_ratio_point"),
                "confidence_0_100": medicare_cost_efficiency.get("confidence_0_100"),
            }
    return {
        "source": "unavailable",
        "score_0_100": None,
        "cost_level": None,
        "risk_ratio_point": None,
        "confidence_0_100": None,
    }


def compute_commercial_cost_efficiency(
    inputs: CommercialBasketInputs,
    *,
    release_month: str | None,
    medicare_cost_efficiency: Mapping[str, Any] | None,
    extra_reasons: Sequence[str] = (),
) -> dict[str, Any]:
    """Compute primary commercial_ptg cost_efficiency reusing Phase 1 logistic and dollar-tier math."""
    clipped_log_rr = max(-INDIVIDUAL_LOG_RATIO_CLIP, min(INDIVIDUAL_LOG_RATIO_CLIP, inputs.log_rr))
    exact_rr = math.exp(clipped_log_rr)
    score = logistic_score_from_rr(exact_rr)
    level = cost_level_from_rr(exact_rr)
    rr_display = round(exact_rr, 6)
    conf = compute_commercial_confidence(inputs)
    baseline = extract_medicare_baseline(medicare_cost_efficiency)
    split_version = (
        str(medicare_cost_efficiency.get("model_version") or "").strip()
        if isinstance(medicare_cost_efficiency, Mapping)
        else ""
    ) or SPLIT_MODEL_VERSION
    reasons = [str(reason) for reason in extra_reasons if reason]
    if inputs.codes_matched < 3 and "limited_commercial_code_basket" not in reasons:
        reasons.append("limited_commercial_code_basket")
    return {
        "model_version": split_version,
        "source": "commercial_ptg",
        "score_0_100": score,
        "cost_level": level,
        "risk_ratio_point": rr_display,
        "ci_90": None,
        "confidence_0_100": conf,
        "confidence_band": confidence_band_from_score(conf),
        "benchmark_method": "same_plan_peer_median",
        "plan": {
            "release_month": release_month,
            "status": "scored",
            "basket_kind": inputs.basket_kind,
            "billing_class": inputs.billing_class,
            "codes_considered": int(inputs.codes_considered),
            "codes_matched": int(inputs.codes_matched),
            "min_peer_n": int(inputs.min_peer_n),
        },
        "medicare_baseline": baseline,
        "reasons": reasons,
    }


def attach_commercial_plan_fallback(
    medicare_cost_efficiency: Mapping[str, Any] | None,
    status_request: CommercialPlanStatusRequest,
) -> dict[str, Any]:
    """Preserve Medicare baseline as primary cost_efficiency while recording commercial plan status."""
    base = (
        dict(medicare_cost_efficiency)
        if isinstance(medicare_cost_efficiency, Mapping)
        else {
            "model_version": SPLIT_MODEL_VERSION,
            "source": "unavailable",
            "score_0_100": None,
            "cost_level": None,
            "risk_ratio_point": None,
            "ci_90": None,
            "confidence_0_100": None,
            "confidence_band": "none",
            "benchmark_method": None,
            "medicare_baseline": extract_medicare_baseline(None),
            "reasons": [],
        }
    )
    reasons = [str(reason) for reason in (base.get("reasons") or []) if reason]
    for extra in status_request.extra_reasons:
        if extra and extra not in reasons:
            reasons.append(extra)
    base["plan"] = {
        "release_month": status_request.release_month,
        "status": status_request.status,
        "basket_kind": status_request.basket_kind,
        "billing_class": status_request.billing_class,
        "codes_considered": int(status_request.codes_considered),
        "codes_matched": int(status_request.codes_matched),
        "min_peer_n": status_request.min_peer_n,
    }
    base["medicare_baseline"] = extract_medicare_baseline(base)
    base["reasons"] = reasons
    return base
