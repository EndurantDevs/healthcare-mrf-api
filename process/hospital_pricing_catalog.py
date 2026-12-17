# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Curated shoppable CPT catalog, plausibility filters, and distribution statistics."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

MAX_PLAUSIBLE_PRICE_USD = 500_000.0
MIN_LAB_PRICE_USD = 5.0
MIN_OFFICE_DIAG_PRICE_USD = 15.0
MIN_IMAGING_MODERATE_PRICE_USD = 50.0
MIN_HIGH_ACUITY_PRICE_USD = 100.0
MIN_SURGERY_JOINT_PRICE_USD = 1_000.0
MIN_DEFAULT_EXTRA_PRICE_USD = 5.0
MIN_PAIRED_HOSPITALS = 3
MIN_QUANTILE_HOSPITALS = 3
MIN_STATE_HOSPITALS_PRICED = 3
MIN_METRO_HOSPITALS_PRICED = 3


class HospitalPricingSourceUnavailableError(RuntimeError):
    """Raised when published hospital price sources or packed blocks are unavailable."""


@dataclass(frozen=True, slots=True)
class ShoppableProcedure:
    """Metadata and plausibility bounds for one curated hospital procedure."""

    code_type: str
    code: str
    name: str
    category: str
    min_price_usd: float
    preferred_setting: str = "outpatient"


@dataclass(frozen=True, slots=True)
class PriceObservation:
    """One deduplicated hospital-level facility standard charge observation."""

    gross_charge: float | None
    discounted_cash: float | None
    minimum: float | None
    maximum: float | None
    gross_to_cash_ratio: float | None = None
    cash_beats_max_share: float | None = None
    use_derived_pairs: bool = True

    def paired_gross_to_cash_ratio(self) -> float | None:
        """Return the same-row gross-to-cash ratio without mixing unrelated charge rows."""
        if self.gross_to_cash_ratio is not None:
            return self.gross_to_cash_ratio
        if (
            self.use_derived_pairs
            and self.gross_charge is not None
            and self.discounted_cash is not None
            and self.discounted_cash > 0
        ):
            return self.gross_charge / self.discounted_cash
        return None

    def paired_cash_beats_max_share(self) -> float | None:
        """Return the same-row cash-below-max indicator without mixing unrelated charge rows."""
        if self.cash_beats_max_share is not None:
            return self.cash_beats_max_share
        if self.use_derived_pairs and self.discounted_cash is not None and self.maximum is not None:
            return 1.0 if self.discounted_cash < self.maximum else 0.0
        return None


CURATED_SHOPPABLE_PROCEDURES: tuple[ShoppableProcedure, ...] = (
    ShoppableProcedure(
        "CPT", "70553", "Brain MRI w/ & w/o contrast", "Imaging", MIN_HIGH_ACUITY_PRICE_USD, "outpatient"
    ),
    ShoppableProcedure(
        "CPT", "72148", "Lumbar spine MRI w/o contrast", "Imaging", MIN_HIGH_ACUITY_PRICE_USD, "outpatient"
    ),
    ShoppableProcedure(
        "CPT", "73721", "Knee/joint MRI w/o contrast", "Imaging", MIN_HIGH_ACUITY_PRICE_USD, "outpatient"
    ),
    ShoppableProcedure("CPT", "71260", "CT chest w/ contrast", "Imaging", MIN_IMAGING_MODERATE_PRICE_USD, "outpatient"),
    ShoppableProcedure(
        "CPT", "74177", "CT abdomen & pelvis w/ contrast", "Imaging", MIN_IMAGING_MODERATE_PRICE_USD, "outpatient"
    ),
    ShoppableProcedure(
        "CPT", "77067", "Screening mammography bilateral", "Imaging", MIN_IMAGING_MODERATE_PRICE_USD, "outpatient"
    ),
    ShoppableProcedure("CPT", "99283", "ER visit Level 3", "Emergency", MIN_HIGH_ACUITY_PRICE_USD, "outpatient"),
    ShoppableProcedure("CPT", "99284", "ER visit Level 4", "Emergency", MIN_HIGH_ACUITY_PRICE_USD, "outpatient"),
    ShoppableProcedure("CPT", "99285", "ER visit Level 5", "Emergency", MIN_HIGH_ACUITY_PRICE_USD, "outpatient"),
    ShoppableProcedure("CPT", "45378", "Diagnostic colonoscopy", "Endoscopy", MIN_HIGH_ACUITY_PRICE_USD, "outpatient"),
    ShoppableProcedure(
        "CPT", "43239", "Upper GI endoscopy w/ biopsy", "Endoscopy", MIN_HIGH_ACUITY_PRICE_USD, "outpatient"
    ),
    ShoppableProcedure("CPT", "80053", "Comprehensive metabolic panel", "Laboratory", MIN_LAB_PRICE_USD, "outpatient"),
    ShoppableProcedure(
        "CPT", "99213", "Established office visit Level 3", "Outpatient", MIN_OFFICE_DIAG_PRICE_USD, "outpatient"
    ),
    ShoppableProcedure(
        "CPT", "99203", "New patient office visit Level 3", "Outpatient", MIN_OFFICE_DIAG_PRICE_USD, "outpatient"
    ),
    ShoppableProcedure(
        "CPT", "93000", "Electrocardiogram ECG complete", "Diagnostics", MIN_OFFICE_DIAG_PRICE_USD, "outpatient"
    ),
    ShoppableProcedure("CPT", "71046", "Chest X-ray 2 views", "Imaging", MIN_OFFICE_DIAG_PRICE_USD, "outpatient"),
    ShoppableProcedure("CPT", "27447", "Total knee replacement", "Surgery", MIN_SURGERY_JOINT_PRICE_USD, "inpatient"),
    ShoppableProcedure("CPT", "45380", "Colonoscopy with biopsy", "Endoscopy", MIN_HIGH_ACUITY_PRICE_USD, "outpatient"),
)

CURATED_PROCEDURE_BY_KEY: Mapping[tuple[str, str], ShoppableProcedure] = {
    (proc.code_type, proc.code): proc for proc in CURATED_SHOPPABLE_PROCEDURES
}

CURATED_PROCEDURE_BY_CODE: Mapping[str, ShoppableProcedure] = {proc.code: proc for proc in CURATED_SHOPPABLE_PROCEDURES}


def parse_plausible_amount(
    raw_amount: object,
    *,
    min_usd: float = MIN_LAB_PRICE_USD,
    max_usd: float = MAX_PLAUSIBLE_PRICE_USD,
) -> float | None:
    """Parse one numeric charge amount and discard sentinel or implausible outliers."""
    if raw_amount is None or isinstance(raw_amount, bool):
        return None
    if isinstance(raw_amount, (int, float, Decimal)):
        parsed = float(raw_amount)
    elif isinstance(raw_amount, str):
        stripped = raw_amount.strip()
        if not stripped:
            return None
        try:
            parsed = float(stripped)
        except ValueError:
            return None
    else:
        return None
    if not math.isfinite(parsed) or parsed < min_usd or parsed >= max_usd:
        return None
    return parsed


def _charge_priority_rank(charge_entry: Mapping[str, Any], *, preferred_setting: str) -> tuple[int, int, int]:
    setting = str(charge_entry.get("setting") or "").strip().lower()
    if setting == preferred_setting:
        setting_rank = 0
    elif setting == "both":
        setting_rank = 1
    else:
        setting_rank = 2
    billing_class = str(charge_entry.get("billing_class") or "").strip().lower()
    billing_rank = 0 if billing_class == "facility" else (1 if billing_class == "both" else 2)
    modifier_rank = 1 if charge_entry.get("modifier_codes") else 0
    return (setting_rank, billing_rank, modifier_rank)


def _extract_plausible_row(
    charge_entry: Mapping[str, Any],
    *,
    min_price_usd: float,
) -> PriceObservation | None:
    billing_class = str(charge_entry.get("billing_class") or "").strip().lower()
    if billing_class == "professional":
        return None
    gross = parse_plausible_amount(charge_entry.get("gross_charge"), min_usd=min_price_usd)
    cash = parse_plausible_amount(charge_entry.get("discounted_cash"), min_usd=min_price_usd)
    min_neg = parse_plausible_amount(charge_entry.get("minimum"), min_usd=min_price_usd)
    max_neg = parse_plausible_amount(charge_entry.get("maximum"), min_usd=min_price_usd)
    if min_neg is not None and max_neg is not None and min_neg > max_neg:
        min_neg = None
        max_neg = None
    if gross is None and cash is None and min_neg is None and max_neg is None:
        return None
    row_ratio = (gross / cash) if (gross is not None and cash is not None and cash > 0) else None
    row_beats = (1.0 if cash < max_neg else 0.0) if (cash is not None and max_neg is not None) else None
    return PriceObservation(
        gross_charge=gross,
        discounted_cash=cash,
        minimum=min_neg,
        maximum=max_neg,
        gross_to_cash_ratio=row_ratio,
        cash_beats_max_share=row_beats,
        use_derived_pairs=False,
    )


def select_version_observation(
    charge_entries: Sequence[Mapping[str, Any]],
    *,
    min_price_usd: float = MIN_LAB_PRICE_USD,
    preferred_setting: str = "outpatient",
) -> PriceObservation | None:
    """Collapse a version's facility charges for one code into one consistent observation."""
    ranked_candidates: list[tuple[tuple[int, int, int], PriceObservation]] = []
    for charge_entry in charge_entries:
        obs = _extract_plausible_row(charge_entry, min_price_usd=min_price_usd)
        if obs is not None:
            ranked_candidates.append((_charge_priority_rank(charge_entry, preferred_setting=preferred_setting), obs))
    if not ranked_candidates:
        return None
    best_rank = min(rank for rank, _obs in ranked_candidates)
    selected_observations = [obs for rank, obs in ranked_candidates if rank == best_rank]
    gross_amounts = sorted(obs.gross_charge for obs in selected_observations if obs.gross_charge is not None)
    cash_amounts = sorted(obs.discounted_cash for obs in selected_observations if obs.discounted_cash is not None)
    min_amounts = sorted(obs.minimum for obs in selected_observations if obs.minimum is not None)
    max_amounts = sorted(obs.maximum for obs in selected_observations if obs.maximum is not None)
    row_ratios = sorted(obs.gross_to_cash_ratio for obs in selected_observations if obs.gross_to_cash_ratio is not None)
    row_beats = [obs.cash_beats_max_share for obs in selected_observations if obs.cash_beats_max_share is not None]
    return PriceObservation(
        gross_charge=linear_quantile(gross_amounts, 0.5),
        discounted_cash=linear_quantile(cash_amounts, 0.5),
        minimum=linear_quantile(min_amounts, 0.5),
        maximum=linear_quantile(max_amounts, 0.5),
        gross_to_cash_ratio=linear_quantile(row_ratios, 0.5),
        cash_beats_max_share=(sum(row_beats) / len(row_beats)) if row_beats else None,
        use_derived_pairs=False,
    )


def linear_quantile(sorted_numbers: Sequence[float], fraction: float) -> float | None:
    """Compute a linearly interpolated quantile matching PostgreSQL percentile_cont."""
    count = len(sorted_numbers)
    if count == 0:
        return None
    if count == 1:
        return float(sorted_numbers[0])
    position = max(0.0, min(1.0, fraction)) * (count - 1)
    lower_idx = int(math.floor(position))
    upper_idx = int(math.ceil(position))
    if lower_idx == upper_idx:
        return float(sorted_numbers[lower_idx])
    weight = position - lower_idx
    return float(sorted_numbers[lower_idx] * (1.0 - weight) + sorted_numbers[upper_idx] * weight)


def round_metric(number: float | None, digits: int = 2) -> float | None:
    """Round an optional finite float for deterministic JSON serialization."""
    if number is None or not math.isfinite(number):
        return None
    return round(float(number), digits)


def summarize_price_observations(observations: Sequence[PriceObservation]) -> dict[str, Any]:
    """Compute paired-observation medians, p10/p90 bounds, markup, and cash-vs-max statistics."""
    gross_amounts = sorted(obs.gross_charge for obs in observations if obs.gross_charge is not None)
    cash_amounts = sorted(obs.discounted_cash for obs in observations if obs.discounted_cash is not None)
    min_amounts = sorted(obs.minimum for obs in observations if obs.minimum is not None)
    max_amounts = sorted(obs.maximum for obs in observations if obs.maximum is not None)
    paired_ratios = sorted(ratio for obs in observations if (ratio := obs.paired_gross_to_cash_ratio()) is not None)
    paired_beats = [share for obs in observations if (share := obs.paired_cash_beats_max_share()) is not None]

    gross_median = linear_quantile(gross_amounts, 0.5) if len(gross_amounts) >= MIN_QUANTILE_HOSPITALS else None
    gross_p10 = linear_quantile(gross_amounts, 0.1) if len(gross_amounts) >= MIN_QUANTILE_HOSPITALS else None
    gross_p90 = linear_quantile(gross_amounts, 0.9) if len(gross_amounts) >= MIN_QUANTILE_HOSPITALS else None
    cash_median = linear_quantile(cash_amounts, 0.5) if len(cash_amounts) >= MIN_QUANTILE_HOSPITALS else None
    cash_p10 = linear_quantile(cash_amounts, 0.1) if len(cash_amounts) >= MIN_QUANTILE_HOSPITALS else None
    cash_p90 = linear_quantile(cash_amounts, 0.9) if len(cash_amounts) >= MIN_QUANTILE_HOSPITALS else None
    min_median = linear_quantile(min_amounts, 0.5) if len(min_amounts) >= MIN_QUANTILE_HOSPITALS else None
    max_median = linear_quantile(max_amounts, 0.5) if len(max_amounts) >= MIN_QUANTILE_HOSPITALS else None
    spread = (cash_p90 / cash_p10) if (cash_p10 is not None and cash_p10 > 0 and cash_p90 is not None) else None
    gross_to_cash = linear_quantile(paired_ratios, 0.5) if len(paired_ratios) >= MIN_PAIRED_HOSPITALS else None
    cash_beats_sum = sum(paired_beats)
    cash_beats_share = (cash_beats_sum / len(paired_beats)) if len(paired_beats) >= MIN_PAIRED_HOSPITALS else None
    return {
        "hospitals_priced": len(observations),
        "gross_median": round_metric(gross_median, 2),
        "gross_p10": round_metric(gross_p10, 2),
        "gross_p90": round_metric(gross_p90, 2),
        "cash_median": round_metric(cash_median, 2),
        "cash_p10": round_metric(cash_p10, 2),
        "cash_p90": round_metric(cash_p90, 2),
        "p90_to_p10_spread": round_metric(spread, 2),
        "min_negotiated_median": round_metric(min_median, 2),
        "max_negotiated_median": round_metric(max_median, 2),
        "gross_to_cash_ratio": round_metric(gross_to_cash, 2),
        "cash_beats_max_share": round_metric(cash_beats_share, 4),
        "cash_beats_max_sum": cash_beats_sum,
        "cash_vs_max_pair_count": len(paired_beats),
    }
