# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Canonical v4.0 mathematical scoring kernel shared by SQL materialization and live APIs."""

from __future__ import annotations

import math
import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

MODEL_VERSION_V3 = "v3.1"
MODEL_VERSION_V4 = "v4.0"
MODEL_VERSION_V41 = "v4.1"
MODEL_VERSION_V50 = "v5.0"
DEFAULT_PROVIDER_QUALITY_MODEL_VERSION = MODEL_VERSION_V50
PROVIDER_QUALITY_MODEL_VERSION_ENV = "HLTHPRT_PROVIDER_QUALITY_MODEL_VERSION"
MODEL_VERSION_UNSUPPORTED = "unsupported"
_SEMVER_KERNEL_RE = re.compile(r"^v(\d+)\.(\d+)(?:\.\d+)?$")


def resolve_configured_model_version() -> str:
    """Resolve the active provider-quality model version from environment or canonical default."""
    return (
        str(os.getenv(PROVIDER_QUALITY_MODEL_VERSION_ENV, DEFAULT_PROVIDER_QUALITY_MODEL_VERSION)).strip()
        or DEFAULT_PROVIDER_QUALITY_MODEL_VERSION
    )


# Frozen v3.1 domain weights retained for rolling-deploy compatibility against v3.1 generations.
WEIGHT_COST_V3 = 0.40
WEIGHT_APPROPRIATENESS_V3 = 0.20
WEIGHT_EFFECTIVENESS_V3 = 0.40

BASE_DOMAIN_WEIGHTS_V3: dict[str, float] = {
    "cost": WEIGHT_COST_V3,
    "appropriateness": WEIGHT_APPROPRIATENESS_V3,
    "effectiveness": WEIGHT_EFFECTIVENESS_V3,
}

# Active v4.0 domain weights (Rx explicitly zero; preserves 60% claims / 40% QPP pillar split).
WEIGHT_COST = 0.50
WEIGHT_APPROPRIATENESS = 0.10
WEIGHT_EFFECTIVENESS = 0.40
WEIGHT_RX = 0.0

BASE_DOMAIN_WEIGHTS: dict[str, float] = {
    "cost": WEIGHT_COST,
    "appropriateness": WEIGHT_APPROPRIATENESS,
    "effectiveness": WEIGHT_EFFECTIVENESS,
}


def resolve_scoring_kernel(model_version: Any) -> str:
    """Resolve an explicit scoring kernel ('v3.1', 'v4.0', 'v4.1', 'v5.0') or 'unsupported'."""
    cleaned = str(model_version or "").strip().lower()
    if not cleaned:
        return MODEL_VERSION_V3
    match = _SEMVER_KERNEL_RE.fullmatch(cleaned)
    if not match:
        return MODEL_VERSION_UNSUPPORTED
    major, minor = int(match.group(1)), int(match.group(2))
    if major == 5 and minor == 0:
        return MODEL_VERSION_V50
    if major == 4 and minor == 1:
        return MODEL_VERSION_V41
    if major == 4 and minor == 0:
        return MODEL_VERSION_V4
    if major in {2, 3}:
        return MODEL_VERSION_V3
    return MODEL_VERSION_UNSUPPORTED


def is_supported_model_version(model_version: Any) -> bool:
    """Return True when a model version maps to an explicitly supported scoring kernel."""
    return resolve_scoring_kernel(model_version) != MODEL_VERSION_UNSUPPORTED


def is_v4_model_version(model_version: Any) -> bool:
    """Return True when a model version uses a v4.0+ scoring kernel (v4.0, v4.1, or v5.0)."""
    return resolve_scoring_kernel(model_version) in {MODEL_VERSION_V4, MODEL_VERSION_V41, MODEL_VERSION_V50}


def is_v41_model_version(model_version: Any) -> bool:
    """Return True when a model version targets the v4.1+ scoring kernel (v4.1 or v5.0)."""
    return resolve_scoring_kernel(model_version) in {MODEL_VERSION_V41, MODEL_VERSION_V50}


def is_v50_model_version(model_version: Any) -> bool:
    """Return True when a model version targets the v5.0 scoring kernel."""
    return resolve_scoring_kernel(model_version) == MODEL_VERSION_V50


# Logistic score and z-quantiles.
LOGISTIC_K = 3.75
Z_75 = 1.1503493803760079
Z_90 = 1.6448536269514722

# Symmetric tier and cost-level thresholds.
HIGH_TIER_RR_MAX = 1.0 / 1.15
LOW_TIER_RR_MIN = 1.15
MIN_TIER_CONFIDENCE = 55.0
HIGH_CONFIDENCE_BAND_MIN = 80.0
MEDIUM_CONFIDENCE_BAND_MIN = 55.0
ESTIMATED_CONFIDENCE_CAP = 40.0

COST_LEVEL_1_MAX = 0.80
COST_LEVEL_2_MAX = 1.0 / 1.10
COST_LEVEL_3_MAX = 1.10
COST_LEVEL_4_MAX = 1.25

# Measure clipping, deadband, shrinkage variance, and correlation defaults.
APPROP_DEADBAND_RATIO = 1.30
APPROP_DEADBAND_LOG = math.log(APPROP_DEADBAND_RATIO)
APPROP_LOG_CAP = math.log(2.5)
APPROP_VAR_NUM = 1.5
APPROP_VAR_FLOOR = 0.0025
APPROP_DEFAULT_TAU_SQ = 0.09

COST_BENE_LOG_MIN = math.log(0.25)
COST_BENE_LOG_MAX = math.log(4.0)
COST_BENE_VAR_NUM = 2.0
COST_BENE_VAR_FLOOR = 0.0036
COST_BENE_DEFAULT_TAU_SQ = 0.16

# v4.0 peer-SD-calibrated Medicare cost constants:
# COST_SCALE_LOG_PER_SD = ln(1.25) matches QPP_SCALE_LOG_PER_SD 1:1 and maps +/-1.0 SD
# analytically to COST_LEVEL_1_MAX (0.80) and COST_LEVEL_4_MAX (1.25).
COST_SCALE_LOG_PER_SD = math.log(1.25)
COST_BENE_LOG_CAP_V4 = math.log(2.0)
COST_BENE_SD_FLOOR = 0.25
COST_BENE_SD_CEIL = 0.90
COST_BENE_DEFAULT_SD_V4 = math.sqrt(COST_BENE_DEFAULT_TAU_SQ)
COST_BENE_TAU_SQ_V4 = COST_SCALE_LOG_PER_SD * COST_SCALE_LOG_PER_SD
COST_BENE_MEASURE_ID_V4 = "cost_med_per_bene_v4"
COST_BENE_MEASURE_ID_V41 = "cost_med_per_bene_v41"
COST_BENE_MEASURE_ID_V50 = "cost_med_per_bene_v50"
COST_QPP_MEASURE_ID_V41 = "cost_qpp_score_v41"
COST_QPP_MEASURE_ID_V50 = "cost_qpp_score_v50"
COST_ADMIN_EC_MEASURE_ID_V50 = "cost_admin_ec_v50"
COST_ADMIN_GRP_MEASURE_ID_V50 = "cost_admin_grp_v50"
COST_BENE_PRIOR_SCALE_V41 = 0.65
COST_QPP_PRIOR_SCALE_V41 = 0.35
COST_BENE_PRIOR_SCALE_V50 = 0.65
COST_ADMIN_EC_PRIOR_SCALE_V50 = 0.50
COST_ADMIN_GRP_PRIOR_SCALE_V50 = 0.30
COST_QPP_PRIOR_SCALE_V50_WITH_ADMIN = 0.15
COST_QPP_PRIOR_SCALE_V50_ALONE = 0.35
COST_INTRA_DOMAIN_CORR_V41 = 0.35
COST_INTRA_DOMAIN_CORR_V50 = 0.35
ADMIN_MEASURE_Z_CAP_V50 = 3.5
ADMIN_MEASURE_MIN_UNITS_V50 = 20
ADMIN_VAR_BASE_INDIV_V50 = 0.008
ADMIN_VAR_COUNT_NUM_V50 = 0.35
ADMIN_VAR_COUNT_FLOOR_V50 = 15.0
ADMIN_VAR_GROUP_BASE_ADD_V50 = 0.015
ADMIN_VAR_GROUP_ORG_SCALE_V50 = 0.025
ADMIN_EC_COMPOSITE_VAR_FLOOR_V50 = 0.008
ADMIN_GRP_COMPOSITE_VAR_FLOOR_V50 = 0.015
GROUP_CLINICAL_CONFIDENCE_CAP_V50 = 54.99
COST_POOL_PRIOR_WEIGHT = 0.50
COST_POOL_PANEL_OVERLAP_WEIGHT = 0.35
COST_POOL_CARRYFORWARD_MAX_BENES = 25.0
PREV_CARVEOUT_FLOOR_SHARE = 0.50

COST_OE_LOG_MIN = math.log(0.4)
COST_OE_LOG_MAX = math.log(2.5)
COST_OE_VAR_NUM = 1.0
COST_OE_VAR_FLOOR = 0.0016
COST_OE_TAU_SQ = 0.04
COST_INTRA_DOMAIN_CORR = 0.50
COST_PROC_OE_WEIGHT = 0.80
COST_PER_DAY_WEIGHT = 0.20

FACILITY_OLS_MIN_N = 30
FACILITY_OLS_MIN_VAR = 0.01
FACILITY_OLS_SLOPE_MIN = -2.0
FACILITY_OLS_SLOPE_MAX = 2.0

# v4.0 institutional/facility site-of-care cost proxy bounds:
# Under CMS MPFS, facility professional fees are <= non-facility office fees, so cost-per-bene
# OLS slopes are clamped to [-1.00, 0.00] to avoid absorbing inpatient acuity/case mix.
# FACILITY_SITE_LOG_SURCHARGE = 0.35 (exp(0.35) ~= 1.42x) is a conservative site-of-care
# institutional-fee proxy informed by MedPAC site-neutrality payment-differential analyses,
# gated to mixed ambulatory/facility clinician specialties (mean share in [0.05, 0.90]) with
# per-provider net adjustment exponent clamped to [-0.65, +0.65].
FACILITY_OLS_COST_SLOPE_MIN_V4 = -1.00
FACILITY_OLS_COST_SLOPE_MAX_V4 = 0.00
FACILITY_SITE_LOG_SURCHARGE = 0.35
FACILITY_SITE_LOG_SURCHARGE_V41 = 0.55
FACILITY_SITE_MIN_MEAN_SHARE = 0.05
FACILITY_SITE_MAX_MEAN_SHARE = 0.90
FACILITY_NET_EXP_MIN = -0.65
FACILITY_NET_EXP_MAX = 0.65
FACILITY_NET_EXP_MIN_V41 = -0.75
FACILITY_NET_EXP_MAX_V41 = 0.75
INPT_EM_TAPER_START = 0.50
INPT_EM_TAPER_END = 0.70
INPT_EM_MIN_SERVICES = 20.0

QPP_LOW_VETO_MIN_TARGET = 30.0
QPP_LOW_VETO_ABS_MAX = 25.0
QPP_LOW_VETO_REL_RATIO = 0.25

QPP_SCALE_LOG_PER_SD = math.log(1.25)
QPP_LOG_CAP = math.log(2.0)
QPP_SD_FLOOR_V3 = 20.0
QPP_SD_FLOOR = 12.0
QPP_IQR_TO_SD = 1.349
QPP_TAU_SQ = 0.04
QPP_VAR_INDIVIDUAL = 0.008
QPP_VAR_GROUP_V3 = 0.025
QPP_VAR_GROUP = 0.015
QPP_VAR_CONFLICT_ADD = 0.020
QPP_CONFLICT_SPREAD_THRESHOLD = 20.0
QPP_APM_ZERO_FINAL_FLOOR = 60.0
QPP_INDIVIDUAL_ZERO_FINAL_CEIL = 35.0
QPP_ORG_SIZE_VAR_SCALE_QUAL = 0.015
QPP_ORG_SIZE_VAR_SCALE_COST = 0.020
QPP_ORG_SIZE_VAR_PIVOT = 25.0
QPP_MEASURE_ID_V3 = "qpp_quality_score_v3"
QPP_MEASURE_ID_V4 = "qpp_quality_score_v4"
QPP_MEASURE_ID_V41 = "qpp_quality_score_v41"
QPP_MEASURE_ID_V50 = "qpp_quality_score_v50"
CLIN_EC_480_MEASURE_ID_V50 = "clin_ec_480_v50"
CLIN_GRP_ADMIN_MEASURE_ID_V50 = "clin_grp_admin_v50"

LOO_TAU_SQ_MIN = 0.01
LOO_TAU_SQ_MAX = 0.36
DEFAULT_COST_APPROP_CORR = 0.35
MAX_COST_APPROP_CORR = 0.85

# Feature hygiene and minimum cohort thresholds.
HCC_RISK_MIN = 0.4
HCC_RISK_MAX = 3.5
HCC_APPROP_BETA = 0.40
HCC_COST_BETA = 0.70
HCC_COST_BETA_V41 = 0.65
COST_PROC_OE_MIN_BENES = 30.0
COST_PROC_OE_MIN_ALLOWED_SHARE = 0.60
COST_PROC_OE_MIN_SERVICE_SHARE = 0.60
COST_BENE_MIN_BENES = 11.0
MIN_LOCAL_PEER_N = 30
MIN_NATIONAL_PEER_N = 100

# Reliability-aware confidence calibration constants.
CONFIDENCE_SE_SLOPE = 2.5
CONFIDENCE_RELIABILITY_FLOOR = 0.20
CONFIDENCE_RELIABILITY_SCALE = 0.80
CONFIDENCE_COVERAGE_FLOOR = 0.50
CONFIDENCE_COVERAGE_SCALE = 0.50

_TWO_PLACES = Decimal("0.01")
_SENTINEL_UNKNOWN = {"", "unknown", "none", "null", "n/a", "na"}


def _is_finite_number(candidate: Any) -> bool:
    if isinstance(candidate, bool):
        return False
    return isinstance(candidate, (int, float)) and math.isfinite(float(candidate))


def _has_meaningful_identity(raw_text: Any) -> bool:
    normalized = str(raw_text or "").strip().lower()
    return normalized not in _SENTINEL_UNKNOWN


def round_half_up_2(raw_number: float) -> float:
    """Round to 2 decimal places using half-away-from-zero matching PostgreSQL ROUND(::numeric, 2)."""
    if not _is_finite_number(raw_number):
        return 0.0
    quantized = Decimal(str(float(raw_number))).quantize(_TWO_PLACES, rounding=ROUND_HALF_UP)
    return float(quantized)


def sanitize_svi_score(raw_score: Any) -> float | None:
    """Return a valid SVI percentile in [0.0, 1.0], filtering CDC sentinels such as -999."""
    if raw_score is None or isinstance(raw_score, bool):
        return None
    try:
        parsed = float(raw_score)
    except TypeError, ValueError:
        return None
    if not math.isfinite(parsed) or parsed < 0.0 or parsed > 1.0:
        return None
    return parsed


def is_valid_qpp_quality_score(
    quality_score: Any,
    attribution_type: str | None = None,
    final_score: Any = None,
) -> bool:
    """Return True when QPP quality_score is valid in [0, 100] and not an APM 0-placeholder."""
    if quality_score is None or isinstance(quality_score, bool):
        return False
    try:
        q_val = float(quality_score)
    except TypeError, ValueError:
        return False
    if not math.isfinite(q_val) or q_val < 0.0 or q_val > 100.0:
        return False
    attr_norm = str(attribution_type or "").strip().lower()
    if q_val == 0.0 and "apm" in attr_norm:
        try:
            f_val = float(final_score) if final_score is not None else 0.0
        except TypeError, ValueError:
            f_val = 0.0
        if math.isfinite(f_val) and f_val >= QPP_APM_ZERO_FINAL_FLOOR:
            return False
    return True


def _parse_optional_float(raw_value: Any) -> float | None:
    if raw_value is None or isinstance(raw_value, bool):
        return None
    try:
        parsed = float(raw_value)
    except TypeError, ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def is_valid_qpp_quality_v41(
    quality_score: Any,
    attribution_type: str | None = None,
    final_score: Any = None,
    cost_score: Any = None,
) -> bool:
    """Return True when QPP quality_score is valid in [0, 100] excluding v4.1 admin non-submission zeros."""
    if not is_valid_qpp_quality_score(quality_score, attribution_type, final_score):
        return False
    q_val = _parse_optional_float(quality_score)
    if q_val is None or q_val > 0.0:
        return q_val is not None
    f_val = _parse_optional_float(final_score)
    if f_val is not None and f_val == 0.0:
        return False
    attr_norm = str(attribution_type or "").strip().lower()
    c_val = _parse_optional_float(cost_score)
    if attr_norm == "individual" and c_val is not None and c_val > 0.0:
        if f_val is not None and f_val < QPP_INDIVIDUAL_ZERO_FINAL_CEIL:
            return False
    return True


def is_valid_qpp_cost_v41(cost_score: Any) -> bool:
    """Return True when QPP cost_score is a valid positive CMS MIPS cost category score in (0, 100]."""
    c_val = _parse_optional_float(cost_score)
    return c_val is not None and 0.0 < c_val <= 100.0


def qpp_sampling_var_v41(
    attribution_type: str | None,
    org_member_count: int | float | None,
    *,
    org_var_scale: float,
    quality_score_spread: float | None = None,
) -> float:
    """Compute attribution- and organization-size-aware QPP sampling variance for v4.1."""
    attr_norm = str(attribution_type or "").strip().lower()
    if attr_norm == "individual":
        base_var = QPP_VAR_INDIVIDUAL
    else:
        parsed_org = _parse_optional_float(org_member_count)
        org_size = max(parsed_org if parsed_org is not None else 1.0, 1.0)
        base_var = QPP_VAR_GROUP + float(org_var_scale) * math.log1p(org_size / QPP_ORG_SIZE_VAR_PIVOT)
    parsed_spread = _parse_optional_float(quality_score_spread)
    has_conflict = parsed_spread is not None and parsed_spread > QPP_CONFLICT_SPREAD_THRESHOLD
    return base_var + (QPP_VAR_CONFLICT_ADD if has_conflict else 0.0)


def logistic_score_from_rr(risk_ratio: float | None) -> float | None:
    """Map positive risk ratio to a reciprocal-symmetric [0, 100] score anchored at RR=1 -> 50."""
    if not _is_finite_number(risk_ratio) or float(risk_ratio) <= 0.0:
        return None
    rr = float(risk_ratio)
    raw = 100.0 / (1.0 + math.pow(rr, LOGISTIC_K))
    return round_half_up_2(max(0.0, min(100.0, raw)))


def cost_level_from_rr(cost_rr: float | None) -> str | None:
    """Map cost risk ratio to log-symmetric 5-tier dollar levels ($ .. $$$$$)."""
    if not _is_finite_number(cost_rr) or float(cost_rr) <= 0.0:
        return None
    rr = float(cost_rr)
    if rr < COST_LEVEL_1_MAX:
        return "$"
    if rr < COST_LEVEL_2_MAX:
        return "$$"
    if rr <= COST_LEVEL_3_MAX:
        return "$$$"
    if rr <= COST_LEVEL_4_MAX:
        return "$$$$"
    return "$$$$$"


def confidence_band_from_score(confidence_0_100: float | None) -> str:
    """Classify numeric confidence into high / medium / low / none."""
    if not _is_finite_number(confidence_0_100) or float(confidence_0_100) <= 0.0:
        return "none"
    conf = float(confidence_0_100)
    if conf >= HIGH_CONFIDENCE_BAND_MIN:
        return "high"
    if conf >= MEDIUM_CONFIDENCE_BAND_MIN:
        return "medium"
    return "low"


def leave_one_out_log_stats(
    peer_n: int,
    log_sum: float | None,
    log_sq_sum: float | None,
    is_member: bool,
    self_log: float | None,
    default_tau_sq: float,
    *,
    winsor_low: float | None = None,
    winsor_high: float | None = None,
) -> tuple[int, float | None, float]:
    """Compute exact leave-one-out peer count, log-mean, and bounded log-variance tau^2."""
    if peer_n <= 0 or not _is_finite_number(log_sum) or not _is_finite_number(log_sq_sum):
        return 0, None, default_tau_sq
    total_sum = float(log_sum)
    total_sq = float(log_sq_sum)
    should_remove = is_member and _is_finite_number(self_log)
    if should_remove:
        if peer_n <= 1:
            return 0, None, default_tau_sq
        contributed = float(self_log)
        if _is_finite_number(winsor_low) and _is_finite_number(winsor_high):
            lo_bound = float(winsor_low)
            hi_bound = float(winsor_high)
            if lo_bound <= hi_bound:
                contributed = max(lo_bound, min(hi_bound, contributed))
        loo_n = peer_n - 1
        loo_sum = total_sum - contributed
        loo_sq_sum = total_sq - contributed * contributed
    else:
        loo_n = peer_n
        loo_sum = total_sum
        loo_sq_sum = total_sq
    if loo_n <= 0:
        return 0, None, default_tau_sq
    loo_mean = loo_sum / loo_n
    if loo_n > 1:
        raw_var = (loo_sq_sum - (loo_sum * loo_sum) / loo_n) / (loo_n - 1)
        tau_sq = max(LOO_TAU_SQ_MIN, min(LOO_TAU_SQ_MAX, raw_var))
    else:
        tau_sq = default_tau_sq
    return loo_n, loo_mean, tau_sq


@dataclass(frozen=True)
class LooSdBounds:
    """Winsorization and SD bounds for leave-one-out log-cost dispersion."""

    winsor_low: float | None = None
    winsor_high: float | None = None
    sd_floor: float = COST_BENE_SD_FLOOR
    sd_ceil: float = COST_BENE_SD_CEIL


def leave_one_out_log_sd(
    peer_n: int,
    log_sum: float | None,
    log_sq_sum: float | None,
    is_member: bool,
    self_log: float | None,
    default_sd: float = COST_BENE_DEFAULT_SD_V4,
    *,
    bounds: LooSdBounds | None = None,
) -> tuple[int, float | None, float]:
    """Compute exact leave-one-out peer count, log-mean, and unclamped winsorized LOO SD."""
    cfg = bounds if bounds is not None else LooSdBounds()
    if peer_n <= 0 or not _is_finite_number(log_sum) or not _is_finite_number(log_sq_sum):
        return 0, None, default_sd
    total_sum = float(log_sum)
    total_sq = float(log_sq_sum)
    should_remove = is_member and _is_finite_number(self_log)
    if should_remove:
        if peer_n <= 1:
            return 0, None, default_sd
        contributed = float(self_log)
        if _is_finite_number(cfg.winsor_low) and _is_finite_number(cfg.winsor_high):
            lo_bound = float(cfg.winsor_low)
            hi_bound = float(cfg.winsor_high)
            if lo_bound <= hi_bound:
                contributed = max(lo_bound, min(hi_bound, contributed))
        loo_n = peer_n - 1
        loo_sum = total_sum - contributed
        loo_sq_sum = total_sq - contributed * contributed
    else:
        loo_n = peer_n
        loo_sum = total_sum
        loo_sq_sum = total_sq
    if loo_n <= 0:
        return 0, None, default_sd
    loo_mean = loo_sum / loo_n
    if loo_n > 1:
        raw_var = max(0.0, (loo_sq_sum - (loo_sum * loo_sum) / loo_n) / (loo_n - 1))
        sd_eff = min(cfg.sd_ceil, max(cfg.sd_floor, math.sqrt(raw_var)))
    else:
        sd_eff = min(cfg.sd_ceil, max(cfg.sd_floor, default_sd))
    return loo_n, loo_mean, sd_eff


def _loo_single_quantile(
    peer_n: int,
    quantile_p: float,
    self_qpp: float,
    triplet: Sequence[float | None] | None,
) -> float | None:
    if triplet is None or len(triplet) < 3:
        return None
    v0, v1, v2 = triplet[0], triplet[1], triplet[2]
    if not _is_finite_number(v0):
        return None
    val0 = float(v0)
    val1 = float(v1) if _is_finite_number(v1) else val0
    val2 = float(v2) if _is_finite_number(v2) else val1
    h_pos = (peer_n - 2) * quantile_p
    j0 = math.floor(h_pos)
    j1 = math.ceil(h_pos)
    alpha = h_pos - j0
    u0 = val1 if self_qpp <= val0 else val0
    if j1 == j0:
        return u0
    u1 = val2 if self_qpp <= val1 else val1
    return u0 + alpha * (u1 - u0)


def leave_one_out_qpp_quantiles(
    peer_n: int,
    is_member: bool,
    self_qpp: float | None,
    *,
    q25_triplet: Sequence[float | None] | None = None,
    q50_triplet: Sequence[float | None] | None = None,
    q75_triplet: Sequence[float | None] | None = None,
    fallback_median: float | None = None,
    fallback_iqr: float | None = None,
) -> tuple[int, float | None, float]:
    """Compute exact O(1) leave-one-out QPP median and IQR from stored order-statistic triplets."""
    if peer_n <= 0:
        return 0, None, 0.0
    should_remove = is_member and _is_finite_number(self_qpp)
    loo_n = (peer_n - 1) if should_remove else peer_n
    if loo_n <= 0:
        return 0, None, 0.0
    if should_remove and peer_n >= 3 and q50_triplet is not None:
        self_val = float(self_qpp)
        loo_median = _loo_single_quantile(peer_n, 0.50, self_val, q50_triplet)
        loo_q25 = _loo_single_quantile(peer_n, 0.25, self_val, q25_triplet)
        loo_q75 = _loo_single_quantile(peer_n, 0.75, self_val, q75_triplet)
        if loo_median is not None:
            iqr_val = (
                max(0.0, loo_q75 - loo_q25)
                if loo_q25 is not None and loo_q75 is not None
                else max(0.0, float(fallback_iqr or 0.0))
            )
            return loo_n, loo_median, iqr_val
    if not _is_finite_number(fallback_median):
        return 0, None, 0.0
    iqr_fallback = float(fallback_iqr) if _is_finite_number(fallback_iqr) else 0.0
    return loo_n, float(fallback_median), max(0.0, iqr_fallback)


def empirical_bayes_shrink(
    raw_log_rr: float,
    sampling_var: float,
    tau_sq: float,
    peer_n: int,
) -> tuple[float, float, float]:
    """Shrink log-risk ratio toward 0 with peer-mean uncertainty tau^2 / peer_n."""
    if peer_n <= 0 or not _is_finite_number(raw_log_rr):
        return 0.0, max(sampling_var, 1e-6), 0.0
    safe_tau_sq = max(float(tau_sq), 1e-6)
    peer_mean_var = safe_tau_sq / float(peer_n)
    total_obs_var = max(float(sampling_var), 1e-6) + peer_mean_var
    reliability = safe_tau_sq / (safe_tau_sq + total_obs_var)
    shrunk_log_rr = reliability * float(raw_log_rr)
    posterior_var = max(reliability * total_obs_var, 1e-6)
    return shrunk_log_rr, posterior_var, reliability


@dataclass(frozen=True)
class QppPeerDistribution:
    """Leave-one-out peer QPP distribution parameters for effectiveness scoring."""

    median: float | None
    iqr: float | None
    peer_n: int
    min_peer_n: int = MIN_LOCAL_PEER_N


@dataclass(frozen=True)
class _MeasureEstimate:
    """Normalized posterior measure estimate before CI formatting."""

    observed: float
    target: float
    log_rr: float
    log_var: float
    reliability: float
    evidence_n: float
    peer_n: int


def _measure_payload(measure_id: str, domain: str, estimate: _MeasureEstimate) -> dict[str, Any]:
    se = math.sqrt(max(estimate.log_var, 1e-9))
    return {
        "measure_id": measure_id,
        "domain": domain,
        "observed": estimate.observed,
        "target": estimate.target,
        "log_risk_ratio": estimate.log_rr,
        "log_variance": estimate.log_var,
        "shrinkage_reliability": estimate.reliability,
        "risk_ratio": math.exp(estimate.log_rr),
        "ci75_low": math.exp(estimate.log_rr - Z_75 * se),
        "ci75_high": math.exp(estimate.log_rr + Z_75 * se),
        "ci90_low": math.exp(estimate.log_rr - Z_90 * se),
        "ci90_high": math.exp(estimate.log_rr + Z_90 * se),
        "evidence_n": estimate.evidence_n,
        "measure_peer_n": int(estimate.peer_n),
    }


def compute_appropriateness_measure_v3(
    observed_day_rate: float | None,
    effective_bene_n: float | None,
    loo_peer_n: int,
    loo_log_mean: float | None,
    loo_tau_sq: float,
    min_peer_n: int,
) -> dict[str, Any] | None:
    """Compute one-sided excess-utilization appropriateness measure with 1.25x deadband."""
    if (
        not _is_finite_number(observed_day_rate)
        or float(observed_day_rate) <= 0.0
        or not _is_finite_number(effective_bene_n)
        or float(effective_bene_n) <= 0.0
        or loo_peer_n < min_peer_n
        or not _is_finite_number(loo_log_mean)
    ):
        return None
    obs = float(observed_day_rate)
    benes = float(effective_bene_n)
    target_log = float(loo_log_mean)
    raw_diff = math.log(obs) - target_log
    excess_log_rr = min(APPROP_LOG_CAP, max(0.0, raw_diff - APPROP_DEADBAND_LOG))
    sampling_var = (APPROP_VAR_NUM / max(benes, 1.0)) + APPROP_VAR_FLOOR
    shrunk_log, post_var, reliability = empirical_bayes_shrink(
        excess_log_rr,
        sampling_var,
        loo_tau_sq,
        loo_peer_n,
    )
    return _measure_payload(
        "utilization_excess_day_rate_v3",
        "appropriateness",
        _MeasureEstimate(obs, math.exp(target_log), shrunk_log, post_var, reliability, benes, loo_peer_n),
    )


def is_low_qpp_high_tier_vetoed(
    qpp_observed: Any,
    qpp_target: Any,
) -> bool:
    """Return True when a valid low QPP score vetoes high-tier assignment."""
    if not _is_finite_number(qpp_observed) or not _is_finite_number(qpp_target):
        return False
    obs = float(qpp_observed)
    target = float(qpp_target)
    if obs < 0.0:
        return False
    if obs == 0.0 and target > 0.0:
        return True
    return target >= QPP_LOW_VETO_MIN_TARGET and obs < min(QPP_LOW_VETO_ABS_MAX, QPP_LOW_VETO_REL_RATIO * target)


def compute_bene_cost_v3(
    observed_med_per_bene: float | None,
    effective_bene_n: float | None,
    loo_peer_n: int,
    loo_log_mean: float | None,
    loo_tau_sq: float,
    min_peer_n: int,
    *,
    measure_id: str = "cost_allowed_per_bene_v3",
) -> dict[str, Any] | None:
    """Compute HCC-adjusted non-drug medical allowed spend measure (per-day in v3.1, per-bene legacy)."""
    if (
        not _is_finite_number(observed_med_per_bene)
        or float(observed_med_per_bene) <= 0.0
        or not _is_finite_number(effective_bene_n)
        or float(effective_bene_n) < COST_BENE_MIN_BENES
        or loo_peer_n < min_peer_n
        or not _is_finite_number(loo_log_mean)
    ):
        return None
    obs = float(observed_med_per_bene)
    benes = float(effective_bene_n)
    target_log = float(loo_log_mean)
    raw_log_rr = max(COST_BENE_LOG_MIN, min(COST_BENE_LOG_MAX, math.log(obs) - target_log))
    sampling_var = (COST_BENE_VAR_NUM / max(benes, 1.0)) + COST_BENE_VAR_FLOOR
    shrunk_log, post_var, reliability = empirical_bayes_shrink(
        raw_log_rr,
        sampling_var,
        loo_tau_sq,
        loo_peer_n,
    )
    return _measure_payload(
        measure_id,
        "cost",
        _MeasureEstimate(obs, math.exp(target_log), shrunk_log, post_var, reliability, benes, loo_peer_n),
    )


def compute_bene_cost_v4(
    observed_med_per_bene: float | None,
    effective_bene_n: float | None,
    loo_peer_n: int,
    loo_log_mean: float | None,
    loo_sd_eff: float,
    min_peer_n: int,
    *,
    measure_id: str = COST_BENE_MEASURE_ID_V4,
    winsor_bounds: tuple[float | None, float | None] | None = None,
) -> dict[str, Any] | None:
    """Compute v4.0 peer-SD-calibrated HCC+site-adjusted Medicare allowed spend per beneficiary."""
    if (
        not _is_finite_number(observed_med_per_bene)
        or float(observed_med_per_bene) <= 0.0
        or not _is_finite_number(effective_bene_n)
        or float(effective_bene_n) < COST_BENE_MIN_BENES
        or loo_peer_n < min_peer_n
        or not _is_finite_number(loo_log_mean)
        or not _is_finite_number(loo_sd_eff)
    ):
        return None
    obs = float(observed_med_per_bene)
    benes = float(effective_bene_n)
    target_log = float(loo_log_mean)
    log_obs = math.log(obs)
    if winsor_bounds is not None:
        lo_raw, hi_raw = winsor_bounds
        if _is_finite_number(lo_raw) and _is_finite_number(hi_raw):
            lo_val, hi_val = float(lo_raw), float(hi_raw)
            if lo_val <= hi_val:
                log_obs = max(lo_val, min(hi_val, log_obs))
    sd_eff = min(COST_BENE_SD_CEIL, max(COST_BENE_SD_FLOOR, float(loo_sd_eff)))
    scale_ratio = COST_SCALE_LOG_PER_SD / sd_eff
    raw_log_rr = max(
        -COST_BENE_LOG_CAP_V4,
        min(COST_BENE_LOG_CAP_V4, (log_obs - target_log) * scale_ratio),
    )
    sampling_var = max(COST_BENE_VAR_NUM / max(benes, 1.0), COST_BENE_VAR_FLOOR) * (scale_ratio * scale_ratio)
    shrunk_log, post_var, reliability = empirical_bayes_shrink(
        raw_log_rr,
        sampling_var,
        COST_BENE_TAU_SQ_V4,
        loo_peer_n,
    )
    return _measure_payload(
        measure_id,
        "cost",
        _MeasureEstimate(obs, math.exp(target_log), shrunk_log, post_var, reliability, benes, loo_peer_n),
    )


def compute_procedure_cost_v3(
    observed_proc_oe: float | None,
    effective_bene_n: float | None,
    matched_allowed_share: float | None,
    matched_service_share: float | None,
    peer_n: int,
    min_peer_n: int,
) -> dict[str, Any] | None:
    """Compute procedure-mix and place-of-service standardized O/E allowed cost ratio."""
    if (
        not _is_finite_number(observed_proc_oe)
        or float(observed_proc_oe) <= 0.0
        or not _is_finite_number(effective_bene_n)
        or float(effective_bene_n) < COST_PROC_OE_MIN_BENES
        or not _is_finite_number(matched_allowed_share)
        or float(matched_allowed_share) < COST_PROC_OE_MIN_ALLOWED_SHARE
        or not _is_finite_number(matched_service_share)
        or float(matched_service_share) < COST_PROC_OE_MIN_SERVICE_SHARE
        or peer_n < min_peer_n
    ):
        return None
    obs = float(observed_proc_oe)
    benes = float(effective_bene_n)
    raw_log_rr = max(COST_OE_LOG_MIN, min(COST_OE_LOG_MAX, math.log(obs)))
    sampling_var = (COST_OE_VAR_NUM / max(benes, 1.0)) + COST_OE_VAR_FLOOR
    shrunk_log, post_var, reliability = empirical_bayes_shrink(
        raw_log_rr,
        sampling_var,
        COST_OE_TAU_SQ,
        peer_n,
    )
    return _measure_payload(
        "cost_proc_oe_v3",
        "cost",
        _MeasureEstimate(obs, 1.0, shrunk_log, post_var, reliability, benes, peer_n),
    )


@dataclass(frozen=True)
class QppScoringParams:
    """Version-specific QPP dispersion floor, group variance, and canonical measure ID."""

    sd_floor: float = QPP_SD_FLOOR
    var_group: float = QPP_VAR_GROUP
    measure_id: str = QPP_MEASURE_ID_V4


QPP_SCORING_PARAMS_V41 = QppScoringParams(
    sd_floor=QPP_SD_FLOOR,
    var_group=QPP_VAR_GROUP,
    measure_id=QPP_MEASURE_ID_V41,
)
QPP_SCORING_PARAMS_V4 = QppScoringParams(
    sd_floor=QPP_SD_FLOOR,
    var_group=QPP_VAR_GROUP,
    measure_id=QPP_MEASURE_ID_V4,
)
QPP_SCORING_PARAMS_V3 = QppScoringParams(
    sd_floor=QPP_SD_FLOOR_V3,
    var_group=QPP_VAR_GROUP_V3,
    measure_id=QPP_MEASURE_ID_V3,
)


def compute_effectiveness_measure_v41(
    observed_qpp: float | None,
    attribution_type: str | None,
    final_score: float | None,
    quality_score_spread: float | None,
    peer_distribution: QppPeerDistribution,
    *,
    cost_score: float | None = None,
    org_member_count: int | None = None,
    reporting_row_count: int | None = None,
) -> dict[str, Any] | None:
    """Compute v4.1 org-deduplicated QPP effectiveness measure with admin-zero exclusion and org-size variance."""
    obs = _parse_optional_float(observed_qpp)
    median = _parse_optional_float(peer_distribution.median)
    if (
        obs is None
        or median is None
        or not is_valid_qpp_quality_v41(obs, attribution_type, final_score, cost_score)
        or peer_distribution.peer_n < peer_distribution.min_peer_n
    ):
        return None
    parsed_iqr = _parse_optional_float(peer_distribution.iqr)
    iqr = parsed_iqr if parsed_iqr is not None else 0.0
    peer_sd = max(iqr / QPP_IQR_TO_SD, QPP_SD_FLOOR)
    raw_log_rr = max(-QPP_LOG_CAP, min(QPP_LOG_CAP, ((median - obs) / peer_sd) * QPP_SCALE_LOG_PER_SD))
    sampling_var = qpp_sampling_var_v41(
        attribution_type,
        org_member_count,
        org_var_scale=QPP_ORG_SIZE_VAR_SCALE_QUAL,
        quality_score_spread=quality_score_spread,
    )
    shrunk_log, post_var, reliability = empirical_bayes_shrink(
        raw_log_rr,
        sampling_var,
        QPP_TAU_SQ,
        peer_distribution.peer_n,
    )
    provider_evidence = float(reporting_row_count) if reporting_row_count and reporting_row_count > 0 else 1.0
    return _measure_payload(
        QPP_MEASURE_ID_V41,
        "effectiveness",
        _MeasureEstimate(obs, median, shrunk_log, post_var, reliability, provider_evidence, peer_distribution.peer_n),
    )


def compute_qpp_cost_measure_v41(
    observed_cost_score: float | None,
    attribution_type: str | None,
    peer_distribution: QppPeerDistribution,
    *,
    org_member_count: int | None = None,
    reporting_row_count: int | None = None,
) -> dict[str, Any] | None:
    """Compute v4.1 CMS MIPS cost_score measure (higher CMS cost score = lower cost = negative log_rr)."""
    obs = _parse_optional_float(observed_cost_score)
    median = _parse_optional_float(peer_distribution.median)
    if (
        obs is None
        or median is None
        or not is_valid_qpp_cost_v41(obs)
        or peer_distribution.peer_n < peer_distribution.min_peer_n
    ):
        return None
    parsed_iqr = _parse_optional_float(peer_distribution.iqr)
    iqr = parsed_iqr if parsed_iqr is not None else 0.0
    peer_sd = max(iqr / QPP_IQR_TO_SD, QPP_SD_FLOOR)
    raw_log_rr = max(-QPP_LOG_CAP, min(QPP_LOG_CAP, ((median - obs) / peer_sd) * QPP_SCALE_LOG_PER_SD))
    sampling_var = qpp_sampling_var_v41(
        attribution_type,
        org_member_count,
        org_var_scale=QPP_ORG_SIZE_VAR_SCALE_COST,
    )
    shrunk_log, post_var, reliability = empirical_bayes_shrink(
        raw_log_rr,
        sampling_var,
        QPP_TAU_SQ,
        peer_distribution.peer_n,
    )
    provider_evidence = float(reporting_row_count) if reporting_row_count and reporting_row_count > 0 else 1.0
    return _measure_payload(
        COST_QPP_MEASURE_ID_V41,
        "cost",
        _MeasureEstimate(obs, median, shrunk_log, post_var, reliability, provider_evidence, peer_distribution.peer_n),
    )


def compute_effectiveness_measure_v3(
    observed_qpp: float | None,
    attribution_type: str | None,
    final_score: float | None,
    quality_score_spread: float | None,
    peer_distribution: QppPeerDistribution,
    reporting_row_count: int | None = None,
    *,
    scoring_params: QppScoringParams = QPP_SCORING_PARAMS_V4,
) -> dict[str, Any] | None:
    """Compute IQR-scaled QPP effectiveness measure with attribution-aware uncertainty."""
    if (
        not is_valid_qpp_quality_score(observed_qpp, attribution_type, final_score)
        or not _is_finite_number(peer_distribution.median)
        or peer_distribution.peer_n < peer_distribution.min_peer_n
    ):
        return None
    obs = float(observed_qpp)
    median = float(peer_distribution.median)
    iqr = float(peer_distribution.iqr) if _is_finite_number(peer_distribution.iqr) else 0.0
    peer_sd = max(iqr / QPP_IQR_TO_SD, float(scoring_params.sd_floor))
    raw_log_rr = max(-QPP_LOG_CAP, min(QPP_LOG_CAP, ((median - obs) / peer_sd) * QPP_SCALE_LOG_PER_SD))
    attr_norm = str(attribution_type or "").strip().lower()
    base_var = QPP_VAR_INDIVIDUAL if attr_norm == "individual" else float(scoring_params.var_group)
    has_conflict = (
        _is_finite_number(quality_score_spread) and float(quality_score_spread) > QPP_CONFLICT_SPREAD_THRESHOLD
    )
    sampling_var = base_var + (QPP_VAR_CONFLICT_ADD if has_conflict else 0.0)
    shrunk_log, post_var, reliability = empirical_bayes_shrink(
        raw_log_rr,
        sampling_var,
        QPP_TAU_SQ,
        peer_distribution.peer_n,
    )
    provider_evidence = float(reporting_row_count) if reporting_row_count and reporting_row_count > 0 else 1.0
    return _measure_payload(
        scoring_params.measure_id,
        "effectiveness",
        _MeasureEstimate(obs, median, shrunk_log, post_var, reliability, provider_evidence, peer_distribution.peer_n),
    )


_V50_COST_MEASURE_IDS = frozenset(
    {
        COST_BENE_MEASURE_ID_V50,
        COST_ADMIN_EC_MEASURE_ID_V50,
        COST_ADMIN_GRP_MEASURE_ID_V50,
        COST_QPP_MEASURE_ID_V50,
    }
)
_ADMIN_COST_MEASURE_IDS_V50 = frozenset({COST_ADMIN_EC_MEASURE_ID_V50, COST_ADMIN_GRP_MEASURE_ID_V50})
_QPP_EFF_MEASURE_IDS = frozenset({QPP_MEASURE_ID_V3, QPP_MEASURE_ID_V4, QPP_MEASURE_ID_V41, QPP_MEASURE_ID_V50})


def _is_v41_cost_pair(first: Mapping[str, Any], second: Mapping[str, Any]) -> bool:
    return {first.get("measure_id"), second.get("measure_id")} == {
        COST_BENE_MEASURE_ID_V41,
        COST_QPP_MEASURE_ID_V41,
    }


def _v50_cost_measure_raw_weight(measure: Mapping[str, Any], *, has_admin_cost: bool) -> float:
    mid = measure.get("measure_id")
    var = max(float(measure["log_variance"]), 1e-6)
    if mid == COST_BENE_MEASURE_ID_V50:
        return COST_BENE_PRIOR_SCALE_V50 / var
    if mid == COST_ADMIN_EC_MEASURE_ID_V50:
        return COST_ADMIN_EC_PRIOR_SCALE_V50 / var
    if mid == COST_ADMIN_GRP_MEASURE_ID_V50:
        return COST_ADMIN_GRP_PRIOR_SCALE_V50 / var
    if mid == COST_QPP_MEASURE_ID_V50:
        scale = COST_QPP_PRIOR_SCALE_V50_WITH_ADMIN if has_admin_cost else COST_QPP_PRIOR_SCALE_V50_ALONE
        return scale / var
    return COST_BENE_PRIOR_SCALE_V41 / var if mid == COST_BENE_MEASURE_ID_V41 else COST_QPP_PRIOR_SCALE_V41 / var


def _combine_multi_domain_measures(
    domain: str,
    measures: Sequence[Mapping[str, Any]],
) -> tuple[float, float, float]:
    measure_ids = {measure.get("measure_id") for measure in measures}
    if domain == "cost":
        is_v50 = any(mid in _V50_COST_MEASURE_IDS for mid in measure_ids)
        is_v41 = (len(measures) == 2) and _is_v41_cost_pair(measures[0], measures[1])
        has_admin = bool(measure_ids.intersection(_ADMIN_COST_MEASURE_IDS_V50))
        if is_v50 or is_v41:
            raw_weights = [_v50_cost_measure_raw_weight(measure, has_admin_cost=has_admin) for measure in measures]
            corr = COST_INTRA_DOMAIN_CORR_V50
        else:
            raw_weights = [
                COST_PROC_OE_WEIGHT if measure.get("measure_id") == "cost_proc_oe_v3" else COST_PER_DAY_WEIGHT
                for measure in measures
            ]
            corr = COST_INTRA_DOMAIN_CORR
    else:
        raw_weights = [1.0 / max(float(measure["log_variance"]), 1e-6) for measure in measures]
        corr = 0.0
    weight_sum = sum(raw_weights)
    norm_weights = (
        [weight / weight_sum for weight in raw_weights] if weight_sum > 0.0 else [1.0 / len(measures)] * len(measures)
    )
    log_rr = sum(
        weight * float(measure["log_risk_ratio"]) for weight, measure in zip(norm_weights, measures, strict=True)
    )
    indep_var = sum(
        (weight * weight) * float(measure["log_variance"])
        for weight, measure in zip(norm_weights, measures, strict=True)
    )
    sum_w_sd = sum(
        weight * math.sqrt(float(measure["log_variance"]))
        for weight, measure in zip(norm_weights, measures, strict=True)
    )
    log_var = max((1.0 - corr) * indep_var + corr * (sum_w_sd * sum_w_sd), 1e-9)
    reliability = sum(
        weight * float(measure.get("shrinkage_reliability") or 0.0)
        for weight, measure in zip(norm_weights, measures, strict=True)
    )
    return log_rr, log_var, reliability


def aggregate_domain_v3(
    domain: str,
    measures: Sequence[Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Aggregate 1..4 measures within a domain on the log-risk scale with exact correlated variance."""
    valid_measures = [
        measure
        for measure in measures
        if _is_finite_number(measure.get("log_risk_ratio"))
        and _is_finite_number(measure.get("log_variance"))
        and float(measure["log_variance"]) > 0.0
    ]
    if not valid_measures:
        return None
    if len(valid_measures) > 4:
        raise ValueError(f"Unsupported measure count ({len(valid_measures)}) for domain '{domain}'.")
    sole_observed, sole_target = None, None
    if len(valid_measures) == 1:
        sole = valid_measures[0]
        log_rr, log_var = float(sole["log_risk_ratio"]), float(sole["log_variance"])
        reliability = float(sole.get("shrinkage_reliability") or 0.0)
        sole_observed, sole_target = sole.get("observed"), sole.get("target")
    else:
        log_rr, log_var, reliability = _combine_multi_domain_measures(domain, valid_measures)
        if domain == "effectiveness":
            qpp_entry = next(
                (measure for measure in valid_measures if measure.get("measure_id") in _QPP_EFF_MEASURE_IDS), None
            )
            if qpp_entry is not None:
                sole_observed, sole_target = qpp_entry.get("observed"), qpp_entry.get("target")
    se, rr = math.sqrt(max(log_var, 1e-9)), math.exp(log_rr)
    evidence_n = max(float(measure.get("evidence_n") or 0.0) for measure in valid_measures)
    domain_summary_map: dict[str, Any] = {
        "domain": domain,
        "log_risk_ratio": log_rr,
        "log_variance": log_var,
        "shrinkage_reliability": reliability,
        "risk_ratio": rr,
        "score_0_100": logistic_score_from_rr(rr),
        "ci75_low": math.exp(log_rr - Z_75 * se),
        "ci75_high": math.exp(log_rr + Z_75 * se),
        "ci90_low": math.exp(log_rr - Z_90 * se),
        "ci90_high": math.exp(log_rr + Z_90 * se),
        "evidence_n": evidence_n,
        "measure_count": len(valid_measures),
    }
    if sole_observed is not None:
        domain_summary_map["observed"] = sole_observed
    if sole_target is not None:
        domain_summary_map["target"] = sole_target
    return domain_summary_map


def evaluate_tier_v3(
    rr_point: float | None,
    ci90_low: float | None,
    ci90_high: float | None,
    confidence_0_100: float | None,
    *,
    low_qpp_veto: bool = False,
) -> dict[str, Any]:
    """Evaluate symmetric v3.1 tier and borderline flags with confidence >= 55, 90% CI, and low-QPP veto."""
    if not _is_finite_number(rr_point) or float(rr_point) <= 0.0:
        return {
            "tier": None,
            "borderline_status": False,
            "low_score_threshold_failed": False,
            "low_confidence_threshold_failed": False,
            "high_score_threshold_passed": False,
            "high_confidence_threshold_passed": False,
        }
    rr = float(rr_point)
    has_min_conf = _is_finite_number(confidence_0_100) and float(confidence_0_100) >= MIN_TIER_CONFIDENCE
    is_low_score = rr >= LOW_TIER_RR_MIN
    is_low_conf = _is_finite_number(ci90_low) and float(ci90_low) > 1.0
    is_high_score = rr <= HIGH_TIER_RR_MAX
    is_high_conf = _is_finite_number(ci90_high) and float(ci90_high) < 1.0

    if has_min_conf and is_low_score and is_low_conf:
        tier = "low"
    elif has_min_conf and is_high_score and is_high_conf and not low_qpp_veto:
        tier = "high"
    else:
        tier = "acceptable"

    is_borderline = (
        tier == "acceptable"
        and not (low_qpp_veto and has_min_conf and is_high_score and is_high_conf)
        and (
            (is_low_score != is_low_conf)
            or (is_high_score != is_high_conf)
            or (not has_min_conf and ((is_low_score and is_low_conf) or (is_high_score and is_high_conf)))
        )
    )
    return {
        "tier": tier,
        "borderline_status": is_borderline,
        "low_score_threshold_failed": is_low_score,
        "low_confidence_threshold_failed": is_low_conf,
        "high_score_threshold_passed": is_high_score,
        "high_confidence_threshold_passed": is_high_conf,
    }


def _collect_active_domains(
    domains_by_name: Mapping[str, Mapping[str, Any] | None],
    domain_weights: Mapping[str, float] = BASE_DOMAIN_WEIGHTS,
) -> dict[str, Mapping[str, Any]]:
    active_by_domain: dict[str, Mapping[str, Any]] = {}
    for domain_name in domain_weights:
        domain_row = domains_by_name.get(domain_name)
        if (
            domain_row is not None
            and _is_finite_number(domain_row.get("log_risk_ratio"))
            and _is_finite_number(domain_row.get("log_variance"))
            and float(domain_row["log_variance"]) > 0.0
        ):
            active_by_domain[domain_name] = domain_row
    return active_by_domain


def _composite_log_and_variance(
    active_by_domain: Mapping[str, Mapping[str, Any]],
    cov_cost_approp: float | None,
    domain_weights: Mapping[str, float] = BASE_DOMAIN_WEIGHTS,
) -> tuple[float, float, float, float]:
    active_weight_sum = sum(domain_weights[name] for name in active_by_domain)
    norm_weights_by_domain = {name: domain_weights[name] / active_weight_sum for name in active_by_domain}
    overall_log_rr = sum(
        norm_weights_by_domain[name] * float(domain_row["log_risk_ratio"])
        for name, domain_row in active_by_domain.items()
    )
    overall_var = sum(
        (norm_weights_by_domain[name] ** 2) * float(domain_row["log_variance"])
        for name, domain_row in active_by_domain.items()
    )
    if "cost" in active_by_domain and "appropriateness" in active_by_domain:
        corr = float(cov_cost_approp) if _is_finite_number(cov_cost_approp) else DEFAULT_COST_APPROP_CORR
        corr = max(0.0, min(MAX_COST_APPROP_CORR, corr))
        overall_var += (
            2.0
            * norm_weights_by_domain["cost"]
            * norm_weights_by_domain["appropriateness"]
            * corr
            * math.sqrt(
                float(active_by_domain["cost"]["log_variance"])
                * float(active_by_domain["appropriateness"]["log_variance"])
            )
        )
    mean_reliability = sum(
        norm_weights_by_domain[name] * max(0.0, min(1.0, float(domain_row.get("shrinkage_reliability") or 0.0)))
        for name, domain_row in active_by_domain.items()
    )
    return overall_log_rr, max(overall_var, 1e-9), active_weight_sum, mean_reliability


def _compute_claims_only_baseline(
    active_by_domain: Mapping[str, Mapping[str, Any]],
    domain_weights: Mapping[str, float] = BASE_DOMAIN_WEIGHTS,
) -> tuple[float | None, float | None]:
    claims_domains = [name for name in ("cost", "appropriateness") if name in active_by_domain]
    if not claims_domains:
        return None, None
    claims_weight_sum = sum(domain_weights[name] for name in claims_domains)
    claims_log_rr = sum(
        (domain_weights[name] / claims_weight_sum) * float(active_by_domain[name]["log_risk_ratio"])
        for name in claims_domains
    )
    claims_only_rr = math.exp(claims_log_rr)
    return claims_only_rr, logistic_score_from_rr(claims_only_rr)


def compute_confidence_v3(
    overall_se: float,
    mean_reliability: float,
    active_weight_sum: float,
) -> float:
    """Compute reliability-aware composite confidence in [0, 100]."""
    clamped_rel = max(0.0, min(1.0, float(mean_reliability)))
    precision_score = 100.0 * math.exp(-CONFIDENCE_SE_SLOPE * max(float(overall_se), 0.0))
    reliability_factor = CONFIDENCE_RELIABILITY_FLOOR + CONFIDENCE_RELIABILITY_SCALE * math.sqrt(clamped_rel)
    coverage_factor = CONFIDENCE_COVERAGE_FLOOR + CONFIDENCE_COVERAGE_SCALE * max(0.0, min(1.0, active_weight_sum))
    raw_confidence = precision_score * reliability_factor * coverage_factor
    return round_half_up_2(max(0.0, min(100.0, raw_confidence)))


def _is_low_qpp_vetoed(
    active_by_domain: Mapping[str, Mapping[str, Any]],
    low_qpp_veto: bool | None,
) -> bool:
    if low_qpp_veto is not None:
        return bool(low_qpp_veto)
    effect_domain = active_by_domain.get("effectiveness")
    if effect_domain is None:
        return False
    return is_low_qpp_high_tier_vetoed(effect_domain.get("observed"), effect_domain.get("target"))


def combine_domains_v3(
    domains_by_name: Mapping[str, Mapping[str, Any] | None],
    *,
    cov_cost_approp: float | None = None,
    low_qpp_veto: bool | None = None,
    domain_weights: Mapping[str, float] | None = None,
) -> dict[str, Any] | None:
    """Combine active domains using exact covariance variance w^T Sigma w and low-QPP veto."""
    weights = domain_weights if domain_weights is not None else BASE_DOMAIN_WEIGHTS
    active_by_domain = _collect_active_domains(domains_by_name, weights)
    if not active_by_domain:
        return None
    overall_log_rr, overall_var, active_weight_sum, mean_reliability = _composite_log_and_variance(
        active_by_domain,
        cov_cost_approp,
        weights,
    )
    overall_se = math.sqrt(overall_var)
    rr_point = math.exp(overall_log_rr)
    ci90_low = math.exp(overall_log_rr - Z_90 * overall_se)
    ci90_high = math.exp(overall_log_rr + Z_90 * overall_se)
    confidence_0_100 = compute_confidence_v3(overall_se, mean_reliability, active_weight_sum)
    tier_fields = evaluate_tier_v3(
        rr_point,
        ci90_low,
        ci90_high,
        confidence_0_100,
        low_qpp_veto=_is_low_qpp_vetoed(active_by_domain, low_qpp_veto),
    )
    claims_only_rr, claims_only_score = _compute_claims_only_baseline(active_by_domain, weights)
    cost_domain = active_by_domain.get("cost")
    has_claims = ("cost" in active_by_domain) or ("appropriateness" in active_by_domain)
    has_effect = "effectiveness" in active_by_domain
    return {
        "risk_ratio_point": rr_point,
        "ci75_low": math.exp(overall_log_rr - Z_75 * overall_se),
        "ci75_high": math.exp(overall_log_rr + Z_75 * overall_se),
        "ci90_low": ci90_low,
        "ci90_high": ci90_high,
        "score_0_100": logistic_score_from_rr(rr_point),
        "claims_only_rr_point": claims_only_rr,
        "claims_only_score_0_100": claims_only_score,
        "estimated_cost_level": cost_level_from_rr(float(cost_domain["risk_ratio"])) if cost_domain else None,
        "confidence_0_100": confidence_0_100,
        "confidence_band": confidence_band_from_score(confidence_0_100),
        "data_coverage_0_100": round_half_up_2(100.0 * active_weight_sum),
        "score_method": "direct" if has_claims else ("mixed" if has_effect else "unavailable"),
        "cost_source": "medicare_claims" if cost_domain is not None else "unavailable",
        "active_domain_count": len(active_by_domain),
        "has_claims": has_claims,
        "has_qpp": has_effect,
        **tier_fields,
    }


def estimated_confidence_v3(profile: Mapping[str, Any], peer_count: int) -> float:
    """Compute peer-estimated confidence strictly capped at <= 40 (never tier-eligible)."""
    confidence = 12.0
    if _has_meaningful_identity(profile.get("taxonomy_code")):
        confidence += 10.0
    if _has_meaningful_identity(profile.get("specialty_key")):
        confidence += 5.0
    if _has_meaningful_identity(profile.get("zip5")):
        confidence += 5.0
    elif _has_meaningful_identity(profile.get("state_key")):
        confidence += 3.0
    if _has_meaningful_identity(profile.get("provider_class")):
        confidence += 3.0
    if peer_count >= MIN_NATIONAL_PEER_N:
        confidence += 5.0
    elif peer_count >= MIN_LOCAL_PEER_N:
        confidence += 3.0
    return round_half_up_2(min(confidence, ESTIMATED_CONFIDENCE_CAP))
