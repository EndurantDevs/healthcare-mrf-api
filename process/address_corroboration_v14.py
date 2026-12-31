# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Scoring Version 14 (V14) captive-network & first-party operator corroboration oracle.

Implements exact Python reference parity with ``address_corroboration_v14.rs`` and
``address_corroboration_v14_gls.rs``: 54-step Lentz ``beta_05_lower``, Route B
captive-building filter, Route A/B captivity scoring, extended stale-doc revocation,
relocation anchors, operator-scoped campus anchors, observability-conditional GLS,
and one-way post-cap office merge with parent-scoped LOO debits and ``_unmatched_score``.
"""

from __future__ import annotations

import math
import struct
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace

from process import address_corroboration_v8_sql as v8_sql
from process import address_corroboration_v10 as v10
from process import address_corroboration_v11 as v11
from process.address_corroboration_v14_sql import (
    CAMPUS_ANCHOR_MAX_MILES,
    CAMPUS_ANCHOR_MIN_KAPPA,
    CAP_ASSIGN_ONLY_LOGIT,
    CAPTIVE_FANOUT_EXP,
    CAPTIVE_FANOUT_FULL_MAX,
    CAPTIVE_FANOUT_TAPER_MAX,
    CAPTIVE_RELOC_MIN_ALPHA,
    FIRST_PARTY_ALPHA_OPEN,
    FIRST_PARTY_EXCL_HI,
    FIRST_PARTY_EXCL_LO,
    FIRST_PARTY_MIN_SENSITIVITY_P,
    ROUTE_B_MIN_SENSITIVITY_P,
    STRUCT_ANCHORED_SCALE,
    W_CAMPUS,
    W_STRUCT_CAPTIVE,
    ZERO_EV_SUPPRESS_MIN_ALPHA,
    office_v14_merged_ctes_sql,
    pinned_captive_buildings_cte_sql,
    v14_anchor_ctes_sql,
    v14_captivity_ctes_sql,
    v14_gls_loo_sql,
)

__all__ = [
    "CAMPUS_ANCHOR_MAX_MILES",
    "CAMPUS_ANCHOR_MIN_KAPPA",
    "CAPTIVE_FANOUT_EXP",
    "CAPTIVE_FANOUT_FULL_MAX",
    "CAPTIVE_FANOUT_TAPER_MAX",
    "CAPTIVE_RELOC_MIN_ALPHA",
    "CAP_ASSIGN_ONLY_LOGIT",
    "FIRST_PARTY_ALPHA_OPEN",
    "FIRST_PARTY_EXCL_HI",
    "FIRST_PARTY_EXCL_LO",
    "FIRST_PARTY_MIN_SENSITIVITY_P",
    "ROUTE_B_MIN_SENSITIVITY_P",
    "SMALL_SOURCE_MAX_NPIS",
    "STRUCT_ANCHORED_SCALE",
    "W_CAMPUS",
    "W_STRUCT_CAPTIVE",
    "ZERO_EV_SUPPRESS_MIN_ALPHA",
    "PyCaptiveBuildingDecision",
    "PyOfficeMergeInput",
    "PyOfficeMergeOutcome",
    "PyPayerCaptivityInput",
    "PyV14BuildingCaptivity",
    "PyV14BuildingInput",
    "PyV14BuildingOutput",
    "PyV14CampusBuilding",
    "PyV14DistanceAnchor",
    "PyV14RelocBuilding",
    "PyV14StaleDocBuilding",
    "beta_05_lower_py",
    "betainc_py",
    "ceil_conservative_debit_6_py",
    "compute_payer_captivity_py",
    "detect_campus_anchors_v14_py",
    "evaluate_route_b_candidate_py",
    "extend_anchor_geos_v14_py",
    "ln_gamma_py",
    "merge_office_v14_py",
    "office_v14_merged_ctes_sql",
    "pinned_captive_buildings_cte_sql",
    "revoke_stale_docs_v14_py",
    "score_npi_v14_py",
    "select_building_captivity_py",
    "select_distance_anchors_v14_py",
    "v14_anchor_ctes_sql",
    "v14_captivity_ctes_sql",
    "v14_gls_loo_sql",
]

SMALL_SOURCE_MAX_NPIS = 2_500
_ROUTE_B_MIN_NPIS = 10
_ROUTE_B_LARGE_MIN_NPIS = 25
_ROUTE_B_MAX_AVG_OTHER = 0.45
_ROUTE_B_FULL_KAPPA_AVG_OTHER = 0.25
_ROUTE_B_LARGE_MIN_ELB = 0.75
_ROUTE_B_SMALL_MIN_ELB = 0.70
_ROUTE_B_LARGE_MIN_ANCHORED = 3
_ROUTE_B_SMALL_MIN_ANCHORED = 2
_ROUTE_B_LARGE_MIN_ANC_RATE = 0.05
_ROUTE_B_SMALL_MIN_ANC_RATE = 0.10
_ROUTE_B_MULTI_CLINIC_MIN_ENRICH = 3.0
_ROUTE_B_FEW_CLINIC_MIN_RECALL = 0.70
_ROUTE_B_FEW_CLINIC_LARGE_MIN_ANC_RATE = 0.10
_ROUTE_B_FEW_CLINIC_SMALL_MIN_ANC_RATE = 0.15
_ROUTE_B_FEW_CLINIC_LARGE_N = 100
_BELOW_DEFAULT_LOGIT = -0.2412

_LANCZOS_COEFFS: tuple[float, ...] = (
    0.9999999999998099,
    676.5203681218851,
    -1259.1392167224028,
    771.3234287776531,
    -176.6150291621406,
    12.507343278686905,
    -0.13857109526572012,
    9.984369578019572e-6,
    1.5056327351493116e-7,
)


def ln_gamma_py(x: float) -> float:
    """Lanczos log-gamma matching Rust binary64 precision for positive ``x``."""
    shifted = x - 1.0
    series = _LANCZOS_COEFFS[0]
    for idx in range(1, len(_LANCZOS_COEFFS)):
        series += _LANCZOS_COEFFS[idx] / (shifted + float(idx))
    shift_term = shifted + 7.5
    return 0.5 * math.log(2.0 * math.pi) + (shifted + 0.5) * math.log(shift_term) - shift_term + math.log(series)


def _betacf_py(alpha_param: float, beta_param: float, x: float) -> float:
    eps = 3.0e-14
    fpmin = 1.0e-30
    qab = alpha_param + beta_param
    qap = alpha_param + 1.0
    qam = alpha_param - 1.0
    cf_c = 1.0
    cf_d = 1.0 - qab * x / qap
    cf_d = 1.0 / (fpmin if abs(cf_d) < fpmin else cf_d)
    cf_h = cf_d
    for step in range(1, 201):
        mf = float(step)
        m2 = 2.0 * mf
        aa_even = mf * (beta_param - mf) * x / ((qam + m2) * (alpha_param + m2))
        cf_d = 1.0 + aa_even * cf_d
        cf_d = 1.0 / (fpmin if abs(cf_d) < fpmin else cf_d)
        cf_c = 1.0 + aa_even / cf_c
        cf_c = fpmin if abs(cf_c) < fpmin else cf_c
        cf_h *= cf_d * cf_c
        aa_odd = -(alpha_param + mf) * (qab + mf) * x / ((alpha_param + m2) * (qap + m2))
        cf_d = 1.0 + aa_odd * cf_d
        cf_d = 1.0 / (fpmin if abs(cf_d) < fpmin else cf_d)
        cf_c = 1.0 + aa_odd / cf_c
        cf_c = fpmin if abs(cf_c) < fpmin else cf_c
        delta = cf_d * cf_c
        cf_h *= delta
        if abs(delta - 1.0) < eps:
            break
    return cf_h


def betainc_py(alpha_param: float, beta_param: float, x: float) -> float:
    """Regularized incomplete beta function ``I_x(alpha_param, beta_param)``."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    ln_bt = (
        ln_gamma_py(alpha_param + beta_param)
        - ln_gamma_py(alpha_param)
        - ln_gamma_py(beta_param)
        + alpha_param * math.log(x)
        + beta_param * math.log(1.0 - x)
    )
    bt = math.exp(ln_bt)
    if x < (alpha_param + 1.0) / (alpha_param + beta_param + 2.0):
        return max(0.0, min(1.0, bt * _betacf_py(alpha_param, beta_param, x) / alpha_param))
    return max(0.0, min(1.0, 1.0 - bt * _betacf_py(beta_param, alpha_param, 1.0 - x) / beta_param))


def beta_05_lower_py(n_solo: int, n_total: int) -> float:
    """Exact 54-step bisection for 5th-percentile lower bound of ``Beta(n_solo - 1, n - n_solo + 1)``."""
    if n_solo <= 1 or n_total <= 1:
        return 0.0
    if n_solo >= n_total:
        return 0.05 ** (1.0 / float(n_total - 1))
    alpha_param = float(n_solo - 1)
    beta_param = float(n_total - n_solo + 1)
    lo = 0.0
    hi = 1.0
    for _ in range(54):
        mid = 0.5 * (lo + hi)
        if betainc_py(alpha_param, beta_param, mid) < 0.05:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


@dataclass(frozen=True)
class PyCaptiveBuildingDecision:
    """Evaluated Route B captive-building metrics after filtering."""

    avg_other_families: float
    enrichment_ratio: float
    kappa_bldg: float


def _is_route_b_enrichment_valid(
    n_family_npis: int,
    n_anchored: int,
    anc_rate: float,
    a_pool_eff: int,
    u_eff: int,
    enrichment_ratio: float,
) -> bool:
    if n_family_npis * 4 <= u_eff:
        return enrichment_ratio >= _ROUTE_B_MULTI_CLINIC_MIN_ENRICH
    recall = float(n_anchored) / float(a_pool_eff)
    min_rate = (
        _ROUTE_B_FEW_CLINIC_LARGE_MIN_ANC_RATE
        if n_family_npis >= _ROUTE_B_FEW_CLINIC_LARGE_N
        else _ROUTE_B_FEW_CLINIC_SMALL_MIN_ANC_RATE
    )
    return recall >= _ROUTE_B_FEW_CLINIC_MIN_RECALL and anc_rate >= min_rate


def evaluate_route_b_candidate_py(
    n_family_npis: int,
    n_solo_npis: int,
    sum_other_families: int,
    n_anchored: int,
    a_pool_count: int,
    u_fs_count: int,
) -> PyCaptiveBuildingDecision | None:
    """Evaluate whether a ``(base_building_key, family_key)`` qualifies under Route B."""
    if n_family_npis < _ROUTE_B_MIN_NPIS:
        return None
    n_f = float(n_family_npis)
    avg_other = float(sum_other_families) / n_f
    if avg_other >= _ROUTE_B_MAX_AVG_OTHER:
        return None
    anc_rate = float(n_anchored) / n_f
    e_lb = beta_05_lower_py(n_solo_npis, n_family_npis)
    if n_family_npis >= _ROUTE_B_LARGE_MIN_NPIS:
        is_size_valid = (
            e_lb >= _ROUTE_B_LARGE_MIN_ELB
            and n_anchored >= _ROUTE_B_LARGE_MIN_ANCHORED
            and anc_rate >= _ROUTE_B_LARGE_MIN_ANC_RATE
        )
    else:
        is_size_valid = (
            e_lb >= _ROUTE_B_SMALL_MIN_ELB
            and n_anchored >= _ROUTE_B_SMALL_MIN_ANCHORED
            and anc_rate >= _ROUTE_B_SMALL_MIN_ANC_RATE
        )
    if not is_size_valid:
        return None
    a_pool_eff = max(a_pool_count, n_anchored)
    u_eff = max(u_fs_count, n_family_npis)
    enrichment_ratio = (float(n_anchored) * float(u_eff)) / (float(a_pool_eff) * n_f)
    if not _is_route_b_enrichment_valid(n_family_npis, n_anchored, anc_rate, a_pool_eff, u_eff, enrichment_ratio):
        return None
    raw_kappa = max(
        0.0,
        min(1.0, (_ROUTE_B_MAX_AVG_OTHER - avg_other) / (_ROUTE_B_MAX_AVG_OTHER - _ROUTE_B_FULL_KAPPA_AVG_OTHER)),
    )
    kappa_bldg = v10.quantize_f32_for_storage(raw_kappa)
    if kappa_bldg <= 0.0:
        return None
    return PyCaptiveBuildingDecision(
        avg_other_families=v10.quantize_f32_for_storage(avg_other),
        enrichment_ratio=v10.quantize_f32_for_storage(enrichment_ratio),
        kappa_bldg=kappa_bldg,
    )


@dataclass(frozen=True)
class PyPayerCaptivityInput:
    """Inputs for computing per-(building, parent) captivity ``(kappa_p, alpha_p)``."""

    has_street_row: bool
    is_informative: bool
    n_locs: int
    n_npis: int
    sensitivity_p: float
    captive_kappa_bldg: float
    is_first_party_obs: bool
    source_avg_other_families: float | None = None


def compute_payer_captivity_py(cap_input: PyPayerCaptivityInput) -> tuple[float, float]:
    """Compute per-(building, parent) ``(kappa_p, alpha_p)`` matching Rust bit-for-bit."""
    if not cap_input.has_street_row or not cap_input.is_informative:
        return 0.0, 0.0
    if cap_input.n_locs <= CAPTIVE_FANOUT_FULL_MAX:
        phi = 1.0
    elif cap_input.n_locs <= CAPTIVE_FANOUT_TAPER_MAX:
        phi = (float(CAPTIVE_FANOUT_FULL_MAX) / float(cap_input.n_locs)) ** CAPTIVE_FANOUT_EXP
    else:
        return 0.0, 0.0
    k_bldg = (
        max(0.0, min(1.0, cap_input.captive_kappa_bldg))
        if (cap_input.n_npis > 0 and cap_input.sensitivity_p >= ROUTE_B_MIN_SENSITIVITY_P)
        else 0.0
    )
    if (
        cap_input.is_first_party_obs
        and cap_input.n_npis > 0
        and cap_input.sensitivity_p >= FIRST_PARTY_MIN_SENSITIVITY_P
    ):
        avg_other = cap_input.source_avg_other_families if cap_input.source_avg_other_families is not None else 0.0
        w_excl = max(0.0, min(1.0, (FIRST_PARTY_EXCL_HI - avg_other) / (FIRST_PARTY_EXCL_HI - FIRST_PARTY_EXCL_LO)))
        k_fp = w_excl
        a_fp = 1.0 if w_excl >= 0.50 else FIRST_PARTY_ALPHA_OPEN
    else:
        k_fp = 0.0
        a_fp = 0.0
    return phi * max(k_bldg, k_fp), phi * max(k_bldg, a_fp)


@dataclass(frozen=True)
class PyV14BuildingCaptivity:
    """Selected per-building captivity summary."""

    kappa_b: float = 0.0
    alpha_b: float = 0.0
    capt_parent_key: str | None = None


def select_building_captivity_py(
    candidates: Sequence[tuple[str, float, float]],
) -> PyV14BuildingCaptivity:
    """Select winning ``(kappa_b, alpha_b, capt_parent_key)`` with deterministic tie-break."""
    best: tuple[str, float, float] | None = None
    for parent_key, kappa_p, alpha_p in candidates:
        if alpha_p <= 0.0:
            continue
        if best is None:
            best = (parent_key, kappa_p, alpha_p)
            continue
        best_parent, best_k, best_a = best
        is_better = alpha_p > best_a or (
            alpha_p == best_a and (kappa_p > best_k or (kappa_p == best_k and parent_key < best_parent))
        )
        if is_better:
            best = (parent_key, kappa_p, alpha_p)
    if best is None:
        return PyV14BuildingCaptivity()
    return PyV14BuildingCaptivity(kappa_b=best[1], alpha_b=best[2], capt_parent_key=best[0])


@dataclass(frozen=True)
class PyV14StaleDocBuilding:
    """Per-building metadata for V14 extended stale-``cms_doctors`` revocation."""

    has_pri: bool
    has_doc: bool
    geo: tuple[float, float] | None
    state: str | None
    positive_family_count: int
    alpha_b: float = 0.0


def _apply_captive_stale_doc_gate(
    buildings: Sequence[PyV14StaleDocBuilding],
    revoked: list[bool],
    lic_states: set[str],
) -> None:
    has_captive_gate = any(
        bldg.has_pri
        and (st := v11._normalize_state_code(bldg.state)) is not None
        and st in lic_states
        and bldg.alpha_b >= CAPTIVE_RELOC_MIN_ALPHA
        and bldg.positive_family_count >= 1
        for bldg in buildings
    )
    if not has_captive_gate:
        return
    pri_geos = [geo for bldg in buildings if bldg.has_pri and (geo := v10._normalize_geo_py(bldg.geo)) is not None]
    if not pri_geos:
        return
    pri_states = {
        st for bldg in buildings if bldg.has_pri and (st := v11._normalize_state_code(bldg.state)) is not None
    }
    for idx, bldg in enumerate(buildings):
        if revoked[idx] or not bldg.has_doc or bldg.has_pri:
            continue
        if (geo := v10._normalize_geo_py(bldg.geo)) is None:
            continue
        st = v11._normalize_state_code(bldg.state)
        if st is not None and (st in pri_states or st in lic_states):
            continue
        if min(v10._haversine_py(geo, pg) for pg in pri_geos) >= v11.STALE_DOC_REVOKE_MIN_MILES:
            revoked[idx] = True


def revoke_stale_docs_v14_py(
    buildings: Sequence[PyV14StaleDocBuilding],
    *,
    is_organization: bool = False,
    should_revoke_stale_pri: bool = False,
    is_telehealth_specialty: bool = False,
    has_recent_registry_6m: bool = False,
    has_recent_registry_12m: bool = False,
    primary_license_states: Sequence[str] = (),
) -> list[bool]:
    """Pure-Python V14 stale-``cms_doctors`` revocation matching Rust and SQL."""
    v13_bldgs = [
        v11.PyV13StaleDocBuilding(
            has_pri=bldg.has_pri,
            has_doc=bldg.has_doc,
            geo=bldg.geo,
            state=bldg.state,
            positive_family_count=bldg.positive_family_count,
        )
        for bldg in buildings
    ]
    revoked = v11.evaluate_stale_doc_revocation_py(
        v13_bldgs,
        is_organization=is_organization,
        revoke_stale_pri=should_revoke_stale_pri,
        is_telehealth_specialty=is_telehealth_specialty,
        has_recent_registry_6m=has_recent_registry_6m,
        has_recent_registry_12m=has_recent_registry_12m,
        primary_license_states=primary_license_states,
    )
    lic_states = {code for raw in primary_license_states if (code := v11._normalize_state_code(raw)) is not None}
    if not (
        is_organization
        or should_revoke_stale_pri
        or is_telehealth_specialty
        or not has_recent_registry_12m
        or not lic_states
    ):
        _apply_captive_stale_doc_gate(buildings, revoked, lic_states)
    return revoked


@dataclass(frozen=True)
class PyV14DistanceAnchor:
    """Building metadata for V14 pre-relocation distance anchor selection."""

    has_pri: bool
    has_doc: bool
    has_pecos: bool
    positive_family_count: int
    alpha_b: float
    geo: tuple[float, float] | None


def _is_v14_distance_anchor(
    bldg: PyV14DistanceAnchor,
    geo: tuple[float, float] | None,
    *,
    drop_stale_pri: bool,
    has_pri_geo: bool,
    has_doc_geo: bool,
    has_corr_doc_geo: bool,
    has_corr_pecos_geo: bool,
    min_fams: int,
) -> bool:
    if bldg.has_pecos and geo is not None and bldg.alpha_b >= CAPTIVE_RELOC_MIN_ALPHA:
        return True
    is_corr = bldg.positive_family_count >= min_fams or bldg.alpha_b >= CAPTIVE_RELOC_MIN_ALPHA
    if drop_stale_pri:
        if has_corr_doc_geo:
            return bldg.has_doc and geo is not None and is_corr
        if has_corr_pecos_geo:
            return bldg.has_pecos and geo is not None and is_corr
        return False
    if has_pri_geo:
        return bldg.has_pri or (geo is not None and bldg.has_doc and is_corr)
    if has_doc_geo:
        return bldg.has_doc and geo is not None
    return bldg.has_pecos and geo is not None


def select_distance_anchors_v14_py(
    buildings: Sequence[PyV14DistanceAnchor],
    *,
    drop_stale_pri: bool,
) -> tuple[list[tuple[float, float]], list[bool]]:
    """Select V14 pre-relocation distance anchors treating 1-payer captive medical rows as corroborated."""
    min_fams = v8_sql.V8_ANCHOR_CORROBORATION_MIN_PAYERS
    norm_geos = [v10._normalize_geo_py(bldg.geo) for bldg in buildings]
    pairs = list(zip(buildings, norm_geos, strict=True))
    has_pri_geo = any(bldg.has_pri and geo is not None for bldg, geo in pairs)
    has_doc_geo = any(bldg.has_doc and geo is not None for bldg, geo in pairs)
    has_corr_doc_geo = any(
        bldg.has_doc
        and geo is not None
        and (bldg.positive_family_count >= min_fams or bldg.alpha_b >= CAPTIVE_RELOC_MIN_ALPHA)
        for bldg, geo in pairs
    )
    has_corr_pecos_geo = any(
        bldg.has_pecos
        and geo is not None
        and (bldg.positive_family_count >= min_fams or bldg.alpha_b >= CAPTIVE_RELOC_MIN_ALPHA)
        for bldg, geo in pairs
    )
    anchor_geos: list[tuple[float, float]] = []
    is_anchor_flags: list[bool] = []
    for bldg, geo in pairs:
        is_anchored = _is_v14_distance_anchor(
            bldg,
            geo,
            drop_stale_pri=drop_stale_pri,
            has_pri_geo=has_pri_geo,
            has_doc_geo=has_doc_geo,
            has_corr_doc_geo=has_corr_doc_geo,
            has_corr_pecos_geo=has_corr_pecos_geo,
            min_fams=min_fams,
        )
        is_anchor_flags.append(is_anchored)
        if is_anchored and geo is not None:
            anchor_geos.append(geo)
    return anchor_geos, is_anchor_flags


@dataclass(frozen=True)
class PyV14RelocBuilding:
    """Building metadata for license-backed captive relocation anchors."""

    alpha_b: float
    state: str | None
    geo: tuple[float, float] | None


def extend_anchor_geos_v14_py(
    buildings: Sequence[PyV14RelocBuilding],
    *,
    is_organization: bool,
    has_recent_registry: bool,
    has_any_recent_pri: bool,
    primary_license_states: Sequence[str],
    anchor_geos: list[tuple[float, float]],
    is_anchor_flags: list[bool],
    anchor_states: list[str],
) -> None:
    """Extend V14 distance anchors with license-backed captive buildings."""
    lic_states = {code for raw in primary_license_states if (code := v11._normalize_state_code(raw)) is not None}
    if is_organization or has_recent_registry or has_any_recent_pri or not lic_states:
        return
    for idx, bldg in enumerate(buildings):
        st = v11._normalize_state_code(bldg.state)
        if bldg.alpha_b < CAPTIVE_RELOC_MIN_ALPHA or st is None or st not in lic_states:
            continue
        if st not in anchor_states:
            anchor_states.append(st)
        if (geo := v10._normalize_geo_py(bldg.geo)) is not None:
            anchor_geos.append(geo)
            is_anchor_flags[idx] = True


@dataclass(frozen=True)
class PyV14CampusBuilding:
    """Building metadata for operator-scoped campus anchor detection."""

    eff_is_anchored: bool
    has_street_row: bool
    kappa_b: float
    state: str | None
    geo: tuple[float, float] | None
    pos_families: frozenset[str]


def detect_campus_anchors_v14_py(buildings: Sequence[PyV14CampusBuilding]) -> list[bool]:
    """Identify non-anchored street buildings within 0.5 miles of an operator-scoped anchor."""
    flags = [False] * len(buildings)
    for idx, bldg in enumerate(buildings):
        st = v11._normalize_state_code(bldg.state)
        geo = v10._normalize_geo_py(bldg.geo)
        if (
            bldg.eff_is_anchored
            or not bldg.has_street_row
            or bldg.kappa_b < CAMPUS_ANCHOR_MIN_KAPPA
            or not bldg.pos_families
            or st is None
            or geo is None
        ):
            continue
        flags[idx] = any(
            anc.eff_is_anchored
            and v11._normalize_state_code(anc.state) == st
            and bool(anc.pos_families)
            and anc.pos_families.issubset(bldg.pos_families)
            and (ageo := v10._normalize_geo_py(anc.geo)) is not None
            and v10._haversine_py(geo, ageo) <= CAMPUS_ANCHOR_MAX_MILES
            for anc in buildings
        )
    return flags


@dataclass(frozen=True)
class PyV14BuildingInput:
    """Per-building input for Python V14 observability-conditional GLS scoring."""

    has_cms_doctors: bool
    has_pecos_ffs: bool
    eff_has_nppes_primary: bool
    has_recent_nppes_primary: bool
    has_street_row: bool
    is_campus_anchor: bool
    state: str | None
    distance_to_anchor_miles: float | None
    is_distance_anchor: bool
    moved_out_of_state: bool
    kappa_b: float
    alpha_b: float
    present_payer_indices: tuple[int, ...]


@dataclass(frozen=True)
class PyV14BuildingOutput:
    """Per-building output from Python V14 observability-conditional GLS scoring."""

    guard_logit: float
    pre_suite_logit: float
    eff_is_anchored: bool
    is_campus_anchor: bool
    loo_logits: dict[str, float]


@dataclass(frozen=True)
class _V14BldgState:
    bldg: PyV14BuildingInput
    present_indices: frozenset[int]
    e_by_payer: dict[int, float]
    fam_pos_by_key: dict[str, float]
    fam_neg_by_key: dict[str, float]
    fam_pres_by_key: dict[str, int]
    h_pres: float
    h_abs: float
    num_pos: float
    num_neg: float
    pp: float
    pn_eff: float
    pos_family_count: int
    base_no_zev: float
    waived_abs_anchor: float
    geo_term: float
    eff_anc: bool
    n_pres_inf: int
    guard: float


def _v14_base_terms_py(
    bldg: PyV14BuildingInput,
    *,
    n_doc_bldgs: int,
    n_pecos_bldgs: int,
    has_eff_pri_any: bool,
    is_organization: bool,
) -> tuple[float, float, float]:
    geo_term = (
        0.0
        if is_organization
        else v11._geo_logit(
            bldg.distance_to_anchor_miles,
            is_anchor=bldg.is_distance_anchor,
            moved_oos=bldg.moved_out_of_state,
        )
    )
    abs_scale = 0.0 if bldg.is_campus_anchor else ((1.0 - bldg.kappa_b) if geo_term >= 0.0 else 1.0)
    if bldg.has_cms_doctors:
        doc_term = 1.35 / (max(1, n_doc_bldgs) ** 0.25) + (0.20 if bldg.has_pecos_ffs else 0.0)
    elif bldg.has_pecos_ffs:
        doc_term = 0.90 / (max(1, n_pecos_bldgs) ** 0.25)
    elif n_doc_bldgs > 0:
        doc_term = -0.30 * abs_scale
    else:
        doc_term = 0.0
    if bldg.eff_has_nppes_primary:
        pri_term = 1.55 + (0.50 if bldg.has_recent_nppes_primary else 0.0)
    elif has_eff_pri_any:
        pri_term = -0.25 * abs_scale
    else:
        pri_term = 0.0
    eff_anc = bldg.has_cms_doctors or bldg.has_pecos_ffs or bldg.eff_has_nppes_primary
    campus_term = W_CAMPUS if bldg.is_campus_anchor else 0.0
    struct_term = (
        W_STRUCT_CAPTIVE * bldg.alpha_b * (STRUCT_ANCHORED_SCALE if (eff_anc or bldg.is_campus_anchor) else 1.0)
    )
    base_no_zev = -1.20 + doc_term + pri_term + geo_term + campus_term + struct_term
    waived_abs = max(0.0, -pri_term) + max(0.0, -doc_term)
    return base_no_zev, waived_abs, geo_term


def _v14_gls_sums_py(
    count_by_family: Mapping[str, int],
    fam_pos: Mapping[str, float],
    fam_neg: Mapping[str, float],
    fam_pres: Mapping[str, int],
    kappa_b: float,
) -> tuple[float, float, float, float, float, float]:
    h_pres = 0.0
    h_abs = 0.0
    num_pos = 0.0
    num_neg = 0.0
    for fam_key, nc in count_by_family.items():
        n_pres_c = fam_pres.get(fam_key, 0)
        d_c = v11.gls_family_denom(nc)
        h_pres += float(n_pres_c) / d_c
        h_abs += float(nc - n_pres_c) / d_c
        num_pos += fam_pos.get(fam_key, 0.0) / d_c
        num_neg += fam_neg.get(fam_key, 0.0) / d_c
    pi_b = 1.0 - kappa_b
    h_sum = h_pres + pi_b * h_abs
    if h_sum > 0.0:
        denom = 1.0 + v11.GLS_RHO0 * h_sum
        return h_pres, h_abs, num_pos, num_neg, num_pos / denom, v11.saturate_negative_llr_py((pi_b * num_neg) / denom)
    return h_pres, h_abs, num_pos, num_neg, 0.0, 0.0


def _eval_v14_bldg_state_py(
    bldg: PyV14BuildingInput,
    active_payers: Sequence[v11.PyV11ActivePayer],
    state_entry: tuple[list[int], dict[str, int], float],
    *,
    n_doc_bldgs: int,
    n_pecos_bldgs: int,
    has_eff_pri_any: bool,
    is_organization: bool,
) -> _V14BldgState:
    """Evaluate per-building V14 GLS totals, anchor terms, and initial guard logit."""
    present_indices = frozenset(bldg.present_payer_indices)
    ev = v11._accumulate_building_evidence(present_indices, active_payers, state_entry[0], is_organization)
    gls = _v14_gls_sums_py(state_entry[1], ev[1], ev[2], ev[3], bldg.kappa_b)
    base_terms = _v14_base_terms_py(
        bldg,
        n_doc_bldgs=n_doc_bldgs,
        n_pecos_bldgs=n_pecos_bldgs,
        has_eff_pri_any=has_eff_pri_any,
        is_organization=is_organization,
    )
    eff_anc = bldg.has_cms_doctors or bldg.has_pecos_ffs or bldg.eff_has_nppes_primary
    zero_ev = -1.50 if (ev[4] == 0 and not eff_anc and bldg.alpha_b < ZERO_EV_SUPPRESS_MIN_ALPHA) else 0.0
    return _V14BldgState(
        bldg=bldg,
        present_indices=present_indices,
        e_by_payer=ev[0],
        fam_pos_by_key=ev[1],
        fam_neg_by_key=ev[2],
        fam_pres_by_key=ev[3],
        h_pres=gls[0],
        h_abs=gls[1],
        num_pos=gls[2],
        num_neg=gls[3],
        pp=gls[4],
        pn_eff=gls[5],
        pos_family_count=len(ev[3]),
        base_no_zev=base_terms[0],
        waived_abs_anchor=base_terms[1],
        geo_term=base_terms[2],
        eff_anc=eff_anc,
        n_pres_inf=ev[4],
        guard=base_terms[0] + zero_ev + gls[4] + gls[5],
    )


def _v14_family_wo_totals_py(
    b_state: _V14BldgState,
    p_idx: int,
    nc: int,
    fam: str,
) -> tuple[float, float, float, float, int]:
    n_pres_c = b_state.fam_pres_by_key.get(fam, 0)
    is_pres = p_idx in b_state.present_indices
    d_c = v11.gls_family_denom(nc)
    s_pos_c = b_state.fam_pos_by_key.get(fam, 0.0)
    s_neg_c = b_state.fam_neg_by_key.get(fam, 0.0)
    if nc <= 1:
        return (
            max(0.0, b_state.h_pres - float(n_pres_c) / d_c),
            max(0.0, b_state.h_abs - float(nc - n_pres_c) / d_c),
            b_state.num_pos - s_pos_c / d_c,
            b_state.num_neg - s_neg_c / d_c,
            n_pres_c,
        )
    d_c_wo = v11.gls_family_denom(nc - 1)
    n_pres_wo = max(0, n_pres_c - (1 if is_pres else 0))
    e_p = b_state.e_by_payer[p_idx]
    return (
        max(0.0, b_state.h_pres - float(n_pres_c) / d_c + float(n_pres_wo) / d_c_wo),
        max(0.0, b_state.h_abs - float(nc - n_pres_c) / d_c + float((nc - 1) - n_pres_wo) / d_c_wo),
        b_state.num_pos - s_pos_c / d_c + (s_pos_c - (e_p if is_pres else 0.0)) / d_c_wo,
        b_state.num_neg - s_neg_c / d_c + (s_neg_c - (0.0 if is_pres else e_p)) / d_c_wo,
        n_pres_c,
    )


def _v14_guard_wo_payer_py(
    b_state: _V14BldgState,
    p_idx: int,
    active_payers: Sequence[v11.PyV11ActivePayer],
    gls_by_state: Mapping[str | None, tuple[list[int], dict[str, int], float]],
    *,
    is_npi_zero_winner: bool,
) -> tuple[float, int]:
    """Compute counterfactual V14 guard logit and positive-family count omitting ``p_idx``."""
    if p_idx not in b_state.e_by_payer:
        return b_state.guard, b_state.pos_family_count
    _, count_by_family, _ = gls_by_state[v11._normalize_state_code(b_state.bldg.state)]
    fam = active_payers[p_idx].family_key
    is_pres = p_idx in b_state.present_indices
    h_pres_wo, h_abs_wo, num_pos_wo, num_neg_wo, n_pres_c = _v14_family_wo_totals_py(
        b_state, p_idx, count_by_family[fam], fam
    )
    pi_b = 1.0 - b_state.bldg.kappa_b
    h_sum_wo = h_pres_wo + pi_b * h_abs_wo
    if h_sum_wo > 0.0:
        denom_wo = 1.0 + v11.GLS_RHO0 * h_sum_wo
        pp_wo = num_pos_wo / denom_wo
        pn_eff_wo = v11.saturate_negative_llr_py((pi_b * num_neg_wo) / denom_wo)
    else:
        pp_wo, pn_eff_wo = 0.0, 0.0
    rem_pres = b_state.n_pres_inf - (1 if is_pres else 0)
    zero_ev = (
        -1.50 if (rem_pres == 0 and not b_state.eff_anc and b_state.bldg.alpha_b < ZERO_EV_SUPPRESS_MIN_ALPHA) else 0.0
    )
    pos_fams_wo = max(0, b_state.pos_family_count - (1 if is_pres and n_pres_c <= 1 else 0))
    relief_wo = v11._zero_winner_relief_py(
        npi_zero_winner_eligible=is_npi_zero_winner,
        has_street_row=b_state.bldg.has_street_row,
        eff_is_anchored=b_state.eff_anc,
        pos_family_count=pos_fams_wo,
        pp=pp_wo,
        pn_eff=pn_eff_wo,
        waived_abs_anchor=b_state.waived_abs_anchor,
    )
    return b_state.base_no_zev + zero_ev + pp_wo + pn_eff_wo + relief_wo, pos_fams_wo


def _cap_assign_only_py(logit: float, pos_fams: int, *, is_eff_anc: bool, is_camp: bool) -> float:
    if pos_fams <= 1 and not is_eff_anc and not is_camp:
        return min(logit, CAP_ASSIGN_ONLY_LOGIT)
    return logit


def _compute_v14_gap_scales_py(states: Sequence[_V14BldgState], best_guard: float) -> list[float]:
    winner_families: set[str] = set()
    if math.isfinite(best_guard):
        for st in states:
            if st.bldg.has_street_row and st.guard >= best_guard - v8_sql.V8_OFFICE_MARGIN_TOLERANCE:
                winner_families.update(st.fam_pres_by_key.keys())
    return [
        (1.0 - st.bldg.kappa_b)
        if (st.bldg.kappa_b > 0.0 and (bool(winner_families.intersection(st.fam_pres_by_key)) or st.geo_term >= 0.0))
        else 1.0
        for st in states
    ]


def _enrich_v14_payers(
    buildings: Sequence[PyV14BuildingInput],
    active_payers: Sequence[v11.PyV11ActivePayer],
) -> list[v11.PyV11ActivePayer]:
    observed_by_idx: dict[int, set[str]] = defaultdict(set)
    for bldg in buildings:
        st = v11._normalize_state_code(bldg.state)
        if st is None:
            continue
        for idx in bldg.present_payer_indices:
            if 0 <= idx < len(active_payers):
                observed_by_idx[idx].add(st)
    return [
        v11.PyV11ActivePayer(
            channel=payer.channel,
            parent_key=payer.parent_key,
            family_key=payer.family_key,
            n_locs=payer.n_locs,
            p=payer.p,
            q=payer.q,
            llr_pos=payer.llr_pos,
            llr_neg=payer.llr_neg,
            n_npis=payer.n_npis,
            covered_states=payer.covered_states,
            npi_states=tuple(
                sorted(
                    {code for raw in payer.npi_states if (code := v11._normalize_state_code(raw)) is not None}
                    | observed_by_idx.get(idx, set())
                )
            ),
        )
        for idx, payer in enumerate(active_payers)
    ]


def _build_v14_state_gls_map(
    buildings: Sequence[PyV14BuildingInput],
    active_payers: Sequence[v11.PyV11ActivePayer],
    is_regionally_skipped: Callable[[v11.PyV11ActivePayer, str | None], bool],
) -> dict[str | None, tuple[list[int], dict[str, int], float]]:
    gls_by_state: dict[str | None, tuple[list[int], dict[str, int], float]] = {}
    for bldg in buildings:
        norm_st = v11._normalize_state_code(bldg.state)
        if norm_st in gls_by_state:
            continue
        eligible_indices = sorted(
            (
                idx
                for idx, payer in enumerate(active_payers)
                if payer.is_informative and not is_regionally_skipped(payer, norm_st)
            ),
            key=lambda idx: (active_payers[idx].channel, active_payers[idx].parent_key),
        )
        count_by_family: dict[str, int] = defaultdict(int)
        for idx in eligible_indices:
            count_by_family[active_payers[idx].family_key] += 1
        ordered = dict(sorted(count_by_family.items()))
        gls_by_state[norm_st] = (eligible_indices, ordered, 0.0)
    return gls_by_state


def _apply_v14_zero_winner_relief(
    initial_states: Sequence[_V14BldgState],
    enriched_payers: Sequence[v11.PyV11ActivePayer],
    *,
    is_organization: bool,
) -> tuple[list[_V14BldgState], bool]:
    street_guards = [st.guard for st in initial_states if st.bldg.has_street_row]
    initial_best = max(street_guards) if street_guards else float("-inf")
    is_non_high = is_organization or all(
        (not payer.is_informative) or payer.n_locs <= v8_sql.V8_EXTREME_FANOUT_FREE_LOCS for payer in enriched_payers
    )
    is_zero_winner = math.isfinite(initial_best) and initial_best < v11.ZERO_WINNER_LOGIT_THRESHOLD and is_non_high
    if not is_zero_winner:
        return list(initial_states), False
    relieved_states = [
        replace(
            st,
            guard=st.guard
            + v11._zero_winner_relief_py(
                npi_zero_winner_eligible=True,
                has_street_row=st.bldg.has_street_row,
                eff_is_anchored=st.eff_anc,
                pos_family_count=st.pos_family_count,
                pp=st.pp,
                pn_eff=st.pn_eff,
                waived_abs_anchor=st.waived_abs_anchor,
            ),
        )
        for st in initial_states
    ]
    return relieved_states, True


@dataclass(frozen=True)
class _V14LooContext:
    states: Sequence[_V14BldgState]
    pre_suite_logits: Sequence[float]
    enriched: Sequence[v11.PyV11ActivePayer]
    gls_by_state: Mapping[str | None, tuple[list[int], dict[str, int], float]]
    gap_scales: Sequence[float]
    should_apply_gap: bool
    is_zero_winner: bool


def _compute_v14_building_loo_py(
    bidx: int,
    loo_ctx: _V14LooContext,
    best_wo_cache: dict[int, float],
) -> dict[str, float]:
    st = loo_ctx.states[bidx]
    loo_logits: dict[str, float] = {}
    for p_idx in st.bldg.present_payer_indices:
        payer = loo_ctx.enriched[p_idx]
        if not payer.is_informative:
            loo_logits[payer.parent_key] = loo_ctx.pre_suite_logits[bidx]
            continue
        g_wo, pos_fams_wo = _v14_guard_wo_payer_py(
            st, p_idx, loo_ctx.enriched, loo_ctx.gls_by_state, is_npi_zero_winner=loo_ctx.is_zero_winner
        )
        gap_wo = 0.0
        if loo_ctx.should_apply_gap:
            if p_idx not in best_wo_cache:
                street_vals = [
                    _v14_guard_wo_payer_py(
                        other, p_idx, loo_ctx.enriched, loo_ctx.gls_by_state, is_npi_zero_winner=loo_ctx.is_zero_winner
                    )[0]
                    for other in loo_ctx.states
                    if other.bldg.has_street_row
                ]
                best_wo_cache[p_idx] = max(street_vals) if street_vals else float("-inf")
            best_wo = best_wo_cache[p_idx]
            if math.isfinite(best_wo):
                gap_wo = (
                    loo_ctx.gap_scales[bidx] * v11.COMPETITION_GAMMA * max(0.0, best_wo - g_wo - v11.COMPETITION_M0)
                )
        clamped = max(-15.0, min(15.0, g_wo - gap_wo))
        loo_logits[payer.parent_key] = _cap_assign_only_py(
            clamped, pos_fams_wo, is_eff_anc=st.eff_anc, is_camp=st.bldg.is_campus_anchor
        )
    return loo_logits


def _compute_v14_pre_suite_logits(
    states: Sequence[_V14BldgState],
    gap_scales: Sequence[float],
    best_guard: float,
    *,
    should_apply_gap: bool,
) -> list[float]:
    return [
        _cap_assign_only_py(
            max(
                -15.0,
                min(
                    15.0,
                    st.guard
                    - (
                        gap_scales[bidx] * v11.COMPETITION_GAMMA * max(0.0, best_guard - st.guard - v11.COMPETITION_M0)
                        if should_apply_gap
                        else 0.0
                    ),
                ),
            ),
            st.pos_family_count,
            is_eff_anc=st.eff_anc,
            is_camp=st.bldg.is_campus_anchor,
        )
        for bidx, st in enumerate(states)
    ]


def score_npi_v14_py(
    buildings: Sequence[PyV14BuildingInput],
    active_payers: Sequence[v11.PyV11ActivePayer],
    *,
    n_doc_bldgs: int,
    n_pecos_bldgs: int,
    has_eff_pri_any: bool,
    is_organization: bool,
    is_regionally_skipped: Callable[[v11.PyV11ActivePayer, str | None], bool] = v11._should_skip_regional,
) -> list[PyV14BuildingOutput]:
    """Pure-Python reference oracle for V14 observability-conditional GLS scoring and LOO."""
    if not buildings:
        return []
    enriched = _enrich_v14_payers(buildings, active_payers)
    gls_by_state = _build_v14_state_gls_map(buildings, enriched, is_regionally_skipped)
    initial_states = [
        _eval_v14_bldg_state_py(
            bldg,
            enriched,
            gls_by_state[v11._normalize_state_code(bldg.state)],
            n_doc_bldgs=n_doc_bldgs,
            n_pecos_bldgs=n_pecos_bldgs,
            has_eff_pri_any=has_eff_pri_any,
            is_organization=is_organization,
        )
        for bldg in buildings
    ]
    states, is_zero_winner = _apply_v14_zero_winner_relief(initial_states, enriched, is_organization=is_organization)
    street_guards = [st.guard for st in states if st.bldg.has_street_row]
    best_guard = max(street_guards) if street_guards else float("-inf")
    should_apply_gap = (not is_organization) and len(buildings) >= 2 and math.isfinite(best_guard)
    gap_scales = _compute_v14_gap_scales_py(states, best_guard)
    pre_suite_logits = _compute_v14_pre_suite_logits(states, gap_scales, best_guard, should_apply_gap=should_apply_gap)
    loo_ctx = _V14LooContext(
        states=states,
        pre_suite_logits=pre_suite_logits,
        enriched=enriched,
        gls_by_state=gls_by_state,
        gap_scales=gap_scales,
        should_apply_gap=should_apply_gap,
        is_zero_winner=is_zero_winner,
    )
    best_wo_cache: dict[int, float] = {}
    return [
        PyV14BuildingOutput(
            guard_logit=st.guard,
            pre_suite_logit=pre_suite_logits[bidx],
            eff_is_anchored=st.eff_anc,
            is_campus_anchor=st.bldg.is_campus_anchor,
            loo_logits=_compute_v14_building_loo_py(bidx, loo_ctx, best_wo_cache),
        )
        for bidx, st in enumerate(states)
    ]


def _sigmoid_score_int(logit: float) -> int:
    return int(math.floor(100.0 / (1.0 + math.exp(-logit)) + 0.5))


def _precision_score_py(logit: float, *, is_prec_unknown: bool, is_prec_city_zip: bool) -> int:
    if is_prec_unknown:
        return 0
    raw_sc = _sigmoid_score_int(logit)
    return min(10, raw_sc) if is_prec_city_zip else raw_sc


def ceil_conservative_debit_6_py(pre_suite_logit: float, exact_debit: float) -> float:
    """Conservative 6-decimal ceiling matching Rust ``ceil_conservative_debit_6``."""
    if not math.isfinite(exact_debit) or exact_debit <= 0.0:
        return 0.0
    z_wo = pre_suite_logit - exact_debit
    gl_f32 = float(struct.unpack("<f", struct.pack("<f", float(pre_suite_logit)))[0])
    raw = max(0.0, gl_f32 - z_wo)
    debit_6 = math.ceil(max(0.0, raw - 1e-11) * 1_000_000.0) / 1_000_000.0
    if _sigmoid_score_int(gl_f32 - debit_6) > _sigmoid_score_int(z_wo):
        debit_6 = (round(debit_6 * 1_000_000.0) + 1.0) / 1_000_000.0
    return debit_6


@dataclass(frozen=True)
class PyOfficeMergeInput:
    """Inputs for one-way post-cap office merge of independent V13 and V14 decisions."""

    v13_pre_suite: float
    v13_row_logit: float
    v13_pivotal: str | None
    v13_eff_anchored: bool
    v13_complete_debits: Mapping[str, float]
    v14_pre_suite: float
    v14_row_logit: float
    v14_pivotal: str | None
    v14_eff_anchored: bool
    v14_is_camp: bool
    v14_loo_logits: Mapping[str, float]
    captivity: PyV14BuildingCaptivity
    is_prec_unknown: bool = False
    is_prec_city_zip: bool = False


@dataclass(frozen=True)
class PyOfficeMergeOutcome:
    """Merged office-level V14 outcome with parent-scoped debits and ``_unmatched_score``."""

    is_v14_adopted: bool
    final_pre_suite: float
    final_row_logit: float
    final_score: int
    final_pivotal: str | None
    final_is_anchored: bool
    unmatched_score: int | None
    parent_debits: dict[str, float]


def merge_office_v14_py(merge_in: PyOfficeMergeInput) -> PyOfficeMergeOutcome:
    """Merge independent V13 and V14 office decisions one-way with strict parent-scoped LOO."""
    v13_score = _precision_score_py(
        merge_in.v13_row_logit,
        is_prec_unknown=merge_in.is_prec_unknown,
        is_prec_city_zip=merge_in.is_prec_city_zip,
    )
    if merge_in.v14_row_logit <= merge_in.v13_row_logit:
        return PyOfficeMergeOutcome(
            is_v14_adopted=False,
            final_pre_suite=merge_in.v13_pre_suite,
            final_row_logit=merge_in.v13_row_logit,
            final_score=v13_score,
            final_pivotal=merge_in.v13_pivotal,
            final_is_anchored=merge_in.v13_eff_anchored,
            unmatched_score=None,
            parent_debits={
                pkey: ceil_conservative_debit_6_py(merge_in.v13_pre_suite, debit)
                for pkey, debit in merge_in.v13_complete_debits.items()
            },
        )
    final_row_logit = merge_in.v14_row_logit
    final_pre_suite = max(merge_in.v14_pre_suite, merge_in.v13_pre_suite)
    final_score = _precision_score_py(
        final_row_logit,
        is_prec_unknown=merge_in.is_prec_unknown,
        is_prec_city_zip=merge_in.is_prec_city_zip,
    )
    unmatched_score = v13_score if final_score > v13_score else None
    can_credit_all = merge_in.captivity.alpha_b > 0.0 and (merge_in.v14_eff_anchored or merge_in.v14_is_camp)
    parent_debits: dict[str, float] = {}
    for pkey, v13_debit in merge_in.v13_complete_debits.items():
        v13_loo_eff = min(merge_in.v13_row_logit, merge_in.v13_pre_suite - v13_debit)
        if merge_in.v13_pivotal == pkey:
            v13_loo_eff = min(v13_loo_eff, _BELOW_DEFAULT_LOGIT)
        if merge_in.captivity.capt_parent_key == pkey or can_credit_all:
            v14_loo = merge_in.v14_loo_logits.get(pkey, merge_in.v14_pre_suite)
            target_loo = min(final_pre_suite, max(v13_loo_eff, v14_loo))
        else:
            target_loo = min(final_pre_suite, v13_loo_eff)
        exact_debit = max(0.0, final_pre_suite - target_loo)
        parent_debits[pkey] = ceil_conservative_debit_6_py(final_pre_suite, exact_debit)
    return PyOfficeMergeOutcome(
        is_v14_adopted=True,
        final_pre_suite=final_pre_suite,
        final_row_logit=final_row_logit,
        final_score=final_score,
        final_pivotal=merge_in.v14_pivotal,
        final_is_anchored=merge_in.v14_eff_anchored,
        unmatched_score=unmatched_score,
        parent_debits=parent_debits,
    )
