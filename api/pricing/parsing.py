# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Shared constants, query parsers, payload normalizers, and PTG helpers for pricing."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from typing import Any

from sanic.exceptions import InvalidUsage

from api.address_score_filter import parse_min_address_score_with_flag
from api.code_systems import INTERNAL_PROCEDURE_CODE_SYSTEM
from api.code_systems import reported_procedure_code_system as _reported_procedure_code_system
from api.plan_pricing_projection_contract import FACTOR_CONTRACT
from api.plan_release_serving import (
    PlanReleaseServingSelection,
    has_conflicting_release_selectors,
    normalize_plan_release_id,
)
from api.pricing_provider_scope import (
    _is_bounded_provider_expansion,
    _raise_broad_group_plan_provider_expansion,
)
from api.pricing_response_aliases import (
    _add_legacy_provider_totals,
    _add_legacy_service_fields,
    _coalesce_value,
    _drop_legacy_service_fields,
    _normalize_service_totals,
)
from api.provider_specialty_filters import resolve_provider_specialty_filter

MAX_LIMIT = 200
NPI_MIN = 1_000_000_000
NPI_MAX = 9_999_999_999
INTERNAL_CODE_SYSTEM = INTERNAL_PROCEDURE_CODE_SYSTEM
PROCEDURE_OVERRIDE_CODE_SYSTEMS = (INTERNAL_CODE_SYSTEM, "CPT", "HCPCS", "CDT")
INT_PATTERN = re.compile(r"^-?\d+$")
PROCEDURE_MATCH_THRESHOLD_DEFAULT = 0.30
SCORE_VARIANTS_SCOPE_PROVIDER = "provider"
SCORE_VARIANTS_SCOPE_VALUES = (SCORE_VARIANTS_SCOPE_PROVIDER,)
GROUP_PLAN_LEGACY_ADDRESS_TYPES = ("primary", "secondary")
GROUP_PLAN_UNIFIED_ADDRESS_TYPES = ("practice", "site", "primary", "secondary")
QUALITY_BENCHMARK_MODE_ORDER = ("zip", "state", "national")
PROCEDURE_COST_PROFILE_MIN_CLAIMS = 11
PROCEDURE_COST_PROFILE_MEDIUM_CLAIMS = 51
PROCEDURE_ZIP_FALLBACK_STEPS_MILES = (10.0, 20.0, 30.0)
PROCEDURE_ZIP_MAX_RADIUS_MILES = 100.0
PROCEDURE_COST_LEVEL_ZIP_RADIUS_DEFAULT_MILES = 30.0
PROCEDURE_SEARCH_ZIP_RADIUS_DEFAULT_MILES = 10.0
PROCEDURE_COST_COHORT_STRATEGY_PRECOMPUTED = "precomputed"
PROCEDURE_COST_COHORT_STRATEGY_NEAR_DYNAMIC = "near_dynamic"
PROCEDURE_COST_COHORT_STRATEGY_VALUES = (
    PROCEDURE_COST_COHORT_STRATEGY_PRECOMPUTED,
    PROCEDURE_COST_COHORT_STRATEGY_NEAR_DYNAMIC,
)
RELEASE_SELECTION_UNSET = object()

_PROVIDER_LEGACY_KEYS = (
    "total_distinct_hcpcs_codes",
    "total_claims",
    "total_30day_fills",
    "total_day_supply",
    "total_benes",
    "total_drug_cost",
    "legacy_field_aliases",
)
_PROVIDER_SERVICE_LEGACY_KEYS = (
    "total_claims",
    "total_day_supply",
    "total_benes",
    "total_drug_cost",
    "charge_per_service_avg",
    "medicare_avg_submitted_charge_per_service",
    "medicare_avg_allowed_amount_per_service",
    "medicare_average_price_per_service",
    "average_price",
    "legacy_field_aliases",
)


def get_session(request: Any) -> Any:
    """Return the active SQLAlchemy session attached to the Sanic request context."""
    session = getattr(request.ctx, "sa_session", None)
    if session is None:
        raise RuntimeError("SQLAlchemy session not available on request context")
    return session


def row_to_dict(row: Any) -> dict[str, Any]:
    """Convert a SQLAlchemy row or mapping into a plain dictionary."""
    mapping = getattr(row, "_mapping", None)
    if mapping is not None:
        return dict(mapping)
    return dict(row)


def as_float(value: Any) -> float | None:
    """Coerce a value to float or return None when conversion fails."""
    if value is None:
        return None
    try:
        return float(value)
    except TypeError, ValueError:
        return None


def as_int(value: Any) -> int | None:
    """Coerce a numeric value to int or return None when conversion fails."""
    if value is None:
        return None
    try:
        return int(float(value))
    except TypeError, ValueError:
        return None


def normalize_service_payload(service_payload_by_field: dict[str, Any]) -> dict[str, Any]:
    """Expose service-native aliases while retaining optional legacy fields."""
    if "procedure_code" not in service_payload_by_field:
        return service_payload_by_field
    include_legacy = bool(service_payload_by_field.pop("__include_legacy_fields__", False))
    procedure_code = service_payload_by_field.get("procedure_code")
    service_name = _coalesce_value(
        service_payload_by_field.get("service_description"),
        service_payload_by_field.get("generic_name"),
        service_payload_by_field.get("reported_code"),
        service_payload_by_field.get("brand_name"),
    )
    reported_code = _coalesce_value(
        service_payload_by_field.get("reported_code"),
        service_payload_by_field.get("brand_name"),
    )
    service_payload_by_field.update(
        {
            "service_code_system": INTERNAL_CODE_SYSTEM,
            "service_code": str(procedure_code) if procedure_code is not None else None,
            "service_name": service_name,
            "service_description": service_name,
            "reported_code": str(reported_code).strip().upper() if reported_code else None,
            "reported_code_system": _reported_procedure_code_system(reported_code),
        }
    )
    _normalize_service_totals(service_payload_by_field)
    service_payload_by_field["legacy_field_aliases"] = {
        "procedure_code": "service_code",
        "service_description": "service_name",
        "reported_code": "reported_code",
        "total_claims": "total_services",
        "total_30day_fills": "total_beneficiary_day_services",
        "total_day_supply": "total_submitted_charges",
        "total_benes": "total_beneficiaries",
        "total_drug_cost": "total_allowed_amount",
    }
    if include_legacy:
        _add_legacy_service_fields(service_payload_by_field)
    else:
        _drop_legacy_service_fields(service_payload_by_field)
    return service_payload_by_field


def normalize_provider_payload(
    provider_payload_by_field: dict[str, Any],
    include_legacy: bool,
) -> dict[str, Any]:
    """Normalize provider totals while retaining optional legacy field aliases."""
    provider_payload_by_field["total_services"] = _coalesce_value(
        provider_payload_by_field.get("total_services"),
        provider_payload_by_field.get("total_claims"),
    )
    provider_payload_by_field["total_reported_service_codes"] = _coalesce_value(
        provider_payload_by_field.get("total_reported_service_codes"),
        provider_payload_by_field.get("total_distinct_hcpcs_codes"),
        provider_payload_by_field.get("total_30day_fills"),
    )
    provider_payload_by_field["total_submitted_charges"] = _coalesce_value(
        provider_payload_by_field.get("total_submitted_charges"),
        provider_payload_by_field.get("total_day_supply"),
    )
    provider_payload_by_field["total_beneficiaries"] = _coalesce_value(
        provider_payload_by_field.get("total_beneficiaries"),
        provider_payload_by_field.get("total_benes"),
    )
    provider_payload_by_field["total_allowed_amount"] = _coalesce_value(
        provider_payload_by_field.get("total_allowed_amount"),
        provider_payload_by_field.get("total_drug_cost"),
    )
    provider_payload_by_field["legacy_field_aliases"] = {
        "total_claims": "total_services",
        "total_30day_fills": "total_reported_service_codes",
        "total_day_supply": "total_submitted_charges",
        "total_benes": "total_beneficiaries",
        "total_drug_cost": "total_allowed_amount",
    }
    if include_legacy:
        _add_legacy_provider_totals(provider_payload_by_field)
    else:
        for legacy_key in _PROVIDER_LEGACY_KEYS:
            provider_payload_by_field.pop(legacy_key, None)
    return provider_payload_by_field


def normalize_provider_service_aggregate(
    service_summary_map: dict[str, Any],
    include_legacy: bool,
) -> dict[str, Any]:
    """Normalize provider service totals and derive comparable averages."""
    service_summary_map["total_services"] = _coalesce_value(
        service_summary_map.get("total_services"), service_summary_map.get("total_claims")
    )
    service_summary_map["total_beneficiaries"] = _coalesce_value(
        service_summary_map.get("total_beneficiaries"), service_summary_map.get("total_benes")
    )
    service_summary_map["total_submitted_charges"] = _coalesce_value(
        service_summary_map.get("total_submitted_charges"), service_summary_map.get("total_day_supply")
    )
    service_summary_map["total_allowed_amount"] = _coalesce_value(
        service_summary_map.get("total_allowed_amount"), service_summary_map.get("total_drug_cost")
    )
    total_services = as_float(service_summary_map.get("total_services"))
    total_submitted_charges = as_float(service_summary_map.get("total_submitted_charges"))
    total_allowed_amount = as_float(service_summary_map.get("total_allowed_amount"))
    cost_index = as_float(service_summary_map.get("cost_index"))
    if cost_index is None and total_services and total_services > 0 and total_allowed_amount is not None:
        cost_index = total_allowed_amount / total_services
    service_summary_map["cost_index"] = cost_index
    avg_submitted_charge = as_float(service_summary_map.get("avg_submitted_charge"))
    if avg_submitted_charge is None and total_services and total_services > 0 and total_submitted_charges is not None:
        avg_submitted_charge = total_submitted_charges / total_services
    service_summary_map["avg_submitted_charge"] = avg_submitted_charge
    avg_allowed_amount = as_float(service_summary_map.get("avg_allowed_amount"))
    service_summary_map["avg_allowed_amount"] = cost_index if avg_allowed_amount is None else avg_allowed_amount
    service_summary_map["legacy_field_aliases"] = {
        "total_claims": "total_services",
        "total_day_supply": "total_submitted_charges",
        "total_benes": "total_beneficiaries",
        "total_drug_cost": "total_allowed_amount",
        "charge_per_service_avg": "avg_submitted_charge",
        "medicare_avg_submitted_charge_per_service": "avg_submitted_charge",
        "medicare_avg_allowed_amount_per_service": "avg_allowed_amount",
        "medicare_average_price_per_service": "avg_allowed_amount",
        "average_price": "avg_allowed_amount",
    }
    if include_legacy:
        for legacy_field, canonical_field in service_summary_map["legacy_field_aliases"].items():
            service_summary_map[legacy_field] = service_summary_map.get(canonical_field)
    else:
        for legacy_key in _PROVIDER_SERVICE_LEGACY_KEYS:
            service_summary_map.pop(legacy_key, None)
    return service_summary_map


def parse_int(raw: Any, param: str, minimum: int | None = None) -> int | None:
    """Parse an optional integer query parameter with an optional minimum bound."""
    if isinstance(raw, (list, tuple)):
        raw = next((entry for entry in reversed(raw) if entry not in (None, "", "null")), None)
    if isinstance(raw, str):
        stripped_raw = raw.strip()
        if stripped_raw.startswith("[") and stripped_raw.endswith("]"):
            cleaned = stripped_raw.strip("[] ").strip("\"'")
            raw = cleaned or None
    if raw in (None, "", "null"):
        return None
    try:
        parsed = int(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise InvalidUsage(f"Parameter '{param}' must be an integer") from exc
    if minimum is not None and parsed < minimum:
        raise InvalidUsage(f"Parameter '{param}' must be >= {minimum}")
    return parsed


def parse_float(raw: Any, param: str, minimum: float | None = None) -> float | None:
    """Parse an optional floating-point query parameter with an optional lower bound."""
    if raw in (None, "", "null"):
        return None
    try:
        parsed = float(str(raw).strip())
    except (TypeError, ValueError) as exc:
        raise InvalidUsage(f"Parameter '{param}' must be numeric") from exc
    if minimum is not None and parsed < minimum:
        raise InvalidUsage(f"Parameter '{param}' must be >= {minimum}")
    return parsed


def request_value_or_none(value: Any) -> Any:
    """Preserve explicit numeric zero while normalizing request null sentinels."""
    return None if value in (None, "", "null") else value


def normalize_zip5(raw: Any) -> str | None:
    """Extract the leading 5 digits of a ZIP value when present."""
    cleaned_text = str(raw or "").strip()
    if not cleaned_text:
        return None
    digits = "".join(ch for ch in cleaned_text if ch.isdigit())
    if len(digits) < 5:
        return None
    return digits[:5]


def parse_zip_radius_miles(raw: Any, *, param: str, default: float) -> float:
    """Parse and clamp a ZIP or coordinate radius parameter in miles."""
    if raw in (None, "", "null"):
        parsed = default
    else:
        try:
            parsed = float(str(raw).strip())
        except (TypeError, ValueError) as exc:
            raise InvalidUsage(f"Parameter '{param}' must be numeric") from exc
    if parsed < 0:
        raise InvalidUsage(f"Parameter '{param}' must be >= 0")
    return min(parsed, PROCEDURE_ZIP_MAX_RADIUS_MILES)


def distance_bucket(distance_miles: float | None) -> str | None:
    """Map a ZIP distance in miles to its standard reporting bucket."""
    if distance_miles is None:
        return None
    if distance_miles <= 0.001:
        return "zip_exact"
    for step in PROCEDURE_ZIP_FALLBACK_STEPS_MILES:
        if distance_miles <= step + 1e-6:
            return f"within_{int(step)}mi"
    return f"within_{int(PROCEDURE_ZIP_MAX_RADIUS_MILES)}mi_plus"


def zip_ring_candidates(
    zip_rows: list[dict[str, Any]],
    *,
    anchor_zip5: str | None,
    radius_miles: float,
) -> tuple[list[str], dict[str, dict[str, Any]]]:
    """Order candidate ZIP5 values into progressive distance rings around an anchor."""
    if not zip_rows:
        return [], {}
    normalized_anchor = normalize_zip5(anchor_zip5)
    ordered_entries = sorted(
        zip_rows,
        key=lambda entry: (as_float(entry.get("distance_miles")) or 0.0, str(entry.get("zip5") or "")),
    )
    steps = [step for step in PROCEDURE_ZIP_FALLBACK_STEPS_MILES if step <= radius_miles + 1e-6]
    if not steps and radius_miles > 0:
        steps = [radius_miles]
    elif steps and steps[-1] < radius_miles:
        steps.append(radius_miles)
    ordered_zips: list[str] = []
    meta_by_zip: dict[str, dict[str, Any]] = {}
    seen_zip_codes: set[str] = set()
    if normalized_anchor:
        seen_zip_codes.add(normalized_anchor)
        ordered_zips.append(normalized_anchor)
        meta_by_zip[normalized_anchor] = {
            "distance_miles": 0.0,
            "distance_bucket": "zip_exact",
            "selected_radius_miles": 0.0,
            "is_anchor": True,
        }
    for step in steps:
        _append_ring_step_zips(ordered_entries, step, seen_zip_codes, ordered_zips, meta_by_zip)
    return ordered_zips, meta_by_zip


def _append_ring_step_zips(
    ordered_entries: list[dict[str, Any]],
    step: float,
    seen_zip_codes: set[str],
    ordered_zips: list[str],
    meta_by_zip: dict[str, dict[str, Any]],
) -> None:
    for zip_entry in ordered_entries:
        candidate_zip = normalize_zip5(zip_entry.get("zip5"))
        if candidate_zip is None or candidate_zip in seen_zip_codes:
            continue
        distance_value = as_float(zip_entry.get("distance_miles"))
        if distance_value is None or distance_value > step + 1e-6:
            continue
        seen_zip_codes.add(candidate_zip)
        ordered_zips.append(candidate_zip)
        meta_by_zip[candidate_zip] = {
            "distance_miles": distance_value,
            "distance_bucket": distance_bucket(distance_value),
            "selected_radius_miles": float(step),
            "is_anchor": bool(zip_entry.get("is_anchor")),
        }


def is_boolean_arg_enabled(raw: Any, param: str, default: bool = False) -> bool:
    """Parse a boolean query argument or raise InvalidUsage on unknown values."""
    if raw in (None, ""):
        return default
    if isinstance(raw, bool):
        return raw
    cleaned_text = str(raw).strip().lower()
    if cleaned_text in {"1", "true", "yes", "y", "on"}:
        return True
    if cleaned_text in {"0", "false", "no", "n", "off"}:
        return False
    raise InvalidUsage(f"Parameter '{param}' must be boolean")


def normalize_code_system(raw: Any) -> str:
    """Normalize a procedure code system identifier to uppercase."""
    cleaned_text = str(raw or INTERNAL_CODE_SYSTEM).strip().upper()
    return cleaned_text or INTERNAL_CODE_SYSTEM


def is_broad_office_visit_cpt(code_system: Any, code: Any) -> bool:
    """Return True for broad E/M office-visit CPT codes 99202-99215."""
    system = normalize_code_system(code_system or _reported_procedure_code_system(code))
    if system != "CPT":
        return False
    try:
        numeric_code = int(str(code or "").strip())
    except TypeError, ValueError:
        return False
    return 99202 <= numeric_code <= 99215


def validated_plan_release_id(args: Mapping[str, Any]) -> str:
    """Validate the canonical selector and forbid weaker routing overrides."""
    raw_release_id = str(args.get("plan_release_id") or "").strip()
    if not raw_release_id:
        return ""
    normalized_release_id = normalize_plan_release_id(raw_release_id)
    if normalized_release_id is None:
        raise InvalidUsage(
            "Parameter 'plan_release_id' must be hprelease_ followed by 26 uppercase Crockford base32 characters"
        )
    if has_conflicting_release_selectors(args):
        raise InvalidUsage(
            "Parameter 'plan_release_id' cannot be combined with plan_id, "
            "plan_external_id, plan_id_type, source_key, or snapshot_id"
        )
    return normalized_release_id


def has_provider_expansion_location(
    args: Mapping[str, Any],
    context: Mapping[str, Any],
) -> bool:
    """Return True when the search carries any geographic location predicate."""
    return bool(
        context.get("state")
        or context.get("city")
        or context.get("zip5")
        or context.get("latitude") is not None
        or context.get("longitude") is not None
        or args.get("radius_miles") not in (None, "", "null")
        or args.get("radius") not in (None, "", "null")
    )


def raise_unresolved_specialty(specialty_filter: Any) -> None:
    """Raise InvalidUsage with suggested known specialties when resolution fails."""
    suggestion_note = ""
    if specialty_filter.suggested_specialties:
        suggestion_note = f"; nearest known specialties: {', '.join(specialty_filter.suggested_specialties)}"
    raise InvalidUsage(
        f"Specialty '{specialty_filter.unresolved_specialty}' does not match any known specialty, "
        f"NUCC classification/specialization, or curated alias{suggestion_note}. "
        "Pass a recognized specialty, a classification, or explicit taxonomy_codes."
    )


def reject_broad_group_plan_expansion(
    args: Mapping[str, Any],
    context: Mapping[str, Any],
    *,
    specialty_filter: Any = None,
) -> None:
    """Reject unsafe broad group-plan office-visit provider expansion."""
    code = str(context.get("code") or "")
    code_system = context.get("code_system")
    plan_id = str(context.get("plan_id") or "")
    plan_external_id = str(context.get("plan_external_id") or "")
    plan_market_type = str(context.get("plan_market_type") or "")
    if plan_market_type != "group" or not (plan_id or plan_external_id):
        return
    if not is_broad_office_visit_cpt(code_system, code):
        return
    active_specialty = specialty_filter or resolve_provider_specialty_filter(args)
    has_taxonomy_scope = bool(
        getattr(active_specialty, "is_active", False)
        or args.get("taxonomy_code")
        or args.get("taxonomy_classification")
    )
    if not (
        is_boolean_arg_enabled(args.get("include_providers"), "include_providers", default=True) or has_taxonomy_scope
    ):
        return
    if parse_int(context.get("npi"), "npi", minimum=1) is not None:
        return
    if active_specialty.unresolved_specialty:
        raise_unresolved_specialty(active_specialty)
    if not has_provider_expansion_location(args, context):
        if has_taxonomy_scope:
            _raise_broad_group_plan_provider_expansion(has_taxonomy_scope=True)
        return
    if _is_bounded_provider_expansion(
        args,
        zip5=str(context.get("zip5") or ""),
        latitude=context.get("latitude"),
        longitude=context.get("longitude"),
        has_taxonomy_scope=has_taxonomy_scope,
    ):
        return
    _raise_broad_group_plan_provider_expansion(has_taxonomy_scope=has_taxonomy_scope)


def parse_procedure_override_code_system(raw: Any, param_name: str = "procedure_code_system") -> str:
    """Validate and normalize a procedure override code system query parameter."""
    system = normalize_code_system(raw or INTERNAL_CODE_SYSTEM)
    if system not in PROCEDURE_OVERRIDE_CODE_SYSTEMS:
        allowed = ", ".join(PROCEDURE_OVERRIDE_CODE_SYSTEMS)
        raise InvalidUsage(f"Parameter '{param_name}' must be one of: {allowed}")
    return system


def normalize_code(raw: Any, param: str = "code") -> str:
    """Normalize a required uppercase code parameter."""
    cleaned_text = str(raw or "").strip().upper()
    if not cleaned_text:
        raise InvalidUsage(f"Parameter '{param}' is required")
    return cleaned_text


def normalize_query_text(raw: Any, param: str = "q", min_len: int = 2) -> str:
    """Normalize a required minimum-length search query parameter."""
    cleaned_text = str(raw or "").strip().lower()
    if len(cleaned_text) < min_len:
        raise InvalidUsage(f"Parameter '{param}' must be at least {min_len} characters")
    return cleaned_text


def cost_level_from_percentile(percentile: float) -> str:
    """Map a numeric percentile in [0, 1] to a 1-to-5 dollar-sign tier."""
    if percentile <= 0.20:
        return "$"
    if percentile <= 0.40:
        return "$$"
    if percentile <= 0.60:
        return "$$$"
    if percentile <= 0.80:
        return "$$$$"
    return "$$$$$"


def cost_level_from_thresholds(
    value: float | None,
    p20: float | None,
    p40: float | None,
    p60: float | None,
    p80: float | None,
) -> str | None:
    """Classify a provider average charge against peer quintile thresholds."""
    if value is None:
        return None
    if p20 is not None and value <= float(p20):
        return "$"
    if p40 is not None and value <= float(p40):
        return "$$"
    if p60 is not None and value <= float(p60):
        return "$$$"
    if p80 is not None and value <= float(p80):
        return "$$$$"
    return "$$$$$"


def confidence_label_from_claim_count(claim_count: float | None) -> str:
    """Return low, medium, or high confidence based on provider claim volume."""
    count = float(claim_count or 0.0)
    if count < PROCEDURE_COST_PROFILE_MIN_CLAIMS:
        return "low"
    if count < PROCEDURE_COST_PROFILE_MEDIUM_CLAIMS:
        return "medium"
    return "high"


def percentile_cont(values: list[float], percentile: float) -> float | None:
    """Compute linear-interpolated continuous percentile over sorted numeric values."""
    if not values:
        return None
    if len(values) == 1:
        return float(values[0])
    clamped = min(max(float(percentile), 0.0), 1.0)
    rank = (len(values) - 1) * clamped
    lower_idx = int(math.floor(rank))
    upper_idx = int(math.ceil(rank))
    if lower_idx == upper_idx:
        return float(values[lower_idx])
    fraction = rank - lower_idx
    return float(values[lower_idx] + (values[upper_idx] - values[lower_idx]) * fraction)


def trim_charge_rows_log_iqr(
    charge_rows: list[dict[str, Any]],
    *,
    iqr_factor: float,
) -> list[dict[str, Any]]:
    """Drop extreme log-charge outliers outside the Tukey IQR fence."""
    if len(charge_rows) < 4:
        return charge_rows
    charge_logs = sorted(
        math.log(max(as_float(charge_row.get("avg_submitted_charge")) or 0.0, 1e-9))
        for charge_row in charge_rows
        if (as_float(charge_row.get("avg_submitted_charge")) or 0.0) > 0
    )
    if len(charge_logs) < 4:
        return charge_rows
    q1 = percentile_cont(charge_logs, 0.25)
    q3 = percentile_cont(charge_logs, 0.75)
    if q1 is None or q3 is None or q3 <= q1:
        return charge_rows
    spread = q3 - q1
    lower_bound = q1 - iqr_factor * spread
    upper_bound = q3 + iqr_factor * spread
    retained_charge_rows: list[dict[str, Any]] = []
    for charge_row in charge_rows:
        charge = as_float(charge_row.get("avg_submitted_charge"))
        if charge is None or charge <= 0:
            continue
        if lower_bound <= math.log(max(charge, 1e-9)) <= upper_bound:
            retained_charge_rows.append(charge_row)
    return retained_charge_rows or charge_rows


def dynamic_zip_peer_statistics(
    trimmed_charge_rows: list[dict[str, Any]],
    specialty_key: str,
    min_providers: int,
) -> dict[str, Any] | None:
    """Summarize one sufficiently large trimmed dynamic ZIP cohort."""
    charges = sorted(
        float(as_float(charge_row.get("avg_submitted_charge")) or 0.0)
        for charge_row in trimmed_charge_rows
        if (as_float(charge_row.get("avg_submitted_charge")) or 0.0) > 0
    )
    if len(charges) < min_providers:
        return None
    claim_counts = [float(as_float(charge_row.get("claim_count")) or 0.0) for charge_row in trimmed_charge_rows]
    return {
        "provider_count": len(trimmed_charge_rows),
        "min_claim_count": min(claim_counts) if claim_counts else None,
        "max_claim_count": max(claim_counts) if claim_counts else None,
        "p10": percentile_cont(charges, 0.10),
        "p20": percentile_cont(charges, 0.20),
        "p40": percentile_cont(charges, 0.40),
        "p50": percentile_cont(charges, 0.50),
        "p60": percentile_cont(charges, 0.60),
        "p80": percentile_cont(charges, 0.80),
        "p90": percentile_cont(charges, 0.90),
        "specialty_key": specialty_key,
    }


def parse_setting_key(raw: Any) -> str:
    """Normalize a procedure setting key, defaulting to 'all'."""
    cleaned = str(raw or "all").strip().lower()
    return cleaned or "all"


def parse_procedure_cost_cohort_strategy(raw: Any) -> str:
    """Validate and normalize the procedure cost-level cohort strategy parameter."""
    cleaned = str(raw or "").strip().lower()
    if not cleaned or cleaned in {"default", "static"}:
        return PROCEDURE_COST_COHORT_STRATEGY_PRECOMPUTED
    if cleaned not in PROCEDURE_COST_COHORT_STRATEGY_VALUES:
        allowed = ", ".join(PROCEDURE_COST_COHORT_STRATEGY_VALUES)
        raise InvalidUsage(f"Parameter 'cohort_strategy' must be one of: {allowed}")
    return cleaned


def parse_specialty_key(raw: Any) -> str | None:
    """Normalize an optional specialty key to lowercase."""
    cleaned = str(raw or "").strip().lower()
    return cleaned or None


def cohort_type_from_scope(scope: str | None) -> str:
    """Convert an internal geography scope string to its public cohort type."""
    scope_key = str(scope or "").strip().lower()
    if scope_key == "zip5":
        return "zip"
    if scope_key in {"zip_radius", "state_city", "state", "national"}:
        return scope_key
    return scope_key or "unknown"


def specialty_scope_label(specialty_key: str | None) -> str:
    """Return all_specialties or specialty_specific for a cohort specialty key."""
    key = str(specialty_key or "").strip().lower()
    return "all_specialties" if key == "__all__" else "specialty_specific"


def parse_score_variants_scope(raw: Any, param_name: str = "variants_scope") -> str | None:
    """Validate an optional provider score variants_scope parameter."""
    cleaned = str(raw or "").strip().lower()
    if not cleaned:
        return None
    if cleaned not in SCORE_VARIANTS_SCOPE_VALUES:
        allowed = ", ".join(SCORE_VARIANTS_SCOPE_VALUES)
        raise InvalidUsage(f"Parameter '{param_name}' must be one of: {allowed}")
    return cleaned


def validate_removed_variants_param(raw: Any, param_name: str = "variants") -> None:
    """Reject the removed legacy variants query parameter."""
    if str(raw or "").strip().lower():
        raise InvalidUsage(f"Parameter '{param_name}' is no longer supported; use 'variants_scope=provider'.")


def parse_probability_clamped(raw: Any, param: str, default: float) -> float:
    """Parse an optional float probability parameter and clamp it to [0.0, 1.0]."""
    if raw in (None, "", "null"):
        parsed = default
    else:
        try:
            parsed = float(str(raw).strip())
        except (TypeError, ValueError) as exc:
            raise InvalidUsage(f"Parameter '{param}' must be numeric") from exc
    return min(1.0, max(0.0, parsed))


def extract_query_values(args: Any, key: str) -> list[Any]:
    """Read repeated or single query values from Sanic RequestParameters or a dict."""
    if hasattr(args, "getlist"):
        listed_values = list(args.getlist(key))
        if listed_values:
            return listed_values
    raw = args.get(key)
    if raw is None:
        return []
    if isinstance(raw, (list, tuple, set)):
        return list(raw)
    return [raw]


def parse_code_list_query_param(args: Any, key: str) -> list[str]:
    """Parse comma-separated or repeated uppercase code parameters without duplicates."""
    raw_values = extract_query_values(args, key)
    deduped_codes: list[str] = []
    seen_codes: set[str] = set()
    for raw_value in raw_values:
        for token in str(raw_value or "").split(","):
            normalized = str(token).strip().upper()
            if normalized and normalized not in seen_codes:
                seen_codes.add(normalized)
                deduped_codes.append(normalized)
    return deduped_codes


def geography_candidates(
    *,
    state_raw: Any,
    city_raw: Any,
    zip5_raw: Any,
) -> list[tuple[str, str]]:
    """Build ordered, deduplicated geography fallback candidates ending in national."""
    candidates: list[tuple[str, str]] = []
    state = str(state_raw or "").strip().upper()
    city = str(city_raw or "").strip().lower()
    zip5 = normalize_zip5(zip5_raw) or ""
    if zip5:
        candidates.append(("zip5", zip5))
    if state and city:
        candidates.append(("state_city", f"{state}|{city}"))
    if state:
        candidates.append(("state", state))
    candidates.append(("national", "US"))
    seen_candidates: set[tuple[str, str]] = set()
    ordered_candidates: list[tuple[str, str]] = []
    for candidate in candidates:
        if candidate not in seen_candidates:
            seen_candidates.add(candidate)
            ordered_candidates.append(candidate)
    return ordered_candidates


def parse_benchmark_mode(raw_value: Any, param_name: str = "benchmark_mode") -> str | None:
    """Validate an optional quality benchmark_mode parameter."""
    if raw_value is None:
        return None
    cleaned = str(raw_value).strip().lower()
    if not cleaned:
        return None
    if cleaned not in QUALITY_BENCHMARK_MODE_ORDER:
        allowed = ", ".join(QUALITY_BENCHMARK_MODE_ORDER)
        raise InvalidUsage(f"Parameter '{param_name}' must be one of: {allowed}")
    return cleaned


def normalize_order(raw_order: Any) -> str:
    """Validate and normalize a sort direction parameter to asc or desc."""
    order = str(raw_order or "desc").strip().lower()
    if order not in {"asc", "desc"}:
        raise InvalidUsage("Parameter 'order' must be either 'asc' or 'desc'")
    return order


def apply_ordering(query: Any, order_by: str, order: str, field_map: Mapping[str, Any]) -> Any:
    """Apply validated column ordering to a SQLAlchemy select statement."""
    column = field_map.get(order_by)
    if column is None:
        allowed = ", ".join(sorted(field_map.keys()))
        raise InvalidUsage(f"Unsupported order_by '{order_by}'. Allowed: {allowed}")
    if order == "asc":
        return query.order_by(column.asc())
    return query.order_by(column.desc())


def projected_score_args(args: Any, selection: Any) -> dict[str, Any]:
    """Validate shared-office scores before flattening repeated query parameters."""
    if "min_address_score" not in args or getattr(selection, "pricing_projection_contract", None) != FACTOR_CONTRACT:
        return {}
    if len(extract_query_values(args, "min_address_score")) != 1:
        raise InvalidUsage("min_address_score must be supplied once")
    score, is_explicit = parse_min_address_score_with_flag(args)
    return {"min_address_score": score} if is_explicit else {}


def release_selection_args_by_name(
    release_selection: PlanReleaseServingSelection | None | object,
) -> dict[str, Any]:
    """Pass an explicitly pre-resolved release selection when supplied."""
    if release_selection is RELEASE_SELECTION_UNSET:
        return {}
    return {"release_selection": release_selection}


def annotate_ptg2_query_payload(
    ptg2_payload: object,
    *,
    plan_id_type: str,
    year: int | None,
    has_plan_scope: bool,
) -> None:
    """Annotate PTG2 query metadata with plan_id_type and ignored year semantics."""
    if not isinstance(ptg2_payload, dict):
        return
    query_map = ptg2_payload.setdefault("query", {})
    if not isinstance(query_map, dict):
        return
    if plan_id_type:
        query_map.setdefault("plan_id_type", plan_id_type)
    if year is None or not has_plan_scope:
        return
    ignored_params = query_map.setdefault("ignored_params", [])
    if isinstance(ignored_params, list) and "year" not in ignored_params:
        ignored_params.append("year")
    query_map.setdefault(
        "year_semantics",
        "ignored_for_plan_scoped_ptg_rates",
    )


def has_ptg2_location_filter(args: object) -> bool:
    """Return True when args carries any PTG2 location or NPI filter."""
    getter = getattr(args, "get", None)
    if not callable(getter):
        return False
    return bool(
        getter("state")
        or getter("city")
        or getter("zip5")
        or getter("zip")
        or getter("lat") is not None
        or getter("long") is not None
        or getter("radius") is not None
        or getter("radius_miles") is not None
        or getter("npi") is not None
    )


def ptg2_empty_result_state(status: str, *, has_location_filter: bool) -> str:
    """Return the canonical result_state string for an empty PTG2 search."""
    if status == "no_route":
        return "no_snapshot_for_plan"
    if has_location_filter:
        return "no_match_in_radius"
    return "no_matching_rates"


def has_no_ptg2_priced_items(payload: Any) -> bool:
    """Return True when a PTG2 response contains zero priced items."""
    if not isinstance(payload, dict):
        return False
    result_items = payload.get("items")
    if isinstance(result_items, list) and result_items:
        return False
    pagination_map = payload.get("pagination")
    if isinstance(pagination_map, dict):
        total = as_int(pagination_map.get("total"))
        if total is not None:
            return total == 0
    return isinstance(result_items, list) and not result_items


def is_plan_pricing_projection_payload(payload: Any) -> bool:
    """Return True when a PTG2 document was served by a plan pricing projection."""
    if not isinstance(payload, dict):
        return False
    query_by_field = payload.get("query")
    return isinstance(query_by_field, dict) and query_by_field.get("source") == "plan_pricing_projection"


def annotate_ptg2_result_state(
    ptg2_payload: object,
    *,
    has_plan_scope: bool,
    has_location_filter: bool,
) -> None:
    """Ensure plan-scoped PTG2 documents expose normalized result_state and scope."""
    if not isinstance(ptg2_payload, dict) or not has_plan_scope:
        return
    query_payload_map = ptg2_payload.get("query")
    if not isinstance(query_payload_map, dict):
        query_payload_map = {}
    result_items = ptg2_payload.get("items")
    has_items = isinstance(result_items, list) and bool(result_items)
    pagination = ptg2_payload.get("pagination")
    total = as_int(pagination.get("total")) if isinstance(pagination, dict) else None
    has_matches = has_items or (total is not None and total > 0)
    status = str(query_payload_map.get("status") or ("matched" if has_matches else "no_match")).strip()
    result_state = (
        "matched" if has_matches else ptg2_empty_result_state(status, has_location_filter=has_location_filter)
    )
    query_payload_map["status"] = "matched" if has_matches else "no_match"
    ptg2_payload["query"] = query_payload_map
    ptg2_payload.setdefault("result_state", result_state)
    ptg2_payload.setdefault("pricing_scope", "plan_scoped_ptg")
    if query_payload_map.get("snapshot_id"):
        ptg2_payload.setdefault("resolved_snapshot_id", query_payload_map.get("snapshot_id"))
