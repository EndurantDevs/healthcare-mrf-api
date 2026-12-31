# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Quality scoring cohort, peer-target selection, geography matching, and domain math helpers."""

from __future__ import annotations

import json
import math
import re
from typing import Any

import sanic.exceptions
from sqlalchemy import text

from api.pricing.parsing import (
    INT_PATTERN,
    PROCEDURE_MATCH_THRESHOLD_DEFAULT,
    QUALITY_BENCHMARK_MODE_ORDER,
    as_float,
    as_int,
    parse_specialty_key,
)
from api.pricing_response_aliases import _coalesce_value
from api.provider_quality_scoring import PeerCandidateQuery, collect_peer_target_candidates_v3
from api.provider_quality_values import as_bool, is_generic_procedure_bucket
from api.provider_quality_values import empty_domain_payload as empty_domain_payload_value
from api.provider_quality_values import is_value_match_or_generic as is_value_match_or_generic_value
from api.provider_quality_values import normalize_cohort_level as normalize_cohort_level_value
from api.provider_quality_values import normalize_peer_geography_scope as normalize_peer_geography_scope_value
from process.provider_quality_parts.scoring_math import (
    cost_level_from_rr,
    estimated_confidence_v3,
    evaluate_tier_v3,
    logistic_score_from_rr,
)

QUALITY_SCORE_TABLE_NAME = "pricing_provider_quality_score"
QUALITY_DOMAIN_TABLE_NAME = "pricing_provider_quality_domain"
QUALITY_FEATURE_TABLE_NAME = "pricing_provider_quality_feature"
QUALITY_PEER_TARGET_TABLE_NAME = "pricing_provider_quality_peer_target"
QUALITY_QPP_TABLE_NAME = "pricing_qpp_provider"
QUALITY_SVI_TABLE_NAME = "pricing_svi_zcta"
PROVIDER_QUALITY_SHRINKAGE_ALPHA = 100.0
PROVIDER_QUALITY_DEFAULT_SVI = 0.5


def ci_payload(low: Any, high: Any) -> dict[str, float | None]:
    """Format a two-sided confidence interval dict with float bounds."""

    return {
        "low": as_float(low),
        "high": as_float(high),
    }


async def resolve_quality_year(
    session: Any,
    requested_year: int | None,
    *,
    schema: str,
    default_year: int | None,
    score_table_name: str = QUALITY_SCORE_TABLE_NAME,
) -> tuple[int, str]:
    """Resolve the active quality-score year from request, environment default, or table max."""

    if requested_year is not None:
        return requested_year, "request"
    usable_filter = "score_0_100 IS NOT NULL AND COALESCE(score_method, 'direct') <> 'unavailable'"
    if default_year is not None:
        resolved_result = await session.execute(
            text(
                f"SELECT COALESCE("
                f"(SELECT CAST(:default_year AS integer) WHERE EXISTS ("
                f"SELECT 1 FROM {schema}.{score_table_name} "
                f"WHERE year = :default_year AND {usable_filter} LIMIT 1)),"
                f"(SELECT MAX(year)::int FROM {schema}.{score_table_name} WHERE {usable_filter})"
                f")"
            ),
            {"default_year": default_year},
        )
        resolved_year = resolved_result.scalar()
        if resolved_year is None or int(resolved_year) == default_year:
            return default_year, "env"
        return int(resolved_year), "env_fallback_max"
    max_year_result = await session.execute(
        text(f"SELECT MAX(year) FROM {schema}.{score_table_name} WHERE {usable_filter}")
    )
    year = max_year_result.scalar()
    if year is None:
        raise sanic.exceptions.NotFound("No provider quality score data available")
    return int(year), "data_max"


async def resolve_quality_benchmark_mode(
    session: Any,
    year: int,
    requested_mode: str | None,
    *,
    schema: str,
    score_table_name: str = QUALITY_SCORE_TABLE_NAME,
) -> tuple[str, str]:
    """Resolve the benchmark mode (zip, state, national) by request or highest available priority."""

    if requested_mode in QUALITY_BENCHMARK_MODE_ORDER:
        return requested_mode, "request"
    usable_filter = "score_0_100 IS NOT NULL AND COALESCE(score_method, 'direct') <> 'unavailable'"
    mode_query = await session.execute(
        text(
            f"""
            SELECT CASE
                WHEN EXISTS (
                    SELECT 1 FROM {schema}.{score_table_name}
                    WHERE year = :year AND benchmark_mode = 'zip' AND {usable_filter} LIMIT 1
                ) THEN 'zip'
                WHEN EXISTS (
                    SELECT 1 FROM {schema}.{score_table_name}
                    WHERE year = :year AND benchmark_mode = 'state' AND {usable_filter} LIMIT 1
                ) THEN 'state'
                WHEN EXISTS (
                    SELECT 1 FROM {schema}.{score_table_name}
                    WHERE year = :year AND benchmark_mode = 'national' AND {usable_filter} LIMIT 1
                ) THEN 'national'
                ELSE NULL
            END
            """
        ),
        {"year": year},
    )
    resolved_mode = str(mode_query.scalar() or "").strip().lower()
    if resolved_mode in QUALITY_BENCHMARK_MODE_ORDER:
        return resolved_mode, "data_priority"
    return "national", "default"


def empty_domain_payloads_by_name() -> dict[str, dict[str, Any]]:
    """Return empty placeholder domain payloads for appropriateness, effectiveness, and cost."""

    return {
        "appropriateness": empty_domain_payload_value(),
        "effectiveness": empty_domain_payload_value(),
        "cost": empty_domain_payload_value(),
    }


def normalize_provider_class(raw: Any) -> str | None:
    """Normalize a raw provider class value to lowercase or None."""

    normalized = str(raw or "").strip().lower()
    return normalized or None


def normalize_generic_taxonomy(raw_value: Any) -> str | None:
    """Normalize a taxonomy code while mapping generic sentinel values to None."""

    cleaned = str(raw_value or "").strip().upper()
    if cleaned in {"", "ALL", "__ALL__", "UNKNOWN", "NONE", "NULL"}:
        return None
    return cleaned


def selected_geography_label(scope: str | None, value: Any) -> str | None:
    """Format a normalized peer geography scope and value as a display label."""

    normalized_scope = normalize_peer_geography_scope_value(scope)
    value_text = str(value or "").strip()
    if normalized_scope == "national":
        return "national"
    if normalized_scope in {"zip", "state"} and value_text:
        prefix = f"{normalized_scope}:"
        if value_text.lower().startswith(prefix):
            value_text = value_text[len(prefix) :].strip()
        return f"{normalized_scope}:{value_text}" if value_text else None
    return value_text or None


def build_quality_evidence_profile(
    score_data: dict[str, Any],
    cohort_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble evidence availability flags and cohort sizing from score and cohort rows."""

    context_by_field = cohort_context if isinstance(cohort_context, dict) else None
    location_source = str(score_data.get("location_source") or "").strip() or None
    cohort_level = normalize_cohort_level_value(
        _coalesce_value(
            context_by_field.get("selected_cohort_level") if context_by_field else None,
            score_data.get("cohort_level"),
            score_data.get("cohort_tier"),
        )
    )
    cohort_size = as_int(
        _coalesce_value(
            context_by_field.get("peer_count") if context_by_field else None,
            score_data.get("cohort_peer_n"),
            score_data.get("peer_count"),
        )
    )
    return {
        "has_claims": bool(as_bool(score_data.get("has_claims"))),
        "has_qpp": bool(as_bool(score_data.get("has_qpp"))),
        "has_rx": bool(as_bool(score_data.get("has_rx"))),
        "has_enrollment": bool(as_bool(score_data.get("has_enrollment"))),
        "has_medicare_claims": bool(as_bool(score_data.get("has_medicare_claims"))),
        "location_source": location_source,
        "cohort_level": cohort_level,
        "cohort_size": cohort_size,
    }


def build_quality_mode_payload(
    score_data: dict[str, Any],
    domains_payload: dict[str, Any],
    cohort_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build the standardized response payload for a single quality benchmark mode."""

    evidence_profile_by_field = build_quality_evidence_profile(score_data, cohort_context)
    quality_mode_payload_by_field: dict[str, Any] = {
        "model_version": str(score_data.get("model_version") or "v2"),
        "benchmark_mode": score_data.get("benchmark_mode"),
        "tier": score_data.get("tier"),
        "borderline_status": as_bool(score_data.get("borderline_status")),
        "score_0_100": as_float(score_data.get("score_0_100")),
        "estimated_cost_level": score_data.get("estimated_cost_level"),
        "score_method": score_data.get("score_method"),
        "confidence_0_100": as_float(score_data.get("confidence_0_100")),
        "confidence_band": score_data.get("confidence_band"),
        "cost_source": score_data.get("cost_source"),
        "data_coverage_0_100": as_float(score_data.get("data_coverage_0_100")),
        "provider_class": normalize_provider_class(score_data.get("provider_class")),
        "evidence_profile": evidence_profile_by_field,
        "unavailable_reasons": list(score_data.get("unavailable_reasons") or []),
        "overall": {
            "risk_ratio_point": as_float(score_data.get("risk_ratio_point")),
            "ci_75": ci_payload(score_data.get("ci75_low"), score_data.get("ci75_high")),
            "ci_90": ci_payload(score_data.get("ci90_low"), score_data.get("ci90_high")),
        },
        "domains": domains_payload,
        "curation_checks": {
            "low_score_threshold_failed": bool(score_data.get("low_score_threshold_failed")),
            "low_confidence_threshold_failed": bool(score_data.get("low_confidence_threshold_failed")),
            "high_score_threshold_passed": bool(score_data.get("high_score_threshold_passed")),
            "high_confidence_threshold_passed": bool(score_data.get("high_confidence_threshold_passed")),
        },
    }
    if cohort_context is not None:
        quality_mode_payload_by_field["cohort_context"] = cohort_context
    if "clinical_quality" in score_data:
        quality_mode_payload_by_field["clinical_quality"] = score_data["clinical_quality"]
    if "cost_efficiency" in score_data:
        quality_mode_payload_by_field["cost_efficiency"] = score_data["cost_efficiency"]
    return quality_mode_payload_by_field


def lowercase_keys(payload: dict[str, Any]) -> dict[str, Any]:
    """Return a shallow copy of payload with lowercased string keys."""

    return {str(key).lower(): value for key, value in payload.items()}


def pick_first_from_lowered(payload_lower: dict[str, Any], *keys: str) -> Any:
    """Return the first non-None value matching any candidate key in a lowercased dict."""

    for key in keys:
        value = payload_lower.get(key.lower())
        if value is not None:
            return value
    return None


def cohort_context_from_score_row(
    score_data: dict[str, Any],
    *,
    computed_live: bool,
    procedure_match_threshold: float | None = None,
) -> dict[str, Any] | None:
    """Extract normalized cohort context metadata from a materialized or live score row."""

    context_raw = score_data.get("cohort_context")
    context_map: dict[str, Any]
    if isinstance(context_raw, dict):
        context_map = dict(context_raw)
    else:
        selected_scope = normalize_peer_geography_scope_value(
            score_data.get("cohort_geography_scope") or score_data.get("cohort_geo_scope")
        )
        selected_value = score_data.get("cohort_geography_value") or score_data.get("cohort_geo_value")
        context_map = {
            "selected_geography": score_data.get("selected_geography")
            or selected_geography_label(selected_scope, selected_value),
            "selected_cohort_level": score_data.get("selected_cohort_level")
            or score_data.get("cohort_level")
            or score_data.get("cohort_tier"),
            "peer_count": score_data.get("peer_count") or score_data.get("cohort_peer_n"),
            "specialty_key": score_data.get("specialty_key")
            or score_data.get("cohort_specialty_key")
            or score_data.get("cohort_specialty"),
            "taxonomy_code": normalize_generic_taxonomy(
                score_data.get("taxonomy_code")
                or score_data.get("cohort_taxonomy_code")
                or score_data.get("cohort_taxonomy")
            ),
            "procedure_bucket": score_data.get("procedure_bucket") or score_data.get("cohort_procedure_bucket"),
            "procedure_match_threshold": score_data.get("procedure_match_threshold"),
        }
        if not any(context_entry is not None for context_entry in context_map.values()):
            return None

    threshold_value = as_float(context_map.get("procedure_match_threshold"))
    if threshold_value is None and procedure_match_threshold is not None:
        threshold_value = procedure_match_threshold
    if threshold_value is not None:
        context_map["procedure_match_threshold"] = min(1.0, max(0.0, float(threshold_value)))

    context_map["selected_geography"] = context_map.get("selected_geography")
    context_map["selected_cohort_level"] = normalize_cohort_level_value(context_map.get("selected_cohort_level"))
    context_map["peer_count"] = as_int(context_map.get("peer_count"))
    context_map["specialty_key"] = parse_specialty_key(context_map.get("specialty_key"))
    taxonomy_code = context_map.get("taxonomy_code")
    context_map["taxonomy_code"] = str(taxonomy_code).strip().upper() if taxonomy_code not in (None, "") else None
    procedure_bucket = context_map.get("procedure_bucket")
    context_map["procedure_bucket"] = (
        None if is_generic_procedure_bucket(str(procedure_bucket or "")) else str(procedure_bucket).strip()
    )
    context_map["computed_live"] = bool(computed_live)
    return context_map


def tier_from_quality_summary(
    *,
    risk_ratio_point: float | None,
    ci75_high: float | None,
    ci90_low: float | None,
    ci90_high: float | None = None,
    confidence_0_100: float | None = None,
) -> str | None:
    """Evaluate the v3 quality tier from summary risk-ratio and confidence interval bounds."""

    effective_ci90_high = ci90_high if ci90_high is not None else ci75_high
    tier_summary_by_field = evaluate_tier_v3(
        as_float(risk_ratio_point),
        as_float(ci90_low),
        as_float(effective_ci90_high),
        as_float(confidence_0_100),
    )
    return tier_summary_by_field["tier"]


def estimated_data_coverage_score(profile: dict[str, Any]) -> float:
    """Compute a bounded data-coverage score (0-60) for estimated provider profiles."""

    score = 10.0
    if profile.get("taxonomy_code"):
        score += 15.0
    if profile.get("specialty_key"):
        score += 10.0
    if profile.get("zip5"):
        score += 10.0
    if profile.get("state_key"):
        score += 5.0
    if normalize_provider_class(profile.get("provider_class")) not in {None, "unknown"}:
        score += 10.0
    if profile.get("has_enrollment"):
        score += 5.0
    if profile.get("has_medicare_claims"):
        score += 5.0
    if str(profile.get("location_source") or "").strip() not in {"", "unknown"}:
        score += 5.0
    return round(min(score, 60.0), 2)


def estimated_confidence_score(profile: dict[str, Any], peer_count: int) -> float:
    """Compute the v3 estimated confidence score for a provider profile and peer count."""

    return estimated_confidence_v3(profile, peer_count)


def parse_token_list(raw_tokens: Any) -> list[str]:
    """Parse a JSON array, delimited string, or iterable into normalized uppercase tokens."""

    if raw_tokens is None:
        return []

    token_values: list[Any] = []
    if isinstance(raw_tokens, (list, tuple, set)):
        token_values = list(raw_tokens)
    elif isinstance(raw_tokens, str):
        raw_text = raw_tokens.strip()
        if not raw_text:
            return []
        parsed_json: Any = None
        if raw_text.startswith("[") and raw_text.endswith("]"):
            try:
                parsed_json = json.loads(raw_text)
            except json.JSONDecodeError:
                parsed_json = None
        if isinstance(parsed_json, list):
            token_values = list(parsed_json)
        else:
            token_values = re.split(r"[,\s|;]+", raw_text)
    else:
        token_values = [raw_tokens]

    normalized_tokens: list[str] = []
    for token_value in token_values:
        token = str(token_value or "").strip().upper()
        if not token:
            continue
        if INT_PATTERN.fullmatch(token):
            normalized_tokens.append(str(int(token)))
        else:
            normalized_tokens.append(token)
    return normalized_tokens


def split_prefixed_geography(raw_text: str) -> tuple[str | None, str | None]:
    """Split a scope-prefixed geography string such as 'zip:10001' into (scope, value)."""

    if ":" not in raw_text:
        return None, raw_text or None
    raw_prefix, raw_suffix = raw_text.split(":", 1)
    prefixed_scope = normalize_peer_geography_scope_value(raw_prefix)
    if prefixed_scope is None:
        return None, raw_text or None
    return prefixed_scope, (str(raw_suffix or "").strip() or None)


def infer_geography_scope(value_text: str | None) -> str | None:
    """Infer peer geography scope (national, state, zip) from an unprefixed value."""

    if value_text is None:
        return None
    value_upper = value_text.upper()
    if value_upper in {"US", "USA", "NATIONAL", "ALL", "*"}:
        return "national"
    if len(value_upper) == 2 and value_upper.isalpha():
        return "state"
    if len(value_upper) >= 5 and value_upper[:5].isdigit():
        return "zip"
    return None


def extract_peer_target_geography(payload_lower: dict[str, Any]) -> tuple[str | None, str | None, str | None]:
    """Normalize peer-target geography scope, stripped value, and display label."""

    selected_text = str(pick_first_from_lowered(payload_lower, "selected_geography") or "").strip()
    if selected_text:
        selected_scope, selected_val = split_prefixed_geography(selected_text)
        if selected_scope == "national" or normalize_peer_geography_scope_value(selected_text) == "national":
            return "national", "US", "national"
        if selected_scope is not None:
            return selected_scope, selected_val, selected_text

    scope = normalize_peer_geography_scope_value(
        pick_first_from_lowered(
            payload_lower, "geography_scope", "geography_level", "geography_type", "geo_scope", "scope"
        )
    )
    value_text = (
        str(
            pick_first_from_lowered(
                payload_lower,
                "geography_value",
                "geography_key",
                "geo_value",
                "zip5",
                "zipcode",
                "zip",
                "state_key",
                "state",
            )
            or ""
        ).strip()
        or None
    )
    if value_text is not None:
        prefixed_scope, stripped_value = split_prefixed_geography(value_text)
        if prefixed_scope == "national":
            return "national", "US", "national"
        if prefixed_scope is not None:
            scope = scope or prefixed_scope
            value_text = stripped_value
    scope = scope or infer_geography_scope(value_text)
    if scope == "national":
        return "national", "US", "national"
    if scope is None:
        return None, value_text, selected_text or None
    return scope, value_text, selected_text or (f"{scope}:{value_text}" if value_text else None)


def is_row_geography_match(
    row_scope: str | None,
    row_value: str | None,
    target_scope: str,
    target_value: str,
) -> bool:
    """Return True when a peer-target row's geography matches the requested scope/value."""

    normalized_row_scope = normalize_peer_geography_scope_value(row_scope)
    row_value_text = str(row_value or "").strip().upper()
    target_value_text = str(target_value or "").strip().upper()
    for prefix in ("ZIP:", "STATE:", "NATIONAL:"):
        if row_value_text.startswith(prefix):
            row_value_text = row_value_text[len(prefix) :].strip()
            break
    for prefix in ("ZIP:", "STATE:", "NATIONAL:"):
        if target_value_text.startswith(prefix):
            target_value_text = target_value_text[len(prefix) :].strip()
            break

    if target_scope == "national":
        if normalized_row_scope in {None, "national"}:
            return True
        return row_value_text in {"US", "USA", "NATIONAL", "ALL", "*"}

    if normalized_row_scope != target_scope:
        return False
    if not target_value_text:
        return True

    if target_scope == "zip":
        return row_value_text[:5] == target_value_text[:5]
    if target_scope == "state":
        return (
            row_value_text == target_value_text
            or row_value_text.startswith(f"{target_value_text}|")
            or row_value_text.startswith(f"{target_value_text}:")
        )
    return row_value_text == target_value_text


def procedure_match_ratio(
    payload_lower: dict[str, Any], requested_procedure_codes: set[str]
) -> tuple[float, str | None]:
    """Compute overlap ratio against procedure-coded buckets; generic class buckets never match explicit codes."""

    bucket_raw = pick_first_from_lowered(
        payload_lower,
        "procedure_bucket",
        "procedure_codes",
        "procedure_code_list",
        "procedure_codes_csv",
        "procedure_code_set",
    )
    bucket_text = str(bucket_raw or "").strip()
    if is_generic_procedure_bucket(bucket_text):
        return (0.0 if requested_procedure_codes else 1.0), None
    bucket_tokens = set(parse_token_list(bucket_raw))
    bucket_display = bucket_text or None
    if not requested_procedure_codes:
        return 1.0, bucket_display
    if not bucket_tokens:
        return 0.0, bucket_display
    overlap_codes = requested_procedure_codes.intersection(bucket_tokens)
    ratio = len(overlap_codes) / max(len(requested_procedure_codes), 1)
    return ratio, bucket_display


def peer_count_from_row(payload_lower: dict[str, Any]) -> int:
    """Extract the non-negative integer peer count from a lowercased peer-target row."""

    peer_count = pick_first_from_lowered(payload_lower, "peer_count", "peer_n", "peer_size", "n_peers")
    return as_int(peer_count) or 0


def cohort_level_rank(cohort_level: str | None) -> int:
    """Convert a cohort level label (L1..L3) into its sortable numeric rank."""

    normalized = normalize_cohort_level_value(cohort_level) or "L3"
    return int(normalized[-1])


def peer_target_sort_key(item: dict[str, Any]) -> tuple[int, int, int, float, float]:
    """Return the deterministic preference tuple for ranking peer-target candidates."""

    return (
        int(item.get("priority_rank", 99)),
        int(item["geography_rank"]),
        int(item["cohort_rank"]),
        -float(item["peer_count"]),
        -float(item["procedure_match_ratio"]),
    )


def get_cached_lowercase_payload(row: dict[str, Any]) -> dict[str, Any]:
    """Return and memoize a lowercased view of a peer-target row dict."""

    cached = row.get("__payload_lower")
    if isinstance(cached, dict):
        return cached
    source_by_field = row
    nested_row_data = row.get("row_data")
    if isinstance(nested_row_data, dict):
        source_by_field = nested_row_data
    payload_lower_by_key = lowercase_keys(source_by_field)
    row["__payload_lower"] = payload_lower_by_key
    return payload_lower_by_key


def matched_peer_target_geography(
    payload_lower: dict[str, Any],
    geography_priority: list[tuple[str, str]],
) -> tuple[int, str] | None:
    """Match a peer-target row against an ordered geography preference list."""

    row_scope, row_value, row_geography_label = extract_peer_target_geography(payload_lower)
    for index, (target_scope, target_value) in enumerate(geography_priority):
        if is_row_geography_match(
            row_scope,
            row_value,
            target_scope,
            target_value,
        ):
            selected_geography = row_geography_label or (
                "national" if target_scope == "national" else f"{target_scope}:{target_value}"
            )
            return index, selected_geography
    return None


def collect_peer_target_candidates(
    peer_target_rows: list[dict[str, Any]],
    *,
    benchmark_mode: str,
    state_key: str | None,
    zip5: str | None,
    specialty_key: str | None,
    taxonomy_code: str | None,
    requested_procedure_codes: set[str],
    provider_class: str | None = None,
) -> list[dict[str, Any]]:
    """Collect quality peer targets matching geography, class, specialty, taxonomy, and peer minimums."""

    return collect_peer_target_candidates_v3(
        peer_target_rows,
        PeerCandidateQuery(
            benchmark_mode=benchmark_mode,
            state_key=state_key,
            zip5=zip5,
            specialty_key=specialty_key,
            taxonomy_code=taxonomy_code,
            requested_procedure_codes=requested_procedure_codes,
            provider_class=provider_class,
        ),
        {
            "get_payload_lower": get_cached_lowercase_payload,
            "pick_first": pick_first_from_lowered,
            "matched_geography": matched_peer_target_geography,
            "extract_geography": extract_peer_target_geography,
            "procedure_match": procedure_match_ratio,
            "peer_count": peer_count_from_row,
            "sort_key": peer_target_sort_key,
        },
    )


def variant_scope_inputs_from_mode(
    mode_payload: dict[str, Any] | None,
    *,
    fallback_specialty_key: str | None,
    fallback_taxonomy_code: str | None,
    fallback_procedure_codes: set[str],
) -> tuple[str | None, str | None, set[str]]:
    """Extract specialty, taxonomy, and procedure scope from a mode payload or fallback defaults."""

    if not isinstance(mode_payload, dict):
        return fallback_specialty_key, fallback_taxonomy_code, set(fallback_procedure_codes)
    context_by_field = mode_payload.get("cohort_context")
    if not isinstance(context_by_field, dict):
        return fallback_specialty_key, fallback_taxonomy_code, set(fallback_procedure_codes)

    specialty_key = parse_specialty_key(context_by_field.get("specialty_key")) or fallback_specialty_key
    taxonomy_code = normalize_generic_taxonomy(context_by_field.get("taxonomy_code")) or fallback_taxonomy_code
    procedure_bucket = context_by_field.get("procedure_bucket")
    procedure_codes = set(parse_token_list(procedure_bucket)) or set(fallback_procedure_codes)
    return specialty_key, taxonomy_code, procedure_codes


def collect_provider_scope_variant_candidates(
    candidates: list[dict[str, Any]],
    *,
    provider_specialty_key: str | None,
    provider_taxonomy_code: str | None,
    provider_procedure_codes: set[str],
    procedure_match_threshold: float = PROCEDURE_MATCH_THRESHOLD_DEFAULT,
    enforce_procedure_threshold: bool = False,
) -> list[dict[str, Any]]:
    """Filter ranked peer-target candidates down to those compatible with a provider scope."""

    filtered_candidates: list[dict[str, Any]] = []
    for candidate in candidates:
        payload_lower_by_key = candidate.get("payload_lower")
        if not isinstance(payload_lower_by_key, dict):
            continue

        row_specialty = parse_specialty_key(pick_first_from_lowered(payload_lower_by_key, "specialty_key", "specialty"))
        row_taxonomy_raw = pick_first_from_lowered(payload_lower_by_key, "taxonomy_code", "taxonomy")

        if provider_specialty_key and row_specialty and row_specialty != provider_specialty_key:
            continue
        if provider_taxonomy_code and not is_value_match_or_generic_value(
            row_taxonomy_raw, provider_taxonomy_code, upper=True
        ):
            continue
        if provider_procedure_codes:
            match_ratio = as_float(candidate.get("procedure_match_ratio")) or 0.0
            if match_ratio <= 0.0:
                continue
            if enforce_procedure_threshold and match_ratio < procedure_match_threshold:
                continue
        filtered_candidates.append(candidate)

    if filtered_candidates:
        return filtered_candidates
    if enforce_procedure_threshold:
        return []
    if candidates:
        return [candidates[0]]
    return []


def select_peer_target_candidate(
    peer_target_rows: list[dict[str, Any]],
    *,
    benchmark_mode: str,
    state_key: str | None,
    zip5: str | None,
    specialty_key: str | None,
    taxonomy_code: str | None,
    requested_procedure_codes: set[str],
    procedure_match_threshold: float,
) -> dict[str, Any] | None:
    """Select the highest-priority peer-target candidate meeting specialty, taxonomy, and threshold gates."""

    candidates = collect_peer_target_candidates(
        peer_target_rows,
        benchmark_mode=benchmark_mode,
        state_key=state_key,
        zip5=zip5,
        specialty_key=specialty_key,
        taxonomy_code=taxonomy_code,
        requested_procedure_codes=requested_procedure_codes,
    )
    for candidate in candidates:
        if (
            candidate["specialty_match"]
            and candidate["taxonomy_match"]
            and int(candidate["peer_count"]) >= int(candidate["min_peer_n"])
            and float(candidate["procedure_match_ratio"]) >= procedure_match_threshold
        ):
            return candidate
    return None


def extract_peer_target_values(payload_lower: dict[str, Any]) -> dict[str, float | None]:
    """Extract canonical domain peer-target values from a lowercased peer-target row."""

    return {
        "target_appropriateness": as_float(
            pick_first_from_lowered(
                payload_lower,
                "target_appropriateness",
                "appropriateness_target",
                "target_utilization",
                "target_utilization_adjusted",
            )
        ),
        "target_rx_appropriateness": as_float(
            pick_first_from_lowered(
                payload_lower,
                "target_rx_appropriateness",
                "rx_appropriateness_target",
                "target_rx_claim_rate",
                "target_drug_appropriateness",
            )
        ),
        "target_effectiveness": as_float(
            pick_first_from_lowered(
                payload_lower,
                "target_effectiveness",
                "effectiveness_target",
                "target_qpp_quality",
                "target_quality_score",
            )
        ),
        "target_qpp_cost": as_float(
            pick_first_from_lowered(
                payload_lower,
                "target_qpp_cost",
                "qpp_cost_target",
                "target_cost_score",
            )
        ),
        "target_cost": as_float(
            pick_first_from_lowered(
                payload_lower,
                "target_cost",
                "cost_target",
                "target_allowed_amount",
                "target_cost_adjusted",
            )
        ),
    }


def geometric_mean(values: list[float | None]) -> float:
    """Compute the positive-clamped geometric mean of a sequence of optional floats."""

    if not values:
        return 1.0
    safe_values = [max(as_float(value) or 1.0, 0.0001) for value in values]
    return math.exp(sum(math.log(value) for value in safe_values) / len(safe_values))


def score_from_risk_ratio(risk_ratio: float | None) -> float:
    """Convert a risk ratio into a 0-100 logistic quality score."""

    return logistic_score_from_rr(as_float(risk_ratio) or 1.0) or 50.0


def estimated_cost_level_from_rr(rr_cost: float | None) -> str | None:
    """Map a cost risk ratio to its public cost-level bucket."""

    return cost_level_from_rr(as_float(rr_cost))


def compute_live_measure(
    *,
    observed: float | None,
    peer_target: float | None,
    evidence_n: float,
    reverse_ratio: bool,
) -> dict[str, float]:
    """Compute one empirical-Bayes shrunk live quality measure and its confidence intervals."""

    observed_value = as_float(observed)
    target_value = as_float(peer_target)
    evidence = max(as_float(evidence_n) or 0.0, 1.0)
    if reverse_ratio:
        if observed_value is None or observed_value <= 0 or target_value is None or target_value <= 0:
            rr_raw = 1.0
        else:
            rr_raw = target_value / observed_value
    else:
        if observed_value is None or observed_value <= 0 or target_value is None or target_value <= 0:
            rr_raw = 1.0
        else:
            rr_raw = observed_value / target_value

    shrink_weight = min(1.0, max(0.0, evidence / (evidence + PROVIDER_QUALITY_SHRINKAGE_ALPHA)))
    stderr = max(0.0001, math.sqrt(1.0 / (evidence + 1.0)))
    risk_ratio = 1.0 + (rr_raw - 1.0) * shrink_weight
    return {
        "risk_ratio": risk_ratio,
        "ci75_low": max(0.01, risk_ratio - 1.15 * stderr),
        "ci75_high": risk_ratio + 1.15 * stderr,
        "ci90_low": max(0.01, risk_ratio - 1.64 * stderr),
        "ci90_high": risk_ratio + 1.64 * stderr,
        "evidence_n": evidence,
    }


def aggregate_domain(measures: list[dict[str, float]]) -> dict[str, Any]:
    """Aggregate one or more live quality measures into a domain summary payload."""

    if not measures:
        return empty_domain_payload_value()
    risk_ratio = geometric_mean([measure.get("risk_ratio") for measure in measures])
    ci75_low = geometric_mean([measure.get("ci75_low") for measure in measures])
    ci75_high = geometric_mean([measure.get("ci75_high") for measure in measures])
    ci90_low = geometric_mean([measure.get("ci90_low") for measure in measures])
    ci90_high = geometric_mean([measure.get("ci90_high") for measure in measures])
    evidence_n = float(sum(as_float(measure.get("evidence_n")) or 0.0 for measure in measures))
    return {
        "risk_ratio_point": risk_ratio,
        "score_0_100": score_from_risk_ratio(risk_ratio),
        "evidence_n": evidence_n,
        "ci_75": {"low": ci75_low, "high": ci75_high},
        "ci_90": {"low": ci90_low, "high": ci90_high},
    }
