# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Pure provider-quality cohort, geography and availability values."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any


def as_bool(value: Any) -> bool | None:
    """Normalize optional quality booleans, including on/off strings."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    text_value = str(value).strip().lower()
    if text_value in {"1", "true", "yes", "y", "on"}:
        return True
    if text_value in {"0", "false", "no", "n", "off"}:
        return False
    return None


def empty_domain_payload() -> dict[str, Any]:
    """Create an independent empty quality domain with unset evidence intervals."""
    return {
        "risk_ratio_point": None,
        "score_0_100": None,
        "evidence_n": None,
        "ci_75": {"low": None, "high": None},
        "ci_90": {"low": None, "high": None},
    }


def normalize_cohort_level(raw: Any) -> str | None:
    """Normalize recognized cohort levels to L0 through L3; return None otherwise."""
    text = str(raw or "").strip().upper()
    if not text:
        return None
    if text in {"L0", "L1", "L2", "L3"}:
        return text
    if text in {"0", "1", "2", "3"}:
        return f"L{text}"
    return None


def normalize_peer_geography_scope(raw: Any) -> str | None:
    """Normalize geography aliases while retaining unknown scope labels."""
    text = str(raw or "").strip().lower()
    if text in {"zip", "zip5", "zip_code", "zipcode", "postal", "postal_code", "zip_ring"}:
        return "zip"
    if text in {"state", "state_key", "region", "province"}:
        return "state"
    if text in {"national", "country", "us", "usa", "all"}:
        return "national"
    return text or None


def geography_priority_for_benchmark_mode(
    benchmark_mode: str,
    *,
    state_key: str | None,
    zip5: str | None,
) -> list[tuple[str, str]]:
    """Order applicable ZIP, state and national scopes without duplicates."""
    candidates: list[tuple[str, str]] = []
    if benchmark_mode == "zip" and zip5:
        candidates.append(("zip", zip5))
    if benchmark_mode in {"zip", "state"} and state_key:
        candidates.append(("state", state_key))
    candidates.append(("national", "US"))

    deduped_geographies: list[tuple[str, str]] = []
    seen_geographies: set[tuple[str, str]] = set()
    for scope, value in candidates:
        item = (scope, str(value).strip())
        if item in seen_geographies:
            continue
        seen_geographies.add(item)
        deduped_geographies.append(item)
    return deduped_geographies


def is_generic_procedure_bucket(raw_bucket: Any) -> bool:
    """Return True when a procedure_bucket encodes a generic or class-only marker."""
    text = str(raw_bucket or "").strip().lower()
    return text in {"", "bucket:none", "all", "__all__", "unknown", "none", "null"} or text.startswith("class:")


def provider_class_bucket(provider_class: Any) -> str:
    """Encode provider_class into the peer_target procedure_bucket key."""
    normalized = str(provider_class or "").strip().lower() or "unknown"
    return f"class:{normalized}"


def provider_class_from_bucket(raw_bucket: Any) -> str | None:
    """Extract normalized provider_class from a class:* procedure_bucket key."""
    text = str(raw_bucket or "").strip().lower()
    if text.startswith("class:"):
        extracted = text[len("class:") :].strip()
        return extracted or None
    return None


def is_value_match_or_generic(row_value: Any, requested_value: str | None, *, upper: bool) -> bool:
    """Match a requested code or accept empty and generic row values."""
    if requested_value is None:
        return True
    text = str(row_value or "").strip()
    if not text:
        return True
    normalized = text.upper() if upper else text.lower()
    generic_values = {"__all__", "all", "any", "*", "n/a", "na", "none", "null", "unknown", "bucket:none"}
    if normalized.lower() in generic_values or normalized.lower().startswith("class:"):
        return True
    request_normalized = requested_value.upper() if upper else requested_value.lower()
    return normalized == request_normalized


def provider_quality_unavailable_reasons(
    profile: dict[str, Any] | None,
    *,
    benchmark_mode: str | None = None,
) -> list[str]:
    """Describe missing profile, specialty and requested benchmark geography."""
    if profile is None:
        return ["provider_profile_not_found"]

    reasons: list[str] = []
    if not profile.get("specialty_key") and not profile.get("taxonomy_code"):
        reasons.append("missing_specialty_or_taxonomy")
    if not profile.get("state_key") and not profile.get("zip5"):
        reasons.append("missing_geography")
    if benchmark_mode == "zip" and not profile.get("zip5"):
        reasons.append("missing_zip5_for_zip_benchmark")
    if benchmark_mode == "state" and not profile.get("state_key"):
        reasons.append("missing_state_for_state_benchmark")
    return reasons


def estimated_benchmark_modes_for_profile(
    profile: dict[str, Any],
    *,
    benchmark_mode: str | None = None,
) -> list[str]:
    """List benchmark modes supported by the profile geography in priority order."""
    if benchmark_mode is not None:
        if benchmark_mode == "zip":
            return ["zip"] if profile.get("zip5") else []
        if benchmark_mode == "state":
            return ["state"] if profile.get("state_key") else []
        return ["national"]

    modes: list[str] = []
    if profile.get("zip5"):
        modes.append("zip")
    if profile.get("state_key"):
        modes.append("state")
    modes.append("national")
    return modes


def first_stored_model_version(score_rows: Sequence[Mapping[str, Any]]) -> str | None:
    """Return the first non-empty stored model_version from a list of score rows."""
    for entry in score_rows:
        raw_version = str(entry.get("model_version") or "").strip()
        if raw_version:
            return raw_version
    return None


def resolve_unavailable_mode_and_geography(
    profile: Mapping[str, Any] | None,
    benchmark_mode: str | None,
    selected_geo_label: Callable[[str, Any], str | None],
) -> tuple[str, str | None]:
    """Select fallback benchmark_mode and geography label for an unavailable provider response."""
    selected_mode = benchmark_mode or (
        "zip" if profile and profile.get("zip5") else "state" if profile and profile.get("state_key") else "national"
    )
    selected_geography = None
    if profile is not None:
        if selected_mode == "zip" and profile.get("zip5"):
            selected_geography = selected_geo_label("zip", profile.get("zip5"))
        elif profile.get("state_key"):
            selected_geography = selected_geo_label("state", profile.get("state_key"))
        elif profile.get("zip5"):
            selected_geography = selected_geo_label("zip", profile.get("zip5"))
    return selected_mode, selected_geography


def is_live_mode_payload_available(payload: Mapping[str, Any] | None) -> bool:
    """Return True when a live-computed provider quality mode payload carries a usable score."""
    if not isinstance(payload, Mapping) or payload.get("score_0_100") is None:
        return False
    if str(payload.get("score_method") or "").strip().lower() == "unavailable":
        return False
    context = payload.get("cohort_context")
    if not isinstance(context, Mapping):
        return False
    peer_raw = context.get("peer_count")
    has_peer_count = peer_raw is not None and not isinstance(peer_raw, bool)
    return (
        context.get("selected_geography") not in (None, "")
        or context.get("selected_cohort_level") not in (None, "")
        or has_peer_count
    )


def format_live_variant_payload(
    benchmark_mode: str,
    mode_payload: Mapping[str, Any],
    candidate: Mapping[str, Any],
    as_float: Callable[[Any], float | None],
) -> dict[str, Any]:
    """Shape a live cohort variant entry from a scored candidate payload."""
    return {
        "benchmark_mode": benchmark_mode,
        "tier": mode_payload.get("tier"),
        "score_0_100": mode_payload.get("score_0_100"),
        "overall": mode_payload.get("overall"),
        "domains": mode_payload.get("domains"),
        "clinical_quality": mode_payload.get("clinical_quality"),
        "cost_efficiency": mode_payload.get("cost_efficiency"),
        "curation_checks": mode_payload.get("curation_checks"),
        "cohort_context": mode_payload.get("cohort_context") or {},
        "strict_match": bool(candidate.get("specialty_match") and candidate.get("taxonomy_match")),
        "procedure_match_ratio": as_float(candidate.get("procedure_match_ratio")),
    }


def estimated_quality_cohort_context(
    profile: Mapping[str, Any],
    cohort: Any,
    peer_count: int,
    selected_geo_label: Callable[[str, Any], str | None],
) -> dict[str, Any]:
    """Shape the peer-cohort evidence for one estimated score."""
    geography_value = (
        "US"
        if cohort.mode == "national"
        else (profile.get("zip5") if cohort.mode == "zip" else profile.get("state_key"))
    )
    return {
        "selected_geography": selected_geo_label(
            "national" if cohort.mode == "national" else cohort.mode,
            geography_value,
        ),
        "selected_cohort_level": None,
        "peer_count": peer_count,
        "specialty_key": cohort.specialty_key,
        "taxonomy_code": cohort.taxonomy_code,
        "procedure_bucket": None,
        "computed_live": False,
        "procedure_match_threshold": None,
    }


def quality_peer_target_query_variants(select_sql: str, state_enabled: bool, zip_enabled: bool) -> tuple[str, str]:
    # Fast path: run index-friendly scope-specific probes.
    """Build scoped UNION and legacy-fallback SQL for quality-peer targets."""
    query_parts = [select_sql + "\n          AND geography_scope = 'national'"]
    if state_enabled:
        query_parts.append(
            select_sql
            + "\n          AND geography_scope = 'state'\n"
            + "          AND geography_value IN (:state_key, 'state:' || CAST(:state_key AS varchar))"
        )
    if zip_enabled:
        query_parts.append(
            select_sql
            + "\n          AND geography_scope = 'zip'\n"
            + "          AND geography_value IN (:zip5, 'zip:' || CAST(:zip5 AS varchar))"
        )
    geography_clause = """
          AND (
                geography_scope IS NULL
                OR geography_scope = 'national'
                OR (
                    :state_enabled
                    AND geography_scope = 'state'
                    AND geography_value IN (:state_key, 'state:' || CAST(:state_key AS varchar))
                )
                OR (
                    :zip_enabled
                    AND geography_scope = 'zip'
                    AND geography_value IN (:zip5, 'zip:' || CAST(:zip5 AS varchar))
                )
          )
    """
    return "\n        UNION ALL\n".join(query_parts), select_sql + geography_clause
