# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Validation, volume, header-drift, and generation-order guards for Florida MQA."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from datetime import datetime
from typing import Any

from .compat import florida_override
from .constants import (
    _PROFILE_MASTER_CATEGORIES,
    DEFAULT_MAX_QUARANTINED_ROW_RATIO,
    DEFAULT_MAX_QUARANTINED_ROWS_PER_SOURCE,
)
from .source_catalog import DEFAULT_SOURCE_KEYS, FLORIDA_SOURCES


def _source_quarantine_guard_reasons(
    source_key: str,
    metric: Mapping[str, Any],
    source_rows: object,
) -> list[str]:
    reasons: list[str] = []
    quarantined_rows = metric.get("quarantined_rows", 0)
    if not isinstance(quarantined_rows, int) or quarantined_rows < 0:
        return [f"source_quarantine_metric_invalid:{source_key}"]

    max_quarantined_rows = metric.get(
        "max_quarantined_rows",
        florida_override("DEFAULT_MAX_QUARANTINED_ROWS_PER_SOURCE", DEFAULT_MAX_QUARANTINED_ROWS_PER_SOURCE),
    )
    max_quarantined_ratio = metric.get(
        "max_quarantined_ratio",
        florida_override("DEFAULT_MAX_QUARANTINED_ROW_RATIO", DEFAULT_MAX_QUARANTINED_ROW_RATIO),
    )
    if not isinstance(max_quarantined_rows, int) or max_quarantined_rows < 0:
        reasons.append(f"source_quarantine_count_limit_invalid:{source_key}")
    elif quarantined_rows > max_quarantined_rows:
        reasons.append(f"source_quarantine_count_exceeded:{source_key}:{quarantined_rows}>{max_quarantined_rows}")
    if (
        not isinstance(max_quarantined_ratio, (int, float))
        or isinstance(max_quarantined_ratio, bool)
        or not 0 <= max_quarantined_ratio <= 1
    ):
        reasons.append(f"source_quarantine_ratio_limit_invalid:{source_key}")
    elif isinstance(source_rows, int) and source_rows > 0 and quarantined_rows / source_rows > max_quarantined_ratio:
        reasons.append(
            f"source_quarantine_ratio_exceeded:{source_key}:{quarantined_rows}/{source_rows}>{max_quarantined_ratio:g}"
        )
    return reasons


def _source_validation_guard_reasons(
    source_metrics: Mapping[str, Any],
    *,
    expected_source_keys: Iterable[str] | None = None,
) -> list[str]:
    """Reject missing, empty, or schema-incomplete source acquisitions."""
    reasons: list[str] = []
    source_keys = set(source_metrics)
    if expected_source_keys is not None:
        source_keys.update(expected_source_keys)
    for source_key in sorted(source_keys):
        if source_key not in source_metrics:
            reasons.append(f"source_metrics_missing:{source_key}")
            continue
        metric = source_metrics[source_key]
        if not isinstance(metric, Mapping):
            reasons.append(f"source_metrics_invalid:{source_key}")
            continue
        if metric.get("schema_complete") is not True:
            reasons.append(f"source_schema_incomplete:{source_key}")
        source_rows = metric.get("rows")
        if not isinstance(source_rows, int) or source_rows <= 0:
            reasons.append(f"source_rows_empty:{source_key}")
        reasons.extend(
            florida_override("_source_quarantine_guard_reasons", _source_quarantine_guard_reasons)(
                source_key,
                metric,
                source_rows,
            )
        )
        header_sha256 = metric.get("header_sha256")
        if not isinstance(header_sha256, str) or not re.fullmatch(
            r"[a-f0-9]{64}",
            header_sha256,
        ):
            reasons.append(f"source_header_hash_missing:{source_key}")
    return reasons


def _is_source_quarantine_within_threshold(
    metric: Mapping[str, Any],
) -> bool:
    rows = metric.get("rows")
    quarantined_rows = metric.get("quarantined_rows")
    max_quarantined_rows = metric.get("max_quarantined_rows")
    max_quarantined_ratio = metric.get("max_quarantined_ratio")
    return bool(
        isinstance(rows, int)
        and rows > 0
        and isinstance(quarantined_rows, int)
        and quarantined_rows >= 0
        and isinstance(max_quarantined_rows, int)
        and max_quarantined_rows >= 0
        and isinstance(max_quarantined_ratio, (int, float))
        and not isinstance(max_quarantined_ratio, bool)
        and 0 <= max_quarantined_ratio <= 1
        and quarantined_rows <= max_quarantined_rows
        and quarantined_rows / rows <= max_quarantined_ratio
    )


def _source_ratio_guard_reasons(
    candidate_source_metrics: Mapping[str, Any],
    previous_source_metrics: Mapping[str, Any],
    *,
    min_publish_ratio: float,
) -> list[str]:
    """Compare each source independently so one large file cannot hide a drop."""
    reasons: list[str] = []
    for source_key in sorted(candidate_source_metrics):
        # This report covers the previous month's newly licensed/closed pharmacies.
        if source_key == "pharmacy_pharmacist":
            continue
        candidate = candidate_source_metrics[source_key]
        previous = previous_source_metrics.get(source_key)
        if not isinstance(candidate, Mapping) or not isinstance(previous, Mapping):
            continue
        for metric_name in ("rows", "matched", "facts"):
            candidate_count = candidate.get(metric_name)
            previous_count = previous.get(metric_name)
            if (
                isinstance(candidate_count, int)
                and isinstance(previous_count, int)
                and previous_count > 0
                and candidate_count < previous_count * min_publish_ratio
            ):
                reasons.append(f"source_{metric_name}_ratio:{source_key}:{candidate_count}/{previous_count}")
    return reasons


def _source_header_drift_guard_reasons(
    candidate_source_metrics: Mapping[str, Any],
    previous_source_metrics: Mapping[str, Any],
) -> list[str]:
    """Fail closed on published-source header drift without storing raw headers."""
    reasons: list[str] = []
    for source_key in sorted(candidate_source_metrics):
        candidate = candidate_source_metrics[source_key]
        previous = previous_source_metrics.get(source_key)
        if not isinstance(candidate, Mapping) or not isinstance(previous, Mapping):
            continue
        candidate_hash = candidate.get("header_sha256")
        previous_hash = previous.get("header_sha256")
        if not previous_hash:
            continue
        if not isinstance(previous_hash, str) or not re.fullmatch(
            r"[a-f0-9]{64}",
            previous_hash,
        ):
            reasons.append(f"previous_source_header_hash_invalid:{source_key}")
            continue
        if candidate_hash != previous_hash:
            reasons.append(f"source_header_sha256_changed:{source_key}:{previous_hash}->{candidate_hash}")
    return reasons


def _publication_guard_reasons(
    *,
    candidate_provider_count: int,
    candidate_source_record_count: int,
    current_provider_count: int,
    previous_source_record_count: int | None,
    min_first_publish_providers: int,
    min_publish_ratio: float,
) -> list[str]:
    """Explain suspicious volume drops before a generation becomes visible."""
    reasons: list[str] = []
    if current_provider_count <= 0:
        if candidate_provider_count < min_first_publish_providers:
            reasons.append(f"first_publish_provider_count:{candidate_provider_count}<{min_first_publish_providers}")
        return reasons
    if candidate_provider_count < current_provider_count * min_publish_ratio:
        reasons.append(f"provider_count_ratio:{candidate_provider_count}/{current_provider_count}")
    if (
        previous_source_record_count
        and candidate_source_record_count < previous_source_record_count * min_publish_ratio
    ):
        reasons.append(f"source_record_count_ratio:{candidate_source_record_count}/{previous_source_record_count}")
    return reasons


def _validated_loaded_categories(
    source_metrics: Mapping[str, Any],
) -> set[str]:
    """Only declare categories covered when their source passed validation."""
    sources_by_key = florida_override("FLORIDA_SOURCES", FLORIDA_SOURCES)
    categories: set[str] = set()
    for source_key, metric in source_metrics.items():
        if source_key not in sources_by_key or not isinstance(metric, Mapping) or metric.get("validated") is not True:
            continue
        categories.add(sources_by_key[source_key].category)
        if source_key == "profile_master":
            categories.update(_PROFILE_MASTER_CATEGORIES)
    return categories


def _partial_publish_reasons(
    selected_keys: Iterable[str],
    max_providers: int | None,
) -> list[str]:
    reasons: list[str] = []
    default_source_keys = florida_override("DEFAULT_SOURCE_KEYS", DEFAULT_SOURCE_KEYS)
    missing_default_sources = sorted(set(default_source_keys) - set(selected_keys))
    if missing_default_sources:
        reasons.append(f"missing_default_sources:{','.join(missing_default_sources)}")
    if max_providers is not None:
        reasons.append(f"max_providers:{max_providers}")
    return reasons


def _is_generation_newer(
    current_started_at: datetime | None,
    current_generation_id: str,
    candidate_started_at: datetime,
    candidate_generation_id: str,
) -> bool:
    """Deterministically reject stale concurrent publishers, including ties."""
    return bool(
        current_started_at is not None
        and (
            current_started_at,
            current_generation_id,
        )
        > (
            candidate_started_at,
            candidate_generation_id,
        )
    )
