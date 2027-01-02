# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive direct-vs-pattern layout decision assembly and validation."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from typing import Any

from process.ptg_parts.canonical import canonical_json_dumps
from process.ptg_pipeline.graph_v4.models import (
    PTG2_V4_ADAPTIVE_LAYOUT_COST_CONTRACT,
    PTG2_V4_ADAPTIVE_LAYOUT_DECISION_CONTRACT,
    PTG2_V4_ADAPTIVE_LAYOUT_SELECTION_POLICY,
    PTG2_V4_GRAPH_ENCODING_OPTION_NAMES,
    _strict_nonnegative_int,
)

_ADAPTIVE_DECISION_FIELDS = frozenset(
    {
        "contract",
        "cost_contract",
        "selection_policy",
        "compiler_options",
        "selected_representation",
        "selected_encoded_bytes",
        "direct",
        "pattern",
        "decision_digest",
    }
)
_ADAPTIVE_OPTION_FIELDS = frozenset(PTG2_V4_GRAPH_ENCODING_OPTION_NAMES) | {
    "max_estimated_model_bytes",
    "max_factor_edges",
}
_ADAPTIVE_COST_FIELDS = (
    "graph_encoded_bytes",
    "mapping_persistence_encoded_bytes",
    "inferred_taxonomy_encoded_bytes",
    "map_payload_encoded_bytes",
    "map_coordinate_count",
    "map_pack_count",
    "map_object_kind_count",
    "complete_persistent_encoded_bytes",
)
_ADAPTIVE_CANDIDATE_FIELDS = frozenset(
    {
        "eligible",
        *_ADAPTIVE_COST_FIELDS,
        "inferred_taxonomy_eligible",
        "inferred_taxonomy_rejection_reason",
        "inferred_taxonomy_rejection_rule_digest",
        "inferred_taxonomy_rejection_observed_count",
        "inferred_taxonomy_rejection_cap",
    }
)
_ADAPTIVE_DIRECT_FIELDS = _ADAPTIVE_CANDIDATE_FIELDS | {
    "complete_prefix_eligible",
    "complete_prefix_projection_encoded_bytes",
}
_ADAPTIVE_PATTERN_FIELDS = _ADAPTIVE_CANDIDATE_FIELDS | {
    "component_fallback_eligible",
    "unsafe_component_set_count",
    "sparse_prefix_eligible",
    "sparse_prefix_owner_count",
    "sparse_prefix_member_count",
    "sparse_prefix_raw_bytes",
    "sparse_prefix_projection_encoded_bytes",
}


def _adaptive_layout_evidence_digest(evidence: Mapping[str, Any]) -> str:
    """Hash one canonical layout decision without its self-authenticating digest."""

    return hashlib.sha256(canonical_json_dumps(dict(evidence)).encode("utf-8")).hexdigest()


def _validated_adaptive_options(raw_options: Any) -> dict[str, int]:
    """Validate the complete compiler-option vector in one decision."""

    if not isinstance(raw_options, Mapping) or set(raw_options) != _ADAPTIVE_OPTION_FIELDS:
        raise RuntimeError("V4 adaptive layout compiler option fields changed")
    options_by_name = {
        field_name: _strict_nonnegative_int(
            raw_options.get(field_name),
            label=f"adaptive layout compiler_options.{field_name}",
        )
        for field_name in sorted(_ADAPTIVE_OPTION_FIELDS)
    }
    if not all(options_by_name.values()):
        raise RuntimeError("V4 adaptive layout compiler options are invalid")
    return options_by_name


def _is_adaptive_cost_consistent(
    candidate_by_field: Mapping[str, Any],
) -> bool:
    """Return whether one candidate's encoded cost components reconcile."""

    return (
        candidate_by_field["complete_persistent_encoded_bytes"]
        == candidate_by_field["graph_encoded_bytes"]
        + candidate_by_field["mapping_persistence_encoded_bytes"]
        + candidate_by_field["inferred_taxonomy_encoded_bytes"]
        and candidate_by_field["map_payload_encoded_bytes"]
        == candidate_by_field["map_coordinate_count"] * 52 + candidate_by_field["map_pack_count"] * 80
        and candidate_by_field["map_payload_encoded_bytes"] <= candidate_by_field["mapping_persistence_encoded_bytes"]
        and bool(candidate_by_field["map_coordinate_count"]) == bool(candidate_by_field["map_pack_count"])
        and bool(candidate_by_field["map_pack_count"]) == bool(candidate_by_field["map_object_kind_count"])
        and candidate_by_field["map_object_kind_count"]
        <= candidate_by_field["map_pack_count"]
        <= candidate_by_field["map_coordinate_count"]
    )


def _validate_taxonomy_witness(
    candidate_by_field: Mapping[str, Any],
    *,
    candidate_name: str,
) -> None:
    """Validate selected or rejected taxonomy-projection evidence."""

    is_taxonomy_eligible = candidate_by_field.get("inferred_taxonomy_eligible")
    if not isinstance(is_taxonomy_eligible, bool):
        raise RuntimeError(f"V4 adaptive layout {candidate_name} taxonomy eligibility is invalid")
    rejection_values = (
        candidate_by_field.get("inferred_taxonomy_rejection_reason"),
        candidate_by_field.get("inferred_taxonomy_rejection_rule_digest"),
        candidate_by_field.get("inferred_taxonomy_rejection_observed_count"),
        candidate_by_field.get("inferred_taxonomy_rejection_cap"),
    )
    if is_taxonomy_eligible:
        if any(rejection_value is not None for rejection_value in rejection_values):
            raise RuntimeError(f"V4 adaptive layout {candidate_name} taxonomy witness is invalid")
        return
    reason, rule_digest, observed_count, cap = rejection_values
    if (
        reason != "pattern_projection_cap_exceeded"
        or not isinstance(rule_digest, str)
        or re.fullmatch(r"[0-9a-f]{64}", rule_digest) is None
        or _strict_nonnegative_int(
            observed_count,
            label=f"{candidate_name} taxonomy observed count",
        )
        <= _strict_nonnegative_int(
            cap,
            label=f"{candidate_name} taxonomy cap",
        )
    ):
        raise RuntimeError(f"V4 adaptive layout {candidate_name} taxonomy witness is invalid")


def _validated_adaptive_candidate(
    raw_candidate: Any,
    *,
    candidate_name: str,
    expected_fields: frozenset[str],
) -> dict[str, Any]:
    """Validate fields shared by direct and pattern layout candidates."""

    if not isinstance(raw_candidate, Mapping) or set(raw_candidate) != expected_fields:
        raise RuntimeError("V4 adaptive layout candidate fields changed")
    candidate_by_field = dict(raw_candidate)
    if not isinstance(candidate_by_field.get("eligible"), bool):
        raise RuntimeError(f"V4 adaptive layout {candidate_name} eligibility is invalid")
    for field_name in _ADAPTIVE_COST_FIELDS:
        candidate_by_field[field_name] = _strict_nonnegative_int(
            candidate_by_field.get(field_name),
            label=f"adaptive layout {candidate_name}.{field_name}",
        )
    if not _is_adaptive_cost_consistent(candidate_by_field):
        raise RuntimeError(f"V4 adaptive layout {candidate_name} cost is inconsistent")
    _validate_taxonomy_witness(
        candidate_by_field,
        candidate_name=candidate_name,
    )
    return candidate_by_field


def _validate_direct_candidate(
    direct_by_field: dict[str, Any],
    options_by_name: Mapping[str, int],
) -> None:
    """Validate complete-prefix and taxonomy eligibility for direct layout."""

    if not isinstance(direct_by_field.get("complete_prefix_eligible"), bool):
        raise RuntimeError("V4 adaptive direct prefix eligibility is invalid")
    projection_bytes = _strict_nonnegative_int(
        direct_by_field.get("complete_prefix_projection_encoded_bytes"),
        label="adaptive layout direct prefix projection bytes",
    )
    direct_by_field["complete_prefix_projection_encoded_bytes"] = projection_bytes
    is_expected_prefix_eligible = (
        projection_bytes <= options_by_name["max_npi_prefix_override_bytes"]
        and projection_bytes <= options_by_name["max_estimated_model_bytes"]
    )
    is_expected_direct_eligible = is_expected_prefix_eligible and direct_by_field["inferred_taxonomy_eligible"]
    if (
        direct_by_field["complete_prefix_eligible"] is not is_expected_prefix_eligible
        or direct_by_field["eligible"] is not is_expected_direct_eligible
    ):
        raise RuntimeError("V4 adaptive direct eligibility is inconsistent")


def _validate_pattern_candidate(
    pattern_by_field: dict[str, Any],
    options_by_name: Mapping[str, int],
) -> None:
    """Validate component and sparse-prefix eligibility for pattern layout."""

    for field_name in ("component_fallback_eligible", "sparse_prefix_eligible"):
        if not isinstance(pattern_by_field.get(field_name), bool):
            raise RuntimeError(f"V4 adaptive pattern {field_name} is invalid")
    numeric_fields = (
        "unsafe_component_set_count",
        "sparse_prefix_owner_count",
        "sparse_prefix_member_count",
        "sparse_prefix_raw_bytes",
        "sparse_prefix_projection_encoded_bytes",
    )
    for field_name in numeric_fields:
        pattern_by_field[field_name] = _strict_nonnegative_int(
            pattern_by_field.get(field_name),
            label=f"adaptive layout pattern.{field_name}",
        )
    is_component_eligible = pattern_by_field["unsafe_component_set_count"] == 0
    is_sparse_eligible = (
        pattern_by_field["sparse_prefix_owner_count"] <= options_by_name["max_npi_prefix_override_owners"]
        and pattern_by_field["sparse_prefix_member_count"]
        <= pattern_by_field["sparse_prefix_owner_count"] * options_by_name["npi_prefix_target"]
        and pattern_by_field["sparse_prefix_raw_bytes"] <= options_by_name["max_npi_prefix_override_bytes"]
    )
    is_pattern_eligible = (
        is_component_eligible and is_sparse_eligible and pattern_by_field["inferred_taxonomy_eligible"]
    )
    if (
        pattern_by_field["component_fallback_eligible"] is not is_component_eligible
        or pattern_by_field["sparse_prefix_eligible"] is not is_sparse_eligible
        or pattern_by_field["eligible"] is not is_pattern_eligible
        or pattern_by_field["sparse_prefix_raw_bytes"] != pattern_by_field["sparse_prefix_member_count"] * 4
        or pattern_by_field["sparse_prefix_projection_encoded_bytes"] < pattern_by_field["sparse_prefix_raw_bytes"]
    ):
        raise RuntimeError("V4 adaptive pattern eligibility is inconsistent")


def _adaptive_selected_representation(
    direct_by_field: Mapping[str, Any],
    pattern_by_field: Mapping[str, Any],
) -> str:
    """Choose the least-byte eligible layout with a direct exact tie."""

    if (
        pattern_by_field["eligible"]
        and pattern_by_field["complete_persistent_encoded_bytes"] < direct_by_field["complete_persistent_encoded_bytes"]
    ):
        return "pattern_v1"
    if direct_by_field["eligible"]:
        return "direct_v1"
    if pattern_by_field["eligible"]:
        return "pattern_v1"
    raise RuntimeError("V4 adaptive layout has no eligible representation")


def _validate_adaptive_digest(evidence_by_field: Mapping[str, Any]) -> None:
    """Authenticate a decision against its canonical evidence bytes."""

    decision_digest = evidence_by_field.get("decision_digest")
    if (
        not isinstance(decision_digest, str)
        or re.fullmatch(
            r"[0-9a-f]{64}",
            decision_digest,
        )
        is None
    ):
        raise RuntimeError("V4 adaptive layout decision digest is invalid")
    digest_input_by_field = dict(evidence_by_field)
    digest_input_by_field.pop("decision_digest")
    if decision_digest != _adaptive_layout_evidence_digest(digest_input_by_field):
        raise RuntimeError("V4 adaptive layout decision digest changed")


def validate_v4_adaptive_layout_decision(
    raw: Any,
) -> dict[str, Any]:
    """Validate and return one complete source-independent layout decision."""

    if not isinstance(raw, Mapping):
        raise RuntimeError("V4 adaptive layout decision is not an object")
    evidence_by_field = dict(raw)
    if set(evidence_by_field) != _ADAPTIVE_DECISION_FIELDS:
        raise RuntimeError("V4 adaptive layout decision fields changed")
    if (
        evidence_by_field.get("contract") != PTG2_V4_ADAPTIVE_LAYOUT_DECISION_CONTRACT
        or evidence_by_field.get("cost_contract") != PTG2_V4_ADAPTIVE_LAYOUT_COST_CONTRACT
        or evidence_by_field.get("selection_policy") != PTG2_V4_ADAPTIVE_LAYOUT_SELECTION_POLICY
    ):
        raise RuntimeError("V4 adaptive layout decision contract changed")
    options_by_name = _validated_adaptive_options(evidence_by_field.get("compiler_options"))
    direct_by_field = _validated_adaptive_candidate(
        evidence_by_field.get("direct"),
        candidate_name="direct",
        expected_fields=_ADAPTIVE_DIRECT_FIELDS,
    )
    pattern_by_field = _validated_adaptive_candidate(
        evidence_by_field.get("pattern"),
        candidate_name="pattern",
        expected_fields=_ADAPTIVE_PATTERN_FIELDS,
    )
    _validate_direct_candidate(direct_by_field, options_by_name)
    _validate_pattern_candidate(pattern_by_field, options_by_name)
    expected_representation = _adaptive_selected_representation(
        direct_by_field,
        pattern_by_field,
    )
    selected_encoded_bytes = _strict_nonnegative_int(
        evidence_by_field.get("selected_encoded_bytes"),
        label="adaptive layout selected encoded bytes",
    )
    selected_by_field = pattern_by_field if expected_representation == "pattern_v1" else direct_by_field
    if (
        evidence_by_field.get("selected_representation") != expected_representation
        or selected_encoded_bytes != selected_by_field["complete_persistent_encoded_bytes"]
    ):
        raise RuntimeError("V4 adaptive layout decision changed")
    _validate_adaptive_digest(evidence_by_field)
    return evidence_by_field


def _is_summary_field_enabled(
    summary_by_field: Mapping[str, Any],
    field_name: str,
) -> bool:
    field_value = summary_by_field.get(field_name)
    if not isinstance(field_value, bool):
        raise RuntimeError("V4 adaptive layout compiler eligibility is invalid")
    return field_value


def _summary_candidate_costs(
    summary_by_field: Mapping[str, Any],
    *,
    prefix: str,
) -> dict[str, Any]:
    return {
        "graph_encoded_bytes": summary_by_field.get(f"{prefix}_graph_encoded_bytes"),
        "mapping_persistence_encoded_bytes": summary_by_field.get(f"{prefix}_mapping_persistence_encoded_bytes"),
        "inferred_taxonomy_encoded_bytes": summary_by_field.get(f"{prefix}_inferred_taxonomy_encoded_bytes"),
        "map_payload_encoded_bytes": summary_by_field.get(f"{prefix}_map_payload_encoded_bytes"),
        "map_coordinate_count": summary_by_field.get(f"{prefix}_map_coordinate_count"),
        "map_pack_count": summary_by_field.get(f"{prefix}_map_pack_count"),
        "map_object_kind_count": summary_by_field.get(f"{prefix}_map_object_kind_count"),
        "complete_persistent_encoded_bytes": summary_by_field.get(f"{prefix}_complete_encoded_bytes"),
    }


def _summary_taxonomy_fields(
    summary_by_field: Mapping[str, Any],
    *,
    prefix: str,
    is_eligible: bool,
) -> dict[str, Any]:
    return {
        "inferred_taxonomy_eligible": is_eligible,
        "inferred_taxonomy_rejection_reason": summary_by_field.get(f"{prefix}_inferred_taxonomy_rejection_reason"),
        "inferred_taxonomy_rejection_rule_digest": summary_by_field.get(
            f"{prefix}_inferred_taxonomy_rejection_rule_digest"
        ),
        "inferred_taxonomy_rejection_observed_count": summary_by_field.get(
            f"{prefix}_inferred_taxonomy_rejection_observed_count"
        ),
        "inferred_taxonomy_rejection_cap": summary_by_field.get(f"{prefix}_inferred_taxonomy_rejection_cap"),
    }


def _direct_candidate_from_summary(
    summary_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    is_prefix_eligible = _is_summary_field_enabled(
        summary_by_field,
        "direct_layout_complete_prefix_eligible",
    )
    is_taxonomy_eligible = _is_summary_field_enabled(
        summary_by_field,
        "direct_inferred_taxonomy_eligible",
    )
    return {
        "eligible": is_prefix_eligible and is_taxonomy_eligible,
        "complete_prefix_eligible": is_prefix_eligible,
        "complete_prefix_projection_encoded_bytes": summary_by_field.get(
            "direct_complete_prefix_projection_encoded_bytes"
        ),
        **_summary_candidate_costs(summary_by_field, prefix="direct"),
        **_summary_taxonomy_fields(
            summary_by_field,
            prefix="direct",
            is_eligible=is_taxonomy_eligible,
        ),
    }


def _pattern_candidate_from_summary(
    summary_by_field: Mapping[str, Any],
    observe_by_name: Mapping[str, Any],
) -> dict[str, Any]:
    is_sparse_eligible = _is_summary_field_enabled(
        summary_by_field,
        "pattern_layout_sparse_prefix_eligible",
    )
    is_degree_eligible = _is_summary_field_enabled(
        summary_by_field,
        "pattern_layout_serving_degree_eligible",
    )
    is_taxonomy_eligible = _is_summary_field_enabled(
        summary_by_field,
        "pattern_inferred_taxonomy_eligible",
    )
    unsafe_component_count = _strict_nonnegative_int(
        observe_by_name.get("unsafe_pattern_component_set_count"),
        label="adaptive layout unsafe component count",
    )
    return {
        "eligible": is_degree_eligible and is_taxonomy_eligible,
        "component_fallback_eligible": unsafe_component_count == 0,
        "unsafe_component_set_count": unsafe_component_count,
        "sparse_prefix_eligible": is_sparse_eligible,
        "sparse_prefix_owner_count": summary_by_field.get("pattern_sparse_prefix_owner_count"),
        "sparse_prefix_member_count": summary_by_field.get("pattern_sparse_prefix_member_count"),
        "sparse_prefix_raw_bytes": summary_by_field.get("pattern_sparse_prefix_raw_bytes"),
        "sparse_prefix_projection_encoded_bytes": summary_by_field.get(
            "pattern_sparse_prefix_projection_encoded_bytes"
        ),
        **_summary_candidate_costs(summary_by_field, prefix="pattern"),
        **_summary_taxonomy_fields(
            summary_by_field,
            prefix="pattern",
            is_eligible=is_taxonomy_eligible,
        ),
    }


def _adaptive_options_from_summary(
    summary_by_field: Mapping[str, Any],
    resource_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        **{option_name: summary_by_field.get(option_name) for option_name in PTG2_V4_GRAPH_ENCODING_OPTION_NAMES},
        "max_estimated_model_bytes": resource_by_field.get("max_estimated_model_bytes"),
        "max_factor_edges": resource_by_field.get("max_factor_edges"),
    }


def adaptive_layout_decision(
    summary_by_field: Mapping[str, Any],
) -> dict[str, Any]:
    """Build canonical sealed decision evidence from compiler geometry."""

    observe_by_name = summary_by_field.get("observe")
    if not isinstance(observe_by_name, Mapping):
        raise RuntimeError("V4 adaptive layout compiler diagnostics are invalid")
    resource_by_field = summary_by_field.get("resource_admission")
    if not isinstance(resource_by_field, Mapping):
        raise RuntimeError("V4 adaptive layout resource limits are invalid")
    selected_layout = summary_by_field.get("selected_layout")
    if selected_layout not in {"direct", "pattern"}:
        raise RuntimeError("V4 adaptive layout compiler selection is invalid")
    evidence_by_field = {
        "contract": PTG2_V4_ADAPTIVE_LAYOUT_DECISION_CONTRACT,
        "cost_contract": PTG2_V4_ADAPTIVE_LAYOUT_COST_CONTRACT,
        "selection_policy": PTG2_V4_ADAPTIVE_LAYOUT_SELECTION_POLICY,
        "compiler_options": _adaptive_options_from_summary(
            summary_by_field,
            resource_by_field,
        ),
        "selected_representation": ("pattern_v1" if selected_layout == "pattern" else "direct_v1"),
        "selected_encoded_bytes": summary_by_field.get("selected_encoded_bytes"),
        "direct": _direct_candidate_from_summary(summary_by_field),
        "pattern": _pattern_candidate_from_summary(
            summary_by_field,
            observe_by_name,
        ),
    }
    evidence_by_field["decision_digest"] = _adaptive_layout_evidence_digest(evidence_by_field)
    return validate_v4_adaptive_layout_decision(evidence_by_field)


v4_adaptive_layout_decision_from_summary = adaptive_layout_decision
