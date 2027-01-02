# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Validation of native V4 graph compiler summaries, tax identity contracts, and output artifacts."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from process.ptg_pipeline.graph_v4.adaptive_layout import (
    _is_summary_field_enabled,
    v4_adaptive_layout_decision_from_summary,
)
from process.ptg_pipeline.graph_v4.compat import compiler_override
from process.ptg_pipeline.graph_v4.manifest_builder import (
    _tax_policy_descriptor_sha256,
    _tax_source_ordinal_digest,
)
from process.ptg_pipeline.graph_v4.models import (
    _OUTPUT_FILE_BY_NAME,
    _TAX_IDENTITY_AUTHORITY_CONTRACT,
    _TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT,
    _TAX_IDENTITY_HMAC_CONTRACT,
    _TAX_IDENTITY_NORMALIZATION_CONTRACT,
    _TAX_IDENTITY_PROJECTION_CONTRACT,
    _TAX_POLICY_ID,
    _TAX_SOURCE_ORDINAL_CONTRACT,
    PTG2_V4_GRAPH_CHECKPOINT_NAME,
    PTG2_V4_GRAPH_SCRATCH_OWNER_NAME,
    PTG2_V4_GRAPH_SUMMARY_FORMAT,
    V4GraphCompilationResult,
    V4GraphOutputArtifact,
    _CompilerSummaryExpectation,
    _sha256_file,
    _strict_nonnegative_int,
    _strict_sha256,
)
from process.ptg_pipeline.graph_v4.prefix_diagnostics import (
    _observe_counter,
    _validate_npi_pattern_diagnostics,
    _validate_prefix_diagnostics,
)
from process.ptg_pipeline.graph_v4.progress_and_copy import (
    _count_pg_binary_rows,
    _read_prefix_override_metadata,
    _summary_path,
    _validate_reference_manifest,
)

_SUMMARY_OPTION_NAMES = (
    "max_online_group_keys_per_set",
    "max_online_source_owners_per_set",
    "max_online_source_members_per_set",
    "max_online_source_pages_per_set",
    "max_online_source_bytes_per_set",
    "online_group_npi_batch_size",
    "max_online_group_npi_members_per_set",
    "max_online_group_npi_locator_pages_per_set",
    "max_online_group_npi_member_pages_per_set",
    "max_online_group_npi_bytes_per_set",
    "max_online_group_npi_batches_per_set",
    "provider_expansion_rate_page_rows",
    "max_online_provider_expansion_rate_rows",
    "max_online_provider_expansion_provider_sets",
    "max_online_provider_expansion_graph_batches",
    "npi_prefix_target",
    "max_npi_prefix_override_owners",
    "max_npi_prefix_override_bytes",
    "max_online_inferred_taxonomy_candidates",
    "max_online_candidate_pattern_projection_members",
)
_RESOURCE_ADMISSION_INT_FIELDS = (
    "input_factor_bytes",
    "provider_set_key_map_bytes",
    "factor_edge_count",
    "factor_owner_count",
    "tax_identity_merge_bitmap_upper_bound_bytes",
    "tax_identity_source_ordinal_upper_bound_bytes",
    "tax_identity_projection_upper_bound_bytes",
    "tax_identity_projection_bytes",
    "estimated_peak_bytes",
    "max_estimated_model_bytes",
    "max_factor_edges",
)
_BASE_OUTPUT_ARTIFACT_NAMES = frozenset(
    {
        "graph_blocks",
        "graph_references",
        "provider_groups",
        "provider_components",
        "npi_scope",
        "provider_set_audit_npi",
        "provider_set_npi_prefix_overrides",
        "provider_tax_identities",
        "provider_group_tax_identities",
        "inferred_taxonomy_candidates",
    }
)


@dataclass(frozen=True)
class _ValidatedLayoutBytes:
    selected_layout: str
    direct_bytes: int
    pattern_bytes: int
    selected_bytes: int
    direct_graph_bytes: int
    pattern_graph_bytes: int
    selected_graph_bytes: int
    direct_taxonomy_bytes: int
    pattern_taxonomy_bytes: int


@dataclass(frozen=True)
class _PrefixCanaryKeys:
    worst_provider_set_key: int | None
    worst_online_provider_set_key: int | None
    worst_provider_set_uses_override: bool


def _validate_tax_summary_contract(raw: Mapping[str, Any]) -> str:
    """Validate immutable tax projection contract fields."""

    expected_fields = {
        "contract",
        "token_policy_id",
        "token_policy_descriptor_sha256",
        "normalization_contract",
        "hmac_contract",
        "candidate_prefix_contract",
        "authority_contract",
        "source_ordinal_contract",
        "source_ordinal_map",
        "source_ordinal_map_digest",
        "source_shard_count",
        "source_bitmap_bytes",
        "provider_group_count",
        "tax_identity_count",
        "matched_ein_count",
        "missing_count",
        "malformed_count",
        "unsupported_type_count",
        "content_digest",
    }
    if set(raw) != expected_fields:
        raise RuntimeError("V4 graph compiler tax identity summary shape changed")
    token_policy_id = raw.get("token_policy_id")
    if (
        raw.get("contract") != _TAX_IDENTITY_PROJECTION_CONTRACT
        or not isinstance(token_policy_id, str)
        or len(token_policy_id.encode("ascii", errors="ignore")) != len(token_policy_id)
        or len(token_policy_id.encode("ascii")) > 55
        or _TAX_POLICY_ID.fullmatch(token_policy_id) is None
        or raw.get("normalization_contract") != _TAX_IDENTITY_NORMALIZATION_CONTRACT
        or raw.get("hmac_contract") != _TAX_IDENTITY_HMAC_CONTRACT
        or raw.get("candidate_prefix_contract") != _TAX_IDENTITY_CANDIDATE_PREFIX_CONTRACT
        or raw.get("authority_contract") != _TAX_IDENTITY_AUTHORITY_CONTRACT
        or raw.get("source_ordinal_contract") != _TAX_SOURCE_ORDINAL_CONTRACT
        or raw.get("token_policy_descriptor_sha256") != _tax_policy_descriptor_sha256(token_policy_id)
    ):
        raise RuntimeError("V4 graph compiler tax identity contract changed")
    return token_policy_id


def _validate_tax_source_binding(
    raw: Mapping[str, Any],
    *,
    token_policy_id: str,
    expected: Mapping[str, Any] | None,
) -> None:
    """Validate deterministic source ordinals and optional input binding."""

    source_ordinal_map = raw.get("source_ordinal_map")
    if not isinstance(source_ordinal_map, list) or not source_ordinal_map:
        raise RuntimeError("V4 graph compiler tax identity source map is invalid")
    source_shard_ids: list[str] = []
    for ordinal, entry in enumerate(source_ordinal_map):
        if (
            not isinstance(entry, dict)
            or set(entry) != {"shard_id", "ordinal"}
            or entry.get("ordinal") != ordinal
            or not isinstance(entry.get("shard_id"), str)
            or not entry["shard_id"]
        ):
            raise RuntimeError("V4 graph compiler tax identity source map is invalid")
        source_shard_ids.append(entry["shard_id"])
    if source_shard_ids != sorted(set(source_shard_ids)):
        raise RuntimeError("V4 graph compiler tax identity source map is not canonical")
    source_shard_count = _strict_nonnegative_int(raw.get("source_shard_count"), label="tax source_shard_count")
    source_bitmap_bytes = _strict_nonnegative_int(raw.get("source_bitmap_bytes"), label="tax source_bitmap_bytes")
    if (
        source_shard_count != len(source_shard_ids)
        or source_bitmap_bytes != (source_shard_count + 7) // 8
        or raw.get("source_ordinal_map_digest") != _tax_source_ordinal_digest(source_shard_ids)
    ):
        raise RuntimeError("V4 graph compiler tax identity source binding changed")
    if expected is not None and (
        token_policy_id != expected.get("token_policy_id")
        or tuple(source_shard_ids) != tuple(expected.get("source_shard_ids") or ())
    ):
        raise RuntimeError("V4 graph compiler tax identity input binding changed")


def _validate_tax_summary_counts(raw: Mapping[str, Any]) -> None:
    """Validate state totals and both authenticated summary digests."""

    count_by_name = {
        name: _strict_nonnegative_int(raw.get(name), label=f"tax {name}")
        for name in (
            "provider_group_count",
            "tax_identity_count",
            "matched_ein_count",
            "missing_count",
            "malformed_count",
            "unsupported_type_count",
        )
    }
    if (
        sum(
            count_by_name[name]
            for name in (
                "matched_ein_count",
                "missing_count",
                "malformed_count",
                "unsupported_type_count",
            )
        )
        != count_by_name["provider_group_count"]
        or count_by_name["tax_identity_count"] > count_by_name["matched_ein_count"]
    ):
        raise RuntimeError("V4 graph compiler tax identity counts are inconsistent")
    _strict_sha256(raw.get("source_ordinal_map_digest"), label="tax source map digest")
    _strict_sha256(raw.get("content_digest"), label="tax content digest")


def _validate_tax_identity_summary(
    raw: Any,
    *,
    expected: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Authenticate tax summary shape, contracts, counts, and input binding."""

    if not isinstance(raw, dict):
        raise RuntimeError("V4 graph compiler has invalid tax identity summary")
    token_policy_id = _validate_tax_summary_contract(raw)
    _validate_tax_source_binding(
        raw,
        token_policy_id=token_policy_id,
        expected=expected,
    )
    _validate_tax_summary_counts(raw)
    return dict(raw)


def _normalized_observe_value(name: str, observed_value: Any) -> Any:
    optional_key_fields = {
        "npi_prefix_worst_provider_set_key",
        "npi_prefix_worst_online_provider_set_key",
    }
    digest_fields = {
        "npi_prefix_worst_member_digest",
        "npi_prefix_worst_online_member_digest",
    }
    boolean_fields = {
        "npi_prefix_worst_provider_set_uses_override",
        "npi_prefix_worst_uses_component_fallback",
        "npi_prefix_worst_online_groups_to_target_exact",
        "npi_prefix_worst_online_uses_component_fallback",
    }
    if name in optional_key_fields and observed_value is None:
        return None
    if name in digest_fields:
        return None if observed_value is None else _strict_sha256(observed_value, label=f"observe.{name}")
    if name in boolean_fields:
        if not isinstance(observed_value, bool):
            raise RuntimeError(f"V4 graph compiler has invalid observe.{name}")
        return observed_value
    return _strict_nonnegative_int(observed_value, label=f"observe.{name}")


def _normalize_observe_counters(observe_raw: Any) -> dict[str, Any]:
    if not isinstance(observe_raw, dict):
        raise RuntimeError("V4 graph compiler has invalid observe counters")
    return {name: _normalized_observe_value(name, observed_value) for name, observed_value in observe_raw.items()}


def _validate_packed_map_geometry(
    summary: Mapping[str, Any],
    *,
    layout_name: str,
    mapping_bytes: int,
) -> None:
    geometry_by_field = {
        name: _strict_nonnegative_int(
            summary.get(f"{layout_name}_{name}"),
            label=f"{layout_name} {name.replace('_', ' ')}",
        )
        for name in (
            "map_payload_encoded_bytes",
            "map_coordinate_count",
            "map_pack_count",
            "map_object_kind_count",
        )
    }
    coordinate_count = geometry_by_field["map_coordinate_count"]
    pack_count = geometry_by_field["map_pack_count"]
    object_kind_count = geometry_by_field["map_object_kind_count"]
    if (
        geometry_by_field["map_payload_encoded_bytes"] != coordinate_count * 52 + pack_count * 80
        or geometry_by_field["map_payload_encoded_bytes"] > mapping_bytes
        or bool(coordinate_count) != bool(pack_count)
        or bool(pack_count) != bool(object_kind_count)
        or object_kind_count > pack_count
        or pack_count > coordinate_count
    ):
        raise RuntimeError(f"V4 graph {layout_name} packed-map geometry is inconsistent")


def _validated_layout_bytes(summary: Mapping[str, Any]) -> _ValidatedLayoutBytes:
    selected_layout = summary.get("selected_layout")
    if selected_layout not in {"direct", "pattern"}:
        raise RuntimeError("V4 graph compiler summary has invalid selected_layout")
    direct_bytes = _strict_nonnegative_int(summary.get("direct_complete_encoded_bytes"), label="direct encoded bytes")
    pattern_bytes = _strict_nonnegative_int(
        summary.get("pattern_complete_encoded_bytes"), label="pattern encoded bytes"
    )
    selected_bytes = _strict_nonnegative_int(summary.get("selected_encoded_bytes"), label="selected encoded bytes")
    direct_graph_bytes = _strict_nonnegative_int(
        summary.get("direct_graph_encoded_bytes"), label="direct graph encoded bytes"
    )
    pattern_graph_bytes = _strict_nonnegative_int(
        summary.get("pattern_graph_encoded_bytes"), label="pattern graph encoded bytes"
    )
    direct_mapping_bytes = _strict_nonnegative_int(
        summary.get("direct_mapping_persistence_encoded_bytes"), label="direct mapping persistence encoded bytes"
    )
    pattern_mapping_bytes = _strict_nonnegative_int(
        summary.get("pattern_mapping_persistence_encoded_bytes"), label="pattern mapping persistence encoded bytes"
    )
    direct_taxonomy_bytes = _strict_nonnegative_int(
        summary.get("direct_inferred_taxonomy_encoded_bytes"), label="direct inferred taxonomy encoded bytes"
    )
    pattern_taxonomy_bytes = _strict_nonnegative_int(
        summary.get("pattern_inferred_taxonomy_encoded_bytes"), label="pattern inferred taxonomy encoded bytes"
    )
    for layout_name, mapping_bytes in (("direct", direct_mapping_bytes), ("pattern", pattern_mapping_bytes)):
        _validate_packed_map_geometry(summary, layout_name=layout_name, mapping_bytes=mapping_bytes)
    selected_graph_bytes = _strict_nonnegative_int(
        summary.get("selected_graph_encoded_bytes"), label="selected graph encoded bytes"
    )
    common_bytes = _strict_nonnegative_int(summary.get("common_encoded_bytes"), label="common encoded bytes")
    if (
        direct_bytes != direct_graph_bytes + direct_mapping_bytes + direct_taxonomy_bytes
        or pattern_bytes != pattern_graph_bytes + pattern_mapping_bytes + pattern_taxonomy_bytes
        or common_bytes > min(direct_graph_bytes, pattern_graph_bytes)
    ):
        raise RuntimeError("V4 graph persistent candidate byte counts disagree")
    return _ValidatedLayoutBytes(
        selected_layout=selected_layout,
        direct_bytes=direct_bytes,
        pattern_bytes=pattern_bytes,
        selected_bytes=selected_bytes,
        direct_graph_bytes=direct_graph_bytes,
        pattern_graph_bytes=pattern_graph_bytes,
        selected_graph_bytes=selected_graph_bytes,
        direct_taxonomy_bytes=direct_taxonomy_bytes,
        pattern_taxonomy_bytes=pattern_taxonomy_bytes,
    )


def _validate_summary_options(
    summary: Mapping[str, Any],
    expected_options: Mapping[str, int],
) -> tuple[int, int]:
    max_set_patterns = _strict_nonnegative_int(
        summary.get("max_set_patterns_per_set"), label="max_set_patterns_per_set"
    )
    if max_set_patterns != expected_options.get("max_set_patterns_per_set"):
        raise RuntimeError("V4 graph pattern serving-degree limit changed")
    max_set_components = _strict_nonnegative_int(
        summary.get("max_set_components_per_fallback_set"), label="max_set_components_per_fallback_set"
    )
    if max_set_components != expected_options.get("max_set_components_per_fallback_set"):
        raise RuntimeError("V4 graph component fallback-degree limit changed")
    for option_name in _SUMMARY_OPTION_NAMES:
        observed_option = _strict_nonnegative_int(summary.get(option_name), label=option_name)
        if observed_option != expected_options.get(option_name):
            raise RuntimeError(f"V4 graph compiler option {option_name} changed")
    return max_set_patterns, max_set_components


def _validated_unsafe_component_count(
    observe_by_name: Mapping[str, Any],
    *,
    max_set_patterns: int,
    max_set_components: int,
) -> int:
    maximum_patterns = _observe_counter(observe_by_name, "maximum_patterns_per_set")
    maximum_components = _observe_counter(observe_by_name, "maximum_components_per_set")
    overflow_sets = _observe_counter(observe_by_name, "pattern_overflow_set_count")
    overflow_max_components = _observe_counter(observe_by_name, "maximum_components_per_pattern_overflow_set")
    over_cap_sets = _observe_counter(observe_by_name, "pattern_component_over_cap_set_count")
    over_cap_covered = _observe_counter(observe_by_name, "pattern_component_over_cap_prefix_covered_set_count")
    unsafe_sets = _observe_counter(observe_by_name, "unsafe_pattern_component_set_count")
    if (
        overflow_max_components > maximum_components
        or unsafe_sets > overflow_sets
        or over_cap_sets > overflow_sets
        or over_cap_covered > over_cap_sets
        or unsafe_sets != over_cap_sets - over_cap_covered
        or (
            maximum_patterns <= max_set_patterns
            and (overflow_sets or overflow_max_components or over_cap_sets or over_cap_covered or unsafe_sets)
        )
        or (maximum_patterns > max_set_patterns and not overflow_sets)
        or bool(overflow_sets) != bool(overflow_max_components)
        or (overflow_max_components <= max_set_components and over_cap_sets)
    ):
        raise RuntimeError("V4 graph component fallback diagnostics are inconsistent")
    return unsafe_sets


def _validate_prefix_eligibility(
    summary: Mapping[str, Any],
    observe_by_name: Mapping[str, Any],
    expected_options: Mapping[str, int],
    *,
    selected_layout: str,
) -> tuple[bool, bool]:
    direct_prefix_eligible = summary.get("direct_layout_complete_prefix_eligible")
    if not isinstance(direct_prefix_eligible, bool):
        raise RuntimeError("V4 graph direct prefix eligibility is invalid")
    direct_projection_bytes = _strict_nonnegative_int(
        summary.get("direct_complete_prefix_projection_encoded_bytes"),
        label="direct complete prefix projection encoded bytes",
    )
    is_direct_prefix_expected = direct_projection_bytes <= int(
        expected_options["max_npi_prefix_override_bytes"]
    ) and direct_projection_bytes <= int(expected_options["max_estimated_model_bytes"])
    if direct_prefix_eligible is not is_direct_prefix_expected:
        raise RuntimeError("V4 graph direct prefix eligibility changed")
    sparse_owners = _strict_nonnegative_int(
        summary.get("pattern_sparse_prefix_owner_count"), label="pattern sparse prefix owner count"
    )
    sparse_members = _strict_nonnegative_int(
        summary.get("pattern_sparse_prefix_member_count"), label="pattern sparse prefix member count"
    )
    sparse_raw_bytes = _strict_nonnegative_int(
        summary.get("pattern_sparse_prefix_raw_bytes"), label="pattern sparse prefix raw bytes"
    )
    sparse_projection_bytes = _strict_nonnegative_int(
        summary.get("pattern_sparse_prefix_projection_encoded_bytes"),
        label="pattern sparse prefix projection encoded bytes",
    )
    sparse_prefix_eligible = summary.get("pattern_layout_sparse_prefix_eligible")
    if not isinstance(sparse_prefix_eligible, bool):
        raise RuntimeError("V4 graph sparse prefix eligibility is invalid")
    is_sparse_prefix_expected = sparse_owners <= int(
        expected_options["max_npi_prefix_override_owners"]
    ) and sparse_raw_bytes <= int(expected_options["max_npi_prefix_override_bytes"])
    if (
        sparse_raw_bytes != sparse_members * 4
        or sparse_members > sparse_owners * int(expected_options["npi_prefix_target"])
        or sparse_projection_bytes < sparse_raw_bytes
        or sparse_prefix_eligible is not is_sparse_prefix_expected
        or (
            selected_layout == "pattern"
            and (
                sparse_owners != _observe_counter(observe_by_name, "npi_prefix_override_owner_count")
                or sparse_members != _observe_counter(observe_by_name, "npi_prefix_override_member_count")
                or sparse_raw_bytes != _observe_counter(observe_by_name, "npi_prefix_override_raw_bytes")
            )
        )
    ):
        raise RuntimeError("V4 graph sparse prefix evidence is inconsistent")
    return direct_prefix_eligible, sparse_prefix_eligible


def _validate_layout_choice(
    summary: Mapping[str, Any],
    layout_bytes: _ValidatedLayoutBytes,
    *,
    direct_prefix_eligible: bool,
    is_pattern_serving_eligible: bool,
) -> None:
    if summary.get("pattern_layout_serving_degree_eligible") is not is_pattern_serving_eligible:
        raise RuntimeError("V4 graph pattern serving-degree decision changed")
    is_direct_layout_eligible = direct_prefix_eligible and _is_summary_field_enabled(
        summary, "direct_inferred_taxonomy_eligible"
    )
    is_pattern_layout_eligible = is_pattern_serving_eligible and _is_summary_field_enabled(
        summary, "pattern_inferred_taxonomy_eligible"
    )
    if layout_bytes.pattern_bytes < layout_bytes.direct_bytes and is_pattern_layout_eligible:
        expected_layout = "pattern"
    elif is_direct_layout_eligible:
        expected_layout = "direct"
    elif is_pattern_layout_eligible:
        expected_layout = "pattern"
    else:
        raise RuntimeError("V4 graph has no bounded representation")
    expected_bytes = layout_bytes.pattern_bytes if expected_layout == "pattern" else layout_bytes.direct_bytes
    expected_graph_bytes = (
        layout_bytes.pattern_graph_bytes if expected_layout == "pattern" else layout_bytes.direct_graph_bytes
    )
    if (
        layout_bytes.selected_layout != expected_layout
        or layout_bytes.selected_bytes != expected_bytes
        or layout_bytes.selected_graph_bytes != expected_graph_bytes
    ):
        raise RuntimeError("V4 graph compiler violated adaptive-layout choice")


def _validated_resource_admission(
    summary: Mapping[str, Any],
    expectation: _CompilerSummaryExpectation,
) -> dict[str, Any]:
    resource_raw = summary.get("resource_admission")
    if not isinstance(resource_raw, dict):
        raise RuntimeError("V4 graph compiler has invalid resource admission summary")
    admission_by_name = dict(resource_raw)
    for field_name in _RESOURCE_ADMISSION_INT_FIELDS:
        admission_by_name[field_name] = _strict_nonnegative_int(
            resource_raw.get(field_name), label=f"resource_admission.{field_name}"
        )
    if admission_by_name["input_factor_bytes"] != expectation.input_bytes:
        raise RuntimeError("V4 graph resource input byte count changed")
    if admission_by_name["factor_edge_count"] != expectation.factor_edges:
        raise RuntimeError("V4 graph resource factor edge count changed")
    if admission_by_name["factor_owner_count"] != expectation.factor_owners:
        raise RuntimeError("V4 graph resource factor owner count changed")
    expected_tax = expectation.tax_identity
    if (
        expected_tax is None
        or admission_by_name["tax_identity_merge_bitmap_upper_bound_bytes"]
        != expected_tax["merge_bitmap_upper_bound_bytes"]
    ):
        raise RuntimeError("V4 graph tax identity merge bitmap admission changed")
    if (
        admission_by_name["tax_identity_source_ordinal_upper_bound_bytes"]
        != expected_tax["source_ordinal_upper_bound_bytes"]
    ):
        raise RuntimeError("V4 graph tax identity source ordinal admission changed")
    if admission_by_name["tax_identity_projection_upper_bound_bytes"] != expected_tax["projection_upper_bound_bytes"]:
        raise RuntimeError("V4 graph tax identity projection admission changed")
    if admission_by_name["max_estimated_model_bytes"] != expectation.options.get("max_estimated_model_bytes"):
        raise RuntimeError("V4 graph resource model byte limit changed")
    if admission_by_name["max_factor_edges"] != expectation.options.get("max_factor_edges"):
        raise RuntimeError("V4 graph resource factor edge limit changed")
    if not isinstance(resource_raw.get("formula"), str):
        raise RuntimeError("V4 graph resource admission formula is missing")
    return admission_by_name


def _validated_relations(
    relations_raw: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    relation_by_name: dict[str, dict[str, Any]] = {}
    for raw_relation in relations_raw:
        relation = raw_relation.get("relation")
        if not isinstance(relation, str) or not relation or relation in relation_by_name:
            raise RuntimeError("V4 graph compiler has invalid relation identity")
        owner_base = _strict_nonnegative_int(raw_relation.get("owner_base"), label=f"{relation} owner_base")
        owner_count = _strict_nonnegative_int(raw_relation.get("owner_count"), label=f"{relation} owner_count")
        logical_members = _strict_nonnegative_int(
            raw_relation.get("logical_member_count"), label=f"{relation} logical_member_count"
        )
        vector_members = _strict_nonnegative_int(
            raw_relation.get("vector_member_count"), label=f"{relation} vector_member_count"
        )
        member_width = _strict_nonnegative_int(raw_relation.get("member_width"), label=f"{relation} member_width")
        raw_vector_bytes = _strict_nonnegative_int(
            raw_relation.get("raw_vector_bytes"), label=f"{relation} raw_vector_bytes"
        )
        if (
            owner_base + owner_count > 0x1_0000_0000
            or vector_members > logical_members
            or member_width != 4
            or raw_vector_bytes != vector_members * member_width
        ):
            raise RuntimeError("V4 graph compiler relation counts are inconsistent")
        relation_by_name[relation] = dict(raw_relation)
    return relations_raw, relation_by_name


def _validated_heavy_bitmaps(
    heavy_bitmaps_raw: list[dict[str, Any]],
    relation_by_name: Mapping[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], set[tuple[str, int]]]:
    replaced_by_relation = {relation: 0 for relation in relation_by_name}
    observed_heavy_owners: set[tuple[str, int]] = set()
    for raw_bitmap in heavy_bitmaps_raw:
        relation = raw_bitmap.get("relation")
        if not isinstance(relation, str) or relation not in relation_by_name:
            raise RuntimeError("V4 graph compiler bitmap has an invalid relation")
        owner_key = _strict_nonnegative_int(raw_bitmap.get("owner_key"), label="bitmap owner_key")
        member_count = _strict_nonnegative_int(raw_bitmap.get("member_count"), label="bitmap member_count")
        relation_summary = relation_by_name[relation]
        owner_base = int(relation_summary["owner_base"])
        owner_count = int(relation_summary["owner_count"])
        owner_identity = (relation, owner_key)
        if (
            owner_identity in observed_heavy_owners
            or not owner_base <= owner_key < owner_base + owner_count
            or member_count <= 0
        ):
            raise RuntimeError("V4 graph compiler bitmap owner is inconsistent")
        observed_heavy_owners.add(owner_identity)
        replaced_by_relation[relation] += member_count
    for relation, raw_relation in relation_by_name.items():
        if replaced_by_relation[relation] != int(raw_relation["logical_member_count"]) - int(
            raw_relation["vector_member_count"]
        ):
            raise RuntimeError("V4 graph compiler logical/vector counts disagree with bitmap owners")
    return heavy_bitmaps_raw, observed_heavy_owners


def _validate_override_relation(
    relation_by_name: Mapping[str, dict[str, Any]],
    observed_heavy_owners: set[tuple[str, int]],
    observe_by_name: Mapping[str, Any],
    *,
    canary_keys: _PrefixCanaryKeys,
) -> None:
    override_relation = relation_by_name.get("set_npi_prefix_override")
    set_component_relation = relation_by_name.get("set_components")
    if override_relation is None or set_component_relation is None:
        raise RuntimeError("V4 graph compiler omitted NPI-prefix relation geometry")
    override_owner_base = int(override_relation["owner_base"])
    override_owner_count = int(override_relation["owner_count"])
    override_limit = override_owner_base + override_owner_count
    if (
        override_owner_base != int(set_component_relation["owner_base"])
        or override_owner_count != _observe_counter(observe_by_name, "provider_set_count")
        or int(override_relation["logical_member_count"])
        != _observe_counter(observe_by_name, "npi_prefix_override_member_count")
        or int(override_relation["vector_member_count"]) != int(override_relation["logical_member_count"])
        or any(relation == "set_npi_prefix_override" for relation, _owner_key in observed_heavy_owners)
        or (
            canary_keys.worst_provider_set_key is not None
            and not override_owner_base <= canary_keys.worst_provider_set_key < override_limit
        )
        or (
            canary_keys.worst_online_provider_set_key is not None
            and not override_owner_base <= canary_keys.worst_online_provider_set_key < override_limit
        )
    ):
        raise RuntimeError("V4 graph NPI-prefix relation geometry is inconsistent")


def _validate_block_counts(
    relations: list[dict[str, Any]],
    heavy_bitmaps: list[dict[str, Any]],
    *,
    block_count: int,
) -> None:
    relation_blocks = sum(
        _strict_nonnegative_int(relation_summary.get("member_block_count"), label="member blocks")
        + _strict_nonnegative_int(relation_summary.get("locator_block_count"), label="locator blocks")
        for relation_summary in relations
    )
    bitmap_blocks = sum(
        _strict_nonnegative_int(bitmap_summary.get("block_count"), label="bitmap blocks")
        for bitmap_summary in heavy_bitmaps
    )
    if relation_blocks + bitmap_blocks != block_count:
        raise RuntimeError("V4 graph compiler block counts disagree")


def _validated_output_paths(
    summary: Mapping[str, Any],
    output_directory: Path,
    *,
    selected_layout: str,
) -> tuple[dict[str, Path], Path | None]:
    expected_path_by_field = {
        "block_copy_path": output_directory / "v4-graph-blocks.copy",
        "reference_manifest_path": output_directory / "v4-graph-references.jsonl",
        "group_copy_path": output_directory / "v4-provider-groups.copy",
        "component_copy_path": output_directory / "v4-provider-components.copy",
        "npi_copy_path": output_directory / "v4-npi-scope.copy",
        "provider_set_audit_npi_copy_path": output_directory / "v4-provider-set-audit-npi.copy",
        "provider_set_npi_prefix_override_copy_path": output_directory / "v4-provider-set-npi-prefix-overrides.copy",
        "provider_tax_identity_copy_path": output_directory / "v4-provider-tax-identities.copy",
        "provider_group_tax_identity_copy_path": output_directory / "v4-provider-group-tax-identities.copy",
        "inferred_taxonomy_copy_path": output_directory / "v4-inferred-taxonomy-candidates.copy",
        "summary_path": output_directory / "v4-summary.json",
    }
    path_by_field = {
        field: _summary_path(summary, field, expected) for field, expected in expected_path_by_field.items()
    }
    raw_pattern_path = summary.get("pattern_copy_path")
    if selected_layout == "pattern":
        return path_by_field, _summary_path(summary, "pattern_copy_path", output_directory / "v4-patterns.copy")
    if raw_pattern_path is not None:
        raise RuntimeError("V4 direct layout unexpectedly published a pattern dictionary")
    return path_by_field, None


def _validated_output_artifacts(
    summary: Mapping[str, Any],
    output_directory: Path,
    *,
    selected_layout: str,
) -> list[V4GraphOutputArtifact]:
    artifacts_raw = summary.get("output_artifacts")
    if not isinstance(artifacts_raw, list):
        raise RuntimeError("V4 graph compiler has invalid output artifacts")
    output_artifacts: list[V4GraphOutputArtifact] = []
    observed_names: set[str] = set()
    for raw_artifact in artifacts_raw:
        if not isinstance(raw_artifact, dict):
            raise RuntimeError("V4 graph compiler output artifact is invalid")
        name = raw_artifact.get("name")
        if not isinstance(name, str) or name not in _OUTPUT_FILE_BY_NAME or name in observed_names:
            raise RuntimeError("V4 graph compiler output artifact has invalid name")
        observed_names.add(name)
        filename, field_count = _OUTPUT_FILE_BY_NAME[name]
        path = _summary_path(raw_artifact, "path", output_directory / filename)
        byte_count = _strict_nonnegative_int(raw_artifact.get("byte_count"), label="output bytes")
        row_count = _strict_nonnegative_int(raw_artifact.get("row_count"), label="output rows")
        digest = _strict_sha256(raw_artifact.get("sha256"), label="output sha256")
        if path.stat().st_size != byte_count or _sha256_file(path) != digest:
            raise RuntimeError(f"V4 graph compiler output authentication failed: {path}")
        if field_count is not None:
            nullable_indices = (
                frozenset({2})
                if name == "provider_group_tax_identities"
                else (frozenset({8, 9}) if name == "inferred_taxonomy_candidates" else frozenset())
            )
            observed_rows = _count_pg_binary_rows(
                path,
                expected_field_count=field_count,
                validate_shared_version=name == "graph_blocks",
                nullable_field_indices=nullable_indices,
            )
            if observed_rows != row_count:
                raise RuntimeError(f"V4 graph compiler COPY row count changed: {path}")
        output_artifacts.append(V4GraphOutputArtifact(name, path, byte_count, digest, row_count))
    expected_names = set(_BASE_OUTPUT_ARTIFACT_NAMES)
    if selected_layout == "pattern":
        expected_names.add("patterns")
    if observed_names != expected_names:
        raise RuntimeError("V4 graph compiler output artifact set is incomplete")
    return output_artifacts


def _validate_output_row_counts(
    artifact_by_name: Mapping[str, V4GraphOutputArtifact],
    observe_by_name: Mapping[str, Any],
    tax_identity_by_name: Mapping[str, Any],
    *,
    block_count: int,
    taxonomy_rule_count: int | None,
    reference_manifest_path: Path,
) -> None:
    if taxonomy_rule_count is not None and artifact_by_name["inferred_taxonomy_candidates"].row_count != int(
        taxonomy_rule_count
    ):
        raise RuntimeError("V4 graph inferred-taxonomy candidate rule count changed")
    if artifact_by_name["graph_blocks"].row_count != block_count:
        raise RuntimeError("V4 graph block row count disagrees with summary")
    if artifact_by_name["graph_references"].row_count != block_count:
        raise RuntimeError("V4 graph reference row count disagrees with summary")
    _validate_reference_manifest(reference_manifest_path, block_count)
    expected_dictionary_rows = {
        "provider_groups": observe_by_name.get("group_count"),
        "provider_components": observe_by_name.get("component_count"),
        "npi_scope": observe_by_name.get("npi_count"),
        "provider_set_audit_npi": observe_by_name.get("provider_set_audit_npi_count"),
        "provider_set_npi_prefix_overrides": observe_by_name.get("npi_prefix_override_owner_count"),
        "provider_tax_identities": tax_identity_by_name.get("tax_identity_count"),
        "provider_group_tax_identities": tax_identity_by_name.get("provider_group_count"),
        "inferred_taxonomy_candidates": None,
        "patterns": observe_by_name.get("pattern_count"),
    }
    if tax_identity_by_name["provider_group_count"] != observe_by_name.get("group_count"):
        raise RuntimeError("V4 graph provider tax identity group count disagrees with graph")
    for name, expected_rows in expected_dictionary_rows.items():
        if expected_rows is not None and name in artifact_by_name and artifact_by_name[name].row_count != expected_rows:
            raise RuntimeError(f"V4 graph {name} row count disagrees with observe counters")


def _validate_prefix_override_file(
    override_path: Path,
    observe_by_name: Mapping[str, Any],
    *,
    prefix_target: int,
    canary_keys: _PrefixCanaryKeys,
) -> None:
    prefix_metadata = _read_prefix_override_metadata(override_path, prefix_target=prefix_target)
    worst_key = canary_keys.worst_provider_set_key
    online_key = canary_keys.worst_online_provider_set_key
    if (
        len(prefix_metadata) != _observe_counter(observe_by_name, "npi_prefix_override_owner_count")
        or (worst_key is not None and (worst_key in prefix_metadata) != canary_keys.worst_provider_set_uses_override)
        or (
            worst_key is not None
            and canary_keys.worst_provider_set_uses_override
            and prefix_metadata.get(worst_key)
            != (
                _observe_counter(observe_by_name, "npi_prefix_worst_member_count"),
                bytes.fromhex(str(observe_by_name["npi_prefix_worst_member_digest"])),
            )
        )
        or (online_key is not None and online_key in prefix_metadata)
    ):
        raise RuntimeError("V4 graph prefix metadata disagrees with diagnostics")


def _validate_output_directory_files(
    output_directory: Path,
    output_artifacts: list[V4GraphOutputArtifact],
    layout_bytes: _ValidatedLayoutBytes,
    *,
    allow_checkpoint: bool,
) -> None:
    database_bytes = sum(artifact.byte_count for artifact in output_artifacts if artifact.name != "graph_references")
    selected_taxonomy_bytes = (
        layout_bytes.pattern_taxonomy_bytes
        if layout_bytes.selected_layout == "pattern"
        else layout_bytes.direct_taxonomy_bytes
    )
    if database_bytes != layout_bytes.selected_graph_bytes + selected_taxonomy_bytes:
        raise RuntimeError("V4 graph compiler selected graph bytes disagree with outputs")
    expected_file_names = {artifact.path.name for artifact in output_artifacts} | {
        "v4-summary.json",
        PTG2_V4_GRAPH_SCRATCH_OWNER_NAME,
    }
    if allow_checkpoint:
        expected_file_names.add(PTG2_V4_GRAPH_CHECKPOINT_NAME)
    if {path.name for path in output_directory.iterdir()} != expected_file_names:
        raise RuntimeError("V4 graph compiler output directory has unexpected files")


def _build_compilation_result(
    summary: dict[str, Any],
    *,
    output_directory: Path,
    path_by_field: Mapping[str, Path],
    pattern_copy_path: Path | None,
    layout_bytes: _ValidatedLayoutBytes,
    block_count: int,
    validated_bundles: tuple[
        list[dict[str, Any]], list[dict[str, Any]], dict[str, Any], list[V4GraphOutputArtifact], dict[str, Any]
    ],
) -> V4GraphCompilationResult:
    relations, heavy_bitmaps, observe_by_name, output_artifacts, resource_admission_by_name = validated_bundles
    return V4GraphCompilationResult(
        scratch_directory=output_directory,
        summary_path=path_by_field["summary_path"],
        block_copy_path=path_by_field["block_copy_path"],
        reference_manifest_path=path_by_field["reference_manifest_path"],
        group_copy_path=path_by_field["group_copy_path"],
        component_copy_path=path_by_field["component_copy_path"],
        npi_copy_path=path_by_field["npi_copy_path"],
        provider_set_audit_npi_copy_path=path_by_field["provider_set_audit_npi_copy_path"],
        provider_set_npi_prefix_override_copy_path=path_by_field["provider_set_npi_prefix_override_copy_path"],
        provider_tax_identity_copy_path=path_by_field["provider_tax_identity_copy_path"],
        provider_group_tax_identity_copy_path=path_by_field["provider_group_tax_identity_copy_path"],
        pattern_copy_path=pattern_copy_path,
        inferred_taxonomy_copy_path=path_by_field["inferred_taxonomy_copy_path"],
        selected_layout=layout_bytes.selected_layout,
        direct_complete_encoded_bytes=layout_bytes.direct_bytes,
        pattern_complete_encoded_bytes=layout_bytes.pattern_bytes,
        selected_encoded_bytes=layout_bytes.selected_bytes,
        block_count=block_count,
        relation_summaries=tuple(relations),
        heavy_bitmaps=tuple(heavy_bitmaps),
        observe=observe_by_name,
        output_artifacts=tuple(output_artifacts),
        resource_admission=resource_admission_by_name,
        checkpoint_reused=False,
        summary=summary,
    )


def _validated_summary_geometry(
    summary: dict[str, Any],
    layout_bytes: _ValidatedLayoutBytes,
    expectation: _CompilerSummaryExpectation,
) -> tuple[dict[str, Any], dict[str, Any], _PrefixCanaryKeys, dict[str, Any]]:
    observe_by_name = _normalize_observe_counters(summary.get("observe"))
    tax_identity_by_name = _validate_tax_identity_summary(
        summary.get("tax_identity"), expected=expectation.tax_identity
    )
    max_set_patterns, max_set_components = _validate_summary_options(summary, expectation.options)
    unsafe_component_count = _validated_unsafe_component_count(
        observe_by_name, max_set_patterns=max_set_patterns, max_set_components=max_set_components
    )
    canary_keys = _PrefixCanaryKeys(
        *_validate_prefix_diagnostics(
            observe_by_name, expectation.options, complete_direct_coverage=layout_bytes.selected_layout == "direct"
        )
    )
    _validate_npi_pattern_diagnostics(observe_by_name)
    direct_prefix_eligible, sparse_prefix_eligible = _validate_prefix_eligibility(
        summary, observe_by_name, expectation.options, selected_layout=layout_bytes.selected_layout
    )
    _validate_layout_choice(
        summary,
        layout_bytes,
        direct_prefix_eligible=direct_prefix_eligible,
        is_pattern_serving_eligible=(unsafe_component_count == 0 and sparse_prefix_eligible),
    )
    resource_admission_by_name = _validated_resource_admission(summary, expectation)
    compiler_override("v4_adaptive_layout_decision_from_summary", v4_adaptive_layout_decision_from_summary)(summary)
    return observe_by_name, tax_identity_by_name, canary_keys, resource_admission_by_name


def _validated_relation_and_bitmap_summaries(
    summary: Mapping[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], list[dict[str, Any]], set[tuple[str, int]]]:
    relations_raw = summary.get("relation_summaries")
    heavy_bitmaps_raw = summary.get("heavy_bitmaps")
    if not isinstance(relations_raw, list) or not all(isinstance(item, dict) for item in relations_raw):
        raise RuntimeError("V4 graph compiler has invalid relation summaries")
    if not isinstance(heavy_bitmaps_raw, list) or not all(isinstance(item, dict) for item in heavy_bitmaps_raw):
        raise RuntimeError("V4 graph compiler has invalid heavy bitmap summaries")
    relations, relation_by_name = _validated_relations(relations_raw)
    heavy_bitmaps, observed_heavy_owners = _validated_heavy_bitmaps(heavy_bitmaps_raw, relation_by_name)
    return relations, relation_by_name, heavy_bitmaps, observed_heavy_owners


def _validate_compiler_summary(
    summary: Any,
    *,
    output_directory: Path,
    expectation: _CompilerSummaryExpectation,
    allow_checkpoint: bool = False,
) -> V4GraphCompilationResult:
    """Authenticate compiler geometry, outputs, and admission evidence."""

    if not isinstance(summary, dict):
        raise RuntimeError("V4 graph compiler summary is not an object")
    if summary.get("format") != PTG2_V4_GRAPH_SUMMARY_FORMAT:
        raise RuntimeError("V4 graph compiler summary has incompatible format")
    layout_bytes = _validated_layout_bytes(summary)
    if _strict_nonnegative_int(summary.get("input_byte_count"), label="input_byte_count") != expectation.input_bytes:
        raise RuntimeError("V4 graph compiler input byte count changed")
    _strict_sha256(summary.get("input_sha256"), label="input digest")
    block_count = _strict_nonnegative_int(summary.get("block_count"), label="block_count")
    observe_by_name, tax_identity_by_name, canary_keys, resource_admission_by_name = _validated_summary_geometry(
        summary, layout_bytes, expectation
    )
    relations, relation_by_name, heavy_bitmaps, observed_heavy_owners = _validated_relation_and_bitmap_summaries(
        summary
    )
    _validate_override_relation(relation_by_name, observed_heavy_owners, observe_by_name, canary_keys=canary_keys)
    _validate_block_counts(relations, heavy_bitmaps, block_count=block_count)
    path_by_field, pattern_copy_path = _validated_output_paths(
        summary, output_directory, selected_layout=layout_bytes.selected_layout
    )
    output_artifacts = _validated_output_artifacts(
        summary, output_directory, selected_layout=layout_bytes.selected_layout
    )
    _validate_output_row_counts(
        {artifact.name: artifact for artifact in output_artifacts},
        observe_by_name,
        tax_identity_by_name,
        block_count=block_count,
        taxonomy_rule_count=expectation.taxonomy_rule_count,
        reference_manifest_path=path_by_field["reference_manifest_path"],
    )
    _validate_prefix_override_file(
        path_by_field["provider_set_npi_prefix_override_copy_path"],
        observe_by_name,
        prefix_target=int(expectation.options["npi_prefix_target"]),
        canary_keys=canary_keys,
    )
    _validate_output_directory_files(
        output_directory, output_artifacts, layout_bytes, allow_checkpoint=allow_checkpoint
    )
    return _build_compilation_result(
        summary,
        output_directory=output_directory,
        path_by_field=path_by_field,
        pattern_copy_path=pattern_copy_path,
        layout_bytes=layout_bytes,
        block_count=block_count,
        validated_bundles=(relations, heavy_bitmaps, observe_by_name, output_artifacts, resource_admission_by_name),
    )
