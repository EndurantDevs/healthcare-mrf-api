# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile serving generation refs, source vectors, and lineage decoding."""

from __future__ import annotations

import datetime
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import asdict
from typing import Any

from db.models import (
    ProviderDirectoryProfileBuildCheckpoint,
    ProviderDirectoryProfileDeltaReceipt,
    ProviderDirectoryProfileServingGeneration,
    db,
)
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_desired_snapshot as profile_snapshot
from process.importers.provider_directory.capacity.batch_plan import _provider_directory_profile_build_plan
from process.importers.provider_directory.capacity.catalog import _provider_directory_profile_stage_layout
from process.importers.provider_directory.capacity.geometry import (
    _profile_build_target_coordinates,
    _provider_directory_profile_capacity_geometry_identity,
    _provider_directory_profile_checkpoint_array,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence,
    ProviderDirectoryArtifactBuildStale,
    _identity_hash,
    _ProviderDirectoryProfileBuild,
    _ProviderDirectoryProfileServingState,
    _ProviderDirectoryProfileSourceContext,
)
from process.provider_directory_profile_selection_snapshot import _source_context_digest

__all__ = (
    "_is_canonical_profile_as_of",
    "_is_checkpoint_core_lineage_matching",
    "_is_checkpoint_source_lineage_matching",
    "_is_profile_build_checkpoint_lineage_matching",
    "_is_profile_build_stage_set_matching",
    "_is_profile_checkpoint_geometry_matching",
    "_is_profile_serving_lineage_valid",
    "_is_profile_serving_numeric_valid",
    "_is_profile_stage_pair_matching",
    "_profile_build_checkpoint_map",
    "_profile_context_vector_from_json",
    "_profile_context_vector_hash",
    "_profile_context_vector_json",
    "_profile_serving_numeric_values",
    "_profile_serving_state_from_row",
    "_profile_serving_text_values",
    "_profile_serving_vectors",
    "_profile_source_vector_from_json",
    "_provider_directory_profile_adopted_plan_hash",
    "_provider_directory_profile_checkpoint_ref",
    "_provider_directory_profile_delta_receipt_ref",
    "_provider_directory_profile_serving_generation_ref",
    "_provider_directory_profile_serving_state",
    "_provider_directory_profile_source_context_vector",
    "_provider_directory_profile_source_vector",
    "_provider_directory_profile_source_vector_hash",
    "_provider_directory_profile_source_vector_json",
)


def _provider_directory_profile_checkpoint_ref(schema: str) -> str:
    checkpoint_model = monolith_override(
        "ProviderDirectoryProfileBuildCheckpoint",
        ProviderDirectoryProfileBuildCheckpoint,
    )
    return monolith_attr("_unscoped_qt")(schema, checkpoint_model.__tablename__)


def _provider_directory_profile_serving_generation_ref(
    schema: str,
) -> str:
    serving_model = monolith_override(
        "ProviderDirectoryProfileServingGeneration",
        ProviderDirectoryProfileServingGeneration,
    )
    return monolith_attr("_unscoped_qt")(schema, serving_model.__tablename__)


def _provider_directory_profile_delta_receipt_ref(schema: str) -> str:
    receipt_model = monolith_override(
        "ProviderDirectoryProfileDeltaReceipt",
        ProviderDirectoryProfileDeltaReceipt,
    )
    return monolith_attr("_unscoped_qt")(schema, receipt_model.__tablename__)


def _provider_directory_profile_source_vector(
    pairs: Iterable[tuple[str, str]],
) -> tuple[tuple[str, str], ...]:
    normalized_pairs = tuple(
        sorted(
            (
                str(source_id),
                str(dataset_id),
            )
            for source_id, dataset_id in pairs
        )
    )
    if any(not source_id or not dataset_id for source_id, dataset_id in normalized_pairs) or len(
        {source_id for source_id, _ in normalized_pairs}
    ) != len(normalized_pairs):
        raise RuntimeError("provider_directory_profile_source_vector_invalid")
    return normalized_pairs


def _provider_directory_profile_source_vector_hash(
    source_vector: tuple[tuple[str, str], ...],
) -> str:
    return monolith_override("_identity_hash", _identity_hash)(
        {
            "contract": "provider-directory-profile-source-vector-v1",
            "pairs": [
                {
                    "source_id": source_id,
                    "dataset_id": dataset_id,
                }
                for source_id, dataset_id in source_vector
            ],
        }
    )


def _provider_directory_profile_source_vector_json(
    source_vector: tuple[tuple[str, str], ...],
) -> list[dict[str, str]]:
    return [
        {
            "source_id": source_id,
            "dataset_id": dataset_id,
        }
        for source_id, dataset_id in source_vector
    ]


def _provider_directory_profile_source_context_vector(
    source_contexts: Iterable[_ProviderDirectoryProfileSourceContext],
) -> tuple[tuple[str, str], ...]:
    """Hash each emitted source context independently for delta selection."""

    pairs = tuple(
        sorted(
            (
                source_context.source_id,
                monolith_override("_source_context_digest", _source_context_digest)(
                    [monolith_override("asdict", asdict)(source_context)]
                ),
            )
            for source_context in source_contexts
        )
    )
    if (
        any(not source_id for source_id, _digest in pairs)
        or len({source_id for source_id, _digest in pairs}) != len(pairs)
        or any(monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", digest) is None for _source_id, digest in pairs)
    ):
        raise RuntimeError("provider_directory_profile_source_context_vector_invalid")
    return pairs


def _profile_context_vector_hash(
    source_context_vector: tuple[tuple[str, str], ...],
) -> str:
    return monolith_override("_identity_hash", _identity_hash)(
        {
            "contract": ("provider-directory-profile-source-context-vector-v1"),
            "pairs": [
                {
                    "source_id": source_id,
                    "context_digest": context_digest,
                }
                for source_id, context_digest in source_context_vector
            ],
        }
    )


def _profile_context_vector_json(
    source_context_vector: tuple[tuple[str, str], ...],
) -> list[dict[str, str]]:
    return [
        {
            "source_id": source_id,
            "context_digest": context_digest,
        }
        for source_id, context_digest in source_context_vector
    ]


def _profile_context_vector_from_json(
    raw_value: Any,
) -> tuple[tuple[str, str], ...]:
    if isinstance(raw_value, str):
        raw_value = monolith_override("json", json).loads(raw_value)
    if not isinstance(raw_value, list):
        raise RuntimeError("provider_directory_profile_source_context_vector_invalid")
    contexts: list[tuple[str, str]] = []
    for context_map in raw_value:
        if not isinstance(context_map, Mapping) or set(context_map) != {
            "source_id",
            "context_digest",
        }:
            raise RuntimeError("provider_directory_profile_source_context_vector_invalid")
        source_id = monolith_attr("_clean_text")(context_map.get("source_id"))
        context_digest = monolith_attr("_clean_text")(context_map.get("context_digest"))
        if (
            source_id is None
            or context_digest is None
            or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", context_digest) is None
        ):
            raise RuntimeError("provider_directory_profile_source_context_vector_invalid")
        contexts.append((source_id, context_digest))
    normalized_contexts = tuple(sorted(contexts))
    if len({source_id for source_id, _digest in normalized_contexts}) != len(normalized_contexts):
        raise RuntimeError("provider_directory_profile_source_context_vector_invalid")
    return normalized_contexts


def _profile_source_vector_from_json(
    raw_value: Any,
) -> tuple[tuple[str, str], ...]:
    if isinstance(raw_value, str):
        raw_value = monolith_override("json", json).loads(raw_value)
    if not isinstance(raw_value, list):
        raise RuntimeError("provider_directory_profile_source_vector_invalid")
    pairs: list[tuple[str, str]] = []
    for pair_map in raw_value:
        if not isinstance(pair_map, Mapping) or set(pair_map) != {
            "source_id",
            "dataset_id",
        }:
            raise RuntimeError("provider_directory_profile_source_vector_invalid")
        source_id = monolith_attr("_clean_text")(pair_map.get("source_id"))
        dataset_id = monolith_attr("_clean_text")(pair_map.get("dataset_id"))
        if source_id is None or dataset_id is None:
            raise RuntimeError("provider_directory_profile_source_vector_invalid")
        pairs.append((source_id, dataset_id))
    return monolith_override("_provider_directory_profile_source_vector", _provider_directory_profile_source_vector)(
        pairs
    )


def _profile_serving_text_values(
    serving_map: Mapping[str, Any],
) -> dict[str, str | None]:
    """Normalize all textual serving-generation fields."""
    return {
        field_name: monolith_attr("_clean_text")(serving_map.get(field_name))
        for field_name in (
            "status",
            "operation",
            "source_vector_hash",
            "source_context_vector_hash",
            "executable_plan_hash",
            "generation_id",
            "selection_proof_id",
            "profile_strategy_version",
            "profile_as_of",
        )
    }


def _profile_serving_vectors(
    serving_map: Mapping[str, Any],
) -> dict[str, tuple[tuple[str, str], ...]]:
    """Decode the signed source and source-context vectors."""
    return {
        "source_vector": (
            monolith_attr("_provider_directory_profile_source_vector_from_json")(serving_map.get("source_vector_json"))
        ),
        "source_context_vector": (
            monolith_attr("_provider_directory_profile_source_context_vector_from_json")(
                serving_map.get("source_context_vector_json")
            )
        ),
    }


def _is_canonical_profile_as_of(profile_as_of: str | None) -> bool:
    """Return whether a Profile as-of value is canonical ISO date text."""
    try:
        parsed_profile_as_of = (
            monolith_override("datetime", datetime).date.fromisoformat(profile_as_of)
            if profile_as_of is not None
            else None
        )
    except ValueError:
        parsed_profile_as_of = None
    return bool(parsed_profile_as_of is not None and parsed_profile_as_of.isoformat() == profile_as_of)


def _is_profile_serving_lineage_valid(
    text_values: Mapping[str, str | None],
    vectors: Mapping[str, tuple[tuple[str, str], ...]],
    published_at: Any,
) -> bool:
    """Return whether serving lineage fields form one canonical identity."""
    source_vector = vectors["source_vector"]
    source_context_vector = vectors["source_context_vector"]
    return not (
        (text_values["status"], text_values["operation"]) not in {("published", "publish"), ("purged", "purge")}
        or text_values["generation_id"] is None
        or monolith_override("re", re).fullmatch(
            r"pdprofile_[0-9a-f]{32}",
            text_values["generation_id"] or "",
        )
        is None
        or monolith_override("re", re).fullmatch(
            r"[0-9a-f]{64}",
            text_values["selection_proof_id"] or "",
        )
        is None
        or text_values["source_vector_hash"]
        != monolith_override(
            "_provider_directory_profile_source_vector_hash", _provider_directory_profile_source_vector_hash
        )(source_vector)
        or text_values["source_context_vector_hash"]
        != monolith_attr("_provider_directory_profile_source_context_vector_hash")(source_context_vector)
        or {source_id for source_id, _dataset_id in source_vector}
        != {source_id for source_id, _context_digest in source_context_vector}
        or monolith_override("re", re).fullmatch(
            r"[0-9a-f]{64}",
            text_values["executable_plan_hash"] or "",
        )
        is None
        or text_values["profile_strategy_version"] is None
        or not monolith_override("_is_canonical_profile_as_of", _is_canonical_profile_as_of)(
            text_values["profile_as_of"]
        )
        or published_at is None
    )


def _profile_serving_numeric_values(
    serving_map: Mapping[str, Any],
) -> dict[str, int]:
    """Normalize all integral serving-generation coordinates."""
    return {
        field_name: int(serving_map.get(field_name) or 0)
        for field_name in (
            "authority_revision",
            "control_generation",
            "profile_schema_version",
            "evidence_rows",
            "profile_rows",
        )
    }


def _is_profile_serving_numeric_valid(
    numeric_values: Mapping[str, int],
    cutover_forecast_hash: str | None,
) -> bool:
    """Return whether counts, revisions, and cutover hash are valid."""
    return not (
        numeric_values["control_generation"] < 1
        or numeric_values["authority_revision"] < 1
        or numeric_values["profile_schema_version"] < 1
        or numeric_values["evidence_rows"] < 0
        or numeric_values["profile_rows"] < 0
        or (
            cutover_forecast_hash is not None
            and monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", cutover_forecast_hash) is None
        )
    )


def _profile_serving_state_from_row(
    serving_row: Any,
) -> _ProviderDirectoryProfileServingState:
    """Decode and validate the singleton serving-generation row."""
    serving_map = monolith_attr("_pagination_checkpoint_row_mapping")(serving_row)
    text_values = monolith_override("_profile_serving_text_values", _profile_serving_text_values)(serving_map)
    vectors = monolith_override("_profile_serving_vectors", _profile_serving_vectors)(serving_map)
    published_at = serving_map.get("published_at")
    if not monolith_override("_is_profile_serving_lineage_valid", _is_profile_serving_lineage_valid)(
        text_values,
        vectors,
        published_at,
    ):
        raise RuntimeError("provider_directory_profile_serving_generation_invalid")
    numeric_values = monolith_override("_profile_serving_numeric_values", _profile_serving_numeric_values)(serving_map)
    cutover_forecast_hash = monolith_attr("_clean_text")(serving_map.get("cutover_forecast_hash"))
    if not monolith_override("_is_profile_serving_numeric_valid", _is_profile_serving_numeric_valid)(
        numeric_values,
        cutover_forecast_hash,
    ):
        raise RuntimeError("provider_directory_profile_serving_generation_invalid")
    capacity_geometry_identity = monolith_override(
        "_provider_directory_profile_capacity_geometry_identity", _provider_directory_profile_capacity_geometry_identity
    )(
        status=serving_map.get("capacity_geometry_status"),
        geometry_hash=serving_map.get("capacity_geometry_hash"),
        geometry_json=serving_map.get("capacity_geometry_json"),
    )
    from process.provider_directory_profile_capacity_geometry_contract import validated_capacity_targets

    try:
        targets_by_role = validated_capacity_targets(monolith_attr("_json_object")(serving_map.get("targets_json")))
    except monolith_override("profile_capacity", profile_capacity).ProviderDirectoryProfileCapacityError as exc:
        raise RuntimeError("provider_directory_profile_serving_generation_invalid") from exc
    return _ProviderDirectoryProfileServingState(
        **text_values,
        **vectors,
        **numeric_values,
        targets=targets_by_role,
        published_at=str(published_at),
        capacity_geometry_status=capacity_geometry_identity[0],
        capacity_geometry_hash=capacity_geometry_identity[1],
        capacity_geometry_json=capacity_geometry_identity[2],
        cutover_forecast_hash=cutover_forecast_hash,
    )


async def _provider_directory_profile_serving_state(
    schema: str,
    *,
    for_update: bool = False,
) -> _ProviderDirectoryProfileServingState | None:
    row = await monolith_override("db", db).first(
        f"SELECT * FROM "
        f"{monolith_override('_provider_directory_profile_serving_generation_ref', _provider_directory_profile_serving_generation_ref)(schema)} "
        "WHERE singleton_key = 'global'" + (" FOR UPDATE;" if for_update else ";")
    )
    return monolith_attr("_provider_directory_profile_serving_state_from_row")(row) if row is not None else None


def _provider_directory_profile_adopted_plan_hash(
    selection_result: Mapping[str, Any],
) -> str:
    return monolith_override("_identity_hash", _identity_hash)(
        {
            "contract": ("provider-directory-profile-serving-adoption-v1"),
            "selection_result": selection_result,
        }
    )


def _is_profile_checkpoint_geometry_matching(
    checkpoint_map: Mapping[str, Any],
    *,
    build: _ProviderDirectoryProfileBuild,
) -> bool:
    """Require totals and executable geometry to match the frozen plan."""
    batch_plan = build.batch_plan or monolith_override(
        "_provider_directory_profile_build_plan", _provider_directory_profile_build_plan
    )(
        build,
        has_existing_artifacts=bool(checkpoint_map.get("has_existing_artifacts")),
    )
    try:
        raw_evidence_batches = checkpoint_map.get("evidence_total_batches")
        raw_profile_batches = checkpoint_map.get("profile_total_batches")
        if raw_evidence_batches is None or raw_profile_batches is None:
            return False
        evidence_total_batches = int(raw_evidence_batches)
        profile_total_batches = int(raw_profile_batches)
        observed_capacity_geometry = monolith_override(
            "_provider_directory_profile_capacity_geometry_identity",
            _provider_directory_profile_capacity_geometry_identity,
        )(
            status=checkpoint_map.get("capacity_geometry_status"),
            geometry_hash=checkpoint_map.get("capacity_geometry_hash"),
            geometry_json=checkpoint_map.get("capacity_geometry_json"),
        )
        expected_capacity_geometry = monolith_override(
            "_provider_directory_profile_capacity_geometry_identity",
            _provider_directory_profile_capacity_geometry_identity,
        )(
            status=build.capacity_geometry_status,
            geometry_hash=build.capacity_geometry_hash,
            geometry_json=build.capacity_geometry_json,
        )
    except TypeError, ValueError, RuntimeError:
        return False
    return (
        monolith_attr("_clean_text")(checkpoint_map.get("executable_plan_hash")) == batch_plan.fingerprint
        and monolith_attr("_clean_text")(checkpoint_map.get("materialization_mode")) == build.materialization_mode
        and evidence_total_batches == len(batch_plan.evidence_batches)
        and profile_total_batches == len(batch_plan.compact_batches)
        and observed_capacity_geometry == expected_capacity_geometry
    )


async def _is_profile_stage_pair_matching(
    schema: str,
    checkpoint_map: dict[str, Any],
    evidence_stage: str,
    profile_stage: str,
) -> bool:
    for stage_table, field_name in (
        (evidence_stage, "evidence_stage"),
        (profile_stage, "profile_stage"),
    ):
        if monolith_attr("_clean_text")(checkpoint_map.get(field_name)) != stage_table:
            return False
        try:
            await monolith_override(
                "_provider_directory_profile_stage_layout", _provider_directory_profile_stage_layout
            )(schema, stage_table, lock_relation=False)
        except ProviderDirectoryArtifactBuildStale:
            return False
    return True


async def _is_profile_build_stage_set_matching(
    build: _ProviderDirectoryProfileBuild,
    checkpoint_map: dict[str, Any],
) -> bool:
    """Verify the deterministic logged stages in the active build."""
    if not await monolith_override("_is_profile_stage_pair_matching", _is_profile_stage_pair_matching)(
        build.schema, checkpoint_map, build.evidence_stage, build.profile_stage
    ):
        return False
    if build.materialization_mode != "source_delta":
        return build.affected_npi_stage is None and checkpoint_map.get("affected_npi_stage") is None
    stage = build.affected_npi_stage
    if not stage or monolith_attr("_clean_text")(checkpoint_map.get("affected_npi_stage")) != stage:
        return False
    try:
        await monolith_override("_provider_directory_profile_stage_layout", _provider_directory_profile_stage_layout)(
            build.schema, stage, lock_relation=False
        )
    except ProviderDirectoryArtifactBuildStale:
        return False
    return True


def _is_checkpoint_core_lineage_matching(
    checkpoint_map: dict[str, Any],
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
) -> bool:
    """Match schema, plan, stage, and target identity for one checkpoint."""
    return (
        monolith_attr("_clean_text")(checkpoint_map.get("strategy_version"))
        == monolith_override("profile_artifact", profile_artifact).PROFILE_BUILD_STRATEGY_VERSION
        and int(checkpoint_map.get("schema_version") or -1)
        == monolith_override("profile_artifact", profile_artifact).PROFILE_SCHEMA_VERSION
        and monolith_attr("_clean_text")(checkpoint_map.get("resume_lineage_hash")) == build.resume_lineage_hash
        and monolith_override(
            "_provider_directory_profile_checkpoint_array", _provider_directory_profile_checkpoint_array
        )(checkpoint_map.get("source_ids"))
        == build.source_ids
        and monolith_override(
            "_provider_directory_profile_checkpoint_array", _provider_directory_profile_checkpoint_array
        )(checkpoint_map.get("retained_source_ids"))
        == build.retained_source_ids
        and monolith_override(
            "_provider_directory_profile_checkpoint_array", _provider_directory_profile_checkpoint_array
        )(checkpoint_map.get("dataset_ids"))
        == build.dataset_ids
        and monolith_attr("_clean_text")(checkpoint_map.get("evidence_stage")) == build.evidence_stage
        and monolith_attr("_clean_text")(checkpoint_map.get("profile_stage")) == build.profile_stage
        and monolith_attr("_json_object")(checkpoint_map.get("targets_json"))
        == monolith_override("_profile_build_target_coordinates", _profile_build_target_coordinates)(build)
    )


def _is_checkpoint_source_lineage_matching(
    checkpoint_map: Mapping[str, Any],
    build: _ProviderDirectoryProfileBuild,
) -> bool:
    """Match source vectors and delta scope for one build checkpoint."""
    return (
        monolith_attr("_clean_text")(checkpoint_map.get("current_source_vector_hash"))
        == build.current_source_vector_hash
        and monolith_attr("_clean_text")(checkpoint_map.get("desired_source_vector_hash"))
        == build.desired_source_vector_hash
        and monolith_attr("_clean_text")(checkpoint_map.get("current_source_context_vector_hash"))
        == build.current_source_context_vector_hash
        and monolith_attr("_clean_text")(checkpoint_map.get("desired_source_context_vector_hash"))
        == build.desired_source_context_vector_hash
        and monolith_override(
            "_provider_directory_profile_checkpoint_array", _provider_directory_profile_checkpoint_array
        )(checkpoint_map.get("refresh_source_ids"))
        == (build.source_ids if build.materialization_mode == "source_delta" else ())
        and monolith_override(
            "_provider_directory_profile_checkpoint_array", _provider_directory_profile_checkpoint_array
        )(checkpoint_map.get("removed_source_ids"))
        == build.removed_source_ids
        and monolith_attr("_clean_text")(checkpoint_map.get("affected_npi_stage")) == build.affected_npi_stage
    )


def _is_profile_build_checkpoint_lineage_matching(
    checkpoint_map: dict[str, Any],
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
) -> bool:
    """Return whether a checkpoint preserves this build's immutable lineage."""
    return (
        bool(checkpoint_map)
        and monolith_override("profile_snapshot", profile_snapshot).is_checkpoint_date_matching(
            monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get(), checkpoint_map, build
        )
        and monolith_override("_is_checkpoint_core_lineage_matching", _is_checkpoint_core_lineage_matching)(
            checkpoint_map,
            build,
            evidence_build_fence,
            profile_build_fence,
        )
        and monolith_override("_is_checkpoint_source_lineage_matching", _is_checkpoint_source_lineage_matching)(
            checkpoint_map, build
        )
        and monolith_override("_is_profile_checkpoint_geometry_matching", _is_profile_checkpoint_geometry_matching)(
            checkpoint_map,
            build=build,
        )
    )


async def _profile_build_checkpoint_map(
    schema: str,
    build_id: str,
) -> dict[str, Any]:
    """Load one retry checkpoint as a normalized mapping."""
    checkpoint_row = await monolith_override("db", db).first(
        f"SELECT * FROM {monolith_override('_provider_directory_profile_checkpoint_ref', _provider_directory_profile_checkpoint_ref)(schema)} WHERE build_id = :build_id;",
        build_id=build_id,
    )
    return monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row) if checkpoint_row is not None else {}
