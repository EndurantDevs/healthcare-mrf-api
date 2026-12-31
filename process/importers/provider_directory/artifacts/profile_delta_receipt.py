# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Profile delta checkpoint validation, receipt identity matching, and stage checks."""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity as profile_capacity
from process.importers.provider_directory.artifacts.artifact_locks import _assert_provider_directory_logged_relation
from process.importers.provider_directory.artifacts.stage_promotion import (
    _is_provider_directory_dataset_cutover_committed,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDatasetFence,
    ProviderDirectoryPreparedProfileDelta,
    _identity_hash,
    _ProviderDirectoryProfileServingState,
    _stable_identity_json,
)

__all__ = (
    "_assert_profile_delta_stage",
    "_assert_provider_directory_profile_delta_identity",
    "_has_nonnegative_profile_delta_counts",
    "_has_provider_directory_profile_delta_replay",
    "_is_delta_affected_stage_incomplete",
    "_is_delta_affected_stage_invalid",
    "_is_delta_evidence_stage_invalid",
    "_is_delta_profile_stage_invalid",
    "_is_profile_delta_geometry_matching",
    "_is_profile_delta_receipt_matching",
    "_is_profile_delta_serving_committed",
    "_is_provider_directory_profile_delta_committed",
    "_lock_profile_delta_checkpoint",
    "_profile_cutover_actual_scalars",
    "_profile_cutover_hash_domain",
    "_profile_cutover_hashes",
    "_profile_cutover_receipt_parts",
    "_profile_delta_receipt_values",
    "_profile_delta_relation_refs",
    "_profile_delta_serving_values",
    "_provider_directory_profile_cutover_receipt_identity",
    "_provider_directory_profile_delta_stage_identities",
    "_refresh_provider_directory_profile_delta_metrics",
    "_resolve_provider_directory_profile_delta_replay",
    "_validate_profile_cutover_actual",
    "_validate_profile_cutover_semantics",
    "_validate_profile_delta_checkpoint_completion",
    "_validate_profile_delta_checkpoint_fields",
    "_validate_profile_delta_checkpoint_geometry",
    "_validate_profile_delta_relations",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _provider_directory_profile_delta_stage_identities(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> tuple[tuple[str, str], ...]:
    return (
        (profile_delta.schema, profile_delta.evidence_stage),
        (profile_delta.schema, profile_delta.profile_stage),
        (profile_delta.schema, profile_delta.affected_npi_stage),
    )


async def _assert_provider_directory_profile_delta_identity(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> None:
    """Refuse a delta unless every target, stage, and checkpoint is exact."""

    await _override(_validate_profile_delta_relations)(profile_delta)
    checkpoint = await _override(_lock_profile_delta_checkpoint)(profile_delta)
    _override(_validate_profile_delta_checkpoint_fields)(profile_delta, checkpoint)
    _override(_validate_profile_delta_checkpoint_geometry)(profile_delta, checkpoint)
    _override(_validate_profile_delta_checkpoint_completion)(profile_delta, checkpoint)


async def _validate_profile_delta_relations(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> None:
    """Validate the named target/stage shapes before the atomic cutover."""
    for target in profile_delta.targets.values():
        await _override(_assert_provider_directory_logged_relation)(target["schema"], target["name"])
    for stage_schema, stage_table in _override(_provider_directory_profile_delta_stage_identities)(profile_delta):
        await _override(_assert_provider_directory_logged_relation)(stage_schema, stage_table)


async def _lock_profile_delta_checkpoint(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> Mapping[str, Any]:
    """Lock and return the exact ready checkpoint for one prepared delta."""
    checkpoint_row = await monolith_override("db", db).first(
        f"""
        SELECT *
          FROM {monolith_attr("_provider_directory_profile_checkpoint_ref")(profile_delta.schema)}
         WHERE build_id = :build_id
         FOR UPDATE;
        """,
        build_id=profile_delta.build_id,
    )
    if checkpoint_row is None:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_checkpoint_missing")
    return monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row)


def _validate_profile_delta_checkpoint_fields(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    checkpoint: Mapping[str, Any],
) -> None:
    """Verify the checkpoint's scalar lineage and source-vector fields."""
    expected_checkpoint_by_field = {
        "owner_run_id": profile_delta.owner_run_id,
        "state": "ready",
        "resume_lineage_hash": profile_delta.resume_lineage_hash,
        "executable_plan_hash": profile_delta.executable_plan_hash,
        "materialization_mode": "source_delta",
        "evidence_stage": profile_delta.evidence_stage,
        "profile_stage": profile_delta.profile_stage,
        "affected_npi_stage": profile_delta.affected_npi_stage,
        "current_source_vector_hash": (profile_delta.from_source_vector_hash),
        "desired_source_vector_hash": profile_delta.to_source_vector_hash,
        "current_source_context_vector_hash": (profile_delta.from_source_context_vector_hash),
        "desired_source_context_vector_hash": (profile_delta.to_source_context_vector_hash),
        "profile_as_of": profile_delta.profile_as_of,
        "capacity_geometry_status": (profile_delta.capacity_geometry_status),
        "capacity_geometry_hash": profile_delta.capacity_geometry_hash,
    }
    for field_name, expected_value in expected_checkpoint_by_field.items():
        if checkpoint.get(field_name) != expected_value:
            raise _override(ProviderDirectoryArtifactBuildStale)(
                "provider_directory_profile_delta_checkpoint_changed:" + field_name
            )


def _validate_profile_delta_checkpoint_geometry(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    checkpoint: Mapping[str, Any],
) -> None:
    """Verify the canonical capacity geometry retained by the checkpoint."""
    try:
        checkpoint_capacity_geometry = monolith_attr("_provider_directory_profile_capacity_geometry_identity")(
            status=checkpoint.get("capacity_geometry_status"),
            geometry_hash=checkpoint.get("capacity_geometry_hash"),
            geometry_json=checkpoint.get("capacity_geometry_json"),
        )
    except RuntimeError as exc:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_checkpoint_changed:capacity_geometry"
        ) from exc
    if checkpoint_capacity_geometry != (
        profile_delta.capacity_geometry_status,
        profile_delta.capacity_geometry_hash,
        profile_delta.capacity_geometry_json,
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_checkpoint_changed:capacity_geometry"
        )


def _validate_profile_delta_checkpoint_completion(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    checkpoint: Mapping[str, Any],
) -> None:
    """Verify logical targets, source sets, and terminal batch coordinates."""
    if monolith_attr("_json_object")(checkpoint.get("targets_json")) != profile_delta.targets:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_checkpoint_changed:targets"
        )
    if (
        monolith_attr("_provider_directory_profile_checkpoint_array")(checkpoint.get("refresh_source_ids"))
        != profile_delta.refresh_source_ids
        or monolith_attr("_provider_directory_profile_checkpoint_array")(checkpoint.get("removed_source_ids"))
        != profile_delta.removed_source_ids
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_checkpoint_changed:sources"
        )
    checkpoint_state = monolith_attr("_provider_directory_profile_checkpoint_state")(checkpoint)
    if (
        checkpoint_state.evidence_next_batch != checkpoint_state.evidence_total_batches
        or checkpoint_state.profile_next_batch != checkpoint_state.profile_total_batches
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_checkpoint_incomplete")


def _profile_delta_receipt_values(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> dict[str, Any]:
    return {
        "build_id": profile_delta.build_id,
        "executable_plan_hash": profile_delta.executable_plan_hash,
        "from_capacity_geometry_status": (profile_delta.from_capacity_geometry_status),
        "from_capacity_geometry_hash": (profile_delta.from_capacity_geometry_hash),
        "capacity_geometry_status": (profile_delta.capacity_geometry_status),
        "capacity_geometry_hash": profile_delta.capacity_geometry_hash,
        "from_source_vector_hash": (profile_delta.from_source_vector_hash),
        "to_source_vector_hash": profile_delta.to_source_vector_hash,
        "from_source_context_vector_hash": (profile_delta.from_source_context_vector_hash),
        "to_source_context_vector_hash": (profile_delta.to_source_context_vector_hash),
        "from_generation_id": profile_delta.from_generation_id,
        "generation_id": profile_delta.generation_id,
        "operation": profile_delta.operation,
        "profile_as_of": profile_delta.profile_as_of,
        "selection_proof_id": profile_delta.selection_proof_id,
        "control_generation": profile_delta.control_generation,
        "authority_revision": profile_delta.authority_revision,
        "targets_json": _override(_stable_identity_json)(profile_delta.targets),
    }


def _is_profile_delta_geometry_matching(
    receipt: Mapping[str, Any],
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> bool:
    """Return whether both receipt capacity geometries match the delta."""
    try:
        receipt_from_geometry = monolith_attr("_provider_directory_profile_capacity_geometry_identity")(
            status=receipt.get("from_capacity_geometry_status"),
            geometry_hash=receipt.get("from_capacity_geometry_hash"),
            geometry_json=receipt.get("from_capacity_geometry_json"),
        )
        receipt_geometry = monolith_attr("_provider_directory_profile_capacity_geometry_identity")(
            status=receipt.get("capacity_geometry_status"),
            geometry_hash=receipt.get("capacity_geometry_hash"),
            geometry_json=receipt.get("capacity_geometry_json"),
        )
    except RuntimeError:
        return False
    return receipt_from_geometry == (
        profile_delta.from_capacity_geometry_status,
        profile_delta.from_capacity_geometry_hash,
        profile_delta.from_capacity_geometry_json,
    ) and receipt_geometry == (
        profile_delta.capacity_geometry_status,
        profile_delta.capacity_geometry_hash,
        profile_delta.capacity_geometry_json,
    )


def _has_nonnegative_profile_delta_counts(
    receipt: Mapping[str, Any],
) -> bool:
    """Return whether every committed delta counter is present and valid."""
    for field_name in (
        "evidence_rows",
        "profile_rows",
        "evidence_inserted",
        "evidence_deleted",
        "profile_inserted",
        "profile_deleted",
    ):
        raw_value = receipt.get(field_name)
        if raw_value is None:
            return False
        try:
            if int(raw_value) < 0:
                return False
        except TypeError, ValueError:
            return False
    return True


def _is_profile_delta_receipt_matching(
    receipt: Mapping[str, Any],
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> bool:
    """Return whether a receipt exactly matches one prepared delta."""
    for field_name, expected_value in monolith_attr("_provider_directory_profile_delta_receipt_static_values")(
        profile_delta
    ).items():
        actual_value = receipt.get(field_name)
        if field_name == "targets_json":
            actual_value = _override(_stable_identity_json)(monolith_attr("_json_object")(actual_value))
        if isinstance(expected_value, int):
            if actual_value is None:
                return False
            try:
                actual_value = int(actual_value)
            except TypeError, ValueError:
                return False
        if actual_value != expected_value:
            return False
    return _override(_is_profile_delta_geometry_matching)(
        receipt,
        profile_delta,
    ) and _override(_has_nonnegative_profile_delta_counts)(receipt)


def _provider_directory_profile_cutover_receipt_identity(
    receipt: Mapping[str, Any],
    *,
    geometry: (profile_capacity.ProviderDirectoryProfileCapacityGeometry | None) = None,
    expected_run_id: str | None = None,
) -> tuple[str, str] | None:
    """Return the verified forecast and actual cutover hashes."""

    receipt_parts = _override(_profile_cutover_receipt_parts)(receipt)
    if receipt_parts is None:
        return None
    cutover_fields_by_name, forecast_by_field, actual_by_field = receipt_parts
    forecast_hash, actual_hash = _override(_profile_cutover_hashes)(
        forecast_by_field,
        actual_by_field,
    )
    scalar_actual_by_field = _override(_profile_cutover_actual_scalars)(cutover_fields_by_name)
    _override(_validate_profile_cutover_actual)(
        cutover_fields_by_name,
        forecast_by_field,
        actual_by_field,
        forecast_hash,
        actual_hash,
        scalar_actual_by_field,
    )
    if geometry is not None:
        _override(_validate_profile_cutover_semantics)(
            receipt,
            geometry,
            expected_run_id,
            forecast_by_field,
            actual_by_field,
            forecast_hash,
        )
    return forecast_hash, actual_hash


def _profile_cutover_receipt_parts(
    receipt: Mapping[str, Any],
) -> (
    tuple[
        dict[str, Any],
        Mapping[str, Any],
        Mapping[str, Any],
    ]
    | None
):
    """Decode the complete forecast and actual sections of a receipt."""
    field_names = (
        "cutover_forecast_hash",
        "cutover_forecast_json",
        "cutover_actual_hash",
        "cutover_actual_json",
        "cutover_wal_start_lsn",
        "cutover_wal_observed_lsn",
        "cutover_wal_bytes",
        "evidence_target_bytes_before",
        "evidence_target_bytes_after",
        "evidence_target_growth_bytes",
        "profile_target_bytes_before",
        "profile_target_bytes_after",
        "profile_target_growth_bytes",
    )
    cutover_fields_by_name = {field_name: receipt.get(field_name) for field_name in field_names}
    if all(field_value is None for field_value in cutover_fields_by_name.values()):
        return None
    if any(field_value is None for field_value in cutover_fields_by_name.values()):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_cutover_receipt_incomplete")
    forecast_by_field = cutover_fields_by_name["cutover_forecast_json"]
    actual_by_field = cutover_fields_by_name["cutover_actual_json"]
    if isinstance(forecast_by_field, str):
        forecast_by_field = monolith_override("json", json).loads(forecast_by_field)
    if isinstance(actual_by_field, str):
        actual_by_field = monolith_override("json", json).loads(actual_by_field)
    if not isinstance(forecast_by_field, _override(Mapping)) or not isinstance(
        actual_by_field,
        _override(Mapping),
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_cutover_receipt_invalid")
    return cutover_fields_by_name, forecast_by_field, actual_by_field


def _profile_cutover_hashes(
    forecast_by_field: Mapping[str, Any],
    actual_by_field: Mapping[str, Any],
) -> tuple[str, str]:
    """Return canonical hashes for the signed forecast and actual payloads."""
    forecast_hash = _override(_identity_hash)(
        {
            "contract": (_override(_profile_cutover_hash_domain)(forecast_by_field, "forecast")),
            "forecast": forecast_by_field,
        }
    )
    actual_hash = _override(_identity_hash)(
        {
            "contract": (_override(_profile_cutover_hash_domain)(actual_by_field, "actual")),
            "actual": actual_by_field,
        }
    )
    return forecast_hash, actual_hash


def _profile_cutover_hash_domain(payload: Mapping[str, Any], kind: str) -> str:
    contract = payload.get("contract_id")
    version_by_contract = {
        f"healthporta.provider-directory-profile-cutover-{kind}.v{version}": version for version in (1, 2, 3, 4)
    }
    if kind not in {"forecast", "actual"} or contract not in version_by_contract:
        raise RuntimeError("provider_directory_profile_cutover_contract_invalid")
    return f"provider-directory-profile-cutover-{kind}-hash-v{version_by_contract[contract]}"


def _profile_cutover_actual_scalars(
    cutover_fields_by_name: Mapping[str, Any],
) -> dict[str, Any]:
    """Return the receipt scalars embedded in the signed actual payload."""
    return {
        "forecast_hash": cutover_fields_by_name["cutover_forecast_hash"],
        "wal_start_lsn": cutover_fields_by_name["cutover_wal_start_lsn"],
        "wal_observed_lsn": cutover_fields_by_name["cutover_wal_observed_lsn"],
        "cutover_wal_bytes": int(cutover_fields_by_name["cutover_wal_bytes"]),
        "evidence_target_bytes_before": int(cutover_fields_by_name["evidence_target_bytes_before"]),
        "evidence_target_bytes_after": int(cutover_fields_by_name["evidence_target_bytes_after"]),
        "evidence_target_growth_bytes": int(cutover_fields_by_name["evidence_target_growth_bytes"]),
        "profile_target_bytes_before": int(cutover_fields_by_name["profile_target_bytes_before"]),
        "profile_target_bytes_after": int(cutover_fields_by_name["profile_target_bytes_after"]),
        "profile_target_growth_bytes": int(cutover_fields_by_name["profile_target_growth_bytes"]),
    }


def _validate_profile_cutover_actual(
    cutover_fields_by_name: Mapping[str, Any],
    forecast_by_field: Mapping[str, Any],
    actual_by_field: Mapping[str, Any],
    forecast_hash: str,
    actual_hash: str,
    scalar_actual_by_field: Mapping[str, Any],
) -> None:
    """Require the signed actual payload and growth arithmetic to agree."""
    if (
        forecast_hash != cutover_fields_by_name["cutover_forecast_hash"]
        or actual_hash != cutover_fields_by_name["cutover_actual_hash"]
        or any(
            actual_by_field.get(field_name) != expected_value
            for field_name, expected_value in scalar_actual_by_field.items()
        )
        or scalar_actual_by_field["evidence_target_growth_bytes"]
        != max(
            scalar_actual_by_field["evidence_target_bytes_after"]
            - scalar_actual_by_field["evidence_target_bytes_before"],
            0,
        )
        or scalar_actual_by_field["profile_target_growth_bytes"]
        != max(
            scalar_actual_by_field["profile_target_bytes_after"]
            - scalar_actual_by_field["profile_target_bytes_before"],
            0,
        )
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_cutover_receipt_changed")


def _validate_profile_cutover_semantics(
    receipt: Mapping[str, Any],
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    expected_run_id: str | None,
    forecast_by_field: Mapping[str, Any],
    actual_by_field: Mapping[str, Any],
    forecast_hash: str,
) -> None:
    """Validate one cutover receipt against the admitted capacity geometry."""
    if expected_run_id is None:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_cutover_run_missing")
    try:
        monolith_override("profile_capacity", profile_capacity).validate_profile_delta_cutover_evidence(
            geometry,
            forecast_by_field,
            actual_by_field,
            build_id=str(receipt.get("build_id") or ""),
            run_id=expected_run_id,
            forecast_hash=forecast_hash,
            evidence_inserted=int(receipt["evidence_inserted"]),
            evidence_deleted=int(receipt["evidence_deleted"]),
            profile_inserted=int(receipt["profile_inserted"]),
            profile_deleted=int(receipt["profile_deleted"]),
        )
    except monolith_override("profile_capacity", profile_capacity).ProviderDirectoryProfileCapacityError as exc:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_cutover_receipt_semantics_invalid"
        ) from exc


def _profile_delta_serving_values(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    receipt: Mapping[str, Any],
    cutover_identity: tuple[str, str] | None,
) -> dict[str, Any]:
    """Return the serving fields that prove one committed source delta."""
    return {
        "status": ("published" if profile_delta.operation == "publish" else "purged"),
        "operation": profile_delta.operation,
        "generation_id": profile_delta.generation_id,
        "selection_proof_id": profile_delta.selection_proof_id,
        "control_generation": profile_delta.control_generation,
        "authority_revision": profile_delta.authority_revision,
        "profile_schema_version": profile_delta.profile_schema_version,
        "profile_strategy_version": profile_delta.profile_strategy_version,
        "source_vector": profile_delta.to_source_vector,
        "source_vector_hash": profile_delta.to_source_vector_hash,
        "source_context_vector": profile_delta.to_source_context_vector,
        "source_context_vector_hash": (profile_delta.to_source_context_vector_hash),
        "executable_plan_hash": profile_delta.executable_plan_hash,
        "capacity_geometry_status": profile_delta.capacity_geometry_status,
        "capacity_geometry_hash": profile_delta.capacity_geometry_hash,
        "capacity_geometry_json": profile_delta.capacity_geometry_json,
        "targets": monolith_override("copy", copy).deepcopy(profile_delta.targets),
        "evidence_rows": int(receipt["evidence_rows"]),
        "profile_rows": int(receipt["profile_rows"]),
        "profile_as_of": profile_delta.profile_as_of,
        "cutover_forecast_hash": (cutover_identity[0] if cutover_identity is not None else None),
    }


def _is_profile_delta_serving_committed(
    serving_state: _ProviderDirectoryProfileServingState | None,
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    receipt: Mapping[str, Any],
    cutover_identity: tuple[str, str] | None,
) -> bool:
    """Return whether the global singleton exactly records this delta."""
    if serving_state is None:
        return False
    expected_by_field = _override(_profile_delta_serving_values)(
        profile_delta,
        receipt,
        cutover_identity,
    )
    observed_by_field = {field_name: getattr(serving_state, field_name) for field_name in expected_by_field}
    return observed_by_field == expected_by_field


async def _is_provider_directory_profile_delta_committed(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> bool:
    """Resolve an ambiguous commit from its receipt and global singleton."""

    receipt_row = await monolith_override("db", db).first(
        f"SELECT * FROM "
        f"{monolith_attr('_provider_directory_profile_delta_receipt_ref')(profile_delta.schema)} "
        "WHERE build_id = :build_id;",
        build_id=profile_delta.build_id,
    )
    if receipt_row is None:
        return False
    receipt = monolith_attr("_pagination_checkpoint_row_mapping")(receipt_row)
    if not monolith_attr("_is_provider_directory_profile_delta_receipt_matching")(
        receipt,
        profile_delta,
    ):
        return False
    serving_state = await monolith_attr("_provider_directory_profile_serving_state")(profile_delta.schema)
    evidence_target_identity = await monolith_attr("_provider_directory_profile_stage_relation_identity")(
        profile_delta.schema,
        monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
    )
    profile_target_identity = await monolith_attr("_provider_directory_profile_stage_relation_identity")(
        profile_delta.schema,
        monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
    )
    cutover_identity = _override(_provider_directory_profile_cutover_receipt_identity)(receipt)
    return (
        _override(_is_profile_delta_serving_committed)(
            serving_state,
            profile_delta,
            receipt,
            cutover_identity,
        )
        and evidence_target_identity is not None
        and evidence_target_identity[1:] == ("r", "p")
        and profile_target_identity is not None
        and profile_target_identity[1:] == ("r", "p")
    )


async def _has_provider_directory_profile_delta_replay(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    dataset_fence: ProviderDirectoryArtifactDatasetFence | None,
) -> bool:
    """Resolve an exact committed delta before requiring retained scratch."""

    receipt_row = await monolith_override("db", db).first(
        f"SELECT * FROM "
        f"{monolith_attr('_provider_directory_profile_delta_receipt_ref')(profile_delta.schema)} "
        "WHERE build_id = :build_id;",
        build_id=profile_delta.build_id,
    )
    if receipt_row is None:
        return False
    receipt = monolith_attr("_pagination_checkpoint_row_mapping")(receipt_row)
    if not monolith_attr("_is_provider_directory_profile_delta_receipt_matching")(
        receipt,
        profile_delta,
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_receipt_conflict")
    if not await _override(_is_provider_directory_profile_delta_committed)(profile_delta):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_receipt_incomplete")
    if dataset_fence is not None and not await _override(_is_provider_directory_dataset_cutover_committed)(
        dataset_fence
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_dataset_pointer_incomplete"
        )
    return True


_resolve_provider_directory_profile_delta_replay = _has_provider_directory_profile_delta_replay


async def _refresh_provider_directory_profile_delta_metrics(
    metrics: dict[str, Any],
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> None:
    """Replace staged estimates with immutable committed delta counts."""

    receipt_row = await monolith_override("db", db).first(
        f"SELECT * FROM "
        f"{monolith_attr('_provider_directory_profile_delta_receipt_ref')(profile_delta.schema)} "
        "WHERE build_id = :build_id;",
        build_id=profile_delta.build_id,
    )
    if receipt_row is None:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_receipt_missing")
    receipt = monolith_attr("_pagination_checkpoint_row_mapping")(receipt_row)
    if not monolith_attr("_is_provider_directory_profile_delta_receipt_matching")(
        receipt,
        profile_delta,
    ) or not await _override(_is_provider_directory_profile_delta_committed)(profile_delta):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_receipt_unverified")
    committed_counts_by_name = {
        field_name: int(receipt[field_name])
        for field_name in (
            "evidence_rows",
            "profile_rows",
            "evidence_inserted",
            "evidence_deleted",
            "profile_inserted",
            "profile_deleted",
        )
    }
    metrics.update(committed_counts_by_name)
    metrics["selected_evidence_rows"] = committed_counts_by_name["evidence_rows"]


async def _is_delta_evidence_stage_invalid(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    refs_by_name: Mapping[str, str],
) -> bool:
    """Return whether staged evidence escaped its exact source vector."""
    source_vector_json = monolith_override("json", json).dumps(
        monolith_attr("_provider_directory_profile_source_vector_json")(profile_delta.to_source_vector)
    )
    return bool(
        await monolith_override("db", db).scalar(
            f"""
            WITH expected AS MATERIALIZED (
                SELECT source_id, dataset_id
                  FROM jsonb_to_recordset(
                           CAST(:source_vector_json AS jsonb)
                       ) AS item(source_id text, dataset_id text)
            )
            SELECT EXISTS (
                SELECT 1
                  FROM {refs_by_name["evidence_stage"]} AS evidence
                  LEFT JOIN expected
                    ON expected.source_id = evidence.source_id
                   AND expected.dataset_id = evidence.dataset_id
                 WHERE expected.source_id IS NULL
                    OR evidence.source_id <> ALL(
                           CAST(:refreshed_source_ids AS varchar[])
                       )
            );
            """,
            source_vector_json=source_vector_json,
            refreshed_source_ids=list(profile_delta.refresh_source_ids),
        )
    )


async def _is_delta_profile_stage_invalid(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    refs_by_name: Mapping[str, str],
) -> bool:
    """Return whether compact rows escaped affected NPIs or generation."""
    return bool(
        await monolith_override("db", db).scalar(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM {refs_by_name["profile_stage"]} AS profile
                  LEFT JOIN {refs_by_name["affected"]} AS affected
                    ON affected.npi = profile.npi
                 WHERE affected.npi IS NULL
                    OR profile.generation_id <> :generation_id
            );
            """,
            generation_id=profile_delta.generation_id,
        )
    )


async def _is_delta_affected_stage_invalid(
    refs_by_name: Mapping[str, str],
    changed_source_ids: list[str],
) -> bool:
    """Return whether affected NPIs are invalid or unrelated to the delta."""
    return bool(
        await monolith_override("db", db).scalar(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM {refs_by_name["affected"]} AS affected
                 WHERE affected.npi < :npi_min
                    OR affected.npi > :npi_max
                    OR (
                        NOT EXISTS (
                            SELECT 1
                              FROM {refs_by_name["evidence_target"]}
                                   AS current_evidence
                             WHERE current_evidence.npi = affected.npi
                               AND current_evidence.source_id = ANY(
                                   CAST(:changed_source_ids AS varchar[])
                               )
                        )
                        AND NOT EXISTS (
                            SELECT 1
                              FROM {refs_by_name["evidence_stage"]}
                                   AS delta_evidence
                             WHERE delta_evidence.npi = affected.npi
                        )
                    )
            );
            """,
            npi_min=monolith_override("profile_artifact", profile_artifact).NPI_MIN,
            npi_max=monolith_override("profile_artifact", profile_artifact).NPI_MAX,
            changed_source_ids=changed_source_ids,
        )
    )


async def _is_delta_affected_stage_incomplete(
    refs_by_name: Mapping[str, str],
    changed_source_ids: list[str],
) -> bool:
    """Return whether any current or staged evidence NPI is missing."""
    return bool(
        await monolith_override("db", db).scalar(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM {refs_by_name["evidence_target"]} AS current_evidence
                 WHERE current_evidence.source_id = ANY(
                           CAST(:changed_source_ids AS varchar[])
                       )
                   AND NOT EXISTS (
                       SELECT 1
                         FROM {refs_by_name["affected"]} AS affected
                        WHERE affected.npi = current_evidence.npi
                   )
                UNION ALL
                SELECT 1
                  FROM {refs_by_name["evidence_stage"]} AS delta_evidence
                 WHERE NOT EXISTS (
                       SELECT 1
                         FROM {refs_by_name["affected"]} AS affected
                        WHERE affected.npi = delta_evidence.npi
                   )
            );
            """,
            changed_source_ids=changed_source_ids,
        )
    )


async def _assert_profile_delta_stage(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> None:
    """Fence exact delta source pairs, affected NPIs, and profile generation."""

    refs_by_name = _override(_profile_delta_relation_refs)(profile_delta)
    changed_source_ids = sorted(set(profile_delta.refresh_source_ids) | set(profile_delta.removed_source_ids))
    invalid_evidence = await _override(_is_delta_evidence_stage_invalid)(
        profile_delta,
        refs_by_name,
    )
    invalid_profile = await _override(_is_delta_profile_stage_invalid)(
        profile_delta,
        refs_by_name,
    )
    invalid_affected = await _override(_is_delta_affected_stage_invalid)(
        refs_by_name,
        changed_source_ids,
    )
    missing_affected = await _override(_is_delta_affected_stage_incomplete)(
        refs_by_name,
        changed_source_ids,
    )
    if invalid_evidence:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_evidence_stage_content_changed"
        )
    if invalid_profile:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_profile_stage_content_changed"
        )
    if invalid_affected or missing_affected:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_affected_stage_content_changed"
        )


def _profile_delta_relation_refs(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> dict[str, str]:
    """Return serving and stage relations for one prepared source delta."""
    schema = profile_delta.schema
    return {
        "evidence_target": monolith_attr("_unscoped_qt")(
            schema,
            monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
        ),
        "profile_target": monolith_attr("_unscoped_qt")(
            schema,
            monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
        ),
        "evidence_stage": monolith_attr("_unscoped_qt")(
            schema,
            profile_delta.evidence_stage,
        ),
        "profile_stage": monolith_attr("_unscoped_qt")(
            schema,
            profile_delta.profile_stage,
        ),
        "affected": monolith_attr("_unscoped_qt")(
            schema,
            profile_delta.affected_npi_stage,
        ),
    }
