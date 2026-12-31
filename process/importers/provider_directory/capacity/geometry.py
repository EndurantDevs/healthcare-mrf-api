# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile capacity geometry identity, build binding, and worker bounds."""

from __future__ import annotations

import contextvars
import copy
import datetime
import json
from collections.abc import Mapping
from typing import Any

from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity as profile_capacity
from process.importers.provider_directory.capacity.batch_plan import (
    _provider_directory_profile_build_id,
    _provider_directory_profile_sql_contract_hashes,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildFence,
    ProviderDirectoryArtifactBuildStale,
    _identity_hash,
    _ProviderDirectoryProfileBuild,
    _ProviderDirectoryProfileCapacityAdmission,
)

__all__ = (
    "_PROFILE_CAPACITY_MUTATION_WINDOW",
    "_assert_provider_directory_profile_capacity_build",
    "_expected_profile_capacity_identity",
    "_observed_profile_capacity_identity",
    "_profile_build_target_coordinates",
    "_profile_receipt_targets",
    "_provider_directory_profile_admitted_capacity_geometry",
    "_provider_directory_profile_capacity_admission",
    "_provider_directory_profile_capacity_artifact_workers",
    "_provider_directory_profile_capacity_geometry_identity",
    "_provider_directory_profile_checkpoint_array",
    "_provider_directory_profile_max_wave_width",
    "_provider_directory_profile_replay_timestamp",
    "_provider_directory_profile_sql_contract_digest",
)


_PROFILE_CAPACITY_MUTATION_WINDOW = contextvars.ContextVar(
    "provider_directory_profile_capacity_mutation_window", default=None
)


def _provider_directory_profile_capacity_geometry_identity(
    *,
    status: Any,
    geometry_hash: Any,
    geometry_json: Any,
) -> tuple[str, str | None, str | None]:
    """Validate and canonicalize one persisted capacity-geometry identity."""

    normalized_status = monolith_attr("_clean_text")(status)
    normalized_hash = monolith_attr("_clean_text")(geometry_hash)
    if normalized_status == "legacy_unavailable":
        if normalized_hash is not None or geometry_json is not None:
            raise RuntimeError("provider_directory_profile_capacity_legacy_geometry_invalid")
        return normalized_status, None, None
    if normalized_status != "verified":
        raise RuntimeError("provider_directory_profile_capacity_geometry_status_invalid")
    if isinstance(geometry_json, str):
        try:
            geometry_json = monolith_override("json", json).loads(geometry_json)
        except (TypeError, ValueError) as exc:
            raise RuntimeError("provider_directory_profile_capacity_geometry_json_invalid") from exc
    if not isinstance(geometry_json, Mapping):
        raise RuntimeError("provider_directory_profile_capacity_geometry_json_invalid")
    if geometry_json.get("contract_id") in {
        "healthporta.provider-directory-profile-capacity-geometry.v5",
        "healthporta.provider-directory-profile-initial-capacity-geometry.v1",
    }:
        from process.provider_directory_profile_capacity_geometry import _legacy_geometry_hash

        computed_hash = _legacy_geometry_hash(geometry_json)
        canonical_json = monolith_override("json", json).dumps(
            geometry_json, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
        )
    else:
        geometry = monolith_override("profile_capacity", profile_capacity).validated_capacity_geometry(
            dict(geometry_json)
        )
        canonical_json = monolith_override("profile_capacity", profile_capacity).canonical_capacity_geometry_json(
            geometry
        )
        computed_hash = monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(geometry)
    if normalized_hash != computed_hash:
        raise RuntimeError("provider_directory_profile_capacity_geometry_hash_invalid")
    return "verified", computed_hash, canonical_json


def _provider_directory_profile_admitted_capacity_geometry() -> tuple[str, str | None, str | None]:
    admission = monolith_override(
        "_provider_directory_profile_capacity_admission", _provider_directory_profile_capacity_admission
    )()
    if admission is None:
        return "legacy_unavailable", None, None
    geometry = monolith_override("profile_capacity", profile_capacity).revalidate_capacity_geometry(admission.geometry)
    return (
        "verified",
        monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(geometry),
        monolith_override("profile_capacity", profile_capacity).canonical_capacity_geometry_json(geometry),
    )


def _provider_directory_profile_max_wave_width(
    waves: tuple[tuple[int, int], ...],
) -> int:
    return max((wave_end - wave_start for wave_start, wave_end in waves), default=0)


def _provider_directory_profile_capacity_artifact_workers(
    *,
    database_pool_size: int,
    pool_reserve_connections: int,
) -> int:
    is_explicitly_configured = monolith_attr("ARTIFACT_SCOPE_WORKERS_OVERRIDE") is not None
    requested_workers = (
        monolith_attr("DEFAULT_PROVIDER_DIRECTORY_ARTIFACT_SCOPE_WORKERS")
        if monolith_attr("ARTIFACT_SCOPE_WORKERS_OVERRIDE") is None
        else monolith_attr("ARTIFACT_SCOPE_WORKERS_OVERRIDE")
    )
    admitted_workers = min(
        2,
        len(monolith_attr("RESOURCE_MODELS")),
        database_pool_size - pool_reserve_connections,
    )
    if admitted_workers < 1 or (is_explicitly_configured and requested_workers > admitted_workers):
        raise RuntimeError("provider_directory_profile_capacity_artifact_workers_exceeded")
    return min(requested_workers, admitted_workers)


def _provider_directory_profile_sql_contract_digest() -> str:
    return monolith_override("_identity_hash", _identity_hash)(
        {
            "contract": "provider-directory-profile-sql-contract-v1",
            "sql_contract_hashes": (
                monolith_override(
                    "_provider_directory_profile_sql_contract_hashes", _provider_directory_profile_sql_contract_hashes
                )()
            ),
        }
    )


def _provider_directory_profile_capacity_admission() -> _ProviderDirectoryProfileCapacityAdmission | None:
    admission = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_CAPACITY_ADMISSION").get()
    if admission is None:
        return None
    if not isinstance(
        admission,
        _ProviderDirectoryProfileCapacityAdmission,
    ):
        raise RuntimeError("provider_directory_profile_capacity_admission_invalid")
    return admission


def _profile_build_target_coordinates(build: _ProviderDirectoryProfileBuild) -> dict[str, dict[str, str]]:
    if build.serving_state is not None:
        return monolith_override("copy", copy).deepcopy(build.serving_state.targets)
    return monolith_attr("_provider_directory_profile_target_coordinates")(build.schema)


def _provider_directory_profile_checkpoint_array(
    raw_value: Any,
) -> tuple[str, ...]:
    if isinstance(raw_value, str):
        raw_value = monolith_override("json", json).loads(raw_value)
    if not isinstance(raw_value, list):
        return ()
    return tuple(str(value) for value in raw_value)


def _expected_profile_capacity_identity(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
) -> dict[str, Any]:
    """Return identity fields signed by the admitted capacity geometry."""
    return {
        "run_id": admission.run_id,
        "build_id": admission.build_id,
        "selection_proof_id": geometry.selection_proof_id,
        "profile_schema_version": geometry.profile_schema_version,
        "profile_strategy_version": geometry.profile_strategy_version,
        "executable_plan_hash": geometry.executable_plan_hash,
        "profile_as_of": geometry.profile_as_of,
        "materialization_mode": geometry.materialization_mode,
        "current_source_vector_hash": (geometry.current_source_vector_hash),
        "desired_source_vector_hash": (geometry.desired_source_vector_hash),
        "current_context_vector_hash": (geometry.current_context_vector_hash),
        "desired_context_vector_hash": (geometry.desired_context_vector_hash),
        "targets": {
            role: {name: geometry.relations[role + "_target"][name] for name in ("schema", "name")}
            for role in ("evidence", "profile")
        },
        "evidence_wave_count": geometry.evidence_wave_count,
        "compact_wave_count": geometry.compact_wave_count,
        "evidence_worker_count": geometry.evidence_worker_count,
        "compact_worker_count": geometry.compact_worker_count,
    }


def _observed_profile_capacity_identity(
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
) -> dict[str, Any]:
    """Return the resolved build fields that must match admission."""
    batch_plan = build.batch_plan
    return {
        "run_id": build.owner_run_id,
        "build_id": monolith_override("_provider_directory_profile_build_id", _provider_directory_profile_build_id)(
            build
        ),
        "selection_proof_id": build.selection_proof_id,
        "profile_schema_version": (monolith_override("profile_artifact", profile_artifact).PROFILE_SCHEMA_VERSION),
        "profile_strategy_version": (
            monolith_override("profile_artifact", profile_artifact).PROFILE_BUILD_STRATEGY_VERSION
        ),
        "executable_plan_hash": (batch_plan.fingerprint if batch_plan is not None else None),
        "profile_as_of": build.profile_as_of,
        "materialization_mode": build.materialization_mode,
        "current_source_vector_hash": build.current_source_vector_hash,
        "desired_source_vector_hash": build.desired_source_vector_hash,
        "current_context_vector_hash": (build.current_source_context_vector_hash),
        "desired_context_vector_hash": (build.desired_source_context_vector_hash),
        "targets": monolith_override("_profile_build_target_coordinates", _profile_build_target_coordinates)(build),
        "evidence_wave_count": (len(batch_plan.evidence_waves) if batch_plan is not None else -1),
        "compact_wave_count": (len(batch_plan.compact_waves) if batch_plan is not None else -1),
        "evidence_worker_count": (
            monolith_override("_provider_directory_profile_max_wave_width", _provider_directory_profile_max_wave_width)(
                batch_plan.evidence_waves
            )
            if batch_plan is not None
            else -1
        ),
        "compact_worker_count": (
            monolith_override("_provider_directory_profile_max_wave_width", _provider_directory_profile_max_wave_width)(
                batch_plan.compact_waves
            )
            if batch_plan is not None
            else -1
        ),
    }


def _assert_provider_directory_profile_capacity_build(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    build: _ProviderDirectoryProfileBuild,
    evidence_build_fence: ProviderDirectoryArtifactBuildFence,
    profile_build_fence: ProviderDirectoryArtifactBuildFence,
) -> None:
    """Bind the resolved build and target locks to the admitted geometry."""
    geometry = monolith_override("profile_capacity", profile_capacity).revalidate_capacity_geometry(admission.geometry)
    execution = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").get()
    expected_identity_by_name = monolith_override(
        "_expected_profile_capacity_identity", _expected_profile_capacity_identity
    )(
        admission,
        geometry,
    )
    observed_identity_by_name = monolith_override(
        "_observed_profile_capacity_identity", _observed_profile_capacity_identity
    )(
        build,
        evidence_build_fence,
        profile_build_fence,
    )
    if expected_identity_by_name != observed_identity_by_name or (
        execution is None or execution.attestation.profile_input_digest != geometry.profile_input_digest
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_build_identity_changed")
    admitted_geometry_identity = (
        "verified",
        monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(geometry),
        monolith_override("profile_capacity", profile_capacity).canonical_capacity_geometry_json(geometry),
    )
    if (
        monolith_override(
            "_provider_directory_profile_capacity_geometry_identity",
            _provider_directory_profile_capacity_geometry_identity,
        )(
            status=build.capacity_geometry_status,
            geometry_hash=build.capacity_geometry_hash,
            geometry_json=build.capacity_geometry_json,
        )
        != admitted_geometry_identity
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_build_geometry_changed")


def _provider_directory_profile_replay_timestamp(
    candidate: Any,
    field_name: str,
) -> datetime.datetime:
    if (
        not isinstance(candidate, monolith_override("datetime", datetime).datetime)
        or candidate.tzinfo is None
        or candidate.utcoffset() is None
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_timestamp_invalid:" + field_name)
    return candidate.astimezone(monolith_override("datetime", datetime).timezone.utc)


def _profile_receipt_targets(receipt: Mapping[str, Any]) -> dict[str, dict[str, str]]:
    from process.provider_directory_profile_capacity_geometry_contract import validated_capacity_targets

    return validated_capacity_targets(monolith_attr("_json_object")(receipt.get("targets_json")))
