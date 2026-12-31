# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Profile delta deletion projections, locked state setup, and target window replacement."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity_cutover as profile_capacity_cutover
from process.importers.provider_directory.artifacts.profile_delta_forecast import (
    _persist_provider_directory_profile_cutover_forecast,
    _provider_directory_profile_delta_capacity_projection,
)
from process.importers.provider_directory.artifacts.profile_delta_receipt import (
    _assert_provider_directory_profile_delta_identity,
    _is_provider_directory_profile_delta_committed,
    _profile_delta_relation_refs,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryPreparedProfileDelta,
    _coerce_rowcount,
    _ProviderDirectoryProfileCapacityAdmission,
    _ProviderDirectoryProfileCutoverCapacityForecast,
    _ProviderDirectoryProfileServingState,
)

__all__ = (
    "_ProfileDeltaLockedState",
    "_ProfileDeltaRelations",
    "_ProfileDeltaTargetBytes",
    "_apply_profile_delta_target_rows",
    "_is_profile_delta_receipt_replay",
    "_lock_profile_delta_relations",
    "_prepare_profile_delta_capacity",
    "_profile_delta_deletion_projection",
    "_profile_delta_evidence_deletion",
    "_profile_delta_locked_state",
    "_profile_delta_profile_deletion",
    "_profile_delta_relations",
    "_profile_delta_target_wal_start_lsn",
    "_provider_directory_profile_delta_counts",
    "_replace_profile_delta_evidence",
    "_replace_profile_delta_profiles",
    "_replace_profile_target_windows",
    "_validate_profile_delta_serving_state",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


async def _profile_delta_deletion_projection(
    projection_sql: str,
    missing_error: str,
    params_by_name: Mapping[str, Any] | None = None,
) -> tuple[int, int]:
    """Return exact rows and logical bytes deleted by one delta relation."""
    projection_row = await monolith_override("db", db).first(
        projection_sql,
        **dict(params_by_name or {}),
    )
    if projection_row is None:
        raise RuntimeError(missing_error)
    projection_map = monolith_attr("_pagination_checkpoint_row_mapping")(projection_row)
    return (
        int(projection_map["row_count"]),
        int(projection_map["logical_bytes"]),
    )


async def _profile_delta_evidence_deletion(
    refs_by_name: Mapping[str, str],
    changed_source_ids: list[str],
) -> tuple[int, int]:
    """Project evidence rows and logical bytes removed by source scope."""
    return await _override(_profile_delta_deletion_projection)(
        f"""
        SELECT count(*)::bigint AS row_count,
               COALESCE(sum(pg_column_size(evidence)), 0)::bigint
                   AS logical_bytes
          FROM {refs_by_name["evidence_target"]} AS evidence
         WHERE source_id = ANY(CAST(:changed_source_ids AS varchar[]));
        """,
        "provider_directory_profile_delta_evidence_projection_missing",
        {"changed_source_ids": changed_source_ids},
    )


async def _profile_delta_profile_deletion(
    refs_by_name: Mapping[str, str],
) -> tuple[int, int]:
    """Project compact rows and logical bytes removed by affected NPIs."""
    return await _override(_profile_delta_deletion_projection)(
        f"""
        SELECT count(*)::bigint AS row_count,
               COALESCE(sum(pg_column_size(profile)), 0)::bigint
                   AS logical_bytes
          FROM {refs_by_name["profile_target"]} AS profile
          JOIN {refs_by_name["affected"]} AS affected
            ON affected.npi = profile.npi;
        """,
        "provider_directory_profile_delta_profile_projection_missing",
    )


async def _provider_directory_profile_delta_counts(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> dict[str, int]:
    """Count the exact serving and staged rows for one prepared delta."""

    refs_by_name = _override(_profile_delta_relation_refs)(profile_delta)
    changed_source_ids = sorted(set(profile_delta.refresh_source_ids) | set(profile_delta.removed_source_ids))
    evidence_inserted = int(
        await monolith_override("db", db).scalar(f"SELECT count(*) FROM {refs_by_name['evidence_stage']};") or 0
    )
    evidence_deleted, evidence_deleted_logical_bytes = await _override(_profile_delta_evidence_deletion)(
        refs_by_name,
        changed_source_ids,
    )
    profile_inserted = int(
        await monolith_override("db", db).scalar(f"SELECT count(*) FROM {refs_by_name['profile_stage']};") or 0
    )
    profile_deleted, profile_deleted_logical_bytes = await _override(_profile_delta_profile_deletion)(refs_by_name)
    evidence_rows = profile_delta.expected_evidence_rows - evidence_deleted + evidence_inserted
    profile_rows = profile_delta.expected_profile_rows - profile_deleted + profile_inserted
    if evidence_rows < 0 or profile_rows < 0:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_count_invalid")
    return {
        "evidence_rows": evidence_rows,
        "profile_rows": profile_rows,
        "evidence_inserted": evidence_inserted,
        "evidence_deleted": evidence_deleted,
        "evidence_deleted_logical_bytes": (evidence_deleted_logical_bytes),
        "profile_inserted": profile_inserted,
        "profile_deleted": profile_deleted,
        "profile_deleted_logical_bytes": (profile_deleted_logical_bytes),
    }


@dataclass(frozen=True, slots=True)
class _ProfileDeltaRelations:
    """Qualified relation references used by one delta transaction."""

    receipt: str
    evidence_target: str
    profile_target: str
    evidence_stage: str
    profile_stage: str
    affected_npi_stage: str


@dataclass(frozen=True, slots=True)
class _ProfileDeltaTargetBytes:
    """Observed target relation bytes after delta DML."""

    evidence_after: int
    profile_after: int


@dataclass(frozen=True, slots=True)
class _ProfileDeltaLockedState:
    """Locked base state and counts for one non-replay delta."""

    receipt_ref: str
    serving_state: _ProviderDirectoryProfileServingState
    relations: _ProfileDeltaRelations
    counts_by_name: Mapping[str, int]


def _profile_delta_relations(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> _ProfileDeltaRelations:
    """Return all qualified relation references for one prepared delta."""
    return _override(_ProfileDeltaRelations)(
        receipt=monolith_attr("_provider_directory_profile_delta_receipt_ref")(profile_delta.schema),
        evidence_target=monolith_attr("_unscoped_qt")(
            profile_delta.schema,
            monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
        ),
        profile_target=monolith_attr("_unscoped_qt")(
            profile_delta.schema,
            monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
        ),
        evidence_stage=monolith_attr("_unscoped_qt")(
            profile_delta.schema,
            profile_delta.evidence_stage,
        ),
        profile_stage=monolith_attr("_unscoped_qt")(
            profile_delta.schema,
            profile_delta.profile_stage,
        ),
        affected_npi_stage=monolith_attr("_unscoped_qt")(
            profile_delta.schema,
            profile_delta.affected_npi_stage,
        ),
    )


async def _is_profile_delta_receipt_replay(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    receipt_ref: str,
) -> bool:
    """Return whether an exact committed receipt makes this a replay."""
    existing_receipt = await monolith_override("db", db).first(
        f"SELECT * FROM {receipt_ref} WHERE build_id = :build_id FOR UPDATE;",
        build_id=profile_delta.build_id,
    )
    if existing_receipt is None:
        return False
    if not monolith_attr("_is_provider_directory_profile_delta_receipt_matching")(
        monolith_attr("_pagination_checkpoint_row_mapping")(existing_receipt),
        profile_delta,
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_receipt_conflict")
    if not await _override(_is_provider_directory_profile_delta_committed)(profile_delta):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_receipt_incomplete")
    return True


def _validate_profile_delta_serving_state(
    serving_state: _ProviderDirectoryProfileServingState | None,
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> None:
    """Require the locked serving row to match the prepared delta base."""
    if (
        serving_state is None
        or (serving_state.status, serving_state.operation) not in {("published", "publish"), ("purged", "purge")}
        or serving_state.generation_id != profile_delta.from_generation_id
        or serving_state.source_vector_hash != profile_delta.from_source_vector_hash
        or serving_state.source_context_vector_hash != profile_delta.from_source_context_vector_hash
        or serving_state.profile_as_of != (profile_delta.from_profile_as_of or profile_delta.profile_as_of)
        or serving_state.capacity_geometry_status != profile_delta.from_capacity_geometry_status
        or serving_state.capacity_geometry_hash != profile_delta.from_capacity_geometry_hash
        or serving_state.capacity_geometry_json != profile_delta.from_capacity_geometry_json
        or serving_state.targets != profile_delta.targets
        or serving_state.evidence_rows != profile_delta.expected_evidence_rows
        or serving_state.profile_rows != profile_delta.expected_profile_rows
    ):
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_delta_serving_generation_changed"
        )


async def _lock_profile_delta_relations(
    relations: _ProfileDeltaRelations,
) -> None:
    """Lock serving targets for writes and prepared stages for reads."""
    for relation_ref in (
        relations.evidence_target,
        relations.profile_target,
    ):
        await monolith_override("db", db).status(f"LOCK TABLE {relation_ref} IN SHARE ROW EXCLUSIVE MODE NOWAIT;")
    for stage_ref in (
        relations.evidence_stage,
        relations.profile_stage,
        relations.affected_npi_stage,
    ):
        await monolith_override("db", db).status(f"LOCK TABLE {stage_ref} IN SHARE MODE NOWAIT;")


async def _profile_delta_locked_state(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> _ProfileDeltaLockedState | None:
    """Lock and validate the exact base state, or identify a replay."""
    await _override(_assert_provider_directory_profile_delta_identity)(profile_delta)
    receipt_ref = monolith_attr("_provider_directory_profile_delta_receipt_ref")(profile_delta.schema)
    if await _override(_is_profile_delta_receipt_replay)(profile_delta, receipt_ref):
        return None
    serving_state = await monolith_attr("_provider_directory_profile_serving_state")(
        profile_delta.schema,
        for_update=True,
    )
    _override(_validate_profile_delta_serving_state)(serving_state, profile_delta)
    relations = _override(_profile_delta_relations)(profile_delta)
    await _override(_lock_profile_delta_relations)(relations)
    await _override(_assert_provider_directory_profile_delta_identity)(profile_delta)
    await monolith_attr("_assert_provider_directory_profile_delta_stage_content")(profile_delta)
    return _override(_ProfileDeltaLockedState)(
        receipt_ref=receipt_ref,
        serving_state=serving_state,
        relations=relations,
        counts_by_name=(await _override(_provider_directory_profile_delta_counts)(profile_delta)),
    )


async def _prepare_profile_delta_capacity(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts_by_name: Mapping[str, int],
    serving_state: _ProviderDirectoryProfileServingState,
    capacity_admission: _ProviderDirectoryProfileCapacityAdmission | None,
    pending_commit_items: int,
) -> _ProviderDirectoryProfileCutoverCapacityForecast:
    """Validate row caps, reserve WAL, and persist the cutover forecast."""
    if capacity_admission is not None and (
        counts_by_name["evidence_rows"] > capacity_admission.geometry.max_evidence_rows
        or counts_by_name["profile_rows"] > capacity_admission.geometry.max_profile_rows
    ):
        raise RuntimeError("provider_directory_profile_capacity_serving_rows_exceeded")
    capacity_forecast = await _override(_provider_directory_profile_delta_capacity_projection)(
        profile_delta,
        counts_by_name,
        serving_state,
        pending_commit_items=pending_commit_items,
    )
    if capacity_forecast is None or capacity_admission is None:
        raise RuntimeError("provider_directory_profile_capacity_forecast_required")
    await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
        capacity_admission,
        relation_wal_bytes={}
        if capacity_admission.geometry.bounded_admission
        else {
            target_projection.relation_name: target_projection.wal_bytes
            for target_projection in (capacity_forecast.target_projection.targets)
        },
        metadata_wal_bytes=(
            capacity_forecast.metadata_projection.wal_bytes
            + capacity_forecast.metadata_projection.commit_envelope_bytes
        ),
    )
    if capacity_admission.geometry.bounded_admission:
        capacity_admission.wal_tracker.target_bytes_before.update(
            evidence_target=capacity_forecast.evidence_target_bytes_before,
            profile_target=capacity_forecast.profile_target_bytes_before,
        )
    await _override(_persist_provider_directory_profile_cutover_forecast)(
        profile_delta,
        capacity_forecast,
    )
    return capacity_forecast


async def _profile_delta_target_wal_start_lsn() -> str:
    """Return the non-empty WAL position immediately before target DML."""
    target_wal_start_lsn = str(
        await monolith_override("db", db).scalar("SELECT pg_current_wal_insert_lsn()::text;") or ""
    )
    if not target_wal_start_lsn:
        raise RuntimeError("provider_directory_profile_target_wal_start_missing")
    return target_wal_start_lsn


async def _replace_profile_target_windows(
    relation_name: str,
    target_ref: str,
    stage_ref: str,
    *,
    key_column: str,
    key_type: str,
    columns: Iterable[str],
    delete_predicate: str,
    params: Mapping[str, Any],
) -> tuple[int, int]:
    """Replace one locked target in finite keysets on the owner's transaction."""
    return await monolith_override("profile_capacity_cutover", profile_capacity_cutover).replace_target_windows(
        monolith_module(),
        relation_name,
        target_ref,
        stage_ref,
        key_column=key_column,
        key_type=key_type,
        columns=columns,
        delete_predicate=delete_predicate,
        params=params,
    )


async def _replace_profile_delta_evidence(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    relations: _ProfileDeltaRelations,
) -> tuple[int, int]:
    """Delete changed sources and insert their staged evidence."""
    changed_source_ids = sorted(set(profile_delta.refresh_source_ids) | set(profile_delta.removed_source_ids))
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None and admission.geometry.bounded_admission:
        return await _override(_replace_profile_target_windows)(
            "evidence_target",
            relations.evidence_target,
            relations.evidence_stage,
            key_column="evidence_key",
            key_type="char(32)",
            columns=monolith_override("profile_artifact", profile_artifact).profile_evidence_columns(),
            delete_predicate="target.source_id = ANY(CAST(:changed_source_ids AS varchar[]))",
            params={"changed_source_ids": changed_source_ids},
        )
    deleted_evidence = _override(_coerce_rowcount)(
        await monolith_override("db", db).status(
            f"DELETE FROM {relations.evidence_target} "
            "WHERE source_id = ANY("
            "CAST(:refresh_and_removed_source_ids AS varchar[]));",
            refresh_and_removed_source_ids=changed_source_ids,
        )
    )
    evidence_columns = ", ".join(
        monolith_attr("_q")(column)
        for column in monolith_override("profile_artifact", profile_artifact).profile_evidence_columns()
    )
    inserted_evidence = _override(_coerce_rowcount)(
        await monolith_override("db", db).status(
            f"INSERT INTO {relations.evidence_target} "
            f"({evidence_columns}) SELECT {evidence_columns} "
            f"FROM {relations.evidence_stage};"
        )
    )
    return deleted_evidence, inserted_evidence


async def _replace_profile_delta_profiles(
    relations: _ProfileDeltaRelations,
) -> tuple[int, int]:
    """Delete affected compact rows and insert their staged replacements."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None and admission.geometry.bounded_admission:
        return await _override(_replace_profile_target_windows)(
            "profile_target",
            relations.profile_target,
            relations.profile_stage,
            key_column="npi",
            key_type="bigint",
            columns=monolith_override("profile_artifact", profile_artifact).profile_columns(),
            delete_predicate=f"EXISTS (SELECT 1 FROM {relations.affected_npi_stage} AS affected WHERE affected.npi = target.npi)",
            params={},
        )
    deleted_profiles = _override(_coerce_rowcount)(
        await monolith_override("db", db).status(
            f"DELETE FROM {relations.profile_target} AS profile "
            f"USING {relations.affected_npi_stage} AS affected "
            "WHERE affected.npi = profile.npi;"
        )
    )
    profile_columns = ", ".join(
        monolith_attr("_q")(column)
        for column in monolith_override("profile_artifact", profile_artifact).profile_columns()
    )
    inserted_profiles = _override(_coerce_rowcount)(
        await monolith_override("db", db).status(
            f"INSERT INTO {relations.profile_target} "
            f"({profile_columns}) SELECT {profile_columns} "
            f"FROM {relations.profile_stage};"
        )
    )
    return deleted_profiles, inserted_profiles


async def _apply_profile_delta_target_rows(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    relations: _ProfileDeltaRelations,
    expected_counts_by_name: Mapping[str, int],
) -> None:
    """Replace changed evidence and affected compact profiles exactly once."""
    deleted_evidence, inserted_evidence = await _override(_replace_profile_delta_evidence)(profile_delta, relations)
    deleted_profiles, inserted_profiles = await _override(_replace_profile_delta_profiles)(relations)
    observed_counts_by_name = {
        "evidence_deleted": deleted_evidence,
        "evidence_inserted": inserted_evidence,
        "profile_deleted": deleted_profiles,
        "profile_inserted": inserted_profiles,
    }
    if any(observed_counts_by_name[name] != expected_counts_by_name[name] for name in observed_counts_by_name):
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_delta_rowcount_changed")
