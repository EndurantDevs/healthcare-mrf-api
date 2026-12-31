# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile affected-NPI stage projection and window helpers."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_payload_custody as profile_payload_custody
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale as ProviderDirectoryArtifactBuildStale,
)
from process.importers.provider_directory.publication import _coerce_rowcount as _coerce_rowcount
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileBuild as _ProviderDirectoryProfileBuild,
)
from process.importers.provider_directory.publication import (
    _ProviderDirectoryProfileCapacityAdmission as _ProviderDirectoryProfileCapacityAdmission,
)

__all__ = (
    "_admit_affected_npi_projection",
    "_affected_npi_payload_transaction",
    "_affected_npi_projection_values",
    "_analyze_affected_npi_stage",
    "_execute_affected_npi_insert",
    "_populate_affected_npi_delta",
    "_populate_affected_npi_sources",
    "_populate_affected_npi_stage",
    "_populate_affected_npi_windows",
    "_validated_affected_npi_insert",
)


def _affected_npi_projection_values(
    projection_row: Any,
) -> tuple[int, int]:
    """Decode one affected-NPI projection row and enforce eight-byte NPIs."""
    if projection_row is None:
        raise RuntimeError("provider_directory_profile_affected_projection_missing")
    projection_map = monolith_attr("_pagination_checkpoint_row_mapping")(projection_row)
    try:
        projected_rows = int(projection_map["projected_rows"])
        projected_logical_bytes = int(projection_map["projected_logical_bytes"])
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("provider_directory_profile_affected_projection_invalid") from exc
    if projected_rows < 0 or projected_logical_bytes != projected_rows * 8:
        raise RuntimeError("provider_directory_profile_affected_projection_invalid")
    return projected_rows, projected_logical_bytes


async def _admit_affected_npi_projection(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    build: _ProviderDirectoryProfileBuild,
    affected_stage: str,
    affected_ref: str,
    projected_rows: int,
    projected_logical_bytes: int,
) -> None:
    """Reserve relation scratch and WAL after checkpoint ownership is held."""
    existing_rows = int(await monolith_override("db", db).scalar(f"SELECT count(*) FROM {affected_ref};") or 0)
    maximum_rows = min(
        admission.geometry.max_affected_npis,
        admission.geometry.max_profile_rows,
    )
    if existing_rows + projected_rows > maximum_rows:
        raise RuntimeError("provider_directory_profile_capacity_affected_rows_projected")
    affected_stage_oid = await monolith_attr("_require_provider_directory_profile_stage_oid")(
        build.schema,
        affected_stage,
    )
    await monolith_attr("_project_provider_directory_profile_scratch_window")(
        "affected_npi_stage",
        affected_ref,
        affected_stage_oid,
        inserted_rows=projected_rows,
        inserted_logical_bytes=projected_logical_bytes,
        expected_persistence="p",
    )


def _validated_affected_npi_insert(inserted_rows, projected_rows, expected_rows):
    """Require the admitted affected window to retain its exact row count."""
    if inserted_rows > projected_rows:
        raise RuntimeError("provider_directory_profile_affected_projection_exceeded")
    if expected_rows is not None and inserted_rows != expected_rows:
        raise monolith_override("ProviderDirectoryArtifactBuildStale", ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_affected_window_changed"
        )
    return inserted_rows


async def _execute_affected_npi_insert(
    build: _ProviderDirectoryProfileBuild,
    *,
    projection_sql: str,
    insert_sql: str,
    params: Mapping[str, Any],
    expected_rows: int | None = None,
) -> int:
    """Pre-admit one exact affected-NPI write under the signed geometry."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    active_db = monolith_override("db", db)
    coerce_rowcount = monolith_override("_coerce_rowcount", _coerce_rowcount)
    if admission is None:
        return coerce_rowcount(await active_db.status(insert_sql, **dict(params)))
    affected_stage = build.affected_npi_stage
    if affected_stage is None:
        raise RuntimeError("provider_directory_profile_affected_stage_missing")
    affected_ref = monolith_attr("_provider_directory_profile_build_ref")(build, affected_stage)
    custody_mod = monolith_override("profile_payload_custody", profile_payload_custody)
    async with monolith_attr("_profile_capacity_mutation_window")("affected_npi_stage", (affected_ref,)):
        await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
            admission, control_operation_counts={"affected_npi_payload": 1}
        )
        custody = custody_mod.statement(insert_sql, dict(params)) if admission.geometry.bounded_admission else None
        transaction = monolith_override("_affected_npi_payload_transaction", _affected_npi_payload_transaction)(
            build, projection_sql, insert_sql, params, expected_rows, custody
        )
        async with transaction:
            await monolith_attr("_assert_provider_directory_profile_stage_storage_identity")(
                build, stage_table=affected_stage, stage_field="affected_npi_stage"
            )
            projection_row = await active_db.first(projection_sql, **dict(params))
            projected_rows, projected_logical_bytes = monolith_override(
                "_affected_npi_projection_values", _affected_npi_projection_values
            )(projection_row)
            await monolith_override("_admit_affected_npi_projection", _admit_affected_npi_projection)(
                admission, build, affected_stage, affected_ref, projected_rows, projected_logical_bytes
            )
            inserted_rows = (
                await custody_mod.execute(monolith_module(), custody)
                if custody is not None
                else coerce_rowcount(await active_db.status(insert_sql, **dict(params)))
            )
            return monolith_override("_validated_affected_npi_insert", _validated_affected_npi_insert)(
                inserted_rows, projected_rows, expected_rows
            )


def _affected_npi_payload_transaction(build, projection_sql, insert_sql, params, expected_rows, custody):
    """Keep the legacy boundary; tag only bounded payload groups for their native owner."""
    if custody is None:
        return monolith_attr("_provider_directory_profile_capacity_transaction")()
    return monolith_attr("_provider_directory_profile_capacity_transaction")(
        control_identity=("affected_npi_payload", build, projection_sql, insert_sql, params, expected_rows),
        statement_custody=custody,
    )


async def _populate_affected_npi_sources(
    build: _ProviderDirectoryProfileBuild,
    affected_ref: str,
    evidence_target_ref: str,
) -> int:
    """Populate affected NPIs from refreshed and removed source evidence."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None and admission.geometry.bounded_admission:
        total = 0
        for source_id in sorted(set(build.source_ids) | set(build.removed_source_ids)):
            total += await monolith_override("_populate_affected_npi_windows", _populate_affected_npi_windows)(
                build,
                affected_ref,
                evidence_target_ref,
                predicate="evidence.source_id = :source_id",
                params={"source_id": source_id},
            )
        return total
    insert_sql = monolith_override("profile_artifact", profile_artifact).affected_npi_source_insert_sql(
        evidence_ref=evidence_target_ref,
        affected_npi_ref=affected_ref,
    )
    count_sql = monolith_override("profile_artifact", profile_artifact).affected_npi_source_count_sql(
        evidence_ref=evidence_target_ref,
        affected_npi_ref=affected_ref,
    )
    inserted_count = 0
    for source_id in sorted(set(build.source_ids) | set(build.removed_source_ids)):
        inserted_count += await monolith_attr("_execute_provider_directory_profile_affected_npi_insert")(
            build,
            projection_sql=count_sql,
            insert_sql=insert_sql,
            params={"source_id": source_id},
        )
    return inserted_count


async def _populate_affected_npi_delta(
    build: _ProviderDirectoryProfileBuild,
    affected_ref: str,
    evidence_stage_ref: str,
) -> int:
    """Populate affected NPIs introduced by the staged evidence delta."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is not None and admission.geometry.bounded_admission:
        return await monolith_override("_populate_affected_npi_windows", _populate_affected_npi_windows)(
            build, affected_ref, evidence_stage_ref, predicate="TRUE", params={}
        )
    return await monolith_attr("_execute_provider_directory_profile_affected_npi_insert")(
        build,
        projection_sql=monolith_override("profile_artifact", profile_artifact).affected_npi_delta_count_sql(
            evidence_stage_ref=evidence_stage_ref,
            affected_npi_ref=affected_ref,
        ),
        insert_sql=monolith_override("profile_artifact", profile_artifact).affected_npi_delta_insert_sql(
            evidence_stage_ref=evidence_stage_ref,
            affected_npi_ref=affected_ref,
        ),
        params={},
    )


async def _populate_affected_npi_windows(build, affected_ref, evidence_ref, *, predicate, params):
    """Keep distinct-NPI selection exact while bounding each logged insert."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    after_npi, total = None, 0
    cursor = "(CAST(:after_npi AS bigint) IS NULL OR evidence.npi > CAST(:after_npi AS bigint))"
    unseen = f"NOT EXISTS (SELECT 1 FROM {affected_ref} AS affected WHERE affected.npi = evidence.npi)"
    while True:
        window_params_by_name = {
            **params,
            "after_npi": after_npi,
            "window_size": admission.geometry.artifact_scope_batch_size,
        }
        candidate = (
            f"SELECT DISTINCT evidence.npi FROM {evidence_ref} AS evidence "
            f"WHERE ({predicate}) AND {cursor} AND {unseen} ORDER BY evidence.npi LIMIT :window_size"
        )
        projection_row = await monolith_override("db", db).first(
            f"SELECT count(*)::bigint AS row_count, MAX(npi) AS last_npi FROM ({candidate}) AS selected;",
            **window_params_by_name,
        )
        if projection_row is None:
            raise RuntimeError("provider_directory_profile_affected_projection_missing")
        projection_by_field = monolith_attr("_pagination_checkpoint_row_mapping")(projection_row)
        row_count, last_npi = int(projection_by_field["row_count"]), projection_by_field["last_npi"]
        if row_count == 0:
            return total
        if (
            not 0 < row_count <= admission.geometry.artifact_scope_batch_size
            or last_npi is None
            or (after_npi is not None and last_npi <= after_npi)
        ):
            raise RuntimeError("provider_directory_profile_affected_window_cursor_invalid")
        window_params_by_name["last_npi"] = last_npi
        selected = (
            f"SELECT DISTINCT evidence.npi FROM {evidence_ref} AS evidence "
            f"WHERE ({predicate}) AND {cursor} AND {unseen} AND evidence.npi <= :last_npi"
        )
        count_sql = (
            f"SELECT count(*)::bigint AS projected_rows, (count(*) * 8)::bigint AS projected_logical_bytes "
            f"FROM ({selected}) AS projected_npis;"
        )
        inserted = await monolith_attr("_execute_provider_directory_profile_affected_npi_insert")(
            build,
            projection_sql=count_sql,
            insert_sql=f"INSERT INTO {affected_ref} (npi) SELECT npi FROM ({selected}) AS projected_npis ORDER BY npi;",
            params=window_params_by_name,
            expected_rows=row_count,
        )
        total += inserted
        after_npi = last_npi


async def _analyze_affected_npi_stage(
    build: _ProviderDirectoryProfileBuild,
    affected_ref: str,
) -> None:
    """Analyze and reverify the admitted affected-NPI relation."""
    capacity_admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if capacity_admission is not None:
        await monolith_attr("_reserve_provider_directory_profile_wal_budget")(
            capacity_admission,
            control_operation_counts={"affected_npi_analyze": 1},
        )
    await monolith_attr("_provider_directory_profile_capacity_status")(f"ANALYZE {affected_ref};")
    if capacity_admission is None:
        return
    affected_rows = int(await monolith_override("db", db).scalar(f"SELECT count(*) FROM {affected_ref};") or 0)
    await monolith_attr("_assert_provider_directory_profile_capacity_scratch")(
        "affected_npi_stage",
        (affected_ref,),
        observed_rows=affected_rows,
        maximum_rows=min(
            capacity_admission.geometry.max_affected_npis,
            capacity_admission.geometry.max_profile_rows,
        ),
    )


async def _populate_affected_npi_stage(
    build: _ProviderDirectoryProfileBuild,
) -> int:
    """Materialize the exact NPI set touched by one source delta."""

    if build.materialization_mode != "source_delta" or build.affected_npi_stage is None:
        return 0
    affected_ref = monolith_attr("_provider_directory_profile_build_ref")(
        build,
        build.affected_npi_stage,
    )
    evidence_target_ref = monolith_attr("_provider_directory_profile_build_ref")(
        build,
        monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
    )
    evidence_stage_ref = monolith_attr("_provider_directory_profile_build_ref")(
        build,
        build.evidence_stage,
    )
    _observe_profile_capacity_wave = monolith_attr("_observe_profile_capacity_wave")
    async with _observe_profile_capacity_wave(
        "affected_npi",
        {"affected_npi_stage": affected_ref},
        coordinate_by_field={"wave": 1},
    ):
        inserted_count = await monolith_override("_populate_affected_npi_sources", _populate_affected_npi_sources)(
            build,
            affected_ref,
            evidence_target_ref,
        )
        inserted_count += await monolith_override("_populate_affected_npi_delta", _populate_affected_npi_delta)(
            build,
            affected_ref,
            evidence_stage_ref,
        )
        await monolith_override("_analyze_affected_npi_stage", _analyze_affected_npi_stage)(build, affected_ref)
    return inserted_count
