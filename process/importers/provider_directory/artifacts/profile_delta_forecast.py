# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Profile delta TOAST/WAL layout observation, capacity forecast, and forecast persistence."""

from __future__ import annotations

import datetime
import json
from collections.abc import Mapping
from dataclasses import asdict
from typing import Any

from db.models import db
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity as profile_capacity
from process.importers.provider_directory.artifacts.profile_delta_receipt import _profile_cutover_hash_domain
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryPreparedProfileDelta,
    _coerce_rowcount,
    _identity_hash,
    _ProfileCutoverObservation,
    _ProfileCutoverRefs,
    _ProfileMetadataCutoverInput,
    _ProfileTargetCutoverInput,
    _ProfileTargetCutoverProjection,
    _ProviderDirectoryProfileCapacityAdmission,
    _ProviderDirectoryProfileCapacityLayout,
    _ProviderDirectoryProfileCutoverCapacityForecast,
    _ProviderDirectoryProfileRelationStorageLayout,
    _ProviderDirectoryProfileServingState,
)

__all__ = (
    "_add_profile_cutover_forecast_layouts",
    "_checked_serialized_metadata_payload_bytes",
    "_is_retained_cutover_forecast_matching",
    "_persist_provider_directory_profile_cutover_forecast",
    "_profile_cutover_forecast",
    "_profile_cutover_forecast_payload",
    "_profile_cutover_layout_pair",
    "_profile_cutover_metadata_input",
    "_profile_cutover_metadata_layouts",
    "_profile_cutover_metadata_payload_bytes",
    "_profile_cutover_metadata_projection",
    "_profile_cutover_metadata_toast_counts",
    "_profile_cutover_observation",
    "_profile_cutover_refs",
    "_profile_cutover_target_layouts",
    "_profile_evidence_cutover_input",
    "_profile_target_cutover_input",
    "_profile_target_cutover_projection",
    "_profile_toast_chunk_sql",
    "_profile_toast_column_queries",
    "_provider_directory_profile_current_wal_bytes",
    "_provider_directory_profile_cutover_layout_payload",
    "_provider_directory_profile_delta_capacity_projection",
    "_provider_directory_profile_toast_chunk_count",
    "_validate_profile_cutover_budget",
    "_validate_profile_cutover_database",
)


def _override(default: Any) -> Any:
    return monolith_override(default.__name__, default)


def _profile_toast_chunk_sql(
    source_sql: str,
    chunk_queries: str,
    compression_queries: str,
    toast_ref: str,
) -> str:
    """Return the exact chunk and compression projection query."""
    return f"""
    WITH exact_rows AS MATERIALIZED (
        {source_sql}
    ), candidate_chunks AS (
        {chunk_queries}
    ), toast_ids AS MATERIALIZED (
        SELECT DISTINCT chunk_id
          FROM candidate_chunks
         WHERE chunk_id IS NOT NULL
    ), compression_methods AS (
        {compression_queries}
    )
    SELECT (
               SELECT count(*)::bigint
                 FROM {toast_ref} AS toast_chunk
                 JOIN toast_ids
                   ON toast_ids.chunk_id = toast_chunk.chunk_id
           ) AS toast_chunk_count,
           COALESCE(
               (
                   SELECT array_agg(
                              DISTINCT compression_method
                              ORDER BY compression_method
                          )
                     FROM compression_methods
                    WHERE compression_method IS NOT NULL
               ),
               CAST(ARRAY[] AS text[])
           ) AS compression_methods;
    """


def _profile_toast_column_queries(
    toastable_columns: tuple[str, ...],
) -> tuple[str, str]:
    """Return exact chunk-ID and compression projections for TOAST columns."""
    chunk_queries = " UNION ALL ".join(
        f"SELECT pg_column_toast_chunk_id(exact_rows.{monolith_attr('_q')(column_name)}) AS chunk_id FROM exact_rows"
        for column_name in toastable_columns
    )
    compression_queries = " UNION ALL ".join(
        f"SELECT pg_column_compression(exact_rows.{monolith_attr('_q')(column_name)}) AS compression_method FROM exact_rows"
        for column_name in toastable_columns
    )
    return chunk_queries, compression_queries


async def _provider_directory_profile_toast_chunk_count(
    *,
    source_sql: str,
    relation_oid: int,
    toast_oid: int | None,
    toastable_columns: tuple[str, ...],
    expected_compression: str,
    params: Mapping[str, Any] | None = None,
) -> int:
    """Count exact PG18 external chunks for a fixed, locked row scope."""

    if not toastable_columns or toast_oid is None:
        return 0
    if relation_oid < 1 or toast_oid < 1 or expected_compression not in {"pglz", "lz4"}:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_capacity_toast_identity_invalid"
        )
    toast_ref = monolith_attr("_unscoped_qt")(
        "pg_toast",
        f"pg_toast_{relation_oid}",
    )
    chunk_queries, compression_queries = _override(_profile_toast_column_queries)(toastable_columns)
    chunk_row = await monolith_override("db", db).first(
        _override(_profile_toast_chunk_sql)(
            source_sql,
            chunk_queries,
            compression_queries,
            toast_ref,
        ),
        **dict(params or {}),
    )
    if chunk_row is None:
        raise RuntimeError("provider_directory_profile_capacity_toast_projection_missing")
    chunk_map = monolith_attr("_pagination_checkpoint_row_mapping")(chunk_row)
    compression_methods = tuple(chunk_map["compression_methods"] or ())
    if any(compression_method != expected_compression for compression_method in compression_methods):
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_capacity_toast_compression_changed"
        )
    chunk_count = int(chunk_map["toast_chunk_count"])
    if chunk_count < 0:
        raise RuntimeError("provider_directory_profile_capacity_toast_projection_invalid")
    return chunk_count


async def _provider_directory_profile_current_wal_bytes(
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> int:
    wal_bytes = int(
        await monolith_override("db", db).scalar(
            """
            SELECT pg_wal_lsn_diff(
                       pg_current_wal_insert_lsn(),
                       CAST(CAST(:initial_wal_lsn AS text) AS pg_lsn)
                   )::bigint;
            """,
            initial_wal_lsn=admission.initial_wal_lsn,
        )
        or 0
    )
    if wal_bytes < 0:
        raise RuntimeError("provider_directory_profile_capacity_wal_bytes_invalid")
    offset_bytes = getattr(admission, "initial_wal_offset_bytes", 0)
    if type(offset_bytes) is not int or offset_bytes < 0:
        raise RuntimeError("provider_directory_profile_capacity_wal_offset_invalid")
    return wal_bytes + offset_bytes


def _checked_serialized_metadata_payload_bytes(payload: Mapping[str, Any], *, fixed_row_overhead: int) -> int:
    def timestamp_json_value(value: Any) -> str:
        """Estimate only supported timestamps without changing their SQL values."""
        if isinstance(value, monolith_override("datetime", datetime).datetime):
            return value.isoformat()
        raise TypeError(f"Unsupported metadata value: {type(value).__name__}")

    encoded_payload = monolith_override("json", json).dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
        default=timestamp_json_value,
    )
    payload_upper_bytes = len(encoded_payload.encode("ascii")) + fixed_row_overhead
    if (
        fixed_row_overhead < 0
        or payload_upper_bytes
        > monolith_override("profile_capacity", profile_capacity).METADATA_PAYLOAD_UPPER_BOUND_BYTES
    ):
        raise RuntimeError("provider_directory_profile_capacity_metadata_payload_exceeded")
    return payload_upper_bytes


def _provider_directory_profile_cutover_layout_payload(
    layout: _ProviderDirectoryProfileCapacityLayout,
    *,
    inserted_toast_chunks: int | None = None,
    deleted_toast_chunks: int,
) -> dict[str, Any]:
    """Serialize logical coordinates and every numeric replay formula input."""
    payload: dict[str, Any] = {
        "schema": layout.schema_name,
        "name": layout.relation_name,
        "main_index_pages": layout.main_index_pages,
        "toast_index_pages": layout.toast_index_pages,
        "deleted_toast_chunks": deleted_toast_chunks,
    }
    if inserted_toast_chunks is not None:
        payload["inserted_toast_chunks"] = inserted_toast_chunks
    return payload


async def _validate_profile_cutover_database(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    serving_state: _ProviderDirectoryProfileServingState,
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> None:
    """Preserve admitted logical scope and PostgreSQL numeric assumptions."""
    await monolith_attr("_admission_database_guard")(admission.admitted_identity, admission.database_identity)


async def _profile_cutover_layout_pair(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    relation_name: str,
    schema: str,
    stage_table: str,
) -> tuple[_ProviderDirectoryProfileCapacityLayout, _ProviderDirectoryProfileCapacityLayout]:
    """Measure the named target and stage within the admitted numeric bounds."""
    target = await monolith_attr("_profile_capacity_named_layout")(admission.geometry, relation_name)
    stage = await monolith_attr("_provider_directory_profile_stage_layout")(schema, stage_table, lock_relation=False)
    if target.toastable_columns != stage.toastable_columns:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_capacity_stage_shape_changed:" + relation_name
        )
    return target, stage


async def _profile_cutover_target_layouts(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> dict[str, tuple[_ProviderDirectoryProfileCapacityLayout, _ProviderDirectoryProfileCapacityLayout]]:
    return {
        role + "_target": await _override(_profile_cutover_layout_pair)(
            admission, role + "_target", profile_delta.schema, stage
        )
        for role, stage in (("evidence", profile_delta.evidence_stage), ("profile", profile_delta.profile_stage))
    }


def _profile_cutover_refs(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
) -> _ProfileCutoverRefs:
    """Return quoted cutover relations and changed source IDs."""
    schema = profile_delta.schema
    return _override(_ProfileCutoverRefs)(
        evidence_target=monolith_attr("_unscoped_qt")(
            schema,
            monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
        ),
        profile_target=monolith_attr("_unscoped_qt")(
            schema,
            monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
        ),
        evidence_stage=monolith_attr("_unscoped_qt")(
            schema,
            profile_delta.evidence_stage,
        ),
        profile_stage=monolith_attr("_unscoped_qt")(
            schema,
            profile_delta.profile_stage,
        ),
        affected_npi=monolith_attr("_unscoped_qt")(
            schema,
            profile_delta.affected_npi_stage,
        ),
        changed_source_ids=sorted(set(profile_delta.refresh_source_ids) | set(profile_delta.removed_source_ids)),
    )


async def _profile_evidence_cutover_input(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts: Mapping[str, int],
    admission: _ProviderDirectoryProfileCapacityAdmission,
    refs: _ProfileCutoverRefs,
    layouts: tuple[
        _ProviderDirectoryProfileRelationStorageLayout,
        _ProviderDirectoryProfileRelationStorageLayout,
    ],
) -> _ProfileTargetCutoverInput:
    """Build the exact evidence-target capacity input."""
    target_layout, stage_layout = layouts
    geometry = admission.geometry
    inserted_toast_chunks = await _override(_provider_directory_profile_toast_chunk_count)(
        source_sql=f"SELECT * FROM {refs.evidence_stage}",
        relation_oid=stage_layout.relation_oid,
        toast_oid=stage_layout.toast_oid,
        toastable_columns=stage_layout.toastable_columns,
        expected_compression=(geometry.postgres_default_toast_compression),
    )
    deleted_toast_chunks = await _override(_provider_directory_profile_toast_chunk_count)(
        source_sql=(
            f"SELECT * FROM {refs.evidence_target} WHERE source_id = ANY(CAST(:changed_source_ids AS varchar[]))"
        ),
        relation_oid=target_layout.relation_oid,
        toast_oid=target_layout.toast_oid,
        toastable_columns=target_layout.toastable_columns,
        expected_compression=(geometry.postgres_default_toast_compression),
        params={"changed_source_ids": refs.changed_source_ids},
    )
    return _override(_ProfileTargetCutoverInput)(
        target_layout=target_layout,
        stage_layout=stage_layout,
        inserted_toast_chunks=inserted_toast_chunks,
        deleted_toast_chunks=deleted_toast_chunks,
        delta_input=monolith_override("profile_capacity", profile_capacity).ProviderDirectoryProfileTargetDeltaInput(
            relation_name="evidence_target",
            inserted_rows=counts["evidence_inserted"],
            inserted_toast_chunks=inserted_toast_chunks,
            deleted_rows=counts["evidence_deleted"],
            deleted_logical_bytes=counts["evidence_deleted_logical_bytes"],
            deleted_toast_chunks=deleted_toast_chunks,
            main_index_pages=target_layout.main_index_pages,
            toast_index_pages=target_layout.toast_index_pages,
        ),
    )


async def _profile_target_cutover_input(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts: Mapping[str, int],
    admission: _ProviderDirectoryProfileCapacityAdmission,
    refs: _ProfileCutoverRefs,
    layouts: tuple[
        _ProviderDirectoryProfileRelationStorageLayout,
        _ProviderDirectoryProfileRelationStorageLayout,
    ],
) -> _ProfileTargetCutoverInput:
    """Build the exact compact-profile target capacity input."""
    target_layout, stage_layout = layouts
    compression = admission.geometry.postgres_default_toast_compression
    inserted_toast_chunks = await _override(_provider_directory_profile_toast_chunk_count)(
        source_sql=f"SELECT * FROM {refs.profile_stage}",
        relation_oid=stage_layout.relation_oid,
        toast_oid=stage_layout.toast_oid,
        toastable_columns=stage_layout.toastable_columns,
        expected_compression=compression,
    )
    deleted_toast_chunks = await _override(_provider_directory_profile_toast_chunk_count)(
        source_sql=(
            f"SELECT profile.* FROM {refs.profile_target} AS profile "
            f"JOIN {refs.affected_npi} AS affected "
            "ON affected.npi = profile.npi"
        ),
        relation_oid=target_layout.relation_oid,
        toast_oid=target_layout.toast_oid,
        toastable_columns=target_layout.toastable_columns,
        expected_compression=compression,
    )
    return _override(_ProfileTargetCutoverInput)(
        target_layout=target_layout,
        stage_layout=stage_layout,
        inserted_toast_chunks=inserted_toast_chunks,
        deleted_toast_chunks=deleted_toast_chunks,
        delta_input=monolith_override("profile_capacity", profile_capacity).ProviderDirectoryProfileTargetDeltaInput(
            relation_name="profile_target",
            inserted_rows=counts["profile_inserted"],
            inserted_toast_chunks=inserted_toast_chunks,
            deleted_rows=counts["profile_deleted"],
            deleted_logical_bytes=counts["profile_deleted_logical_bytes"],
            deleted_toast_chunks=deleted_toast_chunks,
            main_index_pages=target_layout.main_index_pages,
            toast_index_pages=target_layout.toast_index_pages,
        ),
    )


async def _profile_cutover_metadata_layouts(
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
) -> dict[str, _ProviderDirectoryProfileCapacityLayout]:
    return {
        role: await monolith_attr("_profile_capacity_named_layout")(geometry, role)
        for role in ("build_checkpoint", "serving_generation", "delta_receipt")
    }


async def _profile_cutover_metadata_toast_counts(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    layouts_by_name: Mapping[
        str,
        _ProviderDirectoryProfileRelationStorageLayout,
    ],
) -> dict[str, int]:
    """Count replaced TOAST chunks for checkpoint and serving updates."""
    checkpoint_layout = layouts_by_name["build_checkpoint"]
    serving_layout = layouts_by_name["serving_generation"]
    checkpoint_ref = monolith_attr("_provider_directory_profile_checkpoint_ref")(profile_delta.schema)
    serving_ref = monolith_attr("_provider_directory_profile_serving_generation_ref")(profile_delta.schema)
    return {
        "build_checkpoint": (
            await _override(_provider_directory_profile_toast_chunk_count)(
                source_sql=(f"SELECT * FROM {checkpoint_ref} WHERE build_id = :build_id"),
                relation_oid=checkpoint_layout.relation_oid,
                toast_oid=checkpoint_layout.toast_oid,
                toastable_columns=checkpoint_layout.toastable_columns,
                expected_compression=(geometry.postgres_default_toast_compression),
                params={"build_id": profile_delta.build_id},
            )
        ),
        "serving_generation": (
            await _override(_provider_directory_profile_toast_chunk_count)(
                source_sql=(f"SELECT * FROM {serving_ref} WHERE singleton_key = 'global'"),
                relation_oid=serving_layout.relation_oid,
                toast_oid=serving_layout.toast_oid,
                toastable_columns=serving_layout.toastable_columns,
                expected_compression=(geometry.postgres_default_toast_compression),
            )
        ),
        "delta_receipt": 0,
    }


def _profile_cutover_metadata_payload_bytes(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts: Mapping[str, int],
) -> dict[str, int]:
    """Return exact upper bounds for all cutover metadata payloads."""
    serving_payload_by_field = {
        **monolith_attr("_provider_directory_profile_delta_receipt_static_values")(profile_delta),
        "source_vector": profile_delta.to_source_vector,
        "source_context_vector": profile_delta.to_source_context_vector,
        "capacity_geometry_json": profile_delta.capacity_geometry_json,
        "counts": dict(counts),
    }
    return {
        "build_checkpoint": (
            monolith_override("profile_capacity", profile_capacity).METADATA_PAYLOAD_UPPER_BOUND_BYTES
        ),
        "serving_generation": (
            _override(_checked_serialized_metadata_payload_bytes)(
                serving_payload_by_field,
                fixed_row_overhead=4_096,
            )
        ),
        "delta_receipt": (monolith_override("profile_capacity", profile_capacity).METADATA_PAYLOAD_UPPER_BOUND_BYTES),
    }


def _profile_cutover_metadata_projection(
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    layouts_by_name: Mapping[
        str,
        _ProviderDirectoryProfileRelationStorageLayout,
    ],
    deleted_toast_chunks_by_name: Mapping[str, int],
    payload_bytes_by_name: Mapping[str, int],
    pending_commit_items: int,
) -> profile_capacity.ProviderDirectoryProfileMetadataProjection:
    """Project metadata WAL and data bytes for the committed cutover."""
    mutations = []
    for relation_name, operation in (
        ("build_checkpoint", "update"),
        ("serving_generation", "update"),
        ("delta_receipt", "insert"),
    ):
        layout = layouts_by_name[relation_name]
        mutations.append(
            monolith_override("profile_capacity", profile_capacity).ProviderDirectoryProfileMetadataMutationInput(
                relation_name=relation_name,
                operation=operation,
                payload_upper_bytes=payload_bytes_by_name[relation_name],
                deleted_toast_chunks=deleted_toast_chunks_by_name[relation_name],
                main_index_pages=layout.main_index_pages,
                toast_index_pages=layout.toast_index_pages,
            )
        )
    return monolith_override("profile_capacity", profile_capacity).project_profile_delta_metadata_capacity(
        geometry,
        tuple(mutations),
        pending_commit_items=pending_commit_items,
    )


async def _profile_cutover_metadata_input(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts: Mapping[str, int],
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    pending_commit_items: int,
) -> _ProfileMetadataCutoverInput:
    """Build exact persistent-metadata cutover inputs and projection."""
    layouts_by_name = await _override(_profile_cutover_metadata_layouts)(geometry)
    deleted_toast_chunks_by_name = await _override(_profile_cutover_metadata_toast_counts)(
        profile_delta,
        geometry,
        layouts_by_name,
    )
    payload_bytes_by_name = _override(_profile_cutover_metadata_payload_bytes)(
        profile_delta,
        counts,
    )
    return _override(_ProfileMetadataCutoverInput)(
        projection=_override(_profile_cutover_metadata_projection)(
            geometry,
            layouts_by_name,
            deleted_toast_chunks_by_name,
            payload_bytes_by_name,
            pending_commit_items,
        ),
        layouts_by_name=layouts_by_name,
        deleted_toast_chunks_by_name=deleted_toast_chunks_by_name,
        payload_bytes_by_name=payload_bytes_by_name,
    )


async def _profile_cutover_observation(
    admission: _ProviderDirectoryProfileCapacityAdmission,
    refs: _ProfileCutoverRefs,
) -> _ProfileCutoverObservation:
    """Capture WAL and serving-target bytes immediately before target DML."""
    wal_state = await monolith_override("db", db).first(
        """
        WITH observed AS MATERIALIZED (
            SELECT pg_current_wal_insert_lsn() AS wal_lsn
        )
        SELECT observed.wal_lsn::text AS wal_start_lsn,
               pg_wal_lsn_diff(
                   observed.wal_lsn,
                   CAST(CAST(:initial_wal_lsn AS text) AS pg_lsn)
               )::bigint AS wal_bytes_before
          FROM observed;
        """,
        initial_wal_lsn=admission.initial_wal_lsn,
    )
    if wal_state is None:
        raise RuntimeError("provider_directory_profile_capacity_wal_state_missing")
    wal_map = monolith_attr("_pagination_checkpoint_row_mapping")(wal_state)
    offset_bytes = getattr(admission, "initial_wal_offset_bytes", 0)
    if type(offset_bytes) is not int or offset_bytes < 0:
        raise RuntimeError("provider_directory_profile_capacity_wal_offset_invalid")
    return _override(_ProfileCutoverObservation)(
        wal_start_lsn=str(wal_map["wal_start_lsn"]),
        wal_bytes=int(wal_map["wal_bytes_before"]) + offset_bytes,
        evidence_target_bytes=(
            await monolith_attr("_provider_directory_profile_capacity_relation_bytes")((refs.evidence_target,))
        ),
        profile_target_bytes=(
            await monolith_attr("_provider_directory_profile_capacity_relation_bytes")((refs.profile_target,))
        ),
    )


def _validate_profile_cutover_budget(
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    target_projection: (profile_capacity.ProviderDirectoryProfileDeltaProjection),
    metadata_projection: (profile_capacity.ProviderDirectoryProfileMetadataProjection),
    observation: _ProfileCutoverObservation,
) -> None:
    """Require pre-DML WAL and data forecasts to fit the signed lease."""
    if geometry.bounded_admission:
        forecast_wal_bytes = metadata_projection.wal_bytes + metadata_projection.commit_envelope_bytes
        if observation.wal_bytes + forecast_wal_bytes > geometry.reservation_bytes_by_storage_class["wal"]:
            raise RuntimeError("provider_directory_profile_capacity_pre_dml_wal_exceeded")
        return
    forecast_wal_bytes = (
        target_projection.wal_bytes + metadata_projection.wal_bytes + metadata_projection.commit_envelope_bytes
    )
    maximum_wal_bytes = geometry.reservation_bytes_by_storage_class["wal"]
    if observation.wal_bytes + forecast_wal_bytes > maximum_wal_bytes:
        raise RuntimeError(
            "provider_directory_profile_capacity_pre_dml_wal_exceeded:"
            f"observed={observation.wal_bytes}:"
            f"forecast={forecast_wal_bytes}:maximum={maximum_wal_bytes}"
        )
    maximum_scratch_bytes = sum(relation_cap.max_scratch_bytes for relation_cap in geometry.relation_byte_caps)
    if (
        maximum_scratch_bytes + target_projection.target_data_bytes + metadata_projection.data_bytes
        > geometry.reservation_bytes_by_storage_class["data"]
    ):
        raise RuntimeError("provider_directory_profile_capacity_pre_dml_data_exceeded")


def _add_profile_cutover_forecast_layouts(
    payload_by_name: dict[str, Any],
    metadata_input: _ProfileMetadataCutoverInput,
    evidence_input: _ProfileTargetCutoverInput,
    profile_input: _ProfileTargetCutoverInput,
) -> None:
    """Add target and metadata layouts to a cutover forecast payload."""
    target_inputs_by_name = {
        "evidence_target": evidence_input,
        "profile_target": profile_input,
    }
    for relation_name, target_input in target_inputs_by_name.items():
        payload_by_name[f"{relation_name}_layout"] = _override(_provider_directory_profile_cutover_layout_payload)(
            target_input.target_layout,
            inserted_toast_chunks=target_input.inserted_toast_chunks,
            deleted_toast_chunks=target_input.deleted_toast_chunks,
        )
    payload_keys_by_relation = {
        "build_checkpoint": "build_checkpoint_payload_upper_bytes",
        "serving_generation": "serving_payload_upper_bytes",
        "delta_receipt": "receipt_payload_upper_bytes",
    }
    for relation_name, layout in metadata_input.layouts_by_name.items():
        payload_by_name[f"{relation_name}_layout"] = _override(_provider_directory_profile_cutover_layout_payload)(
            layout,
            deleted_toast_chunks=(metadata_input.deleted_toast_chunks_by_name[relation_name]),
        )
        payload_by_name[payload_keys_by_relation[relation_name]] = metadata_input.payload_bytes_by_name[relation_name]


def _profile_cutover_forecast_payload(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    admission: _ProviderDirectoryProfileCapacityAdmission,
    target_projection: (profile_capacity.ProviderDirectoryProfileDeltaProjection),
    metadata_input: _ProfileMetadataCutoverInput,
    observation: _ProfileCutoverObservation,
    evidence_input: _ProfileTargetCutoverInput,
    profile_input: _ProfileTargetCutoverInput,
    pending_commit_items: int,
) -> dict[str, Any]:
    """Return the canonical signed cutover forecast payload."""
    payload_by_name = {
        "contract_id": admission.geometry.cutover_forecast_contract_id,
        "build_id": profile_delta.build_id,
        "run_id": admission.run_id,
        "capacity_geometry_hash": (
            monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(admission.geometry)
        ),
        "target_projection": _override(asdict)(target_projection),
        "metadata_projection": _override(asdict)(metadata_input.projection),
        "wal_start_lsn": observation.wal_start_lsn,
        "wal_bytes_before": observation.wal_bytes,
        "evidence_target_bytes_before": observation.evidence_target_bytes,
        "profile_target_bytes_before": observation.profile_target_bytes,
        "pending_commit_items": pending_commit_items,
    }
    if admission.geometry.bounded_admission:
        payload_by_name["admission_wal_start_lsn"] = admission.initial_wal_lsn
        payload_by_name["admission_wal_offset_bytes"] = admission.initial_wal_offset_bytes
    _override(_add_profile_cutover_forecast_layouts)(
        payload_by_name,
        metadata_input,
        evidence_input,
        profile_input,
    )
    return payload_by_name


def _profile_cutover_forecast(
    payload_by_name: Mapping[str, Any],
    target_projection: (profile_capacity.ProviderDirectoryProfileDeltaProjection),
    metadata_projection: (profile_capacity.ProviderDirectoryProfileMetadataProjection),
    observation: _ProfileCutoverObservation,
) -> _ProviderDirectoryProfileCutoverCapacityForecast:
    """Hash and return one canonical pre-DML cutover forecast."""
    forecast_json = monolith_override("json", json).dumps(
        payload_by_name,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )
    _override(_checked_serialized_metadata_payload_bytes)(
        payload_by_name,
        fixed_row_overhead=4_096,
    )
    forecast_hash = _override(_identity_hash)(
        {
            "contract": (_override(_profile_cutover_hash_domain)(payload_by_name, "forecast")),
            "forecast": payload_by_name,
        }
    )
    return _override(_ProviderDirectoryProfileCutoverCapacityForecast)(
        target_projection=target_projection,
        metadata_projection=metadata_projection,
        forecast_hash=forecast_hash,
        forecast_json=forecast_json,
        wal_start_lsn=observation.wal_start_lsn,
        wal_bytes_before=observation.wal_bytes,
        evidence_target_bytes_before=observation.evidence_target_bytes,
        profile_target_bytes_before=observation.profile_target_bytes,
    )


async def _profile_target_cutover_projection(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts: Mapping[str, int],
    admission: _ProviderDirectoryProfileCapacityAdmission,
) -> _ProfileTargetCutoverProjection:
    """Project evidence and profile target growth for one delta cutover."""
    refs = _override(_profile_cutover_refs)(profile_delta)
    layouts_by_name = await _override(_profile_cutover_target_layouts)(
        profile_delta,
        admission,
    )
    evidence_input = await _override(_profile_evidence_cutover_input)(
        profile_delta,
        counts,
        admission,
        refs,
        layouts_by_name["evidence_target"],
    )
    profile_input = await _override(_profile_target_cutover_input)(
        profile_delta,
        counts,
        admission,
        refs,
        layouts_by_name["profile_target"],
    )
    return _override(_ProfileTargetCutoverProjection)(
        projection=monolith_override("profile_capacity", profile_capacity).project_profile_delta_capacity(
            admission.geometry,
            (evidence_input.delta_input, profile_input.delta_input),
            enforce_caps=not admission.geometry.bounded_admission,
        ),
        evidence_input=evidence_input,
        profile_input=profile_input,
    )


async def _provider_directory_profile_delta_capacity_projection(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    counts: Mapping[str, int],
    serving_state: _ProviderDirectoryProfileServingState,
    *,
    pending_commit_items: int,
) -> _ProviderDirectoryProfileCutoverCapacityForecast | None:
    """Prove strict PG18 target growth and WAL bounds before target DML."""
    admission = monolith_attr("_provider_directory_profile_capacity_admission")()
    if admission is None:
        return None
    await _override(_validate_profile_cutover_database)(
        profile_delta,
        serving_state,
        admission,
    )
    target_cutover = await _override(_profile_target_cutover_projection)(
        profile_delta,
        counts,
        admission,
    )
    metadata_input = await _override(_profile_cutover_metadata_input)(
        profile_delta,
        counts,
        admission.geometry,
        pending_commit_items,
    )
    observation = await _override(_profile_cutover_observation)(
        admission,
        _override(_profile_cutover_refs)(profile_delta),
    )
    _override(_validate_profile_cutover_budget)(
        admission.geometry,
        target_cutover.projection,
        metadata_input.projection,
        observation,
    )
    payload_by_name = _override(_profile_cutover_forecast_payload)(
        profile_delta,
        admission,
        target_cutover.projection,
        metadata_input,
        observation,
        target_cutover.evidence_input,
        target_cutover.profile_input,
        pending_commit_items,
    )
    return _override(_profile_cutover_forecast)(
        payload_by_name,
        target_cutover.projection,
        metadata_input.projection,
        observation,
    )


def _is_retained_cutover_forecast_matching(
    checkpoint: Mapping[str, Any],
    forecast: _ProviderDirectoryProfileCutoverCapacityForecast,
) -> bool:
    """Return whether the checkpoint retained this exact forecast."""
    retained_json = checkpoint.get("cutover_forecast_json")
    if not isinstance(retained_json, str):
        retained_json = monolith_override("json", json).dumps(
            retained_json,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
    return checkpoint.get("cutover_forecast_hash") == forecast.forecast_hash and retained_json == forecast.forecast_json


async def _persist_provider_directory_profile_cutover_forecast(
    profile_delta: ProviderDirectoryPreparedProfileDelta,
    forecast: _ProviderDirectoryProfileCutoverCapacityForecast,
) -> None:
    """Persist one immutable cutover forecast before the delta writes."""
    checkpoint_ref = monolith_attr("_provider_directory_profile_checkpoint_ref")(profile_delta.schema)
    checkpoint_row = await monolith_override("db", db).first(
        f"""
        SELECT cutover_forecast_status, cutover_forecast_hash,
               cutover_forecast_json
          FROM {checkpoint_ref}
         WHERE build_id = :build_id
         FOR UPDATE;
        """,
        build_id=profile_delta.build_id,
    )
    if checkpoint_row is None:
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_cutover_forecast_checkpoint_missing"
        )
    checkpoint = monolith_attr("_pagination_checkpoint_row_mapping")(checkpoint_row)
    status = checkpoint.get("cutover_forecast_status")
    if status == "verified":
        if not _override(_is_retained_cutover_forecast_matching)(
            checkpoint,
            forecast,
        ):
            raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_cutover_forecast_changed")
        return
    if status != "not_started":
        raise _override(ProviderDirectoryArtifactBuildStale)(
            "provider_directory_profile_cutover_forecast_status_invalid"
        )
    updated_count = _override(_coerce_rowcount)(
        await monolith_override("db", db).status(
            f"""
            UPDATE {checkpoint_ref}
               SET cutover_forecast_status = 'verified',
                   cutover_forecast_hash = :forecast_hash,
                   cutover_forecast_json =
                       CAST(:forecast_json AS jsonb),
                   updated_at = now()
             WHERE build_id = :build_id
               AND cutover_forecast_status = 'not_started'
               AND cutover_forecast_hash IS NULL
               AND cutover_forecast_json IS NULL;
            """,
            build_id=profile_delta.build_id,
            forecast_hash=forecast.forecast_hash,
            forecast_json=forecast.forecast_json,
        )
    )
    if updated_count != 1:
        raise _override(ProviderDirectoryArtifactBuildStale)("provider_directory_profile_cutover_forecast_cas_failed")
