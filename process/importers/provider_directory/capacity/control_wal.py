# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile capacity control-table WAL projections and lease consumption."""

from __future__ import annotations

import datetime
import math
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from db.models import (
    ImportRun,
    ProviderDirectoryProfileCapacityLeaseConsumption,
    ProviderDirectoryProfileCapacityPreflightReceipt,
    db,
)
from process import provider_directory_profile_capacity as profile_capacity
from process.importers.provider_directory.capacity.catalog import (
    _profile_capacity_index_page_union_bound,
    _provider_directory_profile_capacity_relation_layout,
)
from process.importers.provider_directory.capacity.serving_state import _provider_directory_profile_checkpoint_ref
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDatasetFence,
    _coerce_rowcount,
    _ProviderDirectoryArtifactScopeExactProjection,
    _ProviderDirectoryProfileBatchPlan,
    _ProviderDirectoryProfileCapacityLayout,
    _ProviderDirectoryProfileDatabaseCapacityIdentity,
    _ProviderDirectoryProfileIdentityInputs,
)
from process.provider_directory_profile_capacity_attestation import (
    ProviderDirectoryCapacityLeaseError,
    VerifiedDatabaseCapacityLease,
)

__all__ = (
    "_assert_profile_capacity_consumption_replay",
    "_assert_profile_capacity_layout_bounds",
    "_assert_profile_control_layout_identities",
    "_consume_provider_directory_profile_capacity_lease",
    "_lock_profile_capacity_run",
    "_profile_capacity_named_layout",
    "_profile_control_artifact_batch_counts",
    "_profile_control_deleted_toast_counts",
    "_profile_control_layouts",
    "_profile_control_metadata_mutations",
    "_profile_control_wal_plan",
    "_profile_primary_control_layouts",
    "_provider_directory_profile_capacity_acceptance_time",
    "_provider_directory_profile_capacity_consumption_identity",
    "_provider_directory_profile_capacity_metric_map",
    "_provider_directory_profile_control_metadata_input",
)


def _provider_directory_profile_capacity_consumption_identity(
    values_by_name: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "admission_purpose": values_by_name.get("admission_purpose", "profile"),
        **{
            field_name: values_by_name[field_name]
            for field_name in (
                "attestation_id",
                "reservation_id",
                "lease_digest",
                "capacity_geometry_hash",
                "executable_plan_hash",
                "selection_proof_id",
                "source_vector_hash",
                "source_context_vector_hash",
                "run_id",
                "build_id",
                "profile_as_of",
                "contract_id",
                "key_id",
                "environment_id",
                "attestor_id",
                "attestor_release_digest",
                "public_key_fingerprint",
                "canonical_lease_json",
                "signature",
                "observed_at",
                "issued_at",
                "accepted_at",
                "expires_at",
                "max_build_deadline",
                "recorded_at",
            )
        },
    }


def _provider_directory_profile_capacity_metric_map(
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    lease: VerifiedDatabaseCapacityLease,
) -> dict[str, Any]:
    """Return the non-secret capacity receipt shared by build and replay."""

    return {
        "contract_id": geometry.contract_id,
        "capacity_geometry_hash": (
            monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(geometry)
        ),
        "attestation_id": lease.attestation_id,
        "reservation_id": lease.reservation_id,
        "reservation_bytes_by_storage_class": (geometry.reservation_bytes_by_storage_class),
        "control_wal_plan_input_hash": (geometry.control_wal_plan_input_hash),
        "control_wal_upper_bound_bytes": (geometry.control_wal_upper_bound_bytes),
        "control_metadata_data_upper_bound_bytes": (geometry.control_metadata_data_upper_bound_bytes),
        "minimum_remaining_bytes": geometry.minimum_remaining_bytes,
        "database_pool_size": geometry.database_pool_size,
        "pool_reserve_connections": geometry.pool_reserve_connections,
        "maximum_worker_count": geometry.maximum_worker_count,
        "artifact_scope_worker_count": (geometry.artifact_scope_worker_count),
        "evidence_worker_count": geometry.evidence_worker_count,
        "compact_worker_count": geometry.compact_worker_count,
        "artifact_scope_wave_count": geometry.artifact_scope_wave_count,
        "evidence_wave_count": geometry.evidence_wave_count,
        "compact_wave_count": geometry.compact_wave_count,
        "max_artifact_scope_rows": geometry.max_artifact_scope_rows,
        "max_evidence_rows": geometry.max_evidence_rows,
        "max_affected_npis": geometry.max_affected_npis,
        "max_profile_rows": geometry.max_profile_rows,
        "temp_file_limit_bytes_per_backend": (geometry.temp_file_limit_bytes),
        "max_build_deadline": lease.max_build_deadline.isoformat(),
    }


async def _consume_provider_directory_profile_capacity_lease(
    *,
    schema: str,
    values_by_name: Mapping[str, Any],
) -> None:
    """Insert once or accept only an exact immutable replay."""
    values_by_name = {"admission_purpose": "profile", **values_by_name}
    if values_by_name["admission_purpose"] not in {"profile", "cms_nonprofile"}:
        raise RuntimeError("provider_directory_capacity_admission_purpose_invalid")
    field_names = tuple(values_by_name)
    field_sql = ", ".join(monolith_attr("_q")(field_name) for field_name in field_names)
    value_sql = ", ".join(":" + field_name for field_name in field_names)
    consumption_model = monolith_override(
        "ProviderDirectoryProfileCapacityLeaseConsumption",
        ProviderDirectoryProfileCapacityLeaseConsumption,
    )
    consumption_ref = monolith_attr("_unscoped_qt")(schema, consumption_model.__tablename__)
    inserted_count = monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            f"""
            INSERT INTO {consumption_ref} ({field_sql})
            VALUES ({value_sql})
            ON CONFLICT DO NOTHING;
            """,
            **dict(values_by_name),
        )
    )
    if inserted_count == 1:
        return
    existing_rows = await monolith_override("db", db).all(
        f"""
        SELECT admission_purpose, attestation_id, reservation_id, lease_digest,
               capacity_geometry_hash, executable_plan_hash,
               selection_proof_id, source_vector_hash,
               source_context_vector_hash, run_id, build_id,
               profile_as_of, contract_id, key_id, environment_id,
               attestor_id, attestor_release_digest,
               public_key_fingerprint, canonical_lease_json, signature,
               observed_at, issued_at, accepted_at, expires_at,
               max_build_deadline, recorded_at
          FROM {consumption_ref}
         WHERE attestation_id = :attestation_id
            OR reservation_id = :reservation_id
         ORDER BY attestation_id;
        """,
        attestation_id=values_by_name["attestation_id"],
        reservation_id=values_by_name["reservation_id"],
    )
    monolith_override("_assert_profile_capacity_consumption_replay", _assert_profile_capacity_consumption_replay)(
        existing_rows, values_by_name
    )


def _assert_profile_capacity_consumption_replay(existing_rows, values_by_name) -> None:
    """Reject any conflict which is not this exact immutable consumption."""
    observed_identities = [
        monolith_override(
            "_provider_directory_profile_capacity_consumption_identity",
            _provider_directory_profile_capacity_consumption_identity,
        )(monolith_attr("_pagination_checkpoint_row_mapping")(existing_row))
        for existing_row in existing_rows
    ]
    expected_identity_by_name = monolith_override(
        "_provider_directory_profile_capacity_consumption_identity",
        _provider_directory_profile_capacity_consumption_identity,
    )(values_by_name)
    if observed_identities != [expected_identity_by_name]:
        raise RuntimeError("provider_directory_profile_capacity_lease_already_consumed")


async def _lock_profile_capacity_run(
    *,
    schema: str,
    run_id: str,
) -> None:
    """Lock and verify the exact active Provider Directory control run."""

    import_run_model = monolith_override("ImportRun", ImportRun)
    control_row = await monolith_override("db", db).first(
        f"""
        SELECT run_id, importer, status
          FROM {monolith_attr("_unscoped_qt")(schema, import_run_model.__tablename__)}
         WHERE run_id = :run_id
         FOR UPDATE;
        """,
        run_id=run_id,
    )
    if control_row is None:
        raise RuntimeError("provider_directory_profile_capacity_control_run_missing")
    control_map = monolith_attr("_pagination_checkpoint_row_mapping")(control_row)
    if (
        monolith_attr("_clean_text")(control_map.get("run_id")) != run_id
        or monolith_attr("_clean_text")(control_map.get("importer")) != "provider-directory-fhir"
        or monolith_attr("_clean_text")(control_map.get("status")) != "running"
    ):
        raise RuntimeError("provider_directory_profile_capacity_control_run_invalid")


def _provider_directory_profile_control_metadata_input(
    layout: _ProviderDirectoryProfileCapacityLayout,
    *,
    relation_name: str,
    operation: str,
    observed_deleted_toast_chunks: int = 0,
) -> profile_capacity.ProviderDirectoryProfileMetadataMutationInput:
    """Return a fixed 64-KiB mutation envelope for one control relation."""

    deleted_toast_chunks = 0
    if operation == "update":
        deleted_toast_chunks = max(
            observed_deleted_toast_chunks,
            monolith_override("math", math).ceil(
                monolith_override("profile_capacity", profile_capacity).METADATA_PAYLOAD_UPPER_BOUND_BYTES
                / monolith_override("profile_capacity", profile_capacity).POSTGRES_TOAST_MAX_CHUNK_SIZE_BYTES
            )
            * max(1, len(layout.toastable_columns)),
        )
    return monolith_override("profile_capacity", profile_capacity).ProviderDirectoryProfileMetadataMutationInput(
        relation_name=relation_name,
        operation=operation,
        payload_upper_bytes=(
            monolith_override("profile_capacity", profile_capacity).METADATA_PAYLOAD_UPPER_BOUND_BYTES
        ),
        deleted_toast_chunks=deleted_toast_chunks,
        main_index_pages=monolith_override(
            "_profile_capacity_index_page_union_bound", _profile_capacity_index_page_union_bound
        )(layout.main_index_pages),
        toast_index_pages=monolith_override(
            "_profile_capacity_index_page_union_bound", _profile_capacity_index_page_union_bound
        )(layout.toast_index_pages),
    )


def _assert_profile_capacity_layout_bounds(layout, geometry, role):
    expected = geometry.relations[role]
    if (layout.schema_name, layout.relation_name) != (expected["schema"], expected["name"]) or len(
        layout.toastable_columns
    ) != expected["toastable_column_count"]:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_layout_scope_changed:" + role)
    for actual, limit in (
        (layout.main_index_pages, expected["main_index_pages"]),
        (layout.toast_index_pages, expected["toast_index_pages"]),
    ):
        if len(actual) != len(limit) or any(
            pages > maximum
            for pages, maximum in zip(sorted(actual, reverse=True), sorted(limit, reverse=True), strict=True)
        ):
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_index_bound_changed:" + role)


async def _profile_capacity_named_layout(geometry, role):
    coordinate = geometry.relations[role]
    oid = await monolith_attr("_provider_directory_relation_oid")(coordinate["schema"], coordinate["name"])
    if oid is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_relation_missing:" + role)
    layout = await monolith_override(
        "_provider_directory_profile_capacity_relation_layout", _provider_directory_profile_capacity_relation_layout
    )(oid, expected_persistence="p")
    monolith_override("_assert_profile_capacity_layout_bounds", _assert_profile_capacity_layout_bounds)(
        layout, geometry, role
    )
    return layout


async def _profile_primary_control_layouts(
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
) -> tuple[_ProviderDirectoryProfileCapacityLayout, ...]:
    """Measure the named control relations used by admission accounting."""
    layouts = []
    for role in ("build_checkpoint", "import_run", "capacity_consumption", "serving_generation"):
        entry = database_identity.relations[role]
        oid = await monolith_attr("_provider_directory_relation_oid")(entry["schema"], entry["name"])
        if oid is None:
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_control_relation_missing")
        layouts.append(
            await monolith_override(
                "_provider_directory_profile_capacity_relation_layout",
                _provider_directory_profile_capacity_relation_layout,
            )(oid, expected_persistence="p")
        )
    return tuple(layouts)


def _assert_profile_control_layout_identities(
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
    layouts: tuple[_ProviderDirectoryProfileCapacityLayout, ...],
) -> None:
    expected_coordinates = tuple(
        (database_identity.relations[role]["schema"], database_identity.relations[role]["name"])
        for role in ("build_checkpoint", "import_run", "capacity_consumption", "serving_generation")
    )
    if tuple((layout.schema_name, layout.relation_name) for layout in layouts) != expected_coordinates:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_control_relation_changed")


async def _profile_control_layouts(
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
) -> tuple[_ProviderDirectoryProfileCapacityLayout, ...]:
    """Load and verify the persistent admission-control layouts."""

    (
        checkpoint_layout,
        import_run_layout,
        capacity_consumption_layout,
        serving_generation_layout,
    ) = await monolith_override("_profile_primary_control_layouts", _profile_primary_control_layouts)(database_identity)
    preflight_receipt_model = monolith_override(
        "ProviderDirectoryProfileCapacityPreflightReceipt",
        ProviderDirectoryProfileCapacityPreflightReceipt,
    )
    preflight_receipt_oid = await monolith_attr("_provider_directory_relation_oid")(
        monolith_attr("_schema")(),
        preflight_receipt_model.__tablename__,
    )
    if preflight_receipt_oid is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_relation_missing")
    preflight_receipt_layout = await monolith_override(
        "_provider_directory_profile_capacity_relation_layout", _provider_directory_profile_capacity_relation_layout
    )(
        preflight_receipt_oid,
        expected_persistence="p",
        expected_user_trigger_count=3,
        expected_single_use_receipt=True,
    )
    monolith_override("_assert_profile_control_layout_identities", _assert_profile_control_layout_identities)(
        database_identity,
        (
            checkpoint_layout,
            import_run_layout,
            capacity_consumption_layout,
            serving_generation_layout,
        ),
    )
    admission_metadata_layout = monolith_override("replace", replace)(
        capacity_consumption_layout,
        main_index_pages=monolith_override(
            "_profile_capacity_index_page_union_bound", _profile_capacity_index_page_union_bound
        )(
            capacity_consumption_layout.main_index_pages,
            preflight_receipt_layout.main_index_pages,
            serving_generation_layout.main_index_pages,
        ),
        toast_index_pages=monolith_override(
            "_profile_capacity_index_page_union_bound", _profile_capacity_index_page_union_bound
        )(
            capacity_consumption_layout.toast_index_pages,
            preflight_receipt_layout.toast_index_pages,
            serving_generation_layout.toast_index_pages,
        ),
    )
    return checkpoint_layout, import_run_layout, admission_metadata_layout


async def _profile_control_deleted_toast_counts(
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
    identity: _ProviderDirectoryProfileIdentityInputs,
    checkpoint_layout: _ProviderDirectoryProfileCapacityLayout,
) -> int:
    """Count only checkpoint TOAST; run updates use a fixed hard ceiling."""

    build_id = "pdpb_" + identity.resume_lineage_hash[:32]
    return await monolith_attr("_provider_directory_profile_toast_chunk_count")(
        source_sql=(
            f"SELECT * FROM {monolith_override('_provider_directory_profile_checkpoint_ref', _provider_directory_profile_checkpoint_ref)(monolith_attr('_schema')())} WHERE build_id = :build_id"
        ),
        relation_oid=checkpoint_layout.relation_oid,
        toast_oid=checkpoint_layout.toast_oid,
        toastable_columns=checkpoint_layout.toastable_columns,
        expected_compression=(database_identity.postgres_default_toast_compression),
        params={"build_id": build_id},
    )


def _profile_control_metadata_mutations(
    checkpoint_layout: _ProviderDirectoryProfileCapacityLayout,
    import_run_layout: _ProviderDirectoryProfileCapacityLayout,
    capacity_consumption_layout: _ProviderDirectoryProfileCapacityLayout,
    checkpoint_deleted_toast_chunks: int,
) -> dict[
    str,
    profile_capacity.ProviderDirectoryProfileMetadataMutationInput,
]:
    """Build the four immutable metadata-mutation inputs."""
    return {
        "build_checkpoint_insert": (
            monolith_override(
                "_provider_directory_profile_control_metadata_input", _provider_directory_profile_control_metadata_input
            )(
                checkpoint_layout,
                relation_name="build_checkpoint",
                operation="insert",
            )
        ),
        "build_checkpoint_update": (
            monolith_override(
                "_provider_directory_profile_control_metadata_input", _provider_directory_profile_control_metadata_input
            )(
                checkpoint_layout,
                relation_name="build_checkpoint",
                operation="update",
                observed_deleted_toast_chunks=checkpoint_deleted_toast_chunks,
            )
        ),
        "import_run_update": (
            monolith_override(
                "_provider_directory_profile_control_metadata_input", _provider_directory_profile_control_metadata_input
            )(
                import_run_layout,
                relation_name="import_run",
                operation="update",
            )
        ),
        "capacity_consumption_insert": (
            monolith_override(
                "_provider_directory_profile_control_metadata_input", _provider_directory_profile_control_metadata_input
            )(
                capacity_consumption_layout,
                relation_name="capacity_consumption",
                operation="insert",
            )
        ),
    }


def _profile_control_artifact_batch_counts(
    artifact_projection: _ProviderDirectoryArtifactScopeExactProjection,
) -> tuple[profile_capacity.ProfileControlArtifactBatchCount, ...]:
    """Return ordered nonterminal artifact batch counts."""
    return tuple(
        monolith_override("profile_capacity", profile_capacity).ProfileControlArtifactBatchCount(
            artifact_name=table_projection.resource_type,
            batch_count=(
                len(table_projection.batches)
                if table_projection.resource_type == "source"
                else sum(batch.projected_rows > 0 for batch in table_projection.batches)
            ),
        )
        for table_projection in artifact_projection.tables
    )


async def _profile_control_wal_plan(
    database_identity: _ProviderDirectoryProfileDatabaseCapacityIdentity,
    artifact_projection: _ProviderDirectoryArtifactScopeExactProjection,
    batch_plan: _ProviderDirectoryProfileBatchPlan,
    identity: _ProviderDirectoryProfileIdentityInputs,
    fence: ProviderDirectoryArtifactDatasetFence,
) -> profile_capacity.ProfileControlWalPlanInput:
    """Freeze exact control coordinates and metadata layouts before admission."""
    artifact_resource_types = tuple(table_projection.resource_type for table_projection in artifact_projection.tables)
    if artifact_resource_types != (
        monolith_override("profile_capacity", profile_capacity).CONTROL_WAL_ARTIFACT_SCOPE_NAMES
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_control_artifact_order_changed")
    layouts = await monolith_override("_profile_control_layouts", _profile_control_layouts)(database_identity)
    checkpoint_deleted_toast_chunks = await monolith_override(
        "_profile_control_deleted_toast_counts", _profile_control_deleted_toast_counts
    )(
        database_identity,
        identity,
        layouts[0],
    )
    metadata_mutations = monolith_override("_profile_control_metadata_mutations", _profile_control_metadata_mutations)(
        *layouts,
        checkpoint_deleted_toast_chunks,
    )
    return monolith_override("profile_capacity", profile_capacity).ProfileControlWalPlanInput(
        artifact_batch_counts=monolith_override(
            "_profile_control_artifact_batch_counts", _profile_control_artifact_batch_counts
        )(artifact_projection),
        artifact_scope_recovery_contract_id=(
            monolith_override("profile_capacity", profile_capacity).ARTIFACT_SCOPE_RECOVERY_CONTRACT_ID
        ),
        evidence_batch_count=len(batch_plan.evidence_batches),
        compact_batch_count=len(batch_plan.compact_batches),
        affected_source_count=len(set(identity.source_ids) | set(identity.removed_source_ids)),
        admission_row_lock_count=(monolith_attr("PROVIDER_DIRECTORY_PROFILE_ADMISSION_ROW_LOCK_COUNT")),
        cutover_row_lock_count=(
            monolith_attr("_provider_directory_profile_cutover_row_lock_count")(fence)
            * monolith_attr("PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS")
        ),
        **metadata_mutations,
    )


async def _provider_directory_profile_capacity_acceptance_time(
    lease: VerifiedDatabaseCapacityLease,
) -> datetime.datetime:
    """Read the post-lock PostgreSQL clock and enforce the signed deadline."""

    acceptance_row = await monolith_override("db", db).first(
        """
        WITH observed AS (
            SELECT clock_timestamp() AS accepted_at
        )
        SELECT accepted_at,
               accepted_at < :expires_at
               AND accepted_at < :max_build_deadline AS deadline_open
          FROM observed;
        """,
        expires_at=lease.expires_at,
        max_build_deadline=lease.max_build_deadline,
    )
    if acceptance_row is None:
        raise RuntimeError("provider_directory_profile_capacity_acceptance_time_missing")
    acceptance_map = monolith_attr("_pagination_checkpoint_row_mapping")(acceptance_row)
    accepted_at = acceptance_map.get("accepted_at")
    if (
        acceptance_map.get("deadline_open") is not True
        or not isinstance(accepted_at, monolith_override("datetime", datetime).datetime)
        or accepted_at.tzinfo is None
        or accepted_at.utcoffset() is None
    ):
        raise ProviderDirectoryCapacityLeaseError(
            "deadline_reached",
            "max_build_deadline",
        )
    return accepted_at.astimezone(monolith_override("datetime", datetime).timezone.utc)
