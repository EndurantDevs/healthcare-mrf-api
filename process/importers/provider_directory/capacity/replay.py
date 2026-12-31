# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile committed-run replay lease verification and receipt projection."""

from __future__ import annotations

import datetime
import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

from db.models import ImportRun, ProviderDirectoryProfileCapacityLeaseConsumption, db
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_capacity_runtime as profile_capacity_runtime
from process import provider_directory_profile_initial as profile_initial
from process import provider_directory_profile_initial_contract as profile_initial_contract
from process.importers.provider_directory.capacity.catalog import _provider_directory_profile_capacity_database_identity
from process.importers.provider_directory.capacity.control_wal import (
    _provider_directory_profile_capacity_consumption_identity,
    _provider_directory_profile_capacity_metric_map,
)
from process.importers.provider_directory.capacity.geometry import (
    _profile_receipt_targets,
    _provider_directory_profile_capacity_geometry_identity,
    _provider_directory_profile_replay_timestamp,
    _provider_directory_profile_sql_contract_digest,
)
from process.importers.provider_directory.capacity.serving_state import (
    _provider_directory_profile_delta_receipt_ref,
    _provider_directory_profile_serving_generation_ref,
    _provider_directory_profile_source_context_vector,
    _provider_directory_profile_source_vector,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    ProviderDirectoryArtifactDatasetFence,
    _ProviderDirectoryProfileServingState,
)
from process.provider_directory_profile_capacity_attestation import (
    AuthenticatedHistoricalCapacityLease,
    CapacityLeaseConsumptionBinding,
    VerifiedDatabaseCapacityLease,
    assert_database_capacity_lease_reservation,
    capacity_lease_consumption_values,
    verify_database_capacity_lease,
)
from process.provider_directory_profile_selection import ProviderDirectoryProfileExecution

__all__ = (
    "_assert_provider_directory_profile_replay_receipt",
    "_assert_provider_directory_profile_replay_serving",
    "_assert_replay_database",
    "_assert_replay_owner",
    "_assert_replay_timeline",
    "_committed_replay_result",
    "_profile_legacy_replay_geometry",
    "_profile_replay_lease_binding",
    "_profile_replay_owner_run_id",
    "_profile_replay_serving_values",
    "_provider_directory_profile_committed_receipt",
    "_provider_directory_profile_committed_run_replay",
    "_provider_directory_profile_replay_counts",
    "_provider_directory_profile_replay_geometry",
    "_provider_directory_profile_replay_metrics",
    "_provider_directory_profile_replay_source_context",
    "_replay_bound_consumption",
    "_replay_capacity_artifacts",
    "_replay_control_run",
    "_replay_current_consumption",
    "_replay_exact_receipt",
    "_replay_serving_state",
    "_verified_provider_directory_profile_replay_lease",
)


def _provider_directory_profile_replay_geometry(
    receipt: Mapping[str, Any],
    execution: ProviderDirectoryProfileExecution,
    *,
    relations: Mapping[str, Any] | None = None,
) -> profile_capacity.ProviderDirectoryProfileCapacityGeometry:
    """Bind current or authenticated retained geometry to the committed receipt."""
    geometry_identity = monolith_override(
        "_provider_directory_profile_capacity_geometry_identity", _provider_directory_profile_capacity_geometry_identity
    )(
        status=receipt.get("capacity_geometry_status"),
        geometry_hash=receipt.get("capacity_geometry_hash"),
        geometry_json=receipt.get("capacity_geometry_json"),
    )
    if geometry_identity[0] != "verified" or geometry_identity[2] is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_geometry_unverified")
    raw_geometry = monolith_override("json", json).loads(geometry_identity[2])
    if raw_geometry.get("contract_id") == "healthporta.provider-directory-profile-capacity-geometry.v5":
        geometry = monolith_override("_profile_legacy_replay_geometry", _profile_legacy_replay_geometry)(
            raw_geometry, geometry_identity[1], receipt, execution, relations
        )
    else:
        geometry = monolith_override("profile_capacity", profile_capacity).validated_capacity_geometry(raw_geometry)
    expected_identity_by_name = {
        "selection_proof_id": execution.attestation.proof_id,
        "profile_input_digest": execution.attestation.profile_input_digest,
        "profile_schema_version": (execution.attestation.profile_schema_version),
        "profile_strategy_version": (execution.attestation.profile_strategy_version),
        "executable_plan_hash": receipt.get("executable_plan_hash"),
        "profile_as_of": receipt.get("profile_as_of"),
        "current_source_vector_hash": receipt.get("from_source_vector_hash"),
        "desired_source_vector_hash": receipt.get("to_source_vector_hash"),
        "current_context_vector_hash": receipt.get("from_source_context_vector_hash"),
        "desired_context_vector_hash": receipt.get("to_source_context_vector_hash"),
        "targets": monolith_override("_profile_receipt_targets", _profile_receipt_targets)(receipt),
    }
    observed_identity_by_name = {
        field_name: (
            {
                role: {key: geometry.relations[role + "_target"][key] for key in ("schema", "name")}
                for role in ("evidence", "profile")
            }
            if field_name == "targets"
            else getattr(geometry, field_name)
        )
        for field_name in expected_identity_by_name
    }
    if (
        observed_identity_by_name != expected_identity_by_name
        or geometry.materialization_mode != "source_delta"
        or (
            geometry.legacy_payload is None
            and geometry.sql_contract_digest
            != monolith_override(
                "_provider_directory_profile_sql_contract_digest", _provider_directory_profile_sql_contract_digest
            )()
        )
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_geometry_changed")
    return geometry


def _profile_legacy_replay_geometry(raw_geometry, geometry_hash, receipt, execution, relations):
    from process.provider_directory_profile_capacity_geometry import project_legacy_capacity_geometry

    if relations is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_legacy_semantic_evidence_required")
    retained_by_field = {
        "selection_proof_id": execution.attestation.proof_id,
        "profile_input_digest": execution.attestation.profile_input_digest,
        "executable_plan_hash": receipt.get("executable_plan_hash"),
        "profile_as_of": receipt.get("profile_as_of"),
        "source_vector_hash": receipt.get("to_source_vector_hash"),
        "source_context_vector_hash": receipt.get("to_source_context_vector_hash"),
        "evidence_rows": receipt.get("evidence_rows"),
        "profile_rows": receipt.get("profile_rows"),
    }
    return project_legacy_capacity_geometry(
        raw_geometry, geometry_hash, relations=relations, retained_evidence=retained_by_field
    )


def _profile_replay_lease_binding(
    consumption: Mapping[str, Any],
    receipt: Mapping[str, Any],
) -> CapacityLeaseConsumptionBinding:
    """Build the immutable receipt binding for replay lease verification."""
    return CapacityLeaseConsumptionBinding(
        run_id=str(consumption["run_id"]),
        build_id=str(receipt["build_id"]),
        executable_plan_hash=str(receipt["executable_plan_hash"]),
        selection_proof_id=str(receipt["selection_proof_id"]),
        source_vector_hash=str(receipt["to_source_vector_hash"]),
        source_context_vector_hash=str(receipt["to_source_context_vector_hash"]),
        profile_as_of=str(receipt["profile_as_of"]),
    )


def _verify_replay_lease_branch(
    capacity_attestation_by_field: Mapping[str, Any],
    trust: Any,
    binding: CapacityLeaseConsumptionBinding,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    accepted_at: datetime.datetime,
) -> tuple[VerifiedDatabaseCapacityLease | AuthenticatedHistoricalCapacityLease, Mapping[str, Any]]:
    geometry_hash = monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(geometry)
    if geometry.legacy_payload is not None:
        from process.provider_directory_profile_capacity_attestation import authenticate_historical_capacity_lease
        from process.provider_directory_profile_capacity_consumption import retained_capacity_consumption_values
        from process.provider_directory_profile_capacity_signing_guard import validated_historical_replay_guard

        lease = authenticate_historical_capacity_lease(capacity_attestation_by_field, trust=trust, now=accepted_at)
        validated_historical_replay_guard(lease, geometry)
        if lease.capacity_geometry_hash != geometry_hash or any(
            lease.reservation_bytes_by_storage_class[name] < required
            for name, required in geometry.reservation_bytes_by_storage_class.items()
        ):
            raise RuntimeError("provider_directory_profile_legacy_reservation_too_small")
        return lease, retained_capacity_consumption_values(lease, binding, accepted_at=accepted_at)
    verified_lease = monolith_override("verify_database_capacity_lease", verify_database_capacity_lease)(
        capacity_attestation_by_field, trust=trust, now=accepted_at, expected_capacity_geometry_hash=geometry_hash
    )
    expected_consumption = monolith_override("capacity_lease_consumption_values", capacity_lease_consumption_values)(
        verified_lease, binding, accepted_at=accepted_at
    )
    monolith_override("assert_database_capacity_lease_reservation", assert_database_capacity_lease_reservation)(
        verified_lease,
        required_bytes_by_storage_class=geometry.reservation_bytes_by_storage_class,
        minimum_remaining_bytes=geometry.minimum_remaining_bytes,
        required_build_seconds=geometry.max_build_seconds,
    )
    return verified_lease, expected_consumption


def _verified_provider_directory_profile_replay_lease(
    consumption: Mapping[str, Any],
    receipt: Mapping[str, Any],
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
) -> VerifiedDatabaseCapacityLease | AuthenticatedHistoricalCapacityLease:
    """Verify the immutable lease consumed by the receipt's original owner."""

    accepted_at = monolith_override(
        "_provider_directory_profile_replay_timestamp", _provider_directory_profile_replay_timestamp
    )(consumption.get("accepted_at"), "accepted_at")
    try:
        canonical_lease_json = consumption["canonical_lease_json"]
        if not isinstance(canonical_lease_json, str):
            raise TypeError("canonical_lease_json")
        capacity_attestation_by_field = {
            "lease": monolith_override("json", json).loads(canonical_lease_json),
            "signature": consumption["signature"],
        }
        trust = monolith_override(
            "profile_capacity_runtime", profile_capacity_runtime
        ).configured_capacity_lease_trust()
        binding = monolith_override("_profile_replay_lease_binding", _profile_replay_lease_binding)(
            consumption, receipt
        )
        lease, expected_consumption = _verify_replay_lease_branch(
            capacity_attestation_by_field, trust, binding, geometry, accepted_at
        )
    except (KeyError, TypeError, ValueError, RuntimeError) as exc:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_capacity_invalid") from exc
    identity_fn = monolith_override(
        "_provider_directory_profile_capacity_consumption_identity",
        _provider_directory_profile_capacity_consumption_identity,
    )
    if identity_fn(consumption) != identity_fn(expected_consumption):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_capacity_consumption_changed")
    return lease


def _assert_provider_directory_profile_replay_receipt(
    consumption: Mapping[str, Any],
    receipt: Mapping[str, Any],
    execution: ProviderDirectoryProfileExecution,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
) -> None:
    expected_generation_id = (
        "pdprofile_"
        + monolith_override("hashlib", hashlib)
        .sha256(f"{receipt.get('build_id')}:{receipt.get('profile_as_of')}".encode())
        .hexdigest()[:32]
    )
    expected_by_field = {
        "build_id": consumption.get("build_id"),
        "executable_plan_hash": consumption.get("executable_plan_hash"),
        "capacity_geometry_status": "verified",
        "capacity_geometry_hash": consumption.get("capacity_geometry_hash"),
        "to_source_vector_hash": consumption.get("source_vector_hash"),
        "to_source_context_vector_hash": consumption.get("source_context_vector_hash"),
        "generation_id": expected_generation_id,
        "operation": execution.attestation.operation,
        "profile_as_of": consumption.get("profile_as_of"),
        "selection_proof_id": execution.attestation.proof_id,
        "control_generation": execution.generation,
        "authority_revision": execution.attestation.authority_revision,
        "targets": {
            role: {name: geometry.relations[role + "_target"][name] for name in ("schema", "name")}
            for role in ("evidence", "profile")
        },
    }
    observed_by_field = {
        field_name: (
            monolith_override("_profile_receipt_targets", _profile_receipt_targets)(receipt)
            if field_name == "targets"
            else int(receipt.get(field_name) or 0)
            if isinstance(expected_value, int)
            else receipt.get(field_name)
        )
        for field_name, expected_value in expected_by_field.items()
    }
    if observed_by_field != expected_by_field:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_receipt_changed")
    monolith_override("_provider_directory_profile_replay_counts", _provider_directory_profile_replay_counts)(receipt)
    monolith_override(
        "_provider_directory_profile_capacity_geometry_identity", _provider_directory_profile_capacity_geometry_identity
    )(
        status=receipt.get("from_capacity_geometry_status"),
        geometry_hash=receipt.get("from_capacity_geometry_hash"),
        geometry_json=receipt.get("from_capacity_geometry_json"),
    )
    if (
        monolith_attr("_provider_directory_profile_cutover_receipt_identity")(
            receipt,
            geometry=geometry,
            expected_run_id=str(consumption.get("run_id") or ""),
        )
        is None
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_cutover_evidence_missing")


def _provider_directory_profile_replay_counts(
    receipt: Mapping[str, Any],
) -> dict[str, int]:
    field_names = (
        "evidence_rows",
        "profile_rows",
        "evidence_inserted",
        "evidence_deleted",
        "profile_inserted",
        "profile_deleted",
    )
    try:
        counts_by_name = {field_name: int(receipt[field_name]) for field_name in field_names}
    except (KeyError, TypeError, ValueError) as exc:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_counts_invalid") from exc
    if any(value < 0 for value in counts_by_name.values()):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_counts_invalid")
    return counts_by_name


async def _provider_directory_profile_replay_source_context(
    execution: ProviderDirectoryProfileExecution,
) -> tuple[
    tuple[tuple[str, str], ...],
    tuple[tuple[str, str], ...],
]:
    source_vector = monolith_override(
        "_provider_directory_profile_source_vector", _provider_directory_profile_source_vector
    )(
        (
            str(pair["source_id"]),
            str(pair["dataset_id"]),
        )
        for pair in execution.attestation.pairs
    )
    selected_source_ids, _retained_source_ids, source_contexts = await monolith_attr(
        "_provider_directory_profile_scope_source_ids"
    )(
        monolith_attr("_schema")(),
        {source_id for source_id, _dataset_id in source_vector},
        expected_source_context_digest=(execution.attestation.source_context_digest),
    )
    if tuple(selected_source_ids) != tuple(source_id for source_id, _dataset_id in source_vector):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_source_scope_changed")
    return (
        source_vector,
        monolith_override(
            "_provider_directory_profile_source_context_vector", _provider_directory_profile_source_context_vector
        )(source_contexts),
    )


def _profile_replay_serving_values(
    receipt: Mapping[str, Any],
    execution: ProviderDirectoryProfileExecution,
    source_vector: tuple[tuple[str, str], ...],
    source_context_vector: tuple[tuple[str, str], ...],
) -> dict[str, Any]:
    """Return the serving fields bound into one committed replay."""
    cutover_identity = monolith_attr("_provider_directory_profile_cutover_receipt_identity")(receipt)
    if cutover_identity is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_cutover_evidence_missing")
    return {
        "status": ("published" if execution.attestation.operation == "publish" else "purged"),
        "operation": execution.attestation.operation,
        "control_generation": execution.generation,
        "generation_id": receipt.get("generation_id"),
        "selection_proof_id": execution.attestation.proof_id,
        "authority_revision": execution.attestation.authority_revision,
        "profile_schema_version": (execution.attestation.profile_schema_version),
        "profile_strategy_version": (execution.attestation.profile_strategy_version),
        "source_vector": source_vector,
        "source_context_vector": source_context_vector,
        "executable_plan_hash": receipt.get("executable_plan_hash"),
        "capacity_geometry_status": "verified",
        "capacity_geometry_hash": receipt.get("capacity_geometry_hash"),
        "targets": monolith_override("_profile_receipt_targets", _profile_receipt_targets)(receipt),
        "evidence_rows": int(receipt.get("evidence_rows") or 0),
        "profile_rows": int(receipt.get("profile_rows") or 0),
        "profile_as_of": receipt.get("profile_as_of"),
        "cutover_forecast_hash": cutover_identity[0],
    }


def _assert_provider_directory_profile_replay_serving(
    serving: _ProviderDirectoryProfileServingState,
    serving_row: Mapping[str, Any],
    receipt: Mapping[str, Any],
    execution: ProviderDirectoryProfileExecution,
    source_vector: tuple[tuple[str, str], ...],
    source_context_vector: tuple[tuple[str, str], ...],
) -> None:
    """Verify that replay evidence still names the exact serving state."""
    expected_by_field = monolith_override("_profile_replay_serving_values", _profile_replay_serving_values)(
        receipt,
        execution,
        source_vector,
        source_context_vector,
    )
    observed_by_field = {field_name: getattr(serving, field_name) for field_name in expected_by_field}
    receipt_geometry = monolith_override(
        "_provider_directory_profile_capacity_geometry_identity", _provider_directory_profile_capacity_geometry_identity
    )(
        status=receipt.get("capacity_geometry_status"),
        geometry_hash=receipt.get("capacity_geometry_hash"),
        geometry_json=receipt.get("capacity_geometry_json"),
    )
    serving_geometry = (
        serving.capacity_geometry_status,
        serving.capacity_geometry_hash,
        serving.capacity_geometry_json,
    )
    receipt_time = monolith_override(
        "_provider_directory_profile_replay_timestamp", _provider_directory_profile_replay_timestamp
    )(
        receipt.get("committed_at"),
        "committed_at",
    )
    published_time = monolith_override(
        "_provider_directory_profile_replay_timestamp", _provider_directory_profile_replay_timestamp
    )(
        serving_row.get("published_at"),
        "published_at",
    )
    updated_time = monolith_override(
        "_provider_directory_profile_replay_timestamp", _provider_directory_profile_replay_timestamp
    )(
        serving_row.get("updated_at"),
        "updated_at",
    )
    if (
        observed_by_field != expected_by_field
        or serving_geometry != receipt_geometry
        or published_time != receipt_time
        or updated_time != receipt_time
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_serving_generation_changed")


def _provider_directory_profile_replay_metrics(
    receipt: Mapping[str, Any],
    serving: _ProviderDirectoryProfileServingState,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    lease: VerifiedDatabaseCapacityLease | AuthenticatedHistoricalCapacityLease,
    receipt_run_id: str,
    requested_run_id: str,
) -> dict[str, Any]:
    metrics = monolith_override("_provider_directory_profile_replay_counts", _provider_directory_profile_replay_counts)(
        receipt
    )
    committed_replay_by_field = {
        "run_id": receipt_run_id,
        "build_id": receipt["build_id"],
        "committed_at": monolith_override(
            "_provider_directory_profile_replay_timestamp", _provider_directory_profile_replay_timestamp
        )(
            receipt["committed_at"],
            "committed_at",
        ).isoformat(),
    }
    if requested_run_id != receipt_run_id:
        committed_replay_by_field["replayed_by_run_id"] = requested_run_id
    metrics.update(
        {
            "selected_evidence_rows": metrics["evidence_rows"],
            "generation_id": serving.generation_id,
            "profile_as_of": serving.profile_as_of,
            "dataset_ids": sorted({dataset_id for _source_id, dataset_id in serving.source_vector}),
            "incremental": True,
            "capacity": monolith_override(
                "_provider_directory_profile_capacity_metric_map", _provider_directory_profile_capacity_metric_map
            )(
                geometry,
                lease,
            ),
            "committed_replay": committed_replay_by_field,
        }
    )
    return metrics


async def _provider_directory_profile_committed_receipt(
    *,
    schema: str,
    execution: ProviderDirectoryProfileExecution,
) -> dict[str, Any] | None:
    """Resolve one proof-bound receipt and reject reused identities."""

    receipt_rows = await monolith_override("db", db).all(
        f"""
        SELECT *
          FROM {monolith_override("_provider_directory_profile_delta_receipt_ref", _provider_directory_profile_delta_receipt_ref)(schema)}
         WHERE control_generation = :control_generation
            OR selection_proof_id = :selection_proof_id
         ORDER BY control_generation, selection_proof_id, build_id
         LIMIT 3;
        """,
        control_generation=execution.generation,
        selection_proof_id=execution.attestation.proof_id,
    )
    exact_rows: list[dict[str, Any]] = []
    has_conflict = False
    for receipt_row in receipt_rows:
        receipt = monolith_attr("_pagination_checkpoint_row_mapping")(receipt_row)
        try:
            control_generation = int(receipt.get("control_generation") or 0)
        except TypeError, ValueError:
            has_conflict = True
            continue
        is_generation_match = control_generation == execution.generation
        is_proof_match = receipt.get("selection_proof_id") == execution.attestation.proof_id
        if is_generation_match and is_proof_match:
            exact_rows.append(receipt)
        else:
            has_conflict = True
    if has_conflict:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_receipt_identity_conflict")
    if len(exact_rows) > 1:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_receipt_ambiguous")
    return exact_rows[0] if exact_rows else None


def _profile_replay_owner_run_id(
    receipt: Mapping[str, Any],
) -> str:
    """Return the exact run bound into the immutable cutover evidence."""

    if monolith_attr("_provider_directory_profile_cutover_receipt_identity")(receipt) is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_cutover_evidence_missing")
    forecast_by_field = receipt.get("cutover_forecast_json")
    if isinstance(forecast_by_field, str):
        try:
            forecast_by_field = monolith_override("json", json).loads(forecast_by_field)
        except (TypeError, ValueError) as exc:
            raise ProviderDirectoryArtifactBuildStale(
                "provider_directory_profile_replay_receipt_owner_invalid"
            ) from exc
    owner_run_id = (
        monolith_attr("_clean_text")(forecast_by_field.get("run_id"))
        if isinstance(forecast_by_field, Mapping)
        else None
    )
    if owner_run_id is None or monolith_override("re", re).fullmatch(r"run_[0-9a-f]{32}", owner_run_id) is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_receipt_owner_invalid")
    return owner_run_id


async def _replay_control_run(schema: str, run_id: str) -> None:
    """Verify the requesting control run remains the active importer owner."""
    import_run_table = monolith_override("ImportRun", ImportRun).__tablename__
    control_row = await monolith_override("db", db).first(
        f"SELECT run_id, importer, status FROM {monolith_attr('_unscoped_qt')(schema, import_run_table)} WHERE run_id = :run_id;",
        run_id=run_id,
    )
    control_by_field = (
        monolith_attr("_pagination_checkpoint_row_mapping")(control_row) if control_row is not None else {}
    )
    if (
        control_by_field.get("run_id") != run_id
        or control_by_field.get("importer") != "provider-directory-fhir"
        or control_by_field.get("status") != "running"
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_control_run_changed")


async def _replay_current_consumption(
    consumption_ref: str,
    run_id: str,
) -> Any | None:
    """Resolve the requesting run's sole retained lease consumption."""
    consumption_rows = await monolith_override("db", db).all(
        f"SELECT * FROM {consumption_ref} "
        "WHERE admission_purpose = 'profile' AND run_id = :run_id ORDER BY attestation_id LIMIT 2;",
        run_id=run_id,
    )
    if len(consumption_rows) > 1:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_consumption_ambiguous")
    if not consumption_rows:
        return None
    return consumption_rows[0]


async def _replay_exact_receipt(
    schema: str,
    execution: ProviderDirectoryProfileExecution,
    current_consumption_row: Any | None,
) -> dict[str, Any] | None:
    """Resolve the proof receipt or diagnose an incomplete prior admission."""
    receipt = await monolith_override(
        "_provider_directory_profile_committed_receipt", _provider_directory_profile_committed_receipt
    )(
        schema=schema,
        execution=execution,
    )
    if receipt is not None or current_consumption_row is None:
        return receipt
    current_consumption = monolith_attr("_pagination_checkpoint_row_mapping")(current_consumption_row)
    receipt_row = await monolith_override("db", db).first(
        f"SELECT * FROM {monolith_override('_provider_directory_profile_delta_receipt_ref', _provider_directory_profile_delta_receipt_ref)(schema)} WHERE build_id = :build_id;",
        build_id=current_consumption.get("build_id"),
    )
    if receipt_row is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_receipt_missing")
    raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_receipt_identity_conflict")


async def _replay_bound_consumption(
    consumption_ref: str,
    receipt_run_id: str,
    build_id: Any,
) -> dict[str, Any]:
    """Resolve the sole immutable lease consumption bound to a receipt."""
    consumption_rows = await monolith_override("db", db).all(
        f"""
        SELECT *
          FROM {consumption_ref}
         WHERE run_id = :receipt_run_id
           AND admission_purpose = 'profile'
           AND build_id = :build_id
         ORDER BY attestation_id
         LIMIT 2;
        """,
        receipt_run_id=receipt_run_id,
        build_id=build_id,
    )
    if len(consumption_rows) != 1:
        reason = "missing" if not consumption_rows else "ambiguous"
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_consumption_" + reason)
    return monolith_attr("_pagination_checkpoint_row_mapping")(consumption_rows[0])


async def _assert_replay_owner(
    schema: str,
    receipt_run_id: str,
    requested_run_id: str,
) -> None:
    """Verify a cross-run replay names one terminal importer owner."""
    if receipt_run_id == requested_run_id:
        return
    import_run_table = monolith_override("ImportRun", ImportRun).__tablename__
    owner_row = await monolith_override("db", db).first(
        f"SELECT run_id, importer, status FROM "
        f"{monolith_attr('_unscoped_qt')(schema, import_run_table)} "
        "WHERE run_id = :receipt_run_id;",
        receipt_run_id=receipt_run_id,
    )
    owner_by_field = monolith_attr("_pagination_checkpoint_row_mapping")(owner_row) if owner_row is not None else {}
    if (
        owner_by_field.get("run_id") != receipt_run_id
        or owner_by_field.get("importer") != "provider-directory-fhir"
        or owner_by_field.get("status")
        not in {
            "succeeded",
            "failed",
            "canceled",
            "cancelled",
            "dead_letter",
        }
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_competing_owner")


def _replay_capacity_artifacts(
    consumption: Mapping[str, Any],
    receipt: Mapping[str, Any],
    execution: ProviderDirectoryProfileExecution,
    *,
    relations: Mapping[str, Any] | None = None,
) -> tuple[
    profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    VerifiedDatabaseCapacityLease | AuthenticatedHistoricalCapacityLease,
]:
    """Verify the immutable receipt geometry and its consumed lease."""
    geometry = monolith_override(
        "_provider_directory_profile_replay_geometry", _provider_directory_profile_replay_geometry
    )(receipt, execution, relations=relations)
    monolith_override(
        "_assert_provider_directory_profile_replay_receipt", _assert_provider_directory_profile_replay_receipt
    )(
        consumption,
        receipt,
        execution,
        geometry,
    )
    lease = monolith_override(
        "_verified_provider_directory_profile_replay_lease", _verified_provider_directory_profile_replay_lease
    )(
        consumption,
        receipt,
        geometry,
    )
    return geometry, lease


async def _replay_serving_state(
    schema: str,
    execution: ProviderDirectoryProfileExecution,
    receipt: Mapping[str, Any],
) -> _ProviderDirectoryProfileServingState:
    """Verify and return the serving generation named by the receipt."""
    serving_row_raw = await monolith_override("db", db).first(
        f"SELECT * FROM {monolith_override('_provider_directory_profile_serving_generation_ref', _provider_directory_profile_serving_generation_ref)(schema)} WHERE singleton_key = 'global';"
    )
    if serving_row_raw is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_serving_missing")
    serving_row = monolith_attr("_pagination_checkpoint_row_mapping")(serving_row_raw)
    serving = monolith_attr("_provider_directory_profile_serving_state_from_row")(serving_row)
    source_vector, source_context_vector = await monolith_override(
        "_provider_directory_profile_replay_source_context", _provider_directory_profile_replay_source_context
    )(execution)
    monolith_override(
        "_assert_provider_directory_profile_replay_serving", _assert_provider_directory_profile_replay_serving
    )(
        serving,
        serving_row,
        receipt,
        execution,
        source_vector,
        source_context_vector,
    )
    return serving


async def _assert_replay_database(
    schema: str,
    serving: _ProviderDirectoryProfileServingState,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    lease: VerifiedDatabaseCapacityLease | AuthenticatedHistoricalCapacityLease,
) -> None:
    """Verify retained replay still addresses the authorized logical targets."""
    database_identity = await monolith_override(
        "_provider_directory_profile_capacity_database_identity", _provider_directory_profile_capacity_database_identity
    )(
        schema,
        serving,
    )
    for role, retained in geometry.relations.items():
        if role not in database_identity.relations:
            continue
        current = database_identity.relations[role]
        if any(current[name] != retained[name] for name in ("schema", "name")):
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_target_changed")


def _assert_replay_timeline(
    consumption: Mapping[str, Any],
    receipt: Mapping[str, Any],
    lease: VerifiedDatabaseCapacityLease | AuthenticatedHistoricalCapacityLease,
) -> None:
    """Verify acceptance, commit, deadline, and expiry remain ordered."""
    committed_at = monolith_override(
        "_provider_directory_profile_replay_timestamp", _provider_directory_profile_replay_timestamp
    )(
        receipt.get("committed_at"),
        "committed_at",
    )
    accepted_at = monolith_override(
        "_provider_directory_profile_replay_timestamp", _provider_directory_profile_replay_timestamp
    )(
        consumption.get("accepted_at"),
        "accepted_at",
    )
    if not (accepted_at <= committed_at < lease.max_build_deadline <= lease.expires_at):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_timeline_invalid")


async def _committed_replay_result(
    schema: str,
    consumption_ref: str,
    run_id: str,
    execution: ProviderDirectoryProfileExecution,
    fence: ProviderDirectoryArtifactDatasetFence,
) -> dict[str, Any] | None:
    """Verify one committed replay within the caller's read transaction."""
    await monolith_override("_replay_control_run", _replay_control_run)(schema, run_id)
    current_consumption_row = await monolith_override("_replay_current_consumption", _replay_current_consumption)(
        consumption_ref,
        run_id,
    )
    receipt = await monolith_override("_replay_exact_receipt", _replay_exact_receipt)(
        schema,
        execution,
        current_consumption_row,
    )
    if receipt is None:
        return None
    receipt_run_id = monolith_attr("_provider_directory_profile_replay_receipt_owner_run_id")(receipt)
    if receipt_run_id != run_id and current_consumption_row is not None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_current_consumption_conflict")
    consumption = await monolith_override("_replay_bound_consumption", _replay_bound_consumption)(
        consumption_ref,
        receipt_run_id,
        receipt.get("build_id"),
    )
    await monolith_override("_assert_replay_owner", _assert_replay_owner)(schema, receipt_run_id, run_id)
    serving = await monolith_override("_replay_serving_state", _replay_serving_state)(schema, execution, receipt)
    database = await monolith_override(
        "_provider_directory_profile_capacity_database_identity", _provider_directory_profile_capacity_database_identity
    )(schema, serving)
    geometry, lease = monolith_override("_replay_capacity_artifacts", _replay_capacity_artifacts)(
        consumption, receipt, execution, relations=database.relations
    )
    await monolith_override("_assert_replay_database", _assert_replay_database)(schema, serving, geometry, lease)
    monolith_override("_assert_replay_timeline", _assert_replay_timeline)(consumption, receipt, lease)
    if not await monolith_attr("_is_provider_directory_dataset_cutover_committed")(fence):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_replay_dataset_pointer_changed")
    return monolith_override("_provider_directory_profile_replay_metrics", _provider_directory_profile_replay_metrics)(
        receipt,
        serving,
        geometry,
        lease,
        receipt_run_id,
        run_id,
    )


async def _provider_directory_profile_committed_run_replay(
    *,
    run_id: str | None,
    control_run_id: str | None,
    execution: ProviderDirectoryProfileExecution,
    fence: ProviderDirectoryArtifactDatasetFence,
) -> dict[str, Any] | None:
    """Return an exact committed generation result without new admission."""

    if (
        run_id is None
        or control_run_id is None
        or run_id != control_run_id
        or monolith_override("re", re).fullmatch(r"run_[0-9a-f]{32}", run_id) is None
    ):
        return None
    schema = monolith_attr("_schema")()
    consumption_table = monolith_override(
        "ProviderDirectoryProfileCapacityLeaseConsumption",
        ProviderDirectoryProfileCapacityLeaseConsumption,
    ).__tablename__
    consumption_ref = monolith_attr("_unscoped_qt")(schema, consumption_table)
    async with monolith_override("db", db).transaction():
        await monolith_override("db", db).status("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;")
        replay = (
            monolith_override("profile_initial", profile_initial).committed_replay
            if monolith_override("profile_initial_contract", profile_initial_contract).execution_initial_requested(
                execution
            )
            else None
        )
        if replay is not None:
            return await replay(monolith_module(), schema, consumption_ref, run_id, execution, fence)
        return await monolith_override("_committed_replay_result", _committed_replay_result)(
            schema,
            consumption_ref,
            run_id,
            execution,
            fence,
        )
