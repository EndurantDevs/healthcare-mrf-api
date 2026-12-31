# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile capacity preflight receipt binding, persistence, and consumption."""

from __future__ import annotations

import datetime
import json
from collections.abc import Mapping
from typing import Any

from db.models import db
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_initial_contract as profile_initial_contract
from process.importers.provider_directory.capacity.preflight_state import (
    _profile_capacity_preflight_clock,
    _profile_capacity_preflight_receipt_layout,
    _profile_capacity_preflight_receipt_ref,
    _profile_capacity_preflight_serving_payload,
    _profile_capacity_quiescence,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    _coerce_rowcount,
    _ProfileAdmissionWorkload,
    _ProfileCapacityReceiptContext,
    _ProviderDirectoryProfileIdentityInputs,
)
from process.provider_directory_profile_capacity_attestation import VerifiedDatabaseCapacityLease
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD,
    CAPACITY_PREFLIGHT_CONTRACT_ID,
    CAPACITY_PREFLIGHT_REQUEST_CONTRACT_ID,
    CAPACITY_SERVING_PREFLIGHT_DIGEST_DOMAIN,
    ProviderDirectoryProfileCapacityPreflightError,
    ProviderDirectoryProfileCapacityPreflightRequest,
    preflight_domain_sha256,
    profile_execution_identity_payload,
    utc_second_text,
)
from process.provider_directory_profile_selection import (
    PROFILE_EXECUTION_CONTRACT_ID,
    ProviderDirectoryProfileExecution,
)

__all__ = (
    "_assert_profile_capacity_preflight_static_binding",
    "_assert_profile_capacity_receipt_body_binding",
    "_assert_profile_capacity_receipt_open",
    "_assert_profile_capacity_receipt_serving",
    "_assert_profile_capacity_receipt_state",
    "_assert_profile_capacity_receipt_storage",
    "_consume_profile_capacity_preflight_receipt",
    "_mark_profile_capacity_receipt_consumed",
    "_persist_or_replay_capacity_receipt",
    "_profile_capacity_expected_execution_identity",
    "_profile_capacity_preflight_existing_receipt",
    "_profile_capacity_preflight_receipt_values",
    "_profile_capacity_preflight_stored_receipt",
    "_provider_directory_profile_capacity_preflight_receipt",
)


def _profile_capacity_preflight_stored_receipt(
    receipt_row: Mapping[str, Any],
    lease: VerifiedDatabaseCapacityLease,
) -> dict[str, Any]:
    from process.provider_directory_cms_capacity_contract import read_capacity_preflight_receipt

    try:
        return read_capacity_preflight_receipt(receipt_row, lease)
    except (ProviderDirectoryProfileCapacityPreflightError, ValueError) as exc:
        raise ProviderDirectoryArtifactBuildStale(
            "provider_directory_profile_capacity_preflight_receipt_invalid"
        ) from exc


def _profile_capacity_expected_execution_identity(
    execution: ProviderDirectoryProfileExecution,
) -> dict[str, Any]:
    attestation = execution.attestation
    return {
        "execution_contract_id": PROFILE_EXECUTION_CONTRACT_ID,
        "selection_proof_id": attestation.proof_id,
        "selection_fingerprint": attestation.selection_fingerprint,
        "profile_input_digest": attestation.profile_input_digest,
        "source_context_digest": attestation.source_context_digest,
        "generation": execution.generation,
        "operation": attestation.operation,
        "profile_schema_version": attestation.profile_schema_version,
        "profile_strategy_version": attestation.profile_strategy_version,
        "materialization_mode": "full_swap"
        if monolith_override("profile_initial_contract", profile_initial_contract).execution_initial_requested(
            execution
        )
        else "source_delta",
    }


def _assert_profile_capacity_receipt_body_binding(
    receipt_row_by_field: Mapping[str, Any],
    receipt_by_field: Mapping[str, Any],
    execution: ProviderDirectoryProfileExecution,
    workload: _ProfileAdmissionWorkload,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    lease: VerifiedDatabaseCapacityLease,
) -> None:
    geometry_hash = monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(geometry)
    signing_guard = lease.signing_preflight_guard
    initial = isinstance(
        geometry, monolith_override("profile_initial_contract", profile_initial_contract).InitialCapacityGeometry
    )
    has_changed_binding = (
        receipt_by_field.get("contract_id")
        != (
            monolith_override("profile_initial_contract", profile_initial_contract).RECEIPT_CONTRACT
            if initial
            else CAPACITY_PREFLIGHT_CONTRACT_ID
        )
        or receipt_by_field.get("request_contract_id")
        != (
            monolith_override("profile_initial_contract", profile_initial_contract).REQUEST_CONTRACT
            if initial
            else CAPACITY_PREFLIGHT_REQUEST_CONTRACT_ID
        )
        or receipt_by_field.get("profile_execution_identity")
        != monolith_override(
            "_profile_capacity_expected_execution_identity", _profile_capacity_expected_execution_identity
        )(execution)
        or receipt_by_field.get("capacity_limits") != workload.limits_payload
        or receipt_by_field.get("capacity_limits_sha256") != workload.limits_sha256
        or receipt_by_field.get("capacity_geometry_hash") != geometry_hash
        or receipt_by_field.get("capacity_geometry")
        != monolith_override("profile_capacity", profile_capacity).capacity_geometry_payload(geometry)
        or receipt_by_field.get("required_reservation_bytes_by_storage_class")
        != geometry.reservation_bytes_by_storage_class
        or receipt_row_by_field.get("expires_at") != lease.expires_at
        or receipt_by_field.get("expires_at") != monolith_override("utc_second_text", utc_second_text)(lease.expires_at)
        or signing_guard.get("healthcare_receipt") != dict(receipt_by_field)
        or signing_guard.get("healthcare_receipt_sha256") != lease.nonce
        or signing_guard.get("healthcare_request_sha256") != receipt_by_field.get("request_sha256")
        or signing_guard.get(CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD)
        != receipt_by_field.get(CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD)
        or signing_guard.get("capacity_limits_sha256") != workload.limits_sha256
    )
    if has_changed_binding:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_binding_changed")


def _assert_profile_capacity_preflight_static_binding(
    receipt_row: Mapping[str, Any],
    receipt_by_field: Mapping[str, Any],
    execution: ProviderDirectoryProfileExecution,
    workload: _ProfileAdmissionWorkload,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    lease: VerifiedDatabaseCapacityLease,
) -> None:
    """Require the durable row and signed receipt to match exact admission."""

    geometry_hash = monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(geometry)
    initial = isinstance(
        geometry, monolith_override("profile_initial_contract", profile_initial_contract).InitialCapacityGeometry
    )
    expected_by_field = {
        "request_sha256": receipt_by_field.get("request_sha256"),
        "request_nonce": receipt_by_field.get("request_nonce"),
        CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD: receipt_by_field.get(CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD),
        "contract_id": monolith_override("profile_initial_contract", profile_initial_contract).RECEIPT_CONTRACT
        if initial
        else CAPACITY_PREFLIGHT_CONTRACT_ID,
        "request_contract_id": monolith_override("profile_initial_contract", profile_initial_contract).REQUEST_CONTRACT
        if initial
        else CAPACITY_PREFLIGHT_REQUEST_CONTRACT_ID,
        "limits_contract_id": workload.limits_payload["contract_id"],
        "selection_proof_id": execution.attestation.proof_id,
        "profile_input_digest": execution.attestation.profile_input_digest,
        "control_generation": execution.generation,
        "profile_schema_version": execution.attestation.profile_schema_version,
        "profile_strategy_version": (execution.attestation.profile_strategy_version),
        "materialization_mode": geometry.materialization_mode,
        "limits_sha256": workload.limits_sha256,
        "capacity_geometry_hash": geometry_hash,
        "serving_preflight_sha256": receipt_by_field.get("serving_generation_preflight_sha256"),
        "quiescence_sha256": receipt_by_field.get("quiescence_sha256"),
    }
    if any(receipt_row.get(field_name) != expected_value for field_name, expected_value in expected_by_field.items()):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_binding_changed")
    monolith_override("_assert_profile_capacity_receipt_body_binding", _assert_profile_capacity_receipt_body_binding)(
        receipt_row, receipt_by_field, execution, workload, geometry, lease
    )


def _assert_profile_capacity_receipt_open(
    receipt_row_by_field: Mapping[str, Any],
    lease: VerifiedDatabaseCapacityLease,
    observed_at: datetime.datetime,
) -> None:
    datetime_type = monolith_override("datetime", datetime).datetime
    expires_at = receipt_row_by_field.get("expires_at")
    if (
        receipt_row_by_field.get("consumed_at") is not None
        or not isinstance(receipt_row_by_field.get("issued_at"), datetime_type)
        or expires_at is None
        or expires_at <= observed_at
        or lease.observed_at > lease.issued_at
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_receipt_expired")


async def _assert_profile_capacity_receipt_storage(
    schema: str,
    receipt_by_field: Mapping[str, Any],
) -> None:
    observed_storage = await monolith_override(
        "_profile_capacity_preflight_receipt_layout", _profile_capacity_preflight_receipt_layout
    )(schema)
    if receipt_by_field.get("preflight_receipt_storage") != observed_storage:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_storage_changed")


def _assert_profile_capacity_receipt_serving(
    receipt_by_field: Mapping[str, Any],
    identity: _ProviderDirectoryProfileIdentityInputs,
) -> None:
    serving_by_field = receipt_by_field.get("serving_generation_preflight")
    if not isinstance(serving_by_field, Mapping):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_serving_changed")
    if identity.initial_targets is not None:
        payload_by_field = identity.initial_targets.payload
        if serving_by_field != payload_by_field or receipt_by_field.get(
            "serving_generation_preflight_sha256"
        ) != monolith_override("profile_initial_contract", profile_initial_contract).target_state_sha256(
            payload_by_field
        ):
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_initial_target_changed")
        return
    observed_serving_by_field = monolith_override(
        "_profile_capacity_preflight_serving_payload", _profile_capacity_preflight_serving_payload
    )(
        identity.serving_state,
        resolution=str(serving_by_field.get("resolution")),
    )
    observed_serving_sha256 = monolith_override("preflight_domain_sha256", preflight_domain_sha256)(
        CAPACITY_SERVING_PREFLIGHT_DIGEST_DOMAIN,
        observed_serving_by_field,
    )
    if (
        dict(serving_by_field) != observed_serving_by_field
        or receipt_by_field.get("serving_generation_preflight_sha256") != observed_serving_sha256
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_serving_changed")


async def _assert_profile_capacity_receipt_state(
    schema: str,
    run_id: str,
    receipt_by_field: Mapping[str, Any],
    runtime_observation: Mapping[str, Any],
    observed_at: datetime.datetime,
) -> None:
    quiescence_by_field, quiescence_sha256 = await monolith_override(
        "_profile_capacity_quiescence", _profile_capacity_quiescence
    )(
        schema,
        observed_at=observed_at,
        request_sha256=str(receipt_by_field["request_sha256"]),
        current_run_id=run_id,
        verified_receipts=(receipt_by_field,),
    )
    if (
        receipt_by_field.get("quiescence") != quiescence_by_field
        or receipt_by_field.get("quiescence_sha256") != quiescence_sha256
        or receipt_by_field.get("runtime_observation") != dict(runtime_observation)
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_state_changed")


async def _mark_profile_capacity_receipt_consumed(
    schema: str,
    run_id: str,
    lease: VerifiedDatabaseCapacityLease,
    observed_at: datetime.datetime,
) -> None:
    updated_count = monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            f"""
            UPDATE {monolith_override("_profile_capacity_preflight_receipt_ref", _profile_capacity_preflight_receipt_ref)(schema)}
               SET consumed_at = :consumed_at,
                   consumed_run_id = :run_id,
                   consumed_attestation_id = :attestation_id
             WHERE receipt_sha256 = :receipt_sha256
               AND consumed_at IS NULL
               AND expires_at > :consumed_at;
            """,
            consumed_at=observed_at,
            run_id=run_id,
            attestation_id=lease.attestation_id,
            receipt_sha256=lease.nonce,
        )
    )
    if updated_count != 1:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_consume_lost")


async def _consume_profile_capacity_preflight_receipt(
    *,
    schema: str,
    run_id: str,
    execution: ProviderDirectoryProfileExecution,
    identity: _ProviderDirectoryProfileIdentityInputs,
    workload: _ProfileAdmissionWorkload,
    geometry: profile_capacity.ProviderDirectoryProfileCapacityGeometry,
    lease: VerifiedDatabaseCapacityLease,
    runtime_observation: Mapping[str, Any],
) -> None:
    """Recheck and atomically consume the signed receipt hash."""

    receipt_row = await monolith_override("db", db).first(
        f"""
        SELECT *
          FROM {monolith_override("_profile_capacity_preflight_receipt_ref", _profile_capacity_preflight_receipt_ref)(schema)}
         WHERE receipt_sha256 = :receipt_sha256
         FOR UPDATE;
        """,
        receipt_sha256=lease.nonce,
    )
    if receipt_row is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_receipt_missing")
    receipt_row_by_field = monolith_attr("_pagination_checkpoint_row_mapping")(receipt_row)
    receipt_by_field = monolith_override(
        "_profile_capacity_preflight_stored_receipt", _profile_capacity_preflight_stored_receipt
    )(
        receipt_row_by_field,
        lease,
    )
    observed_at = await monolith_override("_profile_capacity_preflight_clock", _profile_capacity_preflight_clock)()
    monolith_override("_assert_profile_capacity_receipt_open", _assert_profile_capacity_receipt_open)(
        receipt_row_by_field, lease, observed_at
    )
    monolith_override(
        "_assert_profile_capacity_preflight_static_binding", _assert_profile_capacity_preflight_static_binding
    )(
        receipt_row_by_field,
        receipt_by_field,
        execution,
        workload,
        geometry,
        lease,
    )
    await monolith_override("_assert_profile_capacity_receipt_storage", _assert_profile_capacity_receipt_storage)(
        schema, receipt_by_field
    )
    monolith_override("_assert_profile_capacity_receipt_serving", _assert_profile_capacity_receipt_serving)(
        receipt_by_field, identity
    )
    await monolith_override("_assert_profile_capacity_receipt_state", _assert_profile_capacity_receipt_state)(
        schema, run_id, receipt_by_field, runtime_observation, observed_at
    )
    await monolith_override("_mark_profile_capacity_receipt_consumed", _mark_profile_capacity_receipt_consumed)(
        schema, run_id, lease, observed_at
    )


async def _profile_capacity_preflight_existing_receipt(
    schema: str,
    request: ProviderDirectoryProfileCapacityPreflightRequest,
) -> Mapping[str, Any] | None:
    receipt_rows = await monolith_override("db", db).all(
        f"""
        SELECT *
          FROM {monolith_override("_profile_capacity_preflight_receipt_ref", _profile_capacity_preflight_receipt_ref)(schema)}
         WHERE request_sha256 = :request_sha256
            OR request_nonce = :request_nonce
         ORDER BY receipt_sha256;
        """,
        request_sha256=request.request_sha256,
        request_nonce=request.request_nonce,
    )
    if not receipt_rows:
        return None
    if len(receipt_rows) != 1:
        raise RuntimeError("provider_directory_profile_capacity_preflight_ledger_corrupt")
    existing = monolith_attr("_pagination_checkpoint_row_mapping")(receipt_rows[0])
    if (
        existing.get("request_sha256") != request.request_sha256
        or existing.get("request_nonce") != request.request_nonce
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_nonce_reused")
    return existing


def _provider_directory_profile_capacity_preflight_receipt(
    request: ProviderDirectoryProfileCapacityPreflightRequest,
    context: _ProfileCapacityReceiptContext,
) -> dict[str, Any]:
    """Return the closed single-use input needed by an external attestor."""

    geometry = context.geometry_state.geometry
    workload = context.workload
    is_initial = monolith_override("profile_initial_contract", profile_initial_contract).is_initial_request(request)
    receipt_by_field = {
        "contract_id": monolith_override("profile_initial_contract", profile_initial_contract).RECEIPT_CONTRACT
        if is_initial
        else CAPACITY_PREFLIGHT_CONTRACT_ID,
        "request_contract_id": request.request_payload["contract_id"],
        **(
            {
                "profile_materialization": monolith_override(
                    "profile_initial_contract", profile_initial_contract
                ).MATERIALIZATION
            }
            if is_initial
            else {}
        ),
        "request_sha256": request.request_sha256,
        "request_nonce": request.request_nonce,
        CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD: (request.control_plane_receipt_sha256),
        "issued_at": monolith_override("utc_second_text", utc_second_text)(context.issued_at),
        "expires_at": monolith_override("utc_second_text", utc_second_text)(request.expires_at),
        "profile_execution_identity": (
            monolith_override("profile_execution_identity_payload", profile_execution_identity_payload)(request)
        ),
        "capacity_limits": workload.limits_payload,
        "capacity_limits_sha256": workload.limits_sha256,
        "capacity_geometry_hash": (
            monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(geometry)
        ),
        "capacity_geometry": (
            monolith_override("profile_capacity", profile_capacity).capacity_geometry_payload(geometry)
        ),
        "required_reservation_bytes_by_storage_class": (geometry.reservation_bytes_by_storage_class),
        "artifact_scope_projection": {
            "projected_rows": (workload.artifact_projection.projected_rows),
            "projected_logical_bytes": (workload.artifact_projection.projected_logical_bytes),
            "projection_hash": (workload.artifact_projection.projection_hash),
        },
        "runtime_observation": dict(context.runtime_observation),
        "serving_generation_preflight": context.serving.payload,
        "serving_generation_preflight_sha256": context.serving.payload_sha256,
        "quiescence": dict(context.quiescence),
        "quiescence_sha256": context.quiescence_sha256,
        "preflight_receipt_storage": dict(context.receipt_storage),
    }
    receipt_by_field["receipt_sha256"] = monolith_override("preflight_domain_sha256", preflight_domain_sha256)(
        receipt_by_field["contract_id"],
        receipt_by_field,
    )
    return receipt_by_field


def _profile_capacity_preflight_receipt_values(
    request: ProviderDirectoryProfileCapacityPreflightRequest,
    receipt: Mapping[str, Any],
    *,
    issued_at: datetime.datetime,
) -> dict[str, Any]:
    from process.provider_directory_cms_capacity_contract import capacity_preflight_receipt_row_values

    return capacity_preflight_receipt_row_values(request, receipt, issued_at=issued_at)


async def _persist_or_replay_capacity_receipt(
    schema: str,
    request: ProviderDirectoryProfileCapacityPreflightRequest,
    receipt: dict[str, Any],
    existing: Mapping[str, Any] | None,
    *,
    issued_at: datetime.datetime,
    observed_at: datetime.datetime,
) -> dict[str, Any]:
    """Insert once or return only a byte-identical still-open receipt."""

    expected_values = monolith_override(
        "_profile_capacity_preflight_receipt_values", _profile_capacity_preflight_receipt_values
    )(
        request,
        receipt,
        issued_at=issued_at,
    )
    if existing is not None:
        existing_receipt: Any = existing.get("receipt_json")
        if isinstance(existing_receipt, str):
            existing_receipt = monolith_override("json", json).loads(existing_receipt)
        if (
            existing.get("consumed_at") is not None
            or existing.get("expires_at") != request.expires_at
            or request.expires_at <= observed_at
            or existing_receipt != receipt
            or any(
                existing.get(field_name) != expected_value
                for field_name, expected_value in expected_values.items()
                if field_name not in {"receipt_json"}
            )
        ):
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_replay_changed")
        return dict(existing_receipt)
    inserted_count = monolith_override("_coerce_rowcount", _coerce_rowcount)(
        await monolith_override("db", db).status(
            f"""
            INSERT INTO {
                monolith_override("_profile_capacity_preflight_receipt_ref", _profile_capacity_preflight_receipt_ref)(
                    schema
                )
            } (
                {", ".join(monolith_attr("_q")(field_name) for field_name in expected_values)}
            ) VALUES (
                {
                ", ".join(
                    "CAST(:receipt_json AS jsonb)" if field_name == "receipt_json" else ":" + field_name
                    for field_name in expected_values
                )
            }
            );
            """,
            **expected_values,
        )
    )
    if inserted_count != 1:
        raise RuntimeError("provider_directory_profile_capacity_preflight_insert_failed")
    return receipt
