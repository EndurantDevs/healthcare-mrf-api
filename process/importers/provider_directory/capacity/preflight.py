# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile capacity preflight snapshots and authority projection entrypoints."""

from __future__ import annotations

import datetime
from collections.abc import Mapping
from typing import Any

from db.models import db
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_initial as profile_initial
from process import provider_directory_profile_initial_contract as profile_initial_contract
from process import provider_directory_profile_scope_copy as profile_scope_copy
from process.importers.provider_directory.capacity.admission import (
    _assert_admission_lock_projection,
    _profile_admission_geometry,
    _profile_admission_identity,
    _profile_admission_inputs,
    _profile_admission_workload,
)
from process.importers.provider_directory.capacity.preflight_receipts import (
    _persist_or_replay_capacity_receipt,
    _profile_capacity_preflight_existing_receipt,
    _provider_directory_profile_capacity_preflight_receipt,
)
from process.importers.provider_directory.capacity.preflight_state import (
    _lock_profile_capacity_preflight_state,
    _profile_capacity_existing_receipt_exemption,
    _profile_capacity_preflight_clock,
    _profile_capacity_preflight_receipt_layout,
    _profile_capacity_preflight_serving,
    _profile_capacity_quiescence,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactDatasetFence,
    _ProfileAdmissionGeometry,
    _ProfileAdmissionWorkload,
    _ProfileCapacityPreflightServing,
    _ProfileCapacityReceiptContext,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_AUTHORITY_PROJECTION_CONTRACT_ID,
    ProfileCapacityAuthorityProjectionRequest,
    ProviderDirectoryProfileCapacityPreflightError,
    ProviderDirectoryProfileCapacityPreflightRequest,
    assert_preflight_expiry,
    preflight_domain_sha256,
    profile_execution_identity_payload,
)
from process.provider_directory_profile_runtime_observation import (
    assert_runtime_observation_matches_geometry,
    observe_profile_runtime,
)
from process.provider_directory_profile_selection import (
    ProviderDirectoryProfileExecution,
    assert_profile_selection_current_in_transaction,
)

__all__ = (
    "_profile_capacity_authority_projection",
    "_profile_capacity_preflight_fences",
    "_profile_capacity_preflight_geometry",
    "_profile_capacity_preflight_snapshot",
    "_profile_capacity_receipt_context",
    "_profile_capacity_receipt_issued_at",
    "provider_directory_profile_capacity_authority_projection",
    "provider_directory_profile_capacity_preflight",
)


async def _profile_capacity_preflight_fences(
    execution: ProviderDirectoryProfileExecution,
    source_ids: list[str],
) -> tuple[
    ProviderDirectoryArtifactDatasetFence,
    ProviderDirectoryArtifactDatasetFence,
    frozenset[str],
]:
    """Resolve exact selected and changed-source fences without mutation."""

    if getattr(execution.attestation, "desired_cms_dataset", None) is not None:
        from process.provider_directory_cms_desired_fence import resolve_desired_fence

        fence = await resolve_desired_fence(monolith_module(), execution)
    else:
        fence = await monolith_attr("_resolve_provider_directory_artifact_datasets")(
            source_ids,
            should_select_validated_candidates=False,
        )
    monolith_attr("_assert_profile_selection_matches_artifact_fence")(execution, fence)
    if execution.attestation.operation == "publish":
        await monolith_attr("_assert_no_provider_directory_resource_id_npi_backfill_candidates")(
            monolith_attr("_schema")(),
            source_ids,
        )
    resource_types = monolith_attr("_provider_directory_artifact_resource_types")(
        {"profile"},
        publish_corroboration=False,
    )
    resource_fence = await monolith_attr("_provider_directory_profile_resource_scope_fence")(
        fence,
        {"profile"},
    )
    return fence, resource_fence, resource_types


async def _profile_capacity_preflight_geometry(
    request: (ProviderDirectoryProfileCapacityPreflightRequest | ProfileCapacityAuthorityProjectionRequest),
    source_ids: list[str],
    serving: _ProfileCapacityPreflightServing,
) -> tuple[_ProfileAdmissionWorkload, _ProfileAdmissionGeometry]:
    fence, resource_fence, resource_types = await monolith_override(
        "_profile_capacity_preflight_fences", _profile_capacity_preflight_fences
    )(request.execution, source_ids)
    from process.provider_directory_profile_source_inputs import profile_source_input_scope

    async with profile_source_input_scope(monolith_module(), fence, resource_fence):
        identity = await monolith_override("_profile_admission_identity", _profile_admission_identity)(
            fence, serving_state=serving.state
        )
        workload = await monolith_override("_profile_admission_workload", _profile_admission_workload)(
            identity,
            fence,
            resource_fence,
            resource_types,
            limits=request.limits,
        )
    if workload.limits_sha256 != request.limits_sha256:
        raise RuntimeError("provider_directory_profile_capacity_preflight_limits_changed")
    geometry_state = monolith_override("_profile_admission_geometry", _profile_admission_geometry)(
        workload,
        monolith_override("_profile_admission_inputs", _profile_admission_inputs)(
            request.execution, identity, workload
        ),
    )
    monolith_override("_assert_admission_lock_projection", _assert_admission_lock_projection)(
        geometry_state.control_wal_projection
    )
    return workload, geometry_state


def _profile_capacity_authority_projection(
    request: ProfileCapacityAuthorityProjectionRequest,
    workload: _ProfileAdmissionWorkload,
    geometry_state: _ProfileAdmissionGeometry,
    runtime_observation: Mapping[str, Any],
    serving: _ProfileCapacityPreflightServing,
) -> dict[str, Any]:
    """Return deterministic geometry without creating signing state."""

    geometry = geometry_state.geometry
    is_initial = monolith_override("profile_initial_contract", profile_initial_contract).is_initial_request(request)
    projection_by_field = {
        "contract_id": monolith_override("profile_initial_contract", profile_initial_contract).PROJECTION_CONTRACT
        if is_initial
        else CAPACITY_AUTHORITY_PROJECTION_CONTRACT_ID,
        **(
            {
                "profile_materialization": monolith_override(
                    "profile_initial_contract", profile_initial_contract
                ).MATERIALIZATION
            }
            if is_initial
            else {}
        ),
        "request_contract_id": request.request_payload["contract_id"],
        "request_sha256": request.request_sha256,
        "profile_execution_identity": monolith_override(
            "profile_execution_identity_payload", profile_execution_identity_payload
        )(request),
        "capacity_limits": workload.limits_payload,
        "capacity_limits_sha256": workload.limits_sha256,
        "capacity_geometry_hash": monolith_override("profile_capacity", profile_capacity).capacity_geometry_hash(
            geometry
        ),
        "capacity_geometry": monolith_override("profile_capacity", profile_capacity).capacity_geometry_payload(
            geometry
        ),
        "required_reservation_bytes_by_storage_class": (geometry.reservation_bytes_by_storage_class),
        "artifact_scope_projection": {
            "projected_rows": workload.artifact_projection.projected_rows,
            "projected_logical_bytes": (workload.artifact_projection.projected_logical_bytes),
            "projection_hash": workload.artifact_projection.projection_hash,
        },
        "runtime_observation": dict(runtime_observation),
        "serving_generation_preflight": serving.payload,
        "serving_generation_preflight_sha256": serving.payload_sha256,
    }
    projection_by_field["authority_projection_sha256"] = monolith_override(
        "preflight_domain_sha256", preflight_domain_sha256
    )(
        projection_by_field["contract_id"],
        projection_by_field,
    )
    return projection_by_field


async def _project_capacity_authority_tx(
    request: ProfileCapacityAuthorityProjectionRequest,
    catalog: Any,
    source_ids: list[str],
    *,
    storage_required: bool,
) -> dict[str, Any]:
    if not storage_required:
        await monolith_override("db", db).status("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY;")
    await monolith_override(
        "assert_profile_selection_current_in_transaction", assert_profile_selection_current_in_transaction
    )(request.execution.attestation, catalog)
    serving = await monolith_override("_profile_capacity_preflight_serving", _profile_capacity_preflight_serving)(
        monolith_attr("_schema")()
    )
    workload, geometry_state = await monolith_override(
        "_profile_capacity_preflight_geometry", _profile_capacity_preflight_geometry
    )(request, source_ids, serving)
    runtime_observation = await monolith_override("observe_profile_runtime", observe_profile_runtime)(
        monolith_override("db", db)
    )
    monolith_override("assert_runtime_observation_matches_geometry", assert_runtime_observation_matches_geometry)(
        runtime_observation, geometry_state.geometry
    )
    return monolith_override("_profile_capacity_authority_projection", _profile_capacity_authority_projection)(
        request, workload, geometry_state, runtime_observation, serving
    )


async def provider_directory_profile_capacity_authority_projection(
    request: ProfileCapacityAuthorityProjectionRequest,
) -> dict[str, Any]:
    """Project exact capacity authority without writing or consuming state."""

    if not isinstance(request, ProfileCapacityAuthorityProjectionRequest):
        raise ProviderDirectoryProfileCapacityPreflightError(
            "provider_directory_profile_capacity_preflight_authority_projection_request_invalid"
        )
    if request.cms_nonprofile_admission is not None:
        from process.provider_directory_cms_preflight import capacity_authority_projection

        return await capacity_authority_projection(monolith_module(), request)
    from process.provider_directory_generic_source_policy import is_source_storage_required

    execution = request.execution
    catalog = monolith_attr("_provider_directory_profile_selection_catalog")()
    source_ids = [pair["source_id"] for pair in execution.attestation.pairs]
    execution_token = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").set(execution)
    initial_mod = monolith_override("profile_initial", profile_initial)
    initial_token = initial_mod.REQUESTED.set(
        monolith_override("profile_initial_contract", profile_initial_contract).is_initial_request(request)
    )
    try:
        async with monolith_override("profile_scope_copy", profile_scope_copy).preflight_transaction(
            monolith_module(), isolation="serializable", readonly=True
        ):
            return await _project_capacity_authority_tx(
                request, catalog, source_ids, storage_required=is_source_storage_required()
            )
    finally:
        initial_mod.REQUESTED.reset(initial_token)
        monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").reset(execution_token)


def _profile_capacity_receipt_issued_at(
    existing_receipt_by_field: Mapping[str, Any] | None,
    observed_at: datetime.datetime,
) -> datetime.datetime:
    if existing_receipt_by_field is None:
        return observed_at
    existing_issued_at = existing_receipt_by_field.get("issued_at")
    if (
        not isinstance(existing_issued_at, monolith_override("datetime", datetime).datetime)
        or existing_issued_at.tzinfo is None
        or existing_issued_at.utcoffset() is None
    ):
        raise RuntimeError("provider_directory_profile_capacity_preflight_ledger_corrupt")
    return existing_issued_at.astimezone(monolith_override("datetime", datetime).timezone.utc)


async def _profile_capacity_receipt_context(
    schema: str,
    request: ProviderDirectoryProfileCapacityPreflightRequest,
    existing_receipt_by_field: Mapping[str, Any] | None,
    workload: _ProfileAdmissionWorkload,
    geometry_state: _ProfileAdmissionGeometry,
    serving: _ProfileCapacityPreflightServing,
) -> _ProfileCapacityReceiptContext:
    runtime_observation = await monolith_override("observe_profile_runtime", observe_profile_runtime)(
        monolith_override("db", db)
    )
    monolith_override("assert_runtime_observation_matches_geometry", assert_runtime_observation_matches_geometry)(
        runtime_observation, geometry_state.geometry
    )
    observed_at = await monolith_override("_profile_capacity_preflight_clock", _profile_capacity_preflight_clock)()
    receipt_storage = await monolith_override(
        "_profile_capacity_preflight_receipt_layout", _profile_capacity_preflight_receipt_layout
    )(schema)
    quiescence_by_field, quiescence_sha256 = await monolith_override(
        "_profile_capacity_quiescence", _profile_capacity_quiescence
    )(
        schema,
        observed_at=observed_at,
        request_sha256=request.request_sha256,
        verified_receipts=monolith_override(
            "_profile_capacity_existing_receipt_exemption", _profile_capacity_existing_receipt_exemption
        )(existing_receipt_by_field, request),
    )
    issued_at = monolith_override("_profile_capacity_receipt_issued_at", _profile_capacity_receipt_issued_at)(
        existing_receipt_by_field, observed_at
    )
    monolith_override("assert_preflight_expiry", assert_preflight_expiry)(request, issued_at=issued_at)
    return _ProfileCapacityReceiptContext(
        workload=workload,
        geometry_state=geometry_state,
        runtime_observation=runtime_observation,
        serving=serving,
        quiescence=quiescence_by_field,
        quiescence_sha256=quiescence_sha256,
        receipt_storage=receipt_storage,
        issued_at=issued_at,
        observed_at=observed_at,
    )


async def _profile_capacity_preflight_snapshot(
    request: ProviderDirectoryProfileCapacityPreflightRequest,
    source_ids: list[str],
) -> dict[str, Any]:
    """Compute, persist, or exactly replay one serialized signing receipt."""

    schema = monolith_attr("_schema")()
    existing = await monolith_override(
        "_profile_capacity_preflight_existing_receipt", _profile_capacity_preflight_existing_receipt
    )(
        schema,
        request,
    )
    initial_clock = await monolith_override("_profile_capacity_preflight_clock", _profile_capacity_preflight_clock)()
    await monolith_override("_profile_capacity_quiescence", _profile_capacity_quiescence)(
        schema,
        observed_at=initial_clock,
        request_sha256=request.request_sha256,
        verified_receipts=monolith_override(
            "_profile_capacity_existing_receipt_exemption", _profile_capacity_existing_receipt_exemption
        )(existing, request),
    )
    serving = await monolith_override("_profile_capacity_preflight_serving", _profile_capacity_preflight_serving)(
        schema
    )
    workload, geometry_state = await monolith_override(
        "_profile_capacity_preflight_geometry", _profile_capacity_preflight_geometry
    )(request, source_ids, serving)
    context = await monolith_override("_profile_capacity_receipt_context", _profile_capacity_receipt_context)(
        schema, request, existing, workload, geometry_state, serving
    )
    receipt = monolith_override(
        "_provider_directory_profile_capacity_preflight_receipt", _provider_directory_profile_capacity_preflight_receipt
    )(request, context)
    monolith_attr("_checked_serialized_metadata_payload_bytes")(
        receipt,
        fixed_row_overhead=4_096,
    )
    return await monolith_override("_persist_or_replay_capacity_receipt", _persist_or_replay_capacity_receipt)(
        schema,
        request,
        receipt,
        existing,
        issued_at=context.issued_at,
        observed_at=context.observed_at,
    )


async def provider_directory_profile_capacity_preflight(
    request: ProviderDirectoryProfileCapacityPreflightRequest,
) -> dict[str, Any]:
    """Issue one authenticated, replay-fenced Profile signing receipt."""

    if not isinstance(
        request,
        ProviderDirectoryProfileCapacityPreflightRequest,
    ):
        raise ProviderDirectoryProfileCapacityPreflightError(
            "provider_directory_profile_capacity_preflight_request_invalid"
        )
    if request.cms_nonprofile_admission is not None:
        from process.provider_directory_cms_preflight import capacity_preflight

        return await capacity_preflight(monolith_module(), request)
    from process.provider_directory_generic_source_policy import is_source_storage_required

    execution = request.execution
    catalog = monolith_attr("_provider_directory_profile_selection_catalog")()
    source_ids = [pair["source_id"] for pair in execution.attestation.pairs]
    execution_token = monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").set(execution)
    initial_token = monolith_override("profile_initial", profile_initial).REQUESTED.set(
        monolith_override("profile_initial_contract", profile_initial_contract).is_initial_request(request)
    )
    try:
        async with monolith_override("profile_scope_copy", profile_scope_copy).preflight_transaction(
            monolith_module(), isolation="serializable", readonly=False
        ):
            if not is_source_storage_required():
                await monolith_override("db", db).status("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;")
            await monolith_override("_lock_profile_capacity_preflight_state", _lock_profile_capacity_preflight_state)(
                monolith_attr("_schema")()
            )
            await monolith_override(
                "assert_profile_selection_current_in_transaction", assert_profile_selection_current_in_transaction
            )(
                execution.attestation,
                catalog,
            )
            return await monolith_override(
                "_profile_capacity_preflight_snapshot", _profile_capacity_preflight_snapshot
            )(
                request,
                source_ids,
            )
    finally:
        monolith_override("profile_initial", profile_initial).REQUESTED.reset(initial_token)
        monolith_attr("_PROVIDER_DIRECTORY_PROFILE_SELECTION_EXECUTION").reset(execution_token)
