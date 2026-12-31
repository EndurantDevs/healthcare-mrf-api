# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile capacity preflight serving state, clock, and quiescence checks."""

from __future__ import annotations

import copy
import datetime
import json
import re
from collections.abc import Mapping
from typing import Any

from db.models import (
    ImportRun,
    ProviderDirectoryProfileCapacityLeaseConsumption,
    ProviderDirectoryProfileCapacityPreflightReceipt,
    db,
)
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_initial as profile_initial
from process import provider_directory_profile_initial_contract as profile_initial_contract
from process.importers.provider_directory.capacity.catalog import (
    _profile_capacity_index_page_union_bound,
    _provider_directory_profile_capacity_relation_layout,
)
from process.importers.provider_directory.capacity.serving_adoption import (
    _profile_adoption_candidate_from_legacy,
    _profile_adoption_candidate_serving_state,
    _validate_profile_adoption_serving,
)
from process.importers.provider_directory.capacity.serving_state import (
    _provider_directory_profile_checkpoint_ref,
    _provider_directory_profile_serving_generation_ref,
    _provider_directory_profile_serving_state,
)
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    _ProfileCapacityPreflightServing,
    _ProviderDirectoryProfileServingState,
    _stable_identity_json,
)
from process.provider_directory_profile_capacity_preflight_contract import (
    CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD,
    CAPACITY_PREFLIGHT_CONTRACT_ID,
    CAPACITY_QUIESCENCE_CONTRACT_ID,
    CAPACITY_QUIESCENCE_DIGEST_DOMAIN,
    CAPACITY_SERVING_PREFLIGHT_CONTRACT_ID,
    CAPACITY_SERVING_PREFLIGHT_DIGEST_DOMAIN,
    ProviderDirectoryProfileCapacityPreflightError,
    preflight_domain_sha256,
)
from process.provider_directory_profile_selection import PROFILE_EXECUTION_CONTRACT_ID

__all__ = (
    "PROVIDER_DIRECTORY_PROFILE_CAPACITY_PREFLIGHT_CONTRACT_ID",
    "_PROFILE_ACTIVE_RUN_STATUSES",
    "_PROFILE_CAPACITY_PREFLIGHT_LOCK_KEY",
    "_PROFILE_CAPACITY_PREFLIGHT_RECEIPT_FIELDS",
    "_lock_profile_capacity_preflight_state",
    "_profile_capacity_existing_receipt_exemption",
    "_profile_capacity_preflight_clock",
    "_profile_capacity_preflight_receipt_layout",
    "_profile_capacity_preflight_receipt_ref",
    "_profile_capacity_preflight_serving",
    "_profile_capacity_preflight_serving_payload",
    "_profile_capacity_quiescence",
    "_profile_capacity_quiescence_sql",
    "_validated_quiescence_receipts",
)


_PROFILE_CAPACITY_PREFLIGHT_RECEIPT_FIELDS = frozenset(
    {
        "contract_id",
        "request_contract_id",
        "request_sha256",
        "request_nonce",
        CAPACITY_CONTROL_PLANE_RECEIPT_SHA256_FIELD,
        "issued_at",
        "expires_at",
        "profile_execution_identity",
        "capacity_limits",
        "capacity_limits_sha256",
        "capacity_geometry_hash",
        "capacity_geometry",
        "required_reservation_bytes_by_storage_class",
        "artifact_scope_projection",
        "runtime_observation",
        "serving_generation_preflight",
        "serving_generation_preflight_sha256",
        "quiescence",
        "quiescence_sha256",
        "preflight_receipt_storage",
        "receipt_sha256",
    }
)

PROVIDER_DIRECTORY_PROFILE_CAPACITY_PREFLIGHT_CONTRACT_ID = CAPACITY_PREFLIGHT_CONTRACT_ID

_PROFILE_CAPACITY_PREFLIGHT_LOCK_KEY = "provider-directory-profile-capacity-preflight:v3"

_PROFILE_ACTIVE_RUN_STATUSES = (
    "queued",
    "starting",
    "running",
    "finalizing",
    "canceling",
)


def _profile_capacity_preflight_receipt_ref(schema: str) -> str:
    receipt_model = monolith_override(
        "ProviderDirectoryProfileCapacityPreflightReceipt",
        ProviderDirectoryProfileCapacityPreflightReceipt,
    )
    return monolith_attr("_unscoped_qt")(schema, receipt_model.__tablename__)


async def _profile_capacity_preflight_receipt_layout(schema: str) -> dict[str, Any]:
    """Measure the named single-use ledger without catalog identity authority."""
    receipt_table = monolith_override(
        "ProviderDirectoryProfileCapacityPreflightReceipt",
        ProviderDirectoryProfileCapacityPreflightReceipt,
    ).__tablename__
    oid = await monolith_attr("_provider_directory_relation_oid")(schema, receipt_table)
    if oid is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_relation_missing")
    layout = await monolith_override(
        "_provider_directory_profile_capacity_relation_layout", _provider_directory_profile_capacity_relation_layout
    )(oid, expected_persistence="p")
    return {
        "contract_id": "healthporta.provider-directory-profile-capacity-preflight-storage.v2",
        "schema": schema,
        "name": receipt_table,
        "main_index_pages": list(
            monolith_override("_profile_capacity_index_page_union_bound", _profile_capacity_index_page_union_bound)(
                layout.main_index_pages
            )
        ),
        "toast_index_pages": list(
            monolith_override("_profile_capacity_index_page_union_bound", _profile_capacity_index_page_union_bound)(
                layout.toast_index_pages
            )
        ),
        "toastable_column_count": len(layout.toastable_columns),
    }


def _profile_capacity_preflight_serving_payload(
    state: _ProviderDirectoryProfileServingState,
    *,
    resolution: str,
) -> dict[str, Any]:
    """Return the complete serving identity used by the preflight geometry."""

    if resolution not in {"existing", "legacy_adoption"}:
        raise RuntimeError("provider_directory_profile_capacity_preflight_serving_resolution_invalid")
    return {
        "contract_id": CAPACITY_SERVING_PREFLIGHT_CONTRACT_ID,
        "resolution": resolution,
        "status": state.status,
        "operation": state.operation,
        "control_generation": state.control_generation,
        "generation_id": state.generation_id,
        "selection_proof_id": state.selection_proof_id,
        "authority_revision": state.authority_revision,
        "profile_schema_version": state.profile_schema_version,
        "profile_strategy_version": state.profile_strategy_version,
        "source_vector_hash": state.source_vector_hash,
        "source_context_vector_hash": state.source_context_vector_hash,
        "executable_plan_hash": state.executable_plan_hash,
        "capacity_geometry_status": state.capacity_geometry_status,
        "capacity_geometry_hash": state.capacity_geometry_hash,
        "targets": monolith_override("copy", copy).deepcopy(state.targets),
        "evidence_rows": state.evidence_rows,
        "profile_rows": state.profile_rows,
        "profile_as_of": state.profile_as_of,
        "published_at": state.published_at,
    }


async def _profile_capacity_preflight_serving(
    schema: str,
) -> _ProfileCapacityPreflightServing:
    """Read an incumbent row or safely project the exact legacy adoption."""
    if monolith_override("profile_initial", profile_initial).requested(monolith_module()):
        targets_by_name = await monolith_override("profile_initial", profile_initial).capture_targets(
            monolith_module(), schema
        )
        return _ProfileCapacityPreflightServing(
            targets_by_name,
            targets_by_name.payload,
            monolith_override("profile_initial_contract", profile_initial_contract).target_state_sha256(
                targets_by_name.payload
            ),
        )

    state = await monolith_override(
        "_provider_directory_profile_serving_state", _provider_directory_profile_serving_state
    )(
        schema,
        for_update=False,
    )
    resolution = "existing"
    if state is None:
        candidate = await monolith_override(
            "_profile_adoption_candidate_from_legacy", _profile_adoption_candidate_from_legacy
        )(schema)
        state = monolith_override("_validate_profile_adoption_serving", _validate_profile_adoption_serving)(
            monolith_override("_profile_adoption_candidate_serving_state", _profile_adoption_candidate_serving_state)(
                candidate
            ),
            candidate,
        )
        resolution = "legacy_adoption"
    payload_by_field = monolith_override(
        "_profile_capacity_preflight_serving_payload", _profile_capacity_preflight_serving_payload
    )(
        state,
        resolution=resolution,
    )
    return _ProfileCapacityPreflightServing(
        state=state,
        payload=payload_by_field,
        payload_sha256=monolith_override("preflight_domain_sha256", preflight_domain_sha256)(
            CAPACITY_SERVING_PREFLIGHT_DIGEST_DOMAIN,
            payload_by_field,
        ),
    )


async def _lock_profile_capacity_preflight_state(schema: str) -> None:
    """Serialize receipt issuance and freeze every local Profile claim ledger."""

    await monolith_override("db", db).scalar(
        "SELECT pg_advisory_xact_lock(hashtextextended(:lock_key, 0));",
        lock_key=monolith_override("_PROFILE_CAPACITY_PREFLIGHT_LOCK_KEY", _PROFILE_CAPACITY_PREFLIGHT_LOCK_KEY),
    )
    import_run_model = monolith_override("ImportRun", ImportRun)
    consumption_model = monolith_override(
        "ProviderDirectoryProfileCapacityLeaseConsumption",
        ProviderDirectoryProfileCapacityLeaseConsumption,
    )
    table_refs = (
        monolith_attr("_unscoped_qt")(schema, import_run_model.__tablename__),
        monolith_override("_provider_directory_profile_checkpoint_ref", _provider_directory_profile_checkpoint_ref)(
            schema
        ),
        monolith_attr("_unscoped_qt")(schema, consumption_model.__tablename__),
        monolith_override(
            "_provider_directory_profile_serving_generation_ref", _provider_directory_profile_serving_generation_ref
        )(schema),
        monolith_override("_profile_capacity_preflight_receipt_ref", _profile_capacity_preflight_receipt_ref)(schema),
    )
    if monolith_override("profile_initial", profile_initial).requested(monolith_module()):
        table_refs += (
            monolith_attr("_unscoped_qt")(
                schema, monolith_override("profile_initial_contract", profile_initial_contract).RECEIPT_TABLE
            ),
        )
    await monolith_override("db", db).status(
        "LOCK TABLE " + ", ".join(table_refs) + " IN SHARE ROW EXCLUSIVE MODE NOWAIT;"
    )


async def _profile_capacity_preflight_clock() -> datetime.datetime:
    clock_row = await monolith_override("db", db).first(
        "SELECT date_trunc('second', clock_timestamp()) AS observed_at;"
    )
    observed_at = (
        monolith_attr("_pagination_checkpoint_row_mapping")(clock_row).get("observed_at")
        if clock_row is not None
        else None
    )
    if (
        not isinstance(observed_at, monolith_override("datetime", datetime).datetime)
        or observed_at.tzinfo is None
        or observed_at.utcoffset() is None
        or observed_at.microsecond != 0
    ):
        raise ProviderDirectoryProfileCapacityPreflightError(
            "provider_directory_profile_capacity_preflight_clock_invalid"
        )
    return observed_at.astimezone(monolith_override("datetime", datetime).timezone.utc)


def _profile_capacity_quiescence_sql(schema: str) -> str:
    """Return the closed four-boundary quiescence query."""
    import_run_table = monolith_override("ImportRun", ImportRun).__tablename__
    consumption_table = monolith_override(
        "ProviderDirectoryProfileCapacityLeaseConsumption",
        ProviderDirectoryProfileCapacityLeaseConsumption,
    ).__tablename__
    return f"""
        SELECT (
                   SELECT count(*)::bigint
                     FROM {monolith_attr("_unscoped_qt")(schema, import_run_table)} AS run
                    WHERE run.importer = 'provider-directory-fhir'
                      AND run.status = ANY(CAST(:active_statuses AS text[]))
                      AND run.params::jsonb @> CAST(:profile_params AS jsonb)
                      AND (CAST(:current_run_id AS text) IS NULL
                           OR run.run_id <> CAST(:current_run_id AS text))
               ) AS active_profile_run_count,
               (
                   SELECT count(*)::bigint
                     FROM {monolith_override("_provider_directory_profile_checkpoint_ref", _provider_directory_profile_checkpoint_ref)(schema)}
                    WHERE state <> 'failed'
                      AND (CAST(:current_run_id AS text) IS NULL
                           OR owner_run_id IS DISTINCT FROM CAST(:current_run_id AS text))
               ) AS claimed_profile_checkpoint_count,
               (
                   SELECT count(*)::bigint
                     FROM {monolith_attr("_unscoped_qt")(schema, consumption_table)}
                    WHERE expires_at > CAST(:observed_at AS timestamptz)
                      AND (CAST(:current_run_id AS text) IS NULL
                           OR run_id <> CAST(:current_run_id AS text))
               ) + (
                   SELECT count(*)::bigint
                     FROM {monolith_attr("_unscoped_qt")(schema, "provider_directory_profile_failed_cleanup_claim")}
                    WHERE expires_at > CAST(:observed_at AS timestamptz)
               ) AS unexpired_capacity_consumption_count,
               (
                   SELECT count(*)::bigint
                     FROM {monolith_override("_profile_capacity_preflight_receipt_ref", _profile_capacity_preflight_receipt_ref)(schema)}
                    WHERE consumed_at IS NULL
                      AND expires_at > CAST(:observed_at AS timestamptz)
                      AND NOT EXISTS (
                          SELECT 1 FROM jsonb_array_elements(CAST(:verified_receipts AS jsonb)) AS exempt(body)
                           WHERE exempt.body ->> 'request_sha256' = request_sha256
                             AND exempt.body ->> 'receipt_sha256' = receipt_sha256
                             AND exempt.body = receipt_json::jsonb
                      )
               ) AS outstanding_preflight_receipt_count;
    """


def _validated_quiescence_receipts(receipts):
    if not isinstance(receipts, tuple) or len(receipts) > 2:
        raise RuntimeError("provider_directory_profile_capacity_quiescence_exemptions_invalid")
    receipt_by_sha256 = {}
    for receipt in receipts:
        if (
            not isinstance(receipt, Mapping)
            or receipt.get("contract_id")
            not in {
                CAPACITY_PREFLIGHT_CONTRACT_ID,
                monolith_override("profile_initial_contract", profile_initial_contract).RECEIPT_CONTRACT,
                "healthporta.provider-directory-profile-capacity-preflight.v8",
            }
            or any(
                not isinstance(receipt.get(name), str)
                or monolith_override("re", re).fullmatch(r"[0-9a-f]{64}", receipt[name]) is None
                for name in ("request_sha256", "receipt_sha256")
            )
            or receipt["receipt_sha256"]
            != monolith_override("preflight_domain_sha256", preflight_domain_sha256)(
                receipt["contract_id"], {name: value for name, value in receipt.items() if name != "receipt_sha256"}
            )
        ):
            raise RuntimeError("provider_directory_profile_capacity_quiescence_exemptions_invalid")
        key = receipt["receipt_sha256"]
        if key in receipt_by_sha256 and receipt_by_sha256[key] != receipt:
            raise RuntimeError("provider_directory_profile_capacity_quiescence_exemptions_conflict")
        receipt_by_sha256[key] = dict(receipt)
    return list(receipt_by_sha256.values())


def _profile_capacity_existing_receipt_exemption(existing, request):
    if existing is None:
        return ()
    receipt = monolith_attr("_json_object")(existing.get("receipt_json"))
    if (
        existing.get("consumed_at") is not None
        or existing.get("request_sha256") != request.request_sha256
        or existing.get("request_nonce") != request.request_nonce
        or existing.get("receipt_sha256") != receipt.get("receipt_sha256")
        or receipt.get("request_sha256") != request.request_sha256
        or receipt.get("request_nonce") != request.request_nonce
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_replay_changed")
    monolith_override("_validated_quiescence_receipts", _validated_quiescence_receipts)((receipt,))
    return (receipt,)


async def _profile_capacity_quiescence(
    schema: str,
    *,
    observed_at: datetime.datetime,
    request_sha256: str,
    current_run_id: str | None = None,
    verified_receipts: tuple[Mapping[str, Any], ...] = (),
) -> tuple[dict[str, Any], str]:
    """Exclude active writers/permits and observe separately accounted lease ceilings."""
    active_statuses = list(monolith_override("_PROFILE_ACTIVE_RUN_STATUSES", _PROFILE_ACTIVE_RUN_STATUSES))
    counts_row = await monolith_override("db", db).first(
        monolith_override("_profile_capacity_quiescence_sql", _profile_capacity_quiescence_sql)(schema),
        active_statuses=active_statuses,
        profile_params=monolith_override("json", json).dumps(
            {
                "provider_directory_profile_contract_id": PROFILE_EXECUTION_CONTRACT_ID,
                "publish_artifacts_only": True,
                "publish_artifacts_targets": ["profile"],
            },
            sort_keys=True,
            separators=(",", ":"),
        ),
        current_run_id=current_run_id,
        observed_at=observed_at,
        verified_receipts=monolith_override("_stable_identity_json", _stable_identity_json)(
            monolith_override("_validated_quiescence_receipts", _validated_quiescence_receipts)(verified_receipts)
        ),
    )
    if counts_row is None:
        raise RuntimeError("provider_directory_profile_capacity_preflight_quiescence_missing")
    counts_map = monolith_attr("_pagination_checkpoint_row_mapping")(counts_row)
    count_fields = (
        "active_profile_run_count",
        "claimed_profile_checkpoint_count",
        "unexpired_capacity_consumption_count",
        "outstanding_preflight_receipt_count",
    )
    count_by_field = {field_name: counts_map.get(field_name) for field_name in count_fields}
    max_bigint = monolith_override("profile_capacity", profile_capacity)._MAX_SIGNED_BIGINT
    if any(type(count_val) is not int or not 0 <= count_val <= max_bigint for count_val in count_by_field.values()):
        raise RuntimeError("provider_directory_profile_capacity_preflight_quiescence_counts_invalid")
    if any(count_by_field[name] for name in count_fields if name != "unexpired_capacity_consumption_count"):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_not_quiescent")
    quiescence_by_field = {
        "contract_id": CAPACITY_QUIESCENCE_CONTRACT_ID,
        **count_by_field,
        "active_profile_run_statuses": active_statuses,
        "claimed_checkpoint_states": ["building_evidence", "evidence_complete", "building_profile", "ready"],
        "capacity_consumption_boundary": "unexpired",
        "preflight_receipt_boundary": "unconsumed_and_unexpired",
    }
    return quiescence_by_field, monolith_override("preflight_domain_sha256", preflight_domain_sha256)(
        CAPACITY_QUIESCENCE_DIGEST_DOMAIN, quiescence_by_field
    )
