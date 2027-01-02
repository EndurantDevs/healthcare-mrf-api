# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Validated candidate reuse and atomic redelivery activation for PTG snapshots."""

from __future__ import annotations

import datetime
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from process.ptg_parts.allowed_amounts import PTG2_ALLOWED_AMOUNT_CONTRACT
from process.ptg_parts.domain import (
    PTG2_CANDIDATE_ACTIVATION_CONTRACT,
    PTG2_STATUS_PUBLISHED,
    PTG2_STATUS_VALIDATED,
)
from process.ptg_parts.progress import _utcnow
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.snapshot_cleanup import _missing_snapshot_serving_resources
from process.ptg_parts.source_pointers import _publish_ptg2_source_pointers, activated_snapshot_attributes
from process.ptg_pipeline.compat import ptg_override
from process.ptg_pipeline.job_identity import _frozen_manifest_result_fields, _published_allowed_metrics
from process.ptg_pipeline.pointer_reconciliation import (
    _publish_mixed_candidate_current_pointers,
    _published_snapshot_manifest,
)


@dataclass(frozen=True)
class _CandidateReuseState:
    manifest: dict[str, Any]
    activation: dict[str, Any]
    serving_index: dict[str, Any]
    allowed_amount_index: Mapping[str, Any] | None


async def _validated_candidate_reuse_state(
    snapshot_attributes: dict[str, Any],
    *,
    snapshot_id: str,
    source_key: str,
) -> _CandidateReuseState:
    manifest = ptg_override("_published_snapshot_manifest", _published_snapshot_manifest)(snapshot_attributes)
    activation = manifest.get("activation")
    if (
        not isinstance(activation, dict)
        or activation.get("contract") != PTG2_CANDIDATE_ACTIVATION_CONTRACT
        or activation.get("state") != "validated"
    ):
        raise RuntimeError(f"PTG snapshot {snapshot_id} is validated without the strict V3 candidate contract")
    if str(activation.get("source_key") or "") != source_key:
        raise RuntimeError(f"PTG snapshot {snapshot_id} candidate source does not match {source_key}")
    serving_index = manifest.get("serving_index")
    if not isinstance(serving_index, dict):
        raise RuntimeError(f"PTG snapshot {snapshot_id} candidate has no serving index")
    missing_tables, missing_artifacts = await ptg_override(
        "_missing_snapshot_serving_resources", _missing_snapshot_serving_resources
    )(
        ptg_override("resolve_ptg2_schema", resolve_ptg2_schema)(),
        snapshot_id,
        serving_index,
    )
    if missing_tables or missing_artifacts:
        raise RuntimeError(
            f"PTG snapshot {snapshot_id} candidate resources are missing: "
            + ", ".join([*missing_tables, *missing_artifacts])
        )
    raw_allowed_index = manifest.get("allowed_amount_index")
    allowed_amount_index = (
        raw_allowed_index
        if isinstance(raw_allowed_index, Mapping) and raw_allowed_index.get("contract") == PTG2_ALLOWED_AMOUNT_CONTRACT
        else None
    )
    return _CandidateReuseState(
        manifest=manifest,
        activation=activation,
        serving_index=serving_index,
        allowed_amount_index=allowed_amount_index,
    )


async def _activate_reused_candidate(
    state: _CandidateReuseState,
    snapshot_attributes: dict[str, Any],
    *,
    snapshot_id: str,
    source_key: str,
    import_month: datetime.date,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    previous_snapshot_id = state.activation.get("expected_previous_snapshot_id")
    normalized_previous_id = str(previous_snapshot_id) if previous_snapshot_id else None
    activated_at = ptg_override("_utcnow", _utcnow)()
    if state.allowed_amount_index is not None:
        allowed_previous_id = state.allowed_amount_index.get("previous_snapshot_id")
        return await ptg_override(
            "_publish_mixed_candidate_current_pointers", _publish_mixed_candidate_current_pointers
        )(
            source_key=source_key,
            snapshot_id=snapshot_id,
            previous_snapshot_id=normalized_previous_id,
            previous_allowed_snapshot_id=(str(allowed_previous_id) if allowed_previous_id else None),
            import_month=import_month,
            updated_at=activated_at,
        )
    pointer_result = await ptg_override("_publish_ptg2_source_pointers", _publish_ptg2_source_pointers)(
        source_key=source_key,
        snapshot_id=snapshot_id,
        previous_snapshot_id=normalized_previous_id,
        import_month=import_month,
        updated_at=activated_at,
        snapshot_attributes=activated_snapshot_attributes(
            snapshot_attributes,
            activated_at=activated_at,
            activation_mode="automatic_redelivery",
        ),
    )
    return pointer_result, None


def _reused_candidate_result(
    state: _CandidateReuseState,
    snapshot_attributes: Mapping[str, Any],
    *,
    snapshot_id: str,
    source_key: str,
    import_month: datetime.date,
    auto_activate: bool,
    pointer_result: Mapping[str, Any] | None,
    allowed_pointer_result: Mapping[str, Any] | None,
) -> dict[str, Any]:
    rate_count = state.manifest.get(
        "serving_rates",
        state.manifest.get(
            "rate_count",
            state.serving_index.get(
                "serving_rates",
                state.serving_index.get("rate_count"),
            ),
        ),
    )
    source_file_versions = state.manifest.get("source_file_versions")
    result_by_field = {
        "status": "succeeded",
        "arch_version": "postgres_binary_v3",
        "publish_status": ("candidate_activated" if auto_activate else "candidate_validated"),
        "activation_status": "activated" if auto_activate else "deferred",
        "snapshot_status": (PTG2_STATUS_PUBLISHED if auto_activate else PTG2_STATUS_VALIDATED),
        "already_published": False,
        "candidate_reused": True,
        "import_run_id": str(snapshot_attributes.get("import_run_id") or ""),
        "snapshot_id": snapshot_id,
        "source_key": source_key,
        "import_month": import_month.isoformat(),
        "serving_rates": rate_count,
        "rate_count": rate_count,
        "pointer_reconciliation": pointer_result,
        "allowed_amount_pointer": allowed_pointer_result,
        "source_file_versions": (list(source_file_versions) if isinstance(source_file_versions, list) else []),
        **_frozen_manifest_result_fields(state.manifest),
    }
    if state.allowed_amount_index is not None:
        result_by_field["allowed_amount_index"] = dict(state.allowed_amount_index)
        result_by_field.update(
            _published_allowed_metrics(
                state.manifest,
                state.allowed_amount_index,
            )
        )
    return result_by_field


async def _resume_validated_candidate(
    *,
    snapshot_attributes: dict[str, Any],
    snapshot_id: str,
    source_key: str,
    import_month: datetime.date,
    auto_activate: bool,
) -> dict[str, Any]:
    """Return or atomically activate an idempotently redelivered candidate."""

    state = await ptg_override("_validated_candidate_reuse_state", _validated_candidate_reuse_state)(
        snapshot_attributes,
        snapshot_id=snapshot_id,
        source_key=source_key,
    )
    pointer_result: dict[str, Any] | None = None
    allowed_pointer_result: dict[str, Any] | None = None
    if auto_activate:
        pointer_result, allowed_pointer_result = await ptg_override(
            "_activate_reused_candidate", _activate_reused_candidate
        )(
            state,
            snapshot_attributes,
            snapshot_id=snapshot_id,
            source_key=source_key,
            import_month=import_month,
        )
    return _reused_candidate_result(
        state,
        snapshot_attributes,
        snapshot_id=snapshot_id,
        source_key=source_key,
        import_month=import_month,
        auto_activate=auto_activate,
        pointer_result=pointer_result,
        allowed_pointer_result=allowed_pointer_result,
    )
