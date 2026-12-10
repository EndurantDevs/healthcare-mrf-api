# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Retryable shared-layout reservation and corrupt reusable-layout self-heal helpers."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Mapping

from process.ptg_parts.db_tables import _quote_ident
from process.ptg_parts.frozen_rate_binding import (
    FROZEN_RATE_FILE_REQUIRED_FIELDS,
    INVALID_PRICE_EXCLUSION_POLICY_FIELD,
    normalize_protected_frozen_rate_params,
)
from process.ptg_parts.ptg2_lifecycle_lock import (
    acquire_ptg2_source_lifecycle_lock,
    run_with_ptg2_lifecycle_retry,
)
from process.ptg_parts.ptg2_schema import resolve_ptg2_schema
from process.ptg_parts.ptg2_shared_audit import (
    ReusableLayoutAuditCorruption,
    retire_corrupt_layout_fingerprint,
)
from process.ptg_parts.ptg2_v4_snapshot_maps import (
    reserve_v4_shared_layout,
    v4_layout_fingerprint,
)
from process.ptg_singleton_direct_control import validated_singleton_invalid_price_exclusion

logger = logging.getLogger(__name__)


async def _retire_and_rereserve_once(
    database: Any,
    *,
    reserve_layout: Callable[..., Awaitable[Any]],
    fingerprints: tuple[bytes, bytes],
    build_token: str,
    corrupt_snapshot_key: int,
    snapshot_id: str,
) -> Any:
    """Execute one fenced transaction retiring a corrupt fingerprint and reserving fresh."""

    semantic_fingerprint, stored_fingerprint = fingerprints
    schema_name = resolve_ptg2_schema()
    quoted_schema = _quote_ident(schema_name)
    async with database.transaction() as session:
        await acquire_ptg2_source_lifecycle_lock(session, source_key=f"layout_{build_token}")
        await retire_corrupt_layout_fingerprint(
            session,
            schema_name=schema_name,
            snapshot_key=corrupt_snapshot_key,
            semantic_fingerprint=stored_fingerprint,
        )
        for owned_table in ("ptg2_v3_snapshot_source", "ptg2_v3_snapshot_plan_scope", "ptg2_v3_snapshot_scope"):
            await session.execute(
                database.text(f"DELETE FROM {quoted_schema}.{owned_table} WHERE snapshot_id = :snapshot_id"),
                {"snapshot_id": str(snapshot_id)},
            )
        return await reserve_layout(
            session,
            schema_name=schema_name,
            semantic_fingerprint=semantic_fingerprint,
            build_token=build_token,
        )


@dataclass(frozen=True)
class CorruptLayoutRereserveRequest:
    """Parameters needed to retire a corrupt layout fingerprint and reserve a fresh layout."""

    reserve_layout: Callable[..., Awaitable[Any]]
    shared_input_identity: Any
    shared_layout_build_token: str
    corrupt_snapshot_key: int
    snapshot_id: str


async def retire_and_rereserve_corrupt_layout(
    database: Any,
    request: CorruptLayoutRereserveRequest,
) -> Any:
    """Retire one corrupt layout fingerprint, clear owned source rows, and reserve fresh."""

    stored_fingerprint = (
        v4_layout_fingerprint(request.shared_input_identity.semantic_fingerprint)
        if request.reserve_layout is reserve_v4_shared_layout
        else bytes(request.shared_input_identity.semantic_fingerprint)
    )
    logger.warning(
        "Self-healing corrupt reusable PTG layout snapshot_key=%s for %s; retiring fingerprint and rebuilding",
        request.corrupt_snapshot_key,
        request.snapshot_id,
    )
    return await run_with_ptg2_lifecycle_retry(
        lambda: _retire_and_rereserve_once(
            database,
            reserve_layout=request.reserve_layout,
            fingerprints=(request.shared_input_identity.semantic_fingerprint, stored_fingerprint),
            build_token=request.shared_layout_build_token,
            corrupt_snapshot_key=request.corrupt_snapshot_key,
            snapshot_id=request.snapshot_id,
        )
    )


async def _reserve_shared_layout_once(
    database: Any,
    reserve_layout: Callable[..., Awaitable[Any]],
    *,
    semantic_fingerprint: bytes,
    build_token: str,
) -> Any:
    """Execute one layout reservation transaction."""

    async with database.transaction() as session:
        return await reserve_layout(
            session,
            schema_name=resolve_ptg2_schema(),
            semantic_fingerprint=semantic_fingerprint,
            build_token=build_token,
        )


async def reserve_shared_layout_with_retry(
    database: Any,
    reserve_layout: Callable[..., Awaitable[Any]],
    *,
    semantic_fingerprint: bytes,
    build_token: str,
) -> Any:
    """Reserve a shared V3/V4 layout with bounded retry on lifecycle deferral."""

    return await run_with_ptg2_lifecycle_retry(
        lambda: _reserve_shared_layout_once(
            database,
            reserve_layout,
            semantic_fingerprint=semantic_fingerprint,
            build_token=build_token,
        )
    )


async def publish_reused_or_rereserve_fresh(
    publish_reused: Callable[[], Awaitable[dict[str, Any]]],
    *,
    rereserve_fresh: Callable[[], Awaitable[Any]],
    corrupt_snapshot_key: int,
    candidate_stage_flags_by_name: Mapping[str, Any],
    failure_report_by_field: dict[str, Any],
) -> tuple[dict[str, Any] | None, Any | None]:
    """Publish a reused layout or retire a corrupt fingerprint and return a fresh reservation."""

    try:
        return await publish_reused(), None
    except ReusableLayoutAuditCorruption as corrupt_exc:
        if candidate_stage_flags_by_name.get("staged"):
            raise
        fresh_reservation = await rereserve_fresh()
        if fresh_reservation.reused:
            raise corrupt_exc
        failure_report_by_field.update(
            {
                "shared_snapshot_key": fresh_reservation.snapshot_key,
                "shared_layout_reused": False,
                "retired_corrupt_layout_snapshot_key": corrupt_snapshot_key,
            }
        )
        return None, fresh_reservation


def record_reserved_layout_metadata(
    buffered_downloads: list[Any],
    *,
    shared_input_identity: Any,
    reservation: Any,
    failure_report_by_field: dict[str, Any],
) -> None:
    """Propagate canonical logical plan fields onto download jobs and failure diagnostics."""

    canonical_plan_by_field = {
        field_key: field_val
        for field_key, field_val in shared_input_identity.logical_plan_fields.items()
        if field_val is not None and str(field_val).strip()
    }
    for downloaded in buffered_downloads:
        job_meta = dict(downloaded.job.get("meta")) if isinstance(downloaded.job.get("meta"), dict) else {}
        downloaded.job["meta"] = {**job_meta, **canonical_plan_by_field}
    failure_report_by_field.update(
        {
            "shared_snapshot_key": reservation.snapshot_key,
            "shared_semantic_fingerprint": shared_input_identity.semantic_fingerprint.hex(),
            "coverage_scope_id": shared_input_identity.coverage_scope_hex,
            "shared_layout_reused": reservation.reused,
            "logical_plan_count": shared_input_identity.logical_plan_count,
        }
    )


def normalized_direct_frozen_params(raw_params_by_name: Mapping[str, Any]) -> dict[str, Any]:
    """Build the protected direct-input envelope without inventing optionals."""

    protected_values_by_name = {
        field_name: raw_params_by_name.get(field_name) for field_name in FROZEN_RATE_FILE_REQUIRED_FIELDS
    }
    policy = raw_params_by_name.get(INVALID_PRICE_EXCLUSION_POLICY_FIELD)
    direct_intent_digest = raw_params_by_name.get("direct_rate_file_intent_sha256")
    has_frozen_values = any(field_value is not None for field_value in protected_values_by_name.values())
    if raw_params_by_name.get("source_file_import_id") is None and not (has_frozen_values or policy is not None):
        return {}
    direct_params_by_name = {
        field_name: raw_params_by_name.get(field_name)
        for field_name in (
            "source_file_import_id",
            "import_id",
            "source_key",
            "import_month",
            "plan_ids",
            "plan_market_types",
        )
    }
    if has_frozen_values:
        direct_params_by_name.update(protected_values_by_name)
    if policy is not None:
        direct_params_by_name[INVALID_PRICE_EXCLUSION_POLICY_FIELD] = policy
    if direct_intent_digest is not None:
        if has_frozen_values:
            raise ValueError("singleton direct and frozen multipart inputs are exclusive")
        if policy is not None:
            direct_params_by_name[INVALID_PRICE_EXCLUSION_POLICY_FIELD] = validated_singleton_invalid_price_exclusion(
                policy
            )
        return direct_params_by_name
    return normalize_protected_frozen_rate_params(direct_params_by_name)


__all__ = [
    "CorruptLayoutRereserveRequest",
    "normalized_direct_frozen_params",
    "publish_reused_or_rereserve_fresh",
    "record_reserved_layout_metadata",
    "reserve_shared_layout_with_retry",
    "retire_and_rereserve_corrupt_layout",
]
