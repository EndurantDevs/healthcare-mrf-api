# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Transactional builder for immutable plan-pricing projections."""

from __future__ import annotations

import hashlib
import time
from typing import Any, Mapping

from sqlalchemy import text

from api.plan_pricing_projection_contract import (
    FACTORIZED_V3_PROJECTION_CONTRACT,
    HEX_DIGEST,
    LEGACY_PROJECTION_CONTRACT,
    PROJECTION_CONTRACT,
    ProjectionCandidateInputs,
    canonical_json,
    lock_provider_generation,
    normalized_bindings,
    projection_id,
    provider_signature,
    table,
)
from api.plan_pricing_projection_source import binding_projection, binding_source
from api.plan_pricing_projection_v3 import (
    ProjectionV3Counts,
    materialize_factorized_projection,
    validate_stored_aggregate_packs,
)
from db.connection import db

MAX_PROJECTION_BINDINGS = 16
MAX_PROJECTION_CODE_ROWS = 262_144


def receipt(candidate_by_field: Mapping[str, Any]) -> dict[str, Any]:
    """Return the stable public receipt for a ready candidate."""

    contract = str(candidate_by_field.get("contract_version") or "")
    receipt_by_field = {
        "contract": contract,
        "projection_id": str(candidate_by_field["projection_id"]),
        "binding_manifest_digest": str(candidate_by_field["binding_manifest_digest"]),
        "provider_signature": str(candidate_by_field["provider_signature"]),
        "content_digest": str(candidate_by_field["content_digest"]),
        "build_seconds": float(candidate_by_field["build_seconds"]),
        "state": "ready",
    }
    if contract == LEGACY_PROJECTION_CONTRACT:
        receipt_by_field.update(
            card_row_count=int(candidate_by_field["card_row_count"]),
            aggregate_row_count=int(candidate_by_field["aggregate_row_count"]),
            fragment_byte_count=int(candidate_by_field["fragment_byte_count"]),
        )
    elif contract in {
        FACTORIZED_V3_PROJECTION_CONTRACT,
        PROJECTION_CONTRACT,
    }:
        receipt_by_field.update(
            provider_membership_count=int(candidate_by_field["provider_membership_count"]),
            provider_cell_count=int(candidate_by_field["provider_cell_count"]),
            provider_fragment_byte_count=int(candidate_by_field["provider_fragment_byte_count"]),
            rate_profile_count=int(candidate_by_field["rate_profile_count"]),
            aggregate_entry_count=int(candidate_by_field["aggregate_entry_count"]),
            aggregate_pack_count=int(candidate_by_field["aggregate_pack_count"]),
            aggregate_raw_byte_count=int(candidate_by_field["aggregate_raw_byte_count"]),
            aggregate_stored_byte_count=int(candidate_by_field["aggregate_stored_byte_count"]),
            prewarm_shape_count=int(candidate_by_field["prewarm_shape_count"]),
        )
        if contract == PROJECTION_CONTRACT:
            receipt_by_field.update(
                provider_state_count=int(candidate_by_field["provider_state_count"]),
                rate_occurrence_count=int(candidate_by_field["rate_occurrence_count"]),
            )
    else:
        raise ValueError("pricing projection contract is unsupported")
    return receipt_by_field


async def _existing_candidate_receipt(
    session: Any,
    candidate_id: str,
    binding_manifest: list[dict[str, Any]],
    binding_manifest_digest: str,
    provider_generation_signature: str,
) -> dict[str, Any] | None:
    existing_result = await session.execute(
        text(
            f"""
            SELECT *
              FROM {table("plan_pricing_projection_candidate")}
             WHERE projection_id = :projection_id
            """
        ),
        {"projection_id": candidate_id},
    )
    existing_candidate = existing_result.mappings().one_or_none()
    if existing_candidate is None:
        return None
    if existing_candidate.get("state") == "ready":
        has_matching_identity = (
            existing_candidate.get("binding_manifest") == binding_manifest
            and existing_candidate.get("binding_manifest_digest") == binding_manifest_digest
            and existing_candidate.get("provider_signature") == provider_generation_signature
        )
        if not has_matching_identity:
            raise ValueError("pricing projection identity collision")
        existing_receipt = receipt(existing_candidate)
        return existing_receipt
    await session.execute(
        text(
            f"""
            DELETE FROM {table("plan_pricing_projection_candidate")}
             WHERE projection_id = :projection_id
            """
        ),
        {"projection_id": candidate_id},
    )
    return None


async def _insert_candidate(
    session: Any,
    candidate_id: str,
    binding_manifest: list[dict[str, Any]],
    binding_manifest_digest: str,
    provider_generation_signature: str,
) -> None:
    await session.execute(
        text(
            f"""
            INSERT INTO {table("plan_pricing_projection_candidate")} (
                projection_id, contract_version, binding_manifest_digest,
                binding_manifest, provider_signature, state
            ) VALUES (
                :projection_id, :contract_version, :binding_manifest_digest,
                CAST(:binding_manifest AS jsonb), :provider_signature, 'building'
            )
            """
        ),
        {
            "projection_id": candidate_id,
            "contract_version": PROJECTION_CONTRACT,
            "binding_manifest_digest": binding_manifest_digest,
            "binding_manifest": canonical_json(binding_manifest),
            "provider_signature": provider_generation_signature,
        },
    )


async def _binding_sources(session, binding_manifest, *, candidate_inputs=None):
    """Authenticate every selected physical code read before building or reusing it."""
    in_network_bindings = [
        binding_by_field
        for binding_by_field in normalized_bindings(binding_manifest)
        if str(binding_by_field.get("role")) == "in_network"
    ]
    if not in_network_bindings:
        raise ValueError("pricing projection requires an in-network binding")
    if len(in_network_bindings) > MAX_PROJECTION_BINDINGS:
        raise ValueError("pricing projection binding bound exceeded")
    return [
        (
            binding,
            await binding_source(
                session,
                binding,
                **(
                    {}
                    if candidate_inputs is None
                    else {
                        "candidate_audit_access": candidate_inputs.access_for(binding),
                    }
                ),
            ),
        )
        for binding in in_network_bindings
    ]


async def _load_binding_projections(session, binding_sources, *, candidate_inputs=None):
    remaining_code_rows = MAX_PROJECTION_CODE_ROWS
    binding_projections = []
    seen_reads: set[tuple[Any, ...]] = set()
    for binding_by_field, (serving_tables, read_identity) in binding_sources:
        if read_identity in seen_reads:
            continue
        seen_reads.add(read_identity)
        if remaining_code_rows <= 0:
            raise ValueError("pricing projection code-row bound exceeded")
        binding = await binding_projection(
            session,
            binding_by_field,
            maximum_code_rows=remaining_code_rows,
            serving_tables=serving_tables,
            **(
                {}
                if candidate_inputs is None
                else {"candidate_audit_access": candidate_inputs.access_for(binding_by_field)}
            ),
        )
        code_row_count = binding.raw_code_row_count
        if code_row_count > remaining_code_rows:
            raise ValueError("pricing projection code-row bound exceeded")
        remaining_code_rows -= code_row_count
        binding_projections.append(binding)
    return binding_projections


async def _materialize_all_codes(
    session: Any,
    candidate_id: str,
    binding_manifest: list[dict[str, Any]],
    *,
    candidate_inputs=None,
    binding_sources=None,
) -> tuple[Any, ProjectionV3Counts]:
    if binding_sources is None:
        binding_sources = await _binding_sources(session, binding_manifest, candidate_inputs=candidate_inputs)
    binding_projections = await _load_binding_projections(session, binding_sources, candidate_inputs=candidate_inputs)
    content_digest = hashlib.sha256()
    counts = await materialize_factorized_projection(
        session,
        candidate_id,
        binding_projections,
        content_digest,
        **({} if candidate_inputs is None else {"candidate_inputs": candidate_inputs}),
    )
    return content_digest, counts


async def _seal_candidate(
    session: Any,
    candidate_id: str,
    content_digest: Any,
    row_counts: ProjectionV3Counts,
    build_seconds: float,
) -> dict[str, Any]:
    ready_result = await session.execute(
        text(
            f"""
            UPDATE {table("plan_pricing_projection_candidate")}
               SET state = 'ready',
                   content_digest = :content_digest,
                   provider_membership_count = :provider_membership_count,
                   provider_cell_count = :provider_cell_count,
                   provider_fragment_byte_count = :provider_fragment_byte_count,
                   rate_profile_count = :rate_profile_count,
                   aggregate_entry_count = :aggregate_entry_count,
                   aggregate_pack_count = :aggregate_pack_count,
                   aggregate_raw_byte_count = :aggregate_raw_byte_count,
                   aggregate_stored_byte_count = :aggregate_stored_byte_count,
                   prewarm_shape_count = :prewarm_shape_count,
                   provider_state_count = :provider_state_count,
                   rate_occurrence_count = :rate_occurrence_count,
                   build_seconds = :build_seconds,
                   completed_at = transaction_timestamp()
             WHERE projection_id = :projection_id
         RETURNING *
            """
        ),
        {
            "projection_id": candidate_id,
            "content_digest": content_digest.hexdigest(),
            "provider_membership_count": (row_counts.provider_membership_count),
            "provider_cell_count": row_counts.provider_cell_count,
            "provider_fragment_byte_count": (row_counts.provider_fragment_byte_count),
            "rate_profile_count": row_counts.rate_profile_count,
            "aggregate_entry_count": row_counts.aggregate_entry_count,
            "aggregate_pack_count": row_counts.aggregate_pack_count,
            "aggregate_raw_byte_count": row_counts.aggregate_raw_byte_count,
            "aggregate_stored_byte_count": (row_counts.aggregate_stored_byte_count),
            "prewarm_shape_count": row_counts.prewarm_shape_count,
            "provider_state_count": row_counts.provider_state_count,
            "rate_occurrence_count": row_counts.rate_occurrence_count,
            "build_seconds": build_seconds,
        },
    )
    return receipt(ready_result.mappings().one())


def _validated_binding_manifest(binding_manifest_digest, bindings, candidate_inputs):
    if not HEX_DIGEST.fullmatch(binding_manifest_digest):
        raise ValueError("pricing projection binding digest is invalid")
    binding_manifest = normalized_bindings(bindings)
    if candidate_inputs is not None:
        if type(candidate_inputs) is not ProjectionCandidateInputs:
            raise ValueError("pricing projection candidate inputs are invalid")
        for binding in binding_manifest:
            candidate_inputs.access_for(binding)
    return binding_manifest


async def build_in_session(
    session: Any,
    *,
    binding_manifest_digest: str,
    bindings: Any,
    projection_contract: str = PROJECTION_CONTRACT,
    candidate_inputs: ProjectionCandidateInputs | None = None,
) -> dict[str, Any]:
    """Build or reuse one candidate inside the caller's transaction."""

    from api.plan_pricing_projection_contract import FACTOR_CONTRACT

    if projection_contract not in {PROJECTION_CONTRACT, FACTOR_CONTRACT}:
        raise ValueError("pricing projection contract is unsupported")
    binding_manifest = _validated_binding_manifest(binding_manifest_digest, bindings, candidate_inputs)
    provider_generation_signature = await provider_signature(
        session, **({} if candidate_inputs is None else {"candidate_inputs": candidate_inputs})
    )
    if projection_contract == FACTOR_CONTRACT:
        from api.plan_pricing_projection_factor_build import build_factor_generation

        return await build_factor_generation(
            session,
            binding_manifest,
            binding_manifest_digest,
            provider_generation_signature,
            candidate_inputs=candidate_inputs,
        )
    binding_sources = (
        None
        if candidate_inputs is None
        else await _binding_sources(session, binding_manifest, candidate_inputs=candidate_inputs)
    )
    candidate_id = projection_id(
        binding_manifest_digest,
        provider_generation_signature,
    )
    await session.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"),
        {"key": candidate_id},
    )
    existing_receipt = await _existing_candidate_receipt(
        session,
        candidate_id,
        binding_manifest,
        binding_manifest_digest,
        provider_generation_signature,
    )
    if existing_receipt is not None:
        return existing_receipt
    return await _build_new_candidate(
        session,
        candidate_id,
        binding_manifest,
        binding_manifest_digest,
        provider_generation_signature,
        candidate_inputs=candidate_inputs,
        binding_sources=binding_sources,
    )


async def _build_new_candidate(
    session,
    candidate_id,
    binding_manifest,
    binding_manifest_digest,
    provider_generation_signature,
    *,
    candidate_inputs,
    binding_sources,
):
    """Materialize and seal one new projection after authenticating every input."""
    await _insert_candidate(
        session,
        candidate_id,
        binding_manifest,
        binding_manifest_digest,
        provider_generation_signature,
    )
    started_at = time.perf_counter()
    content_digest, row_counts = await _materialize_all_codes(
        session,
        candidate_id,
        binding_manifest,
        **(
            {}
            if candidate_inputs is None
            else {"candidate_inputs": candidate_inputs, "binding_sources": binding_sources}
        ),
    )
    await validate_stored_aggregate_packs(
        session,
        candidate_id,
        row_counts,
    )
    return await _seal_candidate(
        session,
        candidate_id,
        content_digest,
        row_counts,
        time.perf_counter() - started_at,
    )


async def _acquire_builder_locks(session: Any, factor_run_id: str | None) -> None:
    await lock_provider_generation(session, factor_run_id=factor_run_id)


def _record_factor_rebuild_flag(session: Any, control_context: dict[str, Any] | None) -> None:
    session_info = getattr(session, "info", None)
    if not (isinstance(session_info, dict) and "pricing_factor_rebuilt" in session_info):
        return
    job_context = control_context.get("context") if isinstance(control_context, dict) else None
    if isinstance(job_context, dict):
        job_context["_pricing_factor_rebuilt"] = bool(session_info["pricing_factor_rebuilt"])


async def build_plan_pricing_projection(
    *,
    binding_manifest_digest: str,
    bindings: Any,
    projection_contract: str = PROJECTION_CONTRACT,
    _control_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build or reuse one complete invisible candidate atomically."""
    import asyncio

    from api.plan_pricing_projection_completion import prepare_factor_commit
    from api.plan_pricing_projection_contract import FACTOR_CONTRACT
    from api.plan_pricing_projection_factor_build import FactorRetentionContentionError
    from api.plan_pricing_projection_factor_publisher import publication_transaction

    is_factor = projection_contract == FACTOR_CONTRACT
    retry_delays = (0.25, 0.5, 1.0, 1.5) if is_factor else ()
    for attempt_index in range(len(retry_delays) + 1):
        transaction = publication_transaction() if is_factor else db.transaction()
        has_started_commit = False
        try:
            async with transaction as session:
                factor_run_id = ((_control_context or {}).get("control_run_id") or "") if is_factor else None
                await _acquire_builder_locks(session, factor_run_id)
                built_receipt = await build_in_session(
                    session,
                    binding_manifest_digest=binding_manifest_digest,
                    bindings=bindings,
                    projection_contract=projection_contract,
                )
                if is_factor:
                    _record_factor_rebuild_flag(session, _control_context)
                    has_started_commit = True
                    await prepare_factor_commit(_control_context, built_receipt)
                return built_receipt
        except FactorRetentionContentionError:
            if not is_factor or has_started_commit or attempt_index >= len(retry_delays):
                raise
            await asyncio.sleep(retry_delays[attempt_index])
    raise RuntimeError("unreachable")
