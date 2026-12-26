# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Scoped delta binding audit against a verified clean published predecessor."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, replace
from uuid import UUID

import asyncpg

from process.network_address_artifact import NetworkAddressArtifactError, address_artifact_data
from process.network_address_projection import PinnedAddressSource, _identifier
from process.network_compact_address_origin import _saved_address_artifact
from process.network_compact_custom_preparation import compact_carrier_receipt, compact_custom_receipt
from process.network_compact_layout import compact_identifier, is_independent_network_candidate
from process.network_compact_readiness import NetworkCompactReadinessError, is_compact_candidate
from process.network_ctid_waves import qualified_relation
from process.network_factored_membership import FACTORED_RETENTION_REVISION, is_factored_membership_candidate
from process.network_fhir_typed_predecessor_offices import _FATAL_POSTGRES_ERRORS
from process.network_membership_validation import _json_object
from process.network_phase_transactions import commit_phase_delta, disable_coordinator_timeouts
from process.network_serving_read import NetworkServingReadUnavailable, resolve_network_serving_manifest
from process.registry_fhir_serving_preservation import (
    FHIRServingPreservationError,
    verify_fhir_serving_preservation,
)
from process.registry_network_import_progress import log_substep_elapsed
from process.registry_network_preservation_policy import (
    NetworkPreservationError,
    verify_network_preservation_receipt,
)
from process.registry_source_retention import RegistrySourceRetentionError, verify_registry_source_retention

DELTA_AUDIT_TABLE = "_binding_audit_delta"
_DELTA_HEADER_KEYS = frozenset(
    {
        "v",
        "predecessor_generation",
        "predecessor_candidate_id",
        "predecessor_schema",
        "delta_target_groups",
        "delta_binding_rows",
    }
)


@dataclass(frozen=True, slots=True)
class _DeltaAuditHeader:
    predecessor_generation: int
    predecessor_candidate_id: str
    predecessor_schema: str
    expected_groups: int
    expected_rows: int


def _parse_delta_header(comment_text: str | None, max_groups: int) -> _DeltaAuditHeader | None:
    if not isinstance(comment_text, str) or not comment_text:
        return None
    try:
        payload_by_field = json.loads(comment_text)
    except ValueError, TypeError:
        return None
    if type(payload_by_field) is not dict or set(payload_by_field) != _DELTA_HEADER_KEYS:
        return None
    if payload_by_field.get("v") != 1:
        return None
    pred_gen = payload_by_field["predecessor_generation"]
    pred_cand_id = payload_by_field["predecessor_candidate_id"]
    pred_schema = payload_by_field["predecessor_schema"]
    expected_groups = payload_by_field["delta_target_groups"]
    expected_rows = payload_by_field["delta_binding_rows"]
    if (
        type(pred_gen) is not int
        or pred_gen <= 0
        or type(pred_cand_id) is not str
        or type(pred_schema) is not str
        or type(expected_groups) is not int
        or type(expected_rows) is not int
        or not (0 <= expected_groups <= max_groups)
        or expected_rows < expected_groups
        or (expected_groups == 0) != (expected_rows == 0)
    ):
        return None
    try:
        parsed_uuid = UUID(pred_cand_id)
        if parsed_uuid.int == 0 or str(parsed_uuid) != pred_cand_id:
            return None
        compact_identifier(pred_schema)
    except ValueError, TypeError:
        return None
    return _DeltaAuditHeader(pred_gen, pred_cand_id, pred_schema, expected_groups, expected_rows)


def _has_zero_custom_and_carrier(candidate_by_field: dict) -> bool:
    try:
        custom_receipt = compact_custom_receipt(candidate_by_field)
        carrier_receipt = compact_carrier_receipt(candidate_by_field)
    except NetworkCompactReadinessError, ValueError, TypeError, KeyError:
        return False
    generations_by_source = _json_object(candidate_by_field["source_generations"])
    if type(generations_by_source) is not dict:
        return False
    if custom_receipt is None:
        if "custom_membership" in generations_by_source or candidate_by_field["approved_custom_revision"] != 0:
            return False
    elif custom_receipt.custom_pair_count != 0:
        return False
    return carrier_receipt is None or (
        carrier_receipt.selected_binding_rows == 0 and carrier_receipt.materialized_address_rows == 0
    )


def _verified_current_artifact_dict(candidate_by_field: dict, header: _DeltaAuditHeader) -> dict | None:
    if (
        not is_independent_network_candidate(candidate_by_field)
        or not is_factored_membership_candidate(candidate_by_field)
        or candidate_by_field.get("expected_head") != header.predecessor_generation
        or not _has_zero_custom_and_carrier(candidate_by_field)
    ):
        return None
    try:
        retention_by_field = verify_registry_source_retention(candidate_by_field)
        serving_preservation = verify_fhir_serving_preservation(candidate_by_field)
        preservation_by_field = verify_network_preservation_receipt(candidate_by_field)
        curr_artifact = _saved_address_artifact(candidate_by_field)
        curr_artifact_dict = address_artifact_data(curr_artifact) if isinstance(curr_artifact, dict) else None
    except (
        RegistrySourceRetentionError,
        FHIRServingPreservationError,
        NetworkPreservationError,
        NetworkCompactReadinessError,
        NetworkAddressArtifactError,
        ValueError,
        TypeError,
        KeyError,
    ):
        return None
    if (
        curr_artifact_dict is None
        or retention_by_field is None
        or retention_by_field.get("revision") != FACTORED_RETENTION_REVISION
        or retention_by_field.get("suppressed_source_rows") != 0
        or retention_by_field.get("add_rows") != 0
        or retention_by_field.get("remove_rows") != 0
        or retention_by_field.get("effective_rows") != retention_by_field.get("source_rows")
        or serving_preservation is not None
    ):
        return None
    if preservation_by_field is not None and (
        preservation_by_field.get("broken_network_count") != 0
        or preservation_by_field.get("removed_office_rows") != 0
        or preservation_by_field.get("carried_address_rows") != 0
        or preservation_by_field.get("predecessor_generation") != header.predecessor_generation
        or preservation_by_field.get("predecessor_schema") != header.predecessor_schema
    ):
        return None
    return curr_artifact_dict


def _is_matching_predecessor_candidate(
    pred_candidate_by_field: dict,
    curr_candidate_by_field: dict,
    base_address_source: PinnedAddressSource,
    curr_artifact_dict: dict,
) -> bool:
    if (
        pred_candidate_by_field["index_ready"] is not True
        or not is_compact_candidate(pred_candidate_by_field)
        or not _has_zero_custom_and_carrier(pred_candidate_by_field)
        or str(pred_candidate_by_field["candidate_id"]) == str(curr_candidate_by_field["candidate_id"])
        or str(pred_candidate_by_field["schema_name"]) == str(curr_candidate_by_field["schema_name"])
        or any(
            str(pred_candidate_by_field[field]) != str(curr_candidate_by_field[field])
            for field in ("dataset_id", "schema_id", "producer_id")
        )
    ):
        return False
    pred_report_by_field = _json_object(pred_candidate_by_field["validation_json"])
    pred_generations_by_source = _json_object(pred_candidate_by_field["source_generations"])
    if (
        type(pred_report_by_field) is not dict
        or type(pred_generations_by_source) is not dict
        or pred_report_by_field.get("valid") is not True
        or pred_report_by_field.get("orphan_bindings") != 0
        or pred_generations_by_source.get("unified_address") != base_address_source.generation_id
    ):
        return False
    try:
        pred_address_source = PinnedAddressSource(**pred_report_by_field["address_source"])
        pred_artifact = _saved_address_artifact(pred_candidate_by_field)
        pred_artifact_dict = address_artifact_data(pred_artifact) if isinstance(pred_artifact, dict) else None
    except NetworkCompactReadinessError, NetworkAddressArtifactError, ValueError, TypeError, KeyError:
        return False
    return pred_address_source == base_address_source and pred_artifact_dict == curr_artifact_dict


async def _is_verified_clean_predecessor(
    connection,
    audit_run,
    candidate_by_field: dict,
    control_schema: str,
    header: _DeltaAuditHeader,
    curr_artifact_dict: dict,
) -> bool:
    try:
        manifest = await resolve_network_serving_manifest(
            connection, generation_id=header.predecessor_generation, control_schema=control_schema
        )
    except NetworkServingReadUnavailable, ValueError, TypeError, KeyError:
        return False
    if (
        manifest is None
        or manifest.candidate_id != header.predecessor_candidate_id
        or manifest.schema_name != header.predecessor_schema
        or manifest.compact_layout is None
    ):
        return False
    control_ns = _identifier(control_schema)
    pred_entry = await connection.fetchrow(
        f"SELECT * FROM {control_ns}.network_membership_candidate WHERE candidate_id = $1 AND state = 'published'",
        UUID(header.predecessor_candidate_id),
    )
    if pred_entry is None:
        return False
    return _is_matching_predecessor_candidate(
        dict(pred_entry), candidate_by_field, audit_run.office_sources.base, curr_artifact_dict
    )


async def _has_matching_delta_table(connection, audit_run, delta_table: str, header: _DeltaAuditHeader) -> bool:
    from process.network_binding_audit_parallel import _binding_table_audit_eligibility

    if (
        await _binding_table_audit_eligibility(connection, delta_table, qualified_relation(audit_run.current_base))
        != audit_run.schema_name
    ):
        return False
    summary = await connection.fetchrow(
        "SELECT count(*)::bigint AS group_count, "
        "COALESCE(sum(binding_rows), 0)::bigint AS row_sum, "
        "COALESCE(bool_or(binding_rows IS NULL OR binding_rows <= 0), false) AS has_nonpositive "
        f"FROM ONLY {delta_table}"
    )
    return (
        summary is not None
        and int(summary["group_count"]) == header.expected_groups
        and int(summary["row_sum"]) == header.expected_rows
        and summary["has_nonpositive"] is False
    )


async def _drop_delta_table(connection, delta_table: str, cleanup_state) -> None:
    await connection.execute(f"DROP TABLE IF EXISTS {delta_table} RESTRICT")
    if await commit_phase_delta(connection):
        cleanup_state.is_completed = True
        await disable_coordinator_timeouts(connection)


async def _load_delta_table_comment(connection, schema_name: str) -> tuple[bool, str | None]:
    catalog_entry = await connection.fetchrow(
        """SELECT pg_catalog.obj_description(c.oid, 'pg_class') AS comment_text
           FROM pg_catalog.pg_class c
           JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = $1
             AND c.relname = $2
             AND c.relkind = 'r'
             AND c.relpersistence = 'p'
             AND NOT c.relhassubclass
             AND NOT c.relispartition""",
        schema_name,
        DELTA_AUDIT_TABLE,
    )
    if catalog_entry is None:
        return False, None
    return True, catalog_entry["comment_text"]


async def _is_delta_audit_verified(
    connection,
    audit_run,
    delta_table: str,
    header: _DeltaAuditHeader | None,
    candidate,
    control_schema: str | None,
) -> bool:
    if (
        header is None
        or candidate is None
        or control_schema is None
        or not audit_run.use_aggregate
        or audit_run.office_sources.custom is not None
    ):
        return False
    candidate_by_field = dict(candidate)
    curr_artifact_dict = _verified_current_artifact_dict(candidate_by_field, header)
    if curr_artifact_dict is None:
        return False
    if not await _is_verified_clean_predecessor(
        connection, audit_run, candidate_by_field, control_schema, header, curr_artifact_dict
    ):
        return False
    return await _has_matching_delta_table(connection, audit_run, delta_table, header)


class _DeltaVerificationFailed(Exception):
    """Internal sentinel rolling back the verification savepoint before fallback cleanup."""


async def _is_delta_verified_in_savepoint(
    connection,
    audit_run,
    delta_table: str,
    header: _DeltaAuditHeader | None,
    candidate,
    control_schema: str | None,
) -> bool:
    try:
        async with connection.transaction():
            if not await _is_delta_audit_verified(
                connection, audit_run, delta_table, header, candidate, control_schema
            ):
                raise _DeltaVerificationFailed
    except _FATAL_POSTGRES_ERRORS:
        raise
    except (
        _DeltaVerificationFailed,
        NetworkServingReadUnavailable,
        asyncpg.PostgresError,
        ValueError,
        TypeError,
        KeyError,
    ):
        return False
    return True


async def try_audit_bindings_scoped_delta(
    connection,
    audit_run,
    *,
    candidate=None,
    control_schema: str | None = None,
) -> tuple[int, bool] | None:
    """Audit only delta binding groups when carried from a verified clean predecessor, else drop and fall back."""
    from process.network_binding_audit_parallel import (
        _DIRECT_PROBE_MAX_TARGET_GROUPS,
        _finalize_aggregate_audit,
        _register_audit_scratch_cleanups,
        _run_direct_probe_audit,
    )

    has_delta_table, comment_text = await _load_delta_table_comment(connection, audit_run.schema_name)
    if not has_delta_table:
        return None
    started = time.monotonic()
    delta_table = f"{compact_identifier(audit_run.schema_name)}.{compact_identifier(DELTA_AUDIT_TABLE)}"
    cleanup_state = _register_audit_scratch_cleanups(connection, (delta_table,), pool_factory=audit_run.pool_factory)
    header = _parse_delta_header(comment_text, _DIRECT_PROBE_MAX_TARGET_GROUPS)
    is_verified = await _is_delta_verified_in_savepoint(
        connection, audit_run, delta_table, header, candidate, control_schema
    )
    if not is_verified or header is None:
        await _drop_delta_table(connection, delta_table, cleanup_state)
        return None
    if header.expected_groups == 0:
        await _drop_delta_table(connection, delta_table, cleanup_state)
        log_substep_elapsed(
            "binding_audit_scoped_delta",
            time.monotonic() - started,
            metrics={"target_groups": 0, "delta_rows": 0, "direct_probe": 0},
        )
        return 0, False
    if not await commit_phase_delta(connection):
        await connection.execute(f"DROP TABLE IF EXISTS {delta_table} RESTRICT")
        return None
    resolved_base, shard_rows, probe_shards = await _run_direct_probe_audit(connection, audit_run, delta_table)
    final_base, orphan_count, has_duplicates = await _finalize_aggregate_audit(
        connection, delta_table, shard_rows, resolved_base, None, header.expected_groups
    )
    audit_run.repin.office_sources = replace(audit_run.office_sources, physical_base=final_base)
    await _drop_delta_table(connection, delta_table, cleanup_state)
    log_substep_elapsed(
        "binding_audit_scoped_delta",
        time.monotonic() - started,
        metrics={
            "target_groups": header.expected_groups,
            "delta_rows": header.expected_rows,
            "direct_probe": 1,
            "shards": probe_shards,
        },
    )
    return orphan_count, has_duplicates
