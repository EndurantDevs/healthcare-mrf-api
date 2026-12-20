# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Set-based lossless integrity verification and rollback checks for address overlay compaction."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Any

from process.provider_directory_address_overlay_collapse import (
    OVERLAY_MEMBER_COLUMN,
    member_array_sql,
    member_resource_id_sql,
)

LOGGER = logging.getLogger(__name__)
_VERIFY_PARALLEL_SETTINGS = ("SET LOCAL max_parallel_workers_per_gather = 8;",)
_NULL_SENTINEL = "'<NULL>'"


@dataclass(frozen=True)
class OverlayIntegrityDigest:
    """Order-independent 128-bit additive + XOR multiset fingerprint."""

    sum1: str
    sum2: str
    xor1: int
    xor2: int


@dataclass(frozen=True)
class OverlayIntegrityBaseline:
    """Exhaustive set-based accounting and multiset fingerprints for an overlay relation."""

    row_count: int
    collapsed_groups: int
    expanded_member_count: int
    has_existing_members: bool
    null_address_key_count: int
    member_id_digest: OverlayIntegrityDigest
    identity_mapping_digest: OverlayIntegrityDigest
    full_content_digest: OverlayIntegrityDigest
    max_source_updated_at: str | None


@dataclass(frozen=True)
class OverlayStageStructuralChecks:
    """Structural invariants verified on every collapsed candidate stage."""

    invalid_cardinality_rows: int
    representative_mismatch_rows: int
    duplicate_member_rows: int
    unsorted_member_rows: int
    split_mismatch_collapsed_rows: int

    def violations(self) -> list[str]:
        """Return human-readable invariant failure reasons, or an empty list when valid."""
        checks = (
            ("invalid_cardinality_rows", self.invalid_cardinality_rows),
            ("representative_mismatch_rows", self.representative_mismatch_rows),
            ("duplicate_member_rows", self.duplicate_member_rows),
            ("unsorted_member_rows", self.unsorted_member_rows),
            ("split_mismatch_collapsed_rows", self.split_mismatch_collapsed_rows),
        )
        return [f"{name}={count}" for name, count in checks if count]


def _text_or_null(expr: str) -> str:
    return f"COALESCE(({expr})::text, {_NULL_SENTINEL})"


def _identity_mapping_payload_sql(alias: str, member_id_expr: str, resource_id_expr: str) -> str:
    """Build deterministic payload for (member_id, npi, source, run, resource_type, resource_id)."""
    fields = (
        _text_or_null(member_id_expr),
        _text_or_null(f"{alias}.npi"),
        _text_or_null(f"{alias}.source_id"),
        _text_or_null(f"{alias}.last_seen_run_id"),
        _text_or_null(f"{alias}.resource_type"),
        _text_or_null(resource_id_expr),
    )
    return f"concat_ws(chr(31), {', '.join(fields)})"


def _full_content_payload_sql(alias: str, member_id_expr: str, resource_id_expr: str) -> str:
    """Build deterministic payload across every semantic column preserved by pure compaction."""
    fields = (
        _text_or_null(member_id_expr),
        _text_or_null(f"{alias}.source_id"),
        _text_or_null(f"{alias}.last_seen_run_id"),
        _text_or_null(f"{alias}.resource_type"),
        _text_or_null(resource_id_expr),
        _text_or_null(f"{alias}.npi"),
        _text_or_null(f"{alias}.address_key"),
        _text_or_null(f"{alias}.premise_key"),
        _text_or_null(f"{alias}.first_line"),
        _text_or_null(f"{alias}.second_line"),
        _text_or_null(f"{alias}.city_name"),
        _text_or_null(f"{alias}.state_name"),
        _text_or_null(f"{alias}.state_code"),
        _text_or_null(f"{alias}.postal_code"),
        _text_or_null(f"{alias}.country_code"),
        _text_or_null(f"{alias}.telephone_number"),
        _text_or_null(f"{alias}.fax_number"),
        _text_or_null(f"{alias}.phone_number"),
        _text_or_null(f"{alias}.fax_number_digits"),
        _text_or_null(f"trim_scale({alias}.lat)"),
        _text_or_null(f"trim_scale({alias}.long)"),
        _text_or_null(f"{alias}.formatted_address"),
        _text_or_null(f"{alias}.formatted_address_version"),
        _text_or_null(f"{alias}.formatted_address_source"),
        _text_or_null(f"{alias}.address_precision"),
    )
    return f"concat_ws(chr(31), {', '.join(fields)})"


def _digest_select_columns(member_id_expr: str, identity_payload: str, content_payload: str) -> str:
    return (
        f"COALESCE(SUM(hashtextextended({member_id_expr}, 0)::numeric), 0)::text, "
        f"COALESCE(SUM(hashtextextended({member_id_expr}, 1)::numeric), 0)::text, "
        f"COALESCE(BIT_XOR(hashtextextended({member_id_expr}, 0)), 0)::bigint, "
        f"COALESCE(BIT_XOR(hashtextextended({member_id_expr}, 1)), 0)::bigint, "
        f"COALESCE(SUM(hashtextextended({identity_payload}, 0)::numeric), 0)::text, "
        f"COALESCE(SUM(hashtextextended({identity_payload}, 1)::numeric), 0)::text, "
        f"COALESCE(BIT_XOR(hashtextextended({identity_payload}, 0)), 0)::bigint, "
        f"COALESCE(BIT_XOR(hashtextextended({identity_payload}, 1)), 0)::bigint, "
        f"COALESCE(SUM(hashtextextended({content_payload}, 0)::numeric), 0)::text, "
        f"COALESCE(SUM(hashtextextended({content_payload}, 1)::numeric), 0)::text, "
        f"COALESCE(BIT_XOR(hashtextextended({content_payload}, 0)), 0)::bigint, "
        f"COALESCE(BIT_XOR(hashtextextended({content_payload}, 1)), 0)::bigint"
    )


def _singleton_baseline_sql(table_ref: str) -> str:
    """Single-scan parallel accounting when assuming singleton rows (also proves has_existing_members)."""
    member_id = "overlay.source_record_id"
    resource_id = "overlay.resource_id"
    identity_payload = _identity_mapping_payload_sql("overlay", member_id, resource_id)
    content_payload = _full_content_payload_sql("overlay", member_id, resource_id)
    digests = _digest_select_columns(member_id, identity_payload, content_payload)
    return (
        "SELECT "
        "COUNT(*)::bigint, "
        f"COUNT(*) FILTER (WHERE overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL)::bigint, "
        "COUNT(*)::bigint, "
        f"COALESCE(BOOL_OR(overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL), FALSE), "
        "COUNT(*) FILTER (WHERE overlay.address_key IS NULL)::bigint, "
        f"{digests}, "
        "MAX(overlay.source_updated_at)::text "
        f"FROM {table_ref} AS overlay;"
    )


def _expanded_baseline_sql(table_ref: str) -> str:
    """Single-scan parallel accounting expanding member_record_ids across all rows."""
    member_id = "member.member_record_id"
    resource_id = member_resource_id_sql("overlay", member_id)
    identity_payload = _identity_mapping_payload_sql("overlay", member_id, resource_id)
    content_payload = _full_content_payload_sql("overlay", member_id, resource_id)
    digests = _digest_select_columns(member_id, identity_payload, content_payload)
    return (
        "SELECT "
        "COUNT(*)::bigint, "
        f"{digests}, "
        "MAX(overlay.source_updated_at)::text "
        f"FROM {table_ref} AS overlay "
        f"CROSS JOIN LATERAL unnest({member_array_sql('overlay')}) AS member(member_record_id);"
    )


def _row_summary_sql(table_ref: str) -> str:
    return (
        "SELECT "
        "COUNT(*)::bigint, "
        f"COUNT(*) FILTER (WHERE overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL)::bigint, "
        f"COALESCE(SUM(COALESCE(cardinality(overlay.{OVERLAY_MEMBER_COLUMN}), 1)), 0)::bigint, "
        f"COALESCE(BOOL_OR(overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL), FALSE), "
        "COUNT(*) FILTER (WHERE overlay.address_key IS NULL)::bigint "
        f"FROM {table_ref} AS overlay;"
    )


def _structural_checks_sql(stage_ref: str) -> str:
    """Verify array cardinality, ordering, uniqueness, representative alignment, and split_part safety."""
    return f"""
    SELECT
        COUNT(*) FILTER (
            WHERE {OVERLAY_MEMBER_COLUMN} IS NOT NULL
              AND cardinality({OVERLAY_MEMBER_COLUMN}) < 2
        )::bigint,
        COUNT(*) FILTER (
            WHERE {OVERLAY_MEMBER_COLUMN} IS NOT NULL
              AND source_record_id IS DISTINCT FROM {OVERLAY_MEMBER_COLUMN}[1]
        )::bigint,
        COUNT(*) FILTER (
            WHERE {OVERLAY_MEMBER_COLUMN} IS NOT NULL
              AND (SELECT COUNT(DISTINCT m) FROM unnest({OVERLAY_MEMBER_COLUMN}) AS m)
                  <> cardinality({OVERLAY_MEMBER_COLUMN})
        )::bigint,
        COUNT(*) FILTER (
            WHERE {OVERLAY_MEMBER_COLUMN} IS NOT NULL
              AND {OVERLAY_MEMBER_COLUMN}
                  IS DISTINCT FROM ARRAY(SELECT m FROM unnest({OVERLAY_MEMBER_COLUMN}) AS m ORDER BY m)
        )::bigint,
        COUNT(*) FILTER (
            WHERE {OVERLAY_MEMBER_COLUMN} IS NOT NULL
              AND (
                  NULLIF(split_part(source_record_id, ':', 4), '') IS DISTINCT FROM resource_id
                  OR EXISTS (
                      SELECT 1
                        FROM unnest({OVERLAY_MEMBER_COLUMN}) AS m
                       WHERE NULLIF(split_part(m, ':', 4), '') IS NULL
                  )
              )
        )::bigint
      FROM {stage_ref};
    """


def _parse_digest(row: Any, offset: int) -> OverlayIntegrityDigest:
    return OverlayIntegrityDigest(
        sum1=str(row[offset]),
        sum2=str(row[offset + 1]),
        xor1=int(row[offset + 2]),
        xor2=int(row[offset + 3]),
    )


async def _run_parallel_first(fhir: Any, query_sql: str, **params: Any) -> Any:
    async with fhir.db.transaction():
        for setting in _VERIFY_PARALLEL_SETTINGS:
            await fhir.db.status(setting)
        return await fhir.db.first(query_sql, **params)


async def capture_overlay_integrity_baseline(
    fhir: Any,
    table_ref: str,
    *,
    assume_singleton_first: bool = True,
) -> OverlayIntegrityBaseline:
    """Compute exact row counts, member counts, and 128-bit multiset digests in parallel."""
    if assume_singleton_first:
        baseline_record = await _run_parallel_first(fhir, _singleton_baseline_sql(table_ref))
        if baseline_record is None:
            return _empty_baseline()
        has_existing_members = bool(baseline_record[3])
        if not has_existing_members:
            return OverlayIntegrityBaseline(
                row_count=int(baseline_record[0] or 0),
                collapsed_groups=int(baseline_record[1] or 0),
                expanded_member_count=int(baseline_record[2] or 0),
                has_existing_members=False,
                null_address_key_count=int(baseline_record[4] or 0),
                member_id_digest=_parse_digest(baseline_record, 5),
                identity_mapping_digest=_parse_digest(baseline_record, 9),
                full_content_digest=_parse_digest(baseline_record, 13),
                max_source_updated_at=baseline_record[17],
            )
    summary_record = await _run_parallel_first(fhir, _row_summary_sql(table_ref))
    expanded_record = await _run_parallel_first(fhir, _expanded_baseline_sql(table_ref))
    if summary_record is None or expanded_record is None:
        return _empty_baseline()
    return OverlayIntegrityBaseline(
        row_count=int(summary_record[0] or 0),
        collapsed_groups=int(summary_record[1] or 0),
        expanded_member_count=int(expanded_record[0] or 0),
        has_existing_members=bool(summary_record[3]),
        null_address_key_count=int(summary_record[4] or 0),
        member_id_digest=_parse_digest(expanded_record, 1),
        identity_mapping_digest=_parse_digest(expanded_record, 5),
        full_content_digest=_parse_digest(expanded_record, 9),
        max_source_updated_at=expanded_record[13],
    )


def _empty_baseline() -> OverlayIntegrityBaseline:
    zero = OverlayIntegrityDigest(sum1="0", sum2="0", xor1=0, xor2=0)
    return OverlayIntegrityBaseline(
        row_count=0,
        collapsed_groups=0,
        expanded_member_count=0,
        has_existing_members=False,
        null_address_key_count=0,
        member_id_digest=zero,
        identity_mapping_digest=zero,
        full_content_digest=zero,
        max_source_updated_at=None,
    )


async def check_overlay_stage_structure(fhir: Any, stage_ref: str) -> OverlayStageStructuralChecks:
    """Check collapsed member array structural invariants across the candidate stage."""
    row = await _run_parallel_first(fhir, _structural_checks_sql(stage_ref))
    if row is None:
        return OverlayStageStructuralChecks(0, 0, 0, 0, 0)
    return OverlayStageStructuralChecks(
        invalid_cardinality_rows=int(row[0] or 0),
        representative_mismatch_rows=int(row[1] or 0),
        duplicate_member_rows=int(row[2] or 0),
        unsorted_member_rows=int(row[3] or 0),
        split_mismatch_collapsed_rows=int(row[4] or 0),
    )


def _compare_baselines(
    candidate: OverlayIntegrityBaseline,
    expected: OverlayIntegrityBaseline,
    *,
    strict_content: bool,
) -> list[str]:
    mismatches: list[str] = []
    if candidate.null_address_key_count != 0:
        mismatches.append(f"null_address_key_count={candidate.null_address_key_count}")
    if candidate.expanded_member_count != expected.expanded_member_count:
        mismatches.append(
            f"expanded_member_count candidate={candidate.expanded_member_count} "
            f"expected={expected.expanded_member_count}"
        )
    if candidate.member_id_digest != expected.member_id_digest:
        mismatches.append("member_id_digest_mismatch")
    if candidate.identity_mapping_digest != expected.identity_mapping_digest:
        mismatches.append("identity_mapping_digest_mismatch")
    if strict_content and candidate.full_content_digest != expected.full_content_digest:
        mismatches.append("full_content_digest_mismatch")
    if strict_content and candidate.max_source_updated_at != expected.max_source_updated_at:
        mismatches.append(
            f"max_source_updated_at candidate={candidate.max_source_updated_at!r} "
            f"expected={expected.max_source_updated_at!r}"
        )
    return mismatches


async def verify_overlay_stage_lossless(
    fhir: Any,
    stage_ref: str,
    baseline: OverlayIntegrityBaseline,
    *,
    strict_content: bool,
) -> tuple[OverlayIntegrityBaseline, dict[str, Any]]:
    """Exhaustively prove structural and multiset parity before indexing or swapping."""
    structure = await check_overlay_stage_structure(fhir, stage_ref)
    violations = structure.violations()
    candidate = await capture_overlay_integrity_baseline(
        fhir,
        stage_ref,
        assume_singleton_first=False,
    )
    violations.extend(_compare_baselines(candidate, baseline, strict_content=strict_content))
    if violations:
        raise RuntimeError("address_overlay_lossless_verification_failed: " + "; ".join(violations))
    return candidate, {
        "verified": True,
        "strict_content": strict_content,
        "incumbent_rows": baseline.row_count,
        "candidate_rows": candidate.row_count,
        "collapsed_groups": candidate.collapsed_groups,
        "expanded_member_rows": candidate.expanded_member_count,
        "member_id_digest_matched": True,
        "identity_mapping_digest_matched": True,
        "full_content_digest_matched": strict_content,
    }


def _rollback_sample_cte_sql(rollback_ref: str, *, rollback_has_existing_members: bool) -> str:
    """Build index-backed rollback lookup CTE for sampled collapsed members."""
    if rollback_has_existing_members:
        rb_res_expr = member_resource_id_sql("rb", "rb_member.member_record_id")
        return f"""
            SELECT
                rb_member.member_record_id, rb.npi, rb.address_key, rb.premise_key,
                rb.source_id, rb.last_seen_run_id, rb.resource_type, {rb_res_expr} AS resource_id,
                rb.phone_number, rb.lat, rb.long, rb.formatted_address, rb.source_updated_at
              FROM {rollback_ref} AS rb
             CROSS JOIN LATERAL unnest({member_array_sql("rb")}) AS rb_member(member_record_id)
             WHERE rb.npi = ANY(ARRAY(SELECT DISTINCT npi FROM live_expanded))
               AND rb_member.member_record_id = ANY(ARRAY(SELECT member_record_id FROM live_expanded))
        """
    return f"""
        SELECT
            rb.source_record_id AS member_record_id, rb.npi, rb.address_key, rb.premise_key,
            rb.source_id, rb.last_seen_run_id, rb.resource_type, rb.resource_id,
            rb.phone_number, rb.lat, rb.long, rb.formatted_address, rb.source_updated_at
          FROM {rollback_ref} AS rb
         WHERE rb.source_record_id = ANY(ARRAY(SELECT member_record_id FROM live_expanded))
    """


def _collapsed_sample_query_sql(live_ref: str, rollback_ref: str, *, rollback_has_existing_members: bool) -> str:
    res_expr = member_resource_id_sql("sampled_live", "member.member_record_id")
    rb_cte_sql = _rollback_sample_cte_sql(rollback_ref, rollback_has_existing_members=rollback_has_existing_members)
    return f"""
    WITH sampled_live AS MATERIALIZED (
        SELECT live.*
          FROM {live_ref} AS live
         WHERE live.{OVERLAY_MEMBER_COLUMN} IS NOT NULL
         ORDER BY live.source_record_id
         LIMIT :sample_limit
    ), live_expanded AS MATERIALIZED (
        SELECT
            sampled_live.source_record_id AS rep_id, member.member_record_id,
            sampled_live.npi, sampled_live.address_key, sampled_live.premise_key,
            sampled_live.source_id, sampled_live.last_seen_run_id, sampled_live.resource_type,
            {res_expr} AS resource_id, sampled_live.phone_number, sampled_live.lat,
            sampled_live.long, sampled_live.formatted_address, sampled_live.source_updated_at
          FROM sampled_live
         CROSS JOIN LATERAL unnest(sampled_live.{OVERLAY_MEMBER_COLUMN}) AS member(member_record_id)
    ), rb_matched AS MATERIALIZED ({rb_cte_sql}),
    joined AS (
        SELECT
            le.rep_id, le.member_record_id,
            le.source_updated_at AS live_updated_at, rm.source_updated_at AS rb_updated_at,
            (rm.member_record_id IS NULL OR le.npi IS DISTINCT FROM rm.npi
             OR le.address_key IS DISTINCT FROM rm.address_key
             OR le.premise_key IS DISTINCT FROM rm.premise_key
             OR le.source_id IS DISTINCT FROM rm.source_id
             OR le.last_seen_run_id IS DISTINCT FROM rm.last_seen_run_id
             OR le.resource_type IS DISTINCT FROM rm.resource_type
             OR le.resource_id IS DISTINCT FROM rm.resource_id
             OR le.phone_number IS DISTINCT FROM rm.phone_number
             OR le.lat IS DISTINCT FROM rm.lat OR le.long IS DISTINCT FROM rm.long
             OR le.formatted_address IS DISTINCT FROM rm.formatted_address) AS member_mismatch
          FROM live_expanded AS le
          LEFT JOIN rb_matched AS rm ON rm.member_record_id = le.member_record_id
    ), ts_check AS (
        SELECT rep_id, MAX(live_updated_at) IS DISTINCT FROM MAX(rb_updated_at) AS ts_mismatch
          FROM joined GROUP BY rep_id
    )
    SELECT
        (SELECT COUNT(*)::bigint FROM sampled_live),
        (SELECT COUNT(*)::bigint FROM live_expanded),
        (SELECT COUNT(*) FILTER (WHERE member_mismatch)::bigint FROM joined),
        (SELECT COUNT(*) FILTER (WHERE ts_mismatch)::bigint FROM ts_check);
    """


def _singleton_sample_query_sql(live_ref: str, rollback_ref: str) -> str:
    return f"""
    WITH sampled_live AS MATERIALIZED (
        SELECT live.*
          FROM {live_ref} AS live
         WHERE live.{OVERLAY_MEMBER_COLUMN} IS NULL
         ORDER BY live.source_record_id
         LIMIT :sample_limit
    ), joined AS (
        SELECT
            live.source_record_id,
            (rb.source_record_id IS NULL OR live.npi IS DISTINCT FROM rb.npi
             OR live.address_key IS DISTINCT FROM rb.address_key
             OR live.premise_key IS DISTINCT FROM rb.premise_key
             OR live.source_id IS DISTINCT FROM rb.source_id
             OR live.last_seen_run_id IS DISTINCT FROM rb.last_seen_run_id
             OR live.resource_type IS DISTINCT FROM rb.resource_type
             OR live.resource_id IS DISTINCT FROM rb.resource_id
             OR live.phone_number IS DISTINCT FROM rb.phone_number
             OR live.lat IS DISTINCT FROM rb.lat OR live.long IS DISTINCT FROM rb.long
             OR live.formatted_address IS DISTINCT FROM rb.formatted_address) AS member_mismatch,
            live.source_updated_at IS DISTINCT FROM rb.source_updated_at AS ts_mismatch
          FROM sampled_live AS live
          LEFT JOIN {rollback_ref} AS rb ON rb.source_record_id = live.source_record_id
    )
    SELECT
        (SELECT COUNT(*)::bigint FROM sampled_live),
        (SELECT COUNT(*) FILTER (WHERE member_mismatch)::bigint FROM joined),
        (SELECT COUNT(*) FILTER (WHERE ts_mismatch)::bigint FROM joined);
    """


async def verify_collapsed_sample_against_rollback(
    fhir: Any,
    live_ref: str,
    rollback_ref: str,
    *,
    rollback_has_existing_members: bool = True,
    sample_limit: int = 200,
) -> dict[str, Any]:
    """Deterministically sample collapsed live groups and verify exact member & timestamp parity."""
    sample_sql = _collapsed_sample_query_sql(
        live_ref, rollback_ref, rollback_has_existing_members=rollback_has_existing_members
    )
    sample_summary = await _run_parallel_first(fhir, sample_sql, sample_limit=int(sample_limit))
    sampled_groups = int(sample_summary[0] or 0) if sample_summary else 0
    sampled_members = int(sample_summary[1] or 0) if sample_summary else 0
    member_mismatches = int(sample_summary[2] or 0) if sample_summary else 0
    timestamp_mismatches = int(sample_summary[3] or 0) if sample_summary else 0
    sampled_singletons = 0
    if sampled_groups == 0:
        singleton_summary = await _run_parallel_first(
            fhir, _singleton_sample_query_sql(live_ref, rollback_ref), sample_limit=int(sample_limit)
        )
        sampled_singletons = int(singleton_summary[0] or 0) if singleton_summary else 0
        member_mismatches = int(singleton_summary[1] or 0) if singleton_summary else 0
        timestamp_mismatches = int(singleton_summary[2] or 0) if singleton_summary else 0
    if member_mismatches or timestamp_mismatches:
        raise RuntimeError(
            "address_overlay_post_swap_sample_mismatch: "
            f"member_mismatches={member_mismatches} timestamp_mismatches={timestamp_mismatches}"
        )
    return {
        "sampled_collapsed_groups": sampled_groups,
        "sampled_expanded_members": sampled_members,
        "sampled_singleton_rows": sampled_singletons,
        "member_mismatches": member_mismatches,
        "timestamp_mismatches": timestamp_mismatches,
    }


async def rename_overlay_indexes(fhir: Any, schema: str, from_table: str, to_table: str) -> None:
    """Rename every canonical overlay index between two tables in the same schema."""
    for suffix in fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_INDEX_SUFFIXES:
        source_index_name = fhir._address_overlay_index_name(from_table, suffix)
        target_index_name = fhir._address_overlay_index_name(to_table, suffix)
        if source_index_name == target_index_name:
            continue
        await fhir.db.status(
            f"ALTER INDEX IF EXISTS {fhir._qt(schema, source_index_name)} RENAME TO {fhir._q(target_index_name)};"
        )


async def drain_overlay_cleanup(awaitable: Any) -> Any:
    """Finish rollback or stage cleanup even when the calling task is cancelled."""
    cleanup_task = asyncio.ensure_future(awaitable)
    cancelled_error: asyncio.CancelledError | None = None
    outcome: Any = None
    while True:
        try:
            outcome = await asyncio.shield(cleanup_task)
            break
        except asyncio.CancelledError as exc:
            cancelled_error = exc
            if cleanup_task.done():
                break
    if cancelled_error is not None:
        raise cancelled_error
    return outcome


async def capture_incumbent_alias_generation(fhir: Any, schema: str) -> int | None:
    """Read the incumbent overlay alias generation before cutover for atomic rollback."""
    try:
        return int(await fhir._address_alias_artifact_generation(schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE))
    except Exception:
        return None


async def _restore_overlay_alias_generation(fhir: Any, schema: str, generation: int) -> None:
    """Restore the incumbent overlay alias receipt generation inside the rollback transaction."""
    from process.ext import address_alias_sql

    if not await fhir._is_table_present(schema, address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE):
        return
    receipt_ref = fhir._qt(schema, address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE)
    await fhir.db.status(
        f"""
        UPDATE {receipt_ref}
           SET generation = :generation,
               updated_at = GREATEST(clock_timestamp(), updated_at + interval '1 microsecond')
         WHERE artifact_name = :artifact_name;
        """,
        generation=int(generation),
        artifact_name=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
    )


async def _touch_overlay_alias_artifact_timestamp(fhir: Any, schema: str) -> None:
    """Bump updated_at during rollback when no prior generation was captured to invalidate caches."""
    from process.ext import address_alias_sql

    if not await fhir._is_table_present(schema, address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE):
        return
    receipt_ref = fhir._qt(schema, address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE)
    await fhir.db.status(
        f"""
        UPDATE {receipt_ref}
           SET updated_at = GREATEST(clock_timestamp(), updated_at + interval '1 microsecond')
         WHERE artifact_name = :artifact_name;
        """,
        artifact_name=fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE,
    )


async def _assert_expected_publication_revision(
    fhir: Any,
    schema: str,
    target_relation: str,
    expected_revision: tuple[int, str] | None,
    *,
    require_revision: bool = False,
) -> None:
    """Refuse automatic rollback if another publish advanced the overlay after this swap."""
    if expected_revision is None:
        if require_revision:
            raise RuntimeError(f"address_overlay_rollback_refused_revision_unknown:target={target_relation}")
        return
    from process.provider_directory_artifact_bundle_preparation import address_overlay_publication

    observed = await address_overlay_publication(fhir, schema, lock=True)
    if observed != expected_revision:
        raise RuntimeError(
            f"address_overlay_rollback_refused_revision_changed:"
            f"expected={expected_revision}:observed={observed}:target={target_relation}"
        )


async def rollback_address_overlay_stage(
    fhir: Any,
    schema: str,
    rollback_relation: str,
    *,
    restore_alias_generation: int | None = None,
    expected_publication_revision: tuple[int, str] | None = None,
    require_revision: bool = False,
) -> None:
    """Atomically restore the retained rollback overlay copy and receipt generation on failure."""
    failed_relation = fhir._bounded_identifier(f"{rollback_relation}_failed")
    target_relation = fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE
    target_ref = fhir._qt(schema, target_relation)
    rollback_ref = fhir._qt(schema, rollback_relation)
    failed_ref = fhir._qt(schema, failed_relation)
    for attempt_index in range(fhir.PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS):
        try:
            async with fhir.db.transaction():
                await fhir.db.status(
                    f"SET LOCAL lock_timeout = '{fhir.PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_LOCK_TIMEOUT}';"
                )
                await fhir._acquire_provider_directory_artifact_target_lock(schema, target_relation)
                await fhir._lock_provider_directory_artifact_tables(schema, (target_relation, rollback_relation))
                await _assert_expected_publication_revision(
                    fhir,
                    schema,
                    target_relation,
                    expected_publication_revision,
                    require_revision=require_revision,
                )
                await fhir.db.status(f"ALTER TABLE {target_ref} RENAME TO {fhir._q(failed_relation)};")
                await rename_overlay_indexes(fhir, schema, target_relation, failed_relation)
                await fhir.db.status(f"ALTER TABLE {rollback_ref} RENAME TO {fhir._q(target_relation)};")
                await rename_overlay_indexes(fhir, schema, rollback_relation, target_relation)
                if restore_alias_generation is not None:
                    await _restore_overlay_alias_generation(fhir, schema, restore_alias_generation)
                else:
                    await _touch_overlay_alias_artifact_timestamp(fhir, schema)
            await fhir._drop_address_overlay_stage_best_effort(failed_ref)
            return
        except Exception as exc:
            if not fhir._is_provider_directory_artifact_cutover_retryable(exc) or (
                attempt_index + 1 >= fhir.PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_ATTEMPTS
            ):
                LOGGER.error(
                    "Address overlay rollback failed after cutover; live=%s rollback=%s restore_alias_generation=%s err=%s",
                    target_ref,
                    rollback_ref,
                    restore_alias_generation,
                    exc,
                )
                raise
            await asyncio.sleep(fhir.PROVIDER_DIRECTORY_ARTIFACT_CUTOVER_BACKOFF_SECONDS * (attempt_index + 1))


async def _table_select_grantees(fhir: Any, schema: str, table_name: str) -> set[str]:
    rows = await fhir.db.all(
        """
        SELECT grantee::text
          FROM information_schema.role_table_grants
         WHERE table_schema = :schema
           AND table_name = :table_name
           AND privilege_type = 'SELECT';
        """,
        schema=schema,
        table_name=table_name,
    )
    return {str(row[0]) for row in rows if row and row[0]}


async def preserve_overlay_stage_grants(
    fhir: Any,
    schema: str,
    target_table: str,
    stage_table: str,
) -> list[str]:
    """Replicate non-owner SELECT grants from the incumbent overlay onto the replacement stage."""
    target_grantees = await _table_select_grantees(fhir, schema, target_table)
    stage_grantees = await _table_select_grantees(fhir, schema, stage_table)
    missing = sorted(target_grantees - stage_grantees)
    stage_ref = fhir._qt(schema, stage_table)
    for grantee in missing:
        role_sql = "PUBLIC" if grantee == "PUBLIC" else fhir._q(grantee)
        await fhir.db.status(f"GRANT SELECT ON TABLE {stage_ref} TO {role_sql};")
    return missing


async def relation_storage_bytes(fhir: Any, table_ref: str) -> dict[str, int]:
    """Measure heap, index, and total relation bytes for a heap or partitioned overlay."""
    size_row = await fhir.db.first(
        "SELECT "
        "COALESCE("
        "  (SELECT SUM(pg_relation_size(pt.relid))"
        "     FROM pg_catalog.pg_partition_tree(CAST(:rel AS regclass)) AS pt"
        "    WHERE pt.isleaf),"
        "  pg_relation_size(CAST(:rel AS regclass)),"
        "  0"
        ")::bigint, "
        "COALESCE("
        "  (SELECT SUM(pg_indexes_size(pt.relid))"
        "     FROM pg_catalog.pg_partition_tree(CAST(:rel AS regclass)) AS pt"
        "    WHERE pt.isleaf),"
        "  pg_indexes_size(CAST(:rel AS regclass)),"
        "  0"
        ")::bigint, "
        "COALESCE("
        "  (SELECT SUM(pg_total_relation_size(pt.relid))"
        "     FROM pg_catalog.pg_partition_tree(CAST(:rel AS regclass)) AS pt"
        "    WHERE pt.isleaf),"
        "  pg_total_relation_size(CAST(:rel AS regclass)),"
        "  0"
        ")::bigint;",
        rel=table_ref,
    )
    if size_row is None:
        return {"table_bytes": 0, "indexes_bytes": 0, "total_bytes": 0}
    return {
        "table_bytes": int(size_row[0] or 0),
        "indexes_bytes": int(size_row[1] or 0),
        "total_bytes": int(size_row[2] or 0),
    }


async def verify_post_swap_against_rollback(
    fhir: Any,
    schema: str,
    target_relation: str,
    rollback_relation: str,
    baseline: OverlayIntegrityBaseline,
    *,
    strict_content: bool,
    sample_limit: int = 200,
    run_sample_check: bool = True,
) -> dict[str, Any]:
    """Verify the newly published live overlay against its retained rollback copy."""
    live_ref = fhir._qt(schema, target_relation)
    rollback_ref = fhir._qt(schema, rollback_relation)
    await fhir._assert_provider_directory_logged_relation(schema, target_relation)
    live_grantees = await _table_select_grantees(fhir, schema, target_relation)
    rollback_grantees = await _table_select_grantees(fhir, schema, rollback_relation)
    missing_grantees = sorted(rollback_grantees - live_grantees)
    if missing_grantees:
        raise RuntimeError(f"address_overlay_post_swap_missing_select_grants: {','.join(missing_grantees)}")
    _live_baseline, verification = await verify_overlay_stage_lossless(
        fhir,
        live_ref,
        baseline,
        strict_content=strict_content,
    )
    if not strict_content:
        sample_check_by_key: dict[str, Any] = {"skipped": True, "reason": "non_strict_rekey"}
    elif not run_sample_check:
        sample_check_by_key = {"verified_pre_cutover": True}
    else:
        sample_check_by_key = await verify_collapsed_sample_against_rollback(
            fhir,
            live_ref,
            rollback_ref,
            rollback_has_existing_members=baseline.has_existing_members,
            sample_limit=sample_limit,
        )
    return {
        **verification,
        "select_grantees_preserved": sorted(live_grantees),
        "sample_check": sample_check_by_key,
    }
