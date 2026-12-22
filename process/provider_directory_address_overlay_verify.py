# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Set-based lossless integrity verification and rollback checks for address overlay compaction."""

from __future__ import annotations

import asyncio
import logging
import os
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
DEFAULT_VERIFY_MAX_WORKERS = 2
MAX_VERIFY_MAX_WORKERS = 4
DEFAULT_VERIFY_GATHER_WORKERS = 4
MAX_VERIFY_GATHER_WORKERS = 8
DIGEST_MODE_SEEDED = "seeded"
DIGEST_MODE_LEGACY = "exact_legacy"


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
    is_structurally_valid: bool | None = None
    digest_mode: str = DIGEST_MODE_SEEDED
    non_canonical_source_id_rows: int = 0


@dataclass(frozen=True)
class _CombinedVerifyCounters:
    invalid_cardinality_rows: int
    bad_array_shape_rows: int
    representative_mismatch_rows: int
    rep_split_mismatch_rows: int
    null_member_elems: int
    non_strict_pairs: int
    elem_split_mismatch: int

    def has_digest_fallback_anomaly(self) -> bool:
        """Return True when malformed arrays or splits require exact legacy baseline hashing."""
        return bool(
            self.bad_array_shape_rows
            or self.null_member_elems
            or self.rep_split_mismatch_rows
            or self.elem_split_mismatch
        )

    def has_structural_anomaly(self) -> bool:
        """Return True when any fast-path structural check detected an invariant violation."""
        return bool(
            self.invalid_cardinality_rows
            or self.bad_array_shape_rows
            or self.representative_mismatch_rows
            or self.rep_split_mismatch_rows
            or self.null_member_elems
            or self.non_strict_pairs
            or self.elem_split_mismatch
        )

    def is_valid(self) -> bool:
        """Return True when every fast-path structural invariant passed with zero anomalies."""
        return not self.has_structural_anomaly()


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


def _row_resource_tag_sql(alias: str) -> tuple[str, str]:
    mismatch = f"NULLIF(split_part({alias}.source_record_id, ':', 4), '') IS DISTINCT FROM {alias}.resource_id"
    tag_kind = f"CASE WHEN {mismatch} THEN 'E' ELSE 'D' END"
    tag_res = f"CASE WHEN {mismatch} THEN ({alias}.resource_id)::text ELSE NULL END"
    return tag_kind, tag_res


def _seeded_identity_row_json_sql(alias: str) -> str:
    tag_kind, tag_res = _row_resource_tag_sql(alias)
    fields = (
        f"({alias}.npi)::text",
        f"({alias}.source_id)::text",
        f"({alias}.last_seen_run_id)::text",
        f"({alias}.resource_type)::text",
        tag_kind,
        tag_res,
    )
    return f"jsonb_build_array({', '.join(fields)})::text"


def _seeded_content_row_json_sql(alias: str) -> str:
    tag_kind, tag_res = _row_resource_tag_sql(alias)
    fields = (
        f"({alias}.source_id)::text",
        f"({alias}.last_seen_run_id)::text",
        f"({alias}.resource_type)::text",
        f"({alias}.npi)::text",
        f"({alias}.address_key)::text",
        f"({alias}.premise_key)::text",
        f"({alias}.first_line)::text",
        f"({alias}.second_line)::text",
        f"({alias}.city_name)::text",
        f"({alias}.state_name)::text",
        f"({alias}.state_code)::text",
        f"({alias}.postal_code)::text",
        f"({alias}.country_code)::text",
        f"({alias}.telephone_number)::text",
        f"({alias}.fax_number)::text",
        f"({alias}.phone_number)::text",
        f"({alias}.fax_number_digits)::text",
        f"(trim_scale({alias}.lat))::text",
        f"(trim_scale({alias}.long))::text",
        f"({alias}.formatted_address)::text",
        f"({alias}.formatted_address_version)::text",
        f"({alias}.formatted_address_source)::text",
        f"({alias}.address_precision)::text",
        tag_kind,
        tag_res,
    )
    return f"jsonb_build_array({', '.join(fields)})::text"


def _member_meta_array_exprs_sql(alias: str) -> tuple[str, ...]:
    member_col = f"{alias}.{OVERLAY_MEMBER_COLUMN}"
    shape_ok = f"COALESCE({member_col} IS NOT NULL AND array_ndims({member_col}) = 1 AND array_lower({member_col}, 1) = 1, FALSE)"
    return (
        f"ARRAY[{member_col} IS NOT NULL]",
        f"ARRAY[cardinality({member_col})]",
        f"ARRAY[{shape_ok}]",
        f"ARRAY[{member_col}[1]]",
    )


def _member_meta_lateral_sql(alias: str, *, meta_alias: str = "am") -> str:
    """Evaluate per-row member array metadata once before unnesting to prevent O(K^2) TOAST detoasting."""
    meta_arrays = ", ".join(_member_meta_array_exprs_sql(alias))
    return f"CROSS JOIN LATERAL unnest({meta_arrays}) AS {meta_alias}(has_members, card, shape_ok, first_member)"


def _seeded_row_hash_lateral_sql(alias: str, *, include_member_meta: bool = False) -> str:
    id_json = _seeded_identity_row_json_sql(alias)
    content_json = _seeded_content_row_json_sql(alias)
    array_exprs = [
        f"ARRAY[hashtextextended({id_json}, 0)]",
        f"ARRAY[hashtextextended({id_json}, 1)]",
        f"ARRAY[hashtextextended({content_json}, 0)]",
        f"ARRAY[hashtextextended({content_json}, 1)]",
    ]
    col_names = ["id0", "id1", "c0", "c1"]
    if include_member_meta:
        array_exprs.extend(_member_meta_array_exprs_sql(alias))
        col_names.extend(("has_members", "card", "shape_ok", "first_member"))
    return f"CROSS JOIN LATERAL unnest({', '.join(array_exprs)}) AS rc({', '.join(col_names)})"


def _seeded_digest_select_columns(member_id_expr: str) -> str:
    return (
        f"COALESCE(SUM(hashtextextended({member_id_expr}, 0)), 0)::text, "
        f"COALESCE(SUM(hashtextextended({member_id_expr}, 1)), 0)::text, "
        f"COALESCE(BIT_XOR(hashtextextended({member_id_expr}, 0)), 0)::bigint, "
        f"COALESCE(BIT_XOR(hashtextextended({member_id_expr}, 1)), 0)::bigint, "
        f"COALESCE(SUM(hashtextextended({member_id_expr}, rc.id0)), 0)::text, "
        f"COALESCE(SUM(hashtextextended({member_id_expr}, rc.id1)), 0)::text, "
        f"COALESCE(BIT_XOR(hashtextextended({member_id_expr}, rc.id0)), 0)::bigint, "
        f"COALESCE(BIT_XOR(hashtextextended({member_id_expr}, rc.id1)), 0)::bigint, "
        f"COALESCE(SUM(hashtextextended({member_id_expr}, rc.c0)), 0)::text, "
        f"COALESCE(SUM(hashtextextended({member_id_expr}, rc.c1)), 0)::text, "
        f"COALESCE(BIT_XOR(hashtextextended({member_id_expr}, rc.c0)), 0)::bigint, "
        f"COALESCE(BIT_XOR(hashtextextended({member_id_expr}, rc.c1)), 0)::bigint"
    )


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
    """Single-scan parallel accounting when assuming singleton rows using seeded compositional hashes."""
    digests = _seeded_digest_select_columns("overlay.source_record_id")
    rc_lateral = _seeded_row_hash_lateral_sql("overlay")
    return (
        "SELECT "
        "COUNT(*)::bigint, "
        f"COUNT(*) FILTER (WHERE overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL)::bigint, "
        "COUNT(*)::bigint, "
        f"COALESCE(BOOL_OR(overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL), FALSE), "
        "COUNT(*) FILTER (WHERE overlay.address_key IS NULL)::bigint, "
        f"{digests}, "
        "MAX(overlay.source_updated_at), "
        "MAX(overlay.source_updated_at)::text, "
        "COUNT(*) FILTER (WHERE split_part(overlay.source_record_id, ':', 3) IS DISTINCT FROM overlay.source_id)::bigint "
        f"FROM {table_ref} AS overlay {rc_lateral};"
    )


def _fast_structural_exprs_sql(alias: str, *, meta_alias: str) -> tuple[str, str]:
    row_exprs = (
        f"COUNT(*) FILTER (WHERE u.ord = 1 AND {meta_alias}.has_members AND {meta_alias}.card < 2)::bigint, "
        f"COUNT(*) FILTER (WHERE u.ord = 1 AND {meta_alias}.has_members AND {meta_alias}.shape_ok IS NOT TRUE)::bigint, "
        f"COUNT(*) FILTER (WHERE u.ord = 1 AND {meta_alias}.has_members AND {alias}.source_record_id IS DISTINCT FROM {meta_alias}.first_member)::bigint, "
        f"COUNT(*) FILTER (WHERE u.ord = 1 AND {meta_alias}.has_members AND NULLIF(split_part({alias}.source_record_id, ':', 4), '') IS DISTINCT FROM {alias}.resource_id)::bigint"
    )
    elem_exprs = (
        f"COUNT(*) FILTER (WHERE {meta_alias}.has_members AND u.m IS NULL)::bigint, "
        f"COUNT(*) FILTER (WHERE {meta_alias}.has_members AND {meta_alias}.shape_ok AND u.ord < {meta_alias}.card AND (u.m IS NULL OR u.next_m IS NULL OR u.m >= u.next_m))::bigint, "
        f"COUNT(*) FILTER (WHERE {meta_alias}.has_members AND NULLIF(split_part(u.m, ':', 4), '') IS NULL)::bigint"
    )
    return row_exprs, elem_exprs


def _member_pair_unnest_sql(alias: str, *, meta_alias: str) -> str:
    member_col = f"{alias}.{OVERLAY_MEMBER_COLUMN}"
    first_arg = (
        f"CASE WHEN COALESCE({meta_alias}.card, 0) > 0 THEN {member_col} ELSE ARRAY[{alias}.source_record_id] END"
    )
    second_arg = f"CASE WHEN {meta_alias}.shape_ok THEN {member_col}[2:] ELSE ARRAY[]::varchar[] END"
    return f"CROSS JOIN LATERAL unnest({first_arg}, {second_arg}) WITH ORDINALITY AS u(m, next_m, ord)"


def _combined_expanded_verify_sql(table_ref: str) -> str:
    """Single parallel scan computing summary, hardened structural checks, and seeded digests."""
    row_struct, elem_struct = _fast_structural_exprs_sql("overlay", meta_alias="rc")
    rc_lateral = _seeded_row_hash_lateral_sql("overlay", include_member_meta=True)
    pair_unnest = _member_pair_unnest_sql("overlay", meta_alias="rc")
    digests = _seeded_digest_select_columns("u.m")
    return (
        "SELECT "
        "COUNT(*) FILTER (WHERE u.ord = 1)::bigint, "
        "COUNT(*) FILTER (WHERE u.ord = 1 AND rc.has_members)::bigint, "
        "COUNT(*)::bigint, "
        "COALESCE(BOOL_OR(u.ord = 1 AND rc.has_members), FALSE), "
        "COUNT(*) FILTER (WHERE u.ord = 1 AND overlay.address_key IS NULL)::bigint, "
        f"{row_struct}, "
        f"{elem_struct}, "
        f"{digests}, "
        "MAX(overlay.source_updated_at), "
        "MAX(overlay.source_updated_at)::text, "
        "COUNT(*) FILTER (WHERE u.ord = 1 AND split_part(overlay.source_record_id, ':', 3) IS DISTINCT FROM overlay.source_id)::bigint "
        f"FROM {table_ref} AS overlay {rc_lateral} {pair_unnest};"
    )


def _fast_structural_checks_sql(table_ref: str) -> str:
    """Parallel single-scan structural check falling back to exact checks only on anomaly."""
    row_struct, elem_struct = _fast_structural_exprs_sql("overlay", meta_alias="am")
    meta_lateral = _member_meta_lateral_sql("overlay", meta_alias="am")
    pair_unnest = _member_pair_unnest_sql("overlay", meta_alias="am")
    return f"SELECT {row_struct}, {elem_struct} FROM {table_ref} AS overlay {meta_lateral} {pair_unnest};"


def _legacy_expanded_baseline_sql(table_ref: str) -> str:
    """Single-scan parallel accounting expanding member_record_ids with legacy per-member payloads."""
    member_id = "member.member_record_id"
    resource_id = member_resource_id_sql("overlay", member_id)
    identity_payload = _identity_mapping_payload_sql("overlay", member_id, resource_id)
    content_payload = _full_content_payload_sql("overlay", member_id, resource_id)
    digests = _digest_select_columns(member_id, identity_payload, content_payload)
    return (
        "SELECT "
        "COUNT(*)::bigint, "
        f"{digests}, "
        "MAX(overlay.source_updated_at), "
        "MAX(overlay.source_updated_at)::text "
        f"FROM {table_ref} AS overlay "
        f"CROSS JOIN LATERAL unnest({member_array_sql('overlay')}) AS member(member_record_id);"
    )


_expanded_baseline_sql = _legacy_expanded_baseline_sql


def _row_summary_sql(table_ref: str) -> str:
    return (
        "SELECT "
        "COUNT(*)::bigint, "
        f"COUNT(*) FILTER (WHERE overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL)::bigint, "
        f"COALESCE(SUM(COALESCE(cardinality(overlay.{OVERLAY_MEMBER_COLUMN}), 1)), 0)::bigint, "
        f"COALESCE(BOOL_OR(overlay.{OVERLAY_MEMBER_COLUMN} IS NOT NULL), FALSE), "
        "COUNT(*) FILTER (WHERE overlay.address_key IS NULL)::bigint, "
        "COUNT(*) FILTER (WHERE split_part(overlay.source_record_id, ':', 3) IS DISTINCT FROM overlay.source_id)::bigint "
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


def _parse_digest(record: Any, offset: int) -> OverlayIntegrityDigest:
    return OverlayIntegrityDigest(
        sum1=str(record[offset]),
        sum2=str(record[offset + 1]),
        xor1=int(record[offset + 2]),
        xor2=int(record[offset + 3]),
    )


def _merge_digests(digests: list[OverlayIntegrityDigest]) -> OverlayIntegrityDigest:
    sum1 = sum(int(entry.sum1) for entry in digests)
    sum2 = sum(int(entry.sum2) for entry in digests)
    xor1 = 0
    xor2 = 0
    for entry in digests:
        xor1 ^= entry.xor1
        xor2 ^= entry.xor2
    return OverlayIntegrityDigest(sum1=str(sum1), sum2=str(sum2), xor1=xor1, xor2=xor2)


def _pick_max_timestamp_text(pairs: list[tuple[Any, str | None]]) -> tuple[Any, str | None]:
    best_raw: Any = None
    best_text: str | None = None
    for raw_ts, text_ts in pairs:
        if raw_ts is None:
            continue
        if best_raw is None or raw_ts > best_raw:
            best_raw = raw_ts
            best_text = text_ts
    return best_raw, best_text


def _env_bounded_int(env_name: str, default: int, *, minimum: int, maximum: int) -> int:
    raw = (os.getenv(env_name) or "").strip()
    if not raw:
        return default
    try:
        parsed = int(raw)
    except ValueError:
        return default
    return max(minimum, min(maximum, parsed))


def _raw_pool_total_capacity(fhir: Any) -> int | None:
    """Return configured pool_size + max_overflow without clamping, or None if unavailable."""
    engine = getattr(getattr(fhir, "db", None), "engine", None)
    if engine is None:
        return None
    pool = getattr(engine, "pool", None)
    pool_size_fn = getattr(pool, "size", None)
    if not callable(pool_size_fn):
        return None
    try:
        pool_size = int(pool_size_fn())
        max_overflow = max(0, int(getattr(pool, "_max_overflow", 0)))
    except TypeError, ValueError:
        return None
    return pool_size + max_overflow


def _available_pool_worker_capacity(fhir: Any) -> int | None:
    """Return bounded worker connection budget reserving two slots for lock and heartbeats."""
    engine = getattr(getattr(fhir, "db", None), "engine", None)
    if engine is None:
        return None
    total_capacity = _raw_pool_total_capacity(fhir)
    if total_capacity is None or total_capacity <= 2:
        return 1
    return max(1, total_capacity - 2)


def _verify_worker_limits(fhir: Any = None) -> tuple[int, int]:
    max_workers = _env_bounded_int(
        "HLTHPRT_OVERLAY_VERIFY_MAX_WORKERS",
        DEFAULT_VERIFY_MAX_WORKERS,
        minimum=1,
        maximum=MAX_VERIFY_MAX_WORKERS,
    )
    if fhir is not None:
        available = _available_pool_worker_capacity(fhir)
        if available is not None:
            max_workers = min(max_workers, available)
    gather_workers = _env_bounded_int(
        "HLTHPRT_OVERLAY_VERIFY_GATHER_WORKERS",
        DEFAULT_VERIFY_GATHER_WORKERS,
        minimum=1,
        maximum=MAX_VERIFY_GATHER_WORKERS,
    )
    return max_workers, gather_workers


async def _run_parallel_first(fhir: Any, query_sql: str, *, gather_workers: int | None = None, **params: Any) -> Any:
    settings = (
        (f"SET LOCAL max_parallel_workers_per_gather = {gather_workers};",)
        if gather_workers is not None
        else _VERIFY_PARALLEL_SETTINGS
    )
    async with fhir.db.transaction():
        for setting in settings:
            await fhir.db.status(setting)
        return await fhir.db.first(query_sql, **params)


async def _resolve_parallel_verify_leaves(fhir: Any, table_ref: str) -> list[str] | None:
    """Return size-descending leaf references for parallel per-leaf verification, or None."""
    from process import provider_directory_address_overlay_alias_fast as overlay_alias_fast
    from process import provider_directory_address_overlay_role_parallel as role_parallel

    if (
        not overlay_alias_fast._uses_real_database(fhir)
        or overlay_alias_fast._has_outer_transaction(fhir)
        or role_parallel._is_admitted_overlay_build(fhir)
    ):
        return None
    relkind = await fhir.db.scalar(
        "SELECT c.relkind::text FROM pg_catalog.pg_class AS c WHERE c.oid = to_regclass(:rel);",
        rel=table_ref,
    )
    if relkind != "p":
        return None
    leaf_entries = await fhir.db.all(
        """
        SELECT format('%I.%I', n.nspname, c.relname)::text AS leaf_ref,
               has_table_privilege(current_user, c.oid, 'SELECT') AS can_select
          FROM pg_catalog.pg_partition_tree(to_regclass(:rel)) AS pt
          JOIN pg_catalog.pg_class AS c ON c.oid = pt.relid
          JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
         WHERE pt.isleaf
         ORDER BY pg_total_relation_size(c.oid) DESC, c.relname ASC;
        """,
        rel=table_ref,
    )
    if not leaf_entries:
        return []
    if len(leaf_entries) < 2 or any(not bool(entry[1]) for entry in leaf_entries):
        return None
    return [str(entry[0]) for entry in leaf_entries]


async def _run_on_target_or_leaves(
    fhir: Any,
    table_ref: str,
    query_fn: Any,
) -> list[Any]:
    leaves = await _resolve_parallel_verify_leaves(fhir, table_ref)
    if leaves is not None and not leaves:
        return []
    if leaves is None:
        return [await query_fn(table_ref, None)]
    max_workers, gather_workers = _verify_worker_limits(fhir)
    semaphore = asyncio.Semaphore(max_workers)
    outcomes: list[Any] = [None] * len(leaves)
    tasks: list[asyncio.Task[Any]] = []

    async def _run_leaf(idx: int, leaf_ref: str) -> None:
        async with semaphore:
            outcomes[idx] = await query_fn(leaf_ref, gather_workers)

    async with asyncio.TaskGroup() as group:
        for idx, leaf_ref in enumerate(leaves):
            tasks.append(group.create_task(_run_leaf(idx, leaf_ref)))
    if any(task.cancelled() for task in tasks):
        raise asyncio.CancelledError(f"overlay_verify_leaf_cancelled:{table_ref}")
    if any(outcome is None for outcome in outcomes):
        raise RuntimeError(f"overlay_verify_incomplete_leaf_results:{table_ref}")
    return outcomes


def _parse_combined_counters(record: Any, offset: int) -> _CombinedVerifyCounters:
    return _CombinedVerifyCounters(
        invalid_cardinality_rows=int(record[offset] or 0),
        bad_array_shape_rows=int(record[offset + 1] or 0),
        representative_mismatch_rows=int(record[offset + 2] or 0),
        rep_split_mismatch_rows=int(record[offset + 3] or 0),
        null_member_elems=int(record[offset + 4] or 0),
        non_strict_pairs=int(record[offset + 5] or 0),
        elem_split_mismatch=int(record[offset + 6] or 0),
    )


def _merge_combined_counters(counters_list: list[_CombinedVerifyCounters]) -> _CombinedVerifyCounters:
    return _CombinedVerifyCounters(
        invalid_cardinality_rows=sum(entry.invalid_cardinality_rows for entry in counters_list),
        bad_array_shape_rows=sum(entry.bad_array_shape_rows for entry in counters_list),
        representative_mismatch_rows=sum(entry.representative_mismatch_rows for entry in counters_list),
        rep_split_mismatch_rows=sum(entry.rep_split_mismatch_rows for entry in counters_list),
        null_member_elems=sum(entry.null_member_elems for entry in counters_list),
        non_strict_pairs=sum(entry.non_strict_pairs for entry in counters_list),
        elem_split_mismatch=sum(entry.elem_split_mismatch for entry in counters_list),
    )


def _parse_singleton_baseline(
    record: Any, *, digest_mode: str = DIGEST_MODE_SEEDED
) -> tuple[OverlayIntegrityBaseline, Any]:
    baseline = OverlayIntegrityBaseline(
        row_count=int(record[0] or 0),
        collapsed_groups=int(record[1] or 0),
        expanded_member_count=int(record[2] or 0),
        has_existing_members=bool(record[3]),
        null_address_key_count=int(record[4] or 0),
        member_id_digest=_parse_digest(record, 5),
        identity_mapping_digest=_parse_digest(record, 9),
        full_content_digest=_parse_digest(record, 13),
        max_source_updated_at=record[18],
        is_structurally_valid=True,
        digest_mode=digest_mode,
        non_canonical_source_id_rows=int(record[19] or 0) if len(record) > 19 else 0,
    )
    return baseline, record[17]


def _merge_baselines(
    baseline_pairs: list[tuple[OverlayIntegrityBaseline, Any]],
    *,
    is_structurally_valid: bool | None,
    digest_mode: str,
) -> OverlayIntegrityBaseline:
    if not baseline_pairs:
        return _empty_baseline(digest_mode=digest_mode)
    baselines = [pair[0] for pair in baseline_pairs]
    _, max_ts_text = _pick_max_timestamp_text([(pair[1], pair[0].max_source_updated_at) for pair in baseline_pairs])
    return OverlayIntegrityBaseline(
        row_count=sum(entry.row_count for entry in baselines),
        collapsed_groups=sum(entry.collapsed_groups for entry in baselines),
        expanded_member_count=sum(entry.expanded_member_count for entry in baselines),
        has_existing_members=any(entry.has_existing_members for entry in baselines),
        null_address_key_count=sum(entry.null_address_key_count for entry in baselines),
        member_id_digest=_merge_digests([entry.member_id_digest for entry in baselines]),
        identity_mapping_digest=_merge_digests([entry.identity_mapping_digest for entry in baselines]),
        full_content_digest=_merge_digests([entry.full_content_digest for entry in baselines]),
        max_source_updated_at=max_ts_text,
        is_structurally_valid=is_structurally_valid,
        digest_mode=digest_mode,
        non_canonical_source_id_rows=sum(entry.non_canonical_source_id_rows for entry in baselines),
    )


def _require_complete_leaf_outputs(leaf_outputs: list[Any], table_ref: str) -> None:
    if any(entry is None for entry in leaf_outputs):
        raise RuntimeError(f"overlay_verify_incomplete_leaf_results:{table_ref}")


async def _capture_singleton_baseline(fhir: Any, table_ref: str) -> OverlayIntegrityBaseline:
    async def _query(rel_ref: str, gather_workers: int | None) -> Any:
        return await _run_parallel_first(fhir, _singleton_baseline_sql(rel_ref), gather_workers=gather_workers)

    leaf_outputs = await _run_on_target_or_leaves(fhir, table_ref, _query)
    _require_complete_leaf_outputs(leaf_outputs, table_ref)
    parsed_baselines = [_parse_singleton_baseline(entry) for entry in leaf_outputs if entry is not None]
    if not parsed_baselines:
        return _empty_baseline()
    return _merge_baselines(parsed_baselines, is_structurally_valid=True, digest_mode=DIGEST_MODE_SEEDED)


async def _capture_combined_scan(fhir: Any, table_ref: str) -> tuple[OverlayIntegrityBaseline, _CombinedVerifyCounters]:
    async def _query(rel_ref: str, gather_workers: int | None) -> Any:
        return await _run_parallel_first(fhir, _combined_expanded_verify_sql(rel_ref), gather_workers=gather_workers)

    leaf_outputs = await _run_on_target_or_leaves(fhir, table_ref, _query)
    _require_complete_leaf_outputs(leaf_outputs, table_ref)
    parsed_pairs: list[tuple[OverlayIntegrityBaseline, Any]] = []
    counters_list: list[_CombinedVerifyCounters] = []
    for entry in leaf_outputs:
        if entry is None:
            continue
        counters = _parse_combined_counters(entry, 5)
        counters_list.append(counters)
        baseline = OverlayIntegrityBaseline(
            row_count=int(entry[0] or 0),
            collapsed_groups=int(entry[1] or 0),
            expanded_member_count=int(entry[2] or 0),
            has_existing_members=bool(entry[3]),
            null_address_key_count=int(entry[4] or 0),
            member_id_digest=_parse_digest(entry, 12),
            identity_mapping_digest=_parse_digest(entry, 16),
            full_content_digest=_parse_digest(entry, 20),
            max_source_updated_at=entry[25],
            is_structurally_valid=counters.is_valid(),
            digest_mode=DIGEST_MODE_SEEDED,
            non_canonical_source_id_rows=int(entry[26] or 0) if len(entry) > 26 else 0,
        )
        parsed_pairs.append((baseline, entry[24]))
    merged_counters = _merge_combined_counters(counters_list)
    merged_baseline = _merge_baselines(
        parsed_pairs,
        is_structurally_valid=merged_counters.is_valid(),
        digest_mode=DIGEST_MODE_SEEDED,
    )
    return merged_baseline, merged_counters


async def _capture_legacy_baseline(fhir: Any, table_ref: str) -> OverlayIntegrityBaseline:
    async def _query_summary(rel_ref: str, gather_workers: int | None) -> Any:
        return await _run_parallel_first(fhir, _row_summary_sql(rel_ref), gather_workers=gather_workers)

    async def _query_expanded(rel_ref: str, gather_workers: int | None) -> Any:
        return await _run_parallel_first(fhir, _legacy_expanded_baseline_sql(rel_ref), gather_workers=gather_workers)

    summary_outputs = await _run_on_target_or_leaves(fhir, table_ref, _query_summary)
    _require_complete_leaf_outputs(summary_outputs, table_ref)
    expanded_outputs = await _run_on_target_or_leaves(fhir, table_ref, _query_expanded)
    _require_complete_leaf_outputs(expanded_outputs, table_ref)
    valid_summaries = [entry for entry in summary_outputs if entry is not None]
    valid_expanded_rows = [entry for entry in expanded_outputs if entry is not None]
    if not valid_summaries or not valid_expanded_rows:
        return _empty_baseline(digest_mode=DIGEST_MODE_LEGACY)
    _, max_ts_text = _pick_max_timestamp_text([(entry[13], entry[14]) for entry in valid_expanded_rows])
    return OverlayIntegrityBaseline(
        row_count=sum(int(entry[0] or 0) for entry in valid_summaries),
        collapsed_groups=sum(int(entry[1] or 0) for entry in valid_summaries),
        expanded_member_count=sum(int(entry[0] or 0) for entry in valid_expanded_rows),
        has_existing_members=any(bool(entry[3]) for entry in valid_summaries),
        null_address_key_count=sum(int(entry[4] or 0) for entry in valid_summaries),
        member_id_digest=_merge_digests([_parse_digest(entry, 1) for entry in valid_expanded_rows]),
        identity_mapping_digest=_merge_digests([_parse_digest(entry, 5) for entry in valid_expanded_rows]),
        full_content_digest=_merge_digests([_parse_digest(entry, 9) for entry in valid_expanded_rows]),
        max_source_updated_at=max_ts_text,
        is_structurally_valid=None,
        digest_mode=DIGEST_MODE_LEGACY,
        non_canonical_source_id_rows=sum(int(entry[5] or 0) if len(entry) > 5 else 0 for entry in valid_summaries),
    )


async def _run_exact_structural_checks(fhir: Any, stage_ref: str) -> OverlayStageStructuralChecks:
    rec = await _run_parallel_first(fhir, _structural_checks_sql(stage_ref))
    if rec is None:
        return OverlayStageStructuralChecks(0, 0, 0, 0, 0)
    return OverlayStageStructuralChecks(
        invalid_cardinality_rows=int(rec[0] or 0),
        representative_mismatch_rows=int(rec[1] or 0),
        duplicate_member_rows=int(rec[2] or 0),
        unsorted_member_rows=int(rec[3] or 0),
        split_mismatch_collapsed_rows=int(rec[4] or 0),
    )


async def capture_overlay_integrity_baseline(
    fhir: Any,
    table_ref: str,
    *,
    assume_singleton_first: bool = True,
    digest_mode: str = DIGEST_MODE_SEEDED,
) -> OverlayIntegrityBaseline:
    """Compute exact row counts, member counts, and 128-bit multiset digests in parallel."""
    if digest_mode == DIGEST_MODE_LEGACY:
        return await _capture_legacy_baseline(fhir, table_ref)
    if assume_singleton_first:
        has_members = bool(
            await fhir.db.scalar(
                f"SELECT EXISTS (SELECT 1 FROM {table_ref} WHERE {OVERLAY_MEMBER_COLUMN} IS NOT NULL LIMIT 1);"
            )
        )
        if not has_members:
            singleton_baseline = await _capture_singleton_baseline(fhir, table_ref)
            if not singleton_baseline.has_existing_members:
                return singleton_baseline
    baseline, counters = await _capture_combined_scan(fhir, table_ref)
    if counters.has_digest_fallback_anomaly():
        fallback = await _capture_legacy_baseline(fhir, table_ref)
        return OverlayIntegrityBaseline(
            **{**fallback.__dict__, "is_structurally_valid": False, "digest_mode": DIGEST_MODE_LEGACY}
        )
    return baseline


def _empty_baseline(*, digest_mode: str = DIGEST_MODE_SEEDED) -> OverlayIntegrityBaseline:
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
        is_structurally_valid=True,
        digest_mode=digest_mode,
    )


async def check_overlay_stage_structure(fhir: Any, stage_ref: str) -> OverlayStageStructuralChecks:
    """Check collapsed member array structural invariants with parallel fast-path validation."""

    async def _query(rel_ref: str, gather_workers: int | None) -> Any:
        return await _run_parallel_first(fhir, _fast_structural_checks_sql(rel_ref), gather_workers=gather_workers)

    records = await _run_on_target_or_leaves(fhir, stage_ref, _query)
    _require_complete_leaf_outputs(records, stage_ref)
    counters_list = [_parse_combined_counters(rec, 0) for rec in records if rec is not None]
    if not counters_list:
        return OverlayStageStructuralChecks(0, 0, 0, 0, 0)
    merged = _merge_combined_counters(counters_list)
    if not merged.has_structural_anomaly():
        return OverlayStageStructuralChecks(0, 0, 0, 0, 0)
    return await _run_exact_structural_checks(fhir, stage_ref)


def _compare_baselines(
    candidate: OverlayIntegrityBaseline,
    expected: OverlayIntegrityBaseline,
    *,
    strict_content: bool,
) -> list[str]:
    mismatches: list[str] = []
    if candidate.digest_mode != expected.digest_mode:
        mismatches.append(f"digest_mode_mismatch candidate={candidate.digest_mode} expected={expected.digest_mode}")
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
    if baseline.digest_mode == DIGEST_MODE_SEEDED:
        candidate, counters = await _capture_combined_scan(fhir, stage_ref)
        structure = (
            await _run_exact_structural_checks(fhir, stage_ref)
            if counters.has_structural_anomaly()
            else OverlayStageStructuralChecks(0, 0, 0, 0, 0)
        )
        violations = structure.violations()
    else:
        structure = await check_overlay_stage_structure(fhir, stage_ref)
        violations = structure.violations()
        candidate = await capture_overlay_integrity_baseline(
            fhir,
            stage_ref,
            assume_singleton_first=False,
            digest_mode=baseline.digest_mode,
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
               AND rb_member.member_record_id IN (SELECT member_record_id FROM live_expanded)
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


async def capture_incumbent_alias_generation(fhir: Any, schema: str, *, required: bool = False) -> int | None:
    """Read the incumbent overlay alias generation before cutover for atomic rollback."""
    if required:
        from process.ext import address_alias_sql

        if not await fhir._is_table_present(schema, address_alias_sql.ADDRESS_ALIAS_ARTIFACT_STATE_TABLE):
            return None
        return int(await fhir._address_alias_artifact_generation(schema, fhir.PROVIDER_DIRECTORY_ADDRESS_OVERLAY_TABLE))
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


_POST_SWAP_SAMPLE_LIMIT = 200


async def verify_post_swap_against_rollback(
    fhir: Any,
    schema: str,
    target_relation: str,
    rollback_relation: str,
    baseline: OverlayIntegrityBaseline,
    *,
    strict_content: bool,
    run_sample_check: bool = True,
    expected_candidate: OverlayIntegrityBaseline | None = None,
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
    live_baseline, verification = await verify_overlay_stage_lossless(
        fhir,
        live_ref,
        baseline,
        strict_content=strict_content,
    )
    if expected_candidate is not None:
        cand_mismatches = _compare_baselines(live_baseline, expected_candidate, strict_content=True)
        if live_baseline.row_count != expected_candidate.row_count:
            cand_mismatches.append(
                f"candidate_row_count live={live_baseline.row_count} expected={expected_candidate.row_count}"
            )
        if live_baseline.collapsed_groups != expected_candidate.collapsed_groups:
            cand_mismatches.append(
                f"candidate_collapsed_groups live={live_baseline.collapsed_groups} "
                f"expected={expected_candidate.collapsed_groups}"
            )
        if cand_mismatches:
            raise RuntimeError("address_overlay_post_swap_candidate_mismatch: " + "; ".join(cand_mismatches))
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
            sample_limit=_POST_SWAP_SAMPLE_LIMIT,
        )
    return {
        **verification,
        "candidate_content_verified": expected_candidate is not None,
        "select_grantees_preserved": sorted(live_grantees),
        "sample_check": sample_check_by_key,
    }
