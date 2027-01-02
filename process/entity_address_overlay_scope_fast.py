# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Compact-edition overlay membership resolution, per-leaf pruning, and stripped Rust export helpers."""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from db.plan_release_storage import storage_relation
from process import entity_address_preparation_admission as admitted
from process import provider_directory_compact_edition as compact_edition
from process import provider_directory_compact_payload as compact_payload
from process.ext import address_alias_sql
from process.provider_directory_address_overlay_partitioning import parse_list_partition_bound

_SOURCE_EXPORT_COLUMNS = tuple(
    (
        "entity_type entity_id npi inferred_npi inference_confidence inference_method "
        "entity_name entity_subtype type taxonomy_array plans_network_array "
        "procedures_array medications_array aca_plan_array aca_network_array "
        "ptg_plan_array ptg_source_array group_plan_array base_address_version "
        "first_line second_line city_name state_name postal_code country_code "
        "telephone_number fax_number lat long date_added place_id "
        "address_source source_record_id updated_at address_key is_telehealth_only"
    ).split()
)

_VALID_COMPACT_FORMATS = frozenset(
    (compact_payload.FORMAT, compact_payload.SHARED_BODY_FORMAT, compact_payload.COMPACT_V2_FORMAT)
)
_MAX_COMPACT_OVERLAY_SHARD_PAGES = 35_000
OVERLAY_NPI_CTX_START = "/* overlay_npi_ctx_start */"
OVERLAY_NPI_CTX_END = "/* overlay_npi_ctx_end */"
_NPI_CONTEXT_SHARD_BOUNDS: tuple[tuple[int | None, int | None], ...] = (
    (None, 1_125_000_000),
    (1_125_000_000, 1_250_000_000),
    (1_250_000_000, 1_375_000_000),
    (1_375_000_000, 1_500_000_000),
    (1_500_000_000, 1_625_000_000),
    (1_625_000_000, 1_750_000_000),
    (1_750_000_000, 1_875_000_000),
    (1_875_000_000, None),
)


@dataclass(frozen=True)
class CompactEditionMembership:
    """Verified compact-edition key relation and index collation for overlay membership checks."""

    table_name: str
    use_c_collation: bool


def _can_probe_catalog(database: Any) -> bool:
    instance_dict = getattr(database, "__dict__", {})
    return not (any(name in instance_dict for name in ("status", "scalar", "first")) and "all" not in instance_dict)


def _format_id_union_sql(schemas: list[str]) -> str:
    branches = []
    for schema_name in schemas:
        escaped_schema = schema_name.replace("'", "''")
        format_rel = storage_relation(schema_name, compact_edition.FORMAT_TABLE)
        branches.append(
            f"SELECT '{escaped_schema}'::text AS schema_name, format_id::text AS format_id "
            f"FROM (SELECT format_id FROM {format_rel} LIMIT 2) AS fmt"
        )
    return " UNION ALL ".join(branches)


_COMPACT_CATALOG_PROBE_SQL = """
        SELECT
            n.nspname::text AS schema_name,
            EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_class AS fc
                 WHERE fc.relnamespace = n.oid
                   AND fc.relname = :fmt_table
                   AND fc.relkind IN ('r', 'p')
            ) AS has_format,
            EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_class AS ac
                 WHERE ac.relnamespace = n.oid
                   AND ac.relname = :alias_table
                   AND ac.relkind IN ('r', 'p')
            ) AS has_aliases,
            EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_class AS ac
                  JOIN pg_catalog.pg_index AS ix
                    ON ix.indrelid = ac.oid AND ix.indisvalid AND ix.indisready
                 WHERE ac.relnamespace = n.oid
                   AND ac.relname = :alias_table
                   AND pg_catalog.pg_get_indexdef(ix.indexrelid)
                       LIKE '%(dataset_id, resource_type COLLATE "C", resource_id COLLATE "C"%'
            ) AS has_c_idx,
            EXISTS (
                SELECT 1
                  FROM pg_catalog.pg_class AS ac
                  JOIN pg_catalog.pg_index AS ix
                    ON ix.indrelid = ac.oid AND ix.indisvalid AND ix.indisready
                 WHERE ac.relnamespace = n.oid
                   AND ac.relname = :alias_table
                   AND pg_catalog.pg_get_indexdef(ix.indexrelid)
                       LIKE '%(dataset_id, resource_type, resource_id)%'
            ) AS has_default_idx
          FROM pg_catalog.pg_namespace AS n
         WHERE n.nspname = ANY(:schemas)
        """


async def resolve_compact_membership_by_schema(
    database: Any,
    db_schema: str,
    active_scope: tuple[Any, ...],
) -> dict[str, CompactEditionMembership]:
    """Return verified compact-edition output_aliases specs for non-base schemas in active_scope."""
    edition_schemas = sorted({row.resource_schema for row in active_scope if row.resource_schema != db_schema})
    if not edition_schemas or not _can_probe_catalog(database):
        return {}
    catalog_rows = await admitted.read_all(
        database,
        _COMPACT_CATALOG_PROBE_SQL,
        fmt_table=compact_edition.FORMAT_TABLE,
        alias_table=compact_edition.OUTPUT_ALIASES,
        schemas=edition_schemas,
    )
    c_collation_by_schema = {
        str(row_map["schema_name"]): bool(row_map.get("has_c_idx"))
        for row in catalog_rows
        if (row_map := row._mapping).get("has_format")
        and row_map.get("has_aliases")
        and (row_map.get("has_c_idx") or row_map.get("has_default_idx"))
    }
    if not c_collation_by_schema:
        return {}
    candidate_schemas = sorted(c_collation_by_schema)
    format_rows = await admitted.read_all(database, _format_id_union_sql(candidate_schemas))
    formats_by_schema: dict[str, list[str]] = {}
    for row in format_rows:
        mapping = row._mapping
        formats_by_schema.setdefault(str(mapping["schema_name"]), []).append(str(mapping["format_id"]))
    return {
        schema_name: CompactEditionMembership(
            table_name=compact_edition.OUTPUT_ALIASES,
            use_c_collation=c_collation_by_schema[schema_name],
        )
        for schema_name in candidate_schemas
        if len(seen := formats_by_schema.get(schema_name, [])) == 1 and seen[0] in _VALID_COMPACT_FORMATS
    }


def filter_scope_for_partition_bound(
    active_scope: tuple[Any, ...],
    bound_expr: str | None,
) -> tuple[Any, ...] | None:
    """Restrict active_scope to source_ids admitted by a LIST partition bound, or None if unbounded."""
    if not bound_expr:
        return None
    try:
        allowed_sources = parse_list_partition_bound(bound_expr)
    except ValueError:
        return None
    allowed_set = frozenset(allowed_sources)
    return tuple(entry for entry in active_scope if entry.source_id in allowed_set)


def bounded_overlay_leaf_shards(leaf_pages: int, proportional_shards: int) -> int:
    """Ensure large overlay leaf shards fit cleanly inside in-memory quicksort work_mem."""
    if leaf_pages <= _MAX_COMPACT_OVERLAY_SHARD_PAGES:
        return proportional_shards
    return max(proportional_shards, math.ceil(leaf_pages / _MAX_COMPACT_OVERLAY_SHARD_PAGES))


def strip_scoped_overlay_npi_context(select_sql: str) -> str | None:
    """Remove per-shard NPI context CTEs from a scoped overlay query for Rust-side hydration."""
    if OVERLAY_NPI_CTX_START not in select_sql or OVERLAY_NPI_CTX_END not in select_sql:
        return None
    start_idx = select_sql.index(OVERLAY_NPI_CTX_START)
    end_idx = select_sql.index(OVERLAY_NPI_CTX_END) + len(OVERLAY_NPI_CTX_END)
    if end_idx <= start_idx:
        return None
    stripped = select_sql[:start_idx] + select_sql[end_idx:]
    stripped = stripped.replace("), member_overlay AS MATERIALIZED (", "), member_overlay AS (", 1)
    replacements = (
        (
            "FROM member_overlay AS overlay\n  JOIN shard_npi_context AS ctx\n    ON ctx.npi = overlay.npi",
            "FROM member_overlay AS overlay",
        ),
        ("ctx.entity_name AS entity_name", "NULL::varchar AS entity_name"),
        ("ctx.entity_subtype AS entity_subtype", "NULL::varchar AS entity_subtype"),
        ("ctx.taxonomy_array AS taxonomy_array", "ARRAY[]::int[] AS taxonomy_array"),
        ("ctx.plans_network_array AS plans_network_array", "ARRAY[]::int[] AS plans_network_array"),
        ("ctx.procedures_array AS procedures_array", "ARRAY[]::int[] AS procedures_array"),
        ("ctx.medications_array AS medications_array", "ARRAY[]::int[] AS medications_array"),
    )
    for old_fragment, new_fragment in replacements:
        if old_fragment not in stripped:
            return None
        stripped = stripped.replace(old_fragment, new_fragment, 1)
    return stripped


def _range_predicate(alias: str, low: int | None, high: int | None) -> str:
    clauses: list[str] = []
    if low is not None:
        clauses.append(f"AND {alias}.npi >= {low}")
    if high is not None:
        clauses.append(f"AND {alias}.npi < {high}")
    return (" " + " ".join(clauses)) if clauses else ""


def schema_membership_spec(
    schema_name: str,
    compact_by_schema: dict[str, CompactEditionMembership] | None,
) -> tuple[str, bool]:
    """Return (table_name, use_c_collation) for overlay membership checks in one schema."""
    if compact_by_schema and schema_name in compact_by_schema:
        spec = compact_by_schema[schema_name]
        return spec.table_name, spec.use_c_collation
    return "provider_directory_dataset_resource", False


def overlay_inner_fence_sql(
    active_scope: tuple[Any, ...],
    compact_by_schema: dict[str, CompactEditionMembership] | None,
) -> str:
    """Return the inner CTID-slice fence, sorting by resource key when compact output_aliases is active."""
    if not compact_by_schema:
        return "OFFSET 0"
    specs = [
        compact_by_schema[entry.resource_schema] for entry in active_scope if entry.resource_schema in compact_by_schema
    ]
    if not specs:
        return "OFFSET 0"
    use_c_collation = all(spec.use_c_collation for spec in specs)
    coll = ' COLLATE "C"' if use_c_collation else ""
    distinct_schemas = {entry.resource_schema for entry in active_scope}
    if len(distinct_schemas) > 1:
        return f"ORDER BY overlay.source_id{coll}, overlay.resource_type{coll}, overlay.resource_id{coll}"
    return f"ORDER BY overlay.resource_type{coll}, overlay.resource_id{coll}"


def archive_export_sql(db_schema: str, archive_rel: str) -> str:
    """Return the COPY query exporting active and merged address_archive_v2 rows for Rust unify."""
    return (
        "SELECT address_key, "
        "CASE WHEN merged_into IS NULL THEN identity_key END, "
        "CASE WHEN merged_into IS NULL THEN premise_key END, "
        "CASE WHEN merged_into IS NULL THEN identity_version END, "
        "CASE WHEN merged_into IS NULL THEN precision END, "
        "CASE WHEN merged_into IS NULL THEN line1_norm END, "
        "CASE WHEN merged_into IS NULL THEN city_norm END, "
        "CASE WHEN merged_into IS NULL THEN state_code END, "
        "CASE WHEN merged_into IS NULL THEN zip5 END, "
        "CASE WHEN merged_into IS NULL THEN country_code END, "
        "CASE WHEN merged_into IS NULL THEN lat END, "
        "CASE WHEN merged_into IS NULL THEN long END, "
        "CASE WHEN merged_into IS NULL THEN place_id END, "
        "(merged_into IS NOT NULL) "
        f"FROM {db_schema}.{archive_rel}"
    )


def wrapped_source_query(select_sql: str) -> str:
    """Project exact ordered 36 source columns for Rust unify COPY export."""
    cols_sql = ", ".join(f"_src.{col}" for col in _SOURCE_EXPORT_COLUMNS)
    return f"SELECT {cols_sql} FROM ({select_sql.strip().rstrip(';')}) AS _src"


@dataclass(frozen=True)
class PlannedSnapshotJobs:
    """Ordered snapshot COPY export jobs and output paths for Rust unify."""

    export_jobs: list[tuple[str, Path]]
    archive_path: Path | None
    aliases_path: Path | None
    npi_dates_path: Path | None
    source_paths: tuple[Path, ...]
    overlay_source_paths: tuple[Path, ...]
    npi_context_paths: tuple[Path, ...]


async def _has_npi_date_columns(coord_conn: Any, db_schema: str) -> bool:
    count = await coord_conn.fetchval(
        "SELECT COUNT(*) FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = 'npi' "
        "AND column_name IN ('last_update_date', 'certification_date')",
        db_schema,
    )
    return int(count or 0) == 2


async def _has_archive_raw_text_columns(coord_conn: Any, db_schema: str, archive_rel: str) -> bool:
    count = await coord_conn.fetchval(
        "SELECT COUNT(*) FROM information_schema.columns "
        "WHERE table_schema = $1 AND table_name = $2 "
        "AND column_name IN ('first_line', 'second_line', 'city_name', 'state_name', 'postal_code')",
        db_schema,
        archive_rel,
    )
    return int(count or 0) == 5


async def _append_support_export_jobs(
    coord_conn: Any,
    db_schema: str,
    available_relation_map: dict[str, bool],
    archive_table_name: str,
    export_dir: Path,
    jobs: list[tuple[str, Path]],
) -> tuple[Path | None, Path | None, Path | None]:
    archive_path: Path | None = None
    archive_rel: str | None = None
    has_archive_raw_cols = False
    if available_relation_map.get("address_archive_v2", False):
        archive_rel = archive_table_name
        archive_path = export_dir / "archive.tsv"
        has_archive_raw_cols = await _has_archive_raw_text_columns(coord_conn, db_schema, archive_rel)
        jobs.append((archive_export_sql(db_schema, archive_rel), archive_path))
    aliases_path: Path | None = None
    has_alias_table = bool(
        await coord_conn.fetchval(
            "SELECT to_regclass($1) IS NOT NULL",
            f"{db_schema}.{address_alias_sql.ADDRESS_ALIAS_TABLE}",
        )
    )
    if has_alias_table:
        aliases_path = export_dir / "aliases.tsv"
        alias_rel = f"{db_schema}.{address_alias_sql.ADDRESS_ALIAS_TABLE}"
        if archive_rel is not None and has_archive_raw_cols:
            alias_sql = (
                "SELECT active.source_address_key, active.source_identity_key, "
                "active.target_address_key, active.target_identity_key, COALESCE(active.alias_kind, ''), "
                "target.first_line, target.second_line, target.city_name, "
                "target.state_name, target.postal_code, COALESCE(target.country_code, 'US') "
                f"FROM {alias_rel} AS active "
                f"LEFT JOIN {db_schema}.{archive_rel} AS target "
                "ON target.address_key = active.target_address_key AND target.merged_into IS NULL "
                "WHERE active.revoked_at IS NULL"
            )
        else:
            alias_sql = (
                "SELECT source_address_key, source_identity_key, target_address_key, "
                f"target_identity_key, COALESCE(alias_kind, '') FROM {alias_rel} WHERE revoked_at IS NULL"
            )
        jobs.append((alias_sql, aliases_path))
    npi_dates_path: Path | None = None
    if available_relation_map.get("npi", False) and await _has_npi_date_columns(coord_conn, db_schema):
        npi_dates_path = export_dir / "npi_dates.tsv"
        jobs.append(
            (
                f"SELECT npi, to_char(GREATEST(last_update_date, certification_date)::date, 'YYYY-MM-DD') "
                f"FROM {db_schema}.npi WHERE last_update_date IS NOT NULL OR certification_date IS NOT NULL",
                npi_dates_path,
            )
        )
    return archive_path, aliases_path, npi_dates_path


async def plan_snapshot_export_jobs(
    coord_conn: Any,
    native: Any,
    state: Any,
    export_dir: Path,
    *,
    can_strip_overlay_npi_context: bool = False,
) -> PlannedSnapshotJobs:
    """Plan LPTF snapshot COPY jobs, stripping overlay NPI context into shared shards when enabled."""
    db_schema = state.db_schema
    overlay_jobs: list[tuple[str, Path]] = []
    npi_context_jobs: list[tuple[str, Path]] = []
    regular_jobs: list[tuple[str, Path]] = []
    overlay_source_paths: list[Path] = []
    npi_context_paths: list[Path] = []
    source_paths: list[Path] = []
    for idx, select_sql in enumerate(state.source_selects):
        stripped_sql = strip_scoped_overlay_npi_context(select_sql) if can_strip_overlay_npi_context else None
        if stripped_sql is not None:
            ovl_path = export_dir / f"overlay_{idx:03d}.tsv"
            overlay_source_paths.append(ovl_path)
            overlay_jobs.append((wrapped_source_query(stripped_sql), ovl_path))
        else:
            src_path = export_dir / f"source_{idx:03d}.tsv"
            source_paths.append(src_path)
            regular_jobs.append((wrapped_source_query(select_sql), src_path))
    if overlay_source_paths:
        npi_ctx_queries = build_npi_context_export_queries(native, db_schema, state.available_relation_map)
        for idx, ctx_sql in enumerate(npi_ctx_queries):
            ctx_path = export_dir / f"npi_context_{idx:02d}.tsv"
            npi_context_paths.append(ctx_path)
            npi_context_jobs.append((ctx_sql, ctx_path))
    archive_path, aliases_path, npi_dates_path = await _append_support_export_jobs(
        coord_conn,
        db_schema,
        state.available_relation_map,
        native.candidate_preparation.table_name("address_archive_v2"),
        export_dir,
        regular_jobs,
    )
    return PlannedSnapshotJobs(
        export_jobs=[*overlay_jobs, *npi_context_jobs, *regular_jobs],
        archive_path=archive_path,
        aliases_path=aliases_path,
        npi_dates_path=npi_dates_path,
        source_paths=tuple(source_paths),
        overlay_source_paths=tuple(overlay_source_paths),
        npi_context_paths=tuple(npi_context_paths),
    )


def build_npi_context_export_queries(
    native: Any,
    db_schema: str,
    available_relation_map: dict[str, bool],
) -> list[str]:
    """Build disjoint exhaustive NPI-range COPY queries exporting entity metadata and primary arrays."""
    has_npi = bool(available_relation_map.get("npi", False))
    has_npi_address = bool(available_relation_map.get("npi_address", False))
    if not has_npi and not has_npi_address:
        return []
    entity_name_expr = native._npi_entity_name_expr("n") if has_npi else "NULL::varchar"
    entity_subtype_expr = native._npi_entity_subtype_expr("n") if has_npi else "NULL::varchar"
    queries: list[str] = []
    for low, high in _NPI_CONTEXT_SHARD_BOUNDS:
        if has_npi and has_npi_address:
            n_pred = _range_predicate("n", low, high)
            pa_pred = _range_predicate("pa", low, high)
            queries.append(
                "WITH npi_slice AS ("
                f"SELECT n.npi, {entity_name_expr} AS entity_name, {entity_subtype_expr} AS entity_subtype "
                f"FROM {db_schema}.npi AS n WHERE n.npi IS NOT NULL{n_pred}"
                "), primary_pa AS ("
                "SELECT DISTINCT ON (pa.npi) pa.npi, pa.taxonomy_array, pa.plans_network_array, "
                "pa.procedures_array, pa.medications_array "
                f"FROM {db_schema}.npi_address AS pa WHERE pa.type = 'primary' AND pa.npi IS NOT NULL{pa_pred} "
                "ORDER BY pa.npi, pa.checksum"
                ") SELECT COALESCE(n.npi, pa.npi)::bigint AS npi, n.entity_name, n.entity_subtype, "
                "COALESCE(pa.taxonomy_array, ARRAY[0]::int[])::int[] AS taxonomy_array, "
                "COALESCE(pa.plans_network_array, ARRAY[0]::int[])::int[] AS plans_network_array, "
                "COALESCE(pa.procedures_array, ARRAY[0]::int[])::int[] AS procedures_array, "
                "COALESCE(pa.medications_array, ARRAY[0]::int[])::int[] AS medications_array "
                "FROM npi_slice AS n FULL OUTER JOIN primary_pa AS pa ON pa.npi = n.npi"
            )
        elif has_npi:
            n_pred = _range_predicate("n", low, high)
            queries.append(
                f"SELECT n.npi::bigint AS npi, {entity_name_expr} AS entity_name, "
                f"{entity_subtype_expr} AS entity_subtype, "
                "ARRAY[0]::int[] AS taxonomy_array, ARRAY[0]::int[] AS plans_network_array, "
                "ARRAY[0]::int[] AS procedures_array, ARRAY[0]::int[] AS medications_array "
                f"FROM {db_schema}.npi AS n WHERE n.npi IS NOT NULL{n_pred}"
            )
        else:
            pa_pred = _range_predicate("pa", low, high)
            queries.append(
                "SELECT DISTINCT ON (pa.npi) pa.npi::bigint AS npi, "
                "NULL::varchar AS entity_name, NULL::varchar AS entity_subtype, "
                "COALESCE(pa.taxonomy_array, ARRAY[0]::int[])::int[] AS taxonomy_array, "
                "COALESCE(pa.plans_network_array, ARRAY[0]::int[])::int[] AS plans_network_array, "
                "COALESCE(pa.procedures_array, ARRAY[0]::int[])::int[] AS procedures_array, "
                "COALESCE(pa.medications_array, ARRAY[0]::int[])::int[] AS medications_array "
                f"FROM {db_schema}.npi_address AS pa WHERE pa.type = 'primary' AND pa.npi IS NOT NULL{pa_pred} "
                "ORDER BY pa.npi, pa.checksum"
            )
    return queries
