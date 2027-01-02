# Licensed under the HealthPorta Non-Commercial License (see LICENSE).

"""Shard NPI-backed source queries and build partial replacement SQL fragments."""

from __future__ import annotations

from process import entity_address_overlay_scope_fast as overlay_scope_fast
from process import entity_address_partial_projection as partial_projection

# shortcut: every NPI issued so far starts with 1; once 2-prefixed NPIs exist they share one shard, so widen this.
_ISSUED_NPI_END = 2_000_000_000


def live_source_filter_sql(native, db_schema: str, alias: str, *, source_ids=None) -> str:
    """Filter live unified-address rows to selected Provider Directory endpoint siblings."""
    if not source_ids:
        return ""
    selected_source_ids = native._string_array_literal(list(source_ids))
    return f"""
       AND COALESCE(CARDINALITY({alias}.source_record_ids), 0) > 0
       AND EXISTS (
            SELECT 1
              FROM unnest({alias}.source_record_ids) AS pd_rid(rid)
              JOIN {db_schema}.provider_directory_source AS sibling_source
                ON sibling_source.source_id = split_part(pd_rid.rid, ':', 3)
             WHERE pd_rid.rid LIKE 'provider_directory_fhir:%'
               AND NULLIF(split_part(pd_rid.rid, ':', 3), '') IS NOT NULL
               AND split_part(pd_rid.rid, ':', 3) = ANY(ARRAY(
                    SELECT matched_sibling.source_id
                      FROM {db_schema}.provider_directory_source AS selected_source
                      JOIN {db_schema}.provider_directory_source AS matched_sibling
                        ON selected_source.endpoint_id = matched_sibling.endpoint_id
                     WHERE selected_source.source_id = ANY({selected_source_ids})
                       AND matched_sibling.endpoint_id IS NOT NULL
               ))
               AND sibling_source.endpoint_id IS NOT NULL
               AND EXISTS (
                    SELECT 1
                      FROM {db_schema}.provider_directory_source AS selected_source
                     WHERE selected_source.source_id = ANY({selected_source_ids})
                       AND selected_source.endpoint_id = sibling_source.endpoint_id
               )
       )"""


def _affected_live_location_branches_sql(
    native,
    db_schema: str,
    live_table: str,
    replacement_lookup_table: str,
) -> str:
    """Build the four UNION ALL branches for affected live and replacement locations."""
    live_npi_expr = native._entity_address_row_npi_expr("live")
    group_match = native._entity_address_evidence_group_match_sql("affected", "live")
    return f"""SELECT live.location_key::varchar AS location_key
              FROM {db_schema}.{live_table} AS live
              JOIN affected_npis AS affected_npi
                ON live.npi = affected_npi.entity_npi
             WHERE live.location_key IS NOT NULL
            UNION ALL
            SELECT live.location_key::varchar AS location_key
              FROM {db_schema}.{live_table} AS live
              JOIN affected_npis AS affected_npi
                ON live.npi IS NULL
               AND affected_npi.entity_npi = {live_npi_expr}
             WHERE live.npi IS NULL
               AND live.entity_type = 'npi'
               AND live.location_key IS NOT NULL
            UNION ALL
            SELECT live.location_key::varchar AS location_key
              FROM {db_schema}.{live_table} AS live
             WHERE live.location_key IS NOT NULL
               AND EXISTS (SELECT 1 FROM affected_unknown_groups LIMIT 1)
               AND EXISTS (
                    SELECT 1
                      FROM affected_unknown_groups AS affected
                     WHERE {group_match}
               )
            UNION ALL
            SELECT replacement.location_key::varchar AS location_key
              FROM {db_schema}.{replacement_lookup_table} AS replacement
             WHERE replacement.location_key IS NOT NULL"""


def prepare_affected_live_locations_sql(
    native,
    db_schema: str,
    *,
    live_table: str,
    affected_group_table: str,
    replacement_lookup_table: str,
    affected_location_table: str,
) -> str:
    """Materialize distinct live and staged location keys touched by a partial refresh."""
    npi_relation = partial_projection.context_npi_relation(affected_group_table)
    if npi_relation is not None:
        affected_npis_sql = f"SELECT npi AS entity_npi FROM {npi_relation} WHERE npi IS NOT NULL"
    else:
        affected_npis_sql = (
            f"SELECT DISTINCT affected.entity_npi FROM {db_schema}.{affected_group_table} AS affected "
            "WHERE affected.entity_npi IS NOT NULL"
        )
    branches_sql = _affected_live_location_branches_sql(native, db_schema, live_table, replacement_lookup_table)
    return f"""
    CREATE UNLOGGED TABLE {db_schema}.{affected_location_table} AS
    WITH affected_npis AS MATERIALIZED (
        {affected_npis_sql}
    ), affected_unknown_groups AS MATERIALIZED (
        SELECT affected.*
          FROM {db_schema}.{affected_group_table} AS affected
         WHERE affected.entity_npi IS NULL
    )
    SELECT DISTINCT affected_location.location_key::varchar AS location_key
      FROM (
            {branches_sql}
          ) AS affected_location
     WHERE affected_location.location_key IS NOT NULL;
    """


def source_shard_specs(
    native,
    db_schema: str,
    npi_address_ranges: list[tuple[int, int]],
    mrf_address_ranges: list[tuple[int, int]],
    doctor_address_ranges: list[tuple[int, int]],
    enrollment_ranges: list[tuple[int, int]],
    cms_npd_ranges: list[tuple[int, int]] | None = None,
) -> list[tuple[str, str, str, str, list[tuple[int, int]]]]:
    """Return table, provenance, predicate, alias, and range shard specs."""
    doctors_table = native.candidate_preparation.table_name("doctor_clinician_address")
    return [
        (
            f"FROM {db_schema}.npi_address AS a",
            "'nppes'::varchar AS address_source",
            "WHERE a.npi IS NOT NULL",
            "a",
            npi_address_ranges,
        ),
        (
            f"FROM {db_schema}.mrf_address AS a",
            "'mrf'::varchar AS address_source",
            "WHERE a.npi IS NOT NULL",
            "a",
            mrf_address_ranges,
        ),
        (
            f"FROM {db_schema}.{doctors_table} AS d",
            "'cms_doctors'::varchar AS address_source",
            "WHERE d.npi IS NOT NULL",
            "d",
            doctor_address_ranges,
        ),
        (
            f"FROM {db_schema}.provider_enrollment_ffs AS f",
            "'provider_enrollment_ffs'::varchar AS address_source",
            "WHERE f.npi IS NOT NULL",
            "f",
            enrollment_ranges,
        ),
        (
            f"FROM {db_schema}.provider_enrollment_ffs_address AS fa",
            "'provider_enrollment_ffs_address'::varchar AS address_source",
            "WHERE f.npi IS NOT NULL",
            "f",
            enrollment_ranges,
        ),
        (
            f"FROM {db_schema}.cms_npd_address AS c",
            "'cms_npd'::varchar AS address_source",
            "WHERE c.npi IS NOT NULL",
            "c",
            cms_npd_ranges or [],
        ),
    ]


def _narrow_prefiltered_group_range(select_sql: str, low: int, high: int) -> str:
    """Push shard NPI bounds into fallback affected_npi group subqueries."""
    group_marker = "WHERE entity_npi IS NOT NULL"
    if group_marker not in select_sql:
        return select_sql
    return select_sql.replace(
        group_marker,
        f"{group_marker}\n                      AND entity_npi >= {low}\n                      AND entity_npi < {high}",
        1,
    )


def expand_source_shards(
    select_sql: str,
    shard_specs: list[tuple[str, str, str, str, list[tuple[int, int]]]],
    overlay_ranges: list[tuple[int, int]] | None = None,
) -> list[str]:
    """Expand one eligible source query into its bounded NPI ranges."""
    if (
        overlay_ranges
        and "FROM current_overlay AS overlay" in select_sql
        and "'provider_directory_fhir'::varchar AS address_source" in select_sql
    ):
        return partial_projection.expand_overlay_shards(select_sql, overlay_ranges)
    for table_marker, source_marker, where_marker, alias, ranges in shard_specs:
        if table_marker not in select_sql or source_marker not in select_sql:
            continue
        if not ranges or where_marker not in select_sql:
            return [select_sql]
        return [
            _narrow_prefiltered_group_range(
                select_sql.replace(
                    where_marker,
                    f"{where_marker}\n               AND {alias}.npi >= {low}\n               AND {alias}.npi < {high}",
                    1,
                ),
                low,
                high,
            )
            for low, high in ranges
        ]
    return [select_sql]


async def _partial_source_shards(
    native,
    db_schema: str,
    source_selects: list[str],
    available_relation_map: dict[str, bool],
    *,
    source_table_shards: int,
    affected_group_table: str | None,
) -> list[str]:
    """Shard partial-refresh source queries across the affected NPI range."""
    if not affected_group_table:
        return source_selects
    partial_ranges = await native._npi_table_ranges(
        db_schema,
        affected_group_table,
        source_table_shards,
        column_name="entity_npi",
        use_override=False,
    )
    if not partial_ranges:
        return source_selects
    has_overlay_shard_support = partial_projection.is_cached_source_sql("\n".join(source_selects)) or (
        available_relation_map.get("provider_directory_address_overlay", False)
        and await partial_projection._has_npi_index(native, db_schema)
    )
    return native._shard_source_selects(
        db_schema,
        source_selects,
        npi_address_ranges=partial_ranges,
        mrf_address_ranges=partial_ranges,
        doctor_clinician_address_ranges=partial_ranges,
        provider_enrollment_ffs_ranges=partial_ranges,
        cms_npd_address_ranges=partial_ranges,
        provider_directory_overlay_ranges=partial_ranges if has_overlay_shard_support else [],
    )


async def _optional_npi_ranges(
    native,
    db_schema: str,
    table_name: str,
    source_table_shards: int,
    *,
    is_enabled: bool,
) -> list[tuple[int, int]]:
    """Compute NPI shard bounds only when the underlying source relation is available."""
    if not is_enabled:
        return []
    ranges = await native._npi_table_ranges(db_schema, table_name, source_table_shards)
    if source_table_shards < 3 or not ranges or not ranges[0][0] < _ISSUED_NPI_END < ranges[-1][1]:
        return ranges
    # A stray value above the issued range would leave most equal-width shards empty; one tail shard still loads it.
    issued = native._integer_ranges(ranges[0][0], _ISSUED_NPI_END - 1, source_table_shards - 1)
    return [*issued, (_ISSUED_NPI_END, ranges[-1][1])]


def _ctid_block_ranges(pages: int, shards: int) -> list[tuple[int, int | None]]:
    if pages <= 0 or shards <= 1:
        return []
    effective_shards = min(shards, pages)
    if effective_shards <= 1:
        return []
    step = pages // effective_shards
    remainder = pages % effective_shards
    ranges: list[tuple[int, int | None]] = []
    start = 0
    for idx in range(effective_shards):
        width = step + (1 if idx < remainder else 0)
        end = None if idx == effective_shards - 1 else start + width
        ranges.append((start, end))
        start += width
    return ranges


async def _overlay_leaf_ctid_plans_with_bounds(
    native,
    db_schema: str,
    table_name: str,
    shards: int,
) -> list[tuple[int | None, str | None, str | None, list[tuple[int, int | None]]]]:
    """Return disjoint (leaf_oid, partition_constraint, bound_expr, block_ranges) plans largest-first."""
    from db.plan_release_storage import storage_relation

    if shards <= 1:
        return []
    resolved_table = native.candidate_preparation.table_name(table_name)
    rel_ref = storage_relation(db_schema, resolved_table)
    size_record = await native.preparation_admission.read_first(
        native.db,
        "SELECT c.relkind::text AS relkind, "
        "(pg_relation_size(c.oid) / current_setting('block_size')::bigint)::bigint AS pages "
        "FROM pg_catalog.pg_class AS c WHERE c.oid = to_regclass(:rel)",
        rel=rel_ref,
    )
    if not size_record:
        return []
    relkind = size_record._mapping.get("relkind")
    if relkind == "p":
        leaf_records = await native.preparation_admission.read_all(
            native.db,
            "SELECT pt.relid::bigint AS leaf_oid, "
            "(pg_relation_size(pt.relid) / current_setting('block_size')::bigint)::bigint AS pages, "
            "pg_catalog.pg_get_partition_constraintdef(pt.relid) AS partition_constraint, "
            "pg_catalog.pg_get_expr(lc.relpartbound, lc.oid) AS bound_expr "
            "FROM pg_catalog.pg_partition_tree(to_regclass(:rel)) AS pt "
            "JOIN pg_catalog.pg_class AS lc ON lc.oid = pt.relid "
            "WHERE pt.isleaf AND lc.relkind = 'r' ORDER BY pages DESC, pt.relid",
            rel=rel_ref,
        )
        total_pages = sum(int(rec[1] or 0) for rec in leaf_records)
        if total_pages <= 0:
            return []
        plans: list[tuple[int | None, str | None, str | None, list[tuple[int, int | None]]]] = []
        for rec in leaf_records:
            leaf_oid = int(rec[0])
            leaf_pages = int(rec[1] or 0)
            if leaf_pages <= 0:
                continue
            leaf_constraint = str(rec[2]).strip() if len(rec) > 2 and rec[2] else None
            bound_expr = str(rec[3]).strip() if len(rec) > 3 and rec[3] else None
            proportional = max(1, round(shards * leaf_pages / total_pages))
            leaf_shards = overlay_scope_fast.bounded_overlay_leaf_shards(leaf_pages, proportional)
            plans.append((leaf_oid, leaf_constraint, bound_expr, _ctid_block_ranges(leaf_pages, leaf_shards)))
        return plans
    pages = int(size_record._mapping.get("pages") or 0)
    effective_shards = overlay_scope_fast.bounded_overlay_leaf_shards(pages, shards)
    ranges = _ctid_block_ranges(pages, effective_shards)
    return [(None, None, None, ranges)] if ranges else []


async def _overlay_leaf_ctid_plans(
    native,
    db_schema: str,
    table_name: str,
    shards: int,
) -> list[tuple[int | None, str | None, list[tuple[int, int | None]]]]:
    """Return disjoint (leaf_oid, partition_constraint, block_ranges) plans for heap or partitioned overlays."""
    plans = await _overlay_leaf_ctid_plans_with_bounds(native, db_schema, table_name, shards)
    return [(leaf_oid, leaf_constraint, ranges) for leaf_oid, leaf_constraint, _bound, ranges in plans]


async def _overlay_ctid_ranges(
    native,
    db_schema: str,
    table_name: str,
    shards: int,
) -> list[tuple[int, int | None]]:
    """Partition a heap into disjoint block ranges via pg_relation_size (AccessShareLock only)."""
    plans = await _overlay_leaf_ctid_plans(native, db_schema, table_name, shards)
    if len(plans) == 1 and plans[0][0] is None:
        return plans[0][2]
    return []


def _leaf_overlay_select_sql(
    native,
    db_schema: str,
    select_sql: str,
    available_relation_map: dict[str, bool],
    *,
    active_scope: tuple | None,
    bound_expr: str | None,
    compact_by_schema: dict[str, overlay_scope_fast.CompactEditionMembership],
) -> str | None:
    """Return a leaf-pruned compact overlay query, or None when the partition has no active sources."""
    if not active_scope:
        return select_sql
    pruned_scope = overlay_scope_fast.filter_scope_for_partition_bound(active_scope, bound_expr)
    if pruned_scope is not None and not pruned_scope:
        return None
    if pruned_scope is None and not compact_by_schema:
        return select_sql
    return native.candidate_preparation.scoped_full_overlay_source_sql(
        native,
        db_schema,
        available_relation_map,
        pruned_scope if pruned_scope is not None else active_scope,
        has_member_record_ids=bool(
            available_relation_map.get("provider_directory_address_overlay.member_record_ids", True)
        ),
        has_telehealth_only=bool(
            available_relation_map.get("provider_directory_address_overlay.is_telehealth_only", True)
        ),
        compact_by_schema=compact_by_schema or None,
    )


async def _expand_ctid_overlay_selects(
    native,
    db_schema: str,
    source_selects: list[str],
    available_relation_map: dict[str, bool],
    source_table_shards: int,
) -> tuple[list[str], bool]:
    """Expand scoped full-refresh overlay queries into pruned, compact-edition Tid Range Scan shards."""
    ctid_marker = native.candidate_preparation.FULL_OVERLAY_CTID_MARKER
    if not any(ctid_marker in select_sql for select_sql in source_selects):
        return source_selects, False
    if not available_relation_map.get("provider_directory_address_overlay", False):
        return source_selects, True
    active_scope = native.candidate_preparation.active_overlay_scope()
    if active_scope:
        leaf_plans = await _overlay_leaf_ctid_plans_with_bounds(
            native, db_schema, "provider_directory_address_overlay", source_table_shards
        )
    else:
        leaf_plans = [
            (leaf_oid, leaf_constraint, None, ctid_ranges)
            for leaf_oid, leaf_constraint, ctid_ranges in await _overlay_leaf_ctid_plans(
                native, db_schema, "provider_directory_address_overlay", source_table_shards
            )
        ]
    if not leaf_plans:
        return source_selects, True
    compact_by_schema = (
        await overlay_scope_fast.resolve_compact_membership_by_schema(native.db, db_schema, active_scope)
        if active_scope
        else {}
    )
    expanded_selects: list[str] = []
    for select_sql in source_selects:
        if ctid_marker not in select_sql or select_sql.count(ctid_marker) != 1:
            expanded_selects.append(select_sql)
            continue
        for leaf_oid, leaf_constraint, bound_expr, ctid_ranges in leaf_plans:
            leaf_sql = _leaf_overlay_select_sql(
                native,
                db_schema,
                select_sql,
                available_relation_map,
                active_scope=active_scope,
                bound_expr=bound_expr,
                compact_by_schema=compact_by_schema,
            )
            if leaf_sql is None:
                continue
            expanded_selects.extend(
                partial_projection.expand_overlay_ctid_shards(
                    leaf_sql, ctid_ranges, leaf_oid=leaf_oid, partition_constraint=leaf_constraint
                )
            )
    return expanded_selects, True


async def _full_source_shards(
    native,
    db_schema: str,
    source_selects: list[str],
    available_relation_map: dict[str, bool],
    *,
    source_table_shards: int,
) -> list[str]:
    """Shard full-refresh NPI-backed source queries across each table's NPI bounds or overlay ctid ranges."""
    expanded_selects, uses_ctid_overlay = await _expand_ctid_overlay_selects(
        native, db_schema, source_selects, available_relation_map, source_table_shards
    )
    has_overlay_index = (
        not uses_ctid_overlay
        and available_relation_map.get("provider_directory_address_overlay", False)
        and await partial_projection._has_npi_index(native, db_schema)
    )
    range_tables = (
        ("npi_address", available_relation_map.get("npi_address", False)),
        ("mrf_address", available_relation_map.get("mrf_address", False)),
        ("doctor_clinician_address", available_relation_map.get("doctor_clinician_address", False)),
        ("provider_enrollment_ffs", available_relation_map.get("provider_enrollment_ffs", False)),
        ("cms_npd_address", available_relation_map.get("cms_npd_address", False)),
        ("provider_directory_address_overlay", has_overlay_index),
    )
    ranges_by_table = {
        table_name: await _optional_npi_ranges(native, db_schema, table_name, source_table_shards, is_enabled=enabled)
        for table_name, enabled in range_tables
    }
    return native._shard_source_selects(
        db_schema,
        expanded_selects,
        npi_address_ranges=ranges_by_table["npi_address"],
        mrf_address_ranges=ranges_by_table["mrf_address"],
        doctor_clinician_address_ranges=ranges_by_table["doctor_clinician_address"],
        provider_enrollment_ffs_ranges=ranges_by_table["provider_enrollment_ffs"],
        cms_npd_address_ranges=ranges_by_table["cms_npd_address"],
        provider_directory_overlay_ranges=ranges_by_table["provider_directory_address_overlay"],
    )


async def maybe_shard_source_selects(
    native,
    db_schema: str,
    source_selects: list[str],
    available_relation_map: dict[str, bool],
    *,
    source_table_shards: int,
    test_limit_per_source: int | None,
    partial_source_refresh: bool,
    affected_group_table: str | None,
) -> list[str]:
    """Shard NPI-backed source queries for both full and partial Provider Directory builds."""
    if source_table_shards <= 1 or test_limit_per_source:
        return source_selects
    if partial_source_refresh:
        return await _partial_source_shards(
            native,
            db_schema,
            source_selects,
            available_relation_map,
            source_table_shards=source_table_shards,
            affected_group_table=affected_group_table,
        )
    return await _full_source_shards(
        native,
        db_schema,
        source_selects,
        available_relation_map,
        source_table_shards=source_table_shards,
    )
