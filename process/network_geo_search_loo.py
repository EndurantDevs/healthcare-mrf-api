# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Leave-one-payer-out (LOO) per-network address confidence scoring for network_geo_search."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from process.network_compact_layout import CompactAddressRelation, CompactNetworkLayout, compact_identifier
from process.network_phase_transactions import with_build_settings


def _qualified(relation: CompactAddressRelation) -> str:
    return compact_identifier(relation.schema_name) + "." + compact_identifier(relation.table_name)


def score_address_rows(layout: CompactNetworkLayout) -> str:
    """Prefer a custom office's fitted weights. Legacy offices retain their base credit lookup."""
    from process.network_compact_layout import with_optional_address_columns

    base = _qualified(layout.base)
    if layout.custom is None:
        return f"ONLY {base}"
    columns = (
        "location_key",
        "npi",
        "inferred_npi",
        "type",
        "address_source_mask",
        "global_logit",
        "building_key",
        "distinct_payer_count",
        "payer_positive_logits",
    )
    fields = ",".join(columns)
    base_rows = with_optional_address_columns(f"SELECT {fields} FROM ONLY {base}", columns)
    custom_rows = with_optional_address_columns(
        f"SELECT {fields} FROM ONLY {_qualified(layout.custom)} WHERE payer_positive_logits IS NOT NULL", columns
    )
    return f"""(WITH weighted_custom AS NOT MATERIALIZED ({custom_rows})
        SELECT * FROM weighted_custom
        UNION ALL SELECT b.* FROM ({base_rows}) b
        WHERE NOT EXISTS(SELECT FROM weighted_custom c WHERE c.location_key=b.location_key))"""


def _sql_text_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _loo_score_expr(credit_alias: str = "c") -> str:
    return (
        "FLOOR(100.0 / (1.0 + exp(-GREATEST(-15.0, LEAST(15.0, "
        f"a.global_logit - {credit_alias}.pos_logit "
        "- CASE WHEN COALESCE(a.distinct_payer_count, 0) <= 1 "
        "AND (COALESCE(a.address_source_mask, 0) & 4) = 0 "
        "AND NOT (LOWER(COALESCE(a.type, '')) = 'primary' "
        "AND (COALESCE(a.address_source_mask, 0) & 1) <> 0) "
        "THEN 1.50 ELSE 0.0 END)))) + 0.5)::int"
    )


def _loo_lateral_subquery_sql(credit_table: str | None, *, has_inline_logits: bool = False) -> str:
    loo_score_sql = _loo_score_expr("c")
    arms = []
    if has_inline_logits:
        arms.append("SELECT key AS parent_key, value::real AS pos_logit FROM jsonb_each_text(a.payer_positive_logits)")
    if credit_table:
        legacy_only = " AND a.payer_positive_logits IS NULL" if has_inline_logits else ""
        arms.append(
            f"SELECT parent_key, pos_logit FROM {credit_table} legacy "
            "WHERE legacy.npi = COALESCE(a.npi, a.inferred_npi) AND legacy.building_key = a.building_key" + legacy_only
        )
    credit_rows_sql = " UNION ALL ".join(arms)
    return f"""(
        WITH matched AS MATERIALIZED (
            SELECT
                pn.net_ids,
                LEAST(100, GREATEST(0,
                    CASE
                        WHEN LOWER(COALESCE(g.address_precision, '')) = 'unknown' THEN 0
                        WHEN LOWER(COALESCE(g.address_precision, '')) = 'city_zip' THEN LEAST(10, {loo_score_sql})
                        ELSE {loo_score_sql}
                    END
                ))::smallint AS loo_score
              FROM ({credit_rows_sql}) AS c
              JOIN parent_nets AS pn ON pn.parent_key = c.parent_key
             WHERE g.canonical_network_ids && pn.net_ids
        )
        SELECT
            array_agg(sc.score ORDER BY u.ord) AS scores,
            MAX(sc.score)::smallint AS max_score
          FROM unnest(g.canonical_network_ids) WITH ORDINALITY AS u(network_id, ord)
          CROSS JOIN LATERAL (
            SELECT COALESCE(
                (SELECT m.loo_score FROM matched AS m WHERE u.network_id = ANY(m.net_ids) LIMIT 1),
                LEAST(100, GREATEST(0, COALESCE(g.confidence_score, 0)::int))::smallint
            ) AS score
          ) AS sc
         WHERE EXISTS (SELECT 1 FROM matched)
    )"""


def _parent_nets_cte_and_all_ids(networks_by_parent: Mapping[str, Sequence[int]]) -> tuple[str, str]:
    parent_rows: list[str] = []
    all_ids: list[int] = []
    for parent_key in sorted(networks_by_parent):
        ids = sorted({int(nid) for nid in networks_by_parent[parent_key]})
        if not ids:
            continue
        all_ids.extend(ids)
        id_list = ",".join(str(nid) for nid in ids)
        parent_rows.append(f"({_sql_text_literal(parent_key)}::text, ARRAY[{id_list}]::integer[])")
    all_ids_sorted = ",".join(str(nid) for nid in sorted(set(all_ids)))
    return ", ".join(parent_rows), f"ARRAY[{all_ids_sorted}]::integer[]"


def network_loo_scores_update_sql(
    qualified_table: str,
    base_address_table: str,
    credit_table: str | None,
    network_parent_map_cte: str,
    *,
    has_inline_logits: bool = False,
    address_rows: str | None = None,
) -> str:
    """Apply exact O(1) per-network leave-one-payer-out scores from persisted credits.

    For each ``network_id`` in ``canonical_network_ids`` whose corporate parent has a
    persisted ``pos_logit`` in ``npi_building_payer_credit``, subtracts that parent's
    positive vote (plus ``-1.50`` when removing it leaves zero corroboration/anchors)
    so no payer corroborates its own directory listings.
    """
    lateral_sql = _loo_lateral_subquery_sql(credit_table, has_inline_logits=has_inline_logits)
    return f"""
    WITH {network_parent_map_cte},
    parent_nets AS MATERIALIZED (
        SELECT parent_key, array_agg(DISTINCT network_id ORDER BY network_id) AS net_ids
          FROM network_parent_map
         GROUP BY parent_key
    ),
    all_mapped AS MATERIALIZED (
        SELECT array_agg(DISTINCT network_id ORDER BY network_id) AS all_ids
          FROM network_parent_map
    ),
    per_row AS (
        SELECT g.location_key, loo.scores, loo.max_score
          FROM {qualified_table} AS g
          CROSS JOIN all_mapped AS am
          JOIN {address_rows or f"ONLY {base_address_table}"} AS a ON a.location_key = g.location_key
          CROSS JOIN LATERAL {lateral_sql} AS loo
         WHERE g.canonical_network_ids && am.all_ids
           AND a.global_logit IS NOT NULL
           AND a.building_key IS NOT NULL
    )
    UPDATE {qualified_table} AS g
       SET network_scores = p.scores,
           max_network_score = p.max_score
      FROM per_row AS p
     WHERE g.location_key = p.location_key;
    """


def network_loo_geo_insert_sql(
    target_table: str,
    staged_table: str,
    base_address_table: str,
    credit_table: str | None,
    columns: Sequence[str],
    networks_by_parent: Mapping[str, Sequence[int]],
    *,
    has_inline_logits: bool = False,
    address_rows: str | None = None,
) -> str:
    """Build GeoHash-ordered INSERT into ``network_geo_search`` with inline LOO scores.

    Computes ``network_scores`` and ``max_network_score`` per row during the single
    ordered copy from the unlogged staging table, avoiding both a multi-billion-row
    global unnest/sort and a full-table post-copy ``UPDATE`` rewrite.
    """
    parent_values_sql, all_ids_sql = _parent_nets_cte_and_all_ids(networks_by_parent)
    lateral_sql = _loo_lateral_subquery_sql(credit_table, has_inline_logits=has_inline_logits)
    col_list = ",".join(compact_identifier(col) for col in columns)
    select_exprs: list[str] = []
    for col in columns:
        ident = compact_identifier(col)
        if col == "max_network_score":
            select_exprs.append("COALESCE(loo.max_score, g.max_network_score) AS max_network_score")
        elif col == "network_scores":
            select_exprs.append("COALESCE(loo.scores, g.network_scores) AS network_scores")
        else:
            select_exprs.append(f"g.{ident}")
    select_list = ",\n        ".join(select_exprs)
    return f"""
    WITH parent_nets(parent_key, net_ids) AS (
        VALUES {parent_values_sql}
    )
    INSERT INTO {target_table} ({col_list})
    SELECT
        {select_list}
      FROM {staged_table} AS g
      LEFT JOIN {address_rows or f"ONLY {base_address_table}"} AS a
        ON a.location_key = g.location_key
       AND a.global_logit IS NOT NULL
       AND a.building_key IS NOT NULL
       AND g.canonical_network_ids && {all_ids_sql}
      LEFT JOIN LATERAL {lateral_sql} AS loo ON a.location_key IS NOT NULL
     ORDER BY public.ST_GeoHash(g.geo::public.geometry), g.location_key
    """


def _unique_schemas(*names: str | None) -> tuple[str, ...]:
    unique_schema_names: list[str] = []
    for name in names:
        if name and name not in unique_schema_names:
            unique_schema_names.append(name)
    return tuple(unique_schema_names)


async def _resolve_selectable_relation(connection, schemas: Sequence[str], table_name: str) -> str | None:
    for schema_name in schemas:
        can_read = bool(
            await connection.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1
                      FROM pg_catalog.pg_namespace AS n
                      JOIN pg_catalog.pg_class AS c ON c.relnamespace = n.oid
                     WHERE n.nspname = $1::text
                       AND c.relname = $2::text
                       AND has_schema_privilege(current_user, n.oid, 'USAGE')
                       AND has_table_privilege(current_user, c.oid, 'SELECT')
                )
                """,
                schema_name,
                table_name,
            )
        )
        if can_read:
            return f"{compact_identifier(schema_name)}.{compact_identifier(table_name)}"
    return None


async def _load_network_parent_map(connection, binding_table: str, source_table: str) -> dict[int, str]:
    from process.address_corroboration_scoring import normalize_payer_parent_key

    rows = await connection.fetch(
        f"""
        SELECT DISTINCT ON (b.network_id)
            b.network_id,
            b.source_id,
            s.org_name,
            s.api_base
          FROM {binding_table} AS b
          LEFT JOIN {source_table} AS s ON s.source_id = b.source_id
         WHERE NOT COALESCE(b.archived, false)
           AND b.network_id IS NOT NULL
         ORDER BY b.network_id, b.created_at DESC NULLS LAST, b.source_id
        """
    )
    parent_by_network: dict[int, str] = {}
    for row in rows:
        parent_key = normalize_payer_parent_key(row["org_name"] or row["source_id"], row["api_base"], None)
        if parent_key:
            parent_by_network[int(row["network_id"])] = parent_key
    return parent_by_network


async def resolve_loo_score_inputs(
    connection,
    base_relation: CompactAddressRelation,
    *,
    custom_relation: CompactAddressRelation | None = None,
    control_schema: str | None = None,
) -> tuple[str | None, dict[str, tuple[int, ...]], bool] | None:
    """Resolve selectable credit and binding inputs for inline LOO scoring."""
    relations = [_qualified(heap) for heap in (base_relation, custom_relation) if heap is not None]
    shape = await connection.fetchrow(
        """SELECT bool_or(has_scores) AS scored, bool_or(has_logits) AS inline
           FROM (
             SELECT count(*) FILTER (WHERE attname IN ('global_logit', 'building_key'))=2 AS has_scores,
                    bool_or(attname='payer_positive_logits' AND atttypid='jsonb'::regtype) AS has_logits
             FROM pg_attribute WHERE attrelid IN (SELECT to_regclass(name) FROM unnest($1::text[]) AS names(name))
               AND attnum>0 AND NOT attisdropped GROUP BY attrelid
           ) heaps""",
        relations,
    )
    if not shape["scored"]:
        return None
    has_inline_logits = shape["inline"]
    base_candidates = _unique_schemas(base_relation.schema_name, "mrf")
    binding_candidates = _unique_schemas(control_schema, "registry", base_relation.schema_name)
    credit_table = await _resolve_selectable_relation(connection, base_candidates, "npi_building_payer_credit")
    source_table = await _resolve_selectable_relation(connection, base_candidates, "provider_directory_source")
    binding_table = await _resolve_selectable_relation(connection, binding_candidates, "registry_network_binding")
    if not (source_table and binding_table and (has_inline_logits or credit_table)):
        return None
    if not has_inline_logits and not await connection.fetchval(f"SELECT EXISTS (SELECT 1 FROM {credit_table})"):
        return None
    parent_by_network = await _load_network_parent_map(connection, binding_table, source_table)
    if not parent_by_network:
        return None
    network_ids_by_parent: dict[str, list[int]] = {}
    for network_id, parent_key in parent_by_network.items():
        network_ids_by_parent.setdefault(parent_key, []).append(network_id)
    networks_by_parent = {
        parent_key: tuple(sorted(set(ids))) for parent_key, ids in sorted(network_ids_by_parent.items()) if ids
    }
    return (credit_table, networks_by_parent, has_inline_logits) if networks_by_parent else None


async def copy_geo_search_with_loo_scores(
    connection,
    target_table: str,
    staged_table: str,
    layout: CompactNetworkLayout,
    *,
    control_schema: str | None = None,
) -> str:
    """Copy staged geo-search rows in GeoHash order, computing LOO scores inline when available."""
    loo_credit_plan = await resolve_loo_score_inputs(
        connection, layout.base, custom_relation=layout.custom, control_schema=control_schema
    )
    if loo_credit_plan is None:
        return await with_build_settings(
            connection,
            f"INSERT INTO {target_table} SELECT * FROM {staged_table} "
            "ORDER BY public.ST_GeoHash(geo::public.geometry),location_key",
            extra_settings=(("work_mem", "2GB"),),
        )
    credit_table, networks_by_parent, has_inline_logits = loo_credit_plan
    attribute_rows = await connection.fetch(
        """
        SELECT attname
          FROM pg_attribute
         WHERE attrelid = to_regclass($1::text)
           AND attnum > 0
           AND NOT attisdropped
         ORDER BY attnum
        """,
        staged_table,
    )
    staged_columns = tuple(str(attribute_row["attname"]) for attribute_row in attribute_rows)
    insert_sql = network_loo_geo_insert_sql(
        target_table,
        staged_table,
        _qualified(layout.base),
        credit_table,
        staged_columns,
        networks_by_parent,
        has_inline_logits=has_inline_logits,
        address_rows=score_address_rows(layout),
    )
    return await with_build_settings(connection, insert_sql, extra_settings=(("work_mem", "2GB"),))
