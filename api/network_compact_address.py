# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Build identical raw and typed address reads from verified compact coordinates."""

import re

from sqlalchemy import String, bindparam, column, text
from sqlalchemy.dialects.postgresql import ARRAY, INTEGER
from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg

from db.models import EntityAddressUnified
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactNetworkLayout,
    compact_identifier,
    with_optional_address_columns,
)


def _relation(relation):
    return compact_identifier(relation.schema_name) + "." + compact_identifier(relation.table_name)


def compact_address_parameters(layout):
    """Return reserved physical-artifact binds for the trusted request integration."""
    if type(layout) is not CompactNetworkLayout:
        raise ValueError("Verified compact layout is required")
    return {f"_compact_artifact_{index}": artifact.candidate_id for index, artifact in enumerate(layout.artifacts)}


def compact_address_read_relations(layout):
    """List only physical relations rendered by the actual address query."""
    if type(layout) is not CompactNetworkLayout:
        raise ValueError("Verified compact layout is required")
    relations = [layout.base]
    if layout.custom is not None:
        relations.append(layout.custom)
    if layout.artifacts:
        relations.append(layout.ref_map)
        relations.extend(
            CompactAddressRelation(artifact.schema_name, layout.edge_table_name) for artifact in layout.artifacts
        )
    return tuple(relations)


def _v2_membership_arm(layout, index, ref_map, artifact_filter, selector, dict_table, *, selected, location_lookup):
    if selected and location_lookup:
        if layout.has_dict_network_ids:
            return f"""SELECT dict_row.location_key FROM ONLY {dict_table} dict_row
                    WHERE dict_row.location_key=office.location_key
                      AND dict_row.network_ids && CAST(:_canonical_network_ids AS integer[])
                      AND CAST(:_compact_artifact_{index} AS uuid) IS NOT NULL"""
        return f"""SELECT dict_row.location_key FROM ONLY {dict_table} dict_row
                    WHERE dict_row.location_key=office.location_key AND EXISTS(
                        SELECT 1 FROM ONLY {ref_map} ref
                        WHERE {artifact_filter} {selector}
                        AND ref.office_bucket=(get_byte(sha256(convert_to(office.location_key,'UTF8')),0)&63)
                        AND dict_row.office_id=ANY(ref.office_ids)
                    )"""
    if selected:
        return f"""SELECT dict_row.location_key FROM ONLY {ref_map} ref
                    CROSS JOIN LATERAL unnest(ref.office_ids) AS o(office_id)
                    JOIN ONLY {dict_table} dict_row ON dict_row.office_id=o.office_id
                    WHERE {artifact_filter} {selector}"""
    if layout.has_dict_network_ids:
        return f"""SELECT n.network_id FROM ONLY {dict_table} dict_row
                    CROSS JOIN LATERAL unnest(dict_row.network_ids) AS n(network_id)
                    WHERE dict_row.location_key=office.location_key
                      AND CAST(:_compact_artifact_{index} AS uuid) IS NOT NULL"""
    return f"""SELECT ref.network_id FROM ONLY {dict_table} dict_row
                    JOIN ONLY {ref_map} ref
                      ON {artifact_filter}
                     AND ref.office_bucket=(get_byte(sha256(convert_to(dict_row.location_key,'UTF8')),0)&63)
                     AND dict_row.office_id=ANY(ref.office_ids)
                    WHERE dict_row.location_key=office.location_key"""


def _membership_arms(layout, *, selected, location_lookup=False):
    arms = []
    ref_map = _relation(layout.ref_map)
    selector = "AND ref.network_id=ANY(CAST(:_canonical_network_ids AS integer[]))" if selected else ""
    for index, artifact in enumerate(layout.artifacts):
        artifact_filter = f"ref.artifact_candidate_id=CAST(:_compact_artifact_{index} AS uuid)"
        if layout.slice_contract_version == 2:
            dict_table = compact_identifier(artifact.schema_name) + ".network_office_dict"
            arms.append(
                _v2_membership_arm(
                    layout,
                    index,
                    ref_map,
                    artifact_filter,
                    selector,
                    dict_table,
                    selected=selected,
                    location_lookup=location_lookup,
                )
            )
            continue
        edge = compact_identifier(artifact.schema_name) + ".network_office_edge"
        if selected and location_lookup:
            # Probe the location index once with all selected slices in its bucket.
            arms.append(f"""SELECT edge.location_key FROM ONLY {edge} edge
                WHERE edge.location_key=office.location_key AND edge.slice_id=ANY(ARRAY(
                    SELECT ref.slice_id FROM ONLY {ref_map} ref
                    WHERE {artifact_filter} {selector}
                    AND ref.office_bucket=(get_byte(sha256(convert_to(office.location_key,'UTF8')),0)&63)
                ))""")
            continue
        projected = "edge.location_key" if selected else "ref.network_id"
        office = "" if selected else "AND edge.location_key=office.location_key"
        arms.append(f"""SELECT {projected} FROM ONLY {ref_map} ref JOIN ONLY {edge} edge
            ON edge.slice_id=ref.slice_id WHERE {artifact_filter} {office} {selector}""")
    memberships = " UNION ALL ".join(arms)
    if selected and location_lookup and memberships:
        # Keep membership probes inside each already-bounded office lookup.
        return "SELECT location_key FROM (" + memberships + ") bucket_members OFFSET 0"
    return memberships


def _v2_network_search_predicate(layout):
    ref_map = _relation(layout.ref_map)
    network_search = _relation(layout.network_search)
    presence = " UNION ALL ".join(
        f"SELECT 1 FROM ONLY {ref_map} ref "
        f"WHERE ref.artifact_candidate_id=CAST(:_compact_artifact_{index} AS uuid) "
        "AND ref.network_id=ANY(CAST(:_canonical_network_ids AS integer[])) "
        "AND cardinality(ref.office_ids)>0"
        for index, _artifact in enumerate(layout.artifacts)
    )
    artifact_binds = " AND ".join(
        f"CAST(:_compact_artifact_{index} AS uuid) IS NOT NULL" for index, _artifact in enumerate(layout.artifacts)
    )
    selected = (
        f"SELECT g.location_key FROM ONLY {network_search} g "
        "WHERE g.canonical_network_ids OPERATOR(public.&&) CAST(:_canonical_network_ids AS integer[]) "
        f"AND {artifact_binds}"
    )
    return f"EXISTS ({presence}) AND office.location_key IN ({selected})"


def _selected_office_predicate(layout, *, location_lookup):
    if (
        not location_lookup
        and layout.slice_contract_version == 2
        and layout.artifacts
        and layout.network_search is not None
    ):
        return _v2_network_search_predicate(layout)
    selected = _membership_arms(layout, selected=True, location_lookup=location_lookup)
    if not selected:
        return "FALSE"
    membership = f"office.location_key IN ({selected})"
    if location_lookup:
        # Keep the correlated probe after the office filters instead of flattening it into a join.
        return f"({membership}) IS TRUE"
    return f"EXISTS ({selected}) AND {membership}"


def _validate_address_selection(layout, network_ids, visible_membership_sql, location_lookup):
    compact_address_parameters(layout)
    if type(location_lookup) is not bool:
        raise ValueError("Compact location lookup must be boolean")
    if network_ids is not None and (
        type(network_ids) is not tuple
        or not 1 <= len(network_ids) <= 100
        or any(type(network_id) is not int or not 1 <= network_id <= 2147483647 for network_id in network_ids)
        or network_ids != tuple(sorted(set(network_ids)))
    ):
        raise ValueError("Compact network selector is invalid")
    if visible_membership_sql is not None and (
        type(visible_membership_sql) is not str or not visible_membership_sql.strip()
    ):
        raise ValueError("Trusted membership visibility predicate is invalid")


def _projection_column_names(columns):
    model_names = tuple(col.name for col in EntityAddressUnified.__table__.columns)
    if columns is None:
        return model_names
    if type(columns) is not tuple or not columns:
        raise ValueError("Compact address projection is invalid")
    allowed_names = {*model_names, "payer_positive_logits"}
    if any(type(name) is not str or name not in allowed_names for name in columns) or len(set(columns)) != len(columns):
        raise ValueError("Compact address projection is invalid")
    return columns


def _office_rows(layout, physical_columns):
    base_relation = _relation(layout.base)
    if layout.custom is None:
        return f"SELECT {physical_columns} FROM ONLY {base_relation} base WHERE row_origin<>'network_custom'"
    custom_relation = _relation(layout.custom)
    requested_columns = tuple(
        compact_identifier(col.strip().strip('"')) for col in physical_columns.split(",") if col.strip()
    )
    bare_names = {col.strip('"') for col in requested_columns}
    extra_columns = tuple(compact_identifier(name) for name in ("location_key", "row_origin") if name not in bare_names)
    inner_columns = ",".join((*requested_columns, *extra_columns))
    projected_columns = ",".join(f"_compact_office.{col}" for col in requested_columns)
    # Keep both UNION ALL arms filter-free so PostgreSQL pulls them up as direct Append base
    # relations and pushes parameterized JOIN, EXISTS, and partial-index predicates into both heaps.
    return (
        f"SELECT {projected_columns} FROM ("
        f"SELECT {inner_columns},TRUE AS _compact_is_base FROM ONLY {base_relation}"
        " UNION ALL "
        f"SELECT {inner_columns},FALSE AS _compact_is_base FROM ONLY {custom_relation}"
        ") _compact_office "
        "WHERE NOT _compact_office._compact_is_base OR ("
        "_compact_office.row_origin<>'network_custom' "
        f"AND NOT EXISTS(SELECT 1 FROM ONLY {custom_relation} custom "
        "WHERE custom.location_key=_compact_office.location_key))"
    )


def compact_selected_offices(layout, network_ids):
    """Read each selected office once for nationwide page discovery."""
    _validate_address_selection(layout, network_ids, None, False)
    selected = _membership_arms(layout, selected=True)
    if not selected:
        selected = "SELECT NULL::text AS location_key WHERE FALSE"
    keys = f"""selected_office_keys AS MATERIALIZED (SELECT DISTINCT location_key FROM ({selected}) selected),
        selected_membership_bound AS MATERIALIZED (
            SELECT COALESCE(SUM(ref.row_count),0) AS upper_bound FROM ONLY {_relation(layout.ref_map)} ref
            WHERE ref.network_id=ANY(CAST(:_canonical_network_ids AS integer[]))
        )"""
    columns = ",".join(
        compact_identifier(col.name)
        for col in EntityAddressUnified.__table__.columns
        if col.name != "canonical_network_ids"
    )
    base = with_optional_address_columns(_office_rows(layout, columns))
    offices = (
        "(SELECT office.* FROM selected_office_keys key CROSS JOIN LATERAL "
        f"(SELECT native.* FROM ({base}) native WHERE native.location_key=key.location_key OFFSET 0) office)"
    )
    return keys, offices


def compact_city_page(layout, network_ids, address_type, provider_probe="", *, exclude_telehealth_only=False):
    """Intersect selected offices and state before fetching each matching city's first providers."""
    modality_clause = " AND NOT COALESCE(c.is_telehealth_only, false)" if exclude_telehealth_only else ""
    search = compact_city_search_relation(layout, network_ids, exclude_telehealth_only=exclude_telehealth_only)
    if search is not None:
        # A provider-level probe filters in index order, so the page still stops at its limit.
        page = f"""SELECT DISTINCT coalesce(c.npi,c.inferred_npi) AS npi FROM {search} c {provider_probe}
          WHERE c.state_name=:state AND c.city_name=:city AND {address_type}{modality_clause}
          ORDER BY npi LIMIT :limit OFFSET :start"""
        return None, page, "FALSE"
    selected = _membership_arms(layout, selected=True) or "SELECT NULL::text AS location_key WHERE FALSE"
    offices = (
        with_optional_address_columns(
            _office_rows(layout, "location_key,npi,inferred_npi,state_name,type,is_telehealth_only"),
            ("is_telehealth_only",),
        )
        if exclude_telehealth_only
        else _office_rows(layout, "location_key,npi,inferred_npi,state_name,type")
    )
    cities = _office_rows(layout, "location_key,city_name")
    refs = _relation(layout.ref_map)
    # Cap nationwide key enumeration. The ordinary provider page handles larger selections.
    small_selection = "(SELECT total <= 500000 FROM selected_office_bound)"
    keys = f"""selected_office_bound AS MATERIALIZED (
      SELECT coalesce(sum(row_count),0) AS total FROM ONLY {refs}
      WHERE network_id=ANY(CAST(:_canonical_network_ids AS integer[]))
    ), selected_city_keys AS MATERIALIZED (
      SELECT DISTINCT location_key FROM ({selected}) keys WHERE {small_selection}
    ), selected_state_offices AS MATERIALIZED (
      SELECT c.location_key,coalesce(c.npi,c.inferred_npi) AS npi
      FROM selected_city_keys k JOIN ({offices}) c USING(location_key)
      WHERE c.state_name=:state AND {address_type}{modality_clause} ORDER BY npi
    )"""
    page = f"""SELECT DISTINCT ON (office.npi) office.npi FROM selected_state_offices office
      JOIN LATERAL (SELECT FROM ({cities}) address WHERE address.location_key=office.location_key
        AND address.city_name=:city LIMIT 1) city ON true
      ORDER BY office.npi LIMIT :limit OFFSET :start"""
    return keys, page, f"NOT {small_selection}"


# A larger selection costs more to read whole than the ordinary page plans do.
SEARCH_PAGE_MEMBERSHIPS = 1_000_000


def compact_network_search_page(layout, network_ids, clauses, taxonomy_join=""):
    """Read a small network selection once through its network id index, then filter and order providers."""
    _validate_address_selection(layout, network_ids, None, False)
    telehealth_col = ",is_telehealth_only" if any("is_telehealth_only" in clause for clause in clauses) else ""
    small_selection = f"(SELECT total <= {SEARCH_PAGE_MEMBERSHIPS} FROM selected_search_bound)"
    keys = f"""selected_search_bound AS MATERIALIZED (
      SELECT coalesce(sum(row_count),0) AS total FROM ONLY {_relation(layout.ref_map)}
      WHERE network_id=ANY(CAST(:_canonical_network_ids AS integer[]))
    ), selected_search_offices AS MATERIALIZED (
      SELECT npi,inferred_npi,state_name,type,taxonomy_array{telehealth_col} FROM ONLY {_relation(layout.network_search)}
      WHERE canonical_network_ids OPERATOR(public.&&) CAST(:_canonical_network_ids AS integer[])
        AND {small_selection}
    )"""
    page = f"""SELECT DISTINCT coalesce(c.npi,c.inferred_npi) AS npi FROM selected_search_offices c {taxonomy_join}
      WHERE {" AND ".join(clauses)} AND COALESCE(c.npi,c.inferred_npi) IS NOT NULL
      ORDER BY npi LIMIT :limit OFFSET :start"""
    return keys, page, f"NOT {small_selection}"


def compact_city_search_relation(layout, network_ids, *, exclude_telehealth_only=False):
    """Read the complete effective office projection for the pinned network selection."""
    _validate_address_selection(layout, network_ids, None, False)
    if layout.city_search is None or network_ids is None:
        return None
    if exclude_telehealth_only and not getattr(layout, "has_geo_search_telehealth_only", False):
        return None
    telehealth_col = ",is_telehealth_only" if exclude_telehealth_only else ""
    return (
        f"(SELECT npi,inferred_npi,state_name,city_name,type{telehealth_col} FROM ONLY {_relation(layout.city_search)} "
        "WHERE canonical_network_ids && CAST(:_canonical_network_ids AS integer[]))"
    )


def compact_network_count_relation(layout, network_ids, *, exclude_telehealth_only=False):
    """Read the complete effective office projection for compact network count queries."""
    _validate_address_selection(layout, network_ids, None, False)
    if layout.network_search is None or network_ids is None:
        return None
    if exclude_telehealth_only and not getattr(layout, "has_geo_search_telehealth_only", False):
        return None
    telehealth_col = ",is_telehealth_only" if exclude_telehealth_only else ""
    return (
        f"(SELECT npi,inferred_npi,state_name,city_name,type,taxonomy_array{telehealth_col} "
        f"FROM ONLY {_relation(layout.network_search)} "
        "WHERE canonical_network_ids OPERATOR(public.&&) CAST(:_canonical_network_ids AS integer[]))"
    )


def compact_network_stats_count_sql(
    layout, network_ids, *, state=None, taxonomy_code_placeholder=None, primary_only=False
):
    """Read exact single-network provider counts from precomputed network_stats tables."""
    _validate_address_selection(layout, network_ids, None, False)
    stats_schema = getattr(layout, "network_stats_schema", None)
    if stats_schema is None or network_ids is None or len(network_ids) != 1:
        return None
    ns = compact_identifier(stats_schema)
    if taxonomy_code_placeholder is None:
        if state is None:
            return (
                f"SELECT COALESCE((SELECT office_npi_count FROM ONLY {ns}.network_stats_summary "
                "WHERE network_id = :_stats_network_id), 0)::bigint"
            )
        return (
            f"SELECT COALESCE((SELECT office_npi_count FROM ONLY {ns}.network_stats_state "
            "WHERE network_id = :_stats_network_id AND state_code = :state), 0)::bigint"
        )
    count_column = "primary_office_npi_count" if primary_only else "office_npi_count"
    if state is None:
        return (
            f"SELECT COALESCE((SELECT s.{count_column} FROM ONLY {ns}.network_stats_specialty_dim d "
            f"JOIN ONLY {ns}.network_stats_specialty s USING (specialty_id) "
            f"WHERE d.specialty_kind = 'taxonomy' AND d.specialty_key = {taxonomy_code_placeholder} "
            "AND s.network_id = :_stats_network_id), 0)::bigint"
        )
    return (
        f"SELECT COALESCE((SELECT s.{count_column} FROM ONLY {ns}.network_stats_specialty_dim d "
        f"JOIN ONLY {ns}.network_stats_state_specialty s USING (specialty_id) "
        f"WHERE d.specialty_kind = 'taxonomy' AND d.specialty_key = {taxonomy_code_placeholder} "
        "AND s.network_id = :_stats_network_id AND s.state_code = :state), 0)::bigint"
    )


def _prefix_office_membership(layout):
    if layout.has_dict_network_ids:
        return _selected_office_predicate(layout, location_lookup=True)
    if layout.geo_search is not None and layout.artifacts:
        return (
            f"EXISTS (SELECT FROM ONLY {_relation(layout.geo_search)} projected "
            "WHERE projected.location_key=office.location_key "
            "AND projected.canonical_network_ids OPERATOR(public.&&) CAST(:_canonical_network_ids AS integer[]) "
            "OFFSET 0)"
        )
    return _selected_office_predicate(layout, location_lookup=True)


def compact_npi_page(layout, network_ids, address_type, full_page, *, gate=None, exclude_telehealth_only=False):
    """Fill a small page from the indexed office prefix, or run the full selection."""
    _validate_address_selection(layout, network_ids, None, True)
    offices = (
        with_optional_address_columns(
            _office_rows(layout, "location_key,npi,inferred_npi,type,is_telehealth_only"),
            ("is_telehealth_only",),
        )
        if exclude_telehealth_only
        else _office_rows(layout, "location_key,npi,inferred_npi,type")
    )
    modality_clause = " AND NOT COALESCE(c.is_telehealth_only, false)" if exclude_telehealth_only else ""
    if layout.geo_search is not None and layout.artifacts:
        membership = (
            f"EXISTS (SELECT FROM ONLY {_relation(layout.geo_search)} projected "
            "WHERE projected.location_key=office.location_key "
            "AND projected.canonical_network_ids OPERATOR(public.&&) CAST(:_canonical_network_ids AS integer[]) "
            "OFFSET 0)"
        )
    else:
        membership = _selected_office_predicate(layout, location_lookup=True)
    inner_gate = f" AND {gate}" if gate else ""
    arm_gate = f"{gate} AND " if gate else ""
    # A full page is exact: every office with a lower NPI was in the prefix.
    return f"""
    WITH prefix_page AS MATERIALIZED (
        SELECT DISTINCT office.effective_npi AS npi
          FROM (
              SELECT c.location_key, COALESCE(c.npi, c.inferred_npi) AS effective_npi
                FROM ({offices}) c
               WHERE {address_type}{modality_clause} AND COALESCE(c.npi, c.inferred_npi) IS NOT NULL{inner_gate}
               ORDER BY effective_npi
               LIMIT 32768
          ) office
         WHERE {membership}
         ORDER BY npi
         LIMIT :limit OFFSET :start
    ), prefix_filled AS (SELECT COUNT(*) = :limit AS filled FROM prefix_page)
    SELECT npi FROM prefix_page WHERE {arm_gate}(SELECT filled FROM prefix_filled)
    UNION ALL
    SELECT npi FROM ({full_page}) full_page WHERE {arm_gate}NOT (SELECT filled FROM prefix_filled)
    """


def _taxonomy_fallback_page(layout, clauses, taxonomy_join, full_page):
    if layout.network_search is None:
        return full_page
    return (
        f"SELECT DISTINCT COALESCE(c.npi, c.inferred_npi) AS npi "
        f"FROM ONLY {_relation(layout.network_search)} c {taxonomy_join} "
        "WHERE c.canonical_network_ids OPERATOR(public.&&) CAST(:_canonical_network_ids AS integer[]) "
        f"AND {' AND '.join(clauses)} AND COALESCE(c.npi, c.inferred_npi) IS NOT NULL "
        "ORDER BY npi LIMIT :limit OFFSET :start"
    )


def compact_taxonomy_npi_page(
    layout,
    network_ids,
    clauses,
    taxonomy_code_placeholder,
    taxonomy_join,
    full_page,
    *,
    primary_only=False,
    gate=None,
):
    """Fill a small single-taxonomy page from the ordered taxonomy NPI prefix, else scan the network projection."""
    _validate_address_selection(layout, network_ids, None, True)
    needs_telehealth_col = any("is_telehealth_only" in clause for clause in clauses)
    offices = (
        with_optional_address_columns(
            _office_rows(layout, "location_key,npi,inferred_npi,state_name,type,is_telehealth_only"),
            ("is_telehealth_only",),
        )
        if needs_telehealth_col
        else _office_rows(layout, "location_key,npi,inferred_npi,state_name,type")
    )
    membership = _prefix_office_membership(layout)
    primary_check = (
        "EXISTS (SELECT 1 FROM mrf.npi_taxonomy pt WHERE pt.npi = m.npi "
        f"AND pt.healthcare_provider_taxonomy_code = {taxonomy_code_placeholder} "
        "AND UPPER(COALESCE(pt.healthcare_provider_primary_taxonomy_switch, '')) = 'Y') AND "
        if primary_only
        else ""
    )
    inner_gate = f" AND {gate}" if gate else ""
    arm_gate = f"{gate} AND " if gate else ""
    fallback_page = _taxonomy_fallback_page(layout, clauses, taxonomy_join, full_page)
    office_clauses = " AND ".join(clause.replace("c.", "office.") for clause in clauses)
    return f"""
    WITH tax_prefix AS MATERIALIZED (
        SELECT DISTINCT raw_tax.npi FROM (
            SELECT t.npi FROM mrf.npi_taxonomy t
             WHERE t.healthcare_provider_taxonomy_code = {taxonomy_code_placeholder}{inner_gate}
             ORDER BY t.npi LIMIT 8192
        ) raw_tax
    ), prefix_page AS MATERIALIZED (
        SELECT m.npi FROM tax_prefix m
         WHERE {primary_check}EXISTS (
             SELECT 1 FROM ({offices}) office
              WHERE COALESCE(office.npi, office.inferred_npi) = m.npi AND {office_clauses} AND {membership}
         )
         ORDER BY m.npi LIMIT :limit OFFSET :start
    ), prefix_filled AS (SELECT COUNT(*) = :limit AS filled FROM prefix_page)
    SELECT npi FROM prefix_page WHERE {arm_gate}(SELECT filled FROM prefix_filled)
    UNION ALL
    SELECT npi FROM ({fallback_page}) full_page WHERE {arm_gate}NOT (SELECT filled FROM prefix_filled)
    """


def _key_scoped_office_keys_sql(layout) -> str:
    """Return distinct selected location_key SQL for key-driven office hydration."""
    if layout.slice_contract_version == 2 and layout.artifacts and layout.network_search is not None:
        ref_map = _relation(layout.ref_map)
        network_search = _relation(layout.network_search)
        presence = " UNION ALL ".join(
            f"SELECT 1 FROM ONLY {ref_map} ref "
            f"WHERE ref.artifact_candidate_id=CAST(:_compact_artifact_{index} AS uuid) "
            "AND ref.network_id=ANY(CAST(:_canonical_network_ids AS integer[])) "
            "AND cardinality(ref.office_ids)>0"
            for index, _artifact in enumerate(layout.artifacts)
        )
        artifact_binds = " AND ".join(
            f"CAST(:_compact_artifact_{index} AS uuid) IS NOT NULL" for index, _artifact in enumerate(layout.artifacts)
        )
        return (
            f"SELECT g.location_key FROM ONLY {network_search} g "
            f"WHERE EXISTS ({presence}) "
            "AND g.canonical_network_ids OPERATOR(public.&&) CAST(:_canonical_network_ids AS integer[]) "
            f"AND {artifact_binds}"
        )
    selected = _membership_arms(layout, selected=True, location_lookup=False)
    if not selected:
        return "SELECT NULL::text AS location_key WHERE FALSE"
    return f"SELECT DISTINCT _member_key.location_key FROM ({selected}) _member_key"


def _scope_address_query(
    layout,
    base: str,
    output_columns: str,
    network_ids,
    visible_membership_sql,
    *,
    location_lookup: bool,
    zip_lookup: bool,
    use_key_scope: bool,
) -> str:
    query = f"SELECT {output_columns} FROM ({base}) office"
    if network_ids is not None and zip_lookup and layout.geo_search is not None and layout.artifacts:
        # Probe membership by office key after ZIP filtering, including offices without coordinates.
        return (
            query
            + f""" WHERE EXISTS (
            SELECT FROM ONLY {_relation(layout.geo_search)} projected
             WHERE projected.location_key=office.location_key
               AND projected.canonical_network_ids OPERATOR(public.&&) CAST(:_canonical_network_ids AS integer[])
             OFFSET 0)"""
        )
    if network_ids is not None and use_key_scope and not location_lookup:
        selected_keys = _key_scoped_office_keys_sql(layout)
        return (
            f"SELECT {output_columns} FROM ({selected_keys}) _selected_key "
            f'JOIN ({base}) office ON office."location_key"=_selected_key.location_key'
        )
    if network_ids is not None:
        return query + " WHERE " + _selected_office_predicate(layout, location_lookup=location_lookup)
    visibility = "row_origin IN ('base','ptg_overlay')"
    if visible_membership_sql is not None:
        visibility += " OR (" + visible_membership_sql + ")"
    return f"SELECT * FROM ({query}) visible_office WHERE {visibility}"


def _address_query(
    layout,
    network_ids,
    visible_membership_sql,
    location_lookup,
    columns=None,
    *,
    zip_lookup=False,
    use_key_scope=False,
):
    _validate_address_selection(layout, network_ids, visible_membership_sql, location_lookup)
    requested_columns = _projection_column_names(columns)
    has_canonical_network_column = "canonical_network_ids" in requested_columns or (
        network_ids is None and visible_membership_sql is not None and "canonical_network_ids" in visible_membership_sql
    )
    hidden_columns = ()
    if network_ids is not None or has_canonical_network_column:
        hidden_columns += ("location_key",)
    if has_canonical_network_column:
        hidden_columns += ("canonical_network_ids",)
    if network_ids is None:
        hidden_columns += ("row_origin",)
    working_columns = requested_columns + tuple(name for name in hidden_columns if name not in requested_columns)
    physical_columns = ",".join(compact_identifier(name) for name in working_columns if name != "canonical_network_ids")
    base = with_optional_address_columns(_office_rows(layout, physical_columns), working_columns)
    memberships = _membership_arms(layout, selected=False) if "canonical_network_ids" in working_columns else ""
    arrays = (
        f"ARRAY(SELECT DISTINCT membership.network_id FROM ({memberships}) membership ORDER BY membership.network_id)"
        if memberships
        else "'{}'::integer[]"
    )
    output_columns = ",".join(
        arrays + " AS canonical_network_ids"
        if name == "canonical_network_ids"
        else "office." + compact_identifier(name)
        for name in working_columns
    )
    scoped = _scope_address_query(
        layout,
        base,
        output_columns,
        network_ids,
        visible_membership_sql,
        location_lookup=location_lookup,
        zip_lookup=zip_lookup,
        use_key_scope=use_key_scope,
    )
    if working_columns != requested_columns:
        requested = ",".join(compact_identifier(name) for name in requested_columns)
        return f"SELECT {requested} FROM ({scoped}) projected_office"
    return scoped


def compact_address_relation_sql(
    layout, *, network_ids=None, visible_membership_sql=None, location_lookup=False, zip_lookup=False, columns=None
):
    """Return a parenthesized relation; selector/visibility binds belong to the caller.

    Layout and visibility SQL come only from trusted manifest/policy integration.
    Neither this query builder nor its DTOs establish custody or authorize reads.
    Location lookups require an independently bounded outer address query.
    """
    return (
        "("
        + _address_query(
            layout, network_ids, visible_membership_sql, location_lookup, columns=columns, zip_lookup=zip_lookup
        )
        + ")"
    )


def _bound_address_query(
    layout, network_ids, visible_membership_sql, *, location_lookup=False, columns=None, use_key_scope=False
):
    sql = _address_query(
        layout, network_ids, visible_membership_sql, location_lookup, columns, use_key_scope=use_key_scope
    )
    query = text(sql)
    for name, value in compact_address_parameters(layout).items():
        if name in query._bindparams:
            query = query.bindparams(bindparam(name, value=value, type_=String()))
    if network_ids is not None and layout.artifacts:
        query = query.bindparams(bindparam("_canonical_network_ids", value=list(network_ids), type_=ARRAY(INTEGER)))
    return query


def compact_address_selectable(layout, *, network_ids=None, visible_membership_sql=None, location_lookup=False):
    """Expose model-column parity with raw SQL, including typed reserved binds."""
    query = _bound_address_query(layout, network_ids, visible_membership_sql, location_lookup=location_lookup)
    columns = [column(col.name, col.type) for col in EntityAddressUnified.__table__.columns]
    return query.columns(*columns).subquery("entity_address_unified")


def compact_address_native_sql(
    layout,
    *,
    first_parameter,
    network_ids=None,
    visible_membership_sql=None,
    location_lookup=False,
    columns=None,
    use_key_scope=False,
):
    """Append typed binds to existing asyncpg parameters for the same logical rows.

    Only the common generated SQL is compiled; selectors and artifact UUIDs stay
    bound. Visibility expressions are trusted policy SQL without additional binds.
    """
    if type(first_parameter) is not int or first_parameter < 1:
        raise ValueError("Compact native parameter position is invalid")
    compiled = _bound_address_query(
        layout,
        network_ids,
        visible_membership_sql,
        location_lookup=location_lookup,
        columns=columns,
        use_key_scope=use_key_scope,
    ).compile(dialect=PGDialect_asyncpg())
    names = compiled.positiontup or ()
    if first_parameter + len(names) > 32768 or any(compiled.params[name] is None for name in names):
        raise ValueError("Compact native parameters are invalid")
    query = re.sub(r"\$(\d+)", lambda match: "$" + str(int(match[1]) + first_parameter - 1), str(compiled))
    return "(" + query + ")", tuple(compiled.params[name] for name in names)
