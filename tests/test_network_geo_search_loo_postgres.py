# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify leave-one-payer-out (LOO) scoring during network_geo_search preparation."""

from __future__ import annotations

import math

import pytest

from db.models import EntityAddressUnified
from process import network_geo_search as search
from process import network_geo_search_loo as loo
from process.address_corroboration_scoring import normalize_payer_parent_key
from tests.test_network_compact_address_postgres import compact_db as compact_db
from tests.test_network_geo_search_postgres import search_db as search_db
from tests.test_network_membership_slices_postgres import slice_db as slice_db


def _expected_loo_score(
    global_logit: float,
    pos_logit: float,
    *,
    distinct_payer_count: int,
    address_source_mask: int,
    addr_type: str,
    precision: str,
) -> int:
    if precision.lower() == "unknown":
        return 0
    has_lone_penalty = (
        distinct_payer_count <= 1
        and (address_source_mask & 4) == 0
        and not (addr_type.lower() == "primary" and (address_source_mask & 1) != 0)
    )
    logit = max(-15.0, min(15.0, global_logit - pos_logit - (1.50 if has_lone_penalty else 0.0)))
    score = int(math.floor(100.0 / (1.0 + math.exp(-logit)) + 0.5))
    if precision.lower() == "city_zip":
        score = min(10, score)
    return max(0, min(100, score))


def test_network_loo_geo_insert_sql_inlines_scores_and_preserves_geohash_order():
    """Verify inline LOO insert SQL computes per-network scores during GeoHash ordering."""
    sql = loo.network_loo_geo_insert_sql(
        '"cand".network_geo_search',
        '"cand".network_geo_search_staged',
        '"mrf".entity_address_unified',
        '"mrf".npi_building_payer_credit',
        ("location_key", "geo", "canonical_network_ids", "max_network_score", "network_scores"),
        {"PAYER_A": (10, 20), "PAYER_B": (30,)},
    )
    assert 'INSERT INTO "cand".network_geo_search' in sql
    assert "COALESCE(loo.max_score, g.max_network_score) AS max_network_score" in sql
    assert "COALESCE(loo.scores, g.network_scores) AS network_scores" in sql
    assert "ARRAY[10,20,30]::integer[]" in sql
    assert "a.global_logit - c.pos_logit" in sql
    assert "ORDER BY (COALESCE(loo.max_score, g.max_network_score) >= 45) DESC," in sql
    assert 'public.ST_GeoHash(g.geo::public.geometry) COLLATE "C", g.location_key COLLATE "C"' in sql


def test_unique_schemas_preserves_order_and_skips_empty():
    """Verify schema resolution order deduplicates names and omits empty entries."""
    assert loo._unique_schemas(None, "registry", "", "registry", "mrf") == ("registry", "mrf")
    assert loo._unique_schemas("custom_ctrl", "registry", "mrf") == ("custom_ctrl", "registry", "mrf")


async def _create_loo_support_tables(connection, base_schema: str, binding_schema: str) -> None:
    await connection.execute(
        f"""
        CREATE TABLE "{binding_schema}".registry_network_binding (
            network_id integer,
            source_id text,
            archived boolean DEFAULT false,
            created_at timestamptz DEFAULT now()
        )
        """
    )
    await connection.execute(
        f"""
        CREATE TABLE "{base_schema}".provider_directory_source (
            source_id text PRIMARY KEY,
            org_name text,
            api_base text
        )
        """
    )
    await connection.execute(
        f"""
        CREATE TABLE "{base_schema}".npi_building_payer_credit (
            npi bigint NOT NULL,
            building_key text NOT NULL,
            parent_key text NOT NULL,
            pos_logit real NOT NULL,
            PRIMARY KEY (npi, building_key, parent_key)
        )
        """
    )


async def _ensure_v5_columns(connection, qualified_base: str) -> None:
    await connection.execute(
        f"""
        ALTER TABLE {qualified_base}
            ADD COLUMN IF NOT EXISTS global_logit real,
            ADD COLUMN IF NOT EXISTS building_key text,
            ADD COLUMN IF NOT EXISTS distinct_payer_count integer,
            ADD COLUMN IF NOT EXISTS address_source_mask bigint
        """
    )


async def _seed_office_v5_rows(conn, layout, keys):
    base_qualified, custom_qualified = search._qualified(layout.base), search._qualified(layout.custom)
    column_names = [col.name for col in EntityAddressUnified.__table__.columns]
    cols_sql = ",".join(f'"{col_name}"' for col_name in column_names)
    select_sql = ",".join("'npi'" if col_name == "row_origin" else f'"{col_name}"' for col_name in column_names)
    await conn.execute(
        f"INSERT INTO {base_qualified} ({cols_sql}) "
        f"SELECT {select_sql} FROM ONLY {custom_qualified} WHERE location_key = $1 "
        "ON CONFLICT (location_key) DO NOTHING",
        keys[2],
    )
    for target_rel in (base_qualified, custom_qualified):
        await conn.execute(
            f"UPDATE {target_rel} SET confidence_score = 80, address_precision = 'rooftop' WHERE location_key = $1",
            keys[0],
        )
        await conn.execute(
            f"UPDATE {target_rel} SET confidence_score = 75, address_precision = 'city_zip', type = 'secondary' "
            "WHERE location_key = $1",
            keys[2],
        )
    await conn.execute(
        f"UPDATE {base_qualified} "
        "SET global_logit = 1.4, building_key = 'bldg_0', distinct_payer_count = 2, address_source_mask = 0 "
        "WHERE location_key = $1",
        keys[0],
    )
    await conn.execute(
        f"UPDATE {base_qualified} "
        "SET global_logit = 1.2, building_key = 'bldg_1', distinct_payer_count = 1, address_source_mask = 0 "
        "WHERE location_key = $1",
        keys[2],
    )
    row_first = await conn.fetchrow(
        f"SELECT location_key, COALESCE(npi, inferred_npi) AS eff_npi, type "
        f"FROM ONLY {base_qualified} WHERE location_key = $1",
        keys[0],
    )
    row_second = await conn.fetchrow(
        f"SELECT location_key, COALESCE(npi, inferred_npi) AS eff_npi, type "
        f"FROM ONLY {base_qualified} WHERE location_key = $1",
        keys[2],
    )
    assert row_first is not None and row_second is not None
    return row_first, row_second


async def _seed_control_schema_bindings(conn, base_schema: str, control_schema: str, row_first, row_second):
    await conn.execute(f'CREATE SCHEMA "{control_schema}"')
    await _create_loo_support_tables(conn, base_schema, control_schema)
    await conn.execute(
        f'CREATE VIEW "{base_schema}".registry_network_binding AS '
        f'SELECT * FROM "{control_schema}".registry_network_binding'
    )
    await conn.execute(
        f'INSERT INTO "{base_schema}".provider_directory_source (source_id, org_name, api_base) VALUES '
        "('src_a', 'Synthetic Payer Alpha', 'https://alpha.example.test/fhir'), "
        "('src_b', 'Synthetic Payer Beta', 'https://beta.example.test/fhir')"
    )
    await conn.execute(
        f'INSERT INTO "{control_schema}".registry_network_binding (network_id, source_id, archived) VALUES '
        "(7, 'src_a', false), (99, 'src_b', false)"
    )
    parent_alpha = normalize_payer_parent_key("Synthetic Payer Alpha", "https://alpha.example.test/fhir", None)
    parent_beta = normalize_payer_parent_key("Synthetic Payer Beta", "https://beta.example.test/fhir", None)
    assert parent_alpha and parent_beta and parent_alpha != parent_beta
    await conn.execute(
        f'INSERT INTO "{base_schema}".npi_building_payer_credit (npi, building_key, parent_key, pos_logit) VALUES '
        "($1, 'bldg_0', $2, 1.8), ($3, 'bldg_1', $4, 0.9)",
        int(row_first["eff_npi"]),
        parent_alpha,
        int(row_second["eff_npi"]),
        parent_beta,
    )
    return parent_alpha, parent_beta


async def _grant_restricted_role(
    conn, restricted_role: str, layout, base_schema: str, cand_schema: str, control_schema: str
):
    await conn.execute(f'CREATE ROLE "{restricted_role}" NOLOGIN')
    schema_names = {base_schema, cand_schema, control_schema, *(artifact.schema_name for artifact in layout.artifacts)}
    if layout.custom is not None:
        schema_names.add(layout.custom.schema_name)
    for schema_name in sorted(schema_names):
        await conn.execute(f'GRANT USAGE ON SCHEMA "{schema_name}" TO "{restricted_role}"')
        await conn.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema_name}" TO "{restricted_role}"')
    await conn.execute(f'GRANT CREATE ON SCHEMA "{cand_schema}" TO "{restricted_role}"')
    await conn.execute(f'REVOKE ALL ON "{base_schema}".registry_network_binding FROM "{restricted_role}"')
    await conn.execute(f'REVOKE ALL ON "{base_schema}".registry_network_binding FROM PUBLIC')


async def _fetch_geo_scores_by_key(conn, geo_table: str) -> dict[str, tuple[list[int], list[int], int]]:
    rows = await conn.fetch(
        f"SELECT location_key, canonical_network_ids, network_scores, max_network_score FROM {geo_table}"
    )
    return {
        row["location_key"]: (
            list(row["canonical_network_ids"]),
            list(row["network_scores"]),
            int(row["max_network_score"]),
        )
        for row in rows
    }


def _assert_expected_loo_scores(scores_by_key, row_first, row_second) -> None:
    expected_alpha = _expected_loo_score(
        1.4,
        1.8,
        distinct_payer_count=2,
        address_source_mask=0,
        addr_type=str(row_first["type"] or ""),
        precision="rooftop",
    )
    expected_beta = _expected_loo_score(
        1.2, 0.9, distinct_payer_count=1, address_source_mask=0, addr_type="secondary", precision="city_zip"
    )
    nets_first, scores_first, max_first = scores_by_key[row_first["location_key"]]
    expected_first_scores = [expected_alpha if nid == 7 else 80 for nid in nets_first]
    assert scores_first == expected_first_scores and max_first == max(expected_first_scores)

    nets_second, scores_second, max_second = scores_by_key[row_second["location_key"]]
    expected_second_scores = [expected_beta if nid == 99 else 75 for nid in nets_second]
    assert scores_second == expected_second_scores and max_second == max(expected_second_scores)


@pytest.mark.asyncio
async def test_prepare_geo_search_uses_control_schema_binding_when_base_view_denied(search_db):
    """Verify prepare_network_geo_search resolves control_schema bindings and matches LOO update SQL."""
    conn, layout = search_db.connection, search_db.second_layout
    base_schema, cand_schema = layout.base.schema_name, search_db.search_target.schema_name
    control_schema, restricted_role = f"ctrl_{cand_schema[-12:]}", f"role_loo_{cand_schema[-12:]}"

    await _ensure_v5_columns(conn, search._qualified(layout.base))
    row_first, row_second = await _seed_office_v5_rows(conn, layout, search_db.keys)
    parent_alpha, parent_beta = await _seed_control_schema_bindings(
        conn, base_schema, control_schema, row_first, row_second
    )
    await _grant_restricted_role(conn, restricted_role, layout, base_schema, cand_schema, control_schema)

    await conn.execute(f'SET LOCAL ROLE "{restricted_role}"')
    with pytest.raises(Exception, match="permission denied"):
        async with conn.transaction():
            await conn.fetchval(f'SELECT count(*) FROM "{base_schema}".registry_network_binding')

    descriptor = await search.prepare_network_geo_search(
        conn, search_db.search_target, layout, control_schema=control_schema
    )
    assert descriptor is not None and "scores_populated" not in descriptor

    geo_table = f'"{cand_schema}".{search.TABLE}'
    scores_by_key = await _fetch_geo_scores_by_key(conn, geo_table)
    _assert_expected_loo_scores(scores_by_key, row_first, row_second)

    parent_values = f"(7::integer, '{parent_alpha}'::text), (99::integer, '{parent_beta}'::text)"
    parent_map_sql = f"network_parent_map(network_id, parent_key) AS (VALUES {parent_values})"
    update_sql = search.network_loo_scores_update_sql(
        geo_table,
        search._qualified(layout.base),
        f'"{base_schema}".npi_building_payer_credit',
        parent_map_sql,
    )
    await conn.execute(
        f"UPDATE {geo_table} SET network_scores = array_fill(COALESCE(confidence_score, 0)::smallint, "
        "ARRAY[cardinality(canonical_network_ids)]), max_network_score = COALESCE(confidence_score, 0)::smallint"
    )
    await conn.execute(update_sql)
    assert await _fetch_geo_scores_by_key(conn, geo_table) == scores_by_key
    await conn.execute("RESET ROLE")

    await _assert_mixed_score_weights(
        search_db, row_first["location_key"], parent_alpha, parent_map_sql, control_schema, scores_by_key
    )


async def _assert_mixed_score_weights(
    search_db, first_location_key, parent_alpha, parent_map_sql, control_schema, expected_scores_by_key
):
    """Compare a row with pinned payer weights to a row that still uses the legacy rollup."""
    conn, layout = search_db.connection, search_db.second_layout
    geo_table = f'"{search_db.search_target.schema_name}".{search.TABLE}'
    base = search._qualified(layout.base)
    await conn.execute(f"ALTER TABLE {base} ADD COLUMN payer_positive_logits jsonb")
    await conn.execute(
        f"UPDATE {base} SET payer_positive_logits=jsonb_build_object($2::text,1.8) WHERE location_key=$1",
        first_location_key,
        parent_alpha,
    )
    await conn.execute(
        f'UPDATE "{layout.base.schema_name}".npi_building_payer_credit SET pos_logit=5 WHERE parent_key=$1',
        parent_alpha,
    )
    inline_plan = await loo.resolve_loo_score_inputs(conn, layout.base, control_schema=control_schema)
    assert inline_plan and inline_plan[2]
    mixed_update = search.network_loo_scores_update_sql(
        geo_table,
        base,
        inline_plan[0],
        parent_map_sql,
        has_inline_logits=True,
    )
    await conn.execute(mixed_update)
    assert await _fetch_geo_scores_by_key(conn, geo_table) == expected_scores_by_key


@pytest.mark.asyncio
async def test_resolve_loo_score_inputs_fallback_and_empty_credit_gates(search_db):
    """Verify prerequisite gates and single-schema fallback when control_schema is omitted."""
    conn, layout = search_db.connection, search_db.second_layout
    base_schema = layout.base.schema_name

    assert await loo.resolve_loo_score_inputs(conn, layout.base) is None
    await _ensure_v5_columns(conn, search._qualified(layout.base))
    await _create_loo_support_tables(conn, base_schema, base_schema)
    assert await loo.resolve_loo_score_inputs(conn, layout.base) is None

    await conn.execute(
        f"INSERT INTO \"{base_schema}\".npi_building_payer_credit VALUES (1111111111, 'k1', 'ORG:SYNTHETIC', 1.0)"
    )
    assert await loo.resolve_loo_score_inputs(conn, layout.base) is None

    await conn.execute(f"INSERT INTO \"{base_schema}\".provider_directory_source VALUES ('s1', 'Synthetic Org', NULL)")
    await conn.execute(
        f'INSERT INTO "{base_schema}".registry_network_binding (network_id, source_id, archived) '
        "VALUES (42, 's1', false)"
    )
    unreadable_schema = f"no_usage_{base_schema[-12:]}"
    restricted_role = f"role_fb_{base_schema[-12:]}"
    await conn.execute(f'CREATE SCHEMA "{unreadable_schema}"')
    await conn.execute(f'CREATE TABLE "{unreadable_schema}".registry_network_binding (network_id integer)')
    await conn.execute(f'CREATE ROLE "{restricted_role}" NOLOGIN')
    await conn.execute(f'GRANT USAGE ON SCHEMA "{base_schema}" TO "{restricted_role}"')
    await conn.execute(f'GRANT SELECT ON ALL TABLES IN SCHEMA "{base_schema}" TO "{restricted_role}"')
    await conn.execute(f'REVOKE ALL ON SCHEMA "{unreadable_schema}" FROM "{restricted_role}"')
    await conn.execute(f'REVOKE ALL ON SCHEMA "{unreadable_schema}" FROM PUBLIC')
    await conn.execute(f'SET LOCAL ROLE "{restricted_role}"')
    assert (
        await loo._resolve_selectable_relation(
            conn, ("missing_schema_candidate", unreadable_schema, base_schema), "registry_network_binding"
        )
        == f'"{base_schema}"."registry_network_binding"'
    )
    resolved = await loo.resolve_loo_score_inputs(conn, layout.base, control_schema=unreadable_schema)
    await conn.execute("RESET ROLE")
    assert resolved is not None
    credit_table, networks_by_parent, has_inline_logits = resolved
    assert not has_inline_logits
    assert credit_table.endswith('."npi_building_payer_credit"')
    assert any(42 in ids for ids in networks_by_parent.values())


def test_parent_nets_cte_skips_empty_groups_and_escapes_quotes():
    """Verify parent-network CTE builder omits empty groups and escapes SQL quotes."""
    parent_rows_sql, all_ids_sql = loo._parent_nets_cte_and_all_ids(
        {"EMPTY_PARENT": (), "O'BRIEN_HEALTH": (20, 10, 20), "BETA_CARE": (5,)}
    )
    assert "EMPTY_PARENT" not in parent_rows_sql
    assert "O''BRIEN_HEALTH" in parent_rows_sql
    assert all_ids_sql == "ARRAY[5,10,20]::integer[]"


@pytest.mark.asyncio
async def test_prepare_geo_search_unknown_precision_zeroes_credited_network_score(search_db):
    """Verify unknown precision zeroes credited LOO slots while preserving uncredited scores."""
    conn, layout = search_db.connection, search_db.second_layout
    base_schema, cand_schema = layout.base.schema_name, search_db.search_target.schema_name
    control_schema = f"ctrl_unk_{cand_schema[-12:]}"

    await _ensure_v5_columns(conn, search._qualified(layout.base))
    row_first, row_second = await _seed_office_v5_rows(conn, layout, search_db.keys)
    await _seed_control_schema_bindings(conn, base_schema, control_schema, row_first, row_second)
    for target_rel in (search._qualified(layout.base), search._qualified(layout.custom)):
        await conn.execute(
            f"UPDATE {target_rel} SET address_precision = 'unknown' WHERE location_key = $1",
            row_first["location_key"],
        )

    descriptor = await search.prepare_network_geo_search(
        conn, search_db.search_target, layout, control_schema=control_schema
    )
    assert descriptor is not None
    scores_by_key = await _fetch_geo_scores_by_key(conn, f'"{cand_schema}".{search.TABLE}')
    nets_first, scores_first, max_first = scores_by_key[row_first["location_key"]]
    expected_unknown_scores = [0 if nid == 7 else 80 for nid in nets_first]
    assert scores_first == expected_unknown_scores and max_first == max(expected_unknown_scores)


@pytest.mark.asyncio
@pytest.mark.parametrize("base_overlap", [True, False])
async def test_custom_office_uses_its_own_fitted_payer_weights(search_db, base_overlap):
    conn, layout = search_db.connection, search_db.second_layout
    base, custom = search._qualified(layout.base), search._qualified(layout.custom)
    schema = layout.base.schema_name
    control = f"binding_{schema[-10:]}"
    await _ensure_v5_columns(conn, base)
    first, carried = await _seed_office_v5_rows(conn, layout, search_db.keys)
    _, parent = await _seed_control_schema_bindings(conn, schema, control, first, carried)
    await conn.execute(f'DROP TABLE "{schema}".npi_building_payer_credit')
    await _ensure_v5_columns(conn, custom)
    await conn.execute(f"ALTER TABLE {custom} ADD COLUMN payer_positive_logits jsonb")
    await conn.execute(
        f"UPDATE {custom} SET global_logit=1.0, building_key='carried', address_precision='street', "
        "distinct_payer_count=2, payer_positive_logits=jsonb_build_object($2::text,2.0) WHERE location_key=$1",
        carried["location_key"],
        parent,
    )
    if base_overlap:
        await conn.execute(f"UPDATE {base} SET global_logit=6.0 WHERE location_key=$1", carried["location_key"])
    else:
        await conn.execute(f"DELETE FROM {base} WHERE location_key=$1", carried["location_key"])
    await conn.execute(f"UPDATE {base} SET global_logit=NULL WHERE location_key<>$1", carried["location_key"])
    descriptor = await search.prepare_network_geo_search(conn, search_db.search_target, layout, control_schema=control)
    assert descriptor is not None and descriptor.get("scores_populated", True)
    score_table = f'"{search_db.search_target.schema_name}".{search.TABLE}'
    scores_by_location = await _fetch_geo_scores_by_key(conn, score_table)
    networks, scores, maximum = scores_by_location[carried["location_key"]]
    assert 99 in networks and scores == [27 if network == 99 else 75 for network in networks]
    assert maximum == max(scores)

    await conn.execute(
        f"UPDATE {score_table} SET network_scores=ARRAY[]::smallint[], max_network_score=0 WHERE location_key=$1",
        carried["location_key"],
    )
    update = loo.network_loo_scores_update_sql(
        score_table,
        base,
        None,
        "network_parent_map AS (SELECT 99 AS network_id, $1::text AS parent_key)",
        has_inline_logits=True,
        address_rows=loo.score_address_rows(layout),
    )
    await conn.execute(update, parent)
    assert (await _fetch_geo_scores_by_key(conn, score_table))[carried["location_key"]] == (networks, scores, maximum)
