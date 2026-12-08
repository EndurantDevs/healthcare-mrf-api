# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Build and verify a narrow immutable search projection from exact compact offices."""

import asyncio
import hashlib
import json
import re
from dataclasses import asdict
from uuid import UUID

from process.network_compact_layout import (
    CompactAddressRelation,
    CompactNetworkLayout,
    compact_identifier,
    replace_compact_layout_base,
    with_optional_address_county,
)
from process.network_index_catalog import index_catalog_statement
from process.network_membership_copy import MembershipCopyTarget
from process.network_phase_transactions import build_settings_scope, commit_phase, phase_savepoint, with_build_settings

TABLE = "network_geo_search"
LEGACY_CONTRACT = "network_geo_search.postgres.v1"
CONTRACT = "network_geo_search.postgres.v2"
DEFAULT_MIN_ADDRESS_SCORE = 45
LEGACY_SEARCH_COLUMNS = (
    "location_key",
    "npi",
    "address_key",
    "lat",
    "long",
    "taxonomy_array",
    "type",
    "address_precision",
    "row_origin",
    "state_name",
    "zip5",
    "postal_code",
    "procedures_array",
    "medications_array",
    "plans_network_array",
    "aca_plan_array",
    "aca_network_array",
    "ptg_plan_array",
    "ptg_source_array",
    "group_plan_array",
)
SCORE_SEARCH_COLUMNS = (
    "confidence_score",
    "max_network_score",
    "network_scores",
    "canonical_network_ids",
)
SEARCH_COLUMNS = (*LEGACY_SEARCH_COLUMNS, "confidence_score")
_REQUIRED_LOCATION_COLUMNS = (*SEARCH_COLUMNS, "city_name", "inferred_npi")
_LOCATION_COLUMNS = (*_REQUIRED_LOCATION_COLUMNS, "county_fips")
_ADDRESS_COLUMNS = (
    ",".join("a." + compact_identifier(name) for name in _REQUIRED_LOCATION_COLUMNS)
    + ",county_fips::text AS county_fips"
)
_COLUMNS = (*_LOCATION_COLUMNS, "geo", "canonical_network_ids", "max_network_score", "network_scores")
_CITY_INDEX = TABLE + "_city_page"
_NETWORK_INDEX = TABLE + "_networks"
_DEFAULT_SCORE_INDEX = TABLE + "_gn_def45"
_BATCH_ROWS = 200_000
_SCOPE_FIELDS = ("dataset_id", "schema_id", "producer_id", "candidate_id", "schema_name")
_FIELDS = {"contract", "scope", "table_name", "row_count", "sources", "indexes", "sha256"}
_INDEX_FIELDS = ("definition",)
_GEO = "CASE WHEN a.lat IS NOT NULL AND a.long IS NOT NULL THEN public.Geography(public.ST_MakePoint(a.long::double precision,a.lat::double precision)) END"
_PREDICATE = "type IN ('primary','secondary','practice','site') AND COALESCE(address_precision,'')<>'city_zip' AND lat IS NOT NULL AND long IS NOT NULL"


class NetworkGeoSearchError(ValueError):
    """Search preparation or its immutable receipt differs from the exact source."""


def _require(condition):
    if not condition:
        raise NetworkGeoSearchError("Network geo search identity or parity differs")


def _digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def _qualified(relation):
    return compact_identifier(relation.schema_name) + "." + compact_identifier(relation.table_name)


def _json(value):
    return json.loads(value) if isinstance(value, str) else value


def _descriptor(receipt):
    _require(
        type(receipt) is dict
        and _FIELDS <= set(receipt) <= (_FIELDS | {"table_oid", "scores_populated"})
        and type(receipt.get("scores_populated", True)) is bool
        and receipt["contract"] in (CONTRACT, LEGACY_CONTRACT)
    )
    # The digest covers the raw stored receipt, so historical and named receipts both verify unchanged.
    _require(receipt["sha256"] == _digest({key: entry for key, entry in receipt.items() if key != "sha256"}))
    _require(type(receipt["scope"]) is dict and set(receipt["scope"]) == set(_SCOPE_FIELDS))
    scope_target = MembershipCopyTarget(**receipt["scope"])
    inputs = receipt["sources"]
    _require(type(inputs) is dict and set(inputs) == {"base", "custom", "ref_map", "artifacts"})
    from process.network_compact_layout import CompactEdgeArtifact

    def relation(document):
        """Decode a schema-qualified search input without historical physical fields."""
        return CompactAddressRelation(document["schema_name"], document["table_name"])

    layout = CompactNetworkLayout(
        relation(inputs["ref_map"]),
        relation(inputs["base"]),
        tuple(CompactEdgeArtifact(entry["candidate_id"], entry["schema_name"]) for entry in inputs["artifacts"]),
        None if inputs["custom"] is None else relation(inputs["custom"]),
    )
    _require(layout.ref_map.schema_name == scope_target.schema_name and receipt["table_name"] == TABLE)
    _require(type(receipt["row_count"]) is int and receipt["row_count"] >= 0)
    _require(type(receipt["indexes"]) is list and len(receipt["indexes"]) == 2)
    indexes = [{field: index[field] for field in ("name", "definition")} for index in receipt["indexes"]]
    _require({index["name"] for index in indexes} == {TABLE + "_pkey", TABLE + "_gn"})
    _require(all(type(index["definition"]) is str and 0 < len(index["definition"]) < 8192 for index in indexes))
    return {
        **{key: receipt[key] for key in _FIELDS},
        **({"scores_populated": receipt["scores_populated"]} if "scores_populated" in receipt else {}),
        "sources": json.loads(json.dumps(asdict(layout))),
        "indexes": indexes,
    }


def geo_search_receipt(candidate):
    """Read the published search projection's logical scope and qualified inputs."""
    report = _json(candidate.get("validation_json")) or {}
    serving = report.get("serving_readiness") or {}
    if "geo_search" not in serving:
        return None
    descriptor = _descriptor(serving["geo_search"])
    _require(descriptor["scope"] == {field: str(candidate[field]) for field in _SCOPE_FIELDS})
    expected_artifacts = [
        {key: entry[key] for key in ("candidate_id", "schema_name")} for entry in serving.get("edge_artifacts", ())
    ]
    _require(descriptor["sources"]["artifacts"] == expected_artifacts)
    return json.loads(json.dumps(descriptor))


def geo_search_relation(candidate):
    """Return the validated published search relation when one is available."""
    descriptor = geo_search_receipt(candidate)
    if descriptor is None:
        return None
    return CompactAddressRelation(candidate["schema_name"], descriptor["table_name"])


def require_geo_search_index_records(indexes, descriptor):
    """Check the required search index definitions before publication."""
    descriptor = _descriptor(descriptor)
    _require_index_profile(descriptor)
    by_name = {index["name"]: index for index in indexes}
    for expected in descriptor["indexes"]:
        actual = by_name.get(expected["name"])
        _require(actual is not None and actual["definition"] == expected["definition"])
        _require(all(actual.get(flag) is True for flag in ("indisvalid", "indisready", "indislive")))


def _normalized_index_definition(definition):
    """Remove only native deparser decoration, preserving operators and all key values."""
    definition = re.sub(r"::(?:character varying|text)(?:\[\])?", "", definition)
    return re.sub(r'[()\s"]+', "", definition.replace("public.gist__intbig_ops", "gist__intbig_ops"))


def _require_index_profile(descriptor):
    table = descriptor["scope"]["schema_name"] + "." + TABLE
    predicate = "type=ANY ARRAY['primary','secondary','practice','site'] AND COALESCE(address_precision,'')<>'city_zip' AND lat IS NOT NULL AND long IS NOT NULL"
    is_v2 = descriptor.get("contract") == CONTRACT
    gn_def = (
        f"CREATE INDEX {TABLE}_gn ON {table} USING gist(geo,canonical_network_ids gist__intbig_ops) INCLUDE(max_network_score) WHERE {predicate}"
        if is_v2
        else f"CREATE INDEX {TABLE}_gn ON {table} USING gist(geo,canonical_network_ids gist__intbig_ops) WHERE {predicate}"
    )
    expected_by_name = {
        TABLE + "_pkey": f"CREATE UNIQUE INDEX {TABLE}_pkey ON {table} USING btree(location_key)",
        TABLE + "_gn": gn_def,
    }
    for index in descriptor["indexes"]:
        expected_definition = expected_by_name[index["name"]]
        _require(
            re.findall(r"'(?:''|[^'])*'", index["definition"]) == re.findall(r"'(?:''|[^'])*'", expected_definition)
        )
        _require(_normalized_index_definition(index["definition"]) == _normalized_index_definition(expected_definition))


async def _index_records(connection, relation_name):
    statement = index_catalog_statement(
        """SELECT c.relname AS name,i.indisvalid,i.indisready,i.indislive,
        pg_get_indexdef(i.indexrelid) AS definition
        FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
        WHERE i.indrelid=to_regclass($1::text) ORDER BY c.relname""",
    )
    return sorted(_json(await connection.fetchval(statement, relation_name)), key=lambda index: index["name"])


async def verify_geo_search_indexes(connection, descriptor):
    """Check index readiness by the selected schema-qualified search table."""
    descriptor = _descriptor(descriptor)
    relation = CompactAddressRelation(descriptor["scope"]["schema_name"], descriptor["table_name"])
    require_geo_search_index_records(await _index_records(connection, _qualified(relation)), descriptor)


async def _has_compatible_sources(connection, layout):
    """Check column types needed by the bounded search projection."""
    profiles = []
    for relation in (layout.base, *((layout.custom,) if layout.custom is not None else ())):
        attributes = await connection.fetch(
            """SELECT attname,CASE WHEN attname='county_fips' AND atttypid IN ('text'::regtype,'varchar'::regtype,'bpchar'::regtype)
                       THEN 'text' ELSE format_type(atttypid,atttypmod) END AS type_name
            FROM pg_attribute WHERE attrelid=to_regclass($1::text)
              AND attnum>0 AND NOT attisdropped AND attname=ANY($2::text[])""",
            _qualified(relation),
            _LOCATION_COLUMNS,
        )
        columns_by_name = {entry["attname"]: entry["type_name"] for entry in attributes}
        if not set(_REQUIRED_LOCATION_COLUMNS) <= set(columns_by_name):
            return False
        profiles.append(columns_by_name)
    for col in _LOCATION_COLUMNS:
        _require(len({profile[col] for profile in profiles if col in profile}) <= 1)
    return True


def _artifact_batch_arms(layout, keyset_predicate, range_predicate, *, is_single_artifact):
    key_pages, memberships = [], []
    for index, artifact in enumerate(layout.artifacts, 2):
        if layout.slice_contract_version == 2:
            dict_table = compact_identifier(artifact.schema_name) + ".network_office_dict"
            key_pages.append(
                f"(SELECT edge.location_key FROM ONLY {dict_table} edge "
                f"WHERE {keyset_predicate} AND ${index}::uuid IS NOT NULL ORDER BY edge.location_key LIMIT {_BATCH_ROWS})"
            )
            if layout.has_dict_network_ids:
                memberships.append(
                    f"""SELECT d.location_key,n.network_id FROM bounds
                      CROSS JOIN LATERAL (SELECT d.location_key,d.network_ids FROM ONLY {dict_table} d
                        WHERE {range_predicate.replace("edge.", "d.")} AND ${index}::uuid IS NOT NULL OFFSET 0) d
                      JOIN key_page kp ON kp.location_key=d.location_key
                      CROSS JOIN LATERAL unnest(d.network_ids) AS n(network_id)"""
                )
            else:
                memberships.append(
                    f"""SELECT d.location_key,ref.network_id FROM bounds
                      CROSS JOIN LATERAL (SELECT d.office_id,d.location_key FROM ONLY {dict_table} d
                        WHERE {range_predicate.replace("edge.", "d.")} AND ${index}::uuid IS NOT NULL OFFSET 0) d
                      JOIN key_page kp ON kp.location_key=d.location_key
                      JOIN ONLY {_qualified(layout.ref_map)} ref
                        ON ref.artifact_candidate_id=${index}::uuid
                       AND ref.office_bucket=(get_byte(sha256(convert_to(d.location_key,'UTF8')),0)&63)::integer
                       AND d.office_id=ANY(ref.office_ids)"""
                )
            continue
        edge_table = compact_identifier(artifact.schema_name) + ".network_office_edge"
        key_pages.append(
            f"(SELECT edge.location_key FROM ONLY {edge_table} edge "
            f"WHERE {keyset_predicate} GROUP BY edge.location_key ORDER BY edge.location_key LIMIT {_BATCH_ROWS})"
        )
        bucket_predicate = "" if is_single_artifact else "\n            AND ref.office_bucket=kp.office_bucket"
        memberships.append(
            f"""SELECT edge.location_key,ref.network_id FROM bounds
              CROSS JOIN LATERAL (SELECT edge.location_key,edge.slice_id FROM ONLY {edge_table} edge
                WHERE {range_predicate} OFFSET 0) edge
              JOIN key_page kp ON kp.location_key=edge.location_key
              JOIN ONLY {_qualified(layout.ref_map)} ref ON ref.slice_id=edge.slice_id
                AND ref.artifact_candidate_id=${index}::uuid{bucket_predicate}"""
        )
    return key_pages, memberships


def _v2_single_artifact_batch_ctes(layout, columns, keyset_predicate, office_arms):
    dict_table = compact_identifier(layout.artifacts[0].schema_name) + ".network_office_dict"
    return f"""key_page AS MATERIALIZED (
      SELECT edge.location_key,edge.network_ids AS canonical_network_ids FROM ONLY {dict_table} edge
      WHERE {keyset_predicate} AND $2::uuid IS NOT NULL ORDER BY edge.location_key LIMIT {_BATCH_ROWS}
    ), bounds AS MATERIALIZED (SELECT min(location_key) AS first_key, max(location_key) AS last_key FROM key_page),
    key_arr AS MATERIALIZED (
      SELECT coalesce(array_agg(location_key ORDER BY location_key),'{{}}'::text[]) AS keys FROM key_page
    ), addr_page AS (
      SELECT {columns} FROM key_arr ka CROSS JOIN LATERAL ({office_arms}) a
    ), expected AS MATERIALIZED (
      SELECT {columns},{_GEO} AS geo,kp.canonical_network_ids,
             COALESCE(a.confidence_score,0)::smallint AS max_network_score,
             array_fill(COALESCE(a.confidence_score,0)::smallint,ARRAY[cardinality(kp.canonical_network_ids)]) AS network_scores
      FROM key_page kp JOIN addr_page a ON a.location_key=kp.location_key
    )"""


def _office_page_arms(layout):
    base_arm = f"""SELECT {_ADDRESS_COLUMNS} FROM ONLY {_qualified(layout.base)} a
      WHERE a.location_key=ANY(ka.keys) AND a.row_origin<>'network_custom'"""
    if layout.custom is None:
        office_arms = f"({base_arm} OFFSET 0)"
    else:
        custom = _qualified(layout.custom)
        office_arms = (
            f"({base_arm} AND NOT EXISTS(SELECT FROM ONLY {custom} custom WHERE custom.location_key=a.location_key) OFFSET 0) "
            f"UNION ALL (SELECT {_ADDRESS_COLUMNS} FROM ONLY {custom} a WHERE a.location_key=ANY(ka.keys) OFFSET 0)"
        )
    return with_optional_address_county(office_arms)


def _batch_ctes(layout, *, has_after=False):
    """Read one ordered key range across the selected edge artifacts."""
    columns = ",".join("a." + compact_identifier(name) for name in _LOCATION_COLUMNS)
    keyset_predicate = "edge.location_key>$1::text" if has_after else "$1::text IS NULL"
    range_predicate = (
        f"{keyset_predicate} AND edge.location_key<=bounds.last_key"
        if has_after
        else f"{keyset_predicate} AND edge.location_key>=bounds.first_key AND edge.location_key<=bounds.last_key"
    )
    is_single_artifact = len(layout.artifacts) == 1
    office_arms = _office_page_arms(layout)
    if layout.has_dict_network_ids and is_single_artifact:
        return _v2_single_artifact_batch_ctes(layout, columns, keyset_predicate, office_arms)
    key_pages, memberships = _artifact_batch_arms(
        layout, keyset_predicate, range_predicate, is_single_artifact=is_single_artifact
    )
    if is_single_artifact:
        key_page_body = f"SELECT location_key FROM {key_pages[0]} selected_keys"
    else:
        key_sql = " UNION ALL ".join(key_pages) or "SELECT NULL::text AS location_key WHERE $1::text IS NULL AND FALSE"
        selected_keys = f"(SELECT location_key FROM ({key_sql}) union_keys GROUP BY location_key ORDER BY location_key LIMIT {_BATCH_ROWS})"
        key_page_body = (
            "SELECT location_key,(get_byte(sha256(convert_to(location_key,'UTF8')),0)&63)::integer AS office_bucket "
            f"FROM {selected_keys} selected_keys"
        )
    membership_sql = (
        " UNION ALL ".join(memberships) or "SELECT NULL::text AS location_key,NULL::integer AS network_id WHERE FALSE"
    )
    return f"""key_page AS MATERIALIZED (
      {key_page_body}
    ), bounds AS MATERIALIZED (SELECT min(location_key) AS first_key, max(location_key) AS last_key FROM key_page),
    key_arr AS MATERIALIZED (
      SELECT coalesce(array_agg(location_key ORDER BY location_key),'{{}}'::text[]) AS keys FROM key_page
    ), memberships AS ({membership_sql}), networks AS (
      SELECT location_key,array_agg(DISTINCT network_id ORDER BY network_id) AS canonical_network_ids
      FROM memberships GROUP BY location_key
    ), addr_page AS (
      SELECT {columns} FROM key_arr ka CROSS JOIN LATERAL ({office_arms}) a
    ), expected AS MATERIALIZED (
      SELECT {columns},{_GEO} AS geo,networks.canonical_network_ids,
             COALESCE(a.confidence_score,0)::smallint AS max_network_score,
             array_fill(COALESCE(a.confidence_score,0)::smallint,ARRAY[cardinality(networks.canonical_network_ids)]) AS network_scores
      FROM networks JOIN addr_page a ON a.location_key=networks.location_key
    )"""


def _projection_statements(target_table, layout):
    columns = ",".join(compact_identifier(name) for name in _COLUMNS)
    tail = f""", inserted AS (INSERT INTO {target_table} ({columns}) SELECT {columns} FROM expected
      RETURNING 1)
    SELECT (SELECT last_key FROM bounds) AS last_key, accepted.row_count,
      accepted.row_count<>(SELECT count(*) FROM expected) AS differs
    FROM (SELECT count(*) AS row_count FROM inserted) accepted"""
    return tuple("WITH " + _batch_ctes(layout, has_after=has_after) + tail for has_after in (False, True))


async def _insert_projection(connection, target_table, layout):
    """Count the selected and inserted offices in each bounded range.

    A phased build commits between ranges and reads the pinned heap under its current name.
    """
    from process import network_phase_transactions as phases

    statements = _projection_statements(target_table, layout)
    artifacts = tuple(UUID(artifact.candidate_id) for artifact in layout.artifacts)
    after, total = None, 0
    while True:
        outcome = await connection.fetchrow(statements[after is not None], after, *artifacts)
        _require(outcome["differs"] is False)
        if outcome["last_key"] is None:
            return total
        _require(after is None or outcome["last_key"] != after)
        after, total = outcome["last_key"], total + outcome["row_count"]
        await phases.commit_phase(connection, after_seconds=phases.PAGE_COMMIT_SECONDS)
        base = await phases.phase_address_heap(connection, layout.base)
        if base != layout.base:
            layout = replace_compact_layout_base(layout, base)
            statements = _projection_statements(target_table, layout)


def _single_artifact_page_sql(
    target_table, net_agg_table, layout, *, has_after=False, networks_column="canonical_network_ids"
):
    """Project one ordered batch of pre-aggregated location network arrays against pinned addresses."""
    columns = ",".join("a." + compact_identifier(name) for name in _LOCATION_COLUMNS)
    target_columns = ",".join(compact_identifier(name) for name in _COLUMNS)
    key_predicate = "location_key>$1::text" if has_after else "$1::text IS NULL"
    office_arms = _office_page_arms(layout)
    return f"""WITH networks AS MATERIALIZED (
      SELECT location_key,{networks_column} AS canonical_network_ids FROM {net_agg_table}
      WHERE {key_predicate} ORDER BY location_key LIMIT {_BATCH_ROWS}
    ), bounds AS MATERIALIZED (
      SELECT max(location_key) AS last_key FROM networks
    ), key_arr AS MATERIALIZED (
      SELECT coalesce(array_agg(location_key ORDER BY location_key),'{{}}'::text[]) AS keys FROM networks
    ), addr_page AS (
      SELECT {columns} FROM key_arr ka CROSS JOIN LATERAL ({office_arms}) a
    ), expected AS MATERIALIZED (
      SELECT {columns},{_GEO} AS geo,networks.canonical_network_ids,
             COALESCE(a.confidence_score,0)::smallint AS max_network_score,
             array_fill(COALESCE(a.confidence_score,0)::smallint,ARRAY[cardinality(networks.canonical_network_ids)]) AS network_scores
      FROM networks JOIN addr_page a ON a.location_key=networks.location_key
    ), inserted AS (
      INSERT INTO {target_table} ({target_columns}) SELECT {target_columns} FROM expected RETURNING 1
    )
    SELECT (SELECT last_key FROM bounds) AS last_key, accepted.row_count,
      accepted.row_count<>(SELECT count(*) FROM expected) AS differs
    FROM (SELECT count(*) AS row_count FROM inserted) accepted"""


async def _page_single_artifact_relation(connection, target_table, relation_sql, layout, *, networks_column):
    from process import network_phase_transactions as phases

    statements = tuple(
        _single_artifact_page_sql(
            target_table, relation_sql, layout, has_after=has_after, networks_column=networks_column
        )
        for has_after in (False, True)
    )
    after, total = None, 0
    while True:
        outcome = await connection.fetchrow(statements[after is not None], after)
        _require(outcome["differs"] is False)
        if outcome["last_key"] is None:
            return total
        _require(after is None or outcome["last_key"] != after)
        after, total = outcome["last_key"], total + outcome["row_count"]
        await phases.commit_phase(connection, after_seconds=phases.PAGE_COMMIT_SECONDS)
        base = await phases.phase_address_heap(connection, layout.base)
        if base != layout.base:
            layout = replace_compact_layout_base(layout, base)
            statements = tuple(
                _single_artifact_page_sql(
                    target_table, relation_sql, layout, has_after=has_after, networks_column=networks_column
                )
                for has_after in (False, True)
            )


def _single_artifact_net_agg_sql(net_agg, layout, artifact):
    if layout.slice_contract_version == 2:
        dict_table = compact_identifier(artifact.schema_name) + ".network_office_dict"
        return f"""CREATE UNLOGGED TABLE {net_agg} AS
        SELECT d.location_key, array_agg(DISTINCT r.network_id ORDER BY r.network_id) AS canonical_network_ids
        FROM ONLY {_qualified(layout.ref_map)} r
        CROSS JOIN LATERAL unnest(r.office_ids) AS o(office_id)
        JOIN ONLY {dict_table} d ON d.office_id=o.office_id
        WHERE r.artifact_candidate_id=$1::uuid
        GROUP BY d.location_key"""
    edge_table = compact_identifier(artifact.schema_name) + ".network_office_edge"
    return f"""CREATE UNLOGGED TABLE {net_agg} AS
    SELECT e.location_key, array_agg(DISTINCT r.network_id ORDER BY r.network_id) AS canonical_network_ids
    FROM ONLY {edge_table} e
    JOIN ONLY {_qualified(layout.ref_map)} r ON r.slice_id=e.slice_id
    WHERE r.artifact_candidate_id=$1::uuid
    GROUP BY e.location_key"""


async def _insert_single_artifact_projection(connection, target_schema, target_table, layout):
    """Aggregate one artifact's edge-to-network arrays in one parallel pass before paging addresses."""
    artifact = layout.artifacts[0]
    if layout.has_dict_network_ids:
        dict_table = "ONLY " + compact_identifier(artifact.schema_name) + ".network_office_dict"
        return await _page_single_artifact_relation(
            connection, target_table, dict_table, layout, networks_column="network_ids"
        )
    net_agg = compact_identifier(target_schema) + "." + compact_identifier(TABLE + "_net_agg")
    await connection.execute(f"DROP TABLE IF EXISTS {net_agg}")
    try:
        await connection.execute(_single_artifact_net_agg_sql(net_agg, layout, artifact), UUID(artifact.candidate_id))
        await connection.execute(f"ALTER TABLE {net_agg} ADD PRIMARY KEY (location_key)")
        await connection.execute(f"ANALYZE {net_agg}")
        return await _page_single_artifact_relation(
            connection, target_table, net_agg, layout, networks_column="canonical_network_ids"
        )
    finally:
        await connection.execute(f"DROP TABLE IF EXISTS {net_agg}")


async def _build_projection(connection, copy_target, layout, *, index_pool=None):
    from process.registry_network_import_progress import network_publication_step

    await network_publication_step("Preparing geographic search")
    table = compact_identifier(copy_target.schema_name) + "." + compact_identifier(TABLE)
    staged = compact_identifier(copy_target.schema_name) + "." + compact_identifier(TABLE + "_staged")
    shape_query = (
        f"SELECT {_ADDRESS_COLUMNS},{_GEO} AS geo,ARRAY[]::integer[] AS canonical_network_ids,"
        "0::smallint AS max_network_score,ARRAY[]::smallint[] AS network_scores "
        f"FROM ONLY {_qualified(layout.base)} a"
    )
    shape = f"AS {with_optional_address_county(shape_query)} WITH NO DATA"
    # Partial output of a build that failed after a phase commit is rebuilt from scratch.
    await connection.execute(f"DROP TABLE IF EXISTS {staged},{table}")
    await connection.execute(f"CREATE UNLOGGED TABLE {staged} {shape}")
    await connection.execute(f"CREATE TABLE {table} WITH (autovacuum_enabled = false) {shape}")
    await connection.execute(
        f"ALTER TABLE {table} ALTER COLUMN canonical_network_ids SET NOT NULL, ADD CHECK(cardinality(canonical_network_ids)>0 AND array_position(canonical_network_ids,NULL) IS NULL)"
    )
    async with build_settings_scope(connection):
        if len(layout.artifacts) == 1:
            inserted = await _insert_single_artifact_projection(connection, copy_target.schema_name, staged, layout)
        else:
            inserted = await _insert_projection(connection, staged, layout)
    # The sort and index builds read no addresses; release the address locks first.
    await commit_phase(connection)
    # Store neighbouring offices on the same heap pages: a radius read then touches far fewer of them.
    copied_status = await with_build_settings(
        connection,
        f"INSERT INTO {table} SELECT * FROM {staged} ORDER BY public.ST_GeoHash(geo::public.geometry),location_key",
        extra_settings=(("work_mem", "2GB"),),
    )
    _require(int(copied_status.removeprefix("INSERT 0 ")) == inserted)
    await connection.execute(f"DROP TABLE {staged}")
    from process import network_phase_transactions as phases

    current_base = await phases.phase_address_heap(connection, layout.base)
    await _apply_network_loo_scores(connection, table, current_base)
    if index_pool is None:
        await _build_geo_search_index(connection, table)
    else:
        await _build_geo_search_index(connection, table, index_pool=index_pool)
    return inserted


async def _run_index_statement(pool, statement):
    async with pool.acquire() as worker_conn:
        async with worker_conn.transaction():
            async with build_settings_scope(worker_conn, extra_settings=(("maintenance_work_mem", "2GB"),)):
                await worker_conn.execute(statement)


async def _build_geo_search_index(connection, qualified_table, *, index_pool=None):
    from process.network_phase_transactions import is_phase_pinned
    from process.registry_network_import_progress import network_publication_step

    await network_publication_step("Building geographic search index", unit="index", total=5)
    index_statements = (
        f"CREATE UNIQUE INDEX {TABLE}_pkey ON {qualified_table} (location_key)",
        f"CREATE INDEX {TABLE}_gn ON {qualified_table} USING gist (geo,canonical_network_ids public.gist__intbig_ops) "
        f"INCLUDE (max_network_score) WHERE {_PREDICATE}",
        f"CREATE INDEX {_DEFAULT_SCORE_INDEX} ON {qualified_table} USING gist (geo,canonical_network_ids public.gist__intbig_ops) "
        f"WHERE {_PREDICATE} AND max_network_score >= {DEFAULT_MIN_ADDRESS_SCORE}",
        f"CREATE INDEX {_CITY_INDEX} ON {qualified_table} (state_name,city_name,(coalesce(npi,inferred_npi))) "
        "INCLUDE (max_network_score) WHERE type IN ('primary','secondary','practice','site')",
        f"CREATE INDEX {_NETWORK_INDEX} ON {qualified_table} USING gin (canonical_network_ids public.gin__int_ops)",
    )
    if index_pool is not None and is_phase_pinned(connection):
        # Commit the sorted heap before parallel worker connections build all 4 indexes concurrently.
        await commit_phase(connection)
        await asyncio.gather(*(_run_index_statement(index_pool, stmt) for stmt in index_statements))
        await connection.execute(f"ALTER TABLE {qualified_table} ADD PRIMARY KEY USING INDEX {TABLE}_pkey")
        await connection.execute(f"ANALYZE {qualified_table}")
    else:
        async with build_settings_scope(connection, extra_settings=(("maintenance_work_mem", "4GB"),)):
            for statement in index_statements:
                await connection.execute(statement)
            await connection.execute(f"ALTER TABLE {qualified_table} ADD PRIMARY KEY USING INDEX {TABLE}_pkey")
            await connection.execute(f"ANALYZE {qualified_table}")
    await network_publication_step("Building geographic search index", unit="index", done=5, total=5)


def network_loo_scores_update_sql(
    qualified_table: str,
    base_address_table: str,
    credit_table: str,
    network_parent_map_cte: str,
) -> str:
    """Apply exact O(1) per-network leave-one-payer-out scores from persisted credits.

    For each ``network_id`` in ``canonical_network_ids`` whose corporate parent has a
    persisted ``pos_logit`` in ``npi_building_payer_credit``, subtracts that parent's
    positive vote (plus ``-1.50`` when removing it leaves zero corroboration/anchors)
    so no payer corroborates its own directory listings.
    """
    loo_score_sql = (
        "FLOOR(100.0 / (1.0 + exp(-GREATEST(-15.0, LEAST(15.0, "
        "a.global_logit - c.pos_logit "
        "- CASE WHEN COALESCE(a.distinct_payer_count, 0) <= 1 "
        "AND (COALESCE(a.address_source_mask, 0) & 4) = 0 "
        "AND NOT (LOWER(COALESCE(a.type, '')) = 'primary' "
        "AND (COALESCE(a.address_source_mask, 0) & 1) <> 0) "
        "THEN 1.50 ELSE 0.0 END)))) + 0.5)::int"
    )
    return f"""
    WITH {network_parent_map_cte},
    per_row AS (
        SELECT
            g.location_key,
            array_agg(
                LEAST(100, GREATEST(0,
                    CASE
                        WHEN c.pos_logit IS NULL THEN COALESCE(g.confidence_score, 0)::int
                        WHEN LOWER(COALESCE(g.address_precision, '')) = 'unknown' THEN 0
                        WHEN LOWER(COALESCE(g.address_precision, '')) = 'city_zip' THEN LEAST(10, {loo_score_sql})
                        ELSE {loo_score_sql}
                    END
                ))::smallint ORDER BY u.ord
            ) AS scores
          FROM {qualified_table} AS g
          JOIN ONLY {base_address_table} AS a ON a.location_key = g.location_key
          CROSS JOIN LATERAL unnest(g.canonical_network_ids) WITH ORDINALITY AS u(network_id, ord)
          LEFT JOIN network_parent_map AS npm ON npm.network_id = u.network_id
          LEFT JOIN {credit_table} AS c
            ON c.npi = COALESCE(a.npi, a.inferred_npi)
           AND c.building_key = a.building_key
           AND c.parent_key = npm.parent_key
         WHERE a.global_logit IS NOT NULL
           AND a.building_key IS NOT NULL
         GROUP BY g.location_key
    )
    UPDATE {qualified_table} AS g
       SET network_scores = p.scores,
           max_network_score = (SELECT MAX(s) FROM unnest(p.scores) AS s)::smallint
      FROM per_row AS p
     WHERE g.location_key = p.location_key;
    """


async def _load_network_parent_map(connection, base_schema: str) -> dict[int, str]:
    from process.address_corroboration_scoring import normalize_payer_parent_key

    rows = await connection.fetch(
        f"""
        SELECT DISTINCT ON (b.network_id)
            b.network_id,
            b.source_id,
            s.org_name,
            s.api_base
          FROM {base_schema}.registry_network_binding AS b
          LEFT JOIN {base_schema}.provider_directory_source AS s ON s.source_id = b.source_id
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


async def _apply_network_loo_scores(connection, qualified_table: str, base_relation: CompactAddressRelation) -> None:
    """Apply per-network LOO score subtraction when V5 base columns and payer credits are present."""
    base_qualified = _qualified(base_relation)
    base_schema = compact_identifier(base_relation.schema_name)
    credit_table = f"{base_schema}.npi_building_payer_credit"
    has_loo_prerequisites = bool(
        await connection.fetchval(
            """
            SELECT to_regclass($2::text) IS NOT NULL
               AND to_regclass($3::text) IS NOT NULL
               AND to_regclass($4::text) IS NOT NULL
               AND (
                   SELECT count(*) = 2
                     FROM pg_attribute
                    WHERE attrelid = to_regclass($1::text)
                      AND attnum > 0
                      AND NOT attisdropped
                      AND attname IN ('global_logit', 'building_key')
               )
            """,
            base_qualified,
            credit_table,
            f"{base_schema}.registry_network_binding",
            f"{base_schema}.provider_directory_source",
        )
    )
    if not has_loo_prerequisites or not bool(
        await connection.fetchval(f"SELECT EXISTS (SELECT 1 FROM {credit_table})")
    ):
        return
    parent_by_network = await _load_network_parent_map(connection, base_schema)
    if not parent_by_network:
        return
    values_sql = ", ".join(
        f"({nid}::integer, '{pkey.replace(chr(39), chr(39) * 2)}'::text)"
        for nid, pkey in sorted(parent_by_network.items())
    )
    cte_sql = f"network_parent_map(network_id, parent_key) AS (VALUES {values_sql})"
    update_sql = network_loo_scores_update_sql(qualified_table, base_qualified, credit_table, cte_sql)
    await with_build_settings(connection, update_sql, extra_settings=(("work_mem", "1GB"),))


async def _has_v5_populated_scores(
    connection, qualified_table: str, base_relation: CompactAddressRelation, count: int
) -> bool:
    if count == 0:
        return True
    base_qualified = _qualified(base_relation)
    has_global_logit = bool(
        await connection.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1::text) "
            "AND attname = 'global_logit' AND attnum > 0 AND NOT attisdropped)",
            base_qualified,
        )
    )
    if not has_global_logit:
        return False
    return bool(
        await connection.fetchval(
            f"SELECT EXISTS (SELECT 1 FROM ONLY {qualified_table} g "
            f"JOIN ONLY {base_qualified} a ON a.location_key = g.location_key "
            "WHERE a.global_logit IS NOT NULL AND g.confidence_score IS NOT NULL)"
        )
    )


async def prepare_network_geo_search(connection, copy_target, layout, *, index_pool=None):
    """Build only inside the caller's frozen candidate transaction and original limits."""
    _require(type(copy_target) is MembershipCopyTarget and type(layout) is CompactNetworkLayout)
    _require(connection.is_in_transaction() and layout.ref_map.schema_name == copy_target.schema_name)
    if not await _has_compatible_sources(connection, layout):
        return None
    referenced_artifacts = await connection.fetch(
        f"SELECT DISTINCT artifact_candidate_id::text AS candidate_id FROM ONLY {_qualified(layout.ref_map)}"
    )
    _require(
        {entry["candidate_id"] for entry in referenced_artifacts}
        == {artifact.candidate_id for artifact in layout.artifacts}
    )
    async with phase_savepoint(connection):
        count = await _build_projection(connection, copy_target, layout, index_pool=index_pool)
        qualified_table = compact_identifier(copy_target.schema_name) + "." + TABLE
        indexes = await _index_records(connection, qualified_table)
        from process import network_phase_transactions as phases

        current_base = await phases.phase_address_heap(connection, layout.base)
        has_populated_scores = await _has_v5_populated_scores(connection, qualified_table, current_base, count)
        descriptor_by_field = {
            "contract": CONTRACT,
            "scope": {field: getattr(copy_target, field) for field in _SCOPE_FIELDS},
            "table_name": TABLE,
            "row_count": count,
            "sources": json.loads(json.dumps(asdict(layout))),
            # Keep the spatial receipt readable by readers that predate city and network pages.
            "indexes": [
                {field: index_record[field] for field in ("name", *_INDEX_FIELDS)}
                for index_record in indexes
                if index_record["name"] not in (_CITY_INDEX, _NETWORK_INDEX, _DEFAULT_SCORE_INDEX)
            ],
        }
        if not has_populated_scores:
            descriptor_by_field["scores_populated"] = False
        descriptor_by_field["sha256"] = _digest(descriptor_by_field)
        require_geo_search_index_records(indexes, descriptor_by_field)
        return descriptor_by_field
