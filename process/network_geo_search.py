# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Build and verify a narrow immutable search projection from exact compact offices."""

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from uuid import UUID

from process.network_compact_layout import (
    CompactAddressRelation,
    CompactNetworkLayout,
    compact_identifier,
    replace_compact_layout_base,
)
from process.network_geo_search_loo import (
    copy_geo_search_with_loo_scores,
)
from process.network_geo_search_loo import (
    network_loo_geo_insert_sql as network_loo_geo_insert_sql,
)
from process.network_geo_search_loo import (
    network_loo_scores_update_sql as network_loo_scores_update_sql,
)
from process.network_geo_search_office import (
    OFFICE_KEY_COLUMNS,
    OFFICE_STAGE_TABLES,
)
from process.network_geo_search_parallel import (
    GIST_GN_COMPACT_SIGLEN,
    GIST_TAXONOMY_SIGLEN,
    LOO_CARRY_COLUMNS,
    LOO_SCORES_TABLE,
    NPI_ENRICHMENT_TABLE,
    OFFICE_STAGED_CARRY_COLUMNS,
    build_geo_search_indexes_parallel,
    loo_carry_shape_select_sql,
    lpt_geo_index_jobs,
    office_carry_shape_select_sql,
    office_page_arms_with_loo_sql,
)
from process.network_index_catalog import index_catalog_statement
from process.network_membership_copy import MembershipCopyTarget
from process.network_phase_transactions import build_settings_scope, commit_phase, phase_savepoint

TABLE = "network_geo_search"
LEGACY_CONTRACT = "network_geo_search.postgres.v1"
V2_CONTRACT = "network_geo_search.postgres.v2"
CONTRACT = "network_geo_search.postgres.v3"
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
PROVIDER_FACT_COLUMNS = (
    "entity_type_code",
    "primary_taxonomy_array",
    "npi_exists",
)
ZIP5_VALID_COLUMN = "zip5_valid"
SOURCE_COUNT_COLUMN = "source_count"
TELEHEALTH_ONLY_COLUMN = "is_telehealth_only"
SEARCH_COLUMNS = (*LEGACY_SEARCH_COLUMNS, "confidence_score")
_REQUIRED_LOCATION_COLUMNS = (*SEARCH_COLUMNS, "city_name", "inferred_npi")
_OPTIONAL_LOCATION_COLUMNS = ("county_fips", SOURCE_COUNT_COLUMN, TELEHEALTH_ONLY_COLUMN)
_LOCATION_COLUMNS = (*_REQUIRED_LOCATION_COLUMNS, *_OPTIONAL_LOCATION_COLUMNS)
_REQUIRED_ADDRESS_COLUMNS = ",".join("a." + compact_identifier(name) for name in _REQUIRED_LOCATION_COLUMNS)
_ADDRESS_COLUMNS = (
    _REQUIRED_ADDRESS_COLUMNS
    + ",county_fips::text AS county_fips,source_count::integer AS source_count,"
    + "COALESCE(is_telehealth_only,false)::boolean AS is_telehealth_only"
)
_PUBLIC_STAGED_COLUMNS = (*_LOCATION_COLUMNS, "geo", "canonical_network_ids", "max_network_score", "network_scores")
_STAGED_COLUMNS = (*_PUBLIC_STAGED_COLUMNS, *LOO_CARRY_COLUMNS, *OFFICE_STAGED_CARRY_COLUMNS)
_COLUMNS = (*_PUBLIC_STAGED_COLUMNS, *PROVIDER_FACT_COLUMNS, ZIP5_VALID_COLUMN, *OFFICE_KEY_COLUMNS)
_CITY_INDEX = TABLE + "_city_page"
_NETWORK_INDEX = TABLE + "_networks"
_DEFAULT_SCORE_INDEX = TABLE + "_gn_def45"
_TAXONOMY_SCORE_INDEX = TABLE + "_gn_tax_def45"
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


def _is_valid_npi_input(value) -> bool:
    return (
        type(value) is dict
        and set(value) == {"origin_lineage_id", "origin_generation", "published_at"}
        and type(value["origin_lineage_id"]) is str
        and type(value["origin_generation"]) is int
        and type(value["published_at"]) is str
    )


def _descriptor(receipt):
    """Validate and normalize one network_geo_search readiness receipt."""
    optional_keys = {
        "scores_populated",
        "zip5_valid_populated",
        "provider_facts_populated",
        "source_count_populated",
        "telehealth_only_populated",
        "npi_input",
    }
    _require(
        type(receipt) is dict
        and _FIELDS <= set(receipt) <= (_FIELDS | {"table_oid"} | optional_keys)
        and type(receipt.get("scores_populated", True)) is bool
        and type(receipt.get("zip5_valid_populated", False)) is bool
        and type(receipt.get("provider_facts_populated", False)) is bool
        and type(receipt.get("source_count_populated", False)) is bool
        and type(receipt.get("telehealth_only_populated", False)) is bool
        and ("npi_input" not in receipt or _is_valid_npi_input(receipt["npi_input"]))
        and receipt["contract"] in (CONTRACT, V2_CONTRACT, LEGACY_CONTRACT)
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
    extra_by_key = {key: receipt[key] for key in optional_keys if key in receipt}
    return {
        **{key: receipt[key] for key in _FIELDS},
        **extra_by_key,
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


_INDEX_PREDICATE_PROFILE = (
    "type=ANY ARRAY['primary','secondary','practice','site'] "
    "AND COALESCE(address_precision,'')<>'city_zip' AND lat IS NOT NULL AND long IS NOT NULL"
)


def _normalize_geo_index_definition(definition: str) -> str:
    """Normalize only native deparser string-expression casts, preserving numeric and non-text casts."""
    normalized = re.sub(r"('(?:''|[^'])*')::(?:character varying|text)\b", r"\1", definition)
    normalized = re.sub(r"(\]\s*\)*)::(?:character varying|text)\[\]", r"\1", normalized)
    normalized = re.sub(r'(\(\s*"?type"?\s*\))::(?:character varying|text)\b', r"\1", normalized)
    normalized = re.sub(
        r'(COALESCE\s*\(\s*"?address_precision"?\s*,\s*\'\'\s*\)\s*\)*)::(?:character varying|text)\b',
        r"\1",
        normalized,
    )
    return re.sub(
        r'[()\s"]+',
        "",
        normalized.replace("public.gist__intbig_ops", "gist__intbig_ops").replace(
            "public.gin__int_ops", "gin__int_ops"
        ),
    )


def _is_matching_index_definition(actual: str, expected: str) -> bool:
    """Require both single-quoted literals and normalized structure to match the same expected profile."""
    return re.findall(r"'(?:''|[^'])*'", actual) == re.findall(
        r"'(?:''|[^'])*'", expected
    ) and _normalize_geo_index_definition(actual) == _normalize_geo_index_definition(expected)


def _require_index_profile(descriptor):
    table = descriptor["scope"]["schema_name"] + "." + TABLE
    is_scored = descriptor.get("contract") in (CONTRACT, V2_CONTRACT)
    if is_scored:
        gn_allowed = (
            f"CREATE INDEX {TABLE}_gn ON {table} USING gist(geo,canonical_network_ids gist__intbig_ops) "
            f"INCLUDE(max_network_score) WHERE {_INDEX_PREDICATE_PROFILE}",
            f"CREATE INDEX {TABLE}_gn ON {table} USING gist(geo,canonical_network_ids "
            f"gist__intbig_ops (siglen='{GIST_GN_COMPACT_SIGLEN}')) "
            f"INCLUDE(max_network_score) WHERE {_INDEX_PREDICATE_PROFILE}",
            f"CREATE INDEX {TABLE}_gn ON {table} USING gist(geo,canonical_network_ids "
            f"gist__intbig_ops (siglen='{GIST_GN_COMPACT_SIGLEN}')) "
            f"INCLUDE(max_network_score) WITH (buffering=off, fillfactor='100') WHERE {_INDEX_PREDICATE_PROFILE}",
        )
    else:
        gn_allowed = (
            f"CREATE INDEX {TABLE}_gn ON {table} USING gist(geo,canonical_network_ids gist__intbig_ops) "
            f"WHERE {_INDEX_PREDICATE_PROFILE}",
        )
    allowed_by_name = {
        TABLE + "_pkey": (
            f"CREATE UNIQUE INDEX {TABLE}_pkey ON {table} USING btree(location_key)",
            f"CREATE UNIQUE INDEX {TABLE}_pkey ON {table} USING btree(location_key) WITH (fillfactor='100')",
        ),
        TABLE + "_gn": gn_allowed,
    }
    for index in descriptor["indexes"]:
        _require(any(_is_matching_index_definition(index["definition"], exp) for exp in allowed_by_name[index["name"]]))


def _require_built_geo_indexes(indexes, schema_name: str) -> None:
    """Verify all six newly built geo-search indexes exist, are valid, and carry expected siglen/storage profiles."""
    expected_names = {
        TABLE + "_pkey",
        TABLE + "_gn",
        _DEFAULT_SCORE_INDEX,
        _TAXONOMY_SCORE_INDEX,
        _NETWORK_INDEX,
        _CITY_INDEX,
    }
    by_name = {index["name"]: index for index in indexes}
    _require(expected_names <= set(by_name))
    for name in expected_names:
        actual = by_name[name]
        _require(all(actual.get(flag) is True for flag in ("indisvalid", "indisready", "indislive")))
    table = schema_name + "." + TABLE
    gist_opts = "WITH (buffering=off, fillfactor='100')"
    expected_gn = (
        f"CREATE INDEX {TABLE}_gn ON {table} USING gist("
        f"geo,canonical_network_ids gist__intbig_ops (siglen='{GIST_GN_COMPACT_SIGLEN}')) "
        f"INCLUDE(max_network_score) {gist_opts} WHERE {_INDEX_PREDICATE_PROFILE}"
    )
    _require(_is_matching_index_definition(by_name[TABLE + "_gn"]["definition"], expected_gn))
    expected_tax = (
        f"CREATE INDEX {_TAXONOMY_SCORE_INDEX} ON {table} USING gist("
        f"geo,canonical_network_ids gist__intbig_ops (siglen='{GIST_GN_COMPACT_SIGLEN}'),"
        f"taxonomy_array gist__intbig_ops (siglen='{GIST_TAXONOMY_SIGLEN}')) "
        f"{gist_opts} WHERE {_INDEX_PREDICATE_PROFILE} AND max_network_score>={DEFAULT_MIN_ADDRESS_SCORE}"
    )
    _require(_is_matching_index_definition(by_name[_TAXONOMY_SCORE_INDEX]["definition"], expected_tax))
    expected_default = (
        f"CREATE INDEX {_DEFAULT_SCORE_INDEX} ON {table} USING gist("
        f"geo,canonical_network_ids gist__intbig_ops (siglen='{GIST_GN_COMPACT_SIGLEN}')) "
        f"{gist_opts} WHERE {_INDEX_PREDICATE_PROFILE} AND max_network_score>={DEFAULT_MIN_ADDRESS_SCORE}"
    )
    _require(_is_matching_index_definition(by_name[_DEFAULT_SCORE_INDEX]["definition"], expected_default))
    expected_pkey = f"CREATE UNIQUE INDEX {TABLE}_pkey ON {table} USING btree(location_key) WITH (fillfactor='100')"
    _require(_is_matching_index_definition(by_name[TABLE + "_pkey"]["definition"], expected_pkey))
    expected_gin = (
        f"CREATE INDEX {_NETWORK_INDEX} ON {table} USING gin(canonical_network_ids gin__int_ops) WITH (fastupdate=off)"
    )
    _require(_is_matching_index_definition(by_name[_NETWORK_INDEX]["definition"], expected_gin))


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
                       THEN 'text'
                       WHEN attname='source_count' AND atttypid IN ('int2'::regtype,'int4'::regtype)
                       THEN 'integer' ELSE format_type(atttypid,atttypmod) END AS type_name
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


async def _has_source_count_column(connection, layout) -> bool:
    """Return True when every compact address source relation exposes an integer source_count column."""
    for relation in (layout.base, *((layout.custom,) if layout.custom is not None else ())):
        present = await connection.fetchval(
            "SELECT EXISTS(SELECT FROM pg_attribute WHERE attrelid=to_regclass($1::text) "
            "AND attname=$2 AND attnum>0 AND NOT attisdropped AND atttypid IN ('int2'::regtype,'int4'::regtype))",
            _qualified(relation),
            SOURCE_COUNT_COLUMN,
        )
        if not present:
            return False
    return True


async def _has_telehealth_only_column(connection, layout) -> bool:
    """Return True when any compact address source relation exposes a boolean is_telehealth_only column."""
    for relation in (layout.base, *((layout.custom,) if layout.custom is not None else ())):
        present = await connection.fetchval(
            "SELECT EXISTS(SELECT FROM pg_attribute WHERE attrelid=to_regclass($1::text) "
            "AND attname=$2 AND attnum>0 AND NOT attisdropped AND atttypid='bool'::regtype)",
            _qualified(relation),
            TELEHEALTH_ONLY_COLUMN,
        )
        if present:
            return True
    return False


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


def _with_optional_geo_search_columns(rows: str) -> str:
    """Use each source heap's own county_fips, source_count, and is_telehealth_only, or typed defaults."""
    return (
        "SELECT office.* FROM (VALUES (NULL::text,NULL::integer,FALSE::boolean)) "
        f"AS legacy(county_fips,source_count,is_telehealth_only) CROSS JOIN LATERAL ({rows}) office"
    )


def _office_page_arms(layout):
    return office_page_arms_with_loo_sql(layout, _REQUIRED_ADDRESS_COLUMNS, _LOCATION_COLUMNS)


def _batch_ctes(layout, *, has_after=False):
    """Read one ordered key range across the selected edge artifacts."""
    columns = ",".join(
        "a." + compact_identifier(name)
        for name in (*_LOCATION_COLUMNS, *LOO_CARRY_COLUMNS, *OFFICE_STAGED_CARRY_COLUMNS)
    )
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
    columns = ",".join(compact_identifier(name) for name in _STAGED_COLUMNS)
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
    columns = ",".join(
        "a." + compact_identifier(name)
        for name in (*_LOCATION_COLUMNS, *LOO_CARRY_COLUMNS, *OFFICE_STAGED_CARRY_COLUMNS)
    )
    target_columns = ",".join(compact_identifier(name) for name in _STAGED_COLUMNS)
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


async def _has_staged_populated_scores(connection, staged_table: str, inserted: int) -> bool:
    """Return True when the staged projection carries at least one populated v5 score or is empty."""
    if inserted == 0:
        return True
    return bool(
        await connection.fetchval(
            f"SELECT EXISTS(SELECT 1 FROM ONLY {staged_table} "
            "WHERE _loo_global_logit IS NOT NULL AND confidence_score IS NOT NULL)"
        )
    )


async def _populate_staged_rows(connection, copy_target, staged, layout):
    """Populate staged rows via cutover-safe parallel ctid waves, falling back to paged inserts."""
    from process import network_phase_transactions as phases
    from process.network_geo_search_staged_parallel import populate_staged_geo_search_parallel

    async with build_settings_scope(connection):
        inserted = await populate_staged_geo_search_parallel(
            connection,
            copy_target.schema_name,
            staged,
            layout,
            required_cols_sql=_REQUIRED_ADDRESS_COLUMNS,
            display_cols=_LOCATION_COLUMNS,
            staged_columns=_STAGED_COLUMNS,
            geo_expr=_GEO,
        )
        if inserted is not None:
            return inserted
        pinned_base = await phases.phase_address_heap(connection, layout.base)
        fallback_layout = replace_compact_layout_base(layout, pinned_base)
        if len(fallback_layout.artifacts) == 1:
            return await _insert_single_artifact_projection(
                connection, copy_target.schema_name, staged, fallback_layout
            )
        return await _insert_projection(connection, staged, fallback_layout)


async def _drop_geo_projection_tables(connection, schema_name: str, *, staged: str, table: str) -> None:
    """Drop prior geo-search output and scratch tables before building a fresh projection."""
    from process.network_geo_search_delta import DELTA_STAGE_TABLES

    schema_sql = compact_identifier(schema_name)
    scratch_names = (
        LOO_SCORES_TABLE,
        NPI_ENRICHMENT_TABLE,
        TABLE + "_net_agg",
        *DELTA_STAGE_TABLES,
        *OFFICE_STAGE_TABLES,
    )
    scratch_sql = ",".join(schema_sql + "." + compact_identifier(name) for name in scratch_names)
    await connection.execute(f"DROP TABLE IF EXISTS {staged},{table},{scratch_sql}")


def _geo_projection_shape_clauses(layout: CompactNetworkLayout) -> tuple[str, str]:
    """Return WITH NO DATA shape clauses for staged and final network_geo_search tables."""
    staged_shape_query = (
        f"SELECT {_ADDRESS_COLUMNS},{_GEO} AS geo,ARRAY[]::integer[] AS canonical_network_ids,"
        f"0::smallint AS max_network_score,ARRAY[]::smallint[] AS network_scores,{loo_carry_shape_select_sql()},"
        f"{office_carry_shape_select_sql()} "
        f"FROM ONLY {_qualified(layout.base)} a"
    )
    table_shape_query = (
        f"SELECT {_ADDRESS_COLUMNS},{_GEO} AS geo,ARRAY[]::integer[] AS canonical_network_ids,"
        "0::smallint AS max_network_score,ARRAY[]::smallint[] AS network_scores,"
        "NULL::integer AS entity_type_code,NULL::integer[] AS primary_taxonomy_array,"
        "false AS npi_exists,true AS zip5_valid,"
        "NULL::uuid AS office_key,false AS shares_office,NULL::text[] AS office_location_keys "
        f"FROM ONLY {_qualified(layout.base)} a"
    )
    return (
        f"AS {_with_optional_geo_search_columns(staged_shape_query)} WITH NO DATA",
        f"AS {_with_optional_geo_search_columns(table_shape_query)} WITH NO DATA",
    )


async def _build_projection(
    connection, copy_target, layout, *, index_pool=None, control_schema=None, concurrent_index_work=None
):
    """Stage compact offices, compute sorted LOO projection, and build geo-search indexes."""
    from process import network_phase_transactions as phases
    from process.registry_network_import_progress import network_publication_step

    await network_publication_step("Preparing geographic search")
    table = compact_identifier(copy_target.schema_name) + "." + compact_identifier(TABLE)
    staged = compact_identifier(copy_target.schema_name) + "." + compact_identifier(TABLE + "_staged")
    staged_shape, table_shape = _geo_projection_shape_clauses(layout)
    await _drop_geo_projection_tables(connection, copy_target.schema_name, staged=staged, table=table)
    await connection.execute(f"CREATE UNLOGGED TABLE {staged} WITH (autovacuum_enabled = false) {staged_shape}")
    await connection.execute(f"CREATE TABLE {table} WITH (autovacuum_enabled = false) {table_shape}")
    await connection.execute(
        f"ALTER TABLE {table} "
        "ALTER COLUMN location_key SET NOT NULL, "
        "ALTER COLUMN canonical_network_ids SET NOT NULL, "
        "ALTER COLUMN npi_exists SET NOT NULL, "
        "ALTER COLUMN zip5_valid SET NOT NULL, "
        "ALTER COLUMN shares_office SET NOT NULL, "
        "ADD CHECK(address_key IS NULL OR office_key IS NOT NULL), "
        "ADD CHECK(cardinality(canonical_network_ids)>0 AND array_position(canonical_network_ids,NULL) IS NULL)"
    )
    staged_result = await _populate_staged_rows(connection, copy_target, staged, layout)
    inserted = int(staged_result)
    await commit_phase(connection)
    current_base = await phases.phase_address_heap(connection, layout.base)
    has_precomputed_scores = getattr(staged_result, "has_populated_scores", None)
    has_populated_scores = (
        bool(has_precomputed_scores)
        if has_precomputed_scores is not None
        else await _has_staged_populated_scores(connection, staged, inserted)
    )
    copied_status, enrichment = await copy_geo_search_with_loo_scores(
        connection,
        table,
        staged,
        replace_compact_layout_base(layout, current_base),
        control_schema=control_schema,
        expected_staged_rows=inserted,
        drop_staged_after_copy=True,
        has_legacy_null_logits=getattr(staged_result, "has_legacy_null_logits", None),
    )
    _require(int(copied_status.removeprefix("INSERT 0 ")) == inserted)
    await connection.execute(f"DROP TABLE IF EXISTS {staged}")
    await _build_geo_search_index(
        connection,
        table,
        **({"index_pool": index_pool} if index_pool is not None else {}),
        **({"concurrent_index_work": concurrent_index_work} if concurrent_index_work is not None else {}),
    )
    return inserted, enrichment, has_populated_scores


async def _build_geo_search_index(connection, qualified_table, *, index_pool=None, concurrent_index_work=None):
    from process.registry_network_import_progress import network_publication_step

    await network_publication_step("Building geographic search index", unit="index", total=6)
    jobs = lpt_geo_index_jobs(
        qualified_table,
        table_name=TABLE,
        predicate=_PREDICATE,
        default_min_score=DEFAULT_MIN_ADDRESS_SCORE,
        default_score_index=_DEFAULT_SCORE_INDEX,
        taxonomy_score_index=_TAXONOMY_SCORE_INDEX,
        city_index=_CITY_INDEX,
        network_index=_NETWORK_INDEX,
    )
    parallel_options_by_name = {"table_name": TABLE, "index_pool": index_pool}
    if concurrent_index_work is not None:
        parallel_options_by_name["coordinator_work"] = concurrent_index_work
    built_index_count = await build_geo_search_indexes_parallel(
        connection, qualified_table, jobs, **parallel_options_by_name
    )
    if not built_index_count:
        for job in jobs:
            async with build_settings_scope(connection, extra_settings=job.extra_settings):
                await connection.execute(job.statement)
        async with build_settings_scope(connection):
            await connection.execute(f"ALTER TABLE {qualified_table} ADD PRIMARY KEY USING INDEX {TABLE}_pkey")
            await connection.execute(f"ANALYZE {qualified_table}")
    await network_publication_step("Building geographic search index", unit="index", done=6, total=6)


def _has_verified_full_ref_generations(
    ref_gens_before: dict[str, list[object]] | None,
    ref_gens_after: dict[str, list[object]],
    ref_observations: Sequence[dict[str, list[object]]],
    enrichment: Mapping[str, object],
) -> bool:
    if ref_gens_before is None or ref_gens_after != ref_gens_before:
        return False
    has_nucc = bool(enrichment.get("has_nucc_table"))
    has_tiger = bool(enrichment.get("zip5_valid_populated"))
    if (has_nucc and "nucc" not in ref_gens_after) or (has_tiger and "tiger" not in ref_gens_after):
        return False
    if (has_nucc or has_tiger) and not ref_observations:
        return False
    return all(obs == ref_gens_before for obs in ref_observations)


def _record_projection_readiness_extras(
    readiness_extras: dict | None,
    delta_chain_depth: int,
    enrichment: dict,
    *,
    has_verified_ref_generations: bool,
    ref_generations_by_importer,
) -> None:
    if readiness_extras is None:
        return
    readiness_extras["geo_search_delta_chain_depth"] = delta_chain_depth
    if enrichment.get("loo_plan_summary") is not None:
        readiness_extras["geo_search_loo_plan"] = enrichment["loo_plan_summary"]
    if has_verified_ref_generations:
        readiness_extras["geo_search_ref_generations_verified"] = True
    if ref_generations_by_importer:
        readiness_extras["geo_search_ref_generations"] = ref_generations_by_importer


async def _build_full_geo_projection_with_refs(connection, copy_target, layout, readiness_extras, projection_options):
    from contextlib import nullcontext

    from process import network_phase_transactions as phases
    from process.network_geo_search_delta import read_geo_ref_generations
    from process.network_geo_search_parallel import ref_generation_observation_scope

    ref_gens_before, obs_scope = None, nullcontext([])
    if readiness_extras is not None:
        pinned_base_before = await phases.phase_address_heap(connection, layout.base)
        ref_gens_before = await read_geo_ref_generations(connection, pinned_base_before.schema_name)
        obs_scope = ref_generation_observation_scope(pinned_base_before.schema_name)
    with obs_scope as ref_observations:
        count, enrichment, has_populated_scores = await _build_projection(
            connection, copy_target, layout, **projection_options
        )
    ref_generations_by_importer, has_verified_ref_generations = None, False
    if readiness_extras is not None:
        pinned_base_after = await phases.phase_address_heap(connection, layout.base)
        ref_gens_after = await read_geo_ref_generations(connection, pinned_base_after.schema_name)
        has_verified_ref_generations = _has_verified_full_ref_generations(
            ref_gens_before, ref_gens_after, ref_observations, enrichment
        )
        if has_verified_ref_generations and ref_gens_after:
            ref_generations_by_importer = ref_gens_after
    return count, enrichment, has_populated_scores, ref_generations_by_importer, has_verified_ref_generations


async def _build_or_carry_projection(
    connection,
    copy_target,
    layout,
    *,
    has_source_count,
    has_telehealth_only=False,
    predecessor_context,
    readiness_extras,
    projection_options,
):
    """Build or incrementally carry the network geo search projection and record ref-generation provenance."""
    from dataclasses import replace

    from process.network_geo_search_delta import try_build_incremental_geo_projection

    delta_context = (
        replace(predecessor_context, has_telehealth_only=has_telehealth_only)
        if predecessor_context is not None
        else None
    )
    delta_result = await try_build_incremental_geo_projection(
        connection,
        copy_target,
        layout,
        predecessor_context=delta_context,
        has_source_count=has_source_count,
        **projection_options,
    )
    if delta_result is not None:
        count, enrichment, has_populated_scores, delta_chain_depth = delta_result
        ref_generations_by_importer = enrichment.get("ref_generations")
        has_verified_ref_generations = True
    else:
        delta_chain_depth = 0
        (
            count,
            enrichment,
            has_populated_scores,
            ref_generations_by_importer,
            has_verified_ref_generations,
        ) = await _build_full_geo_projection_with_refs(
            connection, copy_target, layout, readiness_extras, projection_options
        )
    _record_projection_readiness_extras(
        readiness_extras,
        delta_chain_depth,
        enrichment,
        has_verified_ref_generations=has_verified_ref_generations,
        ref_generations_by_importer=ref_generations_by_importer,
    )
    return count, enrichment, has_populated_scores


def _build_geo_descriptor(
    copy_target,
    layout,
    indexes,
    *,
    count,
    has_populated_scores,
    has_source_count,
    has_telehealth_only=False,
    enrichment,
):
    descriptor_by_field = {
        "contract": CONTRACT,
        "scope": {field: getattr(copy_target, field) for field in _SCOPE_FIELDS},
        "table_name": TABLE,
        "row_count": count,
        "sources": json.loads(json.dumps(asdict(layout))),
        # Keep the spatial receipt readable by readers that predate city, network and taxonomy indexes.
        "indexes": [
            {field: index_record[field] for field in ("name", *_INDEX_FIELDS)}
            for index_record in indexes
            if index_record["name"] not in (_CITY_INDEX, _NETWORK_INDEX, _DEFAULT_SCORE_INDEX, _TAXONOMY_SCORE_INDEX)
        ],
    }
    if not has_populated_scores:
        descriptor_by_field["scores_populated"] = False
    if has_source_count:
        descriptor_by_field["source_count_populated"] = True
    if has_telehealth_only:
        descriptor_by_field["telehealth_only_populated"] = True
    if enrichment["zip5_valid_populated"]:
        descriptor_by_field["zip5_valid_populated"] = True
    if enrichment["provider_facts_populated"] and enrichment["npi_input"] is not None:
        descriptor_by_field["provider_facts_populated"] = True
        descriptor_by_field["npi_input"] = enrichment["npi_input"]
    descriptor_by_field["sha256"] = _digest(descriptor_by_field)
    return descriptor_by_field


async def prepare_network_geo_search(
    connection,
    copy_target,
    layout,
    *,
    index_pool=None,
    control_schema=None,
    concurrent_index_work=None,
    predecessor_context=None,
    readiness_extras=None,
):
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
        from process import network_phase_transactions as phases

        current_base = await phases.phase_address_heap(connection, layout.base)
        pinned_layout = replace_compact_layout_base(layout, current_base)
        has_source_count = await _has_source_count_column(connection, pinned_layout)
        has_telehealth_only = await _has_telehealth_only_column(connection, pinned_layout)
        projection_options_by_name = {"index_pool": index_pool, "control_schema": control_schema}
        if concurrent_index_work is not None:
            projection_options_by_name["concurrent_index_work"] = concurrent_index_work
        count, enrichment, has_populated_scores = await _build_or_carry_projection(
            connection,
            copy_target,
            layout,
            has_source_count=has_source_count,
            has_telehealth_only=has_telehealth_only,
            predecessor_context=predecessor_context,
            readiness_extras=readiness_extras,
            projection_options=projection_options_by_name,
        )
        qualified_table = compact_identifier(copy_target.schema_name) + "." + TABLE
        indexes = await _index_records(connection, qualified_table)
        descriptor_by_field = _build_geo_descriptor(
            copy_target,
            layout,
            indexes,
            count=count,
            has_populated_scores=has_populated_scores,
            has_source_count=has_source_count,
            has_telehealth_only=has_telehealth_only,
            enrichment=enrichment,
        )
        require_geo_search_index_records(indexes, descriptor_by_field)
        _require_built_geo_indexes(indexes, copy_target.schema_name)
        return descriptor_by_field
