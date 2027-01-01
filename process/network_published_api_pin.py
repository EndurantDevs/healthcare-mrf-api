# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Read published network routing using schema-qualified relation names."""

import re
from collections import OrderedDict

import asyncpg

from process.entity_address_retained_names import LIVE_ADDRESS_NAME_IN_SNAPSHOT
from process.network_address_projection import _identifier
from process.network_approved_membership_source import ApprovedMembershipSource
from process.network_compact_layout import (
    CompactAddressRelation,
    CompactEdgeArtifact,
    CompactNetworkLayout,
    is_independent_network_candidate,
)
from process.network_serving_read import (
    NetworkServingReadUnavailable,
    _object,
    _pinned_address_columns_sql,
    _pinned_manifest,
)

_PIN_TABLE_CASE = (
    "CASE WHEN candidate.validation_json#>>'{{serving_readiness,component}}'='compact_network_serving' "
    "THEN 'network_slice_ref' ELSE 'network_membership' END"
)

_PUBLISHED_SQL = """SELECT jsonb_build_object(
 'candidate_id',candidate.candidate_id,'dataset_id',candidate.dataset_id,
 'schema_id',candidate.schema_id,'producer_id',candidate.producer_id,
 'schema_name',candidate.schema_name,'schema_revision',candidate.schema_revision,
 'source_generations',candidate.source_generations,
 'approved_custom_revision',candidate.approved_custom_revision,
 'expected_head',candidate.expected_head,'expected_rows',candidate.expected_rows,
 'accepted_rows',candidate.accepted_rows,'index_ready',candidate.index_ready,
 'source_recipes_json',candidate.source_recipes_json,
 'validation_json',candidate.validation_json)::text AS candidate_json,
 jsonb_build_object('candidate_id',manifest.candidate_id,'generation_id',manifest.generation_id,
 'schema_revision',manifest.schema_revision,'source_generations',manifest.source_generations,
 'approved_custom_revision',manifest.approved_custom_revision,
 'manifest_sha256',manifest.manifest_sha256,'eligible',manifest.eligible)::text AS manifest_json,
 {approved_rows} AS approved_rows,
 (SELECT {address_heap} FROM (SELECT candidate.validation_json#>'{{serving_readiness,address_artifact}}' AS artifact) a
  WHERE a.artifact->>'contract'='network_address_artifact.postgres.v1' AND a.artifact->>'revision'='2') AS address_heap,
 {geo_search_npi_current} AS geo_search_npi_current,
 {address_columns} AS address_columns
 FROM (
  SELECT manifest.* FROM {control}.network_serving_manifest manifest
  WHERE manifest.generation_id=coalesce($1::bigint,
   (SELECT generation_id FROM {control}.network_serving_control WHERE id=1))
  AND manifest.eligible
  OFFSET 0
 ) manifest
 JOIN {control}.network_membership_candidate candidate USING(candidate_id)
 WHERE manifest.eligible AND candidate.state='published'
 AND CASE WHEN current_setting('transaction_isolation') IN ('repeatable read','serializable') THEN true
  ELSE query_to_xml(format('SELECT 1 FROM ONLY %I.%I WHERE false',candidate.schema_name,{pin_table}),true,true,'') IS NOT NULL END
 AND coalesce(octet_length(candidate.validation_json::text),0)<=1048576
 AND octet_length(candidate.source_generations::text)<=1048576
 AND coalesce(octet_length(candidate.source_recipes_json::text),0)<=1048576
 AND octet_length(manifest.source_generations::text)<=1048576"""

# A row-free read holds the selected table until the office query finishes, even if it runs later.
_ADDRESS_HEAP_SQL = """(SELECT jsonb_build_object(
 'authority',to_regclass(names.authority) IS NOT NULL,
 'live',to_regclass(names.live) IS NOT NULL,
 'current',CASE WHEN to_regclass(names.authority) IS NOT NULL AND {live_in_snapshot}
  THEN coalesce((xpath('/row/is_current/text()',query_to_xml(format(
   'SELECT origin_lineage_id=%L::uuid AND origin_generation=%L::bigint AND published_at=%L::timestamptz '
   'AS is_current FROM %s WHERE singleton',a.artifact#>>'{{authority,origin_lineage_id}}',
   a.artifact#>>'{{authority,origin_generation}}',a.artifact#>>'{{authority,published_at}}',names.authority),
   true,true,'')))[1]::text::boolean,false) ELSE false END,
 'retained',CASE WHEN to_regclass(names.retained) IS NULL THEN false ELSE
  query_to_xml(format('SELECT FROM ONLY %s WHERE false',names.retained),true,true,'') IS NOT NULL END)
 FROM (SELECT format('%I.entity_address_result_generation',a.artifact#>>'{{table,schema_name}}') AS authority,
  format('%I.%I',a.artifact#>>'{{table,schema_name}}',a.artifact#>>'{{table,table_name}}') AS live,
  format('%I.%I',a.artifact#>>'{{retained_table,schema_name}}',a.artifact#>>'{{retained_table,table_name}}') AS retained) names
 WHERE CASE WHEN to_regclass(names.retained) IS NOT NULL OR to_regclass(names.live) IS NULL THEN true
  ELSE query_to_xml(format('SELECT FROM ONLY %s WHERE false',names.live),true,true,'') IS NOT NULL END)""".format(
    live_in_snapshot=LIVE_ADDRESS_NAME_IN_SNAPSHOT.format(
        qualified="names.live", table="a.artifact#>>'{table,table_name}'", schema="a.artifact#>>'{table,schema_name}'"
    )
)


_GEO_SEARCH_NPI_CURRENT_SQL = """(SELECT CASE
 WHEN candidate.validation_json#>>'{serving_readiness,geo_search,provider_facts_populated}'<>'true'
  OR candidate.validation_json#>>'{serving_readiness,geo_search,npi_input,origin_lineage_id}' IS NULL
  OR candidate.validation_json#>>'{serving_readiness,geo_search,npi_input,origin_generation}' IS NULL
  OR candidate.validation_json#>>'{serving_readiness,geo_search,npi_input,published_at}' IS NULL THEN false
 ELSE (SELECT CASE
  WHEN npi_gen.oid IS NOT NULL
   AND coalesce(has_table_privilege(npi_gen.oid,'SELECT'),false)
  THEN coalesce((xpath('/row/ok/text()',query_to_xml(format(
   'SELECT origin_lineage_id=%L::uuid AND origin_generation=%L::bigint AND published_at=%L::timestamptz AS ok '
   'FROM %s LIMIT 1',
   candidate.validation_json#>>'{serving_readiness,geo_search,npi_input,origin_lineage_id}',
   candidate.validation_json#>>'{serving_readiness,geo_search,npi_input,origin_generation}',
   candidate.validation_json#>>'{serving_readiness,geo_search,npi_input,published_at}',
   npi_gen.oid::regclass::text),
   true,true,'')))[1]::text::boolean,false)
  ELSE false END
  FROM (SELECT coalesce(
   to_regclass(format('%I.npi_result_generation',
    coalesce(candidate.validation_json#>>'{serving_readiness,geo_search,sources,base,schema_name}','mrf'))),
   to_regclass('mrf.npi_result_generation')) AS oid) npi_gen)
 END)"""


_APPROVED_ROWS_SQL = """(SELECT coalesce(sum(jsonb_array_length(record_json->'memberships_json')),0)::bigint
  FROM {control}.registry_approved_record WHERE approved_revision=candidate.approved_custom_revision
   AND record_kind='membership' AND record_json->'archived'='false'::jsonb)"""


def published_api_pin_statement(control_schema, *, approved=True):
    """Select the published pointer, optionally including its approved membership rows."""
    control = _identifier(control_schema)
    approved_rows = _APPROVED_ROWS_SQL.format(control=control) if approved else "NULL::bigint"
    return _PUBLISHED_SQL.format(
        control=control,
        approved_rows=approved_rows,
        address_heap=_ADDRESS_HEAP_SQL,
        geo_search_npi_current=_GEO_SEARCH_NPI_CURRENT_SQL,
        address_columns=_pinned_address_columns_sql(),
        pin_table=_PIN_TABLE_CASE,
    )


def _named_relation(document):
    return CompactAddressRelation(document["schema_name"], document["table_name"])


def _bind_layout_extensions(layout, schema, serving, search, *, geo_search_npi_current: bool = False):
    slice_version = serving.get("slice_contract_version", 1)
    if slice_version != 1:
        from process.network_compact_layout import bind_compact_slice_contract

        bind_compact_slice_contract(
            layout, slice_version, has_dict_network_ids=(serving.get("office_dict_network_ids") is True)
        )
    if type(search) is dict:
        from process.network_compact_layout import bind_compact_geo_search
        from process.network_geo_search import CONTRACT as GEO_SEARCH_V3_CONTRACT
        from process.network_geo_search import V2_CONTRACT as GEO_SEARCH_V2_CONTRACT

        bind_compact_geo_search(layout, CompactAddressRelation(schema, search["table_name"]))
        object.__setattr__(layout, "_city_search", serving.get("city_search") is True)
        object.__setattr__(layout, "_network_search", serving.get("network_search") is True)
        object.__setattr__(
            layout,
            "_geo_search_has_office_key",
            serving.get("geo_search_office_key") is True,
        )
        object.__setattr__(
            layout,
            "_geo_search_has_address_scores",
            search.get("contract") in (GEO_SEARCH_V2_CONTRACT, GEO_SEARCH_V3_CONTRACT)
            and search.get("scores_populated", True) is True,
        )
        object.__setattr__(
            layout,
            "_geo_search_has_zip5_valid",
            search.get("contract") == GEO_SEARCH_V3_CONTRACT and search.get("zip5_valid_populated") is True,
        )
        object.__setattr__(
            layout,
            "_geo_search_has_provider_facts",
            search.get("contract") == GEO_SEARCH_V3_CONTRACT
            and search.get("provider_facts_populated") is True
            and bool(geo_search_npi_current),
        )
        object.__setattr__(
            layout,
            "_geo_search_has_source_count",
            search.get("contract") == GEO_SEARCH_V3_CONTRACT and search.get("source_count_populated") is True,
        )
        object.__setattr__(
            layout,
            "_geo_search_has_telehealth_only",
            search.get("contract") == GEO_SEARCH_V3_CONTRACT and search.get("telehealth_only_populated") is True,
        )
    if type(serving.get("network_stats")) is dict:
        from process.network_compact_layout import bind_compact_network_stats
        from process.network_stats_contract import SUMMARY_TABLE

        raw_indexes = serving["network_stats"].get("indexes") or ()
        present_names = {entry.get("name") for entry in raw_indexes if type(entry) is dict}
        has_gin = {f"{SUMMARY_TABLE}_states_gin_idx", f"{SUMMARY_TABLE}_core_states_gin_idx"} <= present_names
        bind_compact_network_stats(layout, schema, state_gin=has_gin)
    return layout


def _artifact_retained_base(artifact, default_schema: str):
    """Return the declared rev-2 retained base table relation when present on the address artifact."""
    retained_ref = artifact.get("retained_table")
    if type(retained_ref) is not dict or not isinstance(retained_ref.get("table_name"), str):
        return None
    schema_name = retained_ref.get("schema_name")
    return CompactAddressRelation(
        schema_name if isinstance(schema_name, str) and schema_name else default_schema,
        retained_ref["table_name"],
    )


def published_network_layout(
    candidate,
    *,
    retained_base_name=None,
    geo_search_npi_current: bool = False,
    is_base_resolved: bool = False,
):
    """Decode the published layout while accepting historical metadata's extra fields."""
    if candidate["validation_json"] is None:
        return None
    report = _object(candidate["validation_json"])
    serving = _object(report["serving_readiness"])
    if serving.get("component") != "compact_network_serving":
        return None
    schema = candidate["schema_name"]
    search = serving.get("geo_search")
    sources_by_kind = search.get("sources") if type(search) is dict else None
    address = _object(report["address_source"])
    artifact = _object(serving["address_artifact"])
    namespace = artifact.get("namespace", {})
    table = artifact.get("table", {})
    artifact_base = CompactAddressRelation(
        namespace.get("name", address["schema_name"]), table.get("table_name", table.get("name", address["table_name"]))
    )
    artifact_retained = _artifact_retained_base(artifact, artifact_base.schema_name)
    if type(sources_by_kind) is dict:
        base = _named_relation(sources_by_kind["base"])
        custom = None if sources_by_kind.get("custom") is None else _named_relation(sources_by_kind["custom"])
    else:
        base = artifact_base
        direct = report.get("compact_custom_offices") or {}
        carriers = report.get("compact_address_carriers") or {}
        has_custom = direct.get("custom_pair_count", 0) > 0 or carriers.get("materialized_address_rows", 0) > 0
        custom = CompactAddressRelation(schema, "entity_address_unified") if has_custom else None
    if retained_base_name is not None and (base == artifact_base or base == artifact_retained):
        # A pinned generation keeps reading the heap that rotation retained for it.
        base = CompactAddressRelation(base.schema_name, retained_base_name)
    elif (
        is_base_resolved and retained_base_name is None and artifact_retained is not None and base == artifact_retained
    ):
        # A generation built after source rotation reads the live heap on nodes where that edition is still current.
        base = artifact_base
    edges = tuple(
        CompactEdgeArtifact(artifact["candidate_id"], artifact["schema_name"]) for artifact in serving["edge_artifacts"]
    )
    if is_independent_network_candidate(candidate) and (
        any(edge.schema_name != schema for edge in edges)
        or base.schema_name.startswith("network_candidate_")
        or (custom is not None and custom.schema_name != schema)
    ):
        raise NetworkServingReadUnavailable("Independent network generation references predecessor serving data")
    layout = CompactNetworkLayout(CompactAddressRelation(schema, "network_slice_ref"), base, edges, custom)
    return _bind_layout_extensions(layout, schema, serving, search, geo_search_npi_current=geo_search_npi_current)


def _saved_address_artifact(candidate):
    if candidate is None or candidate["validation_json"] is None:
        return None
    return _object(_object(candidate["validation_json"]).get("serving_readiness") or {}).get("address_artifact")


def _historical_retained_base(candidate):
    """Name the heap rotation keeps for a report that still records the old base table identity."""
    report = _object(candidate["validation_json"]) if candidate["validation_json"] is not None else {}
    artifact = _object(report.get("serving_readiness") or {}).get("address_artifact")
    table = artifact.get("table") if type(artifact) is dict else None
    if type(table) is not dict or type(table.get("oid")) is not int:
        return None
    address = _object(report["address_source"])
    schema = artifact.get("namespace", {}).get("name", address["schema_name"])
    return CompactAddressRelation(
        schema, table.get("name", address["table_name"]) + "_retained_" + format(table["oid"], "x")
    )


async def _rotated_base_name(connection, entry):
    """Return the retained name when rotation has moved a historical report's base heap."""
    from process.network_address_artifact import CONTRACT, _descriptor, _require, pinned_address_heap

    candidate = None if entry is None else _object(entry["candidate_json"])
    artifact = _saved_address_artifact(candidate)
    if type(artifact) is dict and artifact.get("contract") == CONTRACT and artifact.get("revision") == 2:
        if "address_heap" not in entry.keys():
            relation = await pinned_address_heap(connection, artifact)
            return None if relation.table_name == artifact["table"]["table_name"] else relation.table_name
        descriptor, presence = _descriptor(artifact), _object(entry["address_heap"])
        is_current = presence["live"] is True and presence["current"] is True
        _require(is_current != (presence["retained"] is True), "retained_table_unavailable")
        return None if is_current else descriptor["retained_table"]["table_name"]
    retained = None if candidate is None else _historical_retained_base(candidate)
    if retained is None or not await connection.fetchval(
        "SELECT to_regclass($1) IS NOT NULL", _identifier(retained.schema_name) + "." + _identifier(retained.table_name)
    ):
        return None
    return retained.table_name


async def pinned_candidate_layout(connection, candidate):
    """Decode a candidate's layout on its pinned heap, under the retained name once unify rotated it."""
    candidate_by_field = dict(candidate)
    return published_network_layout(
        candidate_by_field,
        retained_base_name=await _rotated_base_name(connection, {"candidate_json": candidate_by_field}),
        is_base_resolved=True,
    )


def _decode_published_pin(entry, schema, *, approved=True, retained_base_name=None, is_base_resolved: bool = False):
    if entry is None:
        raise NetworkServingReadUnavailable("Published network generation is unavailable")
    candidate = _object(entry["candidate_json"])
    npi_current = bool(entry["geo_search_npi_current"]) if "geo_search_npi_current" in entry.keys() else False
    manifest = _pinned_manifest(
        entry,
        layout=published_network_layout(
            candidate,
            retained_base_name=retained_base_name,
            geo_search_npi_current=npi_current,
            is_base_resolved=is_base_resolved,
        ),
    )
    if not approved:
        return manifest, None, None
    relation = CompactAddressRelation(schema, "registry_approved_record")
    approved = ApprovedMembershipSource(
        manifest.approved_custom_revision, manifest.source_generations["custom_membership"], entry["approved_rows"]
    )
    object.__setattr__(manifest, "_published_api_request", True)
    object.__setattr__(manifest, "_api_approved_source", approved)
    object.__setattr__(manifest, "_api_approved_relation", relation)
    return manifest, approved, relation


_RETIRED_SNAPSHOT_PATTERN = re.compile(
    r'(?:\.|")network_(?:slice_ref|membership)"|\bnetwork_candidate_[0-9a-f]{32}\b'
    r"|\bentity_address_unified_retained_[0-9a-f]{24}\b"
)


def _is_retired_snapshot_error(error):
    if isinstance(error, asyncpg.LockNotAvailableError):
        return True
    return (
        isinstance(error, (asyncpg.UndefinedTableError, asyncpg.InvalidSchemaNameError))
        and _RETIRED_SNAPSHOT_PATTERN.search(str(error)) is not None
    )


async def read_published_api_pin(connection, generation_id, schema, *, approved=True):
    """Read the requested or current logical generation in the caller's snapshot."""
    if generation_id is not None and (type(generation_id) is not int or not 0 < generation_id < 2**63):
        raise NetworkServingReadUnavailable("Published network generation selector is invalid")
    try:
        entry = await connection.fetchrow(published_api_pin_statement(schema, approved=approved), generation_id)
    except (asyncpg.UndefinedTableError, asyncpg.InvalidSchemaNameError, asyncpg.LockNotAvailableError) as error:
        if _is_retired_snapshot_error(error):
            raise NetworkServingReadUnavailable("Published network generation is unavailable") from None
        raise
    # Publication refuses row filtered address heaps and they stay frozen, so reads need no re-check.
    return _decode_published_pin(
        entry,
        schema,
        approved=approved,
        retained_base_name=await _rotated_base_name(connection, entry),
        is_base_resolved=True,
    )


_PUBLISHED_METADATA_POINTER_SQL = """SELECT manifest.generation_id,
 manifest.candidate_id::text AS candidate_id,
 manifest.manifest_sha256,
 manifest.approved_custom_revision,
 candidate.schema_name
 FROM {control}.network_serving_manifest manifest
 JOIN {control}.network_membership_candidate candidate USING(candidate_id)
 WHERE manifest.generation_id=coalesce($1::bigint,
  (SELECT generation_id FROM {control}.network_serving_control WHERE id=1))
 AND manifest.eligible
 AND candidate.state='published'"""

_PUBLISHED_METADATA_MANIFEST_CACHE: OrderedDict[tuple, object] = OrderedDict()
_PUBLISHED_METADATA_MANIFEST_CACHE_MAX = 32


async def read_published_catalog_metadata_pin(connection, generation_id, schema):
    """Resolve immutable catalog metadata via a pointer lookup plus cached validated manifest."""
    if generation_id is not None and (type(generation_id) is not int or not 0 < generation_id < 2**63):
        raise NetworkServingReadUnavailable("Published network generation selector is invalid")
    control = _identifier(schema)
    pointer = await connection.fetchrow(_PUBLISHED_METADATA_POINTER_SQL.format(control=control), generation_id)
    if pointer is None:
        raise NetworkServingReadUnavailable("Published network generation is unavailable")
    cache_key = (
        schema,
        pointer["generation_id"],
        pointer["candidate_id"],
        pointer["manifest_sha256"],
        pointer["approved_custom_revision"],
        pointer["schema_name"],
    )
    cached = _PUBLISHED_METADATA_MANIFEST_CACHE.get(cache_key)
    if cached is not None:
        _PUBLISHED_METADATA_MANIFEST_CACHE.move_to_end(cache_key)
        return cached
    manifest, _, _ = await read_published_api_pin(connection, pointer["generation_id"], schema, approved=False)
    _PUBLISHED_METADATA_MANIFEST_CACHE[cache_key] = manifest
    _PUBLISHED_METADATA_MANIFEST_CACHE.move_to_end(cache_key)
    while len(_PUBLISHED_METADATA_MANIFEST_CACHE) > _PUBLISHED_METADATA_MANIFEST_CACHE_MAX:
        _PUBLISHED_METADATA_MANIFEST_CACHE.popitem(last=False)
    return manifest


def active_published_api_pin(connection, manifest=None, *, control_schema=None):
    """Reuse the logical generation selected by this request's read context."""
    from process.registry_network_catalog_read import _PINNED_READ

    pinned = _PINNED_READ.get()
    if pinned is None:
        return None
    current, schema = pinned[-2:]
    if getattr(current, "_published_api_request", False) is not True:
        return None
    if manifest is not None and manifest != current or control_schema is not None and control_schema != schema:
        raise NetworkServingReadUnavailable("Published network generation differs from the request")
    return current
