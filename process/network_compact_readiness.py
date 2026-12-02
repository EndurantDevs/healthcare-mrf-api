# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Versioned readiness for compact office memberships and retained addresses."""

import hashlib
import json
import re

from process.network_address_projection import _identifier
from process.network_index_catalog import index_catalog_statement
from process.network_membership_validation import _json_object

COMPONENT = "compact_network_serving"
SLICE_HEAPS = frozenset({"network_slice_ref", "network_office_edge"})
SLICE_HEAPS_V2 = frozenset({"network_slice_ref", "network_office_dict"})


class NetworkCompactReadinessError(ValueError):
    """A compact generation lacks exact native storage or retained dependencies."""


def slice_contract_version(candidate) -> int:
    """Read the verified slice storage contract version (default 1 for historical generations)."""
    report = _json_object(candidate.get("validation_json")) if type(candidate) is dict else None
    serving = report.get("serving_readiness") if type(report) is dict else None
    version = serving.get("slice_contract_version", 1) if type(serving) is dict else 1
    if type(version) is not int or version not in (1, 2):
        raise NetworkCompactReadinessError("Compact network readiness differs")
    return version


def is_compact_candidate(candidate):
    """Recognize the explicit compact physical contract in retained readiness."""
    report = _json_object(candidate.get("validation_json"))
    serving = report.get("serving_readiness") if type(report) is dict else None
    return type(serving) is dict and serving.get("component") == COMPONENT


def compact_serving_heaps(candidate):
    """Include a small direct-office heap only when its typed receipt requires it."""
    from process.network_compact_custom_preparation import compact_carrier_receipt, compact_custom_receipt

    receipt = compact_custom_receipt(candidate)
    carriers = compact_carrier_receipt(candidate)
    has_rows = (
        receipt is not None and receipt.custom_pair_count or carriers is not None and carriers.materialized_address_rows
    )
    from process.network_geo_search import TABLE, geo_search_receipt
    from process.network_stats_contract import STATS_TABLES, network_stats_receipt

    base_heaps = SLICE_HEAPS_V2 if slice_contract_version(candidate) == 2 else SLICE_HEAPS
    return (
        base_heaps
        | ({"entity_address_unified"} if has_rows else set())
        | ({TABLE} if geo_search_receipt(candidate) is not None else set())
        | (STATS_TABLES if network_stats_receipt(candidate) is not None else set())
    )


def _require(condition):
    if not condition:
        raise NetworkCompactReadinessError("Compact network readiness differs")


def _digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
    ).hexdigest()


def has_named_compact_index_proof(serving):
    """Distinguish a rebuilt named proof from retained unversioned index evidence."""
    revision = serving.get("index_definition_revision")
    _require("index_definition_revision" not in serving or type(revision) is int and revision == 2)
    return revision == 2


def _normalized_slice_relations(candidate, canonical_by_field):
    version = slice_contract_version(candidate)
    if type(canonical_by_field.get("slices")) is dict:
        recorded_version = canonical_by_field["slices"].get("slice_contract_version", 1)
        _require(type(recorded_version) is int and recorded_version == version)
    edge_heap_name = "network_office_dict" if version == 2 else "network_office_edge"
    relations_by_kind = {
        "ref_map": {"schema_name": candidate["schema_name"], "table_name": "network_slice_ref"},
        "edge_heap": {"schema_name": candidate["schema_name"], "table_name": edge_heap_name},
    }
    if "ref_map" in canonical_by_field or "edge_heap" in canonical_by_field:
        _require(all(canonical_by_field.get(kind) == relation for kind, relation in relations_by_kind.items()))
    else:
        _require({"ref_map_oid", "edge_heap_oid"} <= set(canonical_by_field))
    normalized_by_field = {
        key: field_value
        for key, field_value in canonical_by_field.items()
        if key not in {"ref_map_oid", "edge_heap_oid"}
    }
    normalized_by_field.update(relations_by_kind)
    if type(normalized_by_field.get("slices")) is dict:
        normalized_by_field["slices"] = {
            key: field_value
            for key, field_value in normalized_by_field["slices"].items()
            if key not in {"ref_map_oid", "edge_heap_oid"}
        }
        normalized_by_field["slices"].update(relations_by_kind)
    return normalized_by_field


def compact_readiness(candidate, report, scope):
    """Validate the compact branch without accepting an old address-copy receipt."""
    from process.network_compact_custom_offices import logical_compact_custom_scope
    from process.network_geo_search import geo_search_receipt
    from process.network_stats_contract import network_stats_receipt

    canonical_by_field = report.get("candidate_readiness")
    serving = report.get("serving_readiness")
    _require(type(canonical_by_field) is dict and type(serving) is dict and candidate["index_ready"] is True)
    for receipt, component in ((canonical_by_field, "compact_office_slices"), (serving, COMPONENT)):
        _require(
            receipt.get("component") == component
            and type(receipt.get("readiness_revision")) is int
            and receipt["readiness_revision"] == 1
            and receipt.get("ready") is True
            and logical_compact_custom_scope(receipt.get("scope")) == logical_compact_custom_scope(scope)
        )
    _require(serving.get("index_profile") == "compact_membership")
    has_named_compact_index_proof(serving)
    geo_search_receipt(candidate)
    network_stats_receipt(candidate)
    _require(
        type(serving.get("index_definition_sha256")) is str
        and re.fullmatch(r"[0-9a-f]{64}", serving["index_definition_sha256"]) is not None
        and type(serving.get("address_artifact")) is dict
        and type(serving.get("edge_artifacts")) is list
        and type(serving.get("slice_ref_sha256")) is str
        and re.fullmatch(r"[0-9a-f]{64}", serving["slice_ref_sha256"]) is not None
    )
    counts = ("membership_rows", "distinct_memberships", "projected_locations", "orphan_bindings")
    _require(
        all(
            type(canonical_by_field.get(field)) is int and canonical_by_field[field] == report[field]
            for field in counts
        )
    )
    return _normalized_slice_relations(candidate, canonical_by_field), serving


async def compact_index_digest(connection, schema_name, *, candidate=None, slice_version=None):
    """Bind every native candidate index and require the two compact lookup paths."""
    from process.network_membership_serving_indexes import _OPTIONAL_ADDRESS_INDEXES

    _identifier(schema_name)
    statement = index_catalog_statement(
        """SELECT c.relname AS table_name,ic.relname AS index_name,i.indisvalid,i.indisready,i.indislive,
        i.indisprimary,i.indisunique,i.indnkeyatts,i.indnatts,am.amname,
        i.indpred IS NULL AS no_predicate,i.indexprs IS NULL AS no_expressions,
        ARRAY(SELECT a.attname FROM unnest(i.indkey::smallint[]) WITH ORDINALITY key(attnum,position)
          JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=key.attnum ORDER BY key.position) AS columns,
        pg_get_indexdef(i.indexrelid) AS definition
        FROM pg_namespace n JOIN pg_class c ON c.relnamespace=n.oid AND c.relkind='r'
        JOIN pg_index i ON i.indrelid=c.oid JOIN pg_class ic ON ic.oid=i.indexrelid
        JOIN pg_am am ON am.oid=ic.relam WHERE n.nspname=$1 ORDER BY c.relname,ic.relname""",
        geo_present="EXISTS(SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n "
        "ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname='network_geo_search' AND c.relkind='r')",
    )
    indexes = await connection.fetchval(statement, schema_name)
    indexes = json.loads(indexes) if isinstance(indexes, str) else indexes
    indexes = [
        index_record
        for index_record in indexes
        if index_record["table_name"] != "entity_address_unified"
        or index_record["index_name"] not in _OPTIONAL_ADDRESS_INDEXES
    ]
    _require(
        indexes
        and all(
            all(index_record[key] is True for key in ("indisvalid", "indisready", "indislive"))
            for index_record in indexes
        )
    )
    if slice_version is None:
        _require_index_paths(indexes, candidate)
    else:
        _require_index_paths(indexes, candidate, slice_version=slice_version)
    return _digest([dict(index_record) for index_record in indexes])


def _require_candidate_auxiliary_indexes(indexes, candidate, required_paths):
    """Validate geo_search, network_stats, and source-inventory indexes for a candidate."""
    from process.network_geo_search import geo_search_receipt, require_geo_search_index_records
    from process.network_stats_contract import (
        STATS_GIN_INDEX_PATHS,
        STATS_INDEX_PATHS,
        has_network_stats_state_gin,
        network_stats_receipt,
        require_network_stats_index_records,
    )
    from process.registry_source_inventory_reference import source_inventory_heaps

    named_indexes = [{**index_record, "name": index_record["index_name"]} for index_record in indexes]
    search = geo_search_receipt(candidate)
    if search is not None:
        require_geo_search_index_records(named_indexes, search)
    stats_descriptor = network_stats_receipt(candidate)
    if stats_descriptor is not None:
        require_network_stats_index_records(named_indexes, stats_descriptor)
        required_paths.extend(STATS_INDEX_PATHS)
        if has_network_stats_state_gin(stats_descriptor):
            for gin_table, gin_columns in STATS_GIN_INDEX_PATHS:
                _require(
                    any(
                        index_record["table_name"] == gin_table
                        and index_record["columns"] == gin_columns
                        and index_record["indnkeyatts"] == index_record["indnatts"] == len(gin_columns)
                        and index_record["amname"] == "gin"
                        and index_record["no_predicate"] is True
                        and index_record["no_expressions"] is True
                        and index_record["indisprimary"] is False
                        and index_record["indisunique"] is False
                        for index_record in indexes
                    )
                )
    if source_inventory_heaps(candidate):
        required_paths.extend(_inventory_indexes())
    from process.network_factored_membership import (
        FACTORED_MEMBERSHIP_TABLE,
        FACTORED_SET_DICT_TABLE,
        is_factored_membership_candidate,
    )

    if is_factored_membership_candidate(candidate):
        required_paths.extend(
            (
                (
                    FACTORED_MEMBERSHIP_TABLE,
                    ["provider_system", "provider_id", "location_id", "network_set_id"],
                    True,
                    True,
                ),
                (FACTORED_SET_DICT_TABLE, ["network_set_id"], True, True),
            )
        )


def _require_index_paths(indexes, candidate, *, slice_version=None):
    """Verify all mandatory btree and auxiliary serving index paths for slice contract v1 or v2."""
    version = (
        slice_version
        if slice_version is not None
        else (slice_contract_version(candidate) if candidate is not None else 1)
    )
    if version == 2:
        required_paths = [
            ("network_slice_ref", ["network_id", "office_bucket"], True, True),
            ("network_office_dict", ["office_id"], True, True),
            ("network_office_dict", ["location_key"], False, True),
        ]
    else:
        required_paths = [
            ("network_slice_ref", ["network_id", "office_bucket"], True, True),
            ("network_office_edge", ["slice_id", "location_key"], True, True),
            ("network_office_edge", ["location_key", "slice_id"], False, False),
        ]
    if candidate is not None:
        _require_candidate_auxiliary_indexes(indexes, candidate, required_paths)
    for table, columns, primary, unique in required_paths:
        _require(
            any(
                index_record["table_name"] == table
                and index_record["columns"] == columns
                and index_record["indnkeyatts"] == index_record["indnatts"] == len(columns)
                and index_record["amname"] == "btree"
                and index_record["no_predicate"] is True
                and index_record["no_expressions"] is True
                and (not primary or index_record["indisprimary"] is True)
                and (not unique or index_record["indisunique"] is True)
                for index_record in indexes
            )
        )


def _inventory_indexes():
    from process.network_provider_only_projection import TABLE_NAME
    from process.registry_source_inventory_store import _SCOPE_FIELDS, INVENTORY_TABLE

    return (
        (INVENTORY_TABLE, ["ordinal"], True, True),
        (INVENTORY_TABLE, ["recipe_sha256"], False, True),
        (INVENTORY_TABLE, [*_SCOPE_FIELDS, "fhir_scope_key", "fhir_scope_value"], False, False),
        (TABLE_NAME, ["network_id", "provider_system", "provider_id", "evidence_id"], True, True),
    )
