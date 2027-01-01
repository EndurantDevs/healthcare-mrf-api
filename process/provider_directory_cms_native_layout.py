# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Observed CMS native layouts, separate from preventive heap/B-tree projections.

The owned native builder supplies declarations and final semantic index gates. This
check retains exact PostgreSQL expressions rather than normalizing SQL, and permits
index-free intermediate heaps. It does not estimate GIN/GiST growth or WAL.
"""

from __future__ import annotations

import hashlib
import importlib
import json
import re
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import dataclass
from types import SimpleNamespace

from process.entity_address_result_generation import ENTITY_ADDRESS_RESULT_MODELS


@dataclass(frozen=True)
class NativeRelationLayout:
    """Validated native layout named independently of a database's physical allocation."""

    schema_name: str
    relation_name: str


@dataclass(frozen=True)
class RetainedNativeSourceLayout:
    """Portable semantic layout from an admitted, finalized native named snapshot."""

    model_name: str
    schema: str
    relation: str
    catalog_json: str


def _native_model(name, targets):
    """Recognize only the signed full native recipe's owned stage names."""
    for model in ENTITY_ADDRESS_RESULT_MODELS:
        if model.__tablename__ not in targets:
            continue
        suffixes = "_raw|_evidence|_compact|_pcorrob|_hospbldg|_v5scores"
        if model.__tablename__ == "entity_address_unified":
            suffixes += "|_offalias"
        if re.fullmatch(re.escape(model.__tablename__) + rf"_cms[0-9a-f]{{20}}(?:{suffixes})?", name):
            return model
    return None


def is_native_relation(name, targets):
    """Keep every unrelated FHIR relation on the existing closed Profile validator."""
    return _native_model(name, targets) is not None


def _scope_model(fhir, name):
    """Recognize one generated CMS scope and its exact native model hash."""
    if re.fullmatch(r"cms_directory_scope_[0-9a-f]{32}_[0-9a-f]{8}", name) is None:
        return None
    for model in (fhir.ProviderDirectorySource, *fhir.RESOURCE_MODELS):
        suffix = hashlib.sha256(model.__tablename__.encode("ascii")).hexdigest()[:8]
        if re.fullmatch(r"cms_directory_scope_[0-9a-f]{32}_" + suffix, name):
            return model
    return None


def is_scope_relation(fhir, name):
    """Keep unrelated scopes on the existing Profile B-tree validator."""
    return _scope_model(fhir, name) is not None


def _declarations(name, model):
    """Reuse native index names and declarations, including bounded intermediate indexes."""
    native = importlib.import_module("process.entity_address_unified")

    if name.endswith("_raw"):
        return {
            native._stage_index_name(name, suffix): {
                "index_elements": (suffix,) if suffix == "checksum" else (None,) * count
            }
            for suffix, count in (
                ("checksum", 1),
                ("evidence_shard", 1),
                ("evidence_shard_group", 5),
                ("aggregate_shard_group", 5),
                ("group_key", 4),
                ("location_key", 1),
            )
        }
    if name.endswith("_evidence"):
        return {
            native._archived_identifier(name + "_idx_shard_location", ""): {
                "index_elements": ("evidence_shard", "location_key")
            }
        }
    if name.endswith("_pcorrob"):
        return {
            f"{name[:55]}_idx_sn": {
                "index_elements": ("shard", "npi"),
            }
        }
    if name.endswith(("_hospbldg", "_v5scores", "_offalias")):
        return {}
    declarations_by_name = {
        native._stage_index_name(name, declaration.get("name", "_".join(declaration["index_elements"]))): declaration
        for declaration in getattr(model, "__my_additional_indexes__", ())
    }
    if model.__tablename__ == "entity_address_unified":
        for suffix, columns in (
            ("identity", ("entity_subtype", "entity_id", "type", "checksum")),
            ("address", ("address_key", "entity_subtype")),
        ):
            declarations_by_name[native._stage_index_name(name, "facility_unresolved_" + suffix)] = {
                "index_elements": columns,
                "where": "native inference predicate",
            }
    return declarations_by_name


def _reject():
    """Fail closed without disclosing catalog contents in admission diagnostics."""
    raise RuntimeError("provider_directory_cms_native_storage_shape_unsupported")


def _assert_index_keys(index, declaration, attributes):
    """Check direct keys/includes exactly, retaining expressions in the exact fingerprint."""
    elements = declaration["index_elements"]
    includes = declaration.get("include", ())
    keys = [int(value) for value in index["indkey"].split()]
    if len(keys) != len(elements) + len(includes):
        _reject()
    for position, element in enumerate((*elements, *includes)):
        if element is None:
            continue
        # Direct column and explicit opclass declarations are unambiguous without SQL parsing.
        direct = re.fullmatch(
            r"([a-z_][a-z_0-9]*)(?: (?:public\.)?([a-z_][a-z_0-9]*)(?:\([a-z_][a-z_0-9]*=[a-z0-9_']+\))?)?",
            element,
        )
        if direct:
            if attributes.get(keys[position]) != direct[1]:
                _reject()
            if direct[2] and index["opclass_names"][position] != direct[2]:
                _reject()
        elif keys[position] != 0:
            _reject()


def _assert_declared_index(index, declaration, attributes):
    """Accept only the builder's declared method, key count and ready nonunique shape."""
    keys = declaration["index_elements"]
    includes = declaration.get("include", ())
    if (
        index["index_am"] != declaration.get("using", "btree")
        or index["indnkeyatts"] != len(keys)
        or index["indnatts"] != len(keys) + len(includes)
        or index["indisunique"]
        or index["indisprimary"]
        or bool(index["index_predicate"]) != bool(declaration.get("where"))
    ):
        _reject()
    _assert_index_keys(index, declaration, attributes)


def _assert_index_physical(index, relation):
    """Keep the same native physical refusals for every supported index method."""
    if (
        not all(index[field] is True for field in ("indisvalid", "indisready", "indislive", "indimmediate"))
        or index["indisexclusion"]
        or index["indisreplident"]
        or index["index_persistence"] != relation.persistence
        or index["index_schema"] not in (relation.schema, "pg_toast")
    ):
        _reject()


def _assert_office_alias_columns(indexes, attributes, relation_oid):
    """Only the scorer's three ordinary non-null fields and primary key belong to this scratch heap."""
    columns = [attribute for attribute in attributes if attribute["relation_oid"] == relation_oid]
    # PostgreSQL's built-in int8 and text types have stable identifiers.
    if [(a["attname"], a["atttypid"]) for a in columns] != [("npi", 20), ("legacy_key", 25), ("building_key", 25)]:
        _reject()
    if any(not a["attnotnull"] or a["atthasdef"] or a["attgenerated"] or a["attidentity"] for a in columns):
        _reject()
    if not any(index["relation_oid"] == relation_oid and index["indisprimary"] for index in indexes):
        _reject()


def _primary_index_columns(relation_name, model):
    if relation_name.endswith("_offalias"):
        return ("npi", "legacy_key")
    if relation_name.endswith("_hospbldg"):
        return ("building_key", "compat_sig")
    return tuple(column.name for column in model.__table__.primary_key)


def _assert_indexes(indexes, attributes, relation, model, toast_oid, declarations_by_name=None):
    """Require exact native declarations; TOAST and primary keys remain native B-trees."""
    declarations_by_name = (
        _declarations(relation.relation, model) if declarations_by_name is None else declarations_by_name
    )
    if relation.relation.endswith("_offalias"):
        _assert_office_alias_columns(indexes, attributes, relation.oid)
    attributes_by_number = {
        attribute["attnum"]: attribute["attname"]
        for attribute in attributes
        if attribute["relation_oid"] == relation.oid
    }
    for index in indexes:
        _assert_index_physical(index, relation)
        if index["relation_oid"] == toast_oid:
            if (
                index["index_am"] != "btree"
                or not index["indisunique"]
                or index["indkey"] != "1 2"
                or index["indnatts"] != 2
                or index["indnkeyatts"] != 2
                or index["index_predicate"]
                or index["index_expressions"]
            ):
                _reject()
        elif index["indisprimary"]:
            expected_keys = _primary_index_columns(relation.relation, model)
            actual_keys = tuple(attributes_by_number.get(int(key)) for key in index["indkey"].split())
            if (
                index["index_am"] != "btree"
                or not index["indisunique"]
                or actual_keys != expected_keys
                or index["indnkeyatts"] != len(expected_keys)
                or index["index_predicate"]
                or index["index_expressions"]
            ):
                _reject()
        else:
            declaration = declarations_by_name.get(index["index_name"])
            if declaration is None:
                _reject()
            _assert_declared_index(index, declaration, attributes_by_number)


async def _index_physical_details(fhir, indexes):
    """Add exact namespaces, persistence and operator-class identities to shared catalog rows."""
    if not indexes:
        return
    catalog_records = await fhir.db.all(
        """
        SELECT relation.oid::bigint AS index_oid, namespace.nspname AS index_schema,
               relation.relpersistence::text AS index_persistence,
               ARRAY(SELECT operator.opcname::text FROM unnest(index.indclass::oid[]) WITH ORDINALITY AS item(oid,n)
                     JOIN pg_opclass operator ON operator.oid=item.oid ORDER BY item.n) AS opclass_names,
               ARRAY(SELECT jsonb_build_object('schema', ns.nspname, 'name', op.opcname)
                       FROM unnest(index.indclass::oid[]) WITH ORDINALITY AS item(oid,n)
                       JOIN pg_opclass op ON op.oid=item.oid JOIN pg_namespace ns ON ns.oid=op.opcnamespace
                      ORDER BY item.n) AS opclasses,
               ARRAY(SELECT CASE WHEN item.oid=0 THEN NULL ELSE jsonb_build_object('schema', ns.nspname, 'name', co.collname) END
                       FROM unnest(index.indcollation::oid[]) WITH ORDINALITY AS item(oid,n)
                       LEFT JOIN pg_collation co ON co.oid=item.oid LEFT JOIN pg_namespace ns ON ns.oid=co.collnamespace
                      ORDER BY item.n) AS collations
          FROM pg_class relation JOIN pg_namespace namespace ON namespace.oid=relation.relnamespace
          JOIN pg_index index ON index.indexrelid=relation.oid
         WHERE relation.oid=ANY(CAST(:oids AS oid[]))
    """,
        oids=[index["index_oid"] for index in indexes],
    )
    details = [dict(fhir._pagination_checkpoint_row_mapping(catalog_row)) for catalog_row in catalog_records]
    details_by_oid = {catalog_row["index_oid"]: catalog_row for catalog_row in details}
    for index in indexes:
        if index["index_oid"] not in details_by_oid:
            _reject()
        index.update(details_by_oid[index["index_oid"]])


async def capture_native_layout(fhir, relation, native_targets, *, database=None):
    """Validate an owned heap and retain exact catalog identity without a B-tree growth claim."""
    from process.provider_directory_cms_nonprofile_observation import catalog_observation

    fhir = catalog_observation(fhir, database)
    model = _native_model(relation.relation, native_targets)
    if model is None or relation.persistence not in ("u", "p"):
        _reject()
    return await _capture_model_layout(fhir, relation, model)


async def capture_scope_layout(fhir, relation, *, database=None):
    """Check native declared indexes on the original captured CMS scope heap."""
    from process.provider_directory_cms_nonprofile_observation import catalog_observation

    fhir = catalog_observation(fhir, database)
    model = _scope_model(fhir, relation.relation)
    if model is None or relation.persistence != "u":
        _reject()
    declarations_by_name = {
        declaration["name"]: dict(declaration) for declaration in getattr(model, "__my_additional_indexes__", ())
    }
    for declaration in declarations_by_name.values():
        elements = declaration["index_elements"]
        emitted = fhir._provider_directory_index_elements_sql(model, declaration)
        if emitted != ", ".join(elements):
            if len(elements) != 1 or emitted != f'("{elements[0]}"::jsonb)':
                _reject()
            declaration["expected_expression"] = elements[0] + "::jsonb"
            declaration["index_elements"] = (None,)
    bucket_name = None
    if model in (fhir.ProviderDirectoryPractitionerRole, fhir.ProviderDirectoryOrganizationAffiliation):
        bucket_name, _sql = fhir._provider_directory_profile_bucket_index_sql(relation.schema, relation.relation)
    captured = await _capture_model_layout(fhir, relation, model, declarations_by_name, bucket_name)
    if bucket_name is not None:
        bucket = await fhir._profile_bucket_index_row(
            relation.schema, relation.relation, bucket_name, model.__tablename__
        )
        fhir._validate_profile_bucket_index_shape(bucket, model.__tablename__)
    return captured


async def _capture_model_layout(fhir, relation, model, declarations_by_name=None, bucket_name=None):
    """Reuse strict heap/TOAST/catalog checks for an already recognized native model."""
    catalog_by_field, toast_oid = await _capture_model_catalog(fhir, relation, model, declarations_by_name, bucket_name)
    return _observed_layout(fhir, relation, catalog_by_field, toast_oid)


async def _capture_model_catalog(fhir, relation, model, declarations_by_name=None, bucket_name=None):
    """Keep the original native catalog validation shared with retained captures."""
    catalog_by_field, toast_oid = await _observe_catalog(fhir, relation)
    relation = SimpleNamespace(**vars(relation), oid=catalog_by_field["relation"]["relation_oid"])
    attributes, indexes = catalog_by_field["attributes"], catalog_by_field["indexes"]
    checked_indexes = [index for index in indexes if index["index_name"] != bucket_name]
    if declarations_by_name is not None:
        primary_indexes = [
            index for index in checked_indexes if index["relation_oid"] == relation.oid and index["indisprimary"]
        ]
        if (
            len(primary_indexes) != 1
            or primary_indexes[0]["index_name"] != fhir._artifact_scope_pk_names(relation.relation)[1]
        ):
            _reject()
        for index in checked_indexes:
            if index["relation_oid"] != relation.oid or index["indisprimary"]:
                continue
            declaration = declarations_by_name.get(index["index_name"])
            if declaration is None or index["index_expressions"] != declaration.get("expected_expression", ""):
                _reject()
            if declaration.get("expected_expression") and index["indkey"] != "0":
                _reject()
            expected_predicate = (
                "phone_number IS NOT NULL AND phone_number::text <> ''::text" if declaration.get("where") else ""
            )
            if index["index_predicate"] != expected_predicate:
                _reject()
    _assert_indexes(checked_indexes, attributes, relation, model, toast_oid, declarations_by_name)
    return catalog_by_field, toast_oid


def _native_index_catalog_sql():
    """Enrich the same index rows without dropping a missing physical catalog identity."""
    return """
        SELECT catalog_index.*, namespace.nspname::text AS index_schema,
               relation.relpersistence::text AS index_persistence,
               ARRAY(SELECT operator.opcname::text
                       FROM unnest(index_row.indclass::oid[]) WITH ORDINALITY AS item(oid,n)
                       JOIN pg_opclass operator ON operator.oid=item.oid ORDER BY item.n) AS opclass_names,
               ARRAY(SELECT jsonb_build_object('schema', ns.nspname, 'name', op.opcname)
                       FROM unnest(index_row.indclass::oid[]) WITH ORDINALITY AS item(oid,n)
                       JOIN pg_opclass op ON op.oid=item.oid JOIN pg_namespace ns ON ns.oid=op.opcnamespace
                      ORDER BY item.n) AS opclasses,
               ARRAY(SELECT CASE WHEN item.oid=0 THEN NULL ELSE jsonb_build_object('schema', ns.nspname, 'name', co.collname) END
                       FROM unnest(index_row.indcollation::oid[]) WITH ORDINALITY AS item(oid,n)
                       LEFT JOIN pg_collation co ON co.oid=item.oid LEFT JOIN pg_namespace ns ON ns.oid=co.collnamespace
                      ORDER BY item.n) AS collations,
               (relation.oid IS NOT NULL AND namespace.oid IS NOT NULL
                AND index_row.indexrelid IS NOT NULL) AS catalog_present
          FROM native_indexes catalog_index
          LEFT JOIN pg_class relation ON relation.oid=catalog_index.index_oid
          LEFT JOIN pg_namespace namespace ON namespace.oid=relation.relnamespace
          LEFT JOIN pg_index index_row ON index_row.indexrelid=relation.oid
    """


def _path_bound_catalog_sql(statement):
    """Keep deparsing behind the configured-path row, including otherwise independent subplans."""
    return (
        "SELECT catalog_entry.* FROM ("
        + statement.strip().removesuffix(";")
        + ") catalog_entry WHERE native_path.configured_path='pg_catalog' OFFSET 0"
    )


def _fixed_catalog_path_statement(catalog_ctes):
    """Materialize a one-row catalog before restoring the backend's exact original path."""
    return (
        "WITH native_previous_path AS MATERIALIZED ("
        "SELECT pg_catalog.current_setting('search_path') AS previous_path),"
        "native_catalog_path AS MATERIALIZED ("
        "SELECT pg_catalog.set_config('search_path','pg_catalog',true) AS configured_path "
        "FROM native_previous_path)," + catalog_ctes + ",native_restored_path AS MATERIALIZED ("
        "SELECT pg_catalog.set_config('search_path',previous_path,true) AS restored_path "
        "FROM native_catalog CROSS JOIN native_previous_path) "
        "SELECT native_catalog.* FROM native_catalog CROSS JOIN native_restored_path"
    )


def _native_attribute_catalog_sql(directory):
    """Resolve portable type and collation names in the same fresh catalog pass."""
    return (
        """SELECT attribute.*, jsonb_build_object('schema',tn.nspname,'name',t.typname) AS type,
               CASE WHEN attribute.attcollation=0 THEN NULL
                    ELSE jsonb_build_object('schema',cn.nspname,'name',c.collname) END AS collation
              FROM ("""
        + directory._PROFILE_CAPACITY_ATTRIBUTE_SQL.strip().removesuffix(";")
        + """) attribute
              JOIN pg_type t ON t.oid=attribute.atttypid JOIN pg_namespace tn ON tn.oid=t.typnamespace
              LEFT JOIN pg_collation c ON c.oid=attribute.attcollation
              LEFT JOIN pg_namespace cn ON cn.oid=c.collnamespace"""
    )


def _native_catalog_statement(directory):
    """Materialize exact deparsing before restoring the original backend's transaction-local path."""
    sections = (
        ("attributes", _native_attribute_catalog_sql(directory), "relation_oid,attnum"),
        ("indexes", _native_index_catalog_sql(), "relation_oid,index_oid"),
        (
            "constraints",
            directory._PROFILE_CAPACITY_CONSTRAINT_SQL,
            "relation_oid,constraint_type,constraint_definition",
        ),
        ("triggers", directory._PROFILE_CAPACITY_TRIGGER_SQL, "relation_oid,trigger_name"),
    )
    projections = []
    for name, statement, ordering in sections:
        order_sql = ",".join("catalog_row." + column for column in ordering.split(","))
        projections.append(
            "(SELECT COALESCE(jsonb_agg(to_jsonb(catalog_row) ORDER BY "
            + order_sql
            + "),'[]'::jsonb) FROM LATERAL ("
            + _path_bound_catalog_sql(statement)
            + ") catalog_row) AS "
            + name
        )
    return _fixed_catalog_path_statement(
        "native_indexes AS MATERIALIZED (SELECT catalog_index.* FROM native_catalog_path native_path "
        "CROSS JOIN LATERAL ("
        + _path_bound_catalog_sql(directory._PROFILE_CAPACITY_INDEX_SQL)
        + ") catalog_index),native_catalog AS MATERIALIZED (SELECT "
        + ",".join(projections)
        + " FROM native_catalog_path native_path)"
    )


async def _native_catalog_rows(fhir, relation_oids):
    """Read one fixed-path catalog statement; failed SQL rolls its local settings back natively."""
    directory = importlib.import_module("process.provider_directory_fhir")
    catalog_row = await fhir.db.first(_native_catalog_statement(directory), relation_oids=relation_oids)
    if catalog_row is None:
        _reject()
    catalog_by_name = dict(fhir._pagination_checkpoint_row_mapping(catalog_row))
    names = ("attributes", "indexes", "constraints", "triggers")
    if set(catalog_by_name) != set(names) or any(
        type(catalog_rows) is not list or any(type(entry) is not dict for entry in catalog_rows)
        for catalog_rows in catalog_by_name.values()
    ):
        _reject()
    if any(index.get("catalog_present") is not True for index in catalog_by_name["indexes"]):
        _reject()
    catalog_by_name["indexes"] = [
        {key: field_value for key, field_value in index.items() if key != "catalog_present"}
        for index in catalog_by_name["indexes"]
    ]
    return tuple(catalog_by_name[name] for name in names)


def _observed_catalog(relation, relation_map, toast_oid, catalog_rows):
    """Apply the same exact heap and native catalog checks to either fresh read path."""
    attributes, indexes, constraints, triggers = catalog_rows
    if (
        type(relation_map) is not dict
        or type(relation_map.get("relation_oid")) is not int
        or not 0 < relation_map.get("relation_oid", 0) < 2**32
        or relation_map.get("schema_name") != relation.schema
        or relation_map.get("relation_name") != relation.relation
        or relation_map.get("relpersistence") != relation.persistence
        or type(relation_map.get("toast_oid", 0)) not in (int, type(None))
        or (relation_map.get("toast_oid") or None) != toast_oid
        or (toast_oid is not None and (type(toast_oid) is not int or not 0 < toast_oid < 2**32))
    ):
        _reject()
    _validate_native_catalog_members((relation_map["relation_oid"], toast_oid), catalog_rows)
    allowed_constraints = ("p", "n", "c") if relation.relation.endswith("_pcorrob") else ("p", "n")
    if triggers or any(
        constraint["constraint_type"] not in allowed_constraints
        or constraint["condeferrable"]
        or constraint["condeferred"]
        or not constraint["convalidated"]
        for constraint in constraints
    ):
        _reject()
    catalog_by_field = {
        "contract": "cms-native-observed-layout.v2",
        "relation": relation_map,
        "attributes": attributes,
        "constraints": constraints,
        "triggers": triggers,
        "indexes": [
            {key: field_value for key, field_value in index.items() if key != "main_bytes"} for index in indexes
        ],
    }
    return catalog_by_field, toast_oid


def _validate_native_catalog_members(relation_oids, catalog_sections):
    """Reject foreign and repeated catalog identities before partitioning a fresh census."""
    identity_fields = (
        ("relation_oid", "attnum"),
        ("index_oid",),
        ("relation_oid", "constraint_type", "constraint_definition"),
        ("relation_oid", "trigger_name"),
    )
    for catalog_records, fields in zip(catalog_sections, identity_fields, strict=True):
        if type(catalog_records) is not list:
            _reject()
        observed_identities = set()
        for catalog_record in catalog_records:
            if (
                type(catalog_record) is not dict
                or type(catalog_record.get("relation_oid")) is not int
                or catalog_record.get("relation_oid") not in relation_oids
            ):
                _reject()
            try:
                identity_values = tuple(catalog_record[field] for field in fields)
                if identity_values in observed_identities:
                    _reject()
                observed_identities.add(identity_values)
            except KeyError, TypeError:
                _reject()


def _native_batch_inventory(relations):
    """Require an unambiguous named inventory before reading any catalog rows."""
    by_coordinate = {(entry.schema, entry.relation): entry for entry in relations}
    if len(by_coordinate) != len(relations) or any(
        any(type(part) is not str or not part for part in coordinate) for coordinate in by_coordinate
    ):
        _reject()
    return by_coordinate


async def _native_batch_relation_rows(fhir, relation_by_coordinate):
    """Resolve names and validate all fresh heap rows in the existing single query."""
    directory = importlib.import_module("process.provider_directory_fhir")
    predicate = "relation.oid = CAST(:relation_oid AS oid)"
    if directory._PROFILE_CAPACITY_RELATION_SQL.count(predicate) != 1:
        _reject()
    statement = directory._PROFILE_CAPACITY_RELATION_SQL.replace(
        predicate,
        "relation.oid = ANY(SELECT to_regclass(name) FROM unnest(CAST(:relation_refs AS text[])) requested(name))",
    )
    catalog_records = await fhir.db.all(
        statement, relation_refs=[fhir._unscoped_qt(*coordinate) for coordinate in sorted(relation_by_coordinate)]
    )
    relation_by_oid, observed_by_oid = {}, {}
    for catalog_record in catalog_records:
        relation_map = dict(fhir._pagination_checkpoint_row_mapping(catalog_record))
        coordinate = (relation_map.get("schema_name"), relation_map.get("relation_name"))
        relation_oid = relation_map.get("relation_oid")
        if (
            coordinate not in relation_by_coordinate
            or type(relation_oid) is not int
            or not 0 < relation_oid < 2**32
            or relation_oid in relation_by_oid
        ):
            _reject()
        relation = relation_by_coordinate[coordinate]
        relation_by_oid[relation_oid] = SimpleNamespace(**vars(relation), oid=relation_oid)
        observed_by_oid[relation_oid] = await fhir._validate_profile_capacity_relation_row(
            catalog_record, relation.persistence, 0, database=fhir.db
        )
    if len(observed_by_oid) != len(relation_by_coordinate):
        _reject()
    return relation_by_oid, observed_by_oid


async def observe_native_catalog_batch(fhir, relations, *, database=None):
    """Read one fresh, same-executor heap and TOAST census without retaining authority."""
    from process.provider_directory_cms_nonprofile_observation import catalog_observation

    fhir = catalog_observation(fhir, database)
    relation_by_coordinate = _native_batch_inventory(relations)
    if not relation_by_coordinate:
        return {}
    relation_by_oid, observed_by_oid = await _native_batch_relation_rows(fhir, relation_by_coordinate)
    owner_by_oid = dict.fromkeys(relation_by_oid)
    for relation_oid, (_relation_map, toast_oid) in observed_by_oid.items():
        owner_by_oid[relation_oid] = relation_oid
        if toast_oid is not None:
            if type(toast_oid) is not int or not 0 < toast_oid < 2**32 or toast_oid in owner_by_oid:
                _reject()
            owner_by_oid[toast_oid] = relation_oid
    catalog_rows = await _native_catalog_rows(fhir, sorted(owner_by_oid))
    _validate_native_catalog_members(owner_by_oid, catalog_rows[:4])
    sections_by_oid = {relation_oid: ([], [], [], []) for relation_oid in relation_by_oid}
    for section_number, catalog_records in enumerate(catalog_rows[:4]):
        for catalog_record in catalog_records:
            sections_by_oid[owner_by_oid[catalog_record["relation_oid"]]][section_number].append(catalog_record)
    return {
        (relation.schema, relation.relation): _observed_catalog(
            relation, *observed_by_oid[relation_oid], sections_by_oid[relation_oid]
        )
        for relation_oid, relation in relation_by_oid.items()
    }


async def _observe_catalog(fhir, relation, *, observed_catalog=None):
    """Read or consume this pass's passive census through the same native validator."""
    if observed_catalog is not None:
        if type(observed_catalog) is not tuple or len(observed_catalog) != 2:
            _reject()
        catalog, toast_oid = observed_catalog
        names = ("attributes", "indexes", "constraints", "triggers")
        if (
            type(catalog) is not dict
            or set(catalog) != {"contract", "relation", *names}
            or catalog["contract"] != "cms-native-observed-layout.v2"
        ):
            _reject()
        return _observed_catalog(relation, catalog["relation"], toast_oid, tuple(catalog[name] for name in names))
    relation_oid = await fhir.db.scalar(
        "SELECT to_regclass(:name)::oid::bigint", name=fhir._unscoped_qt(relation.schema, relation.relation)
    )
    if type(relation_oid) is not int or not 0 < relation_oid < 2**32:
        _reject()
    relation_map, toast_oid = await fhir._profile_capacity_relation_row(relation_oid, relation.persistence, 0)
    if relation_map.get("relation_oid") != relation_oid:
        _reject()
    catalog_rows = await _native_catalog_rows(fhir, [relation_oid] + ([toast_oid] if toast_oid else []))
    return _observed_catalog(relation, relation_map, toast_oid, catalog_rows)


def _observed_layout(fhir, relation, catalog_by_field, toast_oid):
    return NativeRelationLayout(relation.schema, relation.relation)


def _canonical_catalog(catalog):
    return json.dumps(catalog, sort_keys=True, separators=(",", ":"))


def _retained_source_model(source, native_targets):
    if type(source) is not RetainedNativeSourceLayout or any(
        type(value) is not str for value in (source.model_name, source.schema, source.relation, source.catalog_json)
    ):
        _reject()
    model = _native_model(source.relation, native_targets)
    if (
        model is None
        or source.model_name != model.__tablename__
        or re.fullmatch(re.escape(model.__tablename__) + r"_cms[0-9a-f]{20}", source.relation) is None
        or type(source.schema) is not str
        or re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]{0,62}", source.schema) is None
    ):
        _reject()
    return model


def _require_final_indexes(catalog, relation, model):
    indexes = [index for index in catalog["indexes"] if index["relation_oid"] == relation.oid]
    if len([index for index in indexes if index["indisprimary"]]) != 1:
        _reject()
    declarations = _declarations(relation.relation, model)
    required_names = {name for name in declarations if "facility_unresolved_" not in name}
    if not required_names.issubset({index["index_name"] for index in indexes}):
        _reject()


def _evidence_sequence_statement():
    """Deparse the owned sequence under the same fixed path as its attribute default."""
    sequence_sql = """
        SELECT sequence.oid::bigint AS sequence_oid, namespace.nspname::text AS schema_name,
               sequence.relname::text AS sequence_name, sequence.relpersistence::text AS persistence,
               parameters.seqtypid::bigint AS type_oid, parameters.seqstart, parameters.seqincrement,
               parameters.seqmax, parameters.seqmin, parameters.seqcache, parameters.seqcycle,
               pg_get_expr(definition.adbin, definition.adrelid, true) AS default_expression,
               format('nextval(%L::regclass)', sequence.oid::regclass::text) AS expected_default
          FROM pg_attribute attribute
          JOIN pg_attrdef definition ON definition.adrelid=attribute.attrelid AND definition.adnum=attribute.attnum
          JOIN pg_depend dependency ON dependency.classid='pg_attrdef'::regclass AND dependency.objid=definition.oid
               AND dependency.objsubid=0 AND dependency.refclassid='pg_class'::regclass
               AND dependency.refobjsubid=0 AND dependency.deptype='n'
          JOIN pg_class sequence ON sequence.oid=dependency.refobjid AND sequence.relkind='S'
          JOIN pg_namespace namespace ON namespace.oid=sequence.relnamespace
          JOIN pg_sequence parameters ON parameters.seqrelid=sequence.oid
          JOIN pg_depend ownership ON ownership.classid='pg_class'::regclass AND ownership.objid=sequence.oid
               AND ownership.objsubid=0
               AND ownership.refclassid='pg_class'::regclass AND ownership.refobjid=attribute.attrelid
               AND ownership.refobjsubid=attribute.attnum AND ownership.deptype='a'
         WHERE attribute.attrelid=CAST(:relation_oid AS oid) AND attribute.attname='evidence_id'
        """
    return _fixed_catalog_path_statement(
        "native_catalog AS MATERIALIZED (SELECT COALESCE(jsonb_agg(to_jsonb(catalog_row)), '[]'::jsonb) "
        "AS evidence_sequences FROM native_catalog_path native_path CROSS JOIN LATERAL ("
        + _path_bound_catalog_sql(sequence_sql)
        + ") catalog_row)"
    )


async def _capture_evidence_sequence(fhir, relation, catalog):
    """Permit only the native BIGSERIAL default bound to this heap's owned sequence."""
    row = await fhir.db.first(
        _evidence_sequence_statement(),
        relation_oid=relation.oid,
    )
    if row is None:
        _reject()
    sequence_rows = fhir._pagination_checkpoint_row_mapping(row).get("evidence_sequences")
    if type(sequence_rows) is not list or len(sequence_rows) != 1 or type(sequence_rows[0]) is not dict:
        _reject()
    sequence_by_field = dict(fhir._pagination_checkpoint_row_mapping(sequence_rows[0]))
    attributes = [
        attribute
        for attribute in catalog["attributes"]
        if attribute["relation_oid"] == relation.oid and attribute["attname"] == "evidence_id"
    ]
    if (
        len(attributes) != 1
        or sequence_by_field.get("schema_name") != relation.schema
        or sequence_by_field.get("sequence_name") != relation.relation + "_evidence_id_seq"
        or sequence_by_field.get("persistence") != relation.persistence
        or sequence_by_field.get("type_oid") != 20
        or sequence_by_field.get("default_expression") != sequence_by_field.get("expected_default")
        or attributes[0]["default_expression"] != sequence_by_field.get("expected_default")
    ):
        _reject()
    catalog["evidence_sequence"] = sequence_by_field


async def capture_retained_native_source(fhir, relation, native_targets, *, database=None):
    """Capture the strict final model catalog before cloning its already pinned heap."""
    from process.provider_directory_cms_nonprofile_observation import catalog_observation

    fhir = catalog_observation(fhir, database)
    model = _native_model(relation.relation, native_targets)
    if (
        model is None
        or relation.persistence != "p"
        or re.fullmatch(re.escape(model.__tablename__) + r"_cms[0-9a-f]{20}", relation.relation) is None
    ):
        _reject()
    catalog, _toast_oid = await _capture_model_catalog(fhir, relation, model)
    observed_relation = SimpleNamespace(**vars(relation), oid=catalog["relation"]["relation_oid"])
    _require_final_indexes(catalog, observed_relation, model)
    if model.__tablename__ == "entity_address_evidence":
        await _capture_evidence_sequence(fhir, observed_relation, catalog)
    return RetainedNativeSourceLayout(
        model.__tablename__, relation.schema, relation.relation, _canonical_catalog(_structural_catalog(catalog))
    )


def _structural_catalog(catalog):
    """Exclude only clone-generated physical identities; SQL and operator identities stay exact."""
    relation_oid = catalog["relation"]["relation_oid"]
    attribute_positions = _live_attribute_positions(catalog["attributes"])
    excluded_fields = frozenset(
        "relation_oid index_oid index_name index_schema schema_name relation_name relfilenode toast_relfilenode toast_oid main_bytes tablespace_oid effective_tablespace_oid toast_tablespace_oid toast_effective_tablespace_oid atttypid attcollation indclass indcollation".split()
    )
    structure_by_field = {
        "contract": catalog["contract"],
        "relation": {
            key: field_value for key, field_value in catalog["relation"].items() if key not in excluded_fields
        },
        "has_toast": bool(catalog["relation"]["toast_oid"]),
    }
    for field in ("attributes", "constraints", "indexes", "triggers"):
        entries = []
        for entry in catalog[field]:
            shape_by_field = {key: field_value for key, field_value in entry.items() if key not in excluded_fields}
            shape_by_field["relation_kind"] = "main" if entry["relation_oid"] == relation_oid else "toast"
            if field == "attributes":
                shape_by_field["attnum"] = attribute_positions[entry["relation_oid"]][entry["attnum"]]
            elif field == "indexes":
                shape_by_field["indkey"] = " ".join(
                    str(attribute_positions[entry["relation_oid"]][int(key)]) if int(key) else "0"
                    for key in entry["indkey"].split()
                )
            if (
                field == "attributes"
                and "evidence_sequence" in catalog
                and (shape_by_field["relation_kind"] == "main" and entry["attname"] == "evidence_id")
            ):
                shape_by_field.pop("default_expression")
            entries.append(shape_by_field)
        structure_by_field[field] = sorted(entries, key=_canonical_catalog)
    if "evidence_sequence" in catalog:
        structure_by_field["evidence_sequence"] = {
            key: field_value
            for key, field_value in catalog["evidence_sequence"].items()
            if key
            not in {
                "sequence_oid",
                "schema_name",
                "sequence_name",
                "default_expression",
                "expected_default",
                "type_oid",
            }
        }
    return structure_by_field


def _live_attribute_positions(attributes):
    """LIKE compacts dropped slots; preserve live column order and exact index-to-column identity."""
    return {
        relation_oid: {
            number: position
            for position, number in enumerate(
                sorted(attribute["attnum"] for attribute in attributes if attribute["relation_oid"] == relation_oid),
                1,
            )
        }
        for relation_oid in {attribute["relation_oid"] for attribute in attributes}
    }


async def capture_retained_native_layout(
    fhir, relation, source_layout, native_targets, *, database=None, observed_catalog=None
):
    """Require structural identity with the immutable original, despite generated clone index names."""
    from process.provider_directory_cms_nonprofile_observation import catalog_observation

    fhir = catalog_observation(fhir, database)
    model = _retained_source_model(source_layout, native_targets)
    if relation.relation != model.__tablename__ or relation.persistence != "p":
        _reject()
    try:
        original = json.loads(source_layout.catalog_json)
        if (
            _canonical_catalog(original) != source_layout.catalog_json
            or original["contract"] != "cms-native-observed-layout.v2"
        ):
            _reject()
        catalog, toast_oid = await _observe_catalog(fhir, relation, observed_catalog=observed_catalog)
        if model.__tablename__ == "entity_address_evidence":
            observed_relation = SimpleNamespace(**vars(relation), oid=catalog["relation"]["relation_oid"])
            await _capture_evidence_sequence(fhir, observed_relation, catalog)
        if _structural_catalog(catalog) != original:
            _reject()
    except KeyError, TypeError, ValueError:
        _reject()

    return _observed_layout(fhir, relation, catalog, toast_oid)


def _retained_phase_structure(original, actual, phase):
    """Require the unchanged native heap and bounded recipe multisets during indexing."""
    expected, observed = json.loads(_canonical_catalog(original)), _structural_catalog(actual)
    expected_indexes = [entry for entry in expected["indexes"] if entry["relation_kind"] == "main"]
    actual_indexes = [entry for entry in observed["indexes"] if entry["relation_kind"] == "main"]
    expected_constraints = [entry for entry in expected["constraints"] if entry["constraint_type"] in {"p", "u"}]
    actual_constraints = [entry for entry in observed["constraints"] if entry["constraint_type"] in {"p", "u"}]
    if phase == "loading" and (actual_indexes or actual_constraints):
        _reject()
    available = Counter(_canonical_catalog(entry) for entry in expected_indexes)
    for index in actual_indexes:
        key = _canonical_catalog(index)
        if not available[key] and not index["indisprimary"] and index["indisunique"]:
            key = _canonical_catalog({**index, "indisprimary": True})
        if not available[key]:
            _reject()
        available[key] -= 1
    if Counter(_canonical_catalog(entry) for entry in actual_constraints) - Counter(
        _canonical_catalog(entry) for entry in expected_constraints
    ):
        _reject()
    for structure in (expected, observed):
        structure["indexes"] = [entry for entry in structure["indexes"] if entry["relation_kind"] != "main"]
        structure["constraints"] = [
            entry for entry in structure["constraints"] if entry["constraint_type"] not in {"p", "u"}
        ]
    if expected != observed:
        _reject()


async def capture_retained_native_phase(
    fhir, relation, annotation, native_targets, *, database=None, observed_catalog=None
):
    """An issued Reader recipe authorizes only its original loading/indexing heap."""
    from process.provider_directory_cms_nonprofile_observation import catalog_observation

    fhir = catalog_observation(fhir, database)
    from process.network_registry_cms_prepared_address_pin import PinnedRegistryCMSAddressInput

    if type(annotation.source_input) is not PinnedRegistryCMSAddressInput:
        _reject()
    annotation.source_input.require_annotation(annotation)
    if (relation.schema, relation.relation) != (annotation.schema, annotation.relation):
        _reject()
    if annotation.phase == "finished":
        return await capture_retained_native_layout(
            fhir, relation, annotation.source_layout, native_targets, observed_catalog=observed_catalog
        )
    if annotation.phase not in {"loading", "indexing"}:
        _reject()
    await annotation.source_input.verify_transaction()
    source_layout = annotation.source_layout
    model = _retained_source_model(source_layout, native_targets)
    if relation.relation != model.__tablename__ or relation.persistence != "p":
        _reject()
    original = json.loads(source_layout.catalog_json)
    if (
        _canonical_catalog(original) != source_layout.catalog_json
        or original.get("contract") != "cms-native-observed-layout.v2"
    ):
        _reject()
    catalog, toast_oid = await _observe_catalog(fhir, relation, observed_catalog=observed_catalog)
    if model.__tablename__ == "entity_address_evidence":
        observed_relation = SimpleNamespace(**vars(relation), oid=catalog["relation"]["relation_oid"])
        await _capture_evidence_sequence(fhir, observed_relation, catalog)
    _retained_phase_structure(original, catalog, annotation.phase)
    return _observed_layout(fhir, relation, catalog, toast_oid)


async def capture_scratch_layout(fhir, relation, *, database=None):
    """Observe the issued typed output's exact layout without using Profile projections."""
    from process import provider_directory_artifact_scratch_inputs as scratch

    proof = await scratch.scratch_relation_proof(fhir, relation, database=database)
    if proof is None:
        return None
    captured = await _capture_scratch_proof_layout(fhir, relation, proof, database=database)
    if await scratch.scratch_relation_proof(fhir, relation, database=database) != proof:
        _reject()
    return captured


async def _capture_scratch_proof_layout(fhir, relation, proof, *, database=None, observed_catalog=None):
    """Keep the single-relation native physical and TOAST checks shared by both paths."""
    from process.provider_directory_cms_nonprofile_observation import catalog_observation
    from process.provider_directory_output_snapshot_catalog import output_models

    reader = catalog_observation(fhir, database)
    catalog, toast_oid = await _observe_catalog(reader, relation, observed_catalog=observed_catalog)
    observed_relation = SimpleNamespace(**vars(relation), oid=catalog["relation"]["relation_oid"])
    for index in catalog["indexes"]:
        _assert_index_physical(index, observed_relation)
    _assert_indexes(
        [index for index in catalog["indexes"] if index["relation_oid"] == toast_oid],
        catalog["attributes"],
        observed_relation,
        output_models()[proof.target],
        toast_oid,
    )
    return _observed_layout(reader, relation, catalog, toast_oid)


async def _scratch_native_catalogs(fhir, relations, proofs):
    """Batch only proof-covered heaps sharing their exact original catalog executor."""
    group_by_executor_id = {}
    for relation in relations:
        coordinate = (relation.schema, relation.relation)
        if coordinate not in proofs:
            continue
        _proof, database = proofs[coordinate]
        executor = fhir.db if database is None else database
        _database, members = group_by_executor_id.setdefault(id(executor), (database, []))
        members.append(relation)
    observed_by_coordinate = {}
    for database, members in group_by_executor_id.values():
        observed_by_coordinate.update(await observe_native_catalog_batch(fhir, members, database=database))
    return observed_by_coordinate


@asynccontextmanager
async def scratch_layout_batch(fhir, relations, *, database_for=None):
    """Keep both proof boundaries around every native and ordinary physical check."""
    from process import provider_directory_artifact_scratch_inputs as scratch

    async with scratch.scratch_relation_batch(fhir, relations, database_for=database_for) as proofs:
        layout_by_coordinate, observed_by_coordinate = {}, {}
        try:
            observed_by_coordinate = await _scratch_native_catalogs(fhir, relations, proofs)
            for relation in relations:
                coordinate = (relation.schema, relation.relation)
                if coordinate in proofs:
                    proof, database = proofs[coordinate]
                    layout_by_coordinate[coordinate] = await _capture_scratch_proof_layout(
                        fhir,
                        relation,
                        proof,
                        database=database,
                        observed_catalog=observed_by_coordinate[(relation.schema, relation.relation)],
                    )
            yield layout_by_coordinate
        finally:
            layout_by_coordinate.clear()
            observed_by_coordinate.clear()
