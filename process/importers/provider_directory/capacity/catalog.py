# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Provider-directory profile relation catalog inspection, native guards, and storage layouts."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from typing import Any

from db.models import (
    ImportRun,
    ProviderDirectoryProfileBuildCheckpoint,
    ProviderDirectoryProfileCapacityLeaseConsumption,
    ProviderDirectoryProfileCapacityPreflightReceipt,
    ProviderDirectoryProfileDeltaReceipt,
    ProviderDirectoryProfileServingGeneration,
    db,
)
from process import provider_directory_profile as profile_artifact
from process import provider_directory_profile_capacity as profile_capacity
from process import provider_directory_profile_capacity_control_projection as profile_capacity_projection
from process import provider_directory_profile_initial_contract as profile_initial_contract
from process.importers.provider_directory.compat import monolith_attr, monolith_module, monolith_override
from process.importers.provider_directory.publication import (
    ProviderDirectoryArtifactBuildStale,
    _identity_hash,
    _ProviderDirectoryProfileCapacityLayout,
    _ProviderDirectoryProfileDatabaseCapacityIdentity,
    _ProviderDirectoryProfileRelationStorageLayout,
    _ProviderDirectoryProfileServingState,
)

__all__ = (
    "_PROFILE_CAPACITY_ATTRIBUTE_SQL",
    "_PROFILE_CAPACITY_CONSTRAINT_SQL",
    "_PROFILE_CAPACITY_DATABASE_IDENTITY_SQL",
    "_assert_profile_capacity_native_guards",
    "_assert_profile_capacity_receipt_trigger_shape",
    "_assert_profile_capacity_serving",
    "_assert_profile_capacity_trigger_shape",
    "_profile_capacity_database_row",
    "_profile_capacity_index_groups",
    "_profile_capacity_index_page_union_bound",
    "_profile_capacity_measured_layout",
    "_profile_capacity_native_guard_policy",
    "_profile_capacity_relation_catalog",
    "_profile_capacity_relation_row",
    "_profile_capacity_storage_layout",
    "_profile_capacity_structural_attributes",
    "_profile_capacity_structural_constraints",
    "_profile_capacity_tablespaces",
    "_provider_directory_profile_capacity_database_identity",
    "_provider_directory_profile_capacity_relation_layout",
    "_provider_directory_profile_relation_storage_fingerprint",
    "_provider_directory_profile_stage_layout",
    "_provider_directory_profile_stage_relation_identity",
    "_require_provider_directory_profile_stage_oid",
    "_validate_profile_capacity_relation_row",
)


_PROFILE_CAPACITY_ATTRIBUTE_SQL = """
    SELECT attribute.attrelid::bigint AS relation_oid,
           attribute.attnum,
           attribute.attname::text AS attname,
           attribute.atttypid::bigint AS atttypid,
           attribute.atttypmod,
           attribute.attcollation::bigint AS attcollation,
           attribute.attnotnull,
           attribute.attstorage::text AS attstorage,
           attribute.attcompression::text AS attcompression,
           attribute.attgenerated::text AS attgenerated,
           attribute.attidentity::text AS attidentity,
           attribute.atthasdef,
           type_row.typlen,
           COALESCE(
               pg_get_expr(
                   default_row.adbin,
                   default_row.adrelid,
                   true
               ),
               ''
           ) AS default_expression
      FROM pg_attribute AS attribute
      JOIN pg_type AS type_row ON type_row.oid = attribute.atttypid
      LEFT JOIN pg_attrdef AS default_row
        ON default_row.adrelid = attribute.attrelid
       AND default_row.adnum = attribute.attnum
     WHERE attribute.attrelid = ANY(CAST(:relation_oids AS oid[]))
       AND attribute.attnum > 0
       AND NOT attribute.attisdropped
     ORDER BY attribute.attrelid, attribute.attnum;
"""

_PROFILE_CAPACITY_CONSTRAINT_SQL = """
    SELECT constraint_row.conrelid::bigint AS relation_oid,
           constraint_row.contype::text AS constraint_type,
           constraint_row.condeferrable,
           constraint_row.condeferred,
           constraint_row.convalidated,
           constraint_row.connoinherit,
           pg_get_constraintdef(
               constraint_row.oid,
               true
           ) AS constraint_definition
      FROM pg_constraint AS constraint_row
     WHERE constraint_row.conrelid = ANY(CAST(:relation_oids AS oid[]))
     ORDER BY constraint_row.conrelid,
              constraint_row.contype,
              pg_get_constraintdef(constraint_row.oid, true);
"""

_PROFILE_CAPACITY_DATABASE_IDENTITY_SQL = """
SELECT current_setting('server_version_num')::integer
                   AS postgres_server_version_num,
               pg_size_bytes(current_setting('block_size'))::bigint
                   AS postgres_block_size_bytes,
               pg_size_bytes(current_setting('wal_block_size'))::bigint
                   AS postgres_wal_block_size_bytes,
               pg_size_bytes(current_setting('wal_segment_size'))::bigint
                   AS postgres_wal_segment_size_bytes,
               current_setting('full_page_writes')::boolean
                   AS postgres_full_page_writes,
               current_setting('wal_compression')::text
                   AS postgres_wal_compression,
               current_setting('wal_level')::text
                   AS postgres_wal_level,
               current_setting('wal_log_hints')::boolean
                   AS postgres_wal_log_hints,
               current_setting('data_checksums')::boolean
                   AS postgres_data_checksums,
               current_setting('default_toast_compression')::text
                   AS postgres_default_toast_compression,
               EXTRACT(
                   epoch FROM current_setting(
                       'checkpoint_timeout'
                   )::interval
               )::bigint AS postgres_checkpoint_timeout_seconds,
               pg_size_bytes(current_setting('max_wal_size'))::bigint
                   AS postgres_max_wal_size_bytes,
               pg_current_wal_insert_lsn()::text AS wal_lsn;
"""


def _profile_capacity_index_page_union_bound(*page_sets: tuple[int, ...]) -> tuple[int, ...]:
    """Cover validated B-trees, including the first insert's metapage and leaf."""
    sorted_sets = [sorted(pages, reverse=True) for pages in page_sets]
    maximum_count = max(len(pages) for pages in sorted_sets)
    return tuple(
        max(2, max((pages[index] if index < len(pages) else 0) for pages in sorted_sets))
        for index in range(maximum_count)
    )


async def _profile_capacity_relation_row(
    relation_oid: int,
    expected_persistence: str,
    expected_user_trigger_count: int,
    *,
    database=None,
) -> tuple[dict[str, Any], int | None]:
    database = monolith_override("db", db) if database is None else database
    relation_row = await database.first(
        monolith_attr("_PROFILE_CAPACITY_RELATION_SQL"),
        relation_oid=relation_oid,
    )
    return await monolith_override("_validate_profile_capacity_relation_row", _validate_profile_capacity_relation_row)(
        relation_row, expected_persistence, expected_user_trigger_count, database=database
    )


async def _validate_profile_capacity_relation_row(
    relation_row,
    expected_persistence: str,
    expected_user_trigger_count: int,
    *,
    database=None,
) -> tuple[dict[str, Any], int | None]:
    """Validate fresh metadata through the shared native relation contract."""
    from process.provider_directory_relation_validation import validate_relation_row

    return await validate_relation_row(
        monolith_module(), relation_row, expected_persistence, expected_user_trigger_count, database=database
    )


async def _profile_capacity_relation_catalog(
    relation_oids: list[int],
    *,
    database=None,
) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
]:
    catalog_queries = (
        monolith_override("_PROFILE_CAPACITY_ATTRIBUTE_SQL", _PROFILE_CAPACITY_ATTRIBUTE_SQL),
        monolith_attr("_PROFILE_CAPACITY_INDEX_SQL"),
        monolith_override("_PROFILE_CAPACITY_CONSTRAINT_SQL", _PROFILE_CAPACITY_CONSTRAINT_SQL),
        monolith_attr("_PROFILE_CAPACITY_TRIGGER_SQL"),
    )
    database = monolith_override("db", db) if database is None else database
    catalog_rows = [await database.all(catalog_query, relation_oids=relation_oids) for catalog_query in catalog_queries]
    row_mapper = monolith_attr("_pagination_checkpoint_row_mapping")
    attributes, indexes, constraints, triggers = (
        [dict(row_mapper(catalog_row)) for catalog_row in relation_rows] for relation_rows in catalog_rows
    )
    return attributes, indexes, constraints, triggers


def _assert_profile_capacity_receipt_trigger_shape(
    triggers: list[dict[str, Any]],
    observed_trigger_sources: set[str],
) -> None:
    """Require immutable history plus one exact single-use update."""

    expected_update_source = (
        "BEGIN IF OLD.consumed_at IS NOT NULL OR NEW.consumed_at IS NULL "
        "OR NEW.consumed_run_id IS NULL OR NEW.consumed_attestation_id IS NULL "
        "OR to_jsonb(NEW) - ARRAY[ 'consumed_at', 'consumed_run_id', "
        "'consumed_attestation_id' ]::text[] IS DISTINCT FROM to_jsonb(OLD) - "
        "ARRAY[ 'consumed_at', 'consumed_run_id', 'consumed_attestation_id' ]::text[] "
        "THEN RAISE EXCEPTION "
        "'provider_directory_profile_capacity_preflight_update_invalid'; "
        "END IF; RETURN NEW; END;"
    )
    expected_delete_source = (
        "BEGIN RAISE EXCEPTION 'provider_directory_profile_capacity_preflight_history_immutable'; END;"
    )
    has_invalid_trigger = (
        {int(trigger["tgtype"]) for trigger in triggers} != {10, 19, 34}
        or any(trigger.get("trigger_enabled") != "A" for trigger in triggers)
        or observed_trigger_sources != {expected_update_source, expected_delete_source}
    )
    if has_invalid_trigger:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_preflight_trigger_shape_changed")


def _assert_profile_capacity_trigger_shape(
    triggers: list[dict[str, Any]],
    expected_user_trigger_count: int,
    expected_immutable_trigger_error: str | None,
    expected_single_use_receipt: bool = False,
) -> None:
    """Require the exact immutable or single-use trigger catalog shape."""

    if len(triggers) != expected_user_trigger_count:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_trigger_shape_changed")
    if not expected_user_trigger_count:
        return
    observed_trigger_sources = {
        monolith_override("re", re).sub(r"\s+", " ", str(entry.get("trigger_function_source") or "")).strip()
        for entry in triggers
    }
    if expected_single_use_receipt:
        if expected_user_trigger_count != 3 or expected_immutable_trigger_error is not None:
            raise ProviderDirectoryArtifactBuildStale(
                "provider_directory_profile_capacity_preflight_trigger_shape_changed"
            )
        monolith_override(
            "_assert_profile_capacity_receipt_trigger_shape", _assert_profile_capacity_receipt_trigger_shape
        )(triggers, observed_trigger_sources)
        return
    expected_trigger_source = f"BEGIN RAISE EXCEPTION '{expected_immutable_trigger_error}'; END;"
    has_invalid_trigger = (
        expected_user_trigger_count != 2
        or not expected_immutable_trigger_error
        or {int(trigger["tgtype"]) for trigger in triggers} != {26, 34}
        or any(trigger.get("trigger_enabled") != "A" for trigger in triggers)
        or observed_trigger_sources != {expected_trigger_source}
    )
    if has_invalid_trigger:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_immutable_trigger_shape_changed")


def _profile_capacity_structural_attributes(
    attributes: list[dict[str, Any]],
    relation_oid: int,
) -> list[dict[str, Any]]:
    return sorted(
        (
            {
                **{
                    field_name: field_value
                    for field_name, field_value in attribute.items()
                    if field_name != "relation_oid"
                },
                "relation_kind": ("main" if int(attribute["relation_oid"]) == relation_oid else "toast"),
            }
            for attribute in attributes
        ),
        key=lambda attribute_shape: (
            attribute_shape["relation_kind"],
            int(attribute_shape["attnum"]),
        ),
    )


def _profile_capacity_structural_constraints(
    constraints: list[dict[str, Any]],
    relation_oid: int,
) -> list[dict[str, Any]]:
    return sorted(
        (
            {
                **{
                    field_name: field_value
                    for field_name, field_value in constraint.items()
                    if field_name != "relation_oid"
                },
                "relation_kind": ("main" if int(constraint["relation_oid"]) == relation_oid else "toast"),
            }
            for constraint in constraints
        ),
        key=lambda constraint_shape: monolith_override("json", json).dumps(
            constraint_shape,
            sort_keys=True,
            separators=(",", ":"),
        ),
    )


def _profile_capacity_index_groups(
    indexes: list[dict[str, Any]],
    relation_oid: int,
    toast_oid: int | None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    main_indexes = [index for index in indexes if int(index["relation_oid"]) == relation_oid]
    toast_indexes = [index for index in indexes if toast_oid is not None and int(index["relation_oid"]) == toast_oid]
    return main_indexes, toast_indexes


def _profile_capacity_tablespaces(
    relation_map: Mapping[str, Any],
    indexes: list[dict[str, Any]],
    toast_oid: int | None,
) -> tuple[int, ...]:
    tablespace_oids = {
        int(relation_map["effective_tablespace_oid"]),
        *(int(index["effective_tablespace_oid"]) for index in indexes),
    }
    if toast_oid is not None:
        tablespace_oids.add(int(relation_map["toast_effective_tablespace_oid"]))
    return tuple(sorted(tablespace_oids))


def _profile_capacity_storage_layout(
    relation_oid: int,
    toast_oid: int | None,
    relation_map: Mapping[str, Any],
    attributes: list[dict[str, Any]],
    indexes: list[dict[str, Any]],
    exact_payload_by_field: dict[str, Any],
    structural_payload_by_field: dict[str, Any],
) -> _ProviderDirectoryProfileRelationStorageLayout:
    main_indexes, toast_indexes = monolith_override("_profile_capacity_index_groups", _profile_capacity_index_groups)(
        indexes,
        relation_oid,
        toast_oid,
    )
    block_size = monolith_override("profile_capacity", profile_capacity).POSTGRES_BLOCK_SIZE_BYTES
    return _ProviderDirectoryProfileRelationStorageLayout(
        exact_fingerprint=monolith_override("_identity_hash", _identity_hash)(exact_payload_by_field),
        structural_fingerprint=monolith_override("_identity_hash", _identity_hash)(structural_payload_by_field),
        relation_oid=relation_oid,
        toast_oid=toast_oid,
        main_index_oids=tuple(int(index["index_oid"]) for index in main_indexes),
        main_index_pages=tuple(
            max(1, monolith_override("math", math).ceil(int(index["main_bytes"]) / block_size))
            for index in main_indexes
        ),
        toast_index_oids=tuple(int(index["index_oid"]) for index in toast_indexes),
        toast_index_pages=tuple(
            max(1, monolith_override("math", math).ceil(int(index["main_bytes"]) / block_size))
            for index in toast_indexes
        ),
        toastable_columns=tuple(
            str(attribute["attname"])
            for attribute in attributes
            if int(attribute["relation_oid"]) == relation_oid
            and attribute.get("attstorage") != "p"
            and int(attribute.get("typlen") or 0) == -1
        ),
        effective_tablespace_oids=monolith_override("_profile_capacity_tablespaces", _profile_capacity_tablespaces)(
            relation_map,
            indexes,
            toast_oid,
        ),
    )


async def _provider_directory_profile_relation_storage_fingerprint(
    relation_oid: int,
    *,
    expected_persistence: str,
    expected_user_trigger_count: int = 0,
    expected_immutable_trigger_error: str | None = None,
    expected_single_use_receipt: bool = False,
    database=None,
) -> _ProviderDirectoryProfileRelationStorageLayout:
    """Prove exact PG18 heap/B-tree identity and cutover structure."""
    from process.provider_directory_cms_nonprofile_observation import catalog_observation

    catalog_reader = catalog_observation(monolith_module(), database)
    relation_map, toast_oid = await catalog_reader._profile_capacity_relation_row(
        relation_oid,
        expected_persistence,
        expected_user_trigger_count,
    )
    relation_oids = [relation_oid]
    if toast_oid is not None:
        relation_oids.append(toast_oid)
    attributes, indexes, constraints, triggers = await catalog_reader._profile_capacity_relation_catalog(relation_oids)
    dependencies = await monolith_override(
        "profile_capacity_projection", profile_capacity_projection
    ).assert_relation_guards(
        catalog_reader,
        relation_map,
        triggers,
        relation_oid,
        attributes,
        indexes,
        constraints,
        (expected_user_trigger_count, expected_immutable_trigger_error, expected_single_use_receipt),
    )
    exact_payload, structural_payload = monolith_attr("_profile_capacity_fingerprint_payloads")(
        relation_map,
        attributes,
        indexes,
        constraints,
        triggers,
        relation_oid,
    )
    if dependencies is not None:
        exact_payload["guard_dependencies"] = dependencies
    return monolith_override("_profile_capacity_storage_layout", _profile_capacity_storage_layout)(
        relation_oid,
        toast_oid,
        relation_map,
        attributes,
        indexes,
        exact_payload,
        structural_payload,
    )


def _profile_capacity_native_guard_policy(
    role, expected_user_trigger_count, expected_immutable_trigger_error, expected_single_use_receipt
):
    """Resolve the existing native controls without treating unknown triggers as safe."""
    inferred_policy_by_role = {
        ProviderDirectoryProfileDeltaReceipt.__tablename__: (
            2,
            "provider_directory_profile_delta_receipt_immutable",
            False,
        ),
        ProviderDirectoryProfileCapacityLeaseConsumption.__tablename__: (
            2,
            "provider_directory_profile_capacity_consumption_immutable",
            False,
        ),
        ProviderDirectoryProfileCapacityPreflightReceipt.__tablename__: (3, None, True),
        monolith_override("profile_initial_contract", profile_initial_contract).RECEIPT_TABLE: (3, None, False),
        "provider_directory_cms_serving_receipt": (2, None, False),
    }
    if expected_user_trigger_count == 0 and role in inferred_policy_by_role:
        expected_user_trigger_count, inferred_error, inferred_single_use = inferred_policy_by_role[role]
        expected_immutable_trigger_error = inferred_error or expected_immutable_trigger_error
        expected_single_use_receipt = expected_single_use_receipt or inferred_single_use
    if (
        expected_single_use_receipt
        and expected_user_trigger_count != 3
        or expected_immutable_trigger_error is not None
        and expected_user_trigger_count != 2
    ):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_trigger_expectations_invalid")
    return expected_user_trigger_count, expected_immutable_trigger_error, expected_single_use_receipt


async def _provider_directory_profile_capacity_relation_layout(
    relation_oid: int,
    *,
    expected_persistence: str,
    expected_user_trigger_count: int = 0,
    expected_immutable_trigger_error: str | None = None,
    expected_single_use_receipt: bool = False,
    database=None,
) -> _ProviderDirectoryProfileCapacityLayout:
    """Validate native semantics and measure numeric layout without a custody digest."""
    database = monolith_override("db", db) if database is None else database
    relation_row = await database.first(
        monolith_attr("_PROFILE_CAPACITY_NUMERIC_RELATION_SQL"), relation_oid=relation_oid
    )
    if relation_row is None:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_storage_shape_missing")
    relation_by_field = dict(monolith_attr("_pagination_checkpoint_row_mapping")(relation_row))
    role = relation_by_field["relation_name"]
    expected_user_trigger_count, expected_immutable_trigger_error, expected_single_use_receipt = monolith_override(
        "_profile_capacity_native_guard_policy", _profile_capacity_native_guard_policy
    )(role, expected_user_trigger_count, expected_immutable_trigger_error, expected_single_use_receipt)
    relation_by_field, toast_oid = await monolith_override(
        "_validate_profile_capacity_relation_row", _validate_profile_capacity_relation_row
    )(relation_row, expected_persistence, expected_user_trigger_count, database=database)
    relations = [observed_oid for observed_oid in (relation_oid, toast_oid) if observed_oid is not None]
    attributes, indexes, constraints, triggers = await monolith_override(
        "_profile_capacity_relation_catalog", _profile_capacity_relation_catalog
    )(relations, database=database)
    monolith_attr("_profile_capacity_structural_indexes")(indexes, relation_oid)
    if any(entry.get("convalidated") is not True for entry in constraints):
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_constraint_unvalidated")
    await monolith_override("_assert_profile_capacity_native_guards", _assert_profile_capacity_native_guards)(
        database,
        relation_by_field,
        attributes,
        indexes,
        constraints,
        triggers,
        (expected_user_trigger_count, expected_immutable_trigger_error, expected_single_use_receipt),
    )
    return monolith_override("_profile_capacity_measured_layout", _profile_capacity_measured_layout)(
        relation_by_field, toast_oid, attributes, indexes
    )


def _profile_capacity_measured_layout(relation, toast_oid, attributes, indexes):
    """Return only names and numeric native layout inputs for bounded projections."""
    relation_oid = int(relation["relation_oid"])
    main, toast = monolith_override("_profile_capacity_index_groups", _profile_capacity_index_groups)(
        indexes, relation_oid, toast_oid
    )
    return _ProviderDirectoryProfileCapacityLayout(
        schema_name=relation["schema_name"],
        relation_name=relation["relation_name"],
        relation_oid=relation_oid,
        toast_oid=toast_oid,
        main_index_oids=tuple(int(item["index_oid"]) for item in main),
        main_index_pages=tuple(
            max(
                1,
                monolith_override("math", math).ceil(
                    int(item["main_bytes"])
                    / monolith_override("profile_capacity", profile_capacity).POSTGRES_BLOCK_SIZE_BYTES
                ),
            )
            for item in main
        ),
        toast_index_oids=tuple(int(item["index_oid"]) for item in toast),
        toast_index_pages=tuple(
            max(
                1,
                monolith_override("math", math).ceil(
                    int(item["main_bytes"])
                    / monolith_override("profile_capacity", profile_capacity).POSTGRES_BLOCK_SIZE_BYTES
                ),
            )
            for item in toast
        ),
        toastable_columns=tuple(
            str(item["attname"])
            for item in attributes
            if int(item["relation_oid"]) == relation_oid
            and item.get("attstorage") != "p"
            and int(item.get("typlen") or 0) == -1
        ),
    )


async def _assert_profile_capacity_native_guards(
    database, relation, attributes, indexes, constraints, triggers, expectations
):
    """Reuse native guard semantics; never retain their catalog identity as authority."""
    role = relation["relation_name"]
    if role == monolith_override("profile_initial_contract", profile_initial_contract).RECEIPT_TABLE:
        from process.provider_directory_profile_initial_guards import (
            assert_initial_receipt_catalog,
            assert_initial_receipt_guards,
        )

        await assert_initial_receipt_guards(database, relation, triggers)
        assert_initial_receipt_catalog(relation["relation_oid"], attributes, indexes, constraints)
    elif role == ProviderDirectoryProfileServingGeneration.__tablename__:
        from process.provider_directory_cms_receipt_guard import assert_profile_receipt_guards

        if relation["user_trigger_count"]:
            await assert_profile_receipt_guards(database, relation, triggers)
    elif role == "provider_directory_cms_serving_receipt":
        from process.provider_directory_cms_receipt_guard import assert_common_receipt_guards

        await assert_common_receipt_guards(database, relation, triggers)
    elif role == ImportRun.__tablename__ and triggers:
        from process.provider_directory_import_run_guards import assert_import_run_guards

        await assert_import_run_guards(database, relation, triggers)
    else:
        monolith_override("_assert_profile_capacity_trigger_shape", _assert_profile_capacity_trigger_shape)(
            triggers, *expectations
        )


async def _profile_capacity_database_row(
    serving_state: _ProviderDirectoryProfileServingState,
) -> Mapping[str, Any]:
    """Read numeric PostgreSQL settings used by conservative capacity math."""
    row = await monolith_override("db", db).first(
        monolith_override("_PROFILE_CAPACITY_DATABASE_IDENTITY_SQL", _PROFILE_CAPACITY_DATABASE_IDENTITY_SQL)
    )
    if row is None:
        raise RuntimeError("provider_directory_profile_capacity_database_settings_missing")
    return monolith_attr("_pagination_checkpoint_row_mapping")(row)


async def _provider_directory_profile_capacity_database_identity(
    schema: str,
    serving_state: _ProviderDirectoryProfileServingState,
) -> _ProviderDirectoryProfileDatabaseCapacityIdentity:
    """Measure configured logical targets and numeric PostgreSQL capacity."""
    numeric_by_field = dict(
        await monolith_override("_profile_capacity_database_row", _profile_capacity_database_row)(serving_state)
    )
    relations_by_role = {}
    table_by_role = {
        "evidence_target": monolith_override("profile_artifact", profile_artifact).PROFILE_EVIDENCE_TABLE,
        "profile_target": monolith_override("profile_artifact", profile_artifact).PROFILE_TABLE,
        "build_checkpoint": ProviderDirectoryProfileBuildCheckpoint.__tablename__,
        "serving_generation": ProviderDirectoryProfileServingGeneration.__tablename__,
        "delta_receipt": ProviderDirectoryProfileDeltaReceipt.__tablename__,
        "import_run": ImportRun.__tablename__,
        "capacity_consumption": ProviderDirectoryProfileCapacityLeaseConsumption.__tablename__,
    }
    for role, name in table_by_role.items():
        coordinate_by_field = {"schema": schema, "name": name}
        if role.endswith("_target"):
            targets_by_role = getattr(serving_state, "targets", {})
            coordinate_by_field = dict(targets_by_role.get(role.removesuffix("_target"), coordinate_by_field))
        oid = await monolith_attr("_provider_directory_relation_oid")(
            coordinate_by_field["schema"], coordinate_by_field["name"]
        )
        if oid is None:
            raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_relation_missing")
        layout = await monolith_override(
            "_provider_directory_profile_capacity_relation_layout", _provider_directory_profile_capacity_relation_layout
        )(oid, expected_persistence="p")
        relations_by_role[role] = {
            **coordinate_by_field,
            "main_index_pages": list(
                monolith_override("_profile_capacity_index_page_union_bound", _profile_capacity_index_page_union_bound)(
                    layout.main_index_pages
                )
            ),
            "toast_index_pages": list(
                monolith_override("_profile_capacity_index_page_union_bound", _profile_capacity_index_page_union_bound)(
                    layout.toast_index_pages
                )
            ),
            "toastable_column_count": len(layout.toastable_columns),
        }
    return _ProviderDirectoryProfileDatabaseCapacityIdentity(**numeric_by_field, relations=relations_by_role)


def _assert_profile_capacity_serving(
    expected: _ProviderDirectoryProfileServingState,
    observed: _ProviderDirectoryProfileServingState | None,
) -> None:
    if observed != expected:
        raise ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_serving_generation_changed")


async def _provider_directory_profile_stage_relation_identity(
    schema: str,
    stage_table: str,
) -> tuple[int, str, str] | None:
    row = await monolith_override("db", db).first(
        """
        SELECT cls.oid::bigint AS relation_oid,
               cls.relkind::text AS relation_kind,
               cls.relpersistence::text AS relation_persistence
          FROM pg_class cls
          JOIN pg_namespace ns ON ns.oid = cls.relnamespace
         WHERE ns.nspname = :schema_name
           AND cls.relname = :relation_name;
        """,
        schema_name=schema,
        relation_name=stage_table,
    )
    if row is None:
        return None
    row_map = monolith_attr("_pagination_checkpoint_row_mapping")(row)
    return (
        int(row_map["relation_oid"]),
        str(row_map["relation_kind"]),
        str(row_map["relation_persistence"]),
    )


async def _require_provider_directory_profile_stage_oid(
    schema: str,
    stage_table: str,
) -> int:
    identity = await monolith_override(
        "_provider_directory_profile_stage_relation_identity", _provider_directory_profile_stage_relation_identity
    )(
        schema,
        stage_table,
    )
    if identity is None or identity[0] <= 0 or identity[1:] != ("r", "p"):
        raise RuntimeError("provider_directory_profile_stage_identity_invalid:" + stage_table)
    return identity[0]


async def _provider_directory_profile_stage_layout(
    schema: str,
    stage_table: str,
    *,
    lock_relation: bool,
) -> _ProviderDirectoryProfileCapacityLayout:
    """Measure a named logged stage under the payload DDL lock when needed."""
    if lock_relation:
        await monolith_override("db", db).status(
            f"LOCK TABLE {monolith_attr('_unscoped_qt')(schema, stage_table)} IN ACCESS SHARE MODE;"
        )
    identity = await monolith_override(
        "_provider_directory_profile_stage_relation_identity", _provider_directory_profile_stage_relation_identity
    )(schema, stage_table)
    if identity is None or identity[1:] != ("r", "p"):
        raise ProviderDirectoryArtifactBuildStale(
            "provider_directory_profile_stage_storage_shape_invalid:" + stage_table
        )
    return await monolith_override(
        "_provider_directory_profile_capacity_relation_layout", _provider_directory_profile_capacity_relation_layout
    )(identity[0], expected_persistence="p")
