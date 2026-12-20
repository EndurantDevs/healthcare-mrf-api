# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Validate freshly observed native relation metadata with the existing FHIR guards."""

from __future__ import annotations

from typing import Any


async def validate_relation_row(
    fhir,
    relation_row,
    expected_persistence: str,
    expected_user_trigger_count: int,
    *,
    database=None,
    is_partition_parent: bool = False,
    is_partition_leaf: bool = False,
) -> tuple[dict[str, Any], int | None]:
    """Validate freshly observed heap, partitioned, and TOAST metadata with the existing native guards."""
    database = fhir.db if database is None else database
    if relation_row is None:
        raise fhir.ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_storage_shape_missing")
    relation_map = dict(fhir._pagination_checkpoint_row_mapping(relation_row))
    if (
        expected_user_trigger_count == 0
        and relation_map.get("relation_name") == fhir.ImportRun.__tablename__
        and (fhir.profile_initial.requested(fhir) or int(relation_map.get("user_trigger_count") or 0))
    ):
        from process.provider_directory_import_run_guards import assert_import_run_guards

        await assert_import_run_guards(database, relation_map)
        expected_user_trigger_count = 12
    if (
        expected_user_trigger_count == 0
        and relation_map.get("relation_name") == "provider_directory_profile_serving_generation"
    ):
        from process.provider_directory_cms_receipt_guard import profile_receipt_guard_count

        expected_user_trigger_count = await profile_receipt_guard_count(database, relation_map)
    toast_oid = int(relation_map.get("toast_oid") or 0) or None
    expected_inheritance = 1 if is_partition_leaf else 0
    has_unsafe_identity = (
        relation_map.get("relkind") != ("p" if is_partition_parent else "r")
        or relation_map.get("relpersistence") != expected_persistence
        or (not is_partition_parent and relation_map.get("table_am") != "heap")
        or (relation_map.get("relreplident") == "f")
        or (relation_map.get("relrowsecurity") is not False)
        or (relation_map.get("relforcerowsecurity") is not False)
        or (relation_map.get("relispartition") is not is_partition_leaf)
        or (int(relation_map.get("user_trigger_count") or 0) != expected_user_trigger_count)
        or (int(relation_map.get("rule_count") or 0) != 0)
        or (not is_partition_parent and int(relation_map.get("inheritance_count") or 0) != expected_inheritance)
        or (is_partition_parent and toast_oid is not None)
    )
    has_unsafe_toast = toast_oid is not None and (
        relation_map.get("toast_relkind") != "t"
        or relation_map.get("toast_relpersistence") != expected_persistence
        or relation_map.get("toast_am") != "heap"
    )
    if has_unsafe_identity or has_unsafe_toast:
        raise fhir.ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_storage_shape_unsupported")
    return (relation_map, toast_oid)


_PARTITIONED_TREE_SQL = """
SELECT c.oid::bigint AS leaf_oid, pt.level, pt.isleaf, c.relpersistence::text AS relpersistence
  FROM pg_catalog.pg_partition_tree(CAST(:parent_oid AS oid)) AS pt
  JOIN pg_catalog.pg_class AS c ON c.oid = pt.relid
 WHERE pt.level > 0
 ORDER BY c.relname;
"""

_RELATION_INDEX_HEALTH_SQL = """
SELECT i.indrelid::bigint AS relation_oid,
       count(*) AS index_count,
       count(*) FILTER (
           WHERE am.amname <> 'btree'
              OR i.indisvalid IS NOT TRUE
              OR i.indisready IS NOT TRUE
              OR i.indislive IS NOT TRUE
       ) AS invalid_index_count
  FROM pg_catalog.pg_index AS i
  JOIN pg_catalog.pg_class AS ic ON ic.oid = i.indexrelid
  JOIN pg_catalog.pg_am AS am ON am.oid = ic.relam
 WHERE i.indrelid = ANY(CAST(:relation_oids AS oid[]))
 GROUP BY i.indrelid;
"""

_UNVALIDATED_CONSTRAINTS_SQL = """
SELECT count(*)
  FROM pg_catalog.pg_constraint AS con
 WHERE con.conrelid = ANY(CAST(:relation_oids AS oid[]))
   AND NOT con.convalidated;
"""


async def _validate_partitioned_index_health(fhir: Any, database: Any, relation_oids: list[int]) -> None:
    if not relation_oids:
        return
    health_rows = await database.all(_RELATION_INDEX_HEALTH_SQL, relation_oids=relation_oids)
    health_by_oid = {
        int(entry["relation_oid"]): (int(entry["index_count"]), int(entry["invalid_index_count"]))
        for entry in (dict(fhir._pagination_checkpoint_row_mapping(row)) for row in health_rows)
    }
    if any(health_by_oid.get(rel_oid, (0, 1))[0] <= 0 for rel_oid in relation_oids) or any(
        health_by_oid.get(rel_oid, (0, 1))[1] != 0 for rel_oid in relation_oids
    ):
        raise fhir.ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_index_shape_unsupported")


async def _validate_partitioned_leaves(
    fhir: Any,
    selected_db: Any,
    parent_oid: int,
    expected_persistence: str,
) -> tuple[list[int], list[int]]:
    leaf_rows = await selected_db.all(_PARTITIONED_TREE_SQL, parent_oid=parent_oid)
    leaf_oids: list[int] = []
    toast_oids: list[int] = []
    has_unlogged_leaf = False
    for raw_leaf in leaf_rows:
        leaf_by_field = dict(fhir._pagination_checkpoint_row_mapping(raw_leaf))
        leaf_persistence = str(leaf_by_field.get("relpersistence") or "")
        if int(leaf_by_field.get("level") or 0) != 1 or leaf_by_field.get("isleaf") is not True:
            raise fhir.ProviderDirectoryArtifactBuildStale(
                "provider_directory_profile_capacity_storage_shape_unsupported"
            )
        if leaf_persistence not in {"u", "p"}:
            raise fhir.ProviderDirectoryArtifactBuildStale(
                "provider_directory_profile_capacity_storage_shape_unsupported"
            )
        leaf_oid = int(leaf_by_field["leaf_oid"])
        leaf_row = await selected_db.first(fhir._PROFILE_CAPACITY_NUMERIC_RELATION_SQL, relation_oid=leaf_oid)
        _leaf_map, toast_oid = await validate_relation_row(
            fhir, leaf_row, leaf_persistence, 0, database=selected_db, is_partition_leaf=True
        )
        leaf_oids.append(leaf_oid)
        if toast_oid is not None:
            toast_oids.append(toast_oid)
        has_unlogged_leaf = has_unlogged_leaf or leaf_persistence == "u"
    is_persistence_mismatch = (expected_persistence == "p" and has_unlogged_leaf) or (
        expected_persistence == "u" and not has_unlogged_leaf
    )
    if is_persistence_mismatch or expected_persistence not in {"u", "p"}:
        raise fhir.ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_storage_shape_unsupported")
    return leaf_oids, toast_oids


async def capture_partitioned_overlay_stage_layout(
    fhir: Any,
    relation: Any,
    parent_oid: int,
    *,
    database=None,
) -> Any:
    """Validate a partitioned address overlay stage parent and all level-1 heap leaves."""
    selected_db = fhir.db if database is None else database
    parent_row = await selected_db.first(fhir._PROFILE_CAPACITY_NUMERIC_RELATION_SQL, relation_oid=parent_oid)
    parent_by_field, _parent_toast = await validate_relation_row(
        fhir, parent_row, "p", 0, database=selected_db, is_partition_parent=True
    )
    if (parent_by_field.get("schema_name"), parent_by_field.get("relation_name")) != (
        relation.schema,
        relation.relation,
    ):
        raise fhir.ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_storage_shape_unsupported")
    leaf_oids, toast_oids = await _validate_partitioned_leaves(fhir, selected_db, parent_oid, relation.persistence)
    checked_oids = [parent_oid, *leaf_oids]
    if int(await selected_db.scalar(_UNVALIDATED_CONSTRAINTS_SQL, relation_oids=checked_oids) or 0) != 0:
        raise fhir.ProviderDirectoryArtifactBuildStale("provider_directory_profile_capacity_constraint_unvalidated")
    await _validate_partitioned_index_health(fhir, selected_db, [*checked_oids, *toast_oids])
    return fhir._ProviderDirectoryProfileCapacityLayout(
        schema_name=parent_by_field["schema_name"],
        relation_name=parent_by_field["relation_name"],
        relation_oid=int(parent_by_field["relation_oid"]),
        toast_oid=None,
        main_index_oids=(),
        main_index_pages=(),
        toast_index_oids=(),
        toast_index_pages=(),
        toastable_columns=(),
    )
