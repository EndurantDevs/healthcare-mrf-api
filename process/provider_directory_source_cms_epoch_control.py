# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Native layout, FK action, and mutation-guard checks for the two fixed CMS epoch controls."""

from db.migration_expression_adoption import _normalized_expression
from db.plan_release_storage import storage_relation
from process.plan_release_storage_catalog import CATALOG_SQL
from process.provider_directory_generic_source_policy import GenericSourcePolicy
from process.provider_directory_generic_source_storage import HEADER, _require
from process.provider_directory_source_coverage_control import _GUARD_SQL, _NATIVE_SQL, _decoded

RELATIONSHIP_ROOT = "provider_directory_cms_npd_relationship_receipt"
SERVED_ROOT = "provider_directory_cms_serving_coverage"
EPOCH_CONTROL_ROOTS = (RELATIONSHIP_ROOT, SERVED_ROOT)
_LAYOUTS = {
    RELATIONSHIP_ROOT: (
        ("dataset_id", "character varying(96)", True, None),
        ("release_id", "character varying(64)", True, None),
        ("projection_contract", "character varying(64)", True, None),
        ("relationship_count", "bigint", True, None),
    ),
    SERVED_ROOT: (
        ("dataset_id", "character varying(96)", True, None),
        ("release_id", "character varying(256)", True, None),
        ("dataset_hash", "character varying(64)", True, None),
        ("published_at", "timestamp without time zone", True, None),
        ("created_at", "timestamp with time zone", True, None),
        ("proof_version", "smallint", True, "1"),
    ),
}
_CHECKS = {
    RELATIONSHIP_ROOT: {
        "CHECK (((release_id)::text ~ '^[0-9a-f]{64}$'::text))": True,
        "CHECK (((projection_contract)::text = 'cms-npd-reference-ledger-v1'::text))": True,
        "CHECK ((relationship_count >= 0))": True,
    },
    SERVED_ROOT: {
        "CHECK ((proof_version = ANY (ARRAY[1, 2])))": True,
        "CHECK ((proof_version = 2)) NOT VALID": False,
    },
}
_KEYS = {RELATIONSHIP_ROOT: ("dataset_id",), SERVED_ROOT: ("dataset_id", "release_id", "proof_version")}


def _require_layout(relation):
    root = relation["relname"]
    _require(
        relation["relkind"] == "r"
        and relation["relpersistence"] == "p"
        and not relation["relispartition"]
        and not relation["parents"]
        and relation["native_checks"]
        and _decoded(relation["columns"]) == [list(column) for column in _LAYOUTS[root]],
        "cms_epoch_control_layout_changed",
    )
    constraints = _decoded(relation["constraints"])
    checks_by_expression = {
        _normalized_expression(entry["definition"]): entry["valid"] for entry in constraints if entry["type"] == "c"
    }
    _require(
        len(constraints) == len(_CHECKS[root]) + 2
        and sorted(entry["type"] for entry in constraints) == sorted([*(["c"] * len(_CHECKS[root])), "f", "p"])
        and all(entry["valid"] for entry in constraints if entry["type"] != "c")
        and checks_by_expression == {_normalized_expression(sql): valid for sql, valid in _CHECKS[root].items()},
        "cms_epoch_control_constraints_changed",
    )
    indexes = _decoded(relation["indexes"])
    _require(
        len(indexes) == 1
        and indexes[0]["valid"]
        and indexes[0]["primary"]
        and indexes[0]["unique"]
        and indexes[0]["method"] == "btree"
        and indexes[0]["predicate"] is None
        and indexes[0]["expression"] is None
        and tuple(indexes[0]["keys"]) == _KEYS[root],
        "cms_epoch_control_indexes_changed",
    )


async def _capture_control(connection, policy, relation_by_field):
    """Validate native layout, foreign-key actions, and mutation guards for one control."""
    from process.network_fhir_source_custody import _GUARDS, _require_guard

    relation_by_field = dict(relation_by_field)
    for field in ("columns", "constraints", "indexes"):
        relation_by_field[field] = _decoded(relation_by_field[field])
    root = relation_by_field["relname"]
    _require_layout(relation_by_field)
    native_sql = _NATIVE_SQL.replace("k.confdeltype='a'", "k.confdeltype::text=$3::text")
    _require(
        await connection.fetchval(
            native_sql,
            relation_by_field["oid"],
            storage_relation(policy.schema, HEADER),
            "r" if root == SERVED_ROOT else "a",
        )
        is True,
        "cms_epoch_control_native_contract_changed",
    )
    guards = [dict(guard_record) for guard_record in await connection.fetch(_GUARD_SQL, relation_by_field["oid"])]
    _require(
        len(guards) == len(_GUARDS[root]) and {guard["tgname"] for guard in guards} == set(_GUARDS[root]),
        "cms_epoch_control_hooks_changed",
    )
    for guard in guards:
        _require(guard["provolatile"] == "v", "cms_epoch_control_hooks_changed")
        _require_guard(guard, policy.schema, guard["tgname"], _GUARDS[root][guard["tgname"]])
    # Native FK identity/actions were checked above; deparser qualification varies with search_path.
    definition = f"FOREIGN KEY (dataset_id) REFERENCES {policy.schema}.{HEADER}(dataset_id)"
    if root == SERVED_ROOT:
        definition += " ON DELETE RESTRICT"
    constraints = [
        dict(entry, definition=definition) if entry["type"] == "f" else entry
        for entry in relation_by_field["constraints"]
    ]
    return {
        "schema": policy.schema,
        "name": root,
        "columns": relation_by_field["columns"],
        "constraints": constraints,
        "indexes": relation_by_field["indexes"],
        "guards": guards,
    }


async def capture_source_cms_epoch_controls(connection, policy, *, legacy=False):
    """Validate both fixed CMS epoch controls' native layout, FK actions, and mutation guards."""
    del legacy
    _require(type(policy) is GenericSourcePolicy, "cms_epoch_control_policy_required")
    # The owner and reader arguments only feed CATALOG_SQL's ACL columns, which are not read here.
    rows = await connection.fetch(
        CATALOG_SQL, [storage_relation(policy.schema, root) for root in EPOCH_CONTROL_ROOTS], 0, []
    )
    _require(
        len(rows) == 2
        and {row["relname"] for row in rows} == set(EPOCH_CONTROL_ROOTS)
        and all(row["nspname"] == policy.schema for row in rows),
        "cms_epoch_controls_missing",
    )
    return {row["relname"]: await _capture_control(connection, policy, row) for row in rows}
